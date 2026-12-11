package outbound

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/store"
	"tidepool/internal/testutil"
)

// Final review r11 S9: as in
// TestReviveModerationAnnounces_AnOwedUnbanPastALaterDeliveredBlockIsRevived,
// but the re-ban is gone too (its record deleted) when the owed replay runs.
// The kept Block is the re-ban's Block2: the replay's unban must undo it, so
// the revive keeps it. Dropping it would leave Block2 standing on a peer that
// matches the Undo by Block id.
func TestReviveModerationAnnounces_KeepsTheBlockWhenTheBanIsGone(t *testing.T) {
	const (
		permanentID = "https://coves.social/ap/activity/ban-permanent"
		unbanID     = "https://coves.social/ap/activity/ban-permanent-undo"
		temporaryID = "https://coves.social/ap/activity/ban-temporary"
		moderator   = "https://coves.social/ap/actor/did:tidepool:moderation"
		banned      = "https://remote.example/u/banned"
	)
	ctx := context.Background()
	h := newGroupDeliveryHarness(t)
	testutil.TruncateIfExists(t, h.conn, "hosted_community_ban_blocks", "hosted_community_moderation_owed", "hosted_community_bans")
	inbox := followInboxes(t, h, "piefed.example", 1)[0]
	enqueue := func(id, innerKind string, inner *ap.Object) {
		payload, err := json.Marshal(groupActivity(id, ap.TypeAnnounce, gdGroupOneActorID, inner))
		require.NoError(t, err)
		h.enqueueOwedAnnounce(t, &TranslatedActivity{ActivityID: id, Kind: ap.TypeAnnounce,
			InnerKind: innerKind, Payload: payload, ObjectATURI: outageBanRecord}, inbox)
	}
	permanentBlock := groupActivity(permanentID+"/block", ap.TypeBlock, moderator, &ap.Object{ID: banned})
	enqueue(permanentID, store.InnerKindModerationBlock, permanentBlock)
	h.setDeliveryState(t, permanentID, inbox, store.DeliveryStateDelivered, "")
	enqueue(unbanID, store.InnerKindModerationUndoBlock, groupActivity(unbanID+"/undo", ap.TypeUndo, moderator, permanentBlock))
	h.setDeliveryState(t, unbanID, inbox, store.DeliveryStateCancelled, store.CancelClassGroupNotFederating)
	temporaryBlock := groupActivity(temporaryID+"/block", ap.TypeBlock, moderator, &ap.Object{ID: banned})
	enqueue(temporaryID, store.InnerKindModerationBlock, temporaryBlock)
	h.setDeliveryState(t, temporaryID, inbox, store.DeliveryStateDelivered, "")
	_, err := h.conn.ExecContext(ctx, `
		INSERT INTO hosted_community_ban_blocks (record_uri, community_did, subject_did, object_id, block_id, record_cid, end_time)
		VALUES ($1, $2, 'did:plc:bannedsubject', $3, $4, 'bafytemporary', now() + interval '1 day')`,
		outageBanRecord, gdGroupOneDID, banned, temporaryID+"/block")
	require.NoError(t, err)

	tx, err := h.conn.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	revived, err := store.ReviveModerationAnnouncesTx(ctx, tx, gdGroupOneDID, outageBanRecord, []string{inbox}, time.Now())
	require.NoError(t, err)
	require.NoError(t, tx.Commit())
	assert.Equal(t, int64(1), revived, "the owed Undo{Block} is revived")
	var kept string
	require.NoError(t, h.conn.QueryRowContext(ctx,
		`SELECT COALESCE((SELECT block_id FROM hosted_community_ban_blocks WHERE record_uri = $1), '')`,
		outageBanRecord).Scan(&kept))
	assert.Equal(t, temporaryID+"/block", kept, "the re-ban's Block is kept for the replay's Undo")
}
