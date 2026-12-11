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

// setDeliveryState sets activityID's delivery to inbox to state, with
// errorClass as its last error class.
func (h *groupDeliveryHarness) setDeliveryState(t *testing.T, activityID, inbox string, state store.DeliveryState, errorClass string) {
	t.Helper()
	res, err := h.conn.ExecContext(context.Background(), `
		UPDATE outbound_deliveries SET state = $3, last_error_class = $4
		WHERE activity_id = $1 AND target_inbox = $2`, activityID, inbox, string(state), errorClass)
	require.NoError(t, err)
	n, err := res.RowsAffected()
	require.NoError(t, err)
	require.Equal(t, int64(1), n)
}

// Final review r8 Suggestion 4: a permanent ban's Block was delivered, its
// unban's Undo{Block} cancelled while the Group did not federate (recorded
// owed), then a temporary re-ban's Block of the same record delivered
// before the owed replay ran. PieFed ignores that re-ban while the
// permanent ban stands, so the owed Undo{Block} must still go out: the
// revive sends it, and drops the kept Block so the replay announces the
// re-ban's Block again after it.
func TestReviveModerationAnnounces_AnOwedUnbanPastALaterDeliveredBlockIsRevived(t *testing.T) {
	const (
		permanentID = "https://coves.social/ap/activity/ban-permanent"
		unbanID     = "https://coves.social/ap/activity/ban-permanent-undo"
		temporaryID = "https://coves.social/ap/activity/ban-temporary"
		moderator   = "https://coves.social/ap/actor/did:tidepool:moderation"
		banned      = "https://remote.example/u/banned"
	)
	ctx := context.Background()
	h := newGroupDeliveryHarness(t)
	testutil.TruncateIfExists(t, h.conn, "hosted_community_ban_blocks", "hosted_community_moderation_owed")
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
	testutil.TruncateIfExists(t, h.conn, "hosted_community_bans")
	_, err = h.conn.ExecContext(ctx, `
		INSERT INTO hosted_community_bans (community_did, subject_did, expires_at, record_uri, record_cid)
		VALUES ($1, 'did:plc:bannedsubject', now() + interval '1 day', $2, 'bafytemporary')`,
		gdGroupOneDID, outageBanRecord)
	require.NoError(t, err, "the re-ban is in force")

	tx, err := h.conn.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	revived, err := store.ReviveModerationAnnouncesTx(ctx, tx, gdGroupOneDID, outageBanRecord, []string{inbox}, time.Now())
	require.NoError(t, err)
	require.NoError(t, tx.Commit())
	assert.Equal(t, int64(1), revived, "the owed Undo{Block} is revived")
	assert.Equal(t, store.DeliveryStatePending, h.delivery(t, unbanID, inbox).State)
	var kept int
	require.NoError(t, h.conn.QueryRowContext(ctx,
		`SELECT count(*) FROM hosted_community_ban_blocks WHERE record_uri = $1`, outageBanRecord).Scan(&kept))
	assert.Zero(t, kept, "the kept Block is dropped, so the replay announces the re-ban's Block after the Undo")
}

// Final review r8 Suggestion 5: a removed subject whose Create Announce is
// held on its follower's dropped host is not settled as held by no peer:
// the Create goes out on the host's Restore, so its removal Delete is
// still owed.
func TestSettleUnheldRemoval_KeepsARemovalWhoseCreateIsHeldOnItsHost(t *testing.T) {
	const (
		host     = "held-create.example"
		createID = "https://coves.social/ap/activity/held-create"
		subject  = "at://did:plc:heldcreateauthor/social.coves.community.postv2/3lzheld"
	)
	ctx := context.Background()
	h := newGroupDeliveryHarness(t)
	testutil.TruncateIfExists(t, h.conn, "group_announce_states")
	inbox := followInboxes(t, h, host, 1)[0]
	_, err := h.conn.ExecContext(ctx, `
		INSERT INTO group_announce_states (group_did, subject_uri, subject_kind, author_did, acceptance_rkey, state)
		VALUES ($1, $2, 'post', 'did:plc:heldcreateauthor', '3lzheldacc', 'removed')`, gdGroupOneDID, subject)
	require.NoError(t, err)
	payload, err := json.Marshal(pacingAnnounce(createID, ap.TypeCreate, createID+"/create", createID+"/page"))
	require.NoError(t, err)
	h.enqueueOwedAnnounce(t, &TranslatedActivity{ActivityID: createID, Kind: ap.TypeAnnounce,
		InnerKind: ap.TypeCreate, Payload: payload, ObjectATURI: subject}, inbox)
	require.NoError(t, store.NewHostContacts(h.conn).Drop(ctx, host, store.HostDropReasonDead, time.Now()))
	require.Equal(t, wantHeldHost, h.shedRow(t, createID, inbox, wantHeldHost))

	tx, err := h.conn.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	settled, err := store.SettleUnheldRemovalTx(ctx, tx, gdGroupOneDID, subject)
	require.NoError(t, err)
	assert.False(t, settled, "a Create held on its host still owes its removal Delete")
}
