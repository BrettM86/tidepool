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
)

// Final review r5 N1, N3: a Group delivery of an owed kind (a removal, an
// author's Delete, the service Person's Delete for a deleted account, a ban
// and its lift, a roster change, the Group's own Delete{Group}) held on a
// dead host never expires. It stays held past HostDropHoldWindow, is never
// cancelled host_dropped_stale or recorded owed, and goes out in order when
// the host is restored. An ordinary Create held as long is cancelled by the
// expiry sweep once a failed probe after the window confirms the host still
// dead; a restore before that sends it too.
func TestHostShedding_OwedKindHeldPastTheWindowGoesOutOnRestore(t *testing.T) {
	const (
		host     = "away-for-weeks.example"
		createID = "https://coves.social/ap/activity/owed-hold-create"
	)
	removal := func(t *testing.T, announceID, objectATURI string) *TranslatedActivity {
		t.Helper()
		activity, err := GroupAnnounceRemoval(GroupRemoval{
			GroupActorID: gdGroupOneActorID,
			ActorID:      "https://coves.social/ap/actor/did:tidepool:moderation",
			ObjectID:     "https://coves.social/ap/object/owed-hold",
			Summary:      "spam",
			DeleteID:     announceID + "/delete",
		}, announceID)
		require.NoError(t, err)
		activity.ObjectATURI = objectATURI
		return activity
	}
	announce := func(t *testing.T, announceID, innerKind, innerType, objectATURI string) *TranslatedActivity {
		t.Helper()
		payload, err := json.Marshal(groupActivity(announceID, ap.TypeAnnounce, gdGroupOneActorID,
			groupActivity(announceID+"/inner", innerType, pacingAuthorActorID,
				&ap.Object{ID: "https://remote.example/post/1"})))
		require.NoError(t, err)
		return &TranslatedActivity{ActivityID: announceID, Kind: ap.TypeAnnounce, InnerKind: innerKind,
			Payload: payload, ObjectATURI: objectATURI}
	}
	for _, tc := range []struct {
		name string
		// enqueue writes the owed-kind Announce to inbox and returns its id.
		enqueue func(t *testing.T, h *groupDeliveryHarness, inbox string) string
	}{
		{
			name: "remote author's Delete",
			enqueue: func(t *testing.T, h *groupDeliveryHarness, inbox string) string {
				return h.enqueueOwedAnnounce(t, announce(t, "https://coves.social/ap/activity/owed-hold-remote-delete",
					"Delete", ap.TypeDelete, ""), inbox)
			},
		},
		{
			name: "author-account Delete by the service Person",
			enqueue: func(t *testing.T, h *groupDeliveryHarness, inbox string) string {
				return h.enqueueOwedAnnounce(t, removal(t, "https://coves.social/ap/activity/owed-hold-account-delete",
					"at://did:plc:goneauthor00000000000000/social.coves.community.post/3kgone"), inbox)
			},
		},
		{
			name: "ban",
			enqueue: func(t *testing.T, h *groupDeliveryHarness, inbox string) string {
				return h.enqueueOwedAnnounce(t, announce(t, "https://coves.social/ap/activity/owed-hold-ban",
					store.InnerKindModerationBlock, ap.TypeBlock,
					"at://"+gdGroupOneDID+"/social.coves.community.ban/3kban"), inbox)
			},
		},
		{
			name: "Delete{Group}",
			enqueue: func(t *testing.T, h *groupDeliveryHarness, inbox string) string {
				return h.enqueueGroupDelete(t, "https://coves.social/ap/activity/owed-hold-group-delete", inbox)
			},
		},
	} {
		for _, viaRestore := range []bool{false, true} {
			t.Run(tc.name+map[bool]string{false: " via CancelExpiredHeld then Restore", true: " via Restore then CancelExpiredHeld"}[viaRestore], func(t *testing.T) {
				ctx := context.Background()
				h := newGroupDeliveryHarness(t)
				contacts := store.NewHostContacts(h.conn)
				inboxes := followInboxes(t, h, host, 2)
				h.enqueueAnnounce(t, h.enqueuer, createID, inboxes[1])
				owedID := tc.enqueue(t, h, inboxes[0])

				heldAt := time.Now()
				require.NoError(t, contacts.Drop(ctx, host, store.HostDropReasonDead, heldAt))
				pastWindow := heldAt.Add(45 * 24 * time.Hour)

				if !viaRestore {
					require.NoError(t, contacts.RecordProbe(ctx, host, pastWindow.Add(-time.Minute), false))
					n, err := contacts.CancelExpiredHeld(ctx, pastWindow)
					require.NoError(t, err)
					assert.Equal(t, int64(1), n, "only the Create is cancelled")
					assert.Equal(t, wantHeldHost, h.shedRow(t, owedID, inboxes[0], wantHeldHost),
						"the owed-kind row stays held past the window")
				}
				restored, err := contacts.Restore(ctx, host, pastWindow)
				require.NoError(t, err)
				assert.True(t, restored)

				assert.Equal(t, wantPendingRow, h.shedRow(t, owedID, inboxes[0], wantPendingRow),
					"the restore sends the owed-kind row")
				if viaRestore {
					assert.Equal(t, wantPendingRow, h.shedRow(t, createID, inboxes[1], wantPendingRow),
						"the restore sends the Create held past the window too: the host answers again")
					n, err := contacts.CancelExpiredHeld(ctx, pastWindow)
					require.NoError(t, err)
					assert.Zero(t, n, "nothing held is left to cancel")
					return
				}
				assert.Equal(t, wantCancelOld, h.shedRow(t, createID, inboxes[1], wantCancelOld),
					"the Create held past the window is cancelled")
			})
		}
	}
}

// Final review r5 Suggestion 1: a held owed-kind Announce whose payload
// names no inner activity blocks neither CancelExpiredHeld for other rows
// nor its own host's Restore.
func TestHostShedding_UnreadableOwedPayloadBlocksNoExpiryOrRestore(t *testing.T) {
	const (
		garbledHost = "garbled.example"
		otherHost   = "other.example"
		garbledID   = "https://coves.social/ap/activity/owed-hold-garbled"
		createID    = "https://coves.social/ap/activity/owed-hold-other-create"
	)
	ctx := context.Background()
	h := newGroupDeliveryHarness(t)
	contacts := store.NewHostContacts(h.conn)
	garbledInbox := followInboxes(t, h, garbledHost, 1)[0]
	otherInbox := followInboxes(t, h, otherHost, 1)[0]
	h.enqueueOwedAnnounce(t, &TranslatedActivity{ActivityID: garbledID, Kind: ap.TypeAnnounce,
		InnerKind: store.InnerKindModerationDelete, Payload: json.RawMessage(`{"type":"Announce"}`)}, garbledInbox)
	h.seedPending(t, createID, otherInbox, 0)
	heldAt := time.Now()
	require.NoError(t, contacts.Drop(ctx, garbledHost, store.HostDropReasonDead, heldAt))
	require.NoError(t, contacts.Drop(ctx, otherHost, store.HostDropReasonDead, heldAt))
	pastWindow := heldAt.Add(31 * 24 * time.Hour)
	require.NoError(t, contacts.RecordProbe(ctx, otherHost, pastWindow.Add(-time.Minute), false))

	n, err := contacts.CancelExpiredHeld(ctx, pastWindow)
	require.NoError(t, err, "an unreadable owed-kind payload does not fail the expiry")
	assert.Equal(t, int64(1), n)
	assert.Equal(t, wantCancelOld, h.shedRow(t, createID, otherInbox, wantCancelOld), "the other host's Create expires")

	restored, err := contacts.Restore(ctx, garbledHost, pastWindow)
	require.NoError(t, err, "an unreadable owed-kind payload does not fail its host's restore")
	assert.True(t, restored)
	assert.Equal(t, wantPendingRow, h.shedRow(t, garbledID, garbledInbox, wantPendingRow))
}

// enqueueOwedAnnounce enqueues activity as Group one's Announce to inbox
// through the production EnqueueGroupAnnounce and returns its id.
func (h *groupDeliveryHarness) enqueueOwedAnnounce(t *testing.T, activity *TranslatedActivity, inbox string) string {
	t.Helper()
	ctx := context.Background()
	tx, err := h.conn.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	require.NoError(t, h.enqueuer.EnqueueGroupAnnounce(ctx, tx, gdGroupOneDID, gdGroupOneActorID, "", activity, []string{inbox}))
	require.NoError(t, tx.Commit())
	return activity.ActivityID
}

// enqueueGroupDelete marks Group one deleted and enqueues its Announce of its
// own Delete{Group} (no inner kind, as the reconciler enqueues it) id to
// inbox, and returns id.
func (h *groupDeliveryHarness) enqueueGroupDelete(t *testing.T, id, inbox string) string {
	t.Helper()
	_, err := h.conn.ExecContext(context.Background(),
		`UPDATE hosted_communities SET deleted_at = now(), group_delete_enqueued_at = now() WHERE did = $1`, gdGroupOneDID)
	require.NoError(t, err)
	payload, err := json.Marshal(groupActivity(id, ap.TypeAnnounce, gdGroupOneActorID,
		&ap.Object{ID: id + "/delete", Type: ap.TypeDelete,
			Actor:  &ap.Object{ID: "https://coves.social/ap/actor/did:tidepool:moderation"},
			Object: &ap.Object{ID: gdGroupOneActorID}}))
	require.NoError(t, err)
	h.enqueueGroupPayload(t, id, ap.TypeAnnounce, string(payload), inbox)
	return id
}
