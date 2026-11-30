package ingest

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/store"
)

// lemmy10UnlistedGroupID is a second community on the Lemmy 1.0 host, so a
// Group's Announce can name a community it is not.
const lemmy10UnlistedGroupID = "https://lemmy10.test/c/unlisted"

// deliverLemmy10Announce delivers Lemmy 1.0's Announce{Create{Page}} with
// outer id announceID, signed by signer, and drains the queue.
func (h *harness) deliverLemmy10Announce(t *testing.T, signer *remoteActor, announceID string) {
	t.Helper()
	announce := lemmy10Peer.fixture(t, "in_announce_create_page.json")
	announce["id"] = announceID
	require.Equal(t, http.StatusAccepted, h.deliver(signer, announce))
	h.drain()
}

// TestAnnounceAcceptsAnOutstandingFollow: a community that never sends an
// Accept (Lemmy 1.0 sends AcceptFollow only for a Public community, lemmy-1.0
// crates/apub/activities/src/following/follow.rs:124-136) is accepted by the
// first Announce the Group itself delivers, but only while our Follow is
// outstanding: pending or gave_up with the Follow id recorded. A rejected,
// unfollowed or already accepted community, a pending one between an Undo and
// the next Follow, and a community another Group's Announce merely names are
// left as they were.
func TestAnnounceAcceptsAnOutstandingFollow(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name string
		// setup brings the community under test (lemmy10GroupID unless the row
		// says otherwise) to its state and returns the Announce's signer.
		setup func(t *testing.T, h *harness) *remoteActor
		// deliver sends the row's Announce(s) signed by signer.
		deliver       func(t *testing.T, h *harness, signer *remoteActor)
		wantState     store.FollowState
		wantBackfills int
		// verify checks anything else the row owns.
		verify func(t *testing.T, h *harness)
	}{
		{
			name: "gave_up with its final Follow recorded is accepted",
			setup: func(t *testing.T, h *harness) *remoteActor {
				var followID string
				group := subscribePeer(t, h, lemmy10Peer, leaveFollowPending(&followID))
				h.setGaveUp(t, lemmy10GroupID)
				community, err := h.communities.GetByAPGroupID(ctx, lemmy10GroupID)
				require.NoError(t, err)
				require.Equal(t, store.FollowStateGaveUp, community.FollowState)
				require.Equal(t, followID, community.FollowActivityID, "precondition: gave_up keeps the final Follow id")
				require.NotNil(t, community.FollowRequestedAt, "precondition: the final Follow was sent")
				h.newRemoteActor(lemmy10AliceID, lemmy10Peer.fixture(t, "actor_person.json"))
				return group
			},
			deliver: func(t *testing.T, h *harness, signer *remoteActor) {
				h.deliverLemmy10Announce(t, signer, lemmy10Activity+"announce/create/b2-gave-up")
			},
			wantState:     store.FollowStateAccepted,
			wantBackfills: 1,
			verify: func(t *testing.T, h *harness) {
				assert.True(t, hasLogRecord(h.logs.String(), "INFO", "community follow accepted",
					map[string]string{"community": lemmy10GroupID, "activity": lemmy10Activity + "announce/create/b2-gave-up"}),
					"the acceptance logs the community and the Announce; logs:\n%s", h.logs.String())
			},
		},
		{
			name: "a community that manually approves followers stays pending",
			setup: func(t *testing.T, h *harness) *remoteActor {
				// A Lemmy 1.0 Private community (manuallyApprovesFollowers =
				// visibility == Private, lemmy-1.0 crates/apub/objects/src/
				// objects/community.rs:147) Announces to us whether or not a
				// moderator approved our Follow, so its Announce is no
				// acceptance.
				doc := lemmy10Peer.fixture(t, "actor_group_discoverable_false.json")
				doc["discoverable"] = true
				doc["manuallyApprovesFollowers"] = true
				var followID string
				group := subscribePeer(t, h, lemmy10Peer, withGroupDocument(doc), leaveFollowPending(&followID))
				require.Equal(t, store.FollowStatePending, h.followStateOf(lemmy10GroupID), "precondition: the Follow is outstanding")
				h.newRemoteActor(lemmy10AliceID, lemmy10Peer.fixture(t, "actor_person.json"))
				return group
			},
			deliver: func(t *testing.T, h *harness, signer *remoteActor) {
				h.deliverLemmy10Announce(t, signer, lemmy10Activity+"announce/create/b2b-private")
			},
			wantState:     store.FollowStatePending,
			wantBackfills: 0,
		},
		{
			name: "a community whose flag no Group document has recorded stays pending",
			setup: func(t *testing.T, h *harness) *remoteActor {
				// A row that predates migration 080, or was written without a
				// Group document, has manually_approves_followers NULL: it may
				// be a Private community, so its Announce is no acceptance
				// until a Group fetch records the flag.
				var followID string
				group := subscribePeer(t, h, lemmy10Peer, leaveFollowPending(&followID))
				_, err := h.db.ExecContext(ctx, `
					UPDATE communities SET manually_approves_followers = NULL WHERE ap_group_id = $1`, lemmy10GroupID)
				require.NoError(t, err)
				community, err := h.communities.GetByAPGroupID(ctx, lemmy10GroupID)
				require.NoError(t, err)
				require.Equal(t, store.FollowStatePending, community.FollowState, "precondition: the Follow is outstanding")
				require.Nil(t, community.ManuallyApprovesFollowers, "precondition: the flag is unknown")
				h.newRemoteActor(lemmy10AliceID, lemmy10Peer.fixture(t, "actor_person.json"))
				return group
			},
			deliver: func(t *testing.T, h *harness, signer *remoteActor) {
				h.deliverLemmy10Announce(t, signer, lemmy10Activity+"announce/create/b2c-flag-unknown")
			},
			wantState:     store.FollowStatePending,
			wantBackfills: 0,
		},
		{
			name: "rejected stays rejected",
			setup: func(t *testing.T, h *harness) *remoteActor {
				var followID string
				group := subscribePeer(t, h, lemmy10Peer, leaveFollowPending(&followID))
				require.NoError(t, h.communities.SetFollowState(ctx, lemmy10GroupID, store.FollowStateRejected))
				h.newRemoteActor(lemmy10AliceID, lemmy10Peer.fixture(t, "actor_person.json"))
				return group
			},
			deliver: func(t *testing.T, h *harness, signer *remoteActor) {
				h.deliverLemmy10Announce(t, signer, lemmy10Activity+"announce/create/b3a-rejected")
			},
			wantState:     store.FollowStateRejected,
			wantBackfills: 0,
		},
		{
			name: "unsubscribed stays none",
			setup: func(t *testing.T, h *harness) *remoteActor {
				group := subscribePeer(t, h, lemmy10Peer)
				rec := h.adminRequest(http.MethodDelete, "/admin/communities",
					map[string]any{"community": lemmy10GroupID})
				require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
				require.Equal(t, store.FollowStateNone, h.followStateOf(lemmy10GroupID))
				h.newRemoteActor(lemmy10AliceID, lemmy10Peer.fixture(t, "actor_person.json"))
				return group
			},
			deliver: func(t *testing.T, h *harness, signer *remoteActor) {
				h.deliverLemmy10Announce(t, signer, lemmy10Activity+"announce/create/b3b-none")
			},
			wantState:     store.FollowStateNone,
			wantBackfills: 0,
		},
		{
			name: "pending with no Follow id recorded stays pending",
			setup: func(t *testing.T, h *harness) *remoteActor {
				var followID string
				group := subscribePeer(t, h, lemmy10Peer, leaveFollowPending(&followID))
				// The resubscribe window: the Undo{Follow} is sent and the next
				// Follow not yet recorded.
				changed, err := h.communities.SetPendingFollowActivity(ctx, lemmy10GroupID, "")
				require.NoError(t, err)
				require.True(t, changed)
				community, err := h.communities.GetByAPGroupID(ctx, lemmy10GroupID)
				require.NoError(t, err)
				require.Empty(t, community.FollowActivityID, "precondition: no Follow id recorded")
				h.newRemoteActor(lemmy10AliceID, lemmy10Peer.fixture(t, "actor_person.json"))
				return group
			},
			deliver: func(t *testing.T, h *harness, signer *remoteActor) {
				h.deliverLemmy10Announce(t, signer, lemmy10Activity+"announce/create/b3c-no-follow-id")
			},
			wantState:     store.FollowStatePending,
			wantBackfills: 0,
			verify: func(t *testing.T, h *harness) {
				assert.True(t, hasLogRecord(h.logs.String(), "DEBUG", "announce did not accept community follow",
					map[string]string{"community": lemmy10GroupID, "state": string(store.FollowStatePending),
						"activity": lemmy10Activity + "announce/create/b3c-no-follow-id"}),
					"the refused acceptance logs the community, its state and the Announce; logs:\n%s", h.logs.String())
			},
		},
		{
			name: "accepted stays accepted and backfills no more",
			setup: func(t *testing.T, h *harness) *remoteActor {
				group := subscribePeer(t, h, lemmy10Peer)
				h.newRemoteActor(lemmy10AliceID, lemmy10Peer.fixture(t, "actor_person.json"))
				return group
			},
			deliver: func(t *testing.T, h *harness, signer *remoteActor) {
				h.deliverLemmy10Announce(t, signer, lemmy10Activity+"announce/create/b4-accepted-1")
				h.deliverLemmy10Announce(t, signer, lemmy10Activity+"announce/create/b4-accepted-2")
			},
			wantState:     store.FollowStateAccepted,
			wantBackfills: 0,
		},
		{
			name: "another Group's Announce naming a pending community leaves it pending",
			setup: func(t *testing.T, h *harness) *remoteActor {
				// A is pending too, so the acceptance runs, and must key on the
				// signer A rather than the community the post names.
				var followIDA, followIDB string
				groupA := subscribePeer(t, h, lemmy10Peer, leaveFollowPending(&followIDA))
				h.subscribeCommunityURL(lemmy10UnlistedGroupID, "unlisted", leaveFollowPending(&followIDB))
				h.newRemoteActor(lemmy10AliceID, lemmy10Peer.fixture(t, "actor_person.json"))
				return groupA
			},
			deliver: func(t *testing.T, h *harness, signer *remoteActor) {
				// Group A's Announce of a post whose audience, to and cc name B.
				raw, err := json.Marshal(lemmy10Peer.fixture(t, "in_announce_create_page.json"))
				require.NoError(t, err)
				var announce map[string]any
				require.NoError(t, json.Unmarshal(
					[]byte(strings.ReplaceAll(string(raw), lemmy10GroupID, lemmy10UnlistedGroupID)), &announce))
				announce["actor"] = lemmy10GroupID
				announce["id"] = lemmy10Activity + "announce/create/b5-names-another"
				require.Equal(t, http.StatusAccepted, h.deliver(signer, announce))
				h.drain()
			},
			// A, the signer, is accepted and backfilled; B is checked in verify.
			wantState:     store.FollowStateAccepted,
			wantBackfills: 1,
			verify: func(t *testing.T, h *harness) {
				assert.Equal(t, store.FollowStatePending, h.followStateOf(lemmy10UnlistedGroupID),
					"an Announce signed by A does not accept B")
			},
		},
		{
			name: "an Announce whose post cannot be materialized still accepts",
			setup: func(t *testing.T, h *harness) *remoteActor {
				// alice is not served: the post's author cannot be fetched.
				var followID string
				return subscribePeer(t, h, lemmy10Peer, leaveFollowPending(&followID))
			},
			deliver: func(t *testing.T, h *harness, signer *remoteActor) {
				h.deliverLemmy10Announce(t, signer, lemmy10Activity+"announce/create/b6-unmaterializable")
			},
			wantState:     store.FollowStateAccepted,
			wantBackfills: 1,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			signer := tc.setup(t, h)
			backfillsBefore := h.backfills.count()

			tc.deliver(t, h, signer)

			assert.Equal(t, tc.wantState, h.followStateOf(lemmy10GroupID))
			assert.Equal(t, tc.wantBackfills, h.backfills.count()-backfillsBefore, "backfills started by the Announce")
			if tc.verify != nil {
				tc.verify(t, h)
			}
		})
	}
}
