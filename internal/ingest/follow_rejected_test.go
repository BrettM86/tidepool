package ingest

import (
	"context"
	"net/http"
	"strconv"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/errors"
	"tidepool/internal/store"
)

// The `rejected` and `gave_up` follow states (chunk 30). A peer that refuses
// our Follow answers Reject{Follow} (Lemmy following/reject.rs:23-33, PieFed
// routes.py:920-940, PyLova routes.py:903-921); the community then reads as
// rejected, not as never followed. A pending row whose final retried Follow
// went unanswered reads as gave_up, and a late Accept of that final Follow
// still records the membership the peer now holds.

const (
	rejectGroupID  = "https://lemmy.world/c/rejecttest"
	rejectUsername = "rejecttest"
	// withdrawnFollowID is a Follow id the bridge never recorded as
	// outstanding: an Undo{Follow} withdrew it before the peer answered.
	withdrawnFollowID = "https://" + bridgeHost + "/activities/follow/withdrawn"
)

// followResponse is the community's Accept or Reject of the bridge's Follow
// followID, with outer id activityID.
func (h *harness) followResponse(activityType, activityID, groupIRI, followID string) map[string]any {
	return map[string]any{
		"id":    activityID,
		"type":  activityType,
		"actor": groupIRI,
		"to":    []any{h.service.ID},
		"object": map[string]any{
			"id": followID, "type": "Follow", "actor": h.service.ID, "object": groupIRI,
		},
	}
}

// deliverFollowResponse delivers a followResponse signed by group, drains the
// queue and returns the activity id.
func (h *harness) deliverFollowResponse(t *testing.T, group *remoteActor, activityType, activityID, groupIRI, followID string) string {
	t.Helper()
	status := h.deliver(group, h.followResponse(activityType, activityID, groupIRI, followID))
	require.Equal(t, http.StatusAccepted, status)
	h.drain()
	return activityID
}

// communityXmin is the Postgres xmin of the community row: it changes on every
// UPDATE of the row, so an unchanged xmin proves nothing wrote it.
func (h *harness) communityXmin(t *testing.T, apGroupID string) string {
	t.Helper()
	var xmin string
	require.NoError(t, h.db.QueryRow(
		`SELECT xmin::text FROM communities WHERE ap_group_id = $1`, apGroupID).Scan(&xmin))
	return xmin
}

// requireSkipped asserts activityID was processed as a skip with exactly reason.
func requireSkipped(t *testing.T, h *harness, activityID, reason string) {
	t.Helper()
	h.requireProcessed(t, activityID)
	assert.Equal(t, strconv.Quote("materialize: skipped "+activityID+": "+reason),
		skipReasonFor(t, h, activityID, ""), "the skip reason; logs:\n%s", h.logs.String())
}

// TestRejectByFollowState: handleReject acts on the state the Reject finds.
// A Reject for an unfollowed community is skipped; a redelivered Reject of a
// rejected community writes nothing; a Reject of an accepted Follow revokes
// the membership (followed_at cleared, the attempt count kept for the
// post-mortem); a Reject of a Follow an Undo withdrew does not touch the
// Follow the row waits on now.
func TestRejectByFollowState(t *testing.T) {
	ctx := context.Background()
	const rejectID = rejectGroupID + "/activities/reject/under-test"
	for _, tc := range []struct {
		name string
		// setup brings the community to the state under test and returns its
		// signing handle and the inner Follow id the Reject under test carries.
		setup     func(t *testing.T, h *harness) (*remoteActor, string)
		wantState store.FollowState
		// wantSkip is the skip reason; "" means processed without a skip.
		wantSkip string
		// wantNoWrite asserts the row's xmin is unchanged by the Reject.
		wantNoWrite bool
		// verify checks the row after the Reject.
		verify func(t *testing.T, community *store.Community)
	}{
		{
			name: "none: a Reject for a community we unfollowed is skipped",
			setup: func(t *testing.T, h *harness) (*remoteActor, string) {
				group, followID := h.subscribeAccepted(t)
				rec := h.adminRequest(http.MethodDelete, "/admin/communities",
					map[string]any{"community": rejectGroupID})
				require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
				require.Equal(t, store.FollowStateNone, h.followStateOf(rejectGroupID))
				return group, followID
			},
			wantState: store.FollowStateNone,
			wantSkip:  "reject for a community we unfollowed: " + rejectGroupID,
		},
		{
			name: "rejected: a redelivered Reject (new outer id) writes nothing",
			setup: func(t *testing.T, h *harness) (*remoteActor, string) {
				group, followID := h.subscribePendingReject(t)
				h.deliverFollowResponse(t, group, "Reject", rejectGroupID+"/activities/reject/first",
					rejectGroupID, followID)
				require.Equal(t, store.FollowStateRejected, h.followStateOf(rejectGroupID))
				return group, followID
			},
			wantState:   store.FollowStateRejected,
			wantNoWrite: true,
		},
		{
			name: "accepted: a Reject of the accepted Follow revokes it",
			setup: func(t *testing.T, h *harness) (*remoteActor, string) {
				group, followID := h.subscribeAccepted(t)
				community, err := h.communities.GetByAPGroupID(ctx, rejectGroupID)
				require.NoError(t, err)
				require.NotNil(t, community.FollowedAt, "precondition: an accepted row carries followed_at")
				require.Equal(t, 1, community.FollowAttempts, "precondition: one Follow sent")
				require.Equal(t, followID, community.FollowActivityID, "precondition: the accepted Follow is recorded")
				return group, followID
			},
			wantState: store.FollowStateRejected,
			verify: func(t *testing.T, community *store.Community) {
				assert.Nil(t, community.FollowedAt, "a revoked membership clears followed_at")
				assert.Equal(t, 1, community.FollowAttempts, "the attempt count is kept")
			},
		},
		{
			name: "pending: a Reject of a withdrawn Follow is skipped",
			setup: func(t *testing.T, h *harness) (*remoteActor, string) {
				group, followID := h.subscribePendingReject(t)
				require.NotEqual(t, withdrawnFollowID, followID)
				return group, withdrawnFollowID
			},
			wantState: store.FollowStatePending,
			wantSkip:  "reject for a community no longer followed or waiting on another Follow: " + rejectGroupID,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			group, innerID := tc.setup(t, h)
			xminBefore := h.communityXmin(t, rejectGroupID)
			backfillsBefore := h.backfills.count()

			h.deliverFollowResponse(t, group, "Reject", rejectID, rejectGroupID, innerID)

			community, err := h.communities.GetByAPGroupID(ctx, rejectGroupID)
			require.NoError(t, err)
			assert.Equal(t, tc.wantState, community.FollowState)
			if tc.wantSkip != "" {
				requireSkipped(t, h, rejectID, tc.wantSkip)
			} else {
				h.requireProcessed(t, rejectID)
				assert.Empty(t, skipReasonFor(t, h, rejectID, ""), "processed without a skip")
			}
			if tc.wantNoWrite {
				assert.Equal(t, xminBefore, h.communityXmin(t, rejectGroupID),
					"a redelivered Reject must not write the row")
			}
			if tc.verify != nil {
				tc.verify(t, community)
			}
			assert.Equal(t, backfillsBefore, h.backfills.count(), "a Reject never backfills")
		})
	}
}

// subscribeAccepted subscribes to rejectGroupID through the admin API and
// accepts it, returning its signing handle and the accepted Follow's id.
func (h *harness) subscribeAccepted(t *testing.T) (*remoteActor, string) {
	t.Helper()
	group := h.subscribeCommunityURL(rejectGroupID, rejectUsername)
	return group, h.latestFollowID(rejectGroupID)
}

// subscribePendingReject subscribes to rejectGroupID and leaves it pending,
// returning its signing handle and the outstanding Follow's id.
func (h *harness) subscribePendingReject(t *testing.T) (*remoteActor, string) {
	t.Helper()
	var followID string
	group := h.subscribeCommunityURL(rejectGroupID, rejectUsername, leaveFollowPending(&followID))
	return group, followID
}

// TestRejectedCommunityIgnoresAcceptAndAnnounce: a community that rejected
// our Follow is not followed. A late Accept of the very Follow it rejected
// does not re-subscribe us nor backfill, and its Announces are dropped at the
// followed-community gate before anything is fetched or materialized.
func TestRejectedCommunityIgnoresAcceptAndAnnounce(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name string
		// deliver sends the activity under test and returns its id.
		deliver  func(t *testing.T, h *harness, group *remoteActor, followID string) string
		wantSkip string
		verify   func(t *testing.T, h *harness)
	}{
		{
			name: "an Accept of the rejected Follow",
			deliver: func(t *testing.T, h *harness, group *remoteActor, followID string) string {
				return h.deliverFollowResponse(t, group, "Accept",
					piefedGroupID+"/activities/accept/late", piefedGroupID, followID)
			},
			wantSkip: "accept for a community that rejected the follow: " + piefedGroupID,
		},
		{
			name: "an Announce of a Page",
			deliver: func(t *testing.T, h *harness, group *remoteActor, _ string) string {
				announce := h.deliverPiefed(t, group, "in_announce_create_page_link.json")
				return announce["id"].(string)
			},
			wantSkip: "announce from unfollowed community " + piefedGroupID,
			verify: func(t *testing.T, h *harness) {
				_, err := h.objects.GetByAPID(ctx, piefedLinkPost)
				assert.True(t, errors.IsNotFound(err), "nothing is materialized; got %v", err)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			var followID string
			group := subscribePiefed(t, h, leaveFollowPending(&followID))
			require.NoError(t, h.communities.SetFollowState(ctx, piefedGroupID, store.FollowStateRejected))

			id := tc.deliver(t, h, group, followID)

			requireSkipped(t, h, id, tc.wantSkip)
			assert.Equal(t, store.FollowStateRejected, h.followStateOf(piefedGroupID))
			assert.Equal(t, 0, h.backfills.count(), "a rejected community is never backfilled")
			if tc.verify != nil {
				tc.verify(t, h)
			}
		})
	}
}

// TestLateAcceptOfTheFinalFollowRecoversAGaveUpCommunity: a gave_up row still
// records the final Follow it sent. PieFed and PyLova queue inbox POSTs, so
// that Follow's Accept can arrive after the retrier gave up: it records the
// membership the peer now holds and backfills once. An Accept of any other
// Follow is not for the membership the peer holds and is skipped.
func TestLateAcceptOfTheFinalFollowRecoversAGaveUpCommunity(t *testing.T) {
	ctx := context.Background()
	const acceptID = rejectGroupID + "/activities/accept/late"
	for _, tc := range []struct {
		name          string
		matching      bool
		wantState     store.FollowState
		wantBackfills int
	}{
		{name: "the final Follow's Accept", matching: true,
			wantState: store.FollowStateAccepted, wantBackfills: 1},
		{name: "another Follow's Accept", matching: false,
			wantState: store.FollowStateGaveUp, wantBackfills: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			group, followID := h.subscribePendingReject(t)
			require.NoError(t, h.communities.SetFollowState(ctx, rejectGroupID, store.FollowStateGaveUp))
			community, err := h.communities.GetByAPGroupID(ctx, rejectGroupID)
			require.NoError(t, err)
			require.Equal(t, followID, community.FollowActivityID, "precondition: gave_up keeps the final Follow id")

			innerID := withdrawnFollowID
			if tc.matching {
				innerID = followID
			}
			h.deliverFollowResponse(t, group, "Accept", acceptID, rejectGroupID, innerID)

			h.requireProcessed(t, acceptID)
			assert.Equal(t, tc.wantState, h.followStateOf(rejectGroupID))
			assert.Equal(t, tc.wantBackfills, h.backfills.count())
			if !tc.matching {
				assert.NotEmpty(t, skipReasonFor(t, h, acceptID, ""), "another Follow's Accept is skipped")
			}
		})
	}
}

// unsubscribeOnRead is the handler's communities store with a hook: the first
// read of groupID returns the row as it was, but only after unsubscribe has
// run to completion. handleAccept then acts on a pending snapshot of a row an
// unsubscribe has since cleared.
type unsubscribeOnRead struct {
	store.Communities

	groupID     string
	once        sync.Once
	snapshot    store.FollowState
	unsubscribe func()
}

func (c *unsubscribeOnRead) GetByAPGroupID(ctx context.Context, apGroupID string) (*store.Community, error) {
	community, err := c.Communities.GetByAPGroupID(ctx, apGroupID)
	if err == nil && apGroupID == c.groupID {
		c.once.Do(func() {
			c.snapshot = community.FollowState
			c.unsubscribe()
		})
	}
	return community, err
}

// TestAcceptRacingAnUnsubscribeLeavesTheCommunityUnfollowed: an Accept whose
// handler read the row pending while an operator's unsubscribe committed
// before the accept's write must not re-subscribe us: the write is a
// compare-and-set on the pending state, so the row stays none and nothing is
// backfilled. Guard: this holds on the base (chunk 07); it stays because
// chunk 30 widens AcceptFollow's WHERE to gave_up.
func TestAcceptRacingAnUnsubscribeLeavesTheCommunityUnfollowed(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	group, followID := h.subscribePendingReject(t)

	hooked := &unsubscribeOnRead{
		Communities: h.communities,
		groupID:     rejectGroupID,
		unsubscribe: func() {
			rec := h.adminRequest(http.MethodDelete, "/admin/communities",
				map[string]any{"community": rejectGroupID})
			require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		},
	}
	h.handler.communities = hooked

	const acceptID = rejectGroupID + "/activities/accept/racing"
	h.deliverFollowResponse(t, group, "Accept", acceptID, rejectGroupID, followID)

	require.Equal(t, store.FollowStatePending, hooked.snapshot,
		"the hook ran: the accept read the row pending before the unsubscribe")
	community, err := h.communities.GetByAPGroupID(ctx, rejectGroupID)
	require.NoError(t, err)
	assert.Equal(t, store.FollowStateNone, community.FollowState, "the unsubscribe wins")
	assert.Equal(t, 0, h.backfills.count(), "nothing is backfilled")
	h.requireProcessed(t, acceptID)
}
