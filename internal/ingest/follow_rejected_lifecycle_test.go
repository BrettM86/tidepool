package ingest

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/store"
)

// The lifecycle of the `rejected` and `gave_up` follow states (chunk 30)
// outside the inbound handlers: the reconciler, the admin API, the follow
// retrier and a community removal. A rejected community refused our Follow
// (Lemmy following/reject.rs:23-33, PieFed routes.py:920-940, PyLova
// routes.py:903-921) and a gave_up one never answered the final retried
// Follow; neither is followed again until the operator asks.

// gaveUpGroupID is a second community, for the tests that need one row in
// each new state.
const gaveUpGroupID = "https://lemmy.world/c/gaveuptest"

// backdateFollowRequest moves groupIRI's follow_requested_at two hours back,
// past the test retriers' one-hour threshold.
func (h *harness) backdateFollowRequest(t *testing.T, groupIRI string) {
	t.Helper()
	_, err := h.db.ExecContext(context.Background(), `
		UPDATE communities SET follow_requested_at = NOW() - INTERVAL '2 hours'
		WHERE ap_group_id = $1`, groupIRI)
	require.NoError(t, err)
}

// typesSince is the activity type of every POST the fake inbox received after
// mark, in order.
func (h *harness) typesSince(t *testing.T, mark int) []string {
	t.Helper()
	h.mu.Lock()
	delivered := slices.Clone(h.inboxLog[mark:])
	h.mu.Unlock()
	return activityTypes(t, delivered)
}

// TestSweep_RejectedAndGaveUpCommunitiesAreNotFollowedAgain: a community that
// rejected our Follow, or whose final Follow went unanswered, is tracked: the
// follow list still wanting it, by an explicit entry or through its instance's
// listing, does not make the reconciler follow it again, sweep after sweep.
func TestSweep_RejectedAndGaveUpCommunitiesAreNotFollowedAgain(t *testing.T) {
	const refusedID = "https://lemmy.world/c/refused"
	for _, tc := range []struct {
		name  string
		state store.FollowState
		// listed reaches the community through the lemmy.world listing
		// instead of an explicit entry.
		listed bool
	}{
		{name: "rejected, explicit entry", state: store.FollowStateRejected},
		{name: "rejected, instance listing", state: store.FollowStateRejected, listed: true},
		{name: "gave_up, explicit entry", state: store.FollowStateGaveUp},
		{name: "gave_up, instance listing", state: store.FollowStateGaveUp, listed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			followList := "communities:\n  - \"" + refusedID + "\"\n"
			if tc.listed {
				followList = instanceFollowList(lemmyFixtureHost)
			}
			rig := newInstanceRig(t, h, followList, instanceRigOptions{})
			if tc.listed {
				rig.addCommunity(lemmyFixtureHost, "refused")
			} else {
				rig.serveGroup(refusedID, nil)
			}
			rig.track(tc.state, false, refusedID)
			mark := rig.deliveryCount()

			for sweep := 1; sweep <= 2; sweep++ {
				result := rig.sweep()

				assert.Empty(t, result.Subscribed, "sweep %d subscribes nothing", sweep)
				assert.Empty(t, result.Unsubscribed, "sweep %d unsubscribes nothing", sweep)
				assert.Empty(t, result.Failed, "sweep %d", sweep)
				follows, undos := rig.deliveredSince(mark)
				assert.Empty(t, follows, "sweep %d sends the community no Follow", sweep)
				assert.Empty(t, undos, "sweep %d", sweep)
				assert.Equal(t, tc.state, rig.followState(refusedID), "sweep %d keeps the state", sweep)
			}
		})
	}
}

// TestSweep_RemovedEntryUnsubscribesARejectedCommunity: a rejected community
// is tracked, so once the follow list stops naming it the sweep unsubscribes
// it like any other extra and it reads none.
func TestSweep_RemovedEntryUnsubscribesARejectedCommunity(t *testing.T) {
	const refusedID = "https://lemmy.world/c/refused"
	h := newHarness(t)
	rig := newInstanceRig(t, h, "communities:\n  - \""+refusedID+"\"\n", instanceRigOptions{})
	rig.serveGroup(refusedID, nil)
	rig.track(store.FollowStateRejected, false, refusedID)
	result := rig.sweep()
	require.Empty(t, result.Subscribed)
	require.Equal(t, store.FollowStateRejected, rig.followState(refusedID))

	rig.writeFollowList("communities: []\n")
	result = rig.sweep()

	assert.Equal(t, []string{refusedID}, result.Unsubscribed)
	assert.Empty(t, result.Subscribed)
	assert.Equal(t, store.FollowStateNone, rig.followState(refusedID))
}

// TestAdminListShowsRejectedAndGaveUp: GET /admin/communities reports every
// community a Follow went to, including one that rejected it and one whose
// retries ran out, so the operator can see them.
func TestAdminListShowsRejectedAndGaveUp(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	h.subscribePendingReject(t)
	var gaveUpFollow string
	h.subscribeCommunityURL(gaveUpGroupID, "gaveuptest", leaveFollowPending(&gaveUpFollow))
	require.NoError(t, h.communities.SetFollowState(ctx, rejectGroupID, store.FollowStateRejected))
	require.NoError(t, h.communities.SetFollowState(ctx, gaveUpGroupID, store.FollowStateGaveUp))

	rec := h.adminRequest(http.MethodGet, "/admin/communities", nil)

	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var out struct {
		Communities []communityResponse `json:"communities"`
	}
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &out))
	states := map[string]string{}
	for _, community := range out.Communities {
		states[community.Community] = community.FollowState
	}
	assert.Equal(t, map[string]string{rejectGroupID: "rejected", gaveUpGroupID: "gave_up"}, states)
}

// TestAdminSubscribeRestartsARefusedOrExhaustedFollow: POST /admin/communities
// naming a rejected, a gave_up or an exhausted pending community sends one
// fresh Follow (a gave_up or exhausted pending row withdraws the old one with
// an Undo first, as every re-subscribe of a pending row does) and restarts the retry
// budget at attempt 1, so the retrier follows it up once the Follow is stale.
func TestAdminSubscribeRestartsARefusedOrExhaustedFollow(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name      string
		state     store.FollowState
		attempts  int
		wantTypes []string
	}{
		{name: "rejected", state: store.FollowStateRejected, attempts: 3, wantTypes: []string{"Follow"}},
		{name: "gave_up", state: store.FollowStateGaveUp, attempts: 5, wantTypes: []string{"Undo", "Follow"}},
		{name: "exhausted pending", state: store.FollowStatePending, attempts: 5, wantTypes: []string{"Undo", "Follow"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			h.subscribePendingReject(t)
			_, err := h.db.ExecContext(ctx, `
				UPDATE communities SET follow_state = $2, follow_attempts = $3 WHERE ap_group_id = $1`,
				rejectGroupID, string(tc.state), tc.attempts)
			require.NoError(t, err)
			community, err := h.communities.GetByAPGroupID(ctx, rejectGroupID)
			require.NoError(t, err)
			require.NotNil(t, community.FollowRequestedAt, "precondition: a Follow was sent")
			mark := h.deliveryCount()

			rec := h.adminRequest(http.MethodPost, "/admin/communities",
				map[string]any{"community": rejectGroupID})

			require.Equal(t, http.StatusAccepted, rec.Code, rec.Body.String())
			var body communityResponse
			require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body))
			assert.Equal(t, "pending", body.FollowState)
			assert.Equal(t, tc.wantTypes, h.typesSince(t, mark), "what the subscribe sent")
			community, err = h.communities.GetByAPGroupID(ctx, rejectGroupID)
			require.NoError(t, err)
			assert.Equal(t, store.FollowStatePending, community.FollowState)
			assert.Equal(t, 1, community.FollowAttempts, "the subscribe restarts the retry budget")

			h.backdateFollowRequest(t, rejectGroupID)
			claimed, err := h.communities.ClaimStalePendingFollows(ctx, time.Now().Add(-time.Hour), 5)
			require.NoError(t, err)
			require.Len(t, claimed, 1, "the retrier claims the row once its Follow is stale")
			assert.Equal(t, rejectGroupID, claimed[0].APGroupID)
		})
	}
}

// hasErrorNaming reports whether the slog text output holds an ERROR record
// whose message contains text and whose community attribute is community.
func hasErrorNaming(logs, text, community string) bool {
	for _, line := range strings.Split(logs, "\n") {
		if strings.Contains(line, " level=ERROR ") && strings.Contains(line, text) &&
			strings.Contains(line+" ", " community="+community+" ") {
			return true
		}
	}
	return false
}

// TestFollowRetrierGivesUpAfterTheFinalFollow: with a budget of three the
// retrier sends Undo then the final Follow. While that Follow is younger than
// the threshold the row stays pending (its Accept may still come); once it is
// stale the next sweep records gave_up with a loud Error naming the community,
// and later sweeps send nothing.
func TestFollowRetrierGivesUpAfterTheFinalFollow(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	h.subscribePendingReject(t)
	logs := &syncBuffer{}
	retrier, err := NewFollowRetrier(FollowRetrierOptions{
		Client:      h.client,
		Communities: h.communities,
		Service:     h.service,
		Logger:      slog.New(slog.NewTextHandler(logs, nil)),
		ResendAfter: time.Hour,
		MaxAttempts: 3,
	})
	require.NoError(t, err)
	mark := h.deliveryCount()
	h.backdateFollowRequest(t, rejectGroupID)
	retrier.Sweep(ctx) // attempt 2: Undo
	h.backdateFollowRequest(t, rejectGroupID)
	retrier.Sweep(ctx) // attempt 3: the final Follow
	require.Equal(t, []string{"Undo", "Follow"}, h.typesSince(t, mark))
	mark = h.deliveryCount()

	retrier.Sweep(ctx)

	assert.Equal(t, store.FollowStatePending, h.followStateOf(rejectGroupID),
		"the final Follow is younger than the threshold: its Accept may still come")
	assert.False(t, hasErrorNaming(logs.String(), "gave up", rejectGroupID), "logs:\n%s", logs.String())

	h.backdateFollowRequest(t, rejectGroupID)
	retrier.Sweep(ctx)

	community, err := h.communities.GetByAPGroupID(ctx, rejectGroupID)
	require.NoError(t, err)
	assert.Equal(t, store.FollowStateGaveUp, community.FollowState, "the stale final Follow is given up")
	assert.Equal(t, 3, community.FollowAttempts, "the attempt count is kept")
	assert.True(t, hasErrorNaming(logs.String(), "gave up", rejectGroupID),
		"giving up logs an Error naming the community; logs:\n%s", logs.String())

	h.backdateFollowRequest(t, rejectGroupID)
	retrier.Sweep(ctx)
	retrier.Sweep(ctx)

	assert.Empty(t, h.typesSince(t, mark), "nothing is sent to a community the retrier gave up on")
	assert.Equal(t, store.FollowStateGaveUp, h.followStateOf(rejectGroupID))
}

// TestCommunityRemoval_RejectedCommunity: a Coves !takedown on a community
// that rejected our Follow records the removal (with the state it found) but
// has no Follow to withdraw, so it owes and sends no Undo{Follow} and leaves
// the state rejected; its negation has nothing to restore and follows nothing.
func TestCommunityRemoval_RejectedCommunity(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	h.subscribeCommunityURL(removedGroupID, removedUsername)
	require.NoError(t, h.communities.SetFollowState(ctx, removedGroupID, store.FollowStateRejected))
	communityDID := h.communityDID(removedGroupID)
	committer := newCommunityLabelCommitter(t, h, h.admin)
	retrier := h.newTestFollowRetrier(h.client)
	mark := h.deliveryCount()

	committer.removeCommunity(t, communityDID)
	retrier.Sweep(ctx)

	follows, undos := h.deliveredSince(mark)
	assert.Empty(t, follows)
	assert.Empty(t, undos, "a rejected community has no Follow to withdraw")
	assert.Equal(t, store.FollowStateRejected, h.followStateOf(removedGroupID))
	var atRemoval string
	var unfollowOwed bool
	require.NoError(t, h.db.QueryRowContext(ctx, `
		SELECT follow_state_at_removal, unfollow_owed_at IS NOT NULL FROM community_removal_suppressions
		WHERE community_did = $1 AND cleared_at IS NULL`, communityDID).Scan(&atRemoval, &unfollowOwed))
	assert.Equal(t, "rejected", atRemoval)
	assert.False(t, unfollowOwed, "no Undo{Follow} is owed")

	committer.restoreCommunity(t, communityDID)
	retrier.Sweep(ctx)

	follows, undos = h.deliveredSince(mark)
	assert.Empty(t, follows, "the negation does not follow a community that rejected us")
	assert.Empty(t, undos)
	assert.Equal(t, store.FollowStateRejected, h.followStateOf(removedGroupID))
}

// TestOwedUndoFollowOfARejectedCommunityLeavesItRejected: a removal's
// Undo{Follow} failed and is still owed when the removal is negated and the
// community, followed again, rejects us. The retrier still sends the owed
// Undo{Follow} (no Follow of ours stands for it to undo) and completes it,
// and completing it must not re-pend the community with a Follow owed: it
// stays rejected and is never sent a Follow.
func TestOwedUndoFollowOfARejectedCommunityLeavesItRejected(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	_, communityDID, committer := removeWithFailedUndo(t, h)
	committer.restoreCommunity(t, communityDID)
	require.NoError(t, h.communities.SetFollowState(ctx, removedGroupID, store.FollowStateRejected))
	retrier := h.newTestFollowRetrier(h.client)
	mark := h.deliveryCount()

	retrier.Sweep(ctx)

	follows, undos := h.deliveredSince(mark)
	assert.Empty(t, follows)
	assert.Equal(t, []string{removedGroupID}, undos, "the owed Undo{Follow} is sent")
	owed, err := h.communities.(store.CommunityRemovals).ListOwedUnfollows(ctx)
	require.NoError(t, err)
	assert.Empty(t, owed, "the owed Undo{Follow} is completed")
	assert.Equal(t, store.FollowStateRejected, h.followStateOf(removedGroupID))

	h.backdateFollowRequest(t, removedGroupID)
	retrier.Sweep(ctx)

	follows, undos = h.deliveredSince(mark)
	assert.Empty(t, follows, "a stale sweep sends the rejected community no Follow")
	assert.Equal(t, []string{removedGroupID}, undos)
	assert.Equal(t, store.FollowStateRejected, h.followStateOf(removedGroupID))
}
