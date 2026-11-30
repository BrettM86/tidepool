package ingest

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/store"
)

// A gave_up community's final Follow is still outstanding: PieFed and PyLova
// queue inbox POSTs, so the peer may hold us as a follower although its Accept
// never reached us, and a late Accept of that Follow recovers the row. A
// removal and the deferred-item sweep treat it so.

// setGaveUp records apGroupID gave_up, keeping its follow bookkeeping
// (follow_activity_id included), as the retrier does when it gives up.
func (h *harness) setGaveUp(t *testing.T, apGroupID string) {
	t.Helper()
	_, err := h.db.ExecContext(context.Background(), `
		UPDATE communities SET follow_state = 'gave_up' WHERE ap_group_id = $1`, apGroupID)
	require.NoError(t, err)
}

// TestCommunityRemoval_GaveUpCommunityIsUnfollowed: a !takedown of a gave_up
// community withdraws the membership its final Follow may hold: it records
// gave_up as the state at removal, sets none and sends Undo{Follow}. The
// negation does not follow it again (it records gave_up again, not pending),
// and a late Accept of the Follow the Undo{Follow} withdrew does not record it
// accepted.
func TestCommunityRemoval_GaveUpCommunityIsUnfollowed(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	group := h.subscribeCommunityURL(removedGroupID, removedUsername)
	finalFollowID := h.latestFollowID(removedGroupID)
	h.setGaveUp(t, removedGroupID)
	communityDID := h.communityDID(removedGroupID)
	committer := newCommunityLabelCommitter(t, h, h.admin)
	retrier := h.newTestFollowRetrier(h.client)
	mark := h.deliveryCount()

	committer.removeCommunity(t, communityDID)
	retrier.Sweep(ctx)

	follows, undos := h.deliveredSince(mark)
	assert.Empty(t, follows)
	assert.Equal(t, []string{removedGroupID}, undos, "the removal withdraws the gave_up Follow's membership")
	assert.Equal(t, store.FollowStateNone, h.followStateOf(removedGroupID))
	var atRemoval string
	var unfollowOwed bool
	require.NoError(t, h.db.QueryRowContext(ctx, `
		SELECT follow_state_at_removal, unfollow_owed_at IS NOT NULL FROM community_removal_suppressions
		WHERE community_did = $1 AND cleared_at IS NULL`, communityDID).Scan(&atRemoval, &unfollowOwed))
	assert.Equal(t, "gave_up", atRemoval)
	assert.False(t, unfollowOwed, "the delivered Undo{Follow} is no longer owed")

	committer.restoreCommunity(t, communityDID)
	retrier.Sweep(ctx)

	follows, undos = h.deliveredSince(mark)
	assert.Empty(t, follows, "the negation does not follow a community whose retries ran out")
	assert.Equal(t, []string{removedGroupID}, undos)
	assert.Equal(t, store.FollowStateGaveUp, h.followStateOf(removedGroupID),
		"the negation records the community gave_up again")

	h.deliverFollowResponse(t, group, "Accept", removedGroupID+"/activities/accept/late", removedGroupID, finalFollowID)

	assert.Equal(t, store.FollowStateGaveUp, h.followStateOf(removedGroupID),
		"a late Accept of the withdrawn Follow does not record the community accepted")
}

// TestCommunityRemoval_NegatedGaveUpCommunityIsNotRefollowedByTheReconciler:
// the negation of a gave_up community's removal records it gave_up again, with
// no Follow outstanding, so a reconcile sweep of a follow list that names it
// treats it as tracked and sends no Follow (gave_up waits for an operator
// subscribe), and a late Accept of the withdrawn Follow does not match it.
func TestCommunityRemoval_NegatedGaveUpCommunityIsNotRefollowedByTheReconciler(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	group := h.subscribeCommunityURL(removedGroupID, removedUsername)
	finalFollowID := h.latestFollowID(removedGroupID)
	h.setGaveUp(t, removedGroupID)
	communityDID := h.communityDID(removedGroupID)
	committer := newCommunityLabelCommitter(t, h, h.admin)
	committer.removeCommunity(t, communityDID)
	committer.restoreCommunity(t, communityDID)
	rec := h.newReconciler(writeFollowList(t, `
communities:
  - "`+removedGroupID+`"
`))
	mark := h.deliveryCount()

	result, err := rec.Sweep(ctx)

	require.NoError(t, err)
	assert.Empty(t, result.Subscribed)
	follows, _ := h.deliveredSince(mark)
	assert.Empty(t, follows, "the reconciler does not re-follow a community whose retries ran out")
	community, err := h.communities.GetByAPGroupID(ctx, removedGroupID)
	require.NoError(t, err)
	assert.Equal(t, store.FollowStateGaveUp, community.FollowState)
	assert.Empty(t, community.FollowActivityID, "no Follow is outstanding")

	h.deliverFollowResponse(t, group, "Accept", removedGroupID+"/activities/accept/late", removedGroupID, finalFollowID)

	assert.Equal(t, store.FollowStateGaveUp, h.followStateOf(removedGroupID),
		"a late Accept of the withdrawn Follow does not record the community accepted")
}

// TestBackfillRetryDeferred_GaveUpCommunityItemWaitsForALateAccept: a deferred
// item of a gave_up community is kept unfetched (the final Follow may still be
// accepted), and once a late Accept of that Follow recovers the row the next
// sweep lands it.
func TestBackfillRetryDeferred_GaveUpCommunityItemWaitsForALateAccept(t *testing.T) {
	const (
		servedIRI  = "https://y.example/post/deferred-gave-up"
		servedPath = "/post/deferred-gave-up"
		authorIRI  = "https://y.example/u/deferred"
	)
	h := newHarness(t)
	ctx := context.Background()
	group := h.subscribeTechnology()
	finalFollowID := h.latestFollowID(groupID)
	h.serveObject("/u/deferred", person(authorIRI, "deferred", nil))
	h.serveObject(servedPath, map[string]any{
		"id":           servedIRI,
		"type":         "Page",
		"attributedTo": authorIRI,
		"audience":     groupID,
		"to":           []any{groupID, ap.PublicAudience},
		"name":         "a post deferred before the follow gave up",
		"content":      "<p>deferred</p>",
		"published":    "2026-11-07T09:00:00.000000Z",
	})
	row := store.DeferredItem{
		ObjectIRI: servedIRI, CommunityAPID: groupID, CommunityDID: h.communityDID(groupID),
		Host: "y.example", ObjectType: "Page", Attempts: 0,
		CreatedAt:   time.Date(2026, 11, 5, 12, 0, 0, 0, time.UTC),
		NextRetryAt: time.Date(2026, 11, 8, 12, 0, 0, 0, time.UTC),
	}
	require.NoError(t, store.NewDeferredBackfillItems(h.db).DeferItem(ctx, row))
	h.setGaveUp(t, groupID)
	rig := newUnreachableRig(t, h, nil, nil)

	require.NoError(t, rig.backfill.RetryDeferred(ctx, 50))

	kept := row
	kept.NextRetryAt = time.Date(2026, 11, 12, 12, 0, 0, 0, time.UTC)
	assert.Equal(t, []store.DeferredItem{kept}, deferredRows(t, h),
		"the gave_up community's item is kept and moved to its next retry")
	assert.Equal(t, 0, h.hitCount(servedPath), "the item is not fetched while the follow is unanswered")
	requireNotMaterialized(t, h, servedIRI)

	h.deliverFollowResponse(t, group, "Accept", groupID+"/activities/accept/late", groupID, finalFollowID)
	require.Equal(t, store.FollowStateAccepted, h.followStateOf(groupID), "the late Accept recovers the row")
	rig.backfill.now = func() time.Time { return kept.NextRetryAt }

	require.NoError(t, rig.backfill.RetryDeferred(ctx, 50))

	assert.Empty(t, deferredRows(t, h), "the landed item's row goes")
	_, err := h.objects.GetByAPID(ctx, servedIRI)
	assert.NoError(t, err, "the deferred item lands after the late Accept")
}

// TestBackfillRetryDeferred_RejectedCommunityItemIsDropped: a deferred item of
// a community that rejected our Follow is dropped unfetched, with its own
// reason.
func TestBackfillRetryDeferred_RejectedCommunityItemIsDropped(t *testing.T) {
	const servedIRI = "https://y.example/post/deferred-rejected"
	h := newHarness(t)
	ctx := context.Background()
	h.subscribeTechnology()
	row := store.DeferredItem{
		ObjectIRI: servedIRI, CommunityAPID: groupID, CommunityDID: h.communityDID(groupID),
		Host: "y.example", ObjectType: "Page", Attempts: 0,
		CreatedAt:   time.Date(2026, 11, 5, 12, 0, 0, 0, time.UTC),
		NextRetryAt: time.Date(2026, 11, 8, 12, 0, 0, 0, time.UTC),
	}
	require.NoError(t, store.NewDeferredBackfillItems(h.db).DeferItem(ctx, row))
	require.NoError(t, h.communities.SetFollowState(ctx, groupID, store.FollowStateRejected))
	rig := newUnreachableRig(t, h, nil, nil)

	require.NoError(t, rig.backfill.RetryDeferred(ctx, 50))

	assert.Empty(t, deferredRows(t, h))
	assert.Equal(t, []string{"INFO"},
		logLevels(h.logs.String(), "backfill deferred item dropped", "reason=community_rejected"))
}
