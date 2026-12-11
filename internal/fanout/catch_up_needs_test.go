package fanout

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/store"
)

// A restored subject whose catch-up Update is not sent for a reason a
// retry does not change (here its stored record is not the accepted
// version) is not recorded update_owed just because another subject of the
// same round needs a persona or a fetch: only its own need keeps it owed.
func TestFanoutRestore_CatchUpUpdateOwedOnlyForItsOwnNeed(t *testing.T) {
	ctx := context.Background()
	w := newFanoutWorld(t)
	svc := w.newService(t, atClock(fanNow))
	announcePost(t, svc, fanPostRKey, fanPostURI)
	comment(t, svc, fanCommenterDID, "create", fanCommentRKey, fanCIDA,
		commentRecord(fanPostURI, fanPostURI, "first words"))

	state, err := w.hosted.GetFederationState(ctx, fanGroupDID)
	require.NoError(t, err)
	tx, err := w.db.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	next, err := svc.states.GetTx(ctx, tx, fanGroupDID, fanCommentURI)
	require.NoError(t, err)
	require.NotNil(t, next)
	next.AcceptedCID, next.LastAnnouncedCID, next.RecordCID = fanCIDB, fanCIDA, fanCIDA

	round := &replayRound{needs: map[string]*need{fanPostURI: {actorDID: fanAuthorDID, needActor: true}}}
	require.NoError(t, svc.catchUpRestoreTx(ctx, tx, state.Community, next, true, round))
	assert.Empty(t, next.UnsentTransition, "another subject's need does not keep this one's Update owed")
	assert.True(t, round.updateRefused(fanCommentURI), "the Update is refused for good")
}

// An Update owed of a post Coves no longer accepts (held) cannot be sent
// until the post is accepted again, so it does not make RetryOwed revisit
// its Group on every pass. Re-accepted, it is owed again and sent.
func TestFanoutResume_HeldPostsOwedUpdateIsNotRetried(t *testing.T) {
	ctx := context.Background()
	w := newFanoutWorld(t)
	svc := w.newService(t, atClock(fanNow))
	authorPost(t, svc, "create", fanPostRKey, fanCIDA, "first title")
	accept(t, svc, "create", fanPostURI, fanCIDA)
	freezeGroup(t, w)
	authorPost(t, svc, "update", fanPostRKey, fanCIDB, "edited while frozen")
	accept(t, svc, "update", fanPostURI, fanCIDB)
	accept(t, svc, "delete", fanPostURI, "")
	resumeGroup(t, w)
	state := announceState(t, w.db, fanPostURI)
	require.Equal(t, "held", state.State, "setup: the post is held")
	require.Equal(t, store.UnsentUpdateOwed, state.UnsentTransition, "setup: its Update is owed")

	groups, err := store.FederatingGroupsWithOwedTransitions(ctx, w.db, "", 10)
	require.NoError(t, err)
	assert.Empty(t, groups, "a held post's owed Update is not retried")

	accept(t, svc, "create", fanPostURI, fanCIDB)
	groups, err = store.FederatingGroupsWithOwedTransitions(ctx, w.db, "", 10)
	require.NoError(t, err)
	if len(groups) > 0 {
		require.NoError(t, svc.RetryOwed(ctx, DefaultOwedRetryLimits))
	}
	assert.Empty(t, announceState(t, w.db, fanPostURI).UnsentTransition, "re-accepted, the Update is sent")
}

// RetryOwed forgets the backoff and cursor of a Group's needs once the
// Group's replay has none left, and of every Group once nothing is owed.
func TestFanoutResume_RetryForgetsTheBackoffOfClearedNeeds(t *testing.T) {
	ctx := context.Background()
	w := newFanoutWorld(t)
	svc := w.newService(t, atClock(fanNow))
	announcePost(t, svc, fanPostRKey, fanPostURI)
	const otherGroup = "did:plc:fanoutgroupgone00000000001"
	seed := func() {
		svc.owedNeedBackoff[fanGroupDID+" "+fanPostURI] = owedNeedBackoff{tries: 1, next: fanNow}
		svc.owedNeedCursor[fanGroupDID] = fanPostURI
		svc.owedNeedBackoff[otherGroup+" "+fanPostURI] = owedNeedBackoff{tries: 1, next: fanNow}
		svc.owedNeedCursor[otherGroup] = fanPostURI
	}

	seed()
	require.NoError(t, svc.retryOwedGroup(ctx, &owedRetryPass{budget: ctx, prepares: 1,
		failedHosts: map[string]bool{}, hosts: map[string]string{}}, fanGroupDID))
	assert.NotContains(t, svc.owedNeedBackoff, fanGroupDID+" "+fanPostURI, "a Group with no needs left keeps no backoff")
	assert.NotContains(t, svc.owedNeedCursor, fanGroupDID)
	assert.Contains(t, svc.owedNeedBackoff, otherGroup+" "+fanPostURI, "another Group's backoff is its own")

	seed()
	require.NoError(t, svc.RetryOwed(ctx, DefaultOwedRetryLimits))
	assert.Empty(t, svc.owedNeedBackoff, "nothing owed anywhere: no backoff is kept")
	assert.Empty(t, svc.owedNeedCursor)
}
