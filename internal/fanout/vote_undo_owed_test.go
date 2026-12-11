package fanout

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"tidepool/internal/outbound"
	"tidepool/internal/store"
)

// I3 (final review r4): a native voter's Undo that one follower took (which
// settled and deleted the vote row) and whose delivery to the other was
// cancelled at its claim while the switch was off leaves no outbound_votes
// row to mark owed. Once the switch is back on, the owed-transition retry
// still selects the Group and the other follower receives the Undo once.
func TestRetryOwed_ResendsANativeVoteUndoCancelledWithNoVoteRow(t *testing.T) {
	ctx := context.Background()
	w := newFanoutWorld(t)
	on := w.newService(t, atClock(fanNow))
	inbox, client := w.serveFollowerInbox(t)
	worker := w.worker(t, client)
	announcePost(t, on, fanPostRKey, fanPostURI)
	vote(t, on, fanVoterDID, "create", fanVoteRKey, fanCIDA, fanPostURI, "up")
	runWorkerUntilIdle(t, worker)
	sentBefore := receivedInnerTypes(receivedAt(inbox.received(), "a.test/inbox"))

	vote(t, on, fanVoterDID, "delete", fanVoteRKey, "", fanPostURI, "")
	worked, err := worker.DeliverNext(ctx)
	require.NoError(t, err)
	require.True(t, worked, "setup: one follower takes the Undo")
	require.Nil(t, voteRow(t, w, fanVoteURI), "setup: the delivered Undo settled the vote row")
	off := w.worker(t, client, func(o *outbound.WorkerOptions) { o.NativeCommunityFederation = false })
	runWorkerUntilIdle(t, off)

	groups, err := store.FederatingGroupsWithOwedTransitions(ctx, w.db, "", 10)
	require.NoError(t, err)
	require.Equal(t, []string{fanGroupDID}, groups, "setup: the cancelled Undo leaves the Group owed")

	backOn := w.newService(t, atClock(fanNow))
	require.NoError(t, backOn.RetryOwed(ctx, DefaultOwedRetryLimits))
	groups, err = store.FederatingGroupsWithOwedTransitions(ctx, w.db, "", 10)
	require.NoError(t, err)
	require.Empty(t, groups, "the resend clears the Group's owed vote Undos, so it is not listed again")
	runWorkerUntilIdle(t, worker)
	requireInboxesReceived(t, inbox, append(sentBefore, "Undo"), "each follower receives the Undo")
	require.NoError(t, backOn.RetryOwed(ctx, DefaultOwedRetryLimits))
	runWorkerUntilIdle(t, worker)
	requireInboxesReceived(t, inbox, append(sentBefore, "Undo"), "and only once")
}
