package ingest

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/fanout"
	"tidepool/internal/outbound"
	"tidepool/internal/store"
)

// switchedOffWorker is newReannounceWorker with the native community
// federation switch off: it cancels every Group delivery at its claim.
func switchedOffWorker(t *testing.T, w *groupFollowWorld) *outbound.Worker {
	t.Helper()
	worker, err := outbound.NewWorker(outbound.WorkerOptions{
		DB:                w.h.db,
		Actors:            store.NewAPActors(w.h.db),
		Objects:           store.NewOutboundObjects(w.h.db),
		Signers:           w.personas,
		Inboxes:           outbound.NewInboxResolver(w.h.client, time.Minute),
		Sender:            w.h.client,
		Lease:             time.Minute,
		HostedCommunities: w.hosted,
		GroupFollowers:    store.NewGroupFollowers(w.h.db),
	})
	require.NoError(t, err)
	return worker
}

// I3 (final review r4): the Group's re-announce of a remote voter's Undo,
// cancelled at its claims while the switch was off, has no outbound_votes
// row to mark owed. Once the switch is back on, the owed-transition retry
// selects the Group and the follower inbox that is not on the voter's own
// host receives the Undo once.
func TestRetryOwedResendsARemoteVoteUndoCancelledWhileTheSwitchWasOff(t *testing.T) {
	w, aggregator := newReannounceWorld(t)
	h := w.h
	ctx := context.Background()
	withVoteRecords(t, h, aggregator)
	lemmyInbox := w.serveVerifyingInbox(t)
	lemmy2Inbox := w.serveVerifyingInboxAt(t, "lemmy2.test")
	worker := newReannounceWorker(t, w, nil)
	bob := lemmyTestUser(h, groupFollowBobID, "bob")
	likeID := "https://lemmy.test/activities/like/0d1e0000-0000-4000-8000-00000000b001"
	undoID := "https://lemmy.test/activities/undo/0d1e0000-0000-4000-8000-00000000b002"
	like := lemmy019Vote(likeID, "Like", groupFollowBobID, directPostObjectID, groupFollowActorID)
	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob, like))
	h.drain()
	drainDeliveries(t, ctx, worker)
	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob, directUndo(undoID, groupFollowBobID, like)))
	h.drain()
	require.Len(t, reannouncesOf(t, h.db, undoID), 1, "setup: the Group announces bob's Undo")

	drainDeliveries(t, ctx, switchedOffWorker(t, w))
	for _, inbox := range []*verifyingInbox{lemmyInbox, lemmy2Inbox} {
		_, bodies := inbox.received()
		require.Zero(t, announcesOfInner(bodies, undoID), "setup: the Undo is cancelled at its claims")
	}

	svc := newPostFanout(t, w)
	for range 2 {
		require.NoError(t, svc.RetryOwed(ctx, fanout.DefaultOwedRetryLimits))
		drainDeliveries(t, ctx, worker)
	}

	assertNothingReceived(t, lemmyInbox, "lemmy.test, bob's own host")
	_, lemmy2Bodies := lemmy2Inbox.received()
	assert.Equal(t, 1, announcesOfInner(lemmy2Bodies, undoID), "lemmy2.test receives the Undo once")
}

// setGroupWorldSwitch rebuilds the world's dispatcher and user inbox with
// the native community federation switch on or off.
func setGroupWorldSwitch(w *groupFollowWorld, on bool) {
	h := w.h
	extras := h.handlerExtras
	h.handlerExtras = func(options *HandlerOptions) {
		extras(options)
		options.NativeCommunityFederation = on
	}
	h.rebuildDispatch(h.mat, h.client, QueueOptions{MaxAttempts: 3})
	w.rebuildGroupInbox(func(options *InboxOptions) { options.NativeCommunityFederation = on })
}

// I4 (final review r4): a remote voter's direct Undo of a counted Like that
// reaches the Group while it does not federate (frozen, or the switch off)
// is retracted from the count at once, and the Group's re-announce of it is
// owed: the follower inbox that is not on the voter's own host receives it
// once when the Group federates again.
func TestDirectVoteUndoToANonFederatingGroupIsRetractedAndReannouncedOnResume(t *testing.T) {
	for _, tc := range []struct {
		name string
		// stop makes the Group not federate and returns the worker that
		// runs meanwhile.
		stop func(t *testing.T, w *groupFollowWorld) *outbound.Worker
		// resume makes it federate again, with svc's replay.
		resume func(t *testing.T, w *groupFollowWorld, svc *fanout.Service)
	}{
		{
			name: "frozen",
			stop: func(t *testing.T, w *groupFollowWorld) *outbound.Worker {
				freezeGroupFollowGroup(t, w)
				return newReannounceWorker(t, w, nil)
			},
			resume: func(t *testing.T, w *groupFollowWorld, svc *fanout.Service) {
				resumeGroupFollowGroup(t, w, svc)
			},
		},
		{
			name: "switch off",
			stop: func(t *testing.T, w *groupFollowWorld) *outbound.Worker {
				setGroupWorldSwitch(w, false)
				return switchedOffWorker(t, w)
			},
			resume: func(t *testing.T, w *groupFollowWorld, svc *fanout.Service) {
				setGroupWorldSwitch(w, true)
				require.NoError(t, svc.RetryOwed(context.Background(), fanout.DefaultOwedRetryLimits))
			},
		},
	} {
		// N5 (final review r5): the Undo names its vote embedded and typed
		// as Lemmy sends it, by bare id, or embedded untyped; each form is
		// resolved against the stored vote whatever the switch.
		for _, form := range []struct {
			name   string
			object func(like map[string]any) any
		}{
			{name: "embedded", object: func(like map[string]any) any { return like }},
			{name: "bare id", object: func(like map[string]any) any { return like["id"] }},
			{name: "untyped", object: func(like map[string]any) any {
				return map[string]any{"id": like["id"], "actor": like["actor"]}
			}},
		} {
			t.Run(tc.name+"/"+form.name, func(t *testing.T) {
				runDirectVoteUndoToANonFederatingGroup(t, tc.stop, tc.resume, form.object)
			})
		}
	}
}

// runDirectVoteUndoToANonFederatingGroup is one case of
// TestDirectVoteUndoToANonFederatingGroupIsRetractedAndReannouncedOnResume:
// the Undo's object is undoneObject(like).
func runDirectVoteUndoToANonFederatingGroup(t *testing.T,
	stop func(t *testing.T, w *groupFollowWorld) *outbound.Worker,
	resume func(t *testing.T, w *groupFollowWorld, svc *fanout.Service),
	undoneObject func(like map[string]any) any) {
	t.Helper()
	w, aggregator := newReannounceWorld(t)
	h := w.h
	ctx := context.Background()
	withVoteRecords(t, h, aggregator)
	lemmyInbox := w.serveVerifyingInbox(t)
	lemmy2Inbox := w.serveVerifyingInboxAt(t, "lemmy2.test")
	worker := newReannounceWorker(t, w, nil)
	bob := lemmyTestUser(h, groupFollowBobID, "bob")
	likeID := "https://lemmy.test/activities/like/0d1e0000-0000-4000-8000-00000000c001"
	undoID := "https://lemmy.test/activities/undo/0d1e0000-0000-4000-8000-00000000c002"
	like := lemmy019Vote(likeID, "Like", groupFollowBobID, directPostObjectID, groupFollowActorID)
	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob, like))
	h.drain()
	drainDeliveries(t, ctx, worker)
	require.Equal(t, [2]int{1, 0}, voteCounts(t, h, directPostObjectID), "setup: bob's Like is counted")

	stopped := stop(t, w)
	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob, directUndo(undoID, groupFollowBobID, undoneObject(like))))
	h.drain()
	assert.Equal(t, [2]int{0, 0}, voteCounts(t, h, directPostObjectID), "bob's Undo is retracted at once")
	drainDeliveries(t, ctx, stopped)
	for _, inbox := range []*verifyingInbox{lemmyInbox, lemmy2Inbox} {
		_, bodies := inbox.received()
		require.Zero(t, announcesOfInner(bodies, undoID), "nothing is sent while the Group does not federate")
	}

	svc := newPostFanout(t, w)
	resume(t, w, svc)
	drainDeliveries(t, ctx, worker)
	require.NoError(t, svc.RetryOwed(ctx, fanout.DefaultOwedRetryLimits))
	drainDeliveries(t, ctx, worker)

	assertNothingReceived(t, lemmyInbox, "lemmy.test, bob's own host")
	_, lemmy2Bodies := lemmy2Inbox.received()
	assert.Equal(t, 1, announcesOfInner(lemmy2Bodies, undoID), "lemmy2.test receives the Undo once")
}
