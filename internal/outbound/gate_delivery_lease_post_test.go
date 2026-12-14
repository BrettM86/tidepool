package outbound

import (
	"context"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/hostgate"
	"tidepool/internal/store"
)

// Review findings 3 and 4 (lease at the POST): the worker's clock is checked
// against the claim's lease immediately before every POST, after the last
// read or wait that can block, and an initial POST's claim that lapsed
// unsent hands its attempt back with a fenced ReleaseParked, due at once.

// claimTokenOf is activityID's delivery to inbox's stored claimed_until; it
// fails the test when the row is not claimed.
func (g *gateDeliveryWorld) claimTokenOf(t *testing.T, activityID, inbox string) time.Time {
	t.Helper()
	d := g.h.delivery(t, activityID, inbox)
	require.NotNil(t, d.ClaimedUntil, "%s to %s is claimed", activityID, inbox)
	return *d.ClaimedUntil
}

// lapseOnFirstGrant has the gate's first Delivery turn granted on host run
// lapse once the grant is reported, before the worker goes on.
func (g *gateDeliveryWorld) lapseOnFirstGrant(t *testing.T, host string, lapse func()) {
	t.Helper()
	g.lapseOnGrant(t, host, 1, lapse)
}

// lapseOnGrant has the n-th Delivery turn granted on host run lapse once the
// grant is reported, and rebuilds the worker on that gate.
func (g *gateDeliveryWorld) lapseOnGrant(t *testing.T, host string, n int32, lapse func()) {
	t.Helper()
	var grants atomic.Int32
	g.gate = g.newGate(t, func(o *hostgate.Options) {
		record := o.Observe
		o.Observe = func(ev hostgate.TurnEvent) {
			record(ev)
			if ev.Done || ev.Host != host || ev.Class != hostgate.Delivery {
				return
			}
			if grants.Add(1) == n {
				lapse()
			}
		}
	})
}

// assertRefundedDueNow checks activityID's delivery to inbox was released
// attempt-neutral by its lapsed claim: pending, attempts as stored before the
// claim, no lease left, and due at once on the worker's clock.
func (g *gateDeliveryWorld) assertRefundedDueNow(t *testing.T, activityID, inbox string, attempts int) {
	t.Helper()
	d := g.h.delivery(t, activityID, inbox)
	assert.Equal(t, store.DeliveryStatePending, d.State, "%s: still pending", activityID)
	assert.Equal(t, attempts, d.Attempts, "%s: the lapsed claim's attempt is handed back (nothing was sent)", activityID)
	assert.Nil(t, d.ClaimedUntil, "%s: the lapsed claim's lease is cleared, so its next claim counts no unanswered POST", activityID)
	assert.False(t, d.NextAttemptAt.After(g.clock.Now()), "%s: next attempt %s is due at once (worker clock %s)",
		activityID, d.NextAttemptAt.UTC().Format(time.RFC3339Nano), g.clock.Now().UTC().Format(time.RFC3339Nano))
	assert.Zero(t, d.UnansweredPosts, "%s: no unanswered POST is recorded", activityID)
}

// assertReclaimCountsNoUnansweredPost claims the queue's next row at the
// worker's clock and checks it is activityID's delivery to inbox, charged
// one attempt over attempts and counting no unanswered POST.
func (g *gateDeliveryWorld) assertReclaimCountsNoUnansweredPost(t *testing.T, activityID, inbox string, attempts int) {
	t.Helper()
	next, err := store.NewOutboundDeliveries(g.h.conn).ClaimNextAt(context.Background(), g.clock.Now(), time.Minute)
	require.NoError(t, err)
	require.NotNil(t, next, "the refunded row is claimable at once")
	assert.Equal(t, activityID, next.ActivityID)
	assert.Equal(t, inbox, next.TargetInbox)
	assert.Equal(t, attempts+1, next.Attempts, "the reclaim charges exactly one attempt")
	assert.Zero(t, next.UnansweredPosts, "the reclaim counts no unanswered POST: the lapsed claim sent nothing")
}

// expiringRerouteReads is the deliveries store with RerouteReasonClaimed
// (cancelledBeforePost's final moderation read) running afterRead once the
// read returns: a read that finishes after the lease, its token unchanged.
type expiringRerouteReads struct {
	store.OutboundDeliveries
	afterRead func(claimToken time.Time)
}

func (d expiringRerouteReads) RerouteReasonClaimed(ctx context.Context, activityID, targetInbox string,
	claimToken time.Time) (string, bool, error) {
	reason, held, err := d.OutboundDeliveries.RerouteReasonClaimed(ctx, activityID, targetInbox, claimToken)
	d.afterRead(claimToken)
	return reason, held, err
}

// Finding 3: a moderation delivery's final reroute read (cancelledBeforePost)
// returns after the claim's lease lapsed on the worker's clock, its token
// still on the row. No POST starts from the lapsed claim, its Delivery turn
// is Done Local, and (finding 4) the row is released attempt-neutral and due
// at once, so its next claim counts no unanswered POST.
func TestGateDelivery_LeaseLapsedDuringTheModerationReadSendsNothing(t *testing.T) {
	const host = "lease-moderation.example"
	g := newGateDeliveryWorld(t, host)
	var reads atomic.Int32
	g.w = g.gateWorker(t, g.gate, func(o *WorkerOptions) {
		o.Deliveries = expiringRerouteReads{
			OutboundDeliveries: store.NewOutboundDeliveries(g.h.conn),
			afterRead: func(claimToken time.Time) {
				reads.Add(1)
				g.clock.ns.Store(claimToken.Add(time.Second).UnixNano())
			},
		}
	})
	inbox := followInboxes(t, g.h, host, 1)[0]
	id := g.seedModeratorRemoval(t, "lease-lapsed-read", inbox)

	_, err := deliverNextBounded(g.w)
	require.NoError(t, err)
	require.Equal(t, int32(1), reads.Load(), "the moderation delivery's reroute reason is reread before its POST")

	assert.Equal(t, 0, g.postsOf(id), "no POST from a claim whose lease lapsed during the moderation read")
	granted, done := g.turnsOn(host)
	assert.Equal(t, 1, granted, "one Delivery turn")
	assert.Equal(t, []hostgate.Outcome{hostgate.Local}, done, "the unused turn is Done Local, not as a send")
	g.assertRefundedDueNow(t, id, inbox, 0)
	g.assertReclaimCountsNoUnansweredPost(t, id, inbox, 0)
}

// Finding 3, rotation: the stored inbox answers 404 and re-resolves to an
// inbox on the same host; the claim's lease lapses on the worker's clock
// while the rotation's Gate.Wait grants its turn. No second POST starts from
// the lapsed claim, and that turn is Done Local.
func TestGateDelivery_LeaseLapsedDuringTheRotationWaitSendsNoSecondPost(t *testing.T) {
	const host = "lease-rotation-lapse.example"
	g, stored := sameHostRotationWorld(t, host)
	var id string
	g.lapseOnGrant(t, host, 2, func() {
		g.clock.ns.Store(g.claimTokenOf(t, id, stored).Add(time.Second).UnixNano())
	})
	g.w = g.gateWorker(t, g.gate, func(o *WorkerOptions) {
		o.Inboxes = &rotatingResolver{normal: stored, fresh: "https://" + host + rotMovedPath}
	})
	id = g.seedLegacy(t, "gate-lease-rotation-lapse", stored)

	_, err := deliverNextBounded(g.w)
	require.NoError(t, err)

	assert.Equal(t, []int{http.StatusNotFound}, g.peers.statusesOf(id),
		"only the first POST's 404: no second POST from a claim whose lease lapsed during the rotation wait")
	assert.Empty(t, g.peers.postsTo(host, rotMovedPath), "nothing reached the re-resolved inbox")
	assert.NotEqual(t, store.DeliveryStateDelivered, g.h.delivery(t, id, stored).State, "not delivered: nothing was accepted")
	granted, done := g.turnsOn(host)
	assert.Equal(t, 2, granted, "a turn for the first POST and one for the rotation")
	assert.Equal(t, []hostgate.Outcome{hostgate.Answered, hostgate.Local}, done,
		"the 404's turn is Done Answered and the unused rotation turn Done Local")
}

// Finding 4: a worker resumes late (its clock passes the claim's lease while
// the gate grants its turn) with its original claim still on the row. It
// sends nothing and hands the claim's attempt back with a fenced
// ReleaseParked due at once, so the row's next claim counts no unanswered
// POST.
func TestGateDelivery_LapsedInitialClaimIsRefundedDueAtOnce(t *testing.T) {
	const host = "lease-late-resume.example"
	g := newGateDeliveryWorld(t, host)
	inbox := "https://" + host + "/c/late/inbox"
	var id string
	g.lapseOnFirstGrant(t, host, func() {
		g.clock.ns.Store(g.claimTokenOf(t, id, inbox).Add(time.Second).UnixNano())
	})
	g.w = g.gateWorker(t, g.gate, nil)
	id = g.seedLegacy(t, "gate-lease-late-resume", inbox)
	g.setRowCounters(t, id, inbox, 3, 0) // the claim makes it 4

	_, err := deliverNextBounded(g.w)
	require.NoError(t, err)

	assert.Equal(t, 0, g.postsOf(id), "no POST from the lapsed claim")
	granted, done := g.turnsOn(host)
	assert.Equal(t, 1, granted, "one Delivery turn")
	assert.Equal(t, []hostgate.Outcome{hostgate.Local}, done, "the unused turn is Done Local")
	g.assertRefundedDueNow(t, id, inbox, 3)
	g.assertReclaimCountsNoUnansweredPost(t, id, inbox, 3)
}

// Finding 4, fence: another worker reclaims the row after the lease lapsed
// and before the late worker resumes. The late worker's release is fenced on
// its own claim token, so the replacement claim's row is left as that claim
// wrote it.
func TestGateDelivery_LapsedClaimLeavesAReplacementClaimUntouched(t *testing.T) {
	const host = "lease-replaced.example"
	g := newGateDeliveryWorld(t, host)
	inbox := "https://" + host + "/c/replaced/inbox"
	var id string
	var replacement *store.OutboundDelivery
	g.lapseOnFirstGrant(t, host, func() {
		g.clock.ns.Store(g.claimTokenOf(t, id, inbox).Add(time.Second).UnixNano())
		claimed, err := store.NewOutboundDeliveries(g.h.conn).ClaimNextAt(context.Background(), g.clock.Now(), time.Minute)
		if err != nil || claimed == nil || claimed.ActivityID != id {
			t.Errorf("the replacement claim takes the lapsed row: got %+v, %v", claimed, err)
			return
		}
		replacement = claimed
	})
	g.w = g.gateWorker(t, g.gate, nil)
	id = g.seedLegacy(t, "gate-lease-replaced", inbox)

	_, err := deliverNextBounded(g.w)
	require.NoError(t, err)
	require.NotNil(t, replacement, "the replacement claim was taken")
	require.NotNil(t, replacement.ClaimedUntil)

	assert.Equal(t, 0, g.postsOf(id), "no POST from the lapsed claim")
	d := g.h.delivery(t, id, inbox)
	assert.Equal(t, store.DeliveryStatePending, d.State)
	if assert.NotNil(t, d.ClaimedUntil, "the replacement claim's lease is kept") {
		assert.True(t, replacement.ClaimedUntil.Equal(*d.ClaimedUntil), "the replacement claim's token is untouched")
	}
	assert.Equal(t, replacement.Attempts, d.Attempts, "the replacement claim's attempt stays charged")
	assert.Equal(t, replacement.UnansweredPosts, d.UnansweredPosts, "the replacement claim's count is untouched")
	assert.Equal(t, "", d.LastErrorClass, "the late worker wrote no release onto the replacement claim's row")
}
