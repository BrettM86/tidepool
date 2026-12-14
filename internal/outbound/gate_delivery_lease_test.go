package outbound

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/hostgate"
	"tidepool/internal/store"
)

// Review finding 2a: a worker's in-place wait for a host's next slot must
// never outlast the delivery's claim lease. A wait past the lease lets
// another worker reclaim the row (charging it an attempt) while the first
// worker still POSTs from its stale claim. A slot further away than the
// remaining lease parks the row attempt-neutral instead (host_paced, nothing
// sent), and the same-host rotation wait is bounded by the remaining lease.

// leaseBoundBudget is how long, on the wall clock, a DeliverNext that must
// not wait is given before the test gives up on it: far below every wait the
// tests set up, far above a park.
const leaseBoundBudget = 5 * time.Second

// deliverNextBounded runs one DeliverNext under a leaseBoundBudget deadline
// and returns its error and wall-clock duration.
func deliverNextBounded(w *Worker) (time.Duration, error) {
	ctx, cancel := context.WithTimeout(context.Background(), leaseBoundBudget)
	defer cancel()
	start := time.Now()
	_, err := w.DeliverNext(ctx)
	return time.Since(start), err
}

// The gate paces deliveries at 0.005 a second (a 200s interval), longer than
// the 120s DefaultLease. Worker A POSTs the first of two deliveries to the
// host; worker B, on the same gate, claims the second at once. Its slot is
// 200s away, past its lease: B parks the row attempt-neutral without
// waiting, the peer sees exactly one POST, and the parked row's next attempt
// is at the slot (about 200s on the worker's clock).
func TestGateDelivery_WaitLongerThanTheLeaseParksTheDelivery(t *testing.T) {
	for _, tc := range []struct {
		name string
		seed func(g *gateDeliveryWorld, t *testing.T, host string) (ids, inboxes [2]string)
	}{
		{name: "group", seed: func(g *gateDeliveryWorld, t *testing.T, host string) (ids, inboxes [2]string) {
			follow := followInboxes(t, g.h, host, 2)
			inboxes = [2]string{follow[0], follow[1]}
			ids = [2]string{g.seedGroup(t, "gate-lease-group-1", inboxes[0]), g.seedGroup(t, "gate-lease-group-2", inboxes[1])}
			return ids, inboxes
		}},
		{name: "legacy", seed: func(g *gateDeliveryWorld, t *testing.T, host string) (ids, inboxes [2]string) {
			inboxes = [2]string{"https://" + host + "/c/one/inbox", "https://" + host + "/c/two/inbox"}
			ids = [2]string{g.seedLegacy(t, "gate-lease-1", inboxes[0]), g.seedLegacy(t, "gate-lease-2", inboxes[1])}
			return ids, inboxes
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const host = "lease-paced.example"
			g := newGateDeliveryWorld(t, host)
			g.gate = g.newGate(t, func(o *hostgate.Options) { o.DeliveryRate = 0.005 })
			workerA := g.gateWorker(t, g.gate, nil)
			workerB := g.gateWorker(t, g.gate, nil)
			ids, inboxes := tc.seed(g, t, host)

			_, err := deliverNextBounded(workerA)
			require.NoError(t, err, "worker A's first delivery is sent at once")
			elapsed, err := deliverNextBounded(workerB)
			require.NoError(t, err, "worker B parks its delivery instead of waiting 200s past its 120s lease")
			assert.Less(t, elapsed, leaseBoundBudget, "worker B did not wait for the slot")

			sent, parked := 0, 1
			if g.postsOf(ids[0]) == 0 {
				sent, parked = 1, 0
			}
			assert.Equal(t, 1, g.postsOf(ids[sent]), "the first delivery is POSTed once")
			assert.Equal(t, 0, g.postsOf(ids[parked]), "no POST from the claim whose slot is past its lease")
			assert.Equal(t, store.DeliveryStateDelivered, g.h.delivery(t, ids[sent], inboxes[sent]).State)
			g.assertParked(t, ids[parked], inboxes[parked], 0, 0)

			next := g.nextAttemptAt(t, ids[parked], inboxes[parked])
			slotLow, slotHigh := g.T.Add(190*time.Second), g.T.Add(201*time.Second)
			assert.False(t, next.Before(slotLow), "next attempt %s is at the host's slot, not before %s",
				next.UTC().Format(time.RFC3339Nano), slotLow.Format(time.RFC3339Nano))
			assert.False(t, next.After(slotHigh), "next attempt %s is no later than the slot %s",
				next.UTC().Format(time.RFC3339Nano), slotHigh.Format(time.RFC3339Nano))

			granted, done := g.turnsOn(host)
			assert.Equal(t, 1, granted, "one Delivery turn: the parked claim took none")
			assert.Equal(t, []hostgate.Outcome{hostgate.Success}, done)
		})
	}
}

// The stored inbox answers 404 and re-resolves to another inbox on the same
// host, paced by a follow-list override at 0.5 a second (a 2s interval,
// inside sameHostRotationWait's 10s and leaseBoundBudget's 5s). The worker's
// lease is 1s, so the
// next token is past the claim's remaining lease: the rotation does not wait
// for it. No second POST is sent from the claim, and the row is released
// counting the 404 as the attempt it is, as a same-host rotation that gets no
// turn in time is.
func TestGateDelivery_SameHostRotationWaitIsBoundedByTheLease(t *testing.T) {
	const host = "lease-rotation.example"
	g, stored := sameHostRotationWorld(t, host)
	g.gate.SetOverrides(map[string]float64{host: 0.5})
	g.w = g.gateWorker(t, g.gate, func(o *WorkerOptions) {
		o.Inboxes = &rotatingResolver{normal: stored, fresh: "https://" + host + rotMovedPath}
		o.Lease = time.Second
	})
	id := g.seedLegacy(t, "gate-lease-rotation", stored)

	elapsed, err := deliverNextBounded(g.w)
	require.NoError(t, err, "the rotation releases the row instead of waiting past the lease")
	assert.Less(t, elapsed, time.Second, "the rotation's wait is no longer than the claim's 1s lease")

	assert.Equal(t, []int{http.StatusNotFound}, g.peers.statusesOf(id),
		"only the 404: no second POST from a claim whose lease would lapse first")
	d := g.h.delivery(t, id, stored)
	assert.Equal(t, store.DeliveryStatePending, d.State, "released for a retry, not poisoned below the cap")
	assert.Equal(t, store.DeliveryClassInboxGone, d.LastErrorClass, "the 404 is released as the inbox_gone it is")
	assert.Equal(t, 1, d.Attempts, "the 404 counts as an attempt")
	granted, done := g.turnsOn(host)
	assert.Equal(t, granted, len(done), "every turn granted on the host is Done (none left open)")
}
