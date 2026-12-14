package outbound

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/hostgate"
	"tidepool/internal/store"
)

// The delivery path through the host gate, task 04 batch C: rotateInbox's
// second POST takes its own turn on the re-resolved host, the two clocks
// (hold clock Now, pacing on the wall clock), and a hold a worker sets
// holding a Follow sent through a client on the same gate.

const (
	rotStoredHost = "stored.example"
	rotMovedHost  = "moved.example"
	rotStoredPath = "/c/tech/inbox"
	rotMovedPath  = "/c/tech/inbox-v2"
)

// newRotationWorld is the gate-delivery world for a legacy delivery whose
// stored inbox (on rotStoredHost) answers 404 and re-resolves to an inbox on
// rotMovedHost, which answers movedStatus (with movedRetryAfter). It returns
// the world and the stored inbox.
func newRotationWorld(t *testing.T, movedStatus int, movedRetryAfter string) (*gateDeliveryWorld, string) {
	t.Helper()
	g := newGateDeliveryWorld(t, rotStoredHost, rotMovedHost)
	stored := "https://" + rotStoredHost + rotStoredPath
	moved := "https://" + rotMovedHost + rotMovedPath
	g.peers.setRespond(func(host, _, _ string) (int, string) {
		if host == rotMovedHost {
			return movedStatus, movedRetryAfter
		}
		return http.StatusNotFound, ""
	})
	g.restartRotating(t, stored, moved)
	return g, stored
}

// restartRotating is restart with the worker re-resolving stored to moved.
func (g *gateDeliveryWorld) restartRotating(t *testing.T, stored, moved string) {
	t.Helper()
	g.gate = g.newGate(t, nil)
	g.w = g.gateWorker(t, g.gate, func(o *WorkerOptions) {
		o.Inboxes = &rotatingResolver{normal: stored, fresh: moved}
	})
}

// DoD 12: the stored inbox answers 404, the inbox re-resolves to another
// host with no hold: two Delivery turns, one per host, each Done once (the
// first Answered), and the second POST is sent.
func TestGateDelivery_RotatedInboxTakesATurnOnEachHost(t *testing.T) {
	g, stored := newRotationWorld(t, http.StatusAccepted, "")
	id := g.seedLegacy(t, "gate-c12", stored)

	drain(t, g.w)

	storedGranted, storedDone := g.turnsOn(rotStoredHost)
	assert.Equal(t, 1, storedGranted, "one Delivery turn on the stored inbox's host")
	assert.Equal(t, []hostgate.Outcome{hostgate.Answered}, storedDone, "the stored host's turn is Done once, Answered (the 404)")
	movedGranted, movedDone := g.turnsOn(rotMovedHost)
	assert.Equal(t, 1, movedGranted, "one Delivery turn on the re-resolved inbox's host")
	assert.Equal(t, []hostgate.Outcome{hostgate.Success}, movedDone, "the re-resolved host's turn is Done once")
	assert.Equal(t, []string{id}, g.peers.postsTo(rotMovedHost, rotMovedPath), "the second POST is sent")
	assert.Equal(t, store.DeliveryStateDelivered, g.h.delivery(t, id, stored).State)
}

// DoD 13: the re-resolved host is under a delivery hold until T+5m: only
// the 404 is POSTed, no turn is left open, and the row (at its attempt cap)
// is parked attempt-neutral until T+5m, not poisoned. Claimed after the
// hold, its first POST goes to the stored inbox again.
func TestGateDelivery_RotatedInboxOnHeldHostParksTheRow(t *testing.T) {
	g, stored := newRotationWorld(t, http.StatusAccepted, "")
	holdEnd := g.T.Add(5 * time.Minute)
	g.storeHostHold(t, rotMovedHost, "delivery_rate_limited_until", holdEnd)
	g.restartRotating(t, stored, "https://"+rotMovedHost+rotMovedPath)
	id := g.seedLegacy(t, "gate-c13", stored)
	g.setRowCounters(t, id, stored, 7, 0) // the claim makes it 8, the cap

	drain(t, g.w)

	assert.Equal(t, 1, g.postsOf(id), "exactly 1 POST (the 404): none to the held re-resolved host")
	storedGranted, storedDone := g.turnsOn(rotStoredHost)
	assert.Equal(t, 1, storedGranted, "one Delivery turn on the stored inbox's host")
	assert.Equal(t, []hostgate.Outcome{hostgate.Answered}, storedDone, "the stored host's turn is Done Answered")
	movedGranted, movedDone := g.turnsOn(rotMovedHost)
	assert.Equal(t, movedGranted, len(movedDone), "every turn granted on the held host is Done (none left open)")
	g.assertParked(t, id, stored, 7, 0)
	assertAt(t, holdEnd, g.nextAttemptAt(t, id, stored), "next attempt")

	g.peers.answerAll(http.StatusAccepted)
	g.clock.advance(5 * time.Minute)
	before := g.peers.postCount()
	drain(t, g.w)

	after := g.postsSince(before)
	if assert.NotEmpty(t, after, "the row is claimed and POSTed after the hold") {
		assert.Equal(t, rotStoredHost+rotStoredPath, after[0].host+after[0].path,
			"the first POST after the hold goes to the stored inbox")
	}
}

// DoD 14: the re-resolved inbox answers 429 Retry-After 120 at T. A legacy
// Create is handled as today (poisoned inbox_gone, last status 429), and the
// re-resolved host's delivery hold is stored until T+120s.
func TestGateDelivery_RotatedInboxTooManyRequestsStoresHoldOnItsHost(t *testing.T) {
	g, stored := newRotationWorld(t, http.StatusTooManyRequests, "120")
	id := g.seedLegacy(t, "gate-c14", stored)

	drain(t, g.w)

	require.Equal(t, []int{http.StatusNotFound, http.StatusTooManyRequests}, g.peers.statusesOf(id),
		"the stored inbox's 404, then the re-resolved inbox's 429")
	d := g.h.delivery(t, id, stored)
	assert.Equal(t, store.DeliveryStatePoisoned, d.State, "as today: poisoned after the re-resolve")
	assert.Equal(t, "inbox_gone", d.LastErrorClass, "as today")
	if assert.NotNil(t, d.LastStatusCode) {
		assert.Equal(t, http.StatusTooManyRequests, *d.LastStatusCode, "as today")
	}
	assertAt(t, g.T.Add(120*time.Second), g.deliveryHold(t, rotMovedHost),
		"the re-resolved host's instances.delivery_rate_limited_until")
	assertAt(t, time.Time{}, g.deliveryHold(t, rotStoredHost), "the stored host's delivery hold")
}

// DoD 15 (guard): the worker's Now is fixed at F while pacing runs on the
// wall clock: of two Group deliveries to one host (10 a second, the
// default), the second POST starts about 100ms after the first.
func TestGateDelivery_PacingRunsOnTheWallClock(t *testing.T) {
	const host = "paced.example"
	g := newGateDeliveryWorld(t, host)
	g.w = g.gateWorker(t, g.gate, func(o *WorkerOptions) { o.HostRate = 10 })
	arrivals := g.respondTimed(func(string, string, string) (int, string) { return http.StatusAccepted, "" })

	inboxes := followInboxes(t, g.h, host, 2)
	first := g.seedGroup(t, "gate-c15-first", inboxes[0])
	second := g.seedGroup(t, "gate-c15-second", inboxes[1])

	drain(t, g.w)

	firstAt, secondAt := arrivals.of(first), arrivals.of(second)
	require.Len(t, firstAt, 1, "the first delivery is POSTed once")
	require.Len(t, secondAt, 1, "the second delivery is POSTed once, with the worker's clock never moving")
	gap := secondAt[0].Sub(firstAt[0])
	assert.GreaterOrEqual(t, gap, 80*time.Millisecond, "the second POST waits for the host's 100ms pace")
	assert.Less(t, gap, time.Second, "the second POST is not held past the pace")
}

// DoD 16: the worker's Now is fixed at F. Two Delivery turns are open on the
// host, so a third Group delivery is parked with its next attempt in
// [F, F+1s] (the wall-clock delay added to Now). Once the two turns are Done
// (the slot is free), a worker whose Now is F+1s claims and sends it.
//
// The hold row of DoD 16 (a delivery hold until F+5m parks the row until
// exactly F+5m) is TestGateDelivery_HeldHostParksGroupAndLegacyWithoutPost's
// Group assertion (worker clock fixed at T, hold T+5m), so it is not repeated.
func TestGateDelivery_FullHostParkIsAWallDelayOnTheWorkerClock(t *testing.T) {
	const host = "full.example"
	g := newGateDeliveryWorld(t, host)
	F := g.T

	// Opened a second in the wall-clock past, so their pace slots have
	// passed: only the cap of 2 refuses the third.
	wall := time.Now()
	var open []*hostgate.Turn
	for i, at := range []time.Time{wall.Add(-time.Second), wall.Add(-900 * time.Millisecond)} {
		turn, d := g.gate.Acquire(host, hostgate.Delivery, fmt.Sprintf("open-%d", i+1), at)
		require.True(t, d.Go, "open turn %d on %s: %+v", i+1, host, d)
		open = append(open, turn)
	}

	inbox := followInboxes(t, g.h, host, 1)[0]
	id := g.seedGroup(t, "gate-c16", inbox)

	drain(t, g.w)

	assert.Equal(t, 0, g.postsOf(id), "no POST to a host whose 2 Delivery turns are open")
	g.assertParked(t, id, inbox, 0, 0)
	next := g.nextAttemptAt(t, id, inbox)
	assert.False(t, next.Before(F), "next attempt %s is at or after F %s", next.UTC().Format(time.RFC3339Nano), F.Format(time.RFC3339Nano))
	assert.False(t, next.After(F.Add(time.Second)), "next attempt %s is no later than F+1s %s (a delay on the worker clock, not a wall-clock date)",
		next.UTC().Format(time.RFC3339Nano), F.Add(time.Second).Format(time.RFC3339Nano))

	for _, turn := range open {
		require.NoError(t, turn.Done(context.Background(), hostgate.Local))
	}
	later := g.gateWorker(t, g.gate, func(o *WorkerOptions) {
		o.Now = func() time.Time { return F.Add(time.Second) }
	})
	drain(t, later)

	assert.Equal(t, 1, g.postsOf(id), "the worker at F+1s sends the parked delivery")
	assert.Equal(t, store.DeliveryStateDelivered, g.h.delivery(t, id, inbox).State)
}

// DoD 11: a worker's Group delivery answered 429 Retry-After 2 sets a 2s
// delivery hold on the gate it shares with an ap.Client (BackoffBase 100ms,
// so the Retry-After is the longer). The client's Follow to that host, with
// a 10s deadline, reaches the host only after the hold ends. Both clocks
// are the progressing wall clock: a fixed hold clock never lets the hold
// end while the client sleeps.
func TestGateDelivery_WorkerHoldHoldsAClientFollow(t *testing.T) {
	const host = "follow-held.example"
	g := newGateDeliveryWorld(t, host)
	g.clock.ns.Store(time.Now().Add(-time.Second).UnixNano()) // rows enqueued now are due on the wall clock

	followID := "https://coves.social/ap/activity/gate-c11-follow"
	arrivals := g.respondTimed(func(_, _, activityID string) (int, string) {
		if activityID == followID {
			return http.StatusAccepted, ""
		}
		return http.StatusTooManyRequests, "2"
	})

	gate := g.newGate(t, func(o *hostgate.Options) { o.HoldNow = time.Now })
	client := ap.NewClient(ap.ClientOptions{
		HTTPClient:  &http.Client{Transport: hostRewrite{routes: g.peers.routes}},
		Signer:      newFakeSigners(t).signer,
		MaxAttempts: 1,
		Gate:        gate,
	})
	w := g.gateWorker(t, gate, func(o *WorkerOptions) {
		o.Sender = client
		o.Now = time.Now
		o.BackoffBase = 100 * time.Millisecond
	})

	inbox := followInboxes(t, g.h, host, 1)[0]
	id := g.seedGroup(t, "gate-c11", inbox)
	drain(t, w)
	answered := arrivals.of(id)
	require.Len(t, answered, 1, "the delivery's one POST is answered 429")

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	err := client.SendActivity(ctx, "https://"+host+"/inbox", map[string]any{
		"@context": "https://www.w3.org/ns/activitystreams",
		"id":       followID,
		"type":     ap.TypeFollow,
		"actor":    wActorID,
		"object":   "https://" + host + "/c/tech",
	})
	require.NoError(t, err, "the Follow is sent once the hold ends, inside its deadline")

	followed := arrivals.of(followID)
	require.Len(t, followed, 1, "the Follow reaches the host once")
	assert.GreaterOrEqual(t, followed[0].Sub(answered[0]), 2*time.Second,
		"the Follow arrived %s after the 429 was answered: before the 2s hold ended", followed[0].Sub(answered[0]))
}

// sameHostRotationWorld is the gate-delivery world for a legacy delivery
// whose stored inbox on host answers 404 and re-resolves to another inbox on
// the same host, which answers 202. It returns the world and the stored
// inbox.
func sameHostRotationWorld(t *testing.T, host string) (*gateDeliveryWorld, string) {
	t.Helper()
	return sameHostRotationWorldSpelled(t, host, host)
}

// sameHostRotationWorldSpelled is sameHostRotationWorld with the re-resolved
// inbox's authority spelled movedAuthority (host with a default port or a
// trailing dot), routed to the same peer.
func sameHostRotationWorldSpelled(t *testing.T, host, movedAuthority string) (*gateDeliveryWorld, string) {
	t.Helper()
	g := newGateDeliveryWorld(t, host)
	if name := strings.TrimSuffix(movedAuthority, ":443"); name != host {
		g.peers.mu.Lock()
		g.peers.routes[name] = g.peers.routes[host]
		g.peers.mu.Unlock()
	}
	stored := "https://" + host + rotStoredPath
	g.peers.setRespond(func(_, path, _ string) (int, string) {
		if path == rotMovedPath {
			return http.StatusAccepted, ""
		}
		return http.StatusNotFound, ""
	})
	g.restartRotating(t, stored, "https://"+movedAuthority+rotMovedPath)
	return g, stored
}

// Review r1 finding 2: the stored inbox answers 404 and re-resolves to an
// inbox on the same host, which is paced at 1 a second (a follow-list
// override, slower than the delivery pace). The second POST waits in place
// for the host's next token instead of parking the row, so it is sent and
// the row is delivered: a park would send the next claim's first POST to the
// stored inbox again, spending the token on the same 404, forever and
// attempt-neutral.
//
// Review r2 finding 2: "same host" is the gate's pacing key, so a
// re-resolved inbox that spells the host with the default port or a
// trailing dot is the same host too.
func TestGateDelivery_SameHostRotationOnASlowHostWaitsForItsTurn(t *testing.T) {
	const host = "slow-rotation.example"
	for _, tc := range []struct {
		name  string
		moved string
	}{
		{"same spelling", host},
		{"default port", host + ":443"},
		{"trailing dot", host + "."},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g, stored := sameHostRotationWorldSpelled(t, host, tc.moved)
			g.gate.SetOverrides(map[string]float64{host: 1})
			id := g.seedLegacy(t, "gate-r1-same-host", stored)

			drain(t, g.w)

			assert.Equal(t, []int{http.StatusNotFound, http.StatusAccepted}, g.peers.statusesOf(id),
				"the stored inbox's 404, then the re-resolved inbox's 202 on the same host")
			assert.Equal(t, store.DeliveryStateDelivered, g.h.delivery(t, id, stored).State,
				"the row is delivered, not parked")
			granted, done := g.turnsOn(host)
			assert.Equal(t, 2, granted, "one Delivery turn per POST")
			assert.Equal(t, []hostgate.Outcome{hostgate.Answered, hostgate.Success}, done, "each turn is Done once")
		})
	}
}

// Review r1 finding 2, the bound: the same-host second POST's wait cannot
// get a turn (the host is held by a delivery 429 between the two POSTs).
// The row is released counting the 404 as the attempt it is (inbox_gone,
// attempts kept at the claim's 1), not parked attempt-neutral, so a stored
// inbox that keeps answering 404 runs out of attempts.
func TestGateDelivery_SameHostRotationThatCannotGetATurnCountsTheAttempt(t *testing.T) {
	const host = "held-rotation.example"
	g, stored := sameHostRotationWorld(t, host)
	var once sync.Once
	g.peers.setRespond(func(_, path, _ string) (int, string) {
		if path == rotMovedPath {
			return http.StatusAccepted, ""
		}
		// While the first POST is answered, another delivery to the host
		// is answered 429: the host is held before the second POST.
		once.Do(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			turn, err := g.gate.Wait(ctx, host, hostgate.Delivery, hostgate.MayCreateRow())
			if err != nil {
				t.Errorf("open the holding turn on %s: %v", host, err)
				return
			}
			if err := turn.Done(ctx, hostgate.RateLimited(5*time.Minute)); err != nil {
				t.Errorf("hold %s: %v", host, err)
			}
		})
		return http.StatusNotFound, ""
	})
	id := g.seedLegacy(t, "gate-r1-same-host-held", stored)

	drain(t, g.w)

	assert.Equal(t, []int{http.StatusNotFound}, g.peers.statusesOf(id), "only the 404: the held host gets no second POST")
	d := g.h.delivery(t, id, stored)
	assert.Equal(t, store.DeliveryStatePending, d.State, "released for a retry, not poisoned below the cap")
	assert.Equal(t, store.DeliveryClassInboxGone, d.LastErrorClass, "the 404 is released as the inbox_gone it is")
	assert.Equal(t, 1, d.Attempts, "the 404 counts as an attempt")
	if assert.NotNil(t, d.LastStatusCode) {
		assert.Equal(t, http.StatusNotFound, *d.LastStatusCode)
	}
	granted, done := g.turnsOn(host)
	assert.Equal(t, granted, len(done), "every turn granted on the host is Done (none left open)")
}
