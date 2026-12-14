package outbound

import (
	"context"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/hostgate"
	"tidepool/internal/store"
)

// A follower host with a follow-list requests_per_second override is paced
// by the host gate at that slower rate (SetOverrides). Group fan-out to it is
// paced at that rate too, so its later deliveries park attempt-neutral
// instead of holding the worker's Run loops asleep waiting for a turn, and
// another host's deliveries go out at once.
func TestHostPacing_OverriddenHostParksInsteadOfHoldingRunLoops(t *testing.T) {
	const (
		slowAnnounceID = "https://coves.social/ap/activity/pacing-override-slow-announce"
		fastAnnounceID = "https://coves.social/ap/activity/pacing-override-fast-announce"
		slowHost       = "slow.example"
		fastHost       = "fast.example"
	)
	h := newGroupDeliveryHarness(t)
	hosts := newPacingHosts(t, map[string]hostResponder{
		slowHost: answer(http.StatusAccepted),
		fastHost: answer(http.StatusAccepted),
	})
	gate := newOverrideGate(t, map[string]float64{slowHost: 0.2}, nil) // one request every 5s
	sender := ap.NewClient(ap.ClientOptions{
		HTTPClient: &http.Client{Transport: hostRewrite{routes: hosts.routes}},
		Gate:       gate,
	})

	slowInboxes := followInboxes(t, h, slowHost, 4)
	h.enqueueGroupActivity(t, pacingAnnounce(slowAnnounceID, ap.TypeCreate,
		"https://coves.social/ap/activity/pacing-override-slow-create", "https://coves.social/ap/object/pacing-override-slow-page"),
		slowInboxes...)

	w := h.worker(t, sender, func(o *WorkerOptions) { o.Gate = gate })
	runWorkers(t, w, 2)

	require.True(t, within(5*time.Second, func() bool { return len(hosts.at(slowHost)) == 1 }),
		"slow.example gets its first delivery")
	require.True(t, within(5*time.Second, func() bool {
		return deliveredCount(t, h, slowAnnounceID) == 1 && claimedOrParked(t, h, slowAnnounceID) >= 2
	}), "both Run loops have claimed slow.example's next deliveries")

	fastInboxes := followInboxes(t, h, fastHost, 3)
	enqueuedAt := time.Now()
	h.enqueueGroupActivity(t, pacingAnnounce(fastAnnounceID, ap.TypeCreate,
		"https://coves.social/ap/activity/pacing-override-fast-create", "https://coves.social/ap/object/pacing-override-fast-page"),
		fastInboxes...)

	assert.True(t, within(2*time.Second, func() bool { return len(hosts.at(fastHost)) == 3 }),
		"fast.example's 3 deliveries arrive within 2s while slow.example waits on its override (arrived: %d after %s)",
		len(hosts.at(fastHost)), time.Since(enqueuedAt))
	assert.Len(t, hosts.at(slowHost), 1, "slow.example still has only its first delivery inside its 5s pace")
}

// The override schedule is shared with every other client on the gate
// (inbound fetches, backfill, vote seeding). When another client has just
// spent the host's token, a Group delivery to that host parks until the
// bucket refills instead of taking a fan-out slot and sleeping in the
// client's limiter, so the one Run loop moves on to another host's work.
func TestHostPacing_OverrideTokenSpentElsewhereParksTheDelivery(t *testing.T) {
	const (
		slowAnnounceID = "https://coves.social/ap/activity/pacing-override-spent-slow-announce"
		fastAnnounceID = "https://coves.social/ap/activity/pacing-override-spent-fast-announce"
		slowHost       = "slow.example"
		fastHost       = "fast.example"
	)
	h := newGroupDeliveryHarness(t)
	hosts := newPacingHosts(t, map[string]hostResponder{
		slowHost: answer(http.StatusAccepted),
		fastHost: answer(http.StatusAccepted),
	})
	gate := newOverrideGate(t, map[string]float64{slowHost: 0.2}, nil) // one request every 5s
	newClient := func() *ap.Client {
		return ap.NewClient(ap.ClientOptions{
			HTTPClient: &http.Client{Transport: hostRewrite{routes: hosts.routes}},
			Gate:       gate,
		})
	}
	sender := newClient()
	// Another client on the same gate (an inbound fetch) spends the host's
	// only token.
	require.NoError(t, newClient().WaitForHost(context.Background(), "https://"+slowHost+"/"))
	spentAt := time.Now()

	w := h.worker(t, sender, func(o *WorkerOptions) { o.Gate = gate })
	slowInboxes := followInboxes(t, h, slowHost, 1)
	h.enqueueGroupActivity(t, pacingAnnounce(slowAnnounceID, ap.TypeCreate,
		"https://coves.social/ap/activity/pacing-override-spent-slow-create", "https://coves.social/ap/object/pacing-override-spent-slow-page"),
		slowInboxes...)
	runWorkers(t, w, 1)
	require.True(t, within(5*time.Second, func() bool { return claimedOrParked(t, h, slowAnnounceID) == 1 }),
		"the Run loop has claimed slow.example's delivery first")

	fastInboxes := followInboxes(t, h, fastHost, 2)
	h.enqueueGroupActivity(t, pacingAnnounce(fastAnnounceID, ap.TypeCreate,
		"https://coves.social/ap/activity/pacing-override-spent-fast-create", "https://coves.social/ap/object/pacing-override-spent-fast-page"),
		fastInboxes...)

	assert.True(t, within(2*time.Second, func() bool { return len(hosts.at(fastHost)) == 2 }),
		"fast.example's deliveries arrive while slow.example's bucket refills (arrived: %d)", len(hosts.at(fastHost)))
	require.True(t, within(15*time.Second, func() bool { return len(hosts.at(slowHost)) == 1 }),
		"slow.example's parked delivery is sent once its bucket refills")
	assert.GreaterOrEqual(t, hosts.at(slowHost)[0].at.Sub(spentAt), 4500*time.Millisecond,
		"slow.example's delivery waits for the token another client spent")
}

// Under sustained competing traffic on an overridden host (fetches always
// queued on its shared bucket) a parked Group delivery still gets its turn:
// it holds a place in the bucket's queue while parked and is sent when that
// place comes up, while another host's deliveries go out at once.
func TestHostPacing_OverrideUnderSustainedContentionStillDelivers(t *testing.T) {
	const (
		slowAnnounceID = "https://coves.social/ap/activity/pacing-override-contended-slow-announce"
		fastAnnounceID = "https://coves.social/ap/activity/pacing-override-contended-fast-announce"
		slowHost       = "slow.example"
		fastHost       = "fast.example"
	)
	h := newGroupDeliveryHarness(t)
	hosts := newPacingHosts(t, map[string]hostResponder{
		slowHost: answer(http.StatusAccepted),
		fastHost: answer(http.StatusAccepted),
	})
	var fetchTurns atomic.Int64
	gate := newOverrideGate(t, map[string]float64{slowHost: 1}, func(e hostgate.TurnEvent) { // one request a second
		if e.Host == slowHost && e.Class != hostgate.Delivery && !e.Done {
			fetchTurns.Add(1)
		}
	})
	newClient := func() *ap.Client {
		return ap.NewClient(ap.ClientOptions{
			HTTPClient: &http.Client{Transport: hostRewrite{routes: hosts.routes}},
			Gate:       gate,
		})
	}
	sender := newClient()

	// Three fetchers keep the bucket's queue full for the whole test.
	fetcher := newClient()
	ctx, stop := context.WithCancel(context.Background())
	var fetchers sync.WaitGroup
	for range 3 {
		fetchers.Add(1)
		go func() {
			defer fetchers.Done()
			for fetcher.WaitForHost(ctx, "https://"+slowHost+"/") == nil {
			}
		}()
	}
	t.Cleanup(func() {
		stop()
		fetchers.Wait()
	})
	// The queue is full before the delivery is claimed: two fetch turns have
	// gone out at the host's pace, so every fetcher is waiting on it.
	require.True(t, within(5*time.Second, func() bool { return fetchTurns.Load() >= 2 }),
		"the fetchers are taking turns on slow.example's paced schedule")

	w := h.worker(t, sender, func(o *WorkerOptions) { o.Gate = gate })
	h.enqueueGroupActivity(t, pacingAnnounce(slowAnnounceID, ap.TypeCreate,
		"https://coves.social/ap/activity/pacing-override-contended-slow-create", "https://coves.social/ap/object/pacing-override-contended-slow-page"),
		followInboxes(t, h, slowHost, 1)...)
	runWorkers(t, w, 1)
	require.True(t, within(5*time.Second, func() bool { return claimedOrParked(t, h, slowAnnounceID) == 1 }),
		"the Run loop has claimed slow.example's delivery")
	h.enqueueGroupActivity(t, pacingAnnounce(fastAnnounceID, ap.TypeCreate,
		"https://coves.social/ap/activity/pacing-override-contended-fast-create", "https://coves.social/ap/object/pacing-override-contended-fast-page"),
		followInboxes(t, h, fastHost, 2)...)

	assert.True(t, within(2*time.Second, func() bool { return len(hosts.at(fastHost)) == 2 }),
		"fast.example's deliveries arrive while slow.example's bucket is contended (arrived: %d)", len(hosts.at(fastHost)))
	assert.True(t, within(15*time.Second, func() bool { return deliveredCount(t, h, slowAnnounceID) == 1 }),
		"slow.example's delivery is delivered while fetches keep its bucket's queue full")
}

// newOverrideGate is one in-memory gate with the follow-list overrides set,
// shared by a worker (WorkerOptions.Gate) and its clients (ClientOptions.Gate).
func newOverrideGate(t *testing.T, overrides map[string]float64, observe func(hostgate.TurnEvent)) *hostgate.Gate {
	t.Helper()
	gate, err := hostgate.New(context.Background(), hostgate.Options{Observe: observe})
	require.NoError(t, err)
	gate.SetOverrides(overrides)
	return gate
}

// claimedOrParked counts activityID's pending deliveries a Run loop has
// claimed: one holding a lease (being sent, or waiting to be) or one
// released to a later attempt (parked).
func claimedOrParked(t *testing.T, h *groupDeliveryHarness, activityID string) int {
	t.Helper()
	var n int
	require.NoError(t, h.conn.QueryRowContext(context.Background(),
		`SELECT COUNT(*) FROM outbound_deliveries
		  WHERE activity_id = $1 AND state = $2
		    AND (claimed_until IS NOT NULL OR next_attempt_at > $3)`,
		activityID, string(store.DeliveryStatePending), time.Now()).Scan(&n))
	return n
}
