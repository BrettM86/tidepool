package outbound

import (
	"context"
	"database/sql"
	"fmt"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/hostgate"
	"tidepool/internal/store"
)

// The delivery path through the host gate (docs/PRD_HOST_GATE.md, task 04):
// the worker takes a Delivery turn from its gate for every POST, parks a
// refused row attempt-neutral, and reports each POST's outcome so a delivery
// 429 hold is stored on the host's instances row.
//
// gateDeliveryWorld is the shared harness: the delivery spec world (real
// worker and store, spec peers through hostRewrite, one fake clock) with a
// gate stored in instances whose hold clock is the fake clock, and a worker
// that takes its turns from that gate. The fake clock starts at T, a whole
// second a minute after the wall clock, so every enqueued row is due at T.

// gateBackoffBase is the worker's BackoffBase and the gate's
// DeliveryHoldBase in every gate-delivery test.
const gateBackoffBase = 30 * time.Second

type gateDeliveryWorld struct {
	*deliverySpecWorld
	// T is where the fake clock (worker Now and gate HoldNow) starts.
	T    time.Time
	gate *hostgate.Gate

	mu     sync.Mutex
	events []hostgate.TurnEvent
}

// newGateDeliveryWorld builds the world with every host answering 202, the
// worker's Person actor seeded for legacy deliveries, a gate on the instances
// store and a worker on that gate.
func newGateDeliveryWorld(t *testing.T, hosts ...string) *gateDeliveryWorld {
	t.Helper()
	s := newDeliverySpecWorld(t, hosts...)
	g := &gateDeliveryWorld{deliverySpecWorld: s, T: time.Now().Add(time.Minute).UTC().Truncate(time.Second)}
	s.clock.ns.Store(g.T.UnixNano())
	s.peers.answerAll(http.StatusAccepted)
	seedWorkerActor(t, s.h.conn, true, false)
	g.restart(t)
	return g
}

// newGate is a gate on the instances store (New loads its stored holds),
// with the fake clock as hold clock and the explicit hold base. Every turn it
// grants and finishes is recorded (turnEvents).
func (g *gateDeliveryWorld) newGate(t *testing.T, opts func(*hostgate.Options)) *hostgate.Gate {
	t.Helper()
	o := hostgate.Options{
		Store:            store.NewHostGateStates(g.h.conn),
		HoldNow:          g.clock.Now,
		DeliveryHoldBase: gateBackoffBase,
		Observe: func(ev hostgate.TurnEvent) {
			g.mu.Lock()
			defer g.mu.Unlock()
			g.events = append(g.events, ev)
		},
	}
	if opts != nil {
		opts(&o)
	}
	gate, err := hostgate.New(context.Background(), o)
	require.NoError(t, err, "hostgate.New")
	return gate
}

// gateWorker is the spec world's worker taking its turns from gate, with
// BackoffBase 30s and signers for both Groups and the legacy Person actor.
func (g *gateDeliveryWorld) gateWorker(t *testing.T, gate *hostgate.Gate, opts func(*WorkerOptions)) *Worker {
	t.Helper()
	return g.worker(t, func(o *WorkerOptions) {
		o.Gate = gate
		o.BackoffBase = gateBackoffBase
		o.Signers = gateSigners{groups: g.h.personas, person: newFakeSigners(t)}
		if opts != nil {
			opts(o)
		}
	})
}

// restart replaces the gate and the worker with new ones on the same
// database, as a process restart does: the new gate loads the stored holds.
func (g *gateDeliveryWorld) restart(t *testing.T) {
	t.Helper()
	g.gate = g.newGate(t, nil)
	g.w = g.gateWorker(t, g.gate, nil)
}

// turnEvents is every turn event the harness's gates reported, in order.
func (g *gateDeliveryWorld) turnEvents() []hostgate.TurnEvent {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]hostgate.TurnEvent(nil), g.events...)
}

// gateSigners signs the legacy Person actor (wActorDID) with a generated key
// and every other DID through the Groups' personas Service.
type gateSigners struct {
	groups SignerProvider
	person fakeSigners
}

func (s gateSigners) SignerFor(ctx context.Context, did string) (*ap.Signer, error) {
	if did == wActorDID {
		return s.person.SignerFor(ctx, did)
	}
	return s.groups.SignerFor(ctx, did)
}

// seedLegacy stores a legacy (Person-signed) Create named name and its one
// pending delivery to inbox, on a line of its own, and returns its id.
func (g *gateDeliveryWorld) seedLegacy(t *testing.T, name, inbox string) string {
	t.Helper()
	ctx := context.Background()
	id := "https://coves.social/ap/activity/legacy-" + name
	inserted, err := store.NewOutboundActivities(g.h.conn).Insert(ctx, store.OutboundActivity{
		ActivityID: id,
		ActorDID:   wActorDID,
		Kind:       "Create",
		Payload:    createPayload(id),
	})
	require.NoError(t, err)
	require.True(t, inserted)
	_, err = store.NewOutboundDeliveries(g.h.conn).Enqueue(ctx, store.OutboundDelivery{
		ActivityID:  id,
		TargetInbox: inbox,
		OrderingKey: inbox,
	})
	require.NoError(t, err)
	return id
}

// seedGroup enqueues Group one's Announce named name to inbox, whose
// follower is recorded, and returns its id.
func (g *gateDeliveryWorld) seedGroup(t *testing.T, name, inbox string) string {
	t.Helper()
	id := specActivity(name)
	g.h.seedPending(t, id, inbox, 0)
	return id
}

// setRowCounters sets the stored attempts and rate_limited_streak of
// activityID's delivery to inbox.
func (g *gateDeliveryWorld) setRowCounters(t *testing.T, activityID, inbox string, attempts, streak int) {
	t.Helper()
	res, err := g.h.conn.ExecContext(context.Background(), `
		UPDATE outbound_deliveries SET attempts = $3, rate_limited_streak = $4
		WHERE activity_id = $1 AND target_inbox = $2`, activityID, inbox, attempts, streak)
	require.NoError(t, err)
	n, err := res.RowsAffected()
	require.NoError(t, err)
	require.Equal(t, int64(1), n, "set the counters of %s to %s", activityID, inbox)
}

// storeHostHold writes a hold on host's instances row (column is
// delivery_rate_limited_until or fetch_rate_limited_until), creating the
// row. A gate built after it loads the hold.
func (g *gateDeliveryWorld) storeHostHold(t *testing.T, host, column string, until time.Time) {
	t.Helper()
	require.Contains(t, []string{"delivery_rate_limited_until", "fetch_rate_limited_until"}, column)
	_, err := g.h.conn.ExecContext(context.Background(), `
		INSERT INTO instances (host, `+column+`) VALUES ($1, $2)
		ON CONFLICT (host) DO UPDATE SET `+column+` = EXCLUDED.`+column, host, until)
	require.NoError(t, err, "store %s on %s", column, host)
}

// deliveryHold is host's stored instances.delivery_rate_limited_until; the
// zero time when the host has no row or no hold.
func (g *gateDeliveryWorld) deliveryHold(t *testing.T, host string) time.Time {
	t.Helper()
	var until sql.NullTime
	err := g.h.conn.QueryRowContext(context.Background(),
		`SELECT delivery_rate_limited_until FROM instances WHERE host = $1`, host).Scan(&until)
	if err == sql.ErrNoRows {
		return time.Time{}
	}
	require.NoError(t, err)
	return until.Time
}

// assertAt fails unless got is the instant want; the zero time reads <none>.
func assertAt(t *testing.T, want, got time.Time, what string) {
	t.Helper()
	show := func(at time.Time) string {
		if at.IsZero() {
			return "<none>"
		}
		return at.UTC().Format(time.RFC3339Nano)
	}
	assert.True(t, got.Equal(want), "%s = %s, want %s", what, show(got), show(want))
}

// hostOutage is a host's outage clocks (store.HostContact).
type hostOutage struct {
	FirstFailureAt, LastFailureAt, DroppedAt *time.Time
	OutageElapsed                            time.Duration
}

func (g *gateDeliveryWorld) outage(t *testing.T, host string) hostOutage {
	t.Helper()
	c, _ := hostContact(t, g.contacts, host)
	return hostOutage{FirstFailureAt: c.FirstFailureAt, LastFailureAt: c.LastFailureAt, DroppedAt: c.DroppedAt, OutageElapsed: c.OutageElapsed}
}

// postsOf is how many POSTs of activityID the peers got.
func (g *gateDeliveryWorld) postsOf(activityID string) int {
	return len(g.peers.statusesOf(activityID))
}

// assertParked checks a row the gate refused: released with ReleaseParked,
// still pending, class host_paced, attempts and rate_limited_streak as
// stored before the claim, no counted failure. The next attempt is checked
// by the caller.
func (g *gateDeliveryWorld) assertParked(t *testing.T, activityID, inbox string, attempts, streak int) {
	t.Helper()
	d := g.h.delivery(t, activityID, inbox)
	assert.Equal(t, store.DeliveryStatePending, d.State, "%s: a refused row stays pending (never poisoned)", activityID)
	assert.Equal(t, store.DeliveryClassHostPaced, d.LastErrorClass, "%s: last error class", activityID)
	assert.Equal(t, attempts, d.Attempts, "%s: attempts unchanged by the park", activityID)
	assert.Equal(t, streak, d.RateLimitedStreak, "%s: rate_limited_streak unchanged by the park", activityID)
	g.assertCounted(t, activityID, inbox, 0, activityID+": a park counts no failure")
}

// DoD 4: a delivery 429 hold on a host until T+5m, stored and loaded by the
// gate at start. A Group delivery and a legacy delivery at its attempt cap
// are claimed: nothing is POSTed, and each row is parked attempt-neutral
// until T+5m, the legacy row not poisoned, the host's outage clocks
// untouched.
func TestGateDelivery_HeldHostParksGroupAndLegacyWithoutPost(t *testing.T) {
	const host = "held.example"
	g := newGateDeliveryWorld(t, host)
	holdEnd := g.T.Add(5 * time.Minute)
	g.storeHostHold(t, host, "delivery_rate_limited_until", holdEnd)
	g.restart(t)

	inbox := followInboxes(t, g.h, host, 1)[0]
	group := g.seedGroup(t, "gate-b4-group", inbox)
	g.setRowCounters(t, group, inbox, 0, 1)
	legacyInbox := "https://" + host + "/c/tech/inbox"
	legacy := g.seedLegacy(t, "gate-b4", legacyInbox)
	g.setRowCounters(t, legacy, legacyInbox, 7, 0) // the claim makes it 8, the cap
	before := g.outage(t, host)

	drain(t, g.w)

	assert.Equal(t, 0, g.postsOf(group)+g.postsOf(legacy), "no POST is sent to a host under a delivery hold")
	g.assertParked(t, group, inbox, 0, 1)
	assertAt(t, holdEnd, g.nextAttemptAt(t, group, inbox), "Group row next attempt")
	g.assertParked(t, legacy, legacyInbox, 7, 0)
	assertAt(t, holdEnd, g.nextAttemptAt(t, legacy, legacyInbox), "legacy row next attempt")
	assert.Equal(t, before, g.outage(t, host), "a refusal moves no outage clock")
}

// DoD 5 (guard): a fetch 429 hold does not hold deliveries.
func TestGateDelivery_FetchHoldDoesNotHoldDelivery(t *testing.T) {
	const host = "fetch-held.example"
	g := newGateDeliveryWorld(t, host)
	g.storeHostHold(t, host, "fetch_rate_limited_until", g.T.Add(5*time.Minute))
	g.restart(t)

	inbox := followInboxes(t, g.h, host, 1)[0]
	id := g.seedGroup(t, "gate-b5", inbox)
	drain(t, g.w)

	assert.Equal(t, 1, g.postsOf(id), "the delivery is sent despite the fetch hold")
	assert.Equal(t, store.DeliveryStateDelivered, g.h.delivery(t, id, inbox).State)
}

// DoD 6: two Delivery turns open on host A fill its cap of 2. A third
// delivery to A is parked attempt-neutral, and the same drain goes on to
// deliver host B's delivery.
func TestGateDelivery_FullHostParksAndWorkerMovesOn(t *testing.T) {
	const busy, free = "busy.example", "free.example"
	g := newGateDeliveryWorld(t, busy, free)

	wall := time.Now()
	for i, at := range []time.Time{wall, wall.Add(100 * time.Millisecond)} {
		turn, d := g.gate.Acquire(busy, hostgate.Delivery, fmt.Sprintf("open-%d", i+1), at)
		require.True(t, d.Go, "open turn %d on %s: %+v", i+1, busy, d)
		t.Cleanup(func() { _ = turn.Done(context.Background(), hostgate.Local) })
	}

	busyInbox := followInboxes(t, g.h, busy, 1)[0]
	freeInbox := followInboxes(t, g.h, free, 1)[0]
	parked := g.seedGroup(t, "gate-b6-busy", busyInbox)
	sent := g.seedGroup(t, "gate-b6-free", freeInbox)

	drain(t, g.w)

	assert.Equal(t, 0, g.postsOf(parked), "no POST to a host whose 2 Delivery turns are open")
	g.assertParked(t, parked, busyInbox, 0, 0)
	assert.Equal(t, 1, g.postsOf(sent), "the other host's delivery is sent in the same drain")
	assert.Equal(t, store.DeliveryStateDelivered, g.h.delivery(t, sent, freeInbox).State)
}

// DoD 7: a Group delivery answered 429 Retry-After 120 at T is released
// rate-limited until T+120s (streak +1, attempt handed back), and the host's
// delivery hold is stored until T+120s; no outage clock or counted failure
// moves.
func TestGateDelivery_GroupTooManyRequestsStoresHold(t *testing.T) {
	const host = "ra.example"
	g := newGateDeliveryWorld(t, host)
	g.peers.setRespond(func(string, string, string) (int, string) { return http.StatusTooManyRequests, "120" })

	inbox := followInboxes(t, g.h, host, 1)[0]
	id := g.seedGroup(t, "gate-b7", inbox)
	before := g.outage(t, host)

	drain(t, g.w)

	require.Equal(t, 1, g.postsOf(id), "the one POST is answered 429")
	d := g.h.delivery(t, id, inbox)
	assert.Equal(t, store.DeliveryStatePending, d.State)
	assert.Equal(t, 0, d.Attempts, "a 429 hands its attempt back")
	assert.Equal(t, 1, d.RateLimitedStreak, "rate_limited_streak one higher")
	assertAt(t, g.T.Add(120*time.Second), d.NextAttemptAt, "next attempt")
	g.assertCounted(t, id, inbox, 0, "a 429 is not a counted failure")
	assert.Equal(t, before, g.outage(t, host), "a 429 moves no outage clock")
	assertAt(t, g.T.Add(120*time.Second), g.deliveryHold(t, host), "instances.delivery_rate_limited_until")
}

// DoD 8: a Group 429 with no Retry-After holds the row and the host for the
// worker's backoff from attempts + rate_limited_streak (BackoffBase 30s,
// attempts 1), not the gate's flat base.
func TestGateDelivery_GroupTooManyRequestsWithoutRetryAfterUsesRowBackoff(t *testing.T) {
	for _, tc := range []struct {
		name   string
		streak int
		want   time.Duration
	}{
		{name: "streak 0", streak: 0, want: 30 * time.Second},
		{name: "streak 2", streak: 2, want: 120 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const host = "backoff.example"
			g := newGateDeliveryWorld(t, host)
			g.peers.setRespond(func(string, string, string) (int, string) { return http.StatusTooManyRequests, "" })

			inbox := followInboxes(t, g.h, host, 1)[0]
			id := g.seedGroup(t, "gate-b8", inbox)
			g.setRowCounters(t, id, inbox, 0, tc.streak) // the claim makes attempts 1

			drain(t, g.w)

			require.Equal(t, 1, g.postsOf(id), "the one POST is answered 429")
			assertAt(t, g.T.Add(tc.want), g.nextAttemptAt(t, id, inbox), "next attempt")
			assertAt(t, g.T.Add(tc.want), g.deliveryHold(t, host), "instances.delivery_rate_limited_until")
		})
	}
}

// DoD 9: the T+120s hold a worker stored (DoD 8, streak 2) survives a
// restart: a new gate and a new worker on the same database at T+60s park
// another Group delivery to the host until T+120s without a POST.
func TestGateDelivery_StoredHoldSurvivesWorkerRestart(t *testing.T) {
	const host = "restart.example"
	g := newGateDeliveryWorld(t, host)
	g.peers.setRespond(func(string, string, string) (int, string) { return http.StatusTooManyRequests, "" })

	inboxes := followInboxes(t, g.h, host, 2)
	first := g.seedGroup(t, "gate-b9-first", inboxes[0])
	g.setRowCounters(t, first, inboxes[0], 0, 2)
	drain(t, g.w)
	require.Equal(t, 1, g.postsOf(first), "the first delivery's POST is answered 429")
	assertAt(t, g.T.Add(120*time.Second), g.deliveryHold(t, host), "instances.delivery_rate_limited_until before the restart")

	g.peers.answerAll(http.StatusAccepted)
	g.clock.advance(60 * time.Second)
	g.restart(t)
	second := g.seedGroup(t, "gate-b9-second", inboxes[1])

	drain(t, g.w)

	assert.Equal(t, 0, g.postsOf(second), "no POST to the host before T+120s after the restart")
	g.assertParked(t, second, inboxes[1], 0, 0)
	assertAt(t, g.T.Add(120*time.Second), g.nextAttemptAt(t, second, inboxes[1]), "second row next attempt")
}

// DoD 10: a legacy delivery answered 429 at T (BackoffBase 30s, attempts 1)
// goes through releaseOrPoison as today (attempt used, next attempt T+30s,
// poisoned at the cap), and the host's delivery hold is the longer of
// Retry-After and backoff(attempts).
func TestGateDelivery_LegacyTooManyRequestsStoresHold(t *testing.T) {
	for _, tc := range []struct {
		name        string
		retryAfter  string
		maxAttempts int
		wantState   store.DeliveryState
		wantNext    time.Duration // checked only for a pending row
		wantHold    time.Duration
	}{
		{name: "Retry-After 120", retryAfter: "120", maxAttempts: 8,
			wantState: store.DeliveryStatePending, wantNext: 30 * time.Second, wantHold: 120 * time.Second},
		{name: "no Retry-After", retryAfter: "", maxAttempts: 8,
			wantState: store.DeliveryStatePending, wantNext: 30 * time.Second, wantHold: 30 * time.Second},
		{name: "Retry-After 120 at the cap", retryAfter: "120", maxAttempts: 1,
			wantState: store.DeliveryStatePoisoned, wantHold: 120 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const host = "legacy-ra.example"
			g := newGateDeliveryWorld(t, host)
			g.w = g.gateWorker(t, g.gate, func(o *WorkerOptions) { o.MaxAttempts = tc.maxAttempts })
			g.peers.setRespond(func(string, string, string) (int, string) { return http.StatusTooManyRequests, tc.retryAfter })

			inbox := "https://" + host + "/c/tech/inbox"
			id := g.seedLegacy(t, "gate-b10", inbox)

			drain(t, g.w)

			require.Equal(t, 1, g.postsOf(id), "the one POST is answered 429")
			d := g.h.delivery(t, id, inbox)
			assert.Equal(t, tc.wantState, d.State, "releaseOrPoison as today")
			assert.Equal(t, 1, d.Attempts, "the legacy 429 uses its attempt")
			if tc.wantState == store.DeliveryStatePending {
				assertAt(t, g.T.Add(tc.wantNext), d.NextAttemptAt, "next attempt")
			}
			assertAt(t, g.T.Add(tc.wantHold), g.deliveryHold(t, host), "instances.delivery_rate_limited_until")
		})
	}
}

// turnsOn is the Delivery turns the harness's gates granted for host and the
// outcome of every one finished, in order.
func (g *gateDeliveryWorld) turnsOn(host string) (granted int, done []hostgate.Outcome) {
	for _, ev := range g.turnEvents() {
		if ev.Host != host || ev.Class != hostgate.Delivery {
			continue
		}
		if ev.Done {
			done = append(done, ev.Outcome)
		} else {
			granted++
		}
	}
	return granted, done
}

// postsSince is every POST the peers got after the first n, in order.
func (g *gateDeliveryWorld) postsSince(n int) []specPost {
	g.peers.mu.Lock()
	defer g.peers.mu.Unlock()
	if n >= len(g.peers.posts) {
		return nil
	}
	return append([]specPost(nil), g.peers.posts[n:]...)
}

// arrivalLog is the wall-clock time each POST reached a peer, by activity id.
type arrivalLog struct {
	mu sync.Mutex
	at map[string][]time.Time
}

func (a *arrivalLog) of(activityID string) []time.Time {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]time.Time(nil), a.at[activityID]...)
}

// respondTimed has the peers answer through fn and records the wall-clock
// time every POST arrived, before it is answered.
func (g *gateDeliveryWorld) respondTimed(fn func(host, path, activityID string) (int, string)) *arrivalLog {
	log := &arrivalLog{at: map[string][]time.Time{}}
	g.peers.setRespond(func(host, path, activityID string) (int, string) {
		log.mu.Lock()
		log.at[activityID] = append(log.at[activityID], time.Now())
		log.mu.Unlock()
		return fn(host, path, activityID)
	})
	return log
}

// seedModeratorRemoval puts the legacy Person actor (wActorDID) on Group
// one's roster, listed to its peers, and enqueues that moderator's removal
// Announce named name to inbox; it returns the Announce's id.
func (g *gateDeliveryWorld) seedModeratorRemoval(t *testing.T, name, inbox string) string {
	t.Helper()
	ctx := context.Background()
	const recordURI = "at://did:plc:gdgroupone000000000000000/social.coves.community.moderator/3kgatemod"
	_, err := g.h.conn.ExecContext(ctx, `
		INSERT INTO hosted_community_roles (community_did, member_did, role, record_uri, record_created_at)
		VALUES ($1, $2, 'moderator', $3, now()) ON CONFLICT DO NOTHING`, gdGroupOneDID, wActorDID, recordURI)
	require.NoError(t, err)
	_, err = g.h.conn.ExecContext(ctx, `
		INSERT INTO hosted_community_moderator_listings (record_uri, community_did, member_did, object_id)
		VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING`, recordURI, gdGroupOneDID, wActorDID, wActorID)
	require.NoError(t, err)
	id := "https://coves.social/ap/activity/gate-removal-" + name
	removal, err := GroupAnnounceRemoval(GroupRemoval{
		GroupActorID: gdGroupOneActorID,
		ActorID:      wActorID,
		ObjectID:     "https://coves.social/ap/object/removed-" + name,
		Summary:      "spam",
		DeleteID:     id + "/delete",
	}, id)
	require.NoError(t, err)
	tx, err := g.h.conn.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	require.NoError(t, g.h.enqueuer.EnqueueGroupAnnounce(ctx, tx, gdGroupOneDID, gdGroupOneActorID, wActorDID,
		removal, []string{inbox}))
	require.NoError(t, tx.Commit())
	return id
}

// Review r1 finding 3: a moderation delivery whose moderator is cancelled
// after its claim (the operator's mark lands once the POST's Delivery turn
// is granted) is parked before its POST, and that turn is Done Local. Two
// such cancellations on one host would otherwise keep both of its Delivery
// slots (cap 2) open for good, since the gate never reclaims an open turn:
// a later delivery to the host is still sent.
func TestGateDelivery_ModeratorCancelledBeforeThePostReleasesTheTurn(t *testing.T) {
	const host = "cancel-turn.example"
	g := newGateDeliveryWorld(t, host)
	var cancelling sync.Map // activity id -> struct{}: mark its moderator cancelled at its grant
	g.gate = g.newGate(t, func(o *hostgate.Options) {
		record := o.Observe
		o.Observe = func(ev hostgate.TurnEvent) {
			record(ev)
			if ev.Done || ev.Host != host {
				return
			}
			cancelling.Range(func(id, _ any) bool {
				_, err := g.h.conn.ExecContext(context.Background(), `
					UPDATE outbound_deliveries SET reroute_reason = $2
					WHERE activity_id = $1 AND state = 'pending' AND claimed_until IS NOT NULL`,
					id, store.DeliveryAwaitingServicePerson)
				if err != nil {
					t.Errorf("cancel the moderator of %v: %v", id, err)
				}
				return true
			})
		}
	})
	g.w = g.gateWorker(t, g.gate, nil)

	inboxes := followInboxes(t, g.h, host, 3)
	var cancelled []string
	for i, inbox := range inboxes[:2] {
		id := g.seedModeratorRemoval(t, fmt.Sprintf("cancelled-%d", i+1), inbox)
		cancelling.Store(id, struct{}{})
		cancelled = append(cancelled, id)
	}

	drain(t, g.w)

	for i, id := range cancelled {
		assert.Equal(t, 0, g.postsOf(id), "%s: not sent once its moderator is cancelled", id)
		d := g.h.delivery(t, id, inboxes[i])
		assert.Equal(t, store.DeliveryStatePending, d.State, "%s: parked, still pending", id)
		assert.Equal(t, store.DeliveryAwaitingServicePerson, d.LastErrorClass, "%s: parked awaiting the service Person", id)
	}
	granted, done := g.turnsOn(host)
	assert.Equal(t, 2, granted, "one Delivery turn per claimed moderation delivery")
	assert.Equal(t, []hostgate.Outcome{hostgate.Local, hostgate.Local}, done, "each turn is Done Local, none left open")

	cancelling.Clear()
	next := g.seedGroup(t, "gate-r1-after-cancel", inboxes[2])
	drain(t, g.w)

	assert.Equal(t, 1, g.postsOf(next), "the next delivery to the host is sent: no slot was kept by a cancelled delivery")
	assert.Equal(t, store.DeliveryStateDelivered, g.h.delivery(t, next, inboxes[2]).State)
}
