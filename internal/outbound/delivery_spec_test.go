package outbound

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/errors"
	"tidepool/internal/nodeinfo"
	"tidepool/internal/store"
	"tidepool/internal/testutil"
)

// The Group delivery retry, outage and settle spec ("Group delivery
// retry, outage and settle" in docs/PROTOCOL.md), tests 1-9; tests
// 10-13 are in delivery_spec_hold_clock_test.go. Every test drives the real Worker and HostProbe over the real
// store, against httptest peers reached through hostRewrite, on one fake
// clock shared by the worker, the enqueuer and the probe. Time moves only by
// advancing that clock: a row released for a retry is claimed again once the
// fake clock passes its next_attempt_at (design note D1), so these tests
// never touch next_attempt_at, counters or failure stamps with SQL.

// specRetryStep is one retry interval of a failing row: longer than the 1h
// backoff cap, so a released row is due again at every step.
const specRetryStep = 61 * time.Minute

// specStepsToDead is how many retry steps after a row's first failure the
// host's failures first span 72h (71 * 61m = 72h11m).
const specStepsToDead = 71

// specClock is the fake clock the worker, enqueuer and probe share.
type specClock struct{ ns atomic.Int64 }

func (c *specClock) Now() time.Time          { return time.Unix(0, c.ns.Load()) }
func (c *specClock) advance(d time.Duration) { c.ns.Add(int64(d)) }
func newSpecClock(start time.Time) *specClock {
	c := &specClock{}
	c.ns.Store(start.UnixNano())
	return c
}

// specPost is one POST a spec peer received and the status it answered.
type specPost struct {
	host, path, activityID string
	status                 int
}

// specPeers is a set of httptest follower hosts. Each serves nodeinfo
// (answering while its nodeinfo is up, 503 otherwise) and answers inbox
// POSTs through respond, recording every POST in arrival order.
type specPeers struct {
	mu         sync.Mutex
	posts      []specPost
	gets       map[string]int
	nodeinfoUp map[string]bool
	respond    func(host, path, activityID string) (status int, retryAfter string)
	routes     map[string]string
}

func newSpecPeers(t *testing.T, hosts ...string) *specPeers {
	t.Helper()
	p := &specPeers{gets: map[string]int{}, nodeinfoUp: map[string]bool{}, routes: map[string]string{}}
	p.answerAll(http.StatusServiceUnavailable)
	for _, host := range hosts {
		host := host
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodGet {
				p.mu.Lock()
				p.gets[host]++
				up := p.nodeinfoUp[host]
				p.mu.Unlock()
				if !up {
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				switch r.URL.Path {
				case "/.well-known/nodeinfo":
					_, _ = fmt.Fprintf(w, `{"links":[{"rel":"http://nodeinfo.diaspora.software/ns/schema/2.0","href":"https://%s/nodeinfo/2.0"}]}`, host)
				case "/nodeinfo/2.0":
					_, _ = fmt.Fprint(w, `{"version":"2.0","software":{"name":"lemmy","version":"0.19.5"}}`)
				default:
					http.NotFound(w, r)
				}
				return
			}
			body, _ := io.ReadAll(r.Body)
			var activity struct {
				ID string `json:"id"`
			}
			_ = json.Unmarshal(body, &activity)
			p.mu.Lock()
			status, retryAfter := p.respond(host, r.URL.Path, activity.ID)
			p.posts = append(p.posts, specPost{host: host, path: r.URL.Path, activityID: activity.ID, status: status})
			p.mu.Unlock()
			if retryAfter != "" {
				w.Header().Set("Retry-After", retryAfter)
			}
			w.WriteHeader(status)
		}))
		t.Cleanup(srv.Close)
		p.routes[host] = srv.Listener.Addr().String()
	}
	return p
}

// answerAll has every host answer every POST with status.
func (p *specPeers) answerAll(status int) {
	p.setRespond(func(string, string, string) (int, string) { return status, "" })
}

// refuseOnly has every host answer status to activityID's POSTs and 202 to
// every other POST.
func (p *specPeers) refuseOnly(activityID string, status int) {
	p.setRespond(func(_, _, id string) (int, string) {
		if id == activityID {
			return status, ""
		}
		return http.StatusAccepted, ""
	})
}

func (p *specPeers) setRespond(fn func(host, path, activityID string) (int, string)) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.respond = fn
}

func (p *specPeers) setNodeinfo(host string, up bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.nodeinfoUp[host] = up
}

func (p *specPeers) getsTo(host string) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.gets[host]
}

func (p *specPeers) postCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.posts)
}

// postsTo is the activity id of every POST host got at path, in order.
func (p *specPeers) postsTo(host, path string) []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	ids := []string{}
	for _, post := range p.posts {
		if post.host == host && post.path == path {
			ids = append(ids, post.activityID)
		}
	}
	return ids
}

// statusesOf is the status of every POST of activityID, in order.
func (p *specPeers) statusesOf(activityID string) []int {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := []int{}
	for _, post := range p.posts {
		if post.activityID == activityID {
			out = append(out, post.status)
		}
	}
	return out
}

func (p *specPeers) sender() *ap.Client {
	return ap.NewClient(ap.ClientOptions{
		HTTPClient:   &http.Client{Transport: hostRewrite{routes: p.routes}},
		PerHostRPS:   1000,
		PerHostBurst: 1000,
	})
}

// deliverySpecWorld is the Group delivery harness with host contacts, a fake
// clock, spec peers, a worker and a probe, all on the one clock. The
// harness's enqueuer is replaced by one on the fake clock with host contacts
// wired, so the enqueue helpers write rows as production does.
type deliverySpecWorld struct {
	h        *groupDeliveryHarness
	clock    *specClock
	contacts store.HostContacts
	peers    *specPeers
	w        *Worker
	probe    *HostProbe
}

func newDeliverySpecWorld(t *testing.T, hosts ...string) *deliverySpecWorld {
	t.Helper()
	h := newGroupDeliveryHarness(t)
	testutil.TruncateIfExists(t, h.conn, "hosted_community_moderation_owed")
	s := &deliverySpecWorld{
		h:        h,
		clock:    newSpecClock(time.Now()),
		contacts: store.NewHostContacts(h.conn),
		peers:    newSpecPeers(t, hosts...),
	}
	h.enqueuer = newTestEnqueuer(t, h.conn, nil, func(o *EnqueuerOptions) {
		o.HostContacts = s.contacts
		o.Now = s.clock.Now
	})
	s.w = s.worker(t, nil)
	s.probe = s.newProbe(t, false)
	return s
}

// worker is a Worker on the fake clock sending to the spec peers, with the
// spec's defaults: MaxAttempts 8, backoff from 30s.
func (s *deliverySpecWorld) worker(t *testing.T, opts func(*WorkerOptions)) *Worker {
	t.Helper()
	return s.h.worker(t, s.peers.sender(), func(o *WorkerOptions) {
		o.HostContacts = s.contacts
		o.Now = s.clock.Now
		o.HostRate = 1000
		o.MaxAttempts = 8
		o.BackoffBase = DefaultBackoffBase
		o.CausalWaitBudget = 365 * 24 * time.Hour
		if opts != nil {
			opts(o)
		}
	})
}

func (s *deliverySpecWorld) newProbe(t *testing.T, disabled bool) *HostProbe {
	t.Helper()
	fetcher, err := nodeinfo.NewFetcher(&http.Client{Transport: hostRewrite{routes: s.peers.routes}}, "tidepool-test/1.0")
	require.NoError(t, err)
	probe, err := NewHostProbe(HostProbeOptions{
		Contacts:   s.contacts,
		Instances:  store.NewInstances(s.h.conn),
		Discoverer: fetcher,
		Scheme:     "https",
		Now:        s.clock.Now,
		Disabled:   disabled,
	})
	require.NoError(t, err)
	return probe
}

// drain runs w's claims until nothing is claimable at the fake clock's now.
func drain(t *testing.T, w *Worker) int {
	t.Helper()
	for n := 0; n < 500; n++ {
		worked, err := w.DeliverNext(context.Background())
		require.NoError(t, err)
		if !worked {
			return n
		}
	}
	t.Fatal("the queue did not drain in 500 claims")
	return 0
}

// step advances the clock by d and drains the worker.
func (s *deliverySpecWorld) step(t *testing.T, d time.Duration) {
	t.Helper()
	s.clock.advance(d)
	drain(t, s.w)
}

// retrySteps runs n retry steps: each advances the clock one retry interval,
// runs the probe when withProbe, then drains the worker.
func (s *deliverySpecWorld) retrySteps(t *testing.T, n int, withProbe bool) {
	t.Helper()
	for range n {
		s.clock.advance(specRetryStep)
		if withProbe {
			require.NoError(t, s.probe.RunOnce(context.Background()))
		}
		drain(t, s.w)
	}
}

// state is the row's state and held reason, without its error class.
func (s *deliverySpecWorld) state(t *testing.T, activityID, inbox string) shedRow {
	t.Helper()
	return s.h.shedRow(t, activityID, inbox, shedRow{})
}

var (
	specPending  = shedRow{state: string(store.DeliveryStatePending)}
	specHeldHost = shedRow{state: string(store.DeliveryStateHeld), heldReason: "host"}
)

// assertCounted checks the row's counted_failures (design note D3).
func (s *deliverySpecWorld) assertCounted(t *testing.T, activityID, inbox string, want int, msg string) {
	t.Helper()
	var n int
	err := s.h.conn.QueryRowContext(context.Background(), `
		SELECT counted_failures FROM outbound_deliveries WHERE activity_id = $1 AND target_inbox = $2`,
		activityID, inbox).Scan(&n)
	if assert.NoError(t, err, "read counted_failures of %s (column added by design note D3)", activityID) {
		assert.Equal(t, want, n, msg)
	}
}

func (s *deliverySpecWorld) nextAttemptAt(t *testing.T, activityID, inbox string) time.Time {
	t.Helper()
	var at time.Time
	require.NoError(t, s.h.conn.QueryRowContext(context.Background(), `
		SELECT next_attempt_at FROM outbound_deliveries WHERE activity_id = $1 AND target_inbox = $2`,
		activityID, inbox).Scan(&at))
	return at
}

// dropReason is host's fan-out drop reason, "" while it is not dropped.
func (s *deliverySpecWorld) dropReason(t *testing.T, host string) string {
	t.Helper()
	var reason string
	err := s.h.conn.QueryRowContext(context.Background(), `
		SELECT CASE WHEN fanout_dropped_at IS NULL THEN '' ELSE COALESCE(fanout_drop_reason, '?') END
		FROM instances WHERE host = $1`, host).Scan(&reason)
	if err != nil {
		require.ErrorIs(t, err, sql.ErrNoRows)
		return ""
	}
	return reason
}

// hostSnapshot is host's instances row (its contact and drop clocks), less
// the enqueue's work stamp; "absent" when it has none.
func (s *deliverySpecWorld) hostSnapshot(t *testing.T, host string) string {
	t.Helper()
	var snap string
	require.NoError(t, s.h.conn.QueryRowContext(context.Background(), `
		SELECT COALESCE((SELECT (to_jsonb(i) - 'fanout_last_enqueued_at')::text FROM instances i WHERE host = $1), 'absent')`,
		host).Scan(&snap))
	return snap
}

// rowSnapshot is the whole outbound_deliveries row.
func (s *deliverySpecWorld) rowSnapshot(t *testing.T, activityID, inbox string) string {
	t.Helper()
	var snap string
	require.NoError(t, s.h.conn.QueryRowContext(context.Background(), `
		SELECT to_jsonb(d)::text FROM outbound_deliveries d WHERE activity_id = $1 AND target_inbox = $2`,
		activityID, inbox).Scan(&snap))
	return snap
}

// specKind is one kind of Group row: an owed ban (Announce{Block}) or a
// non-owed Announce{Create}.
type specKind struct {
	name    string
	enqueue func(t *testing.T, s *deliverySpecWorld, id, inbox string)
	settled shedRow // the row once it settles at MaxAttempts counted failures
}

var (
	specOwedBan = specKind{
		name: "owed ban",
		enqueue: func(t *testing.T, s *deliverySpecWorld, id, inbox string) {
			enqueueOutageBan(t, s.h, id, inbox)
		},
		settled: shedRow{state: string(store.DeliveryStateCancelled), errorClass: store.CancelClassHostRefused},
	}
	specCreate = specKind{
		name: "Announce{Create}",
		enqueue: func(t *testing.T, s *deliverySpecWorld, id, inbox string) {
			s.h.seedPending(t, id, inbox, 0)
		},
		settled: shedRow{state: string(store.DeliveryStatePoisoned)},
	}
)

func specActivity(name string) string { return "https://coves.social/ap/activity/spec-" + name }

// Spec test 1: a 3h outage, then the host recovers, then one 400. The
// outage failures never count; the 400 after the recovery is at most the
// row's first counted failure, so it does not settle.
func TestDeliverySpec_01_OutageThenRecoveryThenOne4xxDoesNotSettle(t *testing.T) {
	const host = "recovers.example"
	for _, kind := range []specKind{specOwedBan, specCreate} {
		t.Run(kind.name, func(t *testing.T) {
			s := newDeliverySpecWorld(t, host)
			inboxes := followInboxes(t, s.h, host, 2)
			row := specActivity("t1-row")
			kind.enqueue(t, s, row, inboxes[0])

			// 3h of 503s: the first failure, then hourly retries.
			s.step(t, time.Minute)
			s.retrySteps(t, 3, false)

			// The host recovers: a minute later a delivery on its other
			// line is accepted.
			s.peers.refuseOnly(row, http.StatusBadRequest)
			s.clock.advance(time.Minute)
			accepted := specActivity("t1-accepted")
			s.h.seedPending(t, accepted, inboxes[1], 0)
			drain(t, s.w)
			assert.Equal(t, store.DeliveryStateDelivered, s.h.delivery(t, accepted, inboxes[1]).State,
				"the recovered host accepts the other line's delivery")

			// One 400.
			s.retrySteps(t, 1, false)
			assert.Equal(t, []int{503, 503, 503, 503, 400}, s.peers.statusesOf(row),
				"the row is retried hourly through the 3h outage by the fake clock, then answered 400 once")
			assert.Equal(t, specPending, s.state(t, row, inboxes[0]), "one 400 after a recovery does not settle the row")
			assert.Equal(t, "", s.dropReason(t, host), "a 3h outage does not drop the host")
			var counted int
			err := s.h.conn.QueryRowContext(context.Background(), `
				SELECT counted_failures FROM outbound_deliveries WHERE activity_id = $1`, row).Scan(&counted)
			if assert.NoError(t, err, "read counted_failures (column added by design note D3)") {
				assert.LessOrEqual(t, counted, 1, "outage failures never count: counted_failures is 0 or 1")
			}
		})
	}
}

// Spec test 2: a live host refuses one row while accepting deliveries on
// another line between its attempts. The first failure never counts, so the
// row settles at its 9th failure, when counted_failures reaches 8: an owed
// kind cancelled host_refused, another kind poisoned. The row queued behind
// it on its line goes out only after it settles.
func TestDeliverySpec_02_LiveHostRefusalSettlesAtMaxAttemptsAndTheLineDrains(t *testing.T) {
	const host = "refuses-one.example"
	for _, kind := range []specKind{specOwedBan, specCreate} {
		t.Run(kind.name, func(t *testing.T) {
			s := newDeliverySpecWorld(t, host)
			inboxes := followInboxes(t, s.h, host, 2)
			refused, behind := specActivity("t2-refused"), specActivity("t2-behind")
			kind.enqueue(t, s, refused, inboxes[0])
			s.h.seedPending(t, behind, inboxes[0], 0)
			s.peers.refuseOnly(refused, http.StatusBadRequest)

			// Each round: the refused row fails, then a minute later the
			// host accepts a delivery on its other line.
			for round := 1; round <= 9; round++ {
				if round == 1 {
					s.step(t, time.Minute)
				} else {
					s.step(t, specRetryStep)
				}
				s.clock.advance(time.Minute)
				s.h.seedPending(t, specActivity(fmt.Sprintf("t2-accepted-%d", round)), inboxes[1], 0)
				drain(t, s.w)
				if round < 9 {
					assert.Equal(t, specPending, s.state(t, refused, inboxes[0]),
						"round %d: below 8 counted failures the row stays pending", round)
					assert.NotContains(t, s.peers.postsTo(host, "/inbox/1"), behind,
						"round %d: the row behind the refused one is not sent while it is pending", round)
				}
			}
			assert.Len(t, s.peers.statusesOf(refused), 9,
				"the refused row is retried by the fake clock until its 9th failure")
			assert.Equal(t, kind.settled, s.h.shedRow(t, refused, inboxes[0], kind.settled),
				"the 9th failure (8 counted) settles the row")
			s.assertCounted(t, refused, inboxes[0], 8, "every failure after the first counted")
			assert.Zero(t, owedBanMarkers(t, s.h), "a host_refused cancel records nothing owed")

			drain(t, s.w)
			assert.Equal(t, store.DeliveryStateDelivered, s.h.delivery(t, behind, inboxes[0]).State,
				"the line drains once the refused row settles")
			line := s.peers.postsTo(host, "/inbox/1")
			if assert.NotEmpty(t, line) {
				assert.Equal(t, behind, line[len(line)-1], "the row behind is sent after every attempt of the refused row")
			}
		})
	}
}

// Spec test 3: a host that accepts nothing. Its rows never settle; it is
// dropped dead once its failures span 72h from the first, and its rows are
// held; at the 1-month probe, 30 days after the hold, the non-owed row is
// cancelled host_dropped_stale and the owed rows stay held; when the host
// answers again the 2-month probe restores it and the owed rows go out in
// seq order.
func TestDeliverySpec_03_HostAcceptingNothingIsDeadAt72hAndRestoresInOrder(t *testing.T) {
	const host = "accepts-nothing.example"
	ctx := context.Background()
	s := newDeliverySpecWorld(t, host)
	inboxes := followInboxes(t, s.h, host, 2)
	firstBan, create, secondBan := specActivity("t3-ban-1"), specActivity("t3-create"), specActivity("t3-ban-2")
	specOwedBan.enqueue(t, s, firstBan, inboxes[0])
	specCreate.enqueue(t, s, create, inboxes[1])
	specOwedBan.enqueue(t, s, secondBan, inboxes[0])
	rows := []struct{ id, inbox string }{{firstBan, inboxes[0]}, {create, inboxes[1]}, {secondBan, inboxes[0]}}

	s.step(t, time.Minute) // the first failure
	s.retrySteps(t, specStepsToDead-1, true)
	assert.Equal(t, "", s.dropReason(t, host), "71h10m after the first failure the host is not dead yet")
	for _, r := range rows {
		assert.Equal(t, specPending, s.state(t, r.id, r.inbox), "%s never settles while its host is in outage", r.id)
	}
	assert.Len(t, s.peers.statusesOf(firstBan), specStepsToDead,
		"the first ban is retried hourly by the fake clock through the outage")

	s.retrySteps(t, 1, true)
	assert.Equal(t, "dead", s.dropReason(t, host), "the host is dead once its failures span 72h from the first")
	for _, r := range rows {
		assert.Equal(t, specHeldHost, s.state(t, r.id, r.inbox), "%s is held on its dead host", r.id)
		s.assertCounted(t, r.id, r.inbox, 0, "a failure in an outage never counts")
	}

	// Probed at 72h, 1 week and 2 weeks, all failing; then the 1-month
	// probe expires only the non-owed row.
	dropped := s.droppedAt(t, host)
	s.hourlyPasses(t, host, dropped, dropped.Add(store.HostDropHoldWindow-time.Hour), nil)
	assert.Equal(t, specHeldHost, s.state(t, create, inboxes[1]), "29 days after its hold the Create is still held")
	s.hourlyPasses(t, host, dropped, dropped.Add(store.HostDropHoldWindow), nil)
	wantStale := shedRow{state: string(store.DeliveryStateCancelled), errorClass: store.CancelClassHostDroppedStale}
	assert.Equal(t, wantStale, s.h.shedRow(t, create, inboxes[1], wantStale),
		"at the 1-month probe, 30 days after its hold, the non-owed row is cancelled host_dropped_stale")
	assert.Equal(t, specHeldHost, s.state(t, firstBan, inboxes[0]), "an owed row never expires")
	assert.Equal(t, specHeldHost, s.state(t, secondBan, inboxes[0]), "an owed row never expires")

	// The host comes back: its nodeinfo answers and its inbox accepts.
	sentBefore := len(s.peers.postsTo(host, "/inbox/1"))
	createPosts := len(s.peers.postsTo(host, "/inbox/2"))
	s.peers.setNodeinfo(host, true)
	s.peers.answerAll(http.StatusAccepted)
	s.clock.advance(2*store.HostProbeMonth - store.HostDropHoldWindow)
	require.NoError(t, s.probe.RunOnce(ctx))
	assert.Equal(t, "", s.dropReason(t, host), "the successful 2-month probe restores the dead host")
	drain(t, s.w)
	assert.Equal(t, []string{firstBan, secondBan}, s.peers.postsTo(host, "/inbox/1")[sentBefore:],
		"the restored owed rows are sent in seq order")
	for _, id := range []string{firstBan, secondBan} {
		assert.Equal(t, store.DeliveryStateDelivered, s.h.delivery(t, id, inboxes[0]).State)
	}
	assert.Equal(t, wantStale, s.h.shedRow(t, create, inboxes[1], wantStale), "the expired row stays cancelled")
	assert.Len(t, s.peers.postsTo(host, "/inbox/2"), createPosts, "the expired row is never sent again")
}

// Spec test 4: idle time with no attempts never counts. A 400, then 10 days
// with no attempt, then a 503: the host is not dead and the row is not
// settled.
func TestDeliverySpec_04_IdleTenDaysAfterA4xxThenA503(t *testing.T) {
	const host = "idle.example"
	for _, kind := range []specKind{specOwedBan, specCreate} {
		t.Run(kind.name, func(t *testing.T) {
			s := newDeliverySpecWorld(t, host)
			inbox := followInboxes(t, s.h, host, 1)[0]
			row := specActivity("t4-row")
			kind.enqueue(t, s, row, inbox)
			s.peers.answerAll(http.StatusBadRequest)
			s.step(t, time.Minute)
			require.Equal(t, []int{400}, s.peers.statusesOf(row))

			s.clock.advance(10 * 24 * time.Hour) // idle: the worker is not run
			s.peers.answerAll(http.StatusServiceUnavailable)
			drain(t, s.w)
			assert.Equal(t, []int{400, 503}, s.peers.statusesOf(row),
				"the row, due by the fake clock 10 days on, is tried again and answered 503")
			assert.Equal(t, "", s.dropReason(t, host), "10 idle days do not make the host dead")
			assert.Equal(t, specPending, s.state(t, row, inbox), "the row is not settled or held")
			s.assertCounted(t, row, inbox, 0, "with no accepted delivery between them, neither failure counts")
		})
	}
}

// Spec test 5: an emergency stop of 10 days. While OUTBOUND_DISABLED is set
// (the worker loop and probe still run) or OUTBOUND_WORKERS=0 (nothing
// runs), no row changes, no host clock moves and no probe reaches a peer.
// After the stop a failure does not make a host dead: the stopped time
// counts toward nothing.
func TestDeliverySpec_05_EmergencyStopMovesNothing(t *testing.T) {
	const (
		deadHost   = "stopped-dead.example"
		outageHost = "stopped-outage.example"
	)
	for _, tc := range []struct {
		name     string
		disabled bool // OUTBOUND_DISABLED: the loop and probe run under the stop
	}{
		{name: "OUTBOUND_DISABLED", disabled: true},
		{name: "OUTBOUND_WORKERS=0"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			s := newDeliverySpecWorld(t, deadHost, outageHost)
			deadInboxes := followInboxes(t, s.h, deadHost, 2)
			outageInboxes := followInboxes(t, s.h, outageHost, 2)
			rows := []struct{ id, inbox string }{
				{specActivity("t5-dead-ban"), deadInboxes[0]},
				{specActivity("t5-dead-create"), deadInboxes[1]},
				{specActivity("t5-outage-ban"), outageInboxes[0]},
				{specActivity("t5-outage-create"), outageInboxes[1]},
			}
			specOwedBan.enqueue(t, s, rows[0].id, rows[0].inbox)
			specCreate.enqueue(t, s, rows[1].id, rows[1].inbox)

			// The dead host fails from the start; the outage host's rows are
			// enqueued 4 steps before the dead host passes 72h.
			s.step(t, time.Minute)
			s.retrySteps(t, specStepsToDead-5, true)
			specOwedBan.enqueue(t, s, rows[2].id, rows[2].inbox)
			specCreate.enqueue(t, s, rows[3].id, rows[3].inbox)
			drain(t, s.w)
			s.retrySteps(t, 5, true)
			assert.Equal(t, "dead", s.dropReason(t, deadHost), "before the stop: the dead host is dead")
			assert.Equal(t, specHeldHost, s.state(t, rows[1].id, rows[1].inbox), "before the stop: its Create is held")
			assert.Equal(t, "", s.dropReason(t, outageHost), "before the stop: the outage host is in a 5h outage")

			snapshots := map[string]string{}
			for _, r := range rows {
				snapshots[r.id] = s.rowSnapshot(t, r.id, r.inbox)
			}
			hosts := map[string]string{deadHost: s.hostSnapshot(t, deadHost), outageHost: s.hostSnapshot(t, outageHost)}
			gets, posts := s.peers.getsTo(deadHost)+s.peers.getsTo(outageHost), s.peers.postCount()

			// 10 days stopped.
			stopped := s.worker(t, func(o *WorkerOptions) { o.Switches = &ConfigSwitches{Disabled: true} })
			stoppedProbe := s.newProbe(t, true)
			for day := 1; day <= 10; day++ {
				s.clock.advance(24 * time.Hour)
				if tc.disabled {
					require.NoError(t, stoppedProbe.RunOnce(ctx))
					drain(t, stopped)
				}
			}
			for _, r := range rows {
				assert.Equal(t, snapshots[r.id], s.rowSnapshot(t, r.id, r.inbox),
					"%s: nothing is claimed, cancelled, held or restored during the stop", r.id)
			}
			for host, snap := range hosts {
				assert.Equal(t, snap, s.hostSnapshot(t, host), "%s: no host clock moves during the stop", host)
			}
			assert.Equal(t, gets, s.peers.getsTo(deadHost)+s.peers.getsTo(outageHost), "no probe reaches a peer during the stop")
			assert.Equal(t, posts, s.peers.postCount(), "no POST reaches a peer during the stop")

			// The stop ends: the outage host's rows fail again.
			s.step(t, specRetryStep)
			assert.Len(t, s.peers.statusesOf(rows[2].id), 7,
				"6 failures before the stop, then after it the outage host's row is tried again by the fake clock")
			assert.Equal(t, "", s.dropReason(t, outageHost),
				"a failure after 10 stopped days does not make the outage host dead")
			for _, r := range rows[2:] {
				assert.Equal(t, specPending, s.state(t, r.id, r.inbox), "%s is not settled or held after the stop", r.id)
				s.assertCounted(t, r.id, r.inbox, 0, "no failure counted")
			}
		})
	}
}

// Spec test 6: only deliveries decide a host is dead. A host whose nodeinfo
// answers every probe while its inbox answers 503 is dead at 72h. The
// probe then restores it, and the next failure drops it again at once: the
// outage clock continues from its first failure.
func TestDeliverySpec_06_InboxFailingWhileNodeinfoAnswersIsDeadAt72h(t *testing.T) {
	const host = "nodeinfo-only.example"
	ctx := context.Background()
	s := newDeliverySpecWorld(t, host)
	s.peers.setNodeinfo(host, true)
	inbox := followInboxes(t, s.h, host, 1)[0]
	row := specActivity("t6-ban")
	specOwedBan.enqueue(t, s, row, inbox)

	s.step(t, time.Minute)
	s.retrySteps(t, specStepsToDead-1, true)
	assert.Equal(t, "", s.dropReason(t, host), "71h10m after the first failure the host is not dead yet")
	s.retrySteps(t, 1, true)
	assert.Equal(t, "dead", s.dropReason(t, host), "nodeinfo answers do not keep a host whose inbox fails alive past 72h")
	assert.Equal(t, specHeldHost, s.state(t, row, inbox), "the row is held on the dead host")
	tried := len(s.peers.statusesOf(row))
	assert.Equal(t, specStepsToDead+1, tried, "the row was retried hourly by the fake clock")

	s.clock.advance(store.HostProbeOffset(0))
	require.NoError(t, s.probe.RunOnce(ctx))
	assert.Equal(t, "", s.dropReason(t, host), "the 72h probe restores eligibility")
	assert.Equal(t, specPending, s.state(t, row, inbox), "the restore releases the held row")
	drain(t, s.w)
	assert.Len(t, s.peers.statusesOf(row), tried+1, "the released row is tried")
	assert.Equal(t, "dead", s.dropReason(t, host), "the failure after the restore continues the outage: dead again at once")
	assert.Equal(t, specHeldHost, s.state(t, row, inbox), "the row is held again")
}

// Spec test 7: restore races. Two rows on one line to a dead host, both
// held; a restore releases them, the earlier row fails and the host is
// dropped again, a claim runs, then a second restore with the host
// accepting runs concurrent claims. The later row never reaches the peer
// before the earlier one.
func TestDeliverySpec_07_RestoreRaceNeverSendsTheLaterRowFirst(t *testing.T) {
	const host = "restore-race.example"
	ctx := context.Background()
	s := newDeliverySpecWorld(t, host)
	inbox := followInboxes(t, s.h, host, 1)[0]
	earlier, later := specActivity("t7-earlier"), specActivity("t7-later")
	specOwedBan.enqueue(t, s, earlier, inbox)
	specCreate.enqueue(t, s, later, inbox)

	s.step(t, time.Minute)
	s.retrySteps(t, specStepsToDead, false)
	assert.Equal(t, "dead", s.dropReason(t, host), "the host is dead after 72h of failures")
	assert.Equal(t, specHeldHost, s.state(t, earlier, inbox), "the earlier row is held")

	// Release, re-drop, claim.
	restored, err := s.contacts.Restore(ctx, host, s.clock.Now())
	require.NoError(t, err)
	assert.True(t, restored, "the restore releases the dead host")
	s.step(t, time.Minute)
	assert.Equal(t, "dead", s.dropReason(t, host), "the earlier row's failure after the restore drops the host again")
	drain(t, s.w)
	assert.NotContains(t, s.peers.postsTo(host, "/inbox/1"), later, "the later row is not sent while the earlier is unsent")

	// Release with the host accepting; four workers claim at once.
	s.peers.answerAll(http.StatusAccepted)
	restored, err = s.contacts.Restore(ctx, host, s.clock.Now())
	require.NoError(t, err)
	assert.True(t, restored, "the second restore releases the re-dropped host")
	s.clock.advance(time.Minute)
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 10 {
				if worked, err := s.w.DeliverNext(ctx); err != nil || !worked {
					return
				}
			}
		}()
	}
	wg.Wait()
	drain(t, s.w)

	line := s.peers.postsTo(host, "/inbox/1")
	if assert.GreaterOrEqual(t, len(line), 2, "both rows reach the peer once the host accepts") {
		assert.Equal(t, later, line[len(line)-1], "the later row is the last POST on its line")
		assert.Equal(t, earlier, line[len(line)-2], "the earlier row is delivered right before it")
	}
	assert.Equal(t, 1, specCount(line, later), "the later row is sent once, after the earlier row's delivery")
	assert.Equal(t, store.DeliveryStateDelivered, s.h.delivery(t, earlier, inbox).State)
	assert.Equal(t, store.DeliveryStateDelivered, s.h.delivery(t, later, inbox).State)
}

func specCount(ids []string, id string) int {
	n := 0
	for _, got := range ids {
		if got == id {
			n++
		}
	}
	return n
}

// Spec test 8: a 410 from a shared inbox drops the host gone, holding its
// rows. An accepted delivery to the host, a verified inbound activity from
// it and a successful probe each leave the gone drop in place.
func TestDeliverySpec_08_GoneDropIsNeverRestored(t *testing.T) {
	const (
		host        = "gone.example"
		sharedInbox = "https://gone.example/inbox"
	)
	ctx := context.Background()
	s := newDeliverySpecWorld(t, host)
	s.peers.setNodeinfo(host, true)
	s.h.followShared(t, gdGroupOneDID, "https://gone.example/u/1", sharedInbox)
	personal := "https://gone.example/u/2/inbox"
	s.h.follow(t, gdGroupOneDID, "https://gone.example/u/2", personal)
	shared, other := specActivity("t8-shared"), specActivity("t8-personal")
	specCreate.enqueue(t, s, shared, sharedInbox)
	specCreate.enqueue(t, s, other, personal)
	s.peers.setRespond(func(_, path, _ string) (int, string) {
		if path == "/inbox" {
			return http.StatusGone, ""
		}
		return http.StatusAccepted, ""
	})

	s.step(t, time.Minute)
	assert.Equal(t, "gone", s.dropReason(t, host), "a shared inbox's 410 drops the host gone")
	assert.Equal(t, specHeldHost, s.state(t, shared, sharedInbox), "the 410 row is held with the host's others, not poisoned")
	assert.Equal(t, specHeldHost, s.state(t, other, personal), "the host's other row is held")

	for _, signal := range []struct {
		name string
		send func(t *testing.T)
	}{
		{name: "an accepted delivery to the host", send: func(t *testing.T) {
			require.NoError(t, s.contacts.RecordDeliverySuccess(ctx, host, s.clock.Now()))
		}},
		{name: "a verified inbound activity from the host", send: func(t *testing.T) {
			_, err := s.contacts.RecordVerifiedInbound(ctx, host, s.clock.Now())
			require.NoError(t, err)
		}},
		{name: "a successful probe", send: func(t *testing.T) {
			s.clock.advance(25 * time.Hour)
			require.NoError(t, s.probe.RunOnce(ctx))
		}},
	} {
		s.clock.advance(time.Minute)
		signal.send(t)
		drain(t, s.w)
		assert.Equal(t, "gone", s.dropReason(t, host), "after %s the host stays dropped gone", signal.name)
		assert.Equal(t, specHeldHost, s.state(t, other, personal), "after %s the row stays held", signal.name)
	}
	assert.Equal(t, []string{shared}, s.peers.postsTo(host, "/inbox"), "the shared inbox got only the POST it answered 410")
	assert.Empty(t, s.peers.postsTo(host, "/u/2/inbox"), "nothing is sent to the gone host")
}

// failingSigners is a signer provider whose every lookup fails locally, as
// an actor row not yet replicated does.
type failingSigners struct{ calls *atomic.Int32 }

func (f failingSigners) SignerFor(context.Context, string) (*ap.Signer, error) {
	f.calls.Add(1)
	return nil, fmt.Errorf("actor signing key not readable yet")
}

// egressRefusingSender refuses every POST before it leaves, as the egress
// guard refuses a private address.
type egressRefusingSender struct{ calls *atomic.Int32 }

func (e egressRefusingSender) SendActivityAs(context.Context, *ap.Signer, string, any) error {
	e.calls.Add(1)
	return errors.NewValidationError("url", "inbox resolves to a private address")
}

// Spec test 9: 429 storms and local errors never count and never move a
// clock. After many attempts the row has no counted failure, is not settled
// or poisoned, its host's contact and drop clocks are untouched, and its
// next attempt honours Retry-After capped at 1h.
func TestDeliverySpec_09_RateLimitsAndLocalErrorsNeverCountOrMoveClocks(t *testing.T) {
	const host = "storm.example"
	for _, tc := range []struct {
		name       string
		retryAfter string                                         // the peer's 429 Retry-After; "" answers 503 (a local error never reaches it)
		local      func(calls *atomic.Int32) func(*WorkerOptions) // the local failure, counting its calls
		posts      int                                            // POSTs the peer gets over the attempts
		minNext    time.Duration                                  // the next attempt is at least this after the last
		maxNext    time.Duration                                  // and at most this
	}{
		{name: "429 Retry-After 2h", retryAfter: "7200", posts: 12, minNext: time.Hour - time.Minute, maxNext: time.Hour},
		{name: "429 Retry-After 90s", retryAfter: "90", posts: 12, minNext: 90 * time.Second, maxNext: time.Hour},
		{name: "signer error", maxNext: time.Hour, local: func(calls *atomic.Int32) func(*WorkerOptions) {
			return func(o *WorkerOptions) { o.Signers = failingSigners{calls: calls} }
		}},
		{name: "egress guard refusal", maxNext: time.Hour, local: func(calls *atomic.Int32) func(*WorkerOptions) {
			return func(o *WorkerOptions) { o.Sender = egressRefusingSender{calls: calls} }
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newDeliverySpecWorld(t, host)
			var localCalls atomic.Int32
			if tc.local != nil {
				s.w = s.worker(t, tc.local(&localCalls))
			}
			if tc.retryAfter != "" {
				s.peers.setRespond(func(string, string, string) (int, string) {
					return http.StatusTooManyRequests, tc.retryAfter
				})
			}
			inbox := followInboxes(t, s.h, host, 1)[0]
			row := specActivity("t9-row")
			specOwedBan.enqueue(t, s, row, inbox)
			before := s.hostSnapshot(t, host)

			s.step(t, time.Minute)
			s.retrySteps(t, 11, false)
			lastAttempt := s.clock.Now()

			assert.Len(t, s.peers.statusesOf(row), tc.posts, "every attempt due by the fake clock reached the peer")
			if tc.local != nil {
				assert.Equal(t, int32(12), localCalls.Load(), "every attempt due by the fake clock was made and failed locally")
			}
			assert.Equal(t, specPending, s.state(t, row, inbox), "the row is not settled, poisoned or held")
			assert.Equal(t, before, s.hostSnapshot(t, host), "no host clock moved")
			assert.Equal(t, "", s.dropReason(t, host), "the host is not dropped")
			next := s.nextAttemptAt(t, row, inbox)
			assert.True(t, !next.Before(lastAttempt.Add(tc.minNext)) && !next.After(lastAttempt.Add(tc.maxNext)),
				"next attempt %s is %s after the last attempt; want between %s and %s",
				next, next.Sub(lastAttempt), tc.minNext, tc.maxNext)
			s.assertCounted(t, row, inbox, 0, "a 429 or a local error never counts")
		})
	}
}
