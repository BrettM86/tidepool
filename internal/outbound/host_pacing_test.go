package outbound

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/store"
)

// Chunk 18: per-host pacing of Group fan-out. Every POST here crosses real
// HTTP: the worker's Sender is an ap.Client whose transport routes each .example
// hostname to its own httptest server (hostRewrite), so the status, the
// Retry-After header and the arrival times the tests read are the peer's own.
// The AP client's per-host limiter is raised far above the worker's pace so it
// cannot mask (or supply) the pacing under test.

const pacingAuthorActorID = "https://coves.social/ap/actor/did:plc:pacingauthor000000000000"

// hostArrival is one POST a test host received.
type hostArrival struct {
	host, inbox, activityID string
	at                      time.Time
}

// hostResponder answers the n-th (from 1) POST its host received.
type hostResponder func(w http.ResponseWriter, r *http.Request, n int)

func answer(status int) hostResponder {
	return func(w http.ResponseWriter, _ *http.Request, _ int) { w.WriteHeader(status) }
}

// pacingHosts is a set of httptest peers, one per hostname, that record every
// POST's arrival and how many POSTs each host has open at once.
type pacingHosts struct {
	mu          sync.Mutex
	arrivals    []hostArrival
	inFlight    map[string]int
	maxInFlight map[string]int
	routes      map[string]string
}

func newPacingHosts(t *testing.T, responders map[string]hostResponder) *pacingHosts {
	t.Helper()
	p := &pacingHosts{inFlight: map[string]int{}, maxInFlight: map[string]int{}, routes: map[string]string{}}
	for host, respond := range responders {
		host, respond := host, respond
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			at := time.Now()
			body, _ := io.ReadAll(r.Body)
			var activity struct {
				ID string `json:"id"`
			}
			_ = json.Unmarshal(body, &activity)
			p.mu.Lock()
			p.arrivals = append(p.arrivals, hostArrival{host: host, inbox: "https://" + host + r.URL.Path, activityID: activity.ID, at: at})
			n := 0
			for _, a := range p.arrivals {
				if a.host == host {
					n++
				}
			}
			p.inFlight[host]++
			if p.inFlight[host] > p.maxInFlight[host] {
				p.maxInFlight[host] = p.inFlight[host]
			}
			p.mu.Unlock()
			defer func() {
				p.mu.Lock()
				p.inFlight[host]--
				p.mu.Unlock()
			}()
			respond(w, r, n)
		}))
		t.Cleanup(srv.Close)
		p.routes[host] = srv.Listener.Addr().String()
	}
	return p
}

// sender is the worker's real AP client, routed to the test hosts.
func (p *pacingHosts) sender() *ap.Client {
	return ap.NewClient(ap.ClientOptions{
		HTTPClient:   &http.Client{Transport: hostRewrite{routes: p.routes}},
		PerHostRPS:   1000,
		PerHostBurst: 1000,
	})
}

func (p *pacingHosts) at(host string) []hostArrival {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := []hostArrival{}
	for _, a := range p.arrivals {
		if a.host == host {
			out = append(out, a)
		}
	}
	return out
}

func (p *pacingHosts) all() []hostArrival {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]hostArrival(nil), p.arrivals...)
}

func (p *pacingHosts) openAt(host string) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.inFlight[host]
}

func (p *pacingHosts) mostOpenAt(host string) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.maxInFlight[host]
}

// runWorkers runs n Run loops of one Worker, as main does for OUTBOUND_WORKERS,
// until the test ends.
func runWorkers(t *testing.T, w *Worker, n int) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = w.Run(ctx, 10*time.Millisecond)
		}()
	}
	t.Cleanup(func() {
		cancel()
		wg.Wait()
	})
}

// within polls cond until it holds or timeout passes, and reports which.
func within(timeout time.Duration, cond func() bool) bool {
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(5 * time.Millisecond)
	}
	return true
}

// followInboxes makes n followers of Group one on host, one inbox each, and
// returns the inboxes.
func followInboxes(t *testing.T, h *groupDeliveryHarness, host string, n int) []string {
	t.Helper()
	inboxes := make([]string, 0, n)
	for i := 1; i <= n; i++ {
		inbox := fmt.Sprintf("https://%s/inbox/%d", host, i)
		h.follow(t, gdGroupOneDID, fmt.Sprintf("https://%s/u/%d", host, i), inbox)
		inboxes = append(inboxes, inbox)
	}
	return inboxes
}

// pacingAnnounce is Group one's Announce of the author's innerKind of a Page.
func pacingAnnounce(id, innerKind, innerID, pageID string) *ap.Object {
	return groupActivity(id, ap.TypeAnnounce, gdGroupOneActorID,
		groupActivity(innerID, innerKind, pacingAuthorActorID, &ap.Object{ID: pageID, Type: ap.TypePage}))
}

func deliveredCount(t *testing.T, h *groupDeliveryHarness, activityIDs ...string) int {
	t.Helper()
	n := 0
	for _, id := range activityIDs {
		var c int
		require.NoError(t, h.conn.QueryRowContext(context.Background(),
			`SELECT COUNT(*) FROM outbound_deliveries WHERE activity_id = $1 AND state = $2`,
			id, string(store.DeliveryStateDelivered)).Scan(&c))
		n += c
	}
	return n
}

// mostInAnySecond is the largest number of arrivals inside any half-open
// one-second window [t, t+1s).
func mostInAnySecond(arrivals []hostArrival) int {
	times := make([]time.Time, 0, len(arrivals))
	for _, a := range arrivals {
		times = append(times, a.at)
	}
	sort.Slice(times, func(i, j int) bool { return times[i].Before(times[j]) })
	most := 0
	for i := range times {
		n := 0
		for j := i; j < len(times) && times[j].Sub(times[i]) < time.Second; j++ {
			n++
		}
		if n > most {
			most = n
		}
	}
	return most
}

func span(arrivals []hostArrival) time.Duration {
	if len(arrivals) == 0 {
		return 0
	}
	first, last := arrivals[0].at, arrivals[0].at
	for _, a := range arrivals {
		if a.at.Before(first) {
			first = a.at
		}
		if a.at.After(last) {
			last = a.at
		}
	}
	return last.Sub(first)
}

// B2: at most HostConcurrency (default 2) Group fan-out POSTs are open to one
// host at once, and a host at its cap does not hold another host's delivery.
func TestHostPacing_ConcurrencyCapPerHost(t *testing.T) {
	const (
		announceID = "https://coves.social/ap/activity/pacing-cap-announce"
		slowHost   = "slow.example"
		fastHost   = "fast.example"
	)
	for _, tc := range []struct {
		name        string
		concurrency int // 0 leaves WorkerOptions.HostConcurrency unset
		wantCap     int
	}{
		{name: "default cap is 2", concurrency: 0, wantCap: 2},
		{name: "configured cap 3", concurrency: 3, wantCap: 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			h := newGroupDeliveryHarness(t)
			release := make(chan struct{})
			hosts := newPacingHosts(t, map[string]hostResponder{
				slowHost: func(w http.ResponseWriter, r *http.Request, _ int) {
					select {
					case <-release:
					case <-r.Context().Done():
						return
					}
					w.WriteHeader(http.StatusAccepted)
				},
				fastHost: answer(http.StatusAccepted),
			})
			slowInboxes := followInboxes(t, h, slowHost, 6)
			fastInboxes := followInboxes(t, h, fastHost, 1)
			h.enqueueGroupActivity(t, pacingAnnounce(announceID, ap.TypeCreate,
				"https://coves.social/ap/activity/pacing-cap-create", "https://coves.social/ap/object/pacing-cap-page"),
				append(slowInboxes, fastInboxes...)...)

			w := h.worker(t, hosts.sender(), func(o *WorkerOptions) {
				o.HostConcurrency = tc.concurrency
				o.HostContacts = store.NewHostContacts(h.conn)
			})
			runWorkers(t, w, 6)
			var releaseOnce sync.Once
			releaseSlow := func() { releaseOnce.Do(func() { close(release) }) }
			t.Cleanup(releaseSlow)

			slowAtCap := within(5*time.Second, func() bool { return hosts.openAt(slowHost) >= tc.wantCap })
			fastArrived := within(5*time.Second, func() bool { return len(hosts.at(fastHost)) == 1 })
			require.True(t, slowAtCap, "slow.example reaches %d open POSTs while blocked", tc.wantCap)
			assert.True(t, fastArrived, "fast.example's delivery arrives while slow.example is at its cap")
			// The remaining slow.example rows stay due while it is blocked: over
			// 1.5s (15 pace intervals at the default 10/s, many 10ms idle polls
			// of 6 Run loops) the worker retries them again and again, and the
			// cap must refuse every one.
			overCap := within(1500*time.Millisecond, func() bool { return hosts.openAt(slowHost) > tc.wantCap })
			assert.False(t, overCap, "slow.example never has more than %d open POSTs while blocked", tc.wantCap)
			assert.Equal(t, tc.wantCap, hosts.mostOpenAt(slowHost),
				"open POSTs to slow.example while it is blocked")

			releaseSlow()
			assert.True(t, within(20*time.Second, func() bool { return deliveredCount(t, h, announceID) == 7 }),
				"all 7 deliveries are delivered after slow.example answers (delivered: %d)", deliveredCount(t, h, announceID))
			assert.Equal(t, tc.wantCap, hosts.mostOpenAt(slowHost), "open POSTs to slow.example over the whole run")
			assert.Len(t, hosts.at(slowHost), 6)

			contact, found, err := store.NewHostContacts(h.conn).Get(ctx, fastHost)
			require.NoError(t, err)
			assert.True(t, found, "fast.example has a contact row after its 202")
			assert.NotNil(t, contact.LastDeliveryAt, "fast.example's 202 records a successful delivery")
		})
	}
}

// B3: Group fan-out to one host is paced at HostRate deliveries a second
// (default 10): no one-second window holds more, and a paced host does not
// slow another host's deliveries.
func TestHostPacing_RatePerHost(t *testing.T) {
	const (
		announceID = "https://coves.social/ap/activity/pacing-rate-announce"
		pacedHost  = "paced.example"
		otherHost  = "other.example"
	)
	for _, tc := range []struct {
		name          string
		rate          float64 // 0 leaves WorkerOptions.HostRate unset
		paced, others int
		wantMostInSec int
		wantMinSpan   time.Duration
	}{
		{name: "default rate 10 a second", rate: 0, paced: 50, others: 10, wantMostInSec: 10, wantMinSpan: 4 * time.Second},
		{name: "configured rate 20 a second", rate: 20, paced: 60, others: 0, wantMostInSec: 20, wantMinSpan: 2 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newGroupDeliveryHarness(t)
			hosts := newPacingHosts(t, map[string]hostResponder{
				pacedHost: answer(http.StatusAccepted),
				otherHost: answer(http.StatusAccepted),
			})
			inboxes := followInboxes(t, h, pacedHost, tc.paced)
			inboxes = append(inboxes, followInboxes(t, h, otherHost, tc.others)...)
			h.enqueueGroupActivity(t, pacingAnnounce(announceID, ap.TypeCreate,
				"https://coves.social/ap/activity/pacing-rate-create", "https://coves.social/ap/object/pacing-rate-page"),
				inboxes...)

			w := h.worker(t, hosts.sender(), func(o *WorkerOptions) { o.HostRate = tc.rate })
			runWorkers(t, w, 8)

			total := tc.paced + tc.others
			require.True(t, within(30*time.Second, func() bool { return deliveredCount(t, h, announceID) == total }),
				"all %d deliveries are delivered (delivered: %d)", total, deliveredCount(t, h, announceID))

			paced := hosts.at(pacedHost)
			require.Len(t, paced, tc.paced)
			// One of slack: arrival times are stamped by the peer after the
			// request crosses the network, so two POSTs paced exactly one
			// interval apart can land a hair closer. The span check below
			// holds the pace itself.
			assert.LessOrEqual(t, mostInAnySecond(paced), tc.wantMostInSec+1,
				"POSTs to paced.example inside any one second")
			assert.GreaterOrEqual(t, span(paced), tc.wantMinSpan,
				"time from the first to the last POST at paced.example")

			if tc.others > 0 {
				first := hosts.all()[0].at
				for _, a := range hosts.all() {
					if a.at.Before(first) {
						first = a.at
					}
				}
				others := hosts.at(otherHost)
				require.Len(t, others, tc.others)
				for _, a := range others {
					assert.LessOrEqual(t, a.at.Sub(first), 2*time.Second,
						"other.example's %s arrives within 2s of the first POST anywhere", a.inbox)
				}
			}
		})
	}
}

// B4 (guard): pacing never reorders one (Group, inbox) line. An
// Announce{Create} and then an Announce{Update} of one post to one inbox,
// at a host paced at 1 a second with other inboxes pending too, arrive in
// that order.
func TestHostPacing_KeepsPerInboxOrder(t *testing.T) {
	const (
		host     = "ordered.example"
		createID = "https://coves.social/ap/activity/pacing-order-announce-create"
		updateID = "https://coves.social/ap/activity/pacing-order-announce-update"
		pageID   = "https://coves.social/ap/object/pacing-order-page"
	)
	h := newGroupDeliveryHarness(t)
	hosts := newPacingHosts(t, map[string]hostResponder{host: answer(http.StatusAccepted)})
	inboxes := followInboxes(t, h, host, 3)
	target := inboxes[2]
	h.enqueueGroupActivity(t, pacingAnnounce(createID, ap.TypeCreate,
		"https://coves.social/ap/activity/pacing-order-create", pageID), inboxes...)
	h.enqueueGroupActivity(t, pacingAnnounce(updateID, ap.TypeUpdate,
		"https://coves.social/ap/activity/pacing-order-update", pageID), target)

	w := h.worker(t, hosts.sender(), func(o *WorkerOptions) { o.HostRate = 1 })
	runWorkers(t, w, 4)

	require.True(t, within(20*time.Second, func() bool { return deliveredCount(t, h, createID, updateID) == 4 }),
		"all 4 deliveries are delivered (delivered: %d)", deliveredCount(t, h, createID, updateID))
	got := []string{}
	for _, a := range hosts.at(host) {
		if a.inbox == target {
			got = append(got, a.activityID)
		}
	}
	assert.Equal(t, []string{createID, updateID}, got, "arrival order at %s", target)
}

// B5: a 429 is retried after the peer's Retry-After (delta-seconds or an
// HTTP-date), or after backoff when it names none; it is not a failed attempt
// toward poisoning and does not drop the host.
func TestHostPacing_TooManyRequestsRetried(t *testing.T) {
	const (
		host       = "limited.example"
		announceID = "https://coves.social/ap/activity/pacing-429-announce"
	)
	for _, tc := range []struct {
		name       string
		retryAfter func() string // "" sends no Retry-After
		wantGap    time.Duration
	}{
		{name: "Retry-After seconds", retryAfter: func() string { return "2" }, wantGap: 2 * time.Second},
		{name: "Retry-After HTTP-date", retryAfter: func() string {
			return time.Now().Add(3 * time.Second).UTC().Format(http.TimeFormat)
		}, wantGap: 2 * time.Second},
		{name: "no Retry-After", retryAfter: func() string { return "" }, wantGap: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			h := newGroupDeliveryHarness(t)
			hosts := newPacingHosts(t, map[string]hostResponder{
				host: func(w http.ResponseWriter, _ *http.Request, n int) {
					if n == 1 {
						if v := tc.retryAfter(); v != "" {
							w.Header().Set("Retry-After", v)
						}
						w.WriteHeader(http.StatusTooManyRequests)
						return
					}
					w.WriteHeader(http.StatusAccepted)
				},
			})
			inbox := followInboxes(t, h, host, 1)[0]
			h.enqueueGroupActivity(t, pacingAnnounce(announceID, ap.TypeCreate,
				"https://coves.social/ap/activity/pacing-429-create", "https://coves.social/ap/object/pacing-429-page"), inbox)

			w := h.worker(t, hosts.sender(), func(o *WorkerOptions) {
				o.BackoffBase = 300 * time.Millisecond
				o.MaxAttempts = 1
				o.HostContacts = store.NewHostContacts(h.conn)
			})
			runWorkers(t, w, 1)

			settled := within(15*time.Second, func() bool {
				s := h.delivery(t, announceID, inbox).State
				return s == store.DeliveryStateDelivered || s == store.DeliveryStatePoisoned ||
					s == store.DeliveryStateCancelled
			})
			require.True(t, settled, "the delivery reaches a terminal state")

			d := h.delivery(t, announceID, inbox)
			assert.Equal(t, store.DeliveryStateDelivered, d.State, "a 429 is retried, not poisoned (class %q)", d.LastErrorClass)
			posts := hosts.at(host)
			require.Len(t, posts, 2, "one 429 then one 202")
			assert.GreaterOrEqual(t, posts[1].at.Sub(posts[0].at), tc.wantGap, "gap between the 429 and the retry")

			contact, found, err := store.NewHostContacts(h.conn).Get(ctx, host)
			require.NoError(t, err)
			assert.True(t, found, "limited.example has a contact row after its 202")
			assert.Nil(t, contact.DroppedAt, "a 429 does not drop the host")
		})
	}
}

// A peer that keeps answering 429 with no Retry-After is retried with a
// growing delay: each consecutive 429 doubles the wait, though a 429 still
// costs the delivery no attempt.
func TestHostPacing_ConsecutiveTooManyRequestsBackOff(t *testing.T) {
	const (
		host       = "throttled.example"
		announceID = "https://coves.social/ap/activity/pacing-429-streak-announce"
		base       = 250 * time.Millisecond
	)
	h := newGroupDeliveryHarness(t)
	hosts := newPacingHosts(t, map[string]hostResponder{
		host: func(w http.ResponseWriter, _ *http.Request, n int) {
			if n <= 3 {
				w.WriteHeader(http.StatusTooManyRequests)
				return
			}
			w.WriteHeader(http.StatusAccepted)
		},
	})
	inbox := followInboxes(t, h, host, 1)[0]
	h.enqueueGroupActivity(t, pacingAnnounce(announceID, ap.TypeCreate,
		"https://coves.social/ap/activity/pacing-429-streak-create",
		"https://coves.social/ap/object/pacing-429-streak-page"), inbox)

	w := h.worker(t, hosts.sender(), func(o *WorkerOptions) {
		o.BackoffBase = base
		o.MaxAttempts = 1
	})
	runWorkers(t, w, 1)

	require.True(t, within(20*time.Second, func() bool {
		return h.delivery(t, announceID, inbox).State == store.DeliveryStateDelivered
	}), "the delivery is delivered after three 429s (state %q)", h.delivery(t, announceID, inbox).State)
	posts := hosts.at(host)
	require.Len(t, posts, 4, "three 429s then one 202")
	assert.GreaterOrEqual(t, posts[1].at.Sub(posts[0].at), base, "first 429: one backoff step")
	assert.GreaterOrEqual(t, posts[2].at.Sub(posts[1].at), 2*base, "second consecutive 429: doubled")
	assert.GreaterOrEqual(t, posts[3].at.Sub(posts[2].at), 4*base, "third consecutive 429: doubled again")
}

// pacedParks counts the deliveries the worker sends back to the queue for
// their host's pace or cap.
type pacedParks struct {
	store.OutboundDeliveries
	mu    sync.Mutex
	parks int
}

func (p *pacedParks) ReleaseParked(ctx context.Context, activityID, targetInbox, errorClass, excerpt string,
	lastStatusCode int, nextAttempt, claimToken time.Time) (bool, bool, error) {
	if errorClass == deliveryHostPaced {
		p.mu.Lock()
		p.parks++
		p.mu.Unlock()
	}
	return p.OutboundDeliveries.ReleaseParked(ctx, activityID, targetInbox, errorClass, excerpt, lastStatusCode,
		nextAttempt, claimToken)
}

func (p *pacedParks) count() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.parks
}

// A busy paced host does not turn its waiting inbox lines into a claim-and-
// park herd: parked heads are given successive slots across the pace, so
// each is claimed about once more, not once every interval. With 40 lines to
// one host at 10 a second, the host's claims stay near its rate: at most
// two parks per delivery in all.
func TestHostPacing_BusyHostParksSpreadAcrossThePace(t *testing.T) {
	const (
		announceID = "https://coves.social/ap/activity/pacing-herd-announce"
		busyHost   = "busy.example"
		lines      = 40
	)
	h := newGroupDeliveryHarness(t)
	hosts := newPacingHosts(t, map[string]hostResponder{busyHost: answer(http.StatusAccepted)})
	inboxes := followInboxes(t, h, busyHost, lines)
	h.enqueueGroupActivity(t, pacingAnnounce(announceID, ap.TypeCreate,
		"https://coves.social/ap/activity/pacing-herd-create", "https://coves.social/ap/object/pacing-herd-page"),
		inboxes...)

	parks := &pacedParks{OutboundDeliveries: store.NewOutboundDeliveries(h.conn)}
	w := h.worker(t, hosts.sender(), func(o *WorkerOptions) { o.Deliveries = parks })
	start := time.Now()
	runWorkers(t, w, 8)
	require.True(t, within(30*time.Second, func() bool { return deliveredCount(t, h, announceID) == lines }),
		"all %d deliveries are delivered (delivered: %d)", lines, deliveredCount(t, h, announceID))
	elapsed := time.Since(start)

	claims := lines + parks.count()
	t.Logf("busy.example: %d parks, %d claims in %s", parks.count(), claims, elapsed)
	assert.LessOrEqual(t, parks.count(), 2*lines, "parks of busy.example's deliveries")
	assert.LessOrEqual(t, float64(claims)/elapsed.Seconds(), 3*DefaultHostRate,
		"claims a second of busy.example's deliveries (%d in %s)", claims, elapsed)
}
