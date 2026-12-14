// Package hostgate decides, per remote host and request class, whether a
// request may start now or when to come back, and keeps the two 429 holds
// (one for fetches, one for deliveries).
//
// One Gate serves every request Tidepool sends. Acquire never blocks: it
// answers Go with an open Turn, or a RetryAt time with a reason (paced or
// rate_limited). Wait waits out pacing on the wall clock and returns
// *RetryAtError for anything else. Every Turn is closed with Done, whose
// Outcome moves the holds and the fetch 429 streak.
//
// Budgets per host: without a follow-list override, Delivery has its own
// schedule (DeliveryRate, no burst) and the fetch classes (Verification,
// InboundFetch, Background) share one bucket (FetchRate, FetchBurst). With an
// override every class shares one schedule at the override rate, burst 1.
// In flight: Delivery at most DeliveryConcurrency; the fetch classes at most
// 2 more, of which Background may hold only 1.
//
// A paced refusal gives the caller key a place in line on the host's
// schedule, held until its RetryAt plus one interval or two seconds,
// whichever is longer; the place holds no token. Tokens and freed in-flight
// slots go in line order: higher class first, then RetryAt, to places due
// within one interval, so a newcomer of the same or a lower class never takes
// a token or slot a due caller in line was promised. Priority is strict: a
// token goes to a lower class only when no higher class under its in-flight
// cap is due for it.
//
// Host keys: pacing keys are the lowercased host without a trailing dot and
// keep a non-default port; holds, the fetch streak, the StateStore and the
// overrides key on the bare hostname.
//
// Two clocks: holds are set and compared on Options.HoldNow; pacing, in-flight
// caps and claims use the now passed to Acquire (the wall clock in
// Wait).
//
// The package is a leaf: it imports nothing from the rest of Tidepool.
package hostgate

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"time"
)

// Class is a request's priority class. A higher value is a higher class.
type Class int

// Classes, lowest first.
const (
	Background Class = iota
	InboundFetch
	Verification
	Delivery
)

// String names the class.
func (c Class) String() string {
	switch c {
	case Background:
		return "background"
	case InboundFetch:
		return "inbound_fetch"
	case Verification:
		return "verification"
	case Delivery:
		return "delivery"
	}
	return fmt.Sprintf("class(%d)", int(c))
}

// valid reports whether c is one of the four classes.
func (c Class) valid() bool { return c >= Background && c <= Delivery }

// fetch reports whether c is a fetch class (everything but Delivery).
func (c Class) fetch() bool { return c != Delivery }

type classKey struct{}

// WithClass returns ctx carrying class c.
func WithClass(ctx context.Context, c Class) context.Context {
	return context.WithValue(ctx, classKey{}, c)
}

// ClassFrom returns the class ctx carries; none is Background.
func ClassFrom(ctx context.Context) Class {
	if c, ok := ctx.Value(classKey{}).(Class); ok && c.valid() {
		return c
	}
	return Background
}

// Reason says why a turn was refused.
type Reason string

// Reasons.
const (
	// ReasonPaced: the host's schedule or in-flight cap has no slot now;
	// RetryAt is the caller's reserved slot on the Acquire clock.
	ReasonPaced Reason = "paced"
	// ReasonRateLimited: a 429 hold covers the class; RetryAt is the hold's
	// end on the hold clock.
	ReasonRateLimited Reason = "rate_limited"
)

// Decision is Acquire's answer.
type Decision struct {
	// Go: the request may start now; Acquire returned its open Turn.
	Go bool
	// RetryAt is when to ask again (set when !Go).
	RetryAt time.Time
	// Reason is why the turn was refused (set when !Go).
	Reason Reason
	// WaitInPlace (paced only): the slot is at most one base delivery
	// interval away and no other caller is waiting in place on the host, so
	// the caller may sleep until RetryAt and ask again with the same
	// callerKey instead of parking its work.
	WaitInPlace bool
}

// Options configures a Gate. A zero field takes its default.
type Options struct {
	// DeliveryRate is Delivery's per-host pace without an override, a
	// second, no burst. Default 10.
	DeliveryRate float64
	// DeliveryConcurrency caps open Delivery turns per host. Default 2.
	DeliveryConcurrency int
	// FetchRate is the fetch classes' shared per-host rate without an
	// override, a second. Default 5.
	FetchRate float64
	// FetchBurst is the fetch bucket's burst. Default 10.
	FetchBurst int
	// DeliveryHoldBase is a delivery 429 hold's length when the peer gave
	// no Retry-After. Default 30s.
	DeliveryHoldBase time.Duration
	// HoldNow is the hold clock. Default time.Now.
	HoldNow func() time.Time
	// Store persists holds and the fetch 429 streak. Default an empty
	// MemoryStore.
	Store StateStore
	// Observe, when set, sees every turn the gate grants and how it ends.
	Observe func(TurnEvent)
}

// TurnEvent is one turn granted (Done false) or one turn finished (Done
// true, Outcome set), as Options.Observe sees it.
type TurnEvent struct {
	Host         string
	Class        Class
	MayCreateRow bool
	Done         bool
	Outcome      Outcome
}

// Defaults and fixed budgets (docs/PRD_HOST_GATE.md, D3).
const (
	defaultDeliveryRate        = 10.0
	defaultDeliveryConcurrency = 2
	defaultFetchRate           = 5.0
	defaultFetchBurst          = 10
	defaultDeliveryHoldBase    = 30 * time.Second

	// fetchConcurrency caps open fetch-class turns per host, beyond
	// deliveries (D3).
	fetchConcurrency = 2
	// backgroundConcurrency caps open Background turns per host, so one of
	// the fetch slots stays free for inbound fetches (D3).
	backgroundConcurrency = 1

	// maxHold caps every 429 hold.
	maxHold = time.Hour
	// firstFetchHold is a fetch 429 hold without Retry-After at streak 1;
	// it doubles per consecutive fetch 429 up to maxHold.
	firstFetchHold = time.Minute

	// reservationGrace is the least time after its RetryAt a claim stays
	// live; the host's interval applies when longer.
	reservationGrace = 2 * time.Second

	// sweepInterval is how often Acquire drops idle hosts.
	sweepInterval = time.Minute
)

// Gate is the per-host gate. It is safe for concurrent use.
type Gate struct {
	deliveryInterval    time.Duration
	deliveryConcurrency int
	fetchInterval       time.Duration
	fetchBurst          int
	deliveryHoldBase    time.Duration
	holdNow             func() time.Time
	store               StateStore
	observe             func(TurnEvent)

	mu        sync.Mutex
	pacing    map[string]*pacingState // by pacing key
	holds     map[string]*holdState   // by stored key
	overrides map[string]float64      // by stored key
	swept     time.Time               // Acquire clock of the last idle sweep
	waitSeq   uint64
	waitNow   func() time.Time
	waitSleep func(ctx context.Context, until time.Time) error

	// storeMu serialises store saves. Done never waits on it while holding
	// mu: it takes storeMu after releasing mu, then snapshots the newest
	// state under mu, so the last save to run writes the newest state.
	storeMu sync.Mutex
}

// New builds a Gate and loads stored holds and fetch streaks from
// opts.Store.
func New(ctx context.Context, opts Options) (*Gate, error) {
	if err := validateOptions(opts); err != nil {
		return nil, err
	}
	deliveryRate := orDefault(opts.DeliveryRate, defaultDeliveryRate)
	fetchRate := orDefault(opts.FetchRate, defaultFetchRate)
	g := &Gate{
		deliveryInterval:    intervalFor(deliveryRate),
		deliveryConcurrency: opts.DeliveryConcurrency,
		fetchInterval:       intervalFor(fetchRate),
		fetchBurst:          opts.FetchBurst,
		deliveryHoldBase:    opts.DeliveryHoldBase,
		holdNow:             opts.HoldNow,
		store:               opts.Store,
		observe:             opts.Observe,
		pacing:              map[string]*pacingState{},
		holds:               map[string]*holdState{},
		overrides:           map[string]float64{},
		waitNow:             time.Now,
		waitSleep:           sleepUntilWall,
	}
	if g.fetchBurst == 0 {
		g.fetchBurst = defaultFetchBurst
	}
	if g.deliveryConcurrency == 0 {
		g.deliveryConcurrency = defaultDeliveryConcurrency
	}
	if g.deliveryHoldBase == 0 {
		g.deliveryHoldBase = defaultDeliveryHoldBase
	}
	if g.holdNow == nil {
		g.holdNow = time.Now
	}
	if g.store == nil {
		g.store = NewMemoryStore()
	}
	rows, err := g.store.LoadHolds(ctx)
	if err != nil {
		return nil, fmt.Errorf("hostgate: load holds: %w", err)
	}
	for _, row := range rows {
		if row.FetchHoldUntil.IsZero() && row.DeliveryHoldUntil.IsZero() && row.FetchStreak <= 0 {
			continue
		}
		hs := g.holdsFor(parseHostKey(row.Host).stored)
		hs.fetchUntil = later(hs.fetchUntil, row.FetchHoldUntil)
		hs.deliveryUntil = later(hs.deliveryUntil, row.DeliveryHoldUntil)
		hs.streak = max(hs.streak, row.FetchStreak)
	}
	return g, nil
}

func validateOptions(opts Options) error {
	var errs []error
	for _, rate := range []struct {
		name  string
		value float64
	}{{"DeliveryRate", opts.DeliveryRate}, {"FetchRate", opts.FetchRate}} {
		if rate.value != 0 && !validRate(rate.value) {
			errs = append(errs, fmt.Errorf("hostgate: %s %v: want a finite rate above 0 whose interval is between 1ns and %v", rate.name, rate.value, maxHold))
		}
	}
	if fetchRate := orDefault(opts.FetchRate, defaultFetchRate); opts.FetchBurst > 0 && validRate(fetchRate) {
		if float64(opts.FetchBurst-1)*float64(intervalFor(fetchRate)) > math.MaxInt64 {
			errs = append(errs, fmt.Errorf("hostgate: FetchBurst %d: too large for FetchRate %v", opts.FetchBurst, fetchRate))
		}
	}
	if opts.DeliveryConcurrency < 0 {
		errs = append(errs, fmt.Errorf("hostgate: DeliveryConcurrency %d: want at least 1", opts.DeliveryConcurrency))
	}
	if opts.FetchBurst < 0 {
		errs = append(errs, fmt.Errorf("hostgate: FetchBurst %d: want at least 1", opts.FetchBurst))
	}
	if opts.DeliveryHoldBase < 0 {
		errs = append(errs, fmt.Errorf("hostgate: DeliveryHoldBase %v: want a positive duration", opts.DeliveryHoldBase))
	}
	return errors.Join(errs...)
}

// validRate reports whether rate gives an interval in [1ns, maxHold].
func validRate(rate float64) bool {
	if math.IsNaN(rate) || math.IsInf(rate, 0) || rate <= 0 {
		return false
	}
	interval := math.Round(float64(time.Second) / rate)
	return interval >= 1 && interval <= float64(maxHold)
}

func orDefault(v, def float64) float64 {
	if v == 0 {
		return def
	}
	return v
}

// intervalFor is the spacing between turns at rate a second.
func intervalFor(rate float64) time.Duration {
	return time.Duration(math.Round(float64(time.Second) / rate))
}

// validOverride reports whether rate may be an override: finite, above 0 and
// not above MaximumPerHostRPS.
func validOverride(rate float64) bool {
	return !math.IsNaN(rate) && !math.IsInf(rate, 0) && rate > 0 && rate <= MaximumPerHostRPS
}

// SetOverrides replaces the follow-list override set whole: a host missing
// from the map loses its override and returns to the default budgets. A host
// that keeps its rate keeps its schedule (no fresh token); a changed rate is
// applied in place. A rate that is NaN, infinite, not positive or above
// MaximumPerHostRPS is ignored. Hosts are matched on the bare hostname.
func (g *Gate) SetOverrides(requestsPerSecond map[string]float64) {
	next := make(map[string]float64, len(requestsPerSecond))
	for host, rate := range requestsPerSecond {
		if !validOverride(rate) {
			continue
		}
		next[parseHostKey(host).stored] = rate
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	g.overrides = next
	for _, ps := range g.pacing {
		rate, ok := next[ps.stored]
		switch {
		case !ok:
			ps.override = nil
			ps.overrideRate = 0
		case ps.override != nil && rate != ps.overrideRate:
			ps.override.setInterval(intervalFor(rate))
			ps.overrideRate = rate
		}
	}
}

// OverrideRate returns host's override rate, or false when it has none.
func (g *Gate) OverrideRate(host string) (float64, bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	rate, ok := g.overrides[parseHostKey(host).stored]
	return rate, ok
}

// tracked reports whether the gate holds in-memory state for pacing key key.
func (g *Gate) tracked(key string) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if _, ok := g.pacing[key]; ok {
		return true
	}
	_, ok := g.holds[parseHostKey(key).stored]
	return ok
}

// setWaitClock replaces Wait's wall clock and its sleep with test seams.
// sleepUntil returns when the wait may ask again (or ctx's error).
func (g *Gate) setWaitClock(now func() time.Time, sleepUntil func(ctx context.Context, until time.Time) error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.waitNow = now
	g.waitSleep = sleepUntil
}

// sweepIfDue drops idle hosts and lapsed claims once a sweepInterval
// on the Acquire clock. Caller holds mu.
func (g *Gate) sweepIfDue(now time.Time) {
	if !g.swept.IsZero() && now.Sub(g.swept) < sweepInterval {
		return
	}
	g.swept = now
	for key, ps := range g.pacing {
		g.dropStale(ps, now)
		if ps.idle(now) {
			delete(g.pacing, key)
		}
	}
	holdNow := g.holdNow()
	for key, hs := range g.holds {
		if hs.idle(holdNow) {
			delete(g.holds, key)
		}
	}
}

func later(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

// The follow list's per-host request-rate overrides (requests_per_second)
// may only slow a host. MinimumPerHostRPS is the lowest rate the follow
// list accepts: a lower one would leave a caller without a deadline waiting
// for minutes or more on one token. The follow-list parser enforces it;
// SetOverrides does not, so tests can use slower rates. MaximumPerHostRPS
// is the fastest override the parser and SetOverrides accept, the default
// fetch rate.
const (
	MinimumPerHostRPS = 0.1
	MaximumPerHostRPS = 5.0
)

// Held returns the *RetryAtError a Wait for class at host would return now
// because of a 429 hold, or nil when no hold covers class. A caller whose own
// request was answered 429 uses it after Done to report the hold that answer
// set.
func (g *Gate) Held(host string, class Class) *RetryAtError {
	key := parseHostKey(host)
	g.mu.Lock()
	defer g.mu.Unlock()
	until, held := g.heldUntil(key.stored, class, g.holdNow())
	if !held {
		return nil
	}
	return &RetryAtError{Host: key.pacing, At: until, Reason: ReasonRateLimited}
}
