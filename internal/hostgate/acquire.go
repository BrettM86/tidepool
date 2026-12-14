package hostgate

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strconv"
	"time"
)

// pacingState is one pacing key's in-memory schedules, open turns and
// claims.
type pacingState struct {
	stored string // the host's stored key, for overrides and holds

	delivery *schedule // Delivery without an override: no burst
	fetch    *schedule // fetch classes without an override: shared bucket
	// override is the one schedule for every class while the host has a
	// follow-list override (burst 1); nil without one.
	override     *schedule
	overrideRate float64

	deliveryOpen   int
	fetchOpen      int // all fetch classes, Background included
	backgroundOpen int

	// claims are the refused callers' places in line, by caller key.
	claims map[string]*claim
	// nextSeq is the arrival order the next new claim gets.
	nextSeq uint64

	// waiterKey is the caller told to wait in place until waiterUntil.
	waiterKey   string
	waiterUntil time.Time
}

// claim is a refused caller's place in line on sched: its arrival order and
// the RetryAt it was last given. A claim holds no token; it lapses
// sched.lapse() after retryAt.
type claim struct {
	class   Class
	sched   *schedule
	seq     uint64
	retryAt time.Time
}

func (c *claim) lapsed(now time.Time) bool {
	return now.After(c.retryAt.Add(c.sched.lapse()))
}

// claimant is one place in line during one Acquire: a live claim, or the
// asking caller without one (retryAt zero: it was promised nothing).
type claimant struct {
	key     string
	class   Class
	sched   *schedule
	seq     uint64
	retryAt time.Time
	// due is the earliest token the claimant may own: now for the asking
	// caller and for a claim whose RetryAt is within one interval of now,
	// else RetryAt minus one interval.
	due time.Time
	// eligible: a slot in its in-flight cap is its turn from due on.
	eligible bool
}

func (g *Gate) pacingFor(key hostKey) *pacingState {
	ps := g.pacing[key.pacing]
	if ps == nil {
		ps = &pacingState{
			stored:   key.stored,
			delivery: newSchedule(g.deliveryInterval, 1),
			fetch:    newSchedule(g.fetchInterval, g.fetchBurst),
			claims:   map[string]*claim{},
		}
		g.pacing[key.pacing] = ps
	}
	return ps
}

// scheduleFor is the schedule class draws on. Caller holds mu.
func (g *Gate) scheduleFor(ps *pacingState, class Class) *schedule {
	if rate, ok := g.overrides[ps.stored]; ok {
		if ps.override == nil {
			ps.override = newSchedule(intervalFor(rate), 1)
			ps.overrideRate = rate
		}
		return ps.override
	}
	if class == Delivery {
		return ps.delivery
	}
	return ps.fetch
}

func (ps *pacingState) open(class Class) {
	switch class {
	case Delivery:
		ps.deliveryOpen++
	case Background:
		ps.fetchOpen++
		ps.backgroundOpen++
	default:
		ps.fetchOpen++
	}
}

func (ps *pacingState) release(class Class) {
	switch class {
	case Delivery:
		ps.deliveryOpen--
	case Background:
		ps.fetchOpen--
		ps.backgroundOpen--
	default:
		ps.fetchOpen--
	}
}

func (ps *pacingState) waiterActive(now time.Time) bool {
	return ps.waiterKey != "" && !now.After(ps.waiterUntil)
}

// dropStale forgets claims past their lapse or on a schedule their class no
// longer draws on, and a finished in-place wait, in one pass; then each park
// cursor a dropped claim was on is pulled back once, from the survivors.
// Caller holds mu.
func (g *Gate) dropStale(ps *pacingState, now time.Time) {
	type cursorKey struct {
		sched *schedule
		group int
	}
	var touched map[cursorKey]bool
	for key, c := range ps.claims {
		if c.lapsed(now) || c.sched != g.scheduleFor(ps, c.class) {
			delete(ps.claims, key)
			if touched == nil {
				touched = map[cursorKey]bool{}
			}
			touched[cursorKey{c.sched, capGroup(c.class)}] = true
		}
	}
	if touched != nil {
		latest := make(map[cursorKey]time.Time, len(touched))
		for _, c := range ps.claims {
			k := cursorKey{c.sched, capGroup(c.class)}
			if touched[k] {
				latest[k] = later(latest[k], c.retryAt)
			}
		}
		for k := range touched {
			if latest[k].Before(k.sched.parkedUntil[k.group]) {
				k.sched.parkedUntil[k.group] = latest[k]
			}
		}
	}
	if !ps.waiterActive(now) {
		ps.waiterKey = ""
	}
}

// dropClaim forgets callerKey's claim and pulls its cap group's park cursor
// back to the latest RetryAt among that group's remaining claims on the same
// schedule, so a claim given up or lapsed holds no later slot back.
func (ps *pacingState) dropClaim(callerKey string) {
	c := ps.claims[callerKey]
	if c == nil {
		return
	}
	delete(ps.claims, callerKey)
	group := capGroup(c.class)
	var latest time.Time
	for _, other := range ps.claims {
		if other.sched == c.sched && capGroup(other.class) == group {
			latest = later(latest, other.retryAt)
		}
	}
	if latest.Before(c.sched.parkedUntil[group]) {
		c.sched.parkedUntil[group] = latest
	}
}

// idle reports whether forgetting ps changes nothing at now: no open turn,
// no claim, no in-place wait and no slot ahead.
func (ps *pacingState) idle(now time.Time) bool {
	if ps.deliveryOpen > 0 || ps.fetchOpen > 0 || len(ps.claims) > 0 || ps.waiterActive(now) {
		return false
	}
	if ps.delivery.ahead(now) || ps.fetch.ahead(now) {
		return false
	}
	return ps.override == nil || !ps.override.ahead(now)
}

// Turn allocation. Claims hold places in line, never tokens; every Acquire
// recomputes who gets which in-flight slot and token from the live claims
// at now.
//
//	(a) Due window. A claim with RetryAt R on a schedule with interval I
//	    owns an in-flight slot or a token only when due: a slot at now when
//	    R-I <= now, a token at T only when T >= R-I. The asking caller is
//	    due now. A claim not yet due never counts ahead of a due one.
//	(b) Line order: class descending, then RetryAt (arrival breaks ties),
//	    the asking caller without a claim last in its class. Freed slots go
//	    in line order to due claimants first, then to claimants not yet
//	    due; each token goes to the first claimant in line due for it. A
//	    newcomer of the same or a lower class never takes a slot or token a
//	    due claimant owns; a higher class may, and lower claims shift later.
//	(c) Cap-full parks stagger per cap group (Delivery; InboundFetch and
//	    Verification; Background), one interval after the group's own
//	    cursor, so a fetch caller never waits behind a Delivery or
//	    Background backlog. Background parks after the latest cursor of
//	    any group, never ahead of a higher class. A token refusal moves the
//	    caller's own group cursor to its slot. A newcomer refused for a
//	    token is placed after one token for each live claim ahead of it in
//	    line that is due for that token (the same or a higher class;
//	    another cap group's only while its cap lets it go) at the
//	    schedule's current pace, never behind a lower class's claim and
//	    never after a cursor whose claims are gone.
//	(d) Refusals take no token. Only a Go takes one from the schedule, so a
//	    refused lower class never costs a higher class a token.
//	(e) Claims of a class under a hold take no slot or token while the hold
//	    lasts; they keep their place in line for when it ends.

// line returns every live claimant at ps whose class is not under a hold at
// holdNow, the asking caller included (as a newcomer when it holds no
// claim), in line order with due times and cap eligibility set, and the
// caller's index. Caller holds mu.
func (g *Gate) line(ps *pacingState, callerKey string, class Class, sched *schedule, now, holdNow time.Time) ([]claimant, int) {
	line := make([]claimant, 0, len(ps.claims)+1)
	for key, c := range ps.claims {
		if _, held := g.heldUntil(ps.stored, c.class, holdNow); held {
			continue
		}
		due := c.retryAt.Add(-c.sched.interval)
		if key == callerKey || !due.After(now) {
			due = now
		}
		line = append(line, claimant{key: key, class: c.class, sched: c.sched, seq: c.seq, retryAt: c.retryAt, due: due})
	}
	if ps.claims[callerKey] == nil {
		line = append(line, claimant{key: callerKey, class: class, sched: sched, seq: ps.nextSeq, due: now})
	}
	slices.SortFunc(line, func(a, b claimant) int {
		if a.class != b.class {
			return cmp.Compare(b.class, a.class)
		}
		if aNew, bNew := a.retryAt.IsZero(), b.retryAt.IsZero(); aNew != bNew {
			if aNew {
				return 1
			}
			return -1
		}
		if c := a.retryAt.Compare(b.retryAt); c != 0 {
			return c
		}
		return cmp.Compare(a.seq, b.seq)
	})

	// A claimant is eligible when its cap's free slots exceed the claimants
	// ahead of it in the same cap group, eligible or not. Claimants due now
	// are counted first, then the rest, in line order.
	deliveryFree := g.deliveryConcurrency - ps.deliveryOpen
	fetchFree := fetchConcurrency - ps.fetchOpen
	backgroundFree := backgroundConcurrency - ps.backgroundOpen
	assign := func(order []int) {
		var deliveryAhead, fetchAhead, backgroundAhead int
		for _, i := range order {
			c := &line[i]
			switch c.class {
			case Delivery:
				c.eligible = deliveryFree > deliveryAhead
				deliveryAhead++
			case Background:
				c.eligible = fetchFree > fetchAhead && backgroundFree > backgroundAhead
				fetchAhead++
				backgroundAhead++
			default:
				c.eligible = fetchFree > fetchAhead
				fetchAhead++
			}
		}
	}
	self := slices.IndexFunc(line, func(c claimant) bool { return c.key == callerKey })
	order := make([]int, 0, len(line))
	for _, dueNow := range []bool{true, false} {
		for i := range line {
			if line[i].due.After(now) != dueNow {
				order = append(order, i)
			}
		}
	}
	assign(order)
	return line, self
}

// allocate hands sched's tokens from now on to the cap-eligible claimants on
// sched, on a copy of sched, and returns each one's slot: each token goes to
// the first claimant in line due for it.
func allocate(sched *schedule, line []claimant, now time.Time) map[string]time.Time {
	work := *sched
	var pending []*claimant
	for i := range line {
		if line[i].eligible && line[i].sched == sched {
			pending = append(pending, &line[i])
		}
	}
	slots := make(map[string]time.Time, len(pending))
	for len(pending) > 0 {
		at := later(now, work.nextFree())
		firstDue := pending[0].due
		for _, c := range pending[1:] {
			if c.due.Before(firstDue) {
				firstDue = c.due
			}
		}
		at = later(at, firstDue)
		next := slices.IndexFunc(pending, func(c *claimant) bool { return !c.due.After(at) })
		slots[pending[next].key] = at
		work.take(at, now)
		pending = slices.Delete(pending, next, next+1)
	}
	return slots
}

// behindLine is the slot line[self] gets on sched behind every claimant
// ahead of it in line (the same or a higher class), at sched's current pace:
// each keeps its own due window, so it counts ahead only for tokens it is
// due for. Claimants of its own cap group count even while cap-full, since
// each will need a token; those of another group count only while their cap
// lets them go.
func behindLine(sched *schedule, line []claimant, self int, now time.Time) time.Time {
	ahead := slices.Clone(line)
	group := capGroup(line[self].class)
	for i := range self {
		if capGroup(ahead[i].class) == group {
			ahead[i].eligible = true
		}
	}
	return allocate(sched, ahead, now)[line[self].key]
}

// Acquire asks for a turn at host for class at now (the pacing clock). It
// never blocks. On Go it returns the open Turn, which the caller must close
// with Done. Otherwise the Decision carries RetryAt and the reason. A paced
// refusal gives callerKey a place in line, kept until RetryAt plus one
// interval or two seconds, whichever is longer; asking again with the same
// callerKey within that window keeps it. An empty callerKey is a newcomer
// every time: no place in line is kept and it is never told to wait in
// place. A refusal spends no token.
func (g *Gate) Acquire(host string, class Class, callerKey string, now time.Time, opts ...TurnOption) (*Turn, Decision) {
	turn, d := g.acquire(host, class, callerKey, now, opts...)
	if turn != nil && g.observe != nil {
		g.observe(TurnEvent{Host: turn.host, Class: turn.class, MayCreateRow: turn.mayCreate})
	}
	return turn, d
}

// acquire is Acquire without the Observe report, which runs after mu is
// released.
func (g *Gate) acquire(host string, class Class, callerKey string, now time.Time, opts ...TurnOption) (*Turn, Decision) {
	if !class.valid() {
		class = Background
	}
	var to turnOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&to)
		}
	}
	key := parseHostKey(host)

	g.mu.Lock()
	defer g.mu.Unlock()
	g.sweepIfDue(now)
	holdNow := g.holdNow()
	if until, held := g.heldUntil(key.stored, class, holdNow); held {
		return nil, Decision{RetryAt: until, Reason: ReasonRateLimited}
	}

	ps := g.pacingFor(key)
	sched := g.scheduleFor(ps, class)
	if ps.waiterKey == callerKey {
		ps.waiterKey = ""
	}
	if c := ps.claims[callerKey]; c != nil && c.class != class {
		delete(ps.claims, callerKey)
	}
	g.dropStale(ps, now)

	line, self := g.line(ps, callerKey, class, sched, now, holdNow)
	if !line[self].eligible {
		// Stagger cap-full callers one interval apart, per cap group. An
		// empty key keeps no claim, so it leaves the cursor where it is.
		var at time.Time
		if callerKey == "" {
			at = sched.nextPark(class, now)
		} else {
			at = sched.park(class, now)
		}
		return nil, g.refuse(ps, sched, class, callerKey, at, now, false)
	}

	at := allocate(sched, line, now)[callerKey]
	if at.After(now) {
		if ps.claims[callerKey] == nil {
			// A newcomer joins the end of the line ahead of it, so
			// refused callers spread across the pace instead of all
			// coming back for the same token.
			at = later(at, behindLine(sched, line, self, now))
		}
		if callerKey != "" {
			sched.parkedAt(class, at)
		}
		return nil, g.refuse(ps, sched, class, callerKey, at, now, true)
	}
	sched.take(now, now)
	delete(ps.claims, callerKey)
	return g.grant(ps, key, class, holdNow, to), Decision{Go: true}
}

// grant opens a turn. Caller holds mu.
func (g *Gate) grant(ps *pacingState, key hostKey, class Class, holdNow time.Time, to turnOptions) *Turn {
	ps.open(class)
	return &Turn{
		gate:      g,
		pacing:    ps,
		host:      key.pacing,
		stored:    key.stored,
		class:     class,
		start:     holdNow,
		mayCreate: to.mayCreate,
	}
}

// refuse records callerKey's claim with RetryAt at (keeping its place in
// line when it already holds one), and returns the paced decision. When mayWait, a Delivery caller may be told to wait in
// place. Caller holds mu.
func (g *Gate) refuse(ps *pacingState, sched *schedule, class Class, callerKey string, at, now time.Time, mayWait bool) Decision {
	d := Decision{RetryAt: at, Reason: ReasonPaced}
	if callerKey == "" {
		// An empty key cannot be told apart from the next empty-key caller:
		// it is a newcomer every time, with no place in line kept.
		return d
	}
	c := ps.claims[callerKey]
	if c == nil {
		c = &claim{class: class, sched: sched, seq: ps.nextSeq}
		ps.nextSeq++
		ps.claims[callerKey] = c
	}
	c.retryAt = at
	if mayWait && class == Delivery && sched.interval <= g.deliveryInterval && at.Sub(now) <= g.deliveryInterval && !ps.waiterActive(now) {
		d.WaitInPlace = true
		ps.waiterKey = callerKey
		ps.waiterUntil = at
	}
	return d
}

// giveUp drops callerKey's claim at host, with its in-place wait. Claims hold no token, so nothing is returned to the schedule.
func (g *Gate) giveUp(key hostKey, callerKey string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	ps := g.pacing[key.pacing]
	if ps == nil {
		return
	}
	if ps.waiterKey == callerKey {
		ps.waiterKey = ""
	}
	ps.dropClaim(callerKey)
}

// Wait waits out pacing on the wall clock, bounded by ctx, and returns the
// open Turn. It returns at once: ctx's error when ctx is done; an error
// wrapping context.DeadlineExceeded when the next slot is past ctx's
// deadline; *RetryAtError for any other refusal (a 429 hold).
func (g *Gate) Wait(ctx context.Context, host string, class Class, opts ...TurnOption) (*Turn, error) {
	key := parseHostKey(host)
	g.mu.Lock()
	g.waitSeq++
	callerKey := "hostgate.wait/" + strconv.FormatUint(g.waitSeq, 10)
	now, sleepUntil := g.waitNow, g.waitSleep
	g.mu.Unlock()

	for {
		if err := ctx.Err(); err != nil {
			g.giveUp(key, callerKey)
			return nil, err
		}
		turn, d := g.Acquire(host, class, callerKey, now(), opts...)
		if d.Go {
			return turn, nil
		}
		if d.Reason != ReasonPaced {
			g.giveUp(key, callerKey)
			return nil, &RetryAtError{Host: key.pacing, At: d.RetryAt, Reason: d.Reason}
		}
		if deadline, ok := ctx.Deadline(); ok && d.RetryAt.After(deadline) {
			g.giveUp(key, callerKey)
			return nil, fmt.Errorf("hostgate: %s: next turn at %s is past the context deadline: %w",
				key.pacing, d.RetryAt.Format(time.RFC3339Nano), context.DeadlineExceeded)
		}
		if err := sleepUntil(ctx, d.RetryAt); err != nil {
			g.giveUp(key, callerKey)
			return nil, err
		}
	}
}

// sleepUntilWall sleeps until until on the wall clock, or returns ctx's
// error when ctx is done first.
func sleepUntilWall(ctx context.Context, until time.Time) error {
	d := time.Until(until)
	if d <= 0 {
		return nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// RetryAtError is returned by Wait for a refusal it does not wait out.
type RetryAtError struct {
	Host   string
	At     time.Time
	Reason Reason
}

func (e *RetryAtError) Error() string {
	return fmt.Sprintf("hostgate: %s refused until %s (%s)", e.Host, e.At.Format(time.RFC3339Nano), e.Reason)
}
