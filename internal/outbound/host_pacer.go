package outbound

import (
	"sync"
	"time"

	"tidepool/internal/ap"
)

// Per-host fan-out defaults (docs/PROTOCOL.md "Group fan-out pacing").
const (
	DefaultHostConcurrency = 2
	DefaultHostRate        = 10.0
)

// hostPacerSweepInterval is how often acquire drops idle hosts from the map.
const hostPacerSweepInterval = time.Minute

// hostPacer caps and paces Group fan-out POSTs per host (docs/PROTOCOL.md "Group fan-out pacing") across the
// Run loops of one Worker: at most limit POSTs open to a host at once, and
// successive POSTs to a host at least interval apart (no burst). A host with
// a request-rate override in limits is paced at the slower of the two.
type hostPacer struct {
	mu       sync.Mutex
	limit    int
	interval time.Duration
	limits   *ap.HostLimits
	hosts    map[string]*hostSlots
	// reserved is, per delivery (deliveryKey), when the token it reserved
	// from its host's override bucket may be spent.
	reserved map[string]time.Time
	swept    time.Time // when acquire last dropped idle hosts
}

type hostSlots struct {
	open    int
	next    time.Time // earliest time the next POST may start
	waiting bool      // a Run loop is sleeping for this host's next slot
	// parkedUntil is the latest slot handed to a parked delivery. Each park
	// takes the slot one interval after it, so N lines waiting on a busy
	// host come back one per slot instead of all at once every interval.
	parkedUntil time.Time
	// heldUntil is a peer's 429 hold: no POST starts before it. It is on
	// the worker's clock (WorkerOptions.Now), the clock its deliveries are
	// scheduled on; the pace and cap above are on the wall clock.
	heldUntil time.Time
}

func newHostPacer(limit int, rate float64, limits *ap.HostLimits) *hostPacer {
	return &hostPacer{
		limit:    limit,
		interval: time.Duration(float64(time.Second) / rate),
		limits:   limits,
		hosts:    map[string]*hostSlots{},
		reserved: map[string]time.Time{},
	}
}

// reservedTokenGrace is the least time after its turn a reserved override
// token stays spendable: longer than a worker's idle poll (one second in
// main) plus a claim, so a fast override's turn is not missed by polling.
const reservedTokenGrace = 2 * time.Second

// reservedTokenTTL is how long a reserved override token waits for its
// delivery to come back (claimed by this worker) before it is forgotten.
const reservedTokenTTL = 10 * time.Minute

// overrideToken is a delivery's turn on its host's shared override bucket,
// which other clients (fetches, backfill, vote seeding) spend from too. When
// the bucket has no token within one base interval, the delivery reserves its
// place in the bucket's queue and parks until then (parkUntil), so it neither
// holds a Run loop asleep in the client's limiter nor loses its turn to
// traffic that keeps the queue full. held reports the delivery's reserved
// token is due: the POST spends it (ap.WithReservedHostToken). A reserved
// token is spent at most one override interval, or reservedTokenGrace when
// that is longer, after its turn.
func (p *hostPacer) overrideToken(host, key string, now time.Time) (parkUntil time.Time, held bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if at, ok := p.reserved[key]; ok {
		switch {
		case at.Sub(now) > p.interval:
			return at, false
		case now.Sub(at) <= max(p.intervalFor(host), reservedTokenGrace):
			return time.Time{}, true
		}
		// Back long after its turn (held behind a 429 or a full host):
		// spending the old token now would add to the tokens other clients
		// spend at the current pace, so it is given up and the delivery
		// takes a turn like any other request.
		delete(p.reserved, key)
	}
	if p.limits.TokenDelay(host, now) <= p.interval {
		return time.Time{}, false
	}
	at, ok := p.limits.ReserveToken(host, now)
	if !ok {
		return time.Time{}, false
	}
	p.reserved[key] = at
	return at, false
}

// spendReservation forgets a delivery's reserved token once its POST takes
// a slot.
func (p *hostPacer) spendReservation(key string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.reserved, key)
}

// intervalFor is host's pace: the pacer's interval, or the interval of the
// host's request-rate override when that is longer.
func (p *hostPacer) intervalFor(host string) time.Duration {
	if rps, ok := p.limits.RequestsPerSecond(host); ok {
		if overridden := time.Duration(float64(time.Second) / rps); overridden > p.interval {
			return overridden
		}
	}
	return p.interval
}

// acquire takes a slot at host for a POST starting at now. When none is free
// it returns either a short wait (the host's next slot is at most one
// interval away and no other Run loop is waiting for it: the caller sleeps,
// then calls again with waiter set) or the time to park the delivery until.
func (p *hostPacer) acquire(host string, now time.Time, waiter bool) (wait time.Duration, retryAt time.Time, acquired bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if now.Sub(p.swept) >= hostPacerSweepInterval {
		p.dropIdle(now)
	}
	slots := p.hosts[host]
	if slots == nil {
		slots = &hostSlots{}
		p.hosts[host] = slots
	}
	if waiter {
		slots.waiting = false
	}
	interval := p.intervalFor(host)
	switch {
	case slots.open >= p.limit:
		return 0, p.park(slots, later(slots.next, now.Add(interval)), now, interval), false
	case !now.Before(slots.next):
		slots.open++
		slots.next = now.Add(interval)
		return 0, time.Time{}, true
	case slots.waiting || slots.next.Sub(now) > p.interval:
		// A Run loop sleeps at most one base interval; a host paced slower
		// by an override parks instead.
		return 0, p.park(slots, slots.next, now, interval), false
	}
	slots.waiting = true
	return slots.next.Sub(now), time.Time{}, false
}

// park reserves a parked delivery's retry slot: earliest, or one interval
// (the host's pace) after the last slot handed to a parked delivery that is
// still ahead.
func (p *hostPacer) park(slots *hostSlots, earliest, now time.Time, interval time.Duration) time.Time {
	at := earliest
	if slots.parkedUntil.After(now) {
		at = later(at, slots.parkedUntil.Add(interval))
	}
	slots.parkedUntil = at
	return at
}

// cancelWait gives up a wait acquire handed out.
func (p *hostPacer) cancelWait(host string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if slots := p.hosts[host]; slots != nil {
		slots.waiting = false
	}
}

// release frees the slot an acquire took once its POST is answered.
func (p *hostPacer) release(host string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	slots := p.hosts[host]
	if slots == nil {
		return
	}
	slots.open--
	if slots.idle(time.Now()) {
		delete(p.hosts, host)
	}
}

// idle reports whether the host has no POST open, no Run loop waiting and
// no slot or hold ahead of now: forgetting it changes nothing.
func (s *hostSlots) idle(now time.Time) bool {
	return s.open <= 0 && !s.waiting && !s.next.After(now) && !s.parkedUntil.After(now) && !s.heldUntil.After(now)
}

// dropIdle forgets every idle host, and every reserved token whose delivery
// never came back. release drops a host only when its last POST outlasted
// the interval, and a host only parked or held is never released, so
// without this the map keeps every host ever contacted.
func (p *hostPacer) dropIdle(now time.Time) {
	for host, slots := range p.hosts {
		if slots.idle(now) {
			delete(p.hosts, host)
		}
	}
	for key, at := range p.reserved {
		if now.Sub(at) > reservedTokenTTL {
			delete(p.reserved, key)
		}
	}
	p.swept = now
}

// holdUntil starts no POST to host before until, on the worker's clock (a
// peer's 429).
func (p *hostPacer) holdUntil(host string, until time.Time) {
	p.mu.Lock()
	defer p.mu.Unlock()
	slots := p.hosts[host]
	if slots == nil {
		slots = &hostSlots{}
		p.hosts[host] = slots
	}
	slots.heldUntil = later(slots.heldUntil, until)
}

// held reports until when a 429 holds host at now, on the worker's clock.
func (p *hostPacer) held(host string, now time.Time) (time.Time, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if slots := p.hosts[host]; slots != nil && slots.heldUntil.After(now) {
		return slots.heldUntil, true
	}
	return time.Time{}, false
}

func later(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}
