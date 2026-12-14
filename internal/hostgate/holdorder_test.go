package hostgate

import (
	"testing"
	"time"
)

// DoD 27
func TestGate_HoldOrder_EarlierTurnSuccessKeepsHoldAndStreak(t *testing.T) {
	clock := newFakeHoldClock(base)
	g := mustNew(t, Options{HoldNow: clock.Now})
	const host = "lemmy.world"

	// A starts at t0 = base, B at t1 = base+1s.
	a := mustGo(t, g, host, InboundFetch, "a", base)
	clock.Set(base.Add(1 * time.Second))
	b := mustGo(t, g, host, InboundFetch, "b", base.Add(1*time.Second))

	// B 429s at t2 = base+2s: hold until base+62s, streak 1.
	clock.Set(base.Add(2 * time.Second))
	mustDone(t, b, RateLimited(60*time.Second))

	// A succeeds at t3 = base+3s; it started before the hold was set.
	clock.Set(base.Add(3 * time.Second))
	mustDone(t, a, Success)

	_, d := g.Acquire(host, Background, "check", base.Add(3*time.Second))
	assertRetryAt(t, d, base.Add(62*time.Second), ReasonRateLimited)

	// Streak still 1: the next 429 without Retry-After holds 2m, not 1m.
	nextAt := base.Add(63 * time.Second)
	clock.Set(nextAt)
	next := mustGo(t, g, host, Background, "next", nextAt)
	mustDone(t, next, RateLimited(0))
	_, d = g.Acquire(host, InboundFetch, "check2", nextAt)
	assertRetryAt(t, d, base.Add(183*time.Second), ReasonRateLimited)
}

// DoD 28
func TestGate_HoldOrder_OverlappingRateLimitsLaterEndStreakOnce(t *testing.T) {
	clock := newFakeHoldClock(base)
	g := mustNew(t, Options{HoldNow: clock.Now})
	const host = "lemmy.world"

	a := mustGo(t, g, host, InboundFetch, "a", base)
	clock.Set(base.Add(1 * time.Second))
	b := mustGo(t, g, host, InboundFetch, "b", base.Add(1*time.Second))

	// B at t2 = base+2s: candidate end base+62s.
	clock.Set(base.Add(2 * time.Second))
	mustDone(t, b, RateLimited(60*time.Second))

	// A at t3 = base+30s with no Retry-After: the first step of the streak,
	// 1m, candidate end base+90s, later than base+62s.
	clock.Set(base.Add(30 * time.Second))
	mustDone(t, a, RateLimited(0))

	_, d := g.Acquire(host, Background, "check", base.Add(30*time.Second))
	assertRetryAt(t, d, base.Add(90*time.Second), ReasonRateLimited)

	// Streak advanced once (to 1): the next 429 without Retry-After holds
	// 2m (4m would mean it advanced twice).
	nextAt := base.Add(2 * time.Minute)
	clock.Set(nextAt)
	next := mustGo(t, g, host, Background, "next", nextAt)
	mustDone(t, next, RateLimited(0))
	_, d = g.Acquire(host, InboundFetch, "check2", nextAt)
	assertRetryAt(t, d, base.Add(4*time.Minute), ReasonRateLimited)
}

// DoD 28: a shorter hold reported later never cuts a longer one short.
func TestGate_HoldOrder_ShorterLaterHoldKeepsLongerEnd(t *testing.T) {
	t.Run("fetch", func(t *testing.T) {
		clock := newFakeHoldClock(base)
		g := mustNew(t, Options{HoldNow: clock.Now})
		const host = "lemmy.world"

		a := mustGo(t, g, host, InboundFetch, "a", base)
		clock.Set(base.Add(1 * time.Second))
		b := mustGo(t, g, host, InboundFetch, "b", base.Add(1*time.Second))

		// B at base+2s: hold until base+62s.
		clock.Set(base.Add(2 * time.Second))
		mustDone(t, b, RateLimited(60*time.Second))

		// A at base+3s with Retry-After 10s: candidate base+13s, earlier.
		clock.Set(base.Add(3 * time.Second))
		mustDone(t, a, RateLimited(10*time.Second))

		_, d := g.Acquire(host, Background, "check", base.Add(3*time.Second))
		assertRetryAt(t, d, base.Add(62*time.Second), ReasonRateLimited)
		clock.Set(base.Add(20 * time.Second))
		_, d = g.Acquire(host, InboundFetch, "check2", base.Add(20*time.Second))
		assertRetryAt(t, d, base.Add(62*time.Second), ReasonRateLimited)
	})

	t.Run("delivery", func(t *testing.T) {
		clock := newFakeHoldClock(base)
		g := mustNew(t, Options{HoldNow: clock.Now})
		const host = "lemmy.world"

		a := mustGo(t, g, host, Delivery, "a", base)
		clock.Set(base.Add(1 * time.Second))
		b := mustGo(t, g, host, Delivery, "b", base.Add(1*time.Second))

		// B at base+2s: delivery hold until base+47s.
		clock.Set(base.Add(2 * time.Second))
		mustDone(t, b, RateLimited(45*time.Second))

		// A at base+3s with Retry-After 5s: candidate base+8s, earlier.
		clock.Set(base.Add(3 * time.Second))
		mustDone(t, a, RateLimited(5*time.Second))

		_, d := g.Acquire(host, Delivery, "check", base.Add(3*time.Second))
		assertRetryAt(t, d, base.Add(47*time.Second), ReasonRateLimited)
		clock.Set(base.Add(20 * time.Second))
		_, d = g.Acquire(host, Delivery, "check2", base.Add(20*time.Second))
		assertRetryAt(t, d, base.Add(47*time.Second), ReasonRateLimited)
	})
}

// DoD 29
func TestGate_HoldOrder_LocalAndUnreachableMoveNothing(t *testing.T) {
	cases := []struct {
		name     string
		outcome  Outcome
		delivery bool
	}{
		{name: "Local delivery", outcome: Local, delivery: true},
		{name: "Unreachable delivery", outcome: Unreachable, delivery: true},
		{name: "Local fetch", outcome: Local},
		{name: "Unreachable fetch", outcome: Unreachable},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clock := newFakeHoldClock(base)
			g := mustNew(t, Options{HoldNow: clock.Now})
			const host = "lemmy.world"

			// Streak of 1: hold base..base+1m.
			first := mustGo(t, g, host, Background, "streak", base)
			mustDone(t, first, RateLimited(0))

			at := base.Add(2 * time.Minute)
			clock.Set(at)
			if tc.delivery {
				d1 := mustGo(t, g, host, Delivery, "d1", at)
				mustGo(t, g, host, Delivery, "d2", at.Add(100*time.Millisecond))
				mustDone(t, d1, tc.outcome)
				// Slot freed and no delivery hold: a third delivery opens.
				mustGo(t, g, host, Delivery, "d3", at.Add(200*time.Millisecond))
			} else {
				f1 := mustGo(t, g, host, Background, "f1", at)
				mustDone(t, f1, tc.outcome)
			}

			// Background (cap 1) opens again: slot freed, no fetch hold.
			nextAt := at.Add(1 * time.Second)
			next := mustGo(t, g, host, Background, "next", nextAt)
			mustDone(t, next, RateLimited(0))

			// Streak was still 1: this hold is 2m (1m if reset, 4m if advanced).
			_, d := g.Acquire(host, InboundFetch, "check", nextAt)
			assertRetryAt(t, d, base.Add(4*time.Minute), ReasonRateLimited)
		})
	}
}
