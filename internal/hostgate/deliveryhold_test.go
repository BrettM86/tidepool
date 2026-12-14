package hostgate

import (
	"testing"
	"time"
)

// DoD 26
func TestGate_DeliveryHold_HoldsDeliveryOnly(t *testing.T) {
	cases := []struct {
		name    string
		opts    Options
		outcome Outcome
		holdEnd time.Time
	}{
		{name: "Retry-After 45s", outcome: RateLimited(45 * time.Second), holdEnd: base.Add(45 * time.Second)},
		{name: "Retry-After 2h capped at 1h", outcome: RateLimited(2 * time.Hour), holdEnd: base.Add(1 * time.Hour)},
		{name: "no Retry-After default base 30s", outcome: RateLimited(0), holdEnd: base.Add(30 * time.Second)},
		{name: "no Retry-After option base 10s", opts: Options{DeliveryHoldBase: 10 * time.Second}, outcome: RateLimited(0), holdEnd: base.Add(10 * time.Second)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clock := newFakeHoldClock(base)
			opts := tc.opts
			opts.HoldNow = clock.Now
			g := mustNew(t, opts)
			const host = "lemmy.world"

			turn := mustGo(t, g, host, Delivery, "hold", base)
			mustDone(t, turn, tc.outcome)

			// Pacing clock 1s later so only the hold can refuse.
			_, d := g.Acquire(host, Delivery, "after", base.Add(1*time.Second))
			assertRetryAt(t, d, tc.holdEnd, ReasonRateLimited)

			for _, class := range []Class{Background, InboundFetch, Verification} {
				fetch := mustGo(t, g, host, class, "fetch", base.Add(1*time.Second))
				mustDone(t, fetch, Success)
			}
		})
	}
}

// DoD 26
func TestGate_DeliveryHold_NoRetryAfterDoesNotDouble(t *testing.T) {
	clock := newFakeHoldClock(base)
	g := mustNew(t, Options{HoldNow: clock.Now})
	const host = "lemmy.world"

	first := mustGo(t, g, host, Delivery, "first", base)
	mustDone(t, first, RateLimited(0))
	_, d := g.Acquire(host, Delivery, "check1", base.Add(1*time.Second))
	assertRetryAt(t, d, base.Add(30*time.Second), ReasonRateLimited)

	// The first hold ended at base+30s.
	secondAt := base.Add(31 * time.Second)
	clock.Set(secondAt)
	second := mustGo(t, g, host, Delivery, "second", secondAt)
	mustDone(t, second, RateLimited(0))
	_, d = g.Acquire(host, Delivery, "check2", base.Add(32*time.Second))
	assertRetryAt(t, d, base.Add(61*time.Second), ReasonRateLimited)
}
