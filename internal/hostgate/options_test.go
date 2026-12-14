package hostgate

import (
	"context"
	"math"
	"testing"
	"time"
)

// Suggestion (turn.go DeliveryHoldBase): maxHold caps every 429 hold, the
// delivery hold base included.
func TestGate_Options_DeliveryHoldBaseCappedAtMaxHold(t *testing.T) {
	g := mustNew(t, Options{HoldNow: newFakeHoldClock(base).Now, DeliveryHoldBase: 2 * time.Hour})
	const host = "lemmy.world"

	turn := mustGo(t, g, host, Delivery, "d", base)
	mustDone(t, turn, RateLimited(0))
	_, d := g.Acquire(host, Delivery, "d2", base)
	assertRetryAt(t, d, base.Add(time.Hour), ReasonRateLimited)
}

// Suggestion (hostgate.go validateOptions): New rejects rates whose interval
// rounds to 0 or overflows time.Duration, and a FetchBurst that overflows.
func TestGate_Options_RejectsUnrepresentableBudgets(t *testing.T) {
	cases := []struct {
		name string
		opts Options
	}{
		{"FetchRate interval rounds to zero", Options{FetchRate: 1e10}},
		{"DeliveryRate interval rounds to zero", Options{DeliveryRate: 1e10}},
		{"FetchRate interval overflows", Options{FetchRate: 1e-10}},
		{"DeliveryRate interval overflows", Options{DeliveryRate: 1e-10}},
		{"FetchBurst overflows", Options{FetchBurst: math.MaxInt}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			g, err := New(context.Background(), tc.opts)
			if err == nil {
				t.Fatalf("New(%+v): want an error, got a Gate (%v)", tc.opts, g != nil)
			}
		})
	}
}
