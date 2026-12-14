package hostgate

import (
	"fmt"
	"testing"
	"time"
)

// firstGo asks for class at host every step from base until it is Go, with
// the hold clock following the pacing clock, and returns when it was Go.
func firstGo(t *testing.T, g *Gate, clk *fakeHoldClock, host string, class Class, key string, step, limit time.Duration) time.Duration {
	t.Helper()
	for off := time.Duration(0); off <= limit; off += step {
		now := base.Add(off)
		clk.Set(now)
		turn, d := g.Acquire(host, class, key, now)
		if d.Go {
			mustDone(t, turn, Success)
			return off
		}
	}
	t.Fatalf("%s (%v) never Go within %v", key, class, limit)
	return 0
}

// heldClaimsScenario: on an override of rate, the first turn of heldClass
// is Go at T, parked callers of heldClass are refused at T, then the first
// turn's 429 holds heldClass. It returns when other, asking every step, is
// first Go.
func heldClaimsScenario(t *testing.T, rate float64, heldClass Class, parked int, other Class, step time.Duration) time.Duration {
	t.Helper()
	clk := newFakeHoldClock(base)
	g := mustNew(t, Options{HoldNow: clk.Now})
	const host = "lemmy.world"
	g.SetOverrides(map[string]float64{host: rate})
	open := mustGo(t, g, host, heldClass, "open", base)
	for i := 0; i < parked; i++ {
		if turn, d := g.Acquire(host, heldClass, fmt.Sprintf("parked-%d", i), base); d.Go {
			mustDone(t, turn, Success)
			t.Fatalf("setup: parked-%d Go at T", i)
		}
	}
	mustDone(t, open, RateLimited(45*time.Second))
	if _, d := g.Acquire(host, heldClass, "parked-0", base); d.Go || d.Reason != ReasonRateLimited {
		t.Fatalf("setup: %v not held after its 429: %+v", heldClass, d)
	}
	return firstGo(t, g, clk, host, other, "other", step, 30*time.Second)
}

// A 429 to a delivery holds deliveries only: on an overridden host, Delivery
// claims made before the hold take no shared token, so InboundFetch is Go
// at the next slot.
func TestGate_HeldDeliveryClaimsLeaveSharedTokens(t *testing.T) {
	cases := []struct {
		name   string
		rate   float64
		parked int
		step   time.Duration
		want   time.Duration
	}{
		{"one parked, 1/s", 1, 1, 250 * time.Millisecond, time.Second},
		{"one parked, 0.25/s", 0.25, 1, 250 * time.Millisecond, 4 * time.Second},
		{"ten parked, 1/s", 1, 10, 100 * time.Millisecond, time.Second},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := heldClaimsScenario(t, tc.rate, Delivery, tc.parked, InboundFetch, tc.step); got != tc.want {
				t.Fatalf("InboundFetch first Go at T+%v under a Delivery hold, want T+%v", got, tc.want)
			}
		})
	}
}

// The mirror: InboundFetch claims made before a fetch hold take no token
// Delivery could use on an overridden host.
func TestGate_HeldFetchClaimsLeaveSharedTokens(t *testing.T) {
	if got := heldClaimsScenario(t, 1, InboundFetch, 10, Delivery, 100*time.Millisecond); got != time.Second {
		t.Fatalf("Delivery first Go at T+%v under a fetch hold, want T+1s", got)
	}
}

// Without an override, InboundFetch and Verification outrank a due,
// cap-eligible Background claimant on the shared fetch schedule: once the
// burst is spent, the newcomer gets the next token.
func TestGate_DefaultFetchScheduleHigherClassBeatsDueBackground(t *testing.T) {
	for _, class := range []Class{InboundFetch, Verification} {
		t.Run(class.String(), func(t *testing.T) {
			g := mustNew(t, Options{HoldNow: newFakeHoldClock(base).Now})
			const host = "lemmy.world"
			for i := 0; ; i++ {
				turn, d := g.Acquire(host, InboundFetch, fmt.Sprintf("drain-%d", i), base)
				if !d.Go {
					break
				}
				mustDone(t, turn, Success)
				if i > 50 {
					t.Fatalf("setup: fetch burst never drained")
				}
			}
			d := r4Refused(t, g, host, Background, "bg", base)
			slot := d.RetryAt
			if !slot.After(base) {
				t.Fatalf("setup: bg RetryAt %v, want after T", r4Rel(slot))
			}
			turn, nd := g.Acquire(host, class, "newcomer", slot)
			if !nd.Go {
				t.Fatalf("%v newcomer at bg's slot T+%v: refused to T+%v, want Go ahead of Background", class, r4Rel(slot), r4Rel(nd.RetryAt))
			}
			mustDone(t, turn, Success)
			r4Refused(t, g, host, Background, "bg", slot)
		})
	}
}
