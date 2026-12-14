package hostgate

import (
	"fmt"
	"testing"
	"time"
)

// DoD 4
func TestGate_Budget_DeliveryDefaultTenPerSecondNoBurst(t *testing.T) {
	g := mustNew(t, Options{HoldNow: newFakeHoldClock(base).Now})
	const host = "lemmy.world"

	first := mustGo(t, g, host, Delivery, "a", base)
	_, d := g.Acquire(host, Delivery, "b", base)
	assertRetryAt(t, d, base.Add(100*time.Millisecond), ReasonPaced)
	second := mustGo(t, g, host, Delivery, "b", base.Add(100*time.Millisecond))
	mustDone(t, first, Success)
	mustDone(t, second, Success)

	idle := base.Add(100*time.Millisecond + 10*time.Second)
	mustGo(t, g, host, Delivery, "c", idle)
	_, d = g.Acquire(host, Delivery, "d", idle)
	assertRetryAt(t, d, idle.Add(100*time.Millisecond), ReasonPaced)
}

// DoD 5
func TestGate_Budget_FetchDefaultBurstTenThenFivePerSecond(t *testing.T) {
	tests := []struct {
		name  string
		first []Class // the 10 Go turns, in order
		last  Class   // the 11th, refused
	}{
		{"inbound then background", repeatClass(InboundFetch, 10), Background},
		{"background then inbound", repeatClass(Background, 10), InboundFetch},
		{"mix then inbound", alternate(InboundFetch, Background, 10), InboundFetch},
		{"mix then background", alternate(Background, InboundFetch, 10), Background},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			g := mustNew(t, Options{HoldNow: newFakeHoldClock(base).Now})
			const host = "lemmy.world"
			for i, c := range tt.first {
				turn := mustGo(t, g, host, c, fmt.Sprintf("f%d", i), base)
				mustDone(t, turn, Success)
			}
			_, d := g.Acquire(host, tt.last, "eleventh", base)
			assertRetryAt(t, d, base.Add(200*time.Millisecond), ReasonPaced)
		})
	}
}

// DoD 6
func TestGate_Budget_DeliveryIgnoresFetchBucket(t *testing.T) {
	t.Run("empty fetch bucket still grants delivery", func(t *testing.T) {
		g := mustNew(t, Options{HoldNow: newFakeHoldClock(base).Now})
		const host = "lemmy.world"
		for i := 0; i < 10; i++ {
			mustDone(t, mustGo(t, g, host, InboundFetch, fmt.Sprintf("f%d", i), base), Success)
		}
		_, d := g.Acquire(host, Background, "drained", base)
		assertRetryAt(t, d, base.Add(200*time.Millisecond), ReasonPaced)

		mustGo(t, g, host, Delivery, "delivery", base)
	})

	t.Run("twenty deliveries take no fetch token", func(t *testing.T) {
		g := mustNew(t, Options{HoldNow: newFakeHoldClock(base).Now})
		const host = "lemmy.world"
		var last time.Time
		for i := 0; i < 20; i++ {
			last = base.Add(time.Duration(i) * 100 * time.Millisecond)
			mustDone(t, mustGo(t, g, host, Delivery, fmt.Sprintf("d%d", i), last), Success)
		}
		// last = base+1.9s. The fetch bucket started full and nothing drew on it.
		for i := 0; i < 10; i++ {
			mustDone(t, mustGo(t, g, host, InboundFetch, fmt.Sprintf("f%d", i), last), Success)
		}
		_, d := g.Acquire(host, InboundFetch, "eleventh", last)
		assertRetryAt(t, d, base.Add(2100*time.Millisecond), ReasonPaced)
	})
}

func repeatClass(c Class, n int) []Class {
	out := make([]Class, n)
	for i := range out {
		out[i] = c
	}
	return out
}

func alternate(a, b Class, n int) []Class {
	out := make([]Class, n)
	for i := range out {
		if i%2 == 0 {
			out[i] = a
		} else {
			out[i] = b
		}
	}
	return out
}
