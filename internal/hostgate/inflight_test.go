package hostgate

import (
	"testing"
	"time"
)

// assertPaced fails unless d is a refusal with reason paced.
func assertPaced(t *testing.T, d Decision) {
	t.Helper()
	if d.Go {
		t.Fatalf("want paced refusal, got Go")
	}
	if d.Reason != ReasonPaced {
		t.Fatalf("want reason %q, got %q", ReasonPaced, d.Reason)
	}
}

// DoD 9
func TestGate_InFlight_DeliveryCapTwo(t *testing.T) {
	g := mustNew(t, Options{HoldNow: newFakeHoldClock(base).Now})
	const host = "lemmy.world"

	first := mustGo(t, g, host, Delivery, "a", base)
	mustGo(t, g, host, Delivery, "b", base.Add(100*time.Millisecond))
	_, d := g.Acquire(host, Delivery, "c", base.Add(200*time.Millisecond))
	assertPaced(t, d)

	mustDone(t, first, Success)
	mustGo(t, g, host, Delivery, "c", base.Add(300*time.Millisecond))
}

// DoD 10
func TestGate_InFlight_BackgroundCapOneLeavesInboundSlot(t *testing.T) {
	g := mustNew(t, Options{HoldNow: newFakeHoldClock(base).Now})
	const host = "lemmy.world"

	mustGo(t, g, host, Background, "bg1", base)
	_, d := g.Acquire(host, Background, "bg2", base)
	assertPaced(t, d)
	mustGo(t, g, host, InboundFetch, "in1", base)
}

// DoD 11
func TestGate_InFlight_FetchCapTwoSharedWithVerification(t *testing.T) {
	tests := []struct {
		name  string
		open  [2]Class
		third Class
	}{
		{"two inbound, third inbound", [2]Class{InboundFetch, InboundFetch}, InboundFetch},
		{"two inbound, third verification", [2]Class{InboundFetch, InboundFetch}, Verification},
		{"two inbound, third background", [2]Class{InboundFetch, InboundFetch}, Background},
		{"inbound and verification, third inbound", [2]Class{InboundFetch, Verification}, InboundFetch},
		{"two verification, third inbound", [2]Class{Verification, Verification}, InboundFetch},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			g := mustNew(t, Options{HoldNow: newFakeHoldClock(base).Now})
			const host = "lemmy.world"
			mustGo(t, g, host, tt.open[0], "open1", base)
			mustGo(t, g, host, tt.open[1], "open2", base)
			_, d := g.Acquire(host, tt.third, "third", base)
			assertPaced(t, d)
		})
	}
}

// DoD 12
func TestGate_InFlight_DeliveryAndFetchCapsIndependent(t *testing.T) {
	g := mustNew(t, Options{HoldNow: newFakeHoldClock(base).Now})
	const host = "lemmy.world"

	mustGo(t, g, host, Delivery, "d1", base)
	mustGo(t, g, host, Delivery, "d2", base.Add(100*time.Millisecond))
	mustGo(t, g, host, InboundFetch, "f1", base.Add(100*time.Millisecond))
	mustGo(t, g, host, InboundFetch, "f2", base.Add(100*time.Millisecond))

	later := base.Add(1 * time.Second)
	_, d := g.Acquire(host, Delivery, "d3", later)
	assertPaced(t, d)
	_, d = g.Acquire(host, InboundFetch, "f3", later)
	assertPaced(t, d)
}
