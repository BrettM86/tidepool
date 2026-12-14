package hostgate

import (
	"testing"
	"time"
)

// DoD 34
func TestGate_Memory_IdleHostDroppedHeldHostKept(t *testing.T) {
	cases := []struct {
		name        string
		outcome     Outcome
		wantTracked bool
	}{
		{name: "idle host dropped", outcome: Success, wantTracked: false},
		{name: "host with a hold ahead kept", outcome: RateLimited(1 * time.Hour), wantTracked: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			holdClock := newFakeHoldClock(base)
			g := mustNew(t, Options{HoldNow: holdClock.Now})

			turn := mustGo(t, g, "a-host", Background, "a", base)
			mustDone(t, turn, tc.outcome)
			if !g.tracked("a-host") {
				t.Fatalf("right after its turn: want a-host tracked")
			}

			// A minute later on both clocks, another host takes a turn.
			holdClock.Set(base.Add(1 * time.Minute))
			other := mustGo(t, g, "b-host", Background, "b", base.Add(1*time.Minute))
			mustDone(t, other, Success)

			if got := g.tracked("a-host"); got != tc.wantTracked {
				t.Fatalf("a minute later: tracked(a-host) = %v, want %v", got, tc.wantTracked)
			}
		})
	}
}

// DoD 34: a host with an open turn is not idle; after a sweep its open
// Delivery turns still count against the in-flight cap.
func TestGate_Memory_OpenTurnKeptAcrossSweep(t *testing.T) {
	holdClock := newFakeHoldClock(base)
	g := mustNew(t, Options{HoldNow: holdClock.Now})

	// Fill the Delivery cap (default 2) and leave both turns open.
	first := mustGo(t, g, "a-host", Delivery, "d1", base)
	second := mustGo(t, g, "a-host", Delivery, "d2", base.Add(100*time.Millisecond))

	// A minute later another host's acquire sweeps.
	sweepAt := base.Add(1*time.Minute + 1*time.Second)
	holdClock.Set(sweepAt)
	mustDone(t, mustGo(t, g, "b-host", Background, "b", sweepAt), Success)

	_, d := g.Acquire("a-host", Delivery, "d3", sweepAt)
	if d.Go {
		t.Fatalf("third Delivery with two turns open across a sweep: want refused (cap 2), got Go")
	}
	if !g.tracked("a-host") {
		t.Fatalf("after the sweep: want a-host tracked while two Delivery turns are open")
	}

	mustDone(t, first, Success)
	mustDone(t, second, Success)
	// d4 asks after d3's lapse: a newcomer inside it would be refused in d3's favour.
	mustGo(t, g, "a-host", Delivery, "d4", sweepAt.Add(3*time.Second))
}
