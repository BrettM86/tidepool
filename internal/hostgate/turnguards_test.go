package hostgate

import (
	"context"
	"testing"
	"time"
)

// Suggestion (turn.go Done): Done on a nil *Turn (what every refusal returns)
// returns an error instead of panicking.
func TestGate_TurnGuards_DoneOnNilTurnReturnsError(t *testing.T) {
	var turn *Turn
	var err error
	func() {
		defer func() {
			if r := recover(); r != nil {
				t.Fatalf("Done on a nil *Turn panicked: %v", r)
			}
		}()
		err = turn.Done(context.Background(), Success)
	}()
	if err == nil {
		t.Fatalf("Done on a nil *Turn: want an error, got nil")
	}
}

// Suggestion (turn.go Done): Done with the zero Outcome returns an error and
// leaves the turn open: the slot still counts and a later valid Done works.
func TestGate_TurnGuards_ZeroOutcomeLeavesTurnOpen(t *testing.T) {
	g := mustNew(t, Options{HoldNow: newFakeHoldClock(base).Now})
	const host = "lemmy.world"

	first := mustGo(t, g, host, Delivery, "d1", base)
	mustGo(t, g, host, Delivery, "d2", base.Add(100*time.Millisecond))

	if err := first.Done(context.Background(), Outcome{}); err == nil {
		t.Fatalf("Done(Outcome{}): want an error, got nil")
	}
	if _, d := g.Acquire(host, Delivery, "d3", base.Add(200*time.Millisecond)); d.Go {
		t.Fatalf("Delivery after Done(Outcome{}): want refusal (cap of 2 still full), got Go")
	}
	if err := first.Done(context.Background(), Success); err != nil {
		t.Fatalf("Done(Success) after Done(Outcome{}): want nil (turn still open), got %v", err)
	}
}

// Suggestion (turn.go equal timestamps): with a fixed hold clock, two
// overlapping fetch turns started at the same instant both Done RateLimited
// with no Retry-After advance the streak once.
func TestGate_TurnGuards_EqualStartRateLimitsAdvanceStreakOnce(t *testing.T) {
	store := newRecordingStore()
	g := mustNew(t, Options{HoldNow: newFakeHoldClock(base).Now, Store: store})
	const host = "lemmy.world"

	a := mustGo(t, g, host, InboundFetch, "a", base, MayCreateRow())
	b := mustGo(t, g, host, InboundFetch, "b", base, MayCreateRow())
	mustDone(t, a, RateLimited(0))
	mustDone(t, b, RateLimited(0))

	_, d := g.Acquire(host, InboundFetch, "c", base)
	assertRetryAt(t, d, base.Add(time.Minute), ReasonRateLimited)
	for _, c := range store.allCalls() {
		if c.Kind == "streak" && c.Streak > 1 {
			t.Errorf("streak saved as %d: two overlapping 429s started at the same instant advanced it twice", c.Streak)
		}
	}
}

// Suggestion (turn.go equal timestamps): a Success from a turn started at the
// same instant the fetch hold was set does not reset the streak.
func TestGate_TurnGuards_EqualStartSuccessKeepsStreak(t *testing.T) {
	store := newRecordingStore()
	g := mustNew(t, Options{HoldNow: newFakeHoldClock(base).Now, Store: store})
	const host = "lemmy.world"

	limited := mustGo(t, g, host, InboundFetch, "a", base, MayCreateRow())
	ok := mustGo(t, g, host, InboundFetch, "b", base, MayCreateRow())
	mustDone(t, limited, RateLimited(0))
	mustDone(t, ok, Success)

	for _, c := range store.allCalls() {
		if c.Kind == "streak" && c.Streak == 0 {
			t.Fatalf("streak reset to 0 by a Success from a turn that overlapped the hold (started at the instant it was set)")
		}
	}
}
