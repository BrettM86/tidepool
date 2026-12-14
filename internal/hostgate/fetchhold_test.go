package hostgate

import (
	"testing"
	"time"
)

// DoD 22
func TestGate_FetchHold_HoldsFetchClassesNotDelivery(t *testing.T) {
	clock := newFakeHoldClock(base)
	g := mustNew(t, Options{HoldNow: clock.Now})
	const host = "lemmy.world"
	turn := mustGo(t, g, host, Background, "hold", base)
	mustDone(t, turn, RateLimited(30*time.Second))

	for _, class := range []Class{Background, InboundFetch, Verification} {
		_, d := g.Acquire(host, class, "after", base)
		assertRetryAt(t, d, base.Add(30*time.Second), ReasonRateLimited)
	}
	delivery := mustGo(t, g, host, Delivery, "delivery", base)
	mustDone(t, delivery, Success)
}

// DoD 23
func TestGate_FetchHold_RetryAfterCappedAtOneHour(t *testing.T) {
	clock := newFakeHoldClock(base)
	g := mustNew(t, Options{HoldNow: clock.Now})
	const host = "lemmy.world"
	turn := mustGo(t, g, host, Background, "hold", base)
	mustDone(t, turn, RateLimited(2*time.Hour))

	_, d := g.Acquire(host, Background, "after", base)
	assertRetryAt(t, d, base.Add(1*time.Hour), ReasonRateLimited)
}

// DoD 24
func TestGate_FetchHold_NoRetryAfterDoublesToOneHour(t *testing.T) {
	clock := newFakeHoldClock(base)
	g := mustNew(t, Options{HoldNow: clock.Now})
	const host = "lemmy.world"

	// Each turn starts 1s after the previous hold ended; the hold clock is
	// also the pacing clock here, and minutes apart pacing always allows it.
	steps := []struct {
		start   time.Time
		holdEnd time.Time
	}{
		{start: base, holdEnd: base.Add(1 * time.Minute)},
		{start: base.Add(1*time.Minute + 1*time.Second), holdEnd: base.Add(3*time.Minute + 1*time.Second)},
		{start: base.Add(3*time.Minute + 2*time.Second), holdEnd: base.Add(7*time.Minute + 2*time.Second)},
		{start: base.Add(7*time.Minute + 3*time.Second), holdEnd: base.Add(15*time.Minute + 3*time.Second)},
		{start: base.Add(15*time.Minute + 4*time.Second), holdEnd: base.Add(31*time.Minute + 4*time.Second)},
		{start: base.Add(31*time.Minute + 5*time.Second), holdEnd: base.Add(63*time.Minute + 5*time.Second)},
		{start: base.Add(63*time.Minute + 6*time.Second), holdEnd: base.Add(123*time.Minute + 6*time.Second)},
		{start: base.Add(123*time.Minute + 7*time.Second), holdEnd: base.Add(183*time.Minute + 7*time.Second)},
	}
	for i, step := range steps {
		clock.Set(step.start)
		turn := mustGo(t, g, host, Background, "fetch", step.start)
		mustDone(t, turn, RateLimited(0))
		_, d := g.Acquire(host, Background, "check", step.start)
		if d.Go || !d.RetryAt.Equal(step.holdEnd) || d.Reason != ReasonRateLimited {
			t.Fatalf("429 #%d with no Retry-After at %v: want hold until %v rate_limited, got %+v", i+1, step.start, step.holdEnd, d)
		}
	}
}

// DoD 25
func TestGate_FetchHold_AnswerResetsStreak(t *testing.T) {
	cases := []struct {
		name    string
		outcome Outcome
	}{
		{name: "Success", outcome: Success},
		{name: "Answered", outcome: Answered},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clock := newFakeHoldClock(base)
			g := mustNew(t, Options{HoldNow: clock.Now})
			const host = "lemmy.world"

			// Streak of 3: holds 1m, 2m, 4m.
			starts := []time.Time{
				base,
				base.Add(1*time.Minute + 1*time.Second),
				base.Add(3*time.Minute + 2*time.Second),
			}
			for _, start := range starts {
				clock.Set(start)
				turn := mustGo(t, g, host, Background, "fetch", start)
				mustDone(t, turn, RateLimited(0))
			}
			// The third hold ends at base+7m2s.
			answerAt := base.Add(7*time.Minute + 3*time.Second)
			clock.Set(answerAt)
			answered := mustGo(t, g, host, Background, "answered", answerAt)
			mustDone(t, answered, tc.outcome)

			nextAt := base.Add(8 * time.Minute)
			clock.Set(nextAt)
			turn := mustGo(t, g, host, Background, "next", nextAt)
			mustDone(t, turn, RateLimited(0))
			_, d := g.Acquire(host, Background, "check", nextAt)
			assertRetryAt(t, d, base.Add(9*time.Minute), ReasonRateLimited)
		})
	}
}
