package hostgate

import (
	"fmt"
	"math"
	"testing"
	"time"
)

// assertPacedNoEarlierThan fails unless d is a paced refusal at or after at.
func assertPacedNoEarlierThan(t *testing.T, d Decision, at time.Time) {
	t.Helper()
	if d.Go {
		t.Fatalf("want paced refusal no earlier than %v, got Go", at)
	}
	if d.Reason != ReasonPaced || d.RetryAt.Before(at) {
		t.Fatalf("want paced refusal no earlier than %v, got RetryAt %v reason %q", at, d.RetryAt, d.Reason)
	}
}

// assertOverride fails unless OverrideRate(host) reports rate.
func assertOverride(t *testing.T, g *Gate, host string, rate float64) {
	t.Helper()
	got, ok := g.OverrideRate(host)
	if !ok || got != rate {
		t.Fatalf("OverrideRate(%q): want (%v, true), got (%v, %v)", host, rate, got, ok)
	}
}

// assertNoOverride fails unless OverrideRate(host) reports none.
func assertNoOverride(t *testing.T, g *Gate, host string) {
	t.Helper()
	if got, ok := g.OverrideRate(host); ok {
		t.Fatalf("OverrideRate(%q): want none, got (%v, true)", host, got)
	}
}

// assertDefaultBudgets fails unless host paces on the default budgets from at:
// delivery 10 a second with no burst, fetch burst 10.
func assertDefaultBudgets(t *testing.T, g *Gate, host string, at time.Time) {
	t.Helper()
	mustDone(t, mustGo(t, g, host, Delivery, "default-d1", at), Success)
	_, d := g.Acquire(host, Delivery, "default-d2", at)
	assertRetryAt(t, d, at.Add(100*time.Millisecond), ReasonPaced)
	for i := 0; i < 10; i++ {
		mustDone(t, mustGo(t, g, host, Background, fmt.Sprintf("default-f%d", i), at), Success)
	}
	_, d = g.Acquire(host, Background, "default-f10", at)
	assertRetryAt(t, d, at.Add(200*time.Millisecond), ReasonPaced)
}

// DoD 7
func TestGate_Override_OneScheduleForAllClasses(t *testing.T) {
	g := mustNew(t, Options{HoldNow: newFakeHoldClock(base).Now})
	const host = "lemmy.world"
	g.SetOverrides(map[string]float64{host: 0.5})

	mustGo(t, g, host, Delivery, "first", base)
	for _, c := range []Class{Background, InboundFetch, Delivery} {
		_, d := g.Acquire(host, c, fmt.Sprintf("class-%d", c), base)
		assertPacedNoEarlierThan(t, d, base.Add(2*time.Second))
	}
}

// DoD 8
func TestGate_Override_SetOverridesRules(t *testing.T) {
	newGate := func(t *testing.T) *Gate {
		return mustNew(t, Options{HoldNow: newFakeHoldClock(base).Now})
	}

	t.Run("map replaces the whole set", func(t *testing.T) {
		g := newGate(t)
		g.SetOverrides(map[string]float64{"a.example": 1, "b.example": 2})
		assertOverride(t, g, "a.example", 1)
		g.SetOverrides(map[string]float64{"b.example": 2})
		assertNoOverride(t, g, "a.example")
		assertOverride(t, g, "b.example", 2)
	})

	t.Run("kept rate keeps its schedule", func(t *testing.T) {
		g := newGate(t)
		const host = "lemmy.world"
		g.SetOverrides(map[string]float64{host: 1})
		mustDone(t, mustGo(t, g, host, Delivery, "a", base), Success)
		g.SetOverrides(map[string]float64{host: 1})
		_, d := g.Acquire(host, Delivery, "b", base)
		assertRetryAt(t, d, base.Add(1*time.Second), ReasonPaced)
	})

	t.Run("changed rate applies in place", func(t *testing.T) {
		g := newGate(t)
		const host = "lemmy.world"
		g.SetOverrides(map[string]float64{host: 1})
		mustDone(t, mustGo(t, g, host, Delivery, "a", base), Success)
		g.SetOverrides(map[string]float64{host: 0.5})
		assertOverride(t, g, host, 0.5)
		_, d := g.Acquire(host, Delivery, "b", base)
		assertRetryAt(t, d, base.Add(2*time.Second), ReasonPaced)
	})

	t.Run("removed host returns to default budgets", func(t *testing.T) {
		g := newGate(t)
		const host = "lemmy.world"
		g.SetOverrides(map[string]float64{host: 1})
		mustDone(t, mustGo(t, g, host, Delivery, "a", base), Success)
		g.SetOverrides(map[string]float64{})
		assertNoOverride(t, g, host)
		assertDefaultBudgets(t, g, host, base.Add(100*time.Millisecond))
	})

	t.Run("rate of exactly 5 is kept", func(t *testing.T) {
		g := newGate(t)
		g.SetOverrides(map[string]float64{"lemmy.world": 5})
		assertOverride(t, g, "lemmy.world", 5)
	})

	t.Run("one override for both spellings", func(t *testing.T) {
		g := newGate(t)
		g.SetOverrides(map[string]float64{"Lemmy.World.": 1})
		assertOverride(t, g, "lemmy.world", 1)
		assertOverride(t, g, "Lemmy.World.", 1)
		mustGo(t, g, "lemmy.world", Delivery, "a", base)
		_, d := g.Acquire("Lemmy.World.", Delivery, "b", base)
		assertRetryAt(t, d, base.Add(1*time.Second), ReasonPaced)
	})

	t.Run("bare hostname override applies to a host with a port", func(t *testing.T) {
		g := newGate(t)
		g.SetOverrides(map[string]float64{"127.0.0.1": 1})
		mustGo(t, g, "127.0.0.1:8536", Delivery, "a", base)
		_, d := g.Acquire("127.0.0.1:8536", Delivery, "b", base)
		assertRetryAt(t, d, base.Add(1*time.Second), ReasonPaced)
	})
}

// DoD 8
func TestGate_Override_InvalidRateIgnored(t *testing.T) {
	tests := []struct {
		name string
		rate float64
	}{
		{"NaN", math.NaN()},
		{"positive infinity", math.Inf(1)},
		{"negative infinity", math.Inf(-1)},
		{"zero", 0},
		{"negative", -1},
		{"above 5", 5.5},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			g := mustNew(t, Options{HoldNow: newFakeHoldClock(base).Now})
			const host = "lemmy.world"
			g.SetOverrides(map[string]float64{host: tt.rate})
			assertNoOverride(t, g, host)
			assertDefaultBudgets(t, g, host, base)
		})
	}
}

// DoD 8 (task 04 DoD 19: ported from ap TestHostLimits_HostSpelling): an
// override applies to the host however a URL spells it (any letter case, the
// scheme's default port, a trailing dot): every spelling draws on one
// override schedule.
func TestGate_Override_HostSpellingsShareOneSchedule(t *testing.T) {
	for _, tc := range []struct {
		name         string
		spend, check string
	}{
		{"uppercase with the default port", "REDDTHAT.COM:443", "reddthat.com"},
		{"trailing dot", "reddthat.com.", "reddthat.com"},
		{"plain spelling spends what the trailing dot needs", "reddthat.com", "reddthat.com."},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := mustNew(t, Options{HoldNow: newFakeHoldClock(base).Now})
			g.SetOverrides(map[string]float64{"reddthat.com": 0.001})
			mustGo(t, g, tc.spend, InboundFetch, "spend", base)
			_, d := g.Acquire(tc.check, InboundFetch, "check", base)
			assertRetryAt(t, d, base.Add(1000*time.Second), ReasonPaced)
		})
	}
}

// DoD 8 (task 04 DoD 19: ported from ap TestHostLimits_Reload): raising an
// override applies in place to a caller already refused, and an override
// added for a host the gate already paces on the default budgets starts with
// one token and paces the next caller at once.
func TestGate_Override_RaisedAndAddedApplyAtOnce(t *testing.T) {
	const host = "paced.example"

	t.Run("raising an override brings a refused caller's turn forward", func(t *testing.T) {
		g := mustNew(t, Options{HoldNow: newFakeHoldClock(base).Now})
		g.SetOverrides(map[string]float64{host: 0.001})
		mustDone(t, mustGo(t, g, host, InboundFetch, "a", base), Local)
		_, d := g.Acquire(host, InboundFetch, "b", base)
		assertRetryAt(t, d, base.Add(1000*time.Second), ReasonPaced)

		g.SetOverrides(map[string]float64{host: 5})
		_, d = g.Acquire(host, InboundFetch, "b", base)
		assertRetryAt(t, d, base.Add(200*time.Millisecond), ReasonPaced)
	})

	t.Run("an override added for a tracked host applies at once", func(t *testing.T) {
		g := mustNew(t, Options{HoldNow: newFakeHoldClock(base).Now})
		mustDone(t, mustGo(t, g, host, InboundFetch, "a", base), Local)

		g.SetOverrides(map[string]float64{host: 0.001})
		at := base.Add(time.Millisecond)
		mustDone(t, mustGo(t, g, host, InboundFetch, "b", at), Local)
		_, d := g.Acquire(host, InboundFetch, "c", at)
		assertRetryAt(t, d, base.Add(1000*time.Second+time.Millisecond), ReasonPaced)
	})
}

// DoD 8 (task 04 DoD 19: ported from ap
// TestHostLimits_HostWithoutOverrideKeepsEachClientsBucket): an override on
// one host leaves every other host on the default budgets.
func TestGate_Override_OtherHostKeepsDefaultBudgets(t *testing.T) {
	g := mustNew(t, Options{HoldNow: newFakeHoldClock(base).Now})
	g.SetOverrides(map[string]float64{"paced.example": 0.5})

	mustDone(t, mustGo(t, g, "paced.example", Background, "paced-a", base), Success)
	_, d := g.Acquire("paced.example", Background, "paced-b", base)
	assertRetryAt(t, d, base.Add(2*time.Second), ReasonPaced)

	assertDefaultBudgets(t, g, "other.example", base)
}
