package hostgate

import (
	"context"
	"testing"
	"time"
)

// newcomerFixture overrides host to 1/s, spends the first token at base,
// and parks two InboundFetch newcomers, first and second, for the next two
// tokens (base+1s and base+2s).
func newcomerFixture(t *testing.T, host string) *Gate {
	t.Helper()
	g := mustNew(t, Options{HoldNow: newFakeHoldClock(base).Now})
	g.SetOverrides(map[string]float64{host: 1})
	mustDone(t, mustGo(t, g, host, InboundFetch, "spent", base), Success)
	_, first := g.Acquire(host, InboundFetch, "first", base)
	assertRetryAt(t, first, base.Add(time.Second), ReasonPaced)
	_, second := g.Acquire(host, InboundFetch, "second", base)
	assertRetryAt(t, second, base.Add(2*time.Second), ReasonPaced)
	return g
}

// A Verification newcomer refused for a token gets the next token, ahead of
// parked InboundFetch claims: a lower class's parks never push a higher
// class later.
func TestGate_NewcomerSlot_VerificationGoesAheadOfParkedInboundFetch(t *testing.T) {
	const host = "lemmy.world"
	g := newcomerFixture(t, host)

	_, d := g.Acquire(host, Verification, "verify", base)
	assertRetryAt(t, d, base.Add(time.Second), ReasonPaced)
}

// After an override's rate is raised, a newcomer refused for a token is
// placed at the new pace, not after the slots handed out at the old one.
func TestGate_NewcomerSlot_AfterARateRaiseIsAtTheNewPace(t *testing.T) {
	const host = "lemmy.world"
	g := newcomerFixture(t, host)
	g.SetOverrides(map[string]float64{host: MaximumPerHostRPS})

	// At 5/s the next token is base+200ms. "first" is due only from
	// base+800ms and "second" from base+1.8s, so neither owns it.
	_, d := g.Acquire(host, InboundFetch, "newcomer", base)
	assertRetryAt(t, d, base.Add(200*time.Millisecond), ReasonPaced)
}

// deadlineContext is a live context whose deadline is on the fake clock.
type deadlineContext struct {
	context.Context
	deadline time.Time
}

func (c deadlineContext) Deadline() (time.Time, bool) { return c.deadline, true }

// A Wait whose deadline is before claims parked further out still gets the
// free token ahead of them: claims not yet due do not push it past the
// deadline.
func TestGate_NewcomerSlot_ShortDeadlineWaitGetsTheFreeToken(t *testing.T) {
	const host = "lemmy.world"
	g := newcomerFixture(t, host)
	g.SetOverrides(map[string]float64{host: MaximumPerHostRPS})

	now := base
	g.setWaitClock(func() time.Time { return now }, func(ctx context.Context, until time.Time) error {
		now = until
		return nil
	})
	ctx := deadlineContext{Context: context.Background(), deadline: base.Add(300 * time.Millisecond)}
	turn, err := g.Wait(ctx, host, InboundFetch)
	if err != nil {
		t.Fatalf("Wait with a 300ms deadline: %v, want the free token at base+200ms", err)
	}
	if !now.Equal(base.Add(200 * time.Millisecond)) {
		t.Fatalf("Wait granted at %v, want %v", now, base.Add(200*time.Millisecond))
	}
	mustDone(t, turn, Success)
}

// Claims that were given up leave nothing behind: a newcomer gets the next
// free token, and the one after it the token after that.
func TestGate_NewcomerSlot_AfterGivenUpClaimsTakesTheFreeToken(t *testing.T) {
	const host = "lemmy.world"
	g := newcomerFixture(t, host)
	g.giveUp(parseHostKey(host), "first")
	g.giveUp(parseHostKey(host), "second")

	_, d := g.Acquire(host, InboundFetch, "newcomer", base)
	assertRetryAt(t, d, base.Add(time.Second), ReasonPaced)
	_, d = g.Acquire(host, InboundFetch, "next", base)
	assertRetryAt(t, d, base.Add(2*time.Second), ReasonPaced)
}
