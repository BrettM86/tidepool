package hostgate

import (
	"fmt"
	"testing"
	"time"
)

// Round-2 review I-A: parked Background callers spend no token, so a burst
// of them refused at one instant must not move the pacing schedule past the
// free slots between them, and Delivery keeps its pace.
func TestParkedBackgroundBurstSpendsNoToken(t *testing.T) {
	g := mustNew(t, Options{HoldNow: newFakeHoldClock(base).Now})
	const host = "lemmy.world"
	g.SetOverrides(map[string]float64{host: 1})
	step := time.Second

	first := mustGo(t, g, host, Delivery, "delivery", base)
	mustDone(t, first, Success)
	_, d := g.Acquire(host, Delivery, "delivery", base)
	assertRetryAt(t, d, base.Add(step), ReasonPaced)

	// Enough Background callers that the last parked slot lies a minute out.
	burst := 61
	for i := 0; i < burst; i++ {
		_, d := g.Acquire(host, Background, fmt.Sprintf("background-%d", i), base)
		if d.Go {
			t.Fatalf("background-%d at t=0: want a refusal, got Go", i)
		}
	}

	g.mu.Lock()
	tat := g.pacing[parseHostKey(host).pacing].override.tat
	g.mu.Unlock()
	if want := base.Add(2 * step); tat.After(want) {
		t.Errorf("after %d parked Background refusals the schedule's next token is at %v, want no later than %v: parks must not spend tokens",
			burst, tat, want)
	}

	turn := mustGo(t, g, host, Delivery, "delivery", base.Add(step))
	mustDone(t, turn, Success)

	at := base.Add(2 * step)
	turn, d = g.Acquire(host, Delivery, "delivery", at)
	if d.Go {
		mustDone(t, turn, Success)
		return
	}
	if limit := at.Add(2 * step); d.RetryAt.After(limit) {
		t.Fatalf("Delivery asking at %v after a Background burst: RetryAt %v, want no later than %v", at, d.RetryAt, limit)
	}
}

// Round-2 review I-B, DoD 14: a parked caller due at s keeps the pacing
// token at s, not only the cap slot; a newcomer at s is refused.
func TestDueParkedCallerKeepsTokenFromNewcomer(t *testing.T) {
	g := mustNew(t, Options{HoldNow: newFakeHoldClock(base).Now})
	const host = "lemmy.world"
	g.SetOverrides(map[string]float64{host: 1})
	step := time.Second

	// Fill the fetch cap with turns opened at t=0, t=1, ...
	var open []*Turn
	for i := 0; i < fetchConcurrency; i++ {
		open = append(open, mustGo(t, g, host, InboundFetch, fmt.Sprintf("fetch-%d", i), base.Add(time.Duration(i)*step)))
	}
	capFullAt := base.Add(time.Duration(fetchConcurrency-1) * step)
	due := capFullAt.Add(step)

	_, d := g.Acquire(host, InboundFetch, "A", capFullAt)
	assertRetryAt(t, d, due, ReasonPaced)

	for _, turn := range open {
		mustDone(t, turn, Success)
	}

	turn, d := g.Acquire(host, InboundFetch, "D", due)
	if d.Go {
		mustDone(t, turn, Success)
		t.Fatalf("newcomer D at %v: want a paced refusal (the token belongs to parked A), got Go", due)
	}
	if d.Reason != ReasonPaced {
		t.Fatalf("newcomer D at %v: want reason %q, got %+v", due, ReasonPaced, d)
	}

	turn, d = g.Acquire(host, InboundFetch, "A", due)
	if !d.Go {
		t.Fatalf("parked A at its slot %v: want Go, got %+v", due, d)
	}
	mustDone(t, turn, Success)
}

// Round-2 review I-C: while Background's in-flight cap is full it cannot use
// a slot, so a Background caller refused for over a minute holds no free
// slot back from other classes.
func TestBackgroundCapFullHoldsBackNoSlot(t *testing.T) {
	g := mustNew(t, Options{HoldNow: newFakeHoldClock(base).Now})
	const host = "lemmy.world"
	g.SetOverrides(map[string]float64{host: 1})
	step := time.Second

	// Fill Background's cap and keep those turns open throughout.
	var long []*Turn
	for i := 0; i < backgroundConcurrency; i++ {
		long = append(long, mustGo(t, g, host, Background, fmt.Sprintf("long-%d", i), base.Add(time.Duration(i)*step)))
	}

	// A second Background caller comes back at each RetryAt, refused, until
	// it has been refused for over a minute.
	now := base.Add(time.Duration(backgroundConcurrency-1) * step)
	end := base.Add(70 * step)
	for !now.After(end) {
		_, d := g.Acquire(host, Background, "background", now)
		if d.Go {
			t.Fatalf("background at %v: want a refusal while the Background cap is full, got Go", now)
		}
		if !d.RetryAt.After(now) {
			t.Fatalf("background at %v: RetryAt %v is not ahead", now, d.RetryAt)
		}
		now = d.RetryAt
	}

	// At now Background is due again and still cap-full.
	_, d := g.Acquire(host, Background, "background", now)
	if d.Go {
		t.Fatalf("background at %v: want a refusal while the Background cap is full, got Go", now)
	}
	turn, d := g.Acquire(host, Delivery, "delivery", now)
	if !d.Go {
		t.Fatalf("Delivery at %v with a free cap and token while Background is cap-full: want Go, got %+v", now, d)
	}
	mustDone(t, turn, Success)

	// Background comes back at its next RetryAt, then InboundFetch asks.
	_, bd := g.Acquire(host, Background, "background", now)
	if bd.Go {
		t.Fatalf("background at %v: want a refusal while the Background cap is full, got Go", now)
	}
	now = bd.RetryAt
	_, bd = g.Acquire(host, Background, "background", now)
	if bd.Go {
		t.Fatalf("background at %v: want a refusal while the Background cap is full, got Go", now)
	}
	turn, d = g.Acquire(host, InboundFetch, "fetch", now)
	if !d.Go {
		t.Fatalf("InboundFetch at %v with a free cap and token while Background is cap-full: want Go, got %+v", now, d)
	}
	mustDone(t, turn, Success)

	for _, turn := range long {
		mustDone(t, turn, Success)
	}
}
