package hostgate

import (
	"fmt"
	"slices"
	"testing"
	"time"
)

// r4At is base plus s seconds (fractions allowed).
func r4At(s float64) time.Time {
	return base.Add(time.Duration(s * float64(time.Second)))
}

// r4Rel is t as seconds after base, for messages.
func r4Rel(t time.Time) time.Duration { return t.Sub(base) }

// r4Refused acquires and fails the test unless the decision is a paced
// refusal; it returns the decision.
func r4Refused(t *testing.T, g *Gate, host string, class Class, key string, now time.Time) Decision {
	t.Helper()
	turn, d := g.Acquire(host, class, key, now)
	if d.Go {
		mustDone(t, turn, Success)
		t.Fatalf("%s (%v) at t=%v: want a paced refusal, got Go", key, class, r4Rel(now))
	}
	if d.Reason != ReasonPaced {
		t.Fatalf("%s (%v) at t=%v: want reason %q, got %+v", key, class, r4Rel(now), ReasonPaced, d)
	}
	return d
}

// r4Caller is one Delivery caller in the long-turn simulation.
type r4Caller struct {
	key    string
	ask    time.Time // next ask; zero while its turn is open
	turn   *Turn     // open turn
	doneAt time.Time // when the open turn closes
	sends  int       // turns granted before the end
}

// Review-4 I-1 (a): default budgets (Delivery 10/s, burst 1, cap 2), 20
// Delivery callers whose turns last 1s; a refused caller asks again exactly
// at its RetryAt (WaitInPlace treated the same). Ordering at one instant:
// every Done first, then asks in caller order; a caller whose turn closed
// asks again at that instant. Two 1s turns at a time is ~120 sends in 60s;
// HEAD gives ~63 because a freed slot waits for the oldest-arrived claimant
// even when its RetryAt is far ahead.
func TestR4_LongDeliveryTurnsKeepTwoPerSecondWithTwentyCallers(t *testing.T) {
	g := mustNew(t, Options{HoldNow: newFakeHoldClock(base).Now})
	const host = "lemmy.world"
	end := r4At(60)

	callers := make([]*r4Caller, 20)
	for i := range callers {
		callers[i] = &r4Caller{key: fmt.Sprintf("c%02d", i), ask: base}
	}
	total := 0
	for steps := 0; ; steps++ {
		if steps > 200000 {
			t.Fatalf("simulation did not advance")
		}
		// Earliest event; a Done wins a tie with an ask.
		var next time.Time
		for _, c := range callers {
			if c.turn != nil && (next.IsZero() || c.doneAt.Before(next)) {
				next = c.doneAt
			}
			if c.turn == nil && (next.IsZero() || c.ask.Before(next)) {
				next = c.ask
			}
		}
		if !next.Before(end) {
			break
		}
		for _, c := range callers {
			if c.turn != nil && c.doneAt.Equal(next) {
				mustDone(t, c.turn, Success)
				c.turn = nil
				c.ask = next
			}
		}
		for _, c := range callers {
			if c.turn != nil || !c.ask.Equal(next) {
				continue
			}
			turn, d := g.Acquire(host, Delivery, c.key, next)
			if d.Go {
				c.turn, c.doneAt = turn, next.Add(time.Second)
				c.sends++
				total++
				continue
			}
			if d.Reason != ReasonPaced || !d.RetryAt.After(next) {
				t.Fatalf("%s at t=%v: unexpected decision %+v", c.key, r4Rel(next), d)
			}
			c.ask = d.RetryAt
		}
	}
	if total < 100 {
		t.Errorf("20 Delivery callers with 1s turns over 60s: got %d sends, want at least 100 (two 1s turns at a time is ~120)", total)
	}
}

// Review-4 I-1 (b), no override: Background b0 and InboundFetch f1 are open
// (fetch cap full), 50 Background callers are refused cap-full. InboundFetch
// F3 refused cap-full at +10ms gets a fetch-group RetryAt one fetch interval
// out, not behind the Background backlog (HEAD: +10.2s). After f1 closes F3
// is Go at its RetryAt, and InboundFetch newcomers refused cap-full at +1s
// and +5s are also one interval out (HEAD: ~10.4s / ~10.6s).
func TestR4_FetchCapFullRetryAtNotBehindBackgroundBacklog(t *testing.T) {
	g := mustNew(t, Options{HoldNow: newFakeHoldClock(base).Now})
	const host = "lemmy.world"
	const interval = 200 * time.Millisecond // default FetchRate 5/s

	mustGo(t, g, host, Background, "b0", base)
	f1 := mustGo(t, g, host, InboundFetch, "f1", base)
	for i := range 50 {
		r4Refused(t, g, host, Background, fmt.Sprintf("bg-%02d", i), base)
	}

	now := base.Add(10 * time.Millisecond)
	d := r4Refused(t, g, host, InboundFetch, "F3", now)
	if limit := now.Add(interval); d.RetryAt.After(limit) {
		t.Fatalf("InboundFetch F3 refused cap-full at t=%v: RetryAt t=%v, want at or before t=%v (one fetch interval, not behind 50 Background parks)", r4Rel(now), r4Rel(d.RetryAt), r4Rel(limit))
	}
	mustDone(t, f1, Success)
	mustGo(t, g, host, InboundFetch, "F3", d.RetryAt)

	for _, s := range []float64{1, 5} {
		now := r4At(s)
		key := fmt.Sprintf("newcomer-%v", s)
		d := r4Refused(t, g, host, InboundFetch, key, now)
		if limit := now.Add(interval); d.RetryAt.After(limit) {
			t.Errorf("InboundFetch %s refused cap-full at t=%v: RetryAt t=%v, want at or before t=%v", key, r4Rel(now), r4Rel(d.RetryAt), r4Rel(limit))
		}
	}
}

// Review-4 I-1 (c), 1/s override: b0 keeps the Background cap full and 30
// Background callers are parked cap-full at 0.1s. Delivery x Go at 1, y at 2;
// D refused cap-full at 2.1 gets a Delivery-group RetryAt (3.1; HEAD 31.1).
// x and y close; D is Go at its RetryAt. Delivery E then InboundFetch F ask
// at every second 3..11 (each Go closed at once). By the rules: token 3 is
// D's (due claim, RetryAt 3.1), D takes it at 3.1, so no token is free at 3
// or 4; tokens 5..11 (7) go to E or F. HEAD sends none of them.
func TestR4_DeliveryCapFullNotParkedBehindBackgroundOnOverride(t *testing.T) {
	g := mustNew(t, Options{HoldNow: newFakeHoldClock(base).Now})
	const host = "lemmy.world"
	g.SetOverrides(map[string]float64{host: 1})

	mustGo(t, g, host, Background, "b0", base)
	for i := range 30 {
		r4Refused(t, g, host, Background, fmt.Sprintf("bg-%02d", i), r4At(0.1))
	}
	x := mustGo(t, g, host, Delivery, "x", r4At(1))
	y := mustGo(t, g, host, Delivery, "y", r4At(2))
	d := r4Refused(t, g, host, Delivery, "D", r4At(2.1))
	if d.RetryAt.After(r4At(3.1)) {
		t.Fatalf("Delivery D refused cap-full at t=2.1s: RetryAt t=%v, want at or before t=3.1s (not behind 30 Background parks)", r4Rel(d.RetryAt))
	}
	mustDone(t, x, Success)
	mustDone(t, y, Success)

	type ask struct {
		at    time.Time
		key   string
		class Class
	}
	var asks []ask
	for s := 3; s <= 11; s++ {
		asks = append(asks, ask{r4At(float64(s)), "E", Delivery}, ask{r4At(float64(s)), "F", InboundFetch})
	}
	dAsked := false
	sends := map[string]int{}
	for _, a := range asks {
		if !dAsked && a.at.After(d.RetryAt) {
			mustGo(t, g, host, Delivery, "D", d.RetryAt)
			dAsked = true
		}
		turn, dd := g.Acquire(host, a.class, a.key, a.at)
		if dd.Go {
			sends[a.key]++
			mustDone(t, turn, Success)
		}
	}
	if got := sends["E"] + sends["F"]; got < 7 {
		t.Errorf("Delivery E and InboundFetch F asking every second 3s..11s with both caps free: got %d sends (E %d, F %d), want at least 7 (tokens 5s..11s)", got, sends["E"], sends["F"])
	}
}

// Review-4 I-1 (d), 1/s override: two Delivery turns open and 30 Delivery
// callers parked cap-full at 1.5s; two InboundFetch turns fill the fetch cap
// at 2 and 3. Verification refused cap-full at 3.5s gets a fetch-group
// RetryAt (4.5s), not one behind the Delivery backlog (HEAD 32.5s).
func TestR4_VerificationCapFullRetryAtNotBehindDeliveryBacklog(t *testing.T) {
	g := mustNew(t, Options{HoldNow: newFakeHoldClock(base).Now})
	const host = "lemmy.world"
	g.SetOverrides(map[string]float64{host: 1})

	mustGo(t, g, host, Delivery, "d1", r4At(0))
	mustGo(t, g, host, Delivery, "d2", r4At(1))
	for i := range 30 {
		r4Refused(t, g, host, Delivery, fmt.Sprintf("p-%02d", i), r4At(1.5))
	}
	mustGo(t, g, host, InboundFetch, "f1", r4At(2))
	mustGo(t, g, host, InboundFetch, "f2", r4At(3))

	d := r4Refused(t, g, host, Verification, "V", r4At(3.5))
	if d.RetryAt.After(r4At(4.5)) {
		t.Fatalf("Verification refused cap-full at t=3.5s: RetryAt t=%v, want at or before t=4.5s (not behind 30 Delivery parks)", r4Rel(d.RetryAt))
	}
}

// Review-4 I-1 (e), 1/s override: P3, a Delivery claimant whose RetryAt
// (4.5s) is more than one interval ahead, does not own the free token at 2s
// with the Delivery cap free: InboundFetch asking at 2s is Go (HEAD: refused,
// P3 is handed token 2). P3 is still Go at its RetryAt.
func TestR4_FarParkedDeliveryDoesNotBlockFetchAskingNow(t *testing.T) {
	g := mustNew(t, Options{HoldNow: newFakeHoldClock(base).Now})
	const host = "lemmy.world"
	g.SetOverrides(map[string]float64{host: 1})

	d1 := mustGo(t, g, host, Delivery, "d1", r4At(0))
	d2 := mustGo(t, g, host, Delivery, "d2", r4At(1))
	var p3 time.Time
	for i, key := range []string{"P1", "P2", "P3"} {
		d := r4Refused(t, g, host, Delivery, key, r4At(1.5))
		if want := r4At(2.5 + float64(i)); !d.RetryAt.Equal(want) {
			t.Fatalf("setup: %s RetryAt t=%v, want t=%v", key, r4Rel(d.RetryAt), r4Rel(want))
		}
		p3 = d.RetryAt
	}
	g.giveUp(parseHostKey(host), "P1")
	g.giveUp(parseHostKey(host), "P2")
	mustDone(t, d1, Success)
	mustDone(t, d2, Success)

	turn, d := g.Acquire(host, InboundFetch, "F", r4At(2))
	if !d.Go {
		t.Fatalf("InboundFetch at t=2s with a free token and P3 parked for t=%v: want Go, got RetryAt t=%v reason %q", r4Rel(p3), r4Rel(d.RetryAt), d.Reason)
	}
	mustDone(t, turn, Success)
	turn, d = g.Acquire(host, Delivery, "P3", p3)
	if !d.Go {
		t.Fatalf("Delivery P3 at its RetryAt t=%v: want Go, got RetryAt t=%v reason %q", r4Rel(p3), r4Rel(d.RetryAt), d.Reason)
	}
	mustDone(t, turn, Success)
}

// Review-4 I-1 (f), the I-1 (a) trace on default budgets: a Go at 0, b at
// 100ms; x1..x20 refused cap-full at 150ms (250ms..2150ms); x1 re-asks at
// 250ms and is re-parked far ahead (2250ms) keeping its arrival order; a
// closes at 300ms. x2 asking at its RetryAt 350ms is Go: x1 is not due, so
// it does not hold the freed slot (HEAD: x2 refused, the slot waits for x1).
func TestR4_FarReparkedOldestClaimantDoesNotIdleFreedSlot(t *testing.T) {
	g := mustNew(t, Options{HoldNow: newFakeHoldClock(base).Now})
	const host = "lemmy.world"
	msAt := func(n int) time.Time { return base.Add(time.Duration(n) * time.Millisecond) }

	a := mustGo(t, g, host, Delivery, "a", msAt(0))
	mustGo(t, g, host, Delivery, "b", msAt(100))
	retry := map[string]time.Time{}
	for i := 1; i <= 20; i++ {
		key := fmt.Sprintf("x%d", i)
		retry[key] = r4Refused(t, g, host, Delivery, key, msAt(150)).RetryAt
	}
	if want := msAt(350); !retry["x2"].Equal(want) {
		t.Fatalf("setup: x2 RetryAt t=%v, want t=%v", r4Rel(retry["x2"]), r4Rel(want))
	}
	x1 := r4Refused(t, g, host, Delivery, "x1", retry["x1"]).RetryAt
	if !x1.After(msAt(450)) {
		t.Fatalf("setup: x1 re-parked at t=%v, want more than one interval past x2's slot", r4Rel(x1))
	}
	mustDone(t, a, Success)

	turn, d := g.Acquire(host, Delivery, "x2", retry["x2"])
	if !d.Go {
		t.Fatalf("x2 at its RetryAt t=%v with a freed Delivery slot (x1 re-parked to t=%v): want Go, got RetryAt t=%v reason %q", r4Rel(retry["x2"]), r4Rel(x1), r4Rel(d.RetryAt), d.Reason)
	}
	mustDone(t, turn, Success)
}

// r4FutureFetchClaims sets up review-4 I-2 on a 1/s override: InboundFetch H0 Go at 0,
// Background B refused at 0, H1 Go at 1, B asking every second through 60
// (always refused, cap full). At 60, InboundFetch X1, X2, A and C are
// refused cap-full and X1, X2 give up, so A and C hold claims with RetryAt
// past 62 (not due at 61). At 61 H0 and H1 close.
func r4FutureFetchClaims(t *testing.T, g *Gate, host string) {
	t.Helper()
	h0 := mustGo(t, g, host, InboundFetch, "H0", r4At(0))
	r4Refused(t, g, host, Background, "B", r4At(0))
	h1 := mustGo(t, g, host, InboundFetch, "H1", r4At(1))
	for s := 1; s <= 60; s++ {
		r4Refused(t, g, host, Background, "B", r4At(float64(s)))
	}
	for _, key := range []string{"X1", "X2", "A", "C"} {
		d := r4Refused(t, g, host, InboundFetch, key, r4At(60))
		if (key == "A" || key == "C") && d.RetryAt.Before(r4At(62.5)) {
			t.Fatalf("setup: InboundFetch %s RetryAt t=%v, want at or after t=62.5s (not due at 61s)", key, r4Rel(d.RetryAt))
		}
	}
	g.giveUp(parseHostKey(host), "X1")
	g.giveUp(parseHostKey(host), "X2")
	mustDone(t, h0, Success)
	mustDone(t, h1, Success)
}

// Review-4 I-2: B asks first at 61 with both fetch slots free and is Go:
// the two fetch claims are not due, so they do not count ahead of it.
func TestR4_FutureFetchClaimsDoNotBlockDueBackground(t *testing.T) {
	g := mustNew(t, Options{HoldNow: newFakeHoldClock(base).Now})
	const host = "lemmy.world"
	g.SetOverrides(map[string]float64{host: 1})
	r4FutureFetchClaims(t, g, host)

	turn, d := g.Acquire(host, Background, "B", r4At(61))
	if !d.Go {
		t.Fatalf("Background B asking first at t=61s with both fetch slots free and no due claim ahead: want Go, got RetryAt t=%v reason %q", r4Rel(d.RetryAt), d.Reason)
	}
	mustDone(t, turn, Success)
}

// Review-4 I-3 (a), head agent's trace on a 5/s override (200ms): bgLong
// keeps the Background cap full and bg is refused at every RetryAt through
// 61.0s (last RetryAt 61.2s); bgLong closes at 61.1s and bg never returns.
// Delivery asks at every slot from 61.2s for 4s (20 slots), closing each Go at
// once. bg's abandoned claim, live until 63.2s, withholds no slot: every
// Delivery ask is Go.
func TestR4_AbandonedBackgroundClaimWithholdsNoSlot(t *testing.T) {
	g := mustNew(t, Options{HoldNow: newFakeHoldClock(base).Now})
	const host = "lemmy.world"
	g.SetOverrides(map[string]float64{host: 5})
	const step = 200 * time.Millisecond

	bgLong := mustGo(t, g, host, Background, "bgLong", base)
	now := base
	for !now.After(r4At(61)) {
		now = r4Refused(t, g, host, Background, "bg", now).RetryAt
	}
	if !now.Equal(r4At(61.2)) {
		t.Fatalf("setup: bg's last RetryAt t=%v, want t=61.2s", r4Rel(now))
	}
	mustDone(t, bgLong, Success)

	var refused []bool
	for i := range 20 {
		at := r4At(61.2).Add(time.Duration(i) * step)
		turn, d := g.Acquire(host, Delivery, "delivery", at)
		if d.Go {
			mustDone(t, turn, Success)
		}
		refused = append(refused, !d.Go)
	}
	if slices.Contains(refused, true) {
		t.Fatalf("Delivery refused at a slot from t=61.2s (refused per slot: %v); want Go at every slot", refused)
	}
}

// Review-4 I-3 (a), with callers that hold no promise: each slot's Delivery
// caller is new and gives up its place when refused. bg's abandoned claim
// still withholds no slot.
func TestR4_AbandonedBackgroundClaimWithholdsNoSlotFromUnpromisedCallers(t *testing.T) {
	g := mustNew(t, Options{HoldNow: newFakeHoldClock(base).Now})
	const host = "lemmy.world"
	g.SetOverrides(map[string]float64{host: 5})
	const step = 200 * time.Millisecond

	bgLong := mustGo(t, g, host, Background, "bgLong", base)
	now := base
	for !now.After(r4At(61)) {
		now = r4Refused(t, g, host, Background, "bg", now).RetryAt
	}
	mustDone(t, bgLong, Success)

	var refused []bool
	for i := range 20 {
		at := r4At(61.2).Add(time.Duration(i) * step)
		key := fmt.Sprintf("delivery-%d", i)
		turn, d := g.Acquire(host, Delivery, key, at)
		if d.Go {
			mustDone(t, turn, Success)
		} else {
			g.giveUp(parseHostKey(host), key)
		}
		refused = append(refused, !d.Go)
	}
	if slices.Contains(refused, true) {
		t.Fatalf("Delivery refused at a slot from t=61.2s (refused per slot: %v); want Go at every slot", refused)
	}
}
