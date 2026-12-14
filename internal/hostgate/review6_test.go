package hostgate

import (
	"strconv"
	"testing"
)

// Review round 6, I-1: fetch claimants holding a reservation keep their
// place and token ahead of a Background caller refused for over a minute.
// All traces run on a 1/s override host.

// r6StarveWithTwoFetchOpen opens InboundFetch H at 0 and K at 1 (K is
// returned, still open) and refuses Background B at every second 0 to 60.
func r6StarveWithTwoFetchOpen(t *testing.T) (*Gate, *Turn) {
	t.Helper()
	g := mustNew(t, Options{HoldNow: newFakeHoldClock(base).Now})
	g.SetOverrides(map[string]float64{"lemmy.world": 1})
	_ = mustGo(t, g, "lemmy.world", InboundFetch, "H", r4At(0))
	k := mustGo(t, g, "lemmy.world", InboundFetch, "K", r4At(1))
	for s := 0; s <= 60; s++ {
		r4Refused(t, g, "lemmy.world", Background, "B", r4At(float64(s)))
	}
	return g, k
}

// Trace 1: InboundFetch P holds a reservation for 61.5 and asks at 61. It
// keeps its place ahead of starved Background B, gets token 62 behind
// Delivery D, and is Go there; B asking at 62 is refused.
func TestR6_ReservedFetchKeepsPlaceAheadOfBackground(t *testing.T) {
	const host = "lemmy.world"
	g, k := r6StarveWithTwoFetchOpen(t)
	mustDone(t, mustGo(t, g, host, Delivery, "X", r4At(60)), Success)
	r4Refused(t, g, host, Delivery, "D", r4At(60))
	r4Refused(t, g, host, InboundFetch, "P", r4At(60.5))
	mustDone(t, k, Success)

	_, d := g.Acquire(host, InboundFetch, "P", r4At(61))
	if d.Go {
		t.Fatalf("P at 61: Go, want refused behind D")
	}
	if want := r4At(62); !d.RetryAt.Equal(want) {
		t.Fatalf("P at 61: RetryAt %v, want %v (token 62 behind D)", r4Rel(d.RetryAt), r4Rel(want))
	}
	pRetry := d.RetryAt
	mustDone(t, mustGo(t, g, host, Delivery, "D", r4At(61)), Success)

	if _, d := g.Acquire(host, Background, "B", r4At(62)); d.Go {
		t.Errorf("B at 62: Go, took the token P holds a reservation for")
	}
	if _, d := g.Acquire(host, InboundFetch, "P", pRetry); !d.Go {
		t.Errorf("P at %v: refused to %v (%s), want Go at its reserved token", r4Rel(pRetry), r4Rel(d.RetryAt), d.Reason)
	}
}

// Trace 2: InboundFetch P holds a reservation for 62.5. A Delivery newcomer
// at 62 takes token 62 on the line-order schedule and B must not take P's
// next token: B asking at 62.5 is refused, P asking at 62.5 is refused to 63
// (the next token after D's), and P is Go at 63.
func TestR6_ReservedFetchKeepsNextTokenAfterDeliveryNewcomer(t *testing.T) {
	const host = "lemmy.world"
	g, k := r6StarveWithTwoFetchOpen(t)
	d := r4Refused(t, g, host, InboundFetch, "P", r4At(61.5))
	if want := r4At(62.5); !d.RetryAt.Equal(want) {
		t.Fatalf("P at 61.5: RetryAt %v, want %v", r4Rel(d.RetryAt), r4Rel(want))
	}
	mustDone(t, k, Success)
	if turn, d := g.Acquire(host, Delivery, "D", r4At(62)); d.Go {
		mustDone(t, turn, Success)
	}

	if _, d := g.Acquire(host, Background, "B", r4At(62.5)); d.Go {
		t.Errorf("B at 62.5: Go, took the token P holds a reservation for")
	}
	_, d = g.Acquire(host, InboundFetch, "P", r4At(62.5))
	if d.Go {
		t.Fatalf("P at 62.5: Go, want refused behind D's token 62")
	}
	if want := r4At(63); !d.RetryAt.Equal(want) || d.Reason != ReasonPaced {
		t.Fatalf("P at 62.5: refused to %v (%s), want %v (%s), the next token after D's", r4Rel(d.RetryAt), d.Reason, r4Rel(want), ReasonPaced)
	}
	turn, d := g.Acquire(host, InboundFetch, "P", d.RetryAt)
	if !d.Go {
		t.Fatalf("P at 63: refused to %v (%s), want Go at its next token", r4Rel(d.RetryAt), d.Reason)
	}
	mustDone(t, turn, Success)
}

// Trace 3: only H open. At 60 B, Delivery Dl and InboundFetch P are refused
// (61, 61, 62). B asks first at 61 and is refused, Dl goes at 61, P goes at
// 62, and B asking at 62 is refused.
func TestR6_ReservationsServedAheadOfBackground(t *testing.T) {
	const host = "lemmy.world"
	g := mustNew(t, Options{HoldNow: newFakeHoldClock(base).Now})
	g.SetOverrides(map[string]float64{host: 1})
	_ = mustGo(t, g, host, InboundFetch, "H", r4At(0))
	r4Refused(t, g, host, Background, "B", r4At(0))
	for s := 1; s <= 59; s++ {
		mustDone(t, mustGo(t, g, host, InboundFetch, "F"+strconv.Itoa(s), r4At(float64(s))), Success)
		r4Refused(t, g, host, Background, "B", r4At(float64(s)))
	}
	mustDone(t, mustGo(t, g, host, InboundFetch, "F60", r4At(60)), Success)
	r4Refused(t, g, host, Background, "B", r4At(60))
	r4Refused(t, g, host, Delivery, "Dl", r4At(60))
	r4Refused(t, g, host, InboundFetch, "P", r4At(60))
	if _, d := g.Acquire(host, Background, "B", r4At(61)); d.Go {
		t.Fatalf("B at 61: Go, took the token Dl holds a reservation for")
	}
	mustDone(t, mustGo(t, g, host, Delivery, "Dl", r4At(61)), Success)
	mustDone(t, mustGo(t, g, host, InboundFetch, "P", r4At(62)), Success)
	r4Refused(t, g, host, Background, "B", r4At(62))
}

// Trace 4: a promise held by a cap-full claimant withholds no token from
// others. DeliveryConcurrency 1, no turn open but X. Every second 0 to 59 an
// InboundFetch newcomer goes first and B is refused for the token. At 60
// Delivery X goes (token 60) and stays open; Delivery D is refused cap-full
// to 61; B is refused to 61. At 61 InboundFetch newcomer N asks first: D has
// no free Delivery slot, so token 61 goes in line order to N, which is Go;
// B is Go at 62.
func TestR6_CapFullPromiseWithholdsNoToken(t *testing.T) {
	const host = "lemmy.world"
	g := mustNew(t, Options{HoldNow: newFakeHoldClock(base).Now, DeliveryConcurrency: 1})
	g.SetOverrides(map[string]float64{host: 1})
	for s := 0; s <= 59; s++ {
		mustDone(t, mustGo(t, g, host, InboundFetch, "F"+strconv.Itoa(s), r4At(float64(s))), Success)
		r4Refused(t, g, host, Background, "B", r4At(float64(s)))
	}
	x := mustGo(t, g, host, Delivery, "X", r4At(60))
	if d := r4Refused(t, g, host, Delivery, "D", r4At(60)); !d.RetryAt.Equal(r4At(61)) {
		t.Fatalf("setup: D RetryAt t=%v, want t=61s", r4Rel(d.RetryAt))
	}
	if d := r4Refused(t, g, host, Background, "B", r4At(60)); !d.RetryAt.Equal(r4At(61)) {
		t.Fatalf("setup: B RetryAt t=%v, want t=61s", r4Rel(d.RetryAt))
	}

	turn, d := g.Acquire(host, InboundFetch, "N", r4At(61))
	if !d.Go {
		t.Fatalf("N at 61: refused to t=%v (%s), want Go: cap-full D cannot use token 61", r4Rel(d.RetryAt), d.Reason)
	}
	mustDone(t, turn, Success)
	turn, d = g.Acquire(host, Background, "B", r4At(62))
	if !d.Go {
		t.Fatalf("B at 62: refused to t=%v (%s), want Go", r4Rel(d.RetryAt), d.Reason)
	}
	mustDone(t, turn, Success)
	mustDone(t, x, Success)
}
