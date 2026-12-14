package hostgate

import (
	"fmt"
	"testing"
	"time"
)

// parkFetchOwnerA opens InboundFetch turns at base and base+1s on a 1/s
// override (fetch cap full), parks A at base+1s for base+2s, then closes
// both turns.
func parkFetchOwnerA(t *testing.T, g *Gate, host string) time.Time {
	t.Helper()
	step := time.Second
	f0 := mustGo(t, g, host, InboundFetch, "f0", base)
	f1 := mustGo(t, g, host, InboundFetch, "f1", base.Add(step))
	_, d := g.Acquire(host, InboundFetch, "A", base.Add(step))
	slot := base.Add(2 * step)
	assertRetryAt(t, d, slot, ReasonPaced)
	mustDone(t, f0, Success)
	mustDone(t, f1, Success)
	return slot
}

// Round-3 I-1 a: a newcomer asking before a parked caller's slot must not take the parked caller's token; the parked owner is Go at its slot.
func TestParkedOwnerKeepsTokenFromNewcomerBeforeSlot(t *testing.T) {
	g := mustNew(t, Options{HoldNow: newFakeHoldClock(base).Now})
	const host = "lemmy.world"
	g.SetOverrides(map[string]float64{host: 1})
	slot := parkFetchOwnerA(t, g, host)

	early := base.Add(1500 * time.Millisecond)
	turn, d := g.Acquire(host, InboundFetch, "D", early)
	if d.Go {
		mustDone(t, turn, Success)
		t.Fatalf("newcomer D at %v before parked A's slot %v: want a paced refusal, got Go", early, slot)
	}
	if d.Reason != ReasonPaced {
		t.Fatalf("newcomer D at %v: want reason %q, got %+v", early, ReasonPaced, d)
	}

	turn, d = g.Acquire(host, InboundFetch, "A", slot)
	if !d.Go {
		t.Fatalf("parked A at its slot %v after newcomer D asked at %v: want Go, got %+v", slot, early, d)
	}
	mustDone(t, turn, Success)

	turn, d = g.Acquire(host, InboundFetch, "D", slot)
	if d.Go {
		mustDone(t, turn, Success)
		t.Fatalf("newcomer D at %v right after A took the slot's token: want a paced refusal, got Go", slot)
	}
	if d.Reason != ReasonPaced {
		t.Fatalf("newcomer D at %v: want reason %q, got %+v", slot, ReasonPaced, d)
	}
}

// Round-3 I-1 b: a parked caller owns the first token at or after its slot for its whole lapse window; a newcomer inside that window is refused and the owner is Go.
func TestParkedOwnerKeepsTokenFromLateNewcomerWithinLapse(t *testing.T) {
	g := mustNew(t, Options{HoldNow: newFakeHoldClock(base).Now})
	const host = "lemmy.world"
	g.SetOverrides(map[string]float64{host: 1})
	slot := parkFetchOwnerA(t, g, host)

	// A does not come at its slot; its lapse is max(1s, 2s) after the slot.
	late := slot.Add(time.Second)
	turn, d := g.Acquire(host, InboundFetch, "D", late)
	if d.Go {
		mustDone(t, turn, Success)
		t.Fatalf("newcomer D at %v while parked A (slot %v) is inside its lapse: want a refusal, got Go", late, slot)
	}

	turn, d = g.Acquire(host, InboundFetch, "A", late)
	if !d.Go {
		t.Fatalf("parked A at %v, inside its lapse after slot %v: want Go, got %+v", late, slot, d)
	}
	mustDone(t, turn, Success)
}

// Round-3 I-2: Delivery keeps its pace while the only Background callers wait on distant slots.
func TestDeliveryKeepsPaceAheadOfDistantBackground(t *testing.T) {
	g := mustNew(t, Options{HoldNow: newFakeHoldClock(base).Now})
	const host = "lemmy.world"
	g.SetOverrides(map[string]float64{host: 1})
	step := time.Second

	first := mustGo(t, g, host, Delivery, "delivery", base)
	mustDone(t, first, Success)
	_, d := g.Acquire(host, Delivery, "delivery", base)
	assertRetryAt(t, d, base.Add(step), ReasonPaced)

	for i := 0; i < 100; i++ {
		_, bd := g.Acquire(host, Background, fmt.Sprintf("background-%d", i), base)
		if bd.Go {
			t.Fatalf("background-%d at t=0: want a refusal, got Go", i)
		}
	}

	end := base.Add(120 * step)
	now := d.RetryAt
	grants := 0
	var slow []string
	for now.Before(end) {
		turn, d := g.Acquire(host, Delivery, "delivery", now)
		if d.Go {
			grants++
			mustDone(t, turn, Success)
			continue // ask again at the same instant
		}
		if !d.RetryAt.After(now) {
			t.Fatalf("Delivery at %v: RetryAt %v is not ahead", now, d.RetryAt)
		}
		if limit := now.Add(2 * step); d.RetryAt.After(limit) {
			slow = append(slow, fmt.Sprintf("asked at t=%v got RetryAt t=%v", now.Sub(base), d.RetryAt.Sub(base)))
		}
		now = d.RetryAt
	}
	if len(slow) > 0 {
		t.Errorf("Delivery RetryAt more than 2s after asking (%d times); first: %s", len(slow), slow[0])
	}
	if grants != 119 {
		t.Errorf("Delivery got %d grants between t=1s and t=120s, want 119 (every slot)", grants)
	}
}

// Round-3 I-3: a due parked Delivery owner with a free cap slot and a free token is Go at its slot, after a Background caller has been refused for over a minute.
func TestDueParkedDeliveryOwnerGoesAfterBackgroundRefusals(t *testing.T) {
	g := mustNew(t, Options{HoldNow: newFakeHoldClock(base).Now})
	const host = "lemmy.world"
	g.SetOverrides(map[string]float64{host: 1})
	step := time.Second
	at := func(s int) time.Time { return base.Add(time.Duration(s) * step) }

	// Background cap (1) is full from t=0.
	bgLong := mustGo(t, g, host, Background, "bg-long", at(0))

	// A second Background caller is refused at every RetryAt through t=65,
	// so it has been refused for over a minute.
	now := at(0)
	for !now.After(at(65)) {
		_, d := g.Acquire(host, Background, "bg", now)
		if d.Go {
			t.Fatalf("bg at %v: want a refusal while the Background cap is full, got Go", now.Sub(base))
		}
		now = d.RetryAt
	}
	if !now.Equal(at(66)) {
		t.Fatalf("setup: bg's next RetryAt is t=%v, want t=66s", now.Sub(base))
	}

	// Fill the Delivery cap at t=65 and t=66; A is parked at t=66 for t=67.
	dl0 := mustGo(t, g, host, Delivery, "dl-0", at(65))
	dl1 := mustGo(t, g, host, Delivery, "dl-1", at(66))
	_, d := g.Acquire(host, Delivery, "A", at(66))
	slot := at(67)
	assertRetryAt(t, d, slot, ReasonPaced)

	// bg comes back at t=66 (before A's slot) and is refused again.
	_, bd := g.Acquire(host, Background, "bg", at(66))
	if bd.Go {
		t.Fatalf("bg at t=66s: want a refusal while the Background cap is full, got Go")
	}
	if !bd.RetryAt.After(slot) {
		t.Fatalf("setup: bg's RetryAt t=%v falls at or before A's slot t=67s", bd.RetryAt.Sub(base))
	}

	// Free both Delivery cap slots and the Background slot before A's slot.
	mustDone(t, dl0, Success)
	mustDone(t, dl1, Success)
	mustDone(t, bgLong, Success)

	turn, d := g.Acquire(host, Delivery, "A", slot)
	if !d.Go {
		t.Fatalf("parked Delivery A at its slot t=67s with a free cap and token: want Go, got RetryAt t=%v reason %q", d.RetryAt.Sub(base), d.Reason)
	}
	mustDone(t, turn, Success)
}
