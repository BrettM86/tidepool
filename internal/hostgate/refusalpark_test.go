package hostgate

import (
	"testing"
	"time"
)

// simCaller is one caller in a refusal simulation: it asks at next, closes
// every turn with Success at once and asks again at the same instant, and
// after a refusal asks again at its RetryAt.
type simCaller struct {
	key    string
	class  Class
	next   time.Time
	grants int
}

// runSim drives callers in time order (earlier callers first on a tie) on
// host from their next times until end (exclusive).
func runSim(t *testing.T, g *Gate, host string, end time.Time, callers []*simCaller) {
	t.Helper()
	for steps := 0; ; steps++ {
		if steps > 100000 {
			t.Fatalf("simulation did not advance")
		}
		var c *simCaller
		for _, cand := range callers {
			if c == nil || cand.next.Before(c.next) {
				c = cand
			}
		}
		if !c.next.Before(end) {
			return
		}
		now := c.next
		turn, d := g.Acquire(host, c.class, c.key, now)
		if d.Go {
			c.grants++
			mustDone(t, turn, Success)
			continue
		}
		if d.Reason != ReasonPaced {
			t.Fatalf("%s at %v: unexpected refusal %+v", c.key, now, d)
		}
		if !d.RetryAt.After(now) {
			t.Fatalf("%s at %v: RetryAt %v not after now", c.key, now, d.RetryAt)
		}
		c.next = d.RetryAt
	}
}

// I2(a): on a host overridden to 1/s, a Delivery caller asking at each of its
// slots and a Background caller asking at each RetryAt it gets: Delivery keeps
// the full rate and no slot goes unused while someone asks.
func TestGate_RefusalPark_PriorityBlockedBackgroundDoesNotHalveDelivery(t *testing.T) {
	g := mustNew(t, Options{HoldNow: newFakeHoldClock(base).Now})
	const host = "lemmy.world"
	g.SetOverrides(map[string]float64{host: 1})

	delivery := &simCaller{key: "delivery", class: Delivery, next: base}
	background := &simCaller{key: "background", class: Background, next: base}
	runSim(t, g, host, base.Add(60*time.Second), []*simCaller{delivery, background})

	total := delivery.grants + background.grants
	if delivery.grants < 58 {
		t.Errorf("Delivery grants over 60s at 1/s: got %d, want at least 58 (Background got %d)", delivery.grants, background.grants)
	}
	if total < 58 || total > 61 {
		t.Errorf("total grants over 60s at 1/s: got %d (Delivery %d, Background %d), want about 60", total, delivery.grants, background.grants)
	}
}

// I2(b): on a host overridden to 1/s with the Delivery cap full and parked
// deliveries retrying at their RetryAt, InboundFetch and Verification still
// go at the override rate: cap-full Delivery refusals spend no schedule token
// and do not block lower classes.
func TestGate_RefusalPark_CapFullDeliveryDoesNotStarveFetchOnOverride(t *testing.T) {
	for _, class := range []Class{InboundFetch, Verification} {
		t.Run(class.String(), func(t *testing.T) {
			g := mustNew(t, Options{HoldNow: newFakeHoldClock(base).Now})
			const host = "lemmy.world"
			g.SetOverrides(map[string]float64{host: 1})

			// Two slow inbox POSTs fill the Delivery cap and stay open.
			mustGo(t, g, host, Delivery, "d1", base)
			_, d := g.Acquire(host, Delivery, "d2", base)
			assertRetryAt(t, d, base.Add(time.Second), ReasonPaced)
			mustGo(t, g, host, Delivery, "d2", base.Add(time.Second))

			start := base.Add(time.Second)
			var callers []*simCaller
			for _, key := range []string{"p1", "p2", "p3", "p4", "p5"} {
				callers = append(callers, &simCaller{key: key, class: Delivery, next: start})
			}
			fetcher := &simCaller{key: "fetcher", class: class, next: start}
			callers = append(callers, fetcher)
			end := base.Add(30 * time.Second)
			runSim(t, g, host, end, callers)

			for _, c := range callers[:5] {
				if c.grants != 0 {
					t.Fatalf("parked delivery %s got %d grants with the cap full", c.key, c.grants)
				}
			}
			// Slots base+2s .. base+29s are free for the fetcher: 28.
			if fetcher.grants < 25 {
				t.Errorf("%v grants over 28s at 1/s with the Delivery cap full: got %d, want at least 25", class, fetcher.grants)
			}
		})
	}
}

// I2(c): on the default fetch bucket, Background refusals for a full
// Background cap spend no burst token: InboundFetch still gets the rest of
// the burst at once.
func TestGate_RefusalPark_CapFullBackgroundKeepsFetchBurst(t *testing.T) {
	g := mustNew(t, Options{HoldNow: newFakeHoldClock(base).Now})
	const host = "lemmy.world"

	mustGo(t, g, host, Background, "bg-open", base) // one burst token
	for i := range 20 {
		key := "bg-" + string(rune('a'+i))
		_, d := g.Acquire(host, Background, key, base)
		if d.Go {
			t.Fatalf("Background %s: want refusal with the Background cap full, got Go", key)
		}
	}

	grants := 0
	for i := range 20 {
		turn, d := g.Acquire(host, InboundFetch, "in-"+string(rune('a'+i)), base)
		if !d.Go {
			break
		}
		grants++
		mustDone(t, turn, Success)
	}
	// Burst 10, one spent by the open Background turn.
	if grants != 9 {
		t.Errorf("InboundFetch grants at once after cap-full Background refusals: got %d, want 9 (burst 10 less the open Background turn)", grants)
	}
}

// I3 / DoD 13 on a burst schedule: two InboundFetch turns fill the fetch cap
// on a default host; A, B and C refused at the same now get slots one fetch
// interval apart.
func TestGate_RefusalPark_FetchCapFullRefusalsStaggered(t *testing.T) {
	g := mustNew(t, Options{HoldNow: newFakeHoldClock(base).Now})
	const host = "lemmy.world"
	const interval = 200 * time.Millisecond // default FetchRate 5/s

	mustGo(t, g, host, InboundFetch, "f1", base)
	mustGo(t, g, host, InboundFetch, "f2", base)
	var at []time.Time
	for _, key := range []string{"A", "B", "C"} {
		_, d := g.Acquire(host, InboundFetch, key, base)
		if d.Go || d.Reason != ReasonPaced {
			t.Fatalf("caller %s: want a paced refusal with the fetch cap full, got %+v", key, d)
		}
		at = append(at, d.RetryAt)
	}
	if !at[0].After(base) {
		t.Errorf("A's slot %v: want after %v", at[0], base)
	}
	if at[1].Sub(at[0]) != interval || at[2].Sub(at[1]) != interval {
		t.Errorf("RetryAt for A, B, C: got %v, %v, %v; want one fetch interval (%v) apart", at[0], at[1], at[2], interval)
	}
}

// I3 / DoD 14 on a burst schedule: A holds a cap-full reservation; a turn
// closes; newcomer D asks first at A's slot and is refused; A is Go.
func TestGate_RefusalPark_FetchReservationOwnerBeatsNewcomer(t *testing.T) {
	g := mustNew(t, Options{HoldNow: newFakeHoldClock(base).Now})
	const host = "lemmy.world"

	f1 := mustGo(t, g, host, InboundFetch, "f1", base)
	mustGo(t, g, host, InboundFetch, "f2", base)
	_, d := g.Acquire(host, InboundFetch, "A", base)
	if d.Go || d.Reason != ReasonPaced {
		t.Fatalf("A: want a paced refusal with the fetch cap full, got %+v", d)
	}
	s := d.RetryAt
	mustDone(t, f1, Success)

	if _, dd := g.Acquire(host, InboundFetch, "D", s); dd.Go {
		t.Fatalf("newcomer D at A's slot %v: want refusal, got Go (A's reserved slot was taken)", s)
	}
	mustGo(t, g, host, InboundFetch, "A", s)
}
