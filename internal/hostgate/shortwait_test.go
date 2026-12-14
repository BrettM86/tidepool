package hostgate

import (
	"testing"
	"time"
)

// DoD 18
func TestGate_ShortWait_OneWaiterWithinBaseInterval(t *testing.T) {
	g := mustNew(t, Options{HoldNow: newFakeHoldClock(base).Now})
	const host = "lemmy.world"
	mustGo(t, g, host, Delivery, "first", base)

	_, d := g.Acquire(host, Delivery, "waiter", base)
	assertRetryAt(t, d, base.Add(100*time.Millisecond), ReasonPaced)
	if !d.WaitInPlace {
		t.Fatalf("first refusal 100ms away with no waiter: want WaitInPlace, got %+v", d)
	}

	// A second caller during that wait is parked behind it.
	_, d = g.Acquire(host, Delivery, "second", base.Add(50*time.Millisecond))
	assertRetryAt(t, d, base.Add(200*time.Millisecond), ReasonPaced)
	if d.WaitInPlace {
		t.Fatalf("second caller while another waits in place: want park, got %+v", d)
	}
}

// DoD 18: a second caller whose slot is exactly one base interval away is
// parked only because another caller already waits in place.
func TestGate_ShortWait_SecondCallerAtBaseIntervalParksBehindWaiter(t *testing.T) {
	g := mustNew(t, Options{HoldNow: newFakeHoldClock(base).Now})
	const host = "lemmy.world"
	mustGo(t, g, host, Delivery, "first", base)

	_, d := g.Acquire(host, Delivery, "waiter", base)
	assertRetryAt(t, d, base.Add(100*time.Millisecond), ReasonPaced)
	if !d.WaitInPlace {
		t.Fatalf("first refusal 100ms away with no waiter: want WaitInPlace, got %+v", d)
	}

	// At base+100ms the waiter is still waiting (its wait ends at that
	// instant) and the second caller's slot, base+200ms, is exactly 100ms
	// away: only the waiter makes it park.
	_, d = g.Acquire(host, Delivery, "second", base.Add(100*time.Millisecond))
	assertRetryAt(t, d, base.Add(200*time.Millisecond), ReasonPaced)
	if d.WaitInPlace {
		t.Fatalf("second caller 100ms from its slot while another waits in place: want park, got %+v", d)
	}
}

// DoD 18
func TestGate_ShortWait_SlowOverrideAlwaysParks(t *testing.T) {
	g := mustNew(t, Options{HoldNow: newFakeHoldClock(base).Now})
	const host = "lemmy.world"
	g.SetOverrides(map[string]float64{host: 1})
	mustGo(t, g, host, Delivery, "first", base)

	cases := []struct {
		key  string
		now  time.Time
		want time.Time
	}{
		{key: "A", now: base, want: base.Add(1 * time.Second)},
		{key: "B", now: base.Add(950 * time.Millisecond), want: base.Add(2 * time.Second)},
	}
	for _, tc := range cases {
		_, d := g.Acquire(host, Delivery, tc.key, tc.now)
		assertRetryAt(t, d, tc.want, ReasonPaced)
		if d.WaitInPlace {
			t.Fatalf("caller %s on a host slower than the base interval: want park, got %+v", tc.key, d)
		}
	}
	// The slot is 50ms away, under the base interval, and no one waits in
	// place: on a host slower than the base interval it still parks.
	t.Run("slot under 100ms away", func(t *testing.T) {
		g := mustNew(t, Options{HoldNow: newFakeHoldClock(base).Now})
		g.SetOverrides(map[string]float64{host: 1})
		mustGo(t, g, host, Delivery, "first", base)
		_, d := g.Acquire(host, Delivery, "C", base.Add(950*time.Millisecond))
		assertRetryAt(t, d, base.Add(1*time.Second), ReasonPaced)
		if d.WaitInPlace {
			t.Fatalf("caller C 50ms before the slot on a 1/s override: want park, got %+v", d)
		}
	})
}
