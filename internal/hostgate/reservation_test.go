package hostgate

import (
	"context"
	"fmt"
	"testing"
	"time"
)

// DoD 13
func TestGate_Reservation_RefusalsStaggeredOneIntervalApart(t *testing.T) {
	cases := []struct {
		name     string
		override float64 // 0 = none
		want     []time.Time
	}{
		{
			name: "default delivery pace",
			want: []time.Time{
				base.Add(100 * time.Millisecond),
				base.Add(200 * time.Millisecond),
				base.Add(300 * time.Millisecond),
			},
		},
		{
			name:     "override one a second",
			override: 1,
			want: []time.Time{
				base.Add(1 * time.Second),
				base.Add(2 * time.Second),
				base.Add(3 * time.Second),
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			g := mustNew(t, Options{HoldNow: newFakeHoldClock(base).Now})
			const host = "lemmy.world"
			if tc.override > 0 {
				g.SetOverrides(map[string]float64{host: tc.override})
			}
			mustGo(t, g, host, Delivery, "first", base)
			for i, key := range []string{"A", "B", "C"} {
				_, d := g.Acquire(host, Delivery, key, base)
				if d.Go {
					t.Fatalf("caller %s: want refusal, got Go", key)
				}
				assertRetryAt(t, d, tc.want[i], ReasonPaced)
			}
		})
	}
}

// DoD 14
func TestGate_Reservation_OwnerServedBeforeNewcomer(t *testing.T) {
	g := mustNew(t, Options{HoldNow: newFakeHoldClock(base).Now})
	const host = "lemmy.world"
	mustGo(t, g, host, Delivery, "first", base)
	_, d := g.Acquire(host, Delivery, "A", base)
	assertRetryAt(t, d, base.Add(100*time.Millisecond), ReasonPaced)

	s := base.Add(100 * time.Millisecond)
	_, d = g.Acquire(host, Delivery, "D", s)
	assertRetryAt(t, d, base.Add(200*time.Millisecond), ReasonPaced)
	mustGo(t, g, host, Delivery, "A", s)
}

// DoD 15
func TestGate_Reservation_HigherClassReservationRefusesLowerClass(t *testing.T) {
	g := mustNew(t, Options{HoldNow: newFakeHoldClock(base).Now})
	const host = "lemmy.world"
	g.SetOverrides(map[string]float64{host: 1})

	mustGo(t, g, host, Delivery, "first", base)
	_, d := g.Acquire(host, Delivery, "delivery", base)
	assertRetryAt(t, d, base.Add(1*time.Second), ReasonPaced)
	s := base.Add(1 * time.Second)

	// Within one interval before s.
	_, d = g.Acquire(host, Background, "bg-before", base.Add(500*time.Millisecond))
	assertRetryAt(t, d, base.Add(2*time.Second), ReasonPaced)
	// At s, ahead of the Delivery caller.
	_, d = g.Acquire(host, Background, "bg-at", s)
	assertRetryAt(t, d, base.Add(3*time.Second), ReasonPaced)

	mustGo(t, g, host, Delivery, "delivery", s)

	// The steps above all ask while the schedule has no token free, so pacing
	// alone refuses them. The cases below ask while a token IS free: only the
	// priority rule can refuse the lower class.
	t.Run("token free, override, live Delivery reservation still due", func(t *testing.T) {
		g := mustNew(t, Options{HoldNow: newFakeHoldClock(base).Now})
		g.SetOverrides(map[string]float64{host: 1})
		mustGo(t, g, host, Delivery, "first", base)
		_, d := g.Acquire(host, Delivery, "delivery", base)
		assertRetryAt(t, d, base.Add(1*time.Second), ReasonPaced)

		// At base+2s the schedule's next token is free, and the Delivery
		// reservation for base+1s is live until base+3s (lapse max(1s, 2s)).
		_, d = g.Acquire(host, Background, "bg", base.Add(2*time.Second))
		assertPaced(t, d)
		mustGo(t, g, host, Delivery, "delivery", base.Add(2*time.Second))
	})

	t.Run("token free, fetch bucket, higher-class reservation due exactly one interval ahead", func(t *testing.T) {
		g := mustNew(t, Options{HoldNow: newFakeHoldClock(base).Now})
		open1 := mustGo(t, g, host, InboundFetch, "open1", base)
		mustGo(t, g, host, InboundFetch, "open2", base)
		// Fetch cap full: InboundFetch is refused while 8 of the 10 burst
		// tokens are still free, and holds a reservation one interval ahead.
		_, d := g.Acquire(host, InboundFetch, "inbound", base)
		assertRetryAt(t, d, base.Add(200*time.Millisecond), ReasonPaced)

		mustDone(t, open1, Success)
		// A fetch slot and a token are free at base; the InboundFetch
		// reservation is due at base+200ms, exactly one interval ahead.
		_, d = g.Acquire(host, Background, "bg", base)
		assertPaced(t, d)
		mustGo(t, g, host, InboundFetch, "inbound", base.Add(200*time.Millisecond))
	})
}

// DoD 16
func TestGate_Reservation_LapsesAfterIntervalOrTwoSeconds(t *testing.T) {
	cases := []struct {
		name      string
		override  float64 // 0 = none
		interval  time.Duration
		contended int       // other callers parked after the owner, keeping the schedule occupied
		returnAt  time.Time // when the owner comes back
		wantGo    bool
		wantRetry time.Time // when !wantGo: the slot a new caller gets
	}{
		{
			name:      "default pace at s+2s served as reserved",
			interval:  100 * time.Millisecond,
			contended: 25, // parked through base+2.6s
			returnAt:  base.Add(2100 * time.Millisecond),
			wantGo:    true,
		},
		{
			name:      "default pace at s+2s+1ms treated as new",
			interval:  100 * time.Millisecond,
			contended: 25,
			returnAt:  base.Add(2101 * time.Millisecond),
			wantRetry: base.Add(2700 * time.Millisecond),
		},
		{
			name:      "override 0.25 at s+4s served as reserved",
			override:  0.25,
			interval:  4 * time.Second,
			contended: 3, // parked through base+16s
			returnAt:  base.Add(8 * time.Second),
			wantGo:    true,
		},
		{
			name:      "override 0.25 at s+4s+1ms treated as new",
			override:  0.25,
			interval:  4 * time.Second,
			contended: 3,
			returnAt:  base.Add(8001 * time.Millisecond),
			wantRetry: base.Add(20 * time.Second),
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			g := mustNew(t, Options{HoldNow: newFakeHoldClock(base).Now})
			const host = "lemmy.world"
			if tc.override > 0 {
				g.SetOverrides(map[string]float64{host: tc.override})
			}
			mustGo(t, g, host, Delivery, "first", base)
			_, d := g.Acquire(host, Delivery, "owner", base)
			assertRetryAt(t, d, base.Add(tc.interval), ReasonPaced)
			for i := 1; i <= tc.contended; i++ {
				_, d := g.Acquire(host, Delivery, fmt.Sprintf("other-%d", i), base)
				assertRetryAt(t, d, base.Add(time.Duration(i+1)*tc.interval), ReasonPaced)
			}

			turn, d := g.Acquire(host, Delivery, "owner", tc.returnAt)
			if tc.wantGo {
				if !d.Go || turn == nil {
					t.Fatalf("owner at %v: want Go (served as reserved), got %+v", tc.returnAt, d)
				}
				return
			}
			assertRetryAt(t, d, tc.wantRetry, ReasonPaced)
		})
	}
}

// DoD 17
func TestGate_Reservation_NoneSurviveRestart(t *testing.T) {
	opts := Options{HoldNow: newFakeHoldClock(base).Now, Store: NewMemoryStore()}
	const host = "lemmy.world"

	old := mustNew(t, opts)
	mustGo(t, old, host, Delivery, "first", base)
	_, d := old.Acquire(host, Delivery, "A", base)
	assertRetryAt(t, d, base.Add(100*time.Millisecond), ReasonPaced)
	_, d = old.Acquire(host, Delivery, "B", base)
	assertRetryAt(t, d, base.Add(200*time.Millisecond), ReasonPaced)

	rebuilt, err := New(context.Background(), opts)
	if err != nil {
		t.Fatalf("New (rebuild): %v", err)
	}

	// Reverse of the old reservation order, at A's old slot.
	at := base.Add(100 * time.Millisecond)
	mustGo(t, rebuilt, host, Delivery, "B", at)
	_, d = rebuilt.Acquire(host, Delivery, "A", at)
	assertRetryAt(t, d, base.Add(200*time.Millisecond), ReasonPaced)
}

// DoD 16 (task 04 DoD 19: ported from outbound
// TestHostPacer_ReservedTokenOutlastsAnIdlePoll): on a host overridden to 5 a
// second (an interval shorter than a worker's one-second idle poll) a
// reservation still lasts two seconds past its slot.
func TestGate_Reservation_FastOverrideLastsTwoSeconds(t *testing.T) {
	cases := []struct {
		name      string
		returnAt  time.Time
		wantGo    bool
		wantRetry time.Time
	}{
		{name: "at s+2s served as reserved", returnAt: base.Add(2200 * time.Millisecond), wantGo: true},
		{name: "at s+2s+1ms treated as new", returnAt: base.Add(2201 * time.Millisecond), wantRetry: base.Add(3000 * time.Millisecond)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			g := mustNew(t, Options{HoldNow: newFakeHoldClock(base).Now})
			const host = "lemmy.world"
			g.SetOverrides(map[string]float64{host: 5})
			mustGo(t, g, host, Delivery, "first", base)
			_, d := g.Acquire(host, Delivery, "owner", base)
			assertRetryAt(t, d, base.Add(200*time.Millisecond), ReasonPaced)
			for i := 1; i <= 13; i++ { // parked through base+2.8s
				_, d := g.Acquire(host, Delivery, fmt.Sprintf("other-%d", i), base)
				assertRetryAt(t, d, base.Add(time.Duration(i+1)*200*time.Millisecond), ReasonPaced)
			}

			turn, d := g.Acquire(host, Delivery, "owner", tc.returnAt)
			if tc.wantGo {
				if !d.Go || turn == nil {
					t.Fatalf("owner at %v: want Go (served as reserved), got %+v", tc.returnAt, d)
				}
				return
			}
			assertRetryAt(t, d, tc.wantRetry, ReasonPaced)
		})
	}
}

// DoD 14 (task 04 DoD 19: ported from ap TestHostLimits_ReservedTokenIsSpentOnce):
// a reserved slot is served once: its holder, back after its turn, is a
// newcomer behind the callers already parked.
func TestGate_Reservation_ServedOnce(t *testing.T) {
	g := mustNew(t, Options{HoldNow: newFakeHoldClock(base).Now})
	const host = "lemmy.world"
	mustGo(t, g, host, Delivery, "first", base)
	_, d := g.Acquire(host, Delivery, "A", base)
	assertRetryAt(t, d, base.Add(100*time.Millisecond), ReasonPaced)
	s := base.Add(100 * time.Millisecond)
	_, d = g.Acquire(host, Delivery, "D", s)
	assertRetryAt(t, d, base.Add(200*time.Millisecond), ReasonPaced)

	mustDone(t, mustGo(t, g, host, Delivery, "A", s), Success)
	_, d = g.Acquire(host, Delivery, "A", s)
	assertRetryAt(t, d, base.Add(300*time.Millisecond), ReasonPaced)
}
