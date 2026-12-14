package hostgate

// Tests that kill named mutants the rest of the suite let survive (round-4
// review, I-4). Each test's comment names the rule it pins.

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

// WaitInPlace only when the slot is at most one base interval away.
func TestMutation_WaitInPlaceOnlyWithinBaseInterval(t *testing.T) {
	g := mustNew(t, Options{HoldNow: newFakeHoldClock(base).Now, DeliveryConcurrency: 8})
	const host = "lemmy.world"
	mustGo(t, g, host, Delivery, "first", base)
	_, d := g.Acquire(host, Delivery, "A", base) // waiter until +100ms
	if !d.WaitInPlace {
		t.Fatalf("A: want wait in place")
	}
	g.Acquire(host, Delivery, "B", base.Add(50*time.Millisecond))
	g.Acquire(host, Delivery, "C", base.Add(50*time.Millisecond))
	// waiter expired; A, B, C still hold places; D's slot is 300ms away.
	now := base.Add(101 * time.Millisecond)
	_, d = g.Acquire(host, Delivery, "D", now)
	if d.Go || d.RetryAt.Sub(now) <= 100*time.Millisecond {
		t.Fatalf("setup: %+v", d)
	}
	if d.WaitInPlace {
		t.Fatalf("D with slot %v away: want park, got WaitInPlace", d.RetryAt.Sub(now))
	}
}

// a Delivery Success does not reset the fetch 429 streak.
func TestMutation_DeliverySuccessKeepsFetchStreak(t *testing.T) {
	clock := newFakeHoldClock(base)
	g := mustNew(t, Options{HoldNow: clock.Now})
	const host = "lemmy.world"
	mustDone(t, mustGo(t, g, host, Background, "f", base), RateLimited(0)) // streak 1, hold to +1m
	at := base.Add(2 * time.Minute)
	clock.Set(at)
	mustDone(t, mustGo(t, g, host, Delivery, "d", at), Success)
	next := at.Add(time.Second)
	clock.Set(next)
	mustDone(t, mustGo(t, g, host, Background, "f2", next), RateLimited(0))
	_, d := g.Acquire(host, Background, "c", next)
	assertRetryAt(t, d, next.Add(2*time.Minute), ReasonRateLimited)
}

// a Wait that gives up (deadline) leaves no claim behind.
func TestMutation_WaitPastDeadlineFreesPlace(t *testing.T) {
	g := mustNew(t, Options{HoldNow: newFakeHoldClock(base).Now})
	const host = "lemmy.world"
	g.SetOverrides(map[string]float64{host: 1})
	now := time.Now().Add(time.Hour)
	g.setWaitClock(func() time.Time { return now }, func(ctx context.Context, until time.Time) error { return nil })
	mustGo(t, g, host, Delivery, "first", now)
	ctx, cancel := context.WithDeadline(context.Background(), now.Add(500*time.Millisecond))
	defer cancel()
	if _, err := g.Wait(ctx, host, Delivery); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Wait: %v", err)
	}
	mustGo(t, g, host, Delivery, "newcomer", now.Add(time.Second))
}

// A Wait whose sleep is cancelled leaves no claim behind.
func TestMutation_CancelledWaitFreesPlace(t *testing.T) {
	g := mustNew(t, Options{HoldNow: newFakeHoldClock(base).Now})
	const host = "lemmy.world"
	g.SetOverrides(map[string]float64{host: 1})
	errStop := errors.New("stop")
	g.setWaitClock(func() time.Time { return base }, func(ctx context.Context, until time.Time) error { return errStop })
	mustGo(t, g, host, Delivery, "first", base)
	if _, err := g.Wait(context.Background(), host, Delivery); !errors.Is(err, errStop) {
		t.Fatalf("Wait: %v", err)
	}
	mustGo(t, g, host, Delivery, "newcomer", base.Add(time.Second))
}

// a caller key reused with another class gets no pass on the new class's cap.
func TestMutation_KeyReusedAcrossClassesGetsNoCapPass(t *testing.T) {
	g := mustNew(t, Options{HoldNow: newFakeHoldClock(base).Now})
	const host = "lemmy.world"
	for i := 0; i < 10; i++ {
		mustDone(t, mustGo(t, g, host, InboundFetch, string(rune('a'+i)), base), Success)
	}
	_, d := g.Acquire(host, Background, "k", base) // paced claim on fetch bucket
	if d.Go {
		t.Fatal("setup")
	}
	mustGo(t, g, host, Delivery, "d1", base)
	mustGo(t, g, host, Delivery, "d2", base.Add(100*time.Millisecond))
	if _, d := g.Acquire(host, Delivery, "k", base.Add(200*time.Millisecond)); d.Go {
		t.Fatalf("third Delivery with cap 2 full: got Go")
	}
}

// a second Done returns an error and does not free a second slot.
func TestMutation_DoubleDoneFreesOneSlot(t *testing.T) {
	g := mustNew(t, Options{HoldNow: newFakeHoldClock(base).Now})
	const host = "lemmy.world"
	a := mustGo(t, g, host, Delivery, "a", base)
	mustGo(t, g, host, Delivery, "b", base.Add(100*time.Millisecond))
	mustDone(t, a, Success)
	if err := a.Done(context.Background(), Success); err == nil {
		t.Fatalf("second Done: want error")
	}
	mustGo(t, g, host, Delivery, "c", base.Add(200*time.Millisecond))
	if _, d := g.Acquire(host, Delivery, "d", base.Add(300*time.Millisecond)); d.Go {
		t.Fatalf("cap bypassed after double Done")
	}
}

// starveBackground keeps Background refused (cap full) from base to past a
// minute, then frees the cap. Returns bg's next RetryAt.
func starveBackground(t *testing.T, g *Gate, host string) time.Time {
	t.Helper()
	long := mustGo(t, g, host, Background, "bg-long", base)
	now := base
	for now.Before(base.Add(61 * time.Second)) {
		_, d := g.Acquire(host, Background, "bg", now)
		if d.Go {
			t.Fatalf("bg Go at %v", now)
		}
		now = d.RetryAt
	}
	mustDone(t, long, Success)
	return now
}

func ms(n int) time.Time { return base.Add(time.Duration(n) * time.Millisecond) }

// a lower class never takes a token a due higher-class claimant was
// promised.
func TestMutation_DueHigherClaimKeepsTokenFromBackground(t *testing.T) {
	g := mustNew(t, Options{HoldNow: newFakeHoldClock(base).Now})
	const host = "lemmy.world"
	g.SetOverrides(map[string]float64{host: 1})
	long := mustGo(t, g, host, Background, "bg-long", base)
	now := ms(500)
	for now.Before(ms(60000)) {
		_, d := g.Acquire(host, Background, "bg", now)
		if d.Go {
			t.Fatalf("bg Go at %v", now)
		}
		now = d.RetryAt
	}
	// bg's claim is due at now (60.5s)
	if !now.Equal(ms(60500)) {
		t.Fatalf("setup: bg due %v", now.Sub(base))
	}
	x := mustGo(t, g, host, Delivery, "x", ms(59500))
	_, d := g.Acquire(host, Delivery, "A", ms(59500))
	assertRetryAt(t, d, ms(60500), ReasonPaced)
	mustDone(t, long, Success)
	mustDone(t, x, Success)

	at := ms(60600)
	turn, bd := g.Acquire(host, Background, "bg", at)
	if bd.Go {
		mustDone(t, turn, Success)
		t.Fatalf("bg took the token promised to Delivery A at 60.5s")
	}
	mustGo(t, g, host, Delivery, "A", at)
}

// a Background claimant not yet due withholds nothing.
func TestMutation_NotDueBackgroundWithholdsNothing(t *testing.T) {
	g := mustNew(t, Options{HoldNow: newFakeHoldClock(base).Now})
	const host = "lemmy.world"
	g.SetOverrides(map[string]float64{host: 1})
	long := mustGo(t, g, host, Background, "bg-long", base)
	// park many cap-full Background callers so the cursor runs ahead, then bg
	now := base
	for now.Before(ms(61000)) {
		_, d := g.Acquire(host, Background, "bg", now)
		if d.Go {
			t.Fatalf("bg Go at %v", now)
		}
		now = d.RetryAt
	}
	// push bg's next RetryAt far out with other cap-full parks ahead of it
	for i := 0; i < 5; i++ {
		g.Acquire(host, Background, "other"+string(rune('a'+i)), now)
	}
	_, d := g.Acquire(host, Background, "bg", now)
	if d.Go || !d.RetryAt.After(now.Add(3*time.Second)) {
		t.Fatalf("setup: bg %+v at %v", d, now.Sub(base))
	}
	mustDone(t, long, Success)
	turn, dd := g.Acquire(host, Delivery, "newcomer", now.Add(200*time.Millisecond))
	if !dd.Go {
		t.Fatalf("Delivery newcomer with a free token while bg is not due until %v: want Go, got %+v", d.RetryAt.Sub(base), dd)
	}
	mustDone(t, turn, Success)
}

// a claim that lapsed is dropped, so the host can be swept.
func TestMutation_LapsedClaimDropped(t *testing.T) {
	g := mustNew(t, Options{HoldNow: newFakeHoldClock(base).Now})
	const host = "lemmy.world"
	g.SetOverrides(map[string]float64{host: 1})
	now := starveBackground(t, g, host)
	g.mu.Lock()
	claimed := g.pacing[host].claims["bg"] != nil
	g.mu.Unlock()
	if !claimed {
		t.Fatalf("setup: bg holds no claim at %v", now.Sub(base))
	}
	// bg never comes back.
	later := now.Add(5 * time.Minute)
	mustDone(t, mustGo(t, g, "other.example", Delivery, "o", later), Success)
	mustDone(t, mustGo(t, g, "other.example", Delivery, "o2", later.Add(2*time.Minute)), Success)
	if g.tracked(host) {
		t.Fatalf("host with only a lapsed claim still tracked")
	}
}

// a delivery hold that has passed is swept.
func TestMutation_PassedHoldSwept(t *testing.T) {
	clock := newFakeHoldClock(base)
	g := mustNew(t, Options{HoldNow: clock.Now})
	mustDone(t, mustGo(t, g, "a-host", Delivery, "d", base), RateLimited(30*time.Second))
	clock.Set(base.Add(2 * time.Minute))
	mustDone(t, mustGo(t, g, "b-host", Delivery, "b", base.Add(2*time.Minute)), Success)
	if g.tracked("a-host") {
		t.Fatalf("a-host tracked after its hold passed")
	}
}

// Done refreshes its saves from the newest state under storeMu: a shorter
// hold's Done that reaches the store after a longer hold was applied writes
// the longer hold, never its own stale one.
func TestMutation_DoneSavesNewestHold(t *testing.T) {
	clock := newFakeHoldClock(base)
	store := newRecordingStore()
	g := mustNew(t, Options{HoldNow: clock.Now, Store: store})
	const host = "lemmy.world"
	short := mustGo(t, g, host, InboundFetch, "short", base, MayCreateRow())
	long := mustGo(t, g, host, InboundFetch, "long", base, MayCreateRow())
	applied := func(until time.Time) {
		t.Helper()
		deadline := time.Now().Add(2 * time.Second)
		for {
			g.mu.Lock()
			hs := g.holds[host]
			ok := hs != nil && hs.fetchUntil.Equal(until)
			g.mu.Unlock()
			if ok {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("hold until %v never applied", until)
			}
			time.Sleep(time.Millisecond)
		}
	}

	// Both holds apply while storeMu is held, so both saves run after the
	// longer hold is in memory.
	g.storeMu.Lock()
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); _ = short.Done(context.Background(), RateLimited(10*time.Second)) }()
	applied(base.Add(10 * time.Second))
	go func() { defer wg.Done(); _ = long.Done(context.Background(), RateLimited(60*time.Second)) }()
	applied(base.Add(60 * time.Second))
	g.storeMu.Unlock()
	wg.Wait()

	saves := store.holdSaves()
	if len(saves) != 2 {
		t.Fatalf("hold saves: got %d, want 2", len(saves))
	}
	for i, s := range saves {
		if !s.Until.Equal(base.Add(60 * time.Second)) {
			t.Errorf("hold save %d writes %v, want the newest hold %v", i, s.Until.Sub(base), 60*time.Second)
		}
	}
}
