package hostgate

import (
	"context"
	"errors"
	"testing"
	"time"
)

// DoD 30
func TestGate_Store_LoadsFetchHoldAndStreak(t *testing.T) {
	const host = "lemmy.world"
	holdUntil := base.Add(10 * time.Minute)
	clock := newFakeHoldClock(base)
	store := NewMemoryStore(HostState{Host: host, FetchHoldUntil: holdUntil, FetchStreak: 3})
	g := mustNew(t, Options{HoldNow: clock.Now, Store: store})

	_, d := g.Acquire(host, Background, "first", base)
	assertRetryAt(t, d, holdUntil, ReasonRateLimited)

	// After H a 429 without Retry-After is the fourth in the streak: 8m.
	afterAt := base.Add(10*time.Minute + 1*time.Second)
	clock.Set(afterAt)
	turn := mustGo(t, g, host, Background, "after", afterAt)
	mustDone(t, turn, RateLimited(0))
	_, d = g.Acquire(host, InboundFetch, "check", afterAt)
	assertRetryAt(t, d, base.Add(18*time.Minute+1*time.Second), ReasonRateLimited)
}

// DoD 30
func TestGate_Store_LoadsDeliveryHold(t *testing.T) {
	const host = "lemmy.world"
	holdUntil := base.Add(10 * time.Minute)
	clock := newFakeHoldClock(base)
	store := NewMemoryStore(HostState{Host: host, DeliveryHoldUntil: holdUntil})
	g := mustNew(t, Options{HoldNow: clock.Now, Store: store})

	_, d := g.Acquire(host, Delivery, "first", base)
	assertRetryAt(t, d, holdUntil, ReasonRateLimited)

	afterAt := base.Add(10*time.Minute + 1*time.Second)
	clock.Set(afterAt)
	mustGo(t, g, host, Delivery, "after", afterAt)
}

// DoD 31
func TestGate_Store_HoldSavedOnceUnderBareHostname(t *testing.T) {
	cases := []struct {
		name      string
		class     Class
		direction Direction
	}{
		{name: "fetch", class: Background, direction: DirectionFetch},
		{name: "delivery", class: Delivery, direction: DirectionDelivery},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := newRecordingStore()
			g := mustNew(t, Options{HoldNow: newFakeHoldClock(base).Now, Store: store})

			turn := mustGo(t, g, "Lemmy.World:8536", tc.class, "hold", base)
			mustDone(t, turn, RateLimited(30*time.Second))

			saves := store.holdSaves()
			if len(saves) != 1 {
				t.Fatalf("want 1 SaveHold call, got %d: %+v", len(saves), saves)
			}
			got := saves[0]
			if got.Host != "lemmy.world" || got.Direction != tc.direction || !got.Until.Equal(base.Add(30*time.Second)) {
				t.Fatalf("want SaveHold(lemmy.world, %v, %v), got %+v", tc.direction, base.Add(30*time.Second), got)
			}
		})
	}
}

// DoD 31
func TestGate_Store_SuccessWithNothingToClearSavesNothing(t *testing.T) {
	store := newRecordingStore()
	g := mustNew(t, Options{HoldNow: newFakeHoldClock(base).Now, Store: store})

	turn := mustGo(t, g, "lemmy.world", Background, "ok", base)
	mustDone(t, turn, Success)

	if calls := store.allCalls(); len(calls) != 0 {
		t.Fatalf("want no store calls, got %+v", calls)
	}
}

// DoD 32
func TestGate_Store_SaveErrorReturnedHoldStillApplies(t *testing.T) {
	cases := []struct {
		name  string
		class Class
	}{
		{name: "fetch", class: Background},
		{name: "delivery", class: Delivery},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			errSave := errors.New("save failed")
			store := newRecordingStore()
			store.failSavesWith(errSave)
			g := mustNew(t, Options{HoldNow: newFakeHoldClock(base).Now, Store: store})
			const host = "lemmy.world"

			turn := mustGo(t, g, host, tc.class, "hold", base)
			err := turn.Done(context.Background(), RateLimited(30*time.Second))
			if !errors.Is(err, errSave) {
				t.Fatalf("Done: want the save error, got %v", err)
			}

			_, d := g.Acquire(host, tc.class, "after", base.Add(1*time.Second))
			assertRetryAt(t, d, base.Add(30*time.Second), ReasonRateLimited)
		})
	}
}
