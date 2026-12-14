package hostgate

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

// Review 7, finding 5: overlapping fetch turns with different may-create
// policies on a host with no stored row. Whatever order their 429s come back
// in, the row-creating turn must leave the effective (longest) hold and the
// current streak stored, so a gate rebuilt from the store still holds the
// host until the longest hold ends.
func TestGate_OverlappingMayCreateFetchesPersistEffectiveHoldAndStreak(t *testing.T) {
	const host = "lemmy.world"
	cases := []struct {
		name string
		// mediaFirst: the media turn (no MayCreateRow) reports its 429 first.
		mediaFirst   bool
		mediaRetry   time.Duration
		objectRetry  time.Duration
		wantHoldEnds time.Duration
	}{
		{"media 120s first, then object 30s", true, 120 * time.Second, 30 * time.Second, 120 * time.Second},
		{"media 30s first, then object 120s", true, 30 * time.Second, 120 * time.Second, 120 * time.Second},
		{"object 30s first, then media 120s", false, 120 * time.Second, 30 * time.Second, 120 * time.Second},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clock := newFakeHoldClock(base)
			store := NewMemoryStore()
			g := mustNew(t, Options{HoldNow: clock.Now, Store: store})

			media := mustGo(t, g, host, Background, "media", base)
			object := mustGo(t, g, host, InboundFetch, "object", base, MayCreateRow())
			if tc.mediaFirst {
				mustDone(t, media, RateLimited(tc.mediaRetry))
				mustDone(t, object, RateLimited(tc.objectRetry))
			} else {
				mustDone(t, object, RateLimited(tc.objectRetry))
				mustDone(t, media, RateLimited(tc.mediaRetry))
			}

			wantUntil := base.Add(tc.wantHoldEnds)
			if held := g.Held(host, InboundFetch); held == nil || !held.At.Equal(wantUntil) {
				t.Fatalf("setup: in-memory fetch hold %+v, want until %v", held, wantUntil)
			}

			restarted := mustNew(t, Options{HoldNow: clock.Now, Store: store})
			held := restarted.Held(host, InboundFetch)
			if held == nil {
				rows, _ := store.LoadHolds(context.Background())
				t.Fatalf("after a restart %s is not held (stored rows %+v); want the fetch hold until %v", host, rows, wantUntil)
			}
			if !held.At.Equal(wantUntil) {
				t.Errorf("after a restart the fetch hold ends %v, want %v", held.At, wantUntil)
			}
			restarted.mu.Lock()
			hs := restarted.holds[host]
			streak := 0
			if hs != nil {
				streak = hs.streak
			}
			restarted.mu.Unlock()
			if streak != 1 {
				t.Errorf("after a restart the fetch streak is %d, want 1", streak)
			}
		})
	}
}

// Review 7, finding 6: waits that give up at a full fetch in-flight cap leave
// no park cursor behind. Ten waits whose deadlines fall short of one interval
// give up at once; a later wait with a one-second deadline must be given the
// next staggered slot (one interval out), wait for the slots to free, and
// get its turn, not be refused because the given-up waits pushed the cursor
// two seconds ahead.
func TestGate_GivenUpWaitsAtFullFetchCapLeaveNoParkCursor(t *testing.T) {
	const host = "lemmy.world"
	g := mustNew(t, Options{HoldNow: newFakeHoldClock(base).Now})
	first := mustGo(t, g, host, InboundFetch, "first", base)
	second := mustGo(t, g, host, InboundFetch, "second", base)

	now := base
	released := false
	g.setWaitClock(func() time.Time { return now }, func(ctx context.Context, until time.Time) error {
		now = until
		if !released {
			released = true
			mustDone(t, first, Success)
			mustDone(t, second, Success)
		}
		return nil
	})

	short := deadlineContext{Context: context.Background(), deadline: base.Add(100 * time.Millisecond)}
	for i := 0; i < 10; i++ {
		turn, err := g.Wait(short, host, Verification)
		if err == nil {
			mustDone(t, turn, Success)
			t.Fatalf("setup: short wait %d got a turn at a full cap", i)
		}
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("setup: short wait %d: %v, want DeadlineExceeded", i, err)
		}
	}
	if released {
		t.Fatalf("setup: a short wait slept")
	}

	ctx := deadlineContext{Context: context.Background(), deadline: base.Add(time.Second)}
	turn, err := g.Wait(ctx, host, Verification)
	if err != nil {
		t.Fatalf("Wait with a 1s deadline after ten given-up waits: %v; want the slot one interval (200ms) out, as with no given-up waits", err)
	}
	mustDone(t, turn, Success)
	if want := base.Add(200 * time.Millisecond); !now.Equal(want) {
		t.Errorf("Wait granted at %v, want %v", now, want)
	}
}

// Review 7, finding 7: an empty caller key is a newcomer every time. It is
// never told to wait in place, and no place in line is kept under "".
func TestGate_EmptyCallerKeyIsANewcomerEveryTime(t *testing.T) {
	const host = "lemmy.world"
	g := mustNew(t, Options{HoldNow: newFakeHoldClock(base).Now})
	first := mustGo(t, g, host, Delivery, "first", base)
	defer mustDone(t, first, Success)

	for i := 0; i < 2; i++ {
		turn, d := g.Acquire(host, Delivery, "", base)
		if d.Go {
			mustDone(t, turn, Success)
			t.Fatalf("empty-key call %d: Go inside the delivery interval", i)
		}
		if d.Reason != ReasonPaced {
			t.Fatalf("empty-key call %d: %+v, want a paced refusal", i, d)
		}
		if d.WaitInPlace {
			t.Errorf("empty-key call %d: granted WaitInPlace; an empty key must never wait in place", i)
		}
	}

	g.mu.Lock()
	ps := g.pacing[parseHostKey(host).pacing]
	_, claimed := ps.claims[""]
	waiter := ps.waiterActive(base) || ps.waiterKey != "" || !ps.waiterUntil.IsZero()
	g.mu.Unlock()
	if claimed {
		t.Errorf("a claim is stored under the empty caller key; want none")
	}
	if waiter {
		t.Errorf("an in-place wait is recorded for the empty caller key (until %v); want none", ps.waiterUntil)
	}
}

// Review 8, finding 5: empty-key refusals at a full fetch in-flight cap keep
// no claim, so they must leave no park cursor behind either. Ten empty-key
// Acquires are each refused with the next staggered slot (one interval out);
// a later Wait with a one-second deadline must then be given that same slot,
// wait for the cap to free, and get its turn, not be refused because the
// anonymous refusals pushed the cursor two seconds ahead.
func TestGate_EmptyKeyRefusalsAtFullFetchCapLeaveNoParkCursor(t *testing.T) {
	const host = "lemmy.world"
	const interval = 200 * time.Millisecond
	g := mustNew(t, Options{HoldNow: newFakeHoldClock(base).Now})
	first := mustGo(t, g, host, InboundFetch, "first", base)
	second := mustGo(t, g, host, InboundFetch, "second", base)

	for i := 0; i < 10; i++ {
		turn, d := g.Acquire(host, InboundFetch, "", base)
		if d.Go {
			mustDone(t, turn, Success)
			t.Fatalf("setup: empty-key call %d got a turn at a full fetch cap", i)
		}
		if d.Reason != ReasonPaced {
			t.Fatalf("setup: empty-key call %d: %+v, want a paced refusal", i, d)
		}
		if want := base.Add(interval); !d.RetryAt.Equal(want) {
			t.Errorf("empty-key call %d: RetryAt %v, want %v (the next staggered slot; an anonymous refusal keeps no place, so it must not push the slot back)", i, d.RetryAt, want)
		}
	}

	now := base
	released := false
	g.setWaitClock(func() time.Time { return now }, func(ctx context.Context, until time.Time) error {
		now = until
		if !released {
			released = true
			mustDone(t, first, Success)
			mustDone(t, second, Success)
		}
		return nil
	})

	ctx := deadlineContext{Context: context.Background(), deadline: base.Add(time.Second)}
	turn, err := g.Wait(ctx, host, Verification)
	if err != nil {
		t.Fatalf("Wait with a 1s deadline after ten empty-key refusals: %v; want the slot one interval (200ms) out, as with no empty-key refusals", err)
	}
	mustDone(t, turn, Success)
	if want := base.Add(interval); !now.Equal(want) {
		t.Errorf("Wait granted at %v, want %v", now, want)
	}
}

// lapseStore records every SaveHold and blocks saves for blockHost until
// release is closed; entered is closed when the first blocked save arrives.
type lapseStore struct {
	*recordingStore
	blockHost string
	release   chan struct{}
	entered   chan struct{}
	once      sync.Once
}

func (s *lapseStore) SaveHold(ctx context.Context, host string, direction Direction, until time.Time, mayCreate bool) (bool, error) {
	if host == s.blockHost {
		s.once.Do(func() { close(s.entered) })
		<-s.release
	}
	return s.recordingStore.SaveHold(ctx, host, direction, until, mayCreate)
}

// Review 7, finding 8: a short delivery hold that lapses and is swept while
// its Done waits for another save never reaches the store as a zero time.
func TestGate_HoldSweptWhileDoneWaitsIsNotSavedAsZero(t *testing.T) {
	clock := newFakeHoldClock(base)
	store := &lapseStore{
		recordingStore: newRecordingStore(),
		blockHost:      "c.example",
		release:        make(chan struct{}),
		entered:        make(chan struct{}),
	}
	g := mustNew(t, Options{HoldNow: clock.Now, Store: store})

	blocker := mustGo(t, g, "c.example", Delivery, "c", base, MayCreateRow())
	short := mustGo(t, g, "a.example", Delivery, "a", base, MayCreateRow())

	var wg sync.WaitGroup
	released := false
	release := func() {
		if !released {
			released = true
			close(store.release)
		}
	}
	t.Cleanup(func() {
		release()
		wg.Wait()
	})
	errs := make(chan error, 2)
	wg.Add(1)
	go func() {
		defer wg.Done()
		errs <- blocker.Done(context.Background(), RateLimited(time.Minute))
	}()
	select {
	case <-store.entered:
	case <-time.After(2 * time.Second):
		t.Fatalf("setup: the blocking save never reached the store")
	}

	// a.example's 1s hold applies in memory; its save waits behind c.example's.
	wg.Add(1)
	go func() {
		defer wg.Done()
		errs <- short.Done(context.Background(), RateLimited(time.Second))
	}()
	deadline := time.Now().Add(2 * time.Second)
	for g.Held("a.example", Delivery) == nil {
		if time.Now().After(deadline) {
			t.Fatalf("setup: a.example's hold never applied")
		}
		time.Sleep(time.Millisecond)
	}

	// The hold lapses and an idle sweep forgets it.
	clock.Advance(2 * time.Second)
	if turn, d := g.Acquire("z.example", Background, "sweep", base.Add(2*time.Minute)); d.Go {
		mustDone(t, turn, Success)
	}
	if g.tracked("a.example") {
		t.Fatalf("setup: a.example was not swept")
	}

	release()
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Errorf("Done: %v", err)
		}
	}
	for _, call := range store.holdSaves() {
		if call.Until.IsZero() {
			t.Errorf("SaveHold(%s, direction %v, until zero, mayCreate %v): a lapsed hold was saved as the zero time", call.Host, call.Direction, call.MayCreate)
		}
	}
}
