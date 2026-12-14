package hostgate

import (
	"context"
	"testing"
	"time"
)

// DoD 35
func TestGate_Policy_MayCreateReachesStoreSave(t *testing.T) {
	cases := []struct {
		name          string
		viaWait       bool
		opts          []TurnOption
		wantMayCreate bool
	}{
		{name: "Acquire with may-create", opts: []TurnOption{MayCreateRow()}, wantMayCreate: true},
		{name: "Acquire without", wantMayCreate: false},
		{name: "Wait with may-create", viaWait: true, opts: []TurnOption{MayCreateRow()}, wantMayCreate: true},
		{name: "Wait without", viaWait: true, wantMayCreate: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := newRecordingStore()
			g := mustNew(t, Options{HoldNow: newFakeHoldClock(base).Now, Store: store})
			const host = "lemmy.world"

			var turn *Turn
			if tc.viaWait {
				// A fresh host has its fetch burst: Wait is an immediate Go.
				ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
				defer cancel()
				got, err := g.Wait(ctx, host, Background, tc.opts...)
				if err != nil {
					t.Fatalf("Wait on a fresh host: want a turn, got error %v", err)
				}
				if got == nil {
					t.Fatalf("Wait on a fresh host: got a nil turn and nil error")
				}
				turn = got
			} else {
				turn = mustGo(t, g, host, Background, "caller", base, tc.opts...)
			}
			mustDone(t, turn, RateLimited(30*time.Second))

			saves := store.holdSaves()
			if len(saves) != 1 {
				t.Fatalf("want 1 SaveHold call, got %d: %+v", len(saves), saves)
			}
			// Every save carries the turn's may-create, the fetch streak
			// save included.
			calls := store.allCalls()
			streakSaves := 0
			for _, c := range calls {
				if c.Kind == "streak" {
					streakSaves++
				}
				if c.MayCreate != tc.wantMayCreate {
					t.Fatalf("%s save mayCreate = %v, want %v (all calls %+v)", c.Kind, c.MayCreate, tc.wantMayCreate, calls)
				}
			}
			if streakSaves != 1 {
				t.Fatalf("want 1 SaveFetchStreak call, got %d: %+v", streakSaves, calls)
			}
		})
	}
}

// DoD 36
func TestGate_Policy_NothingStoredHoldAppliesInMemoryOnly(t *testing.T) {
	cases := []struct {
		name  string
		class Class
	}{
		{name: "fetch", class: Background},
		{name: "delivery", class: Delivery},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := newRecordingStore() // real MemoryStore, no row for the host
			holdClock := newFakeHoldClock(base)
			g := mustNew(t, Options{HoldNow: holdClock.Now, Store: store})
			const host = "lemmy.world"

			turn := mustGo(t, g, host, tc.class, "hold", base)
			if err := turn.Done(context.Background(), RateLimited(30*time.Second)); err != nil {
				t.Fatalf("Done with nothing stored: want nil, got %v", err)
			}

			holdClock.Set(base.Add(10 * time.Second))
			_, d := g.Acquire(host, tc.class, "early", base.Add(10*time.Second))
			assertRetryAt(t, d, base.Add(30*time.Second), ReasonRateLimited)
			holdClock.Set(base.Add(29 * time.Second))
			_, d = g.Acquire(host, tc.class, "late", base.Add(29*time.Second))
			assertRetryAt(t, d, base.Add(30*time.Second), ReasonRateLimited)

			holdClock.Set(base.Add(30 * time.Second))
			mustDone(t, mustGo(t, g, host, tc.class, "at-end", base.Add(30*time.Second)), Success)

			// Rebuilt on the same store, before the old hold's end, at a fresh
			// pacing instant: no hold for the host.
			rebuiltClock := newFakeHoldClock(base.Add(10 * time.Second))
			rebuilt := mustNew(t, Options{HoldNow: rebuiltClock.Now, Store: store})
			mustDone(t, mustGo(t, rebuilt, host, tc.class, "rebuilt", base.Add(1*time.Hour)), Success)
		})
	}
}

// DoD 37
func TestGate_Policy_HoldOnHoldClockPacingOnNowClock(t *testing.T) {
	f := base // the fixed hold clock reading F

	t.Run("hold compared on the hold clock", func(t *testing.T) {
		holdClock := newFakeHoldClock(f)
		g := mustNew(t, Options{HoldNow: holdClock.Now})
		const host = "lemmy.world"

		mustDone(t, mustGo(t, g, host, Delivery, "hold", f), RateLimited(30*time.Second))
		for _, now := range []time.Time{f, f.Add(5 * time.Minute), f.Add(10 * time.Minute)} {
			_, d := g.Acquire(host, Delivery, "asker", now)
			assertRetryAt(t, d, f.Add(30*time.Second), ReasonRateLimited)
		}

		holdClock.Set(f.Add(30 * time.Second))
		mustDone(t, mustGo(t, g, host, Delivery, "after", f.Add(10*time.Minute+1*time.Second)), Success)
	})

	t.Run("paced RetryAt on the now clock", func(t *testing.T) {
		g := mustNew(t, Options{HoldNow: newFakeHoldClock(f).Now})
		const host = "lemmy.world"
		now := f.Add(1 * time.Hour)

		mustGo(t, g, host, Delivery, "first", now)
		_, d := g.Acquire(host, Delivery, "second", now)
		assertRetryAt(t, d, f.Add(1*time.Hour+100*time.Millisecond), ReasonPaced)
	})
}
