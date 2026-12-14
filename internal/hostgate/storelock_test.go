package hostgate

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

// blockingStore wraps a MemoryStore; every save waits until release is
// closed. entered is closed by the first save to arrive.
type blockingStore struct {
	inner   *MemoryStore
	release chan struct{}

	enteredOnce sync.Once
	entered     chan struct{}
}

func newBlockingStore() *blockingStore {
	return &blockingStore{
		inner:   NewMemoryStore(),
		release: make(chan struct{}),
		entered: make(chan struct{}),
	}
}

func (s *blockingStore) wait() {
	s.enteredOnce.Do(func() { close(s.entered) })
	<-s.release
}

func (s *blockingStore) LoadHolds(ctx context.Context) ([]HostState, error) {
	return s.inner.LoadHolds(ctx)
}

func (s *blockingStore) SaveHold(ctx context.Context, host string, direction Direction, until time.Time, mayCreate bool) (bool, error) {
	s.wait()
	return s.inner.SaveHold(ctx, host, direction, until, mayCreate)
}

func (s *blockingStore) SaveFetchStreak(ctx context.Context, host string, streak int, mayCreate bool) (bool, error) {
	s.wait()
	return s.inner.SaveFetchStreak(ctx, host, streak, mayCreate)
}

func (s *blockingStore) row(t *testing.T, host string) HostState {
	t.Helper()
	rows, err := s.inner.LoadHolds(context.Background())
	if err != nil {
		t.Fatalf("LoadHolds: %v", err)
	}
	for _, row := range rows {
		if row.Host == host {
			return row
		}
	}
	t.Fatalf("no stored row for %q in %+v", host, rows)
	return HostState{}
}

// I1: a slow store save must not stall the gate. Turn A's save blocks in the
// store; turn B on another host is Done RateLimited meanwhile; Acquire on a
// third host must still answer at once, and once the store is released each
// key's stored state is the newest.
func TestGate_StoreLock_SlowSaveDoesNotStallAcquire(t *testing.T) {
	clock := newFakeHoldClock(base)
	store := newBlockingStore()
	g := mustNew(t, Options{HoldNow: clock.Now, Store: store})

	turnA := mustGo(t, g, "a.example", InboundFetch, "a", base, MayCreateRow())
	turnA2 := mustGo(t, g, "a.example", InboundFetch, "a2", base, MayCreateRow())
	turnB := mustGo(t, g, "b.example", InboundFetch, "b", base, MayCreateRow())

	var wg sync.WaitGroup
	errs := make(chan error, 3)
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

	// A: 10s hold; its save blocks in the store.
	wg.Add(1)
	go func() {
		defer wg.Done()
		errs <- turnA.Done(context.Background(), RateLimited(10*time.Second))
	}()
	select {
	case <-store.entered:
	case <-time.After(2 * time.Second):
		t.Fatalf("turn A's save never reached the store")
	}

	// B (another host) and A2 (same host as A, longer hold) are Done while
	// A's save is blocked.
	clock.Advance(time.Second)
	wg.Add(2)
	go func() {
		defer wg.Done()
		errs <- turnB.Done(context.Background(), RateLimited(20*time.Second))
	}()
	go func() {
		defer wg.Done()
		errs <- turnA2.Done(context.Background(), RateLimited(60*time.Second))
	}()
	// Let both reach the gate's locks.
	time.Sleep(100 * time.Millisecond)

	acquired := make(chan Decision, 1)
	go func() {
		turn, d := g.Acquire("c.example", Background, "c", base)
		if turn != nil {
			_ = turn.Done(context.Background(), Success)
		}
		acquired <- d
	}()
	select {
	case d := <-acquired:
		if !d.Go {
			t.Errorf("Acquire on c.example: want Go, got %+v", d)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("Acquire on c.example did not return within 2s while a store save was blocked: Done holds the gate's lock while waiting for the store")
	}

	release()
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatalf("Done calls did not finish after the store was released")
	}
	close(errs)
	for err := range errs {
		if err != nil {
			t.Errorf("Done: %v", err)
		}
	}

	holdBase := base.Add(time.Second)
	if got, want := store.row(t, "a.example").FetchHoldUntil, holdBase.Add(60*time.Second); !got.Equal(want) {
		t.Errorf("a.example stored fetch hold: got %v, want the newest %v", got, want)
	}
	if got, want := store.row(t, "b.example").FetchHoldUntil, holdBase.Add(20*time.Second); !got.Equal(want) {
		t.Errorf("b.example stored fetch hold: got %v, want %v", got, want)
	}
}

// ctxStore is a MemoryStore that fails a save on a done context, as a
// database store would.
type ctxStore struct {
	*MemoryStore
}

func (s ctxStore) SaveHold(ctx context.Context, host string, direction Direction, until time.Time, mayCreate bool) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	return s.MemoryStore.SaveHold(ctx, host, direction, until, mayCreate)
}

func (s ctxStore) SaveFetchStreak(ctx context.Context, host string, streak int, mayCreate bool) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	return s.MemoryStore.SaveFetchStreak(ctx, host, streak, mayCreate)
}

// Suggestion (turn.go Done save context): a Done called with an
// already-cancelled request context still persists the hold.
func TestGate_StoreLock_DoneWithCancelledContextStillSaves(t *testing.T) {
	clock := newFakeHoldClock(base)
	store := ctxStore{NewMemoryStore()}
	g := mustNew(t, Options{HoldNow: clock.Now, Store: store})

	turn := mustGo(t, g, "lemmy.world", InboundFetch, "a", base, MayCreateRow())
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := turn.Done(ctx, RateLimited(30*time.Second))
	if errors.Is(err, context.Canceled) {
		t.Fatalf("Done with a cancelled context: save failed with %v; want the save detached from cancellation", err)
	}
	if err != nil {
		t.Fatalf("Done: %v", err)
	}
	rows, _ := store.LoadHolds(context.Background())
	if len(rows) != 1 || !rows[0].FetchHoldUntil.Equal(base.Add(30*time.Second)) {
		t.Fatalf("stored rows: got %+v, want lemmy.world fetch hold until %v", rows, base.Add(30*time.Second))
	}
}
