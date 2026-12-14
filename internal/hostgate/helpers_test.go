package hostgate

import (
	"context"
	"sync"
	"testing"
	"time"
)

// base is the fixed start of every fake-clock test.
var base = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

// fakeHoldClock is a mutable hold clock; pass its Now as Options.HoldNow.
type fakeHoldClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeHoldClock(start time.Time) *fakeHoldClock {
	return &fakeHoldClock{now: start}
}

func (c *fakeHoldClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeHoldClock) Set(t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = t
}

func (c *fakeHoldClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

// mustNew builds a Gate or fails the test.
func mustNew(t *testing.T, opts Options) *Gate {
	t.Helper()
	g, err := New(context.Background(), opts)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if g == nil {
		t.Fatalf("New returned a nil Gate")
	}
	return g
}

// mustGo acquires and fails the test unless the decision is Go with a turn.
func mustGo(t *testing.T, g *Gate, host string, class Class, callerKey string, now time.Time, opts ...TurnOption) *Turn {
	t.Helper()
	turn, d := g.Acquire(host, class, callerKey, now, opts...)
	if !d.Go {
		t.Fatalf("Acquire(%q, %v, %q, %v): want Go, got %+v", host, class, callerKey, now, d)
	}
	if turn == nil {
		t.Fatalf("Acquire(%q, %v, %q, %v): Go with a nil turn", host, class, callerKey, now)
	}
	return turn
}

// mustDone reports an outcome and fails the test on an error.
func mustDone(t *testing.T, turn *Turn, outcome Outcome) {
	t.Helper()
	if err := turn.Done(context.Background(), outcome); err != nil {
		t.Fatalf("Done: %v", err)
	}
}

// assertRetryAt fails unless d is a refusal at the given time for the given reason.
func assertRetryAt(t *testing.T, d Decision, at time.Time, reason Reason) {
	t.Helper()
	if d.Go {
		t.Fatalf("want RetryAt %v reason %q, got Go", at, reason)
	}
	if !d.RetryAt.Equal(at) || d.Reason != reason {
		t.Fatalf("want RetryAt %v reason %q, got RetryAt %v reason %q", at, reason, d.RetryAt, d.Reason)
	}
}

// saveCall is one recorded StateStore save.
type saveCall struct {
	Kind      string // "hold" or "streak"
	Host      string
	Direction Direction // hold only
	Until     time.Time // hold only
	Streak    int       // streak only
	MayCreate bool
}

// recordingStore wraps a real MemoryStore and records each save.
type recordingStore struct {
	inner *MemoryStore

	mu    sync.Mutex
	calls []saveCall
	fail  error
}

func newRecordingStore(rows ...HostState) *recordingStore {
	return &recordingStore{inner: NewMemoryStore(rows...)}
}

// failSavesWith makes every later save return err (nil restores normal saves).
func (s *recordingStore) failSavesWith(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.fail = err
}

func (s *recordingStore) LoadHolds(ctx context.Context) ([]HostState, error) {
	return s.inner.LoadHolds(ctx)
}

func (s *recordingStore) SaveHold(ctx context.Context, host string, direction Direction, until time.Time, mayCreate bool) (bool, error) {
	s.mu.Lock()
	s.calls = append(s.calls, saveCall{Kind: "hold", Host: host, Direction: direction, Until: until, MayCreate: mayCreate})
	fail := s.fail
	s.mu.Unlock()
	if fail != nil {
		return false, fail
	}
	return s.inner.SaveHold(ctx, host, direction, until, mayCreate)
}

func (s *recordingStore) SaveFetchStreak(ctx context.Context, host string, streak int, mayCreate bool) (bool, error) {
	s.mu.Lock()
	s.calls = append(s.calls, saveCall{Kind: "streak", Host: host, Streak: streak, MayCreate: mayCreate})
	fail := s.fail
	s.mu.Unlock()
	if fail != nil {
		return false, fail
	}
	return s.inner.SaveFetchStreak(ctx, host, streak, mayCreate)
}

// allCalls returns a copy of every recorded save.
func (s *recordingStore) allCalls() []saveCall {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]saveCall(nil), s.calls...)
}

// holdSaves returns the recorded SaveHold calls.
func (s *recordingStore) holdSaves() []saveCall {
	var out []saveCall
	for _, c := range s.allCalls() {
		if c.Kind == "hold" {
			out = append(out, c)
		}
	}
	return out
}
