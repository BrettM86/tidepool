package hostgate

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"
)

// drainFetchBucket takes the host's 10-token fetch burst at the wall-clock
// instant now, so the next fetch turn needs 200ms of pacing (5/s).
func drainFetchBucket(t *testing.T, g *Gate, host string, now time.Time) {
	t.Helper()
	for i := 0; i < 10; i++ {
		turn := mustGo(t, g, host, InboundFetch, fmt.Sprintf("drain-%d", i), now)
		mustDone(t, turn, Success)
	}
}

// DoD 19
func TestGate_Wait_WaitsOutFetchPacingInsideDeadline(t *testing.T) {
	g := mustNew(t, Options{})
	const host = "lemmy.world"
	drainFetchBucket(t, g, host, time.Now())

	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()
	start := time.Now()
	turn, err := g.Wait(ctx, host, InboundFetch)
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("Wait with 200ms of pacing and 1s left: want a turn, got error %v", err)
	}
	if turn == nil {
		t.Fatalf("Wait with 200ms of pacing and 1s left: got a nil turn and nil error")
	}
	defer mustDone(t, turn, Success)
	if elapsed < 150*time.Millisecond {
		t.Fatalf("Wait returned after %v: want it to wait out ~200ms of pacing", elapsed)
	}
	if elapsed > 800*time.Millisecond {
		t.Fatalf("Wait returned after %v: want ~200ms", elapsed)
	}
}

// DoD 20
func TestGate_Wait_PacingPastDeadlineReturnsAtOnce(t *testing.T) {
	g := mustNew(t, Options{})
	const host = "lemmy.world"
	drainFetchBucket(t, g, host, time.Now())

	// Pacing ends ~200ms out; the deadline is 150ms out. Sleeping to the
	// deadline would take ~150ms, so "at once" is well under 100ms.
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	start := time.Now()
	turn, err := g.Wait(ctx, host, InboundFetch)
	elapsed := time.Since(start)
	if turn != nil {
		defer mustDone(t, turn, Success)
	}
	if err == nil {
		t.Fatalf("Wait with pacing past the deadline: want an error, got turn %v", turn)
	}
	var retryAt *RetryAtError
	if errors.As(err, &retryAt) {
		t.Fatalf("Wait with pacing past the deadline: want an error that is not *RetryAtError, got %+v", retryAt)
	}
	if elapsed >= 100*time.Millisecond {
		t.Fatalf("Wait returned after %v: want at once, not after sleeping toward the deadline", elapsed)
	}
}

// DoD 20
func TestGate_Wait_CancelledContextReturnsContextError(t *testing.T) {
	g := mustNew(t, Options{})
	const host = "lemmy.world"
	drainFetchBucket(t, g, host, time.Now())

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	turn, err := g.Wait(ctx, host, InboundFetch)
	if turn != nil {
		defer mustDone(t, turn, Success)
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Wait with a cancelled context: want context.Canceled, got %v", err)
	}
}

// DoD 21
func TestGate_Wait_FetchHoldReturnsRetryAtError(t *testing.T) {
	clock := newFakeHoldClock(base)
	g := mustNew(t, Options{HoldNow: clock.Now})
	const host = "lemmy.world"
	turn := mustGo(t, g, host, Background, "hold", base)
	mustDone(t, turn, RateLimited(30*time.Second))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	start := time.Now()
	got, err := g.Wait(ctx, host, Background)
	elapsed := time.Since(start)
	if got != nil {
		defer mustDone(t, got, Success)
	}
	var retryAt *RetryAtError
	if !errors.As(err, &retryAt) {
		t.Fatalf("Wait under a fetch 429 hold: want *RetryAtError, got turn %v error %v", got, err)
	}
	want := RetryAtError{Host: "lemmy.world", At: base.Add(30 * time.Second), Reason: ReasonRateLimited}
	if retryAt.Host != want.Host || !retryAt.At.Equal(want.At) || retryAt.Reason != want.Reason {
		t.Fatalf("Wait under a fetch 429 hold: want %+v, got %+v", want, *retryAt)
	}
	if elapsed >= 100*time.Millisecond {
		t.Fatalf("Wait under a fetch 429 hold returned after %v: want at once", elapsed)
	}
}
