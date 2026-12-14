package ap

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"tidepool/internal/hostgate"
)

// gateTestNow is the fixed hold clock of every recording gate.
var gateTestNow = time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)

// turnRecorder collects the turn events a gate's Observe reports.
type turnRecorder struct {
	mu     sync.Mutex
	events []hostgate.TurnEvent
}

func (r *turnRecorder) add(event hostgate.TurnEvent) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, event)
}

// all returns every event so far, in report order.
func (r *turnRecorder) all() []hostgate.TurnEvent {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]hostgate.TurnEvent(nil), r.events...)
}

// granted returns the turn-granted events (Done false).
func (r *turnRecorder) granted() []hostgate.TurnEvent {
	return r.filter(false)
}

// finished returns the turn-done events (Done true).
func (r *turnRecorder) finished() []hostgate.TurnEvent {
	return r.filter(true)
}

// outcomes returns the outcomes of the turn-done events, in report order.
func (r *turnRecorder) outcomes() []hostgate.Outcome {
	var out []hostgate.Outcome
	for _, event := range r.finished() {
		out = append(out, event.Outcome)
	}
	return out
}

func (r *turnRecorder) filter(done bool) []hostgate.TurnEvent {
	var out []hostgate.TurnEvent
	for _, event := range r.all() {
		if event.Done == done {
			out = append(out, event)
		}
	}
	return out
}

// newRecordingGate builds an in-memory gate whose hold clock is gateTestNow,
// seeded with rows, reporting every turn to the returned recorder. opts
// supplies the pacing fields; Observe, HoldNow and Store are set here.
func newRecordingGate(t *testing.T, opts hostgate.Options, rows ...hostgate.HostState) (*hostgate.Gate, *turnRecorder) {
	t.Helper()
	rec := &turnRecorder{}
	opts.Observe = rec.add
	opts.HoldNow = func() time.Time { return gateTestNow }
	opts.Store = hostgate.NewMemoryStore(rows...)
	gate, err := hostgate.New(context.Background(), opts)
	require.NoError(t, err)
	return gate, rec
}

// fastGateOptions lets a test's requests through without pacing waits.
var fastGateOptions = hostgate.Options{FetchRate: 1000, FetchBurst: 100}

// newOverrideGate builds an in-memory gate whose fetch bucket lets requests
// through without pacing waits (fastGateOptions), with the follow-list
// overrides set: an overridden host is paced by its override schedule alone.
func newOverrideGate(t *testing.T, overrides map[string]float64) *hostgate.Gate {
	t.Helper()
	gate, err := hostgate.New(context.Background(), fastGateOptions)
	require.NoError(t, err)
	gate.SetOverrides(overrides)
	return gate
}
