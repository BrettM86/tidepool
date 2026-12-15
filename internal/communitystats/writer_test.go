package communitystats

import (
	"context"
	stderrors "errors"
	"fmt"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/materialize"
	"tidepool/internal/repo"
	"tidepool/internal/store"
)

// The production types satisfy the sweep's interfaces.
var (
	_ DueSelector  = store.CommunityOriginStats(nil)
	_ RecordWriter = (*materialize.Materializer)(nil)
)

// fakeSelector returns due (or err) and keeps the arguments it was given.
type fakeSelector struct {
	due      []store.DueOriginStats
	err      error
	gotRule  store.OriginStatsWriteRule
	gotNow   time.Time
	gotLimit int
}

func (f *fakeSelector) SelectDue(_ context.Context, rule store.OriginStatsWriteRule, now time.Time, limit int) ([]store.DueOriginStats, error) {
	f.gotRule, f.gotNow, f.gotLimit = rule, now, limit
	return f.due, f.err
}

// fakeRecordWriter answers each community DID with a fixed outcome.
type fakeRecordWriter struct {
	outcomes map[string]func() (*repo.CommitResult, error)
}

func (f *fakeRecordWriter) WriteCommunityStats(_ context.Context, due store.DueOriginStats) (*repo.CommitResult, error) {
	return f.outcomes[due.CommunityDID]()
}

var (
	sweepNow  = time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	sweepRule = store.OriginStatsWriteRule{MinDelta: 7, MinPercent: 3, MinAge: 12 * time.Hour, MaxAge: 96 * time.Hour}
)

func newTestWriter(t *testing.T, selector DueSelector, writer RecordWriter) *Writer {
	t.Helper()
	w, err := NewWriter(Options{
		Stats: selector, Writer: writer, Rule: sweepRule, Interval: time.Minute, Batch: 3,
		Now:    func() time.Time { return sweepNow },
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	require.NoError(t, err)
	return w
}

func dueFor(did string) store.DueOriginStats {
	return store.DueOriginStats{CommunityDID: did, Counts: store.OriginCounts{Subscribers: 10}, ObservedAt: sweepNow.Add(-time.Hour)}
}

func TestSweep_CountsEachOutcomeAndKeepsGoingAfterAFailure(t *testing.T) {
	committed := func() (*repo.CommitResult, error) {
		return &repo.CommitResult{RecordCID: "bafy-committed", Seq: 9}, nil
	}
	selector := &fakeSelector{due: []store.DueOriginStats{
		dueFor("did:plc:committedfirst"),
		dueFor("did:plc:failed"),
		dueFor("did:plc:noop"),
		dueFor("did:plc:ineligible"),
		dueFor("did:plc:ineligiblewrapped"),
		dueFor("did:plc:committedlast"),
	}}
	writer := &fakeRecordWriter{outcomes: map[string]func() (*repo.CommitResult, error){
		"did:plc:committedfirst": committed,
		"did:plc:failed":         func() (*repo.CommitResult, error) { return nil, stderrors.New("repo unavailable") },
		"did:plc:noop":           func() (*repo.CommitResult, error) { return &repo.CommitResult{NoOp: true}, nil },
		"did:plc:ineligible":     func() (*repo.CommitResult, error) { return nil, materialize.ErrCommunityStatsIneligible },
		"did:plc:ineligiblewrapped": func() (*repo.CommitResult, error) {
			return nil, fmt.Errorf("write stats: %w", materialize.ErrCommunityStatsIneligible)
		},
		"did:plc:committedlast": committed,
	}}

	counts, err := newTestWriter(t, selector, writer).Sweep(context.Background())

	require.NoError(t, err)
	assert.Equal(t, PassCounts{Selected: 6, Committed: 2, NoOps: 1, Skipped: 2, Failed: 1}, counts)
	assert.Equal(t, sweepRule, selector.gotRule, "the configured rule reaches the selection")
	assert.True(t, selector.gotNow.Equal(sweepNow), "selection now %v, want %v", selector.gotNow, sweepNow)
	assert.Equal(t, 3, selector.gotLimit, "the configured batch is the selection limit")
}

func TestSweep_ReturnsTheSelectionError(t *testing.T) {
	selectionFailed := stderrors.New("select due failed")
	selector := &fakeSelector{err: selectionFailed}

	_, err := newTestWriter(t, selector, &fakeRecordWriter{}).Sweep(context.Background())

	assert.ErrorIs(t, err, selectionFailed)
}
