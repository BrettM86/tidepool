// Package communitystats runs the sweep that writes each bridged community's
// origin counts as its bridgedStats record.
package communitystats

import (
	"context"
	stderrors "errors"
	"fmt"
	"log/slog"
	"time"

	"tidepool/internal/errors"
	"tidepool/internal/materialize"
	"tidepool/internal/repo"
	"tidepool/internal/store"
)

// DueSelector selects the communities whose stats record is due.
type DueSelector interface {
	SelectDue(ctx context.Context, rule store.OriginStatsWriteRule, now time.Time, limit int) ([]store.DueOriginStats, error)
}

// RecordWriter writes one community's stats record.
type RecordWriter interface {
	WriteCommunityStats(ctx context.Context, due store.DueOriginStats) (*repo.CommitResult, error)
}

// Options configures a Writer.
type Options struct {
	Stats    DueSelector
	Writer   RecordWriter
	Rule     store.OriginStatsWriteRule
	Interval time.Duration
	Batch    int
	Now      func() time.Time
	Logger   *slog.Logger
}

// PassCounts are one sweep's outcomes.
type PassCounts struct {
	Selected, Committed, NoOps, Skipped, Failed int
}

// Writer is the stats writer sweep: every Interval it selects up to Batch
// communities whose record is due under Rule and writes each.
type Writer struct {
	opts Options
}

// NewWriter creates a Writer. Stats, Writer, a positive Interval and a
// positive Batch are required; Now defaults to time.Now and Logger to
// slog.Default.
func NewWriter(opts Options) (*Writer, error) {
	if opts.Stats == nil {
		return nil, errors.NewValidationError("stats", "must not be nil")
	}
	if opts.Writer == nil {
		return nil, errors.NewValidationError("writer", "must not be nil")
	}
	if opts.Interval <= 0 {
		return nil, errors.NewValidationError("interval", "must be positive")
	}
	if opts.Batch <= 0 {
		return nil, errors.NewValidationError("batch", "must be positive")
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	return &Writer{opts: opts}, nil
}

// Sweep runs one pass: it selects the due communities and writes each,
// counting commits, NoOps, skips (ineligible at commit time) and failures.
// One community's failure does not stop the pass. The error reports a failed
// selection or a cancelled ctx.
func (w *Writer) Sweep(ctx context.Context) (PassCounts, error) {
	due, err := w.opts.Stats.SelectDue(ctx, w.opts.Rule, w.opts.Now(), w.opts.Batch)
	if err != nil {
		return PassCounts{}, fmt.Errorf("communitystats: select due communities: %w", err)
	}
	counts := PassCounts{Selected: len(due)}
	for _, row := range due {
		if err := ctx.Err(); err != nil {
			return counts, err
		}
		result, err := w.opts.Writer.WriteCommunityStats(ctx, row)
		switch {
		case stderrors.Is(err, materialize.ErrCommunityStatsIneligible):
			counts.Skipped++
		case err != nil:
			counts.Failed++
			w.opts.Logger.Warn("community stats write failed", "community_did", row.CommunityDID, "error", err)
		case result.NoOp:
			counts.NoOps++
		default:
			counts.Committed++
		}
	}
	w.opts.Logger.Info("community stats pass done", "selected", counts.Selected, "committed", counts.Committed,
		"noops", counts.NoOps, "skipped", counts.Skipped, "failed", counts.Failed)
	return counts, nil
}

// Run sweeps once immediately and then every Interval until ctx is
// cancelled.
func (w *Writer) Run(ctx context.Context) {
	w.sweepLogged(ctx)
	ticker := time.NewTicker(w.opts.Interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			w.sweepLogged(ctx)
		}
	}
}

// sweepLogged runs Sweep and logs its error, if any, unless ctx ended.
func (w *Writer) sweepLogged(ctx context.Context) {
	if _, err := w.Sweep(ctx); err != nil && ctx.Err() == nil {
		w.opts.Logger.Error("community stats pass failed", "error", err)
	}
}
