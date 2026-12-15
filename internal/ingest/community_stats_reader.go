package ingest

import (
	"context"
	stderrors "errors"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"tidepool/internal/errors"
	"tidepool/internal/hostgate"
	"tidepool/internal/store"
)

// CommunityReader reads one community's counts from its home instance
// (LemmyLister.ReadCommunity). A host-gate refusal is an error wrapping
// *hostgate.RetryAtError.
type CommunityReader interface {
	ReadCommunity(ctx context.Context, community store.StatsReadCommunity) (store.OriginCounts, error)
}

// CommunityStatsReaderOptions configures a CommunityStatsReader.
type CommunityStatsReaderOptions struct {
	Stats  store.CommunityOriginStats
	Reader CommunityReader
	// Interval is the time between the end of one pass and the next tick.
	Interval time.Duration
	// Now is the clock for eligibility, observations and attempts; nil is
	// time.Now.
	Now    func() time.Time
	Logger *slog.Logger
}

// CommunityStatsReader is the daily single-community read
// (docs/PRD_COMMUNITY_STATS.md, "A bridged community is not always in a
// listing"): each pass reads, one at a time, every community the store says
// is owed a read, and stores each observation. A read that was sent and
// failed is stored as an attempt, so the store holds the community back for a
// day; when the host answered 429 or a 5xx, or could not be reached, the rest
// of the pass also skips the host, and the next pass starts with another of
// its communities. A host-gate refusal is not an attempt: the community stays
// owed and the rest of the pass skips its host. All pacing and holds are the host
// gate's, through the reader's fetch path.
type CommunityStatsReader struct {
	opts CommunityStatsReaderOptions
}

// NewCommunityStatsReader validates opts and returns the reader.
func NewCommunityStatsReader(opts CommunityStatsReaderOptions) (*CommunityStatsReader, error) {
	if opts.Stats == nil {
		return nil, errors.NewValidationError("stats", "must not be nil")
	}
	if opts.Reader == nil {
		return nil, errors.NewValidationError("reader", "must not be nil")
	}
	if opts.Interval <= 0 {
		return nil, errors.NewValidationError("interval", "must be positive")
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	return &CommunityStatsReader{opts: opts}, nil
}

// Pass runs one pass. Each selected community is rechecked (ReadOwed) just
// before its read, so one a listing observed since the selection is not read
// again. One community's failed read is logged and stored as an attempt, and
// the pass continues. The error reports a failed selection or recheck, or a
// cancelled ctx.
func (r *CommunityStatsReader) Pass(ctx context.Context) error {
	owed, err := r.opts.Stats.SelectReadEligible(ctx, r.opts.Now())
	if err != nil {
		return fmt.Errorf("community stats read: %w", err)
	}
	refusedHosts := make(map[string]bool)
	var observed, failed, deferred, skipped int
	for _, community := range owed {
		if err := ctx.Err(); err != nil {
			return err
		}
		hostKey := hostgate.PacingKey(community.Host)
		if refusedHosts[hostKey] {
			deferred++
			continue
		}
		owedNow, err := r.opts.Stats.ReadOwed(ctx, community.CommunityDID, r.opts.Now())
		if err != nil {
			return fmt.Errorf("community stats read: %w", err)
		}
		if !owedNow {
			skipped++
			continue
		}
		counts, err := r.opts.Reader.ReadCommunity(ctx, community)
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return ctxErr
			}
			var refusal *hostgate.RetryAtError
			if stderrors.As(err, &refusal) {
				refusedHosts[hostKey] = true
				deferred++
				r.opts.Logger.Info("community stats read: host gate refused; skipping the host this pass",
					"host", community.Host, "retry_at", refusal.At, "community", community.ActorID)
				continue
			}
			failed++
			r.opts.Logger.Warn("community stats read failed; retrying in a day",
				"community", community.ActorID, "did", community.CommunityDID, "error", err)
			if err := r.opts.Stats.RecordReadAttempt(ctx, community.CommunityDID, r.opts.Now()); err != nil {
				r.opts.Logger.Error("community stats read: store the attempt",
					"community", community.ActorID, "error", err)
			}
			if reason := hostFailure(err); reason != "" {
				refusedHosts[hostKey] = true
				r.opts.Logger.Info("community stats read: "+reason+"; skipping the host this pass",
					"host", community.Host, "community", community.ActorID)
			}
			continue
		}
		if err := r.opts.Stats.UpsertObservations(ctx, r.opts.Now(),
			map[string]store.OriginCounts{community.ActorID: counts}); err != nil {
			failed++
			r.opts.Logger.Error("community stats read: store the observation",
				"community", community.ActorID, "error", err)
			continue
		}
		observed++
	}
	if len(owed) > 0 {
		r.opts.Logger.Info("community stats read pass",
			"owed", len(owed), "observed", observed, "failed", failed, "deferred", deferred,
			"observed_elsewhere", skipped)
	}
	return nil
}

// hostFailure names why a failed read means the host should not be asked
// again this pass: it answered 429 or a 5xx, or it could not be reached
// (transport error). It is "" for a failure of this community alone.
func hostFailure(err error) string {
	var status *hostStatusError
	if stderrors.As(err, &status) {
		switch {
		case status.Status == http.StatusTooManyRequests:
			return "host answered 429"
		case status.Status >= http.StatusInternalServerError:
			return fmt.Sprintf("host answered %d", status.Status)
		}
		return ""
	}
	var transport *hostTransportError
	if stderrors.As(err, &transport) {
		return "host unreachable"
	}
	return ""
}

// Run runs a pass Interval after it starts and then Interval after each pass
// ends, until ctx ends. Passes never overlap. The first pass waits so that
// after a deploy the follow-list listing observes the communities it covers
// before this reader asks for them one by one.
func (r *CommunityStatsReader) Run(ctx context.Context) {
	timer := time.NewTimer(r.opts.Interval)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			if err := r.Pass(ctx); err != nil && ctx.Err() == nil {
				r.opts.Logger.Error("community stats read pass failed", "error", err)
			}
			timer.Reset(r.opts.Interval)
		}
	}
}
