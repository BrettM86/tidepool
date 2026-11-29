package ingest

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"tidepool/internal/materialize"
)

// SharedRemovalBlobBackfiller is the materializer surface behind POST
// /admin/media/backfill-shared-removal-blobs. *materialize.Materializer
// implements it; the Admin reads it off the Materializer it already holds.
type SharedRemovalBlobBackfiller interface {
	BackfillSharedRemovalBlobs(ctx context.Context, dryRun bool) (*materialize.SharedRemovalBlobBackfillReport, error)
}

// handleBackfillSharedRemovalBlobs serves POST
// /admin/media/backfill-shared-removal-blobs {"dry_run": bool}: the one-time
// back-fill of live posts' image bytes that a community-removal withhold of
// another post by the same author refused. dry_run is required, as for the
// other back-fills, and it extends the write deadline as they do.
func (a *Admin) handleBackfillSharedRemovalBlobs(w http.ResponseWriter, r *http.Request) {
	backfiller, ok := a.mat.(SharedRemovalBlobBackfiller)
	if !ok {
		http.Error(w, "shared removal blob back-fill is not configured", http.StatusNotImplemented)
		return
	}
	if err := http.NewResponseController(w).SetWriteDeadline(time.Now().Add(banReplayWriteTimeout)); err != nil {
		a.logger.WarnContext(r.Context(), "extend shared removal blob back-fill write deadline", "error", err)
	}
	var req struct {
		DryRun *bool `json:"dry_run"`
	}
	if err := decodeJSONBody(r, &req); err != nil || req.DryRun == nil {
		http.Error(w, `body must be {"dry_run":true} or {"dry_run":false}`, http.StatusBadRequest)
		return
	}
	ctx := r.Context()
	report, err := backfiller.BackfillSharedRemovalBlobs(ctx, *req.DryRun)
	if errors.Is(err, context.Canceled) {
		// The client went away; the run is idempotent and is simply run again.
		a.logger.WarnContext(ctx, "shared removal blob back-fill cut short by the client", "dry_run", *req.DryRun)
		return
	}
	if err != nil {
		a.logger.ErrorContext(ctx, "shared removal blob back-fill failed", "dry_run", *req.DryRun, "error", err)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	a.logger.InfoContext(ctx, "shared removal blob back-fill finished",
		"dry_run", report.DryRun, "indexed_repos", report.IndexedRepos, "index_failed", report.IndexFailed, "affected", report.Affected,
		"recovered", report.Recovered, "unrecovered", report.Unrecovered, "gone", report.Gone, "failed", report.Failed)
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	if err := json.NewEncoder(w).Encode(report); err != nil {
		a.logger.WarnContext(ctx, "write shared removal blob back-fill report", "dry_run", report.DryRun, "error", err)
	}
}
