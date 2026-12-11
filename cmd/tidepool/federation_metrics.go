package main

import (
	"context"
	"database/sql"
	"log/slog"
	"time"

	"tidepool/internal/federationmetrics"
	"tidepool/internal/store"
)

// followerCountInterval is how often the follower counts published in the
// expvar tidepool_federation are recounted.
const followerCountInterval = time.Minute

// startFederationMetrics counts db's Group followers for the expvar
// tidepool_federation at once and then every followerCountInterval until ctx
// ends, so a metrics scrape never queries the database.
func startFederationMetrics(ctx context.Context, db *sql.DB, logger *slog.Logger) {
	go federationmetrics.RunDefaultFollowerRefresh(ctx, store.NewGroupFollowers(db), followerCountInterval, logger)
}
