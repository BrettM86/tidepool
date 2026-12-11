package store

import (
	"context"
	"database/sql"
	stderrors "errors"
	"fmt"
	"time"

	"tidepool/internal/errors"
)

// HostGoneStreakGap is the longest quiet gap that keeps a host-gone streak
// running. The streak's start is only logged now (no wait rule reads it), and
// clearing a streak makes the host's deferred backfill rows due.
const HostGoneStreakGap = 48 * time.Hour

// Instance is one remote instance's nodeinfo discovery state (migration
// 042). SoftwareName is "" when no discovery has succeeded yet. FetchedAt is
// zero when no discovery has been attempted: a row created by RecordHostGone
// alone (migration 051) has none. Platform (migration 081) is the display
// label; SoftwareName stays the raw name the gates read.
type Instance struct {
	Host         string
	SoftwareName string
	// Platform is the origin platform label: nil when never recorded (a
	// row from before migration 081 whose software name is "piefed" or
	// NULL, since 078 backfilled every other software name as its label;
	// NULL covers hosts whose discovery never succeeded and rows created by
	// RecordHostGone alone), "" when no label has ever been recorded and
	// the last discovery failed.
	Platform  *string
	FetchedAt time.Time
	// SoftwareVersion is the nodeinfo software.version (migration 082), ""
	// when never recorded or unknown.
	SoftwareVersion string
}

// InstanceDiscovery stores per-host nodeinfo discovery results.
type InstanceDiscovery interface {
	// Get returns host's row, or a NotFound error when there is none.
	Get(ctx context.Context, host string) (*Instance, error)
	// RecordSoftware stores a successful discovery: name, platform (both
	// non-empty), version ("" when unknown) and fetchedAt, which is also the
	// host's latest nodeinfo response (recorded; it decides nothing).
	RecordSoftware(ctx context.Context, host, name, platform, version string, fetchedAt time.Time) error
	// RecordFetchFailure stores a failed discovery: fetchedAt advances and
	// any stored name, platform and version are kept; a platform never recorded
	// (and a new row's) becomes "".
	RecordFetchFailure(ctx context.Context, host string, fetchedAt time.Time) error
}

// Instances stores per-host nodeinfo discovery results and host-gone streaks.
type Instances interface {
	InstanceDiscovery
	HostGoneStreaks
}

// HostGoneStreaks tracks per-host host-gone streaks.
type HostGoneStreaks interface {
	// RecordHostGone records a host-gone failure at at and returns when the
	// host's current streak began. A host with no streak, or whose last
	// host-gone failure is more than HostGoneStreakGap before at, starts a new
	// streak at at. A host with no row gets one, with no discovery state.
	RecordHostGone(ctx context.Context, host string, at time.Time) (time.Time, error)
	// ClearHostGone ends any host-gone streak for host. When a streak was
	// cleared it also makes every backfill item deferred on host due; a host
	// with no streak keeps its deferred items' schedule.
	ClearHostGone(ctx context.Context, host string) error
}

type postgresInstances struct {
	db *sql.DB
}

// NewInstances creates the postgres-backed instances repository.
func NewInstances(db *sql.DB) Instances {
	return &postgresInstances{db: db}
}

func (r *postgresInstances) Get(ctx context.Context, host string) (*Instance, error) {
	if host == "" {
		return nil, errors.NewValidationError("host", "must not be empty")
	}
	var (
		instance  Instance
		name      sql.NullString
		platform  sql.NullString
		version   sql.NullString
		fetchedAt sql.NullTime
	)
	err := r.db.QueryRowContext(ctx,
		`SELECT host, software_name, platform, software_version, fetched_at FROM instances WHERE host = $1`, host).
		Scan(&instance.Host, &name, &platform, &version, &fetchedAt)
	if err != nil {
		if stderrors.Is(err, sql.ErrNoRows) {
			return nil, errors.NewNotFoundError("instance", host)
		}
		return nil, fmt.Errorf("get instance %q: %w", host, err)
	}
	instance.SoftwareName = name.String
	if platform.Valid {
		instance.Platform = &platform.String
	}
	instance.SoftwareVersion = version.String
	instance.FetchedAt = fetchedAt.Time
	return &instance, nil
}

func (r *postgresInstances) RecordSoftware(ctx context.Context, host, name, platform, version string, fetchedAt time.Time) error {
	switch {
	case host == "":
		return errors.NewValidationError("host", "must not be empty")
	case name == "":
		return errors.NewValidationError("software_name", "must not be empty")
	case platform == "":
		return errors.NewValidationError("platform", "must not be empty")
	case fetchedAt.IsZero():
		return errors.NewValidationError("fetched_at", "must be set")
	}
	_, err := r.db.ExecContext(ctx, `
		INSERT INTO instances (host, software_name, platform, software_version, fetched_at, last_nodeinfo_response_at)
		VALUES ($1, $2, $3, $4, $5, $5)
		ON CONFLICT (host) DO UPDATE
		SET software_name = EXCLUDED.software_name, platform = EXCLUDED.platform,
			software_version = EXCLUDED.software_version, fetched_at = EXCLUDED.fetched_at,
			last_nodeinfo_response_at = GREATEST(instances.last_nodeinfo_response_at, EXCLUDED.last_nodeinfo_response_at)`,
		host, name, platform, version, fetchedAt)
	if err != nil {
		return fmt.Errorf("record instance software for %q: %w", host, err)
	}
	return nil
}

func (r *postgresInstances) RecordFetchFailure(ctx context.Context, host string, fetchedAt time.Time) error {
	switch {
	case host == "":
		return errors.NewValidationError("host", "must not be empty")
	case fetchedAt.IsZero():
		return errors.NewValidationError("fetched_at", "must be set")
	}
	_, err := r.db.ExecContext(ctx, `
		INSERT INTO instances (host, software_name, platform, fetched_at)
		VALUES ($1, NULL, '', $2)
		ON CONFLICT (host) DO UPDATE
		SET platform = COALESCE(instances.platform, ''), fetched_at = EXCLUDED.fetched_at`,
		host, fetchedAt)
	if err != nil {
		return fmt.Errorf("record instance fetch failure for %q: %w", host, err)
	}
	return nil
}

func (r *postgresInstances) RecordHostGone(ctx context.Context, host string, at time.Time) (time.Time, error) {
	switch {
	case host == "":
		return time.Time{}, errors.NewValidationError("host", "must not be empty")
	case at.IsZero():
		return time.Time{}, errors.NewValidationError("host_gone_last_at", "must be set")
	}
	// One statement, so concurrent failures for the same host cannot both
	// read "no streak" and race to start one.
	var goneSince time.Time
	err := r.db.QueryRowContext(ctx, `
		INSERT INTO instances (host, host_gone_since, host_gone_last_at)
		VALUES ($1, $2, $2)
		ON CONFLICT (host) DO UPDATE
		SET host_gone_since = CASE
				WHEN instances.host_gone_since IS NULL
					OR instances.host_gone_last_at IS NULL
					OR instances.host_gone_last_at < EXCLUDED.host_gone_last_at - make_interval(secs => $3)
				THEN EXCLUDED.host_gone_since
				ELSE instances.host_gone_since
			END,
			-- GREATEST ignores NULL and never moves the latest failure
			-- backwards when an older failure is recorded late.
			host_gone_last_at = GREATEST(instances.host_gone_last_at, EXCLUDED.host_gone_last_at)
		RETURNING host_gone_since`,
		host, at, HostGoneStreakGap.Seconds()).Scan(&goneSince)
	if err != nil {
		return time.Time{}, fmt.Errorf("record host gone for %q: %w", host, err)
	}
	return goneSince, nil
}

func (r *postgresInstances) ClearHostGone(ctx context.Context, host string) error {
	if host == "" {
		return errors.NewValidationError("host", "must not be empty")
	}
	// A host that was gone answers again, so every item deferred on it is
	// due now: its next_retry_at moves back to its created_at, which is due
	// for any clock after the skip. Only clearing a streak does this; a host
	// with no streak to clear leaves its deferred rows' schedule alone.
	_, err := r.db.ExecContext(ctx, `
		WITH cleared AS (
			UPDATE instances SET host_gone_since = NULL, host_gone_last_at = NULL
			WHERE host = $1 AND host_gone_since IS NOT NULL
			RETURNING 1
		)
		UPDATE backfill_deferred_items SET next_retry_at = created_at
		WHERE host = $1 AND next_retry_at > created_at
			AND EXISTS (SELECT 1 FROM cleared)`, host)
	if err != nil {
		return fmt.Errorf("clear host gone for %q: %w", host, err)
	}
	return nil
}
