package store

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"tidepool/internal/errors"
	"tidepool/internal/hostgate"
)

// HostGateStates is the Postgres hostgate.StateStore. It keeps each host's
// 429 holds and fetch 429 streak on the host's instances row (migration
// 116). Hosts are stored as given: the gate passes the bare lowercased
// hostname, the same key the instances table uses.
type HostGateStates struct {
	db *sql.DB
}

// NewHostGateStates returns the Postgres hostgate.StateStore.
func NewHostGateStates(db *sql.DB) *HostGateStates {
	return &HostGateStates{db: db}
}

var _ hostgate.StateStore = (*HostGateStates)(nil)

// LoadHolds implements hostgate.StateStore. It returns every host that has a
// stored hold in either direction or a non-zero fetch streak; a direction
// with no stored hold reads as the zero time.
func (s *HostGateStates) LoadHolds(ctx context.Context) ([]hostgate.HostState, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT host, fetch_rate_limited_until, delivery_rate_limited_until, fetch_rate_limited_streak
		FROM instances
		WHERE fetch_rate_limited_until IS NOT NULL
			OR delivery_rate_limited_until IS NOT NULL
			OR fetch_rate_limited_streak <> 0`)
	if err != nil {
		return nil, fmt.Errorf("load host gate holds: %w", err)
	}
	defer rows.Close()
	var states []hostgate.HostState
	for rows.Next() {
		var (
			state                     hostgate.HostState
			fetchUntil, deliveryUntil sql.NullTime
		)
		if err := rows.Scan(&state.Host, &fetchUntil, &deliveryUntil, &state.FetchStreak); err != nil {
			return nil, fmt.Errorf("scan host gate hold: %w", err)
		}
		if fetchUntil.Valid {
			state.FetchHoldUntil = fetchUntil.Time
		}
		if deliveryUntil.Valid {
			state.DeliveryHoldUntil = deliveryUntil.Time
		}
		states = append(states, state)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("load host gate holds: %w", err)
	}
	return states, nil
}

// SaveHold implements hostgate.StateStore. It stores the later of the stored
// hold and until for direction, so a late save of an earlier end never
// shortens a hold. With mayCreate a host with no instances row gets a new row
// carrying only the hold (every discovery and host-gone column NULL, as
// RecordHostGone leaves them); without it nothing is stored and SaveHold
// returns false with a nil error.
func (s *HostGateStates) SaveHold(ctx context.Context, host string, direction hostgate.Direction, until time.Time, mayCreate bool) (bool, error) {
	if host == "" {
		return false, errors.NewValidationError("host", "must not be empty")
	}
	// Column names cannot be bound parameters, so each direction has its
	// own fixed statement text.
	var insertQuery, updateQuery string
	switch direction {
	case hostgate.DirectionFetch:
		insertQuery = `
			INSERT INTO instances (host, fetch_rate_limited_until) VALUES ($1, $2)
			ON CONFLICT (host) DO UPDATE
			SET fetch_rate_limited_until = GREATEST(instances.fetch_rate_limited_until, EXCLUDED.fetch_rate_limited_until)`
		updateQuery = `
			UPDATE instances SET fetch_rate_limited_until = GREATEST(fetch_rate_limited_until, $2)
			WHERE host = $1`
	case hostgate.DirectionDelivery:
		insertQuery = `
			INSERT INTO instances (host, delivery_rate_limited_until) VALUES ($1, $2)
			ON CONFLICT (host) DO UPDATE
			SET delivery_rate_limited_until = GREATEST(instances.delivery_rate_limited_until, EXCLUDED.delivery_rate_limited_until)`
		updateQuery = `
			UPDATE instances SET delivery_rate_limited_until = GREATEST(delivery_rate_limited_until, $2)
			WHERE host = $1`
	default:
		return false, errors.NewValidationError("direction", fmt.Sprintf("unknown direction %d", int(direction)))
	}
	stored, err := s.save(ctx, mayCreate, insertQuery, updateQuery, host, until)
	if err != nil {
		return false, fmt.Errorf("save host gate hold for %q: %w", host, err)
	}
	return stored, nil
}

// SaveFetchStreak implements hostgate.StateStore. It sets the host's fetch
// 429 streak to streak, leaving its holds alone. The may-create policy is
// SaveHold's.
func (s *HostGateStates) SaveFetchStreak(ctx context.Context, host string, streak int, mayCreate bool) (bool, error) {
	if host == "" {
		return false, errors.NewValidationError("host", "must not be empty")
	}
	stored, err := s.save(ctx, mayCreate, `
		INSERT INTO instances (host, fetch_rate_limited_streak) VALUES ($1, $2)
		ON CONFLICT (host) DO UPDATE
		SET fetch_rate_limited_streak = EXCLUDED.fetch_rate_limited_streak`, `
		UPDATE instances SET fetch_rate_limited_streak = $2 WHERE host = $1`,
		host, streak)
	if err != nil {
		return false, fmt.Errorf("save host gate fetch streak for %q: %w", host, err)
	}
	return stored, nil
}

// save runs insertQuery when mayCreate, otherwise updateQuery, and reports
// whether a row was written.
func (s *HostGateStates) save(ctx context.Context, mayCreate bool, insertQuery, updateQuery string, args ...any) (bool, error) {
	if mayCreate {
		if _, err := s.db.ExecContext(ctx, insertQuery, args...); err != nil {
			return false, err
		}
		return true, nil
	}
	result, err := s.db.ExecContext(ctx, updateQuery, args...)
	if err != nil {
		return false, err
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return false, err
	}
	return affected > 0, nil
}
