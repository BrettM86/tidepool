package store

import (
	"context"
	"database/sql"
	stderrors "errors"
	"fmt"
	"time"

	"tidepool/internal/errors"
)

// IDWalk is one host's by-id walk across its listing gap (migration 071).
// NextID is the first id not yet read and EndID the last id of the range.
// CompletedAt is nil until the walk passes EndID.
type IDWalk struct {
	Host        string
	NextID      int64
	EndID       int64
	CompletedAt *time.Time
}

// IDWalkCommunity is one community a by-id walk found.
type IDWalkCommunity struct {
	ActorID string
	Name    string
	Title   string
	NSFW    bool
}

// InstanceIDWalks stores each host's by-id walk and the communities it found.
type InstanceIDWalks interface {
	// Get returns host's walk, or a NotFound error when there is none.
	Get(ctx context.Context, host string) (*IDWalk, error)
	// Start creates host's walk over startID..endID. It does nothing when the
	// host already has a walk, completed or not.
	Start(ctx context.Context, host string, startID, endID int64) error
	// Advance stores nextID, the communities found (a community found again
	// takes its new name, title and nsfw flag) and, with completed, the walk's
	// completion, in one transaction.
	Advance(ctx context.Context, host string, nextID int64, found []IDWalkCommunity, completed bool) error
	// Found lists the communities host's walk found, by actor id.
	Found(ctx context.Context, host string) ([]IDWalkCommunity, error)
}

type postgresInstanceIDWalks struct {
	db *sql.DB
}

// NewInstanceIDWalks creates the postgres-backed id walk repository.
func NewInstanceIDWalks(db *sql.DB) InstanceIDWalks {
	return &postgresInstanceIDWalks{db: db}
}

func (r *postgresInstanceIDWalks) Get(ctx context.Context, host string) (*IDWalk, error) {
	walk := IDWalk{Host: host}
	var completedAt sql.NullTime
	err := r.db.QueryRowContext(ctx,
		`SELECT next_id, end_id, completed_at FROM instance_id_walks WHERE host = $1`, host).
		Scan(&walk.NextID, &walk.EndID, &completedAt)
	if err != nil {
		if stderrors.Is(err, sql.ErrNoRows) {
			return nil, errors.NewNotFoundError("instance_id_walk", host)
		}
		return nil, fmt.Errorf("get id walk of %q: %w", host, err)
	}
	if completedAt.Valid {
		walk.CompletedAt = &completedAt.Time
	}
	return &walk, nil
}

func (r *postgresInstanceIDWalks) Start(ctx context.Context, host string, startID, endID int64) error {
	_, err := r.db.ExecContext(ctx,
		`INSERT INTO instance_id_walks (host, next_id, end_id) VALUES ($1, $2, $3)
		 ON CONFLICT (host) DO NOTHING`, host, startID, endID)
	if err != nil {
		return fmt.Errorf("start id walk of %q: %w", host, err)
	}
	return nil
}

func (r *postgresInstanceIDWalks) Advance(ctx context.Context, host string, nextID int64, found []IDWalkCommunity, completed bool) error {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("advance id walk of %q: begin: %w", host, err)
	}
	defer func() { _ = tx.Rollback() }()
	updated, err := tx.ExecContext(ctx,
		`UPDATE instance_id_walks
		 SET next_id = $2, completed_at = CASE WHEN $3 THEN COALESCE(completed_at, now()) ELSE completed_at END
		 WHERE host = $1`, host, nextID, completed)
	if err != nil {
		return fmt.Errorf("advance id walk of %q: %w", host, err)
	}
	rows, err := updated.RowsAffected()
	if err != nil {
		return fmt.Errorf("advance id walk of %q: rows affected: %w", host, err)
	}
	if rows == 0 {
		return errors.NewNotFoundError("instance_id_walk", host)
	}
	for _, community := range found {
		_, err := tx.ExecContext(ctx,
			`INSERT INTO instance_id_walk_communities (actor_id, host, name, title, nsfw)
			 VALUES ($1, $2, $3, $4, $5)
			 ON CONFLICT (actor_id) DO UPDATE SET name = EXCLUDED.name, title = EXCLUDED.title, nsfw = EXCLUDED.nsfw`,
			community.ActorID, host, community.Name, community.Title, community.NSFW)
		if err != nil {
			return fmt.Errorf("advance id walk of %q: store %q: %w", host, community.ActorID, err)
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("advance id walk of %q: commit: %w", host, err)
	}
	return nil
}

func (r *postgresInstanceIDWalks) Found(ctx context.Context, host string) ([]IDWalkCommunity, error) {
	rows, err := r.db.QueryContext(ctx,
		`SELECT actor_id, name, title, nsfw FROM instance_id_walk_communities
		 WHERE host = $1 ORDER BY actor_id`, host)
	if err != nil {
		return nil, fmt.Errorf("list id walk communities of %q: %w", host, err)
	}
	defer func() { _ = rows.Close() }()
	var found []IDWalkCommunity
	for rows.Next() {
		var community IDWalkCommunity
		if err := rows.Scan(&community.ActorID, &community.Name, &community.Title, &community.NSFW); err != nil {
			return nil, fmt.Errorf("scan id walk community of %q: %w", host, err)
		}
		found = append(found, community)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list id walk communities of %q: %w", host, err)
	}
	return found, nil
}
