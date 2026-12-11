package store

import (
	"context"
	"database/sql"
	stderrors "errors"
	"fmt"

	"github.com/lib/pq"

	"tidepool/internal/errors"
)

type postgresOutboundActivities struct {
	db *sql.DB
}

// NewOutboundActivities creates the postgres-backed outbound_activities
// repository.
func NewOutboundActivities(db *sql.DB) OutboundActivities {
	return &postgresOutboundActivities{db: db}
}

const outboundActivityColumns = `
	activity_id, actor_did, kind, payload, parent_at_uri, created_at, media_ready_at, object_at_uri,
	inner_author_did, inner_kind`

func (r *postgresOutboundActivities) Insert(ctx context.Context, activity OutboundActivity) (bool, error) {
	return r.insert(ctx, r.db, activity)
}

func (r *postgresOutboundActivities) InsertTx(ctx context.Context, tx *sql.Tx, activity OutboundActivity) (bool, error) {
	if tx == nil {
		return false, errors.NewValidationError("tx", "must not be nil")
	}
	return r.insert(ctx, tx, activity)
}

func (r *postgresOutboundActivities) insert(ctx context.Context, q execer, activity OutboundActivity) (bool, error) {
	// ON CONFLICT DO NOTHING makes the canonical payload immutable: a
	// redelivery re-derives the SAME id and re-inserts, and the row a peer may
	// already hold must never be rewritten under it. inserted reports whether a
	// fresh row landed (rows affected == 1), never overwriting.
	// created_at is the insert's own clock, not the transaction's start, so
	// the activities one transaction enqueues (a restore's Undo{Delete}, then
	// its Update) keep their order under ORDER BY created_at, activity_id
	// (LatestAnnounceCancelledTx, markOwedUpdate).
	query := `
		INSERT INTO outbound_activities (activity_id, actor_did, kind, payload, parent_at_uri, object_at_uri,
		                                 inner_author_did, inner_kind, created_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, clock_timestamp())
		ON CONFLICT (activity_id) DO NOTHING`

	result, err := q.ExecContext(ctx, query,
		activity.ActivityID, activity.ActorDID, activity.Kind, activity.Payload, activity.ParentATURI, activity.ObjectATURI,
		activity.InnerAuthorDID, activity.InnerKind)
	if err != nil {
		return false, fmt.Errorf("insert outbound_activity %q: %w", activity.ActivityID, err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("insert outbound_activity %q: rows affected: %w", activity.ActivityID, err)
	}
	return affected == 1, nil
}

func (r *postgresOutboundActivities) Get(ctx context.Context, activityID string) (*OutboundActivity, error) {
	query := `SELECT` + outboundActivityColumns + ` FROM outbound_activities WHERE activity_id = $1`
	activity, err := scanOutboundActivity(r.db.QueryRowContext(ctx, query, activityID))
	if err != nil {
		if stderrors.Is(err, sql.ErrNoRows) {
			return nil, errors.NewNotFoundError("outbound_activity", activityID)
		}
		return nil, fmt.Errorf("get outbound_activity %q: %w", activityID, err)
	}
	return activity, nil
}

func (r *postgresOutboundActivities) MarkMediaReady(ctx context.Context, activityID string) error {
	query := `
		UPDATE outbound_activities
		   SET media_ready_at = COALESCE(media_ready_at, now())
		 WHERE activity_id = $1`
	result, err := r.db.ExecContext(ctx, query, activityID)
	if err != nil {
		return fmt.Errorf("mark outbound_activity %q media ready: %w", activityID, err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("mark outbound_activity %q media ready: rows affected: %w", activityID, err)
	}
	if affected == 0 {
		return errors.NewNotFoundError("outbound_activity", activityID)
	}
	return nil
}

func scanOutboundActivity(row rowScanner) (*OutboundActivity, error) {
	var activity OutboundActivity
	var mediaReadyAt sql.NullTime
	err := row.Scan(
		&activity.ActivityID, &activity.ActorDID, &activity.Kind,
		&activity.Payload, &activity.ParentATURI, &activity.CreatedAt, &mediaReadyAt,
		&activity.ObjectATURI, &activity.InnerAuthorDID, &activity.InnerKind,
	)
	if err != nil {
		return nil, err
	}
	if mediaReadyAt.Valid {
		activity.MediaReadyAt = &mediaReadyAt.Time
	}
	return &activity, nil
}

// ModerationPersonDID keys the service moderation Person
// (personas.ModerationPersonDID), the actor of every removal and restore no
// roster persona acts.
const ModerationPersonDID = "did:tidepool:moderation"

// Inner kinds of a Group's moderation Announces (outbound_activities
// inner_kind, mirrored as outbound.InnerKindModeration*): a removal's Delete
// with a summary and a restore's Undo of it, a ban's Block and an unban's
// Undo of it, and an Add or Remove on the Group's moderators collection.
// They are not the author's retractions and not outward work of the
// moderator's: no consent decision cancels or holds them
// (cancelOutwardForActor), and the worker sends one whose moderator cannot
// act as the service Person's instead. A cancelled ban or roster Announce
// records its ban or role record owed (RecordOwedFromCancelledAnnounceTx).
const (
	InnerKindModerationDelete     = "moderation_delete"
	InnerKindModerationUndoDelete = "moderation_undo_delete"
	InnerKindModerationBlock      = "moderation_block"
	InnerKindModerationUndoBlock  = "moderation_undo_block"
	InnerKindModerationAdd        = "moderation_add"
	InnerKindModerationRemove     = "moderation_remove"
)

// ModerationInnerKinds lists the moderation inner kinds.
var ModerationInnerKinds = []string{
	InnerKindModerationDelete, InnerKindModerationUndoDelete,
	InnerKindModerationBlock, InnerKindModerationUndoBlock,
	InnerKindModerationAdd, InnerKindModerationRemove,
}

// ReassignModerationActivityTx rewrites, on the caller's transaction, the
// moderation Announce activityID acted by fromAuthorDID to payload with no
// inner author (the service Person acting it instead). It reports whether
// the row was rewritten: false when it was already reassigned or is not a
// moderation Announce of fromAuthorDID. Its deliveries keep their places in
// the queue, and those already sent are not sent again. A rewrite clears
// their reroute_reason (DeliveryAwaitingServicePerson): the service Person
// they waited for acts them now.
func ReassignModerationActivityTx(ctx context.Context, tx *sql.Tx, activityID, fromAuthorDID string, payload []byte) (bool, error) {
	if tx == nil {
		return false, errors.NewValidationError("tx", "must not be nil")
	}
	result, err := tx.ExecContext(ctx, `
		UPDATE outbound_activities
		SET payload = $3, inner_author_did = NULL
		WHERE activity_id = $1 AND inner_author_did = $2 AND inner_kind = ANY($4)`,
		activityID, fromAuthorDID, payload, pq.Array(ModerationInnerKinds))
	if err != nil {
		return false, fmt.Errorf("reassign moderation activity %q: %w", activityID, err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("reassign moderation activity %q: rows affected: %w", activityID, err)
	}
	if affected != 1 {
		return false, nil
	}
	// The Announce is the service Person's now: nothing of it waits for
	// that Person any more (DeliveryAwaitingServicePerson).
	if _, err := tx.ExecContext(ctx, `
		UPDATE outbound_deliveries SET reroute_reason = '', updated_at = now()
		WHERE activity_id = $1 AND reroute_reason <> ''`, activityID); err != nil {
		return false, fmt.Errorf("reassign moderation activity %q: clear reroute reason: %w", activityID, err)
	}
	return true, nil
}
