package store

import (
	"context"
	"database/sql"
	stderrors "errors"
	"fmt"
	"time"

	"tidepool/internal/errors"
)

// StoredInboundActivity is a direct activity a hosted Group admitted from a
// remote actor, kept for the Group to re-announce: Body is the verbatim
// signed request body, SubjectURI the at-uri of the hosted subject it is
// about. RecordCID is, for a remote author's Create or Update of a post, the
// CID of the post record version it produced ("" for any other activity).
type StoredInboundActivity struct {
	ActivityID   string
	GroupDID     string
	ActorID      string
	ActivityType string
	Body         []byte
	SubjectURI   string
	RecordCID    string
	ReceivedAt   time.Time
}

// InsertStoredInboundActivityTx stores activity on the caller's tx and
// reports whether this call stored it: an activity id already stored keeps
// its row and reports false, so only the first admission of an activity
// re-announces it.
func InsertStoredInboundActivityTx(ctx context.Context, tx *sql.Tx, activity StoredInboundActivity) (bool, error) {
	if tx == nil {
		return false, errors.NewValidationError("tx", "must not be nil")
	}
	for field, missing := range map[string]bool{
		"activity_id":   activity.ActivityID == "",
		"group_did":     activity.GroupDID == "",
		"actor_id":      activity.ActorID == "",
		"activity_type": activity.ActivityType == "",
		"body":          len(activity.Body) == 0,
		"subject_uri":   activity.SubjectURI == "",
		"received_at":   activity.ReceivedAt.IsZero(),
	} {
		if missing {
			return false, errors.NewValidationError(field, "must be set")
		}
	}
	result, err := tx.ExecContext(ctx, `
		INSERT INTO stored_inbound_activities
			(activity_id, group_did, actor_id, activity_type, body, subject_uri, record_cid, received_at)
		VALUES ($1, $2, $3, $4, $5, $6, NULLIF($7, ''), $8)
		ON CONFLICT (activity_id) DO NOTHING`,
		activity.ActivityID, activity.GroupDID, activity.ActorID, activity.ActivityType,
		activity.Body, activity.SubjectURI, activity.RecordCID, activity.ReceivedAt)
	if err != nil {
		return false, fmt.Errorf("store inbound activity %s: %w", activity.ActivityID, err)
	}
	n, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("store inbound activity %s: rows affected: %w", activity.ActivityID, err)
	}
	return n == 1, nil
}

// StoredInboundForRecordTx is the activity of activityType (Create or
// Update) stored in groupDID for subjectURI that produced the record version
// recordCID (a remote author's Create or Update of a post), or nil when none
// did. Several can have produced it (an edit reverting to an earlier text
// produces that text's CID again): the latest received is the one peers
// have not applied yet.
func StoredInboundForRecordTx(ctx context.Context, tx *sql.Tx, groupDID, subjectURI, activityType, recordCID string) (*StoredInboundActivity, error) {
	if tx == nil {
		return nil, errors.NewValidationError("tx", "must not be nil")
	}
	activity := StoredInboundActivity{GroupDID: groupDID, SubjectURI: subjectURI, ActivityType: activityType, RecordCID: recordCID}
	err := tx.QueryRowContext(ctx, `
		SELECT activity_id, actor_id, body, received_at
		  FROM stored_inbound_activities
		 WHERE group_did = $1 AND subject_uri = $2 AND activity_type = $3 AND record_cid = $4
		 ORDER BY received_at DESC, activity_id DESC
		 LIMIT 1`, groupDID, subjectURI, activityType, recordCID).
		Scan(&activity.ActivityID, &activity.ActorID, &activity.Body, &activity.ReceivedAt)
	if stderrors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("stored inbound activity of %s at %s: %w", subjectURI, recordCID, err)
	}
	return &activity, nil
}

// OutboundActivityExistsTx reports whether an outbound activity with id
// activityID was ever enqueued.
func OutboundActivityExistsTx(ctx context.Context, tx *sql.Tx, activityID string) (bool, error) {
	if tx == nil {
		return false, errors.NewValidationError("tx", "must not be nil")
	}
	var found bool
	if err := tx.QueryRowContext(ctx,
		`SELECT EXISTS (SELECT 1 FROM outbound_activities WHERE activity_id = $1)`, activityID).Scan(&found); err != nil {
		return false, fmt.Errorf("outbound activity %s: %w", activityID, err)
	}
	return found, nil
}

// ProbeJSONBTx converts payload to jsonb in tx under a savepoint and returns
// Postgres's refusal, if any, with tx still usable: a data exception or
// program limit (SQLSTATE class 22 or 54) means the payload can never be
// stored in a jsonb column.
func ProbeJSONBTx(ctx context.Context, tx *sql.Tx, payload []byte) error {
	if tx == nil {
		return errors.NewValidationError("tx", "must not be nil")
	}
	if _, err := tx.ExecContext(ctx, `SAVEPOINT probe_jsonb`); err != nil {
		return fmt.Errorf("savepoint for jsonb probe: %w", err)
	}
	if _, probeErr := tx.ExecContext(ctx, `SELECT $1::text::jsonb`, string(payload)); probeErr != nil {
		if _, err := tx.ExecContext(ctx, `ROLLBACK TO SAVEPOINT probe_jsonb`); err != nil {
			return fmt.Errorf("roll back jsonb probe: %w (probe: %w)", err, probeErr)
		}
		return fmt.Errorf("convert payload to jsonb: %w", probeErr)
	}
	if _, err := tx.ExecContext(ctx, `RELEASE SAVEPOINT probe_jsonb`); err != nil {
		return fmt.Errorf("release jsonb probe: %w", err)
	}
	return nil
}

// HasStoredInboundForSubjectTx reports whether groupDID holds a stored
// activity that produced a record version of subjectURI: the subject is a
// remote author's post, written by Tidepool from that author's activities.
func HasStoredInboundForSubjectTx(ctx context.Context, tx *sql.Tx, groupDID, subjectURI string) (bool, error) {
	if tx == nil {
		return false, errors.NewValidationError("tx", "must not be nil")
	}
	var found bool
	if err := tx.QueryRowContext(ctx, `
		SELECT EXISTS (SELECT 1 FROM stored_inbound_activities
		                WHERE group_did = $1 AND subject_uri = $2 AND record_cid IS NOT NULL)`,
		groupDID, subjectURI).Scan(&found); err != nil {
		return false, fmt.Errorf("stored inbound activities of %s: %w", subjectURI, err)
	}
	return found, nil
}

// StoredInboundActivityExists reports whether a direct activity with id
// activityID is stored.
func StoredInboundActivityExists(ctx context.Context, db *sql.DB, activityID string) (bool, error) {
	var found bool
	if err := db.QueryRowContext(ctx,
		`SELECT EXISTS (SELECT 1 FROM stored_inbound_activities WHERE activity_id = $1)`, activityID).Scan(&found); err != nil {
		return false, fmt.Errorf("stored inbound activity %s: %w", activityID, err)
	}
	return found, nil
}

// LatestStoredInboundTx is the latest activity of activityType stored in
// groupDID for subjectURI, whatever record version it produced, or nil when
// none is stored.
func LatestStoredInboundTx(ctx context.Context, tx *sql.Tx, groupDID, subjectURI, activityType string) (*StoredInboundActivity, error) {
	if tx == nil {
		return nil, errors.NewValidationError("tx", "must not be nil")
	}
	activity := StoredInboundActivity{GroupDID: groupDID, SubjectURI: subjectURI, ActivityType: activityType}
	var recordCID sql.NullString
	err := tx.QueryRowContext(ctx, `
		SELECT activity_id, actor_id, body, record_cid, received_at
		  FROM stored_inbound_activities
		 WHERE group_did = $1 AND subject_uri = $2 AND activity_type = $3
		 ORDER BY received_at DESC, activity_id DESC
		 LIMIT 1`, groupDID, subjectURI, activityType).
		Scan(&activity.ActivityID, &activity.ActorID, &activity.Body, &recordCID, &activity.ReceivedAt)
	if stderrors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("latest stored %s of %s: %w", activityType, subjectURI, err)
	}
	activity.RecordCID = recordCID.String
	return &activity, nil
}
