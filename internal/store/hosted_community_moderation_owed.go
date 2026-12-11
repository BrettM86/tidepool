package store

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/lib/pq"

	"tidepool/internal/errors"
)

// groupRecordModerationKinds are the inner kinds of a Group's Announces of
// a ban or role record: a ban's Block and an unban's Undo of it, a roster
// Add and a roster Remove. Each such Announce carries the record's at-uri
// as its object_at_uri.
var groupRecordModerationKinds = []string{
	InnerKindModerationBlock, InnerKindModerationUndoBlock,
	InnerKindModerationAdd, InnerKindModerationRemove,
}

// RecordModerationOwedTx records, on tx, that groupDID owes its peers an
// Announce about the ban or role record at recordURI: a delivery of one was
// cancelled at claim, or nobody could act it when it was due. The resume
// replay and the reconciler's retry pass send the record's current state.
// The Group's profile record names its owed Update{Group} the same way.
func RecordModerationOwedTx(ctx context.Context, tx *sql.Tx, groupDID, recordURI string) error {
	if recordURI == "" {
		return fmt.Errorf("record the cancelled moderation Announce of %s owed: it names no record", groupDID)
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO hosted_community_moderation_owed (record_uri, community_did)
		VALUES ($1, $2)
		ON CONFLICT (record_uri) DO NOTHING`, recordURI, groupDID); err != nil {
		return fmt.Errorf("record the moderation Announce of %s in %s owed: %w", recordURI, groupDID, err)
	}
	return nil
}

// OwedModerationRecordsForUpdateTx returns, locked on tx in at-uri order,
// the ban and role records of groupDID whose Announces are owed.
func OwedModerationRecordsForUpdateTx(ctx context.Context, tx *sql.Tx, groupDID string) ([]string, error) {
	return owedModerationRecordsTx(ctx, tx, groupDID, " FOR UPDATE")
}

// OwedModerationRecordsTx is OwedModerationRecordsForUpdateTx without the
// row locks: the resume hook reads it to take the roster personas' locks
// before the fanout resume locks any delivery row.
func OwedModerationRecordsTx(ctx context.Context, tx *sql.Tx, groupDID string) ([]string, error) {
	return owedModerationRecordsTx(ctx, tx, groupDID, "")
}

func owedModerationRecordsTx(ctx context.Context, tx *sql.Tx, groupDID, lock string) ([]string, error) {
	if tx == nil {
		return nil, errors.NewValidationError("tx", "must not be nil")
	}
	rows, err := tx.QueryContext(ctx, `
		SELECT record_uri FROM hosted_community_moderation_owed
		WHERE community_did = $1
		ORDER BY record_uri`+lock, groupDID)
	if err != nil {
		return nil, fmt.Errorf("owed moderation records of %s: %w", groupDID, err)
	}
	defer func() { _ = rows.Close() }()
	var records []string
	for rows.Next() {
		var record string
		if err := rows.Scan(&record); err != nil {
			return nil, fmt.Errorf("owed moderation records of %s: scan: %w", groupDID, err)
		}
		records = append(records, record)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("owed moderation records of %s: %w", groupDID, err)
	}
	return records, nil
}

// DeleteOwedModerationTx drops the owed marker of the record at recordURI.
func DeleteOwedModerationTx(ctx context.Context, tx *sql.Tx, recordURI string) error {
	if tx == nil {
		return errors.NewValidationError("tx", "must not be nil")
	}
	if _, err := tx.ExecContext(ctx,
		`DELETE FROM hosted_community_moderation_owed WHERE record_uri = $1`, recordURI); err != nil {
		return fmt.Errorf("drop the owed marker of %s: %w", recordURI, err)
	}
	return nil
}

// ReviveModerationAnnouncesTx sets groupDID's Announces about the record at
// recordURI (a Block, Undo{Block}, Add or Remove) whose deliveries to
// inboxes were cancelled at claim, because the Group did not federate or
// nobody could act them, back to pending, due now, handing back the
// attempt their cancelled claim charged, and returns how many it revived. A revived delivery keeps its seq, so
// each inbox receives the record's Announces in the order they were
// enqueued. A Block whose endTime is not after now stays cancelled
// (CancelClassBlockEnded's reason). A Block, Add or Remove also stays
// cancelled when a later Announce of the same record at the same ordering
// key was delivered or is being delivered, since it would land after it
// and undo it.
//
// An Undo{Block} is revived even then (final review r8 Suggestion 4): a
// peer may have ignored the later Block (PieFed keeps a standing ban), so
// the ban it undoes would stand there for good. When a later Block of the
// record was delivered or is being delivered after such an Undo and the ban
// is still in the mirror (hosted_community_bans), the kept Block
// (hosted_community_ban_blocks) is dropped, so the replay
// (replayRecordStateTx) announces the ban in force again, after the Undo.
// With the ban gone the kept Block stays (final review r11 S9): it is the
// later Block, and the replay's unban must undo it by its id.
func ReviveModerationAnnouncesTx(ctx context.Context, tx *sql.Tx, groupDID, recordURI string, inboxes []string, now time.Time) (int64, error) {
	if tx == nil {
		return 0, errors.NewValidationError("tx", "must not be nil")
	}
	if len(inboxes) == 0 {
		return 0, nil
	}
	const laterSentOnTheLine = `
		      SELECT 1 FROM outbound_deliveries r
		      JOIN outbound_activities ra ON ra.activity_id = r.activity_id
		      WHERE ra.actor_did = $1 AND ra.object_at_uri = $2
		        AND r.ordering_key = %[1]s.ordering_key AND r.seq > %[1]s.seq
		        AND (r.state = 'delivered' OR (r.state = 'pending' AND r.claimed_until IS NOT NULL))`
	var revived int64
	if err := tx.QueryRowContext(ctx, `
		WITH revived AS (
			UPDATE outbound_deliveries d
			SET state = 'pending', claimed_until = NULL, next_attempt_at = now(),
			    attempts = GREATEST(d.attempts - 1, 0), last_error_class = '', host_held_at = NULL, updated_at = now()
			FROM outbound_activities a
			WHERE a.activity_id = d.activity_id
			  AND a.actor_did = $1 AND a.object_at_uri = $2 AND a.inner_kind = ANY($3)
			  AND d.state = 'cancelled' AND d.last_error_class = ANY($4)
			  AND d.target_inbox = ANY($5)
			  AND NOT (a.inner_kind = '`+InnerKindModerationBlock+`'
			           AND a.payload->'object'->>'endTime' IS NOT NULL
			           AND (a.payload->'object'->>'endTime')::timestamptz <= $6)
			  AND (a.inner_kind = '`+InnerKindModerationUndoBlock+`' OR NOT EXISTS (`+fmt.Sprintf(laterSentOnTheLine, "d")+`
			        AND ra.inner_kind = ANY($3)))
			RETURNING d.ordering_key, d.seq, a.inner_kind
		), reblock AS (
			DELETE FROM hosted_community_ban_blocks
			WHERE record_uri = $2
			  AND EXISTS (SELECT 1 FROM hosted_community_bans b
			              WHERE b.community_did = $1 AND b.record_uri = $2)
			  AND EXISTS (SELECT 1 FROM revived v
			              WHERE v.inner_kind = '`+InnerKindModerationUndoBlock+`'
			                AND EXISTS (`+fmt.Sprintf(laterSentOnTheLine, "v")+`
			                  AND ra.inner_kind = '`+InnerKindModerationBlock+`'))
			RETURNING 1
		)
		-- A data-modifying WITH runs to completion whether or not it is read.
		SELECT count(*) FROM revived`,
		groupDID, recordURI, pq.Array(groupRecordModerationKinds),
		pq.Array([]string{CancelClassGroupNotFederating, CancelClassModerationActorAbsent}),
		pq.Array(inboxes), now).Scan(&revived); err != nil {
		return 0, fmt.Errorf("revive cancelled Announces of %s in %s: %w", recordURI, groupDID, err)
	}
	return revived, nil
}

// FederatingGroupsWithOwedModeration returns, in DID order, up to limit
// hosted Groups after the DID after that federate (federatesSQL; the
// global switch is the caller's) and hold an owed ban or role record (hosted_community_moderation_owed).
func FederatingGroupsWithOwedModeration(ctx context.Context, db *sql.DB, after string, limit int) ([]string, error) {
	if limit <= 0 {
		return nil, errors.NewValidationError("limit", "must be positive")
	}
	rows, err := db.QueryContext(ctx, `
		SELECT hc.did
		FROM hosted_communities hc
		WHERE hc.did > $1
		  AND `+federatesSQL+`
		  AND EXISTS (SELECT 1 FROM hosted_community_moderation_owed o WHERE o.community_did = hc.did)
		ORDER BY hc.did
		LIMIT $2`, after, limit)
	if err != nil {
		return nil, fmt.Errorf("federating Groups with owed moderation: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var groups []string
	for rows.Next() {
		var did string
		if err := rows.Scan(&did); err != nil {
			return nil, fmt.Errorf("federating Groups with owed moderation: scan: %w", err)
		}
		groups = append(groups, did)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("federating Groups with owed moderation: %w", err)
	}
	return groups, nil
}
