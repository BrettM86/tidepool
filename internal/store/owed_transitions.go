package store

import (
	"context"
	"database/sql"
	"encoding/json"
	stderrors "errors"
	"fmt"
	"strings"
	"time"

	"github.com/lib/pq"

	"tidepool/internal/errors"
)

// RecordOwedFromCancelledAnnounceTx records, on tx, the transition a Group's
// Announce leaves owed when a delivery of it is cancelled because the Group
// does not federate (CancelClassGroupNotFederating), or, for a moderation
// Announce, because nobody can act it (CancelClassModerationActorAbsent): an
// Update of an
// announced, removed or held subject is update_owed, the author's Delete of a deleted subject
// delete_owed, and the Group vote Undo whose id the Announce embeds undo_owed
// on its outbound_votes row. The subject is the Announce's object at-uri, a
// remote author's stored activity of the embedded id, or, for a native
// Delete, the at-uri the embedded object's /ap/object/ URL names. A
// moderation Announce (a removal's Delete, a restore's Undo of it) marks
// the subject whose removal_delete_id is that Delete partly announced
// (markRemovalPartialTx), so the replay sends its current removal state
// again, and a restore's also leaves the Update enqueued with or after it
// owed (markRestoreUpdateOwedTx); the service Person's Delete of a deleted subject whose remote
// author deleted their account, which records the subject as its object
// at-uri, leaves that subject delete_owed. A ban's Block or Undo{Block}, or a roster Add or Remove, records
// its ban or role record (the Announce's object_at_uri) owed in
// hosted_community_moderation_owed, so the replay revives its cancelled
// deliveries and sends the record's current state. A row that already
// carries a transition (create_withheld included) is left as it is. A
// deleted Group's Announce of its own Delete{Group} clears the Group's
// enqueued mark, so the owed-Delete retry sends it again
// (recordGroupDeleteOwedTx). Any other Announce (a Create, a Like, the
// Group's other lifecycle) records nothing. A vote Undo whose row is gone, or a remote voter's,
// marks the Group (markGroupVoteUndosOwedTx), so the owed-transition retry
// reads it and the resume replay revives its cancelled deliveries
// (ReviveGroupVoteUndosTx). The caller, the worker's
// cancelGroupNotFederating or cancelModerationActorAbsent, holds the Group's hosted community row lock
// (when the worker has a hosted-communities store); the state or vote row is
// locked here, before the delivery row.
func RecordOwedFromCancelledAnnounceTx(ctx context.Context, tx *sql.Tx, activity *OutboundActivity) error {
	if tx == nil {
		return errors.NewValidationError("tx", "must not be nil")
	}
	if activity.Kind != "Announce" {
		return nil
	}
	if !activity.InnerKind.Valid {
		return recordGroupDeleteOwedTx(ctx, tx, activity)
	}
	var announce struct {
		Object struct {
			ID     string          `json:"id"`
			Object json.RawMessage `json:"object"`
		} `json:"object"`
	}
	if err := json.Unmarshal(activity.Payload, &announce); err != nil || announce.Object.ID == "" {
		switch activity.InnerKind.String {
		case "Update", "Delete", "Undo", InnerKindModerationDelete, InnerKindModerationUndoDelete,
			InnerKindModerationBlock, InnerKindModerationUndoBlock, InnerKindModerationAdd, InnerKindModerationRemove:
			// Its owed transition cannot be read: the cancel fails (the
			// worker logs it at Error) rather than drop what is owed.
			return fmt.Errorf("record the cancelled Announce %s owed: its %s payload names no inner activity",
				activity.ActivityID, activity.InnerKind.String)
		}
		return nil
	}
	innerID, groupDID := announce.Object.ID, activity.ActorDID
	switch activity.InnerKind.String {
	case "Update":
		subject := activity.ObjectATURI
		if subject == "" {
			var err error
			if subject, err = storedSubjectOf(ctx, tx, innerID); err != nil {
				return err
			}
		}
		return markOwedUpdate(ctx, tx, groupDID, subject, activity.ActivityID)
	case "Delete":
		subject, err := storedSubjectOf(ctx, tx, innerID)
		if err != nil {
			return err
		}
		if subject == "" {
			subject = nativeObjectATURI(announce.Object.Object)
		}
		return markOwedSubject(ctx, tx, groupDID, subject, "deleted", UnsentDeleteOwed)
	case InnerKindModerationDelete:
		if err := markRemovalPartialTx(ctx, tx, groupDID, innerID); err != nil {
			return err
		}
		// The service Person's Delete of a deleted subject (its remote
		// author deleted their account) records the subject it names; a
		// removal's Announce names none.
		return markOwedSubject(ctx, tx, groupDID, activity.ObjectATURI, "deleted", UnsentDeleteOwed)
	case InnerKindModerationBlock, InnerKindModerationUndoBlock, InnerKindModerationAdd, InnerKindModerationRemove:
		return RecordModerationOwedTx(ctx, tx, groupDID, activity.ObjectATURI)
	case InnerKindModerationUndoDelete:
		var undone struct {
			ID string `json:"id"`
		}
		if err := json.Unmarshal(announce.Object.Object, &undone); err != nil || undone.ID == "" {
			return fmt.Errorf("record the cancelled restore %s owed: its Undo names no Delete", innerID)
		}
		if err := markRemovalPartialTx(ctx, tx, groupDID, undone.ID); err != nil {
			return err
		}
		return markRestoreUpdateOwedTx(ctx, tx, groupDID, undone.ID, activity.ActivityID)
	case "Undo":
		result, err := tx.ExecContext(ctx, `
			UPDATE outbound_votes SET unsent_transition = $3, updated_at = now()
			WHERE retraction_activity_id = $1 AND community_did = $2
			  AND (unsent_transition IS NULL OR unsent_transition = $3)`,
			innerID, groupDID, UnsentUndoOwed)
		if err != nil {
			return fmt.Errorf("record owed Undo %s: %w", innerID, err)
		}
		marked, err := result.RowsAffected()
		if err != nil {
			return fmt.Errorf("record owed Undo %s: rows affected: %w", innerID, err)
		}
		if marked == 0 {
			return markGroupVoteUndosOwedTx(ctx, tx, groupDID)
		}
	}
	return nil
}

// markGroupVoteUndosOwedTx records on groupDID's hosted community row that a
// delivery of one of its vote Undo Announces was cancelled at claim with no
// outbound_votes row to mark (vote_undos_owed_at), so
// FederatingGroupsWithOwedTransitions reads the Group until the replay has
// revived those deliveries (ClearGroupVoteUndosOwedTx).
func markGroupVoteUndosOwedTx(ctx context.Context, tx *sql.Tx, groupDID string) error {
	if _, err := tx.ExecContext(ctx, `
		UPDATE hosted_communities SET vote_undos_owed_at = now()
		WHERE did = $1 AND vote_undos_owed_at IS NULL`, groupDID); err != nil {
		return fmt.Errorf("record vote Undos of %s owed: %w", groupDID, err)
	}
	return nil
}

// ClearGroupVoteUndosOwedTx clears groupDID's vote_undos_owed_at once the
// resume replay has revived its cancelled vote Undos
// (ReviveGroupVoteUndosTx) in tx, which holds the Group's hosted community
// row lock, as the worker's cancel that sets it does.
func ClearGroupVoteUndosOwedTx(ctx context.Context, tx *sql.Tx, groupDID string) error {
	if tx == nil {
		return errors.NewValidationError("tx", "must not be nil")
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE hosted_communities SET vote_undos_owed_at = NULL
		WHERE did = $1 AND vote_undos_owed_at IS NOT NULL`, groupDID); err != nil {
		return fmt.Errorf("clear owed vote Undos of %s: %w", groupDID, err)
	}
	return nil
}

// markRemovalPartialTx records, on groupDID's state row whose last
// announced Delete is deleteID, that a delivery of its latest removal or
// restore was cancelled at claim (AnnouncedRemovalPartial). Deliveries are
// per inbox and the state per subject, so one inbox's cancel cannot tell
// what the other inboxes hold: the replay sends the subject's current
// removal state again, whichever it is. An Announce of an earlier episode
// (the row has announced a newer Delete since) marks nothing: the newer
// episode's activities settle what each peer holds.
func markRemovalPartialTx(ctx context.Context, tx *sql.Tx, groupDID, deleteID string) error {
	if _, err := tx.ExecContext(ctx, `
		UPDATE group_announce_states SET announced_removal = $3, updated_at = now()
		WHERE group_did = $1 AND removal_delete_id = $2 AND announced_removal IS NOT NULL`,
		groupDID, deleteID, AnnouncedRemovalPartial); err != nil {
		return fmt.Errorf("record the removal of %s in %s partly announced: %w", deleteID, groupDID, err)
	}
	return nil
}

// markRestoreUpdateOwedTx records update_owed (markOwedUpdate) on groupDID's
// state row whose removal Delete is deleteID when an Update Announce of its
// subject was enqueued with or after the restore's Announce cancelledID (a
// restore's catch-up Update, or a live edit's since): that Update can reach
// a peer that still holds the subject removed, which ignores it, so the
// replay sends it again after the Undo. The row goes back to the version
// before the first such Update.
func markRestoreUpdateOwedTx(ctx context.Context, tx *sql.Tx, groupDID, deleteID, cancelledID string) error {
	var subject, updateID string
	err := tx.QueryRowContext(ctx, `
		SELECT s.subject_uri, u.activity_id
		FROM group_announce_states s
		JOIN LATERAL (
		    SELECT a.activity_id FROM outbound_activities a
		    WHERE a.actor_did = s.group_did AND a.object_at_uri = s.subject_uri
		      AND a.kind = 'Announce' AND a.inner_kind = 'Update'
		      AND a.created_at >= (SELECT c.created_at FROM outbound_activities c WHERE c.activity_id = $3)
		    ORDER BY a.created_at, a.activity_id LIMIT 1) u ON true
		WHERE s.group_did = $1 AND s.removal_delete_id = $2`,
		groupDID, deleteID, cancelledID).Scan(&subject, &updateID)
	if stderrors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("find the Update after the restore of %s in %s: %w", deleteID, groupDID, err)
	}
	return markOwedUpdate(ctx, tx, groupDID, subject, updateID)
}

// storedSubjectOf is the subject at-uri of the stored inbound activity
// activityID, or "" when none is stored.
func storedSubjectOf(ctx context.Context, tx *sql.Tx, activityID string) (string, error) {
	var subject string
	err := tx.QueryRowContext(ctx,
		`SELECT subject_uri FROM stored_inbound_activities WHERE activity_id = $1`, activityID).Scan(&subject)
	if stderrors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("subject of stored activity %s: %w", activityID, err)
	}
	return subject, nil
}

// nativeObjectATURI is the at-uri a native object's /ap/object/ URL names
// (the object of a Delete, as a URL or an object with an id), or "".
func nativeObjectATURI(object json.RawMessage) string {
	var id string
	if err := json.Unmarshal(object, &id); err != nil {
		var embedded struct {
			ID string `json:"id"`
		}
		if json.Unmarshal(object, &embedded) != nil {
			return ""
		}
		id = embedded.ID
	}
	_, path, found := strings.Cut(id, "/ap/object/")
	if !found || path == "" {
		return ""
	}
	return "at://" + path
}

// markOwedSubject sets unsent on groupDID's state row of subject when the
// row is in state and carries no transition.
func markOwedSubject(ctx context.Context, tx *sql.Tx, groupDID, subject, state, unsent string) error {
	if subject == "" {
		return nil
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE group_announce_states SET unsent_transition = $4, updated_at = now()
		WHERE group_did = $1 AND subject_uri = $2 AND state = $3 AND unsent_transition IS NULL`,
		groupDID, subject, state, unsent); err != nil {
		return fmt.Errorf("record %s on %s in %s: %w", unsent, subject, groupDID, err)
	}
	return nil
}

// markOwedUpdate records update_owed on groupDID's announced, removed or
// held state row of subject that carries no transition (a removed or held
// subject's waits for its restore or next acceptance), for the
// Update cancelledID whose delivery was cancelled at its claim. Some peer
// never received that Update, so the row's announced object, and the object
// of its outbox Announce{Create}, go back to the inner object of the Group's
// previous Announce of a Create or Update of the subject, the version the
// peers hold: GET /ap/object and the outbox serve it until the resume replay
// announces the owed Update. With no earlier Announce stored
// (the Group had no follower when it announced the subject), or for a remote
// author's subject (no announced object), the object is left as it is.
func markOwedUpdate(ctx context.Context, tx *sql.Tx, groupDID, subject, cancelledID string) error {
	if subject == "" {
		return nil
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE group_announce_states s
		SET unsent_transition = $3, updated_at = now(),
		    announced_object = CASE WHEN s.announced_object IS NULL THEN NULL
		                            ELSE COALESCE(p.object, s.announced_object) END,
		    outbox_item = CASE WHEN s.announced_object IS NULL OR p.object IS NULL
		                            OR jsonb_typeof(s.outbox_item->'object'->'object') IS DISTINCT FROM 'object'
		                       THEN s.outbox_item
		                       ELSE jsonb_set(s.outbox_item, '{object,object}', p.object) END
		FROM (SELECT (
		        SELECT a.payload->'object'->'object' FROM outbound_activities a
		        WHERE a.actor_did = $1 AND a.object_at_uri = $2 AND a.kind = 'Announce'
		          AND a.inner_kind IN ('Create', 'Update')
		          AND jsonb_typeof(a.payload->'object'->'object') = 'object'
		          AND a.created_at < (SELECT c.created_at FROM outbound_activities c WHERE c.activity_id = $4)
		        ORDER BY a.created_at DESC, a.activity_id DESC LIMIT 1) AS object) p
		WHERE s.group_did = $1 AND s.subject_uri = $2 AND s.state IN ('announced', 'removed', 'held')
		  AND s.unsent_transition IS NULL`,
		groupDID, subject, UnsentUpdateOwed, cancelledID); err != nil {
		return fmt.Errorf("record %s on %s in %s: %w", UnsentUpdateOwed, subject, groupDID, err)
	}
	return nil
}

// ReviveGroupNotFederatingTx sets the deliveries of activityID to inboxes
// that were cancelled because their Group did not federate
// (CancelClassGroupNotFederating) back to pending, due now, handing back
// the attempt their cancelled claim charged. A delivery cancelled
// CancelClassHostRefused stays cancelled. Delivered, poisoned and otherwise
// cancelled rows are left as they are. It is the resume replay's re-send of
// an activity enqueued under a stable id before the Group stopped federating.
func ReviveGroupNotFederatingTx(ctx context.Context, tx *sql.Tx, activityID string, inboxes []string) error {
	if tx == nil {
		return errors.NewValidationError("tx", "must not be nil")
	}
	if len(inboxes) == 0 {
		return nil
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE outbound_deliveries
		SET state = 'pending', claimed_until = NULL, next_attempt_at = now(),
		    attempts = GREATEST(attempts - 1, 0), last_error_class = '', host_held_at = NULL, updated_at = now()
		WHERE activity_id = $1 AND state = 'cancelled' AND last_error_class = $2
		  AND target_inbox = ANY($3)`,
		activityID, CancelClassGroupNotFederating, pq.Array(inboxes)); err != nil {
		return fmt.Errorf("revive cancelled deliveries of %s: %w", activityID, err)
	}
	return nil
}

// ReviveGroupVoteUndosTx sets groupDID's Announces of a vote Undo whose
// deliveries to inboxes were cancelled because the Group did not federate
// (CancelClassGroupNotFederating) back to pending, due now, handing back
// the attempt their cancelled claim charged, and returns how many it
// revived. It covers what no outbound_votes row can record: a native
// voter's Undo whose row a delivery to another inbox already settled, and
// a remote voter's re-announced Undo, which has no row. An Undo a later
// vote of the same voter on the same post superseded at that inbox's
// ordering key stays cancelled (RedrivePoisoned's rule), since the peer
// would drop the later vote. It is the resume replay's re-send of the vote
// Undos peers lack.
func ReviveGroupVoteUndosTx(ctx context.Context, tx *sql.Tx, groupDID string, inboxes []string) (int64, error) {
	if tx == nil {
		return 0, errors.NewValidationError("tx", "must not be nil")
	}
	if len(inboxes) == 0 {
		return 0, nil
	}
	result, err := tx.ExecContext(ctx, `
		UPDATE outbound_deliveries d
		SET state = 'pending', claimed_until = NULL, next_attempt_at = now(),
		    attempts = GREATEST(d.attempts - 1, 0), last_error_class = '', host_held_at = NULL, updated_at = now()
		FROM outbound_activities a
		CROSS JOIN LATERAL (SELECT `+voterSQL+` AS voter,
		                           CASE WHEN a.inner_kind IS NULL THEN a.payload
		                                ELSE a.payload->'object' END AS act) x
		WHERE a.activity_id = d.activity_id
		  AND a.actor_did = $1 AND a.kind = 'Announce' AND a.inner_kind = 'Undo'
		  -- A vote's Undo: the embedded vote, or a remote Undo naming it by
		  -- id or embedding it untyped (the gate resolved both against the
		  -- stored vote).
		  AND (x.act->'object'->>'type' IN ('Like', 'Dislike') OR jsonb_typeof(x.act->'object') = 'string'
		       OR (jsonb_typeof(x.act->'object') = 'object' AND NOT x.act->'object' ? 'type'))
		  AND d.state = 'cancelled' AND d.last_error_class = $2
		  AND d.target_inbox = ANY($3)
		  AND NOT (`+supersededVoteUndoSQL+`)`,
		groupDID, CancelClassGroupNotFederating, pq.Array(inboxes))
	if err != nil {
		return 0, fmt.Errorf("revive cancelled vote Undos of %s: %w", groupDID, err)
	}
	revived, err := result.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("revive cancelled vote Undos of %s: rows affected: %w", groupDID, err)
	}
	return revived, nil
}

// LatestAnnounceCancelledTx reports whether groupDID's latest Announce of a
// Create or Update of subjectURI (the newest outbound_activities row whose
// object_at_uri is the subject) has a delivery cancelled because the Group
// did not federate (CancelClassGroupNotFederating). While it does, the
// subject's last_announced_cid names a version some peer never received,
// so an edit back to it is no revert to what peers hold, and an Update
// owed of it is not stale. A later removal, restore or Delete Announce of
// the subject does not hide it.
func LatestAnnounceCancelledTx(ctx context.Context, tx *sql.Tx, groupDID, subjectURI string) (bool, error) {
	if tx == nil {
		return false, errors.NewValidationError("tx", "must not be nil")
	}
	var cancelled bool
	err := tx.QueryRowContext(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM outbound_deliveries d
			WHERE d.activity_id = (
				SELECT a.activity_id FROM outbound_activities a
				WHERE a.actor_did = $1 AND a.object_at_uri = $2 AND a.kind = 'Announce'
				  AND a.inner_kind IN ('Create', 'Update')
				ORDER BY a.created_at DESC, a.activity_id DESC LIMIT 1)
			  AND d.state = 'cancelled' AND d.last_error_class = $3)`,
		groupDID, subjectURI, CancelClassGroupNotFederating).Scan(&cancelled)
	if err != nil {
		return false, fmt.Errorf("latest Announce of %s in %s cancelled: %w", subjectURI, groupDID, err)
	}
	return cancelled, nil
}

// removalDeleteOwedSQL is the removal half of removalOwedSQL, spelled the
// same: a removed subject peers were sent whose Delete did not reach every
// follower. A removed Group (announcesRemovalsOnlySQL) replays only these.
const removalDeleteOwedSQL = `(state = 'removed' AND announced_removal IS DISTINCT FROM 'removed'
		  AND unsent_transition IS DISTINCT FROM 'create_withheld' AND unsent_transition IS DISTINCT FROM 'reply_held')`

// SettleUnheldRemovalTx records, on tx, groupDID's removed subjectURI's
// owed removal Delete as settled (announced_removal 'removed', no Delete
// id) when no peer may hold the subject (LockSubjectAnnouncesTx's answer,
// the caller's) and none of its Create or Update Announces still has a
// pending delivery or one held on its host: no Delete is owed of what no
// peer received, and the row stops reading as owed (removalDeleteOwedSQL).
// A pending delivery is left for the worker, whose claim decides it, and a
// host-held one goes out on its host's Restore with no subject check at
// claim (final review r8 Suggestion 5); the row stays owed until then. It reports whether the row was settled.
func SettleUnheldRemovalTx(ctx context.Context, tx *sql.Tx, groupDID, subjectURI string) (bool, error) {
	if tx == nil {
		return false, errors.NewValidationError("tx", "must not be nil")
	}
	result, err := tx.ExecContext(ctx, `
		UPDATE group_announce_states SET announced_removal = $3, updated_at = now()
		WHERE group_did = $1 AND subject_uri = $2 AND `+removalDeleteOwedSQL+`
		  AND NOT EXISTS (
		      SELECT 1 FROM outbound_deliveries d
		      JOIN outbound_activities a ON a.activity_id = d.activity_id
		      WHERE a.actor_did = $1 AND a.object_at_uri = $2 AND a.kind = 'Announce'
		        AND a.inner_kind IN ('Create', 'Update')
		        AND (d.state = 'pending' OR (d.state = 'held' AND d.held_reason = $4)))`,
		groupDID, subjectURI, AnnouncedRemovalRemoved, HeldReasonHost)
	if err != nil {
		return false, fmt.Errorf("settle the removal of %s in %s: %w", subjectURI, groupDID, err)
	}
	settled, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("settle the removal of %s in %s: rows affected: %w", subjectURI, groupDID, err)
	}
	return settled > 0, nil
}

// MarkThreadEditsUpdateOwedTx records update_owed, on tx, on groupDID's
// native comments in the thread whose root post is rootURI (only
// subjectURI's when it is not "") that are announced, carry no unsent
// transition and whose current version peers have not received: edits
// made while the root was removed whose catch-up Update the root's restore
// did not send (it failed, or the root's own Update holds the thread).
// FederatingGroupsWithOwedTransitions then reads the Group, and the replay
// sends each Update once its root may carry it. A remote author's comment
// (with a stored activity) is left as it is. The caller holds the rows'
// locks (ThreadCatchUpForUpdateTx).
func MarkThreadEditsUpdateOwedTx(ctx context.Context, tx *sql.Tx, groupDID, rootURI, subjectURI string) error {
	if tx == nil {
		return errors.NewValidationError("tx", "must not be nil")
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE group_announce_states s SET unsent_transition = $5, updated_at = now()
		WHERE s.group_did = $1 AND s.subject_kind = $2 AND s.record -> 'reply' -> 'root' ->> 'uri' = $3
		  AND ($4 = '' OR s.subject_uri = $4)
		  AND s.state = 'announced' AND s.unsent_transition IS NULL
		  AND s.accepted_cid <> '' AND s.accepted_cid <> s.last_announced_cid
		  AND NOT EXISTS (SELECT 1 FROM stored_inbound_activities i
		                  WHERE i.group_did = s.group_did AND i.subject_uri = s.subject_uri
		                    AND i.record_cid IS NOT NULL)`,
		groupDID, AnnounceSubjectComment, rootURI, subjectURI, UnsentUpdateOwed); err != nil {
		return fmt.Errorf("record the thread edits under %s in %s owed: %w", rootURI, groupDID, err)
	}
	return nil
}

// heldReplyOwedSQL is the predicate, on a group_announce_states row h, of a
// held reply its root's restore announces (or withholds) now, though no
// restore did: a reply left held because its announce failed or its
// author's persona was missing. It is held (reply_held) in state announced,
// its root is an announced post (not create_withheld) whose removal no
// follower holds (fanout.removalReachedPeers false), and its parent is not
// itself held (fanout.heldReply: reply_held and not deleted): a reply under a
// held parent waits for its parent's Create, so one under a held parent the
// community removed waits for that parent's restore and owes nothing until
// then. One under a held parent its author deleted is owed: the flush
// withholds it, since that parent never reaches peers.
const heldReplyOwedSQL = `h.unsent_transition = 'reply_held' AND h.state = 'announced'
		  AND EXISTS (SELECT 1 FROM group_announce_states r
		              WHERE r.group_did = h.group_did AND r.subject_uri = h.record -> 'reply' -> 'root' ->> 'uri'
		                AND r.subject_kind = 'post' AND r.state = 'announced'
		                AND r.unsent_transition IS DISTINCT FROM 'create_withheld'
		                AND NOT (r.removal_delete_id <> ''
		                         AND COALESCE(r.announced_removal, '') IN ('removed', 'partial')))
		  AND NOT EXISTS (SELECT 1 FROM group_announce_states p
		                  WHERE p.group_did = h.group_did AND p.subject_uri = h.record -> 'reply' -> 'parent' ->> 'uri'
		                    AND p.unsent_transition = 'reply_held' AND p.state IS DISTINCT FROM 'deleted')`

// FederatingGroupsWithOwedTransitions returns, in DID order, up to limit
// hosted Groups after the DID after that owe their followers a transition
// they may send now (the global switch is the caller's):
//   - a Group that federates (federatesSQL) holding an update_owed announce
//     state of a subject neither removed nor held (a removed one's waits for
//     its restore, a held post's for its next acceptance, a comment's under
//     a removed or held root for the root's restore) or a delete_owed one, a subject whose removal state differs from the
//     one last announced (removalOwedSQL), a held reply its root's restore
//     could announce now (heldReplyOwedSQL), an undo_owed vote, or a vote
//     Undo cancelled at claim with no vote row (vote_undos_owed_at);
//   - a removed Group that still announces its removals
//     (announcesRemovalsOnlySQL) holding a subject whose removal is owed
//     (removalDeleteOwedSQL): its Delete passes the worker's claim check,
//     which nothing else of such a Group does.
//
// The owed rows are read through their partial indexes (migrations 096 and
// 105).
func FederatingGroupsWithOwedTransitions(ctx context.Context, db *sql.DB, after string, limit int) ([]string, error) {
	if limit <= 0 {
		return nil, errors.NewValidationError("limit", "must be positive")
	}
	rows, err := db.QueryContext(ctx, `
		SELECT hc.did
		FROM hosted_communities hc
		WHERE hc.did > $1
		  AND ((`+federatesSQL+`
		        AND (EXISTS (SELECT 1 FROM group_announce_states s
		                     WHERE s.group_did = hc.did
		                       AND s.unsent_transition IN ('update_owed', 'delete_owed')
		                       AND NOT (s.unsent_transition = 'update_owed' AND s.state IN ('removed', 'held'))
		                       AND NOT (s.unsent_transition = 'update_owed' AND s.subject_kind = 'comment'
		                                AND EXISTS (SELECT 1 FROM group_announce_states r
		                                            WHERE r.group_did = s.group_did
		                                              AND r.subject_uri = s.record -> 'reply' -> 'root' ->> 'uri'
		                                              AND r.state IN ('removed', 'held'))))
		             OR EXISTS (SELECT 1 FROM group_announce_states s
		                        WHERE s.group_did = hc.did AND `+removalOwedSQL+`)
		             OR EXISTS (SELECT 1 FROM group_announce_states h
		                        WHERE h.group_did = hc.did AND `+heldReplyOwedSQL+`)
		             OR EXISTS (SELECT 1 FROM outbound_votes v
		                        WHERE v.community_did = hc.did
		                          AND v.unsent_transition = 'undo_owed')
		             OR hc.vote_undos_owed_at IS NOT NULL))
		       OR (`+announcesRemovalsOnlySQL+`
		           AND EXISTS (SELECT 1 FROM group_announce_states s
		                       WHERE s.group_did = hc.did AND `+removalDeleteOwedSQL+`)))
		ORDER BY hc.did
		LIMIT $2`, after, limit)
	if err != nil {
		return nil, fmt.Errorf("federating Groups with owed transitions: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var groups []string
	for rows.Next() {
		var did string
		if err := rows.Scan(&did); err != nil {
			return nil, fmt.Errorf("federating Groups with owed transitions: scan: %w", err)
		}
		groups = append(groups, did)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("federating Groups with owed transitions: %w", err)
	}
	return groups, nil
}

// OwedRemovalDeletesForUpdateTx locks, on tx and in subject order, groupDID's
// state rows whose removal Delete is owed (removalDeleteOwedSQL), and returns
// their subjects: what a removed Group still announces
// (FederationState.AnnouncesRemovalsOnly).
func OwedRemovalDeletesForUpdateTx(ctx context.Context, tx *sql.Tx, groupDID string) ([]string, error) {
	if tx == nil {
		return nil, errors.NewValidationError("tx", "must not be nil")
	}
	rows, err := tx.QueryContext(ctx, `
		SELECT subject_uri FROM group_announce_states
		WHERE group_did = $1 AND `+removalDeleteOwedSQL+`
		ORDER BY subject_uri
		FOR UPDATE`, groupDID)
	if err != nil {
		return nil, fmt.Errorf("lock owed removals of %q: %w", groupDID, err)
	}
	defer func() { _ = rows.Close() }()
	var subjects []string
	for rows.Next() {
		var subject string
		if err := rows.Scan(&subject); err != nil {
			return nil, fmt.Errorf("lock owed removals of %q: scan: %w", groupDID, err)
		}
		subjects = append(subjects, subject)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("lock owed removals of %q: %w", groupDID, err)
	}
	return subjects, nil
}

// DeletedGroup is a deleted hosted Group: its community's DID and the
// Group's actor id.
type DeletedGroup struct {
	DID     string
	ActorID string
}

// DeletedGroupsWithFollowers returns, in DID order, at most limit deleted
// hosted Groups (minted, deleted_at set) after the DID after that keep an
// accepted follower whose follow is not ending and whose Delete{Group} is
// owed: never enqueued, or enqueued and then cancelled at claim
// (group_delete_enqueued_at NULL, see MarkGroupDeleteEnqueuedTx). Follower
// rows outlive the deletion; a Group whose Delete is enqueued is not read
// again.
func DeletedGroupsWithFollowers(ctx context.Context, db *sql.DB, after string, limit int) ([]DeletedGroup, error) {
	rows, err := db.QueryContext(ctx, `
		SELECT hc.did, hc.actor_id
		FROM hosted_communities hc
		WHERE hc.did > $2 AND hc.deleted_at IS NOT NULL AND hc.group_delete_enqueued_at IS NULL
		  AND EXISTS (SELECT 1 FROM ap_actors ga WHERE ga.did = hc.did AND ga.kind = 'group')
		  AND EXISTS (SELECT 1 FROM group_followers f
		              WHERE f.group_did = hc.did AND f.state = '`+GroupFollowerAccepted+`'
		                AND f.subscription_state <> '`+SubscriptionRemoving+`')
		ORDER BY hc.did
		LIMIT $1`, limit, after)
	if err != nil {
		return nil, fmt.Errorf("deleted Groups with followers: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var groups []DeletedGroup
	for rows.Next() {
		var group DeletedGroup
		if err := rows.Scan(&group.DID, &group.ActorID); err != nil {
			return nil, fmt.Errorf("deleted Groups with followers: scan: %w", err)
		}
		groups = append(groups, group)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("deleted Groups with followers: %w", err)
	}
	return groups, nil
}

// MarkGroupDeleteEnqueuedTx records, on tx, that the deleted Group did's
// Announce{Delete{Group}} is enqueued to its followers, so
// DeletedGroupsWithFollowers no longer reads it. A cancel of a delivery of
// it at claim clears the mark (RecordOwedFromCancelledAnnounceTx).
func MarkGroupDeleteEnqueuedTx(ctx context.Context, tx *sql.Tx, did string, at time.Time) error {
	if _, err := tx.ExecContext(ctx, `
		UPDATE hosted_communities SET group_delete_enqueued_at = $2
		WHERE did = $1 AND deleted_at IS NOT NULL`, did, at); err != nil {
		return fmt.Errorf("record the Delete of Group %s enqueued: %w", did, err)
	}
	return nil
}

// recordGroupDeleteOwedTx clears the enqueued mark of the deleted Group
// whose Announce of its own Delete{Group} (no inner kind; the Delete's
// object is the Group's actor id) had a delivery cancelled at claim, so the
// owed-Delete retry revives it. Any other Announce with no inner kind
// matches no row; one whose payload does not parse clears the deleted
// Group's mark.
func recordGroupDeleteOwedTx(ctx context.Context, tx *sql.Tx, activity *OutboundActivity) error {
	var announce struct {
		Object struct {
			Type   string          `json:"type"`
			Object json.RawMessage `json:"object"`
		} `json:"object"`
	}
	var groupActorID string
	if err := json.Unmarshal(activity.Payload, &announce); err == nil {
		if announce.Object.Type != "Delete" {
			return nil
		}
		if json.Unmarshal(announce.Object.Object, &groupActorID) != nil {
			groupActorID = ""
		}
	}
	// A payload that does not parse as the Delete{Group} shape (the Group
	// builds it, so this is a defect) clears the deleted Group's mark
	// whatever its actor id: the retry then revives only its Delete's
	// cancelled deliveries, so a needless clear sends nothing twice, and the
	// Group's deletion is not left unsent for good.
	if _, err := tx.ExecContext(ctx, `
		UPDATE hosted_communities SET group_delete_enqueued_at = NULL
		WHERE did = $1 AND ($2 = '' OR actor_id = $2) AND deleted_at IS NOT NULL`,
		activity.ActorDID, groupActorID); err != nil {
		return fmt.Errorf("record the Delete of Group %s owed: %w", activity.ActorDID, err)
	}
	return nil
}
