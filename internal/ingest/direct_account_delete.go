package ingest

import (
	"context"
	"database/sql"
	stderrors "errors"
	"fmt"

	"tidepool/internal/errors"
	"tidepool/internal/fanout"
	"tidepool/internal/materialize"
	"tidepool/internal/personas"
	"tidepool/internal/store"
)

// remoteAuthorSubject is a remote author's post or comment a hosted Group
// holds: the Group's DID, the subject's at-uri and its AP id.
type remoteAuthorSubject struct {
	groupDID, subjectURI, objectID string
}

// deleteRemoteAuthorSubjects applies a remote author's account deletion (a
// verified bare Delete{Person} of actorID, by the author or by their
// instance, which has scrubbed their records and marked the account
// deleted) to each post and comment of theirs a hosted Group holds and has
// not deleted. Each subject moves to deleted in its own transaction (the
// author-delete transition of the direct path); one peers may hold is
// retracted by the Group's Announce of the service Person's Delete of it
// (fanout.AuthorAccountDeleteAnnounce), or recorded owed (delete_owed) while
// the Group does not federate or the service Person is absent. A subject
// that fails is logged and the rest still run; the joined error retries the
// event, which finds the done subjects deleted. It runs with the switch off
// too (remoteDeletesWired), recording each Delete owed. With the stores not
// wired, or for an actor never bridged or not marked deleted, nothing
// changes here.
//
// The subjects are listed under the author's account lock, after the mark:
// a direct Create's commit takes that lock and refuses an author marked
// deleted (refuseDeletedAuthorTx), so a Create racing the scrub has either
// committed before the listing, and is listed, or is refused.
func (h *Handler) deleteRemoteAuthorSubjects(ctx context.Context, actorID string) error {
	return h.retractRemoteAuthorSubjects(ctx, actorID, store.ConsentStateDeleted, fanout.AuthorAccountDeletedSummary)
}

// retractOptedOutAuthorSubjects applies a remote author's withdrawal of
// bridging consent (#nobridge/#nobot), once the materializer's opt-out has
// scrubbed their records and marked the account nobridge, to each post and
// comment of theirs a hosted Group holds and has not deleted, as
// deleteRemoteAuthorSubjects applies an account deletion: the Group's
// Announce of the service Person's Delete (fanout.AuthorOptedOutSummary),
// or delete_owed. It is the materializer's opted-out hook
// (materialize.Materializer.SetOptedOutHook), which NewHandler installs; an
// error retries the opt-out's scrub and this. An author no longer marked
// nobridge (bridging restored meanwhile) is left alone.
func (h *Handler) retractOptedOutAuthorSubjects(ctx context.Context, actorID string) error {
	return h.retractRemoteAuthorSubjects(ctx, actorID, store.ConsentStateNoBridge, fanout.AuthorOptedOutSummary)
}

// retractRemoteAuthorSubjects retracts each hosted subject of actorID's
// bridged account, when that account is marked consent, with summary as
// the service Person's Delete's summary (deleteRemoteAuthorSubjects).
func (h *Handler) retractRemoteAuthorSubjects(ctx context.Context, actorID string, consent store.ConsentState, summary string) error {
	if !h.remoteDeletesWired() {
		return nil
	}
	actor, err := h.actors.GetByAPActorID(ctx, actorID)
	if errors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("ingest: bridged actor of %s: %w", actorID, err)
	}
	if actor.ConsentState != consent {
		return nil
	}
	subjects, err := h.remoteAuthorSubjects(ctx, actor.DID)
	if err != nil || len(subjects) == 0 {
		return err
	}
	serviceActorID, err := personas.ServiceModeratorActorID(ctx, store.NewAPActors(h.db))
	if err != nil {
		return fmt.Errorf("ingest: retraction of %s (%s): %w", actor.DID, consent, err)
	}
	if serviceActorID == "" {
		h.logger.Warn("the service moderation Person is absent: the author's retracted subjects are owed to peers",
			"author", actor.DID, "consent", string(consent))
	}
	var failed []error
	for _, subject := range subjects {
		if err := h.deleteRemoteAuthorSubject(ctx, subject, serviceActorID, summary); err != nil {
			h.logger.Warn("author retraction: a hosted subject was not deleted; left for the retry",
				"author", actor.DID, "consent", string(consent), "group", subject.groupDID, "subject", subject.subjectURI, "error", err)
			failed = append(failed, err)
			continue
		}
		if h.groupCache != nil {
			h.groupCache.Invalidate(subject.groupDID)
		}
	}
	return stderrors.Join(failed...)
}

// remoteAuthorSubjects lists authorDID's posts and comments hosted Groups
// hold and have not deleted, under the author's account lock.
func (h *Handler) remoteAuthorSubjects(ctx context.Context, authorDID string) ([]remoteAuthorSubject, error) {
	tx, err := h.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("ingest: begin listing hosted subjects of %s: %w", authorDID, err)
	}
	defer func() { _ = tx.Rollback() }()
	if err := store.LockAccountTx(ctx, tx, authorDID); err != nil {
		return nil, fmt.Errorf("ingest: lock account of %s: %w", authorDID, err)
	}
	rows, err := tx.QueryContext(ctx, `
		SELECT s.group_did, s.subject_uri, o.ap_id
		FROM group_announce_states s
		JOIN ap_objects o ON o.at_uri = s.subject_uri AND o.origin = $2
		WHERE s.author_did = $1 AND s.state IS DISTINCT FROM 'deleted'
		ORDER BY s.group_did, s.subject_uri`, authorDID, store.OriginFediverse)
	if err != nil {
		return nil, fmt.Errorf("ingest: hosted subjects of %s: %w", authorDID, err)
	}
	defer func() { _ = rows.Close() }()
	var subjects []remoteAuthorSubject
	for rows.Next() {
		var subject remoteAuthorSubject
		if err := rows.Scan(&subject.groupDID, &subject.subjectURI, &subject.objectID); err != nil {
			return nil, fmt.Errorf("ingest: hosted subjects of %s: scan: %w", authorDID, err)
		}
		subjects = append(subjects, subject)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("ingest: hosted subjects of %s: %w", authorDID, err)
	}
	return subjects, nil
}

// refuseDeletedAuthorTx takes, in a direct Create's commit transaction, the
// author's account lock and refuses an author whose account is marked
// deleted or who withdrew consent (#nobridge) (author_not_bridgeable): the
// repo reads the signing key before the commit, so a Create racing the
// author's account deletion or opt-out can get this far after the mark, and
// deleteRemoteAuthorSubjects, which lists the author's subjects under the
// same lock after the mark, or the opt-out's scrub after its flip (which
// SetConsentState makes under the same lock), would miss it.
func refuseDeletedAuthorTx(ctx context.Context, tx *sql.Tx, authorDID string) error {
	if err := store.LockAccountTx(ctx, tx, authorDID); err != nil {
		return fmt.Errorf("ingest: lock account of %s: %w", authorDID, err)
	}
	var consent string
	err := tx.QueryRowContext(ctx, `SELECT consent_state FROM bridged_actors WHERE did = $1`, authorDID).Scan(&consent)
	if stderrors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("ingest: consent of %s: %w", authorDID, err)
	}
	if consent != string(store.ConsentStateOK) {
		return &directRefusalError{reason: refusalAuthorNotBridgeable}
	}
	return nil
}

// deleteRemoteAuthorSubject moves subject to deleted in one transaction; its
// Delete carries summary (fanout.AuthorAccountDeletedSummary,
// fanout.AuthorBannedByInstanceSummary or fanout.AuthorOptedOutSummary).
// Lock order: the Group's hosted_communities row (shared, with a federation
// check), the subject's state row, its takedown subject lock, then delivery
// rows (the enqueue, then the release of rows held on the subject), as the
// direct delete path takes them.
func (h *Handler) deleteRemoteAuthorSubject(ctx context.Context, subject remoteAuthorSubject, serviceActorID, summary string) error {
	tx, err := h.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("ingest: begin deletion of %s: %w", subject.subjectURI, err)
	}
	defer func() { _ = tx.Rollback() }()
	group, err := h.hostedCommunities.GetFederatingForShareTx(ctx, tx, subject.groupDID, h.nativeCommunityFederation)
	if err != nil && !errors.IsNotFound(err) {
		return fmt.Errorf("ingest: recheck hosted Group %s: %w", subject.groupDID, err)
	}
	federates := err == nil
	states := store.NewAnnounceStates(h.db)
	current, err := states.GetForUpdateTx(ctx, tx, subject.groupDID, subject.subjectURI)
	if err != nil {
		return fmt.Errorf("ingest: announce state of %s: %w", subject.subjectURI, err)
	}
	if current == nil || current.State == string(fanout.StateDeleted) {
		return nil
	}
	if err := store.LockTakedownSubjectsTx(ctx, tx, subject.subjectURI); err != nil {
		return fmt.Errorf("ingest: lock takedown subject %s: %w", subject.subjectURI, err)
	}
	var next store.AnnounceState
	var peersMayHold bool
	if current.SubjectKind == store.AnnounceSubjectComment {
		if next, err = authorDeletedComment(*current); err != nil {
			return err
		}
		peersMayHold = current.UnsentTransition != store.UnsentCreateWithheld &&
			current.UnsentTransition != store.UnsentReplyHeld
	} else {
		next, peersMayHold = authorDeletedPost(*current)
	}
	switch {
	case peersMayHold && federates && serviceActorID != "":
		// The Group row's actor id, as the resume replay uses: both feed
		// the Announce's deterministic id.
		groupActorID := group.ActorID
		activity, err := fanout.AuthorAccountDeleteAnnounce(groupActorID, serviceActorID, subject.objectID, subject.subjectURI, summary)
		if err != nil {
			return fmt.Errorf("ingest: %w", err)
		}
		inboxes, err := h.groupFollowers.AcceptedInboxesTx(ctx, tx, subject.groupDID)
		if err != nil {
			return fmt.Errorf("ingest: followers of %s: %w", subject.groupDID, err)
		}
		if err := h.groupDeliveries.EnqueueGroupAnnounce(ctx, tx, subject.groupDID, groupActorID, "", activity, inboxes); err != nil {
			return fmt.Errorf("ingest: enqueue the author account Delete of %s: %w", subject.subjectURI, err)
		}
		next.UnsentTransition = ""
		next.OutboxItem = nil
	case peersMayHold:
		next.UnsentTransition = store.UnsentDeleteOwed
	default:
		next.OutboxItem = nil
	}
	if err := states.UpsertTx(ctx, tx, next); err != nil {
		return fmt.Errorf("ingest: record the deletion of %s: %w", subject.subjectURI, err)
	}
	// The reason is kept with the row: a Delete owed here, or cancelled at
	// its claim and owed then, is replayed with it even if the author's
	// consent changed meanwhile (final review r11 S10).
	if err := states.RecordAuthorRetractionSummaryTx(ctx, tx, subject.groupDID, subject.subjectURI, summary); err != nil {
		return fmt.Errorf("ingest: %w", err)
	}
	if err := h.settleHeldOnDeletedSubjectTx(ctx, tx, subject.subjectURI); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("ingest: commit deletion of %s: %w", subject.subjectURI, err)
	}
	return nil
}

// applyScrubbedSubjectDelete applies the author's Delete of mapping's
// subject, whose record a scrub already deleted and whose mapping it
// soft-deleted while the subject's announce state was left standing (the
// opt-out's retraction failed or has not run): sideEffect, the Delete's
// commit work (store it, announce it or record it owed, mark the subject
// deleted), runs in a transaction of its own, as no record commit is left to
// carry it. Its lock order is sideEffect's without the commit lock.
func (h *Handler) applyScrubbedSubjectDelete(ctx context.Context, mapping *store.APObjectMapping,
	sideEffect materialize.DirectCommentSideEffect) error {
	tx, err := h.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("ingest: begin the Delete of scrubbed %s: %w", mapping.ATURI, err)
	}
	defer func() { _ = tx.Rollback() }()
	authorDID := mapping.AuthorDID
	if authorDID == "" {
		authorDID = mapping.DID
	}
	if err := sideEffect(ctx, tx, materialize.DirectCommentCommit{ATURI: mapping.ATURI, AuthorDID: authorDID}); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("ingest: commit the Delete of scrubbed %s: %w", mapping.ATURI, err)
	}
	return nil
}
