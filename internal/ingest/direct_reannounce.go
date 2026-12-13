package ingest

import (
	"context"
	"database/sql"
	stderrors "errors"
	"fmt"

	"github.com/lib/pq"

	"tidepool/internal/ap"
	"tidepool/internal/errors"
	"tidepool/internal/fanout"
	"tidepool/internal/outbound"
	"tidepool/internal/store"
)

// reannounceDirectTx stores an admitted direct activity (event.Payload, the
// verbatim signed request body that directBodyRefusal passed) and has the
// Group announce it to every accepted follower inbox except those on the
// host of the activity's id (fanout.ReannounceInboxes; docs/PROTOCOL.md
// "Re-announced remote votes"): the sender's instance already holds what it
// sent. When that leaves no inbox the activity is still stored and applied,
// and no outbound activity or delivery is written. It runs in tx, the aggregator's transaction that counted
// the vote or retracted it, or the commit of a direct comment's record, so
// the count or record, the stored row and the enqueue commit or roll back
// together. A remote author's Delete of a post they wrote in the Group
// calls it from the record delete's commit too (directPostWrite.deleteTx),
// after the post's state row and takedown subject lock. Lock order: the vote aggregate row (the aggregator's), then the
// Group's hosted_communities row (FOR SHARE, with a federation recheck: a
// Group that stopped federating stores and announces nothing, and the vote
// stays counted; the comment path refuses before calling this instead), then
// delivery rows. A vote Undo is the exception: it is retracted whatever the
// Group's state, so it is stored and its Announce enqueued anyway; the
// worker cancels that at its claim while the Group does not federate and
// records it owed (store.RecordOwedFromCancelledAnnounceTx), and the resume
// replay or the owed-transition retry sends it once the Group federates. The stored row decides the announce: an activity already
// stored is announced no second time. The Announce's inner author is the
// actor's DID when the actor has a Tidepool repo (a comment's author always
// does), so that DID's per-author controls apply at claim; a repo-less voter
// has none. For an Undo, undoneSubject is the AP id of the
// subject its vote was on: the held Announces of the voter's withdrawn votes
// on it are cancelled first (cancelHeldReannouncesOfWithdrawnVotes), as a
// native retraction does, so a release cannot send one after this Undo. For
// a comment's Create or Update, objectATURI is the comment's at-uri,
// recorded on the Announce as a native comment's is, so the held-subject and
// GET /ap/activity rules read the comment's announce state.
func (h *Handler) reannounceDirectTx(ctx context.Context, tx *sql.Tx, groupDID, groupActorID string, activity *ap.Object,
	signer, subjectATURI string, event *store.InboxEvent, undoneSubject, objectATURI string) error {
	announceID, err := fanout.GroupReannounceID(groupActorID, activity.ID)
	if err != nil {
		return fmt.Errorf("ingest: re-announce of %s: %w", activity.ID, err)
	}
	payload, err := fanout.GroupReannouncePayload(groupActorID, announceID, event.Payload)
	if err != nil {
		return &directBodyUnstorableError{err: fmt.Errorf("ingest: embed %s in the Group's Announce: %w", activity.ID, err)}
	}
	federates := true
	if _, err := h.hostedCommunities.GetFederatingForShareTx(ctx, tx, groupDID, h.nativeCommunityFederation); err != nil {
		if !errors.IsNotFound(err) {
			return fmt.Errorf("ingest: recheck hosted Group %s: %w", groupDID, err)
		}
		if activity.Type != ap.TypeUndo {
			h.logger.Warn("direct activity applied but not re-announced: the Group stopped federating",
				"activity", activity.ID, "group", groupDID)
			return nil
		}
		federates = false
	}
	stored, err := storeDirectActivityTx(ctx, tx, groupDID, activity, signer, subjectATURI, "", event)
	if err != nil {
		return err
	}
	if !stored {
		return nil
	}
	if undoneSubject != "" {
		if err := cancelHeldReannouncesOfWithdrawnVotes(ctx, tx, groupDID, signer, undoneSubject); err != nil {
			return err
		}
	}
	voterDID, err := repoVoterDID(ctx, tx, signer)
	if err != nil {
		return err
	}
	inboxes, err := h.groupFollowers.AcceptedInboxesTx(ctx, tx, groupDID)
	if err != nil {
		return fmt.Errorf("ingest: followers of %s: %w", groupDID, err)
	}
	inboxes = fanout.ReannounceInboxes(activity.ID, inboxes)
	if err := h.groupDeliveries.EnqueueGroupAnnounce(ctx, tx, groupDID, groupActorID, voterDID,
		&outbound.TranslatedActivity{
			ActivityID:  announceID,
			Kind:        ap.TypeAnnounce,
			Payload:     payload,
			InnerKind:   activity.Type,
			ObjectATURI: objectATURI,
		}, inboxes); err != nil {
		return bodyRejectedByStore(fmt.Errorf("ingest: enqueue Announce of %s: %w", activity.ID, err))
	}
	if !federates && len(inboxes) > 0 {
		h.logger.Info("vote Undo retracted while the Group does not federate: its Announce is owed until it does",
			"activity", activity.ID, "group", groupDID)
	}
	return nil
}

// storeDirectActivityTx stores, in tx, the admitted direct activity as
// received in event (stored_inbound_activities), reporting whether it was
// stored now rather than already. recordCID is the record version a remote
// post's Create or Update produced ("" for any other activity). A body the
// store refuses for good is a directBodyUnstorableError.
func storeDirectActivityTx(ctx context.Context, tx *sql.Tx, groupDID string, activity *ap.Object,
	signer, subjectATURI, recordCID string, event *store.InboxEvent) (bool, error) {
	stored, err := store.InsertStoredInboundActivityTx(ctx, tx, store.StoredInboundActivity{
		ActivityID:   activity.ID,
		GroupDID:     groupDID,
		ActorID:      signer,
		ActivityType: activity.Type,
		Body:         event.Payload,
		SubjectURI:   subjectATURI,
		RecordCID:    recordCID,
		ReceivedAt:   event.ReceivedAt,
	})
	if err != nil {
		return false, bodyRejectedByStore(fmt.Errorf("ingest: store %s: %w", activity.ID, err))
	}
	return stored, nil
}

// directBodyUnstorableError: the Announce encoder or Postgres refused, for
// good, to take the direct activity's body while it was stored or enqueued
// (an encoder error, or a data exception or program limit from the insert).
// The aggregator's transaction rolls back, and handleDirectVote refuses the
// delivery as malformed_body instead of retrying it: a retry fails the same
// way and stalls the Group's direct ordering key meanwhile.
type directBodyUnstorableError struct{ err error }

func (e *directBodyUnstorableError) Error() string { return e.err.Error() }
func (e *directBodyUnstorableError) Unwrap() error { return e.err }

// bodyRejectedByStore marks err, from storing or enqueueing a direct body,
// as a directBodyUnstorableError when Postgres answered SQLSTATE class 22
// (data exception) or 54 (program limit exceeded): both are deterministic
// for the same row. Any other error (connection loss, serialization failure,
// deadlock, insufficient resources) stays retryable.
func bodyRejectedByStore(err error) error {
	var pqErr *pq.Error
	if stderrors.As(err, &pqErr) {
		if class := pqErr.Code.Class(); class == "22" || class == "54" {
			return &directBodyUnstorableError{err: err}
		}
	}
	return err
}

// cancelHeldReannouncesOfWithdrawnVotes cancels, in tx, the held deliveries of groupDID's Announces of voter's
// Like/Dislike on subject whose vote is withdrawn (undone, or its vote_events
// row pruned; the caller has just retracted the live one). It starts from
// the held deliveries (idx_outbound_deliveries_held), not from the voter's
// vote history, so its work is bounded by what is held rather than by how
// many votes the voter has cast and undone. The rows are locked in seq
// order before they are updated, as a host's Restore locks its held rows,
// so the two never wait on each other's rows in a cycle.
func cancelHeldReannouncesOfWithdrawnVotes(ctx context.Context, tx *sql.Tx, groupDID, voter, subject string) error {
	if _, err := tx.ExecContext(ctx, `
		UPDATE outbound_deliveries d
		SET state = 'cancelled', held_reason = '', held_subject = '', updated_at = now()
		WHERE (d.activity_id, d.target_inbox) IN (
		    SELECT d.activity_id, d.target_inbox FROM outbound_deliveries d
		    JOIN outbound_activities a ON a.activity_id = d.activity_id
		    WHERE d.state = 'held'
		      AND a.actor_did = $1 AND a.kind = 'Announce' AND a.inner_kind IN ('Like', 'Dislike')
		      AND a.payload -> 'object' ->> 'actor' = $2
		      AND a.payload -> 'object' ->> 'object' = $3
		      AND NOT EXISTS (
		          SELECT 1 FROM vote_events v
		          WHERE v.activity_id = a.payload -> 'object' ->> 'id' AND NOT v.undone)
		    ORDER BY d.seq
		    FOR UPDATE OF d)
		  AND d.state = 'held'`,
		groupDID, voter, subject); err != nil {
		return fmt.Errorf("ingest: cancel held re-announces of %s's withdrawn votes on %s: %w", voter, subject, err)
	}
	return nil
}

// repoVoterDID is the DID of voter's bridged actor when it has a Tidepool
// repo (a repo_state row), else "": a voter with no bridged actor, or one
// minted without a repo yet, has no DID per-author controls could name.
func repoVoterDID(ctx context.Context, q interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}, voter string) (string, error) {
	var did string
	err := q.QueryRowContext(ctx, `
		SELECT ba.did FROM bridged_actors ba
		WHERE ba.ap_actor_id = $1 AND EXISTS (SELECT 1 FROM repo_state rs WHERE rs.did = ba.did)`,
		voter).Scan(&did)
	if stderrors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("ingest: read repo of voter %s: %w", voter, err)
	}
	return did, nil
}
