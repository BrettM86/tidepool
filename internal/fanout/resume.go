package fanout

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	stderrors "errors"
	"expvar"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"slices"
	"strings"
	"time"

	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/lib/pq"

	"tidepool/internal/ap"
	"tidepool/internal/consume"
	"tidepool/internal/errors"
	"tidepool/internal/outbound"
	"tidepool/internal/store"
)

// ReplayOwedTx replays, on tx, the transitions groupDID's peers are owed
// once the Group federates again (store.ResumeHook). It runs in the
// transaction of the state change and does nothing unless the Group
// federates after it, so a deleted, still frozen or switched-off Group keeps
// its markers; a removed Group that still announces its removals sends only
// its owed removal Deletes (replayRemovalDeletesTx) and keeps the rest. Each owed transition is enqueued once to the
// Group's current accepted follower inboxes and its marker cleared in tx;
// one owed because its Announce was cancelled at claim
// (store.RecordOwedFromCancelledAnnounceTx) is replayed the same way, and an
// Announce under a stable id (a remote author's activity, a vote Undo) has
// its cancelled deliveries revived rather than a second activity enqueued.
//   - update_owed: the Announce of the Update of the subject's owed version
//     (a post's accepted CID, a native comment's stored record; a remote
//     author's post or comment re-announces its stored Update). An author who
//     may no longer federate (opted out, tombstoned, consent withdrawn; for
//     a comment, banned from the community), or a record not stored at the
//     owed version, sends nothing and keeps the marker, as does a removed
//     subject until its restore (sent after the restore's Undo{Delete}) and
//     a comment whose thread's root may not carry it yet
//     (commentUpdateWaitsForRootTx), until the root's thread catch-up.
//   - delete_owed: a remote author's stored Delete, re-announced verbatim; a
//     native author's Delete otherwise.
//   - undo_owed (outbound_votes): the Group's Announce of the voter's Undo,
//     only when the vote's Announce reached a peer or still may.
//   - a subject whose removal state differs from the one last announced
//     (replayRemovalTx): one Delete with the removal's summary, or one
//     service-Person Undo of it; nothing when both fell inside the freeze.
//   - every Group Announce of a vote Undo cancelled at claim, with or without
//     a vote row (store.ReviveGroupVoteUndosTx), unless a later vote
//     superseded it.
//   - the threads of announced root posts whose restore reached every
//     follower (a restore recorded while the Group did not federate is sent
//     first, above) and whose own Update is not owed: after the subjects'
//     replays, in thread order, the Create of each held reply (reply_held,
//     checked again: flushHeldReplyTx) and the Update of each announced
//     comment edited while its root was removed (flushHeldThreadTx).
//
// create_withheld is never replayed. Each subject and vote replays under
// its own savepoint: one that fails (its Announce refused, its record no
// longer decoding) is logged, rolled back alone and stays owed, and the
// state change still commits; only a cancelled context or a transient error
// (transientStoreError: a retryable SQLSTATE or a dropped connection) fails
// the whole replay, and with it the change, for its caller to retry. A
// transition still owed while the Group federates (the replay could not
// fetch its post record or mint its persona inside tx, or it failed) is
// retried by RetryOwed.
// Lock order: the hosted community row, the owed state rows (subject
// order), the root posts whose threads are caught up (subject order) and
// then each one's owed comments (subject order), the authors' and voters' ap_actors
// rows (shared, DID order), the owed vote rows (vote order), every
// subject's takedown lock, then delivery rows.
// The Group's cached serving state is invalidated once the replay is written:
// a replayed Update changes the object GET /ap/object serves. The caller owns
// the commit, so it invalidates again after committing (a reader that filled
// the cache between this call and the commit read the replaced document).
func (s *Service) ReplayOwedTx(ctx context.Context, tx *sql.Tx, groupDID string) error {
	if err := s.replayOwedTx(ctx, tx, groupDID, &replayRound{}); err != nil {
		return err
	}
	s.invalidateGroup(groupDID)
	return nil
}

// replayRound is one replay's view of what lies outside its transaction:
// what a subject or vote lacked (a persona to mint, a post record to fetch),
// keyed by its at-uri, and what a retry pass prepared for it since.
type replayRound struct {
	// retry marks a RetryOwed pass: a transition it cannot send yet is
	// logged at Debug, since every pass meets it again.
	retry    bool
	prepared map[string]*preparation
	needs    map[string]*need
	// refused holds the subjects whose owed Update this round tried and
	// could not send for a reason a retry does not change: refused by
	// policy (its author may not federate, a remote author's Update not
	// re-announceable) or failed under its savepoint. A thread root whose
	// Update is refused so does not hold its thread (threadRootMayCarry).
	refused map[string]bool
}

// refuse records that key's owed Update was refused for good this round.
func (r *replayRound) refuse(key string) {
	if r.refused == nil {
		r.refused = map[string]bool{}
	}
	r.refused[key] = true
}

// updateRefused reports whether key's owed Update was refused for good
// this round (refuse). A nil round refused nothing.
func (r *replayRound) updateRefused(key string) bool {
	return r != nil && r.refused[key]
}

// preparation returns what was prepared for key, with replaying set.
func (r *replayRound) preparation(key string, replaying bool) *preparation {
	var prep preparation
	if prepared := r.prepared[key]; prepared != nil {
		prep = *prepared
	}
	prep.replaying = replaying
	return &prep
}

// need records what key's replay lacked.
func (r *replayRound) need(key string, missing *need) {
	if r.needs == nil {
		r.needs = map[string]*need{}
	}
	r.needs[key] = missing
}

func (s *Service) replayOwedTx(ctx context.Context, tx *sql.Tx, groupDID string, round *replayRound) error {
	federation, err := s.hosted.GetFederationStateForUpdateTx(ctx, tx, groupDID)
	if errors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if federation.AnnouncesRemovalsOnly(s.switchOn) {
		return s.replayRemovalDeletesTx(ctx, tx, federation.Community)
	}
	if !federation.Federates(s.switchOn) {
		return nil
	}
	group := federation.Community

	subjects, err := s.states.OwedSubjectsForUpdateTx(ctx, tx, groupDID)
	if err != nil {
		return err
	}
	owed := make([]*store.AnnounceState, 0, len(subjects))
	actors := []string{}
	for _, subject := range subjects {
		state, err := s.states.GetForUpdateTx(ctx, tx, groupDID, subject)
		if err != nil {
			return err
		}
		owed = append(owed, state)
		actors = append(actors, state.AuthorDID)
		if state.RemovalAuthorDID != "" {
			actors = append(actors, state.RemovalAuthorDID)
		}
	}
	heldRoots, err := s.states.ThreadCatchUpRootsForUpdateTx(ctx, tx, groupDID)
	if err != nil {
		return err
	}
	locked := slices.Clone(subjects)
	for _, root := range heldRoots {
		owed, err := s.states.ThreadCatchUpForUpdateTx(ctx, tx, groupDID, root)
		if err != nil {
			return err
		}
		for _, comment := range owed {
			actors = append(actors, comment.AuthorDID)
			locked = append(locked, comment.SubjectURI)
		}
	}
	voters, err := store.OwedVoteUndoVotersTx(ctx, tx, groupDID)
	if err != nil {
		return err
	}
	actors = append(actors, voters...)
	slices.Sort(actors)
	for _, actor := range slices.Compact(actors) {
		if _, err := store.LockActorConsentTx(ctx, tx, actor); err != nil {
			return err
		}
	}
	votes, err := store.OwedVoteUndosForUpdateTx(ctx, tx, groupDID)
	if err != nil {
		return err
	}
	for _, owedVote := range votes {
		locked = append(locked, owedVote.Vote.SubjectATURI)
	}
	if err := store.LockTakedownSubjectsTx(ctx, tx, locked...); err != nil {
		return err
	}

	for _, state := range owed {
		// The removal transition and the owed update or delete replay under
		// separate savepoints, so one that cannot be sent never holds back
		// the other.
		if err := s.replayIsolatedTx(ctx, tx, func() error {
			replayed, err := s.replaySubjectRemovalTx(ctx, tx, group, state)
			if err == nil && replayed != nil {
				state = replayed
			}
			return err
		}, slog.String("group", groupDID), slog.String("subject", state.SubjectURI),
			slog.String("unsent", "removal")); err != nil {
			return fmt.Errorf("replay the removal state of %s: %w", state.SubjectURI, err)
		}
		if err := s.replayIsolatedTx(ctx, tx, func() error {
			err := s.replaySubjectTx(ctx, tx, group, state, round)
			if err != nil {
				// Rolled back alone unless transient (which fails the
				// whole replay): a retry fails the same way.
				round.refuse(state.SubjectURI)
			}
			return err
		}, slog.String("group", groupDID), slog.String("subject", state.SubjectURI),
			slog.String("unsent", state.UnsentTransition)); err != nil {
			return fmt.Errorf("replay %s of %s: %w", state.UnsentTransition, state.SubjectURI, err)
		}
	}
	for _, root := range heldRoots {
		if err := s.flushHeldThreadTx(ctx, tx, group, root, round); err != nil {
			return err
		}
	}
	for _, owedVote := range votes {
		if err := s.replayIsolatedTx(ctx, tx, func() error {
			return s.replayVoteUndoTx(ctx, tx, group, owedVote, round)
		}, slog.String("group", groupDID), slog.String("vote", owedVote.Vote.VoteATURI),
			slog.String("unsent", store.UnsentUndoOwed)); err != nil {
			return fmt.Errorf("replay vote Undo of %s: %w", owedVote.Vote.VoteATURI, err)
		}
	}
	// A vote Undo cancelled at claim whose row is gone (a delivery to
	// another inbox settled it) or never existed (a remote voter's) is sent
	// again to the inboxes that lack it.
	if err := s.replayIsolatedTx(ctx, tx, func() error {
		inboxes, err := s.followers.AcceptedInboxesTx(ctx, tx, groupDID)
		if err != nil {
			return err
		}
		revived, err := store.ReviveGroupVoteUndosTx(ctx, tx, groupDID, inboxes)
		if err != nil {
			return err
		}
		if err := store.ClearGroupVoteUndosOwedTx(ctx, tx, groupDID); err != nil {
			return err
		}
		if revived > 0 {
			s.logger.InfoContext(ctx, "fanout: vote Undos cancelled while the Group did not federate are sent again",
				slog.String("group", groupDID), slog.Int64("deliveries", revived))
		}
		return nil
	}, slog.String("group", groupDID), slog.String("unsent", "cancelled vote Undos")); err != nil {
		return fmt.Errorf("revive vote Undos of %s: %w", groupDID, err)
	}
	return nil
}

// replayRemovalDeletesTx sends, on tx, the removal Deletes a removed Group
// (store.FederationState.AnnouncesRemovalsOnly) still owes: one Delete for
// each removed subject whose removal did not reach every follower and that
// some peer may hold (store.LockSubjectAnnouncesTx), as
// removedGroupAnnouncesRemovalTx decides it live. One no peer holds is
// settled instead (store.SettleUnheldRemovalTx), so it is not read as owed
// again. Restores, edits, deletes
// and held replies wait for the Group to federate again: their Announces
// would be cancelled at claim. Each subject replays under its own savepoint.
// Lock order: the hosted community row (the caller's), the owed state rows
// (subject order), the authors' and removal actors' ap_actors rows (shared,
// DID order), the subjects' takedown locks, then every subject's unsent
// delivery rows in one seq-ordered statement.
func (s *Service) replayRemovalDeletesTx(ctx context.Context, tx *sql.Tx, group *store.HostedCommunity) error {
	subjects, err := store.OwedRemovalDeletesForUpdateTx(ctx, tx, group.DID)
	if err != nil || len(subjects) == 0 {
		return err
	}
	owed := make([]*store.AnnounceState, 0, len(subjects))
	actors := []string{}
	for _, subject := range subjects {
		state, err := s.states.GetForUpdateTx(ctx, tx, group.DID, subject)
		if err != nil {
			return err
		}
		owed = append(owed, state)
		actors = append(actors, state.AuthorDID)
		if state.RemovalAuthorDID != "" {
			actors = append(actors, state.RemovalAuthorDID)
		}
	}
	if err := lockActorsTx(ctx, tx, actors); err != nil {
		return err
	}
	if err := store.LockTakedownSubjectsTx(ctx, tx, subjects...); err != nil {
		return err
	}
	// Every subject's unsent deliveries, in seq order, before any savepoint:
	// a rollback to one keeps them, and no subject's lock then waits.
	if err := store.LockSubjectsAnnouncesTx(ctx, tx, group.DID, subjects); err != nil {
		return err
	}
	for _, state := range owed {
		if err := s.replayIsolatedTx(ctx, tx, func() error {
			mayHold, err := store.LockSubjectAnnouncesTx(ctx, tx, group.DID, state.SubjectURI)
			if err != nil {
				return err
			}
			if !mayHold {
				// No peer received the subject: its removal owes no Delete.
				settled, err := store.SettleUnheldRemovalTx(ctx, tx, group.DID, state.SubjectURI)
				if err == nil && settled {
					s.logger.InfoContext(ctx, "fanout: removal of a subject no peer holds settled, no Delete sent",
						slog.String("group", group.DID), slog.String("subject", state.SubjectURI))
				}
				return err
			}
			_, err = s.replaySubjectRemovalTx(ctx, tx, group, state)
			return err
		}, slog.String("group", group.DID), slog.String("subject", state.SubjectURI),
			slog.String("unsent", "removal")); err != nil {
			return fmt.Errorf("replay the removal of %s: %w", state.SubjectURI, err)
		}
	}
	return nil
}

// owedReplaySavepoint is the savepoint each owed subject or vote replays
// under.
const owedReplaySavepoint = "owed_replay"

// replayIsolatedTx runs replay under a savepoint of tx. A failure rolls
// back only replay's own writes, is logged at Error with attrs and counted
// (MetricOwedReplayFailures), and returns nil: the transition stays owed
// for the next RetryOwed pass, and the state change that ran the replay
// still commits. A cancelled context, a transient database error and
// a failure of the savepoint commands themselves are returned.
func (s *Service) replayIsolatedTx(ctx context.Context, tx *sql.Tx, replay func() error, attrs ...any) error {
	if _, err := tx.ExecContext(ctx, "SAVEPOINT "+owedReplaySavepoint); err != nil {
		return fmt.Errorf("savepoint: %w", err)
	}
	err := replay()
	if err != nil && (ctx.Err() != nil || transientStoreError(err)) {
		return err
	}
	if err != nil {
		if _, rollbackErr := tx.ExecContext(ctx, "ROLLBACK TO SAVEPOINT "+owedReplaySavepoint); rollbackErr != nil {
			return fmt.Errorf("roll back to savepoint after %v: %w", err, rollbackErr)
		}
		owedReplayFailures.Add(1)
		s.logger.ErrorContext(ctx, "fanout: owed transition failed to replay; still owed",
			append(attrs, slog.Any("error", err))...)
	}
	if _, releaseErr := tx.ExecContext(ctx, "RELEASE SAVEPOINT "+owedReplaySavepoint); releaseErr != nil {
		return fmt.Errorf("release savepoint: %w", releaseErr)
	}
	return nil
}

// replaySubjectRemovalTx sends a subject's owed removal or restore
// (replayRemovalTx) and writes its state, returning the state written, or
// nil when nothing changed.
func (s *Service) replaySubjectRemovalTx(ctx context.Context, tx *sql.Tx, group *store.HostedCommunity,
	state *store.AnnounceState) (*store.AnnounceState, error) {
	next := *state
	sent, err := s.replayRemovalTx(ctx, tx, group, &next)
	if err != nil || !sent {
		return nil, err
	}
	if err := s.states.UpsertTx(ctx, tx, next); err != nil {
		return nil, err
	}
	return &next, nil
}

// replaySubjectTx sends a subject's owed update or delete and clears its
// marker, or leaves the row as it is when nothing may be sent.
func (s *Service) replaySubjectTx(ctx context.Context, tx *sql.Tx, group *store.HostedCommunity, state *store.AnnounceState, round *replayRound) error {
	next := *state
	var sent bool
	var err error
	waitsForRoot := false
	if state.UnsentTransition == store.UnsentUpdateOwed {
		if waitsForRoot, err = s.commentUpdateWaitsForRootTx(ctx, tx, state, round); err != nil {
			return err
		}
	}
	switch {
	case state.UnsentTransition == store.UnsentDeleteOwed && State(state.State) == StateDeleted:
		sent, err = s.replayDeleteTx(ctx, tx, group, &next, round)
	case state.UnsentTransition == store.UnsentUpdateOwed && State(state.State) == StateAnnounced &&
		!removalReachedPeers(state) && !waitsForRoot:
		// A restore whose Undo{Delete} is still owed sends the Update after
		// it, not before (catchUpRestoreTx).
		sent, err = s.replayUpdateTx(ctx, tx, group, &next, round)
	}
	if err != nil {
		return err
	}
	owedUnsent := state.UnsentTransition == store.UnsentUpdateOwed || state.UnsentTransition == store.UnsentDeleteOwed
	// An Update owed of a removed subject waits for its restore, which sends
	// it after the Undo{Delete} (catchUpRestoreTx), and one of a comment
	// whose root may not carry it yet for the root's restore or Update, which
	// catches the thread up (flushHeldThreadTx): nothing to report.
	waitsForRestore := state.UnsentTransition == store.UnsentUpdateOwed &&
		(State(state.State) == StateRemoved || removalReachedPeers(state) || waitsForRoot)
	if !sent && owedUnsent && !waitsForRestore {
		level := slog.LevelWarn
		if round.retry {
			level = slog.LevelDebug
		}
		s.logger.Log(ctx, level, "fanout: owed transition not replayed; still owed",
			slog.String("unsent", state.UnsentTransition), slog.String("group", group.DID),
			slog.String("subject", state.SubjectURI))
	}
	if !sent {
		return nil
	}
	next.UnsentTransition = ""
	return s.states.UpsertTx(ctx, tx, next)
}

// commentUpdateWaitsForRootTx reports whether the owed Update of the
// comment state waits for its thread's root post: a root that is not
// deleted and may not carry the thread yet (threadRootMayCarry: removed or
// held, its removal still held by some peer, or its own Update owed and
// not refused this round). A peer refuses an Update under a removed post,
// so the marker is kept and the root's restore (or its Update's replay)
// catches the thread up (flushHeldThreadTx). Any other subject, and a
// comment whose root has no state row, does not wait.
func (s *Service) commentUpdateWaitsForRootTx(ctx context.Context, tx *sql.Tx, state *store.AnnounceState,
	round *replayRound) (bool, error) {
	if state.SubjectKind != store.AnnounceSubjectComment {
		return false, nil
	}
	root, err := s.states.GetTx(ctx, tx, state.GroupDID, storedReplyURI(state.Record, "root"))
	if err != nil || root == nil {
		return false, err
	}
	return State(root.State) != StateDeleted && !threadRootMayCarry(root, round), nil
}

// replayRemovalTx sends, once, the removal transition next owes followers
// (store removalOwedSQL): the Delete with the removal's code as summary for
// a removed subject (its source set non-empty) whose removal did not reach
// every follower, or the service Person's Undo of it for an announced
// subject (its sources cleared, a post's acceptance present) whose removal
// reached some follower and its restore not all (removalReachedPeers). A
// removal and restore that both fell while the Group did not federate, with
// nothing cancelled at claim, leave nothing owed; a held post (its
// acceptance not back) and a deleted subject owe nothing; a subject never
// announced (create_withheld, reply_held) owes neither. The Delete is acted by whoever
// may act it now (resolveRemovalActorTx). A restored subject whose removal
// was settled with no Delete (store.SettleUnheldRemovalTx) is settled
// restored on next, with nothing enqueued. It reports whether next
// changed.
func (s *Service) replayRemovalTx(ctx context.Context, tx *sql.Tx, group *store.HostedCommunity, next *store.AnnounceState) (bool, error) {
	if neverSent(next) {
		return false, nil
	}
	var action Action
	switch {
	case State(next.State) == StateRemoved && next.AnnouncedRemoval != store.AnnouncedRemovalRemoved:
		action = ActionRemove
		if err := s.resolveRemovalActorTx(ctx, tx, group.DID, next); err != nil {
			return false, err
		}
	case State(next.State) == StateAnnounced && removalReachedPeers(next):
		action = ActionRestore
	case State(next.State) == StateAnnounced && next.AnnouncedRemoval == store.AnnouncedRemovalRemoved &&
		next.RemovalDeleteID == "":
		// A removal settled with no Delete (store.SettleUnheldRemovalTx),
		// since restored: no Undo is owed, and the row is settled restored.
		next.AnnouncedRemoval = store.AnnouncedRemovalRestored
		return true, nil
	default:
		return false, nil
	}
	announced := next.AnnouncedRemoval
	if err := s.announceModerationTx(ctx, tx, group, next, action); err != nil {
		return false, err
	}
	return next.AnnouncedRemoval != announced, nil
}

// replayDeleteTx enqueues the owed Delete of next: a remote author's stored
// Delete re-announced verbatim, for a remote author's subject with none
// the service Person's Delete (replayAuthorAccountDeleteTx), else the native
// author's Delete.
func (s *Service) replayDeleteTx(ctx context.Context, tx *sql.Tx, group *store.HostedCommunity, next *store.AnnounceState, round *replayRound) (bool, error) {
	// The deleted subject is served as a Tombstone; its content is not kept.
	next.AnnouncedObject = nil
	stored, err := store.LatestStoredInboundTx(ctx, tx, group.DID, next.SubjectURI, ap.TypeDelete)
	if err != nil {
		return false, err
	}
	if stored != nil {
		sent, err := s.reannounceStoredTx(ctx, tx, group, next, stored, "")
		if sent {
			next.OutboxItem = nil
		}
		return sent, err
	}
	mapping, err := s.apObjects.GetByATURI(ctx, next.SubjectURI)
	if err != nil && !errors.IsNotFound(err) {
		return false, fmt.Errorf("read AP object of %s: %w", next.SubjectURI, err)
	}
	if err == nil && mapping.Origin == store.OriginFediverse {
		// A remote author's subject with no stored Delete: its author
		// deleted their account (Delete{Person}), was site-banned with
		// removeData, or opted out (#nobridge). This holds because a
		// remote author's subject becomes deleted only by their stored
		// Delete (the direct delete paths store it before the transition)
		// or by one of those retractions (deleteRemoteAuthorSubject, which
		// stores none).
		return s.replayAuthorAccountDeleteTx(ctx, tx, group, next, mapping.APID)
	}
	switch next.SubjectKind {
	case store.AnnounceSubjectComment:
		authorActorID, err := s.personaID(ctx, next.AuthorDID, round.preparation(next.SubjectURI, false).authorActorID)
		if stderrors.Is(err, errNeedPersona) {
			round.need(next.SubjectURI, &need{actorDID: next.AuthorDID, needActor: true})
			return false, nil
		}
		if err != nil {
			return false, err
		}
		next.AnnounceSeq++
		if err := s.announceComment(ctx, tx, group, next, ActionDelete, "", authorActorID); err != nil {
			return false, err
		}
		return true, nil
	default:
		announced, missing, err := s.announce(ctx, tx, group, next, ActionDelete, "", round.preparation(next.SubjectURI, false))
		if missing != nil {
			round.need(next.SubjectURI, missing)
		}
		if err != nil || missing != nil || !announced {
			return false, err
		}
		next.OutboxItem = nil
		return true, nil
	}
}

// replayUpdateTx enqueues the owed Update of next at its owed version. An
// Update not sent for want of nothing a retry can supply (no persona to
// mint, no record to fetch, no newer acceptance awaited) is refused for
// good, recorded on round (replayRound.refuse).
func (s *Service) replayUpdateTx(ctx context.Context, tx *sql.Tx, group *store.HostedCommunity, next *store.AnnounceState, round *replayRound) (bool, error) {
	sent, err := s.sendOwedUpdateTx(ctx, tx, group, next, round)
	switch {
	case stderrors.Is(err, errAcceptanceDeferred):
		return false, nil
	case err == nil && !sent && round.needs[next.SubjectURI] == nil:
		round.refuse(next.SubjectURI)
	}
	return sent, err
}

// sendOwedUpdateTx is replayUpdateTx's send: it returns errAcceptanceDeferred
// when the post's accepted version waits for a newer one.
func (s *Service) sendOwedUpdateTx(ctx context.Context, tx *sql.Tx, group *store.HostedCommunity, next *store.AnnounceState, round *replayRound) (bool, error) {
	if next.SubjectKind != store.AnnounceSubjectComment {
		// A post: its accepted version, by the acceptance's own announce (a
		// remote author's through its stored Update). A version not stored
		// (or a persona not minted) is recorded as needed: a RetryOwed pass
		// fetches it from the author's PDS, as the acceptance path does, and
		// replays again. A PDS that holds a newer version (or none) keeps it
		// owed; Coves's acceptance of a later version announces that one
		// and clears the marker, and the author's delete replaces it.
		announced, missing, err := s.announce(ctx, tx, group, next, ActionUpdate, next.AcceptedCID,
			round.preparation(next.SubjectURI, true))
		if stderrors.Is(err, errAcceptanceDeferred) {
			return false, err
		}
		if missing != nil {
			round.need(next.SubjectURI, missing)
		}
		if err != nil || missing != nil || !announced {
			return false, err
		}
		next.LastAnnouncedCID = next.AcceptedCID
		return true, nil
	}
	stored, err := store.LatestStoredInboundTx(ctx, tx, group.DID, next.SubjectURI, ap.TypeUpdate)
	if err != nil {
		return false, err
	}
	if stored != nil {
		// A remote author's comment: its latest stored Update, when the
		// author still may federate and is not banned from the community.
		federates, err := s.bridgedAuthorMayFederateTx(ctx, tx, next.AuthorDID)
		if err != nil || !federates {
			return false, err
		}
		refused, err := s.refuseBanned(ctx, tx, group.DID, next.AuthorDID, next.SubjectURI)
		if err != nil || refused {
			return false, err
		}
		sent, err := s.reannounceStoredTx(ctx, tx, group, next, stored, next.SubjectURI)
		if sent {
			next.LastAnnouncedCID = next.RecordCID
		}
		return sent, err
	}
	if next.RecordCID == "" || next.RecordCID != next.AcceptedCID || len(next.Record) == 0 {
		return false, nil
	}
	federates, err := s.states.AuthorMayFederateTx(ctx, tx, next.AuthorDID)
	if err != nil || !federates {
		return false, err
	}
	refused, err := s.refuseBanned(ctx, tx, group.DID, next.AuthorDID, next.SubjectURI)
	if err != nil || refused {
		return false, err
	}
	var record map[string]any
	if err := json.Unmarshal(next.Record, &record); err != nil {
		return false, fmt.Errorf("decode comment %s: %w", next.SubjectURI, err)
	}
	parentAPID, err := s.parentObjectID(ctx, replyURI(record, "parent"))
	if err != nil {
		return false, err
	}
	authorActorID, err := s.personaID(ctx, next.AuthorDID, round.preparation(next.SubjectURI, false).authorActorID)
	if stderrors.Is(err, errNeedPersona) {
		round.need(next.SubjectURI, &need{actorDID: next.AuthorDID, needActor: true})
		return false, nil
	}
	if err != nil {
		return false, err
	}
	next.AnnounceSeq++
	if err := s.announceComment(ctx, tx, group, next, ActionUpdate, parentAPID, authorActorID); err != nil {
		return false, err
	}
	next.LastAnnouncedCID = next.RecordCID
	return true, nil
}

// reannounceStoredTx enqueues the Group's Announce of a remote author's
// stored activity, embedded verbatim under its stable re-announce id.
// objectATURI is recorded on the Announce for a comment's Update, as the
// direct path records it. A body Postgres refuses as jsonb for good is
// logged and sends nothing.
func (s *Service) reannounceStoredTx(ctx context.Context, tx *sql.Tx, group *store.HostedCommunity,
	next *store.AnnounceState, stored *store.StoredInboundActivity, objectATURI string) (bool, error) {
	announceID, err := GroupReannounceID(group.ActorID, stored.ActivityID)
	if err != nil {
		return false, fmt.Errorf("re-announce of %s: %w", stored.ActivityID, err)
	}
	payload, err := GroupReannouncePayload(group.ActorID, announceID, stored.Body)
	if err == nil {
		err = store.ProbeJSONBTx(ctx, tx, payload)
		if err != nil && !permanentStoreRefusal(err) {
			return false, err
		}
	}
	if err != nil {
		s.logger.WarnContext(ctx, "fanout: owed stored activity cannot be embedded, not re-announced",
			slog.String("group", group.DID), slog.String("subject", next.SubjectURI),
			slog.String("activity", stored.ActivityID), slog.Any("error", err))
		return false, nil
	}
	inboxes, err := s.followers.AcceptedInboxesTx(ctx, tx, group.DID)
	if err != nil {
		return false, err
	}
	// The author's own host is sent nothing (ReannounceInboxes).
	inboxes = ReannounceInboxes(stored.ActivityID, inboxes)
	if err := s.enqueuer.EnqueueGroupAnnounce(ctx, tx, group.DID, group.ActorID, next.AuthorDID,
		&outbound.TranslatedActivity{
			ActivityID:  announceID,
			Kind:        ap.TypeAnnounce,
			Payload:     payload,
			InnerKind:   stored.ActivityType,
			ObjectATURI: objectATURI,
		}, inboxes); err != nil {
		return false, err
	}
	// An Announce enqueued before, under this same id, and cancelled at
	// claim while the Group did not federate is sent again.
	if err := store.ReviveGroupNotFederatingTx(ctx, tx, announceID, inboxes); err != nil {
		return false, err
	}
	return true, nil
}

// replayVoteUndoTx enqueues the Group's Announce of an owed vote Undo, under
// the retraction's own ids, when the vote's Announce reached a peer or still
// may, and clears the marker; a voter without a persona keeps it. An Undo
// enqueued before under the same id and cancelled at claim is revived by
// ReplayOwedTx's store.ReviveGroupVoteUndosTx.
func (s *Service) replayVoteUndoTx(ctx context.Context, tx *sql.Tx, group *store.HostedCommunity, owed store.OwedVoteUndo, round *replayRound) error {
	vote := owed.Vote
	if owed.Reached {
		voterActorID, err := s.personaID(ctx, vote.ActorDID, round.preparation(vote.VoteATURI, false).authorActorID)
		if stderrors.Is(err, errNeedPersona) {
			// A RetryOwed pass mints the persona and replays it.
			round.need(vote.VoteATURI, &need{actorDID: vote.ActorDID, needActor: true})
			s.logger.WarnContext(ctx, "fanout: owed vote Undo has no voter persona, not replayed yet",
				slog.String("group", group.DID), slog.String("vote", vote.VoteATURI))
			return nil
		}
		if err != nil {
			return err
		}
		if err := s.announceVote(ctx, tx, group, vote.ActorDID, voterActorID, consume.VoteIntent{
			Op:              consume.OperationUndo,
			VoteATURI:       vote.VoteATURI,
			SubjectAPID:     vote.SubjectAPID,
			Direction:       vote.Direction,
			ID:              vote.RetractionActivityID,
			InnerActivityID: vote.CurrentActivityID,
			CommunityAPID:   group.ActorID,
		}, vote.ActivitySeq); err != nil {
			return err
		}
	}
	return store.ClearUnsentVoteTransitionTx(ctx, tx, vote.VoteATURI)
}

// MetricOwedReplayFailures counts owed transitions whose replay failed and
// was rolled back alone (replayIsolatedTx); each stays owed for the next
// RetryOwed pass.
const MetricOwedReplayFailures = "tidepool_fanout_owed_replay_failures"

var owedReplayFailures = expvar.NewInt(MetricOwedReplayFailures)

// transientStoreError reports whether err is one a retry of the whole
// transaction may not meet again: a SQLSTATE of class 40 (serialization
// failure, deadlock), 53 (insufficient resources), 57 (operator
// intervention, a cancelled statement) or 58 (system error), or a failure
// of the connection itself (a network error, a bad or closed connection, a
// deadline hit on I/O) from a read on the pool beside tx.
func transientStoreError(err error) bool {
	var netErr net.Error
	if stderrors.As(err, &netErr) || stderrors.Is(err, driver.ErrBadConn) || stderrors.Is(err, sql.ErrConnDone) ||
		stderrors.Is(err, io.ErrUnexpectedEOF) || stderrors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var pqErr *pq.Error
	if !stderrors.As(err, &pqErr) {
		return false
	}
	switch pqErr.Code.Class() {
	case "40", "53", "57", "58":
		return true
	}
	return false
}

// bridgedAuthorMayFederateTx reports whether a remote author's activity may
// be announced: no opt-out on ap_actors and no withdrawn consent on their
// bridged actor.
func (s *Service) bridgedAuthorMayFederateTx(ctx context.Context, tx *sql.Tx, authorDID string) (bool, error) {
	federates, err := s.states.AuthorMayFederateTx(ctx, tx, authorDID)
	if err != nil || !federates {
		return false, err
	}
	bridged, err := store.ReadBridgedAuthorState(ctx, tx, authorDID)
	if err != nil {
		return false, err
	}
	return !bridged.ConsentWithdrawn, nil
}

// OwedRetryLimits bounds one RetryOwed pass, so a slow or unreachable PDS
// cannot hold the reconciler's tick.
type OwedRetryLimits struct {
	// Groups is how many Groups one pass replays.
	Groups int
	// Prepares is how many persona mints and PDS fetches one pass makes.
	Prepares int
	// Budget is how long one pass may run: no Group or fetch is started
	// after it, and a fetch in flight is cut off.
	Budget time.Duration
}

// DefaultOwedRetryLimits are the limits the reconciler's tick passes.
var DefaultOwedRetryLimits = OwedRetryLimits{Groups: 20, Prepares: 20, Budget: time.Minute}

// RecordHoster is a RecordFetcher that can name the host a record's fetch
// goes to without fetching it.
type RecordHoster interface {
	RecordHost(ctx context.Context, uri string) (string, error)
}

// owedRetryPass is one RetryOwed pass's spend: its budget, the prepares it
// has left and the PDS hosts a fetch to failed in it.
type owedRetryPass struct {
	budget      context.Context
	prepares    int
	failedHosts map[string]bool
	// hosts caches each repo's PDS host for the pass.
	hosts map[string]string
}

// spent reports whether the pass may prepare nothing more.
func (p *owedRetryPass) spent() bool {
	return p.budget.Err() != nil || p.prepares <= 0
}

// owedNeedBackoff is when a need a retry pass tried may be tried again:
// owedNeedBackoffBase after its first try, doubling up to owedNeedBackoffMax.
type owedNeedBackoff struct {
	tries int
	next  time.Time
}

const (
	owedNeedBackoffBase = 5 * time.Minute
	owedNeedBackoffMax  = 6 * time.Hour
)

// backoffAfter is the wait after a need's tries-th try.
func backoffAfter(tries int) time.Duration {
	wait := owedNeedBackoffBase
	for range tries - 1 {
		if wait >= owedNeedBackoffMax/2 {
			return owedNeedBackoffMax
		}
		wait *= 2
	}
	return wait
}

// RetryOwed replays the transitions still owed by up to limits.Groups
// federating Groups, and removed Groups' owed removal Deletes
// (store.FederatingGroupsWithOwedTransitions), each in
// its own transaction through the same per-subject savepoints as
// ReplayOwedTx. It is the retry of a Group that keeps federating, which
// never reaches the state-change hook again: a transition whose replay
// failed, or met a transient error, or lacked a post record or a persona.
// For those last, it mints the persona or fetches the record from the
// author's PDS (the acceptance path's verified fetch) outside the
// transaction and replays the Group once more. A pass makes at most
// limits.Prepares mints and fetches, fetches nothing more from a PDS host a
// fetch failed to in it, and starts nothing after limits.Budget; what it
// leaves stays owed for the next pass. Passes go round the Groups in DID
// order, each starting after the last Group the previous pass replayed, so
// Groups whose transitions stay owed (an author who may not federate) do
// not hold back the rest. A Group that could not be replayed is reported in
// the returned error and retried by a later pass.
func (s *Service) RetryOwed(ctx context.Context, limits OwedRetryLimits) error {
	if !s.switchOn {
		return nil
	}
	s.owedRetryMu.Lock()
	defer s.owedRetryMu.Unlock()
	budget, cancel := context.WithTimeout(ctx, limits.Budget)
	defer cancel()
	groups, err := store.FederatingGroupsWithOwedTransitions(ctx, s.db, s.owedRetryAfter, limits.Groups)
	if err != nil {
		return err
	}
	if len(groups) < limits.Groups && s.owedRetryAfter != "" {
		// Round again from the first Group.
		wrapped, err := store.FederatingGroupsWithOwedTransitions(ctx, s.db, "", limits.Groups-len(groups))
		if err != nil {
			return err
		}
		for _, group := range wrapped {
			if !slices.Contains(groups, group) {
				groups = append(groups, group)
			}
		}
	}
	pass := &owedRetryPass{budget: budget, prepares: limits.Prepares, failedHosts: map[string]bool{},
		hosts: map[string]string{}}
	if len(groups) == 0 {
		// Nothing is owed anywhere: no need's backoff or cursor is kept.
		s.owedRetryAfter = ""
		clear(s.owedNeedBackoff)
		clear(s.owedNeedCursor)
	}
	var failures []error
	for _, groupDID := range groups {
		if budget.Err() != nil {
			s.logger.InfoContext(ctx, "fanout: owed transition retry pass spent its budget; the rest waits for the next pass",
				slog.Duration("budget", limits.Budget))
			break
		}
		if err := s.retryOwedGroup(ctx, pass, groupDID); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			failures = append(failures, fmt.Errorf("retry owed transitions of %s: %w", groupDID, err))
		}
		s.owedRetryAfter = groupDID
		if pass.spent() {
			// The next pass starts with the Group after this one, so the
			// Groups behind it get the prepares.
			break
		}
	}
	return stderrors.Join(failures...)
}

// retryOwedGroup replays groupDID's owed transitions in a transaction of
// its own, then prepares what that replay lacked (persona mints, PDS
// fetches) within the pass's limits and, when anything was prepared,
// replays once more with it. A post the fetch finds gone from its author's
// PDS is applied as the author's delete instead.
func (s *Service) retryOwedGroup(ctx context.Context, pass *owedRetryPass, groupDID string) error {
	round := &replayRound{retry: true}
	if err := s.replayOwedInOwnTx(ctx, groupDID, round); err != nil {
		return err
	}
	s.pruneNeedBackoff(groupDID, round.needs)
	if len(round.needs) == 0 {
		return nil
	}
	keys := slices.Sorted(maps.Keys(round.needs))
	// Start after the need the last pass tried in this Group, so needs that
	// never resolve cannot keep the prepares from those behind them.
	start, _ := slices.BinarySearch(keys, s.owedNeedCursor[groupDID]+"\x00")
	keys = append(keys[start:], keys[:start]...)
	now := s.now()
	prepared := map[string]*preparation{}
	var failures []error
	for _, key := range keys {
		if pass.spent() {
			break
		}
		backoffKey := groupDID + " " + key
		if backoff, ok := s.owedNeedBackoff[backoffKey]; ok && now.Before(backoff.next) {
			continue
		}
		prep, attempted, err := s.prepareWithin(ctx, pass, round.needs[key])
		if attempted {
			s.owedNeedCursor[groupDID] = key
			backoff := s.owedNeedBackoff[backoffKey]
			backoff.tries++
			backoff.next = now.Add(backoffAfter(backoff.tries))
			s.owedNeedBackoff[backoffKey] = backoff
		}
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			failures = append(failures, fmt.Errorf("prepare %s: %w", key, err))
		}
		if prep != nil {
			prepared[key] = prep
		}
	}
	for key, prep := range prepared {
		if prep.outcome != fetchedGone || prep.fetchedURI != key {
			continue
		}
		// The author's PDS no longer holds the post whose Update is owed:
		// it was deleted, which is the author's delete, as at an acceptance
		// (applyTx). Applied by the author-delete path, it deletes the post,
		// announces its Delete and clears the owed Update.
		delete(prepared, key)
		s.logger.InfoContext(ctx, "fanout: post of an owed Update is gone from the author's PDS, applied as the author's delete",
			slog.String("group", groupDID), slog.String("subject", key))
		if err := s.apply(ctx, groupDID, key, "", Event{Kind: EventAuthorDelete}); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			failures = append(failures, fmt.Errorf("apply the author's delete of %s: %w", key, err))
		}
	}
	if len(prepared) > 0 {
		if err := s.replayOwedInOwnTx(ctx, groupDID, &replayRound{retry: true, prepared: prepared}); err != nil {
			failures = append(failures, err)
		}
	}
	return stderrors.Join(failures...)
}

// pruneNeedBackoff forgets the backoff of groupDID's needs its replay no
// longer has (sent, or no longer owed), and its cursor once it has none.
func (s *Service) pruneNeedBackoff(groupDID string, needs map[string]*need) {
	if len(needs) == 0 {
		delete(s.owedNeedCursor, groupDID)
	}
	prefix := groupDID + " "
	for backoffKey := range s.owedNeedBackoff {
		key, ok := strings.CutPrefix(backoffKey, prefix)
		if ok && needs[key] == nil {
			delete(s.owedNeedBackoff, backoffKey)
		}
	}
}

// prepareWithin mints the persona and fetches the record missing names,
// each counted against the pass's prepares and run under its budget.
// attempted reports whether it spent a prepare. It returns nil, and no
// error, when the pass has no budget or prepares left or the record's PDS
// host already failed in this pass; a failed fetch marks its host.
func (s *Service) prepareWithin(ctx context.Context, pass *owedRetryPass, missing *need) (prep *preparation, attempted bool, err error) {
	var prepared preparation
	if missing.needActor {
		if pass.spent() {
			return nil, attempted, nil
		}
		pass.prepares--
		attempted = true
		if err := s.prepare(pass.budget, &need{actorDID: missing.actorDID, needActor: true}, &prepared); err != nil {
			return nil, attempted, err
		}
	}
	if missing.needFetch {
		if pass.spent() {
			return nil, attempted, nil
		}
		host := s.recordHost(pass, missing.fetchURI)
		if pass.failedHosts[host] {
			return nil, attempted, nil
		}
		pass.prepares--
		attempted = true
		fetch := &need{fetchURI: missing.fetchURI, fetchCID: missing.fetchCID, needFetch: true}
		if err := s.prepare(pass.budget, fetch, &prepared); err != nil {
			pass.failedHosts[host] = true
			return nil, attempted, err
		}
	}
	return &prepared, attempted, nil
}

// recordHost names the PDS host uri's fetch goes to, or, when the fetcher
// cannot say, the record's repo; each repo's is resolved once a pass.
func (s *Service) recordHost(pass *owedRetryPass, uri string) string {
	repo := uri
	if parsed, err := syntax.ParseATURI(uri); err == nil {
		repo = parsed.Authority().String()
	}
	if host, ok := pass.hosts[repo]; ok {
		return host
	}
	host := repo
	if hoster, ok := s.fetcher.(RecordHoster); ok {
		if resolved, err := hoster.RecordHost(pass.budget, uri); err == nil {
			host = resolved
		}
	}
	pass.hosts[repo] = host
	return host
}

// replayOwedInOwnTx runs replayOwedTx for groupDID in its own transaction
// and commits it.
func (s *Service) replayOwedInOwnTx(ctx context.Context, groupDID string, round *replayRound) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin owed replay of %s: %w", groupDID, err)
	}
	defer func() { _ = tx.Rollback() }()
	if err := s.replayOwedTx(ctx, tx, groupDID, round); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit owed replay of %s: %w", groupDID, err)
	}
	s.invalidateGroup(groupDID)
	return nil
}
