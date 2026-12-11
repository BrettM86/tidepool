package fanout

import (
	"context"
	"database/sql"
	"encoding/json"
	stderrors "errors"
	"fmt"
	"log/slog"
	"slices"

	"tidepool/internal/store"
)

// Replies held while their thread's root post is removed (store.UnsentReplyHeld),
// and edits of the thread's announced comments made meanwhile. Coves indexes
// both while a post is removed and shows the thread at its current versions
// once the post is restored, so the Group holds the replies and stores the
// edits (applyCommentTx), and the root's restore catches the thread up
// after the restore's Undo{Delete} and catch-up Update, in thread order (a
// parent before its replies): each held reply's Create at its current
// version, and one Update of each announced comment whose current version
// peers have not received (catchUpRestoreTx). A held reply is checked again
// first, as a create is: its parent was sent to peers, it is within Lemmy's
// nesting cap, its author may federate and is not banned in the Group. One
// that fails a check is never announced (create_withheld); one its author
// deleted, or that the community removed while it was held, is skipped, and
// a removed one gets its Create when its own removal clears. So is a reply
// under a held parent the community removed: it waits for the parent's
// Create. A reply whose parent its author deleted while both were held is
// withheld, as peers never received the parent to thread it under. The
// restores that catch a thread up are the removal record's and label's
// (applyRemovalTransitionTx), the acceptance-carried one (applyTx), and, for
// a Group that did not federate at the restore, its replay (replayOwedTx).
// Each reply or edit is announced under its own savepoint, so one that fails
// leaves the restore and the rest of the thread to commit; a held reply
// left so (or whose author's persona is missing), and an edit whose Update
// was left so or waits for the root's own Update (recorded update_owed), is
// announced by a RetryOwed pass (store.FederatingGroupsWithOwedTransitions).

// heldThreadRoot is the root post of the thread whose held replies a
// restore of state may announce: a post's own at-uri, a held reply's root,
// and "" for any other subject.
func heldThreadRoot(state *store.AnnounceState) string {
	switch {
	case state == nil:
		return ""
	case state.SubjectKind == store.AnnounceSubjectPost:
		return state.SubjectURI
	case state.UnsentTransition == store.UnsentReplyHeld:
		return storedReplyURI(state.Record, "root")
	}
	return ""
}

// storedReplyURI reads reply.<name>.uri out of a stored comment record ("" when
// it names none).
func storedReplyURI(record json.RawMessage, name string) string {
	var stored map[string]any
	if len(record) == 0 || json.Unmarshal(record, &stored) != nil {
		return ""
	}
	return replyURI(stored, name)
}

// lockHeldThreadTx locks, on tx, the thread rows a restore of state may
// announce (heldThreadRoot, store.ThreadCatchUpForUpdateTx), and returns their
// authors and at-uris for the caller's ap_actors and subject locks. The
// caller holds the Group's row and state's own state row (and its thread
// ancestors') and takes these before any ap_actors row.
func (s *Service) lockHeldThreadTx(ctx context.Context, tx *sql.Tx, state *store.AnnounceState) (authors, subjects []string, err error) {
	root := heldThreadRoot(state)
	if root == "" {
		return nil, nil, nil
	}
	owed, err := s.states.ThreadCatchUpForUpdateTx(ctx, tx, state.GroupDID, root)
	if err != nil {
		return nil, nil, err
	}
	for _, comment := range owed {
		authors = append(authors, comment.AuthorDID)
		subjects = append(subjects, comment.SubjectURI)
	}
	return authors, subjects, nil
}

// lockActorsTx share-locks, on tx and in DID order, the ap_actors rows of
// actors.
func lockActorsTx(ctx context.Context, tx *sql.Tx, actors []string) error {
	actors = slices.Clone(actors)
	slices.Sort(actors)
	for _, actor := range slices.Compact(actors) {
		if _, err := store.LockActorConsentTx(ctx, tx, actor); err != nil {
			return err
		}
	}
	return nil
}

// flushHeldThreadTx catches rootURI's thread up, on tx, once the root may
// carry it (heldThreadOrderTx): each row in thread order under its own
// savepoint (catchUpThreadCommentTx). The caller holds the locks
// lockHeldThreadTx names and the Group federates. A row whose announce fails
// is rolled back alone and left for RetryOwed: a held reply stays held, an
// edited comment's Update is recorded owed (store.MarkThreadEditsUpdateOwedTx),
// as are the edited comments of a root that may not carry them yet. round is the
// caller's replay round, nil on a live restore: a live restore's needs (a
// persona to mint) are left to RetryOwed, which finds the held reply again.
func (s *Service) flushHeldThreadTx(ctx context.Context, tx *sql.Tx, group *store.HostedCommunity, rootURI string,
	round *replayRound) error {
	if round == nil {
		round = &replayRound{}
	}
	comments, rootWaits, err := s.heldThreadOrderTx(ctx, tx, group.DID, rootURI, round)
	if err != nil {
		return err
	}
	if rootWaits {
		// The root's own Update or Undo goes out first. Its edited
		// comments are recorded owed, so RetryOwed sends them should the
		// root's Update be reverted rather than replayed.
		return store.MarkThreadEditsUpdateOwedTx(ctx, tx, group.DID, rootURI, "")
	}
	for _, subjectURI := range comments {
		failed := false
		if err := s.replayIsolatedTx(ctx, tx, func() error {
			err := s.catchUpThreadCommentTx(ctx, tx, group, rootURI, subjectURI, round)
			failed = err != nil
			return err
		}, slog.String("group", group.DID), slog.String("subject", subjectURI),
			slog.String("thread", rootURI)); err != nil {
			return fmt.Errorf("catch up %s in the thread of %s: %w", subjectURI, rootURI, err)
		}
		if failed {
			// Rolled back alone: an edited comment's Update is recorded
			// owed for RetryOwed (a held reply stays held, which it finds).
			if err := store.MarkThreadEditsUpdateOwedTx(ctx, tx, group.DID, rootURI, subjectURI); err != nil {
				return err
			}
		}
	}
	return nil
}

// catchUpThreadCommentTx announces, on tx, what rootURI's restore owes peers
// of the thread comment subjectURI: a held reply's Create (flushHeldReplyTx),
// or the Update of an announced comment edited while the root was removed
// (catchUpRestoreTx).
func (s *Service) catchUpThreadCommentTx(ctx context.Context, tx *sql.Tx, group *store.HostedCommunity,
	rootURI, subjectURI string, round *replayRound) error {
	comment, err := s.states.GetForUpdateTx(ctx, tx, group.DID, subjectURI)
	if err != nil || comment == nil {
		return err
	}
	if comment.UnsentTransition == store.UnsentReplyHeld {
		return s.flushHeldReplyTx(ctx, tx, group, rootURI, subjectURI, round)
	}
	next := *comment
	if err := s.catchUpRestoreTx(ctx, tx, group, &next, true, round); err != nil {
		return err
	}
	if next.LastAnnouncedCID == comment.LastAnnouncedCID && next.UnsentTransition == comment.UnsentTransition {
		return nil
	}
	return s.states.UpsertTx(ctx, tx, next)
}

// heldThreadOrderTx returns, on tx, the at-uris of the comments rootURI's
// restore owes peers (store.ThreadCatchUpForUpdateTx) in thread order (a
// parent before its replies, siblings in subject order), or none while the
// root may not carry them: a root that is not an announced post, whose
// removal still reached some peer without its restore (removalReachedPeers:
// the replay sends the Undo first), or whose own catch-up Update is still
// owed (update_owed: it goes out first, by the replay) and not refused for
// good this round. rootWaits reports an announced root post that may not
// carry them yet for one of those last two reasons.
func (s *Service) heldThreadOrderTx(ctx context.Context, tx *sql.Tx, groupDID, rootURI string,
	round *replayRound) (comments []string, rootWaits bool, err error) {
	root, err := s.states.GetForUpdateTx(ctx, tx, groupDID, rootURI)
	if err != nil {
		return nil, false, err
	}
	if !threadRootMayCarry(root, round) {
		return nil, announcedSubject(root) && root.SubjectKind == store.AnnounceSubjectPost, nil
	}
	owed, err := s.states.ThreadCatchUpForUpdateTx(ctx, tx, groupDID, rootURI)
	if err != nil {
		return nil, false, err
	}
	return threadOrder(rootURI, owed), false, nil
}

// threadRootMayCarry reports whether root is a post whose thread peers may
// be sent: announced, its removal held by no peer, and no Update of it owed
// that may still be sent. An owed Update round refused for good (its author
// opted out, or it fails to build) does not hold the thread: the thread
// goes out under the version peers hold. One waiting for a persona, a
// record fetch or a newer acceptance holds it, so peers get the root's
// Update before the replies.
func threadRootMayCarry(root *store.AnnounceState, round *replayRound) bool {
	return announcedSubject(root) && root.SubjectKind == store.AnnounceSubjectPost && !removalReachedPeers(root) &&
		(root.UnsentTransition != store.UnsentUpdateOwed || round.updateRefused(root.SubjectURI))
}

// threadOrder orders held (in subject order) so each comment follows its
// parent when the parent is among them too.
func threadOrder(rootURI string, held []*store.AnnounceState) []string {
	isHeld := map[string]bool{}
	for _, reply := range held {
		isHeld[reply.SubjectURI] = true
	}
	children := map[string][]string{}
	var tops []string
	for _, reply := range held {
		parent := storedReplyURI(reply.Record, "parent")
		if parent != rootURI && isHeld[parent] {
			children[parent] = append(children[parent], reply.SubjectURI)
			continue
		}
		tops = append(tops, reply.SubjectURI)
	}
	order := make([]string, 0, len(held))
	var visit func(uri string)
	visit = func(uri string) {
		order = append(order, uri)
		for _, child := range children[uri] {
			visit(child)
		}
	}
	for _, top := range tops {
		visit(top)
	}
	return order
}

// flushHeldReplyTx announces, on tx, the Create of the held reply
// subjectURI in rootURI's thread at its stored version, once it passes the
// checks a create passes; one that fails them is never announced
// (create_withheld). A reply deleted or removed while held, or one whose
// parent is still held, is left as it is; so is one whose author's persona
// is missing, recorded on round for the replay to mint (on a live restore,
// RetryOwed finds the reply again).
func (s *Service) flushHeldReplyTx(ctx context.Context, tx *sql.Tx, group *store.HostedCommunity, rootURI, subjectURI string,
	round *replayRound) error {
	reply, err := s.states.GetForUpdateTx(ctx, tx, group.DID, subjectURI)
	if err != nil {
		return err
	}
	if reply == nil || reply.UnsentTransition != store.UnsentReplyHeld || State(reply.State) != StateAnnounced {
		return nil
	}
	parentURI := storedReplyURI(reply.Record, "parent")
	if parentURI == "" {
		return s.withholdReplyTx(ctx, tx, reply, "the reply names no parent")
	}
	if parentURI != rootURI {
		parent, err := s.states.GetTx(ctx, tx, group.DID, parentURI)
		if err != nil {
			return err
		}
		switch {
		case SentComment(parent) || removedComment(parent):
		case heldReply(parent):
			// Its parent's Create comes first, at the parent's own restore.
			return nil
		default:
			return s.withholdReplyTx(ctx, tx, reply, "its parent was never announced")
		}
	}
	beyond, err := s.beyondDepthCapTx(ctx, tx, group.DID, subjectURI, parentURI)
	if err != nil {
		return err
	}
	if beyond {
		return s.withholdReplyTx(ctx, tx, reply, "beyond the nesting cap")
	}
	federates, err := s.states.AuthorMayFederateTx(ctx, tx, reply.AuthorDID)
	if err != nil {
		return err
	}
	if !federates {
		return s.withholdReplyTx(ctx, tx, reply, "its author may not federate")
	}
	refused, err := s.refuseBanned(ctx, tx, group.DID, reply.AuthorDID, subjectURI)
	if err != nil {
		return err
	}
	if refused {
		return s.withholdReplyTx(ctx, tx, reply, "a ban is in force on its author")
	}
	authorActorID, err := s.personaID(ctx, reply.AuthorDID, round.preparation(subjectURI, false).authorActorID)
	if stderrors.Is(err, errNeedPersona) {
		round.need(subjectURI, &need{actorDID: reply.AuthorDID, needActor: true})
		s.logger.WarnContext(ctx, "fanout: held reply has no author persona, still held",
			slog.String("group", group.DID), slog.String("subject", subjectURI))
		return nil
	}
	if err != nil {
		return err
	}
	parentAPID, err := s.parentObjectID(ctx, parentURI)
	if err != nil {
		return err
	}
	next := *reply
	next.AnnounceSeq++
	if err := s.announceComment(ctx, tx, group, &next, ActionCreate, parentAPID, authorActorID); err != nil {
		return err
	}
	now := s.now().UTC()
	next.UnsentTransition, next.LastAnnouncedCID, next.AnnouncedAt = "", next.RecordCID, &now
	if err := s.states.UpsertTx(ctx, tx, next); err != nil {
		return fmt.Errorf("announce held reply %s: %w", subjectURI, err)
	}
	return nil
}

// withholdReplyTx records, on tx, that the held reply is never announced
// (create_withheld), logged with why.
func (s *Service) withholdReplyTx(ctx context.Context, tx *sql.Tx, reply *store.AnnounceState, why string) error {
	next := *reply
	next.UnsentTransition = store.UnsentCreateWithheld
	if err := s.states.UpsertTx(ctx, tx, next); err != nil {
		return err
	}
	s.logger.InfoContext(ctx, "fanout: held reply not announced at its root's restore",
		slog.String("reason", why), slog.String("group", reply.GroupDID), slog.String("subject", reply.SubjectURI))
	return nil
}
