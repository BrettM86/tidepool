package fanout

import (
	"context"
	"database/sql"
	"encoding/json"
	stderrors "errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"

	"tidepool/internal/apobject"
	"tidepool/internal/consume"
	"tidepool/internal/errors"
	"tidepool/internal/store"
)

// errNeedPersona is what a comment or vote transaction returns, having
// written nothing, when the announce needs the author's persona and none is
// minted yet. The persona is minted outside the transaction and the
// transaction runs again.
var errNeedPersona = stderrors.New("persona not minted")

// withPersona runs attempt, minting actorDID's persona between attempts when
// attempt asks for it (errNeedPersona). attempt gets the actor id minted so
// far ("" until one is), and reads the persona itself otherwise.
func (s *Service) withPersona(ctx context.Context, actorDID string, attempt func(actorID string) error) error {
	var prep preparation
	for range maxApplyRounds {
		err := attempt(prep.authorActorID)
		if !stderrors.Is(err, errNeedPersona) {
			return err
		}
		if err := s.prepare(ctx, &need{actorDID: actorDID, needActor: true}, &prep); err != nil {
			return err
		}
	}
	return fmt.Errorf("announce by %s: the persona was missing on every attempt", actorDID)
}

// personaID is actorDID's persona actor id: minted (from withPersona), else
// read; errNeedPersona when there is none yet.
func (s *Service) personaID(ctx context.Context, actorDID, minted string) (string, error) {
	if minted != "" {
		return minted, nil
	}
	actor, err := s.apActors.GetByDID(ctx, actorDID)
	switch {
	case err == nil:
		return actor.ActorID, nil
	case errors.IsNotFound(err):
		return "", errNeedPersona
	default:
		return "", fmt.Errorf("read persona of %s: %w", actorDID, err)
	}
}

// objectID is the AP id a native record federates as (the translator's
// served /ap/object URL).
func (s *Service) objectID(atURI string) string {
	return s.userOrigin + "/ap/object/" + strings.TrimPrefix(atURI, "at://")
}

// announcedSubject reports whether a state row is a subject peers were sent:
// announced, and never unsent (neverSent).
func announcedSubject(state *store.AnnounceState) bool {
	return state != nil && State(state.State) == StateAnnounced && !neverSent(state)
}

// neverSent reports whether a state row is a subject whose Create peers were
// never sent: a create withheld while the Group did not federate, or a reply
// held while its thread's root post is removed (heldReply).
func neverSent(state *store.AnnounceState) bool {
	return state.UnsentTransition == store.UnsentCreateWithheld || state.UnsentTransition == store.UnsentReplyHeld
}

// heldReply reports whether a state row is a reply held until its thread's
// root post is restored (store.UnsentReplyHeld) that its author has not
// deleted: its Create is still to come.
func heldReply(state *store.AnnounceState) bool {
	return state != nil && state.UnsentTransition == store.UnsentReplyHeld && State(state.State) != StateDeleted
}

// refuseBanned reports whether a ban is in force on actorDID in groupDID at
// the service clock, counting and logging the refusal when one is. It runs on
// tx after the author's consent and subject locks. In the transaction that
// lifts actorDID's account-status takedown (accountStatusLifted), the pause
// that takedown still records is not a ban: it is cleared before the
// transaction commits.
func (s *Service) refuseBanned(ctx context.Context, tx *sql.Tx, groupDID, actorDID, what string) (bool, error) {
	reason, err := store.BanInForceTx(ctx, tx, groupDID, actorDID, s.now())
	if err != nil {
		return false, err
	}
	if reason == store.BanReasonNone ||
		(reason == store.BanReasonAccountStatusTakedown && accountStatusLifted(ctx, actorDID)) {
		return false, nil
	}
	banRefusalCounts.Add(string(reason), 1)
	s.logger.InfoContext(ctx, "fanout: ban in force, not announced",
		slog.String("reason", string(reason)), slog.String("group", groupDID),
		slog.String("actor", actorDID), slog.String("subject", what))
	return true, nil
}

// commentEvent is one comment commit bound to the Group its thread is in.
type commentEvent struct {
	groupDID  string
	authorDID string
	uri       string
	operation string
	cid       string
	record    map[string]any
	rootURI   string
	parentURI string
}

// HandleComment applies one social.coves.community.comment commit in a native
// author repo to the hosted Group its thread is in. A create or update with
// no reply root or parent, or whose thread root has no announce state in any
// hosted Group, and the delete of a comment no Group holds, are
// consume.ErrSkipUnclaimed, for the bridged path. In a hosted Group, a
// create or update is announced only while the root post is announced, the
// parent is the root or a comment of the same Group that peers were sent
// (removed since or not: Coves shows replies under a removed comment), the
// comment is within Lemmy's nesting cap (create), an edit keeps its root and
// parent, the Group federates, the author has not opted out and no ban is
// in force on them; otherwise nothing is announced and the commit is
// claimed. A reply created while the root post is removed (or its restore
// awaits its acceptance, or under such a held reply) is held
// (store.UnsentReplyHeld) and announced by the root's restore
// (flushHeldThreadTx). An edit of a comment the community removed, of a held
// reply, or of an announced comment while its root post is removed, is
// stored and announces nothing: the comment's own restore or the root's
// sends its current version. With the switch off only a delete is applied
// (recorded delete_owed, for the owed-transition retry once the switch is
// back on); a create or update is consume.ErrSkipUnclaimed.
func (s *Service) HandleComment(ctx context.Context, authorDID, rkey, operation, cid string, record map[string]any) error {
	if !s.switchOn && operation != operationDelete {
		return consume.ErrSkipUnclaimed
	}
	event := commentEvent{
		authorDID: authorDID,
		uri:       "at://" + authorDID + "/" + consume.CollectionComment + "/" + rkey,
		operation: operation,
		cid:       cid,
		record:    record,
	}
	switch operation {
	case operationDelete:
		held, err := s.states.GetBySubject(ctx, event.uri)
		if err != nil {
			return err
		}
		if held == nil || held.SubjectKind != store.AnnounceSubjectComment {
			return consume.ErrSkipUnclaimed
		}
		event.groupDID = held.GroupDID
	case operationCreate, operationUpdate:
		event.rootURI = replyURI(record, "root")
		event.parentURI = replyURI(record, "parent")
		if event.rootURI == "" || event.parentURI == "" {
			// Not a thread the fan-out can place; the bridged path decides.
			return consume.ErrSkipUnclaimed
		}
		root, err := s.states.GetBySubject(ctx, event.rootURI)
		if err != nil {
			return err
		}
		if root == nil {
			return consume.ErrSkipUnclaimed
		}
		event.groupDID = root.GroupDID
		if err := apobject.CheckCommentRecordLimits(record); err != nil {
			return fmt.Errorf("%w: comment %s: %w", consume.ErrPermanentEvent, event.uri, err)
		}
	default:
		return fmt.Errorf("%w: comment operation %s", consume.ErrPermanentEvent, strconv.Quote(operation))
	}
	return s.withPersona(ctx, authorDID, func(actorID string) error {
		return s.applyCommentTx(ctx, event, actorID)
	})
}

// replyURI reads reply.<name>.uri out of a comment record.
func replyURI(record map[string]any, name string) string {
	uri, _ := replyRef(record, name)
	return uri
}

// replyRef reads the strong ref reply.<name> (uri and cid) out of a comment
// record.
func replyRef(record map[string]any, name string) (uri, cid string) {
	reply, _ := record["reply"].(map[string]any)
	ref, _ := reply[name].(map[string]any)
	uri, _ = ref["uri"].(string)
	cid, _ = ref["cid"].(string)
	return uri, cid
}

// sameThread reports whether two comment records name the same reply root
// and parent (uri and cid): Coves keeps a comment's threading references
// immutable across edits.
func sameThread(a, b map[string]any) bool {
	for _, name := range []string{"root", "parent"} {
		aURI, aCID := replyRef(a, name)
		bURI, bCID := replyRef(b, name)
		if aURI != bURI || aCID != bCID {
			return false
		}
	}
	return true
}

// threadOnly keeps only a comment record's reply refs: what a deleted
// comment's state row keeps, so its replies' depth can still be read.
func threadOnly(record []byte) ([]byte, error) {
	var stored struct {
		Reply json.RawMessage `json:"reply"`
	}
	if len(record) == 0 {
		return nil, nil
	}
	if err := json.Unmarshal(record, &stored); err != nil || len(stored.Reply) == 0 {
		return nil, err
	}
	return json.Marshal(map[string]json.RawMessage{"reply": stored.Reply})
}

// applyCommentTx applies one comment event in one transaction. Lock order:
// for a create, the author's account lock and the comment's record label
// lock (lockFirstAnnounceKeysTx); then the hosted_communities row, the root's and parent's state rows (a create or
// edit), the comment's state row, the author's ap_actors row (shared), the
// comment's takedown subject lock, then delivery rows. A thread's rows are
// locked ancestors first, as the direct remote-comment path (ingest) locks
// them: a reply locks its parent before itself, so a reply and an edit of
// its parent never wait on each other in a cycle.
func (s *Service) applyCommentTx(ctx context.Context, event commentEvent, actorID string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin comment announce in %s: %w", event.groupDID, err)
	}
	defer func() { _ = tx.Rollback() }()

	if event.operation == operationCreate {
		// Before the Group row: a create may be the comment's first
		// announce (removedBeforeFirstAnnounceTx).
		if err := lockFirstAnnounceKeysTx(ctx, tx, event.authorDID, event.uri); err != nil {
			return err
		}
	}
	federation, err := s.lockGroup(ctx, tx, event.groupDID)
	if err != nil {
		return err
	}
	if event.operation != operationDelete {
		if err := s.lockThreadTx(ctx, tx, event); err != nil {
			return err
		}
	}
	current, err := s.states.GetForUpdateTx(ctx, tx, event.groupDID, event.uri)
	if err != nil {
		return err
	}
	if current == nil && event.operation != operationDelete {
		elsewhere, err := s.states.SubjectBoundElsewhereTx(ctx, tx, event.uri, event.groupDID)
		if err != nil {
			return err
		}
		if elsewhere {
			s.logger.WarnContext(ctx, "fanout: comment is bound to another community, not announced",
				slog.String("group", event.groupDID), slog.String("subject", event.uri))
			return nil
		}
	}
	if event.operation == operationUpdate && current != nil {
		moved, err := s.editMovesComment(ctx, current, event)
		if err != nil || moved {
			return err
		}
	}
	var parentAPID string
	// held is a reply whose thread is held until its root post's restore.
	held := false
	if event.operation != operationDelete {
		parentAPID, held, err = s.commentParentTx(ctx, tx, event)
		if err != nil || parentAPID == "" {
			return err
		}
		if held && event.operation == operationUpdate && !heldReply(current) && !removedComment(current) &&
			!announcedSubject(current) {
			// An edit of a comment peers were never sent, in a held thread:
			// nothing to store for a restore.
			s.logger.InfoContext(ctx, "fanout: edit of a comment whose thread is held, not announced",
				slog.String("group", event.groupDID), slog.String("subject", event.uri))
			return nil
		}
	}
	if _, err := store.LockActorConsentTx(ctx, tx, event.authorDID); err != nil {
		return err
	}
	if err := store.LockTakedownSubjectsTx(ctx, tx, event.uri); err != nil {
		return err
	}
	if event.operation != operationDelete {
		refused, err := s.refuseBanned(ctx, tx, event.groupDID, event.authorDID, event.uri)
		if err != nil {
			return err
		}
		if refused {
			return nil
		}
	}

	var next store.AnnounceState
	// reverted is an edit back to what peers hold while an edit is owed to
	// them: the owed edit is dropped and nothing is announced.
	reverted := false
	// removedFirst is a create of a comment the community already removed.
	removedFirst := false
	switch event.operation {
	case operationCreate:
		if current != nil {
			// A replay, or a create after the comment was already recorded:
			// a subject is never created twice.
			return nil
		}
		if removedFirst, err = s.removedBeforeFirstAnnounceTx(ctx, tx, event.groupDID, event.uri, event.authorDID); err != nil {
			return err
		}
		next = store.AnnounceState{
			GroupDID:    event.groupDID,
			SubjectURI:  event.uri,
			SubjectKind: store.AnnounceSubjectComment,
			AuthorDID:   event.authorDID,
			State:       string(StateAnnounced),
		}
	case operationUpdate:
		if removedComment(current) || heldReply(current) || held {
			// Coves keeps indexing a removed comment's edits and shows the
			// current version once it is restored: the edit is stored and
			// announces nothing; the restore sends it (catchUpRestoreTx). A
			// held reply's edit is stored the same, for its Create, and so
			// is an announced comment's while its thread's root post is
			// removed, for the root's restore (flushHeldThreadTx).
			if event.cid == current.RecordCID {
				return nil
			}
			next = *current
			body, err := json.Marshal(event.record)
			if err != nil {
				return fmt.Errorf("encode comment %s: %w", event.uri, err)
			}
			next.RecordCID, next.Record, next.AcceptedCID = event.cid, body, event.cid
			if err := s.states.UpsertTx(ctx, tx, next); err != nil {
				return err
			}
			if err := tx.Commit(); err != nil {
				return fmt.Errorf("commit edit of removed or held comment %s in %s: %w", event.uri, event.groupDID, err)
			}
			s.invalidateGroup(event.groupDID)
			return nil
		}
		if !announcedSubject(current) {
			// Coves hides a comment refused at create for good, so its
			// edits are not announced either.
			s.logger.InfoContext(ctx, "fanout: edit of a comment peers were never sent, not announced",
				slog.String("group", event.groupDID), slog.String("subject", event.uri))
			return nil
		}
		switch {
		case event.cid == current.LastAnnouncedCID && current.UnsentTransition == store.UnsentUpdateOwed &&
			event.cid != current.RecordCID:
			// An event at the CID already recorded (re-consumed after a
			// claim-time cancel) is no revert: the Update stays owed. Nor is
			// an edit back to a version whose Announce was cancelled at
			// claim: peers never received it, so it is an edit like any other.
			cancelled, err := store.LatestAnnounceCancelledTx(ctx, tx, event.groupDID, event.uri)
			if err != nil {
				return err
			}
			reverted = !cancelled
		case event.cid == current.LastAnnouncedCID,
			event.cid == current.AcceptedCID && current.UnsentTransition != "":
			// Already announced (or owed) at this CID.
			return nil
		}
		next = *current
	case operationDelete:
		if current == nil || State(current.State) == StateDeleted {
			return nil
		}
		next = *current
		next.State = string(StateDeleted)
		thread, err := threadOnly(current.Record)
		if err != nil {
			return fmt.Errorf("read comment %s thread: %w", event.uri, err)
		}
		next.RecordCID, next.Record, next.AnnouncedObject = "", thread, nil
	}
	if event.operation != operationDelete {
		body, err := json.Marshal(event.record)
		if err != nil {
			return fmt.Errorf("encode comment %s: %w", event.uri, err)
		}
		next.RecordCID, next.Record, next.AcceptedCID = event.cid, body, event.cid
	}

	var action Action
	switch event.operation {
	case operationCreate:
		action = ActionCreate
	case operationUpdate:
		action = ActionUpdate
	case operationDelete:
		action = ActionDelete
	}
	switch {
	case reverted:
		next.UnsentTransition = ""
		action = ActionNone
	case removedFirst:
		// Removed before it was recorded (removedBeforeFirstAnnounceTx): it
		// stays removed and is never announced, nor are its restore, edits
		// and delete.
		next.State = string(StateRemoved)
		next.UnsentTransition = store.UnsentCreateWithheld
		action = ActionNone
	case current != nil && neverSent(current):
		// Recorded while the Group did not federate, or held under a removed
		// root post: never announced, so neither is its delete (its edits
		// stop at the update case above).
		action = ActionNone
	case !federation.Federates(s.switchOn):
		switch action {
		case ActionCreate:
			next.UnsentTransition = store.UnsentCreateWithheld
		case ActionUpdate:
			if next.UnsentTransition != store.UnsentDeleteOwed {
				next.UnsentTransition = store.UnsentUpdateOwed
			}
		case ActionDelete:
			next.UnsentTransition = store.UnsentDeleteOwed
		}
		action = ActionNone
	case action == ActionUpdate && current != nil && removalReachedPeers(current):
		// The restore's Undo{Delete} is still owed (the service Person was
		// absent): a peer ignores an Update of an object it holds removed,
		// so the edit is owed and the replay sends it after the Undo.
		if next.UnsentTransition != store.UnsentDeleteOwed {
			next.UnsentTransition = store.UnsentUpdateOwed
		}
		action = ActionNone
	case held:
		// Coves shows it once the root post is restored, which announces it
		// (flushHeldThreadTx); its author's persona is minted now for that,
		// unless they may not federate, as a live create's is not.
		federates, err := s.states.AuthorMayFederateTx(ctx, tx, event.authorDID)
		if err != nil {
			return err
		}
		if !federates {
			s.logger.InfoContext(ctx, "fanout: author opted out, reply not held",
				slog.String("group", event.groupDID), slog.String("subject", event.uri))
			return nil
		}
		if _, err := s.personaID(ctx, event.authorDID, actorID); err != nil {
			return err
		}
		next.UnsentTransition = store.UnsentReplyHeld
		action = ActionNone
	}

	if action != ActionNone {
		if action != ActionDelete {
			federates, err := s.states.AuthorMayFederateTx(ctx, tx, event.authorDID)
			if err != nil {
				return err
			}
			if !federates {
				s.logger.InfoContext(ctx, "fanout: author opted out, comment not announced",
					slog.String("group", event.groupDID), slog.String("subject", event.uri))
				return nil
			}
		}
		authorActorID, err := s.personaID(ctx, event.authorDID, actorID)
		if err != nil {
			return err
		}
		next.AnnounceSeq++
		if err := s.announceComment(ctx, tx, federation.Community, &next, action, parentAPID, authorActorID); err != nil {
			return err
		}
		next.UnsentTransition = ""
		if action != ActionDelete {
			next.LastAnnouncedCID = event.cid
		}
		if action == ActionCreate {
			now := s.now().UTC()
			next.AnnouncedAt = &now
		}
	}
	if err := s.states.UpsertTx(ctx, tx, next); err != nil {
		return err
	}
	if current != nil && State(current.State) != StateDeleted && State(next.State) == StateDeleted {
		// A delivery held on the comment (a pause-held Create the pause's
		// lift re-keyed onto its removed subject) is settled against the
		// deleted state written above, which cancels it. Keyed on the state
		// change, not the action: a delete while the Group does not
		// federate announces nothing but settles the same rows.
		if _, err := s.deliveries.ReleaseHeldTx(ctx, tx, event.uri); err != nil {
			return fmt.Errorf("settle deliveries held on %s: %w", event.uri, err)
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit comment announce of %s in %s: %w", event.uri, event.groupDID, err)
	}
	s.invalidateGroup(event.groupDID)
	switch {
	case next.UnsentTransition == store.UnsentReplyHeld && current == nil:
		s.logger.InfoContext(ctx, "fanout: reply held until its thread's root post is restored",
			slog.String("group", event.groupDID), slog.String("subject", event.uri))
	case next.UnsentTransition != "" && (current == nil || next.UnsentTransition != current.UnsentTransition):
		s.logger.InfoContext(ctx, "fanout: Group does not federate, comment transition recorded unsent",
			slog.String("unsent", next.UnsentTransition),
			slog.String("group", event.groupDID), slog.String("subject", event.uri))
	}
	return nil
}

// removedComment reports whether a comment state row is one peers were
// sent and the community has since removed (not neverSent).
func removedComment(state *store.AnnounceState) bool {
	return state != nil && State(state.State) == StateRemoved && !neverSent(state)
}

// lockThreadTx locks, on tx, the state rows of the comment's thread root and
// then of its parent (when the parent is not the root), whatever they hold.
func (s *Service) lockThreadTx(ctx context.Context, tx *sql.Tx, event commentEvent) error {
	if _, err := s.states.GetForUpdateTx(ctx, tx, event.groupDID, event.rootURI); err != nil {
		return err
	}
	if event.parentURI == event.rootURI {
		return nil
	}
	_, err := s.states.GetForUpdateTx(ctx, tx, event.groupDID, event.parentURI)
	return err
}

// editMovesComment reports, logged, whether an edit names a reply root or
// parent other than the comment's stored ones. Coves refuses such an edit
// (threading references are immutable), so it is never announced.
func (s *Service) editMovesComment(ctx context.Context, current *store.AnnounceState, event commentEvent) (bool, error) {
	if len(current.Record) == 0 {
		return false, nil
	}
	var stored map[string]any
	if err := json.Unmarshal(current.Record, &stored); err != nil {
		return false, fmt.Errorf("decode comment %s: %w", event.uri, err)
	}
	if sameThread(stored, event.record) {
		return false, nil
	}
	s.logger.WarnContext(ctx, "fanout: comment edit changes its reply root or parent, not announced",
		slog.String("group", event.groupDID), slog.String("subject", event.uri))
	return true, nil
}

// commentParentTx checks, on tx, that the comment's thread may be announced
// in its Group: the root is a post the Group announced, the parent is the
// root or a comment peers were sent (announced, deleted after it was
// announced: Coves keeps a deleted comment as its thread's placeholder, or
// removed after it was announced: Coves shows the replies under a removed
// comment), and a new comment is within Lemmy's nesting cap. A thread whose
// root post the community removed (threadRootRemoved, or whose parent is a
// held reply) is held:
// the parent may be a held reply too, and held reports that the comment is
// to be held rather than announced. It returns the parent's AP id, or ""
// (logged, and counted for the cap) when the thread is not announced.
func (s *Service) commentParentTx(ctx context.Context, tx *sql.Tx, event commentEvent) (parentAPID string, held bool, err error) {
	root, err := s.states.GetForUpdateTx(ctx, tx, event.groupDID, event.rootURI)
	if err != nil {
		return "", false, err
	}
	rootRemoved := threadRootRemoved(root)
	if !rootRemoved && (!announcedSubject(root) || root.SubjectKind != store.AnnounceSubjectPost) {
		s.logger.InfoContext(ctx, "fanout: comment's thread root is not announced in its Group, not announced",
			slog.String("group", event.groupDID), slog.String("subject", event.uri), slog.String("root", event.rootURI))
		return "", false, nil
	}
	held = rootRemoved
	if event.parentURI != event.rootURI {
		parent, err := s.states.GetForUpdateTx(ctx, tx, event.groupDID, event.parentURI)
		if err != nil {
			return "", false, err
		}
		if heldReply(parent) {
			held = true
		} else if !SentComment(parent) && !removedComment(parent) {
			s.logger.InfoContext(ctx, "fanout: comment's parent is not announced in its Group, not announced",
				slog.String("group", event.groupDID), slog.String("subject", event.uri), slog.String("parent", event.parentURI))
			return "", false, nil
		}
	}
	if event.operation == operationCreate {
		refused, err := s.beyondDepthCapTx(ctx, tx, event.groupDID, event.uri, event.parentURI)
		if err != nil || refused {
			return "", false, err
		}
	}
	parentAPID, err = s.parentObjectID(ctx, event.parentURI)
	return parentAPID, held, err
}

// threadRootRemoved reports whether root is a post peers were sent that the
// community removed and whose restore has not reached peers: removed, or
// held with its restore awaiting the acceptance that carries it
// (RemovalHoldRestoreOwed). Its thread's new replies are held.
func threadRootRemoved(root *store.AnnounceState) bool {
	if root == nil || root.SubjectKind != store.AnnounceSubjectPost || neverSent(root) {
		return false
	}
	switch State(root.State) {
	case StateRemoved:
		return true
	case StateHeld:
		return root.RemovalHold == store.RemovalHoldRestoreOwed
	}
	return false
}

// beyondDepthCapTx reports, on tx, whether a comment (subjectURI) replying
// to parentURI is beyond Lemmy's nesting cap, logged and counted when it is.
func (s *Service) beyondDepthCapTx(ctx context.Context, tx *sql.Tx, groupDID, subjectURI, parentURI string) (bool, error) {
	depth, err := s.states.CommentDepthTx(ctx, tx, groupDID, parentURI, MaxCommentDepth+1)
	if err != nil {
		return false, err
	}
	if depth <= MaxCommentDepth {
		return false, nil
	}
	commentRefusalCounts.Add(CommentRefusalDepth, 1)
	s.logger.WarnContext(ctx, "fanout: comment is beyond Lemmy's nesting cap, not announced",
		slog.String("group", groupDID), slog.String("subject", subjectURI),
		slog.Int("depth", depth), slog.Int("cap", MaxCommentDepth))
	return true, nil
}

// parentObjectID is the AP id a reply's parent federates as: a remote
// author's record (one admitted from the fediverse) keeps its original
// object id, so peers thread the reply under the object they already hold;
// any other parent is a native record served at its /ap/object URL.
func (s *Service) parentObjectID(ctx context.Context, parentURI string) (string, error) {
	mapping, err := s.apObjects.GetByATURI(ctx, parentURI)
	switch {
	case errors.IsNotFound(err):
		return s.objectID(parentURI), nil
	case err != nil:
		return "", fmt.Errorf("read AP object of parent %s: %w", parentURI, err)
	case mapping.Origin == store.OriginFediverse:
		return mapping.APID, nil
	default:
		return s.objectID(parentURI), nil
	}
}

// MaxCommentDepth is Lemmy's comment nesting limit (0.19.20), as on the
// direct path (consume): a comment at the cap federates, one below it
// cannot.
const MaxCommentDepth = 50

// SentComment reports whether a state row is a comment peers were sent: one
// announced, or one deleted after it was announced.
func SentComment(state *store.AnnounceState) bool {
	if state == nil || state.SubjectKind != store.AnnounceSubjectComment {
		return false
	}
	if announcedSubject(state) {
		return true
	}
	return State(state.State) == StateDeleted && state.AnnouncedAt != nil && !neverSent(state)
}

// announceComment enqueues the Group's Announce of the commenter's
// Create/Update{Note} or Delete for next, at next.AnnounceSeq.
func (s *Service) announceComment(ctx context.Context, tx *sql.Tx, group *store.HostedCommunity,
	next *store.AnnounceState, action Action, parentAPID, authorActorID string) error {
	operation := strings.ToLower(string(action))
	fields := map[string]any{
		"atUri":         next.SubjectURI,
		"collection":    consume.CollectionComment,
		"communityApId": group.ActorID,
	}
	if action != ActionDelete {
		var record map[string]any
		if err := json.Unmarshal(next.Record, &record); err != nil {
			return fmt.Errorf("decode comment %s: %w", next.SubjectURI, err)
		}
		fields["cid"] = next.RecordCID
		fields["record"] = record
	}
	if action == ActionUpdate {
		// The Update's `updated` is when it is announced.
		fields[apobject.SnapshotEditedKey] = true
		fields["timeUs"] = s.now().UnixMicro()
	}
	snapshot, err := json.Marshal(fields)
	if err != nil {
		return fmt.Errorf("snapshot %s: %w", next.SubjectURI, err)
	}
	activity, err := s.translator.GroupAnnounce(group.ActorID, authorActorID,
		consume.ActivityID(s.userOrigin, next.SubjectURI, "group announce "+operation, next.AnnounceSeq),
		consume.CommentIntent{
			Op:            operation,
			ATURI:         next.SubjectURI,
			ID:            consume.ActivityID(s.userOrigin, next.SubjectURI, "group "+operation, next.AnnounceSeq),
			CommunityAPID: group.ActorID,
			CommunityDID:  group.DID,
			ParentAPID:    parentAPID,
			Snapshot:      snapshot,
		})
	if err != nil {
		return fmt.Errorf("translate announce of %s: %w", next.SubjectURI, err)
	}
	inboxes, err := s.followers.AcceptedInboxesTx(ctx, tx, group.DID)
	if err != nil {
		return err
	}
	if err := s.enqueuer.EnqueueGroupAnnounce(ctx, tx, group.DID, group.ActorID, next.AuthorDID, activity, inboxes); err != nil {
		return err
	}
	return recordAnnouncedObject(next, action, activity.Payload)
}
