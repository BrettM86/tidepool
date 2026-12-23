package ingest

import (
	"context"
	"database/sql"
	"encoding/json"
	stderrors "errors"
	"fmt"
	"time"

	"tidepool/internal/ap"
	"tidepool/internal/errors"
	"tidepool/internal/fanout"
	"tidepool/internal/materialize"
	"tidepool/internal/store"
)

// DirectCommentWriter writes the comments remote authors deliver directly to
// a hosted Group into the authors' repos (materialize.Materializer). The
// Handler reads it off its Materializer, like AuthorModerator.
type DirectCommentWriter interface {
	WriteDirectComment(ctx context.Context, note *ap.Object, reply map[string]any, communityDID string,
		sideEffect materialize.DirectCommentSideEffect) (*materialize.Result, error)
	DeleteDirectComment(ctx context.Context, mapping *store.APObjectMapping, sideEffect materialize.DirectCommentSideEffect) error
}

// directRefusalError is a refusal decided inside a direct comment's commit
// transaction; returning it rolls the commit back.
type directRefusalError struct{ reason directRefusal }

func (e *directRefusalError) Error() string { return "direct delivery refused: " + string(e.reason) }

// errDirectCommentStored: a Create of a comment the Group already holds (a
// replay, or a second Create of the same Note). A subject is never created
// twice, so nothing is written or announced.
var errDirectCommentStored = stderrors.New("ingest: the comment is already stored")

// directThread is where a comment hangs in a Group: its root post and its
// parent (the root itself, or a comment), by at-uri.
type directThread struct {
	rootURI, parentURI string
}

// storedDirectComment is a comment a Group holds: its ap_objects mapping and
// its announce state in the Group.
type storedDirectComment struct {
	mapping *store.APObjectMapping
	state   *store.AnnounceState
}

// handleDirectComment applies an admitted direct Create{Note}, Update{Note}
// or Delete (docs/PROTOCOL.md "Direct deliveries to hosted Groups"). The Group must federate for a Create or Update; the
// author's Delete is applied whatever the Group's state (removal wins) and,
// while the Group does not federate, recorded as owed to peers instead of
// announced. A Create replies to a post
// the Group announced, or to a comment of the Group peers were sent, under
// that post; it must not name a stored comment. An Update or Delete names a
// comment the Group holds by its stored author (a refetch never decides
// this); an Update keeps its parent, and neither names a deleted comment
// (deletion is terminal). The author is minted through the materializer's
// mint path outside any transaction; then the record write, the comment's
// announce state, the stored activity and the Group's Announce of it commit
// in one transaction, which rechecks the Group's federation (a Create or
// Update), the thread, the comment's state and the author's bans under lock
// and refuses, writing nothing, when one no longer holds.
func (h *Handler) handleDirectComment(ctx context.Context, activity *ap.Object, signer string, verdict directVerdict,
	event *store.InboxEvent) error {
	if h.directComments == nil {
		h.logger.Error("direct comment admitted but no comment writer is wired", "activity", activity.ID)
		return errors.NewValidationError("directComments", "no comment writer is wired")
	}
	groupDID, federates, err := h.federatingGroupDID(ctx, verdict)
	if err != nil {
		return err
	}
	if !federates && (verdict.Kind != directKindDelete || groupDID == "") {
		return h.refuseDirect(activity, signer, refusalGroupNotFederating)
	}
	objectID := refID(activity.Object)
	stored, err := h.storedDirectComment(ctx, groupDID, objectID)
	if err != nil {
		return err
	}
	signerDID, err := h.bridgedDIDOf(ctx, signer)
	if err != nil {
		return err
	}

	write := directCommentWrite{h: h, groupDID: groupDID, verdict: verdict, activity: activity, signer: signer, event: event}
	switch verdict.Kind {
	case directKindComment:
		switch {
		case stored == nil:
			deleted, err := h.deletedBeforeCreate(ctx, objectID)
			if err != nil {
				return err
			}
			if deleted {
				return h.refuseDirect(activity, signer, refusalCommentDeleted)
			}
		case stored.state == nil:
			// The Note is mapped, but not as a comment of this Group.
			return h.refuseDirect(activity, signer, refusalSubjectNotInGroup)
		case stored.state.State == string(fanout.StateDeleted):
			return h.refuseDirect(activity, signer, refusalCommentDeleted)
		case !storedAuthor(stored.state, signerDID):
			return h.refuseDirect(activity, signer, refusalNotStoredAuthor)
		default:
			return skip(activity.ID, errDirectCommentStored.Error())
		}
		thread, reply, refusal, err := h.directReplyThread(ctx, groupDID, refID(activity.Object.InReplyTo))
		if err != nil {
			return err
		}
		if refusal != "" {
			return h.refuseDirect(activity, signer, refusal)
		}
		write.thread = thread
		_, err = h.directComments.WriteDirectComment(ctx, activity.Object, reply, groupDID, write.sideEffect)
		return write.outcome(err)
	case directKindCommentEdit:
		switch {
		case stored == nil || stored.state == nil:
			return h.refuseDirect(activity, signer, refusalSubjectNotInGroup)
		case stored.state.State == string(fanout.StateDeleted):
			return h.refuseDirect(activity, signer, refusalCommentDeleted)
		case !storedAuthor(stored.state, signerDID):
			return h.refuseDirect(activity, signer, refusalNotStoredAuthor)
		case stored.state.State == string(fanout.StateRemoved):
			return h.refuseDirect(activity, signer, refusalCommentRemoved)
		}
		thread, reply, ok := storedThread(stored.state)
		if !ok {
			// Our own state row is corrupt; a retry reads the same row.
			h.logger.Error("stored direct comment names no reply root and parent",
				"activity", activity.ID, "subject", stored.state.SubjectURI)
			return errors.NewValidationError("subject", "stored comment "+stored.state.SubjectURI+" names no reply root and parent")
		}
		parentURI, err := h.directSubjectURI(ctx, refID(activity.Object.InReplyTo))
		if err != nil {
			return err
		}
		if parentURI != thread.parentURI {
			return h.refuseDirect(activity, signer, refusalEditMovesComment)
		}
		if refusal, err := directThreadRefusal(ctx, h.announceStateReader(), groupDID, thread); err != nil || refusal != "" {
			if err != nil {
				return err
			}
			return h.refuseDirect(activity, signer, refusal)
		}
		write.thread = thread
		_, err = h.directComments.WriteDirectComment(ctx, activity.Object, reply, groupDID, write.sideEffect)
		return write.outcome(err)
	case directKindDelete:
		switch {
		case stored == nil:
			if err := h.markDeletedBeforeCreate(ctx, activity, signer); err != nil {
				return err
			}
			return h.refuseDirect(activity, signer, refusalSubjectNotInGroup)
		case stored.state == nil:
			return h.refuseDirect(activity, signer, refusalSubjectNotInGroup)
		case !storedAuthor(stored.state, signerDID):
			return h.refuseDirect(activity, signer, refusalNotStoredAuthor)
		case stored.state.State != string(fanout.StateDeleted) && stored.mapping.IsDeleted():
			// The author's records were scrubbed (an opt-out) and the
			// comment's retraction has not run yet: their Delete retracts it.
			return write.outcome(h.applyScrubbedSubjectDelete(ctx, stored.mapping, write.sideEffect))
		case stored.state.State == string(fanout.StateDeleted), stored.mapping.IsDeleted():
			// A retry of this Delete whose record delete and state committed
			// but whose mapping soft-delete failed finishes it; any other
			// Delete of a deleted comment is refused.
			applied, err := store.StoredInboundActivityExists(ctx, h.db, activity.ID)
			if err != nil {
				return err
			}
			if applied {
				return write.finishAppliedDelete(ctx, stored.mapping)
			}
			return h.refuseDirect(activity, signer, refusalCommentDeleted)
		}
		return write.outcome(h.directComments.DeleteDirectComment(ctx, stored.mapping, write.sideEffect))
	}
	return fmt.Errorf("ingest: direct delivery %s admitted as unknown kind %q", activity.ID, verdict.Kind)
}

// storedAuthor reports whether the stored comment's author is signerDID, the
// signer's bridged DID; an unknown author or a signer with no DID is never
// its author.
func storedAuthor(state *store.AnnounceState, signerDID string) bool {
	return state.AuthorDID != "" && signerDID != "" && state.AuthorDID == signerDID
}

// storedDirectComment is the comment of groupDID whose Note id is noteID, or
// nil when no comment is mapped under it; its state is nil when the Note is
// mapped but is no comment of groupDID.
func (h *Handler) storedDirectComment(ctx context.Context, groupDID, noteID string) (*storedDirectComment, error) {
	mapping, err := h.objects.GetByAPID(ctx, noteID)
	if errors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("ingest: mapping of %s: %w", noteID, err)
	}
	state, err := store.NewAnnounceStates(h.db).Get(ctx, groupDID, mapping.ATURI)
	if err != nil {
		return nil, fmt.Errorf("ingest: announce state of %s in %s: %w", mapping.ATURI, groupDID, err)
	}
	if state != nil && state.SubjectKind != store.AnnounceSubjectComment {
		state = nil
	}
	return &storedDirectComment{mapping: mapping, state: state}, nil
}

// bridgedDIDOf is the DID of actorID's bridged actor, or "" when it has none.
func (h *Handler) bridgedDIDOf(ctx context.Context, actorID string) (string, error) {
	actor, err := h.actors.GetByAPActorID(ctx, actorID)
	if errors.IsNotFound(err) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("ingest: bridged actor of %s: %w", actorID, err)
	}
	return actor.DID, nil
}

// directSubjectURI is the at-uri of the subject whose AP id is objectID: a
// native subject's object id names it, any other id its ap_objects mapping.
// It is "" for an id naming nothing stored.
func (h *Handler) directSubjectURI(ctx context.Context, objectID string) (string, error) {
	if atURI, ok := h.hostedSubjectATURI(objectID); ok {
		return atURI, nil
	}
	if objectID == "" {
		return "", nil
	}
	mapping, err := h.objects.GetByAPID(ctx, objectID)
	if errors.IsNotFound(err) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("ingest: mapping of %s: %w", objectID, err)
	}
	return mapping.ATURI, nil
}

// directReplyThread places a new comment replying to inReplyTo in groupDID:
// the parent is a post of the Group, or a comment of it whose stored reply
// root is the thread's root. It returns the thread, the record's reply
// strongRefs (the parent's and root's stored CIDs), or the refusal.
func (h *Handler) directReplyThread(ctx context.Context, groupDID, inReplyTo string) (directThread, map[string]any, directRefusal, error) {
	parentURI, err := h.directSubjectURI(ctx, inReplyTo)
	if err != nil || parentURI == "" {
		return directThread{}, nil, refusalSubjectNotInGroup, err
	}
	parent, err := store.NewAnnounceStates(h.db).Get(ctx, groupDID, parentURI)
	if err != nil {
		return directThread{}, nil, "", fmt.Errorf("ingest: announce state of %s in %s: %w", parentURI, groupDID, err)
	}
	if parent == nil {
		return directThread{}, nil, refusalSubjectNotInGroup, nil
	}
	parentRef := map[string]any{"uri": parent.SubjectURI, "cid": subjectCID(parent)}
	thread := directThread{rootURI: parentURI, parentURI: parentURI}
	rootRef := parentRef
	if parent.SubjectKind == store.AnnounceSubjectComment {
		storedRoot, ok := storedReplyRef(parent.Record, "root")
		if !ok {
			return directThread{}, nil, refusalSubjectNotInGroup, nil
		}
		thread.rootURI, rootRef = storedRoot["uri"].(string), storedRoot
	}
	refusal, err := directThreadRefusal(ctx, h.announceStateReader(), groupDID, thread)
	if err != nil || refusal != "" {
		return directThread{}, nil, refusal, err
	}
	if parentRef["cid"] == "" || rootRef["cid"] == "" {
		return directThread{}, nil, refusalSubjectNotInGroup, nil
	}
	return thread, map[string]any{"root": rootRef, "parent": parentRef}, "", nil
}

// announceStateReader reads announce states without a lock.
func (h *Handler) announceStateReader() announceStateReader {
	return store.NewAnnounceStates(h.db).Get
}

// announceStateReader reads the announce state of a subject in a Group,
// (nil, nil) when absent.
type announceStateReader func(ctx context.Context, groupDID, subjectURI string) (*store.AnnounceState, error)

// directThreadRefusal checks thread in groupDID through read, the root
// first: the root must be a post of the Group peers were sent and still hold
// (never accepted, held, deleted or removed each refuses under its own
// reason), and a parent other than the root a comment of the Group peers
// were sent
// (fanout.SentComment: a comment deleted after it was announced still holds
// its place in the thread), or one the community removed after peers were
// sent it (removedSentComment), as the native path admits it.
func directThreadRefusal(ctx context.Context, read announceStateReader, groupDID string, thread directThread) (directRefusal, error) {
	root, err := read(ctx, groupDID, thread.rootURI)
	if err != nil {
		return "", err
	}
	switch {
	case root == nil || root.SubjectKind != store.AnnounceSubjectPost:
		return refusalSubjectNotInGroup, nil
	case root.State == string(fanout.StateDeleted):
		return refusalRootDeleted, nil
	case root.State == string(fanout.StateRemoved):
		return refusalRootRemoved, nil
	case root.State == string(fanout.StateHeld):
		return refusalRootHeld, nil
	case root.State != string(fanout.StateAnnounced) || root.UnsentTransition == store.UnsentCreateWithheld:
		return refusalRootNotAccepted, nil
	}
	if thread.parentURI == thread.rootURI {
		return "", nil
	}
	parent, err := read(ctx, groupDID, thread.parentURI)
	if err != nil {
		return "", err
	}
	if !fanout.SentComment(parent) && !removedSentComment(parent) {
		return refusalSubjectNotInGroup, nil
	}
	return "", nil
}

// removedSentComment reports whether state is a comment peers were sent that
// the community removed: owner decision (b) announces a reply under it at
// once, as Coves shows it under a placeholder (fanout's commentParentTx
// admits the same parent on the native path).
func removedSentComment(state *store.AnnounceState) bool {
	return state != nil && state.SubjectKind == store.AnnounceSubjectComment &&
		state.State == string(fanout.StateRemoved) &&
		state.UnsentTransition != store.UnsentCreateWithheld && state.UnsentTransition != store.UnsentReplyHeld
}

// subjectCID is the CID a strongRef to the subject names: its latest record,
// or for a deleted subject the last one announced.
func subjectCID(state *store.AnnounceState) string {
	if state.RecordCID != "" {
		return state.RecordCID
	}
	return state.LastAnnouncedCID
}

// storedReplyRef is the reply.<name> strongRef of a stored comment record.
func storedReplyRef(record json.RawMessage, name string) (map[string]any, bool) {
	var stored struct {
		Reply map[string]struct {
			URI string `json:"uri"`
			CID string `json:"cid"`
		} `json:"reply"`
	}
	if len(record) == 0 || json.Unmarshal(record, &stored) != nil {
		return nil, false
	}
	ref, ok := stored.Reply[name]
	if !ok || ref.URI == "" || ref.CID == "" {
		return nil, false
	}
	return map[string]any{"uri": ref.URI, "cid": ref.CID}, true
}

// storedThread is the thread a stored comment's record names, with its
// reply strongRefs as stored.
func storedThread(state *store.AnnounceState) (directThread, map[string]any, bool) {
	root, rootOK := storedReplyRef(state.Record, "root")
	parent, parentOK := storedReplyRef(state.Record, "parent")
	if !rootOK || !parentOK {
		return directThread{}, nil, false
	}
	thread := directThread{rootURI: root["uri"].(string), parentURI: parent["uri"].(string)}
	return thread, map[string]any{"root": root, "parent": parent}, true
}

// directCommentWrite is one admitted direct comment activity being applied.
type directCommentWrite struct {
	h        *Handler
	groupDID string
	verdict  directVerdict
	activity *ap.Object
	signer   string
	event    *store.InboxEvent
	thread   directThread // for a Create or Update
}

// sideEffect runs in the comment's commit transaction. Lock order: the repo
// commit lock (the commit's, held throughout; the commit's own ap_objects
// and withhold rows are taken before this runs on a write and after it on a
// delete), for a Create or Update the author's account lock
// (refuseDeletedAuthorTx), the Group's hosted_communities row (shared, with
// a federation recheck), the thread's root's and then its parent's state rows (a Create
// or Update), the comment's state row, the comment's takedown subject lock,
// then delivery rows: a thread's rows are locked ancestors first, as the
// native fan-out locks them. A Create or Update in a Group that stopped
// federating, a thread that no longer holds, a reply beyond Lemmy's nesting
// cap, a comment already deleted, or a ban now in force on the author
// refuses the activity and rolls the commit back. An edit while the
// comment's restore Undo{Delete} is still owed (removalReachedPeers) is
// stored and recorded owed (update_owed) for the replay, which sends it
// after the Undo. Otherwise the activity is stored and the Group announces
// it once (reannounceDirectTx, with the
// author's DID as inner author), and the comment's state records it:
// announced at its record's CID, or deleted. The author's Delete while the
// Group does not federate is stored and not announced; the comment's state
// is deleted with the delete owed to peers (delete_owed, as the native
// fan-out records it) for the resume replay.
func (w *directCommentWrite) sideEffect(ctx context.Context, tx *sql.Tx, commit materialize.DirectCommentCommit) error {
	h := w.h
	if w.verdict.Kind == directKindComment || w.verdict.Kind == directKindCommentEdit {
		// Before the Group row: a hosted-Group account `!takedown` (or the
		// #account claim) holds the author's account lock while it lists
		// the author's subjects, so it either commits before the ban check
		// below reads it, or lists this comment once it commits; so does
		// the author's account deletion (refuseDeletedAuthorTx). An edit
		// is checked too (final review r11 S4): its upsert would rewrite a
		// record an opt-out committed since its pre-check has scrubbed.
		if err := refuseDeletedAuthorTx(ctx, tx, commit.AuthorDID); err != nil {
			return err
		}
	}
	if w.verdict.Kind == directKindComment {
		if err := refuseTombstonedCreateTx(ctx, tx, refID(w.activity.Object), refusalCommentDeleted); err != nil {
			return err
		}
	}
	federates := true
	if _, err := h.hostedCommunities.GetFederatingForShareTx(ctx, tx, w.groupDID, h.nativeCommunityFederation); err != nil {
		if !errors.IsNotFound(err) {
			return fmt.Errorf("ingest: recheck hosted Group %s: %w", w.groupDID, err)
		}
		if w.verdict.Kind != directKindDelete {
			return &directRefusalError{reason: refusalGroupNotFederating}
		}
		federates = false
	}
	states := store.NewAnnounceStates(h.db)
	if w.verdict.Kind != directKindDelete {
		read := func(ctx context.Context, groupDID, subjectURI string) (*store.AnnounceState, error) {
			return states.GetForUpdateTx(ctx, tx, groupDID, subjectURI)
		}
		refusal, err := directThreadRefusal(ctx, read, w.groupDID, w.thread)
		if err != nil {
			return err
		}
		if refusal != "" {
			return &directRefusalError{reason: refusal}
		}
	}
	current, err := states.GetForUpdateTx(ctx, tx, w.groupDID, commit.ATURI)
	if err != nil {
		return err
	}
	switch {
	case current != nil && current.State == string(fanout.StateDeleted):
		return &directRefusalError{reason: refusalCommentDeleted}
	case w.verdict.Kind == directKindCommentEdit && current != nil && current.State == string(fanout.StateRemoved):
		return &directRefusalError{reason: refusalCommentRemoved}
	case w.verdict.Kind == directKindComment && current != nil:
		return errDirectCommentStored
	case w.verdict.Kind != directKindComment && current == nil:
		return &directRefusalError{reason: refusalSubjectNotInGroup}
	}
	if w.verdict.Kind == directKindComment {
		depth, err := states.CommentDepthTx(ctx, tx, w.groupDID, w.thread.parentURI, fanout.MaxCommentDepth+1)
		if err != nil {
			return fmt.Errorf("ingest: depth of a reply to %s: %w", w.thread.parentURI, err)
		}
		if depth > fanout.MaxCommentDepth {
			return &directRefusalError{reason: refusalCommentTooDeep}
		}
	}
	if err := store.LockTakedownSubjectsTx(ctx, tx, commit.ATURI); err != nil {
		return fmt.Errorf("ingest: lock takedown subject %s: %w", commit.ATURI, err)
	}
	if w.verdict.Kind != directKindDelete {
		reason, err := store.BanInForceTx(ctx, tx, w.groupDID, commit.AuthorDID, time.Now())
		if err != nil {
			return fmt.Errorf("ingest: ban of comment author %s: %w", commit.AuthorDID, err)
		}
		switch reason {
		case store.BanReasonNone:
		case store.BanReasonCommunityBan:
			return &directRefusalError{reason: refusalAuthorCommunityBanned}
		case store.BanReasonAccountTakedownLabel, store.BanReasonAccountStatusTakedown:
			return &directRefusalError{reason: refusalAuthorAccountTakedown}
		default:
			return fmt.Errorf("ingest: ban of comment author %s: unknown ban reason %q", commit.AuthorDID, reason)
		}
	}
	// An edit while the comment's restore Undo{Delete} is still owed (the
	// service Person was absent) is stored and owed, not announced: a peer
	// ignores an Update of an object it holds removed, so the replay sends
	// it after the Undo.
	updateOwed := w.verdict.Kind == directKindCommentEdit && fanout.RemovalReachedPeers(current)
	if federates && !updateOwed {
		objectATURI := ""
		if w.verdict.Kind != directKindDelete {
			objectATURI = commit.ATURI
		}
		if err := h.reannounceDirectTx(ctx, tx, w.groupDID, w.verdict.GroupActorID, w.activity, w.signer, commit.ATURI,
			w.event, "", objectATURI); err != nil {
			return err
		}
	} else if _, err := storeDirectActivityTx(ctx, tx, w.groupDID, w.activity, w.signer, commit.ATURI, "", w.event); err != nil {
		return err
	}
	next, err := w.nextState(current, commit, federates)
	if err != nil {
		return err
	}
	if updateOwed {
		next.LastAnnouncedCID = current.LastAnnouncedCID
		if next.UnsentTransition != store.UnsentDeleteOwed {
			next.UnsentTransition = store.UnsentUpdateOwed
		}
	}
	if err := states.UpsertTx(ctx, tx, next); err != nil {
		return err
	}
	if w.verdict.Kind == directKindDelete {
		return h.settleHeldOnDeletedSubjectTx(ctx, tx, commit.ATURI)
	}
	return nil
}

// nextState is the comment's announce state once commit is applied: a new
// comment announced at its record's CID, an edit moved to the edited
// record's CID, a delete deleted with only its thread kept (as the fan-out
// keeps a deleted comment's), owed to peers (delete_owed) when the Group
// does not federate and its create was not itself withheld.
func (w *directCommentWrite) nextState(current *store.AnnounceState, commit materialize.DirectCommentCommit,
	federates bool) (store.AnnounceState, error) {
	if w.verdict.Kind == directKindDelete {
		next, err := authorDeletedComment(*current)
		if err != nil {
			return store.AnnounceState{}, err
		}
		switch {
		case current.UnsentTransition == store.UnsentCreateWithheld:
			// Never announced, so neither is its delete.
		case federates:
			next.UnsentTransition = ""
		default:
			next.UnsentTransition = store.UnsentDeleteOwed
		}
		return next, nil
	}
	record, err := json.Marshal(commit.Record)
	if err != nil {
		return store.AnnounceState{}, &directBodyUnstorableError{err: fmt.Errorf("ingest: encode comment %s: %w", commit.ATURI, err)}
	}
	next := store.AnnounceState{
		GroupDID:    w.groupDID,
		SubjectURI:  commit.ATURI,
		SubjectKind: store.AnnounceSubjectComment,
		AuthorDID:   commit.AuthorDID,
		State:       string(fanout.StateAnnounced),
	}
	if current != nil {
		next = *current
	} else {
		now := time.Now().UTC()
		next.AnnouncedAt = &now
	}
	next.RecordCID, next.Record, next.AcceptedCID, next.LastAnnouncedCID = commit.CID, record, commit.CID, commit.CID
	return next, nil
}

// authorDeletedComment is current, a comment's locked state, once its
// author deletes it: deleted with only its thread kept, as the fan-out keeps
// a deleted comment's.
func authorDeletedComment(current store.AnnounceState) (store.AnnounceState, error) {
	next := current
	next.State = string(fanout.StateDeleted)
	next.RecordCID, next.Record = "", nil
	if parent, ok := storedReplyRef(current.Record, "parent"); ok {
		root, _ := storedReplyRef(current.Record, "root")
		thread, err := json.Marshal(map[string]any{"reply": map[string]any{"root": root, "parent": parent}})
		if err != nil {
			return store.AnnounceState{}, fmt.Errorf("ingest: encode thread of %s: %w", current.SubjectURI, err)
		}
		next.Record = thread
	}
	return next, nil
}

// finishAppliedDelete completes a retried Delete whose record delete and
// announce state committed (the activity is stored) but whose mapping
// soft-delete did not: it soft-deletes the mapping. It is not a refusal.
func (w *directCommentWrite) finishAppliedDelete(ctx context.Context, mapping *store.APObjectMapping) error {
	if mapping.IsDeleted() {
		return nil
	}
	if err := w.h.objects.SoftDelete(ctx, mapping.APID); err != nil && !errors.IsNotFound(err) {
		return fmt.Errorf("ingest: direct comment %s: soft-delete mapping %s: %w", w.activity.ID, mapping.APID, err)
	}
	return nil
}

// outcome maps the result of a direct comment's write or delete: a refusal
// decided in its transaction is counted and skipped, as is every permanent
// refusal of the write (parser or lexicon limits, more spoilers
// than facets, no text, no published time, an author who cannot be bridged,
// a body the store refuses for good, and as a last resort any other skip,
// under comment_not_written); a comment already stored is skipped; the rest
// (a mint over the PLC budget included, which the queue parks) is returned.
func (w *directCommentWrite) outcome(err error) error {
	var refused *directRefusalError
	switch {
	case err == nil:
		return nil
	case stderrors.As(err, &refused):
		return w.h.refuseDirect(w.activity, w.signer, refused.reason)
	case stderrors.Is(err, errDirectCommentStored):
		return skip(w.activity.ID, errDirectCommentStored.Error())
	case stderrors.Is(err, materialize.ErrContentTooLong), errors.IsTooLarge(err):
		return w.h.refuseDirect(w.activity, w.signer, refusalContentTooLong)
	case stderrors.Is(err, materialize.ErrTooManySpoilers):
		return w.h.refuseDirect(w.activity, w.signer, refusalTooManySpoilers)
	case stderrors.Is(err, materialize.ErrCommentEmpty):
		return w.h.refuseDirect(w.activity, w.signer, refusalCommentEmpty)
	case stderrors.Is(err, materialize.ErrMarkdownLimit):
		w.h.logger.Info("direct comment refused: markdown parser limit", "activity", w.activity.ID)
		return w.h.refuseDirect(w.activity, w.signer, refusalMalformedBody)
	case stderrors.Is(err, materialize.ErrCommentUndated):
		return w.h.refuseDirect(w.activity, w.signer, refusalMalformedBody)
	case stderrors.Is(err, materialize.ErrAuthorNotBridgeable):
		w.h.logger.Info("direct comment refused: its author cannot be bridged", "activity", w.activity.ID, "error", err)
		return w.h.refuseDirect(w.activity, w.signer, refusalAuthorNotBridgeable)
	case w.h.bodyUnstorable(w.activity, err):
		return w.h.refuseDirect(w.activity, w.signer, refusalMalformedBody)
	case materialize.IsSkip(err):
		w.h.logger.Warn("direct comment refused: not written", "activity", w.activity.ID, "error", err)
		return w.h.refuseDirect(w.activity, w.signer, refusalCommentNotWritten)
	}
	return fmt.Errorf("ingest: direct comment %s: %w", w.activity.ID, err)
}
