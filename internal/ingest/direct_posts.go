package ingest

import (
	"context"
	"database/sql"
	"encoding/json"
	stderrors "errors"
	"fmt"

	"github.com/lib/pq"

	"tidepool/internal/acceptrec"
	"tidepool/internal/ap"
	"tidepool/internal/errors"
	"tidepool/internal/fanout"
	"tidepool/internal/materialize"
	"tidepool/internal/store"
)

// Refusals of a remote author's post activities.
const (
	// refusalPostDeleted: a Create, Update or Delete naming a deleted post.
	refusalPostDeleted directRefusal = "post_deleted"
	// refusalPostNotAccepted: an Update of a post Coves has not accepted in
	// the Group (no acceptance applied yet).
	refusalPostNotAccepted directRefusal = "post_not_accepted"
	// refusalPostHeld: an Update of a post whose acceptance Coves withdrew.
	refusalPostHeld directRefusal = "post_held"
	// refusalPostRemoved: an Update of a post the community removed.
	refusalPostRemoved directRefusal = "post_removed"
	// refusalPostNotWritten: the materializer skipped the post for a reason
	// no other key names (a concurrent binding of its Page, say).
	refusalPostNotWritten directRefusal = "post_not_written"
)

// DirectPostWriter writes the posts remote authors deliver directly to a
// hosted Group into the authors' repos (materialize.Materializer). The
// Handler reads it off its Materializer, like DirectCommentWriter.
type DirectPostWriter interface {
	WriteDirectPost(ctx context.Context, page *ap.Object, communityDID string,
		sideEffect materialize.DirectCommentSideEffect) (*materialize.Result, error)
	DeleteDirectPost(ctx context.Context, mapping *store.APObjectMapping, sideEffect materialize.DirectCommentSideEffect) error
}

// errDirectPostStored: a Create of a post the Group already holds (a
// replay, or a second Create of the same Page). Nothing is written.
var errDirectPostStored = stderrors.New("ingest: the post is already stored")

// directDeleteNamesPost reports whether objectID, the object of an admitted
// direct Delete, maps a post record: such a Delete is the post path's, any
// other the comment path's.
func (h *Handler) directDeleteNamesPost(ctx context.Context, objectID string) (bool, error) {
	mapping, err := h.objects.GetByAPID(ctx, objectID)
	if errors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("ingest: mapping of %s: %w", objectID, err)
	}
	return mapping.Collection == materialize.CollectionPostV2, nil
}

// storedDirectPost is the post of groupDID whose Page id is pageID, or nil
// when nothing is mapped under it; its state is nil when the Page is mapped
// but is no post of groupDID.
func (h *Handler) storedDirectPost(ctx context.Context, groupDID, pageID string) (*storedDirectComment, error) {
	mapping, err := h.objects.GetByAPID(ctx, pageID)
	if errors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("ingest: mapping of %s: %w", pageID, err)
	}
	state, err := store.NewAnnounceStates(h.db).Get(ctx, groupDID, mapping.ATURI)
	if err != nil {
		return nil, fmt.Errorf("ingest: announce state of %s in %s: %w", mapping.ATURI, groupDID, err)
	}
	if state != nil && state.SubjectKind != store.AnnounceSubjectPost {
		state = nil
	}
	return &storedDirectComment{mapping: mapping, state: state}, nil
}

// postEditRefusal is why an Update cannot apply to a post in state, or ""
// when it can: an edit applies only to a post Coves currently accepts in
// the Group (docs/PROTOCOL.md "Remote posts in hosted Groups").
func postEditRefusal(state *store.AnnounceState) directRefusal {
	switch fanout.State(state.State) {
	case fanout.StateAnnounced:
		return ""
	case fanout.StateDeleted:
		return refusalPostDeleted
	case fanout.StateHeld:
		return refusalPostHeld
	case fanout.StateRemoved:
		return refusalPostRemoved
	}
	return refusalPostNotAccepted
}

// handleDirectPost applies an admitted direct Create{Page}, Update{Page} or
// Delete of a post (docs/PROTOCOL.md "Direct deliveries to hosted Groups"). The Group must federate for a Create or Update;
// the author's Delete is applied whatever the Group's state. A Create names
// no stored post; an Update or Delete names a post the Group holds by its
// stored author (the announce state's author, never a refetch); an Update
// applies only while Coves accepts the post, and nothing applies to a
// deleted post. Coves decides admission: no ban or acceptance is checked
// here, and a Create or Update announces nothing (the fan-out announces the
// stored activity once Coves's acceptance of the record it produced
// appears). The author is minted through the materializer's mint path
// outside any transaction; then the record write, the stored activity and
// the post's announce state commit in one transaction, which rechecks the
// Group's federation and the post's state under lock. The author's Delete
// also applies the fan-out's author-delete transition there: a post peers
// were sent is retracted by the Group's Announce of the stored Delete.
func (h *Handler) handleDirectPost(ctx context.Context, activity *ap.Object, signer string, verdict directVerdict,
	event *store.InboxEvent) error {
	if h.directPosts == nil {
		h.logger.Error("direct post admitted but no post writer is wired", "activity", activity.ID)
		return errors.NewValidationError("directPosts", "no post writer is wired")
	}
	groupDID, federates, err := h.federatingGroupDID(ctx, verdict)
	if err != nil {
		return err
	}
	if !federates && (verdict.Kind != directKindDelete || groupDID == "") {
		return h.refuseDirect(activity, signer, refusalGroupNotFederating)
	}
	if verdict.Kind == directKindPost || verdict.Kind == directKindPostEdit {
		foreign, err := h.namesOtherCommunity(ctx, activity, verdict.GroupActorID)
		if err != nil {
			return err
		}
		if foreign {
			return h.refuseDirect(activity, signer, refusalForeignAudience)
		}
	}
	stored, err := h.storedDirectPost(ctx, groupDID, refID(activity.Object))
	if err != nil {
		return err
	}
	signerDID, err := h.bridgedDIDOf(ctx, signer)
	if err != nil {
		return err
	}

	write := directPostWrite{h: h, groupDID: groupDID, verdict: verdict, activity: activity, signer: signer, event: event}
	switch verdict.Kind {
	case directKindPost:
		switch {
		case stored == nil:
			deleted, err := h.deletedBeforeCreate(ctx, refID(activity.Object))
			if err != nil {
				return err
			}
			if deleted {
				return h.refuseDirect(activity, signer, refusalPostDeleted)
			}
		case stored.state == nil:
			// The Page is mapped, but not as a post of this Group.
			return h.refuseDirect(activity, signer, refusalSubjectNotInGroup)
		case !storedAuthor(stored.state, signerDID):
			return h.refuseDirect(activity, signer, refusalNotStoredAuthor)
		case stored.state.State == string(fanout.StateDeleted):
			return h.refuseDirect(activity, signer, refusalPostDeleted)
		default:
			return skip(activity.ID, errDirectPostStored.Error())
		}
		_, err = h.directPosts.WriteDirectPost(ctx, activity.Object, groupDID, write.sideEffect)
		return write.outcome(err)
	case directKindPostEdit:
		switch {
		case stored == nil || stored.state == nil:
			return h.refuseDirect(activity, signer, refusalSubjectNotInGroup)
		case !storedAuthor(stored.state, signerDID):
			return h.refuseDirect(activity, signer, refusalNotStoredAuthor)
		}
		if refusal := postEditRefusal(stored.state); refusal != "" {
			return h.refuseDirect(activity, signer, refusal)
		}
		_, err = h.directPosts.WriteDirectPost(ctx, activity.Object, groupDID, write.sideEffect)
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
			// The author's records were scrubbed (an opt-out) and the post's
			// retraction has not run yet: their Delete retracts it.
			return write.outcome(h.applyScrubbedSubjectDelete(ctx, stored.mapping, write.sideEffect))
		case stored.state.State == string(fanout.StateDeleted), stored.mapping.IsDeleted():
			applied, err := store.StoredInboundActivityExists(ctx, h.db, activity.ID)
			if err != nil {
				return err
			}
			if applied {
				return write.finishAppliedDelete(ctx, stored.mapping)
			}
			return h.refuseDirect(activity, signer, refusalPostDeleted)
		}
		return write.outcome(h.directPosts.DeleteDirectPost(ctx, stored.mapping, write.sideEffect))
	}
	return fmt.Errorf("ingest: direct delivery %s admitted as unknown kind %q", activity.ID, verdict.Kind)
}

// markDeletedBeforeCreate lays the origin-wide tombstone marker for the
// object of an admitted direct Delete that found nothing stored, as
// handleDelete does for a Delete naming no Group: the Delete reached the
// Group before its Create (the sender reordered or retried), and the marker
// is what makes deletedBeforeCreate refuse that Create when it arrives. Only
// a signer of the object's own authority may lay it, the rule
// authorizeDelete applies to a bare Delete; any other signer lays nothing.
func (h *Handler) markDeletedBeforeCreate(ctx context.Context, activity *ap.Object, signer string) error {
	objectID := refID(activity.Object)
	if objectID == "" || !ap.SameAuthority(objectID, signer) {
		return nil
	}
	mapped, err := store.RecordUnstoredDeleteMarker(ctx, h.db, objectID)
	if err != nil {
		return fmt.Errorf("ingest: record tombstone for %s: %w", objectID, err)
	}
	if mapped {
		// A Create committed the object since this Delete looked: retry,
		// so the Delete applies to the stored object.
		return fmt.Errorf("ingest: %s was stored while its Delete %s was applied; retrying", objectID, activity.ID)
	}
	return nil
}

// refuseTombstonedCreateTx refuses, on the Create's commit transaction, a
// Create of objectID whose origin-wide tombstone marker a Delete laid after
// the Create's own check (deletedBeforeCreate) and before its commit. It
// takes objectID's object delete lock, which the Delete's marker takes too
// (store.RecordUnstoredDeleteMarker), so one of the two sees the other.
func refuseTombstonedCreateTx(ctx context.Context, tx *sql.Tx, objectID string, refusal directRefusal) error {
	if objectID == "" {
		return nil
	}
	if err := store.LockObjectDeleteTx(ctx, tx, objectID); err != nil {
		return err
	}
	deleted, err := store.OriginTombstoneExistsTx(ctx, tx, objectID)
	if err != nil {
		return err
	}
	if deleted {
		return &directRefusalError{reason: refusal}
	}
	return nil
}

// deletedBeforeCreate reports whether the object objectID, not stored, was
// deleted by its origin before its Create arrived: the origin's Delete
// reached the shared inbox first (on another ordering key), found nothing
// stored, and laid the origin-wide tombstone marker (handleDelete, or
// markDeletedBeforeCreate for a Delete addressed to the Group).
func (h *Handler) deletedBeforeCreate(ctx context.Context, objectID string) (bool, error) {
	if objectID == "" {
		return false, nil
	}
	deleted, err := h.tombstones.ExistsFor(ctx, objectID, "")
	if err != nil {
		return false, fmt.Errorf("ingest: tombstone check for %s: %w", objectID, err)
	}
	return deleted, nil
}

// The materializer is the Handler's post and comment writer.
var (
	_ DirectPostWriter    = (*materialize.Materializer)(nil)
	_ DirectCommentWriter = (*materialize.Materializer)(nil)
)

// directPostWrite is one admitted direct post activity being applied.
type directPostWrite struct {
	h        *Handler
	groupDID string
	verdict  directVerdict
	activity *ap.Object
	signer   string
	event    *store.InboxEvent
}

// sideEffect runs in the post's commit transaction. Lock order: the repo
// commit lock (the commit's, held throughout), for a Create or Update the
// author's account lock (refuseDeletedAuthorTx refuses an author whose account was
// marked deleted), the Group's
// hosted_communities row (shared, with a federation recheck), the post's
// state row, the post's takedown subject lock (a Delete), then delivery
// rows: the fan-out's order with its author ap_actors share lock left out,
// as on the comment path (no lock is taken out of the fan-out's order).
// A Create or Update in a Group that stopped federating, or on a post whose
// state no longer admits it, refuses the activity and rolls the commit back.
//
// A Create stores the activity with the record CID it produced and records
// the post as stored and not yet accepted (state NULL, the author's DID);
// an Update stores the activity likewise and refreshes the post's record,
// leaving its state alone. Both first check that the Announce embedding the
// activity can be stored (announceStorable). Neither enqueues anything. A Delete stores the
// activity and applies the author-delete transition (fanout.Decide): a post
// announced or held, whose create peers were sent, is retracted by the
// Group's Announce of the stored Delete, or recorded as owed (delete_owed)
// while the Group does not federate; a post never accepted is just deleted.
func (w *directPostWrite) sideEffect(ctx context.Context, tx *sql.Tx, commit materialize.DirectCommentCommit) error {
	h := w.h
	if w.verdict.Kind == directKindPost || w.verdict.Kind == directKindPostEdit {
		// An edit too (final review r11 S4): its upsert would rewrite a
		// record an opt-out or account deletion committed since its
		// pre-check has scrubbed, and clear its mapping's tombstone.
		if err := refuseDeletedAuthorTx(ctx, tx, commit.AuthorDID); err != nil {
			return err
		}
	}
	if w.verdict.Kind == directKindPost {
		if err := refuseTombstonedCreateTx(ctx, tx, refID(w.activity.Object), refusalPostDeleted); err != nil {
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
	current, err := states.GetForUpdateTx(ctx, tx, w.groupDID, commit.ATURI)
	if err != nil {
		return err
	}
	switch {
	case current != nil && current.SubjectKind != store.AnnounceSubjectPost:
		return &directRefusalError{reason: refusalSubjectNotInGroup}
	case current != nil && current.State == string(fanout.StateDeleted):
		return &directRefusalError{reason: refusalPostDeleted}
	case w.verdict.Kind == directKindPost && current != nil:
		return errDirectPostStored
	case w.verdict.Kind != directKindPost && current == nil:
		return &directRefusalError{reason: refusalSubjectNotInGroup}
	case current != nil && current.AuthorDID != commit.AuthorDID:
		return &directRefusalError{reason: refusalNotStoredAuthor}
	case w.verdict.Kind == directKindPostEdit:
		if refusal := postEditRefusal(current); refusal != "" {
			return &directRefusalError{reason: refusal}
		}
	}

	if w.verdict.Kind == directKindDelete {
		return w.deleteTx(ctx, tx, states, *current, commit, federates)
	}
	record, err := json.Marshal(commit.Record)
	if err != nil {
		return &directBodyUnstorableError{err: fmt.Errorf("ingest: encode post %s: %w", commit.ATURI, err)}
	}
	if err := w.announceStorable(ctx, tx); err != nil {
		return err
	}
	stored, err := storeDirectActivityTx(ctx, tx, w.groupDID, w.activity, w.signer, commit.ATURI, commit.CID, w.event)
	if err != nil {
		return err
	}
	if !stored {
		// The activity id is stored already (inbox_events admits an id
		// once, so only a replay gets here): its record version is mapped.
		return errDirectPostStored
	}
	next := store.AnnounceState{
		GroupDID:       w.groupDID,
		SubjectURI:     commit.ATURI,
		SubjectKind:    store.AnnounceSubjectPost,
		AuthorDID:      commit.AuthorDID,
		AcceptanceRKey: acceptrec.SubjectRKey(commit.ATURI),
	}
	if current != nil {
		next = *current
	}
	next.RecordCID, next.Record = commit.CID, record
	return states.UpsertTx(ctx, tx, next)
}

// announceStorable checks, in tx, that the Group's Announce embedding the
// activity, which the fan-out enqueues once Coves accepts the record, can be
// stored: the encoder takes the body and Postgres converts the payload to
// jsonb. A refusal here is a directBodyUnstorableError, so the activity is
// refused malformed_body before its record is written, never at acceptance
// time.
func (w *directPostWrite) announceStorable(ctx context.Context, tx *sql.Tx) error {
	announceID, err := fanout.GroupReannounceID(w.verdict.GroupActorID, w.activity.ID)
	if err != nil {
		return fmt.Errorf("ingest: re-announce of %s: %w", w.activity.ID, err)
	}
	payload, err := fanout.GroupReannouncePayload(w.verdict.GroupActorID, announceID, w.event.Payload)
	if err != nil {
		return &directBodyUnstorableError{err: fmt.Errorf("ingest: embed %s in the Group's Announce: %w", w.activity.ID, err)}
	}
	return bodyRejectedByStore(store.ProbeJSONBTx(ctx, tx, payload))
}

// deleteTx applies the author's Delete of current, the post's locked state,
// in tx.
func (w *directPostWrite) deleteTx(ctx context.Context, tx *sql.Tx, states *store.AnnounceStates,
	current store.AnnounceState, commit materialize.DirectCommentCommit, federates bool) error {
	h := w.h
	next, announce := authorDeletedPost(current)
	// The subject lock comes before any state is written, on every branch,
	// as on the comment path and in the fan-out.
	if err := store.LockTakedownSubjectsTx(ctx, tx, commit.ATURI); err != nil {
		return fmt.Errorf("ingest: lock takedown subject %s: %w", commit.ATURI, err)
	}
	switch {
	case announce && federates:
		if err := h.reannounceDirectTx(ctx, tx, w.groupDID, w.verdict.GroupActorID, w.activity, w.signer, commit.ATURI,
			w.event, "", ""); err != nil {
			return err
		}
		next.UnsentTransition = ""
		next.OutboxItem = nil
	case announce:
		if _, err := storeDirectActivityTx(ctx, tx, w.groupDID, w.activity, w.signer, commit.ATURI, "", w.event); err != nil {
			return err
		}
		next.UnsentTransition = store.UnsentDeleteOwed
	default:
		if _, err := storeDirectActivityTx(ctx, tx, w.groupDID, w.activity, w.signer, commit.ATURI, "", w.event); err != nil {
			return err
		}
		next.OutboxItem = nil
	}
	if err := states.UpsertTx(ctx, tx, next); err != nil {
		return err
	}
	return h.settleHeldOnDeletedSubjectTx(ctx, tx, commit.ATURI)
}

// settleHeldOnDeletedSubjectTx settles, in tx, the deliveries held on
// subjectATURI (a pause-held Create the pause's lift re-keyed onto its held
// or removed subject) against the deleted state the caller has just written,
// which cancels them (store ReleaseHeldTx), as the fan-out's author delete
// does. The caller holds the subject's state row and its takedown subject
// lock.
func (h *Handler) settleHeldOnDeletedSubjectTx(ctx context.Context, tx *sql.Tx, subjectATURI string) error {
	if _, err := store.NewOutboundDeliveries(h.db).ReleaseHeldTx(ctx, tx, subjectATURI); err != nil {
		return fmt.Errorf("ingest: settle deliveries held on %s: %w", subjectATURI, err)
	}
	return nil
}

// authorDeletedPost is current, a post's locked state, once its author
// deletes it (the fan-out's author-delete transition), and whether peers
// may hold the post, so its Delete is announced: a post announced, held or
// removed whose create was not withheld.
func authorDeletedPost(current store.AnnounceState) (store.AnnounceState, bool) {
	decision := fanout.Decide(fanout.Subject{
		State:            fanout.State(current.State),
		LastAnnouncedCID: current.LastAnnouncedCID,
		AcceptedCID:      current.AcceptedCID,
	}, fanout.Event{Kind: fanout.EventAuthorDelete})
	next := current
	next.State = string(decision.Next.State)
	next.AcceptedCID = decision.Next.AcceptedCID
	next.RecordCID, next.Record, next.DeferredAcceptedCID = "", nil, ""
	// A deleted post's restore waits on nothing.
	next.RemovalHold = ""
	return next, decision.Action == fanout.ActionDelete && current.UnsentTransition != store.UnsentCreateWithheld
}

// outcome maps the result of a direct post's write or delete: a refusal
// decided in its transaction is counted and skipped, as is every permanent
// refusal of the write (parser or lexicon limits, more
// spoilers than facets, no published time, an author who cannot be
// bridged, a body the store refuses for good, and as a last resort any
// other skip, under post_not_written); a post already stored is skipped;
// the rest (a mint over the PLC budget included, which the queue parks) is
// returned.
//
// Every outcome but a refusal or a skip invalidates the Group's cache: the
// post's announce state may have committed even when a later step failed
// (a Delete whose mapping soft-delete fails after its record delete).
func (w *directPostWrite) outcome(err error) error {
	var refused *directRefusalError
	switch {
	case err == nil:
		w.invalidateGroup()
		return nil
	case stderrors.As(err, &refused):
		return w.h.refuseDirect(w.activity, w.signer, refused.reason)
	case stderrors.Is(err, errDirectPostStored):
		return skip(w.activity.ID, errDirectPostStored.Error())
	case stderrors.Is(err, materialize.ErrContentTooLong), errors.IsTooLarge(err):
		return w.h.refuseDirect(w.activity, w.signer, refusalContentTooLong)
	case stderrors.Is(err, materialize.ErrTooManySpoilers):
		return w.h.refuseDirect(w.activity, w.signer, refusalTooManySpoilers)
	case stderrors.Is(err, materialize.ErrMarkdownLimit):
		w.h.logger.Info("direct post refused: markdown parser limit", "activity", w.activity.ID)
		return w.h.refuseDirect(w.activity, w.signer, refusalMalformedBody)
	case stderrors.Is(err, materialize.ErrCommentUndated):
		return w.h.refuseDirect(w.activity, w.signer, refusalMalformedBody)
	case stderrors.Is(err, materialize.ErrAuthorNotBridgeable):
		w.h.logger.Info("direct post refused: its author cannot be bridged", "activity", w.activity.ID, "error", err)
		return w.h.refuseDirect(w.activity, w.signer, refusalAuthorNotBridgeable)
	case w.h.bodyUnstorable(w.activity, err):
		return w.h.refuseDirect(w.activity, w.signer, refusalMalformedBody)
	case materialize.IsSkip(err):
		w.h.logger.Warn("direct post refused: not written", "activity", w.activity.ID, "error", err)
		return w.h.refuseDirect(w.activity, w.signer, refusalPostNotWritten)
	}
	w.invalidateGroup()
	return fmt.Errorf("ingest: direct post %s: %w", w.activity.ID, err)
}

// invalidateGroup drops the Group's cached serving state.
func (w *directPostWrite) invalidateGroup() {
	if w.h.groupCache != nil {
		w.h.groupCache.Invalidate(w.groupDID)
	}
}

// finishAppliedDelete completes a retried Delete whose record delete and
// announce state committed (the activity is stored) but whose mapping
// soft-delete did not: it soft-deletes the mapping and invalidates the
// Group. It is not a refusal.
func (w *directPostWrite) finishAppliedDelete(ctx context.Context, mapping *store.APObjectMapping) error {
	defer w.invalidateGroup()
	if mapping.IsDeleted() {
		return nil
	}
	if err := w.h.objects.SoftDelete(ctx, mapping.APID); err != nil && !errors.IsNotFound(err) {
		return fmt.Errorf("ingest: direct post %s: soft-delete mapping %s: %w", w.activity.ID, mapping.APID, err)
	}
	return nil
}

// namesOtherCommunity reports whether activity, or the Page it embeds, is
// addressed (to, cc or audience) to a community actor other than
// groupActorID that Tidepool knows: a bridged remote community or another
// Group actor. A peer can file a Page under a community it names in to or
// cc, so the Group must not announce one that names another.
func (h *Handler) namesOtherCommunity(ctx context.Context, activity *ap.Object, groupActorID string) (bool, error) {
	var others []string
	for _, iri := range addressedIRIs(activity) {
		if iri != groupActorID {
			others = append(others, iri)
		}
	}
	if len(others) == 0 {
		return false, nil
	}
	var found bool
	err := h.db.QueryRowContext(ctx, `
		SELECT EXISTS (SELECT 1 FROM communities WHERE ap_group_id = ANY($1))
		    OR EXISTS (SELECT 1 FROM bridged_actors WHERE actor_type = 'group' AND ap_actor_id = ANY($1))
		    OR EXISTS (SELECT 1 FROM ap_actors WHERE kind = 'group' AND actor_id = ANY($1))`,
		pq.Array(others)).Scan(&found)
	if err != nil {
		return false, fmt.Errorf("ingest: community addresses of %s: %w", activity.ID, err)
	}
	return found, nil
}
