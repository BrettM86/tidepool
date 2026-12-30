// Consent enforcement (PLAN.md locked decision 6, mirroring Bridgy Fed
// norms — the policy is documented in docs/PROTOCOL.md "Consent policy"):
//
//   - #nobridge / #nobot in an actor's summary or tags blocks
//     materialization. The materializer scans on FIRST SIGHT (an opted-out
//     actor is never minted) and on every profile refresh; a previously
//     bridged actor who adds the marker gets their existing records
//     scrubbed and consent set to nobridge (reversible: removing the
//     marker restores bridging on the next refresh).
//   - Delete(Actor) tombstones the bridged repo: every record scrubbed,
//     consent set to deleted (terminal).
//
// This file wires the activity-side triggers: profile Updates (the "on
// profile Update" scan — RefreshActor/RefreshCommunity re-run the marker
// scan), Delete dispatch, and Undo{Delete} restores. The signature contract
// from task 05 is enforced here: an embedded actor document is trusted only
// when the verified signer IS that actor; anything else is re-fetched from
// its origin.

package ingest

import (
	"context"
	stderrors "errors"
	"expvar"
	"fmt"
	"net/url"
	"slices"
	"strings"
	"time"

	"tidepool/internal/ap"
	"tidepool/internal/errors"
	"tidepool/internal/materialize"
	"tidepool/internal/store"
)

// applyProfileUpdate handles Update{Person|Service|Group}. The embedded document is
// passed to the materializer (which trusts it) ONLY when the verified
// signer is the updated actor itself; otherwise the update degrades to a
// forced re-fetch by IRI — same effect, no trust in the delivered body.
// Refresh* re-runs the consent-marker scan, so a profile that gained
// #nobridge is scrubbed and suppressed on this path.
//
// An id the bridge already maps as CONTENT (a post, comment, or any other
// non-profile collection) is not an actor, whatever the document claims: the
// update is dropped on both paths before any fetch or mint, so it can neither
// mint an identity for that IRI nor take the content's mapping over.
//
// A profile Update is refresh-only, whoever delivers it (bare or inside a
// followed community's Announce): it may re-materialize an actor/community the
// bridge ALREADY bridged, but must never mint or bridge a previously-unknown
// one. Otherwise any self-signed actor, or any followed community, could drive
// an outbound fetch to an arbitrary target IRI (an SSRF / fetch-oracle) and
// burn the permanent-PLC mint budget, defeating the subscription-trust model.
// The bridged_actors row must carry the type the document claims (the same
// type that picks RefreshActor or RefreshCommunity below), and an Update{Group}
// additionally needs an existing communities row: a Group bridged only as an
// author or voter is not turned into a community by its own profile update.
func (h *Handler) applyProfileUpdate(ctx context.Context, actorDoc *ap.Object, signer string) error {
	wantType := store.ActorTypePerson
	if actorDoc.Type == ap.TypeGroup {
		wantType = store.ActorTypeGroup
	}
	if mapping, err := h.objects.GetByAPID(ctx, actorDoc.ID); err == nil {
		if mapping.Collection != materialize.CollectionActorProfile &&
			mapping.Collection != materialize.CollectionCommunityProfile {
			return skip(actorDoc.ID,
				"profile update names an id the bridge maps as content ("+mapping.Collection+")")
		}
	} else if !errors.IsNotFound(err) {
		return fmt.Errorf("ingest: check mapping for profile update %s: %w", actorDoc.ID, err)
	}
	bridgedType, found, err := h.bridgedActorType(ctx, actorDoc.ID)
	if err != nil {
		return err
	}
	if !found {
		return skip(actorDoc.ID,
			"profile update for an actor we have not bridged (refresh-only, never mint)")
	}
	if bridgedType != wantType {
		return skip(actorDoc.ID, fmt.Sprintf(
			"profile update type mismatch: bridged as %s, update claims %s", bridgedType, wantType))
	}
	if wantType == store.ActorTypeGroup {
		if _, err := h.communities.GetByAPGroupID(ctx, actorDoc.ID); errors.IsNotFound(err) {
			return skip(actorDoc.ID,
				"Update{Group} for a group that is not a bridged community (refresh-only, never create)")
		} else if err != nil {
			return fmt.Errorf("ingest: look up community for profile update %s: %w", actorDoc.ID, err)
		}
	}
	ref := actorDoc
	if actorDoc.ID != signer {
		// Not self-signed: use a bare reference so the materializer
		// re-fetches the document from the actor's own origin.
		ref = &ap.Object{ID: actorDoc.ID}
	}
	if wantType == store.ActorTypeGroup {
		_, err = h.mat.RefreshCommunity(ctx, ref)
	} else {
		_, err = h.mat.RefreshActor(ctx, ref)
	}
	return err
}

// handleDelete processes Delete{object-or-actor}. announcer is the
// announcing community, already resolved by handleAnnounce (nil when the
// activity was delivered bare).
//
// Authorization: a Delete announced by a followed community is trusted for
// records that belong to that community — its own repo for posts, its
// thread root for comments (the community moderates the content posted into
// it, wherever the author lives). A bare Delete must come from the deleted
// id's own authority (the actor deleting their content/account, or their
// instance acting for them). An announced delete of an id the bridge has no
// mapping for is accepted too, but reaches only the tombstone marker below:
// nothing is removed because nothing was ever materialized, and the marker is
// scoped to the announcing community so it cannot suppress anyone else's
// content. Everything else drops.
//
// On a PieFed-family community the community's Announce does not vouch for
// the decision, so an announced Delete by someone neither the content's author
// nor a moderator of the community changes nothing, and the author's own
// Delete is an author delete whatever it carries (refusePiefedFamilyDelete).
func (h *Handler) handleDelete(ctx context.Context, del *ap.Object, signer string, announcer *store.Community) error {
	targetID := refID(del.Object)
	if targetID == "" {
		return errors.NewValidationError("delete", "delete carries no object id")
	}
	if err := h.authorizeDelete(ctx, del.ID, targetID, signer, announcer); err != nil {
		return err
	}

	// MODERATOR REMOVAL, not a delete. Lemmy spells the two with the same
	// activity and distinguishes them by `summary`: a moderator's removal
	// carries the key (EMPTY when they gave no reason), an author deleting
	// their own post omits it entirely. Reading one as the other either
	// destroys an author's post over a moderator's hidden action or fabricates
	// a moderation record against someone who moderated nobody, so the
	// question asked is key PRESENCE (HasSummary), never whether the text is
	// empty.
	//
	// It diverts before the tombstone marker and the delete dispatch below on
	// purpose: the post is not going anywhere. Laying a marker would suppress
	// the post's own later Creates and Updates, and deleting the record would
	// hand one community the power to destroy content in all the others.
	byAuthor := false
	if announcer != nil {
		refused, authorDelete, err := h.refusePiefedFamilyDelete(ctx, del, targetID, announcer)
		if err != nil || refused {
			return err
		}
		if authorDelete {
			byAuthor = true
		} else {
			handled, authored, err := h.moderateAnnouncedDelete(ctx, del, targetID, announcer)
			if err != nil || handled {
				return err
			}
			byAuthor = authored
		}
	}

	// Record the tombstone marker BEFORE deleting: if this is a Delete for
	// an object we never materialized, the marker is the only thing
	// stopping a later (re-delivered, out-of-order) Create from
	// resurrecting it. Scoped to the announcing community; a bare delivery
	// passed the same-authority origin check, so its marker is global.
	if err := h.tombstones.Record(ctx, targetID, announcerGroupID(announcer)); err != nil {
		return fmt.Errorf("ingest: record tombstone for %s: %w", targetID, err)
	}
	// A bare Delete of an actor (its own account deletion) also ends its
	// follows of hosted Groups, whatever their subscription state and
	// whether or not it was ever bridged; for any other target no follower
	// row matches. A row holding a subscription record is left removing, and
	// its record is deleted here, before the delete below tombstones the
	// actor's account, so the deletion precedes the #account frame. A removal
	// that fails is logged and left to the subscription sweep, and the
	// account is deleted regardless: a record deletion after the #account
	// frame is the lesser harm than an account deletion that never happens.
	if announcer == nil && h.groupFollowers != nil {
		if _, err := h.groupFollowers.DeleteFollowerEverywhere(ctx, targetID); err != nil {
			return fmt.Errorf("ingest: end group follows of %s: %w", targetID, err)
		}
		if h.followerSubscriptions != nil {
			if err := h.followerSubscriptions.FinishRemovalsOf(ctx, targetID); err != nil {
				h.logger.Warn("subscription record removal on self-Delete left to the sweep",
					"actor", targetID, "error", err)
			}
		}
	}
	// Actor vs content is decided ONCE, by authorizeDelete, and the dispatch
	// here carries that decision into the materializer instead of letting it
	// re-derive one. An ANNOUNCED delete can only ever have been authorized
	// for CONTENT (every actor target — bridged_actors row or profile mapping
	// — is refused above), so it takes the content-only entry: HandleDelete
	// would re-read bridged_actors, and an actor being minted right now has
	// neither row when authorizeDelete looks and an actor row by the time the
	// materializer looks, which would turn an unrelated community's announced
	// delete into that actor's terminal scrub. A BARE delete keeps the full
	// dispatch — Delete(Actor) arrives on exactly that path, and an origin may
	// delete its own actor.
	//
	// The author's own delete of a postv2 or a comment (byAuthor) also deletes
	// any of the subject's image bytes no other record uses (see
	// materialize.HandleAuthorDeleteRecord).
	deleteTarget := h.mat.HandleDelete
	switch {
	case byAuthor:
		deleteTarget = h.mat.HandleAuthorDeleteRecord
	case announcer != nil:
		deleteTarget = h.mat.HandleDeleteRecord
	}
	if err := deleteTarget(ctx, targetID); err != nil {
		return err
	}
	// A bare Delete of a bridged actor (their own account deletion, or their
	// instance's) has just scrubbed their records and marked the account
	// deleted: their posts and comments in hosted Groups are retracted too,
	// so peers do not keep what Coves no longer has. It runs after the mark
	// so that a direct Create racing the scrub is either listed here or
	// refused (deleteRemoteAuthorSubjects); a retry after a failure here
	// finds the account deleted, skips the scrub and runs this again.
	if announcer == nil {
		if err := h.deleteRemoteAuthorSubjects(ctx, targetID); err != nil {
			return err
		}
	}
	return nil
}

// moderateAnnouncedDelete decides what an ANNOUNCED Delete of bridged content
// actually is, and applies it when the answer is a community removal. It
// reports whether it took the activity; declining leaves the caller on the
// ordinary delete path.
//
// TWO questions, in this order:
//
//  1. Does the activity carry a `summary`? Lemmy marks a moderator removal by
//     putting the key on the Delete (EMPTY when no reason was typed) and an
//     author's own delete by omitting it. Presence, never emptiness.
//  2. If it does NOT, is the inner Delete's actor the post's author? The
//     HTTP signature covers the ANNOUNCING COMMUNITY's key, not the inner
//     attribution, so that attribution is a claim rather than a proof — but
//     it is the only signal distinguishing the two shapes, and self-delete
//     semantics DESTROY the author's record. A community announcing a
//     summary-less Delete attributed to somebody else is claiming an
//     authority it does not have: at most it may withdraw the post from
//     ITSELF. Granting it the author's path would let one followed community
//     destroy any bridged author's content with a single activity, leaving no
//     moderation record behind. So anything that is not provably the author
//     is treated as a removal — the community-scoped action it is entitled to.
//
// byAuthor reports a decline because the Delete is the author's own (no
// summary, attributed to the author): the only decline that is an author's
// delete.
//
// It declines for everything the postv2 moderation records do not describe: an
// id the bridge never materialized, a mapping already tombstoned, and above
// all the PRE-FLIP era, whose posts live in the community's own repo with no
// acceptance to replace. Writing a removal for a legacy post would announce a
// visibility mechanism Coves does not consult for that collection, so those
// keep the v1 behaviour exactly: delete the record, tombstone the mapping.
//
// A NATIVE (bridge-origin) comment is TAKEN here and decided by
// moderateNativeComment: declining would run that v1 behaviour against a record
// in the author's own repo.
//
// The three counters below are the operator's answer to "what has this bridge
// done about native comments?", and they are SEPARATE because the questions are.
// A moderator's removal and an author's own delete arrive on the same activity,
// distinguished only by `summary`, so counting them together (as 17c-1's single
// deferred counter did) reports a number that cannot tell a moderated comment
// from an unmoderated one.
var (
	// NativeCommentRemoved counts announced moderator removals of native
	// comments that were RECORDED bridge-side.
	NativeCommentRemoved = expvar.NewInt("tidepool_moderation_native_comment_removed")
	// NativeCommentRemovalLifted counts the Undos that cleared one.
	NativeCommentRemovalLifted = expvar.NewInt("tidepool_moderation_native_comment_removal_lifted")
	// NativeCommentSummarylessDelete counts summary-less announced deletes of
	// native comments: taken, and deliberately recorded nowhere. A DECIDED
	// non-action, so it is counted — a flat zero must not be readable as "this
	// never happens".
	//
	// It is named for the SHAPE, not for a motive. The obvious name
	// (…_self_deleted) would claim the author deleted their own comment, and
	// nothing here establishes that: an Announce's inner actor is not
	// authenticated, and a TRUTHFUL author self-delete is dropped as a
	// local-actor echo before this branch is reached. So what this counter
	// actually sees is summary-less announces carrying foreign or unverifiable
	// attribution, and it must not be read as a census of author deletions.
	NativeCommentSummarylessDelete = expvar.NewInt("tidepool_moderation_native_comment_summaryless_delete")
)

func (h *Handler) moderateAnnouncedDelete(ctx context.Context, del *ap.Object, targetID string, announcer *store.Community) (handled, byAuthor bool, err error) {
	mapping, err := h.objects.GetByAPID(ctx, targetID)
	if errors.IsNotFound(err) {
		if del.HasSummary() {
			// A moderator removal for something never materialized. Nothing to
			// remove, and the tombstone marker below is all that happens —
			// worth saying out loud, because it is also what a removal
			// announced for another community's content looks like.
			h.logger.Warn("announced moderator removal for an unmapped object; nothing to remove",
				"ap_id", targetID)
		}
		return false, false, nil
	}
	if err != nil {
		return false, false, fmt.Errorf("ingest: look up mapping for removal of %s: %w", targetID, err)
	}
	if mapping.IsDeleted() {
		return false, false, nil
	}
	if mapping.Collection != materialize.CollectionPostV2 {
		// A native comment is handled here and never falls through to the
		// delete path below. Falling through would soft-delete our mapping and
		// attempt a record delete in the author's repo, which this bridge does
		// not host (while resolveSubject would still read the live outbound
		// row and keep federating replies).
		//
		// Every announced delete of a native comment is taken, not only a
		// summary-bearing one: the author's own deletes arrive through the
		// consumer (their repo), never announced back at us, so an announced
		// one is either a moderation action or an echo — and neither may reach
		// a path that deletes the author's record.
		if mapping.Origin == store.OriginBridge {
			return true, false, h.moderateNativeComment(ctx, del, mapping, announcer)
		}
		if mapping.Collection == materialize.CollectionComment {
			return h.removeBridgedComment(ctx, del, mapping, announcer)
		}
		return false, false, nil
	}
	if !del.HasSummary() {
		authored, aerr := h.deleteIsByAuthor(ctx, del, mapping)
		if aerr != nil {
			return false, false, aerr
		}
		if authored {
			return false, true, nil // the author's own delete: v1 self-delete semantics
		}
		h.logger.Info("summary-less announced delete is not the author's; treating it as a community removal",
			"ap_id", targetID, "actor", refID(del.Actor))
		return true, false, h.mat.RemovePost(ctx, mapping, "")
	}
	return true, false, h.mat.RemovePost(ctx, mapping, del.Summary)
}

// removeBridgedComment decides an announced Delete of a BRIDGED Lemmy comment
// by the rule postv2 uses: a Delete carrying a `summary` (presence, even empty),
// or carrying none and not provably by the comment's author, is a community
// removal. The comment's record and mapping stay, and a removal record is
// written into the community that owns the comment's thread. Only the author's
// own summary-less Delete is declined, so it takes the v1 record delete.
//
// A removal carrying withReplies:true (Lemmy 1.0, deletion/delete.rs:176-200)
// removes every live bridged comment under it the announcer owns, with the
// same code and reason; a descendant already removed for another reason (an
// author-banned removal) is left as it is. On a PieFed-family community
// (communityRestoresWithoutSummary) the cascade never runs: the announced
// Delete vouches only for its own actor, not for the subtree.
func (h *Handler) removeBridgedComment(ctx context.Context, del *ap.Object, mapping *store.APObjectMapping, announcer *store.Community) (handled, byAuthor bool, err error) {
	removal, err := h.deleteIsCommunityRemoval(ctx, del, mapping)
	if err != nil {
		return false, false, err
	}
	if !removal {
		return false, true, nil // the author's own delete: v1 self-delete semantics
	}
	publisher, err := h.commentRemovalPublisher()
	if err != nil {
		return true, false, err
	}
	if err := publisher.RemoveBridgedComment(ctx, mapping,
		materialize.RemovalCodeModeratorDiscretion, del.Summary); err != nil {
		return true, false, fmt.Errorf("ingest: remove bridged comment %s: %w", mapping.APID, err)
	}
	h.logger.Info("community removed a bridged comment; removal record published",
		"ap_id", mapping.APID, "at_uri", mapping.ATURI, "activity", del.ID,
		"summary_present", del.HasSummary())
	if !cascadesToReplies(del) {
		return true, false, nil
	}
	piefedFamily, err := h.communityRestoresWithoutSummary(ctx, announcer)
	if err != nil {
		return true, false, err
	}
	if piefedFamily {
		h.logger.Info("withReplies removal not cascaded: a PieFed-family community's announced delete does not vouch for the replies",
			"ap_id", mapping.APID, "activity", del.ID)
		return true, false, nil
	}
	descendants, err := h.bridgedCommentDescendants(ctx, mapping, announcer)
	if err != nil {
		return true, false, err
	}
	removed := 0
	for _, descendant := range descendants {
		code, err := h.standingCommentRemovalCode(ctx, announcer.DID, descendant)
		if err != nil {
			return true, false, err
		}
		if code != "" && code != materialize.RemovalCodeModeratorDiscretion {
			h.logger.Info("withReplies removal left a reply removed for another reason",
				"ap_id", descendant.APID, "target", mapping.APID, "code", code, "activity", del.ID)
			continue
		}
		if err := publisher.RemoveBridgedComment(ctx, descendant,
			materialize.RemovalCodeModeratorDiscretion, del.Summary); err != nil {
			return true, false, fmt.Errorf("ingest: remove reply %s under %s: %w", descendant.APID, mapping.APID, err)
		}
		removed++
	}
	h.logger.Info("community removed the replies under a bridged comment",
		"ap_id", mapping.APID, "activity", del.ID, "replies", removed)
	return true, false, nil
}

// deleteIsCommunityRemoval is the removal predicate for bridged content: the
// Delete carries a `summary` (presence, never emptiness), or carries none and is
// not provably by the author (see moderateAnnouncedDelete for why anything not
// provably the author's is read as the community-scoped action). It gates the
// announced Delete and, on the restore side, the lift of a bridged comment's
// removal on a community that is not PieFed-family (liftBridgedCommentRemoval).
// On a PieFed-family community an announced Delete reaches it only after
// refusePiefedFamilyDelete passed its actor as a moderator who is not the
// author; the author's own Delete never reaches it there.
func (h *Handler) deleteIsCommunityRemoval(ctx context.Context, del *ap.Object, mapping *store.APObjectMapping) (bool, error) {
	if del.HasSummary() {
		return true, nil
	}
	authored, err := h.deleteIsByAuthor(ctx, del, mapping)
	if err != nil {
		return false, err
	}
	return !authored, nil
}

// deleteIsByAuthor reports whether the inner Delete is attributed to the
// bridged author of the mapped record (actorIsAuthor). On the restore side of
// a bridged comment on a community that is not PieFed-family, a summary-less
// Undo whose inner Delete is not provably the author's is read as the
// community's and lifts its removal. That is no more than the announcing
// community could already do by adding a summary.
func (h *Handler) deleteIsByAuthor(ctx context.Context, del *ap.Object, mapping *store.APObjectMapping) (bool, error) {
	return h.actorIsAuthor(ctx, refID(del.Actor), mapping)
}

// actorIsAuthor reports whether actorID is the bridged author of the mapped
// record. Unresolvable in any way — no actor id, no author on the mapping, no
// bridged_actors row (a native author has none) — answers FALSE: the
// destructive path needs a positive identification, not the absence of a
// contradiction.
func (h *Handler) actorIsAuthor(ctx context.Context, actorID string, mapping *store.APObjectMapping) (bool, error) {
	if actorID == "" || mapping.AuthorDID == "" {
		return false, nil
	}
	author, err := h.actors.GetByDID(ctx, mapping.AuthorDID)
	if errors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("ingest: resolve author %s of %s: %w", mapping.AuthorDID, mapping.APID, err)
	}
	return author.APActorID == actorID, nil
}

// postRemovalLift decides whether an announced Undo{Delete} of a bridged
// postv2 lifts a community removal. On a PieFed-family community
// (communityRestoresWithoutSummary) it lifts only a moderator's Undo, decided
// by piefedFamilyUndoLifts, and only when a removal stands: with none there is
// nothing to lift and the moderators collection is not read. Elsewhere a
// summary present lifts and a summary-less Undo is an author's undelete that
// lifts nothing: Lemmy 0.19 accepts Undo{Delete} from any actor on the post's
// own instance, clears `deleted`, leaves `removed`, and announces it, so
// reading it as a lift would let any account on that instance undo a
// moderator's removal.
func (h *Handler) postRemovalLift(ctx context.Context, undo, del *ap.Object, mapping *store.APObjectMapping, announcer *store.Community) (bool, error) {
	piefedFamily, err := h.communityRestoresWithoutSummary(ctx, announcer)
	if err != nil {
		return false, err
	}
	if !piefedFamily {
		return del.HasSummary(), nil
	}
	stands, err := h.removalRecordStands(ctx, announcer.DID, mapping)
	if err != nil || !stands {
		return false, err
	}
	return h.piefedFamilyUndoLifts(ctx, undo, del, mapping, announcer)
}

// piefedFamilyUndoLifts decides an announced Undo{Delete} of a removal on a
// PieFed-family community. PieFed and PyLova announce an Undo{Delete} to
// followers verbatim even after refusing it (piefed
// app/activitypub/routes.py:1705-1722: the permission check lives in
// restore_post_or_comment, the announce runs regardless), so the community's
// Announce vouches only that the Undo's own actor sent it. The inner Delete is
// inline and written by that same sender, so its actor and summary decide
// nothing here. The Undo lifts the removal when its actor is in the
// community's moderators collection, read fresh from the Group
// (actorModeratesCommunity), and is not the content's author: an author's own
// Undo never lifts a removal of their content, moderator or not. Instance
// admins are not recognised, because PieFed publishes no list of them, so an
// admin who is not a moderator of the community cannot restore content on
// Coves. A refused Undo is logged; del is read only to word that log.
func (h *Handler) piefedFamilyUndoLifts(ctx context.Context, undo, del *ap.Object, mapping *store.APObjectMapping, announcer *store.Community) (bool, error) {
	undoActor := refID(undo.Actor)
	authored, err := h.actorIsAuthor(ctx, undoActor, mapping)
	if err != nil {
		return false, err
	}
	if authored {
		message := "announced undo of a delete is the author's; any moderator removal stays standing"
		if !del.HasSummary() {
			message = "summary-less " + message
		}
		h.logger.Info(message, "ap_id", mapping.APID, "activity", undo.ID, "actor", undoActor)
		return false, nil
	}
	moderator, err := h.actorModeratesCommunity(ctx, announcer, undoActor)
	if err != nil {
		return false, err
	}
	if !moderator {
		h.logger.Info("announced undo of a removal is not by a moderator of the community; the removal stays standing",
			"ap_id", mapping.APID, "activity", undo.ID, "undo_actor", undoActor,
			"community", announcer.APGroupID)
		return false, nil
	}
	return true, nil
}

// refusePiefedFamilyDelete decides an announced Delete on a PieFed-family
// community (communityRestoresWithoutSummary). PieFed and PyLova announce a
// Delete to followers verbatim even after refusing it (piefed
// app/activitypub/routes.py:1284: the permission check lives in
// delete_post_or_comment, the announce runs regardless), so only the Delete's
// own actor is vouched for.
//
//   - The content's author: byAuthor, an author delete whatever the Delete
//     carries. handleDelete skips moderateAnnouncedDelete, so a summary writes
//     no removal record and withReplies cascades nothing.
//   - A member of the community's moderators collection, read fresh from the
//     Group (actorModeratesCommunity): neither result is set and the ordinary
//     path runs. moderateAnnouncedDelete applies it as a community removal of
//     mapped postv2 and comment content; a legacy post or an id the bridge
//     never mapped is tombstoned and deleted.
//   - Anyone else: refused, so handleDelete consumes it with nothing written:
//     no removal record, no tombstone marker, no delete. That includes a
//     legacy post and an id the bridge never mapped.
//
// Instance admins are not recognised, because PieFed publishes no list of
// them, so an admin who is not a moderator of the community cannot remove
// content on Coves.
//
// The moderators collection is read only when the actor is not the author.
// A Delete of the Group itself is not content and is left to the ordinary
// path. Every other software sets neither result without a read.
func (h *Handler) refusePiefedFamilyDelete(ctx context.Context, del *ap.Object, targetID string, announcer *store.Community) (refused, byAuthor bool, err error) {
	if targetID == announcer.APGroupID {
		return false, false, nil
	}
	piefedFamily, err := h.communityRestoresWithoutSummary(ctx, announcer)
	if err != nil || !piefedFamily {
		return false, false, err
	}
	actorID := refID(del.Actor)
	mapping, err := h.objects.GetByAPID(ctx, targetID)
	switch {
	case err == nil:
		authored, err := h.actorIsAuthor(ctx, actorID, mapping)
		if err != nil || authored {
			return false, authored, err
		}
	case !errors.IsNotFound(err):
		return false, false, fmt.Errorf("ingest: look up mapping for delete of %s: %w", targetID, err)
	}
	moderator, err := h.actorModeratesCommunity(ctx, announcer, actorID)
	if err != nil || moderator {
		return false, false, err
	}
	h.logger.Info("announced delete is by neither the content's author nor a moderator of the community; nothing changes",
		"ap_id", targetID, "activity", del.ID, "actor", actorID, "community", announcer.APGroupID)
	return true, false, nil
}

// actorModeratesCommunity reports whether actorID is in the announcing
// community's moderators collection, fetched fresh from the Group at this
// moment (materialize.CommunityModerators); nothing stored is consulted, so a
// moderator dropped from the collection since an earlier decision is refused
// at the next one. An empty actorID moderates nothing and reads nothing.
//
// A failed read decides nothing and is returned as a retryable error. A
// validation cause (a document at the collection's IRI that is not a
// collection) is carried as text, not wrapped, since the queue would poison
// it at once and a moderator's removal or restore must not be lost to a
// peer's transient misconfiguration. Any other cause stays wrapped, so a
// gone host is still errors.IsHostGone. An announced Delete or Undo{Delete}
// is not content the queue's deferrer takes, so a host-gone read is retried
// with backoff like any other failure and poisoned at the attempt cap.
func (h *Handler) actorModeratesCommunity(ctx context.Context, announcer *store.Community, actorID string) (bool, error) {
	if actorID == "" {
		return false, nil
	}
	moderators, err := h.mat.CommunityModerators(ctx, announcer.APGroupID)
	if errors.IsValidation(err) {
		return false, fmt.Errorf("ingest: read the moderators of %s: %v", announcer.APGroupID, err)
	}
	if err != nil {
		return false, fmt.Errorf("ingest: read the moderators of %s: %w", announcer.APGroupID, err)
	}
	return slices.Contains(moderators, actorID), nil
}

// removalRecordStands reports whether communityDID's repo holds a removal
// record for the mapped content.
func (h *Handler) removalRecordStands(ctx context.Context, communityDID string, mapping *store.APObjectMapping) (bool, error) {
	_, _, err := h.records.GetRecord(ctx, communityDID, materialize.CollectionRemoval,
		materialize.SubjectRKey(mapping.ATURI))
	if errors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("ingest: read removal of %s: %w", mapping.APID, err)
	}
	return true, nil
}

// communityRestoresWithoutSummary reports whether the announcing community's
// host runs PieFed-family software, whose moderator restore is a summary-less
// Undo{Delete}. It is the PieFed-family gate for announced Deletes and Undos
// alike: where it answers true the announced activity vouches only for its own
// actor, and authority is decided by authorship and the moderators collection. Both PieFed (piefed app/activitypub/routes.py:197-199,
// :224-226) and PyLova (pylova app/activitypub/routes.py:180-183,
// :207-210) report nodeinfo software.name "piefed". It reads only the stored
// instances row, which the materializer's nodeinfo discovery writes with the
// community's profile, and never runs discovery. No row or no name is unknown
// software and answers false.
func (h *Handler) communityRestoresWithoutSummary(ctx context.Context, announcer *store.Community) (bool, error) {
	if announcer == nil {
		return false, nil
	}
	software, err := hostSoftwareName(ctx, h.instances, announcer.APGroupID)
	if err != nil {
		return false, err
	}
	return strings.EqualFold(software, "piefed"), nil
}

// hostSoftwareName is the stored nodeinfo software name of the host serving
// iri. It reads only the instances row and never runs discovery; an
// unparseable iri, no row, or no name answers "" (unknown software).
func hostSoftwareName(ctx context.Context, instances store.InstanceDiscovery, iri string) (string, error) {
	u, err := url.Parse(iri)
	if err != nil {
		return "", nil
	}
	host := strings.ToLower(strings.TrimSuffix(u.Hostname(), "."))
	if host == "" {
		return "", nil
	}
	instance, err := instances.Get(ctx, host)
	if errors.IsNotFound(err) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("ingest: read instance software for %s: %w", host, err)
	}
	return instance.SoftwareName, nil
}

// announcerGroupID is the announcing community's AP group id, or "" for a
// bare delivery. As a Tombstones scope "" means global/origin-authorized —
// correct for a bare delivery, which reached here only by passing the
// same-authority check against the target id's own host.
func announcerGroupID(announcer *store.Community) string {
	if announcer == nil {
		return ""
	}
	return announcer.APGroupID
}

// handleUndo processes Undo{Like|Dislike|Delete|Follow}. announcer is the
// announcing community (nil when delivered bare).
func (h *Handler) handleUndo(ctx context.Context, undo *ap.Object, signer string, announcer *store.Community) error {
	inner := undo.Object
	if inner == nil || inner.Type == "" {
		// A bare-IRI undo target is unactionable: we cannot know what kind
		// of activity is being undone without its body.
		return skip(undo.ID, "undo carries no inline activity")
	}
	announcerID := announcerGroupID(announcer)
	switch inner.Type {
	case ap.TypeLike, ap.TypeDislike:
		// Only announced votes count (see Process), so only an announced undo
		// may retract one: it rides the announcing community's vouching,
		// exactly like the vote it undoes (FEP-1b12 group fan-out). A bare
		// undo has no such vouching, and its inner vote's actor is not even
		// bound to the signature.
		if announcer == nil {
			return h.dropBareVote(undo, inner, signer,
				"bare undo of a vote is not applied: votes count only inside a community Announce")
		}
		return h.votes.RetractVote(ctx, inner, announcerID)
	case ap.TypeDelete:
		return h.handleUndoDelete(ctx, undo, inner, signer, announcer)
	case ap.TypeLock:
		// Lemmy carries the Lock INLINE inside the Undo rather than referencing
		// its id, so the same handler that applied it lifts it. A lock the
		// moderators lifted that still refuses comments is moderation state
		// nobody can reach: no later activity clears it, because this is the
		// only one Lemmy will ever send about it.
		return h.handleLock(ctx, inner, announcer, false)
	case ap.TypeBlock:
		if announcer == nil {
			// Lemmy sends BOTH halves of a community ban to the banned user's
			// inbox directly. Only the announced copies can be authorized, so
			// both direct copies are ignored — and both are COUNTED, on the same
			// counter: a number that moves for direct bans but not direct unbans
			// makes a broken announce path look like a community that bans and
			// never forgives. A home site unban also lands here and is counted
			// although its ban was acted on (decideSiteBan); ignoring it is
			// correct, because an unban restores nothing.
			return h.ignoreDirectBlock(inner, signer, directBlockIgnoredReason)
		}
		// The unban, with the Block carried INLINE. It lifts the exclusion and
		// nothing else: content removed under removeData stays removed, because
		// Lemmy models restoration as a separate restore_data flag. An unban
		// removes nothing, so it has no ban time or carrying Announce to pass.
		return h.handleBlock(ctx, inner, announcer, false, "", time.Time{})
	case ap.TypeFollow:
		// A follower of a hosted Group unfollowing it, delivered directly. Any
		// other undone Follow is a remote undoing a follow of the bridge,
		// which has no followers: nothing to do.
		if announcer == nil {
			if handled, err := h.handleUndoGroupFollow(ctx, undo, inner, signer); handled {
				return err
			}
		}
		return skip(undo.ID, "undo of a follow is not applicable to the bridge")
	default:
		return skip(undo.ID, "unsupported undone activity type "+inner.Type)
	}
}

// handleUndoDelete undoes a Delete the bridge previously applied. What that
// means depends entirely on what the delete left behind, and the two cases
// are NOT variations of one flow:
//
//   - UNMAPPED (a marker and nothing else — the delete-before-create race).
//     Nothing was ever materialized, so there is nothing to restore and
//     NOTHING is fetched: the undo retracts the marker its own authorization
//     context laid and stops (retractDeleteMarker). Fetching here would make
//     Undo{Delete{<any IRI>}} an arbitrary-IRI fetch oracle and PLC mint for
//     anyone who can lay a marker first — and laying one is cheap by design:
//     authorizeDelete deliberately admits an UNMAPPED announced target (that
//     allowance is what closes the race at all), and a bare Delete of an id on
//     the signer's own host is always authorized. Two activities would
//     otherwise buy a mint, bypassing materializeContent's echo, tombstone,
//     and community-binding checks entirely.
//   - MAPPED. The id IS ours to restore: clear the marker and the mapping's
//     soft delete and re-materialize from the object the origin serves again.
//     That re-fetch is the authorization ("a restore is only as real as the
//     content behind it") AND the record body, so it is pinned to the target's
//     own authority, and what comes back must still be the KIND of thing the
//     mapping says it is.
//
// Idempotent throughout; a restore for content that is still gone upstream is
// a skip.
//
// A BARE restore of mapped content is dropped before the fetch: the
// re-materialization is content arriving, and content arrives only through its
// community's Announce (Lemmy sends a restore as Announce{Undo{Delete}}).
func (h *Handler) handleUndoDelete(ctx context.Context, undo, del *ap.Object, signer string, announcer *store.Community) error {
	targetID := refID(del.Object)
	if targetID == "" {
		return skip(undo.ID, "undone delete carries no object id")
	}
	// Who may restore is who may delete: same rule, so an unrelated instance
	// or a community the target does not belong to cannot un-delete a
	// victim's content.
	if err := h.authorizeDelete(ctx, undo.ID, targetID, signer, announcer); err != nil {
		return err
	}
	scope := announcerGroupID(announcer)

	mapping, err := h.objects.GetByAPID(ctx, targetID)
	if errors.IsNotFound(err) {
		// With no marker this context can see there is nothing to retract,
		// so nothing else is read.
		tombstoned, err := h.tombstones.ExistsFor(ctx, targetID, scope)
		if err != nil {
			return fmt.Errorf("ingest: tombstone check for %s: %w", targetID, err)
		}
		if !tombstoned {
			return skip(undo.ID, "restore for an id the bridge never deleted: "+targetID)
		}
		// A PieFed-family community re-announces an Undo{Delete} it refused,
		// so its marker is retracted only on a listed moderator's Undo.
		piefedFamily, err := h.communityRestoresWithoutSummary(ctx, announcer)
		if err != nil {
			return err
		}
		if piefedFamily {
			actorID := refID(undo.Actor)
			moderator, err := h.actorModeratesCommunity(ctx, announcer, actorID)
			if err != nil {
				return err
			}
			if !moderator {
				h.logger.Info("announced undo of a delete of an unmapped id is not by a moderator of the community; the marker stands",
					"ap_id", targetID, "activity", undo.ID, "actor", actorID, "community", announcer.APGroupID)
				return skip(undo.ID, "undo of a delete marker by an actor who does not moderate "+announcer.APGroupID)
			}
		}
		return h.retractDeleteMarker(ctx, undo.ID, targetID, scope)
	}
	if err != nil {
		return fmt.Errorf("ingest: look up mapping for restore of %s: %w", targetID, err)
	}

	// OUR OWN CONTENT TAKES THE MODERATION PATH, NEVER THE RE-MATERIALIZATION
	// ONE — decided BEFORE the fetch, because the fetch is the first step of
	// the damage.
	//
	// A bridge-origin id is a record in a NATIVE author's repo that this bridge
	// federated outward. There is nothing to re-materialize: the removal never
	// touched the record, only the community's acceptance of it, so a restore is
	// that acceptance coming back and nothing else. Falling through would
	// dereference our own origin, hand the result to HandleUpdate (which never
	// sees materializeContent's bridge-origin echo guard), MINT a bridged actor
	// and PLC DID for a native Coves user, fail the commit against a repo we do
	// not host, and then compensate by soft-deleting our own mapping and
	// tombstoning our own AP id — after which moderateAnnouncedDelete declines
	// forever on IsDeleted() and the post can never be moderated again.
	if mapping.Origin == store.OriginBridge {
		return h.restoreNativeContent(ctx, undo, del, mapping, announcer, scope)
	}

	if announcer == nil {
		switch mapping.Collection {
		case materialize.CollectionPost, materialize.CollectionPostV2, materialize.CollectionComment:
			return h.dropBareContent(undo, del.Object, signer,
				"bare restore of content is not applied: content is restored only from its community's Announce")
		}
	}

	// Whether the mapping was soft-deleted BEFORE this Undo decides what a
	// failed re-materialization rolls back to.
	wasDeleted := mapping.IsDeleted()

	// Content is re-materialized only for the community that announced the
	// restore: that community is the binding HandleUpdate checks it against.
	// The bare-content drop above leaves only non-content mappings here, and
	// those have nothing to re-materialize.
	boundCommunityIRI := announcerGroupID(announcer)
	if boundCommunityIRI == "" {
		return skip(undo.ID, "bare restore of "+targetID+" is not applied: only an announced restore re-materializes")
	}

	// A PieFed-family community re-announces an Undo{Delete} it refused, and
	// PieFed serves deleted content with 200, so the fetch below cannot stop
	// a restore nobody was entitled to make. Deleted content comes back there
	// only on an Undo by its author or a listed moderator, decided before the
	// fetch. Lifting a standing removal stays piefedFamilyUndoLifts' rule.
	if wasDeleted {
		entitled, err := h.piefedFamilyUndoRestores(ctx, undo, mapping, announcer)
		if err != nil {
			return err
		}
		if !entitled {
			return skip(undo.ID, "undo of a delete by an actor who is neither the author of "+targetID+
				" nor a moderator of "+announcer.APGroupID)
		}
	}

	// Whether this Undo lifts a postv2 removal is decided before the fetch and
	// every mutation below, so a failed read of the author or the instance
	// row changes nothing. It depends only on the Undo, the announcer and the
	// mapping read above; it is applied after the re-materialization.
	liftPostRemoval := false
	if mapping.Collection == materialize.CollectionPostV2 {
		liftPostRemoval, err = h.postRemovalLift(ctx, undo, del, mapping, announcer)
		if err != nil {
			return err
		}
	}

	// Pinned to the target's own authority: this fetch's answer is what
	// authorizes the restore AND what gets written into the repo, so an open
	// redirect on the origin must fail it rather than both license the restore
	// and choose its content (the delete sweep's fetch is pinned for the first
	// half of that reason alone). resolveDelivered's ordinary re-fetch stays
	// permissive on purpose: there the origin's answer is content only, and the
	// self-asserted-id binding already contains it.
	restored, err := h.fetchBoundSameAuthority(ctx, targetID)
	if err != nil {
		return err
	}
	// The re-materialization below is HandleUpdate, which dispatches on the
	// FETCHED type, not on the mapping: an id now serving a Person where a post
	// used to live would mint/refresh an ACTOR off a content restore, and a Page
	// where a comment lived would write into a community repo. Only a type
	// consistent with the mapping survives.
	if !restoredTypeMatches(mapping.Collection, restored.Type) {
		return skip(targetID, fmt.Sprintf(
			"restored object is a %q but %s is mapped as %s", restored.Type, targetID, mapping.Collection))
	}
	// The authoritative binding is the materializer's: HandleUpdate refuses a
	// restored body whose thread or stored community is not the announcer's.
	// This guard is an early filter in front of it, refusing a body that names
	// another community (or none) before the tombstone and the mapping's soft
	// delete are cleared below, so a refused restore has nothing to undo. Real
	// Lemmy bodies always carry audience, so requiring it costs nothing.
	if objCommunity := communityIRIFrom(restored); objCommunity != boundCommunityIRI {
		return skip(targetID, fmt.Sprintf(
			"restored object names community %q but was announced by %s",
			objCommunity, boundCommunityIRI))
	}

	// A moderator's removal of a bridged comment keeps its record and mapping
	// live, so for that comment the Undo is the removal record's deletion. It
	// runs after the fetch and the checks above, so an origin that still serves
	// the comment as removed (Lemmy answers 410) leaves the removal standing,
	// and before the re-materialization, so lifting it does not depend on
	// HandleUpdate succeeding.
	if mapping.Collection == materialize.CollectionComment && !wasDeleted {
		if err := h.liftBridgedCommentRemoval(ctx, undo, del, mapping, announcer); err != nil {
			return err
		}
	}

	if err := h.tombstones.Remove(ctx, targetID, scope); err != nil {
		return fmt.Errorf("ingest: clear tombstone for %s: %w", targetID, err)
	}
	if err := h.objects.Restore(ctx, targetID); err != nil && !errors.IsNotFound(err) {
		return fmt.Errorf("ingest: restore mapping for %s: %w", targetID, err)
	}
	h.logger.Info("object restored upstream; re-materializing", "ap_id", targetID)
	if _, err = h.mat.HandleUpdate(ctx, restored, boundCommunityIRI); err != nil {
		// Live comments keep their records. A body over the parser limits, a
		// record over the size limit or an author document over the admission
		// caps also leaves a live post untouched, with its moderator removal
		// still standing. Rolling either back to deleted would strand the
		// author's record.
		if !wasDeleted && (mapping.Collection == materialize.CollectionComment ||
			stderrors.Is(err, materialize.ErrMarkdownLimit) || errors.IsTooLarge(err) || stderrors.Is(err, ap.ErrPayloadShape)) {
			return err
		}
		// Compensation, for EVERY error class. The mapping's soft delete is
		// already cleared and its record was deleted from the repo, so leaving
		// the mapping live strands it WITHOUT a record (downstream
		// parent-lookup/echo/GetByAPID would read it as materialized). A skip or
		// validation error strands it immediately; a RETRYABLE failure strands it
		// just as permanently once the attempt cap poisons the event, which is
		// why the rollback is unconditional. The original error is returned
		// unchanged so retryable still retries — and the retry re-runs this whole
		// undo, which is idempotent (Remove/Restore again).
		if rerr := h.objects.SoftDelete(ctx, targetID); rerr != nil && !errors.IsNotFound(rerr) {
			return fmt.Errorf("ingest: re-soft-delete after failed restore of %s: %w", targetID, rerr)
		}
		// Same scope the delete would have used: the marker this authorization
		// context is entitled to lay.
		if rerr := h.tombstones.Record(ctx, targetID, scope); rerr != nil {
			return fmt.Errorf("ingest: re-record tombstone after failed restore of %s: %w", targetID, rerr)
		}
		h.logger.Info("restore re-materialization failed; rolled back to deleted state",
			"ap_id", targetID, "reason", err)
		return err
	}
	// Undo of a moderator REMOVAL. That removal deleted no record and
	// tombstoned no mapping, so everything above was a no-op for it: the
	// re-materialization put the post back exactly as it already was, and its
	// acceptance write was refused by the terminality guard because the removal
	// still stands. Lifting it is a separate transition — delete the removal,
	// re-accept the CURRENT version, one commit — and it runs AFTER the
	// re-materialization so the version it pins is the one now in the repo.
	// RestorePost is a no-op when no removal stands, which is every ordinary
	// restore.
	//
	// Lifting a REMOVAL is a community decision, so only the community may
	// make it (postRemovalLift, decided before the fetch). On Lemmy and
	// unknown software that is an ANNOUNCED undo whose undone Delete carries a
	// summary; a
	// summary-less one is an author undelete and lifts nothing. On a
	// PieFed-family community it is an Undo whose own actor is a moderator of
	// the community, read fresh from its moderators collection, and not the
	// post's author, whatever the inner Delete says.
	//
	// A BARE undo never gets here: a bare restore of content is dropped before
	// the fetch.
	if mapping.Collection == materialize.CollectionPostV2 && announcer != nil && liftPostRemoval {
		if err := h.mat.RestorePost(ctx, mapping); err != nil {
			return err
		}
	}
	if mapping.Collection == materialize.CollectionComment && announcer != nil && wasDeleted {
		return h.liftBridgedCommentRemoval(ctx, undo, del, mapping, announcer)
	}
	return nil
}

// piefedFamilyUndoRestores reports whether an announced Undo{Delete} of
// deleted bridged content may restore it. On a PieFed-family community
// (communityRestoresWithoutSummary) only the Undo's own actor is vouched for,
// so it may when that actor is the content's author (actorIsAuthor) or in the
// community's moderators collection, read fresh from the Group
// (actorModeratesCommunity); the collection is read only when the actor is not
// the author. A refusal is logged. Every other software answers true without
// a read.
func (h *Handler) piefedFamilyUndoRestores(ctx context.Context, undo *ap.Object, mapping *store.APObjectMapping, announcer *store.Community) (bool, error) {
	piefedFamily, err := h.communityRestoresWithoutSummary(ctx, announcer)
	if err != nil {
		return false, err
	}
	if !piefedFamily {
		return true, nil
	}
	undoActor := refID(undo.Actor)
	authored, err := h.actorIsAuthor(ctx, undoActor, mapping)
	if err != nil || authored {
		return authored, err
	}
	moderator, err := h.actorModeratesCommunity(ctx, announcer, undoActor)
	if err != nil {
		return false, err
	}
	if !moderator {
		h.logger.Info("announced undo of a delete is by neither the content's author nor a moderator of the community; it stays deleted",
			"ap_id", mapping.APID, "activity", undo.ID, "undo_actor", undoActor, "community", announcer.APGroupID)
	}
	return moderator, nil
}

// liftBridgedCommentRemoval handles the Undo of a community removal of a
// bridged COMMENT: the same predicate that took the Delete
// (moderateAnnouncedDelete), so a summary-less moderator removal is lifted too,
// and an author's summary-less Undo of their own delete lifts nothing. The
// removal left the record and mapping live, so what remains is deleting the
// community's removal record. No acceptance is written (a comment has none),
// and the delete is inert with no commit when no record stands, so a comment
// deleted under the v1 path keeps today's restore and a re-delivered Undo
// writes nothing. A failed delete is returned as is: retryable, never a skip.
//
// On a PieFed-family community (communityRestoresWithoutSummary) that
// predicate is not used: when a removal stands, the Undo lifts it only when
// its own actor is a moderator of the community and not the comment's author
// (piefedFamilyUndoLifts), whatever the inner Delete says. With no removal
// standing the moderators collection is not read.
//
// An undone Delete carrying withReplies:true also lifts the removal of every
// live bridged comment under it the announcer owns (Lemmy 1.0,
// deletion/undo_delete.rs:170-190); without it only the target is lifted. On
// a PieFed-family community the cascade never runs, summary or not, for the
// same reason: the Undo is not the community's word for the subtree.
//
// The cascade lifts only a descendant whose standing removal is the
// moderator-discretion one this path writes. That deliberately differs from
// Lemmy 1.0, which restores the whole subtree: a descendant removed for
// another reason since — an author-banned removal while the ban stands — was
// not removed by the Delete being undone, and lifting it would put a banned
// author's comment back. The target's own lift is unchanged.
func (h *Handler) liftBridgedCommentRemoval(ctx context.Context, undo, del *ap.Object, mapping *store.APObjectMapping, announcer *store.Community) error {
	piefedFamily, err := h.communityRestoresWithoutSummary(ctx, announcer)
	if err != nil {
		return err
	}
	if piefedFamily {
		stands, err := h.removalRecordStands(ctx, announcer.DID, mapping)
		if err != nil || !stands {
			return err
		}
		lift, err := h.piefedFamilyUndoLifts(ctx, undo, del, mapping, announcer)
		if err != nil || !lift {
			return err
		}
	} else {
		removal, err := h.deleteIsCommunityRemoval(ctx, del, mapping)
		if err != nil || !removal {
			return err
		}
	}
	publisher, err := h.commentRemovalPublisher()
	if err != nil {
		return err
	}
	deleted, err := publisher.RestoreBridgedComment(ctx, mapping)
	if err != nil {
		return fmt.Errorf("ingest: restore bridged comment %s: %w", mapping.APID, err)
	}
	if deleted {
		h.logger.Info("community lifted its removal of a bridged comment",
			"ap_id", mapping.APID, "at_uri", mapping.ATURI, "activity", undo.ID)
	}
	if !cascadesToReplies(del) {
		return nil
	}
	if piefedFamily {
		h.logger.Info("withReplies undo not cascaded: a PieFed-family community's announced undo does not vouch for the replies",
			"ap_id", mapping.APID, "activity", undo.ID)
		return nil
	}
	descendants, err := h.bridgedCommentDescendants(ctx, mapping, announcer)
	if err != nil {
		return err
	}
	lifted := 0
	for _, descendant := range descendants {
		code, err := h.standingCommentRemovalCode(ctx, announcer.DID, descendant)
		if err != nil {
			return err
		}
		if code == "" {
			continue // no removal stands: nothing to lift
		}
		if code != materialize.RemovalCodeModeratorDiscretion {
			h.logger.Info("withReplies restore kept a reply removed for another reason",
				"ap_id", descendant.APID, "target", mapping.APID, "code", code, "activity", undo.ID)
			continue
		}
		deleted, err := publisher.RestoreBridgedComment(ctx, descendant)
		if err != nil {
			return fmt.Errorf("ingest: restore reply %s under %s: %w", descendant.APID, mapping.APID, err)
		}
		if deleted {
			lifted++
		}
	}
	h.logger.Info("community lifted its removal of the replies under a bridged comment",
		"ap_id", mapping.APID, "activity", undo.ID, "replies", lifted)
	return nil
}

// standingCommentRemovalCode is the code of the removal record communityDID
// holds for a bridged comment, or "" when none stands.
func (h *Handler) standingCommentRemovalCode(ctx context.Context, communityDID string, comment *store.APObjectMapping) (string, error) {
	removal, _, err := h.records.GetRecord(ctx, communityDID, materialize.CollectionRemoval,
		materialize.SubjectRKey(comment.ATURI))
	if errors.IsNotFound(err) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("ingest: read removal of reply %s: %w", comment.APID, err)
	}
	code, _ := removal["code"].(string)
	if code == "" {
		return "", errors.NewValidationError("code", "removal of "+comment.ATURI+" carries no code")
	}
	return code, nil
}

// restoredTypeMatches reports whether a re-fetched AP object is the kind of
// thing a mapping in the given collection was made from. Actor/community
// profiles map to no AP content type at all, so they never match: a restore
// is a CONTENT path, and un-deleting an actor is the consent machinery's job
// (Delete(Actor) is terminal by design).
func restoredTypeMatches(collection, apType string) bool {
	switch collection {
	case materialize.CollectionPost, materialize.CollectionPostV2:
		// Both eras answer to a Page/Article: a restored post re-materializes
		// through MaterializePost, which writes a postv2 unless the mapping
		// already says otherwise.
		return apType == ap.TypePage || apType == ap.TypeArticle
	case materialize.CollectionComment:
		return apType == ap.TypeNote
	default:
		return false
	}
}

// restoreNativeContent lifts a community's removal of a post THIS BRIDGE
// federated on a native author's behalf. It is the mirror of
// moderateAnnouncedDelete: the same actor (the owning community), the same
// records (its acceptance and removal, one rkey, one commit), and the same
// hands-off rule about the author's record, which neither the removal nor the
// restore ever touches.
//
// Only an ANNOUNCED undo may do it. A bare Undo{Delete} would have to come from
// the target id's own authority, and that authority is US — a bare restore of
// our own object is either an echo of something we never send or somebody
// claiming to speak for our origin, and neither is a moderation decision.
//
// The two state clears are legacy repair, not part of the restore: an announced
// delete of native content in the pre-17c era laid a marker and soft-deleted the
// mapping (there was no community binding, so it fell into the v1 delete path).
// Both are idempotent and cost one statement each, and leaving either behind
// would keep the post suppressed or unmoderatable after a legitimate restore.
//
// It is deliberately NOT gated on the undone Delete's `summary`. On the delete
// side that key separates two opposite actions — destroy the author's record,
// or record a community removal — so presence has to decide. Here both readings
// converge on the same non-destructive outcome (the acceptance returns), and
// requiring the key would only create a way for a real restore to be dropped,
// leaving a removal the moderators lifted standing forever.
//
// The one exception is a PieFed-family community (communityRestoresWithoutSummary),
// as on bridged content (postRemovalLift, liftBridgedCommentRemoval): there an
// Undo lifts the removal only when its own actor is a moderator of the
// community, read fresh from its moderators collection (piefedFamilyUndoLifts),
// with or without a summary and whatever the inner Delete says. Its
// not-the-author check never refuses here: a native author has no
// bridged_actors row, so actorIsAuthor answers false for every actor. Every
// Undo on other software lifts as described above.
func (h *Handler) restoreNativeContent(ctx context.Context, undo, del *ap.Object,
	mapping *store.APObjectMapping, announcer *store.Community, scope string) error {

	if announcer == nil {
		return skip(mapping.APID, "bare undo of a delete cannot restore the bridge's own content")
	}
	piefedFamily, err := h.communityRestoresWithoutSummary(ctx, announcer)
	if err != nil {
		return err
	}
	if piefedFamily {
		lift, err := h.piefedFamilyUndoLifts(ctx, undo, del, mapping, announcer)
		if err != nil || !lift {
			return err
		}
	}
	if mapping.Collection != materialize.CollectionPostV2 {
		// A COMMENT: its removal lives in the bridge's own moderation state, not
		// in the community repo, so lifting it is a state clear rather than the
		// acceptance transition below. It takes the SAME legacy repair with it —
		// see liftNativeCommentRemoval, which does both.
		return h.liftNativeCommentRemoval(ctx, undo, mapping, announcer, scope)
	}
	if err := h.tombstones.Remove(ctx, mapping.APID, scope); err != nil {
		return fmt.Errorf("ingest: clear tombstone for %s: %w", mapping.APID, err)
	}
	if err := h.objects.Restore(ctx, mapping.APID); err != nil && !errors.IsNotFound(err) {
		return fmt.Errorf("ingest: restore mapping for %s: %w", mapping.APID, err)
	}
	h.logger.Info("community lifted its removal of a native post; re-accepting",
		"ap_id", mapping.APID, "at_uri", mapping.ATURI, "community", announcer.APGroupID,
		"activity", undo.ID)
	return h.mat.RestorePost(ctx, mapping)
}

// retractDeleteMarker is Undo{Delete} for an id with no mapping: the delete
// left a tombstone marker and nothing else, so the undo retracts that marker
// and reports a skip — no fetch, no materialization (handleUndoDelete says
// why). Prior state is still required: the marker must be one this
// authorization context can SEE (global, or its own), so a community cannot
// bootstrap off a marker another community laid. What it CLEARS is narrower
// still — an announced undo removes only that community's own row, leaving a
// global origin-authorized marker standing; a bare undo carries the target
// id's own authority and clears the id's markers outright.
func (h *Handler) retractDeleteMarker(ctx context.Context, activityID, targetID, scope string) error {
	tombstoned, err := h.tombstones.ExistsFor(ctx, targetID, scope)
	if err != nil {
		return fmt.Errorf("ingest: tombstone check for %s: %w", targetID, err)
	}
	if !tombstoned {
		return skip(activityID, "restore for an id the bridge never deleted: "+targetID)
	}
	if err := h.tombstones.Remove(ctx, targetID, scope); err != nil {
		return fmt.Errorf("ingest: clear tombstone for %s: %w", targetID, err)
	}
	h.logger.Info("delete marker retracted upstream; nothing was ever materialized",
		"ap_id", targetID, "scope", scope)
	return skip(activityID, "restore of an id that was never materialized: "+targetID+
		" (marker retracted; a fresh Create is what re-materializes it)")
}

// authorizeDelete enforces who may Delete (or Undo{Delete}) a target id.
// announcer is the announcing community (nil for a bare delivery).
//
//   - Bare (unannounced): only the target id's OWN authority may delete it —
//     the actor removing their content/account, or their instance acting for
//     them.
//   - Announced by a followed community: the community moderates the content
//     posted INTO it, wherever that content is hosted — a jlai.lu author's
//     post in a lemmy.world community carries a jlai.lu ap_id, and its
//     Delete fans out through the community's Announce (the normal remote-
//     author federation shape). MEMBERSHIP in the announcing community, not
//     the target's host, is therefore the test — and it is one question asked
//     of one function: materialize.CommunityDIDOf, which reads the mapping's
//     community_did and falls back to deriving it from the record for rows
//     written before that column existed (see authorizeAnnouncedContentDelete).
//     Repo placement no longer answers it: since the author-owned flip only a
//     legacy post sits in the community's own repo, while a postv2 and every
//     comment sit in their AUTHOR's. A target belonging elsewhere
//     (another community's content, even co-hosted on the announcer's
//     instance) drops. A target that is itself a bridged ACTOR — the
//     terminal DeleteActor scrub — may only be the community ITSELF, never a
//     person or another community; both a bridged_actors row and the profile
//     mapping refuse it, because a bridged actor always has a profile
//     mapping (EnsureActor commits rkey "self") but the actor ROW lands
//     first, and only checking the mapping would leave a mid-mint actor
//     deletable (HandleDelete keys its terminal scrub off that same row). An
//     UNMAPPED target is accepted so handleDelete's tombstone marker still
//     closes the delete-before-create window (a Delete can be processed
//     while its Create is mid-materialization). That allowance is contained
//     structurally, not by trust: the marker it lays is SCOPED to the
//     announcing community (migration 015), so it suppresses that id only
//     where that community's word counts and can no longer pre-suppress
//     another community's content for the retention window. And it reaches no
//     further: an Undo of such a delete never fetches or materializes the
//     unmapped target — it only retracts that same marker (handleUndoDelete).
func (h *Handler) authorizeDelete(ctx context.Context, activityID, targetID, signer string, announcer *store.Community) error {
	if announcer == nil {
		if !ap.SameAuthority(targetID, signer) {
			return skip(activityID, fmt.Sprintf(
				"delete of %s signed by cross-authority actor %s", targetID, signer))
		}
		return nil
	}
	if targetID == announcer.APGroupID {
		return nil
	}
	if _, err := h.actors.GetByAPActorID(ctx, targetID); err == nil {
		return skip(activityID, fmt.Sprintf(
			"community %s may not delete actor %s", announcer.APGroupID, targetID))
	} else if !errors.IsNotFound(err) {
		return fmt.Errorf("ingest: classify delete target %s: %w", targetID, err)
	}
	mapping, err := h.objects.GetByAPID(ctx, targetID)
	if errors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("ingest: classify delete target %s: %w", targetID, err)
	}
	switch mapping.Collection {
	case materialize.CollectionActorProfile, materialize.CollectionCommunityProfile:
		// Belt-and-braces behind the actor-row check above: a profile mapping
		// whose actor row was scrubbed is still an actor, not content.
		return skip(activityID, fmt.Sprintf(
			"community %s may not delete actor %s", announcer.APGroupID, targetID))
	}
	return h.authorizeAnnouncedContentDelete(ctx, activityID, mapping, announcer)
}

// authorizeAnnouncedContentDelete answers community membership for one piece
// of bridged CONTENT. Repo placement used to answer it directly — posts sat in
// the community's repo — but a postv2 sits in the author's, and a comment
// never sat there at all, so the membership answer is recorded on the mapping
// and read back through materialize.CommunityDIDOf (which also covers the rows
// predating that column). An answer that cannot be determined REFUSES: an
// announced delete is a moderation action by a community over its own
// content, and content whose community we cannot name is not that.
//
// Announced Lock/Undo{Lock} (17c-2) ask THIS function, not a copy of it: the
// conjunction is one rule for every announced moderation verb, and a second
// implementation of it is a second place for the two conjuncts to drift apart.
// The messages therefore speak of moderation generally.
func (h *Handler) authorizeAnnouncedContentDelete(ctx context.Context, activityID string, mapping *store.APObjectMapping, announcer *store.Community) error {
	communityDID, err := materialize.CommunityDIDOf(ctx, h.records, mapping)
	if err != nil {
		return fmt.Errorf("ingest: bind %s to a community: %w", mapping.APID, err)
	}
	if communityDID == "" {
		if mapping.IsDeleted() {
			// Already soft-deleted: the record the derivation reads is gone, so
			// there is nothing left to authorize against and re-deleting is a
			// downstream no-op. The allowance is exactly that and no more —
			// idempotence for re-delivered deletes, never for a live mapping.
			// The RESTORE path rides this same call and is therefore admitted
			// here too, but it is not authorized here: its guarantees are
			// post-fetch (handleUndoDelete) — the origin must serve the object
			// again over a pinned fetch, its type must match the mapping, and an
			// announced restore must NAME the announcing community. Those are
			// what stop a sibling community reviving another's soft-deleted
			// content.
			return nil
		}
		// A live mapping we cannot bind is a permanent inconsistency (a missing
		// record, a comment with no reply.root). Retrying would re-read the same
		// hole forever and wedge the ordering key behind it: log and drop.
		h.logger.Warn("announced moderation: cannot bind target to a community",
			"ap_id", mapping.APID, "at_uri", mapping.ATURI, "collection", mapping.Collection)
		return skip(activityID, mapping.ATURI+" cannot be bound to a community to authorize against")
	}
	if communityDID != announcer.DID {
		return skip(activityID, fmt.Sprintf(
			"announced moderation of %s targets content outside %s", mapping.APID, announcer.APGroupID))
	}
	return nil
}
