package ingest

import (
	"context"
	"database/sql"
	stderrors "errors"
	"expvar"
	"fmt"
	"net/http"
	"strings"
	"time"

	"tidepool/internal/ap"
	"tidepool/internal/errors"
	"tidepool/internal/fanout"
	"tidepool/internal/federationmetrics"
	"tidepool/internal/store"
)

// Direct-delivery verdicts. A verdict's outcome says whether an activity the
// Coves inbox received names no hosted Group (the zero value: today's
// dispatch applies), is admitted as a directKind for the one Group it names,
// or is refused under a directRefusal, the DirectDeliveryRefusals key.
type (
	directOutcome int
	directKind    string
	directRefusal string
)

const (
	directNotForGroup directOutcome = iota
	directAdmitted
	directRefused
)

const (
	directKindVote     directKind = "vote"
	directKindVoteUndo directKind = "vote_undo"
	// directKindComment is a Create{Note}, a remote author's new comment.
	directKindComment directKind = "comment"
	// directKindCommentEdit is an Update{Note}, the stored author's edit.
	directKindCommentEdit directKind = "comment_edit"
	// directKindDelete is a Delete of a stored comment or post by its author.
	directKindDelete directKind = "delete"
	// directKindPost is a Create{Page}, a remote author's new post.
	directKindPost directKind = "post"
	// directKindPostEdit is an Update{Page}, the stored author's edit.
	directKindPostEdit directKind = "post_edit"
	// directKindFlag is a Flag of a subject of the Group: a remote report.
	directKindFlag directKind = "flag"
)

const (
	refusalSignerMismatch     directRefusal = "signer_mismatch"
	refusalSeveralGroups      directRefusal = "several_groups"
	refusalTooManyAddresses   directRefusal = "too_many_addresses"
	refusalForeignActivityID  directRefusal = "foreign_activity_id"
	refusalGroupNotFederating directRefusal = "group_not_federating"
	refusalHostBlocked        directRefusal = "host_blocked"
	refusalSubjectNotInGroup  directRefusal = "subject_not_in_group"
	refusalUnsupportedType    directRefusal = "unsupported_type"
	refusalVoterBanned        directRefusal = "voter_banned"
	refusalUndoNotByActor     directRefusal = "undo_not_by_actor"
	// refusalUndoUnknownVote: an Undo naming only a vote id never counted
	// (no vote_events row), so it names no subject to retract on.
	refusalUndoUnknownVote directRefusal = "undo_unknown_vote"
	// refusalUndoVoteMismatch: an Undo naming a counted vote by its id embeds
	// that vote with another subject or direction than it was counted with.
	refusalUndoVoteMismatch directRefusal = "undo_vote_mismatch"
	// refusalAttributedToMismatch: a Create or Update whose Note is not
	// attributed to the activity's actor alone.
	refusalAttributedToMismatch directRefusal = "attributed_to_mismatch"
	// refusalForeignObjectID: a Note whose id is not on the actor's
	// authority.
	refusalForeignObjectID directRefusal = "foreign_object_id"
	// refusalModeratorDelete: a Delete carrying a summary, Lemmy's form of a
	// moderator's removal, which the direct path never applies.
	refusalModeratorDelete directRefusal = "moderator_delete"
	// refusalUndoDeleteUnsupported: an author's Undo{Delete}; a deleted
	// comment stays deleted (docs/PROTOCOL.md "Direct deliveries to hosted Groups").
	refusalUndoDeleteUnsupported directRefusal = "undo_delete_unsupported"
	// refusalNotStoredAuthor: an Update, Delete or repeated Create of a stored
	// comment by an actor who is not its stored author.
	refusalNotStoredAuthor directRefusal = "not_stored_author"
	// refusalCommentDeleted: a Create or Update naming a deleted comment.
	refusalCommentDeleted directRefusal = "comment_deleted"
	// refusalCommentRemoved: an Update of a comment the community removed;
	// peers hold its removal, and its restore sends no edit.
	refusalCommentRemoved directRefusal = "comment_removed"
	// refusalRootNotAccepted, refusalRootHeld, refusalRootDeleted,
	// refusalRootRemoved: the thread's root post was never announced, is
	// held (its acceptance withdrawn), is deleted or is removed by the
	// community.
	refusalRootNotAccepted directRefusal = "root_not_accepted"
	refusalRootHeld        directRefusal = "root_held"
	refusalRootDeleted     directRefusal = "root_deleted"
	refusalRootRemoved     directRefusal = "root_removed"
	// refusalAuthorCommunityBanned and refusalAuthorAccountTakedown: a ban in
	// force on the comment's author (store.BanInForceTx).
	refusalAuthorCommunityBanned directRefusal = "author_community_banned"
	refusalAuthorAccountTakedown directRefusal = "author_account_takedown"
	// refusalContentTooLong: the comment's text is over the comment
	// lexicon's bounds once converted; it is never truncated.
	refusalContentTooLong directRefusal = "content_too_long"
	// refusalEditMovesComment: an Update naming another parent than the
	// stored comment's.
	refusalEditMovesComment directRefusal = "edit_moves_comment"
	// refusalNotPublic: a Create or Update of a Note the activity or the
	// Note does not address to the public collection (in to or cc); the
	// Group would publish a private reply to every follower.
	refusalNotPublic directRefusal = "not_public"
	// refusalTooManySpoilers: a comment with more spoiler ranges than a
	// record holds facets; its text is never cut to fit.
	refusalTooManySpoilers directRefusal = "too_many_spoilers"
	// refusalCommentEmpty: a comment that converts to no text (an attachment-only reply, say).
	refusalCommentEmpty directRefusal = "comment_empty"
	// refusalAuthorNotBridgeable: the comment's, post's or Flag's author or
	// reporter cannot be bridged (an opt-out, an unusable actor document).
	refusalAuthorNotBridgeable directRefusal = "author_not_bridgeable"
	// refusalCommentTooDeep: a reply beyond Lemmy's nesting cap
	// (fanout.MaxCommentDepth).
	refusalCommentTooDeep directRefusal = "comment_too_deep"
	// refusalCommentNotWritten: the materializer skipped the comment for a
	// reason no other key names (a concurrent binding of its Note, say).
	refusalCommentNotWritten directRefusal = "comment_not_written"
	// refusalForeignAudience: a Create or Update of a Page with no Page
	// audience, whose activity or Page audience names anything but the
	// Group, or whose addresses name a community Tidepool bridges; Lemmy
	// files a Page under its audience (or a community in to or cc), so the
	// Group would vouch for a post in another community.
	refusalForeignAudience directRefusal = "foreign_audience"
	// refusalReporterConsentWithheld: a Flag whose reporter withholds
	// bridging consent: a stored identity that is not bridged (nobridge,
	// deleted), or a document carrying #nobridge or #nobot, read when
	// minting or on the stored profile's refresh; nothing is minted or filed.
	refusalReporterConsentWithheld directRefusal = "reporter_consent_withheld"
	// refusalReporterNotPerson: a Flag whose reporter's identity is not a
	// Person (a Group, say); it is not filed as that actor.
	refusalReporterNotPerson directRefusal = "reporter_not_person"
	// refusalReportRejected: Coves refused the report (a 400).
	refusalReportRejected directRefusal = "report_rejected"
	// refusalReportUnfileable: the report cannot be filed and retrying
	// would not change that: Coves refused it with a 4xx other than 400 and
	// 429, the reporter's signing key is tombstoned or not escrowed, no
	// token can be issued, or the subject has no CID to name.
	refusalReportUnfileable directRefusal = "report_unfileable"
	// refusalFlagRateLimited: a Flag over its sending host's per-minute
	// limit, refused at the inbox door.
	refusalFlagRateLimited directRefusal = "flag_rate_limited"
)

// DirectDeliveryRefusals counts direct deliveries to a hosted Group refused,
// by directRefusal. Published as "tidepool_direct_delivery_refusals".
var DirectDeliveryRefusals = expvar.NewMap("tidepool_direct_delivery_refusals")

// maxGroupShapedAddresses caps the distinct Group-shaped IRIs
// (<userOrigin>/ap/actor/did:...) the gate looks up for one activity. Two
// hosted Groups already refuse a delivery (several_groups); the cap leaves
// room for persona ids, which share the shape, and bounds the lookup a
// signed body can ask for.
const maxGroupShapedAddresses = 64

// directVerdict is the direct-delivery gate's routing decision for one
// activity delivered to the Coves user-origin inbox.
type directVerdict struct {
	Outcome      directOutcome
	GroupActorID string        // the one hosted Group named, when admitted
	Kind         directKind    // when admitted
	Refusal      directRefusal // when refused
}

func directAdmit(groupActorID string, kind directKind) directVerdict {
	return directVerdict{Outcome: directAdmitted, GroupActorID: groupActorID, Kind: kind}
}

func directRefuse(reason directRefusal) directVerdict {
	return directVerdict{Outcome: directRefused, Refusal: reason}
}

// admitted reports whether the gate admitted the activity.
func (v directVerdict) admitted() bool { return v.Outcome == directAdmitted }

// namesHostedGroup reports whether the verdict is about an activity that
// names a hosted Group (admitted or refused).
func (v directVerdict) namesHostedGroup() bool { return v.Outcome != directNotForGroup }

// gateDirect routes an activity delivered directly to a hosted Group (docs/PROTOCOL.md "Direct deliveries to hosted Groups"). An activity names a Group by its exact actor id in to, cc or audience
// (an Undo also through the activity it embeds); isHostedGroup answers
// whether an IRI is a hosted Group's actor id. A Follow, an Undo{Follow}, and
// a Delete or Update of the actor's own actor keep their own dispatch and are
// never gated. Of the rest, one that names a hosted Group must be signed by
// its own actor, name exactly one hosted Group, and carry an id on its
// signer's authority; it is admitted when it is a Like or Dislike (a vote) or
// an Undo of one by the vote's own actor (a vote_undo) whose undone vote id
// is on the signer's authority too; a Create or Update of a Note attributed
// to the actor alone whose id is on the signer's authority (a comment or
// comment_edit), or of a Page under the same rules whose Page audience is
// present and whose activity and Page audience name only the Group (a post
// or post_edit; else foreign_audience; the worker also refuses a Page that
// names a bridged community anywhere in to or cc); or
// a summary-less Delete of an object on the signer's
// authority (a delete; one of an object elsewhere is unsupported_type); or a
// Flag of one object (a flag, a report). An Undo{Delete} is refused undo_delete_unsupported,
// anything else unsupported_type. The checks that need the store (the
// signer's host is not blocked, the Group federates, the subject belongs to
// it, the voter is not banned, the stored vote or comment is the actor's) are
// the worker's.
func gateDirect(activity *ap.Object, signer string, isHostedGroup func(actorID string) bool) directVerdict {
	if activity == nil || keepsOwnDispatch(activity) {
		return directVerdict{}
	}
	groups := namedGroupCandidates(activity, isHostedGroup)
	if len(groups) == 0 {
		return directVerdict{}
	}
	if directIRIOverlong(activity, signer) {
		return directRefuse(refusalMalformedBody)
	}
	actor := refID(activity.Actor)
	switch {
	case actor == "" || actor != signer:
		return directRefuse(refusalSignerMismatch)
	case len(groups) > 1:
		return directRefuse(refusalSeveralGroups)
	case !ap.SameAuthority(activity.ID, signer):
		return directRefuse(refusalForeignActivityID)
	}
	switch activity.Type {
	case ap.TypeLike, ap.TypeDislike:
		return directAdmit(groups[0], directKindVote)
	case ap.TypeFlag:
		if refID(activity.Object) == "" {
			return directRefuse(refusalUnsupportedType)
		}
		return directAdmit(groups[0], directKindFlag)
	case ap.TypeCreate, ap.TypeUpdate:
		note := activity.Object
		switch {
		case note == nil || (note.Type != ap.TypeNote && note.Type != ap.TypePage):
			return directRefuse(refusalUnsupportedType)
		case len(note.AttributedTo) != 1 || note.AttributedTo[0].ID != actor:
			return directRefuse(refusalAttributedToMismatch)
		case !ap.SameAuthority(note.ID, signer):
			return directRefuse(refusalForeignObjectID)
		case !addressedToPublic(activity) || !addressedToPublic(note):
			return directRefuse(refusalNotPublic)
		case note.Type == ap.TypePage && (!audienceOnly(activity, groups[0]) || !audienceOnly(note, groups[0]) ||
			len(note.Audience) == 0):
			return directRefuse(refusalForeignAudience)
		case note.Type == ap.TypePage && activity.Type == ap.TypeUpdate:
			return directAdmit(groups[0], directKindPostEdit)
		case note.Type == ap.TypePage:
			return directAdmit(groups[0], directKindPost)
		case activity.Type == ap.TypeUpdate:
			return directAdmit(groups[0], directKindCommentEdit)
		}
		return directAdmit(groups[0], directKindComment)
	case ap.TypeDelete:
		return directDeleteVerdict(activity, signer, groups[0])
	case ap.TypeUndo:
		inner := activity.Object
		switch {
		case inner == nil || inner.ID == "":
			return directRefuse(refusalUnsupportedType)
		case inner.Type == ap.TypeDelete:
			return directRefuse(refusalUndoDeleteUnsupported)
		case !ap.SameAuthority(inner.ID, signer):
			// Only the signer's own votes are undone here: a vote id on
			// another authority (a native persona's, another instance's) is
			// never the signer's to retract or have the Group announce.
			return directRefuse(refusalForeignActivityID)
		case inner.Type == "":
			// A bare vote id: the stored vote decides (the worker).
			return directAdmit(groups[0], directKindVoteUndo)
		case inner.Type != ap.TypeLike && inner.Type != ap.TypeDislike:
			return directRefuse(refusalUnsupportedType)
		case refID(inner.Actor) != "" && refID(inner.Actor) != actor:
			return directRefuse(refusalUndoNotByActor)
		}
		return directAdmit(groups[0], directKindVoteUndo)
	}
	return directRefuse(refusalUnsupportedType)
}

// directDeleteVerdict is the gate's verdict on a Delete, signed by its own
// actor with an id on the signer's authority, of a subject of the Group
// groupActorID: a summary-less Delete of an object on the signer's
// authority is a delete.
func directDeleteVerdict(activity *ap.Object, signer, groupActorID string) directVerdict {
	switch {
	case activity.HasSummary():
		return directRefuse(refusalModeratorDelete)
	case refID(activity.Object) == "", !ap.SameAuthority(refID(activity.Object), signer):
		// Only the signer's own comments and posts are deleted here; another
		// authority's object (a native post, say) is not theirs.
		return directRefuse(refusalUnsupportedType)
	}
	return directAdmit(groupActorID, directKindDelete)
}

// gateRemoteSubjectDelete is the gate's verdict on a Delete naming no hosted
// Group whose object is a remote author's subject of the Group groupActorID
// (processRemoteSubjectDelete): the checks gateDirect applies to a Delete
// that names the Group.
func gateRemoteSubjectDelete(activity *ap.Object, signer, groupActorID string) directVerdict {
	actor := refID(activity.Actor)
	switch {
	case directIRIOverlong(activity, signer):
		return directRefuse(refusalMalformedBody)
	case actor == "" || actor != signer:
		return directRefuse(refusalSignerMismatch)
	case !ap.SameAuthority(activity.ID, signer):
		return directRefuse(refusalForeignActivityID)
	}
	return directDeleteVerdict(activity, signer, groupActorID)
}

// directIRIOverlong reports whether an IRI the gate reads is longer than
// maxDirectIRIBytes: the signer, the activity's id, actor and object, each
// address, an Undo's inner id, actor and object, and an embedded Note's or
// Page's attributedTo, inReplyTo, url, image, and tag and attachment hrefs
// and urls.
func directIRIOverlong(activity *ap.Object, signer string) bool {
	iris := []string{signer, activity.ID, refID(activity.Actor), refID(activity.Object)}
	if activity.Type == ap.TypeUndo && activity.Object != nil {
		iris = append(iris, refID(activity.Object.Actor), refID(activity.Object.Object))
	}
	if (activity.Type == ap.TypeCreate || activity.Type == ap.TypeUpdate) && activity.Object != nil {
		note := activity.Object
		iris = append(iris, refID(note.InReplyTo))
		for _, author := range note.AttributedTo {
			iris = append(iris, author.ID)
		}
		// Tags, attachments, the url and a Page's image are re-announced
		// verbatim.
		linkSets := [][]ap.Link{note.Tag, note.Attach, note.URL}
		if note.Image != nil {
			iris = append(iris, note.Image.ID)
			linkSets = append(linkSets, note.Image.URL)
		}
		for _, links := range linkSets {
			for _, link := range links {
				iris = append(iris, link.Href, link.URL)
			}
		}
	}
	for _, iri := range append(iris, addressedIRIs(activity)...) {
		if len(iri) > maxDirectIRIBytes {
			return true
		}
	}
	return false
}

// keepsOwnDispatch reports whether activity keeps its own dispatch whatever
// it names: a Follow or an Undo of an embedded Follow (the hosted-Group
// follow path), and a Delete or Update of the activity's own actor (the
// actor lifecycle path).
func keepsOwnDispatch(activity *ap.Object) bool {
	switch activity.Type {
	case ap.TypeFollow:
		return true
	case ap.TypeUndo:
		return activity.Object != nil && activity.Object.Type == ap.TypeFollow
	case ap.TypeDelete, ap.TypeUpdate:
		actor := refID(activity.Actor)
		return actor != "" && refID(activity.Object) == actor
	}
	return false
}

// addressedToPublic reports whether object is addressed to the public
// collection in to or cc (audience alone does not publish it), under any of
// its spellings.
func addressedToPublic(object *ap.Object) bool {
	for _, audience := range []ap.Audience{object.To, object.Cc} {
		for _, iri := range audience {
			if iri == ap.PublicAudience || iri == "as:Public" || iri == "Public" {
				return true
			}
		}
	}
	return false
}

// audienceOnly reports whether object's audience is absent or names
// groupActorID alone: Lemmy files a Page under its audience (and, with none,
// under a community in its to or cc), so a Page the Group announces must
// carry an audience (checked by the caller) naming no other community.
func audienceOnly(object *ap.Object, groupActorID string) bool {
	for _, iri := range object.Audience {
		if iri != groupActorID {
			return false
		}
	}
	return true
}

// addressedIRIs lists the IRIs activity is addressed to (to, cc, audience),
// for an Undo, a Create or an Update also those of the object it embeds,
// each once.
func addressedIRIs(activity *ap.Object) []string {
	var out []string
	seen := map[string]bool{}
	add := func(object *ap.Object) {
		for _, audience := range []ap.Audience{object.To, object.Cc, object.Audience} {
			for _, iri := range audience {
				if iri != "" && !seen[iri] {
					seen[iri] = true
					out = append(out, iri)
				}
			}
		}
	}
	add(activity)
	switch activity.Type {
	case ap.TypeUndo, ap.TypeCreate, ap.TypeUpdate:
		if activity.Object != nil {
			add(activity.Object)
		}
	}
	return out
}

// namedGroupCandidates is the hosted Groups activity names, each once.
func namedGroupCandidates(activity *ap.Object, isHostedGroup func(actorID string) bool) []string {
	var groups []string
	for _, iri := range addressedIRIs(activity) {
		if isHostedGroup(iri) {
			groups = append(groups, iri)
		}
	}
	return groups
}

// groupDIDOfActorID returns the DID of the Group actor id
// <userOrigin>/ap/actor/<did>, or false for any other IRI.
func groupDIDOfActorID(userOrigin, actorID string) (string, bool) {
	origin := strings.TrimSuffix(userOrigin, "/")
	if origin == "" {
		return "", false
	}
	did, ok := strings.CutPrefix(actorID, origin+groupActorPathPrefix)
	if !ok || !strings.HasPrefix(did, "did:") || strings.ContainsAny(did, "/?#") {
		return "", false
	}
	return did, true
}

// directVerdictFor runs the gate on an activity the Coves inbox received,
// signed by signer. The IRIs it is addressed to that have the shape of a
// Group actor id on userOrigin are looked up in one query, as minted hosted
// Groups in any federation state; more than maxGroupShapedAddresses of them
// is refused as too_many_addresses before any lookup. A store error is
// returned, never read as "not a Group".
func directVerdictFor(ctx context.Context, hosted store.HostedCommunities, userOrigin string, activity *ap.Object, signer string) (directVerdict, error) {
	if activity == nil || keepsOwnDispatch(activity) {
		return directVerdict{}, nil
	}
	didOf := map[string]string{}
	var dids []string
	seen := map[string]bool{}
	for _, iri := range addressedIRIs(activity) {
		did, ok := groupDIDOfActorID(userOrigin, iri)
		if !ok {
			continue
		}
		didOf[iri] = did
		if !seen[did] {
			seen[did] = true
			dids = append(dids, did)
			if len(dids) > maxGroupShapedAddresses {
				return directRefuse(refusalTooManyAddresses), nil
			}
		}
	}
	minted, err := hosted.MintedGroupDIDs(ctx, dids)
	if err != nil {
		return directVerdict{}, fmt.Errorf("look up hosted Groups addressed: %w", err)
	}
	return gateDirect(activity, signer, func(iri string) bool {
		did, ok := didOf[iri]
		return ok && minted[did]
	}), nil
}

// signerHostBlocked reports whether signer's host is on the block list; a
// signer whose host no block could name counts as blocked. With no block
// list wired, nothing is blocked.
func signerHostBlocked(ctx context.Context, blockedHosts store.BlockedHosts, signer string) (bool, error) {
	if blockedHosts == nil {
		return false, nil
	}
	host, ok := canonicalActorHost(signer)
	if !ok {
		return true, nil
	}
	blocked, err := blockedHosts.IsBlocked(ctx, host)
	if err != nil {
		return false, fmt.Errorf("blocked-host check of %s: %w", host, err)
	}
	return blocked, nil
}

// directSignerBlocked reports whether the gate refuses verdict's delivery
// host_blocked. An author's Delete of their own post or comment is exempt
// (owner decision: err on the side of removal, remote deletes are retracted
// from every path): the worker's stored-author check still limits it to the
// signer's own content, so a blocked host can only take its users' content
// down, never another author's.
func directSignerBlocked(ctx context.Context, blockedHosts store.BlockedHosts, signer string,
	verdict directVerdict) (bool, error) {
	if verdict.admitted() && verdict.Kind == directKindDelete {
		return false, nil
	}
	return signerHostBlocked(ctx, blockedHosts, signer)
}

// directGateWired reports whether the inbox door gates direct deliveries:
// the native-federation switch is on and the hosted-Group stores are wired.
func (ib *Inbox) directGateWired() bool {
	return ib.nativeCommunityFederation && ib.hostedCommunities != nil && ib.userOrigin != ""
}

// directDoor is the inbox door's share of the direct-delivery gate for an
// activity the Coves inbox received, signed by signer. It returns the gate's
// verdict and the HTTP status to refuse with (0: enqueue), having counted
// the refusal: a delivery naming too many Group-shaped addresses is
// too_many_addresses, a signer on a blocked host (or one no block could
// name) is host_blocked unless it is an author's Delete
// (directSignerBlocked), and a delivery whose actor is not exactly its
// signer is signer_mismatch. The rest of the gate runs in the worker.
func (ib *Inbox) directDoor(ctx context.Context, activity *ap.Object, signer string) (directVerdict, int, error) {
	verdict, err := directVerdictFor(ctx, ib.hostedCommunities, ib.userOrigin, activity, signer)
	if err != nil || !verdict.namesHostedGroup() {
		return verdict, 0, err
	}
	if verdict.Refusal == refusalTooManyAddresses {
		ib.countDirectRefusal(activity, signer, refusalTooManyAddresses)
		return verdict, http.StatusForbidden, nil
	}
	blocked, err := directSignerBlocked(ctx, ib.blockedHosts, signer, verdict)
	if err != nil {
		return verdict, 0, err
	}
	if blocked {
		InboxBlockedHostRefusals.Add(1)
		ib.countDirectRefusal(activity, signer, refusalHostBlocked)
		return verdict, http.StatusForbidden, nil
	}
	if verdict.Refusal == refusalSignerMismatch {
		ib.countDirectRefusal(activity, signer, refusalSignerMismatch)
		return verdict, http.StatusForbidden, nil
	}
	if verdict.admitted() && verdict.Kind == directKindFlag {
		// Charged once per delivery, here, before the body checks and
		// before the worker reads any consent or mints any reporter: a
		// parked Flag is not charged again, a sender's redelivery is. The
		// excess is refused, not deferred: a 202 keeps the sender from
		// redelivering it. A signer host with no canonical form cannot
		// reach here (host_blocked canonicalises it first); it is refused
		// with the excess.
		if host, ok := canonicalActorHost(signer); !ok || !ib.flagsPerHost.Allow(host) {
			ib.countDirectRefusal(activity, signer, refusalFlagRateLimited)
			return verdict, http.StatusAccepted, nil
		}
	}
	return verdict, 0, nil
}

// countDirectRefusal counts a door refusal and logs it (sampled).
func (ib *Inbox) countDirectRefusal(activity *ap.Object, signer string, reason directRefusal) {
	DirectDeliveryRefusals.Add(string(reason), 1)
	federationmetrics.RecordRefusal(string(reason))
	if ib.refusalLog.Allow(time.Now()) {
		ib.logger.Warn("direct delivery to a hosted Group refused (sampled)",
			"activity", activity.ID, "type", activity.Type, "signer", signer, "reason", reason)
	}
}

// directGateWired reports whether the dispatcher gates direct deliveries:
// the switch is on and everything an admitted activity's store and
// re-announce need is wired.
func (h *Handler) directGateWired() bool {
	return h.nativeCommunityFederation && h.remoteDeletesWired()
}

// remoteDeletesWired reports whether everything a remote author's Delete of
// a hosted Group's subject needs is wired, whatever the switch: with the
// switch off the Delete is still applied and recorded owed (delete_owed),
// for the owed-transition retry once the switch is back on, so a delete is
// never lost to the legacy path (processRemoteSubjectDelete,
// deleteRemoteAuthorSubjects).
func (h *Handler) remoteDeletesWired() bool {
	return h.db != nil && h.userOrigin != "" && h.hostedCommunities != nil &&
		h.groupFollowers != nil && h.groupDeliveries != nil
}

// processDirect runs the direct-delivery gate on an activity the Coves inbox
// received in event. handled is false when the activity names no hosted
// Group (or the gate is not wired): today's dispatch applies.
// With the switch off only an Undo of a vote is taken (switchedOffVoteUndo),
// as processRemoteSubjectDelete takes a Delete: the legacy path drops a bare
// vote Undo, so a vote counted while the switch was on would stay counted.
func (h *Handler) processDirect(ctx context.Context, activity *ap.Object, signer string, event *store.InboxEvent) (handled bool, err error) {
	if !h.directGateWired() {
		voteUndo, err := h.switchedOffVoteUndo(ctx, activity)
		if err != nil {
			return true, err
		}
		if !voteUndo {
			return false, nil
		}
	}
	deletesActor, err := h.deletesBridgedActor(ctx, activity, signer)
	if err != nil {
		return true, err
	}
	if deletesActor {
		return false, nil
	}
	verdict, err := directVerdictFor(ctx, h.hostedCommunities, h.userOrigin, activity, signer)
	if err != nil {
		return true, fmt.Errorf("ingest: direct delivery %s: %w", activity.ID, err)
	}
	if !verdict.namesHostedGroup() {
		return false, nil
	}
	return true, h.applyDirect(ctx, activity, signer, verdict, event)
}

// deletesBridgedActor reports whether activity is a Delete of a bridged
// actor on signer's authority (an instance's Delete{Person} of its user,
// which keepsOwnDispatch cannot tell from a content Delete without the
// store): it keeps the actor lifecycle dispatch whatever Group it names.
func (h *Handler) deletesBridgedActor(ctx context.Context, activity *ap.Object, signer string) (bool, error) {
	object := refID(activity.Object)
	if activity.Type != ap.TypeDelete || object == "" || !ap.SameAuthority(object, signer) {
		return false, nil
	}
	if _, err := h.actors.GetByAPActorID(ctx, object); err != nil {
		if errors.IsNotFound(err) {
			return false, nil
		}
		return false, fmt.Errorf("ingest: bridged actor %s: %w", object, err)
	}
	return true, nil
}

// switchedOffVoteUndo reports whether processDirect takes activity with the
// switch off: an Undo of an embedded Like or Dislike (directVoteUndo), or an
// Undo naming, by bare id or embedded untyped, a vote vote_events holds
// (directUndoneVote resolves it against that row). The legacy handleUndo
// skips both untyped forms, so the vote would stay counted.
func (h *Handler) switchedOffVoteUndo(ctx context.Context, activity *ap.Object) (bool, error) {
	if !h.remoteDeletesWired() || activity.Type != ap.TypeUndo || activity.Object == nil {
		return false, nil
	}
	if directVoteUndo(activity) {
		return true, nil
	}
	if activity.Object.Type != "" || activity.Object.ID == "" {
		return false, nil
	}
	var stored bool
	if err := h.db.QueryRowContext(ctx,
		`SELECT EXISTS (SELECT 1 FROM vote_events WHERE activity_id = $1)`,
		activity.Object.ID).Scan(&stored); err != nil {
		return false, fmt.Errorf("ingest: undone vote %s: %w", activity.Object.ID, err)
	}
	return stored, nil
}

// directVoteUndo reports whether activity is an Undo of an embedded Like or
// Dislike.
func directVoteUndo(activity *ap.Object) bool {
	return activity.Type == ap.TypeUndo && activity.Object != nil &&
		(activity.Object.Type == ap.TypeLike || activity.Object.Type == ap.TypeDislike)
}

// processRemoteSubjectDelete routes a Delete processDirect did not take
// (delivered to the bridge inbox, or naming no hosted Group) whose object,
// other than the actor itself, is a remote author's post or comment a hosted
// Group holds: it passes the gate's Delete checks for that Group
// (gateRemoteSubjectDelete) and the direct delete branch applies it as if
// delivered to the Group. handled is false for any other activity (or with
// the gate not wired): today's dispatch applies. The same Delete delivered
// again, to either inbox, finds the subject deleted and the Delete stored.
// It runs with the switch off too (remoteDeletesWired): the subject is
// deleted and its Delete recorded owed.
func (h *Handler) processRemoteSubjectDelete(ctx context.Context, activity *ap.Object, signer string,
	event *store.InboxEvent) (handled bool, err error) {
	if !h.remoteDeletesWired() || activity.Type != ap.TypeDelete || keepsOwnDispatch(activity) {
		return false, nil
	}
	objectID := refID(activity.Object)
	if objectID == "" {
		return false, nil
	}
	mapping, err := h.objects.GetByAPID(ctx, objectID)
	if errors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return true, fmt.Errorf("ingest: mapping of %s: %w", objectID, err)
	}
	if mapping.Origin != store.OriginFediverse {
		return false, nil
	}
	// A remote subject is held by one Group (a Create naming a second one is
	// refused subject_not_in_group); the order only makes the read stable.
	var groupDID string
	err = h.db.QueryRowContext(ctx,
		`SELECT group_did FROM group_announce_states WHERE subject_uri = $1 ORDER BY group_did LIMIT 1`,
		mapping.ATURI).Scan(&groupDID)
	if stderrors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return true, fmt.Errorf("ingest: hosted Group of %s: %w", mapping.ATURI, err)
	}
	groupActorID := strings.TrimSuffix(h.userOrigin, "/") + groupActorPathPrefix + groupDID
	return true, h.applyDirect(ctx, activity, signer, gateRemoteSubjectDelete(activity, signer, groupActorID), event)
}

// applyDirect applies the gate's verdict on an activity naming a hosted
// Group. The signer's host is checked against the block list again here: it
// may have been blocked since the door let the delivery through.
func (h *Handler) applyDirect(ctx context.Context, activity *ap.Object, signer string, verdict directVerdict,
	event *store.InboxEvent) error {
	blocked, err := directSignerBlocked(ctx, h.blockedHosts, signer, verdict)
	if err != nil {
		return fmt.Errorf("ingest: direct delivery %s: %w", activity.ID, err)
	}
	if blocked {
		return h.refuseDirect(activity, signer, refusalHostBlocked)
	}
	if !verdict.admitted() {
		return h.refuseDirect(activity, signer, verdict.Refusal)
	}
	if refusal := directBodyRefusal(event.Payload, verdict.Kind); refusal != "" {
		return h.refuseDirect(activity, signer, refusal)
	}
	switch verdict.Kind {
	case directKindPost, directKindPostEdit:
		return h.handleDirectPost(ctx, activity, signer, verdict, event)
	case directKindDelete:
		post, err := h.directDeleteNamesPost(ctx, refID(activity.Object))
		if err != nil {
			return err
		}
		if post {
			return h.handleDirectPost(ctx, activity, signer, verdict, event)
		}
		return h.handleDirectComment(ctx, activity, signer, verdict, event)
	case directKindComment, directKindCommentEdit:
		return h.handleDirectComment(ctx, activity, signer, verdict, event)
	case directKindFlag:
		return h.handleDirectFlag(ctx, activity, signer, verdict)
	}
	return h.handleDirectVote(ctx, activity, signer, verdict, event)
}

// refuseDirect counts a refused direct delivery and skips it (the queue
// logs the skip with its reason).
func (h *Handler) refuseDirect(activity *ap.Object, signer string, reason directRefusal) error {
	DirectDeliveryRefusals.Add(string(reason), 1)
	federationmetrics.RecordRefusal(string(reason))
	h.logger.Debug("direct delivery to a hosted Group refused",
		"activity", activity.ID, "type", activity.Type, "signer", signer, "reason", reason)
	return skip(activity.ID, "direct delivery to a hosted Group refused: "+string(reason))
}

// handleDirectVote applies an admitted direct vote or vote retraction: a
// vote's Group must federate; a vote must be on a subject announced in that Group
// by a voter who is not banned from it; a retraction must undo the Undo
// actor's own vote on a subject of that Group. Admitted votes go to the
// aggregator's direct entry points with the Group; a voter without a
// Tidepool repo is never minted. The aggregator calls back, inside the
// transaction that counts the vote or retracts it, only when that changed a
// vote_events row; the callback stores the activity as received in event and
// has the Group re-announce it (reannounceDirectTx). A vote the aggregator
// drops (a duplicate id, an echo, a subject withdrawn meanwhile) or an Undo
// that retracts nothing is neither stored nor announced, and a failed store
// rolls the count back with it, so a retry counts and announces once.
func (h *Handler) handleDirectVote(ctx context.Context, activity *ap.Object, signer string, verdict directVerdict,
	event *store.InboxEvent) error {
	groupDID, federates, err := h.federatingGroupDID(ctx, verdict)
	if err != nil {
		return err
	}
	// A retraction applies whatever the Group's state (remote retractions
	// are retracted from every path): its re-announce is owed until the
	// Group federates again (reannounceDirectTx).
	if groupDID == "" || (!federates && verdict.Kind != directKindVoteUndo) {
		return h.refuseDirect(activity, signer, refusalGroupNotFederating)
	}

	switch verdict.Kind {
	case directKindVote:
		subject, inGroup, err := h.subjectInGroup(ctx, groupDID, refID(activity.Object), true)
		if err != nil {
			return err
		}
		if !inGroup {
			return h.refuseDirect(activity, signer, refusalSubjectNotInGroup)
		}
		banned, err := h.directVoterBanned(ctx, groupDID, signer)
		if err != nil {
			return err
		}
		if banned {
			return h.refuseDirect(activity, signer, refusalVoterBanned)
		}
		reannounce := func(ctx context.Context, tx *sql.Tx) error {
			refusal, err := h.directVoteRecheckTx(ctx, tx, groupDID, subject, signer)
			if err != nil {
				return err
			}
			if refusal != "" {
				return &directRefusalError{reason: refusal}
			}
			return h.reannounceDirectTx(ctx, tx, groupDID, verdict.GroupActorID, activity, signer, subject, event, "", "")
		}
		if err := h.votes.ApplyDirectVote(ctx, activity, verdict.GroupActorID, reannounce); err != nil {
			var refused *directRefusalError
			if stderrors.As(err, &refused) {
				return h.refuseDirect(activity, signer, refused.reason)
			}
			if h.bodyUnstorable(activity, err) {
				return h.refuseDirect(activity, signer, refusalMalformedBody)
			}
			return fmt.Errorf("ingest: apply direct vote %s: %w", activity.ID, err)
		}
		return nil
	case directKindVoteUndo:
		vote, refusal, err := h.directUndoneVote(ctx, activity, signer)
		if err != nil {
			return err
		}
		if refusal != "" {
			return h.refuseDirect(activity, signer, refusal)
		}
		// Any state binds: a vote on a since-deleted post is still retracted.
		subject, inGroup, err := h.subjectInGroup(ctx, groupDID, refID(vote.Object), false)
		if err != nil {
			return err
		}
		if !inGroup {
			return h.refuseDirect(activity, signer, refusalSubjectNotInGroup)
		}
		reannounce := func(ctx context.Context, tx *sql.Tx) error {
			return h.reannounceDirectTx(ctx, tx, groupDID, verdict.GroupActorID, activity, signer, subject, event,
				refID(vote.Object), "")
		}
		if err := h.votes.RetractDirectVote(ctx, vote, verdict.GroupActorID, reannounce); err != nil {
			if h.bodyUnstorable(activity, err) {
				return h.refuseDirect(activity, signer, refusalMalformedBody)
			}
			return fmt.Errorf("ingest: retract direct vote %s: %w", activity.ID, err)
		}
		return nil
	}
	return fmt.Errorf("ingest: direct delivery %s admitted as unknown kind %q", activity.ID, verdict.Kind)
}

// directVoteRecheckTx checks again, in tx (the transaction that counts the
// vote), what handleDirectVote checked before it: subjectATURI is still
// announced in groupDID and voter is under no ban in force there. It holds
// the Group's hosted community row FOR SHARE first, and the fan-out (removals,
// deletes) and the ban mirror write under that row's FOR UPDATE, so either
// committed before these reads or waits for the vote. A Group that stopped
// federating is left to reannounceDirectTx. The refusal is "" when the vote
// still stands.
func (h *Handler) directVoteRecheckTx(ctx context.Context, tx *sql.Tx, groupDID, subjectATURI, voter string) (directRefusal, error) {
	if _, err := h.hostedCommunities.GetFederatingForShareTx(ctx, tx, groupDID, h.nativeCommunityFederation); err != nil {
		if errors.IsNotFound(err) {
			return "", nil
		}
		return "", fmt.Errorf("ingest: recheck hosted Group %s: %w", groupDID, err)
	}
	state, err := store.NewAnnounceStates(h.db).GetTx(ctx, tx, groupDID, subjectATURI)
	if err != nil {
		return "", fmt.Errorf("ingest: recheck announce state of %s in %s: %w", subjectATURI, groupDID, err)
	}
	if state == nil || state.State != string(fanout.StateAnnounced) ||
		state.UnsentTransition == store.UnsentCreateWithheld || state.UnsentTransition == store.UnsentReplyHeld {
		return refusalSubjectNotInGroup, nil
	}
	did, err := repoVoterDID(ctx, tx, voter)
	if err != nil || did == "" {
		return "", err
	}
	reason, err := store.BanInForceTx(ctx, tx, groupDID, did, time.Now())
	if err != nil {
		return "", fmt.Errorf("ingest: recheck ban of voter %s: %w", voter, err)
	}
	if reason != store.BanReasonNone {
		return refusalVoterBanned, nil
	}
	return "", nil
}

// federatingGroupDID is the DID of the Group an admitted verdict names, and
// whether that Group federates now.
func (h *Handler) federatingGroupDID(ctx context.Context, verdict directVerdict) (string, bool, error) {
	groupDID, ok := groupDIDOfActorID(h.userOrigin, verdict.GroupActorID)
	if !ok {
		return "", false, nil
	}
	state, err := h.hostedCommunities.GetFederationState(ctx, groupDID)
	if err != nil && !errors.IsNotFound(err) {
		return "", false, fmt.Errorf("ingest: federation state of %s: %w", groupDID, err)
	}
	return groupDID, err == nil && state.Federates(h.nativeCommunityFederation), nil
}

// bodyUnstorable reports whether err, from the aggregator's transaction,
// refuses the activity's body for good: the re-announce's
// directBodyUnstorableError, or SQLSTATE class 22 or 54 from any statement
// of that transaction (bodyRejectedByStore), such as a vote_events index
// that cannot hold a key. The transaction has rolled the count back.
func (h *Handler) bodyUnstorable(activity *ap.Object, err error) bool {
	var unstorable *directBodyUnstorableError
	if !stderrors.As(bodyRejectedByStore(err), &unstorable) {
		return false
	}
	h.logger.Warn("direct delivery refused: its body cannot be stored or announced",
		"activity", activity.ID, "error", err)
	return true
}

// subjectInGroup reports whether objectID is the object id of a subject of
// groupDID whose at-uri (returned) has a state row in that Group: a
// subject's <userOrigin>/ap/object/<did>/<collection>/<rkey>, or a remote
// author's post or comment's own AP id, mapped in ap_objects (and not
// deleted there, when announcedOnly); announcedOnly requires the row to be announced to peers
// (announced, and not a create withheld while the Group did not federate).
func (h *Handler) subjectInGroup(ctx context.Context, groupDID, objectID string, announcedOnly bool) (string, bool, error) {
	atURI, ok := h.hostedSubjectATURI(objectID)
	var mapping *store.APObjectMapping
	var err error
	if ok {
		// The user-origin form of a remote author's subject resolves to its
		// own mapping; the aggregator counts the vote under that mapping's id.
		mapping, err = h.objects.GetByATURI(ctx, atURI)
	} else {
		mapping, err = h.objects.GetByAPID(ctx, objectID)
		if errors.IsNotFound(err) {
			return "", false, nil
		}
	}
	switch {
	case errors.IsNotFound(err):
	case err != nil:
		return "", false, fmt.Errorf("ingest: mapping of %s: %w", objectID, err)
	case announcedOnly && mapping.IsDeleted():
		return "", false, nil
	default:
		atURI = mapping.ATURI
	}
	state, err := store.NewAnnounceStates(h.db).Get(ctx, groupDID, atURI)
	if err != nil {
		return "", false, fmt.Errorf("ingest: announce state of %s in %s: %w", objectID, groupDID, err)
	}
	if state == nil {
		return "", false, nil
	}
	if !announcedOnly {
		return atURI, true, nil
	}
	announced := state.State == string(fanout.StateAnnounced) && state.UnsentTransition != store.UnsentCreateWithheld &&
		state.UnsentTransition != store.UnsentReplyHeld
	return atURI, announced, nil
}

// canonicalVoteSubject is the id a vote on objectID was counted under: for
// an object id on the user origin whose at-uri has an ap_objects row (a
// remote author's post or comment), that row's ap_id (the aggregator keys a
// hosted subject's votes on it); objectID otherwise.
func (h *Handler) canonicalVoteSubject(ctx context.Context, objectID string) (string, error) {
	atURI, ok := h.hostedSubjectATURI(objectID)
	if !ok {
		return objectID, nil
	}
	mapping, err := h.objects.GetByATURI(ctx, atURI)
	if errors.IsNotFound(err) {
		return objectID, nil
	}
	if err != nil {
		return "", fmt.Errorf("ingest: mapping of %s: %w", atURI, err)
	}
	return mapping.APID, nil
}

// hostedSubjectATURI is the at-uri of the native subject whose object id is
// objectID, <userOrigin>/ap/object/<did>/<collection>/<rkey>; false for any
// other id.
func (h *Handler) hostedSubjectATURI(objectID string) (string, bool) {
	rest, ok := strings.CutPrefix(objectID, strings.TrimSuffix(h.userOrigin, "/")+"/ap/object/")
	if !ok || rest == "" {
		return "", false
	}
	return "at://" + rest, true
}

// directVoterBanned reports whether voter is under a ban in force in the
// hosted community groupDID (store.BanInForceTx). Only a voter whose bridged
// actor has a Tidepool repo (a repo_state row) is checked: a voter with no
// bridged actor has no DID a ban could name, and one minted without a repo
// yet is counted in the aggregate like a repo-less voter.
func (h *Handler) directVoterBanned(ctx context.Context, groupDID, voter string) (bool, error) {
	tx, err := h.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return false, fmt.Errorf("ingest: begin ban read: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	did, err := repoVoterDID(ctx, tx, voter)
	if err != nil || did == "" {
		return false, err
	}
	reason, err := store.BanInForceTx(ctx, tx, groupDID, did, time.Now())
	if err != nil {
		return false, fmt.Errorf("ingest: ban of voter %s: %w", voter, err)
	}
	return reason != store.BanReasonNone, nil
}

// directUndoneVote is the vote a direct Undo by signer retracts, with signer
// as its actor. The gate has already refused an embedded vote whose actor is
// not signer; the stored vote_events row of the undone vote's id decides
// too: a row by another voter is undo_not_by_actor, and an embedded vote
// whose type or object is not the counted vote's direction and subject is
// undo_vote_mismatch (the Undo is re-announced as received, so it must undo
// for peers what it undoes here). With no stored row (Lemmy 0.19 embeds a
// vote with a fresh id, typed Like whatever the direction), an embedded vote
// names the subject and the aggregator retracts signer's live vote on it; a
// bare id, or an embedded vote naming no subject, names nothing and is
// undo_unknown_vote.
func (h *Handler) directUndoneVote(ctx context.Context, undo *ap.Object, signer string) (vote *ap.Object, refusal directRefusal, err error) {
	inner := undo.Object
	var voter, subject, direction string
	err = h.db.QueryRowContext(ctx, `
		SELECT voter_ap_id, subject_ap_id, direction FROM vote_events WHERE activity_id = $1`,
		inner.ID).Scan(&voter, &subject, &direction)
	switch {
	case stderrors.Is(err, sql.ErrNoRows):
		if inner.Type == "" || refID(inner.Object) == "" {
			return nil, refusalUndoUnknownVote, nil
		}
		return &ap.Object{ID: inner.ID, Type: inner.Type, Actor: &ap.Object{ID: signer},
			Object: &ap.Object{ID: refID(inner.Object)}}, "", nil
	case err != nil:
		return nil, "", fmt.Errorf("ingest: read undone vote %s: %w", inner.ID, err)
	case voter != signer:
		return nil, refusalUndoNotByActor, nil
	}
	voteType := ap.TypeLike
	if direction == "down" {
		voteType = ap.TypeDislike
	}
	// A typed embedded vote must name the counted subject; an untyped one
	// may omit it, but any subject it names must be the counted one.
	embeddedSubject, err := h.canonicalVoteSubject(ctx, refID(inner.Object))
	if err != nil {
		return nil, "", err
	}
	if (inner.Type != "" && inner.Type != voteType) ||
		((inner.Type != "" || embeddedSubject != "") && embeddedSubject != subject) {
		return nil, refusalUndoVoteMismatch, nil
	}
	return &ap.Object{ID: inner.ID, Type: voteType, Actor: &ap.Object{ID: signer},
		Object: &ap.Object{ID: subject}}, "", nil
}
