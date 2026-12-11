package ingest

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	stderrors "errors"
	"fmt"
	"net/url"
	"strings"

	"tidepool/internal/ap"
	"tidepool/internal/errors"
	"tidepool/internal/federationmetrics"
	"tidepool/internal/outbound"
	"tidepool/internal/store"
)

// groupActorPathPrefix is the user-origin path a hosted Group's actor id lives
// under: <userOrigin>/ap/actor/<did>.
const groupActorPathPrefix = "/ap/actor/"

// groupAcceptIDVersionTag versions the preimage of a Group Accept's id, so a
// later change of the derivation cannot reissue an old id.
const groupAcceptIDVersionTag = "tidepool:group-accept:v1"

// groupFollow is a Follow of a hosted Group.
type groupFollow struct {
	GroupDID, FollowerID, FollowID string
}

// errNotGroupFollow reports a Follow whose object is not a Tidepool actor IRI.
var errNotGroupFollow = stderrors.New("follow object is not a Tidepool Group actor")

// parseGroupFollow reads a Follow whose object is a Tidepool Group IRI:
// exactly <userOrigin>/ap/actor/<did>. Any other object (a Lemmy community, a
// Tidepool object or activity path, an actor IRI on another origin) is
// errNotGroupFollow. The IRI names an actor; whether that actor is a hosted
// Group that federates is the caller's question.
func parseGroupFollow(activity *ap.Object, userOrigin string) (groupFollow, error) {
	if activity == nil || activity.Type != ap.TypeFollow {
		return groupFollow{}, fmt.Errorf("parse group follow: not a Follow")
	}
	origin := strings.TrimSuffix(userOrigin, "/")
	if origin == "" {
		return groupFollow{}, fmt.Errorf("parse group follow: no user origin")
	}
	rest, ok := strings.CutPrefix(refID(activity.Object), origin+groupActorPathPrefix)
	if !ok || !strings.HasPrefix(rest, "did:") || strings.ContainsAny(rest, "/?#") {
		return groupFollow{}, errNotGroupFollow
	}
	follower := refID(activity.Actor)
	if follower == "" || activity.ID == "" {
		return groupFollow{}, fmt.Errorf("parse group follow: Follow carries no actor or id")
	}
	return groupFollow{GroupDID: rest, FollowerID: follower, FollowID: activity.ID}, nil
}

// buildGroupAcceptFollow builds the Group's Accept of follow, in the shape
// Lemmy 1.0, Mbin and PieFed read: the ActivityStreams context, the Group as
// actor, the follower in to, and the Follow embedded with its id, actor and
// object. The Accept's id is on the Group's origin, under /ap/activity/ where
// the stored activity is served, and derived from the Group and the Follow's
// id: a redelivered Follow re-derives the same Accept, a new Follow a new one.
func buildGroupAcceptFollow(groupActorID string, follow *ap.Object) (*ap.Object, error) {
	if follow == nil || follow.ID == "" || refID(follow.Actor) == "" {
		return nil, fmt.Errorf("build group accept: Follow carries no id or actor")
	}
	parsed, err := url.Parse(groupActorID)
	if err != nil || parsed.Scheme == "" || parsed.Host == "" {
		return nil, fmt.Errorf("build group accept: Group actor id is not an absolute URL")
	}
	follower := refID(follow.Actor)
	digest := sha256.Sum256([]byte(strings.Join([]string{groupAcceptIDVersionTag, groupActorID, follow.ID}, "\n")))
	return &ap.Object{
		Context: json.RawMessage(`"https://www.w3.org/ns/activitystreams"`),
		ID:      parsed.Scheme + "://" + parsed.Host + "/ap/activity/" + hex.EncodeToString(digest[:]),
		Type:    ap.TypeAccept,
		Actor:   &ap.Object{ID: groupActorID},
		To:      ap.Audience{follower},
		Object: &ap.Object{
			ID:     follow.ID,
			Type:   ap.TypeFollow,
			Actor:  &ap.Object{ID: follower},
			Object: &ap.Object{ID: groupActorID},
			To:     ap.Audience{groupActorID},
		},
	}, nil
}

// ErrGroupFollowsHeld parks a Follow of a hosted Group in the inbox queue
// while the consumer is off (CONSUMER_ENABLED=false, HandlerOptions
// HoldGroupFollows), the only stop that parks Follows. With
// OUTBOUND_WORKERS=0 or OUTBOUND_DISABLED=true a Follow is still admitted:
// its Accept only queues and drains in order once workers run. The queue
// parks it at no attempt cost, like a throttle, so it is accepted once the
// consumer is back. A parked Follow holds only its own ordering key
// (follow:<follower>, shared with its Undo), not its follower's other
// deliveries.
var ErrGroupFollowsHeld = stderrors.New("ingest: Follows of hosted Groups wait while no delivery worker runs")

// GroupDeliveryEnqueuer enqueues a Group-signed activity, or a Group's
// Announce of an inner author's activity. *outbound.Enqueuer satisfies it.
type GroupDeliveryEnqueuer interface {
	EnqueueGroupDelivery(ctx context.Context, tx *sql.Tx, groupDID, groupActorID string, activity *ap.Object, inboxes []string) error
	EnqueueGroupAnnounce(ctx context.Context, tx *sql.Tx, groupDID, groupActorID, innerAuthorDID string,
		activity *outbound.TranslatedActivity, inboxes []string) error
}

// groupFollowsWired reports whether every dependency a hosted-Group Follow or
// Undo{Follow} needs is configured. Without them such activities are skipped,
// never accepted.
func (h *Handler) groupFollowsWired() bool {
	return h.db != nil && h.userOrigin != "" && h.hostedCommunities != nil &&
		h.groupFollowers != nil && h.groupDeliveries != nil
}

// handleFollow accepts a Follow of a hosted Group that federates (docs/PROTOCOL.md "Follows of hosted Groups"): the
// follower is recorded and the Group's Accept is enqueued to the follower's
// shared inbox (or inbox) in one transaction. Only the follower itself may
// follow: the verified signer must be the Follow's actor exactly. A Follow of
// anything else keeps the bridge's answer to Follows, an unsupported type.
func (h *Handler) handleFollow(ctx context.Context, follow *ap.Object, signer string) error {
	if !h.groupFollowsWired() {
		return skip(follow.ID, "unsupported activity type "+follow.Type)
	}
	parsed, err := parseGroupFollow(follow, h.userOrigin)
	if err != nil {
		return skip(follow.ID, "unsupported activity type "+follow.Type)
	}
	if signer != parsed.FollowerID {
		return skip(follow.ID, "follow of a hosted Group not signed by its actor: signer "+signer)
	}
	community, err := h.hostedCommunities.GetFederating(ctx, parsed.GroupDID, h.nativeCommunityFederation)
	if errors.IsNotFound(err) {
		return skip(follow.ID, "follow of a Group that does not federate: "+parsed.GroupDID)
	}
	if err != nil {
		return fmt.Errorf("ingest: look up hosted Group %s: %w", parsed.GroupDID, err)
	}
	if community.ActorID != refID(follow.Object) {
		return skip(follow.ID, "follow object is not the hosted Group's actor id: "+parsed.GroupDID)
	}
	if h.holdGroupFollows {
		return fmt.Errorf("ingest: follow %s of %s: %w", follow.ID, parsed.GroupDID, ErrGroupFollowsHeld)
	}

	// The Accept goes where the follower's own document says it receives,
	// fetched from the follower's authority, and only to an inbox on it.
	doc, err := h.fetcher.FetchObjectSameAuthority(ctx, parsed.FollowerID)
	if err != nil {
		return fmt.Errorf("ingest: fetch follower %s: %w", parsed.FollowerID, err)
	}
	if doc.ID != parsed.FollowerID {
		return skip(follow.ID, "follower document id does not match the Follow's actor: "+parsed.FollowerID)
	}
	inbox := doc.SharedInboxOrInbox()
	if inbox == "" || !ap.SameAuthority(parsed.FollowerID, inbox) {
		return skip(follow.ID, "follower has no inbox on its own authority: "+parsed.FollowerID)
	}

	accept, err := buildGroupAcceptFollow(community.ActorID, follow)
	if err != nil {
		return errors.NewValidationError("follow", err.Error())
	}
	tx, err := h.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("ingest: begin group follow of %s: %w", parsed.GroupDID, err)
	}
	defer func() { _ = tx.Rollback() }()
	// A Follow the inbox door let through before its host was blocked must
	// not leave a follower once the block is in. The check holds the
	// follower host's block lock (shared) until commit, so a concurrent block
	// either commits first and is seen here (no follower, no Accept), or
	// waits for this commit and then removes the follower written below and
	// cancels the Accept enqueued here while it is unclaimed (store
	// BlockedHosts.Add). It is the first lock this
	// transaction takes: a block's transaction takes that lock before any
	// other, so neither can wait on the other in a cycle.
	if h.blockedHosts != nil {
		host, ok := canonicalActorHost(parsed.FollowerID)
		if !ok {
			return skip(follow.ID, "follow of a hosted Group from a host no block can name: "+parsed.FollowerID)
		}
		blocked, err := h.blockedHosts.IsBlockedForFollowerWriteTx(ctx, tx, host)
		if err != nil {
			return fmt.Errorf("ingest: check blocked host of follower of %s: %w", parsed.GroupDID, err)
		}
		if blocked {
			federationmetrics.RecordRefusal(string(refusalHostBlocked))
			return skip(follow.ID, "follow of a hosted Group from a blocked host: "+parsed.GroupDID)
		}
	}
	// The Group may have stopped federating during the follower fetch. The
	// recheck holds the hosted community's row until commit, so a freeze,
	// removal or deletion either lands first and is seen here, or waits and
	// then cancels the Accept at claim.
	if _, err := h.hostedCommunities.GetFederatingForShareTx(ctx, tx, parsed.GroupDID, h.nativeCommunityFederation); err != nil {
		if errors.IsNotFound(err) {
			return skip(follow.ID, "follow of a Group that stopped federating: "+parsed.GroupDID)
		}
		return fmt.Errorf("ingest: recheck hosted Group %s: %w", parsed.GroupDID, err)
	}
	// A follower whose account deletion committed during the fetch is not
	// admitted. The lock is the one the deletion's follow cleanup takes
	// (store.DeleteFollowerEverywhere), so a deletion after this check waits
	// and then ends the follow written below.
	if err := store.LockFollowerActorTx(ctx, tx, parsed.FollowerID); err != nil {
		return fmt.Errorf("ingest: lock follows of %s: %w", parsed.FollowerID, err)
	}
	deleted, err := store.FollowerAccountDeletedTx(ctx, tx, parsed.FollowerID)
	if err != nil {
		return fmt.Errorf("ingest: check follower account of %s: %w", parsed.FollowerID, err)
	}
	if deleted {
		return skip(follow.ID, "follow of a hosted Group by a deleted account: "+parsed.FollowerID)
	}
	if err := h.groupFollowers.UpsertTx(ctx, tx, store.GroupFollower{
		GroupDID:        parsed.GroupDID,
		FollowerActorID: parsed.FollowerID,
		FollowerInbox:   inbox,
		// A 410 from a shared inbox drops the follower's whole host; one
		// from a personal inbox is an ordinary failure of that delivery.
		FollowerInboxShared: doc.Endpoints != nil && doc.Endpoints.SharedInbox != "",
		State:               store.GroupFollowerAccepted,
	}); err != nil {
		return fmt.Errorf("ingest: record follower of %s: %w", parsed.GroupDID, err)
	}
	if err := h.groupDeliveries.EnqueueGroupDelivery(ctx, tx, parsed.GroupDID, community.ActorID,
		accept, []string{inbox}); err != nil {
		return fmt.Errorf("ingest: enqueue Accept of %s: %w", follow.ID, err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("ingest: commit group follow of %s: %w", parsed.GroupDID, err)
	}
	h.logger.Info("hosted Group follow accepted",
		"activity", follow.ID, "group", parsed.GroupDID, "follower", parsed.FollowerID)
	// The Accept is committed: the follower's subscription never holds it.
	// A follower not subscribed now stays pending for the sweep; the Follow
	// itself is done either way.
	if h.followerSubscriptions != nil {
		h.followerSubscriptions.AfterFollow(ctx, parsed.GroupDID, parsed.FollowerID, doc)
	}
	return nil
}

// handleUndoGroupFollow removes a follower of a hosted Group. Only the
// follower may unfollow: the verified signer must be both the Undo's actor and
// the inner Follow's actor. Any served Group takes it, federating or not
// (frozen or removed), and so does a Group while the native federation
// switch is off: removing the row sends nothing and adds no content, and a
// follower left in place would receive the Group's work once it federates
// again (docs/PROTOCOL.md "Follows of hosted Groups"). handled is false when the inner Follow is not of a Tidepool
// actor, which the caller answers as before.
func (h *Handler) handleUndoGroupFollow(ctx context.Context, undo, follow *ap.Object, signer string) (handled bool, err error) {
	if !h.groupFollowsWired() {
		return false, nil
	}
	parsed, err := parseGroupFollow(follow, h.userOrigin)
	if err != nil {
		return false, nil
	}
	if signer != parsed.FollowerID || signer != refID(undo.Actor) {
		return true, skip(undo.ID, "undo of a hosted Group follow not signed by its follower: signer "+signer)
	}
	// The switch is passed as on: a Group the switch alone keeps from being
	// served still drops the follower.
	if _, err := h.hostedCommunities.GetServable(ctx, parsed.GroupDID, true); err != nil {
		if errors.IsNotFound(err) {
			return true, skip(undo.ID, "undo of a follow of a Group that is not served: "+parsed.GroupDID)
		}
		return true, fmt.Errorf("ingest: look up hosted Group %s: %w", parsed.GroupDID, err)
	}
	removed, err := h.groupFollowers.Delete(ctx, parsed.GroupDID, parsed.FollowerID)
	if err != nil {
		return true, fmt.Errorf("ingest: remove follower of %s: %w", parsed.GroupDID, err)
	}
	if !removed {
		return true, skip(undo.ID, "undo of a hosted Group follow with no follower row: "+parsed.GroupDID)
	}
	h.logger.Info("hosted Group follow undone",
		"activity", undo.ID, "group", parsed.GroupDID, "follower", parsed.FollowerID)
	// A follower holding a subscription record was left removing: delete the
	// record, then the row (the sweep finishes it if this fails).
	if h.followerSubscriptions != nil {
		h.followerSubscriptions.AfterRemoval(ctx, parsed.GroupDID, parsed.FollowerID)
	}
	return true, nil
}

// canonicalActorHost is store.BlockedHostOfActorID: actorID's host in
// store.NormalizeBlockedHost's canonical form. ok is false for an actor id
// with no host that form accepts, which no block can name; a Follow of a
// hosted Group from such an actor is refused (the door and the worker).
func canonicalActorHost(actorID string) (host string, ok bool) {
	return store.BlockedHostOfActorID(actorID)
}
