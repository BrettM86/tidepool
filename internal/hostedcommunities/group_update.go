package hostedcommunities

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/url"
	"strings"
	"time"

	"tidepool/internal/ap"
	"tidepool/internal/outbound"
	"tidepool/internal/personas"
	"tidepool/internal/store"
)

// Version tags of the preimages of a Group lifecycle activity's ids, so a
// later change to a derivation cannot collide with an earlier id.
const (
	groupUpdateIDVersionTag         = "tidepool:group-update:v1"
	groupUpdateAnnounceIDVersionTag = "tidepool:group-update-announce:v1"
)

// writeProfile writes a minted Group's profile and its visibility and freeze
// (frozenAt nil unfreezes) and, when a field the Group document serves
// changed and the Group federates after the write, enqueues the Group's
// Announce{Update{Group}} to its accepted followers' inboxes, all in one
// transaction: a failed enqueue rolls the write back, so a retry of the
// event sees the change again and announces it.
//
// Lock order: the hosted community's row is locked first; the visibility
// and freeze write runs the resume replay (store.ResumeHook) when it makes
// the Group federate again, which takes its own locks in the fan-out order
// after the row; the accepted followers are then read without a lock, and
// the enqueue writes the delivery rows last.
func (r *Reconciler) writeProfile(ctx context.Context, community store.HostedCommunity, frozenAt *time.Time) error {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("hostedcommunities: begin profile write of %s: %w", community.DID, err)
	}
	defer func() { _ = tx.Rollback() }()

	before, err := r.communities.GetFederationStateForUpdateTx(ctx, tx, community.DID)
	if err != nil {
		return fmt.Errorf("hostedcommunities: lock hosted community %s: %w", community.DID, err)
	}
	if before.Community.DeletedAt != nil {
		r.logger.Info("hosted community profile write ignored: its Group is deleted", "community_did", community.DID)
		return nil
	}
	if err := r.communities.UpsertTx(ctx, tx, community); err != nil {
		return err
	}
	if err := r.communities.SetVisibilityAndFrozenTx(ctx, tx, community.DID, community.Visibility, frozenAt); err != nil {
		return err
	}
	if err := r.announceProfileChange(ctx, tx, before); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("hostedcommunities: commit profile write of %s: %w", community.DID, err)
	}
	r.invalidateGroup(community.DID)
	return nil
}

// announceProfileChange rereads, on tx, the hosted community row that before
// was read from under the same lock and announces the Group's
// Update{Group} when a served field changed (announceGroupUpdate).
func (r *Reconciler) announceProfileChange(ctx context.Context, tx *sql.Tx, before store.FederationState) error {
	did := before.Community.DID
	after, err := r.communities.GetFederationStateForUpdateTx(ctx, tx, did)
	if err != nil {
		return fmt.Errorf("hostedcommunities: read hosted community %s after the profile write: %w", did, err)
	}
	return r.announceGroupUpdate(ctx, tx, before, after)
}

// announceGroupUpdate enqueues, on tx, the Group's Announce{Update{Group}}
// carrying its current document when a served field differs between before
// and after, the Group federates after the write, and it has accepted
// followers (announceCurrentGroupUpdateTx).
func (r *Reconciler) announceGroupUpdate(ctx context.Context, tx *sql.Tx, before, after store.FederationState) error {
	if !after.Federates(r.enabled) || !servedFieldsChanged(before.Community, after.Community) {
		return nil
	}
	return r.announceCurrentGroupUpdateTx(ctx, tx, *after.Community)
}

// announceCurrentGroupUpdateTx enqueues, on tx, the Group's
// Announce{Update{Group}} carrying its current document to its accepted
// followers. With the service moderation Person absent it records the
// Group's profile record owed (store.RecordModerationOwedTx) instead, so
// the resume replay or the reconciler's retry pass announces the Group's
// then current document once the Person is back (replayRecordStateTx).
func (r *Reconciler) announceCurrentGroupUpdateTx(ctx context.Context, tx *sql.Tx, community store.HostedCommunity) error {
	inboxes, err := r.followers.AcceptedInboxesTx(ctx, tx, community.DID)
	if err != nil {
		return fmt.Errorf("hostedcommunities: follower inboxes of %s: %w", community.DID, err)
	}
	if len(inboxes) == 0 {
		return nil
	}
	moderator, err := r.serviceModeratorActorID(ctx, community.DID, "Update (owed until the Person exists)")
	if err != nil {
		return err
	}
	if moderator == "" {
		return store.RecordModerationOwedTx(ctx, tx, community.DID, profileRecordURI(community.DID))
	}
	actor, err := r.actors.GetByDID(ctx, community.DID)
	if err != nil {
		return fmt.Errorf("hostedcommunities: read Group actor of %s: %w", community.DID, err)
	}
	announceID, payload, err := buildGroupUpdate(*actor, community, moderator)
	if err != nil {
		return err
	}
	if err := r.groupDeliveries.EnqueueGroupPayload(ctx, tx, community.DID, community.ActorID,
		announceID, ap.TypeAnnounce, payload, inboxes); err != nil {
		return fmt.Errorf("hostedcommunities: enqueue Update of Group %s: %w", community.DID, err)
	}
	return nil
}

// profileRecordURI is the at-uri of a community's profile record, which
// names the Group's owed Update{Group} in hosted_community_moderation_owed.
func profileRecordURI(communityDID string) string {
	return "at://" + communityDID + "/" + profileCollection + "/self"
}

// serviceModeratorActorID is the actor id of the service moderation Person
// (Q1), the moderator every Group lists and the actor of the Group's own
// Update and Delete. Lemmy 0.19 takes a community's Update or Delete only
// from a Person who moderates it, so with the service Person absent (its
// name is taken; see personas.ErrModerationNameTaken) the activity cannot
// be sent: that is logged and "" returned, and the caller sends nothing.
func (r *Reconciler) serviceModeratorActorID(ctx context.Context, communityDID, kind string) (string, error) {
	moderator, err := personas.ServiceModeratorActorID(ctx, r.actors)
	if err != nil {
		return "", fmt.Errorf("hostedcommunities: %w", err)
	}
	if moderator == "" {
		r.logger.Error("hosted community Group "+kind+" not announced: the service moderation Person is absent",
			"community_did", communityDID)
	}
	return moderator, nil
}

// servedFieldsChanged reports whether the profile inputs of
// personas.BuildGroupDocument differ: the name (displayName, falling back to
// name), the description (summary and source), sensitive, icon and image.
func servedFieldsChanged(before, after *store.HostedCommunity) bool {
	if before == nil || after == nil {
		return before != after
	}
	return before.Name != after.Name ||
		before.DisplayName != after.DisplayName ||
		before.Description != after.Description ||
		before.Sensitive != after.Sensitive ||
		before.AvatarURL != after.AvatarURL ||
		before.BannerURL != after.BannerURL
}

// buildGroupUpdate builds the Group's Announce of the service moderation
// Person's (moderatorActorID's) Update of the Group, the shape Lemmy 0.19
// sends a community edit in (see docs/PROTOCOL.md): the Update carries the
// Group's current document exactly as it is served (the raw encoding, so a
// string field stays a string), is addressed to Public with the Group in cc
// and audience, and is wrapped in the Group's Announce to Public with its
// followers in cc. Both ids are on the Group's origin, derived from the
// Group and the row's updated_at, so a replay of the same write re-derives
// the same ids. It returns the Announce's id and encoding.
func buildGroupUpdate(actor store.APActor, community store.HostedCommunity, moderatorActorID string) (string, json.RawMessage, error) {
	groupActorID := community.ActorID
	document, err := json.Marshal(personas.BuildGroupDocument(personas.GroupDocumentInput{Actor: actor, Community: community}))
	if err != nil {
		return "", nil, fmt.Errorf("hostedcommunities: encode Group document of %s: %w", community.DID, err)
	}
	updated := community.UpdatedAt.UTC().Format(time.RFC3339Nano)
	updateID, err := groupActivityID(groupActorID, groupUpdateIDVersionTag, updated)
	if err != nil {
		return "", nil, err
	}
	announceID, err := groupActivityID(groupActorID, groupUpdateAnnounceIDVersionTag, updated)
	if err != nil {
		return "", nil, err
	}
	payload, err := outbound.GroupModeratorAnnounce(groupActorID, announceID, map[string]any{
		"id":       updateID,
		"type":     ap.TypeUpdate,
		"actor":    moderatorActorID,
		"to":       []string{ap.PublicAudience},
		"cc":       []string{groupActorID},
		"audience": groupActorID,
		"object":   json.RawMessage(document),
	})
	return announceID, payload, err
}

// groupActivityID is the id of a Group's own activity: on the Group's
// origin, under /ap/activity/ as the Group's Accepts are, the hex SHA-256 of
// the version tag, the Group's actor id and parts, joined by newlines, so the
// same inputs always derive the same id.
func groupActivityID(groupActorID, versionTag string, parts ...string) (string, error) {
	parsed, err := url.Parse(groupActorID)
	if err != nil || parsed.Scheme == "" || parsed.Host == "" {
		return "", fmt.Errorf("hostedcommunities: Group actor id %q is not an absolute URL", groupActorID)
	}
	preimage := append([]string{versionTag, groupActorID}, parts...)
	digest := sha256.Sum256([]byte(strings.Join(preimage, "\n")))
	return parsed.Scheme + "://" + parsed.Host + "/ap/activity/" + hex.EncodeToString(digest[:]), nil
}
