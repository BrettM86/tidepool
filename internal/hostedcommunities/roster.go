package hostedcommunities

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"tidepool/internal/moderationactor"
	"tidepool/internal/outbound"
	"tidepool/internal/personas"
	"tidepool/internal/store"
)

// Version tags of the preimages of a roster change's activity ids.
const (
	rosterAddIDVersionTag            = "tidepool:group-roster-add:v1"
	rosterAddAnnounceIDVersionTag    = "tidepool:group-roster-add-announce:v1"
	rosterRemoveIDVersionTag         = "tidepool:group-roster-remove:v1"
	rosterRemoveAnnounceIDVersionTag = "tidepool:group-roster-remove-announce:v1"
)

// inCommunityTx runs write in one transaction holding the hosted
// community's row FOR UPDATE, with the row's federation state as it read
// it, and drops the Group's cached serving state once it committed.
func (r *Reconciler) inCommunityTx(ctx context.Context, communityDID string, write func(*sql.Tx, store.FederationState) error) error {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("hostedcommunities: begin roster write of %s: %w", communityDID, err)
	}
	defer func() { _ = tx.Rollback() }()
	state, err := r.communities.GetFederationStateForUpdateTx(ctx, tx, communityDID)
	if err != nil {
		return fmt.Errorf("hostedcommunities: lock hosted community %s: %w", communityDID, err)
	}
	if err := write(tx, state); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("hostedcommunities: commit roster write of %s: %w", communityDID, err)
	}
	r.invalidateGroup(communityDID)
	return nil
}

// recordServedMembers keeps every member the Group's moderators collection
// serves after a mint or reconcile refresh wrote its roster as listed,
// announcing nothing, while the Group has no accepted follower: a later
// follower reads them from the collection. A Group with a follower lists
// nobody here, since its followers learn of a member only from an Add: the
// member's role record event announces it (announceRosterAddTx), even when
// a refresh read the member first. A listing already kept stays, and none
// is dropped, so a refresh that no longer lists a member keeps the Remove
// their role record delete announces.
func (r *Reconciler) recordServedMembers(ctx context.Context, communityDID string) error {
	return r.inCommunityTx(ctx, communityDID, func(tx *sql.Tx, _ store.FederationState) error {
		inboxes, err := r.followers.AcceptedInboxesTx(ctx, tx, communityDID)
		if err != nil {
			return fmt.Errorf("hostedcommunities: follower inboxes of %s: %w", communityDID, err)
		}
		if len(inboxes) > 0 {
			return nil
		}
		return r.moderatorListings.RecordServedMembersTx(ctx, tx, communityDID)
	})
}

// announceRosterAdd is announceRosterAddTx in its own transaction.
func (r *Reconciler) announceRosterAdd(ctx context.Context, operation string, role store.HostedCommunityRole, moderatorDID string) error {
	return r.inCommunityTx(ctx, role.CommunityDID, func(tx *sql.Tx, state store.FederationState) error {
		return r.announceRosterAddTx(ctx, tx, state, operation, role, moderatorDID)
	})
}

// announceRosterAddTx enqueues, on tx, the Group's Announce of an Add of
// role's member to its moderators collection, and keeps the member as
// listed, when the role record brought the member into the collection: the
// collection serves them now (their persona is minted) and no listing is
// kept for the role record. A role record replayed, or rewritten between
// owner and moderator, finds the listing and announces nothing; a create
// whose persona mint failed keeps none, so its retry announces the Add.
// The Add is acted by the record's moderator's persona while that moderator
// may act (moderationactor.Resolve), else by the service Person; with
// neither, nothing is announced or kept and the role record is recorded
// owed (store.RecordModerationOwedTx), so the reconciler's retry pass
// announces the Add once the service Person is back (the rev gate never
// replays the consumed event). A Group that does not federate announces and keeps nothing;
// one with no accepted follower keeps the listing without an Add.
func (r *Reconciler) announceRosterAddTx(ctx context.Context, tx *sql.Tx, state store.FederationState, operation string, role store.HostedCommunityRole, moderatorDID string) error {
	if !state.Federates(r.enabled) {
		return nil
	}
	listing, err := r.moderatorListings.ListingForUpdateTx(ctx, tx, role.RecordURI)
	if err != nil || listing != nil {
		return err
	}
	objectID, err := r.moderatorListings.ServedModeratorActorIDTx(ctx, tx, role.CommunityDID, role.MemberDID)
	if err != nil || objectID == "" {
		return err
	}
	community := state.Community
	listed := store.HostedCommunityModeratorListing{
		RecordURI:    role.RecordURI,
		CommunityDID: community.DID,
		MemberDID:    role.MemberDID,
		ObjectID:     objectID,
	}
	inboxes, err := r.followers.AcceptedInboxesTx(ctx, tx, community.DID)
	if err != nil {
		return fmt.Errorf("hostedcommunities: follower inboxes of %s: %w", community.DID, err)
	}
	if len(inboxes) == 0 {
		_, err := r.moderatorListings.RecordListingTx(ctx, tx, listed)
		return err
	}
	serviceActorID, err := personas.ServiceModeratorActorID(ctx, r.actors)
	if err != nil {
		return fmt.Errorf("hostedcommunities: %w", err)
	}
	actor, err := moderationactor.Resolve(ctx, moderationactor.NewStoreLookup(tx), community.DID,
		operation, moderatorDID, serviceActorID, r.disabledActors)
	if err != nil {
		return err
	}
	if actor.ActorID == "" {
		r.logger.Error("hosted community roster Add not announced: the service moderation Person is absent; recorded owed",
			"community_did", community.DID)
		return store.RecordModerationOwedTx(ctx, tx, community.DID, role.RecordURI)
	}
	listedAt, err := r.moderatorListings.RecordListingTx(ctx, tx, listed)
	if err != nil {
		return err
	}
	// The Add's id derives from the role record and when the member was
	// listed (the database clock), so a member added again after a removal
	// gets a new one even when the record keeps its createdAt.
	at := listedAt.UTC().Format(time.RFC3339Nano)
	addID, err := groupActivityID(community.ActorID, rosterAddIDVersionTag, role.RecordURI, at)
	if err != nil {
		return err
	}
	announceID, err := groupActivityID(community.ActorID, rosterAddAnnounceIDVersionTag, role.RecordURI, at)
	if err != nil {
		return err
	}
	activity, err := outbound.GroupAnnounceAddModerator(outbound.GroupRosterChange{
		GroupActorID: community.ActorID,
		ActorID:      actor.ActorID,
		ObjectID:     objectID,
		ActivityID:   addID,
	}, announceID)
	if err != nil {
		return err
	}
	activity.ObjectATURI = role.RecordURI
	if err := r.groupDeliveries.EnqueueGroupAnnounce(ctx, tx, community.DID, community.ActorID,
		actor.AuthorDID, activity, inboxes); err != nil {
		return fmt.Errorf("hostedcommunities: enqueue Add of %s in Group %s: %w", role.MemberDID, community.DID, err)
	}
	return nil
}

// deleteRole deletes the role stored for recordURI and announces the
// member's Remove (announceRosterRemoveTx). It drops the Group's cached
// moderators collection.
func (r *Reconciler) deleteRole(ctx context.Context, repoDID, recordURI string) error {
	return r.inCommunityTx(ctx, repoDID, func(tx *sql.Tx, state store.FederationState) error {
		if err := r.communities.DeleteRoleByRecordURITx(ctx, tx, repoDID, recordURI); err != nil {
			return err
		}
		return r.announceRosterRemoveTx(ctx, tx, state, recordURI)
	})
}

// announceRosterRemoveTx enqueues, on tx, the Group's Announce of the
// Remove of the member kept as listed for the role record at recordURI
// from its moderators collection, and drops the listing, when one is kept
// and the Group federates. A role record delete names no moderator, so the
// Remove is acted by the service Person. No accepted follower drops the
// listing without a Remove; with the service Person absent the listing
// stays and the role record is recorded owed, so the reconciler's retry
// pass announces the Remove once the service Person is back.
func (r *Reconciler) announceRosterRemoveTx(ctx context.Context, tx *sql.Tx, state store.FederationState, recordURI string) error {
	if !state.Federates(r.enabled) {
		return nil
	}
	listing, err := r.moderatorListings.ListingForUpdateTx(ctx, tx, recordURI)
	if err != nil || listing == nil {
		return err
	}
	community := state.Community
	inboxes, err := r.followers.AcceptedInboxesTx(ctx, tx, community.DID)
	if err != nil {
		return fmt.Errorf("hostedcommunities: follower inboxes of %s: %w", community.DID, err)
	}
	if len(inboxes) > 0 {
		sent, err := r.enqueueRosterRemove(ctx, tx, community, *listing, inboxes)
		if err != nil {
			return err
		}
		if !sent {
			return store.RecordModerationOwedTx(ctx, tx, community.DID, recordURI)
		}
	}
	return r.moderatorListings.DeleteListingTx(ctx, tx, recordURI)
}

// enqueueRosterRemove enqueues, on tx, the Announce of the service Person's
// Remove of listing's member from community's moderators collection. It
// reports false, enqueuing nothing, when the service Person is absent. The
// Remove's id derives from the role record and when the member was listed.
func (r *Reconciler) enqueueRosterRemove(ctx context.Context, tx *sql.Tx, community *store.HostedCommunity, listing store.HostedCommunityModeratorListing, inboxes []string) (bool, error) {
	serviceActorID, err := r.serviceModeratorActorID(ctx, community.DID, "Remove")
	if err != nil || serviceActorID == "" {
		return false, err
	}
	listedAt := listing.CreatedAt.UTC().Format(time.RFC3339Nano)
	removeID, err := groupActivityID(community.ActorID, rosterRemoveIDVersionTag, listing.RecordURI, listedAt)
	if err != nil {
		return false, err
	}
	announceID, err := groupActivityID(community.ActorID, rosterRemoveAnnounceIDVersionTag, listing.RecordURI, listedAt)
	if err != nil {
		return false, err
	}
	activity, err := outbound.GroupAnnounceRemoveModerator(outbound.GroupRosterChange{
		GroupActorID: community.ActorID,
		ActorID:      serviceActorID,
		ObjectID:     listing.ObjectID,
		ActivityID:   removeID,
	}, announceID)
	if err != nil {
		return false, err
	}
	activity.ObjectATURI = listing.RecordURI
	if err := r.groupDeliveries.EnqueueGroupAnnounce(ctx, tx, community.DID, community.ActorID,
		"", activity, inboxes); err != nil {
		return false, fmt.Errorf("hostedcommunities: enqueue Remove of %s in Group %s: %w",
			listing.MemberDID, community.DID, err)
	}
	return true, nil
}
