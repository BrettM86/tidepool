package hostedcommunities

import (
	"context"
	"database/sql"
	"encoding/json"
	stderrors "errors"
	"fmt"

	"tidepool/internal/ap"
	"tidepool/internal/errors"
	"tidepool/internal/outbound"
	"tidepool/internal/store"
)

// Version tags of the preimages of a Delete{Group}'s id and its Announce's.
const (
	groupDeleteIDVersionTag         = "tidepool:group-delete:v1"
	groupDeleteAnnounceIDVersionTag = "tidepool:group-delete-announce:v1"
)

// errNotHosted is markGroupDeleted's answer for a DID with no hosted
// community row: nothing of it is bridged here.
var errNotHosted = stderrors.New("hostedcommunities: not a hosted community")

// markGroupDeleted deletes the hosted community did's Group: Coves deleted
// the community (its profile record was deleted, or community.get answers an
// XRPC NotFound that the community's PDS confirms, see confirmDeletionAtPDS).
// In one transaction it locks the hosted community's row, sets deleted_at
// and, while the switch is on and the Group is minted,
// enqueues the Group's Announce{Delete{Group}} to its accepted followers'
// inboxes. A failed enqueue rolls the deletion back and is returned, so the
// event or the next reconcile retries it. A Group already deleted is left as
// it is and announces nothing more, so a replay sends no second Delete.
//
// The Delete is announced whatever the Group's freeze or removal state:
// deletion is not an edit. Follower rows, the Group's actor and its key are
// kept: peers verify the Announce against the key the Tombstone still
// serves. With the service moderation Person absent the Group is still
// deleted and its Delete is owed: RetryOwedModeration sends it once the
// Person exists (retryOwedGroupDeletes). A community with no row is
// errNotHosted.
func (r *Reconciler) markGroupDeleted(ctx context.Context, did string) error {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("hostedcommunities: begin deletion of %s: %w", did, err)
	}
	defer func() { _ = tx.Rollback() }()

	state, err := r.communities.GetFederationStateForUpdateTx(ctx, tx, did)
	if errors.IsNotFound(err) {
		return errNotHosted
	}
	if err != nil {
		return fmt.Errorf("hostedcommunities: lock hosted community %s: %w", did, err)
	}
	if state.Community.DeletedAt != nil {
		return nil
	}
	if _, err := r.communities.MarkDeletedTx(ctx, tx, did, r.now()); err != nil {
		return err
	}
	if r.enabled && state.GroupMinted {
		if _, err := r.announceGroupDelete(ctx, tx, did, state.Community.ActorID); err != nil {
			return err
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("hostedcommunities: commit deletion of %s: %w", did, err)
	}
	r.invalidateGroup(did)
	// A deleted Group's ban mirror is never read again.
	r.banLoadsMu.Lock()
	delete(r.failedBanLoads, did)
	r.banLoadsMu.Unlock()
	r.logger.Info("hosted community Group deleted", "community_did", did)
	return nil
}

// announceGroupDelete enqueues, on tx, the Group's Announce{Delete{Group}} to
// its accepted followers' inboxes and marks it enqueued
// (store.MarkGroupDeleteEnqueuedTx), reporting whether it did. A Group
// nobody follows enqueues nothing, and neither does one while the service
// moderation Person is absent: its Delete stays owed (retryOwedGroupDeletes).
func (r *Reconciler) announceGroupDelete(ctx context.Context, tx *sql.Tx, did, groupActorID string) (bool, error) {
	inboxes, err := r.followers.AcceptedInboxesTx(ctx, tx, did)
	if err != nil {
		return false, fmt.Errorf("hostedcommunities: follower inboxes of %s: %w", did, err)
	}
	if len(inboxes) == 0 {
		return false, nil
	}
	moderator, err := r.serviceModeratorActorID(ctx, did, "Delete (owed until the Person exists)")
	if err != nil || moderator == "" {
		return false, err
	}
	announceID, payload, err := buildGroupDelete(groupActorID, moderator)
	if err != nil {
		return false, err
	}
	if err := r.groupDeliveries.EnqueueGroupPayload(ctx, tx, did, groupActorID,
		announceID, ap.TypeAnnounce, payload, inboxes); err != nil {
		return false, fmt.Errorf("hostedcommunities: enqueue Delete of Group %s: %w", did, err)
	}
	return true, store.MarkGroupDeleteEnqueuedTx(ctx, tx, did, r.now())
}

// buildGroupDelete builds the Group's Announce of the service moderation
// Person's (moderatorActorID's) Delete of the Group, the shape Lemmy 0.19
// sends a community deletion in (see docs/PROTOCOL.md): the Delete names the
// Group by its id, is addressed to Public with the Group in cc and audience,
// and carries no summary (with one Lemmy reads a removal). Both ids are
// derived from the Group alone: a Group is deleted once. It returns the
// Announce's id and encoding.
func buildGroupDelete(groupActorID, moderatorActorID string) (string, json.RawMessage, error) {
	deleteID, err := groupActivityID(groupActorID, groupDeleteIDVersionTag)
	if err != nil {
		return "", nil, err
	}
	announceID, err := groupActivityID(groupActorID, groupDeleteAnnounceIDVersionTag)
	if err != nil {
		return "", nil, err
	}
	payload, err := outbound.GroupModeratorAnnounce(groupActorID, announceID, map[string]any{
		"id":       deleteID,
		"type":     ap.TypeDelete,
		"actor":    moderatorActorID,
		"to":       []string{ap.PublicAudience},
		"cc":       []string{groupActorID},
		"audience": groupActorID,
		"object":   groupActorID,
	})
	return announceID, payload, err
}

// retryOwedGroupDeletes sends the Delete{Group} each deleted Group still owes
// its followers, reading them a page (owedModerationPage) at a time after
// the last Group of the page before, so Groups whose retry keeps failing do
// not starve those after them: one deleted
// while the service moderation Person was absent (announceGroupDelete), or
// one whose deliveries were cancelled at claim because the switch was off
// by then (store.RecordOwedFromCancelledAnnounceTx clears its enqueued
// mark). Each Group is sent in its own transaction, under its row lock, so
// two passes enqueue one Delete. Nothing is sent while the Person is still
// absent. The failures are returned joined.
func (r *Reconciler) retryOwedGroupDeletes(ctx context.Context) error {
	var failures []error
	after := ""
	for {
		groups, err := store.DeletedGroupsWithFollowers(ctx, r.db, after, owedModerationPage)
		if err != nil {
			return stderrors.Join(append(failures, err)...)
		}
		for _, group := range groups {
			announceID, err := groupActivityID(group.ActorID, groupDeleteAnnounceIDVersionTag)
			if err != nil {
				failures = append(failures, fmt.Errorf("community %s: %w", group.DID, err))
				continue
			}
			if err := r.sendOwedGroupDelete(ctx, group, announceID); err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				failures = append(failures, fmt.Errorf("community %s: %w", group.DID, err))
			}
		}
		if len(groups) < owedModerationPage {
			return stderrors.Join(failures...)
		}
		after = groups[len(groups)-1].DID
	}
}

// sendOwedGroupDelete enqueues group's Delete{Group} (announceID), or, when
// it was enqueued already (its id is derived from the Group alone), revives
// its deliveries cancelled because the Group did not federate
// (store.ReviveGroupNotFederatingTx), and marks it enqueued.
func (r *Reconciler) sendOwedGroupDelete(ctx context.Context, group store.DeletedGroup, announceID string) error {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("hostedcommunities: begin owed Delete of %s: %w", group.DID, err)
	}
	defer func() { _ = tx.Rollback() }()
	state, err := r.communities.GetFederationStateForUpdateTx(ctx, tx, group.DID)
	if err != nil {
		return fmt.Errorf("hostedcommunities: lock hosted community %s: %w", group.DID, err)
	}
	if state.Community.DeletedAt == nil || !state.GroupMinted {
		return nil
	}
	enqueued, err := store.OutboundActivityExistsTx(ctx, tx, announceID)
	if err != nil {
		return err
	}
	if !enqueued {
		if _, err := r.announceGroupDelete(ctx, tx, group.DID, state.Community.ActorID); err != nil {
			return err
		}
	} else {
		inboxes, err := r.followers.AcceptedInboxesTx(ctx, tx, group.DID)
		if err != nil {
			return fmt.Errorf("hostedcommunities: follower inboxes of %s: %w", group.DID, err)
		}
		if err := store.ReviveGroupNotFederatingTx(ctx, tx, announceID, inboxes); err != nil {
			return err
		}
		if err := store.MarkGroupDeleteEnqueuedTx(ctx, tx, group.DID, r.now()); err != nil {
			return err
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("hostedcommunities: commit owed Delete of %s: %w", group.DID, err)
	}
	return nil
}
