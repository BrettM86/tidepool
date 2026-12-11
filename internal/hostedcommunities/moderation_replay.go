package hostedcommunities

import (
	"context"
	"database/sql"
	stderrors "errors"
	"fmt"
	"strings"

	"tidepool/internal/errors"
	"tidepool/internal/store"
)

// owedModerationPage is how many Groups RetryOwedModeration reads at once.
const owedModerationPage = 50

// owedModerationSavepoint is the savepoint each owed record replays under.
const owedModerationSavepoint = "owed_moderation_replay"

// RetryOwedModeration replays, each Group in its own transaction, the owed
// ban and role records of every federating Group that holds one
// (replayOwedModerationTx), and the Delete{Group} of every deleted Group
// that still owes it (retryOwedGroupDeletes). Run calls it on every tick,
// so a record owed while its Group kept federating (an Announce nobody
// could act), or one whose Group resumed through a path that runs no resume
// hook, is sent. The failures are returned joined.
func (r *Reconciler) RetryOwedModeration(ctx context.Context) error {
	if r == nil || !r.enabled {
		return nil
	}
	var failures []error
	if err := r.retryOwedGroupDeletes(ctx); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		failures = append(failures, err)
	}
	after := ""
	for {
		groups, err := store.FederatingGroupsWithOwedModeration(ctx, r.db, after, owedModerationPage)
		if err != nil {
			return stderrors.Join(append(failures, err)...)
		}
		for _, did := range groups {
			if err := r.inCommunityTx(ctx, did, func(tx *sql.Tx, _ store.FederationState) error {
				return r.replayOwedModerationTx(ctx, tx, did)
			}); err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				failures = append(failures, fmt.Errorf("community %s: %w", did, err))
			}
		}
		if len(groups) < owedModerationPage {
			return stderrors.Join(failures...)
		}
		after = groups[len(groups)-1]
	}
}

// replayOwedModerationTx sends, on tx, the owed ban and role records of
// groupDID (store.RecordOwedFromCancelledAnnounceTx records a record owed
// when a delivery of its Block, Undo{Block}, Add or Remove Announce is
// cancelled at claim) once the Group federates. For each record, in at-uri
// order, it revives the record's cancelled deliveries to the current
// accepted followers (store.ReviveModerationAnnouncesTx), then sends what
// the record's current state still lacks, as the live paths decide it: a
// ban in force with no Block kept (or a kept Block with another endTime)
// announces its Block, a kept Block whose ban is gone its Undo, a served
// member with no listing an Add by the service Person, a listing whose
// member is no longer served a Remove. Then the record is no longer owed.
//
// It does nothing while the Group does not federate, and keeps every
// record owed while the service moderation Person is absent, since a
// revived delivery nobody can act would be cancelled again. Each record
// replays under its own savepoint: one that fails is logged, rolled back
// alone and stays owed; only a cancelled context or a failed savepoint
// command is returned. Lock order: the hosted community row, the owed rows,
// every roster record's member persona row (ap_actors, FOR SHARE, taken
// before any record replays, as store/outbound_takedowns.go orders persona
// rows before delivery rows), then the records' kept rows and the delivery
// rows.
func (r *Reconciler) replayOwedModerationTx(ctx context.Context, tx *sql.Tx, groupDID string) error {
	if !r.enabled {
		return nil
	}
	state, err := r.communities.GetFederationStateForUpdateTx(ctx, tx, groupDID)
	if errors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if !state.Federates(r.enabled) {
		return nil
	}
	records, err := store.OwedModerationRecordsForUpdateTx(ctx, tx, groupDID)
	if err != nil || len(records) == 0 {
		return err
	}
	serviceActorID, err := r.serviceModeratorActorID(ctx, groupDID, "ban and roster replay")
	if err != nil || serviceActorID == "" {
		return err
	}
	inboxes, err := r.followers.AcceptedInboxesTx(ctx, tx, groupDID)
	if err != nil {
		return fmt.Errorf("hostedcommunities: follower inboxes of %s: %w", groupDID, err)
	}
	// The share locks outlive the savepoints below, so the replay's own
	// read of the persona (replayRecordStateTx) waits on nothing.
	if err := r.lockRosterPersonasTx(ctx, tx, groupDID, records); err != nil {
		return err
	}
	for _, recordURI := range records {
		if err := r.replayIsolatedTx(ctx, tx, groupDID, recordURI, func() error {
			if _, err := store.ReviveModerationAnnouncesTx(ctx, tx, groupDID, recordURI, inboxes, r.now()); err != nil {
				return err
			}
			if err := r.replayRecordStateTx(ctx, tx, state, recordURI); err != nil {
				return err
			}
			return store.DeleteOwedModerationTx(ctx, tx, recordURI)
		}); err != nil {
			return err
		}
	}
	return nil
}

// lockOwedRosterPersonasTx share-locks the member persona row of every
// owed role record of groupDID (lockRosterPersonasTx). The resume hook takes
// it before the fanout resume, whose delivery row locks would otherwise
// precede the replay's persona locks (final review r9 S9). The owed rows are
// read without a lock: the replay locks them afterwards, and a share lock
// taken twice waits on nothing.
func (r *Reconciler) lockOwedRosterPersonasTx(ctx context.Context, tx *sql.Tx, groupDID string) error {
	records, err := store.OwedModerationRecordsTx(ctx, tx, groupDID)
	if err != nil {
		return err
	}
	return r.lockRosterPersonasTx(ctx, tx, groupDID, records)
}

// lockRosterPersonasTx share-locks the member persona row (ap_actors) of
// every role record among records.
func (r *Reconciler) lockRosterPersonasTx(ctx context.Context, tx *sql.Tx, groupDID string, records []string) error {
	for _, recordURI := range records {
		if isRoleRecordURI(groupDID, recordURI) {
			if _, _, err := r.moderatorListings.ServedModeratorByRecordTx(ctx, tx, groupDID, recordURI); err != nil {
				return err
			}
		}
	}
	return nil
}

// replayRecordStateTx sends what the current state of the ban or role
// record at recordURI lacks (replayOwedModerationTx); for the Group's
// profile record, its Update{Group} carrying the current document.
func (r *Reconciler) replayRecordStateTx(ctx context.Context, tx *sql.Tx, state store.FederationState, recordURI string) error {
	if recordURI == profileRecordURI(state.Community.DID) {
		return r.announceCurrentGroupUpdateTx(ctx, tx, *state.Community)
	}
	if !isRoleRecordURI(state.Community.DID, recordURI) {
		ban, err := r.bans.GetByRecordURITx(ctx, tx, recordURI)
		if err != nil {
			return err
		}
		if ban == nil {
			return r.announceUnbanTx(ctx, tx, state, recordURI)
		}
		return r.announceBanTx(ctx, tx, state, operationUpdate, *ban)
	}
	memberDID, objectID, err := r.moderatorListings.ServedModeratorByRecordTx(ctx, tx, state.Community.DID, recordURI)
	if err != nil {
		return err
	}
	if objectID == "" {
		return r.announceRosterRemoveTx(ctx, tx, state, recordURI)
	}
	// The roster mirror keeps no role record's moderator: the replayed Add
	// is the service Person's.
	return r.announceRosterAddTx(ctx, tx, state, operationUpdate, store.HostedCommunityRole{
		CommunityDID: state.Community.DID,
		MemberDID:    memberDID,
		RecordURI:    recordURI,
	}, "")
}

// isRoleRecordURI reports whether recordURI, an owed record of
// communityDID's Group, is a role record: neither the Group's profile record
// nor a ban record.
func isRoleRecordURI(communityDID, recordURI string) bool {
	return recordURI != profileRecordURI(communityDID) && !strings.HasPrefix(recordURI, banRecordURI(communityDID, ""))
}

// replayIsolatedTx runs replay under a savepoint of tx. A failure rolls
// back only replay's writes, is logged with the record, and returns nil:
// the record stays owed for the next pass. A cancelled context and a
// failure of the savepoint commands are returned.
func (r *Reconciler) replayIsolatedTx(ctx context.Context, tx *sql.Tx, groupDID, recordURI string, replay func() error) error {
	if _, err := tx.ExecContext(ctx, "SAVEPOINT "+owedModerationSavepoint); err != nil {
		return fmt.Errorf("savepoint: %w", err)
	}
	if err := replay(); err != nil {
		if ctx.Err() != nil {
			return err
		}
		if _, rollbackErr := tx.ExecContext(ctx, "ROLLBACK TO SAVEPOINT "+owedModerationSavepoint); rollbackErr != nil {
			return fmt.Errorf("roll back to savepoint after %v: %w", err, rollbackErr)
		}
		r.logger.Error("hosted community owed ban or roster Announce failed to replay; still owed",
			"community_did", groupDID, "record_uri", recordURI, "error", err)
	}
	if _, err := tx.ExecContext(ctx, "RELEASE SAVEPOINT "+owedModerationSavepoint); err != nil {
		return fmt.Errorf("release savepoint: %w", err)
	}
	return nil
}
