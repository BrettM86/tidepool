package handlemigration

import (
	"context"
	"fmt"
	"strings"

	"tidepool/internal/errors"
	"tidepool/internal/identity"
	"tidepool/internal/store"
)

// communityPrefix is the user-label prefix of a community's legacy handle.
const communityPrefix = "c-"

// displacedPrefix is the user-label prefix of a person moved off a
// community's bare label.
const displacedPrefix = "u-"

// personNotDisplaced is the handle_invalid message of a group whose bare
// label a person holds that the run failed to displace.
const personNotDisplaced = "person holding the bare handle was not displaced"

// CommunityBarePlan is what a community-bare run would rename, in run order.
type CommunityBarePlan struct {
	Persons []PlannedRename
	Groups  []PlannedRename
}

// PlannedRename is one actor a community-bare run would rename. Displaces is
// the DID of the person a group's rename would move first, if any.
type PlannedRename struct {
	DID       string
	Handle    string
	Target    string
	Displaces string
}

// DisplacePerson moves the person did, holding expectedHandle, to its u-
// handle so a community can take expectedHandle. It is the group mint's
// entry and never waits: when another displacement is running, PLC writes
// are paused, or no PLC update token is free, it returns an error wrapping
// identity.ErrPLCWritesPaused before any PLC write, and the caller retries
// later. PLC reads can already have run by then, and a stored u-
// reservation is kept for a later attempt to resume. A person whose PLC
// update failed earlier (plc_rejected, plc_not_controlled) is refused with
// an error wrapping ErrDisplacementFailed and sent nothing. Otherwise it
// behaves as displacePerson.
func (r *Runner) DisplacePerson(ctx context.Context, did, expectedHandle string) error {
	return r.displacePerson(ctx, did, expectedHandle, displaceOptions{})
}

// displaceOptions are how a caller of displacePerson runs it.
type displaceOptions struct {
	// wait waits for the displacement mutex and the PLC update budget, as
	// the admin runs do; without it, displacePerson refuses as
	// DisplacePerson describes.
	wait bool
	// retryRecordedFailure sends a person whose PLC update failed earlier
	// (plc_rejected, plc_not_controlled) another one. Only the explicit
	// community-bare run sets it.
	retryRecordedFailure bool
}

// displacePerson moves the person did, holding expectedHandle, to its u-
// handle. It returns nil when the person no longer holds expectedHandle
// (already displaced) and resumes a stored u- pending handle instead of
// computing a second target. It succeeds only when the person ends at the
// target; a failure the PLC update records (plc_rejected,
// plc_not_controlled) stays recorded, releases the u- reservation, and is
// returned as an error. Without options.retryRecordedFailure, a person with
// such a failure recorded is refused with ErrDisplacementFailed before any
// PLC request.
func (r *Runner) displacePerson(ctx context.Context, did, expectedHandle string, options displaceOptions) error {
	if options.wait {
		r.displaceMutex.Lock()
	} else if !r.displaceMutex.TryLock() {
		return fmt.Errorf("displace person %s: another displacement is running: %w", did, identity.ErrPLCWritesPaused)
	}
	defer r.displaceMutex.Unlock()
	actor, err := r.actors.GetByDID(ctx, did)
	if err != nil {
		return fmt.Errorf("displace person %s: read actor: %w", did, err)
	}
	if actor.Handle != expectedHandle {
		return nil
	}
	if actor.ActorType != store.ActorTypePerson {
		return errors.NewValidationError("actor_type", fmt.Sprintf("actor %s is not a person", did))
	}
	if !options.retryRecordedFailure && (actor.HandleMigrationError == store.HandleMigrationPLCRejected ||
		actor.HandleMigrationError == store.HandleMigrationPLCNotControlled) {
		return fmt.Errorf("displace person %s: %s recorded: %w", did, actor.HandleMigrationError, ErrDisplacementFailed)
	}
	target := actor.PendingHandle
	if target != "" && !r.isDisplacedHandle(target) {
		return fmt.Errorf("displace person %s: another rename is pending", did)
	}
	if !options.wait && !r.budget.Free() {
		return fmt.Errorf("displace person %s: no PLC update token free: %w", did, identity.ErrPLCWritesPaused)
	}
	if target == "" {
		if target, err = r.reserveDisplacedHandle(ctx, did, actor.Handle); err != nil {
			if errors.IsValidation(err) {
				r.recordError(ctx, did, store.HandleMigrationHandleInvalid, err.Error())
			}
			return fmt.Errorf("displace person %s: %w", did, err)
		}
	}
	// PLC kept the person's head, so the u- reservation is released and the
	// person is left as it was, apart from the recorded error.
	release := func(ctx context.Context) error { return r.abandon(ctx, did, target) }
	hooks := plcHooks{
		rejected: release,
		// Replaces the default recording, so it records the error itself.
		notControlled: func(ctx context.Context) error {
			releaseErr := release(ctx)
			r.recordError(ctx, did, store.HandleMigrationPLCNotControlled, "")
			return releaseErr
		},
		refuseToWait: !options.wait,
	}
	if err := r.processPLC(ctx, did, target, hooks, func(ctx context.Context) error {
		return r.finalize(ctx, did, target)
	}); err != nil {
		return err
	}
	current, err := r.actors.GetByDID(ctx, did)
	if err != nil {
		return fmt.Errorf("displace person %s: re-read actor: %w", did, err)
	}
	if current.Handle != target {
		return fmt.Errorf("displace person %s: handle was not renamed to %q", did, target)
	}
	return nil
}

// reserveDisplacedHandle computes the person's u- handle and reserves it as
// its pending handle, computing it again when another actor claims it
// first, up to maxReservationAttempts times.
func (r *Runner) reserveDisplacedHandle(ctx context.Context, did, handle string) (string, error) {
	var err error
	for attempt := 0; attempt < maxReservationAttempts; attempt++ {
		var target string
		target, err = r.identity.DisplacedPersonHandle(ctx, did, handle)
		if err != nil {
			return "", err
		}
		err = r.actors.SetPendingHandle(ctx, did, target)
		if err == nil {
			return target, nil
		}
		if !errors.IsAlreadyExists(err) {
			return "", fmt.Errorf("reserve %q: %w", target, err)
		}
	}
	return "", fmt.Errorf("reserve u- handle: still taken after %d attempts: %w", maxReservationAttempts, err)
}

// isDisplacedHandle reports whether handle is a person's u- handle under the
// handle zone, the target of a displacement.
func (r *Runner) isDisplacedHandle(handle string) bool {
	return strings.HasPrefix(handle, displacedPrefix) && r.inHandleZone(handle)
}

// bareLabelBlock says why a community-bare run must leave a group at c-L
// rather than move holder, which holds the group's bare label L, out of the
// way; empty when holder is a person the run can displace. The run and the
// dry run share it so they agree on which groups are renamed.
func (r *Runner) bareLabelBlock(ctx context.Context, holder *store.HandleHolder) (string, error) {
	switch {
	case holder.ActorType != store.ActorTypePerson:
		return "bare handle is held by another community", nil
	case holder.Deleted:
		return "bare handle is held by a deleted person", nil
	case holder.Pending:
		return "bare handle is held as a person's pending handle", nil
	}
	person, err := r.actors.GetByDID(ctx, holder.DID)
	if err != nil {
		return "", fmt.Errorf("read person holding the bare handle: %w", err)
	}
	if person.PendingHandle != "" && !r.isDisplacedHandle(person.PendingHandle) {
		return "person holding the bare handle has another rename pending", nil
	}
	return "", nil
}

// CommunityBare moves every clashing person to its u- handle, then every
// c- community to its bare label, limited to dids when any are named. A
// community whose bare label a person still holds displaces that person
// first. One whose bare label is blocked (bareLabelBlock), or held by a
// person whose displacement failed in this run, is recorded as
// handle_invalid and keeps its c- handle; a failed person is not sent a
// second PLC write.
func (r *Runner) CommunityBare(ctx context.Context, dids []string) error {
	// The explicit run waits, and retries a person whose PLC update failed.
	communityBareDisplace := displaceOptions{wait: true, retryRecordedFailure: true}
	if len(dids) == 0 {
		dids = nil
	}
	persons, err := r.actors.ListCommunityBareCandidates(ctx, store.CommunityBarePersons, r.bridgeHostname, r.handleZoneRoot, dids)
	if err != nil {
		return fmt.Errorf("list community-bare persons: %w", err)
	}
	// notDisplaced are the persons whose displacement failed in this run;
	// a group whose bare label one holds is not sent a second PLC write.
	notDisplaced := map[string]bool{}
	for _, did := range persons {
		actor, err := r.readCandidate(ctx, did)
		if err != nil {
			return err
		}
		if actor == nil {
			continue
		}
		if err := r.displacePerson(ctx, did, actor.Handle, communityBareDisplace); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			notDisplaced[did] = true
			r.logger.Warn("community-bare: person not displaced", "did", did, "error", err)
		}
	}

	groups, err := r.actors.ListCommunityBareCandidates(ctx, store.CommunityBareGroups, r.bridgeHostname, r.handleZoneRoot, dids)
	if err != nil {
		return fmt.Errorf("list community-bare groups: %w", err)
	}
	for _, did := range groups {
		actor, err := r.readCandidate(ctx, did)
		if err != nil {
			return err
		}
		if actor == nil {
			continue
		}
		if actor.PendingHandle != "" {
			if err := r.finishPending(ctx, did, actor.PendingHandle); err != nil {
				return err
			}
			continue
		}
		target := strings.TrimPrefix(actor.Handle, communityPrefix)
		holder, err := r.actors.HandleHolder(ctx, target)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			r.logger.Error("community-bare: look up bare handle holder failed", "did", did, "error", err)
			continue
		}
		if holder != nil && holder.DID != did {
			reason, err := r.bareLabelBlock(ctx, holder)
			if err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				r.logger.Error("community-bare: check bare handle holder failed", "did", did, "error", err)
				continue
			}
			if reason != "" {
				r.recordError(ctx, did, store.HandleMigrationHandleInvalid, reason)
				continue
			}
			if notDisplaced[holder.DID] {
				r.recordError(ctx, did, store.HandleMigrationHandleInvalid, personNotDisplaced)
				continue
			}
			if err := r.displacePerson(ctx, holder.DID, target, communityBareDisplace); err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				notDisplaced[holder.DID] = true
				r.logger.Warn("community-bare: person holding the bare handle not displaced",
					"did", did, "person_did", holder.DID, "error", err)
				r.recordError(ctx, did, store.HandleMigrationHandleInvalid, personNotDisplaced)
				continue
			}
		}
		if err := r.actors.SetPendingHandle(ctx, did, target); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			switch {
			case errors.IsAlreadyExists(err):
				r.recordError(ctx, did, store.HandleMigrationHandleInvalid, "bare handle is held by another actor")
			case errors.IsValidation(err):
				r.recordError(ctx, did, store.HandleMigrationHandleInvalid, err.Error())
			default:
				r.logger.Error("community-bare: reserve bare handle failed", "did", did, "error", err)
			}
			continue
		}
		if err := r.finishPending(ctx, did, target); err != nil {
			return err
		}
	}
	return nil
}

// CommunityBareRollback returns communities renamed by community-bare to
// their c- handle, then displaced persons to their previous handle, and
// finishes or reverts renames either run left in flight. A person displaced
// at a community's mint (the community never held a c- handle) keeps its u-
// handle, because its previous handle stays held.
func (r *Runner) CommunityBareRollback(ctx context.Context, dids []string) error {
	if len(dids) == 0 {
		dids = nil
	}
	groups, err := r.actors.ListCommunityBareCandidates(ctx, store.CommunityBareRollbackGroups, r.bridgeHostname, r.handleZoneRoot, dids)
	if err != nil {
		return fmt.Errorf("list community-bare rollback groups: %w", err)
	}
	for _, did := range groups {
		actor, err := r.readCandidate(ctx, did)
		if err != nil {
			return err
		}
		if actor == nil {
			continue
		}
		switch {
		case actor.PendingHandle == communityPrefix+actor.Handle:
			err = r.finishPending(ctx, did, actor.PendingHandle)
		case actor.PendingHandle != "" && actor.Handle == communityPrefix+actor.PendingHandle:
			err = r.revertPending(ctx, did, actor.Handle, actor.PendingHandle)
		case actor.PendingHandle == "" && actor.PreviousHandle == communityPrefix+actor.Handle:
			err = r.restorePrevious(ctx, did, actor.PreviousHandle)
		}
		if err != nil {
			return err
		}
	}

	// Listed after the groups gave their labels back.
	persons, err := r.actors.ListCommunityBareCandidates(ctx, store.CommunityBareRollbackPersons, r.bridgeHostname, r.handleZoneRoot, dids)
	if err != nil {
		return fmt.Errorf("list community-bare rollback persons: %w", err)
	}
	for _, did := range persons {
		if err := r.rollbackPerson(ctx, did); err != nil {
			return err
		}
	}
	return nil
}

// rollbackPerson returns one listed person from its u- handle, or finishes
// or reverts its rename in flight. It holds the displacement mutex and
// re-reads the person under it, so a displacement in flight lands first and
// PLC and the database agree. An error stops the run.
func (r *Runner) rollbackPerson(ctx context.Context, did string) error {
	if testHookBeforePersonLock != nil {
		testHookBeforePersonLock(did)
	}
	r.displaceMutex.Lock()
	defer r.displaceMutex.Unlock()
	actor, err := r.readCandidate(ctx, did)
	if err != nil || actor == nil {
		return err
	}
	displaced := r.isDisplacedHandle(actor.Handle)
	// A forward displacement in flight is reverted even when its pending u-
	// handle is also the previous handle (displaced again after an earlier
	// rollback), so it is checked before the finish case.
	switch {
	case !displaced && r.isDisplacedHandle(actor.PendingHandle):
		return r.revertPending(ctx, did, actor.Handle, actor.PendingHandle)
	case displaced && actor.PendingHandle != "" && actor.PendingHandle == actor.PreviousHandle && r.inHandleZone(actor.PendingHandle):
		return r.finishPending(ctx, did, actor.PendingHandle)
	case displaced && actor.PendingHandle == "" && actor.PreviousHandle != "":
		return r.restorePrevious(ctx, did, actor.PreviousHandle)
	}
	return nil
}

// CommunityBarePlan lists what a community-bare run would rename, without
// writing anything. A community the run would leave at c- (bareLabelBlock)
// is left out. A displacement that fails during the run cannot be foreseen,
// so its community is still listed.
func (r *Runner) CommunityBarePlan(ctx context.Context, dids []string) (CommunityBarePlan, error) {
	if len(dids) == 0 {
		dids = nil
	}
	plan := CommunityBarePlan{Persons: []PlannedRename{}, Groups: []PlannedRename{}}
	persons, err := r.actors.ListCommunityBareCandidates(ctx, store.CommunityBarePersons, r.bridgeHostname, r.handleZoneRoot, dids)
	if err != nil {
		return CommunityBarePlan{}, fmt.Errorf("list community-bare persons: %w", err)
	}
	for _, did := range persons {
		actor, err := r.actors.GetByDID(ctx, did)
		if err != nil {
			return CommunityBarePlan{}, fmt.Errorf("read community-bare person %s: %w", did, err)
		}
		target := actor.PendingHandle
		if target == "" {
			target, err = r.identity.DisplacedPersonHandle(ctx, did, actor.Handle)
			if errors.IsValidation(err) {
				continue
			}
			if err != nil {
				return CommunityBarePlan{}, fmt.Errorf("plan community-bare person %s: %w", did, err)
			}
		}
		plan.Persons = append(plan.Persons, PlannedRename{DID: did, Handle: actor.Handle, Target: target})
	}
	groups, err := r.actors.ListCommunityBareCandidates(ctx, store.CommunityBareGroups, r.bridgeHostname, r.handleZoneRoot, dids)
	if err != nil {
		return CommunityBarePlan{}, fmt.Errorf("list community-bare groups: %w", err)
	}
	for _, did := range groups {
		actor, err := r.actors.GetByDID(ctx, did)
		if err != nil {
			return CommunityBarePlan{}, fmt.Errorf("read community-bare group %s: %w", did, err)
		}
		planned := PlannedRename{DID: did, Handle: actor.Handle, Target: actor.PendingHandle}
		if planned.Target == "" {
			planned.Target = strings.TrimPrefix(actor.Handle, communityPrefix)
			holder, err := r.actors.HandleHolder(ctx, planned.Target)
			if err != nil {
				return CommunityBarePlan{}, fmt.Errorf("plan community-bare group %s: %w", did, err)
			}
			if holder != nil && holder.DID != did {
				reason, err := r.bareLabelBlock(ctx, holder)
				if err != nil {
					return CommunityBarePlan{}, fmt.Errorf("plan community-bare group %s: %w", did, err)
				}
				if reason != "" {
					continue
				}
				planned.Displaces = holder.DID
			}
		}
		plan.Groups = append(plan.Groups, planned)
	}
	return plan, nil
}

// inHandleZone reports whether handle is a new-format handle, under the
// handle zone root.
func (r *Runner) inHandleZone(handle string) bool {
	zone := "." + strings.TrimSuffix(strings.ToLower(strings.TrimSpace(r.handleZoneRoot)), ".")
	return strings.HasSuffix(strings.ToLower(handle), zone)
}

// readCandidate reads a listed actor for a run. It returns nil, nil for an
// actor to skip (tombstoned, or unreadable and logged) and an error only
// when the run must stop.
func (r *Runner) readCandidate(ctx context.Context, did string) (*store.BridgedActor, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	actor, err := r.actors.GetByDID(ctx, did)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		r.logger.Error("read community-bare actor failed", "did", did, "error", err)
		return nil, nil
	}
	if actor.ConsentState == store.ConsentStateDeleted {
		return nil, nil
	}
	return actor, nil
}
