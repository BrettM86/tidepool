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
// are paused, or no PLC update token is free right now, it returns an error
// wrapping identity.ErrPLCWritesPaused before any PLC request, and the
// caller retries later. Otherwise it behaves as displacePerson.
func (r *Runner) DisplacePerson(ctx context.Context, did, expectedHandle string) error {
	return r.displacePerson(ctx, did, expectedHandle, false)
}

// displacePerson moves the person did, holding expectedHandle, to its u-
// handle. It returns nil when the person no longer holds expectedHandle
// (already displaced) and resumes a stored u- pending handle instead of
// computing a second target. It succeeds only when the person ends at the
// target; a failure the PLC update records (plc_rejected,
// plc_not_controlled) stays recorded and is returned as an error, and a
// rejected update also releases the u- reservation. With wait
// it waits for the displacement mutex and the PLC update budget, as the
// admin runs do; without it, it refuses as DisplacePerson describes.
func (r *Runner) displacePerson(ctx context.Context, did, expectedHandle string, wait bool) error {
	if wait {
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
	target := actor.PendingHandle
	if target != "" && !strings.HasPrefix(target, displacedPrefix) {
		return fmt.Errorf("displace person %s: another rename is pending", did)
	}
	if !wait && !r.budget.Free() {
		return fmt.Errorf("displace person %s: no PLC update token free: %w", did, identity.ErrPLCWritesPaused)
	}
	if target == "" {
		target, err = r.identity.DisplacedPersonHandle(ctx, did, actor.Handle)
		if err != nil {
			if errors.IsValidation(err) {
				r.recordError(ctx, did, store.HandleMigrationHandleInvalid, err.Error())
			}
			return fmt.Errorf("displace person %s: %w", did, err)
		}
		if err := r.actors.SetPendingHandle(ctx, did, target); err != nil {
			return fmt.Errorf("displace person %s: reserve %q: %w", did, target, err)
		}
	}
	hooks := plcHooks{
		// PLC kept the person's head, so the u- reservation is released and
		// the person is left as it was, apart from the recorded error.
		rejected:     func(ctx context.Context) error { return r.abandon(ctx, did, target) },
		refuseToWait: !wait,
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
	if person.PendingHandle != "" && !strings.HasPrefix(person.PendingHandle, displacedPrefix) {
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
		if err := r.displacePerson(ctx, did, actor.Handle, true); err != nil {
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
			if err := r.displacePerson(ctx, holder.DID, target, true); err != nil {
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
		actor, err := r.readCandidate(ctx, did)
		if err != nil {
			return err
		}
		if actor == nil {
			continue
		}
		displaced := strings.HasPrefix(actor.Handle, displacedPrefix)
		// A forward displacement in flight is reverted even when its pending
		// u- handle is also the previous handle (displaced again after an
		// earlier rollback), so it is checked before the finish case.
		switch {
		case !displaced && strings.HasPrefix(actor.PendingHandle, displacedPrefix):
			err = r.revertPending(ctx, did, actor.Handle, actor.PendingHandle)
		case displaced && actor.PendingHandle != "" && actor.PendingHandle == actor.PreviousHandle && r.inHandleZone(actor.PendingHandle):
			err = r.finishPending(ctx, did, actor.PendingHandle)
		case displaced && actor.PendingHandle == "" && actor.PreviousHandle != "":
			err = r.restorePrevious(ctx, did, actor.PreviousHandle)
		}
		if err != nil {
			return err
		}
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
