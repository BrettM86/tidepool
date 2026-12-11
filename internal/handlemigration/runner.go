// Package handlemigration renames bridged actors from the old handle format
// into the handle zone.
package handlemigration

import (
	"context"
	"database/sql"
	stderrors "errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"tidepool/internal/ap"
	"tidepool/internal/errors"
	"tidepool/internal/identity"
	"tidepool/internal/repo"
	"tidepool/internal/store"
)

const (
	maxReservationAttempts = 5
	finalizeTimeout        = 10 * time.Second
)

// errActorTombstoned stops a PLC update whose actor was tombstoned before the POST.
var errActorTombstoned = stderrors.New("handle migration: actor tombstoned")

// ErrDisplacementFailed is wrapped by a displacement refused because PLC
// already rejected the person's update (plc_rejected) or Tidepool does not
// control its PLC head (plc_not_controlled). Only an explicit community-bare
// run sends such a person another PLC update.
var ErrDisplacementFailed = stderrors.New("handle migration: person displacement failed earlier")

// testHookBeforePersonLock, when set, runs in CommunityBareRollback before
// it takes the displacement mutex for a listed person, so a test can order
// the rollback against a displacement in flight.
var testHookBeforePersonLock func(did string)

// Identity is the PLC side of a rename.
type Identity interface {
	HandleFor(ctx context.Context, actorType store.ActorType, preferredUsername, instance string) (string, error)
	DisplacedPersonHandle(ctx context.Context, did, currentHandle string) (string, error)
	UpdateHandle(ctx context.Context, did, newHandle string, beforeSubmit func(context.Context) error) (identity.HandleUpdateResult, error)
}

// ActorFetcher fetches an actor document through the guarded AP client. A
// redirect off the actor IRI's origin fails the fetch, so a third-party host
// cannot choose the username.
type ActorFetcher interface {
	FetchActorSameAuthority(ctx context.Context, iri string) (*ap.Object, error)
}

// Options configures a Runner. Budget is required: it is the Minter's PLC
// update budget ((*identity.Minter).UpdateBudget, which is the mint budget
// unless a separate one was set), and every POST, retries included, passes it.
type Options struct {
	Actors         store.BridgedActors
	Identity       Identity
	ActorFetcher   ActorFetcher
	BridgeHostname string
	HandleZoneRoot string
	Logger         *slog.Logger
	Budget         *identity.PLCWriteBudget
}

// Runner renames named actors one at a time.
type Runner struct {
	actors         store.BridgedActors
	identity       Identity
	actorFetcher   ActorFetcher
	bridgeHostname string
	handleZoneRoot string
	logger         *slog.Logger
	budget         *identity.PLCWriteBudget
	// displaceMutex serializes person displacements, which both runs and
	// group mints start.
	displaceMutex sync.Mutex
}

// NewRunner builds a Runner.
func NewRunner(opts Options) (*Runner, error) {
	switch {
	case opts.Actors == nil:
		return nil, errors.NewValidationError("actors", "must not be nil")
	case opts.Identity == nil:
		return nil, errors.NewValidationError("identity", "must not be nil")
	case opts.ActorFetcher == nil:
		return nil, errors.NewValidationError("actor_fetcher", "must not be nil")
	case opts.BridgeHostname == "":
		return nil, errors.NewValidationError("bridge_hostname", "must not be empty")
	case opts.HandleZoneRoot == "":
		return nil, errors.NewValidationError("handle_zone_root", "must not be empty")
	case opts.Budget == nil:
		return nil, errors.NewValidationError("budget", "must not be nil")
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	return &Runner{
		actors: opts.Actors, identity: opts.Identity, actorFetcher: opts.ActorFetcher,
		bridgeHostname: opts.BridgeHostname, handleZoneRoot: opts.HandleZoneRoot,
		logger: logger, budget: opts.Budget,
	}, nil
}

// Run processes the named DIDs in order, or all forward candidates when none are named.
func (r *Runner) Run(ctx context.Context, dids []string) error {
	if len(dids) == 0 {
		var err error
		dids, err = r.actors.ListForwardRenameCandidates(ctx, r.bridgeHostname, r.handleZoneRoot)
		if err != nil {
			return fmt.Errorf("list forward rename candidates: %w", err)
		}
	}
	for _, did := range dids {
		if err := ctx.Err(); err != nil {
			return err
		}
		candidate, err := r.actors.IsForwardRenameCandidate(ctx, did, r.bridgeHostname, r.handleZoneRoot)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			r.logger.Error("check rename candidate failed", "did", did, "error", err)
			continue
		}
		if !candidate {
			continue
		}
		actor, err := r.actors.GetByDID(ctx, did)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			r.logger.Error("read rename actor failed", "did", did, "error", err)
			continue
		}
		target := actor.PendingHandle
		if target == "" && actor.PreferredUsername == "" {
			document, fetchErr := r.actorFetcher.FetchActorSameAuthority(ctx, actor.APActorID)
			if ctx.Err() != nil {
				return ctx.Err()
			}
			// Logs never carry document fields or bodies.
			reason := ""
			var loggedErr error
			switch {
			case fetchErr != nil:
				reason = actorFetchFailureReason(fetchErr)
				var validationErr errors.ValidationError
				// A not-an-actor error quotes the document's type, so it is not logged.
				if !stderrors.As(fetchErr, &validationErr) || validationErr.Field != "actor" {
					loggedErr = fetchErr
				}
			case document == nil:
				reason = "actor fetch returned no document"
			case !document.IsActor():
				reason = "actor document is not an actor"
			case document.ID != actor.APActorID:
				reason = "actor document id mismatch"
			case document.PreferredUsername == "":
				reason = "actor document has no preferredUsername"
			case strings.ContainsRune(document.PreferredUsername, 0):
				reason = "actor document has invalid preferredUsername"
			}
			username := ""
			if reason == "" {
				username = document.PreferredUsername
			} else if fetchErr != nil && originGaveNoAnswer(fetchErr) {
				if name, ok := usernameFromActorID(actor.APActorID, actor.Handle); ok {
					// The name comes from the actor URL, so neither is logged.
					r.logger.Warn("rename username taken from actor id", "did", did, "username_source", "actor_id", "reason", reason)
					username = name
					reason = ""
				}
			}
			if reason != "" {
				if loggedErr != nil {
					r.logger.Warn("rename username fetch failed", "did", did, "reason", reason, "error", loggedErr)
				} else {
					r.logger.Warn("rename username fetch failed", "did", did, "reason", reason)
				}
				r.recordError(ctx, did, store.HandleMigrationUsernameUnavailable, reason)
				continue
			}
			if err := r.actors.SetPreferredUsernameByDID(ctx, did, username); err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				r.logger.Error("save rename preferred username failed", "did", did, "error", err)
				continue
			}
			actor.PreferredUsername = username
		}
		reserved := false
		for attempt := 0; attempt < maxReservationAttempts; attempt++ {
			if err := ctx.Err(); err != nil {
				return err
			}
			if target == "" {
				actorURL, parseError := url.Parse(actor.APActorID)
				if parseError != nil || actorURL.Hostname() == "" {
					err = errors.NewValidationError("ap_actor_id", "must have a valid hostname")
					break
				}
				target, err = r.identity.HandleFor(ctx, actor.ActorType, actor.PreferredUsername, actorURL.Hostname())
				var held *identity.HandleHeldByPersonError
				if stderrors.As(err, &held) {
					// The group's bare label is held by a person: move the
					// person to u- first, then build the target again.
					target = ""
					if err = r.displacePerson(ctx, held.PersonDID, held.Handle, displaceOptions{wait: true}); err != nil {
						break
					}
					continue
				}
				if err != nil {
					break
				}
			}
			err = r.actors.SetPendingHandle(ctx, did, target)
			if err == nil {
				reserved = true
				break
			}
			// An actor with a stored target never gets a second one.
			if !errors.IsAlreadyExists(err) || actor.PendingHandle != "" || actor.PreferredUsername == "" {
				break
			}
			// A handle became occupied after the availability check. Rebuild
			// against the committed claims and legacy actor handles.
			target = ""
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if !reserved {
			if err == nil {
				// Every attempt displaced a person and the label was still held.
				err = fmt.Errorf("bare handle still held by a person after %d displacements", maxReservationAttempts)
			}
			if errors.IsValidation(err) {
				r.recordError(ctx, did, store.HandleMigrationHandleInvalid, err.Error())
				continue
			}
			r.logger.Error("reserve rename handle failed", "did", did, "error", err)
			continue
		}
		if err := r.processPLC(ctx, did, target, plcHooks{}, func(ctx context.Context) error {
			return r.finalize(ctx, did, target)
		}); err != nil {
			return err
		}
	}
	return nil
}

// plcHooks are the direction-specific steps of processPLC. The zero value
// suits a rename that finalizes pending_handle.
type plcHooks struct {
	// beforeSubmit runs after any pause and the tombstone check, and before
	// the budget wait of each POST, so a failure charges no token. An error
	// sends no POST and moves on to the next actor.
	beforeSubmit func(context.Context) error
	// notControlled, when set, handles a PLC head Tidepool does not control
	// in place of recording plc_not_controlled.
	notControlled func(context.Context) error
	// rejected, when set, runs when PLC rejects the update, before
	// plc_rejected is recorded.
	rejected func(context.Context) error
	// refuseToWait makes a pause, a PLC 429 or a missing update token stop
	// the update with an error wrapping identity.ErrPLCWritesPaused instead
	// of waiting, for a caller that must not block (a group mint).
	refuseToWait bool
}

// processPLC is common to both directions. finish runs only after PLC is
// confirmed at target.
func (r *Runner) processPLC(ctx context.Context, did, target string, hooks plcHooks, finish func(context.Context) error) error {
	// A PLC rate limit applies to every DID the run would send, so the run
	// pauses and retries this actor instead of moving on.
	var result identity.HandleUpdateResult
	for {
		// This check saves the PLC reads for a tombstoned actor. paceSubmission
		// repeats it before each POST.
		current, err := r.actors.GetByDID(ctx, did)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			r.logger.Error("re-read rename actor failed", "did", did, "error", err)
			return nil
		}
		if current.ConsentState == store.ConsentStateDeleted {
			r.logger.Warn("rename skipped: actor tombstoned before PLC update", "did", did)
			return nil
		}
		// The budget spaces PLC submissions, not actor starts, so a slow actor
		// adds no delay of its own and there is no catch-up burst.
		//
		// The PLC operation cannot be undone and a pause can last an hour, so
		// the tombstone check runs after the pause. A tombstone that lands after
		// the check can still be followed by the POST; FinalizeHandleRename
		// refuses it.
		//
		// The budget wait comes last: the hook's database write can block on a
		// row lock, and a token taken before it would be held past a pause and
		// wasted on a hook failure.
		var pacingErr, beforeSubmitErr, actorReadErr error
		submitted := false
		paceSubmission := func(ctx context.Context) error {
			if err := ctx.Err(); err != nil {
				pacingErr = fmt.Errorf("pace handle migration: %w", err)
				return pacingErr
			}
			// A pause that starts after this check is still refused below:
			// Allow takes no token during a pause.
			if hooks.refuseToWait {
				if r.budget.Paused() {
					pacingErr = fmt.Errorf("pace handle migration: %w", identity.ErrPLCWritesPaused)
					return pacingErr
				}
			} else if err := r.budget.WaitForResume(ctx); err != nil {
				pacingErr = fmt.Errorf("pace handle migration: %w", err)
				return pacingErr
			}
			current, err := r.actors.GetByDID(ctx, did)
			if err != nil {
				if ctx.Err() != nil {
					pacingErr = fmt.Errorf("pace handle migration: %w", err)
					return pacingErr
				}
				actorReadErr = err
				return err
			}
			if current.ConsentState == store.ConsentStateDeleted {
				return errActorTombstoned
			}
			if hooks.beforeSubmit != nil {
				if err := hooks.beforeSubmit(ctx); err != nil {
					beforeSubmitErr = err
					return err
				}
			}
			if hooks.refuseToWait {
				if !r.budget.Allow() {
					pacingErr = fmt.Errorf("pace handle migration: %w", identity.ErrPLCWritesPaused)
					return pacingErr
				}
			} else if err := r.budget.Wait(ctx); err != nil {
				pacingErr = fmt.Errorf("pace handle migration: %w", err)
				return pacingErr
			}
			submitted = true
			return nil
		}
		result, err = r.identity.UpdateHandle(ctx, did, target, paceSubmission)
		if err != nil {
			if stderrors.Is(err, errActorTombstoned) {
				r.logger.Warn("rename skipped: actor tombstoned before PLC update", "did", did)
				return nil
			}
			if actorReadErr != nil {
				r.logger.Error("re-read rename actor failed", "did", did, "error", actorReadErr)
				return nil
			}
			if pacingErr != nil {
				if submitted {
					// An earlier attempt's outcome may be unknown, so this does
					// not claim the POST failed.
					r.logger.Warn("PLC handle update stopped between attempts: the next run reconciles the PLC head", "did", did, "pending_handle", target)
				}
				return pacingErr
			}
			if beforeSubmitErr != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				r.logger.Error("PLC handle update not sent: pre-submit step failed", "did", did, "error", beforeSubmitErr)
				return nil
			}
			if ctx.Err() != nil {
				r.logger.Error("PLC result unknown: handle update cancelled", "did", did, "pending_handle", target)
				return ctx.Err()
			}
			var rateLimited *identity.PLCRateLimitedError
			if stderrors.As(err, &rateLimited) {
				// The 429 can come from a read that runs before paceSubmission,
				// so this wait stops the retry from spinning. Cancellation
				// stops the run with the actor left pending.
				if hooks.refuseToWait {
					return fmt.Errorf("pause handle migration for PLC rate limit: %w", identity.ErrPLCWritesPaused)
				}
				if err := r.budget.WaitForResume(ctx); err != nil {
					return fmt.Errorf("pause handle migration for PLC rate limit: %w", err)
				}
				continue
			}
			if stderrors.Is(err, identity.ErrPLCTransient) {
				r.logger.Error("PLC handle update transient failure", "did", did, "error", err)
			} else {
				r.logger.Error("PLC handle update failed", "did", did, "error", err)
			}
			return nil
		}
		break
	}
	switch result.Outcome {
	case identity.HandleUpdateNotControlled:
		if hooks.notControlled != nil {
			if err := hooks.notControlled(ctx); err != nil {
				r.logger.Error("handle a PLC head Tidepool does not control failed", "did", did, "error", err)
			}
			return nil
		}
		r.recordError(ctx, did, store.HandleMigrationPLCNotControlled, "")
		return nil
	case identity.HandleUpdateRejected:
		if hooks.rejected != nil {
			if err := hooks.rejected(ctx); err != nil {
				r.logger.Error("handle a rejected PLC handle update failed", "did", did, "error", err)
			}
		}
		r.recordError(ctx, did, store.HandleMigrationPLCRejected, result.Message)
		return nil
	case identity.HandleUpdateApplied, identity.HandleUpdateAlreadyApplied:
	default:
		r.logger.Error("PLC handle update returned unknown outcome", "did", did, "outcome", result.Outcome)
		return nil
	}
	if err := finish(ctx); err != nil {
		r.logger.Error("PLC accepted, finalize not committed", "did", did, "target_handle", target, "error", err)
	}
	return nil
}

// actorFetchFailureReason never persists remote-controlled error text, URLs,
// document fields, or response bodies.
func actorFetchFailureReason(err error) string {
	var httpErr ap.HTTPError
	var validationErr errors.ValidationError
	var networkErr net.Error
	switch {
	case stderrors.As(err, &httpErr):
		return fmt.Sprintf("actor fetch failed: HTTP %d", httpErr.StatusCode)
	case stderrors.Is(err, context.DeadlineExceeded):
		return "actor fetch timed out"
	case stderrors.As(err, &networkErr) && networkErr.Timeout():
		return "actor fetch timed out"
	case errors.IsTombstoned(err):
		return "actor document tombstoned"
	case errors.IsNotFound(err):
		// The AP client maps 401 and 403 (secure-mode refusal) to not found.
		return "actor document not found or access refused (HTTP 401/403/404)"
	case stderrors.As(err, &validationErr) && validationErr.Field == "actor":
		return "actor document is not an actor"
	case stderrors.As(err, &validationErr) && validationErr.Field == "url":
		return "actor fetch refused: invalid or disallowed URL"
	case stderrors.As(err, &validationErr) && validationErr.Field == "redirect":
		return "actor fetch refused: redirect left origin or downgraded"
	default:
		return "actor fetch failed"
	}
}

// originGaveNoAnswer reports whether a fetch failed without the origin
// answering about the actor: a timeout, transport error, body cut short,
// HTTP 429 or 5xx, or 401/403/404 (mapped to not found). Every other failure
// is an answer and returns false: a tombstone, a refused fetch, another 4xx,
// or a response that could not be decoded.
func originGaveNoAnswer(err error) bool {
	var httpErr ap.HTTPError
	var validationErr errors.ValidationError
	var networkErr net.Error
	switch {
	// This case must stay before the net.Error check: *url.Error satisfies
	// net.Error, and the egress guard's refusal arrives inside one.
	case errors.IsTombstoned(err), stderrors.As(err, &validationErr):
		return false
	case stderrors.As(err, &httpErr):
		return httpErr.StatusCode == http.StatusTooManyRequests || httpErr.StatusCode >= 500
	default:
		return errors.IsNotFound(err) || stderrors.Is(err, context.DeadlineExceeded) ||
			stderrors.Is(err, io.ErrUnexpectedEOF) || stderrors.As(err, &networkErr)
	}
}

// recordError writes the outcome even if ctx is cancelled: callers record
// after a step has already committed (such as a reservation release), and
// losing the record would leave that outcome unexplained.
func (r *Runner) recordError(ctx context.Context, did string, code store.HandleMigrationErrorCode, message string) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), finalizeTimeout)
	defer cancel()
	if err := r.actors.RecordHandleMigrationError(ctx, did, code, message); err != nil {
		r.logger.Error("record handle migration error failed", "did", did, "code", code, "message", message, "error", err)
	}
}

// finalize commits a PLC-accepted rename even if ctx is cancelled, so a
// restart cannot leave PLC ahead of the database. The commit lock is taken
// before the actor row (repo.LockCommitsTx first), the order a direct Create
// and SetConsentState keep with it.
func (r *Runner) finalize(ctx context.Context, did, target string) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), finalizeTimeout)
	defer cancel()
	_, err := r.actors.FinalizeHandleRename(ctx, did, target, repo.LockCommitsTx,
		func(ctx context.Context, tx *sql.Tx, renamed *store.BridgedActor) error {
			_, err := repo.AppendIdentityEventTx(ctx, tx, did, renamed.Handle)
			return err
		})
	return err
}

func (r *Runner) Rollback(ctx context.Context, dids []string) error {
	if len(dids) == 0 {
		dids = nil
	}
	candidates, err := r.actors.ListRollbackCandidates(ctx, r.bridgeHostname, r.handleZoneRoot, dids)
	if err != nil {
		return fmt.Errorf("list rollback candidates: %w", err)
	}
	bridge := "." + strings.TrimSuffix(strings.ToLower(strings.TrimSpace(r.bridgeHostname)), ".")
	zone := "." + strings.TrimSuffix(strings.ToLower(strings.TrimSpace(r.handleZoneRoot)), ".")
	isNew := func(handle string) bool { return strings.HasSuffix(strings.ToLower(handle), zone) }
	isOld := func(handle string) bool {
		handle = strings.ToLower(handle)
		return strings.HasSuffix(handle, bridge) && !strings.HasSuffix(handle, zone)
	}
	for _, did := range candidates {
		if err := ctx.Err(); err != nil {
			return err
		}
		actor, err := r.actors.GetByDID(ctx, did)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			r.logger.Error("read rollback actor failed", "did", did, "error", err)
			continue
		}
		if actor.ConsentState == store.ConsentStateDeleted {
			continue
		}
		switch {
		case isOld(actor.PendingHandle):
			err = r.finishPending(ctx, did, actor.PendingHandle)
		case isOld(actor.Handle) && isNew(actor.PendingHandle):
			err = r.revertPending(ctx, did, actor.Handle, actor.PendingHandle)
		case actor.PendingHandle == "" && isNew(actor.Handle) && isOld(actor.PreviousHandle):
			err = r.restorePrevious(ctx, did, actor.PreviousHandle)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// finishPending completes a rename whose pending handle is already
// reserved. An error stops the run.
func (r *Runner) finishPending(ctx context.Context, did, pending string) error {
	return r.processPLC(ctx, did, pending, plcHooks{}, func(ctx context.Context) error {
		return r.finalize(ctx, did, pending)
	})
}

// revertPending puts PLC back at handle and abandons pending, for a rename
// a rollback interrupts. An error stops the run.
func (r *Runner) revertPending(ctx context.Context, did, handle, pending string) error {
	abandon := func(ctx context.Context) error { return r.abandon(ctx, did, pending) }
	hooks := plcHooks{
		// Recorded before the POST, so a revert that lands while this
		// attempt fails to abandon still gets its #identity later.
		beforeSubmit: func(ctx context.Context) error {
			return r.actors.MarkPendingRevertSubmitted(ctx, did, pending)
		},
		// Tidepool did not sign a head it does not control, whether or not
		// it lists the pending handle, and cannot revert it, so the database
		// stops claiming it.
		notControlled: abandon,
	}
	return r.processPLC(ctx, did, handle, hooks, abandon)
}

// restorePrevious reserves previous and renames the actor back to it. A
// previous handle another actor holds is recorded as handle_invalid. An
// error stops the run.
func (r *Runner) restorePrevious(ctx context.Context, did, previous string) error {
	if err := r.actors.SetPendingHandle(ctx, did, previous); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		switch {
		case errors.IsAlreadyExists(err):
			r.recordError(ctx, did, store.HandleMigrationHandleInvalid, "previous handle is held by another actor")
		case errors.IsValidation(err):
			r.recordError(ctx, did, store.HandleMigrationHandleInvalid, err.Error())
		default:
			r.logger.Error("reserve rollback handle failed", "did", did, "error", err)
		}
		return nil
	}
	return r.finishPending(ctx, did, previous)
}

// abandon clears a mid-forward pending handle even if ctx is cancelled, so a
// restart cannot leave PLC reverted while N still resolves. The store appends
// #identity only if a revert POST was recorded for this pending handle, so a
// PLC head that never listed N emits nothing. The commit lock is taken before
// the actor row, as in finalize.
func (r *Runner) abandon(ctx context.Context, did, pending string) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), finalizeTimeout)
	defer cancel()
	_, err := r.actors.AbandonPendingHandle(ctx, did, pending, repo.LockCommitsTx,
		func(ctx context.Context, tx *sql.Tx, actor *store.BridgedActor) error {
			_, err := repo.AppendIdentityEventTx(ctx, tx, did, actor.Handle)
			return err
		})
	return err
}
