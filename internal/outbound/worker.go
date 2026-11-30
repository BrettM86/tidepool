package outbound

import (
	"context"
	"database/sql"
	"encoding/json"
	stderrors "errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"tidepool/internal/ap"
	"tidepool/internal/errors"
	"tidepool/internal/identity"
	"tidepool/internal/store"
)

// DefaultLease bounds a delivery claim: long enough for a POST + retries, short
// enough that a crashed worker's delivery is re-claimable.
const DefaultLease = 2 * time.Minute

// WorkerOptions configures a Worker.
type WorkerOptions struct {
	// DB is the bridge database.
	DB *sql.DB
	// Activities / Deliveries are the split queue. Optional: nil from DB.
	Activities store.OutboundActivities
	Deliveries store.OutboundDeliveries
	// Objects gates causally (a bridge-origin parent must be accepted before
	// its child delivers) and is stamped accepted on delivery success. Optional.
	Objects store.OutboundObjects
	// Actors is the consent recheck at claim time: a disabled/paused actor's
	// create/update is cancelled, not delivered (delete/undo are exempt).
	// Optional: nil from DB.
	Actors store.APActors
	// Prefs is the federation opt-out half of the consent recheck (enabled=false
	// → an outward delivery is cancelled). Optional: nil from DB.
	Prefs store.FederationPrefs
	// Votes receives the delivery-success callbacks (decision 16): a Like/Dislike
	// success flips delivered_state; an Undo success clears the row. Optional:
	// nil from DB.
	Votes store.OutboundVotes
	// Signers yields the per-actor Signer each delivery is signed with.
	Signers SignerProvider
	// Inboxes re-resolves a rotated inbox once before poisoning.
	Inboxes InboxResolver
	// Sender POSTs the signed activity. *ap.Client satisfies it.
	Sender ActivitySender
	// Switches are the outbound kill switches + dry-run (decision 19). Nil means
	// AllowAll (everything enabled, no dry-run).
	Switches Switches
	// MaxAttempts caps delivery attempts before a retryable failure poisons.
	// Zero uses DefaultMaxDeliveryAttempts.
	MaxAttempts int
	// BackoffBase is the first retry-backoff step (doubles per attempt). Zero
	// uses DefaultBackoffBase; tests compress it.
	BackoffBase time.Duration
	// CausalWaitBudget is the WALL-CLOCK deadline a reply waits for its
	// bridge-origin parent to be accepted before poisoning parent_unaccepted.
	// It is measured from the delivery's creation, NOT its attempt count — a
	// causal wait must not consume the delivery-failure retry budget (a parent
	// legitimately takes minutes to be admitted). Zero uses
	// DefaultCausalWaitBudget.
	CausalWaitBudget time.Duration
	// Lease overrides DefaultLease.
	Lease time.Duration
	// Logger receives per-delivery outcomes. Nil uses slog.Default().
	Logger *slog.Logger
	// MediaBaseURL is COVES_MEDIA_BASE_URL. When set, the first delivery of a
	// Create/Update carrying image URLs under it waits until they are served
	// (see MediaGate). Empty turns the media gate off.
	MediaBaseURL string
	// MediaProbeClient is the guarded client (ap.NewGuardedHTTPClient) the
	// gate HEADs image URLs with; redirects are never followed. Required when
	// MediaBaseURL is set.
	MediaProbeClient *http.Client
	// MediaParkDelay is how long a media-held delivery waits before probing
	// again. Zero uses DefaultMediaParkDelay.
	MediaParkDelay time.Duration
	// MediaWaitBudget is the wall-clock window, from the delivery's creation,
	// the gate holds it before delivering anyway. Zero uses
	// DefaultMediaWaitBudget.
	MediaWaitBudget time.Duration
}

// Delivery retry bounds.
const (
	// DefaultMaxDeliveryAttempts caps attempts before a retryable failure
	// (transport/5xx/429) or an unaccepted parent poisons.
	DefaultMaxDeliveryAttempts = 8
	// DefaultBackoffBase is the first retry step; it doubles per attempt,
	// capped at one hour.
	DefaultBackoffBase = 30 * time.Second
	// DefaultCausalWaitBudget is the wall-clock window a reply waits for its
	// bridge-origin parent to be accepted before poisoning parent_unaccepted.
	DefaultCausalWaitBudget = 6 * time.Hour
)

// Worker claims one delivery at a time and carries it to a terminal state. It
// is the at-least-once engine: a crash between POST and MarkDelivered redelivers
// (Lemmy dedupes on our stable activity id, and its dedupe answer after an
// unanswered POST is classified DELIVERED, not poisoned: see dedupeVerdictFor).
type Worker struct {
	db               *sql.DB
	activities       store.OutboundActivities
	deliveries       store.OutboundDeliveries
	objects          store.OutboundObjects
	actors           store.APActors
	prefs            store.FederationPrefs
	votes            store.OutboundVotes
	takedowns        store.OutboundTakedowns
	signers          SignerProvider
	inboxes          InboxResolver
	sender           ActivitySender
	switches         Switches
	maxAttempts      int
	backoffBase      time.Duration
	causalWaitBudget time.Duration
	lease            time.Duration
	// mediaGate holds a first delivery until its images are served. Nil when
	// WorkerOptions.MediaBaseURL is empty.
	mediaGate *MediaGate
	logger    *slog.Logger
	// beforeTakedownHold, when set, runs after holdIfTakenDown's autocommit
	// pre-check finds a blocker and before the decision under the subject
	// locks. Tests only: it commits a restore inside that window.
	beforeTakedownHold func()
	// beforeAcceptedStamp, when set, runs in stampAccepted after the first
	// takedown check finds the object not taken down and before the plain
	// accepted_at stamp. Tests only: it commits a takedown inside that window.
	beforeAcceptedStamp func()
}

// NewWorker wires a Worker.
func NewWorker(opts WorkerOptions) (*Worker, error) {
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	lease := opts.Lease
	if lease <= 0 {
		lease = DefaultLease
	}
	activities := opts.Activities
	if activities == nil {
		activities = store.NewOutboundActivities(opts.DB)
	}
	deliveries := opts.Deliveries
	if deliveries == nil {
		deliveries = store.NewOutboundDeliveries(opts.DB)
	}
	objects := opts.Objects
	if objects == nil {
		objects = store.NewOutboundObjects(opts.DB)
	}
	prefs := opts.Prefs
	if prefs == nil {
		prefs = store.NewFederationPrefs(opts.DB)
	}
	votes := opts.Votes
	if votes == nil {
		votes = store.NewOutboundVotes(opts.DB)
	}
	switches := opts.Switches
	if switches == nil {
		switches = AllowAll{}
	}
	maxAttempts := opts.MaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = DefaultMaxDeliveryAttempts
	}
	backoffBase := opts.BackoffBase
	if backoffBase <= 0 {
		backoffBase = DefaultBackoffBase
	}
	causalWaitBudget := opts.CausalWaitBudget
	if causalWaitBudget <= 0 {
		causalWaitBudget = DefaultCausalWaitBudget
	}
	var mediaGate *MediaGate
	if opts.MediaBaseURL != "" {
		if opts.MediaProbeClient == nil {
			return nil, errors.NewValidationError("mediaProbeClient", "must not be nil when a media base URL is set")
		}
		parkDelay := opts.MediaParkDelay
		if parkDelay <= 0 {
			parkDelay = DefaultMediaParkDelay
		}
		budget := opts.MediaWaitBudget
		if budget <= 0 {
			budget = DefaultMediaWaitBudget
		}
		mediaGate = &MediaGate{
			BaseURL:      opts.MediaBaseURL,
			Prober:       newHTTPMediaProber(opts.MediaProbeClient),
			ParkDelay:    parkDelay,
			Budget:       budget,
			ProbeTimeout: DefaultMediaProbeTimeout,
		}
	}
	return &Worker{
		db:               opts.DB,
		activities:       activities,
		deliveries:       deliveries,
		objects:          objects,
		actors:           opts.Actors,
		prefs:            prefs,
		votes:            votes,
		takedowns:        store.NewOutboundTakedowns(opts.DB),
		signers:          opts.Signers,
		inboxes:          opts.Inboxes,
		sender:           opts.Sender,
		switches:         switches,
		maxAttempts:      maxAttempts,
		backoffBase:      backoffBase,
		causalWaitBudget: causalWaitBudget,
		lease:            lease,
		mediaGate:        mediaGate,
		logger:           logger,
	}, nil
}

// Run drives DeliverNext in a loop until ctx is cancelled, sleeping idle when
// the queue drains. A per-delivery error is logged and the loop continues — one
// bad delivery must not stop the pipe.
func (w *Worker) Run(ctx context.Context, idle time.Duration) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		worked, err := w.DeliverNext(ctx)
		if err != nil {
			w.logger.Error("outbound delivery failed", "error", err)
		}
		if !worked {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(idle):
			}
		}
	}
}

// DeliverNext claims one processable delivery and carries it to a terminal
// state (delivered / poisoned / cancelled), parks it (kill switch / dry-run /
// causal wait), or reschedules it. It returns worked=true when a delivery was
// claimed and handled, worked=false (nil error) when the queue held nothing
// claimable. Only an infrastructure failure returns a non-nil error; every
// normal delivery outcome is a handled success.
func (w *Worker) DeliverNext(ctx context.Context) (worked bool, err error) {
	delivery, err := w.deliveries.ClaimNext(ctx, w.lease)
	if err != nil {
		if errors.IsNotFound(err) {
			return false, nil // empty queue
		}
		return false, fmt.Errorf("claim next delivery: %w", err)
	}
	if err := w.handle(ctx, delivery); err != nil {
		return true, err
	}
	return true, nil
}

// handle carries one claimed delivery to its outcome under its fencing token.
func (w *Worker) handle(ctx context.Context, delivery *store.OutboundDelivery) error {
	activity, err := w.activities.Get(ctx, delivery.ActivityID)
	if err != nil {
		return fmt.Errorf("load activity %s: %w", delivery.ActivityID, err)
	}

	// A delivery the peer ALREADY ACCEPTED, held because its local settlement
	// failed, resumes at the settlement — never at the wire. Re-POSTing would
	// re-send an activity the peer holds, and every gate below decides whether
	// to SEND: the kill switch, the causal wait and the consent recheck are all
	// answers to "should this go out?", asked after it already has. Cancelling
	// it here would strand the ledger it was held to settle.
	//
	// A row held after a dedupe answer read delivered carries that 400 and the
	// peer's dedupe body (see duplicateDelivered), and resumes through the same
	// dedupe mark so it ends labelled duplicate with the body kept. The verdict
	// was already reached on the wire; it is not re-derived from the history.
	if delivery.LastErrorClass == deliveryLedgerUnsettled {
		status := statusOf(delivery)
		if status == http.StatusBadRequest && isLemmyDedupeBody(delivery.ResponseExcerpt) {
			return w.duplicateDelivered(ctx, delivery, activity,
				ap.HTTPError{URL: delivery.TargetInbox, StatusCode: status, Body: delivery.ResponseExcerpt})
		}
		return w.deliverSuccess(ctx, delivery, activity, status)
	}
	// Likewise a vote Undo the peer already REFUSED terminally, held because
	// the local row delete failed, resumes at that delete, and a Like/Dislike
	// the peer refused (vote_not_allowed), held from the answer until its
	// poison lands, resumes at the vote row's refused mark. A held Like must
	// never reach rejectVoteUndo, whose voteCallback would flip it to
	// delivered.
	if delivery.LastErrorClass == store.DeliveryHeldForRefusalSettlement {
		he := ap.HTTPError{URL: delivery.TargetInbox, StatusCode: statusOf(delivery), Body: delivery.ResponseExcerpt}
		if isVote(activity) {
			return w.refuseVote(ctx, delivery, activity, he)
		}
		return w.rejectVoteUndo(ctx, delivery, activity, he)
	}

	// Kill switch (decision 19): an operator block PARKS the delivery — it stays
	// pending and resumes when the switch clears, never poisoned or cancelled.
	scope := DeliveryScope{
		ActorDID:      activity.ActorDID,
		CommunityAPID: delivery.OrderingKey,
		InboxHost:     hostOf(delivery.TargetInbox),
	}
	if !w.switches.OutboundAllowed(scope) {
		return w.park(ctx, delivery, "switch_parked", "outbound kill switch engaged")
	}
	if w.switches.DryRun() {
		w.logger.Info("dry-run: delivery translated but not POSTed",
			"activity", delivery.ActivityID, "inbox", delivery.TargetInbox)
		return w.park(ctx, delivery, "dry_run", "dry-run mode")
	}

	// Takedown holds: publishing work for an object that is taken down, or a
	// reply to a parent that is, leaves the queue held instead of going out.
	// The enqueue-time hold misses work queued before the takedown and rows
	// in flight while it committed; this catches them before the wire.
	if held, err := w.holdIfTakenDown(ctx, delivery, activity); held || err != nil {
		return err
	}

	// Causal gate (decision 15): a reply must not be delivered before its
	// bridge-origin parent is accepted. Checked POST-claim on the row (not a
	// join in ClaimNext) so the loose-index-scan is untouched.
	switch w.causalStatus(ctx, delivery, activity) {
	case causalEligible:
		// fall through to consent + delivery
	case causalWait:
		// Held, NOT failed: it becomes re-eligible one short interval from now,
		// so it delivers within a beat of its parent being accepted, and the
		// poison budget does not advance (the causal wait is wall-clock-bounded
		// in causalStatus).
		return w.parkCausal(ctx, delivery, "parent_pending",
			"waiting for bridge-origin parent to be accepted", causalParkDelay)
	case causalLookupFailed:
		// The gate could not be READ. Holding is right — a store blip must not
		// poison somebody's reply — but on the worker's real backoff, not the
		// causal cadence: re-asking a database that just failed as fast as the
		// round trip allows is how a blip becomes an outage.
		return w.parkCausal(ctx, delivery, "parent_lookup_failed",
			"causal parent lookup failed; holding for retry", w.backoff(delivery.Attempts))
	// THE CLASS NAMES COME FROM store, and so do cross_authority and signer
	// below. The reconciliation sweep excludes exactly these from its
	// unknown-outcome report (store.neverReachedTheWireClasses): they carry
	// last_status_code 0 like a dial timeout does and mean the opposite — nothing
	// was sent, so the peer's state is not unknown, they simply do not have it.
	// Spelling them here as literals made that correspondence a comment; naming
	// the constants makes it the compiler's problem.
	case causalPoisonUnaccepted:
		return w.poison(ctx, delivery, store.PoisonClassParentUnaccepted,
			"causal wait budget exhausted; parent never accepted", 0)
	case causalPoisonParent:
		return w.poison(ctx, delivery, store.PoisonClassParentPoisoned,
			"parent delivery poisoned; descendant cannot land", 0)
	case causalPoisonParentCancelled:
		return w.poison(ctx, delivery, store.PoisonClassParentCancelled,
			"every delivery of the parent was cancelled; descendant cannot land", 0)
	}

	// The media gate runs before the consent recheck, so consent and the
	// same-authority check stay immediately before the POST: an opt-out, pause
	// or disable that lands while the probes run still stops this delivery.
	if held, err := w.awaitMedia(ctx, delivery, activity); held || err != nil {
		return err
	}

	// Consent recheck (retraction asymmetry): a Delete/Undo always goes out —
	// it is how an opted-out user takes down what is already federated. Outward
	// kinds are cancelled when the actor is disabled, paused, or opted out —
	// but ONLY this one claimed delivery, never the actor's pending retractions
	// — except under a takedown pause, which holds the delivery instead.
	//
	// One retraction waits instead: the Undo{Delete} that restores a taken-down
	// object republishes it, which a paused, disabled or opted-out persona has
	// not consented to. It is held on consent, not cancelled, together with the
	// object's queued Create/Update: off the community's queue, so it blocks no
	// other work there, and released, Undo first, only when consent returns
	// (store.ReleaseConsentHeldTx, from every pause clear and the opt-in).
	if isRetraction(activity.Kind) {
		restored, err := w.restoredObject(ctx, activity)
		if err != nil {
			return err
		}
		if restored != "" {
			blocked, err := w.consentBlocked(ctx, activity.ActorDID)
			if err != nil {
				return err
			}
			if blocked {
				if held, err := w.holdOnConsent(ctx, delivery, activity, restored); held || err != nil {
					return err
				}
			}
		}
	} else {
		blocked, err := w.consentBlocked(ctx, activity.ActorDID)
		if err != nil {
			return err
		}
		if blocked {
			// A takedown pause (an account label, or a takendown or suspended
			// status) is not the user withdrawing consent: the work waits for
			// the pause to clear. Every other block cancels it.
			held, consented, err := w.holdOnPause(ctx, delivery, activity)
			if err != nil || held {
				return err
			}
			if consented {
				return w.deliverChecked(ctx, delivery, activity)
			}
			_, applied, err := w.deliveries.CancelClaimed(ctx, delivery.ActivityID, delivery.TargetInbox, *delivery.ClaimedUntil)
			if err != nil {
				return fmt.Errorf("cancel delivery %s: %w", delivery.ActivityID, err)
			}
			if applied {
				metricCancelled.Add(1)
			}
			return nil
		}
	}

	return w.deliverChecked(ctx, delivery, activity)
}

// deliverChecked delivers after the last defense-in-depth check: never sign a
// POST to an inbox that is not same-authority with the target community. The
// resolver already refuses a cross-authority inbox at enqueue time; this
// catches a tampered or legacy stored target.
func (w *Worker) deliverChecked(ctx context.Context, delivery *store.OutboundDelivery,
	activity *store.OutboundActivity) error {
	if !ap.SameAuthority(delivery.OrderingKey, delivery.TargetInbox) {
		return w.poison(ctx, delivery, store.PoisonClassCrossAuthority,
			"target inbox is not same-authority with the community; refusing to deliver", 0)
	}
	return w.deliver(ctx, delivery, activity)
}

// holdOnPause holds a claimed outward delivery of a persona paused by a
// takedown source (store.TakedownPausedTx) on HeldReasonPause, keyed by the
// actor DID, until the pause set clears and store.ReleaseConsentHeldTx puts
// it back at the tail. held reports the row was held here; consented reports
// consent returned before the hold, so the delivery goes out now; neither
// means the block is not a takedown pause and the caller cancels as before.
//
// Lock order is holdOnConsent's: the author's ap_actors row (shared) first,
// then the delivery row. A pause clear updates that row before it reads the
// held rows, so it either commits before the recheck here or finds this hold.
func (w *Worker) holdOnPause(ctx context.Context, delivery *store.OutboundDelivery,
	activity *store.OutboundActivity) (held, consented bool, err error) {
	tx, err := w.db.BeginTx(ctx, nil)
	if err != nil {
		return false, false, fmt.Errorf("begin pause hold of %s: %w", delivery.ActivityID, err)
	}
	defer func() { _ = tx.Rollback() }()
	blocked, err := store.LockActorConsentTx(ctx, tx, activity.ActorDID)
	if err != nil {
		return false, false, err
	}
	if !blocked {
		return false, true, nil
	}
	takedownPaused, err := store.TakedownPausedTx(ctx, tx, activity.ActorDID)
	if err != nil || !takedownPaused {
		return false, false, err
	}
	_, applied, err := w.deliveries.HoldClaimedTx(ctx, tx, delivery.ActivityID, delivery.TargetInbox,
		store.HeldReasonPause, activity.ActorDID, *delivery.ClaimedUntil)
	if err != nil {
		return false, false, fmt.Errorf("hold delivery %s: %w", delivery.ActivityID, err)
	}
	if !applied {
		w.logger.Warn("pause hold did not apply: claim lost or row terminal",
			"activity", delivery.ActivityID, "inbox", delivery.TargetInbox)
		return true, false, nil
	}
	if err := tx.Commit(); err != nil {
		return false, false, fmt.Errorf("commit pause hold of %s: %w", delivery.ActivityID, err)
	}
	w.logger.Info("delivery held until the persona's takedown pause clears",
		"activity", delivery.ActivityID, "kind", activity.Kind)
	return true, false, nil
}

// awaitMedia runs the media gate: a Create/Update whose image URLs the Coves
// proxy does not serve yet is parked (attempt-neutral, media_pending) instead
// of POSTed, so a peer fetching the images on receipt does not cache a 404.
// held reports that the delivery was not delivered here. Both terminal
// outcomes (all served, budget exhausted) mark the activity ready, so its
// other deliveries and retries do not probe again. The probes are bounded by
// the gate's ProbeTimeout, well under the claim lease. A shutdown mid-probe
// returns held with the cancellation and touches nothing: the claim lapses and
// the delivery is probed again on its next claim. Logs carry the activity id,
// outcome and failure class only, never an image URL or a probe error (a
// *url.Error embeds the URL).
func (w *Worker) awaitMedia(ctx context.Context, delivery *store.OutboundDelivery, activity *store.OutboundActivity) (held bool, err error) {
	if w.mediaGate == nil {
		return false, nil
	}
	decision := w.mediaGate.Decide(ctx, MediaGateInput{
		Kind:       activity.Kind,
		Payload:    activity.Payload,
		MediaReady: activity.MediaReadyAt != nil,
		CreatedAt:  delivery.CreatedAt,
		Now:        time.Now,
	})
	switch decision.Outcome {
	case MediaAborted:
		return true, fmt.Errorf("media gate for delivery %s: %w", delivery.ActivityID, ctx.Err())
	case MediaParked:
		w.logger.Info("delivery held until its images are served",
			"activity", delivery.ActivityID, "outcome", decision.Outcome.String(),
			"failure_class", string(decision.FailureClass))
		_, applied, err := w.deliveries.ReleaseParked(ctx, delivery.ActivityID, delivery.TargetInbox,
			deliveryMediaPending, "waiting for the image proxy to serve every image", 0,
			decision.NextAttempt, *delivery.ClaimedUntil)
		if err != nil {
			return true, fmt.Errorf("park (media) delivery %s: %w", delivery.ActivityID, err)
		}
		w.countPark(delivery, deliveryMediaPending, applied)
		return true, nil
	case MediaBudgetExhausted:
		metricMediaBudgetExhausted.Add(1)
		w.logger.Warn("media wait budget exhausted; delivering with an image still unserved",
			"activity", delivery.ActivityID, "outcome", decision.Outcome.String(),
			"failure_class", string(decision.FailureClass))
		w.markMediaReady(ctx, delivery)
	case MediaAllServed:
		w.markMediaReady(ctx, delivery)
	}
	return false, nil
}

// markMediaReady persists the media-ready marker. A failure does not hold the
// delivery: the images were judged deliverable, and the only cost of a missing
// marker is that the next delivery of the activity probes again.
func (w *Worker) markMediaReady(ctx context.Context, delivery *store.OutboundDelivery) {
	if err := w.activities.MarkMediaReady(ctx, delivery.ActivityID); err != nil {
		w.logger.Warn("could not mark activity media-ready; its next delivery probes again",
			"activity", delivery.ActivityID, "error", err)
	}
}

// deliver signs and POSTs the stored payload verbatim, then classifies the
// outcome.
func (w *Worker) deliver(ctx context.Context, delivery *store.OutboundDelivery, activity *store.OutboundActivity) error {
	signer, err := w.signers.SignerFor(ctx, activity.ActorDID)
	if err != nil {
		if identity.IsKeyUnsealable(err) {
			// The actor's key is well-formed ciphertext that opened under NO
			// configured KEK. Retrying re-reads the same bytes with the same
			// BRIDGE_KEK and gets the same answer, so the retry budget buys
			// nothing but hours of delay before poisoning under an excerpt that
			// says "message authentication failed" — which reads as corrupted
			// data and sends the operator to the database instead of the config.
			//
			// WHY THIS CANNOT FIRE DURING A SANCTIONED KEK ROTATION. The
			// rotation runbook has the bridge run with BRIDGE_KEK_PREVIOUS set
			// (NewCustodianWithPrevious opens under either key, so nothing is
			// unsealable), then re-seal every blob (identity.Reseal), and only
			// then unset the previous key. Reseal walks the two actor tables
			// FIRST and the plc-rotation row LAST, and refuses to exit zero
			// while any row is unmoved — so a worker that starts with the new
			// KEK alone can only have got past LoadOrCreateRotationKey (the
			// boot canary) on a database whose actor keys were already moved.
			// A process that reaches this line with an unsealable key is
			// therefore not mid-rotation: it is misconfigured, or the blob is
			// damaged. Both are terminal for this delivery.
			//
			// Terminal, not lost: a poisoned delivery is a dead-letter row an
			// operator redrives after fixing BRIDGE_KEK, which is the whole
			// point of failing loudly on the first attempt instead of quietly
			// on the last.
			w.logger.Error("actor signing key does not open under the configured BRIDGE_KEK; poisoning without retry",
				"activity", delivery.ActivityID, "actor", activity.ActorDID,
				"inbox", delivery.TargetInbox, "error", err)
			return w.poison(ctx, delivery, store.PoisonClassKEKMisconfigured, err.Error(), 0)
		}
		// Everything else a signer can fail with IS transient in the way the
		// retry budget assumes: an actor row that has not replicated yet, a
		// database blip. Those resolve on their own, and poisoning them would
		// turn seconds of lag into a permanent non-delivery.
		return w.releaseOrPoison(ctx, delivery, store.PoisonClassSigner, err.Error(), 0)
	}

	err = w.sender.SendActivityAs(ctx, signer, delivery.TargetInbox, json.RawMessage(activity.Payload))
	return w.classify(ctx, delivery, activity, signer, err)
}

// classify maps a POST outcome onto the retry taxonomy.
func (w *Worker) classify(ctx context.Context, delivery *store.OutboundDelivery, activity *store.OutboundActivity, signer *ap.Signer, err error) error {
	if err == nil {
		return w.deliverSuccess(ctx, delivery, activity, http.StatusAccepted)
	}

	var he ap.HTTPError
	if stderrors.As(err, &he) {
		switch dedupeVerdictFor(he, delivery) {
		case dedupeDelivered:
			return w.duplicateDelivered(ctx, delivery, activity, he)
		case dedupeAfterRejection:
			// An earlier POST of this id was refused after the peer recorded
			// it, so every retry meets the dedupe: terminal now, not after the
			// whole budget. A vote Undo is retired by rejectVoteUndo, so the
			// poison does not leave the withdrawn vote row counted. A
			// Like/Dislike Lemmy refused with vote_not_allowed (an operator
			// redrive re-POSTs it) keeps that class: the recast report reads
			// it as proof the peer removed the actor's earlier vote.
			if isVoteUndo(activity) {
				return w.rejectVoteUndo(ctx, delivery, activity, he)
			}
			if isVote(activity) {
				refused, excerpt, err := w.refusedVoteExcerpt(ctx, delivery, activity, he)
				if err != nil {
					// Nothing written: the claim lapses and the next one
					// re-POSTs into the same dedupe, rather than poisoning a
					// refusal as an ordinary 4xx.
					return fmt.Errorf("classify dedupe of vote %s: %w", delivery.ActivityID, err)
				}
				if refused {
					return w.poison(ctx, delivery, store.DeliveryClassVoteNotAllowed, excerpt, he.StatusCode)
				}
			}
			return w.poison(ctx, delivery, store.DeliveryClass4xx, he.Body, he.StatusCode)
		}
		switch {
		case isVote(activity) && isLemmyVoteNotAllowed(he):
			return w.refuseVote(ctx, delivery, activity, he)
		case isVoteUndo(activity) && he.StatusCode >= 400 && he.StatusCode < 500 &&
			he.StatusCode != http.StatusNotFound &&
			he.StatusCode != http.StatusGone &&
			he.StatusCode != http.StatusUnauthorized &&
			he.StatusCode != http.StatusRequestTimeout &&
			he.StatusCode != http.StatusTooManyRequests:
			return w.rejectVoteUndo(ctx, delivery, activity, he)
		case he.StatusCode == http.StatusNotFound ||
			he.StatusCode == http.StatusGone:
			// 404/410 is an endpoint-GONE signal: re-resolve the inbox once
			// before poisoning (a rotation must not become a poison). A vote
			// Undo still refused there is retired by rejectVoteUndo.
			return w.rotateInbox(ctx, delivery, activity, signer, he)
		case he.StatusCode == http.StatusUnauthorized ||
			he.StatusCode == http.StatusRequestTimeout ||
			he.StatusCode == http.StatusTooManyRequests ||
			he.StatusCode >= 500:
			// 401 is an AUTH problem (our signature, their secure mode), not an
			// endpoint rotation: retry it, don't burn the single re-resolve.
			return w.releaseOrPoison(ctx, delivery, classForStatus(he.StatusCode), he.Body, he.StatusCode)
		default:
			// Other 4xx: a genuine rejection. Retried on a small budget, then
			// poisoned.
			return w.releaseOrPoison(ctx, delivery, store.DeliveryClass4xx, he.Body, he.StatusCode)
		}
	}
	// Transport failure (dial/TLS/timeout): transient.
	return w.releaseOrPoison(ctx, delivery, store.DeliveryClassTransport, err.Error(), 0)
}

// rejectVoteUndo makes a peer's refusal of a vote Undo terminal at once. Lemmy
// may refuse a banned actor's UndoVote, and retrying it would head-of-line
// block every later delivery on the community's ordering key. The retraction is
// completed locally first (as the Undo-success path does), then the delivery is
// poisoned. If the local write fails, the delivery is held pending under
// DeliveryHeldForRefusalSettlement, carrying the peer's status and body, and the
// next claim resumes here without POSTing the Undo again. Like settleLater, the
// hold has no attempt cap: the failure is local, and poisoning would leave the
// vote row counted.
func (w *Worker) rejectVoteUndo(ctx context.Context, delivery *store.OutboundDelivery, activity *store.OutboundActivity, he ap.HTTPError) error {
	if err := w.voteCallback(ctx, activity); err != nil {
		w.logger.Warn("vote undo refused by the peer but not cleared locally; holding for the local delete",
			"activity", delivery.ActivityID, "inbox", delivery.TargetInbox,
			"attempts", delivery.Attempts, "error", err)
		next := time.Now().Add(w.backoff(delivery.Attempts))
		if _, _, releaseErr := w.deliveries.Release(ctx, delivery.ActivityID, delivery.TargetInbox,
			store.DeliveryHeldForRefusalSettlement, he.Body, he.StatusCode, next, *delivery.ClaimedUntil); releaseErr != nil {
			return fmt.Errorf("hold refused undo %s for the local delete: %w", delivery.ActivityID, releaseErr)
		}
		return nil
	}
	return w.poison(ctx, delivery, store.DeliveryClass4xx, he.Body, he.StatusCode)
}

// refuseVote makes Lemmy 1.0's vote_not_allowed answer to a Like/Dislike
// terminal at once: the community's vote settings refuse it, and Lemmy
// recorded the activity id before refusing, so a retry would only meet the
// dedupe. The refusal is written onto the delivery FIRST, under
// DeliveryHeldForRefusalSettlement with the peer's status and body and the 400
// in its POST history, while the claim keeps the row. Only then is the vote
// row marked refused (Lemmy also removed any earlier vote of this person on
// the item, so the store retires the retracting siblings as well), and the
// delivery poisoned. A claim lost anywhere after the first write leaves the
// hold behind, and the next claim resumes here without POSTing again; a
// redelivery's dedupe answer would read as after a rejection, never as
// delivered. If the local write fails, the hold is released with a backoff.
// Like rejectVoteUndo, the hold has no attempt cap.
func (w *Worker) refuseVote(ctx context.Context, delivery *store.OutboundDelivery, activity *store.OutboundActivity, he ap.HTTPError) error {
	_, applied, err := w.deliveries.HoldForRefusalSettlement(ctx, delivery.ActivityID, delivery.TargetInbox,
		he.Body, he.StatusCode, *delivery.ClaimedUntil)
	if err != nil {
		return fmt.Errorf("record refused vote %s: %w", delivery.ActivityID, err)
	}
	if !applied {
		w.logger.Warn("vote refusal not recorded: claim lost or row terminal",
			"activity", delivery.ActivityID, "inbox", delivery.TargetInbox)
		return nil
	}
	if err := w.markVoteRefused(ctx, activity); err != nil {
		w.logger.Warn("vote refused by the peer but not marked refused locally; holding for the local write",
			"activity", delivery.ActivityID, "inbox", delivery.TargetInbox,
			"attempts", delivery.Attempts, "error", err)
		next := time.Now().Add(w.backoff(delivery.Attempts))
		if _, _, releaseErr := w.deliveries.Release(ctx, delivery.ActivityID, delivery.TargetInbox,
			store.DeliveryHeldForRefusalSettlement, he.Body, he.StatusCode, next, *delivery.ClaimedUntil); releaseErr != nil {
			return fmt.Errorf("hold refused vote %s for the local write: %w", delivery.ActivityID, releaseErr)
		}
		return nil
	}
	w.logger.Info("vote refused by the peer",
		"activity", delivery.ActivityID, "inbox", delivery.TargetInbox,
		"class", store.DeliveryClassVoteNotAllowed)
	return w.poison(ctx, delivery, store.DeliveryClassVoteNotAllowed, he.Body, he.StatusCode)
}

// refusedVoteExcerpt reports whether the Like/Dislike a dedupe answer follows
// was refused with vote_not_allowed, and the excerpt to poison it with. The
// delivery's own class is the first evidence, and RedrivePoisoned leaves it and
// the refusal's body in place, so that body is kept. Failing that, a vote row
// that reads refused is the evidence: a later attempt (a transport retry, say)
// overwrote the delivery's class and body, so the original refusal body is
// gone and the peer's current answer is kept instead of an invented one.
func (w *Worker) refusedVoteExcerpt(ctx context.Context, delivery *store.OutboundDelivery, activity *store.OutboundActivity, he ap.HTTPError) (bool, string, error) {
	if delivery.LastErrorClass == store.DeliveryClassVoteNotAllowed {
		return true, delivery.ResponseExcerpt, nil
	}
	vote, err := w.votes.GetByActivityID(ctx, activity.ActivityID)
	if errors.IsNotFound(err) {
		return false, "", nil
	}
	if err != nil {
		return false, "", fmt.Errorf("resolve vote for %s: %w", activity.ActivityID, err)
	}
	return vote.DeliveredState == store.DeliveredStateRefused, he.Body, nil
}

// markVoteRefused marks the vote row a refused Like/Dislike names as refused.
// A missing row is nothing to settle.
func (w *Worker) markVoteRefused(ctx context.Context, activity *store.OutboundActivity) error {
	vote, err := w.votes.GetByActivityID(ctx, activity.ActivityID)
	if errors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("resolve vote for %s: %w", activity.ActivityID, err)
	}
	if err := w.votes.SetDeliveredState(ctx, vote.VoteATURI, store.DeliveredStateRefused); err != nil {
		return fmt.Errorf("mark vote %s refused: %w", vote.VoteATURI, err)
	}
	return nil
}

// duplicateDelivered settles a dedupe answer that follows an unanswered POST as
// the success it is: that POST reached the peer, which is exactly what a
// redelivery after a crash or a lost answer is meant to discover. It runs the
// ordinary success path (causal stamp, vote ledger) and marks the row with
// class duplicate and the peer's body, the record of why a 400 reads delivered.
// A settlement hold keeps that body as the held row's excerpt, and the resume
// in handle comes back here with it, so the record survives the hold.
func (w *Worker) duplicateDelivered(ctx context.Context, delivery *store.OutboundDelivery, activity *store.OutboundActivity, he ap.HTTPError) error {
	w.logger.Debug("peer dedupe answer after an unanswered POST; classifying as delivered",
		"activity", delivery.ActivityID, "inbox", delivery.TargetInbox,
		"status", he.StatusCode, "body", he.Body)
	return w.settleThenMark(ctx, delivery, activity, he.StatusCode, he.Body, func() (bool, error) {
		_, applied, err := w.deliveries.MarkDeliveredByDedupe(ctx, delivery.ActivityID, delivery.TargetInbox,
			he.Body, he.StatusCode, *delivery.ClaimedUntil)
		return applied, err
	})
}

// rotateInbox handles a 401/404/410: re-resolve the community's inbox ONCE
// bypassing the cache (an endpoint rotation must not become a poison), retry,
// then deliver-or-poison.
func (w *Worker) rotateInbox(ctx context.Context, delivery *store.OutboundDelivery, activity *store.OutboundActivity, signer *ap.Signer, first ap.HTTPError) error {
	fresh, ok := w.inboxes.(FreshInboxResolver)
	if !ok {
		return w.releaseOrPoison(ctx, delivery, store.DeliveryClassInboxGone, first.Body, first.StatusCode)
	}
	inbox, err := fresh.ResolveInboxFresh(ctx, delivery.OrderingKey)
	if err != nil {
		return w.releaseOrPoison(ctx, delivery, store.DeliveryClassInboxResolve, err.Error(), first.StatusCode)
	}

	err = w.sender.SendActivityAs(ctx, signer, inbox, json.RawMessage(activity.Payload))
	if err == nil {
		return w.deliverSuccess(ctx, delivery, activity, http.StatusAccepted)
	}
	// Still bad after the single re-resolve: the endpoint is genuinely gone. A
	// dedupe answer here is never a delivery: the first POST of this claim got
	// a definitive 404/410, which Lemmy 1.0 can send from receive after it
	// recorded the id.
	status := first.StatusCode
	var he ap.HTTPError
	isHTTP := stderrors.As(err, &he)
	if isHTTP {
		status = he.StatusCode
	}
	if isVoteUndo(activity) {
		// Only a terminal refusal at the fresh inbox retires the vote row. A
		// transient answer says nothing about whether the peer holds the vote,
		// so it is retried with the row kept.
		if !isHTTP {
			return w.releaseOrPoison(ctx, delivery, store.DeliveryClassTransport, err.Error(), 0)
		}
		if he.StatusCode < 400 || he.StatusCode >= 500 ||
			he.StatusCode == http.StatusUnauthorized ||
			he.StatusCode == http.StatusRequestTimeout ||
			he.StatusCode == http.StatusTooManyRequests {
			return w.releaseOrPoison(ctx, delivery, classForStatus(he.StatusCode), he.Body, he.StatusCode)
		}
		// The poison must not leave the withdrawn vote row counted.
		return w.rejectVoteUndo(ctx, delivery, activity, ap.HTTPError{
			URL: inbox, StatusCode: status, Body: "inbox still unreachable after re-resolution",
		})
	}
	// The fresh inbox answered: a vote_not_allowed there is a refusal of the
	// vote, not a gone endpoint.
	if isHTTP && isVote(activity) && isLemmyVoteNotAllowed(he) {
		return w.refuseVote(ctx, delivery, activity, he)
	}
	return w.poison(ctx, delivery, store.DeliveryClassInboxGone, "inbox still unreachable after re-resolution", status)
}

// deliverSuccess settles everything a successful POST implies, and marks the
// delivery delivered LAST.
//
// The order is the invariant. Marking delivered is TERMINAL — the queue never
// re-claims that row — so every write that happens after it is a write nothing
// will ever retry. Two of them matter:
//
//   - accepted_at (the causal gate): a parent observed delivered with its stamp
//     unset strands every child forever;
//   - the vote ledger: since task 17b, outbound_votes is an INPUT to the number
//     users read, so a delivery left terminal beside a 'pending' row over-counts
//     that subject permanently, and beside a stale 'delivered' row under-counts
//     it permanently. Nothing reconciles either — SeedAggregates only runs
//     behind a backfill.
//
// So the reachable states are (¬settled,¬delivered) and (settled,delivered),
// never the forbidden (¬settled,delivered). Both settlements are idempotent, so
// a retry that repeats them costs nothing.
//
// When a settlement fails, the delivery is HELD FOR SETTLEMENT rather than
// failed: see settleLater. Failing it would re-POST an activity the peer has
// already accepted; poisoning it would make the disagreement permanent, which
// is the whole bug.
func (w *Worker) deliverSuccess(ctx context.Context, delivery *store.OutboundDelivery, activity *store.OutboundActivity, status int) error {
	return w.settleThenMark(ctx, delivery, activity, status, "", func() (bool, error) {
		_, applied, err := w.deliveries.MarkDelivered(ctx, delivery.ActivityID, delivery.TargetInbox, status, *delivery.ClaimedUntil)
		return applied, err
	})
}

// settleThenMark runs deliverSuccess's settlements and then markDelivered, the
// fenced terminal mark, which reports whether the fence accepted it.
// peerBody is the peer's answer a hold must keep as its excerpt (the dedupe
// body); empty means the hold records the local settlement error instead.
func (w *Worker) settleThenMark(ctx context.Context, delivery *store.OutboundDelivery, activity *store.OutboundActivity, status int, peerBody string, markDelivered func() (bool, error)) error {
	if err := w.stampAccepted(ctx, delivery, activity); err != nil {
		return w.settleLater(ctx, delivery, status, peerBody,
			fmt.Errorf("stamp accepted for %s: %w", delivery.ActivityID, err))
	}
	if err := w.voteCallback(ctx, activity); err != nil {
		return w.settleLater(ctx, delivery, status, peerBody, err)
	}
	applied, err := markDelivered()
	if err != nil {
		return fmt.Errorf("mark delivered %s: %w", delivery.ActivityID, err)
	}
	if !applied {
		// A stale claim: our lease lapsed mid-POST and another worker owns the
		// row now. The settlements above already ran — they are keyed on the
		// ACTIVITY, not on the claim, so the ledger is correct whichever worker
		// loses the fencing race, and the winner's redelivery repeats them
		// idempotently.
		return nil
	}
	metricDelivered.Add(1)
	return nil
}

// settleLater holds a delivery whose POST SUCCEEDED but whose settlement did
// not. The row stays PENDING — non-terminal, so the queue will come back to it
// — carrying deliveryLedgerUnsettled as its outcome class, which is what tells
// the next claim to resume at the settlement instead of at the wire.
//
// It never poisons. A poisoned delivery is terminal, and terminal-with-unsettled
// is exactly the permanent disagreement this exists to prevent; the failure here
// is a LOCAL write, so retrying is both safe and the only thing that can help.
// The backoff still spaces the retries (production's base is 30s), so a
// persistently broken local write does not spin the worker.
//
// The held excerpt is peerBody when the caller has one — the dedupe body, which
// the resume reads to finish the row as duplicate — and otherwise the cause.
// The cause is logged either way.
func (w *Worker) settleLater(ctx context.Context, delivery *store.OutboundDelivery, status int, peerBody string, cause error) error {
	excerpt := peerBody
	if excerpt == "" {
		excerpt = cause.Error()
	}
	w.logger.Warn("delivery accepted by the peer but not yet settled locally; holding for settlement",
		"activity", delivery.ActivityID, "inbox", delivery.TargetInbox,
		"attempts", delivery.Attempts, "error", cause)
	next := time.Now().Add(w.backoff(delivery.Attempts))
	if _, _, err := w.deliveries.Release(ctx, delivery.ActivityID, delivery.TargetInbox,
		deliveryLedgerUnsettled, excerpt, status, next, *delivery.ClaimedUntil); err != nil {
		return fmt.Errorf("hold %s for settlement: %w", delivery.ActivityID, err)
	}
	return nil
}

// stampAccepted opens the causal gate for this object's children: on a
// successful Create/Update, the object it federated is now accepted by its
// community. A NotFound (no outbound_objects row — a comment we never persisted,
// a vote) is not a failure and returns nil; a real store error is propagated so
// deliverSuccess withholds the delivered mark until the stamp can commit.
//
// An object taken down before its Create settled is on the peer with no
// takedown Delete, because the takedown found it unaccepted. Its stamp and
// that owed Delete commit in one transaction, so a failure of either leaves
// the delivery held for settlement with accepted_at unset, and the retry owes
// both again. A takedown that commits after the first check but before the
// plain stamp saw accepted_at unset, so the recheck enqueues its Delete; one
// that commits after the stamp sees it set and enqueues its own, which the
// recheck then finds recorded.
func (w *Worker) stampAccepted(ctx context.Context, delivery *store.OutboundDelivery, activity *store.OutboundActivity) error {
	if activity.Kind != "Create" && activity.Kind != "Update" {
		return nil
	}
	atURI := objectATURIFromPayload(activity.Payload)
	if atURI == "" {
		return nil
	}
	settled, err := w.settleTakedownTx(ctx, delivery, activity, atURI, true)
	if err != nil || settled {
		return err
	}
	if w.beforeAcceptedStamp != nil {
		w.beforeAcceptedStamp()
	}
	if err := w.objects.SetAccepted(ctx, atURI); err != nil {
		if errors.IsNotFound(err) {
			return nil
		}
		return err
	}
	_, err = w.settleTakedownTx(ctx, delivery, activity, atURI, false)
	return err
}

// settleTakedownTx, when atURI is taken down, enqueues the takedown Delete
// its episode still owes, in one transaction with the accepted_at stamp when
// stamp is set. settled reports that the object is taken down and the
// transaction committed; false means the object is not taken down (or has no
// outbound row) and nothing was written.
func (w *Worker) settleTakedownTx(ctx context.Context, delivery *store.OutboundDelivery,
	activity *store.OutboundActivity, atURI string, stamp bool) (settled bool, err error) {
	tx, err := w.db.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("begin takedown settlement of %s: %w", atURI, err)
	}
	defer func() { _ = tx.Rollback() }()
	// The object row lock serializes this with a takedown's AddSourceTx, which
	// takes it first and reads accepted_at under it.
	object, err := w.objects.LockByATURITx(ctx, tx, atURI)
	if errors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	removed, err := w.takedowns.IsRemovedTx(ctx, tx, atURI)
	if err != nil || !removed {
		return false, err
	}
	if stamp {
		if err := w.objects.SetAcceptedTx(ctx, tx, atURI); err != nil {
			return false, err
		}
	} else if !object.IsAccepted() {
		return false, nil
	}
	if !object.IsTombstoned() {
		if err := w.enqueueOwedDeleteTx(ctx, tx, delivery, activity, object); err != nil {
			return false, err
		}
	}
	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("commit takedown settlement of %s: %w", atURI, err)
	}
	return true, nil
}

// enqueueOwedDeleteTx enqueues object's takedown Delete, when its episode has
// none yet, from the delivering persona to the inbox the Create just reached.
// A persona the purger withdrew sends nothing: its identity is gone, not
// taken down.
func (w *Worker) enqueueOwedDeleteTx(ctx context.Context, tx *sql.Tx, delivery *store.OutboundDelivery,
	activity *store.OutboundActivity, object *store.OutboundObject) error {
	actor, err := w.actors.GetByDID(ctx, activity.ActorDID)
	if errors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("load actor %s: %w", activity.ActorDID, err)
	}
	if actor.IsTombstoned() {
		return nil
	}
	origin, ok := strings.CutSuffix(object.APObjectID, objectIDPath(object.ATURI))
	if !ok || origin == "" {
		return fmt.Errorf("object %s has AP id %q outside this bridge's object path", object.ATURI, object.APObjectID)
	}
	deleteID, err := enqueueOwedTakedownDeleteTx(ctx, tx, takedownDeleteWriter{
		translator: NewTranslator(origin, ""),
		takedowns:  w.takedowns,
		activities: w.activities,
		deliveries: w.deliveries,
	}, actor, object, delivery.TargetInbox)
	if err != nil {
		return err
	}
	w.logger.Info("settled object was taken down; its Delete is queued",
		"activity", delivery.ActivityID, "at_uri", object.ATURI, "delete", deleteID)
	return nil
}

// objectIDPath is the path every served object URL of atURI ends in.
func objectIDPath(atURI string) string {
	return "/ap/object/" + strings.TrimPrefix(atURI, "at://")
}

// holdIfTakenDown moves a claimed Create or Update to held instead of
// delivering it, when its own object is taken down, it replies to a parent
// that is, or the bridged community it goes to (or its parent is bound to)
// is removed; and a claimed vote (Like, Dislike) into a removed community.
// held reports the delivery was not delivered here.
//
// An autocommit read first skips the common case (nothing taken down) without
// a transaction. The decision itself is made under the subjects' takedown
// locks: the blockers are reread and the row held in one tx, so a restore that
// commits after the first read is seen and the row is delivered instead of
// held on a subject whose release already ran.
func (w *Worker) holdIfTakenDown(ctx context.Context, delivery *store.OutboundDelivery,
	activity *store.OutboundActivity) (held bool, err error) {
	var objectATURI, parentATURI string
	switch activity.Kind {
	case "Create", "Update":
		objectATURI, parentATURI = objectATURIFromPayload(activity.Payload), activity.ParentATURI
	case "Like", "Dislike":
		// A vote waits on its community only: its subject's own takedown
		// does not hold it.
	default:
		return false, nil
	}
	communities, err := w.takedowns.CommunitySubjects(ctx, delivery.OrderingKey, activity.ParentATURI)
	if err != nil {
		return true, err
	}
	reason, _, err := w.takedownBlocker(ctx, nil, objectATURI, parentATURI, communities)
	if err != nil || reason == "" {
		return err != nil, err
	}
	if w.beforeTakedownHold != nil {
		w.beforeTakedownHold()
	}

	tx, err := w.db.BeginTx(ctx, nil)
	if err != nil {
		return true, fmt.Errorf("begin takedown hold of %s: %w", delivery.ActivityID, err)
	}
	defer func() { _ = tx.Rollback() }()
	subjects := append([]string{objectATURI, parentATURI, store.AccountSubjectOf(parentATURI)}, communities...)
	if err := store.LockTakedownSubjectsTx(ctx, tx, subjects...); err != nil {
		return true, err
	}
	reason, subject, err := w.takedownBlocker(ctx, tx, objectATURI, parentATURI, communities)
	if err != nil {
		return true, err
	}
	if reason == "" {
		return false, nil
	}
	_, applied, err := w.deliveries.HoldClaimedTx(ctx, tx, delivery.ActivityID, delivery.TargetInbox,
		reason, subject, *delivery.ClaimedUntil)
	if err != nil {
		return true, fmt.Errorf("hold delivery %s: %w", delivery.ActivityID, err)
	}
	if !applied {
		w.logger.Warn("takedown hold did not apply: claim lost or row terminal",
			"activity", delivery.ActivityID, "inbox", delivery.TargetInbox)
		return true, nil
	}
	if err := tx.Commit(); err != nil {
		return true, fmt.Errorf("commit takedown hold of %s: %w", delivery.ActivityID, err)
	}
	w.logger.Info("delivery held while taken down",
		"activity", delivery.ActivityID, "reason", reason, "subject", subject)
	return true, nil
}

// takedownBlocker is the blocker that holds work on objectATURI replying to
// parentATURI (either may be empty) into communities: its own object's
// takedown first, then its parent's, then a community's removal. reason is
// empty when none stands. With tx nil it reads autocommit.
func (w *Worker) takedownBlocker(ctx context.Context, tx *sql.Tx, objectATURI, parentATURI string,
	communities []string) (reason, subject string, err error) {
	if objectATURI != "" {
		var removed bool
		if tx == nil {
			removed, err = w.takedowns.IsRemoved(ctx, objectATURI)
		} else {
			removed, err = w.takedowns.IsRemovedTx(ctx, tx, objectATURI)
		}
		if err != nil {
			return "", "", fmt.Errorf("read takedown of %s: %w", objectATURI, err)
		}
		if removed {
			return store.HeldReasonObject, objectATURI, nil
		}
	}
	if parentATURI != "" {
		var removed bool
		if tx == nil {
			removed, err = w.takedowns.IsParentRemoved(ctx, parentATURI)
		} else {
			removed, err = w.takedowns.IsParentRemovedTx(ctx, tx, parentATURI)
		}
		if err != nil {
			return "", "", fmt.Errorf("read takedown of parent %s: %w", parentATURI, err)
		}
		if removed {
			return store.HeldReasonParent, parentATURI, nil
		}
	}
	var community string
	if tx == nil {
		community, err = w.takedowns.RemovedCommunity(ctx, communities)
	} else {
		community, err = w.takedowns.RemovedCommunityTx(ctx, tx, communities)
	}
	if err != nil || community == "" {
		return "", "", err
	}
	return store.HeldReasonCommunity, community, nil
}

// holdOnConsent holds a claimed takedown restore of restoredATURI whose
// author's consent is withdrawn, with the object's queued Create/Update, on
// consent. held reports the delivery was not delivered here; false means
// consent returned before the hold and the Undo goes out now.
//
// Lock order. This tx share-locks the author's ap_actors row first, then
// takes the object's takedown-subject lock, then writes the claimed row and
// the object's pending rows. The consent release (the consumer's unpause and
// opt-in, the account label applier's lift, the #account handler) runs after
// its tx's write of that ap_actors row, then takes the subject locks and the
// held rows; an account-wide source change takes the row FOR NO KEY UPDATE
// before its subject locks. Each takes the actor row before its subject
// locks (store.LockTakedownSubjectsTx has the full order), so none holds a
// subject lock while waiting on this tx's row lock. So a
// release either commits before the recheck below, which then sees consent
// back, or waits for this hold to commit and finds its rows.
//
// The consumer's federation opt-out (consume applyOptOut) also writes both
// the actor row and the author's pending Create/Update rows, which this tx
// updates last. It locks the actor row (FOR NO KEY UPDATE) before it cancels
// those rows, and runs the destructive purge, which updates the actor row on
// its own tx, before either, so it never holds a delivery row while waiting
// on this tx's share lock.
func (w *Worker) holdOnConsent(ctx context.Context, delivery *store.OutboundDelivery,
	activity *store.OutboundActivity, restoredATURI string) (held bool, err error) {
	tx, err := w.db.BeginTx(ctx, nil)
	if err != nil {
		return true, fmt.Errorf("begin consent hold of %s: %w", delivery.ActivityID, err)
	}
	defer func() { _ = tx.Rollback() }()
	blocked, err := store.LockActorConsentTx(ctx, tx, activity.ActorDID)
	if err != nil {
		return true, err
	}
	if !blocked {
		return false, nil
	}
	if err := store.LockTakedownSubjectsTx(ctx, tx, restoredATURI); err != nil {
		return true, err
	}
	_, applied, err := w.deliveries.HoldClaimedTx(ctx, tx, delivery.ActivityID, delivery.TargetInbox,
		store.HeldReasonConsent, restoredATURI, *delivery.ClaimedUntil)
	if err != nil {
		return true, fmt.Errorf("hold delivery %s: %w", delivery.ActivityID, err)
	}
	if !applied {
		w.logger.Warn("consent hold did not apply: claim lost or row terminal",
			"activity", delivery.ActivityID, "inbox", delivery.TargetInbox)
		return true, nil
	}
	behind, err := w.deliveries.HoldObjectOnConsentTx(ctx, tx, restoredATURI)
	if err != nil {
		return true, err
	}
	if err := tx.Commit(); err != nil {
		return true, fmt.Errorf("commit consent hold of %s: %w", delivery.ActivityID, err)
	}
	w.logger.Warn("takedown restore held until the persona's consent returns",
		"activity", delivery.ActivityID, "at_uri", restoredATURI, "actor", activity.ActorDID,
		"held_behind", behind)
	return true, nil
}

// restoredObject is the at-uri of the object a retraction restores when it is
// the Undo of a takedown Delete: an Undo{Delete} of an object that has had a
// takedown episode. Empty otherwise. The kind alone does not say it;
// RetractionKinds is shared with the vote Undo.
func (w *Worker) restoredObject(ctx context.Context, activity *store.OutboundActivity) (string, error) {
	if activity.Kind != "Undo" {
		return "", nil
	}
	var undo struct {
		Object struct {
			Type   string `json:"type"`
			Object string `json:"object"`
		} `json:"object"`
	}
	if err := json.Unmarshal(activity.Payload, &undo); err != nil || undo.Object.Type != "Delete" {
		return "", nil
	}
	const marker = "/ap/object/"
	_, suffix, ok := strings.Cut(undo.Object.Object, marker)
	if !ok || suffix == "" {
		return "", nil
	}
	atURI := "at://" + suffix
	restore, err := w.takedowns.WasEverRemoved(ctx, atURI)
	if err != nil {
		return "", fmt.Errorf("read takedown episodes for %s: %w", activity.ActivityID, err)
	}
	if !restore {
		return "", nil
	}
	return atURI, nil
}

// voteCallback applies decision-16 delivery callbacks: a Like/Dislike success
// flips outbound_votes.delivered_state; an Undo success clears the row.
func (w *Worker) voteCallback(ctx context.Context, activity *store.OutboundActivity) error {
	switch activity.Kind {
	case "Like", "Dislike":
		vote, err := w.votes.GetByActivityID(ctx, activity.ActivityID)
		if errors.IsNotFound(err) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("resolve vote for %s: %w", activity.ActivityID, err)
		}
		if err := w.votes.SetDeliveredState(ctx, vote.VoteATURI, store.DeliveredStateDelivered); err != nil {
			return fmt.Errorf("flip vote %s delivered: %w", vote.VoteATURI, err)
		}
	case "Undo":
		// Resolved by inner id, so this deletes the withdrawn row even when a
		// replacement vote on the same post is live. That is why
		// RedrivePoisoned refuses an Undo a live vote has superseded: the peer
		// would drop the replacement while its row still reads delivered.
		innerID := innerObjectID(activity.Payload)
		if innerID == "" {
			return nil
		}
		vote, err := w.votes.GetByActivityID(ctx, innerID)
		if errors.IsNotFound(err) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("resolve vote for undo %s: %w", innerID, err)
		}
		if err := w.votes.Delete(ctx, vote.VoteATURI); err != nil {
			return fmt.Errorf("clear vote %s on undo: %w", vote.VoteATURI, err)
		}
	}
	return nil
}

// releaseOrPoison reschedules a retryable failure with backoff, or poisons it
// once the attempt cap is reached (the claim already bumped attempts).
func (w *Worker) releaseOrPoison(ctx context.Context, delivery *store.OutboundDelivery, class, excerpt string, status int) error {
	if delivery.Attempts >= w.maxAttempts {
		return w.poison(ctx, delivery, class, excerpt, status)
	}
	next := time.Now().Add(w.backoff(delivery.Attempts))
	_, _, err := w.deliveries.Release(ctx, delivery.ActivityID, delivery.TargetInbox, class, excerpt, status, next, *delivery.ClaimedUntil)
	if err != nil {
		return fmt.Errorf("release delivery %s: %w", delivery.ActivityID, err)
	}
	return nil
}

// poison marks the delivery permanently failed under its fencing token, and
// counts THE POISON THE FENCE ACCEPTED — the same rule countPark states for the
// park counter, one state over.
//
// MarkPoisoned carries the same (exists, applied) fence every other terminal
// mark does, and tidepool_outbound_poisoned is the number DEPLOY.md sends an
// operator to read as the queue's verdict (a redrive is decided off it). A stale
// worker whose lease lapsed poisons nothing — the fence says so — so counting
// its bounce puts a dead letter on the dashboard that does not exist anywhere in
// the table. The row is safe either way, which is precisely why the miscount
// would be the bounce's only trace, and why it is logged rather than passed over.
func (w *Worker) poison(ctx context.Context, delivery *store.OutboundDelivery, class, excerpt string, status int) error {
	_, applied, err := w.deliveries.MarkPoisoned(ctx, delivery.ActivityID, delivery.TargetInbox, class, excerpt, status, *delivery.ClaimedUntil)
	if err != nil {
		return fmt.Errorf("poison delivery %s: %w", delivery.ActivityID, err)
	}
	if !applied {
		w.logger.Warn("poison did not apply: claim lost or row terminal",
			"activity", delivery.ActivityID, "inbox", delivery.TargetInbox, "class", class)
		return nil
	}
	metricPoisoned.Add(1)
	return nil
}

// deliveryLedgerUnsettled labels a delivery the peer accepted whose LOCAL
// settlement (the causal stamp, the vote ledger) has not committed yet. It is
// an outcome class, not an error class — park and parkCausal already use the
// same column for held-not-failed states — and it is the durable fact that lets
// a retry finish the job without repeating the POST.
//
// It is the STORE's constant, not a copy: every cancellation excludes rows
// carrying this class, and a second spelling here would let the resume path and
// the cancellations disagree about which rows are held — the disagreement being
// silent, and fatal in the direction where a cancel wins.
const deliveryLedgerUnsettled = store.DeliveryHeldForSettlement

// statusOf is the status a held delivery was accepted with, so its settlement
// records the same outcome the wire actually produced.
func statusOf(delivery *store.OutboundDelivery) int {
	if delivery.LastStatusCode == nil {
		return http.StatusAccepted
	}
	return *delivery.LastStatusCode
}

// parkDelay is how long a kill-switched or dry-run delivery waits before it can
// be re-claimed: long enough that a parked row does not spin the worker in a hot
// loop, short enough that clearing the switch resumes delivery promptly.
const parkDelay = 5 * time.Second

// park holds a kill-switched or dry-run delivery: it stays pending, scheduled a
// REAL delay into the future so it is not instantly re-claimable, and never
// poisons — park does not call poison, and no state here is terminal.
//
// It costs the delivery nothing either. ReleaseParked, not Release, is what
// settles a hold: it hands back the increment this claim's own ClaimNext charged,
// under the same fence, so a switch held for hours leaves the retry budget
// exactly where the operator found it (store/outbound_deliveries.go states why
// the fence is what makes that give-back safe). A held delivery reaches the
// attempt cap only through attempts it actually made.
func (w *Worker) park(ctx context.Context, delivery *store.OutboundDelivery, class, reason string) error {
	next := time.Now().Add(parkDelay)
	_, applied, err := w.deliveries.ReleaseParked(ctx, delivery.ActivityID, delivery.TargetInbox, class, reason, 0, next, *delivery.ClaimedUntil)
	if err != nil {
		return fmt.Errorf("park delivery %s: %w", delivery.ActivityID, err)
	}
	w.countPark(delivery, class, applied)
	return nil
}

// countPark records a park THE FENCE ACCEPTED, and only that one.
//
// tidepool_outbound_parked is how an operator sizes a held queue, and it is the
// only signal that can: a parked row still reads `pending`, exactly like one
// merely waiting its turn. A stale worker bouncing off a claim somebody else
// owns held nothing, so counting it inflates the one number an incident is read
// through.
//
// The bounce is logged rather than passed over in silence. The ROW is safe — the
// fence saw to that — but the wedged claim's own +1 stays on the ledger with
// nobody left to hand it back (the abandoned-claim leak in FOLLOWUPS.md), and
// this line is the only thing that connects an operator's "attempts climbing
// while the switch is held" to a lapsed lease rather than to the park path.
func (w *Worker) countPark(delivery *store.OutboundDelivery, class string, applied bool) {
	if !applied {
		w.logger.Warn("park did not apply: claim lost or row terminal",
			"activity", delivery.ActivityID, "inbox", delivery.TargetInbox, "class", class)
		return
	}
	metricParked.Add(1)
}

// causalParkDelay is how long a causally-held child waits before it can be
// re-claimed.
//
// SHORT, BECAUSE THE POINT OF THE HOLD IS TO END. In practice the parent is a
// lower-seq delivery on the same serial line and goes out first, so a child
// rarely cycles here at all; a second is small enough that a reply lands within
// a beat of its parent being accepted.
//
// NONZERO, BECAUSE now() IS A SPIN. ReleaseParked leaves the row pending, and a
// row scheduled at now() is claimable by the very next ClaimNext — while
// DeliverNext returns worked=true, so Run never sleeps. Any wait the parent does
// not promptly end therefore becomes a claim/park loop running at whatever rate
// the round trip allows, for as long as the wait lasts: two UPDATEs and two or
// three SELECTs per iteration, against the database the rest of the bridge is
// sharing. The cancelled-parent verdict above removes the case that could run
// that loop for the full six-hour budget; this delay is what keeps any FUTURE
// wait path from reintroducing it.
const causalParkDelay = time.Second

// parkCausal holds a causally-ineligible delivery for delay. Like park it never
// poisons, and like park it is attempt-neutral — which matters most here, since
// a child cycling through the hold would otherwise spend its whole retry budget
// waiting rather than trying.
//
// The wait's OUTCOME is still decided by the wall clock and not by the ledger:
// causalStatus poisons on the CausalWaitBudget deadline, so however many times a
// child cycles through this hold, what ends the wait is elapsed time.
func (w *Worker) parkCausal(ctx context.Context, delivery *store.OutboundDelivery, class, reason string, delay time.Duration) error {
	next := time.Now().Add(delay)
	_, applied, err := w.deliveries.ReleaseParked(ctx, delivery.ActivityID, delivery.TargetInbox, class, reason, 0, next, *delivery.ClaimedUntil)
	if err != nil {
		return fmt.Errorf("park (causal) delivery %s: %w", delivery.ActivityID, err)
	}
	w.countPark(delivery, class, applied)
	return nil
}

// causalStatus classifies a delivery's causal eligibility.
type causalStatus int

const (
	causalEligible causalStatus = iota
	causalWait
	// causalLookupFailed is a WAIT the store could not answer, kept apart from
	// causalWait because the two want different cadences: an ordinary wait is
	// ended by the parent landing (so it re-checks briskly), while a failed
	// lookup is ended by the database recovering (so it backs off).
	causalLookupFailed
	causalPoisonUnaccepted
	causalPoisonParent
	// causalPoisonParentCancelled handles the third terminal parent state:
	// cancelled (see store.PoisonClassParentCancelled).
	causalPoisonParentCancelled
)

func (w *Worker) causalStatus(ctx context.Context, delivery *store.OutboundDelivery, activity *store.OutboundActivity) causalStatus {
	if activity.ParentATURI == "" {
		return causalEligible
	}
	parent, err := w.objects.GetByATURI(ctx, activity.ParentATURI)
	if errors.IsNotFound(err) {
		// No outbound_objects row: the parent is a FEDIVERSE-origin object
		// (already on the peer), so the reply is always eligible. This is the
		// crux — a naive gate would poison every reply to a Lemmy post.
		return causalEligible
	}
	if err != nil {
		w.logger.Error("causal parent lookup failed", "parent", activity.ParentATURI, "error", err)
		return causalLookupFailed // transient: hold rather than poison on a lookup blip
	}
	if parent.IsAccepted() {
		return causalEligible
	}
	// Bridge-origin parent, not yet accepted. Decide against the child ONLY on
	// the child's ACTUAL parent deliveries — keyed on parent_at_uri, not
	// seq-ancestry, so an unrelated poisoned row on the same line does not
	// poison this child.
	//
	// TWO TERMINAL PARENTS, NOT ONE. A poisoned parent will never land; so will
	// one whose every delivery was CANCELLED, and that second case is what used
	// to fall through to the wait below — a wait for something already decided
	// against, which the delivery then spent its whole causal budget on.
	disposition, err := w.deliveries.ParentDeliveryDisposition(ctx, activity.ParentATURI, delivery.TargetInbox)
	if err != nil {
		w.logger.Error("parent-delivery disposition check failed", "error", err)
		return causalLookupFailed
	}
	switch disposition {
	case store.ParentDeliveryPoisoned:
		return causalPoisonParent
	case store.ParentDeliveryCancelled:
		return causalPoisonParentCancelled
	}
	// Otherwise the parent is merely pending: WAIT, bounded by WALL CLOCK from
	// the delivery's creation — never by the attempt count, so a parent that
	// legitimately takes minutes is not poisoned just because the child was
	// claimed a few times.
	if time.Since(delivery.CreatedAt) >= w.causalWaitBudget {
		return causalPoisonUnaccepted
	}
	return causalWait
}

// consentBlocked reports whether an outward delivery for actorDID may not go
// out now: the actor is disabled, delivery-paused, or has a federation
// opt-out. A missing pref MEANS default-on (not blocked). A takedown pause
// holds the delivery (holdOnPause); every other block cancels it.
func (w *Worker) consentBlocked(ctx context.Context, actorDID string) (bool, error) {
	actor, err := w.actors.GetByDID(ctx, actorDID)
	if err != nil {
		if errors.IsNotFound(err) {
			return true, nil // no actor to sign as: cannot deliver
		}
		return false, fmt.Errorf("load actor %s: %w", actorDID, err)
	}
	if !actor.Enabled || actor.DeliveryPaused {
		return true, nil
	}
	pref, err := w.prefs.Get(ctx, actorDID)
	if errors.IsNotFound(err) {
		return false, nil // default-on
	}
	if err != nil {
		return false, fmt.Errorf("load federation pref %s: %w", actorDID, err)
	}
	return !pref.Enabled, nil
}

// backoff is the retry delay for a given attempt count: backoffBase doubled per
// attempt, capped at one hour.
func (w *Worker) backoff(attempts int) time.Duration {
	const maxBackoff = time.Hour
	d := w.backoffBase
	for i := 1; i < attempts && d < maxBackoff; i++ {
		d *= 2
	}
	if d > maxBackoff {
		d = maxBackoff
	}
	return d
}

// isRetraction reports whether a kind is a take-down that is exempt from the
// consent recheck (a Delete or a vote Undo).
//
// The list is store.RetractionKinds, not a local copy: the QUEUE exempts exactly
// these kinds from a consent cancellation, and if the two definitions drifted,
// an activity this worker would still deliver could be cancelled out from under
// it — or the reverse.
func isRetraction(kind string) bool { return slices.Contains(store.RetractionKinds, kind) }

// dedupeVerdict is what a peer's activity-dedupe answer means for a delivery.
type dedupeVerdict int

const (
	// dedupeNone: not the dedupe, or the dedupe on a delivery no earlier POST
	// could have reached unrefused (a first attempt, or only 401/429 so far).
	// An ordinary 4xx rejection.
	dedupeNone dedupeVerdict = iota
	// dedupeDelivered: an earlier POST got no definitive answer, so the peer
	// recorded the id from a POST it may well have processed. Delivered.
	dedupeDelivered
	// dedupeAfterRejection: an earlier POST was refused with a definitive 4xx
	// after the peer may have recorded the id. Every retry meets the dedupe,
	// so the delivery is terminal.
	dedupeAfterRejection
)

// lemmyDedupeBodies are the 400 bodies Lemmy answers an activity id it already
// recorded with, one per line, as decoded JSON objects.
//
//   - 0.19.20: ReceivedActivity::create's UniqueViolation carries an empty
//     message (crates/db_schema/src/impls/activity.rs:54-62), so the
//     LemmyErrorType::Unknown it becomes serializes with message "". Any real
//     Postgres error carries its diesel message and does not match.
//   - 1.0.0-beta.3: LemmyErrorType::CouldntCreate.into() (crates/db_schema/
//     src/impls/activity.rs:45-61) serializes with cause = the variant's
//     Display. couldnt_create raised through with_lemmy_type carries a diesel
//     cause and does not match.
var lemmyDedupeBodies = []map[string]string{
	{"error": "unknown", "message": ""},
	{"error": "couldnt_create", "cause": "CouldntCreate"},
}

// dedupeVerdictFor classifies he against the delivery's POST history.
//
// The body must be a 400 whose JSON object is exactly one of lemmyDedupeBodies:
// the same keys, string values, no substring or case folding. Lemmy records the
// id BEFORE it processes the activity (lemmy crates/apub/src/lib.rs:206-214,
// lemmy-1.0 crates/apub/apub/src/http/mod.rs:64-96), so the answer proves only
// that some earlier POST reached that point, and the history decides what it
// means: a recorded rejection outranks an unanswered POST.
func dedupeVerdictFor(he ap.HTTPError, delivery *store.OutboundDelivery) dedupeVerdict {
	if he.StatusCode != http.StatusBadRequest || !isLemmyDedupeBody(he.Body) {
		return dedupeNone
	}
	switch {
	case delivery.RejectedStatusCode != nil:
		return dedupeAfterRejection
	case delivery.UnansweredPosts > 0:
		return dedupeDelivered
	default:
		return dedupeNone
	}
}

// lemmyVoteNotAllowedFields is Lemmy 1.0's answer to a vote the community's
// vote settings refuse (lemmy-1.0 crates/utils/src/error.rs VoteNotAllowed,
// raised from crates/api/api_utils/src/utils.rs check_vote_settings).
var lemmyVoteNotAllowedFields = map[string]string{"error": "vote_not_allowed", "cause": "VoteNotAllowed"}

// isLemmyVoteNotAllowed reports whether he is Lemmy 1.0's vote_not_allowed
// refusal: a 400 whose JSON object is exactly lemmyVoteNotAllowedFields, under
// the same exact-match rule as isLemmyDedupeBody.
func isLemmyVoteNotAllowed(he ap.HTTPError) bool {
	if he.StatusCode != http.StatusBadRequest {
		return false
	}
	var fields map[string]any
	if err := json.Unmarshal([]byte(he.Body), &fields); err != nil {
		return false
	}
	return sameStringFields(fields, lemmyVoteNotAllowedFields)
}

// isLemmyDedupeBody reports whether body decodes to exactly one of
// lemmyDedupeBodies.
func isLemmyDedupeBody(body string) bool {
	var fields map[string]any
	if err := json.Unmarshal([]byte(body), &fields); err != nil {
		return false
	}
	for _, want := range lemmyDedupeBodies {
		if sameStringFields(fields, want) {
			return true
		}
	}
	return false
}

func sameStringFields(got map[string]any, want map[string]string) bool {
	if len(got) != len(want) {
		return false
	}
	for key, value := range want {
		if s, ok := got[key].(string); !ok || s != value {
			return false
		}
	}
	return true
}

// classForStatus labels a retryable HTTP status for the retry taxonomy.
func classForStatus(status int) string {
	switch {
	case status == http.StatusUnauthorized:
		return "unauthorized"
	case status == http.StatusRequestTimeout:
		return store.DeliveryClassTimeout
	case status == http.StatusTooManyRequests:
		return "rate_limited"
	case status >= 500:
		return store.DeliveryClass5xx
	default:
		return "transient"
	}
}

// hostOf returns the lowercase host of a URL, or "" if it does not parse.
func hostOf(rawURL string) string {
	parsed, err := url.Parse(rawURL)
	if err != nil {
		return ""
	}
	return strings.ToLower(parsed.Hostname())
}

// objectATURIFromPayload recovers the at-uri of the object a Create/Update
// federated, from the object's id URL (/ap/object/{did}/{collection}/{rkey}), so
// its acceptance can be stamped. Returns "" when the payload carries no such id.
func objectATURIFromPayload(payload []byte) string {
	var activity struct {
		Object struct {
			ID string `json:"id"`
		} `json:"object"`
	}
	if err := json.Unmarshal(payload, &activity); err != nil {
		return ""
	}
	const marker = "/ap/object/"
	idx := strings.Index(activity.Object.ID, marker)
	if idx < 0 {
		return ""
	}
	suffix := activity.Object.ID[idx+len(marker):]
	if suffix == "" {
		return ""
	}
	return "at://" + suffix
}

// isVote reports whether activity is a Like or Dislike.
func isVote(activity *store.OutboundActivity) bool {
	return activity.Kind == "Like" || activity.Kind == "Dislike"
}

// isVoteUndo reports whether the activity is an Undo of a Like or Dislike.
func isVoteUndo(activity *store.OutboundActivity) bool {
	if activity.Kind != "Undo" {
		return false
	}
	var undo struct {
		Object struct {
			Type string `json:"type"`
		} `json:"object"`
	}
	if err := json.Unmarshal(activity.Payload, &undo); err != nil {
		return false
	}
	return undo.Object.Type == "Like" || undo.Object.Type == "Dislike"
}

// innerObjectID reads the embedded inner object's id from an Undo payload (the
// Like/Dislike activity id the Undo withdraws), which resolves the vote row.
func innerObjectID(payload []byte) string {
	var activity struct {
		Object struct {
			ID string `json:"id"`
		} `json:"object"`
	}
	if err := json.Unmarshal(payload, &activity); err != nil {
		return ""
	}
	return activity.Object.ID
}
