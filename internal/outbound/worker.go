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

	"github.com/lib/pq"

	"tidepool/internal/ap"
	"tidepool/internal/errors"
	"tidepool/internal/federationmetrics"
	"tidepool/internal/groupcache"
	"tidepool/internal/hostgate"
	"tidepool/internal/identity"
	"tidepool/internal/moderationactor"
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
	// MaxAttempts caps delivery attempts before a retryable failure poisons
	// a legacy delivery. A Group delivery settles when its counted failures
	// (store.NextGroupState) reach it, never on attempts. Zero uses
	// DefaultMaxDeliveryAttempts.
	MaxAttempts int
	// BackoffBase is the first retry-backoff step (doubles per attempt). Zero
	// uses DefaultBackoffBase; tests compress it.
	BackoffBase time.Duration
	// HostConcurrency caps the POSTs open to one host at once, for a worker
	// built without a Gate. Zero uses DefaultHostConcurrency.
	HostConcurrency int
	// HostRate paces POSTs to one host, in deliveries a second with no
	// burst, for a worker built without a Gate. Zero uses DefaultHostRate.
	HostRate float64
	// Gate is the per-host gate the worker takes each POST's Delivery turn
	// from: the pace, the in-flight cap, follow-list overrides and the
	// delivery 429 hold, shared with every client on the same gate. Nil
	// builds an in-memory gate of the worker's own from HostConcurrency,
	// HostRate, BackoffBase (the hold base) and Now (the hold clock). An
	// injected gate's HoldNow must read the same clock as Now: a
	// rate-limited refusal's RetryAt is on the hold clock and is stored
	// unchanged as the row's next attempt.
	Gate *hostgate.Gate
	// Now is the worker's clock: the claim's due and lease comparisons,
	// every next attempt it schedules, and every host and row stamp of the
	// Group delivery state machine. Nil uses time.Now. Pacing stays on the
	// wall clock.
	Now func() time.Time
	// HostContacts is the Group delivery state machine's host side: a
	// Group delivery's failure moves its host's outage clocks and may drop
	// the host dead, a 410 from a shared inbox drops it gone, a delivery to
	// a dropped host is held at claim, and an accepted delivery ends the
	// host's outage and restores it. Nil does none of this: a Group
	// failure is then released and never counted.
	HostContacts store.HostContacts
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
	// HostedCommunities answers whether a Group-signed delivery's Group still
	// federates at claim; one that does not is cancelled. Nil cancels every
	// Group-signed delivery.
	HostedCommunities store.HostedCommunities
	// GroupFollowers is the Group-signed delivery's authority check: it goes
	// only to an inbox that follows the Group. Nil poisons every Group-signed
	// delivery cross_authority.
	GroupFollowers store.GroupFollowers
	// NativeCommunityFederation is the native community federation switch;
	// off cancels every Group-signed delivery.
	NativeCommunityFederation bool
	// GroupCache is invalidated for a Group after a claim-time cancel of
	// its delivery commits: the cancel of an Update changes the object GET
	// /ap/object serves. Nil is a no-op.
	GroupCache groupcache.Invalidator
}

// Per-host delivery defaults for a worker that builds its own gate
// (docs/PROTOCOL.md "Group fan-out pacing").
const (
	DefaultHostConcurrency = 2
	DefaultHostRate        = 10.0
)

// Delivery retry bounds.
const (
	// DefaultMaxDeliveryAttempts caps attempts before a retryable failure
	// (transport/5xx/429) or an unaccepted parent poisons a legacy
	// delivery, and the counted failures that settle a Group delivery.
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
	// Group-signed delivery gates (see WorkerOptions).
	hostedCommunities         store.HostedCommunities
	groupFollowers            store.GroupFollowers
	nativeCommunityFederation bool
	groupCache                groupcache.Invalidator
	// Per-host turns and contact state (see WorkerOptions).
	gate         *hostgate.Gate
	now          func() time.Time
	hostContacts store.HostContacts
	// beforeTakedownHold, when set, runs after holdIfTakenDown's autocommit
	// pre-check finds a blocker and before the decision under the subject
	// locks. Tests only: it commits a restore inside that window.
	beforeTakedownHold func()
	// beforeAcceptedStamp, when set, runs in stampAccepted after the first
	// takedown check finds the object not taken down and before the plain
	// accepted_at stamp. Tests only: it commits a takedown inside that window.
	beforeAcceptedStamp func()
	// beforeHostHold, when set, runs in holdIfHostDropped after the
	// unlocked read finds the host dropped and before the hold under the
	// host's contact lock. Tests only: it commits a restore inside that
	// window.
	beforeHostHold func()
	// acceptRetryDelay is the pause before recordAccepted writes an accept
	// again after a failed write.
	acceptRetryDelay time.Duration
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
	hostConcurrency := opts.HostConcurrency
	if hostConcurrency <= 0 {
		hostConcurrency = DefaultHostConcurrency
	}
	hostRate := opts.HostRate
	if hostRate <= 0 {
		hostRate = DefaultHostRate
	}
	clock := opts.Now
	if clock == nil {
		clock = time.Now
	}
	// The database keeps stamps to the microsecond, so the worker's clock
	// reads at that precision: a time it writes reads back as written, and
	// compares with stored stamps exactly.
	now := func() time.Time { return clock().Truncate(time.Microsecond) }
	gate := opts.Gate
	if gate == nil {
		var err error
		gate, err = hostgate.New(context.Background(), hostgate.Options{
			DeliveryRate:        hostRate,
			DeliveryConcurrency: hostConcurrency,
			DeliveryHoldBase:    backoffBase,
			HoldNow:             now,
		})
		if err != nil {
			return nil, fmt.Errorf("outbound worker: host gate: %w", err)
		}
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

		hostedCommunities:         opts.HostedCommunities,
		groupFollowers:            opts.GroupFollowers,
		nativeCommunityFederation: opts.NativeCommunityFederation,
		groupCache:                opts.GroupCache,
		gate:                      gate,
		now:                       now,
		hostContacts:              opts.HostContacts,
		acceptRetryDelay:          defaultAcceptRetryDelay,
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
//
// Under the OUTBOUND_DISABLED emergency stop it claims nothing: rows only
// queue, and nothing is cancelled, held or restored until the stop ends.
func (w *Worker) DeliverNext(ctx context.Context) (worked bool, err error) {
	if stop, ok := w.switches.(emergencyStop); ok && stop.Stopped() {
		return false, nil
	}
	delivery, err := w.deliveries.ClaimNextAt(ctx, w.now(), w.lease)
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
		if code, unreadable := payloadUnreadable(err); unreadable {
			excerpt := "stored activity cannot be read (SQLSTATE " + code + ")"
			if code == outOfMemory {
				// Possibly transient memory pressure: retry with backoff,
				// poisoning a legacy row at the attempt cap so a row that
				// never reads still frees its ordering key. A Group row's
				// local failure never poisons (releaseOrPoison).
				if !isGroupDelivery(delivery) && delivery.Attempts >= w.maxAttempts {
					UnreadablePayloads.Add(1)
				}
				w.logger.Warn("delivery released: reading its stored activity ran out of memory",
					"activity", delivery.ActivityID, "inbox", delivery.TargetInbox, "attempts", delivery.Attempts)
				return w.releaseOrPoison(ctx, delivery, store.PoisonClassPayloadUnreadable, excerpt, 0)
			}
			// Retrying would claim this row forever at the head of its
			// ordering key, blocking every delivery behind it.
			UnreadablePayloads.Add(1)
			w.logger.Error("delivery poisoned: its stored activity cannot be read",
				"activity", delivery.ActivityID, "inbox", delivery.TargetInbox, "sqlstate", code)
			return w.poison(ctx, delivery, store.PoisonClassPayloadUnreadable, excerpt, 0)
		}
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
		if isVote(activity) || isGroupVote(delivery, activity) {
			return w.refuseVote(ctx, delivery, activity, he)
		}
		return w.rejectVoteUndo(ctx, delivery, activity, he)
	}

	// A Group that stopped federating after its work was queued sends
	// nothing more: the delivery is cancelled, labelled with why. Two
	// exceptions go out (groupDeliveryAllowed): a deleted Group's Announce of
	// its own Delete{Group}, and a removed Group's moderation
	// Announce{Delete} of a subject. It runs before the moderation reroutes
	// below, so a stopped Group's moderation is cancelled and recorded owed,
	// not reassigned or parked for the service Person.
	if isGroupDelivery(delivery) {
		allowed, err := w.groupDeliveryAllowed(ctx, activity)
		if err != nil {
			return err
		}
		if !allowed {
			// A dry run rewrites nothing: the cancel, its owed record and
			// the unconfirmed follower's removal wait for a real run.
			if w.switches.DryRun() {
				w.logger.Info("dry-run: delivery of a Group that does not federate would be cancelled, not cancelled",
					"activity", delivery.ActivityID, "inbox", delivery.TargetInbox)
				return w.park(ctx, delivery, "dry_run", "dry-run mode")
			}
			return w.cancelGroupNotFederating(ctx, delivery, activity)
		}
	}

	// An operator cancelled this moderation Announce's moderator while no
	// service Person existed (reroute_reason
	// store.DeliveryAwaitingServicePerson): it never goes out as the
	// moderator's. It is reassigned to the service Person, or parked again
	// while that Person is absent or a dry run is on (a dry run rewrites
	// nothing). A cancel that lands after this claim is caught before the
	// POST (cancelledBeforePost).
	if delivery.RerouteReason == store.DeliveryAwaitingServicePerson && isModeration(activity.AuthorKind()) &&
		activity.InnerAuthorDID.Valid {
		serviceActorID, err := w.serviceModerationActorID(ctx)
		if err != nil {
			return err
		}
		switch {
		case serviceActorID == "":
			return w.park(ctx, delivery, store.DeliveryAwaitingServicePerson, "awaiting the service moderation Person")
		case w.switches.DryRun():
			return w.park(ctx, delivery, store.DeliveryAwaitingServicePerson, "dry-run mode")
		}
		rebuilt, err := w.reassignModerationTo(ctx, delivery, activity, serviceActorID)
		if err != nil {
			return err
		}
		activity = rebuilt
	}

	// Kill switch (decision 19): an operator block PARKS the delivery — it stays
	// pending and resumes when the switch clears, never poisoned or cancelled.
	// A Group-signed delivery's community is its Group, not its ordering key,
	// and a Group Announce's actor is the author it wraps (AuthorDID).
	scope := DeliveryScope{
		ActorDID:      activity.AuthorDID(),
		CommunityAPID: delivery.OrderingKey,
		InboxHost:     hostOf(delivery.TargetInbox),
	}
	if isGroupDelivery(delivery) {
		scope.CommunityAPID = delivery.KillSwitchCommunity
	}
	// A moderation Announce blocked only by its moderator's actor switch
	// (the same scope without the actor is allowed) is the community's
	// decision, not the moderator's work: it goes out as the service
	// Person's instead of parking, and is checked again as such. A host,
	// community or global switch parks it with its moderator kept, and a dry
	// run parks it as a dry run without rewriting it. With no service Person
	// it is cancelled and its removal or record recorded owed
	// (cancelModerationActorAbsent), not sent.
	if !w.switches.OutboundAllowed(scope) && isModeration(activity.AuthorKind()) && scope.ActorDID != "" {
		withoutActor := scope
		withoutActor.ActorDID = ""
		if w.switches.OutboundAllowed(withoutActor) {
			if w.switches.DryRun() {
				w.logger.Info("dry-run: moderation delivery would go out as the service Person, not POSTed",
					"activity", delivery.ActivityID, "inbox", delivery.TargetInbox)
				return w.park(ctx, delivery, "dry_run", "dry-run mode")
			}
			rebuilt, err := w.reassignModerationToServicePerson(ctx, delivery, activity)
			if err != nil || rebuilt == nil {
				return err
			}
			activity = rebuilt
			scope.ActorDID = activity.AuthorDID()
		}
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
	//
	// A Group Announce is rechecked on the author it wraps and classified by
	// the wrapped kind (AuthorDID, AuthorKind); one whose inner actor has no
	// DID has no author consent to recheck.
	if activity.AuthorKind() == store.InnerKindModerationBlock && blockEnded(activity.Payload, time.Now()) {
		return w.cancelEndedBlock(ctx, delivery, activity)
	}
	author := activity.AuthorDID()
	if author == "" {
		return w.deliverChecked(ctx, delivery, activity)
	}
	if isGroupDelivery(delivery) && !activity.InnerKind.Valid {
		// The Group's own lifecycle (an Accept, Update{Group},
		// Delete{Group}): the Group is no author, and its DID's account
		// status and federation preference belong to the hosted community
		// reconcile, never to consent. Its federation was checked above.
		return w.deliverChecked(ctx, delivery, activity)
	}
	if isModeration(activity.AuthorKind()) {
		// A moderator's removal, ban or roster change is the community's
		// decision, not the moderator's outward work (Q1): never cancelled
		// or held for the moderator's consent. One whose moderator cannot act now (stopped,
		// or no longer a moderator of the Group) goes out as the service
		// Person's.
		blocked, err := w.moderatorCannotAct(ctx, activity.ActorDID, author)
		if err != nil {
			return err
		}
		if blocked {
			rebuilt, err := w.reassignModerationToServicePerson(ctx, delivery, activity)
			if err != nil || rebuilt == nil {
				return err
			}
			activity = rebuilt
		}
		return w.deliverChecked(ctx, delivery, activity)
	}
	if isRetraction(activity.AuthorKind()) {
		restored, err := w.restoredObject(ctx, activity)
		if err != nil {
			return err
		}
		if restored != "" {
			blocked, err := w.consentBlocked(ctx, author)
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
		blocked, err := w.consentBlocked(ctx, author)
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
				recordGroupDelivery(delivery, deliveryOutcomeCancelled)
			}
			return nil
		}
	}

	return w.deliverChecked(ctx, delivery, activity)
}

// deliverChecked delivers after the last defense-in-depth check on where the
// POST goes. A community delivery's inbox must be same-authority with its
// community (the ordering key); the resolver already refuses a
// cross-authority inbox at enqueue time, so this catches a tampered or legacy
// stored target. A Group-signed delivery (isGroupDelivery) has no community
// authority to share: its inbox must be an accepted follower's inbox of that
// Group in group_followers, which the ingest recorded only on the follower's
// own authority.
func (w *Worker) deliverChecked(ctx context.Context, delivery *store.OutboundDelivery,
	activity *store.OutboundActivity) error {
	if isGroupDelivery(delivery) {
		// A Group signs only to its followers: there is no community whose
		// authority the inbox could share, and its own authority is no
		// exemption either.
		follower, err := w.isGroupFollowerInbox(ctx, activity.ActorDID, delivery.TargetInbox)
		if err != nil {
			return err
		}
		if !follower {
			return w.poison(ctx, delivery, store.PoisonClassCrossAuthority,
				"target inbox does not follow the Group; refusing to deliver", 0)
		}
		if held, err := w.holdIfHostDropped(ctx, delivery); held || err != nil {
			return err
		}
		return w.deliver(ctx, delivery, activity)
	}
	if !ap.SameAuthority(delivery.OrderingKey, delivery.TargetInbox) {
		return w.poison(ctx, delivery, store.PoisonClassCrossAuthority,
			"target inbox is not same-authority with the community; refusing to deliver", 0)
	}
	return w.deliver(ctx, delivery, activity)
}

// holdOnPause holds a claimed outward delivery of a persona paused by a
// takedown source (store.TakedownPausedTx), or of a bridged inner author
// under a standing account `!takedown` label, on HeldReasonPause, keyed by the
// author DID (OutboundActivity.AuthorDID), until the pause set clears (a
// persona) or the label is negated or lapses (a bridged author), and
// store.ReleaseConsentHeldTx or store.ReleaseBridgedPauseHeldTx puts it back
// at the tail. held reports the row was held here; consented reports
// consent returned before the hold, so the delivery goes out now; neither
// means the block is not a takedown pause and the caller cancels as before.
//
// Lock order for a persona is holdOnConsent's: the author's ap_actors row
// (shared) first, then the delivery row. A pause clear updates that row
// before it reads the held rows, so it either commits before the recheck
// here or finds this hold. For a bridged author it is the account lock
// (store.LockAccountTx), which the label applier takes first, then the
// delivery row; the label is read at statement time, so a negation or lapse
// either commits before the read here or finds this hold.
func (w *Worker) holdOnPause(ctx context.Context, delivery *store.OutboundDelivery,
	activity *store.OutboundActivity) (held, consented bool, err error) {
	tx, err := w.db.BeginTx(ctx, nil)
	if err != nil {
		return false, false, fmt.Errorf("begin pause hold of %s: %w", delivery.ActivityID, err)
	}
	defer func() { _ = tx.Rollback() }()
	author := activity.AuthorDID()
	var persona bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM ap_actors WHERE did = $1)`,
		author).Scan(&persona); err != nil {
		return false, false, fmt.Errorf("read persona of %s: %w", author, err)
	}
	if persona {
		blocked, err := store.LockActorConsentTx(ctx, tx, author)
		if err != nil {
			return false, false, err
		}
		if !blocked {
			return false, true, nil
		}
		takedownPaused, err := store.TakedownPausedTx(ctx, tx, author)
		if err != nil || !takedownPaused {
			return false, false, err
		}
	} else {
		// A bridged inner author has no pause sources: a standing account
		// `!takedown` label on its DID holds as a takedown pause does. The
		// account lock is the one the label's applier takes first, so a
		// negation or lapse either commits before the read here or finds
		// this hold (store.ReleaseBridgedPauseHeldTx).
		if err := store.LockAccountTx(ctx, tx, author); err != nil {
			return false, false, err
		}
		state, err := store.ReadBridgedAuthorState(ctx, tx, author)
		if err != nil {
			return false, false, err
		}
		if !state.Blocked() {
			return false, true, nil
		}
		if !state.Found || state.ConsentWithdrawn {
			return false, false, nil // withdrawn, not paused: cancelled
		}
	}
	_, applied, err := w.deliveries.HoldClaimedTx(ctx, tx, delivery.ActivityID, delivery.TargetInbox,
		store.HeldReasonPause, author, *delivery.ClaimedUntil)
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
	w.logger.Info("delivery held until the author's takedown pause or label clears",
		"activity", delivery.ActivityID, "kind", activity.Kind)
	return true, false, nil
}

// awaitMedia runs the media gate: a Create/Update (or a Group's Announce of
// one, gated by its inner kind) whose image URLs the Coves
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
		Kind:       activity.AuthorKind(),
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
		if identity.IsKeyUnsealable(err) && !isGroupDelivery(delivery) {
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
			// on the last. A Group delivery's signer failure is local, so it
			// is released like any other and never poisoned: its line waits
			// for the fixed key.
			w.logger.Error("actor signing key does not open under the configured BRIDGE_KEK; poisoning without retry",
				"activity", delivery.ActivityID, "actor", activity.ActorDID,
				"inbox", delivery.TargetInbox, "error", err)
			return w.poison(ctx, delivery, store.PoisonClassKEKMisconfigured, err.Error(), 0)
		}
		// Everything else a signer can fail with IS transient in the way the
		// retry budget assumes: an actor row that has not replicated yet, a
		// database blip. Those resolve on their own, and poisoning them would
		// turn seconds of lag into a permanent non-delivery.
		if identity.IsKeyUnsealable(err) {
			w.logger.Error("Group actor signing key does not open under the configured BRIDGE_KEK; released",
				"activity", delivery.ActivityID, "actor", activity.ActorDID, "inbox", delivery.TargetInbox, "error", err)
		}
		return w.releaseOrPoison(ctx, delivery, store.PoisonClassSigner, err.Error(), 0)
	}

	// Every POST takes a Delivery turn from the gate (docs/PROTOCOL.md
	// "Group fan-out pacing"): a host with no free slot, or under a delivery
	// 429 hold, sends this delivery back to the queue, attempt-neutral, so
	// the worker moves on to other hosts' work. The row keeps its seq, so
	// its line keeps its order.
	turn, parked, err := w.deliveryTurn(ctx, delivery, delivery.TargetInbox)
	if parked || err != nil {
		return err
	}
	if stopped, err := w.cancelledBeforePost(ctx, delivery, activity); stopped || err != nil {
		w.finishTurn(ctx, turn, delivery, hostgate.Local)
		return err
	}
	if w.leaseLapsed(ctx, turn, delivery, delivery.TargetInbox) {
		// Nothing was sent from this claim: its attempt is handed back and
		// the row is due at once. The release is fenced on this claim's
		// token, so a replacement claim's row is left as it is.
		_, _, err := w.deliveries.ReleaseParked(ctx, delivery.ActivityID, delivery.TargetInbox,
			deliveryLeaseLapsed, "claim lapsed before the POST", 0, w.now(), *delivery.ClaimedUntil)
		if err != nil {
			return fmt.Errorf("release lapsed claim of delivery %s: %w", delivery.ActivityID, err)
		}
		return nil
	}
	err = w.sender.SendActivityAs(ctx, signer, delivery.TargetInbox, json.RawMessage(activity.Payload))
	if isGroupDelivery(delivery) {
		w.finishTurn(ctx, turn, delivery, postOutcome(ctx, delivery, err, w.groupRateLimitDelay(delivery)))
		// Recorded before the delivery is marked, so a delivered row's host
		// already reads as out of its outage. A dedupe answer is an
		// accepted delivery.
		if err == nil || dedupeAnswer(err, delivery) {
			w.recordAccepted(ctx, delivery)
		}
		return w.classifyGroup(ctx, delivery, activity, err)
	}
	w.finishTurn(ctx, turn, delivery, postOutcome(ctx, delivery, err, w.legacyRateLimitDelay(delivery)))
	if err == nil || dedupeAccepted(err, delivery) {
		// Any delivery the host accepts (a dedupe answer classify settles
		// as delivered among them) ends the host's Group delivery outage; a
		// failed one here is not a Group delivery and moves no clock.
		w.recordAccepted(ctx, delivery)
	}
	return w.classify(ctx, delivery, activity, signer, err)
}

// cancelledBeforePost rereads, immediately before the POST, the
// reroute_reason of a claimed moderation Announce its moderator still acts.
// An operator's actor cancel marks claimed rows too
// (MarkPendingModerationAwaitingServicePerson), and this worker loaded the
// row before that mark if it landed after the claim: the delivery is parked
// instead of sent, and its next claim reassigns it to the service Person or
// parks it again. stopped is also true when the claim was lost, so a stale
// worker never sends a row another claim may have rerouted. A cancel that
// commits after this read is ordered after a POST already under way.
func (w *Worker) cancelledBeforePost(ctx context.Context, delivery *store.OutboundDelivery,
	activity *store.OutboundActivity) (stopped bool, err error) {
	if !isModeration(activity.AuthorKind()) || !activity.InnerAuthorDID.Valid {
		return false, nil
	}
	reason, held, err := w.deliveries.RerouteReasonClaimed(ctx, delivery.ActivityID, delivery.TargetInbox, *delivery.ClaimedUntil)
	if err != nil {
		return true, fmt.Errorf("recheck delivery %s before its POST: %w", delivery.ActivityID, err)
	}
	if !held {
		w.logger.Warn("moderation delivery not sent: claim lost or row terminal before the POST",
			"activity", delivery.ActivityID, "inbox", delivery.TargetInbox)
		return true, nil
	}
	if reason != store.DeliveryAwaitingServicePerson {
		return false, nil
	}
	w.logger.Info("moderation delivery not sent: its moderator was cancelled after the claim",
		"activity", delivery.ActivityID, "inbox", delivery.TargetInbox)
	return true, w.park(ctx, delivery, store.DeliveryAwaitingServicePerson, "awaiting the service moderation Person")
}

// deliveryTurn takes a Delivery turn from the gate for delivery's POST to
// inbox, keyed by the inbox URL's host as ap.Client keys its own turns, so
// the worker's holds and the service actor's Follows meet. A paced refusal
// the gate marks wait-in-place (the slot is at most one pace interval away)
// is slept out on the wall clock and asked again with the same key. Any
// other refusal sends the row back to the queue with ReleaseParked: nothing
// was sent, no attempt is used, rate_limited_streak is untouched and a
// legacy row is never poisoned; parked is true. A 429 hold's end is on the
// hold clock (the worker's Now) and is the next attempt as it is; a paced
// slot is on the wall clock and is the same delay later on the worker's
// clock. A shutdown while waiting returns the cancellation; the claim lapses.
//
// The in-place wait never runs into the claim's lease: a slot further away
// than the claim's waitBudget is parked like any other refusal, so no other
// worker can reclaim the row (charging it an attempt) while this one still
// holds a turn to POST from the lapsed claim. A granted turn is returned
// whatever the lease: the caller checks the lease (leaseLapsed) immediately
// before its POST, after any read that can still block.
func (w *Worker) deliveryTurn(ctx context.Context, delivery *store.OutboundDelivery, inbox string) (turn *hostgate.Turn, parked bool, err error) {
	host := inboxHost(inbox)
	key := delivery.ActivityID + "\n" + delivery.TargetInbox
	for {
		wallNow := time.Now()
		turn, decision := w.gate.Acquire(host, hostgate.Delivery, key, wallNow, hostgate.MayCreateRow())
		if decision.Go {
			return turn, false, nil
		}
		wait := decision.RetryAt.Sub(wallNow)
		if decision.Reason == hostgate.ReasonPaced && decision.WaitInPlace && wait <= w.waitBudget(delivery) {
			timer := time.NewTimer(wait)
			select {
			case <-ctx.Done():
				timer.Stop()
				return nil, true, fmt.Errorf("wait for host slot for delivery %s: %w", delivery.ActivityID, ctx.Err())
			case <-timer.C:
			}
			continue
		}
		next, why := decision.RetryAt, "waiting for the host's rate limit to pass"
		if decision.Reason != hostgate.ReasonRateLimited {
			next, why = w.now().Add(wait), "waiting for a free slot at the host"
		}
		_, _, err := w.deliveries.ReleaseParked(ctx, delivery.ActivityID, delivery.TargetInbox,
			deliveryHostPaced, why, 0, next, *delivery.ClaimedUntil)
		if err != nil {
			return nil, true, fmt.Errorf("park (%s) delivery %s: %w", decision.Reason, delivery.ActivityID, err)
		}
		return nil, true, nil
	}
}

// deliveryLeaseLapsed is the error class of a delivery released because its
// claim's lease lapsed, on the worker's clock, before its POST started.
const deliveryLeaseLapsed = "lease_lapsed"

// leaseLapsed reports whether delivery's claim lease has lapsed on the
// worker's clock. Called immediately before a POST, so no POST starts from a
// claim another worker may already have taken: the fence (RerouteReasonClaimed
// and the release statements) compares the token, not its expiry. A lapsed
// claim's turn is Done Local, unused; the caller settles the row.
func (w *Worker) leaseLapsed(ctx context.Context, turn *hostgate.Turn, delivery *store.OutboundDelivery, inbox string) bool {
	if w.now().Before(*delivery.ClaimedUntil) {
		return false
	}
	w.finishTurn(ctx, turn, delivery, hostgate.Local)
	w.logger.Warn("delivery not sent: its claim lapsed before the POST",
		"activity", delivery.ActivityID, "inbox", inbox)
	return true
}

// leasePostMargin is the part of a claim's lease an in-place wait for a
// host's slot leaves for the POST itself: the sender's per-request timeout
// (ap.DefaultRequestTimeout), so a POST started at the end of a wait still
// finishes, or times out, before the lease lapses and another worker may
// reclaim the row.
const leasePostMargin = ap.DefaultRequestTimeout

// waitBudget is how long, on the wall clock, delivery's claim may still wait
// in place for a host's slot: the lease left on the worker's clock less
// leasePostMargin. It is zero or negative when no wait fits.
func (w *Worker) waitBudget(delivery *store.OutboundDelivery) time.Duration {
	return delivery.ClaimedUntil.Sub(w.now()) - leasePostMargin
}

// finishTurn reports a POST's outcome on its turn. A failed save of the
// hold it sets is logged; the row's release does not depend on it.
func (w *Worker) finishTurn(ctx context.Context, turn *hostgate.Turn, delivery *store.OutboundDelivery, outcome hostgate.Outcome) {
	if err := turn.Done(ctx, outcome); err != nil {
		w.logger.Error("host gate did not record a delivery's outcome",
			"activity", delivery.ActivityID, "inbox", delivery.TargetInbox, "error", err)
	}
}

// postOutcome is the gate outcome of a POST that returned err: an accepted
// POST or a dedupe answer is Success; a 429 is RateLimited with the hold the
// worker computes (rateLimitDelay); any other answer, 410 included, is
// Answered; a failure reaching the host is Unreachable; a failure here
// (signing, encoding, the egress guard, a shutdown) is Local.
func postOutcome(ctx context.Context, delivery *store.OutboundDelivery, err error, rateLimitDelay func(ap.HTTPError) time.Duration) hostgate.Outcome {
	if err == nil {
		return hostgate.Success
	}
	var he ap.HTTPError
	switch {
	case stderrors.As(err, &he) && he.StatusCode == http.StatusTooManyRequests:
		return hostgate.RateLimited(rateLimitDelay(he))
	case dedupeAnswer(err, delivery):
		return hostgate.Success
	case stderrors.As(err, &he):
		return hostgate.Answered
	case hostAttributableFailure(ctx, err):
		return hostgate.Unreachable
	}
	return hostgate.Local
}

// inboxHost is the host (with any port) of inbox, as ap.Client keys its
// turns.
func inboxHost(inbox string) string {
	parsed, err := url.Parse(inbox)
	if err != nil {
		return ""
	}
	return parsed.Host
}

// holdIfHostDropped is the claim-time host check of a Group delivery: one to
// a host whose drop is recorded (dead or gone) is held on the host instead
// of sent, under the host's contact lock (store.HoldClaimedOnDroppedHost).
// The claim itself kept the line's order: it refuses a row while a
// lower-seq row on its line is held on its host. held reports the delivery
// was not sent here.
func (w *Worker) holdIfHostDropped(ctx context.Context, delivery *store.OutboundDelivery) (held bool, err error) {
	if w.hostContacts == nil {
		return false, nil
	}
	host := hostOf(delivery.TargetInbox)
	if host == "" {
		return false, nil
	}
	dropped, err := store.HostDropped(ctx, w.db, host)
	if err != nil || !dropped {
		return false, err
	}
	if w.beforeHostHold != nil {
		w.beforeHostHold()
	}
	held, lost, err := store.HoldClaimedOnDroppedHost(ctx, w.db, delivery.ActivityID, delivery.TargetInbox, host,
		w.now(), *delivery.ClaimedUntil)
	switch {
	case err != nil:
		return true, fmt.Errorf("host hold of delivery %s: %w", delivery.ActivityID, err)
	case held:
		recordGroupDelivery(delivery, deliveryOutcomeHeld)
		w.logger.Info("delivery held: its host is dropped", "activity", delivery.ActivityID, "host", host)
		return true, nil
	case lost:
		w.logger.Warn("host hold did not apply: claim lost or row terminal",
			"activity", delivery.ActivityID, "inbox", delivery.TargetInbox)
		return true, nil
	}
	return false, nil
}

// deliveryHostPaced labels a delivery (Group or legacy) the host gate
// refused a turn and sent back to the queue: the host's pace, its cap or a
// delivery 429 hold; nothing was sent.
const deliveryHostPaced = store.DeliveryClassHostPaced

// rateLimited retries a Group delivery the peer answered 429 after the
// peer's Retry-After or the backoff, whichever is longer, at most an hour,
// attempt-neutral: a rate limit is the peer pacing us, not a failed
// attempt, so it never counts, never poisons and moves no host clock. The
// backoff grows with the delivery's consecutive 429s (its attempts do not
// grow on a 429). The host's other deliveries wait as long: the POST's turn
// set the host's delivery hold for the same delay (groupRateLimitDelay).
func (w *Worker) rateLimited(ctx context.Context, delivery *store.OutboundDelivery, he ap.HTTPError) error {
	next := w.now().Add(w.groupRateLimitDelay(delivery)(he))
	_, applied, err := w.deliveries.ReleaseRateLimited(ctx, delivery.ActivityID, delivery.TargetInbox,
		classForStatus(he.StatusCode), he.Body, he.StatusCode, next, *delivery.ClaimedUntil)
	if err != nil {
		return fmt.Errorf("release rate-limited delivery %s: %w", delivery.ActivityID, err)
	}
	if applied {
		recordGroupDelivery(delivery, deliveryOutcomeRetried)
	}
	return nil
}

// maxRetryAfter bounds how long a peer's Retry-After can hold a delivery.
const maxRetryAfter = time.Hour

// groupRateLimitDelay is how long a 429 holds a Group delivery and its host:
// the longer of Retry-After and the backoff from the row's attempts plus
// its consecutive 429s, at most an hour.
func (w *Worker) groupRateLimitDelay(delivery *store.OutboundDelivery) func(ap.HTTPError) time.Duration {
	return func(he ap.HTTPError) time.Duration {
		return min(max(he.RetryAfter, w.backoff(delivery.Attempts+delivery.RateLimitedStreak)), maxRetryAfter)
	}
}

// legacyRateLimitDelay is how long a 429 to a legacy delivery holds its
// host: the longer of Retry-After and the backoff from the row's attempts,
// at most an hour. The row itself goes through releaseOrPoison.
func (w *Worker) legacyRateLimitDelay(delivery *store.OutboundDelivery) func(ap.HTTPError) time.Duration {
	return func(he ap.HTTPError) time.Duration {
		return min(max(he.RetryAfter, w.backoff(delivery.Attempts)), maxRetryAfter)
	}
}

// dedupeAccepted reports whether err is a dedupe answer classify settles
// as delivered (dedupeDelivered): the peer holds the activity.
func dedupeAccepted(err error, delivery *store.OutboundDelivery) bool {
	var he ap.HTTPError
	return stderrors.As(err, &he) && dedupeVerdictFor(he, delivery) == dedupeDelivered
}

// dedupeAnswer reports whether err is any dedupe answer, delivered or after
// a rejection: either way the host answered and holds the activity, which
// is an accepted delivery for its host's outage clocks.
func dedupeAnswer(err error, delivery *store.OutboundDelivery) bool {
	var he ap.HTTPError
	return stderrors.As(err, &he) && dedupeVerdictFor(he, delivery) != dedupeNone
}

// hostAttributableFailure reports whether a failed Group delivery POST is
// the host's (docs/PROTOCOL.md "Group delivery retry, outage and settle"): an answer other than 429, or a
// transport failure reaching the host (no connection, no such host, TLS, a
// timeout). A 429 (the host is alive and pacing us), a cancel (shutdown)
// and a local failure before or instead of the request (signing, encoding,
// the egress guard's refusal) are not.
func hostAttributableFailure(ctx context.Context, err error) bool {
	if ctx.Err() != nil || stderrors.Is(err, context.Canceled) {
		return false
	}
	var answered ap.HTTPError
	if stderrors.As(err, &answered) {
		return answered.StatusCode != http.StatusTooManyRequests
	}
	var refused errors.ValidationError
	if stderrors.As(err, &refused) {
		return false
	}
	var transport *url.Error
	return stderrors.As(err, &transport)
}

// recordAccepted records a delivery its host accepted (store
// RecordDeliverySuccess): the host's outage ends, and a dead host is
// restored. The accept's clocks commit before the restore, and a failed
// write is tried again up to acceptWriteTries times, so a lost accept does
// not keep the host's outage clock running. A write that still fails is
// logged and counted (MetricAcceptNotRecorded): the POST outcome itself is
// settled by classify, and the host's next accepted delivery records it
// again. The write is detached from ctx, so a shutdown right after the POST
// does not lose it.
func (w *Worker) recordAccepted(ctx context.Context, delivery *store.OutboundDelivery) {
	if w.hostContacts == nil {
		return
	}
	host := hostOf(delivery.TargetInbox)
	if host == "" {
		return
	}
	at := w.now()
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), hostRestoreTimeout)
	defer cancel()
	var err error
	for try := 1; try <= acceptWriteTries; try++ {
		if err = w.hostContacts.RecordDeliverySuccess(ctx, host, at); err == nil {
			return
		}
		if try == acceptWriteTries || ctx.Err() != nil {
			break
		}
		select {
		case <-ctx.Done():
		case <-time.After(w.acceptRetryDelay):
		}
	}
	MetricAcceptNotRecorded.Add(1)
	w.logger.Error("could not record an accepted delivery on its host",
		"host", host, "activity", delivery.ActivityID, "error", err)
}

// hostRestoreTimeout bounds recording an accepted delivery, every try
// together; the restore of a dead host it may run is among it.
const hostRestoreTimeout = 2 * time.Minute

// acceptWriteTries is how many times recordAccepted writes an accept.
const acceptWriteTries = 3

// defaultAcceptRetryDelay is the pause between those tries.
const defaultAcceptRetryDelay = 500 * time.Millisecond

// classifyGroup maps a Group delivery's POST outcome onto the Group
// delivery state machine (docs/PROTOCOL.md "Group delivery retry, outage and settle"): an accepted delivery (a
// 2xx, or a dedupe answer with no earlier rejection) is delivered; a dedupe
// answer after an earlier rejection, and a vote's vote_not_allowed, are
// terminal at once; a 429 is released attempt-neutral
// (rateLimited); a 410 from the follower's shared inbox drops the host gone;
// every other answer, and a transport failure reaching the host, is the
// host's failure (settleGroupFailure); a local failure is released with
// backoff and never counted (releaseOrPoison never poisons a Group row).
func (w *Worker) classifyGroup(ctx context.Context, delivery *store.OutboundDelivery, activity *store.OutboundActivity, err error) error {
	if err == nil {
		return w.deliverSuccess(ctx, delivery, activity, http.StatusAccepted)
	}
	var he ap.HTTPError
	if !stderrors.As(err, &he) {
		if !hostAttributableFailure(ctx, err) {
			return w.releaseOrPoison(ctx, delivery, store.DeliveryClassTransport, err.Error(), 0)
		}
		return w.settleGroupFailure(ctx, delivery, activity, store.GroupFailureHost, store.DeliveryClassTransport, err.Error(), 0)
	}
	switch dedupeVerdictFor(he, delivery) {
	case dedupeDelivered:
		return w.duplicateDelivered(ctx, delivery, activity, he)
	case dedupeAfterRejection:
		return w.groupDedupeAfterRejection(ctx, delivery, activity, he)
	}
	switch {
	case he.StatusCode == http.StatusTooManyRequests:
		return w.rateLimited(ctx, delivery, he)
	case he.StatusCode == http.StatusGone:
		shared := false
		if w.groupFollowers != nil {
			if shared, err = w.groupFollowers.IsSharedFollowerInbox(ctx, activity.ActorDID, delivery.TargetInbox); err != nil {
				return fmt.Errorf("410 of delivery %s: check shared inbox: %w", delivery.ActivityID, err)
			}
		}
		if shared {
			return w.settleGroupFailure(ctx, delivery, activity, store.GroupFailureGone,
				store.DeliveryClassInboxGone, he.Body, he.StatusCode)
		}
		return w.settleGroupFailure(ctx, delivery, activity, store.GroupFailureHost,
			store.DeliveryClassInboxGone, he.Body, he.StatusCode)
	case isGroupVote(delivery, activity) && isLemmyVoteNotAllowed(he):
		// The one 4xx that is terminal at once: Lemmy recorded the
		// activity id before refusing the vote, so a retry would only meet
		// the dedupe answer and read as delivered.
		return w.refuseVote(ctx, delivery, activity, he)
	case isLemmyVoteNotAllowed(he):
		return w.settleGroupFailure(ctx, delivery, activity, store.GroupFailureHost,
			store.DeliveryClassVoteNotAllowed, he.Body, he.StatusCode)
	}
	class := classForStatus(he.StatusCode)
	if he.StatusCode >= 400 && he.StatusCode < 500 && class == classForStatus(http.StatusBadRequest) {
		class = store.DeliveryClass4xx
	}
	return w.settleGroupFailure(ctx, delivery, activity, store.GroupFailureHost, class, he.Body, he.StatusCode)
}

// groupDedupeAfterRejection makes a Group delivery's dedupe answer that
// follows a recorded rejection terminal at once: the peer recorded the id
// before it refused, so every retry meets the same dedupe. A vote Undo's
// retraction is completed first (rejectVoteUndo); a vote refused
// vote_not_allowed (an operator redrive re-POSTs it) keeps that class; an
// owed kind settles as every owed settle does, cancelled
// store.CancelClassHostRefused with nothing recorded owed, counted and
// logged once at Warn; any other kind is poisoned.
func (w *Worker) groupDedupeAfterRejection(ctx context.Context, delivery *store.OutboundDelivery,
	activity *store.OutboundActivity, he ap.HTTPError) error {
	if isGroupVoteUndo(delivery, activity) {
		return w.rejectVoteUndo(ctx, delivery, activity, he)
	}
	if delivery.LastErrorClass == store.DeliveryClassVoteNotAllowed {
		return w.poison(ctx, delivery, store.DeliveryClassVoteNotAllowed, delivery.ResponseExcerpt, he.StatusCode)
	}
	owed, err := w.owedKind(ctx, activity)
	if err != nil {
		return err
	}
	if !owed {
		return w.poison(ctx, delivery, store.DeliveryClass4xx, he.Body, he.StatusCode)
	}
	const class = store.CancelClassHostRefused
	tx, err := w.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("cancel delivery %s: begin: %w", delivery.ActivityID, err)
	}
	defer func() { _ = tx.Rollback() }()
	_, applied, err := w.deliveries.CancelClaimedWithClassTx(ctx, tx,
		delivery.ActivityID, delivery.TargetInbox, class, *delivery.ClaimedUntil)
	if err != nil {
		return fmt.Errorf("cancel delivery %s: %w", delivery.ActivityID, err)
	}
	if !applied {
		w.logger.Warn("cancel did not apply: claim lost or row terminal",
			"activity", delivery.ActivityID, "inbox", delivery.TargetInbox, "class", class)
		return nil
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("cancel delivery %s: commit: %w", delivery.ActivityID, err)
	}
	metricCancelled.Add(1)
	MetricGroupSettledHostRefused.Add(1)
	recordGroupDelivery(delivery, deliveryOutcomeCancelled)
	w.logger.Warn("Group delivery cancelled host_refused: its host answered the dedupe body after refusing it",
		"activity", delivery.ActivityID, "inbox", delivery.TargetInbox, "group", activity.ActorDID,
		"rejected_status", *delivery.RejectedStatusCode, "status", he.StatusCode)
	return nil
}

// classify maps a legacy (bridged) delivery's POST outcome onto the retry
// taxonomy. A Group delivery's goes to classifyGroup.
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
	// Transport failure (dial/TLS/timeout), or a local failure before or
	// instead of the request (signing, request construction, the egress
	// guard): retried on the attempt cap.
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
		next := w.now().Add(w.backoff(delivery.Attempts))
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
// Like rejectVoteUndo, the hold has no attempt cap. A Group's Announce of a
// vote takes the same path, but marks no vote row.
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
	// A Group's Announce of a vote leaves the vote row alone: the Group's
	// other followers may have counted the vote.
	if isGroupDelivery(delivery) {
		w.logger.Info("announced vote refused by the peer",
			"activity", delivery.ActivityID, "inbox", delivery.TargetInbox,
			"class", store.DeliveryClassVoteNotAllowed)
		return w.poison(ctx, delivery, store.DeliveryClassVoteNotAllowed, he.Body, he.StatusCode)
	}
	if err := w.markVoteRefused(ctx, activity); err != nil {
		w.logger.Warn("vote refused by the peer but not marked refused locally; holding for the local write",
			"activity", delivery.ActivityID, "inbox", delivery.TargetInbox,
			"attempts", delivery.Attempts, "error", err)
		next := w.now().Add(w.backoff(delivery.Attempts))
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

// sameHostRotationWait bounds rotateInbox's in-place wait for a turn on the
// stored inbox's host: one interval at the slowest pace a follow-list
// override may set (hostgate.MinimumPerHostRPS), so a host's next token is
// inside it unless other callers are in line ahead.
var sameHostRotationWait = time.Duration(float64(time.Second) / hostgate.MinimumPerHostRPS)

// rotateInbox handles a 404/410 (classify retries a 401 without it):
// re-resolve the community's inbox ONCE bypassing the cache (an endpoint
// rotation must not become a poison), retry, then deliver-or-poison.
func (w *Worker) rotateInbox(ctx context.Context, delivery *store.OutboundDelivery, activity *store.OutboundActivity, signer *ap.Signer, first ap.HTTPError) error {
	fresh, ok := w.inboxes.(FreshInboxResolver)
	if !ok {
		return w.releaseOrPoison(ctx, delivery, store.DeliveryClassInboxGone, first.Body, first.StatusCode)
	}
	inbox, err := fresh.ResolveInboxFresh(ctx, delivery.OrderingKey)
	if err != nil {
		return w.releaseOrPoison(ctx, delivery, store.DeliveryClassInboxResolve, err.Error(), first.StatusCode)
	}

	// The second POST takes its own turn on the re-resolved inbox's host.
	//
	// On another host, a refusal parks the row attempt-neutral: the
	// first POST's 404/410 is not counted, and the next claim starts again
	// from the stored inbox.
	//
	// On the same host it waits in place for the host's next token instead,
	// bounded by sameHostRotationWait, by the claim's waitBudget (so the
	// lease never lapses under the wait) and by the claim's context, and is
	// then sent. A park would loop: the
	// first POST and this one share the host's pace and the delivery's key,
	// so on a host paced slower than the delivery pace (a follow-list
	// override) the next claim's first POST would spend the token on the
	// same 404 again, forever and attempt-neutral. When the bounded wait
	// gets no turn (a 429 hold, or the next slot past the bound), the row is
	// released counting the 404/410 as the attempt it is, as a gone inbox
	// with no re-resolve is, so the loop runs out of attempts.
	var turn *hostgate.Turn
	if host := inboxHost(inbox); hostgate.PacingKey(host) == hostgate.PacingKey(inboxHost(delivery.TargetInbox)) {
		waitCtx, cancel := context.WithTimeout(ctx, min(sameHostRotationWait, max(w.waitBudget(delivery), 0)))
		turn, err = w.gate.Wait(waitCtx, host, hostgate.Delivery, hostgate.MayCreateRow())
		cancel()
		if err != nil {
			if ctx.Err() != nil {
				return fmt.Errorf("wait for host slot for delivery %s: %w", delivery.ActivityID, ctx.Err())
			}
			w.logger.Info("re-resolved inbox on the same host got no turn in time; the gone inbox counts",
				"activity", delivery.ActivityID, "inbox", inbox, "error", err)
			return w.releaseOrPoison(ctx, delivery, store.DeliveryClassInboxGone, first.Body, first.StatusCode)
		}
	} else {
		var parked bool
		turn, parked, err = w.deliveryTurn(ctx, delivery, inbox)
		if parked || err != nil {
			return err
		}
	}
	if w.leaseLapsed(ctx, turn, delivery, inbox) {
		// The first POST got its 404/410, so this claim's attempt is spent
		// and counts, as when the same-host wait gets no turn. The release
		// is fenced on this claim's token.
		return w.releaseOrPoison(ctx, delivery, store.DeliveryClassInboxGone, first.Body, first.StatusCode)
	}
	err = w.sender.SendActivityAs(ctx, signer, inbox, json.RawMessage(activity.Payload))
	w.finishTurn(ctx, turn, delivery, postOutcome(ctx, delivery, err, w.legacyRateLimitDelay(delivery)))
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
	if recordGroupDelivery(delivery, deliveryOutcomeDelivered) {
		federationmetrics.RecordFanoutLag(time.Since(delivery.CreatedAt))
	}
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
	next := w.now().Add(w.backoff(delivery.Attempts))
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
// flips outbound_votes.delivered_state; an Undo success clears the row. A
// hosted Group's Announce of a vote or vote Undo settles the same way, by
// the activity it wraps.
func (w *Worker) voteCallback(ctx context.Context, activity *store.OutboundActivity) error {
	kind, id, payload := activity.Kind, activity.ActivityID, activity.Payload
	if activity.InnerKind.Valid {
		var announce struct {
			Object json.RawMessage `json:"object"`
		}
		if err := json.Unmarshal(activity.Payload, &announce); err != nil || len(announce.Object) == 0 {
			return nil
		}
		var inner struct {
			ID string `json:"id"`
		}
		if err := json.Unmarshal(announce.Object, &inner); err != nil {
			return nil
		}
		kind, id, payload = activity.InnerKind.String, inner.ID, announce.Object
	}
	// Only the vote row's own actor settles it: the Group's Announce of a
	// remote voter's activity (no inner author, or a bridged one) never
	// touches a persona's row, whatever vote id it names.
	author := activity.AuthorDID()
	switch kind {
	case "Like", "Dislike":
		vote, err := w.votes.GetByActivityID(ctx, id)
		if errors.IsNotFound(err) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("resolve vote for %s: %w", id, err)
		}
		if vote.ActorDID != author {
			return nil
		}
		if err := w.votes.SetDeliveredState(ctx, vote.VoteATURI, store.DeliveredStateDelivered); err != nil {
			return fmt.Errorf("flip vote %s delivered: %w", vote.VoteATURI, err)
		}
	case "Undo":
		// Resolved by inner id, so this deletes the withdrawn row even when a
		// replacement vote on the same post is live. That is why
		// RedrivePoisoned refuses an Undo a live vote has superseded: the peer
		// would drop the replacement while its row still reads delivered.
		innerID := innerObjectID(payload)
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
		if vote.ActorDID != author {
			return nil
		}
		if err := w.votes.Delete(ctx, vote.VoteATURI); err != nil {
			return fmt.Errorf("clear vote %s on undo: %w", vote.VoteATURI, err)
		}
	}
	return nil
}

// outOfMemory is SQLSTATE 53200. Postgres raises it both for a stored row too
// large to render and for transient server memory pressure.
const outOfMemory = "53200"

// payloadUnreadable reports whether err, from loading a delivery's activity,
// is Postgres refusing to render the stored row: out of memory (53200, which
// may be transient), a program limit (class 54) or a data exception (class
// 22, both deterministic). It returns the SQLSTATE.
func payloadUnreadable(err error) (string, bool) {
	var pqErr *pq.Error
	if !stderrors.As(err, &pqErr) {
		return "", false
	}
	code := string(pqErr.Code)
	return code, code == outOfMemory || strings.HasPrefix(code, "54") || strings.HasPrefix(code, "22")
}

// groupFailureBackoffShift starts a Group delivery's host-failure backoff
// two doublings up (2 minutes at the default 30s base, then doubling to the
// 1-hour cap): a host's refusal of one row is retried only after the host
// had time to answer the Group's other lines, so a refusal between two of
// the host's accepts is counted once, not twice.
const groupFailureBackoffShift = 2

// settleGroupFailure applies a Group delivery's failed POST to the state
// machine (store.SettleGroupFailure, one transaction under the host's
// contact lock): the row is released with its backoff, settled at
// MaxAttempts counted failures (an owed kind cancelled
// store.CancelClassHostRefused, another poisoned), or held with its host's
// other rows when the failure makes the host dead or the shared inbox
// answered 410. Each settle and each drop is logged once at Warn and
// counted.
func (w *Worker) settleGroupFailure(ctx context.Context, delivery *store.OutboundDelivery,
	activity *store.OutboundActivity, failure store.GroupFailure, class, excerpt string, status int) error {
	owed, err := w.owedKind(ctx, activity)
	if err != nil {
		return err
	}
	now := w.now()
	voteUndo := isGroupVoteUndo(delivery, activity)
	in := store.GroupFailureInput{
		ActivityID: delivery.ActivityID, TargetInbox: delivery.TargetInbox, Host: hostOf(delivery.TargetInbox),
		ClaimToken: *delivery.ClaimedUntil, Failure: failure, Owed: owed, SettleAfterLocalWrite: voteUndo,
		ErrorClass: class, Excerpt: excerpt, StatusCode: status,
		NextAttempt: now.Add(w.backoff(delivery.Attempts + groupFailureBackoffShift)), Now: now, MaxAttempts: w.maxAttempts,
	}
	if w.hostContacts == nil || in.Host == "" {
		// No host state: the worker cannot tell whether the host accepted
		// anything since the row's previous failure, so no failure can
		// count; it is released and never counted.
		return w.releaseOrPoison(ctx, delivery, class, excerpt, status)
	}
	result, err := store.SettleGroupFailure(ctx, w.db, in)
	if err != nil {
		// Nothing written: the claim lapses and the delivery is tried again.
		return fmt.Errorf("settle failure of delivery %s: %w", delivery.ActivityID, err)
	}
	next := result.Transition
	switch next.Action {
	case store.GroupActionHoldDead, store.GroupActionHoldGone:
		w.logger.Warn("follower host dropped; its Group deliveries are held",
			"host", in.Host, "reason", next.Host.DropReason, "activity", delivery.ActivityID,
			"outage_elapsed", next.Host.OutageElapsed, "held", result.HeldOthers)
	}
	if !result.Applied {
		w.logger.Warn("Group failure not written to its delivery: claim lost or row terminal",
			"activity", delivery.ActivityID, "inbox", delivery.TargetInbox, "class", class)
		return nil
	}
	switch next.Action {
	case store.GroupActionRelease:
		recordGroupDelivery(delivery, deliveryOutcomeRetried)
	case store.GroupActionSettle:
		if owed {
			metricCancelled.Add(1)
			MetricGroupSettledHostRefused.Add(1)
			recordGroupDelivery(delivery, deliveryOutcomeCancelled)
			w.logger.Warn("Group delivery cancelled host_refused: its host accepts other deliveries but kept refusing this one",
				"activity", delivery.ActivityID, "inbox", delivery.TargetInbox, "group", activity.ActorDID,
				"counted_failures", next.Row.CountedFailures, "failure_class", class, "status", status)
			return nil
		}
		if in.SettleAfterLocalWrite {
			// The settle was written as a refusal settlement hold: the
			// withdrawn vote's row is cleared before the Undo is poisoned,
			// as a delivered Undo clears it (rejectVoteUndo).
			if err := w.rejectVoteUndo(ctx, delivery, activity,
				ap.HTTPError{URL: delivery.TargetInbox, StatusCode: status, Body: excerpt}); err != nil {
				return err
			}
			MetricGroupSettledPoisoned.Add(1)
			w.logger.Warn("Group vote Undo settled: its host accepts other deliveries but kept refusing this one",
				"activity", delivery.ActivityID, "inbox", delivery.TargetInbox, "group", activity.ActorDID,
				"counted_failures", next.Row.CountedFailures, "failure_class", class, "status", status)
			return nil
		}
		metricPoisoned.Add(1)
		MetricGroupSettledPoisoned.Add(1)
		recordGroupDelivery(delivery, deliveryOutcomePoisoned)
		w.logger.Warn("Group delivery poisoned: its host accepts other deliveries but kept refusing this one",
			"activity", delivery.ActivityID, "inbox", delivery.TargetInbox, "group", activity.ActorDID,
			"counted_failures", next.Row.CountedFailures, "failure_class", class, "status", status)
	case store.GroupActionHoldDead, store.GroupActionHoldGone:
		recordGroupDelivery(delivery, deliveryOutcomeHeld)
	}
	return nil
}

// owedKindCandidate reports whether activity may be a Group Announce of an
// owed kind (store.IsHeldUntilRestoreInnerKind), or one with no inner kind,
// which is owed when it is a deleted Group's Delete{Group}.
func owedKindCandidate(activity *store.OutboundActivity) bool {
	return activity.Kind == ap.TypeAnnounce &&
		(!activity.InnerKind.Valid || store.IsHeldUntilRestoreInnerKind(activity.InnerKind.String))
}

// owedKind reports whether activity is a Group Announce of an owed kind:
// one whose inner kind is (store.IsHeldUntilRestoreInnerKind), or a deleted
// Group's Delete{Group}. The Group's other lifecycle Announces are not.
func (w *Worker) owedKind(ctx context.Context, activity *store.OutboundActivity) (bool, error) {
	if !owedKindCandidate(activity) {
		return false, nil
	}
	if activity.InnerKind.Valid {
		return true, nil
	}
	if w.hostedCommunities == nil {
		return false, nil
	}
	state, err := w.hostedCommunities.GetFederationState(ctx, activity.ActorDID)
	if errors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("read group %s of delivery %s: %w", activity.ActorDID, activity.ActivityID, err)
	}
	return w.groupDeleteOfItself(state, activity), nil
}

// releaseOrPoison reschedules a retryable failure with backoff, or poisons a
// legacy delivery once the attempt cap is reached (the claim already bumped
// attempts). A Group delivery reaches it for a local failure (signing,
// encoding, the egress guard, a database error, a shutdown, an
// out-of-memory read of its payload), and for a host failure when the
// worker has no host state (settleGroupFailure); either is never counted,
// moves no host clock and never poisons: it is released with the capped
// backoff.
func (w *Worker) releaseOrPoison(ctx context.Context, delivery *store.OutboundDelivery, class, excerpt string, status int) error {
	if !isGroupDelivery(delivery) && delivery.Attempts >= w.maxAttempts {
		return w.poison(ctx, delivery, class, excerpt, status)
	}
	next := w.now().Add(w.backoff(delivery.Attempts))
	_, applied, err := w.deliveries.Release(ctx, delivery.ActivityID, delivery.TargetInbox, class, excerpt, status, next, *delivery.ClaimedUntil)
	if err != nil {
		return fmt.Errorf("release delivery %s: %w", delivery.ActivityID, err)
	}
	if applied {
		recordGroupDelivery(delivery, deliveryOutcomeRetried)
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
	recordGroupDelivery(delivery, deliveryOutcomePoisoned)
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
	next := w.now().Add(parkDelay)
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
	next := w.now().Add(delay)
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

// isGroupDelivery reports whether delivery is Group-signed (enqueued by
// EnqueueGroupDelivery). KillSwitchCommunity is the discriminator: set, the
// row takes the Group gates (kill switch on the Group, claim-time federating
// check, follower-inbox check, no inbox re-resolve).
func isGroupDelivery(delivery *store.OutboundDelivery) bool {
	return delivery.KillSwitchCommunity != ""
}

// Group delivery outcomes recorded on the federation metrics.
const (
	deliveryOutcomeDelivered = "delivered"
	deliveryOutcomeRetried   = "retried"
	deliveryOutcomePoisoned  = "poisoned"
	deliveryOutcomeCancelled = "cancelled"
	// deliveryOutcomeHeld: held at claim because its host is dropped.
	deliveryOutcomeHeld = "held"
)

// recordGroupDelivery counts an applied outcome of a Group-signed delivery
// for its target inbox's host on the federation metrics, and reports whether
// delivery is Group-signed.
func recordGroupDelivery(delivery *store.OutboundDelivery, outcome string) bool {
	if !isGroupDelivery(delivery) {
		return false
	}
	federationmetrics.RecordDelivery(deliveryMetricHost(delivery.TargetInbox), outcome)
	return true
}

// deliveryHostUnparseable is the metrics host of an inbox with no parseable
// host.
const deliveryHostUnparseable = "unparseable"

// deliveryMetricHost is the host a delivery to inbox counts under: the
// inbox's lowercased host, never the raw URL.
func deliveryMetricHost(inbox string) string {
	if host := hostOf(inbox); host != "" {
		return host
	}
	return deliveryHostUnparseable
}

// groupFederating reports whether the Group groupDID still federates. With no
// HostedCommunities configured it does not: a Group delivery is never sent
// unchecked.
func (w *Worker) groupFederating(ctx context.Context, groupDID string) (bool, error) {
	if w.hostedCommunities == nil {
		return false, nil
	}
	_, err := w.hostedCommunities.GetFederating(ctx, groupDID, w.nativeCommunityFederation)
	if errors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("check group %s federates: %w", groupDID, err)
	}
	return true, nil
}

// groupDeliveryAllowed reports whether the claimed Group activity may go
// out: its Group federates, or the activity is the deleted Group's Announce of
// its own Delete{Group} (groupDeleteOfItself), or a removed Group's moderation
// Announce{Delete} (groupModerationDeleteWhileRemoved).
func (w *Worker) groupDeliveryAllowed(ctx context.Context, activity *store.OutboundActivity) (bool, error) {
	federating, err := w.groupFederating(ctx, activity.ActorDID)
	if err != nil || federating {
		return federating, err
	}
	if w.hostedCommunities == nil || !w.nativeCommunityFederation || activity.Kind != ap.TypeAnnounce {
		return false, nil
	}
	state, err := w.hostedCommunities.GetFederationState(ctx, activity.ActorDID)
	if errors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("check group %s deletion: %w", activity.ActorDID, err)
	}
	return w.groupDeleteOfItself(state, activity) || w.groupModerationDeleteWhileRemoved(state, activity), nil
}

// groupDeleteOfItself is the deleted Group's delivery that goes out while its
// Group does not federate (a removed Group's sibling exception is
// groupModerationDeleteWhileRemoved): the switch is on, the Group is minted and deleted,
// and the activity is the Group's Announce of a Delete whose object is the
// Group's actor id (a moderator's deletion of the Group, the shape Lemmy
// 0.19 federates a community deletion in). Every other activity of a deleted
// Group, and a Delete{Group} of a Group that is only frozen or removed, is
// cancelled. The delivery still passes deliverChecked's follower-inbox
// check. A payload that does not parse is logged and is not the exception.
func (w *Worker) groupDeleteOfItself(state store.FederationState, activity *store.OutboundActivity) bool {
	community := state.Community
	if !w.nativeCommunityFederation || !state.GroupMinted || community == nil || community.DeletedAt == nil ||
		community.ActorID == "" || activity.Kind != ap.TypeAnnounce {
		return false
	}
	announce, err := ap.ParseObject(activity.Payload)
	if err != nil {
		w.logger.Warn("deleted Group's Announce does not parse; cancelled with its Group's other work",
			"activity", activity.ActivityID, "group_did", activity.ActorDID, "error", err)
		return false
	}
	if announce.Type != ap.TypeAnnounce || announce.Actor == nil || announce.Actor.ID != community.ActorID {
		return false
	}
	deleted := announce.Object
	return deleted != nil && deleted.Type == ap.TypeDelete && deleted.Actor != nil && deleted.Actor.ID != "" &&
		deleted.Object != nil && deleted.Object.ID == community.ActorID
}

// groupModerationDeleteWhileRemoved reports whether activity is a removed
// Group's moderation Announce{Delete} that passes the claim-time check (docs/PROTOCOL.md "Coves instance takedowns"): the Group is removed but otherwise would federate
// (store.FederationState.AnnouncesRemovalsOnly, the predicate the fan-out
// reads when it announces the Delete), and the activity is the Group's
// Announce of a moderation Delete of a subject (inner_kind
// store.InnerKindModerationDelete). A removed Group still tells
// its followers which subjects were taken down; every other delivery of it,
// a restore's Undo{Delete} included, is cancelled and owed to its replay. A
// federating Group's work is left to the normal path. The service Person's
// Delete of a subject whose remote author deleted their account records its
// subject (object_at_uri; a removal's names none) and is not the exception:
// an ingest-time Delete{Person} in a removed Group records it owed, so the
// claim-time cancel does the same. A payload that does not parse is logged
// and is not the exception.
func (w *Worker) groupModerationDeleteWhileRemoved(state store.FederationState, activity *store.OutboundActivity) bool {
	community := state.Community
	if !state.AnnouncesRemovalsOnly(w.nativeCommunityFederation) ||
		community.ActorID == "" || activity.Kind != ap.TypeAnnounce || activity.ObjectATURI != "" ||
		!activity.InnerKind.Valid || activity.InnerKind.String != store.InnerKindModerationDelete {
		return false
	}
	announce, err := ap.ParseObject(activity.Payload)
	if err != nil {
		w.logger.Warn("removed Group's moderation Announce does not parse; cancelled with its Group's other work",
			"activity", activity.ActivityID, "group_did", activity.ActorDID, "error", err)
		return false
	}
	if announce.Type != ap.TypeAnnounce || announce.Actor == nil || announce.Actor.ID != community.ActorID {
		return false
	}
	deleted := announce.Object
	return deleted != nil && deleted.Type == ap.TypeDelete && deleted.Actor != nil && deleted.Actor.ID != "" &&
		deleted.Object != nil && deleted.Object.ID != "" && deleted.Object.ID != community.ActorID
}

// isGroupFollowerInbox reports whether inbox follows the Group groupDID. With
// no GroupFollowers configured nothing does.
func (w *Worker) isGroupFollowerInbox(ctx context.Context, groupDID, inbox string) (bool, error) {
	if w.groupFollowers == nil {
		return false, nil
	}
	follower, err := w.groupFollowers.IsFollowerInbox(ctx, groupDID, inbox)
	if err != nil {
		return false, fmt.Errorf("check follower inbox of group %s: %w", groupDID, err)
	}
	return follower, nil
}

// cancelGroupNotFederating cancels the claimed Group delivery under its
// fencing token, labelled group_not_federating. When it is the Group's Accept
// of a Follow, the follower's row goes in the same transaction unless an
// earlier Accept of it was delivered or a newer one is still pending: the
// peer never saw this follow accepted, so the row would let the Group's later
// work through to an inbox whose subscription is still pending there.
//
// The transaction first locks the hosted community's row exclusively and
// rechecks federation from it. A Group that federates again by then (resumed,
// perhaps with a new Follow committed since the worker's check), or a
// delivery that by then is its deleted Group's Announce of its own
// Delete{Group} (groupDeleteOfItself) or a removed Group's moderation
// Announce{Delete} (groupModerationDeleteWhileRemoved), has nothing
// cancelled or deleted: the claim is released so the delivery goes out on
// its next claim. Otherwise the lock holds off a resume, a Follow's recheck and
// any other cancel of the Group's deliveries until this one commits, so the
// cleanup sees every earlier cancel and no Follow lands under it.
func (w *Worker) cancelGroupNotFederating(ctx context.Context, delivery *store.OutboundDelivery, activity *store.OutboundActivity) error {
	const class = store.CancelClassGroupNotFederating
	tx, err := w.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("cancel delivery %s: begin: %w", delivery.ActivityID, err)
	}
	defer func() { _ = tx.Rollback() }()
	var state store.FederationState
	if w.hostedCommunities != nil {
		state, err = w.hostedCommunities.GetFederationStateForUpdateTx(ctx, tx, activity.ActorDID)
		if err != nil && !errors.IsNotFound(err) {
			return fmt.Errorf("cancel delivery %s: recheck group %s federates: %w", delivery.ActivityID, activity.ActorDID, err)
		}
	}
	if state.Federates(w.nativeCommunityFederation) || w.groupDeleteOfItself(state, activity) ||
		w.groupModerationDeleteWhileRemoved(state, activity) {
		if err := tx.Rollback(); err != nil {
			return fmt.Errorf("cancel delivery %s: rollback: %w", delivery.ActivityID, err)
		}
		return w.releaseGroupFederatingAgain(ctx, delivery)
	}
	// The transition this Announce carried is owed to the resume replay
	// (update_owed, delete_owed, undo_owed, an owed ban or role record),
	// recorded before the delivery row
	// is touched; it rolls back with a cancel that does not apply.
	if err := store.RecordOwedFromCancelledAnnounceTx(ctx, tx, activity); err != nil {
		return fmt.Errorf("cancel delivery %s: %w", delivery.ActivityID, err)
	}
	_, applied, err := w.deliveries.CancelClaimedWithClassTx(ctx, tx,
		delivery.ActivityID, delivery.TargetInbox, class, *delivery.ClaimedUntil)
	if err != nil {
		return fmt.Errorf("cancel delivery %s: %w", delivery.ActivityID, err)
	}
	if !applied {
		w.logger.Warn("cancel did not apply: claim lost or row terminal",
			"activity", delivery.ActivityID, "inbox", delivery.TargetInbox, "class", class)
		return nil
	}
	followerRemoved := false
	if activity.Kind == ap.TypeAccept && w.groupFollowers != nil {
		// The payload is the Accept the ingest built; one that names no
		// follower cannot be retried into shape, so the cancel stands and
		// the row is left, logged.
		follower, err := acceptedFollower(activity.Payload)
		if err != nil {
			w.logger.Error("cancelled Group Accept names no follower; follower row left",
				"activity", delivery.ActivityID, "group", activity.ActorDID, "error", err)
		} else {
			followerRemoved, err = w.groupFollowers.DeleteUnconfirmedTx(ctx, tx, activity.ActorDID, follower)
			if err != nil {
				return fmt.Errorf("cancel delivery %s: %w", delivery.ActivityID, err)
			}
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("cancel delivery %s: commit: %w", delivery.ActivityID, err)
	}
	// A cancelled Update put the subject's served object back to the
	// version the peers hold (store.RecordOwedFromCancelledAnnounceTx).
	if w.groupCache != nil {
		w.groupCache.Invalidate(activity.ActorDID)
	}
	metricCancelled.Add(1)
	recordGroupDelivery(delivery, deliveryOutcomeCancelled)
	w.logger.Info("Group delivery cancelled",
		"activity", delivery.ActivityID, "inbox", delivery.TargetInbox, "group", activity.ActorDID,
		"class", class, "follower_removed", followerRemoved)
	return nil
}

// releaseGroupFederatingAgain gives back the claim on a Group delivery whose
// Group federates again by the time its cancel rechecked, attempt-neutral and
// due now: the next claim sends it.
func (w *Worker) releaseGroupFederatingAgain(ctx context.Context, delivery *store.OutboundDelivery) error {
	_, applied, err := w.deliveries.ReleaseParked(ctx, delivery.ActivityID, delivery.TargetInbox,
		"group_federating_again", "Group federates again; cancel withdrawn", 0, w.now(), *delivery.ClaimedUntil)
	if err != nil {
		return fmt.Errorf("release delivery %s: %w", delivery.ActivityID, err)
	}
	w.logger.Info("Group federates again; delivery released, not cancelled",
		"activity", delivery.ActivityID, "inbox", delivery.TargetInbox, "applied", applied)
	return nil
}

// acceptedFollower is the actor of the Follow a Group's Accept embeds.
func acceptedFollower(payload []byte) (string, error) {
	accept, err := ap.ParseObject(payload)
	if err != nil {
		return "", fmt.Errorf("parse Group Accept: %w", err)
	}
	if accept.Object == nil || accept.Object.Actor == nil || accept.Object.Actor.ID == "" {
		return "", stderrors.New("the Group Accept embeds no Follow actor")
	}
	return accept.Object.Actor.ID, nil
}

// consentBlocked reports whether an outward delivery for actorDID may not go
// out now. The check is split by actor table: a persona (ap_actors) is
// blocked when disabled, delivery-paused, or opted out of federation (a
// missing pref MEANS default-on); a bridged actor (bridged_actors, the inner
// author of a Group Announce of its activity) when its consent_state is
// nobridge or deleted, or a standing account `!takedown` label is on its DID;
// a DID in neither table is blocked. A takedown pause, or a bridged actor's
// takedown label, holds the delivery (holdOnPause); every other block
// cancels it.
func (w *Worker) consentBlocked(ctx context.Context, actorDID string) (bool, error) {
	actor, err := w.actors.GetByDID(ctx, actorDID)
	if err != nil {
		if !errors.IsNotFound(err) {
			return false, fmt.Errorf("load actor %s: %w", actorDID, err)
		}
		if w.db == nil {
			return true, nil // no bridged actors to read: cannot deliver
		}
		state, err := store.ReadBridgedAuthorState(ctx, w.db, actorDID)
		if err != nil {
			return false, err
		}
		return state.Blocked(), nil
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

// moderatorCannotAct reports whether the moderator who acts a Group's
// moderation Announce cannot act it now (moderationactor.Standing.CanAct,
// the predicate the fan-out resolves actors with): no longer on the Group's
// roster, no persona that can send (disabled, delivery-paused, takedown-
// paused or tombstoned), or opted out of federation.
func (w *Worker) moderatorCannotAct(ctx context.Context, groupDID, moderatorDID string) (bool, error) {
	standing, err := moderationactor.NewStoreLookup(w.db).Standing(ctx, groupDID, moderatorDID)
	if err != nil {
		return false, err
	}
	return !standing.CanAct(), nil
}

// reassignModerationToServicePerson rebuilds the claimed moderation Announce
// (a removal's Delete, a ban's Block or a roster Add; a restore's or an
// unban's Undo and a roster Remove are always the service Person's) for
// the service moderation Person in place of its moderator, who cannot act,
// and stores it with no inner author, so this delivery and every later one
// of the activity go out as the service Person's while each keeps its place
// in its (Group, inbox) queue; a delivery already sent is not sent again.
// The stored payload is rewritten once (the one exception to outbound
// payloads never changing): GET /ap/activity serves the service Person's
// version from then on. The rebuild is deterministic, so a concurrent claim
// of another inbox that rebuilt first is the same activity. With no service
// Person to act (its name taken), the delivery is cancelled and its removal
// recorded owed (cancelModerationActorAbsent), and nil is returned.
func (w *Worker) reassignModerationToServicePerson(ctx context.Context, delivery *store.OutboundDelivery,
	activity *store.OutboundActivity) (*store.OutboundActivity, error) {
	serviceActorID, err := w.serviceModerationActorID(ctx)
	if err != nil {
		return nil, err
	}
	if serviceActorID == "" {
		return nil, w.cancelModerationActorAbsent(ctx, delivery, activity)
	}
	return w.reassignModerationTo(ctx, delivery, activity, serviceActorID)
}

// serviceModerationActorID is the service moderation Person's actor id, ""
// when it is absent.
func (w *Worker) serviceModerationActorID(ctx context.Context) (string, error) {
	service, err := w.actors.GetByDID(ctx, store.ModerationPersonDID)
	switch {
	case err == nil:
		return service.ActorID, nil
	case errors.IsNotFound(err):
		return "", nil
	default:
		return "", fmt.Errorf("read the service moderation Person: %w", err)
	}
}

// reassignModerationTo rewrites the moderation activity for serviceActorID
// (store.ReassignModerationActivityTx) and returns it as rewritten.
func (w *Worker) reassignModerationTo(ctx context.Context, delivery *store.OutboundDelivery,
	activity *store.OutboundActivity, serviceActorID string) (*store.OutboundActivity, error) {
	payload, err := GroupModerationAnnounceAs(activity.Payload, serviceActorID)
	if err != nil {
		return nil, fmt.Errorf("rebuild moderation activity %s for the service Person: %w", delivery.ActivityID, err)
	}
	tx, err := w.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("begin reassigning moderation activity %s: %w", delivery.ActivityID, err)
	}
	defer func() { _ = tx.Rollback() }()
	reassigned, err := store.ReassignModerationActivityTx(ctx, tx, activity.ActivityID, activity.AuthorDID(), payload)
	if err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit reassigning moderation activity %s: %w", delivery.ActivityID, err)
	}
	if reassigned {
		w.logger.Info("moderation activity reassigned to the service Person: its moderator cannot act",
			"activity", activity.ActivityID, "kind", activity.AuthorKind())
	}
	rebuilt := *activity
	rebuilt.Payload = payload
	rebuilt.InnerAuthorDID = sql.NullString{}
	return &rebuilt, nil
}

// cancelModerationActorAbsent cancels a claimed moderation delivery that
// nobody can act (its moderator cannot, and the service Person is absent)
// and, in the same transaction, records the subject's removal partly
// announced (store.RecordOwedFromCancelledAnnounceTx), so the Group's retry
// pass (fanout.Service.RetryOwed) sends the removal state again once
// someone can act it; a ban's Block or a roster Add records its ban or role
// record owed, so the reconciler's retry pass sends the record's state once
// the service Person is back (hostedcommunities RetryOwedModeration).
// Lock order: the Group's hosted_communities row, the
// subject's state row, then the delivery row.
func (w *Worker) cancelModerationActorAbsent(ctx context.Context, delivery *store.OutboundDelivery,
	activity *store.OutboundActivity) error {
	const class = store.CancelClassModerationActorAbsent
	tx, err := w.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("cancel delivery %s: begin: %w", delivery.ActivityID, err)
	}
	defer func() { _ = tx.Rollback() }()
	if w.hostedCommunities != nil {
		if _, err := w.hostedCommunities.GetFederationStateForUpdateTx(ctx, tx, activity.ActorDID); err != nil &&
			!errors.IsNotFound(err) {
			return fmt.Errorf("cancel delivery %s: lock group %s: %w", delivery.ActivityID, activity.ActorDID, err)
		}
	}
	if err := store.RecordOwedFromCancelledAnnounceTx(ctx, tx, activity); err != nil {
		return fmt.Errorf("cancel delivery %s: %w", delivery.ActivityID, err)
	}
	_, applied, err := w.deliveries.CancelClaimedWithClassTx(ctx, tx,
		delivery.ActivityID, delivery.TargetInbox, class, *delivery.ClaimedUntil)
	if err != nil {
		return fmt.Errorf("cancel delivery %s: %w", delivery.ActivityID, err)
	}
	if !applied {
		w.logger.Warn("cancel did not apply: claim lost or row terminal",
			"activity", delivery.ActivityID, "inbox", delivery.TargetInbox, "class", class)
		return nil
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("cancel delivery %s: commit: %w", delivery.ActivityID, err)
	}
	metricCancelled.Add(1)
	recordGroupDelivery(delivery, deliveryOutcomeCancelled)
	w.logger.Error("moderation delivery cancelled and recorded owed: its moderator cannot act and the service moderation Person is absent",
		"activity", delivery.ActivityID, "inbox", delivery.TargetInbox, "group", activity.ActorDID, "class", class)
	return nil
}

// blockEnded reports whether the Block a Group's Announce payload embeds
// has an endTime that is not after now. A Block with no endTime (a
// permanent ban) or one that does not decode has not ended.
func blockEnded(payload []byte, now time.Time) bool {
	var announce struct {
		Object struct {
			EndTime string `json:"endTime"`
		} `json:"object"`
	}
	if err := json.Unmarshal(payload, &announce); err != nil || announce.Object.EndTime == "" {
		return false
	}
	endTime, err := time.Parse(time.RFC3339Nano, announce.Object.EndTime)
	return err == nil && !endTime.After(now)
}

// cancelEndedBlock cancels a claimed Announce of a ban's Block whose
// endTime has passed (store.CancelClassBlockEnded): PieFed's ban_user
// stores a ban with a past endTime as permanent, and a peer that has the
// Block expired it at its endTime, so nothing is owed.
func (w *Worker) cancelEndedBlock(ctx context.Context, delivery *store.OutboundDelivery, activity *store.OutboundActivity) error {
	const class = store.CancelClassBlockEnded
	tx, err := w.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("cancel delivery %s: begin: %w", delivery.ActivityID, err)
	}
	defer func() { _ = tx.Rollback() }()
	_, applied, err := w.deliveries.CancelClaimedWithClassTx(ctx, tx,
		delivery.ActivityID, delivery.TargetInbox, class, *delivery.ClaimedUntil)
	if err != nil {
		return fmt.Errorf("cancel delivery %s: %w", delivery.ActivityID, err)
	}
	if !applied {
		w.logger.Warn("cancel did not apply: claim lost or row terminal",
			"activity", delivery.ActivityID, "inbox", delivery.TargetInbox, "class", class)
		return nil
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("cancel delivery %s: commit: %w", delivery.ActivityID, err)
	}
	metricCancelled.Add(1)
	recordGroupDelivery(delivery, deliveryOutcomeCancelled)
	w.logger.Info("ban Block delivery cancelled: its endTime has passed",
		"activity", delivery.ActivityID, "inbox", delivery.TargetInbox, "group", activity.ActorDID, "class", class)
	return nil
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

// isModeration reports whether kind is a moderation Announce's inner kind
// (store.ModerationInnerKinds).
func isModeration(kind string) bool { return slices.Contains(store.ModerationInnerKinds, kind) }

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
// means: a recorded rejection outranks an unanswered POST. Short of a
// recorded rejection, a Group delivery's dedupe answer is delivered
// (docs/PROTOCOL.md "Group delivery retry, outage and settle": a dedupe answer is an accepted delivery).
func dedupeVerdictFor(he ap.HTTPError, delivery *store.OutboundDelivery) dedupeVerdict {
	if he.StatusCode != http.StatusBadRequest || !isLemmyDedupeBody(he.Body) {
		return dedupeNone
	}
	switch {
	case delivery.RejectedStatusCode != nil:
		return dedupeAfterRejection
	case isGroupDelivery(delivery):
		return dedupeDelivered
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

// isGroupVote reports whether a Group delivery is the Group's Announce of a
// Like or Dislike. Lemmy verifies the inner activity of an Announce and
// answers its refusal to the Announce.
func isGroupVote(delivery *store.OutboundDelivery, activity *store.OutboundActivity) bool {
	return isGroupDelivery(delivery) && activity.Kind == ap.TypeAnnounce &&
		(activity.InnerKind.String == ap.TypeLike || activity.InnerKind.String == ap.TypeDislike)
}

// isGroupVoteUndo reports whether a Group delivery is the Group's Announce
// of a vote's Undo: the Undo embeds the Like or Dislike, or, re-announced
// from a remote voter, may name it by id.
func isGroupVoteUndo(delivery *store.OutboundDelivery, activity *store.OutboundActivity) bool {
	if !isGroupDelivery(delivery) || activity.Kind != ap.TypeAnnounce || activity.InnerKind.String != ap.TypeUndo {
		return false
	}
	var announce struct {
		Object struct {
			Object json.RawMessage `json:"object"`
		} `json:"object"`
	}
	if err := json.Unmarshal(activity.Payload, &announce); err != nil {
		return false
	}
	var undone struct {
		Type string `json:"type"`
	}
	if err := json.Unmarshal(announce.Object.Object, &undone); err != nil {
		var id string
		return json.Unmarshal(announce.Object.Object, &id) == nil && id != ""
	}
	return undone.Type == ap.TypeLike || undone.Type == ap.TypeDislike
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
