package ingest

import (
	"context"
	stderrors "errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"runtime/debug"
	"sync"
	"time"

	"tidepool/internal/ap"
	"tidepool/internal/covesreports"
	"tidepool/internal/errors"
	"tidepool/internal/hostgate"
	"tidepool/internal/identity"
	"tidepool/internal/materialize"
	"tidepool/internal/store"
)

// Queue defaults, overridable through QueueOptions.
const (
	defaultWorkers        = 4
	defaultMaxAttempts    = 3
	defaultRetryBaseDelay = 30 * time.Second
	defaultMaxRetryDelay  = time.Hour
	defaultLease          = 2 * time.Minute
	defaultParkDelay      = 2 * time.Minute
	// maxCovesRetryAfterPark bounds how long Coves's Retry-After parks a
	// throttled event (a Flag rides its Group's direct ordering key), as
	// outbound's maxRetryAfter bounds a peer's.
	maxCovesRetryAfterPark = time.Hour
	defaultPollInterval    = time.Second
	// bookkeepingTimeout bounds the outcome-recording writes, which run on a
	// context detached from the worker's (see processNext) so a completed
	// event is durably acked even as the pool is shutting down.
	bookkeepingTimeout = 10 * time.Second
	// defaultProbeTimeout bounds the deferrer's ObjectNotServed probe, which
	// runs on its own context so a slow host cannot spend the bookkeeping
	// context the outcome is then written on.
	defaultProbeTimeout = 10 * time.Second
)

// Processor consumes one claimed inbox event. *Handler implements it.
// Return contract: nil or IsSkip → processed; IsValidation → poisoned;
// ErrMintRateExceeded, ErrGroupFollowsHeld, *identity.PLCRateLimitedError or
// a byte-store failure
// (errors.IsBlobStoreUnavailable) → parked for a fixed delay and retried at
// no attempt cost, for as long as the throttling or outage lasts.
// With a Deferrer, anything else that is host-gone is deferred out of the
// queue on that attempt (processed), and an object its live host does not
// serve is a skip. The rest is retried with backoff until the attempt cap,
// then deferred when the deferrer takes it, else poisoned. A host-gone event
// the deferrer refuses is retried like any other failure; one whose deferral
// the deferrer fails to write is retried with backoff, even at the cap.
// A panic is recovered and retried like any other failure, but poisoned at
// the cap, never deferred.
// All of this holds only if the outcome write lands. It is tried once; when it
// fails the claim lapses, and the event is redelivered below the cap but
// poisoned as abandoned at it, whatever the outcome was.
type Processor interface {
	Process(ctx context.Context, event *store.InboxEvent) error
}

// QueueOptions configures NewQueue. Events and Processor are required.
type QueueOptions struct {
	Events    store.InboxEvents
	Processor Processor
	// Workers is the pool size (default 4). Ordering stays correct at any
	// size: ClaimNext never hands out an event whose ordering key has an
	// older pending sibling.
	Workers int
	// MaxAttempts defers or poisons an event after this many failed claims
	// (default 3). Claims whose worker died count too; an event whose last
	// one did is poisoned by ClaimNext.
	MaxAttempts int
	// RetryBaseDelay is the first backoff step, doubling per attempt up to
	// an hour (default 30s).
	RetryBaseDelay time.Duration
	// Lease is how long a claim lasts before a crashed worker's event
	// becomes claimable again (or, at MaxAttempts, is poisoned after a short
	// grace); it also bounds one event's processing time (default 2m).
	Lease time.Duration
	// ParkDelay is how long a throttled event waits before its next claim
	// (default 2m). Jitter of up to a quarter of it goes on top.
	ParkDelay time.Duration
	// PollInterval is the idle re-check period (default 1s). The inbox also
	// nudges the pool on every enqueue, so this is only the fallback for
	// retries and missed nudges.
	PollInterval time.Duration
	Logger       *slog.Logger
	// Deferrer moves a failing event out of the queue (nil = no deferral:
	// failures retry until the cap, then poison).
	Deferrer EventDeferrer
}

// EventDeferrer moves a failing inbox event out of its community's queue so
// one dead or broken origin does not stall the events behind it. *Backfill
// implements it. Only announced content is deferrable: a vote, delete or undo
// that depends on deferred content is not, and can be poisoned at the
// attempt cap while that content waits for its retry (intentional trade-off).
type EventDeferrer interface {
	// DeferEvent keeps event's content for a later retry outside the queue.
	// deferred is false when the event is not deferrable; it is true also
	// when the content already had a deferred row, which the deferral
	// refreshes. An error means the deferral was not written.
	DeferEvent(ctx context.Context, event *store.InboxEvent, cause error) (deferred bool, err error)
	// ObjectNotServed reports whether cause is a fetch of event's own
	// content that its host, still up, does not serve as ActivityPub. It
	// probes the host over the network, bounded by ctx.
	ObjectNotServed(ctx context.Context, event *store.InboxEvent, cause error) bool
}

// Queue is the durable ingestion work loop: a worker pool draining
// inbox_events (the postgres-backed queue — no external broker), with
// per-community serial ordering, retry with backoff, deferral of failing
// content out of the queue (with a Deferrer), and poison handling.
type Queue struct {
	events         store.InboxEvents
	processor      Processor
	workers        int
	maxAttempts    int
	retryBaseDelay time.Duration
	lease          time.Duration
	parkDelay      time.Duration
	pollInterval   time.Duration
	logger         *slog.Logger
	deferrer       EventDeferrer
	// probeTimeout bounds ObjectNotServed's probe (default 10s); a test
	// seam.
	probeTimeout time.Duration

	nudge chan struct{}
	// now is a test seam for retry and park scheduling.
	now func() time.Time
}

// NewQueue validates options and builds a Queue.
func NewQueue(opts QueueOptions) (*Queue, error) {
	if opts.Events == nil {
		return nil, errors.NewValidationError("events", "must not be nil")
	}
	if opts.Processor == nil {
		return nil, errors.NewValidationError("processor", "must not be nil")
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	q := &Queue{
		events:         opts.Events,
		processor:      opts.Processor,
		workers:        opts.Workers,
		maxAttempts:    opts.MaxAttempts,
		retryBaseDelay: opts.RetryBaseDelay,
		lease:          opts.Lease,
		parkDelay:      opts.ParkDelay,
		pollInterval:   opts.PollInterval,
		logger:         logger,
		deferrer:       opts.Deferrer,
		probeTimeout:   defaultProbeTimeout,
		nudge:          make(chan struct{}, 1),
		now:            time.Now,
	}
	if q.workers <= 0 {
		q.workers = defaultWorkers
	}
	if q.maxAttempts <= 0 {
		q.maxAttempts = defaultMaxAttempts
	}
	if q.retryBaseDelay <= 0 {
		q.retryBaseDelay = defaultRetryBaseDelay
	}
	if q.lease <= 0 {
		q.lease = defaultLease
	}
	if q.parkDelay <= 0 {
		q.parkDelay = defaultParkDelay
	}
	if q.pollInterval <= 0 {
		q.pollInterval = defaultPollInterval
	}
	return q, nil
}

// Nudge wakes the worker pool without waiting for the poll interval. The
// inbox calls it after every enqueue (same process, no broker round-trip).
func (q *Queue) Nudge() {
	select {
	case q.nudge <- struct{}{}:
	default:
	}
}

// Run drives the worker pool until ctx is cancelled.
func (q *Queue) Run(ctx context.Context) {
	var wg sync.WaitGroup
	for i := 0; i < q.workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			q.workerLoop(ctx)
		}()
	}
	wg.Wait()
}

// workerLoop drains the queue, then sleeps until a nudge or the poll tick.
func (q *Queue) workerLoop(ctx context.Context) {
	ticker := time.NewTicker(q.pollInterval)
	defer ticker.Stop()
	for {
		// Drain: keep claiming while there is work.
		for {
			if ctx.Err() != nil {
				return
			}
			claimed := q.processNext(ctx)
			if !claimed {
				break
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-q.nudge:
		case <-ticker.C:
		}
	}
}

// processNext claims and processes one event, reporting whether anything
// was claimed or poisoned at claim (false = queue idle). Every outcome is
// recorded on the row; bookkeeping failures are logged, never fatal — the
// lease expiry re-delivers the event, or poisons it at the attempt cap.
func (q *Queue) processNext(ctx context.Context) bool {
	event, err := q.events.ClaimNext(ctx, q.lease, q.maxAttempts)
	if err != nil {
		if !errors.IsNotFound(err) && ctx.Err() == nil {
			q.logger.Error("claim next inbox event", "error", err)
		}
		return false
	}

	// Cascade the wakeup: this worker is now busy, so nudge an idle peer to
	// claim the next event instead of leaving a burst of enqueues to drain
	// one worker at a time. ClaimNext's NotFound path (empty queue) does not
	// nudge, so this self-terminates.
	q.Nudge()

	if event.FailedAt != nil {
		// ClaimNext poisoned it: its last claim lapsed at the attempt cap.
		q.logger.Error("inbox event poisoned (abandoned at the attempt cap)",
			"activity_id", event.ActivityID, "type", event.Type,
			"attempts", event.Attempts)
		return true
	}

	// The lease ClaimNext stamped is this attempt's fencing token; the
	// outcome writes below present it so a stale worker cannot clobber a
	// re-claim.
	token := claimToken(event)

	// Bound processing by the lease: a worker must not outlive its claim,
	// or a second worker could process the same event concurrently. Its
	// fetches take InboundFetch turns from the host gate.
	procCtx, cancel := context.WithTimeout(hostgate.WithClass(ctx, hostgate.InboundFetch), q.lease)
	err = q.process(procCtx, event)
	cancel()

	// Record the outcome on a context detached from the worker's, so an
	// event that just completed is durably acked even though shutdown has
	// cancelled ctx. Each write gets its own bounded context (bookkeeping), so
	// a stuck DB cannot hang shutdown forever and a slow step before a write
	// cannot spend that write's time.
	detached := context.WithoutCancel(ctx)

	// Shutdown is not a processing failure. If the parent context was
	// cancelled, a non-nil err is (almost certainly) cancellation, not a
	// real fault: do not classify it — leave the row untouched so the lease
	// lapses and the event is redelivered intact, rather than burning the
	// attempt into a retry/poison. At the cap ClaimNext would take the lapsed
	// claim for a crash and poison it, so there the attempt is handed back. A
	// panic is a real fault, and a successful Process (err == nil) is durably
	// acked; both fall through.
	if err != nil && ctx.Err() != nil && !isPanic(err) {
		q.logger.Info("shutdown interrupted inbox event processing; leaving for redelivery",
			"activity_id", event.ActivityID, "type", event.Type)
		if event.Attempts >= q.maxAttempts {
			q.handBackInterrupted(detached, event, token)
		}
		return true
	}

	var retryAt *hostgate.RetryAtError
	switch {
	case err == nil:
		q.finish(detached, event, token)
	case materialize.IsSkip(err):
		// Deliberate drops: log the reason, mark processed, never retry.
		q.logger.Info("inbox event skipped",
			"activity_id", event.ActivityID, "type", event.Type, "reason", err.Error())
		q.finish(detached, event, token)
	case errors.IsValidation(err):
		// Malformed payloads never get better; poison immediately.
		q.logger.Warn("inbox event poisoned (invalid payload)",
			"activity_id", event.ActivityID, "type", event.Type, "error", err)
		q.poison(detached, event, token, err.Error())
	case stderrors.As(err, &retryAt):
		q.handleHeld(detached, event, token, retryAt, err)
	case isThrottled(err):
		// Throttling says nothing about the event, so it waits without
		// spending an attempt. This case sits above the attempt cap so a
		// throttled event that used its attempts on real failures is not
		// poisoned for being throttled, unless the park write fails at the
		// cap (see Processor). Coves's 429s park at least as long
		// as Coves asked, up to maxCovesRetryAfterPark.
		delay := q.parkWait()
		var reportsLimited *covesreports.RateLimitedError
		if stderrors.As(err, &reportsLimited) {
			delay = max(delay, min(reportsLimited.RetryAfter, maxCovesRetryAfterPark))
		}
		q.logger.Info("inbox event throttled; parking",
			"activity_id", event.ActivityID, "type", event.Type,
			"attempt", event.Attempts, "retry_in", delay, "error", err)
		bookCtx, bookCancel := bookkeeping(detached)
		applied, rerr := q.events.ReleaseParked(bookCtx, event.ActivityID, err.Error(), q.now().Add(delay), token)
		bookCancel()
		if rerr != nil {
			q.logger.Error("park inbox event", "activity_id", event.ActivityID, "error", rerr)
		} else if !applied {
			q.logger.Warn("stale claim; park discarded", "activity_id", event.ActivityID)
		}
	default:
		q.handleFailure(detached, event, token, err)
	}
	return true
}

// panicError is a recovered processor panic. It carries only the Go type of
// the panic value and does not unwrap: the value may quote the event's
// payload, which must not reach the stored error or the log.
type panicError struct {
	valueType string
}

func (e *panicError) Error() string {
	return "ingest: processor panicked with a value of type " + e.valueType
}

func isPanic(err error) bool {
	var panicked *panicError
	return stderrors.As(err, &panicked)
}

// process runs the processor, turning a panic into a *panicError so one bad
// event cannot take the process down.
func (q *Queue) process(ctx context.Context, event *store.InboxEvent) (err error) {
	defer func() {
		if value := recover(); value != nil {
			// Log the value's type only: the value may quote the payload.
			valueType := fmt.Sprintf("%T", value)
			q.logger.Error("inbox event processor panicked",
				"activity_id", event.ActivityID, "type", event.Type,
				"panic_type", valueType, "stack", string(debug.Stack()))
			err = &panicError{valueType: valueType}
		}
	}()
	return q.processor.Process(ctx, event)
}

// handBackInterrupted releases an event shutdown interrupted, due now and
// with its attempt handed back, keeping the error an earlier attempt stored.
func (q *Queue) handBackInterrupted(detached context.Context, event *store.InboxEvent, token time.Time) {
	message := event.Error
	if message == "" {
		message = "processing interrupted by shutdown"
	}
	ctx, cancel := bookkeeping(detached)
	defer cancel()
	applied, err := q.events.ReleaseParked(ctx, event.ActivityID, message, q.now(), token)
	if err != nil {
		q.logger.Error("park inbox event", "activity_id", event.ActivityID, "error", err)
	} else if !applied {
		q.logger.Warn("stale claim; park discarded", "activity_id", event.ActivityID)
	}
}

// handleHeld records an attempt a host gate hold refused: the hold says when
// the host may be asked again, not that the event is bad. Announced content
// the deferrer takes leaves the queue, due when the hold ends, so the
// community's later events go on; anything else (a vote, delete or undo, or
// content the deferrer refuses, cannot write, or there is no deferrer for) is
// parked until the hold ends with its attempt handed back, and so is not
// poisoned for the hold, unless the park write fails at the cap (see
// Processor).
//
// An Announce of a bare IRI is the exception: its type is unknown until the
// fetch the hold refused, and the deferred retry drops whatever turns out not
// to be content (a vote, Delete or Undo). Decision: when the hold ends within
// the park delay (INGEST_PARK_DELAY) it is parked like non-content, so a short
// hold loses nothing; a longer hold defers it as content, keeping the
// community's line moving and accepting that a bare-IRI non-content activity
// is lost (see docs/PROTOCOL.md, "Requests to peer hosts").
func (q *Queue) handleHeld(detached context.Context, event *store.InboxEvent, token time.Time, retryAt *hostgate.RetryAtError, err error) {
	parkBare := announcesBareIRI(event) && !retryAt.At.After(q.now().Add(q.parkDelay))
	if !parkBare {
		if deferred, _ := q.deferEvent(detached, event, err); deferred {
			q.finish(detached, event, token)
			return
		}
	}
	q.logger.Info("inbox event refused by a host hold; parking",
		"activity_id", event.ActivityID, "type", event.Type,
		"attempt", event.Attempts, "host", retryAt.Host, "retry_at", retryAt.At, "error", err)
	bookCtx, bookCancel := bookkeeping(detached)
	defer bookCancel()
	applied, rerr := q.events.ReleaseParked(bookCtx, event.ActivityID, err.Error(), retryAt.At, token)
	if rerr != nil {
		q.logger.Error("park inbox event", "activity_id", event.ActivityID, "error", rerr)
	} else if !applied {
		q.logger.Warn("stale claim; park discarded", "activity_id", event.ActivityID)
	}
}

// announcesBareIRI reports whether event is an Announce whose object is a
// bare IRI, so what it announces is unknown until that IRI is fetched.
func announcesBareIRI(event *store.InboxEvent) bool {
	activity, err := ap.ParseObject(event.Payload)
	if err != nil {
		return false
	}
	return activity.Type == ap.TypeAnnounce && activity.Object != nil &&
		activity.Object.Type == "" && activity.Object.ID != ""
}

// handleFailure records the outcome of a failed attempt that is not a skip,
// invalid or throttled. With a deferrer, a host-gone failure is deferred on
// this attempt, and a fetch of the event's content its live host does not
// serve is a skip. Otherwise the event is retried with backoff until the
// attempt cap, where it is deferred when the deferrer takes it, else
// poisoned. A panic is never deferred: it is a fault in our code, not at the
// origin, so it is poisoned at the cap. A refused host-gone deferral falls
// through to the cases below: retry, or poison at the cap. A deferral the
// deferrer accepted but could not write is retried with backoff even at the
// cap, so deferrable content is not poisoned for that failed write; if the
// Release fails too, a claim at the cap is poisoned as abandoned.
func (q *Queue) handleFailure(detached context.Context, event *store.InboxEvent, token time.Time, err error) {
	deferralTried, deferralWriteFailed := false, false
	if q.deferrer != nil {
		if errors.IsHostGone(err) {
			// A dead origin will not answer within the backoff, so the event
			// leaves the queue on its first failure instead of blocking its
			// community's later events.
			deferralTried = true
			deferred, writeErr := q.deferEvent(detached, event, err)
			if deferred {
				q.finish(detached, event, token)
				return
			}
			deferralWriteFailed = writeErr != nil
		}
		if q.objectNotServed(detached, event, err) {
			q.logger.Info("inbox event skipped",
				"activity_id", event.ActivityID, "type", event.Type, "reason", "object_not_served", "error", err)
			q.finish(detached, event, token)
			return
		}
	}
	if event.Attempts >= q.maxAttempts {
		if !deferralTried && !isPanic(err) {
			deferred, writeErr := q.deferEvent(detached, event, err)
			if deferred {
				q.finish(detached, event, token)
				return
			}
			deferralWriteFailed = writeErr != nil
		}
		if !deferralWriteFailed {
			q.logger.Error("inbox event poisoned (attempt cap reached)",
				"activity_id", event.ActivityID, "type", event.Type,
				"attempts", event.Attempts, "error", err)
			q.poison(detached, event, token, err.Error())
			return
		}
	}
	delay := q.backoff(event.Attempts)
	q.logger.Warn("inbox event failed; scheduling retry",
		"activity_id", event.ActivityID, "type", event.Type,
		"attempt", event.Attempts, "retry_in", delay, "error", err)
	bookCtx, bookCancel := bookkeeping(detached)
	defer bookCancel()
	applied, rerr := q.events.Release(bookCtx, event.ActivityID, err.Error(), q.now().Add(delay), token)
	if rerr != nil {
		q.logger.Error("release inbox event", "activity_id", event.ActivityID, "error", rerr)
	} else if !applied {
		q.logger.Warn("stale claim; retry release discarded", "activity_id", event.ActivityID)
	}
}

// bookkeeping is the bounded context one outcome write runs on, derived from
// the detached worker context.
func bookkeeping(detached context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(detached, bookkeepingTimeout)
}

// objectNotServed asks the deferrer whether err is a fetch of event's
// content its live host does not serve, on a context bounded by the probe
// timeout.
func (q *Queue) objectNotServed(detached context.Context, event *store.InboxEvent, err error) bool {
	probeCtx, cancel := context.WithTimeout(detached, q.probeTimeout)
	defer cancel()
	return q.deferrer.ObjectNotServed(probeCtx, event, err)
}

// deferEvent hands a failing event to the deferrer. deferred reports that
// the deferral was written (and so the event can be marked processed);
// (false, nil) is a refusal: the event is not deferrable. An error is a
// deferral the deferrer could not write, logged here; the caller keeps the
// event in the queue.
func (q *Queue) deferEvent(detached context.Context, event *store.InboxEvent, cause error) (deferred bool, err error) {
	if q.deferrer == nil {
		return false, nil
	}
	ctx, cancel := bookkeeping(detached)
	defer cancel()
	deferred, err = q.deferrer.DeferEvent(ctx, event, cause)
	if err != nil {
		q.logger.Error("defer inbox event",
			"activity_id", event.ActivityID, "type", event.Type, "cause", cause, "error", err)
		return false, err
	}
	if deferred {
		q.logger.Warn("inbox event deferred",
			"activity_id", event.ActivityID, "type", event.Type,
			"attempt", event.Attempts, "error", cause)
	}
	return deferred, nil
}

func (q *Queue) finish(detached context.Context, event *store.InboxEvent, token time.Time) {
	ctx, cancel := bookkeeping(detached)
	defer cancel()
	applied, err := q.events.MarkProcessed(ctx, event.ActivityID, token)
	if err != nil {
		q.logger.Error("mark inbox event processed", "activity_id", event.ActivityID, "error", err)
		return
	}
	if !applied {
		q.logger.Warn("stale claim; processed outcome discarded", "activity_id", event.ActivityID)
	}
}

func (q *Queue) poison(detached context.Context, event *store.InboxEvent, token time.Time, message string) {
	ctx, cancel := bookkeeping(detached)
	defer cancel()
	applied, err := q.events.MarkPoisoned(ctx, event.ActivityID, message, token)
	if err != nil {
		q.logger.Error("poison inbox event", "activity_id", event.ActivityID, "error", err)
		return
	}
	if !applied {
		q.logger.Warn("stale claim; poison outcome discarded", "activity_id", event.ActivityID)
	}
}

// claimToken extracts the fencing token (the lease deadline ClaimNext
// stamped) from a freshly claimed event. A claimed row always has
// ClaimedUntil set; the zero fallback is defensive and never matches a live
// row, so a would-be write is a safe no-op.
func claimToken(event *store.InboxEvent) time.Time {
	if event.ClaimedUntil == nil {
		return time.Time{}
	}
	return *event.ClaimedUntil
}

// isThrottled reports whether err is a refusal by the PLC write budget, a
// Follow of a hosted Group held while no delivery worker runs
// (ErrGroupFollowsHeld), a group mint's person displacement refused rather
// than waiting (identity.ErrPLCWritesPaused), a PLC 429, Coves's 429s
// outlasting a report's in-process retries (*covesreports.RateLimitedError),
// a byte-store failure (errors.IsBlobStoreUnavailable), or our own per-host
// request limiter refusing a fetch (ap.ErrRateLimitWait): none of them says
// anything about the work, which waits for as long as they last.
// It matches *identity.PLCRateLimitedError and not the wider
// identity.ErrPLCTransient that type unwraps to: other transient PLC failures
// still spend attempts.
func isThrottled(err error) bool {
	var rateLimited *identity.PLCRateLimitedError
	var reportsLimited *covesreports.RateLimitedError
	return stderrors.Is(err, ErrMintRateExceeded) || stderrors.Is(err, ErrGroupFollowsHeld) ||
		stderrors.Is(err, identity.ErrPLCWritesPaused) || stderrors.As(err, &rateLimited) ||
		stderrors.As(err, &reportsLimited) || errors.IsBlobStoreUnavailable(err) ||
		stderrors.Is(err, ap.ErrRateLimitWait)
}

// parkWait is the park delay plus jitter uniform in [0, delay/4), so events
// throttled together do not all come due together. Unlike backoff it does not
// grow with attempts. A delay too short to have a quarter gets no jitter.
func (q *Queue) parkWait() time.Duration {
	jitterBound := int64(q.parkDelay / 4)
	if jitterBound <= 0 {
		return q.parkDelay
	}
	return q.parkDelay + time.Duration(rand.Int64N(jitterBound))
}

// backoff doubles the base delay per completed attempt, capped at an hour.
func (q *Queue) backoff(attempts int) time.Duration {
	delay := q.retryBaseDelay
	for i := 1; i < attempts && delay < defaultMaxRetryDelay; i++ {
		delay *= 2
	}
	if delay > defaultMaxRetryDelay {
		delay = defaultMaxRetryDelay
	}
	return delay
}
