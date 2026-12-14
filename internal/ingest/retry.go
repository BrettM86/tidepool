package ingest

import (
	"context"
	stderrors "errors"
	"log/slog"
	"time"

	"tidepool/internal/ap"
	"tidepool/internal/errors"
	"tidepool/internal/hostgate"
	"tidepool/internal/store"
)

// Follow-retry defaults. Works around the Lemmy first-contact Accept race:
// Lemmy initializes a newly-seen instance's federation cursor at the
// current max activity id, so the Accept answering the very first Follow to
// a given Lemmy instance is usually skipped — the subscription sits in
// pending forever unless the Follow is re-sent (fresh activity id →
// fresh Accept).
//
// PieFed and PyLova never re-Accept a Follow from a member they already hold
// (piefed app/activitypub/routes.py:942-959), so a re-follow must withdraw
// the membership with Undo{Follow} first. Outside debug mode both queue each
// inbox POST on celery (piefed routes.py:728-731), so an Undo and a Follow
// sent back to back can be processed in either order, and a late Undo deletes
// the membership the Follow just created. The retrier therefore sends them on
// separate claims: an even attempt short of the budget is an Undo claim, every
// other claim a Follow claim. Subscribe's own Follow is attempt 1, so the
// default budget gives Follow (subscribe), Undo, Follow, Undo, Follow: the
// last claim always follows.
const (
	// defaultFollowResendAfter is how long a subscription may sit pending
	// before its Follow is re-sent. Accepts normally arrive within seconds;
	// two minutes is far past any healthy exchange while still recovering
	// the race promptly.
	defaultFollowResendAfter = 2 * time.Minute
	// defaultFollowRetryInterval is the sweep cadence.
	defaultFollowRetryInterval = time.Minute
	// defaultFollowMaxAttempts bounds the attempts per subscription: the
	// admin subscribe's own send is the first, and every retrier claim, Undo
	// claims included, consumes one. A community that never answers three
	// Follows is not racing — it is refusing, unreachable, or misconfigured.
	// Once the final Follow has gone unanswered for ResendAfter the sweep
	// moves the row to gave_up (GiveUpStalePendingFollows). Every subscribe or
	// re-subscribe, of a pending, rejected or gave_up community too, restarts
	// the budget at attempt 1 (SetFollowPendingIf).
	defaultFollowMaxAttempts = 5
)

// FollowRetrierOptions configures NewFollowRetrier. Client, Communities,
// and Service are required; zero durations/counts take the defaults above.
type FollowRetrierOptions struct {
	Client      FollowClient
	Communities store.Communities
	Service     *ap.ServiceActor
	Logger      *slog.Logger

	// ResendAfter is the pending-age threshold; Interval the sweep cadence;
	// MaxAttempts the attempt budget (defaultFollowMaxAttempts). Tests
	// shrink them.
	ResendAfter time.Duration
	Interval    time.Duration
	MaxAttempts int
}

// FollowRetrier re-follows subscriptions stuck in pending, sending the Undo
// and the fresh Follow on alternate claims (see defaultFollowMaxAttempts).
type FollowRetrier struct {
	client      FollowClient
	communities store.Communities
	service     *ap.ServiceActor
	logger      *slog.Logger

	resendAfter time.Duration
	interval    time.Duration
	maxAttempts int
	now         func() time.Time
}

// NewFollowRetrier validates options and builds the retrier.
func NewFollowRetrier(opts FollowRetrierOptions) (*FollowRetrier, error) {
	if opts.Client == nil {
		return nil, errors.NewValidationError("client", "must not be nil")
	}
	if opts.Communities == nil {
		return nil, errors.NewValidationError("communities", "must not be nil")
	}
	if opts.Service == nil {
		return nil, errors.NewValidationError("service", "must not be nil")
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	r := &FollowRetrier{
		client:      opts.Client,
		communities: opts.Communities,
		service:     opts.Service,
		logger:      logger,
		resendAfter: opts.ResendAfter,
		interval:    opts.Interval,
		maxAttempts: opts.MaxAttempts,
		now:         time.Now,
	}
	if r.resendAfter <= 0 {
		r.resendAfter = defaultFollowResendAfter
	}
	if r.interval <= 0 {
		r.interval = defaultFollowRetryInterval
	}
	if r.maxAttempts <= 0 {
		r.maxAttempts = defaultFollowMaxAttempts
	}
	return r, nil
}

// Run sweeps for stale pending subscriptions until ctx is cancelled. It sends
// the Undo{Follow}s community removals owe at its start, so one a send before
// a restart missed does not wait for the first interval.
func (r *FollowRetrier) Run(ctx context.Context) {
	r.sendOwedUnfollows(ctx)
	ticker := time.NewTicker(r.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			r.Sweep(ctx)
		}
	}
}

// Sweep sends the Undo{Follow}s community removals owe, then atomically claims
// every subscription pending past the threshold with attempt budget left and
// runs that claim's step for each: the Undo{Follow} on an Undo claim, a fresh
// Follow otherwise. The owed Undo{Follow}s go first, so none reaches a
// community after a Follow this sweep sends it. Last, every pending row whose
// final Follow went unanswered for the threshold moves to gave_up: no claim
// would ever send it anything again, and pending would hide that. Exported so tests (and
// operators via a future admin hook) can drive one sweep synchronously.
func (r *FollowRetrier) Sweep(ctx context.Context) {
	r.sendOwedUnfollows(ctx)
	claimed, err := r.communities.ClaimStalePendingFollows(ctx, r.now().Add(-r.resendAfter), r.maxAttempts)
	if err != nil {
		r.logger.Error("follow retrier: claim stale pending subscriptions", "error", err)
		return
	}
	for _, community := range claimed {
		if ctx.Err() != nil {
			return
		}
		r.resend(ctx, community)
	}
	gaveUp, err := r.communities.GiveUpStalePendingFollows(ctx, r.now().Add(-r.resendAfter), r.maxAttempts)
	if err != nil {
		r.logger.Error("follow retrier: give up exhausted pending subscriptions", "error", err)
		return
	}
	for _, community := range gaveUp {
		r.logger.Error("follow retrier: gave up; the final Follow went unanswered, "+
			"and only an operator subscribe follows the community again",
			"community", community.APGroupID, "attempts", community.FollowAttempts,
			"max_attempts", r.maxAttempts)
	}
}

// resend runs one claim's step for a claimed subscription. The claim (a
// single row-locked UPDATE ... RETURNING in ClaimStalePendingFollows) has
// already consumed the attempt and re-stamped follow_requested_at, and
// community.FollowAttempts carries the post-increment value, which picks the
// step: an even attempt short of the budget sends only Undo{Follow}; any
// other sends only a fresh Follow. A failed send leaves the row pending for
// the next claim.
//
// Each step first records which Follow the row waits on, conditional on the
// row still being pending and still carrying this claim's follow_attempts and
// follow_requested_at (SetClaimedFollowActivity): a Follow claim records the
// fresh Follow's id, an Undo claim records none. When the row left pending
// since the claim (an Accept confirmed a membership an Undo would withdraw),
// or a later pending write superseded the claim (an operator re-subscribe
// that took the lock first, whose Follow a stale Undo would withdraw or a
// stale Follow would replace), nothing is sent. Because an Accept counts only for the recorded Follow
// (store.Communities.AcceptFollow), the Accept of a Follow an Undo withdrew,
// whenever it arrives, leaves the row pending for the next claim, and no
// write but a claim changes follow_attempts.
//
// The record and the send run under the community's subscription lock
// (store.Communities.LockSubscription), shared with the admin subscribe and
// unsubscribe, so an operator re-subscribe cannot get its Follow Accepted
// while this claim's Undo is still on its way to the peer. Each send is
// bounded by followSendTimeout. The claim UPDATE itself takes no lock, which
// is why the record under the lock checks the claim is still current.
//
// A Follow claim at the budget is the LAST claim this row gets, so
// exhaustion is logged loudly rather than leaving a misleading "will retry":
// the row stays pending while that Follow's Accept may still come, then a
// later sweep gives it up.
func (r *FollowRetrier) resend(ctx context.Context, community *store.Community) {
	logger := r.logger.With("community", community.APGroupID, "attempts", community.FollowAttempts)
	final := community.FollowAttempts >= r.maxAttempts
	undoClaim := community.FollowAttempts%2 == 0 && !final

	// giveUpOrRetry logs a delivery failure loudly when the budget is spent
	// (this was the last claim this row will ever get) and as a routine
	// retry otherwise.
	giveUpOrRetry := func(what string, args ...any) {
		if final {
			args = append(args, "max_attempts", r.maxAttempts)
			logger.Error("follow retrier: giving up; the subscription moves to gave_up after the threshold "+
				"and waits for the operator to re-subscribe (which restores the retry budget): "+what, args...)
			return
		}
		logger.Warn("follow retrier: "+what+"; will retry after threshold", args...)
	}

	group, err := r.client.FetchActor(ctx, community.APGroupID)
	if err != nil {
		// A fetch answered 429 or refused by a host gate hold sent no Follow
		// or Undo of this claim.
		var retryAt *hostgate.RetryAtError
		if stderrors.As(err, &retryAt) {
			r.refundClaim(ctx, community, logger, "fetch group actor answered 429 or refused by a host hold", err)
			return
		}
		giveUpOrRetry("fetch group actor failed", "error", err)
		return
	}
	inbox := group.SharedInboxOrInbox()
	if inbox == "" {
		giveUpOrRetry("group advertises no inbox")
		return
	}
	if undoClaim {
		r.withdraw(ctx, community, inbox, logger)
		return
	}
	follow, err := buildFollowActivity(r.service, community.APGroupID)
	if err != nil {
		logger.Error("follow retrier: build follow", "error", err)
		return
	}
	release, err := lockSubscription(ctx, r.communities, community.APGroupID, logger)
	if err != nil {
		giveUpOrRetry("lock subscription failed", "error", err)
		return
	}
	defer release()
	recorded, err := r.communities.SetClaimedFollowActivity(ctx, community, follow.ID)
	if err != nil {
		giveUpOrRetry("record outstanding follow failed", "error", err)
		return
	}
	if !recorded {
		logger.Info("follow retrier: claim superseded or subscription left pending since the claim; nothing sent")
		return
	}
	// The claim excluded removed communities, but a removal can commit
	// between the claim and the send.
	removed, err := communityRemoved(ctx, r.communities, community.DID)
	if err != nil {
		giveUpOrRetry("read community removal failed", "error", err)
		return
	}
	if removed {
		logger.Info("follow retrier: community removed since the claim; no Follow sent")
		return
	}
	if err := sendFollowActivity(ctx, r.client, inbox, follow); err != nil {
		if refusedBeforeSend(err) {
			r.refundClaim(ctx, community, logger, "deliver follow refused by a host hold", err)
			return
		}
		giveUpOrRetry("deliver follow failed", "error", err)
		return
	}
	// A removal that committed while the Follow was in flight may have sent
	// its Undo{Follow} first: take this Follow back. When the removal cannot
	// be read, or the take-back fails, an active removal owes the
	// Undo{Follow} (marking one owes nothing without an active removal), and
	// the next sweep sends it.
	removed, err = communityRemoved(ctx, r.communities, community.DID)
	if err != nil {
		logger.Warn("follow retrier: read community removal after the send failed; an active removal owes the Undo{Follow}",
			"activity_id", follow.ID, "error", err)
		r.markUnfollowOwed(ctx, logger, community.DID, follow.ID)
		return
	}
	if removed {
		if err := sendUndoFollowActivity(ctx, r.client, r.service, community.APGroupID); err != nil {
			logger.Warn("follow retrier: removed community's Follow not taken back; the next sweep sends the Undo{Follow}",
				"activity_id", follow.ID, "error", err)
			r.markUnfollowOwed(ctx, logger, community.DID, follow.ID)
			return
		}
		logger.Info("follow retrier: community removed during the send; Follow taken back", "activity_id", follow.ID)
		return
	}
	if final {
		logger.Error("follow retrier: final Follow sent; a subscription still pending after the threshold "+
			"moves to gave_up and waits for the operator to re-subscribe (which restores the retry budget)",
			"activity_id", follow.ID, "max_attempts", r.maxAttempts)
		return
	}
	logger.Info("follow re-sent for stale pending subscription", "activity_id", follow.ID)
}

// withdraw is an Undo claim: it clears the outstanding Follow, so an Accept of
// the Follow being withdrawn no longer matches, then sends Undo{Follow} and
// nothing else, so a peer that queues inbox POSTs processes it well before the
// next claim's Follow. An Undo claim is never the last claim, so a failure is
// a routine retry: the row stays pending and the next claim follows. The clear
// and the Undo send hold the subscription lock (see resend).
func (r *FollowRetrier) withdraw(ctx context.Context, community *store.Community, inbox string, logger *slog.Logger) {
	undo, err := buildUndoFollowActivity(r.service, community.APGroupID)
	if err != nil {
		logger.Error("follow retrier: build undo follow", "error", err)
		return
	}
	release, err := lockSubscription(ctx, r.communities, community.APGroupID, logger)
	if err != nil {
		logger.Warn("follow retrier: lock subscription failed; will retry after threshold", "error", err)
		return
	}
	defer release()
	cleared, err := r.communities.SetClaimedFollowActivity(ctx, community, "")
	if err != nil {
		logger.Warn("follow retrier: clear outstanding follow failed; will retry after threshold", "error", err)
		return
	}
	if !cleared {
		logger.Info("follow retrier: claim superseded or subscription left pending since the claim; nothing sent")
		return
	}
	if err := sendFollowActivity(ctx, r.client, inbox, undo); err != nil {
		if refusedBeforeSend(err) {
			r.refundClaim(ctx, community, logger, "deliver undo follow refused by a host hold", err)
			return
		}
		logger.Warn("follow retrier: deliver undo follow failed; the next claim follows anyway", "error", err)
		return
	}
	logger.Info("follow withdrawn for stale pending subscription; the next claim follows", "activity_id", undo.ID)
}

// refusedBeforeSend reports whether a request's err is a host gate hold that
// refused it before anything was sent: a *hostgate.RetryAtError that is not
// also an ap.HTTPError (a request answered 429 was sent; a POST so answered
// spends its attempt).
func refusedBeforeSend(err error) bool {
	var retryAt *hostgate.RetryAtError
	var httpErr ap.HTTPError
	return stderrors.As(err, &retryAt) && !stderrors.As(err, &httpErr)
}

// refundClaim gives back the attempt of a claim that a host gate hold ended
// before any Follow or Undo of it was sent, so the next claim repeats the same
// step and a hold cannot spend the budget, and restores the Follow the row
// waited on before the claim's own write, unless a later write replaced it:
// an unsent Undo withdrew nothing, so an Accept or Reject of that Follow
// still counts. The write is fenced by the claim
// (store.Communities.RefundClaimedFollowAttempt): a claim a later pending
// write superseded gives nothing back.
func (r *FollowRetrier) refundClaim(ctx context.Context, community *store.Community, logger *slog.Logger, what string, cause error) {
	refunded, err := r.communities.RefundClaimedFollowAttempt(ctx, community)
	if err != nil {
		logger.Error("follow retrier: "+what+"; giving the claim's attempt back failed", "cause", cause, "error", err)
		return
	}
	if !refunded {
		logger.Info("follow retrier: "+what+"; claim superseded since, attempt not given back", "error", cause)
		return
	}
	logger.Info("follow retrier: "+what+"; attempt given back, will retry after threshold", "error", cause)
}

// markUnfollowOwed records the Undo{Follow} taking back the Follow followID as
// owed by the community's active removal, if it has one.
func (r *FollowRetrier) markUnfollowOwed(ctx context.Context, logger *slog.Logger, did, followID string) {
	if err := markUnfollowOwed(ctx, r.communities, did); err != nil {
		logger.Error("follow retrier: Undo{Follow} not recorded as owed; a removal may not have taken this Follow back",
			"activity_id", followID, "error", err)
	}
}

// sendOwedUnfollows delivers every Undo{Follow} a community removal owes and
// completes each one delivered; a failed one stays owed for the next sweep. An
// owed Undo{Follow} of one Tidepool no longer has is cleared unsent. The
// follow state it checks is read before the send, so a community followed
// again while the Undo{Follow} is in flight may be unfollowed by it:
// completing it then re-pends the community with its Follow owed
// (CompleteOwedUnfollow), which the next sweep sends.
//
// An owed Undo{Follow} of a community followed again since its removal is not
// sent, as it would unfollow the new follow, but it is completed rather than
// cleared: an earlier send of it (the removal's own, or a sweep's whose
// completion failed) may have been delivered after the new Follow and undone
// it. Completing re-pends the community with its Follow owed; an extra Follow
// is harmless.
func (r *FollowRetrier) sendOwedUnfollows(ctx context.Context) {
	removals, ok := r.communities.(store.CommunityRemovals)
	if !ok {
		return
	}
	owed, err := removals.ListOwedUnfollows(ctx)
	if err != nil {
		r.logger.Error("follow retrier: list owed Undo{Follow}s", "error", err)
		return
	}
	for _, unfollow := range owed {
		if ctx.Err() != nil {
			return
		}
		logger := r.logger.With("community", unfollow.APGroupID, "removal_id", unfollow.RemovalID)
		// A none, rejected or gave_up community is not followed again: the
		// owed Undo{Follow} is sent, and completing it leaves the state as it
		// is (CompleteOwedUnfollow re-pends only a pending or accepted one).
		if unfollow.APGroupID != "" && !followedForRemoval(unfollow.FollowState) {
			if err := sendUndoFollowActivity(ctx, r.client, r.service, unfollow.APGroupID); err != nil {
				logger.Warn("follow retrier: removed community's Undo{Follow} not delivered; will retry", "error", err)
				continue
			}
			refollowOwed, err := removals.CompleteOwedUnfollow(ctx, unfollow.RemovalID)
			if err != nil {
				logger.Error("follow retrier: unfollowed, but the owed Undo{Follow} not completed; the next sweep resends it, or owes a Follow if the community is followed again",
					"error", err)
				continue
			}
			if refollowOwed {
				logger.Info("follow retrier: Undo{Follow} delivered after the community was followed again; its Follow is owed")
				continue
			}
			logger.Info("follow retrier: removed community unfollowed")
			continue
		}
		if unfollow.APGroupID != "" {
			if _, err := removals.CompleteOwedUnfollow(ctx, unfollow.RemovalID); err != nil {
				logger.Error("follow retrier: complete owed Undo{Follow} of a community followed again", "error", err)
				continue
			}
			logger.Info("follow retrier: community followed again while its Undo{Follow} was owed; its Follow is owed")
			continue
		}
		if err := removals.ClearOwedUnfollow(ctx, unfollow.RemovalID); err != nil {
			logger.Error("follow retrier: clear owed Undo{Follow}", "error", err)
		}
	}
}
