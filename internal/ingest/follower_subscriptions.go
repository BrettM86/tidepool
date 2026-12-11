package ingest

import (
	"cmp"
	"context"
	"database/sql"
	stderrors "errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/bluesky-social/indigo/atproto/syntax"

	"tidepool/internal/ap"
	"tidepool/internal/errors"
	"tidepool/internal/identity"
	"tidepool/internal/materialize"
	"tidepool/internal/ratelimit"
	"tidepool/internal/repo"
	"tidepool/internal/store"
)

// SubscriptionCollection is the Coves lexicon a follower's subscription
// record lives under (lexicons/social/coves/community/subscription.json).
const SubscriptionCollection = "social.coves.community.subscription"

// DefaultMintsPerHostPerHour is the per-host follower mint cap when
// FollowerSubscriptionOptions.MintsPerHostPerHour is 0.
const DefaultMintsPerHostPerHour = 20

// followerSubscriptionPage is how many follower rows a sweep reads at once.
const followerSubscriptionPage = 200

// defaultSweepMintAttemptsPerPass is how many follower mints (each fetching
// the follower's document) one sweep pass attempts when
// FollowerSubscriptionOptions.SweepMintAttemptsPerPass is 0.
const defaultSweepMintAttemptsPerPass = 50

// followerSweepPendingBudget bounds the time one sweep pass spends on
// pending followers, checked between followers, so removals in the next pass
// are not held up by a long pending walk.
const followerSweepPendingBudget = 2 * time.Minute

// followerAttemptTimeout bounds one follower's mint and record write, or one
// record deletion, in a sweep.
const followerAttemptTimeout = 2 * time.Minute

// Follower mint refusals at token time. Both are ErrMintRateExceeded: the
// follower stays pending and a later sweep retries.
var (
	errFollowerMintAuthorParked = fmt.Errorf("an author event is parked on the mint budget: %w", ErrMintRateExceeded)
	errFollowerMintHostCapped   = fmt.Errorf("the sending host's follower mints for this hour are spent: %w", ErrMintRateExceeded)
)

// FollowerSubscriptionOptions configures FollowerSubscriptions.
type FollowerSubscriptionOptions struct {
	DB *sql.DB
	// Materializer mints a follower through EnsureActor, behind the MintGate.
	Materializer ActorEnsurer
	Repo         *repo.Manager
	// MintsPerHostPerHour caps follower mints per sending host per hour; 0
	// means DefaultMintsPerHostPerHour.
	MintsPerHostPerHour int
	// SweepMintAttemptsPerPass caps the follower mints one sweep pass
	// attempts; 0 means defaultSweepMintAttemptsPerPass.
	SweepMintAttemptsPerPass int
	// RemovalsOnly limits Sweep to finishing removals (native community
	// federation switched off): nothing is minted or subscribed.
	RemovalsOnly bool
	// Now is the per-host window's clock; nil means time.Now.
	Now    func() time.Time
	Logger *slog.Logger
}

// ActorEnsurer is the slice of the materializer a follower mint needs
// (*materialize.Materializer).
type ActorEnsurer interface {
	EnsureActor(ctx context.Context, actorRef *ap.Object) (*store.BridgedActor, error)
}

// FollowerSubscriptions writes a social.coves.community.subscription record
// in each accepted remote follower's Tidepool repo, minting the follower
// first when it has no identity, and deletes the record when the follow
// ends or the follower withholds consent. Coves counts the records as the
// community's subscribers.
//
// A follower mint never waits and never goes ahead of an author: it takes a
// PLC token only when one is free, no author waits for one in-process or is
// parked on the mint budget, and its sending host has a mint left this hour.
// A follower refused for any of these, or whose record write failed, stays
// pending for Sweep.
type FollowerSubscriptions struct {
	db              *sql.DB
	subs            *store.GroupFollowerSubscriptions
	actors          store.BridgedActors
	ensurer         ActorEnsurer
	repo            *repo.Manager
	hostMints       *ratelimit.WindowCounter
	tids            *syntax.TIDClock
	attemptsPerPass int
	removalsOnly    bool
	logger          *slog.Logger

	// sweepMutex serializes Sweep; pendingCursor is where the last pass's
	// pending walk stopped, so the next pass starts after it and every
	// pending follower is reached in turn.
	sweepMutex    sync.Mutex
	pendingCursor followerKey
}

// NewFollowerSubscriptions builds FollowerSubscriptions.
func NewFollowerSubscriptions(opts FollowerSubscriptionOptions) (*FollowerSubscriptions, error) {
	if opts.DB == nil {
		return nil, errors.NewValidationError("db", "must not be nil")
	}
	if opts.Repo == nil {
		return nil, errors.NewValidationError("repo", "must not be nil")
	}
	if opts.Materializer == nil {
		return nil, errors.NewValidationError("materializer", "must not be nil")
	}
	if opts.MintsPerHostPerHour < 0 {
		return nil, errors.NewValidationError("mints_per_host_per_hour",
			fmt.Sprintf("must not be negative, got %d", opts.MintsPerHostPerHour))
	}
	if opts.SweepMintAttemptsPerPass < 0 {
		return nil, errors.NewValidationError("sweep_mint_attempts_per_pass",
			fmt.Sprintf("must not be negative, got %d", opts.SweepMintAttemptsPerPass))
	}
	perHost := cmp.Or(opts.MintsPerHostPerHour, DefaultMintsPerHostPerHour)
	hostMints := ratelimit.NewWindowCounter(perHost, time.Hour, opts.Now)
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	return &FollowerSubscriptions{
		db:              opts.DB,
		subs:            store.NewGroupFollowerSubscriptions(opts.DB),
		actors:          store.NewBridgedActors(opts.DB),
		ensurer:         opts.Materializer,
		repo:            opts.Repo,
		hostMints:       hostMints,
		tids:            syntax.NewTIDClock(0),
		attemptsPerPass: cmp.Or(opts.SweepMintAttemptsPerPass, defaultSweepMintAttemptsPerPass),
		removalsOnly:    opts.RemovalsOnly,
		logger:          logger,
	}, nil
}

// followerKey is a follower row's key, the order sweeps walk rows in.
type followerKey struct {
	groupDID, followerActorID string
}

func keyOf(sub store.GroupFollowerSubscription) followerKey {
	return followerKey{sub.GroupDID, sub.FollowerActorID}
}

func (k followerKey) after(other followerKey) bool {
	if k.groupDID != other.groupDID {
		return k.groupDID > other.groupDID
	}
	return k.followerActorID > other.followerActorID
}

// mintPass remembers one pass's refusals and mint attempts, so the pass stops
// asking for mints it would be refused and stays bounded.
type mintPass struct {
	stopped bool
	// doneHosts are hosts this pass asks no more of: their per-host cap is
	// spent, or a follower's document from there failed.
	doneHosts map[string]bool
	attempts  int
}

func newMintPass() *mintPass {
	return &mintPass{doneHosts: map[string]bool{}}
}

// passTally counts what one pass (or one follow) did, for the pass summary.
type passTally struct {
	subscribed, withheld, removed, deferred, failed int
}

func (t *passTally) any() bool {
	return t.subscribed+t.withheld+t.removed+t.deferred+t.failed > 0
}

// AfterFollow runs once a Follow of a hosted Group is committed with its
// Accept. doc is the follower document the Follow was accepted with. A
// pending follower whose document withholds bridging consent becomes
// consent_withheld; any other pending follower is subscribed now if its
// identity exists or can be minted within the limits, and otherwise stays
// pending for Sweep. A subscribed follower that withholds consent (a re-Follow
// of a row whose removal was under way after a consent withdrawal restores it
// to subscribed) has its record deleted and becomes consent_withheld. It
// never fails the Follow.
func (s *FollowerSubscriptions) AfterFollow(ctx context.Context, groupDID, followerActorID string, doc *ap.Object) {
	if s.removalsOnly {
		return
	}
	sub, err := s.subs.Get(ctx, groupDID, followerActorID)
	if err != nil {
		if !errors.IsNotFound(err) {
			s.logger.Warn("follower subscription left pending",
				"group", groupDID, "follower", followerActorID, "error", err)
		}
		return
	}
	tally := &passTally{}
	switch sub.State {
	case store.SubscriptionPending:
		if materialize.HasNobridgeMarker(doc) {
			err = s.markWithheld(ctx, sub, tally)
		} else {
			err = s.subscribe(ctx, sub, doc, newMintPass(), tally)
		}
	case store.SubscriptionSubscribed:
		var withheld bool
		withheld, err = s.consentWithheld(ctx, sub, doc)
		if err == nil && withheld {
			err = s.withhold(ctx, sub)
		}
	}
	if err != nil {
		s.logger.Warn("follower subscription not settled after the follow; the sweep retries",
			"group", groupDID, "follower", followerActorID, "state", sub.State, "error", err)
	}
}

// AfterRemoval finishes a follow ended by store.GroupFollowers.Delete: a row
// left removing has its record deleted, then the row. A failure is logged and
// left to Sweep.
func (s *FollowerSubscriptions) AfterRemoval(ctx context.Context, groupDID, followerActorID string) {
	sub, err := s.subs.Get(ctx, groupDID, followerActorID)
	if err != nil {
		if !errors.IsNotFound(err) {
			s.logger.Warn("follower subscription removal left to the sweep",
				"group", groupDID, "follower", followerActorID, "error", err)
		}
		return
	}
	if sub.State != store.SubscriptionRemoving {
		return
	}
	if err := s.finishRemoval(ctx, sub); err != nil {
		s.logger.Warn("follower subscription removal left to the sweep",
			"group", groupDID, "follower", followerActorID, "error", err)
	}
}

// FinishRemovalsOf deletes the record, then the row, of every follow of
// followerActorID left removing, and returns the first failure (the others
// are still tried). The self-Delete path calls it before the actor's account
// is tombstoned, so no record deletion follows the #account frame.
func (s *FollowerSubscriptions) FinishRemovalsOf(ctx context.Context, followerActorID string) error {
	subs, err := s.subs.ListRemovingOf(ctx, followerActorID)
	if err != nil {
		return err
	}
	var first error
	for _, sub := range subs {
		if err := s.finishRemoval(ctx, sub); err != nil && first == nil {
			first = err
		}
	}
	return first
}

// AfterFollowsEnded is FinishRemovalsOf for a consent withdrawal
// (materialize.Materializer.SetFollowsEndedHook): a failure is logged and
// left to Sweep.
func (s *FollowerSubscriptions) AfterFollowsEnded(ctx context.Context, followerActorID string) {
	if err := s.FinishRemovalsOf(ctx, followerActorID); err != nil {
		s.logger.Warn("follower subscription removal left to the sweep",
			"follower", followerActorID, "error", err)
	}
}

// Sweep runs one retry and cleanup pass, logging a summary when it did
// anything:
//  1. every removal in progress is finished (record, then row);
//  2. subscribed followers whose identity no longer consents have their
//     record deleted and become consent_withheld;
//  3. pending followers are retried under the same limits as the follow
//     path, starting after where the last pass stopped, with at most
//     SweepMintAttemptsPerPass mints and followerSweepPendingBudget per pass,
//     and no more of a host whose follower document failed this pass.
//
// With RemovalsOnly only step 1 runs. consent_withheld rows are not retried.
// A follower that fails is logged and left for the next pass; only a failure
// to read the rows (or ctx ending) is returned.
func (s *FollowerSubscriptions) Sweep(ctx context.Context) error {
	s.sweepMutex.Lock()
	defer s.sweepMutex.Unlock()
	tally := &passTally{}
	defer func() {
		if tally.any() {
			s.logger.Info("follower subscription sweep pass",
				"subscribed", tally.subscribed, "withheld", tally.withheld, "removed", tally.removed,
				"deferred_by_limits", tally.deferred, "failed", tally.failed)
		}
	}()
	if _, err := s.walkInState(ctx, store.SubscriptionRemoving, followerKey{}, nil, func(sub store.GroupFollowerSubscription) bool {
		attemptCtx, cancel := context.WithTimeout(ctx, followerAttemptTimeout)
		defer cancel()
		if err := s.finishRemoval(attemptCtx, sub); err != nil {
			tally.failed++
			s.logger.Warn("follower subscription sweep: removal failed",
				"group", sub.GroupDID, "follower", sub.FollowerActorID, "error", err)
		} else {
			tally.removed++
		}
		return true
	}); err != nil {
		return err
	}
	if s.removalsOnly {
		return nil
	}
	if err := s.sweepWithoutConsent(ctx, tally); err != nil {
		return err
	}
	return s.sweepPending(ctx, tally)
}

// Run calls Sweep every interval until ctx ends, logging a failed pass.
func (s *FollowerSubscriptions) Run(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := s.Sweep(ctx); err != nil && ctx.Err() == nil {
				s.logger.Error("follower subscription sweep failed", "error", err)
			}
		}
	}
}

// sweepWithoutConsent deletes the records of subscribed followers whose
// identity no longer consents, keeping them as consent_withheld followers.
// It walks every such row a page at a time, so rows whose withholding keeps
// failing do not hide the rows after them.
func (s *FollowerSubscriptions) sweepWithoutConsent(ctx context.Context, tally *passTally) error {
	var after followerKey
	for {
		subs, err := s.subs.ListSubscribedWithoutConsent(ctx, after.groupDID, after.followerActorID, followerSubscriptionPage)
		if err != nil {
			return fmt.Errorf("ingest: follower subscription sweep: %w", err)
		}
		for _, sub := range subs {
			if err := ctx.Err(); err != nil {
				return err
			}
			attemptCtx, cancel := context.WithTimeout(ctx, followerAttemptTimeout)
			err := s.withhold(attemptCtx, sub)
			cancel()
			if err != nil {
				tally.failed++
				s.logger.Warn("follower subscription sweep: withholding failed",
					"group", sub.GroupDID, "follower", sub.FollowerActorID, "error", err)
				continue
			}
			tally.withheld++
		}
		if len(subs) < followerSubscriptionPage {
			return nil
		}
		after = keyOf(subs[len(subs)-1])
	}
}

// sweepPending retries pending followers from just after pendingCursor to the
// end, then from the start back to it, until the pass's mint attempts or time
// run out.
func (s *FollowerSubscriptions) sweepPending(ctx context.Context, tally *passTally) error {
	pass := newMintPass()
	deadline := time.Now().Add(followerSweepPendingBudget)
	visit := func(sub store.GroupFollowerSubscription) bool {
		if pass.attempts >= s.attemptsPerPass || time.Now().After(deadline) {
			return false
		}
		s.pendingCursor = keyOf(sub)
		attemptCtx, cancel := context.WithTimeout(ctx, followerAttemptTimeout)
		defer cancel()
		if err := s.subscribe(attemptCtx, sub, nil, pass, tally); err != nil {
			tally.failed++
			s.logger.Warn("follower subscription sweep: follower left pending",
				"group", sub.GroupDID, "follower", sub.FollowerActorID, "error", err)
		}
		return true
	}
	start := s.pendingCursor
	finished, err := s.walkInState(ctx, store.SubscriptionPending, start, nil, visit)
	if err != nil || !finished || start == (followerKey{}) {
		return err
	}
	_, err = s.walkInState(ctx, store.SubscriptionPending, followerKey{}, &start, visit)
	return err
}

// walkInState visits the follower rows in state after from, in key order, a
// page at a time, up to and including through when it is set, until visit
// returns false. It reports whether it reached the last row.
func (s *FollowerSubscriptions) walkInState(ctx context.Context, state string, from followerKey, through *followerKey,
	visit func(store.GroupFollowerSubscription) bool) (bool, error) {
	after := from
	for {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		page, err := s.subs.ListInState(ctx, state, after.groupDID, after.followerActorID, followerSubscriptionPage)
		if err != nil {
			return false, fmt.Errorf("ingest: follower subscription sweep: %w", err)
		}
		for _, sub := range page {
			if err := ctx.Err(); err != nil {
				return false, err
			}
			if through != nil && keyOf(sub).after(*through) {
				return true, nil
			}
			if !visit(sub) {
				return false, nil
			}
		}
		if len(page) < followerSubscriptionPage {
			return true, nil
		}
		after = keyOf(page[len(page)-1])
	}
}

// subscribe writes sub's record if sub is pending, its Group is not deleted,
// and its follower has, or may now be minted, a Tidepool identity. doc is the
// follower document when the caller holds one (nil fetches it).
func (s *FollowerSubscriptions) subscribe(ctx context.Context, sub store.GroupFollowerSubscription, doc *ap.Object, pass *mintPass, tally *passTally) error {
	if sub.State != store.SubscriptionPending {
		return nil
	}
	var groupDeleted bool
	err := s.db.QueryRowContext(ctx,
		`SELECT EXISTS (SELECT 1 FROM hosted_communities WHERE did = $1 AND deleted_at IS NOT NULL)`,
		sub.GroupDID).Scan(&groupDeleted)
	if err != nil {
		return fmt.Errorf("check group %s deletion: %w", sub.GroupDID, err)
	}
	if groupDeleted {
		return nil
	}
	did, err := s.followerDID(ctx, sub, doc, pass, tally)
	if err != nil || did == "" {
		return err
	}
	if err := s.writeRecord(ctx, sub, did); err != nil {
		return err
	}
	tally.subscribed++
	return nil
}

// followerDID returns the follower's Tidepool DID, minting it within the
// limits when it has none. It is "" when the follower cannot have one now:
// a limit refused the mint (the row stays pending), or the follower
// withholds consent (its stored identity is nobridge or deleted, or its
// document carries #nobridge or #nobot), which moves the row to
// consent_withheld. A follower document that fails this pass leaves the
// row pending and its host done for the pass.
func (s *FollowerSubscriptions) followerDID(ctx context.Context, sub store.GroupFollowerSubscription, doc *ap.Object, pass *mintPass, tally *passTally) (string, error) {
	actor, err := s.actors.GetByAPActorID(ctx, sub.FollowerActorID)
	if err == nil {
		if actor.ConsentState == store.ConsentStateOK {
			return actor.DID, nil
		}
		return "", s.markWithheld(ctx, sub, tally)
	}
	if !errors.IsNotFound(err) {
		return "", fmt.Errorf("look up follower identity: %w", err)
	}

	host, ok := canonicalActorHost(sub.FollowerActorID)
	if !ok {
		return "", fmt.Errorf("follower actor id has no host a per-host cap can name")
	}
	if pass.stopped || pass.doneHosts[host] {
		tally.deferred++
		return "", nil
	}
	// Cheap checks first, so a pass refused anyway fetches no documents; the
	// binding checks run at token time (MintGate, followerHostAdmission).
	if !s.hostMints.Available(host) {
		pass.doneHosts[host] = true
		tally.deferred++
		return "", nil
	}
	parked, err := s.authorParked(ctx)
	if err != nil {
		return "", err
	}
	if parked {
		pass.stopped = true
		tally.deferred++
		return "", nil
	}
	pass.attempts++
	ref := doc
	if ref == nil {
		ref = &ap.Object{ID: sub.FollowerActorID}
	}
	actor, err = s.ensurer.EnsureActor(withFollowerMint(ctx, followerHostAdmission{s: s, host: host}), ref)
	var rateLimited *identity.PLCRateLimitedError
	switch {
	case stderrors.Is(err, materialize.ErrActorOptedOut):
		return "", s.markWithheld(ctx, sub, tally)
	case stderrors.Is(err, errFollowerMintHostCapped):
		pass.doneHosts[host] = true
		tally.deferred++
		return "", nil
	case stderrors.Is(err, ErrMintRateExceeded), stderrors.As(err, &rateLimited):
		pass.stopped = true
		tally.deferred++
		return "", nil
	case err != nil:
		pass.doneHosts[host] = true
		return "", fmt.Errorf("mint follower (no more of host %s this pass): %w", host, err)
	}
	if actor.ConsentState != store.ConsentStateOK {
		return "", s.markWithheld(ctx, sub, tally)
	}
	return actor.DID, nil
}

// markWithheld moves a pending row to consent_withheld.
func (s *FollowerSubscriptions) markWithheld(ctx context.Context, sub store.GroupFollowerSubscription, tally *passTally) error {
	marked, err := s.subs.MarkConsentWithheld(ctx, sub.GroupDID, sub.FollowerActorID)
	if err != nil {
		return err
	}
	if marked {
		tally.withheld++
		s.logger.Info("follower withholds bridging consent; not subscribed",
			"group", sub.GroupDID, "follower", sub.FollowerActorID)
	}
	return nil
}

// consentWithheld reports whether a subscribed follower now withholds
// consent: doc (when the caller holds one) carries #nobridge or #nobot, or its
// stored identity is nobridge or deleted.
func (s *FollowerSubscriptions) consentWithheld(ctx context.Context, sub store.GroupFollowerSubscription, doc *ap.Object) (bool, error) {
	if materialize.HasNobridgeMarker(doc) {
		return true, nil
	}
	actor, err := s.actors.GetByAPActorID(ctx, sub.FollowerActorID)
	if errors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("look up follower identity: %w", err)
	}
	return actor.ConsentState != store.ConsentStateOK, nil
}

// writeRecord commits sub's subscription record in did's repo, marking the
// row subscribed in the same transaction. A row that changed meanwhile
// (removed, already subscribed) rolls the record back and is not an error.
func (s *FollowerSubscriptions) writeRecord(ctx context.Context, sub store.GroupFollowerSubscription, did string) error {
	rkey := s.tids.Next().String()
	uri := "at://" + did + "/" + SubscriptionCollection + "/" + rkey
	record := map[string]any{
		"$type":     SubscriptionCollection,
		"subject":   sub.GroupDID,
		"createdAt": time.Now().UTC().Format("2006-01-02T15:04:05.000Z"),
	}
	_, err := s.repo.PutRecordTx(ctx, did, SubscriptionCollection, rkey, record,
		func(ctx context.Context, tx *sql.Tx, _ *repo.CommitResult) error {
			return s.subs.MarkSubscribedTx(ctx, tx, sub.GroupDID, sub.FollowerActorID, did, uri)
		})
	if stderrors.Is(err, store.ErrSubscriptionSuperseded) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("write subscription record: %w", err)
	}
	s.logger.Info("follower subscription written",
		"group", sub.GroupDID, "follower", sub.FollowerActorID, "uri", uri)
	return nil
}

// finishRemoval deletes a removing row's record and, in the same repo
// transaction, the row. A row followed again meanwhile keeps its record.
func (s *FollowerSubscriptions) finishRemoval(ctx context.Context, sub store.GroupFollowerSubscription) error {
	parsed, err := syntax.ParseATURI(sub.URI)
	if err != nil {
		return fmt.Errorf("parse subscription uri %q: %w", sub.URI, err)
	}
	_, err = s.repo.ApplyOpsTx(ctx, sub.FollowerDID, []repo.RecordOp{{
		Action:     repo.OpActionDelete,
		Collection: SubscriptionCollection,
		RKey:       parsed.RecordKey().String(),
	}}, func(ctx context.Context, tx *sql.Tx, _ *repo.CommitResult) error {
		return s.subs.DeleteRemovedTx(ctx, tx, sub.GroupDID, sub.FollowerActorID, sub.URI)
	})
	if stderrors.Is(err, store.ErrSubscriptionSuperseded) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("delete subscription record: %w", err)
	}
	s.logger.Info("follower subscription removed",
		"group", sub.GroupDID, "follower", sub.FollowerActorID, "uri", sub.URI)
	return nil
}

// withhold deletes a subscribed row's record and, in the same repo
// transaction, moves the row to consent_withheld: the follower keeps its
// follow and fan-out and is no longer counted. A row that changed meanwhile
// keeps its record.
func (s *FollowerSubscriptions) withhold(ctx context.Context, sub store.GroupFollowerSubscription) error {
	parsed, err := syntax.ParseATURI(sub.URI)
	if err != nil {
		return fmt.Errorf("parse subscription uri %q: %w", sub.URI, err)
	}
	_, err = s.repo.ApplyOpsTx(ctx, sub.FollowerDID, []repo.RecordOp{{
		Action:     repo.OpActionDelete,
		Collection: SubscriptionCollection,
		RKey:       parsed.RecordKey().String(),
	}}, func(ctx context.Context, tx *sql.Tx, _ *repo.CommitResult) error {
		return s.subs.WithholdSubscribedTx(ctx, tx, sub.GroupDID, sub.FollowerActorID, sub.URI)
	})
	if stderrors.Is(err, store.ErrSubscriptionSuperseded) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("delete withheld subscription record: %w", err)
	}
	s.logger.Info("follower subscription withdrawn: the follower withholds bridging consent",
		"group", sub.GroupDID, "follower", sub.FollowerActorID, "uri", sub.URI)
	return nil
}

// authorParked reports whether an inbox event is waiting on the mint budget:
// not yet processed or failed, its last error a mint refused by the rate gate
// or a PLC 429, however soon its retry is due. A parked Flag is a reporter,
// minted under these same limits, not an author: it never holds a mint back,
// its own included.
func (s *FollowerSubscriptions) authorParked(ctx context.Context) (bool, error) {
	var parked bool
	err := s.db.QueryRowContext(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM inbox_events
			WHERE processed_at IS NULL AND failed_at IS NULL AND type <> $3
			  AND (strpos(error, $1) > 0 OR strpos(error, $2) > 0))`,
		ErrMintRateExceeded.Error(), (&identity.PLCRateLimitedError{}).Error(), ap.TypeFlag).Scan(&parked)
	if err != nil {
		return false, fmt.Errorf("check for authors parked on the mint budget: %w", err)
	}
	return parked, nil
}

// followerHostAdmission is a follower mint's token-time admission: no author
// parked on the mint budget, then a mint left for the sending host this hour,
// which it charges.
type followerHostAdmission struct {
	s    *FollowerSubscriptions
	host string
}

func (a followerHostAdmission) admit(ctx context.Context) (func(), error) {
	parked, err := a.s.authorParked(ctx)
	if err != nil {
		return nil, err
	}
	if parked {
		return nil, errFollowerMintAuthorParked
	}
	if !a.s.hostMints.Allow(a.host) {
		return nil, errFollowerMintHostCapped
	}
	return func() { a.s.hostMints.Refund(a.host) }, nil
}
