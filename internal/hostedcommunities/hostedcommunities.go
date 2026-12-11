// Package hostedcommunities learns the communities the configured Coves
// instance hosts, mints their Group actors and roster personas, and keeps each
// Group's subscriber count fresh (docs/PROTOCOL.md "Hosted community Groups").
package hostedcommunities

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/base32"
	"encoding/json"
	stderrors "errors"
	"expvar"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/time/rate"

	"tidepool/internal/consume"
	"tidepool/internal/errors"
	"tidepool/internal/groupcache"
	"tidepool/internal/labels"
	"tidepool/internal/materialize"
	"tidepool/internal/outbound"
	"tidepool/internal/store"
)

// HandleResolver resolves a member DID to its current handle.
type HandleResolver interface {
	ResolveDIDHandle(ctx context.Context, did string) (string, error)
}

// PersonaMinter mints the Group and roster Person actors.
type PersonaMinter interface {
	CreateActorForDID(ctx context.Context, did, handle string) (*store.APActor, error)
	CreateGroupForCommunity(ctx context.Context, communityDID, name string) (*store.APActor, error)
}

// PDSResolver returns the PDS endpoint that hosts a DID's repo.
type PDSResolver interface {
	PDSEndpoint(ctx context.Context, did string) (string, error)
}

// GroupDeliveryEnqueuer enqueues a Group-signed activity on the caller's
// transaction. *outbound.Enqueuer satisfies it.
type GroupDeliveryEnqueuer interface {
	EnqueueGroupPayload(ctx context.Context, tx *sql.Tx, groupDID, groupActorID, activityID, kind string,
		payload json.RawMessage, inboxes []string) error
	// EnqueueGroupAnnounce enqueues a Group's Announce of a moderation
	// activity, recording its inner kind and inner author (the acting
	// moderator's DID, "" for the service Person) for the delivery worker.
	EnqueueGroupAnnounce(ctx context.Context, tx *sql.Tx, groupDID, groupActorID, innerAuthorDID string,
		activity *outbound.TranslatedActivity, inboxes []string) error
}

// Options configures a Reconciler.
type Options struct {
	// DB is the bridge database (hosted_communities, federation_prefs).
	DB *sql.DB
	// AppViewURL is COVES_APPVIEW_URL, the Coves AppView base URL.
	AppViewURL string
	// HTTPClient reaches the AppView and the community repos' PDSes. It
	// must be ap.NewGuardedHTTPClient.
	HTTPClient *http.Client
	// InstanceDID is COVES_INSTANCE_DID: a community federates only when its
	// hostedBy equals it.
	InstanceDID string
	// Personas mints Groups and roster Persons.
	Personas PersonaMinter
	// Resolver resolves roster members' handles for their personas' names.
	Resolver HandleResolver
	// PDS resolves a community repo's PDS, whose listRecords the reconcile
	// reads the community's ban records from (through HTTPClient), and which
	// confirms a community deletion (confirmDeletionAtPDS). Nil means the
	// reconcile loads no ban records and a community.get NotFound never
	// deletes a Group: it is a failure, retried.
	PDS PDSResolver
	// GroupDeliveries enqueues the Group's lifecycle activities (its
	// Announce of an Update{Group} or Delete{Group}), its ban Announces
	// (Block, Undo{Block}) and its roster Announces (Add, Remove on the
	// moderators collection) to its followers.
	// Required with the switch on.
	GroupDeliveries GroupDeliveryEnqueuer
	// Enabled is the native community federation switch. Off, the reconciler
	// never calls the AppView and writes nothing.
	Enabled bool
	// RefreshInterval is how old a subscriber count may get before it is read
	// again, and how often Run retries the reconciles and ban loads that
	// failed. Zero means five minutes.
	RefreshInterval time.Duration
	// Now is the clock. Nil means time.Now.
	Now func() time.Time
	// Logger receives per-community failures. Nil means slog.Default().
	Logger *slog.Logger
	// AppViewRetryBound is how long one AppView read of a reconcile or a
	// refresh may take while it retries 429s, pacing waits included,
	// measured from its first wait on the pace. Zero means 70s.
	AppViewRetryBound time.Duration
	// AppViewRequestInterval is the steady spacing of AppView requests. Zero means 1s.
	AppViewRequestInterval time.Duration
	// AppViewRequestBurst is how many AppView requests may go out without waiting. Zero means 20.
	AppViewRequestBurst int
	// GroupCache drops a Group's cached serving state after a write that
	// changes it (nil means no-op).
	GroupCache groupcache.Invalidator
	// Resume runs in the transaction of a hosted-community state change that
	// can make the Group federate again (nil: no replay).
	Resume store.ResumeHook
	// OwedRetry runs on every Run tick: the retry of the transitions still
	// owed by Groups that keep federating, which a state change will not
	// replay again (fanout.Service.RetryOwed; nil: none).
	OwedRetry func(ctx context.Context) error
	// DisabledActors is OUTBOUND_DISABLED_ACTORS: a moderator in it acts no
	// ban Block or roster Add; the service Person acts it instead.
	DisabledActors map[string]struct{}
}

// defaultRefreshInterval is HOSTED_COMMUNITY_SUBSCRIBER_REFRESH_INTERVAL's
// default (OPQ 02-b).
const defaultRefreshInterval = 5 * time.Minute

// refreshSlackDivisor sets the refresh slack: a subscriber count is due once
// it is RefreshInterval less RefreshInterval/refreshSlackDivisor old.
const refreshSlackDivisor = 10

// listPageLimit is community.list's maximum page size.
const listPageLimit = 100

// maxListPages bounds the community.list walk, so an AppView that keeps
// handing back a cursor cannot hold the reconcile forever.
const maxListPages = 10000

// AppView pacing and 429 retry defaults: at most burst + 60s/interval = 80
// requests in any minute, under Coves's 100 per minute per IP, and a retry
// bound longer than one Coves window.
const (
	defaultAppViewRetryBound      = 70 * time.Second
	defaultAppViewRequestInterval = time.Second
	defaultAppViewRequestBurst    = 20
	// appViewBackoffFirst and appViewBackoffMax are the 429 backoff without a
	// Retry-After (Coves sends none): 1s, 2s, 4s... capped at 16s.
	appViewBackoffFirst = time.Second
	appViewBackoffMax   = 16 * time.Second
	// appViewRetryAfterMax caps a Retry-After before it becomes a Duration,
	// so a huge value cannot overflow; any value this large is past the
	// retry bound anyway.
	appViewRetryAfterMax = 24 * time.Hour
)

// maxResponseBytes bounds one AppView response body.
const maxResponseBytes = 4 << 20

// Coves values the reconcile filters on.
const (
	visibilityPublic = "public"
	statusRemoved    = "removed"
	warningNSFW      = "nsfw"
	roleOwner        = "owner"
	roleModerator    = "moderator"
	// moderatorCollection is the NSID of the roster records.
	moderatorCollection = "social.coves.community.moderator"
)

// MetricSubscriberRefreshFailures counts subscriber-count reads that failed.
const MetricSubscriberRefreshFailures = "tidepool_hosted_community_subscriber_refresh_failures"

var subscriberRefreshFailures = expvar.NewInt(MetricSubscriberRefreshFailures)

// MetricReconcileNotFound counts minted Groups whose community.get answered
// the XRPC error NotFound at reconcile. Each is deleted only when the
// community's PDS confirms the deletion (confirmDeletionAtPDS); otherwise it
// is also counted as a failure and retried.
const MetricReconcileNotFound = "tidepool_hosted_community_reconcile_not_found"

// MetricReconcileFailures counts minted Groups whose community.get failed at
// reconcile (a transport error, a status other than 200, or a 404 that is not
// the XRPC error NotFound), whose NotFound the community's PDS did not
// confirm as a deletion, or whose deletion after a confirmed NotFound failed.
const MetricReconcileFailures = "tidepool_hosted_community_reconcile_failures"

var (
	reconcileNotFound = expvar.NewInt(MetricReconcileNotFound)
	reconcileFailures = expvar.NewInt(MetricReconcileFailures)
)

// ReconcileNotFound returns how many minted Groups' community.get answered
// NotFound at reconcile in this process.
func ReconcileNotFound() int64 {
	return reconcileNotFound.Value()
}

// ReconcileFailures returns how many minted Groups' community.get reads
// failed at reconcile in this process.
func ReconcileFailures() int64 {
	return reconcileFailures.Value()
}

// MetricAppViewRateLimited counts AppView answers of 429 Too Many Requests.
const MetricAppViewRateLimited = "tidepool_hosted_community_appview_rate_limited"

var appViewRateLimited = expvar.NewInt(MetricAppViewRateLimited)

// AppViewRateLimited returns how many AppView requests answered 429 in this
// process.
func AppViewRateLimited() int64 {
	return appViewRateLimited.Value()
}

// SubscriberRefreshFailures returns how many subscriber-count reads have
// failed in this process.
func SubscriberRefreshFailures() int64 {
	return subscriberRefreshFailures.Value()
}

// Reconciler reconciles hosted communities against the Coves AppView.
type Reconciler struct {
	appViewURL  string
	httpClient  *http.Client
	instanceDID string
	personas    PersonaMinter
	resolver    HandleResolver
	pds         PDSResolver
	enabled     bool
	// db runs a profile write or a deletion and its Group lifecycle
	// enqueue in one transaction.
	db              *sql.DB
	groupDeliveries GroupDeliveryEnqueuer
	// groupCache is Options.GroupCache; nil means no-op.
	groupCache groupcache.Invalidator
	// owedRetry is Options.OwedRetry; nil means none.
	owedRetry func(ctx context.Context) error
	// disabledActors is Options.DisabledActors.
	disabledActors map[string]struct{}
	// banLoadsMu guards failedBanLoads: the communities whose last ban load
	// failed, for RetryFailedBanLoads.
	banLoadsMu      sync.Mutex
	failedBanLoads  map[string]bool
	refreshInterval time.Duration
	now             func() time.Time
	logger          *slog.Logger

	communities store.HostedCommunities
	prefs       store.FederationPrefs
	actors      store.APActors
	bans        *store.HostedCommunityBans
	followers   store.GroupFollowers
	// moderatorListings keeps the roster members the Groups' followers know
	// as listed in their moderators collections (roster.go).
	moderatorListings *store.HostedCommunityModeratorListings

	// reconcilesMu guards fullReconcilePending (the last community.list
	// failed) and failedReconciles (the communities whose last reconcile
	// failed), for RetryFailedReconciles. The communities whose repo's
	// account status changed (CommunityAccountChanged), and no reconcile
	// that asked their PDS first has yet succeeded, are kept in the database
	// (hosted_community_account_checks), so a restart keeps them.
	reconcilesMu         sync.Mutex
	fullReconcilePending bool
	failedReconciles     map[string]bool
	// appViewLimiter paces AppView requests; appViewRetryBound bounds the
	// retries of one AppView read answered 429.
	appViewLimiter    *rate.Limiter
	appViewRetryBound time.Duration
	// communityLocks serializes the writes to one community between the
	// consumer (HandleCommunityRecord) and the reconciles, which run beside
	// it. A reconcile reads the AppView before it takes the lock, so the
	// consumer never waits on those paced, 429-retrying reads;
	// communityChanges tells the reconcile whether the consumer handled a
	// record of the community meanwhile.
	communityLocks   keyedMutex
	communityChanges recordWatches
}

// recordWatches tells a reconcile, which reads a community from the AppView
// before it takes the community's lock, whether the consumer handled a
// record of that community while it read. Entries live only while a
// reconcile watches them.
type recordWatches struct {
	mu      sync.Mutex
	entries map[string]*recordWatch
}

type recordWatch struct {
	watchers int
	// changed is set by any record of the community; deleted by its
	// profile delete.
	changed, deleted bool
}

// watch starts watching did and returns its stop.
func (w *recordWatches) watch(did string) (stop func()) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.entries == nil {
		w.entries = map[string]*recordWatch{}
	}
	entry := w.entries[did]
	if entry == nil {
		entry = &recordWatch{}
		w.entries[did] = entry
	}
	entry.watchers++
	return func() {
		w.mu.Lock()
		defer w.mu.Unlock()
		entry.watchers--
		if entry.watchers == 0 {
			delete(w.entries, did)
		}
	}
}

// note records that the consumer handled a record of did (a profile delete
// when deleted), for any reconcile watching it.
func (w *recordWatches) note(did string, deleted bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if entry := w.entries[did]; entry != nil {
		entry.changed = true
		entry.deleted = entry.deleted || deleted
	}
}

// seen reports what note recorded for did since it was first watched.
func (w *recordWatches) seen(did string) (changed, deleted bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if entry := w.entries[did]; entry != nil {
		return entry.changed, entry.deleted
	}
	return false, false
}

// errCommunityChanged is a reconcile that wrote nothing because the consumer
// handled a record of the community while the reconcile read it: the view
// read may be older than that record. RetryFailedReconciles reconciles the
// community again; it is not logged as a failure.
var errCommunityChanged = stderrors.New("hostedcommunities: a record of the community was handled while the reconcile read it")

// keyedMutex is a mutex per key; a key's entry lives only while it is held
// or waited on.
type keyedMutex struct {
	mu   sync.Mutex
	keys map[string]*keyedMutexEntry
}

type keyedMutexEntry struct {
	mu   sync.Mutex
	refs int
}

// lock locks key and returns its unlock.
func (k *keyedMutex) lock(key string) (unlock func()) {
	k.mu.Lock()
	if k.keys == nil {
		k.keys = map[string]*keyedMutexEntry{}
	}
	entry := k.keys[key]
	if entry == nil {
		entry = &keyedMutexEntry{}
		k.keys[key] = entry
	}
	entry.refs++
	k.mu.Unlock()
	entry.mu.Lock()
	return func() {
		entry.mu.Unlock()
		k.mu.Lock()
		defer k.mu.Unlock()
		entry.refs--
		if entry.refs == 0 {
			delete(k.keys, key)
		}
	}
}

// NewReconciler builds a Reconciler. With the switch on, every dependency is
// required: a missing one is a startup error, not a nil panic mid-reconcile.
func NewReconciler(opts Options) (*Reconciler, error) {
	if opts.DB == nil {
		return nil, errors.NewValidationError("db", "must not be nil")
	}
	if opts.Enabled {
		if opts.HTTPClient == nil {
			return nil, errors.NewValidationError("http_client", "must not be nil")
		}
		if opts.Personas == nil {
			return nil, errors.NewValidationError("personas", "must not be nil")
		}
		if opts.Resolver == nil {
			return nil, errors.NewValidationError("resolver", "must not be nil")
		}
		if opts.InstanceDID == "" {
			return nil, errors.NewValidationError("instance_did", "must not be empty")
		}
		if opts.GroupDeliveries == nil {
			return nil, errors.NewValidationError("group_deliveries", "must not be nil")
		}
		parsed, err := url.Parse(opts.AppViewURL)
		if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
			return nil, errors.NewValidationError("appview_url", "must be an absolute http(s) URL")
		}
	}
	interval := opts.RefreshInterval
	if interval <= 0 {
		interval = defaultRefreshInterval
	}
	now := opts.Now
	if now == nil {
		now = time.Now
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	retryBound := opts.AppViewRetryBound
	if retryBound <= 0 {
		retryBound = defaultAppViewRetryBound
	}
	requestInterval := opts.AppViewRequestInterval
	if requestInterval <= 0 {
		requestInterval = defaultAppViewRequestInterval
	}
	requestBurst := opts.AppViewRequestBurst
	if requestBurst <= 0 {
		requestBurst = defaultAppViewRequestBurst
	}
	r := &Reconciler{
		appViewURL:      strings.TrimRight(opts.AppViewURL, "/"),
		httpClient:      opts.HTTPClient,
		instanceDID:     opts.InstanceDID,
		personas:        opts.Personas,
		resolver:        opts.Resolver,
		pds:             opts.PDS,
		db:              opts.DB,
		groupDeliveries: opts.GroupDeliveries,
		groupCache:      opts.GroupCache,
		owedRetry:       opts.OwedRetry,
		disabledActors:  opts.DisabledActors,
		failedBanLoads:  map[string]bool{},
		enabled:         opts.Enabled,
		refreshInterval: interval,
		now:             now,
		logger:          logger,
		prefs:           store.NewFederationPrefs(opts.DB),
		actors:          store.NewAPActors(opts.DB),
		bans:            store.NewHostedCommunityBans(opts.DB),
		followers:       store.NewGroupFollowers(opts.DB),

		moderatorListings: store.NewHostedCommunityModeratorListings(),

		failedReconciles:  map[string]bool{},
		appViewLimiter:    rate.NewLimiter(rate.Every(requestInterval), requestBurst),
		appViewRetryBound: retryBound,
	}
	// The resume replay also sends the Group's owed ban and roster
	// Announces (replayOwedModerationTx), after opts.Resume's transitions.
	// The roster personas' share locks come first, before opts.Resume locks
	// any delivery row, the order replayOwedModerationTx keeps.
	resume := opts.Resume
	r.communities = store.NewHostedCommunitiesWithResume(opts.DB, func(ctx context.Context, tx *sql.Tx, groupDID string) error {
		if r.enabled {
			if err := r.lockOwedRosterPersonasTx(ctx, tx, groupDID); err != nil {
				return err
			}
		}
		if resume != nil {
			if err := resume(ctx, tx, groupDID); err != nil {
				return err
			}
		}
		return r.replayOwedModerationTx(ctx, tx, groupDID)
	})
	return r, nil
}

// communityView is the part of social.coves.community.defs#communityView
// (list) and #communityViewDetailed (get) the reconcile reads. The Coves
// AppView sends the subscriber count at the top level
// (CommunityViewDetailed.SubscriberCount); the lexicon nests it under stats.
// Both are read, the top level first.
type communityView struct {
	DID             string   `json:"did"`
	Handle          string   `json:"handle"`
	Name            string   `json:"name"`
	DisplayName     string   `json:"displayName"`
	Description     string   `json:"description"`
	Avatar          string   `json:"avatar"`
	Banner          string   `json:"banner"`
	HostedBy        string   `json:"hostedBy"`
	Visibility      string   `json:"visibility"`
	Status          string   `json:"status"`
	ContentWarnings []string `json:"contentWarnings"`
	SubscriberCount *int64   `json:"subscriberCount"`
	Stats           *struct {
		SubscriberCount *int64 `json:"subscriberCount"`
	} `json:"stats"`
}

// roleView is social.coves.community.getModerators#roleView.
type roleView struct {
	Subject   string `json:"subject"`
	Role      string `json:"role"`
	CreatedAt string `json:"createdAt"`
}

// Reconcile pages community.list, reads each community with community.get,
// and for every community hosted by the configured instance, public and not
// removed: mints its Group, stores its profile, replaces its roster mirror,
// and mints a persona for each roster member who has not opted out.
//
// Every minted Group is reconciled too, whether or not community.list still
// lists it: its community.get visibility freezes (not public) or unfreezes
// (public) it, and its status sets (removed) or clears (any other) its
// status removal. A 404 whose body is the XRPC error NotFound is counted and
// sends the reconcile to the community's PDS: the Group is deleted
// (markGroupDeleted) only when the PDS confirms Coves deleted the community
// (confirmDeletionAtPDS); any other PDS answer is a failure, retried. A
// failed read (any other 404 included) leaves the Group unchanged and is
// counted. Absence from community.list and status removed never delete a
// Group, and the reconcile never touches a label removal.
//
// community.list also lists the communities Coves bridges from other
// platforms; only those whose handle is under the instance's domain are read
// (listCommunityDIDs), so a start spends no paced read on a bridged one.
//
// It is idempotent: an unchanged AppView leaves every row as it was. A
// failure for one community is logged and the rest go on; the joined
// failures are returned. A failed list read still reconciles the minted
// Groups. What it missed (the whole list, or single communities) is recorded
// for RetryFailedReconciles, which the running process calls on every tick;
// a ban load that failed is queued for RetryFailedBanLoads instead. A pass
// whose list read succeeded forgets every earlier miss it did not repeat.
// When ctx ends it stops at the next community and records a full retry.
// Switched off, it does nothing.
//
// It runs beside the consumer: each community's writes are made under that
// community's lock (communityLocks), which HandleCommunityRecord also takes
// (see reconcileOne).
func (r *Reconciler) Reconcile(ctx context.Context) error {
	if !r.enabled {
		return nil
	}
	var failures []error
	listed, listErr := r.listCommunityDIDs(ctx)
	if listErr != nil {
		r.logger.Error("hosted community list read failed; reconciling minted Groups only", "error", listErr)
		failures = append(failures, listErr)
	}
	minted, err := r.communities.ListMinted(ctx)
	if err != nil {
		r.setFullReconcilePending(true)
		return stderrors.Join(append(failures, err)...)
	}
	r.setFullReconcilePending(listErr != nil)
	dids := listed
	for _, did := range minted {
		if !slices.Contains(listed, did) {
			dids = append(dids, did)
		}
	}
	for _, did := range dids {
		if ctx.Err() != nil {
			r.setFullReconcilePending(true)
			return stderrors.Join(append(failures, ctx.Err())...)
		}
		// Whether did is minted is read under its lock (writeReconcile),
		// not from the list above: the consumer may mint it while the paced
		// pass works on the communities before it.
		reconcileErr, banErr := r.reconcileOne(ctx, did, func() (bool, error) {
			return r.communities.IsMintedGroup(ctx, did)
		})
		r.recordReconcile(did, reconcileErr)
		if stderrors.Is(reconcileErr, errCommunityChanged) {
			r.logger.Info("hosted community changed during its reconcile; retried on the next tick", "community_did", did)
			reconcileErr = nil
		}
		if failure := stderrors.Join(reconcileErr, banErr); failure != nil {
			if ctx.Err() == nil {
				r.logger.Error("hosted community reconcile failed", "community_did", did, "error", failure)
			}
			failures = append(failures, fmt.Errorf("community %s: %w", did, failure))
		}
	}
	if listErr == nil {
		r.forgetReconcilesNotIn(dids)
	}
	return stderrors.Join(failures...)
}

// reconcileOne reconciles one community: as a minted Group
// (reconcileMinted) when minted says so, else as a listed community
// (reconcileCommunity). reconcileErr is what RetryFailedReconciles retries;
// banErr is a failed ban load, queued for RetryFailedBanLoads.
//
// It reads the community from the AppView, and after a community.get
// NotFound from the community's PDS (readCommunity), before it takes the
// community's lock, so the consumer never waits on those reads, then writes
// under the lock. When the consumer handled
// a record of the community meanwhile, it writes nothing: after a profile
// delete the community is gone and nothing is retried, so a lagging AppView
// cannot mint it again; after any other record it returns
// errCommunityChanged. The ban load reads the PDS after the lock is
// released.
func (r *Reconciler) reconcileOne(ctx context.Context, did string, minted func() (bool, error)) (reconcileErr, banErr error) {
	stopWatching := r.communityChanges.watch(did)
	defer stopWatching()
	read := r.readCommunity(ctx, did)
	reconcileErr, loadBans := r.writeReconcile(ctx, did, read, minted)
	if read.accountChange && reconcileErr == nil {
		// The account change is asked about again until a reconcile that
		// asked the PDS first succeeds; a frame queued since keeps its row.
		reconcileErr = r.clearAccountChange(ctx, did, read.accountGeneration)
	}
	if loadBans {
		banErr = r.loadBans(ctx, did)
	}
	return reconcileErr, banErr
}

// writeReconcile is reconcileOne's write under the community's lock; it
// reports whether the community's bans should be loaded.
func (r *Reconciler) writeReconcile(ctx context.Context, did string, read communityRead, minted func() (bool, error)) (reconcileErr error, loadBans bool) {
	unlock := r.communityLocks.lock(did)
	defer unlock()
	switch changed, deleted := r.communityChanges.seen(did); {
	case deleted:
		r.logger.Info("hosted community deleted during its reconcile; nothing written", "community_did", did)
		return nil, false
	case changed:
		return errCommunityChanged, false
	}
	isMinted, err := minted()
	if err != nil {
		return err, false
	}
	if isMinted {
		// A Group deleted since its DID was listed as minted (a retry of a
		// reconcile that failed before the deletion) is never written again,
		// and its ban mirror is never read again.
		state, err := r.communities.GetFederationState(ctx, did)
		if err != nil {
			return fmt.Errorf("hostedcommunities: read hosted community %s: %w", did, err), false
		}
		if state.Community.DeletedAt != nil {
			r.logger.Info("hosted community reconcile skipped: its Group is deleted", "community_did", did)
			return nil, false
		}
		return r.reconcileMinted(ctx, did, read)
	}
	return r.reconcileCommunity(ctx, did, read)
}

// communityRead is what a reconcile reads of one community before it takes
// the community's lock: its community.get view and, when that view
// federates, its roster. When community.get answers NotFound, deletionErr is
// the community's PDS's answer (confirmDeletionAtPDS): nil when the PDS
// confirms the deletion. When the view would resume a frozen Group,
// claimErr is the hosting check's answer (verifyHostingClaim): the AppView's
// hostedBy alone never lifts a freeze a refused claim set.
//
// accountChange is set when the read answers a queued account change
// (CommunityAccountChanged): it asked the community's PDS first
// (confirmDeletionAtPDS), whatever community.get answers, because Coves
// keeps serving a community whose account its PDS deleted. deletedAtPDS is
// set when the PDS confirmed the deletion (the AppView is not read);
// accountErr is the PDS's answer when it was neither a confirmation nor a
// verified refusal (errDeletionNotConfirmed): the AppView is still read and
// a minted Group's freeze, visibility and status removal are still applied,
// but nothing is deleted or minted on it, and the reconcile fails, so the
// check stays queued and is retried. accountGeneration is the queued change's generation, cleared
// once the reconcile succeeds (clearAccountChange).
type communityRead struct {
	accountChange     bool
	accountGeneration int64
	deletedAtPDS      bool
	accountErr        error
	view              *communityView
	viewErr           error
	deletionErr       error
	roster            []store.HostedCommunityRole
	rosterErr         error
	claimErr          error
}

func (r *Reconciler) readCommunity(ctx context.Context, did string) communityRead {
	generation, accountChange, err := r.queuedAccountChange(ctx, did)
	if err != nil {
		return communityRead{viewErr: err}
	}
	var accountErr error
	if accountChange {
		err := r.confirmDeletionAtPDS(ctx, did)
		switch {
		case err == nil:
			return communityRead{accountChange: true, accountGeneration: generation, deletedAtPDS: true}
		case !stderrors.Is(err, errDeletionNotConfirmed):
			// No verified answer: the AppView is still read, so its
			// removal or freeze is applied while the check stays queued.
			accountErr = err
		}
	}
	view, err := r.getCommunity(ctx, did)
	if err != nil {
		read := communityRead{accountChange: accountChange, accountGeneration: generation, accountErr: accountErr, viewErr: err}
		if isNotFound(err) {
			read.deletionErr = accountErr
			if accountErr == nil {
				read.deletionErr = r.confirmDeletionAtPDS(ctx, did)
			}
		}
		return read
	}
	read := communityRead{accountChange: accountChange, accountGeneration: generation, accountErr: accountErr, view: view}
	if r.federates(view) {
		read.roster, read.rosterErr = r.getRoster(ctx, did)
		read.claimErr = r.verifyFrozenGroupClaim(ctx, did, view.HostedBy)
	}
	return read
}

// verifyFrozenGroupClaim verifies the hosting claim of did when its Group is
// minted, live and frozen (verifyHostingClaim), and answers nil otherwise.
func (r *Reconciler) verifyFrozenGroupClaim(ctx context.Context, did, hostedBy string) error {
	state, err := r.communities.GetFederationState(ctx, did)
	if errors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("hostedcommunities: read hosted community %s: %w", did, err)
	}
	if state.Community.DeletedAt != nil || state.Community.FrozenAt == nil {
		return nil
	}
	_, err = r.verifyHostingClaim(ctx, did, hostedBy)
	return err
}

// refreshFromRead mints or refreshes the Group from read, as
// refreshCommunity does from its own reads.
func (r *Reconciler) refreshFromRead(ctx context.Context, read communityRead) error {
	if read.rosterErr != nil {
		return read.rosterErr
	}
	return r.writeCommunity(ctx, read.view, read.roster)
}

func (r *Reconciler) setFullReconcilePending(pending bool) {
	r.reconcilesMu.Lock()
	defer r.reconcilesMu.Unlock()
	r.fullReconcilePending = pending
}

// recordReconcile records did as missed when err is not nil and clears it
// otherwise.
func (r *Reconciler) recordReconcile(did string, err error) {
	r.reconcilesMu.Lock()
	defer r.reconcilesMu.Unlock()
	if err != nil {
		r.failedReconciles[did] = true
	} else {
		delete(r.failedReconciles, did)
	}
}

// AccountChecks is the consumer's handler of hosted community repos'
// #account frames (consume.CommunityAccountHandler). It only writes the
// durable account check (hosted_community_account_checks) and needs nothing
// but the database, so the consumer holds one whatever the native community
// federation switch: a community account deleted at its PDS while the
// switch is off is checked, and its Group deleted, once the switch is back
// on (the start reconcile and every retry tick drain the table).
type AccountChecks struct {
	db *sql.DB
}

// NewAccountChecks builds the account check writer over db.
func NewAccountChecks(db *sql.DB) *AccountChecks {
	return &AccountChecks{db: db}
}

// CommunityAccountChanged queues did's account check durably: each call is
// a new generation of did's row. The reconciler asks the community's PDS
// (confirmDeletionAtPDS) on its next pass, whatever community.get answers,
// since Coves keeps serving a community whose account was deleted: an
// account the PDS proves deleted deletes the Group, a PDS that holds the
// community (a takedown or deactivation included) leaves it to whatever the
// AppView answers, and any unverified answer keeps the check queued. The
// frame alone never deletes. A failed write is returned, so the consumer
// does not acknowledge the frame.
func (a *AccountChecks) CommunityAccountChanged(ctx context.Context, did string) error {
	_, err := a.db.ExecContext(ctx, `
		INSERT INTO hosted_community_account_checks (community_did) VALUES ($1)
		ON CONFLICT (community_did) DO UPDATE
		SET generation = hosted_community_account_checks.generation + 1, queued_at = now()`, did)
	if err != nil {
		return fmt.Errorf("hostedcommunities: queue account check of %s: %w", did, err)
	}
	return nil
}

// queuedAccountChange reports whether did has a queued account change, and
// its generation.
func (r *Reconciler) queuedAccountChange(ctx context.Context, did string) (generation int64, queued bool, err error) {
	err = r.db.QueryRowContext(ctx,
		`SELECT generation FROM hosted_community_account_checks WHERE community_did = $1`, did).Scan(&generation)
	if stderrors.Is(err, sql.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, fmt.Errorf("hostedcommunities: read account check of %s: %w", did, err)
	}
	return generation, true, nil
}

// clearAccountChange deletes did's queued account change once a reconcile
// that answered its generation succeeded; a newer generation stays queued.
func (r *Reconciler) clearAccountChange(ctx context.Context, did string, generation int64) error {
	_, err := r.db.ExecContext(ctx,
		`DELETE FROM hosted_community_account_checks WHERE community_did = $1 AND generation = $2`, did, generation)
	if err != nil {
		return fmt.Errorf("hostedcommunities: clear account check of %s: %w", did, err)
	}
	return nil
}

// queuedAccountChanges lists every community with a queued account change.
func (r *Reconciler) queuedAccountChanges(ctx context.Context) ([]string, error) {
	rows, err := r.db.QueryContext(ctx, `SELECT community_did FROM hosted_community_account_checks ORDER BY community_did`)
	if err != nil {
		return nil, fmt.Errorf("hostedcommunities: list account checks: %w", err)
	}
	defer rows.Close()
	var dids []string
	for rows.Next() {
		var did string
		if err := rows.Scan(&did); err != nil {
			return nil, fmt.Errorf("hostedcommunities: list account checks: %w", err)
		}
		dids = append(dids, did)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("hostedcommunities: list account checks: %w", err)
	}
	return dids, nil
}

// forgetReconcilesNotIn drops every recorded miss outside dids: a full pass
// that no longer lists a community, and found it not minted, has nothing of
// it to retry. A queued account change is not dropped: only a reconcile
// that asked the community's PDS clears it.
func (r *Reconciler) forgetReconcilesNotIn(dids []string) {
	r.reconcilesMu.Lock()
	defer r.reconcilesMu.Unlock()
	for did := range r.failedReconciles {
		if !slices.Contains(dids, did) {
			delete(r.failedReconciles, did)
		}
	}
}

// RetryFailedReconciles retries what earlier reconciles missed (Run calls it
// on every tick): the whole Reconcile when its community.list read failed,
// else each community whose last reconcile failed or whose account change
// is queued. A failure stays recorded and is logged; the joined failures
// are returned.
func (r *Reconciler) RetryFailedReconciles(ctx context.Context) error {
	if !r.enabled {
		return nil
	}
	var failures []error
	queued, err := r.queuedAccountChanges(ctx)
	if err != nil {
		failures = append(failures, err)
	}
	r.reconcilesMu.Lock()
	full := r.fullReconcilePending
	dids := make([]string, 0, len(r.failedReconciles)+len(queued))
	for did := range r.failedReconciles {
		dids = append(dids, did)
	}
	for _, did := range queued {
		if !r.failedReconciles[did] {
			dids = append(dids, did)
		}
	}
	r.reconcilesMu.Unlock()
	if full {
		return stderrors.Join(append(failures, r.Reconcile(ctx))...)
	}
	slices.Sort(dids)
	for _, did := range dids {
		if ctx.Err() != nil {
			return stderrors.Join(append(failures, ctx.Err())...)
		}
		reconcileErr, banErr := r.reconcileOne(ctx, did, func() (bool, error) {
			return r.communities.IsMintedGroup(ctx, did)
		})
		r.recordReconcile(did, reconcileErr)
		if stderrors.Is(reconcileErr, errCommunityChanged) {
			r.logger.Info("hosted community changed during its reconcile retry; retried on the next tick", "community_did", did)
			reconcileErr = nil
		}
		if failure := stderrors.Join(reconcileErr, banErr); failure != nil {
			if ctx.Err() == nil {
				r.logger.Warn("hosted community reconcile retry failed", "community_did", did, "error", failure)
			}
			failures = append(failures, fmt.Errorf("community %s: %w", did, failure))
		}
	}
	return stderrors.Join(failures...)
}

// reconcileMinted reconciles one minted Group's freeze, visibility and status
// removal from community.get (a Group hosted by another instance is frozen,
// logged and counted as a refused hosting claim), then, when the community
// federates and no refused hosting claim froze it, refreshes its profile and roster the way a listed community is
// reconciled, and loads its ban mirror whether or not it federates. A
// community.get XRPC NotFound deletes the Group instead (markGroupDeleted),
// but only when the community's PDS confirmed the deletion
// (read.deletionErr is nil); otherwise it is a failure, retried. A queued
// account change the PDS confirmed as a deletion (read.deletedAtPDS) deletes
// the Group whatever community.get answers; one the PDS gave no verified
// answer to (read.accountErr) still applies community.get's freeze,
// visibility and status removal, deletes nothing (an AppView NotFound has no
// PDS proof either), and is a failure, retried with the check still queued.
// It works from read (reconcileOne) and reports whether the bans should be
// loaded, which reconcileOne does after it releases the lock.
func (r *Reconciler) reconcileMinted(ctx context.Context, did string, read communityRead) (reconcileErr error, loadBans bool) {
	if read.accountErr != nil {
		defer func() {
			reconcileFailures.Add(1)
			reconcileErr = stderrors.Join(
				fmt.Errorf("community %s account changed, its PDS gave no verified answer: %w", did, read.accountErr),
				reconcileErr)
		}()
	}
	if read.deletedAtPDS {
		if err := r.markGroupDeleted(ctx, did); err != nil {
			reconcileFailures.Add(1)
			return fmt.Errorf("delete Group of community %s whose PDS deleted its account: %w", did, err), false
		}
		r.logger.Warn("minted hosted community's account deleted at its PDS; its Group is deleted", "community_did", did)
		return nil, false
	}
	view, err := read.view, read.viewErr
	if err != nil {
		if isNotFound(err) {
			// The AppView alone (lagging, or in an outage) never deletes:
			// only the community's own repo says Coves deleted it (while
			// Tidepool was down, or its profile delete was missed).
			reconcileNotFound.Add(1)
			if read.deletionErr != nil {
				reconcileFailures.Add(1)
				return fmt.Errorf("community %s not found by the AppView, deletion not confirmed by its PDS: %w", did, read.deletionErr), false
			}
			if err := r.markGroupDeleted(ctx, did); err != nil {
				reconcileFailures.Add(1)
				return fmt.Errorf("delete Group of community %s not found at reconcile: %w", did, err), false
			}
			r.logger.Warn("minted hosted community not found at reconcile; its Group is deleted", "community_did", did)
			return nil, false
		}
		reconcileFailures.Add(1)
		return err, false
	}
	hostedHere := view.HostedBy == r.instanceDID
	if !hostedHere {
		r.refuseHostingClaim(did, "community.get hostedBy is not this instance")
	}
	// A frozen Group's claim that was refused (claimErr errHostingRefused,
	// already logged) or could not be verified (retried) keeps the freeze.
	claimHeld := read.claimErr == nil
	// Visibility, the freeze and status removal are written in one
	// statement, so no state between them (unremoved but not yet frozen) ever
	// federates. Visibility is stored here, not only by the refresh below,
	// which needs the roster read.
	var frozenAt *time.Time
	if view.Visibility != visibilityPublic || !hostedHere || !claimHeld {
		now := r.now()
		frozenAt = &now
	}
	if err := r.communities.SetVisibilityFrozenAndStatusRemoved(ctx, did, view.Visibility, frozenAt, view.Status == statusRemoved); err != nil {
		return err, false
	}
	r.invalidateGroup(did)
	if read.claimErr != nil && !stderrors.Is(read.claimErr, errHostingRefused) {
		reconcileFailures.Add(1)
		return fmt.Errorf("verify hosting claim of frozen Group %s: %w", did, read.claimErr), true
	}
	// A refused claim's frozen Group is not refreshed: its profile and roster
	// stay as they were, and no persona is minted for its roster.
	if claimHeld && r.federates(view) {
		reconcileErr = r.refreshFromRead(ctx, read)
	}
	return reconcileErr, true
}

// listCommunityDIDs pages community.list to its end and returns the
// communities whose list handle is under the instance's domain, or carries
// no handle. The rest (the communities Coves bridges from other platforms)
// could never pass the hosting check's handle rule (verifyHostingClaim), so
// they are not read further.
func (r *Reconciler) listCommunityDIDs(ctx context.Context) ([]string, error) {
	instanceDomain, _ := didWebDomain(r.instanceDID)
	var dids []string
	seen := map[string]bool{}
	cursor := ""
	for page := 0; page < maxListPages; page++ {
		query := url.Values{"limit": {strconv.Itoa(listPageLimit)}}
		if cursor != "" {
			query.Set("cursor", cursor)
		}
		var out struct {
			Communities []communityView `json:"communities"`
			Cursor      string          `json:"cursor"`
		}
		if err := r.xrpc(ctx, "social.coves.community.list", query, &out); err != nil {
			return nil, err
		}
		for _, community := range out.Communities {
			if community.Handle != "" && registrableDomain(community.Handle) != instanceDomain {
				continue
			}
			if community.DID != "" && !seen[community.DID] {
				seen[community.DID] = true
				dids = append(dids, community.DID)
			}
		}
		if out.Cursor == "" || out.Cursor == cursor {
			return dids, nil
		}
		cursor = out.Cursor
	}
	return nil, fmt.Errorf("hostedcommunities: community.list did not end within %d pages", maxListPages)
}

// reconcileCommunity reconciles one listed community, minting its Group when
// it federates, then loads the ban mirror of a minted Group, even when the
// refresh failed after minting it; a failed ban load is returned as banErr.
// An outcome no retry changes is not a failure: community.get answering
// NotFound (Coves deleted the community before it was minted), a name that
// makes no Group name, or a DID that is already a Person (the last two are
// logged and counted, as mintFromAppView does). It works from read
// (reconcileOne) and reports whether the bans should be loaded.
func (r *Reconciler) reconcileCommunity(ctx context.Context, did string, read communityRead) (reconcileErr error, loadBans bool) {
	if read.accountErr != nil {
		// A community whose account check has no verified answer is not
		// minted: its account may be deleted. The check stays queued.
		return fmt.Errorf("community %s account changed, its PDS gave no verified answer: %w", did, read.accountErr), false
	}
	if read.deletedAtPDS {
		r.logger.Info("listed hosted community's account deleted at its PDS; nothing to mint", "community_did", did)
		return nil, false
	}
	if err := read.viewErr; err != nil {
		if isNotFound(err) {
			r.logger.Info("listed hosted community not found at reconcile; nothing to mint", "community_did", did)
			return nil, false
		}
		return err, false
	}
	if !r.federates(read.view) {
		return nil, false
	}
	refreshErr := r.refreshFromRead(ctx, read)
	if errors.IsValidation(refreshErr) || errors.IsAlreadyExists(refreshErr) {
		r.skipRecord("group not minted", did, refreshErr)
		return nil, false
	}
	if refreshErr != nil {
		minted, err := r.communities.IsMintedGroup(ctx, did)
		if err != nil || !minted {
			return stderrors.Join(refreshErr, err), false
		}
	}
	return refreshErr, true
}

// refreshCommunity mints or refreshes the Group of a community whose view
// federates: profile, subscriber count and roster.
func (r *Reconciler) refreshCommunity(ctx context.Context, view *communityView) error {
	if _, err := view.subscriberCount(); err != nil {
		return err
	}
	// The roster is read before anything is published: a community whose
	// roster cannot be read gets no Group and no hosted row, rather than a
	// Group served with only the service Person as its moderator.
	roster, err := r.getRoster(ctx, view.DID)
	if err != nil {
		return err
	}
	return r.writeCommunity(ctx, view, roster)
}

// writeCommunity mints or refreshes the Group of a community whose view
// federates from that view and its roster.
func (r *Reconciler) writeCommunity(ctx context.Context, view *communityView, roster []store.HostedCommunityRole) error {
	subscriberCount, err := view.subscriberCount()
	if err != nil {
		return err
	}
	fetchedAt := r.now()
	return r.mintGroup(ctx, store.HostedCommunity{
		DID:                      view.DID,
		Name:                     view.Name,
		Handle:                   view.Handle,
		DisplayName:              view.DisplayName,
		Description:              view.Description,
		AvatarURL:                view.Avatar,
		BannerURL:                view.Banner,
		Visibility:               view.Visibility,
		Sensitive:                slices.Contains(view.ContentWarnings, warningNSFW),
		SubscriberCount:          subscriberCount,
		SubscriberCountFetchedAt: &fetchedAt,
	}, roster)
}

// mintGroup mints the community's Group, stores its profile with the minted
// actor id and replaces its roster mirror with roster in one transaction, and
// mints a persona for each roster member who has not opted out; while the
// Group has no accepted follower, the members its moderators collection
// then serves are kept as listed, announcing no Add (recordServedMembers). A failed roster write stores no hosted row, so
// the retry bootstraps the roster again rather than finding a minted Group
// with none. Minting is idempotent: an
// existing Group keeps its actor and key.
//
// For a Group already stored, the same transaction announces its
// Update{Group} when the write changed a served field and it federates
// (announceGroupUpdate), so an avatar, a banner, or an edit made while
// Tidepool was down reaches its followers. A deleted Group is never written
// again: deletion is terminal, so a lagging AppView view is ignored.
func (r *Reconciler) mintGroup(ctx context.Context, community store.HostedCommunity, roster []store.HostedCommunityRole) error {
	stored, err := r.communities.GetFederationState(ctx, community.DID)
	switch {
	case err == nil && stored.Community.DeletedAt != nil:
		r.logger.Info("hosted community refresh ignored: its Group is deleted", "community_did", community.DID)
		return nil
	case err != nil && !errors.IsNotFound(err):
		return fmt.Errorf("hostedcommunities: read hosted community %s: %w", community.DID, err)
	}
	group, err := r.personas.CreateGroupForCommunity(ctx, community.DID, community.Name)
	if err != nil {
		return fmt.Errorf("mint group: %w", err)
	}
	community.ActorID = group.ActorID
	written, err := r.writeProfileWithRoster(ctx, community, roster)
	if err != nil || !written {
		return err
	}
	// The members served once their personas are minted are listed without
	// an Add while nobody follows the Group, even when another member's mint
	// failed. A refresh of a followed Group lists nobody: the member's role
	// record event announces their Add.
	mintErr := r.mintMembers(ctx, community.DID, roster)
	return stderrors.Join(mintErr, r.recordServedMembers(ctx, community.DID))
}

// mintMembers mints the persona of every member of roster that has none and,
// when it minted one, drops the Group's cached moderators collection, which
// lists the personas.
func (r *Reconciler) mintMembers(ctx context.Context, did string, roster []store.HostedCommunityRole) error {
	var failures []error
	mintedAny := false
	for _, member := range roster {
		minted, err := r.mintMember(ctx, member.MemberDID)
		mintedAny = mintedAny || minted
		if err != nil {
			failures = append(failures, fmt.Errorf("roster member %s: %w", member.MemberDID, err))
		}
	}
	if mintedAny {
		r.invalidateGroup(did)
	}
	return stderrors.Join(failures...)
}

// writeProfileWithRoster stores community and its roster in one transaction
// and, for a row already stored, announces a served change on it
// (announceProfileChange). It reports false, writing nothing, when the
// stored row was deleted meanwhile.
func (r *Reconciler) writeProfileWithRoster(ctx context.Context, community store.HostedCommunity, roster []store.HostedCommunityRole) (bool, error) {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("hostedcommunities: begin refresh of %s: %w", community.DID, err)
	}
	defer func() { _ = tx.Rollback() }()

	// The community DID's account lock before the row: the hosted-Group
	// label applier takes it before it reads whether the DID is a hosted
	// community, so a community `!takedown` either commits before the read
	// below or finds this row once it commits.
	if err := store.LockAccountTx(ctx, tx, community.DID); err != nil {
		return false, fmt.Errorf("hostedcommunities: lock account of %s: %w", community.DID, err)
	}
	before, err := r.communities.GetFederationStateForUpdateTx(ctx, tx, community.DID)
	stored := err == nil
	if err != nil && !errors.IsNotFound(err) {
		return false, fmt.Errorf("hostedcommunities: lock hosted community %s: %w", community.DID, err)
	}
	if stored && before.Community.DeletedAt != nil {
		r.logger.Info("hosted community refresh ignored: its Group is deleted", "community_did", community.DID)
		return false, nil
	}
	if err := r.communities.UpsertWithRosterTx(ctx, tx, community, roster); err != nil {
		return false, err
	}
	if err := setStandingLabelRemovedTx(ctx, tx, community.DID); err != nil {
		return false, err
	}
	if stored {
		if err := r.announceProfileChange(ctx, tx, before); err != nil {
			return false, err
		}
	}
	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("hostedcommunities: commit refresh of %s: %w", community.DID, err)
	}
	r.invalidateGroup(community.DID)
	return true, nil
}

// setStandingLabelRemovedTx sets did's label_removed when a community
// `!takedown` stands on it, in tx, under the DID's account lock. A label
// consumed before the hosted row existed or its Group was minted found no
// Group to remove (the hosted-Group label applier skips it), so the mint
// reads it here. It only sets: clearing label_removed, with the replay that
// follows, is the label applier's, on the label's negation or lapse. A
// Group being minted has no announced subject, so no subject source is owed;
// a stored Group's subjects get their sources from the applier's Activate at
// start.
func setStandingLabelRemovedTx(ctx context.Context, tx *sql.Tx, did string) error {
	standing, err := labels.StandingTx(ctx, tx, did, materialize.LabelTakedown)
	if err != nil || !standing {
		return err
	}
	if _, err := store.SetLabelRemovedTx(ctx, tx, did, true); err != nil {
		return err
	}
	return nil
}

// invalidateGroup drops did's cached Group serving state after a write that
// changed it has committed.
func (r *Reconciler) invalidateGroup(did string) {
	if r.groupCache != nil {
		r.groupCache.Invalidate(did)
	}
}

// federates is the federation filter on the community.get view: hosted by the
// configured instance, public, and not removed.
func (r *Reconciler) federates(view *communityView) bool {
	return view.HostedBy == r.instanceDID &&
		view.Visibility == visibilityPublic &&
		view.Status != statusRemoved
}

// subscriberCount is the view's subscriber count. A view without one, or with
// a negative one, is a failed read: storing 0 would serve a wrong count as if
// it were fresh.
func (v *communityView) subscriberCount() (int64, error) {
	count := v.SubscriberCount
	if count == nil && v.Stats != nil {
		count = v.Stats.SubscriberCount
	}
	if count == nil {
		return 0, fmt.Errorf("hostedcommunities: community.get for %s carries no subscriberCount", v.DID)
	}
	if *count < 0 {
		return 0, fmt.Errorf("hostedcommunities: community.get for %s carries subscriberCount %d", v.DID, *count)
	}
	return *count, nil
}

// getCommunity reads one community's detailed view.
func (r *Reconciler) getCommunity(ctx context.Context, did string) (*communityView, error) {
	var view communityView
	if err := r.xrpc(ctx, "social.coves.community.get", url.Values{"community": {did}}, &view); err != nil {
		return nil, err
	}
	if view.DID != did {
		return nil, fmt.Errorf("hostedcommunities: community.get for %s answered for %q", did, view.DID)
	}
	return &view, nil
}

// getRoster reads a community's moderators as roster rows. The roleView
// carries no record URI, so it is derived the way Coves keys the record:
// at://<community>/social.coves.community.moderator/<RoleRecordKey(subject)>.
func (r *Reconciler) getRoster(ctx context.Context, communityDID string) ([]store.HostedCommunityRole, error) {
	var out struct {
		Community  string     `json:"community"`
		Owner      *roleView  `json:"owner"`
		Moderators []roleView `json:"moderators"`
	}
	if err := r.xrpc(ctx, "social.coves.community.getModerators", url.Values{"community": {communityDID}}, &out); err != nil {
		return nil, err
	}
	views := out.Moderators
	if out.Owner != nil {
		views = append([]roleView{*out.Owner}, views...)
	}
	var roster []store.HostedCommunityRole
	seen := map[string]bool{}
	for _, view := range views {
		if view.Subject == "" || seen[view.Subject] || (view.Role != roleOwner && view.Role != roleModerator) {
			continue
		}
		createdAt, err := time.Parse(time.RFC3339Nano, view.CreatedAt)
		if err != nil {
			return nil, fmt.Errorf("hostedcommunities: role of %s in %s has createdAt %q: %w",
				view.Subject, communityDID, view.CreatedAt, err)
		}
		seen[view.Subject] = true
		roster = append(roster, store.HostedCommunityRole{
			CommunityDID:    communityDID,
			MemberDID:       view.Subject,
			Role:            view.Role,
			RecordURI:       "at://" + communityDID + "/" + moderatorCollection + "/" + RoleRecordKey(view.Subject),
			RecordCreatedAt: createdAt.UTC(),
		})
	}
	return roster, nil
}

// RoleRecordKey is the record key Coves gives a member's role record
// (coves internal/core/communities: RoleRecordKey): the lowercase unpadded
// base32 of the SHA-256 of the subject DID.
func RoleRecordKey(subjectDID string) string {
	digest := sha256.Sum256([]byte(subjectDID))
	return strings.ToLower(base32.StdEncoding.WithPadding(base32.NoPadding).EncodeToString(digest[:]))
}

// mintMember mints a roster member's persona unless they opted out of
// federation (a federation_prefs row with enabled false; absence is default
// on) or already have an actor. A member whose handle permanently does not
// resolve, or that makes no persona, is logged, counted (RecordSkips) and
// skipped; only a failure a retry may cure is returned. It reports whether it
// minted the persona.
func (r *Reconciler) mintMember(ctx context.Context, did string) (bool, error) {
	pref, err := r.prefs.Get(ctx, did)
	switch {
	case err == nil && !pref.Enabled:
		return false, nil
	case err != nil && !errors.IsNotFound(err):
		return false, fmt.Errorf("read federation preference: %w", err)
	}
	switch _, err := r.actors.GetByDID(ctx, did); {
	case err == nil:
		return false, nil
	case !errors.IsNotFound(err):
		return false, fmt.Errorf("read actor: %w", err)
	}
	handle, err := r.resolver.ResolveDIDHandle(ctx, did)
	if err != nil {
		if stderrors.Is(err, consume.ErrPermanentEvent) {
			r.skipRecord("roster member's handle does not resolve", did, err)
			return false, nil
		}
		return false, fmt.Errorf("resolve handle: %w", err)
	}
	if _, err := r.personas.CreateActorForDID(ctx, did, handle); err != nil {
		if errors.IsValidation(err) {
			r.skipRecord("roster member makes no persona", did, err)
			return false, nil
		}
		return false, fmt.Errorf("mint persona: %w", err)
	}
	return true, nil
}

// mintMissingMembers mints the persona of every roster member of did that has
// none, so a retry finishes a mint whose member personas partly failed, and
// lists the members then served as the mint does (recordServedMembers).
func (r *Reconciler) mintMissingMembers(ctx context.Context, did string) error {
	roster, err := r.communities.ListRoster(ctx, did)
	if err != nil {
		return err
	}
	mintErr := r.mintMembers(ctx, did, roster)
	return stderrors.Join(mintErr, r.recordServedMembers(ctx, did))
}

// RefreshSubscriberCounts re-reads, with community.get, the subscriber count
// of every minted Group whose count is due, and stores it with the clock's
// time. A count is due once it is at least RefreshInterval less a tenth of it
// old by the clock: Run ticks every RefreshInterval, and a count stored a
// moment after the previous tick fired must be due at the next one, or it
// would refresh only every other tick. A failed read keeps the last
// value and fetch time and is counted; the failures are returned joined.
func (r *Reconciler) RefreshSubscriberCounts(ctx context.Context) error {
	if !r.enabled {
		return nil
	}
	now := r.now()
	dids, err := r.communities.ListSubscriberCountsDue(ctx, now.Add(-r.refreshInterval+r.refreshInterval/refreshSlackDivisor))
	if err != nil {
		return err
	}
	var failures []error
	for _, did := range dids {
		count, err := r.readSubscriberCount(ctx, did)
		if err != nil {
			subscriberRefreshFailures.Add(1)
			r.logger.Warn("hosted community subscriber count refresh failed", "community_did", did, "error", err)
			failures = append(failures, fmt.Errorf("community %s: %w", did, err))
			continue
		}
		if err := r.communities.SetSubscriberCount(ctx, did, count, now); err != nil {
			failures = append(failures, fmt.Errorf("community %s: %w", did, err))
			continue
		}
		r.invalidateGroup(did)
	}
	return stderrors.Join(failures...)
}

// readSubscriberCount reads one community's subscriber count with
// community.get.
func (r *Reconciler) readSubscriberCount(ctx context.Context, did string) (int64, error) {
	view, err := r.getCommunity(ctx, did)
	if err != nil {
		return 0, err
	}
	return view.subscriberCount()
}

// Run retries failed reconciles and ban loads and refreshes subscriber counts
// every RefreshInterval until ctx ends. The retries go first: a full
// reconcile also stores fresh counts, which the refresh then skips.
func (r *Reconciler) Run(ctx context.Context) {
	if !r.enabled {
		return
	}
	ticker := time.NewTicker(r.refreshInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := r.RetryFailedReconciles(ctx); err != nil && ctx.Err() == nil {
				r.logger.Warn("hosted community reconcile retry incomplete", "error", err)
			}
			if err := r.RetryFailedBanLoads(ctx); err != nil && ctx.Err() == nil {
				r.logger.Warn("hosted community ban load retry incomplete", "error", err)
			}
			if err := r.RefreshSubscriberCounts(ctx); err != nil && ctx.Err() == nil {
				r.logger.Warn("hosted community subscriber count refresh incomplete", "error", err)
			}
			if r.owedRetry != nil {
				r.retryOwed(ctx)
			}
			if err := r.RetryOwedModeration(ctx); err != nil && ctx.Err() == nil {
				r.logger.Warn("hosted community owed ban and roster Announce retry incomplete", "error", err)
			}
		}
	}
}

// retryOwed runs the owed-transition retry for at most one refresh
// interval, so a retry held up by a slow PDS cannot keep the next tick's
// reconcile and ban-load retries from running.
func (r *Reconciler) retryOwed(ctx context.Context) {
	bounded, cancel := context.WithTimeout(ctx, r.refreshInterval)
	defer cancel()
	if err := r.owedRetry(bounded); err != nil && ctx.Err() == nil {
		r.logger.Warn("hosted community owed transition retry incomplete", "error", err)
	}
}

// noRateLimitRetryKey marks a context whose AppView reads do not retry a 429
// in place (withoutRateLimitRetry).
type noRateLimitRetryKey struct{}

// withoutRateLimitRetry returns ctx with AppView 429 retries turned off. The
// consumer's reads use it: a retry there would hold the whole serial stream,
// and the consumer has its own retry and dead letter.
func withoutRateLimitRetry(ctx context.Context) context.Context {
	return context.WithValue(ctx, noRateLimitRetryKey{}, true)
}

// xrpc GETs an AppView XRPC query and decodes its JSON answer into out. Each
// attempt waits on the AppView pacing limiter. A 429 is counted. Unless ctx
// came from withoutRateLimitRetry, it is retried after its Retry-After
// (appViewRetryWait), while the whole read, pacing waits and attempts
// included, stays within the retry bound measured from its first pacing
// wait; a retry that could not start inside the bound is not made and the
// 429 is returned.
func (r *Reconciler) xrpc(ctx context.Context, nsid string, query url.Values, out any) error {
	retry := ctx.Value(noRateLimitRetryKey{}) == nil
	deadline := time.Now().Add(r.appViewRetryBound)
	boundCtx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	backoff := appViewBackoffFirst
	var limited error
	for {
		if err := r.appViewLimiter.Wait(boundCtx); err != nil {
			if limited != nil && ctx.Err() == nil {
				return fmt.Errorf("hostedcommunities: %s: rate limited past the %s retry bound: %w", nsid, r.appViewRetryBound, limited)
			}
			return fmt.Errorf("hostedcommunities: %s: wait for the AppView pace: %w", nsid, stderrors.Join(limited, err))
		}
		err := r.getXRPC(boundCtx, r.appViewURL, nsid, query, out)
		var status *statusError
		if !stderrors.As(err, &status) || status.status != http.StatusTooManyRequests {
			return err
		}
		appViewRateLimited.Add(1)
		limited = err
		if !retry {
			return fmt.Errorf("hostedcommunities: %s: rate limited; left to the caller's retry: %w", nsid, err)
		}
		var wait time.Duration
		wait, backoff = appViewRetryWait(status.retryAfter, backoff, time.Now())
		if time.Now().Add(wait).After(deadline) {
			return fmt.Errorf("hostedcommunities: %s: rate limited past the %s retry bound: %w", nsid, r.appViewRetryBound, err)
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return stderrors.Join(err, ctx.Err())
		case <-timer.C:
		}
	}
}

// appViewRetryWait is how long to wait after a 429 whose Retry-After is
// retryAfter, and the backoff after it. A Retry-After in delta-seconds or an
// HTTP-date that lies ahead is waited (capped at appViewRetryAfterMax, so a
// huge value cannot overflow); anything else (none, zero, negative, a past
// date, unparseable) waits the backoff, 1s doubling to 16s. The wait is never
// under appViewBackoffFirst.
func appViewRetryWait(retryAfter string, backoff time.Duration, now time.Time) (wait, next time.Duration) {
	seconds, err := strconv.ParseInt(retryAfter, 10, 64)
	switch {
	case err == nil:
		if seconds > 0 {
			wait = time.Duration(min(seconds, int64(appViewRetryAfterMax/time.Second))) * time.Second
		}
	case stderrors.Is(err, strconv.ErrRange) && seconds > 0:
		// ParseInt answers the int64 maximum for a value past it.
		wait = appViewRetryAfterMax
	default:
		if at, err := http.ParseTime(retryAfter); err == nil && at.After(now) {
			wait = min(at.Sub(now), appViewRetryAfterMax)
		}
	}
	if wait > 0 {
		return max(wait, appViewBackoffFirst), backoff
	}
	return backoff, min(2*backoff, appViewBackoffMax)
}

// getXRPC GETs an XRPC query at base (an AppView or a PDS) and decodes its
// JSON answer into out.
func (r *Reconciler) getXRPC(ctx context.Context, base, nsid string, query url.Values, out any) error {
	body, err := r.fetchXRPC(ctx, r.httpClient, base, nsid, query, "application/json")
	if err != nil {
		return err
	}
	if err := json.Unmarshal(body, out); err != nil {
		return fmt.Errorf("hostedcommunities: %s: decode: %w", nsid, err)
	}
	return nil
}

// fetchXRPC GETs an XRPC query at base through client and returns its body,
// at most maxResponseBytes. A status other than 200 is a *statusError.
func (r *Reconciler) fetchXRPC(ctx context.Context, client *http.Client, base, nsid string, query url.Values, accept string) ([]byte, error) {
	endpoint := base + "/xrpc/" + nsid
	if len(query) > 0 {
		endpoint += "?" + query.Encode()
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, fmt.Errorf("hostedcommunities: build %s request: %w", nsid, err)
	}
	req.Header.Set("Accept", accept)
	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("hostedcommunities: %s: %w", nsid, err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil {
		return nil, fmt.Errorf("hostedcommunities: %s: read body: %w", nsid, err)
	}
	if len(body) > maxResponseBytes {
		return nil, fmt.Errorf("hostedcommunities: %s: response larger than %d bytes", nsid, maxResponseBytes)
	}
	if resp.StatusCode != http.StatusOK {
		return nil, &statusError{nsid: nsid, status: resp.StatusCode, errorName: xrpcErrorName(body),
			retryAfter: strings.TrimSpace(resp.Header.Get("Retry-After"))}
	}
	return body, nil
}

// statusError is an XRPC answer (the AppView's or a PDS's) other than 200.
// errorName is the XRPC error body's error name, "" when the body is not an
// XRPC error (a proxy's HTML page). retryAfter is the Retry-After header.
type statusError struct {
	nsid       string
	status     int
	errorName  string
	retryAfter string
}

// xrpcErrorName is the error name of an XRPC error body
// ({"error":"NotFound",...}), or "" when body is not one.
func xrpcErrorName(body []byte) string {
	var xrpcError struct {
		Error string `json:"error"`
	}
	if err := json.Unmarshal(body, &xrpcError); err != nil {
		return ""
	}
	return xrpcError.Error
}

func (e *statusError) Error() string {
	if e.errorName != "" {
		return fmt.Sprintf("hostedcommunities: %s answered %d %s", e.nsid, e.status, e.errorName)
	}
	return fmt.Sprintf("hostedcommunities: %s answered %d", e.nsid, e.status)
}

// xrpcNotFound is the XRPC error name Coves answers for an unknown
// community.
const xrpcNotFound = "NotFound"

// xrpcRecordNotFound is the XRPC error name a PDS answers to
// com.atproto.repo.getRecord for a record the repo does not hold.
const xrpcRecordNotFound = "RecordNotFound"

// isNotFound reports whether err is an AppView 404 whose body is the XRPC
// error NotFound. A 404 with any other body (a proxy or a misrouted request)
// says nothing about the community and is a failed read.
func isNotFound(err error) bool {
	var status *statusError
	return stderrors.As(err, &status) && status.status == http.StatusNotFound && status.errorName == xrpcNotFound
}

// CommunityAccountChanged queues did's account check for the next retry
// tick (RetryFailedReconciles), as AccountChecks does, whatever the switch.
func (r *Reconciler) CommunityAccountChanged(ctx context.Context, did string) error {
	return NewAccountChecks(r.db).CommunityAccountChanged(ctx, did)
}
