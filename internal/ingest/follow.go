package ingest

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	stderrors "errors"
	"expvar"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/go-chi/chi/v5"

	"tidepool/internal/ap"
	"tidepool/internal/delegation"
	"tidepool/internal/errors"
	"tidepool/internal/groupcache"
	"tidepool/internal/materialize"
	"tidepool/internal/outbound"
	"tidepool/internal/store"
)

// FollowClient is the slice of *ap.Client the follow lifecycle needs.
type FollowClient interface {
	ResolveHandle(ctx context.Context, handle string) (string, error)
	FetchActor(ctx context.Context, iri string) (*ap.Object, error)
	SendActivity(ctx context.Context, inboxURL string, activity any) error
}

// AdminOptions configures NewAdmin. Token, Client, Materializer,
// Communities, and Service are required; Backfill, Repos, Sweeper, and
// Logger are optional (each missing dependency's endpoint answers 501).
type AdminOptions struct {
	// Token is the bearer token protecting /admin (config.AdminToken).
	Token string
	// BlockedHosts serves the /admin/blocked-hosts endpoints (optional; they
	// answer 501 when nil).
	BlockedHosts store.BlockedHosts
	// GroupFollowers serves the /admin/groups/{did}/followers endpoints
	// (optional; they answer 501 when nil).
	GroupFollowers store.GroupFollowers
	// FollowerSubscriptions deletes a removed follower's subscription record
	// at once (optional; nil leaves it to the subscription sweep).
	FollowerSubscriptions *FollowerSubscriptions
	// Client resolves handles, fetches Group actors, and delivers the
	// signed Follow/Undo activities.
	Client FollowClient
	// Materializer bridges the community before we follow it (profile
	// record first, PLAN decision 3).
	Materializer Materializer
	Communities  store.Communities
	// Actors lists bridged person actors for the user refresh-profile walk.
	Actors PersonActorLister
	// Service is the AP actor the Follow is issued by.
	Service *ap.ServiceActor
	// Backfill serves the on-demand backfill endpoint (optional).
	Backfill Backfiller
	// Repos serves POST /admin/reemit (optional; the endpoint answers 501
	// when nil). See reemit.go for what re-emission is for.
	Repos RepoReemitter
	// Bans reads standing ban records for POST /admin/reemit, which skips a
	// comment whose author is banned in its community (the endpoint answers
	// 501 unless Repos, Bans, Objects and OriginStats are all set).
	Bans StandingBanReader
	// Objects reads a comment's stored mapping for POST /admin/reemit, whose
	// recorded community decides which ban applies.
	Objects APObjectMappingReader
	// OriginStats clears a re-emitted repo's written_* columns for POST
	// /admin/reemit, so the stats writer writes the current observation.
	OriginStats OriginStatsWrittenClearer
	// Sweeper serves POST /admin/objects/sweep-deleted (optional; the
	// endpoint answers 501 when nil). See sweep.go.
	Sweeper DeleteSweeper
	// Deliveries serves the task-15 outbound queue endpoints (optional; those
	// endpoints answer 501 when nil): GET /admin/outbound inspects the queue,
	// POST /admin/outbound/redrive resets poisoned rows, POST
	// /admin/outbound/cancel parks an actor's or community's pending work.
	Deliveries store.OutboundDeliveries
	// BanReplayer serves POST /admin/inbox/replay-bans and POST
	// /admin/moderation/backfill-ban-records (optional; both answer 501 when
	// nil). See upstream_ban.go and ban_record_backfill.go.
	BanReplayer *BanReplayer
	// APActors are the native (Coves-user) actors POST /admin/actors/purge
	// looks up (optional; the endpoint answers 501 when nil).
	APActors store.APActors
	// OutboundVotes counts an actor's standing votes for POST
	// /admin/actors/purge (optional; the endpoint answers 501 when nil).
	OutboundVotes store.OutboundVotes
	// BaseContext is the root context background admin work (the
	// refresh-profile walks) runs under. Wiring the server/run context here
	// lets a walk observe shutdown, as BackfillOptions.BaseContext does for
	// async backfills. Defaults to context.Background().
	BaseContext context.Context
	// FollowAfterUndoDelay is how long a re-subscribe of a pending community
	// waits between its Undo{Follow} and its fresh Follow. Outside debug mode
	// PieFed and PyLova queue each inbox POST on celery (piefed
	// app/activitypub/routes.py:728-731), so two POSTs sent back to back can
	// be processed in either order, and an Undo processed after the Follow
	// deletes the new membership. Zero means defaultFollowAfterUndoDelay.
	FollowAfterUndoDelay time.Duration
	// GroupCache is invalidated for every Group showing an actor once POST
	// /admin/actors/purge disables it, with the Groups GroupsShowing finds
	// (both optional; nil is a no-op).
	GroupCache    groupcache.Invalidator
	GroupsShowing GroupsShowingLister
	Logger        *slog.Logger
}

// GroupsShowingLister lists the Groups whose served documents show an actor
// (*store.AnnounceStates satisfies it).
type GroupsShowingLister interface {
	GroupsShowingActor(ctx context.Context, actorDID string) ([]string, error)
}

// defaultFollowAfterUndoDelay is the AdminOptions.FollowAfterUndoDelay
// default: long enough for a peer's queue to take up the Undo before the
// Follow arrives, short enough for an operator call to wait out.
const defaultFollowAfterUndoDelay = 3 * time.Second

// followSendTimeout bounds each Follow or Undo{Follow} POST made while the
// community's subscription lock is held (store.Communities.LockSubscription),
// and with it how long the lock and its pooled connection stay held per send.
// ap.Client.SendActivity already caps itself at DefaultMaxAttempts (3)
// attempts of DefaultRequestTimeout (30s) plus backoff, about 92s; two minutes
// leaves that budget intact and also cuts off a wait for the per-host rate
// limiter, which no request timeout covers.
const followSendTimeout = 2 * time.Minute

// subscribeTailTimeout bounds subscribe once its attempt is consumed and its
// context detached: the Undo and the Follow sends (each followSendTimeout)
// plus a minute for the store calls around them. The configured
// followAfterUndoDelay is added on top where it is applied.
const subscribeTailTimeout = 2*followSendTimeout + time.Minute

// sendFollowActivity POSTs a Follow or Undo{Follow} under followSendTimeout.
func sendFollowActivity(ctx context.Context, client FollowClient, inbox string, activity any) error {
	ctx, cancel := context.WithTimeout(ctx, followSendTimeout)
	defer cancel()
	return client.SendActivity(ctx, inbox, activity)
}

// lockSubscription takes the community's subscription lock and returns its
// release, which logs a failure to end the hold.
func lockSubscription(ctx context.Context, communities store.Communities, groupIRI string, logger *slog.Logger) (func(), error) {
	release, err := communities.LockSubscription(ctx, groupIRI)
	if err != nil {
		return nil, err
	}
	return func() {
		if err := release(); err != nil {
			logger.Error("release subscription lock", "community", groupIRI, "error", err)
		}
	}, nil
}

// Admin is the operator API driving the community subscription lifecycle,
// plus the maintenance endpoints for bridged objects, repos, and counters:
//
//	POST   /admin/communities           {"community":"!tech@lemmy.world"}
//	DELETE /admin/communities           {"community":"!tech@lemmy.world"}
//	GET    /admin/communities
//	POST   /admin/communities/backfill  {"community":"!tech@lemmy.world"}
//	POST   /admin/communities/refresh-profile {"community":"!tech@lemmy.world"} (or {"all":true})
//	POST   /admin/users/refresh-profile {"all":true}
//	POST   /admin/communities/reconcile (follow list configured only)
//	POST   /admin/dns/reconcile         (Cloudflare token configured only)
//	POST   /admin/reemit                {"did":"did:plc:..."} (or {} for all)
//	POST   /admin/objects/sweep-deleted {"ap_ids":["https://..."]}
//	POST   /admin/inbox/replay-bans     {"dry_run":true} (or false)
//	POST   /admin/moderation/backfill-removal-withholds {"dry_run":true} (or false)
//	POST   /admin/moderation/backfill-ban-records {"dry_run":true} (or false)
//	POST   /admin/media/backfill-aspect-ratios {"dry_run":true} (or false)
//	POST   /admin/media/backfill-shared-removal-blobs {"dry_run":true} (or false)
//	POST   /admin/actors/purge          {"did":"did:plc:...","dryRun":true} (or false)
//	GET    /admin/divergence            (reconciliation report; READ-ONLY)
//	GET    /admin/blocked-hosts
//	POST   /admin/blocked-hosts         {"host":"bad.example","reason":"spam","created_by":"ops"}
//	DELETE /admin/blocked-hosts/{host}
//	GET    /admin/groups/{did}/followers
//	DELETE /admin/groups/{did}/followers?actor=https://...
//	GET    /admin/metrics               (tidepool's own expvar counters)
//
// All endpoints require "Authorization: Bearer $ADMIN_TOKEN".
type Admin struct {
	token         string
	client        FollowClient
	mat           Materializer
	communities   store.Communities
	actors        PersonActorLister
	service       *ap.ServiceActor
	backfill      Backfiller
	repos         RepoReemitter
	bans          StandingBanReader
	objects       APObjectMappingReader
	originStats   OriginStatsWrittenClearer
	sweeper       DeleteSweeper
	deliveries    store.OutboundDeliveries
	banReplayer   *BanReplayer
	apActors      store.APActors
	votes         store.OutboundVotes
	blocked       store.BlockedHosts
	followers     store.GroupFollowers
	subscriptions *FollowerSubscriptions
	logger        *slog.Logger
	// followAfterUndoDelay separates a re-subscribe's Undo from its Follow
	// (AdminOptions.FollowAfterUndoDelay).
	followAfterUndoDelay time.Duration
	// reconciler serves POST /admin/communities/reconcile; nil (the
	// endpoint answers 501) unless a follow list is configured. Set once
	// during startup via SetFollowReconciler, before the server listens.
	reconciler *FollowReconciler
	// dnsReconciler serves POST /admin/dns/reconcile; set during startup
	// when Cloudflare delegation is configured.
	dnsReconciler *delegation.Reconciler
	// divergence serves GET /admin/divergence; nil (the endpoint answers
	// 501) unless the reconciliation sweep is wired. Set once during
	// startup via SetDivergenceReconciler, before the server listens.
	divergence *DivergenceReconciler
	// purger serves POST /admin/actors/purge; nil (the endpoint answers
	// 501) unless the consumer is enabled. Set once during startup via
	// SetActorPurger, before the server listens.
	purger ActorPurger
	// groupCache and groupsShowing are AdminOptions.GroupCache and
	// AdminOptions.GroupsShowing.
	groupCache    groupcache.Invalidator
	groupsShowing GroupsShowingLister
	// baseCtx roots background admin work; walkMu serializes the
	// community refresh-profile walk and userWalkMu the user one (TryLock
	// refuses a second walk of a kind while one runs instead of doubling the
	// fetch rate); walks lets Wait drain both on shutdown. Per instance, not
	// package-level, so two Admins (or two test harnesses) never share a
	// gate.
	baseCtx    context.Context
	walkMu     sync.Mutex
	userWalkMu sync.Mutex
	walks      sync.WaitGroup
}

// SetFollowReconciler wires the optional follow-list reconciler in after
// construction (the reconciler itself needs the Admin's subscribe cores, so
// it is necessarily built second).
func (a *Admin) SetFollowReconciler(r *FollowReconciler) { a.reconciler = r }

// SetDivergenceReconciler wires the optional reconciliation sweep in after
// construction, as SetFollowReconciler does for the follow list.
func (a *Admin) SetDivergenceReconciler(r *DivergenceReconciler) { a.divergence = r }

// ActorPurger withdraws a native actor's federated content: the destructive
// opt-out tier, reached from POST /admin/actors/purge.
type ActorPurger interface {
	DeleteRemoteContent(ctx context.Context, did string) error
}

// SetActorPurger wires the optional actor purger in after construction (it is
// built with the consumer).
func (a *Admin) SetActorPurger(p ActorPurger) { a.purger = p }

// SetDNSReconciler wires the optional DNS delegation reconciler during startup.
func (a *Admin) SetDNSReconciler(r *delegation.Reconciler) { a.dnsReconciler = r }

// NewAdmin validates options and builds the Admin API.
func NewAdmin(opts AdminOptions) (*Admin, error) {
	if opts.Token == "" {
		return nil, errors.NewValidationError("token", "must not be empty")
	}
	if opts.Client == nil {
		return nil, errors.NewValidationError("client", "must not be nil")
	}
	if opts.Materializer == nil {
		return nil, errors.NewValidationError("materializer", "must not be nil")
	}
	if opts.Communities == nil {
		return nil, errors.NewValidationError("communities", "must not be nil")
	}
	if opts.Actors == nil {
		return nil, errors.NewValidationError("actors", "must not be nil")
	}
	if opts.Service == nil {
		return nil, errors.NewValidationError("service", "must not be nil")
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	baseCtx := opts.BaseContext
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	followAfterUndoDelay := opts.FollowAfterUndoDelay
	if followAfterUndoDelay <= 0 {
		followAfterUndoDelay = defaultFollowAfterUndoDelay
	}
	return &Admin{
		token:         opts.Token,
		client:        opts.Client,
		mat:           opts.Materializer,
		communities:   opts.Communities,
		actors:        opts.Actors,
		service:       opts.Service,
		backfill:      opts.Backfill,
		repos:         opts.Repos,
		bans:          opts.Bans,
		objects:       opts.Objects,
		originStats:   opts.OriginStats,
		sweeper:       opts.Sweeper,
		deliveries:    opts.Deliveries,
		banReplayer:   opts.BanReplayer,
		apActors:      opts.APActors,
		votes:         opts.OutboundVotes,
		blocked:       opts.BlockedHosts,
		followers:     opts.GroupFollowers,
		subscriptions: opts.FollowerSubscriptions,
		groupCache:    opts.GroupCache,
		groupsShowing: opts.GroupsShowing,
		logger:        logger,
		baseCtx:       baseCtx,

		followAfterUndoDelay: followAfterUndoDelay,
	}, nil
}

// Routes mounts the admin API on a chi router. /admin/metrics serves ONLY
// tidepool's own expvar counters (keys prefixed "tidepool_": the lexicon
// validation-failure counter and the per-surface rate-limit refusal
// counters), bearer-protected like the rest of /admin. It deliberately does
// NOT use expvar.Handler(), which would also expose Go's global "cmdline"
// and "memstats" — process internals no operator asked to publish.
func (a *Admin) Routes(r chi.Router) {
	r.Route("/admin", func(r chi.Router) {
		r.Use(requireBearer(a.token, a.logger))
		r.Post("/communities", a.handleSubscribe)
		r.Delete("/communities", a.handleUnsubscribe)
		r.Get("/communities", a.handleList)
		r.Post("/communities/backfill", a.handleBackfill)
		r.Post("/communities/refresh-profile", a.handleRefreshProfile)
		r.Post("/communities/reconcile", a.handleReconcile)
		r.Post("/users/refresh-profile", a.handleRefreshUsers)
		r.Post("/dns/reconcile", a.handleDNSReconcile)
		r.Post("/reemit", a.handleReemit)
		r.Post("/objects/sweep-deleted", a.handleSweepDeleted)
		r.Post("/inbox/replay-bans", a.handleReplayBans)
		r.Post("/moderation/backfill-removal-withholds", a.handleBackfillRemovalWithholds)
		r.Post("/moderation/backfill-ban-records", a.handleBackfillBanRecords)
		r.Post("/media/backfill-aspect-ratios", a.handleBackfillAspectRatios)
		r.Post("/media/backfill-shared-removal-blobs", a.handleBackfillSharedRemovalBlobs)
		r.Post("/actors/purge", a.handleActorPurge)
		r.Get("/divergence", a.handleDivergence)
		r.Get("/outbound", a.handleOutboundInspect)
		r.Post("/outbound/redrive", a.handleOutboundRedrive)
		r.Post("/outbound/cancel", a.handleOutboundCancel)
		r.Get("/blocked-hosts", a.handleBlockedHostsList)
		r.Post("/blocked-hosts", a.handleBlockedHostsAdd)
		r.Delete("/blocked-hosts/{host}", a.handleBlockedHostsRemove)
		r.Get("/groups/{did}/followers", a.handleGroupFollowersList)
		r.Delete("/groups/{did}/followers", a.handleGroupFollowersRemove)
		r.Method(http.MethodGet, "/metrics", http.HandlerFunc(scopedMetrics))
	})
}

// handleOutboundInspect reports the delivery queue depth by state — the
// operator's window on pending/poisoned/cancelled backlog (task 15).
func (a *Admin) handleOutboundInspect(w http.ResponseWriter, r *http.Request) {
	if a.deliveries == nil {
		http.Error(w, "outbound delivery is not configured", http.StatusNotImplemented)
		return
	}
	counts, err := a.deliveries.CountsByState(r.Context())
	if err != nil {
		a.logger.Error("outbound inspect failed", "error", err)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	byState := map[string]int{}
	for state, n := range counts {
		byState[string(state)] = n
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	_ = json.NewEncoder(w).Encode(map[string]any{"by_state": byState})
}

// outboundMutateRequest is the shared body for redrive/cancel: any subset of
// the optional filters.
type outboundMutateRequest struct {
	Activity  string `json:"activity"`
	Community string `json:"community"`
	Actor     string `json:"actor"`
	All       bool   `json:"all"`
}

// handleOutboundRedrive resets poisoned deliveries back to pending, scoped to
// one activity or community. An unscoped redrive (no filter) would re-attempt
// EVERY poisoned delivery at once, so it is refused unless the caller opts in
// explicitly with {"all":true} — a malformed body is a 400, never a silent
// fleet-wide redrive.
func (a *Admin) handleOutboundRedrive(w http.ResponseWriter, r *http.Request) {
	if a.deliveries == nil {
		http.Error(w, "outbound delivery is not configured", http.StatusNotImplemented)
		return
	}
	var req outboundMutateRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, `body must be JSON: {"activity":"..."} | {"community":"..."} | {"all":true}`, http.StatusBadRequest)
		return
	}
	if req.Activity == "" && req.Community == "" && !req.All {
		http.Error(w, `refusing an unscoped redrive: set {"activity":"..."}, {"community":"..."}, or {"all":true}`, http.StatusBadRequest)
		return
	}
	redriven, superseded, err := a.deliveries.RedrivePoisoned(r.Context(), req.Activity, req.Community)
	if err != nil {
		a.logger.Error("outbound redrive failed", "error", err)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	_ = json.NewEncoder(w).Encode(map[string]any{"redriven": redriven, "superseded": superseded})
}

// handleOutboundCancel parks an actor's or a community's PENDING deliveries as
// cancelled (consent withdrawal / community removal). Exactly one of actor or
// community must be given.
//
// An actor cancel means "never as this persona", not "stop the community's
// moderation": the actor's pending moderation Announces are first rebuilt
// for the service Person (rebuildModerationForServicePerson) and stay
// pending; the actor's other pending work is cancelled. The rebuild commits
// before the cancel runs: if the rebuild fails nothing is cancelled and the
// moderation Announces still name the actor; if the cancel then fails, the
// rebuilt rows stay rebuilt and a retry is idempotent. Only Announces
// pending at the time of the call are rebuilt (not those held for refusal
// settlement). With no service moderation Person minted, nothing is
// rebuilt: the moderation Announces' pending deliveries are marked
// awaiting the service Person (store.DeliveryAwaitingServicePerson), so the
// worker never sends them as the actor and parks them until that Person
// exists, then sends them as its; the actor's own work is still cancelled,
// and the response says service_person_absent and counts the marked
// deliveries (awaiting_service_person).
func (a *Admin) handleOutboundCancel(w http.ResponseWriter, r *http.Request) {
	if a.deliveries == nil {
		http.Error(w, "outbound delivery is not configured", http.StatusNotImplemented)
		return
	}
	var req outboundMutateRequest
	if r.Body != nil {
		_ = json.NewDecoder(r.Body).Decode(&req)
	}
	if (req.Actor == "") == (req.Community == "") {
		http.Error(w, `body must set exactly one of {"actor":"did:..."} or {"community":"https://..."}`, http.StatusBadRequest)
		return
	}
	response := map[string]any{}
	var cancelled int64
	var err error
	if req.Actor != "" {
		var rebuilt int64
		var servicePersonAbsent bool
		rebuilt, servicePersonAbsent, err = a.rebuildModerationForServicePerson(r.Context(), req.Actor)
		if err == nil {
			response["rebuilt"] = rebuilt
			if servicePersonAbsent {
				var awaiting int64
				awaiting, err = a.deliveries.MarkPendingModerationAwaitingServicePerson(r.Context(), req.Actor)
				response["service_person_absent"] = true
				response["awaiting_service_person"] = awaiting
				a.logger.Warn("outbound cancel: no service moderation Person; the actor's moderation Announces wait for it",
					"actor", req.Actor, "deliveries", awaiting)
			}
			if err == nil {
				cancelled, err = a.deliveries.CancelForActor(r.Context(), req.Actor)
			}
		}
	} else {
		cancelled, err = a.deliveries.CancelForCommunity(r.Context(), req.Community)
	}
	if err != nil {
		a.logger.Error("outbound cancel failed", "error", err)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	response["cancelled"] = cancelled
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	_ = json.NewEncoder(w).Encode(response)
}

// rebuildModerationForServicePerson rewrites the actor's pending moderation
// Announces as the service moderation Person's, and returns how many it
// rewrote. The service Person is read before the rewrite's transaction
// opens; with none minted nothing is rewritten and servicePersonAbsent is
// true.
func (a *Admin) rebuildModerationForServicePerson(ctx context.Context, actorDID string) (rebuilt int64, servicePersonAbsent bool, err error) {
	if a.apActors == nil {
		return 0, true, nil
	}
	service, err := a.apActors.GetByDID(ctx, store.ModerationPersonDID)
	switch {
	case errors.IsNotFound(err):
		return 0, true, nil
	case err != nil:
		return 0, false, fmt.Errorf("read the service moderation Person: %w", err)
	case service.ActorID == "":
		return 0, true, nil
	}
	rebuilt, err = a.deliveries.RebuildPendingModerationForActor(ctx, actorDID, func(payload []byte) ([]byte, error) {
		return outbound.GroupModerationAnnounceAs(payload, service.ActorID)
	})
	return rebuilt, false, err
}

// scopedMetrics writes the JSON expvar map filtered to tidepool's own
// counters — the same wire format as expvar.Handler(), minus Go's global
// cmdline/memstats.
func scopedMetrics(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	_, _ = io.WriteString(w, "{")
	first := true
	expvar.Do(func(kv expvar.KeyValue) {
		if !strings.HasPrefix(kv.Key, "tidepool") {
			return
		}
		if !first {
			_, _ = io.WriteString(w, ",")
		}
		first = false
		_, _ = fmt.Fprintf(w, "%q: %s", kv.Key, kv.Value)
	})
	_, _ = io.WriteString(w, "}\n")
}

// communityRequest is the shared request body: a Lemmy-style handle
// ("!tech@lemmy.world") or the Group's AP id URL.
type communityRequest struct {
	Community string `json:"community"`
}

// communityResponse reports a community's bridge state.
type communityResponse struct {
	Community      string `json:"community"`
	DID            string `json:"did"`
	FollowState    string `json:"follow_state"`
	LastBackfillAt string `json:"last_backfill_at,omitempty"`
}

func communityJSON(c *store.Community) communityResponse {
	resp := communityResponse{
		Community:   c.APGroupID,
		DID:         c.DID,
		FollowState: string(c.FollowState),
	}
	if c.LastBackfillAt != nil {
		resp.LastBackfillAt = c.LastBackfillAt.UTC().Format("2006-01-02T15:04:05Z")
	}
	return resp
}

// adminError carries the admin API's HTTP mapping for a failed
// subscribe/unsubscribe step, so the HTTP handlers and the follow-list
// reconciler can share one transport-agnostic core. The core logs each
// failure at the site that understands it; handlers only translate.
type adminError struct {
	status int    // HTTP status the admin API reports
	public string // operator-facing message (response body)
	err    error  // underlying cause; nil for pure policy refusals
}

func (e *adminError) Error() string {
	if e.err != nil {
		return e.public + ": " + e.err.Error()
	}
	return e.public
}

func (e *adminError) Unwrap() error { return e.err }

// writeAdminError translates a subscribe/unsubscribe core failure into the
// HTTP response. Non-adminError errors cannot happen today (the cores wrap
// everything), but map to 500 rather than panicking on a future oversight.
func writeAdminError(w http.ResponseWriter, err error) {
	var ae *adminError
	if stderrors.As(err, &ae) {
		http.Error(w, ae.public, ae.status)
		return
	}
	http.Error(w, "internal error", http.StatusInternalServerError)
}

// handleSubscribe resolves, bridges, and follows a community:
// WebFinger → fetch Group → materialize community profile → follow_state
// pending → signed Follow from the service actor (Accept arrives via the
// inbox and flips it to accepted, which triggers backfill). A community a
// Coves moderator removed is refused with 409.
func (a *Admin) handleSubscribe(w http.ResponseWriter, r *http.Request) {
	var req communityRequest
	if err := decodeJSONBody(r, &req); err != nil || strings.TrimSpace(req.Community) == "" {
		http.Error(w, `body must be {"community":"!name@instance"}`, http.StatusBadRequest)
		return
	}

	community, err := a.subscribe(r.Context(), req.Community, store.FollowProvenanceManual, false)
	if err != nil {
		writeAdminError(w, err)
		return
	}
	if community.FollowState == store.FollowStateAccepted {
		// Already subscribed; idempotent success.
		writeJSON(w, http.StatusOK, communityJSON(community))
		return
	}
	writeJSON(w, http.StatusAccepted, communityJSON(community))
}

// subscribe is the transport-agnostic core of handleSubscribe, shared with
// the follow-list reconciler. On success the returned community is either
// already accepted (idempotent no-op, or an Accept that arrived during the
// Follow POST) or pending, with provenance recorded as how it was followed. A
// removed community is refused with a 409 carrying a *communityRemovedError,
// before any fetch when Tidepool already has it, after the mint when the label
// arrived before the community, at the pending write, and after the Follow
// send when the removal committed while the Follow was in flight (the Follow
// is then taken back).
//
// From reading the state it records pending over through the Follow send and
// its read-back, subscribe holds the community's subscription lock, so neither
// an unsubscribe nor a retrier claim sends anything for the community
// meanwhile (a retrier Undo landing after this Follow's Accept would remove
// the membership under an accepted row). Once the pending write has consumed
// an attempt, the rest (a re-subscribe's Undo, the delay, the outstanding
// Follow's record, the Follow and the read-back) runs detached from ctx: an
// abandoned tail would leave the row pending with no Follow out until a
// retrier claim, and with a budget of one attempt the retrier would give it
// up without any Follow sent. Each send is bounded by followSendTimeout.
//
// With refuseNSFW, an instance or post-walk add fetches the Group before the
// mint and refuses a sensitive one with a 422 that errors.Is errCommunityNSFW.
func (a *Admin) subscribe(ctx context.Context, ref string, provenance store.FollowProvenance, refuseNSFW bool) (*store.Community, error) {
	groupIRI, err := a.resolveCommunity(ctx, ref)
	if err != nil {
		return nil, a.resolveError(ref, err)
	}
	groupIRI, err = a.canonicalGroupIRI(ctx, groupIRI)
	if err != nil {
		a.logger.Error("subscribe: canonicalize group IRI", "community", groupIRI, "error", err)
		return nil, &adminError{status: http.StatusBadGateway,
			public: "failed to fetch community actor", err: err}
	}

	known, err := a.communities.GetByAPGroupID(ctx, groupIRI)
	switch {
	case err == nil:
		if err := a.refuseRemoved(ctx, known); err != nil {
			return nil, err
		}
	case !errors.IsNotFound(err):
		a.logger.Error("subscribe: look up community", "community", groupIRI, "error", err)
		return nil, &adminError{status: http.StatusInternalServerError,
			public: "internal error", err: err}
	}

	// group is the Group document the NSFW check fetched, when it ran.
	var group *ap.Object
	if refuseNSFW && (provenance == store.FollowProvenanceInstance || provenance == store.FollowProvenancePostWalk) {
		if group, err = a.refuseNSFWGroup(ctx, groupIRI); err != nil {
			return nil, err
		}
	}

	// Bridge the community first: DID minted, community.profile committed —
	// content referencing it can land the moment announces start. A document
	// the NSFW check fetched is handed over, so its sensitive flag is stored
	// even on a fresh profile (a community that switched back is not
	// unfollowed again by the next sweep).
	var community *store.Community
	if group != nil {
		community, err = a.mat.EnsureCommunityWithDocument(ctx, groupIRI, group)
	} else {
		community, err = a.mat.EnsureCommunity(ctx, &ap.Object{ID: groupIRI})
	}
	if err != nil {
		if materialize.IsSkip(err) {
			a.logger.Warn("subscribe refused", "community", groupIRI, "reason", err.Error())
			return nil, &adminError{status: http.StatusUnprocessableEntity,
				public: "community cannot be bridged: " + err.Error(), err: err}
		}
		a.logger.Error("subscribe: materialize community", "community", groupIRI, "error", err)
		return nil, &adminError{status: http.StatusBadGateway,
			public: "failed to bridge community", err: err}
	}
	if known == nil {
		if err := a.refuseRemoved(ctx, community); err != nil {
			return nil, err
		}
	}

	if community.FollowState == store.FollowStateAccepted {
		return community, nil
	}

	group, err = a.client.FetchActor(ctx, groupIRI)
	if err != nil {
		a.logger.Error("subscribe: fetch group", "community", groupIRI, "error", err)
		return nil, &adminError{status: http.StatusBadGateway,
			public: "failed to fetch community actor", err: err}
	}
	inbox := group.SharedInboxOrInbox()
	if inbox == "" {
		return nil, &adminError{status: http.StatusUnprocessableEntity,
			public: "community actor advertises no inbox"}
	}

	follow, err := a.buildFollow(groupIRI)
	if err != nil {
		a.logger.Error("subscribe: build follow", "community", groupIRI, "error", err)
		return nil, &adminError{status: http.StatusInternalServerError,
			public: "failed to build Follow", err: err}
	}
	release, err := lockSubscription(ctx, a.communities, groupIRI, a.logger)
	if err != nil {
		a.logger.Error("subscribe: lock subscription", "community", groupIRI, "error", err)
		return nil, &adminError{status: http.StatusInternalServerError,
			public: "failed to lock subscription", err: err}
	}
	defer release()
	community, err = a.readFollowState(ctx, groupIRI)
	if err != nil {
		return nil, err
	}
	if community.FollowState == store.FollowStateAccepted {
		return community, nil
	}

	// Pending is recorded before the send, with the Follow's id: PieFed and
	// PyLova in debug mode POST the Accept before answering the Follow (piefed
	// routes.py:728-733), and that Accept must find the subscription pending
	// and waiting on this Follow, and stand. A re-subscribe that withdraws first
	// records no outstanding Follow until its Undo has gone out, so the Accept
	// of the Follow being withdrawn does not count. The write is conditional
	// on the state read above: when an Accept moved the row since, nothing is
	// sent and the current row is the answer.
	prior := community.FollowState
	// A pending or gave_up row whose Follow went out may already count us as
	// a member (a gave_up peer may have processed the final Follow without
	// its Accept reaching us), so its Follow is withdrawn first. A pending
	// row with no follow_requested_at has its Follow owed and not yet sent (a
	// removal's negation re-pends it so), so the peer holds no membership to
	// withdraw.
	withdrawFirst := (prior == store.FollowStatePending || prior == store.FollowStateGaveUp) &&
		community.FollowRequestedAt != nil
	outstanding := follow.ID
	if withdrawFirst {
		outstanding = ""
	}
	recorded, err := a.communities.SetFollowPendingIf(ctx, groupIRI, prior, outstanding, provenance)
	if stderrors.Is(err, store.ErrCommunityRemoved) {
		a.logger.Info("follow refused: community is removed", "community", groupIRI)
		return nil, removedRefusal(groupIRI)
	}
	if err != nil {
		a.logger.Error("subscribe: record pending follow", "community", groupIRI, "error", err)
		return nil, &adminError{status: http.StatusInternalServerError,
			public: "failed to record follow state", err: err}
	}
	if !recorded {
		current, err := a.readFollowState(ctx, groupIRI)
		if err != nil {
			return nil, err
		}
		a.logger.Info("subscribe: follow state changed before the Follow was recorded; nothing sent",
			"community", groupIRI, "read", prior, "follow_state", current.FollowState)
		return current, nil
	}
	// The attempt is consumed: a cancel from here on must not strand the row.
	// The detached tail still has a deadline, so a wedged store call cannot
	// hold the subscription lock forever.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), subscribeTailTimeout+a.followAfterUndoDelay)
	defer cancel()
	if withdrawFirst {
		// A re-subscribe of a pending or gave_up community: the peer may
		// already hold the membership and never re-Accepts a member's Follow (piefed
		// routes.py:942-959), so withdraw it first. The Undo and the Follow
		// stay in this one call (an operator re-subscribe expects a Follow to
		// go out now), separated by followAfterUndoDelay so a peer queueing
		// inbox POSTs (piefed routes.py:728-731) processes the Undo first.
		sendUndoFollow(ctx, a.client, a.service, inbox, groupIRI, a.logger)
		stop, err := a.awaitFollowAfterUndo(ctx, groupIRI, follow.ID)
		if err != nil || stop != nil {
			return stop, err
		}
	}
	if err := sendFollowActivity(ctx, a.client, inbox, follow); err != nil {
		if prior != store.FollowStateNone {
			// A re-subscribe (of a pending, rejected or gave_up row) is left
			// pending at attempt 1, not reverted: the Undo may have withdrawn
			// the membership, and reverted to none the row would drop out of
			// the tracked set and the follow-list sweep would subscribe it
			// again as missing. The retrier spends the restarted budget and
			// gives up again if the peer stays unreachable.
			a.logger.Error("subscribe: deliver follow; the subscription stays pending, "+
				"and the retrier follows again while attempts remain",
				"community", groupIRI, "error", err)
		} else {
			a.logger.Error("subscribe: deliver follow", "community", groupIRI, "error", err)
			if _, revertErr := a.communities.RevertPendingFollow(ctx, groupIRI, follow.ID); revertErr != nil {
				a.logger.Error("subscribe: revert pending follow", "community", groupIRI, "error", revertErr)
			}
		}
		return nil, &adminError{status: http.StatusBadGateway,
			public: "failed to deliver Follow", err: err}
	}
	// A removal that committed while the Follow was in flight may have sent
	// its Undo{Follow} first: take this Follow back. A failed take-back, or a
	// removal that cannot be read, is owed by an active removal (marking one
	// owes nothing without an active removal), so the follow retrier sends it.
	removed, err := communityRemoved(ctx, a.communities, community.DID)
	if err != nil {
		a.logger.Warn("subscribe: read community removal after the send failed; an active removal owes the Undo{Follow}",
			"community", groupIRI, "error", err)
		a.markUnfollowOwedAfterSubscribe(ctx, groupIRI, community.DID)
	} else if removed {
		if err := a.sendUndoFollow(ctx, groupIRI); err != nil {
			a.logger.Warn("subscribe: removed community's Follow not taken back; the follow retrier sends the Undo{Follow}",
				"community", groupIRI, "error", err)
			a.markUnfollowOwedAfterSubscribe(ctx, groupIRI, community.DID)
		}
		return nil, removedRefusal(groupIRI)
	}
	a.logger.Info("follow sent; awaiting accept", "community", groupIRI, "did", community.DID)

	// Re-read: an Accept may have landed during the send.
	current, err := a.communities.GetByAPGroupID(ctx, groupIRI)
	if err == nil {
		return current, nil
	}
	a.logger.Warn("subscribe: re-read after follow send failed; answering pending",
		"community", groupIRI, "error", err)
	community.FollowState = store.FollowStatePending
	return community, nil
}

// markUnfollowOwedAfterSubscribe records the Undo{Follow} taking back
// subscribe's Follow as owed by the community's active removal, if it has one.
func (a *Admin) markUnfollowOwedAfterSubscribe(ctx context.Context, groupIRI, did string) {
	if err := markUnfollowOwed(ctx, a.communities, did); err != nil {
		a.logger.Error("subscribe: removed community's Undo{Follow} not recorded as owed; Lemmy may list Tidepool as a follower",
			"community", groupIRI, "error", err)
	}
}

// errCommunityNSFW is the cause of a skip_nsfw host's refusal of a community
// whose Group is sensitive.
var errCommunityNSFW = stderrors.New("community is NSFW-flagged")

// refuseNSFWGroup fetches the Group and refuses it when it is sensitive, before
// anything is minted or stored. It returns the Group it fetched otherwise. A tombstoned or missing Group is refused as the
// mint's own fetch refuses it (materialize's actorDoc), since this fetch now
// comes first.
func (a *Admin) refuseNSFWGroup(ctx context.Context, groupIRI string) (*ap.Object, error) {
	group, err := a.client.FetchActor(ctx, groupIRI)
	if err != nil {
		if errors.IsTombstoned(err) {
			return nil, a.refuseGroup(&materialize.SkipError{APID: groupIRI, Reason: "actor is tombstoned upstream"})
		}
		if errors.IsNotFound(err) {
			return nil, a.refuseGroup(&materialize.SkipError{APID: groupIRI, Reason: "actor document is unavailable upstream"})
		}
		a.logger.Error("subscribe: fetch group", "community", groupIRI, "error", err)
		return nil, &adminError{status: http.StatusBadGateway,
			public: "failed to fetch community actor", err: err}
	}
	if group.Sensitive == nil || !*group.Sensitive {
		return group, nil
	}
	return nil, a.refuseGroup(&materialize.SkipError{APID: groupIRI, Reason: errCommunityNSFW.Error(), Cause: errCommunityNSFW})
}

// refuseGroup logs refusal and answers it as the admin API's 422.
func (a *Admin) refuseGroup(refusal *materialize.SkipError) error {
	a.logger.Warn("subscribe refused", "community", refusal.APID, "reason", refusal.Reason)
	return &adminError{status: http.StatusUnprocessableEntity,
		public: "community cannot be bridged: " + refusal.Error(), err: refusal}
}

// communityRemovedError names the removed community a follow was refused for.
type communityRemovedError struct{ groupIRI string }

func (e *communityRemovedError) Error() string {
	return "community " + e.groupIRI + " is removed"
}

func (e *communityRemovedError) Unwrap() error { return store.ErrCommunityRemoved }

// removedRefusal is the admin API's 409 for a follow of a removed community.
func removedRefusal(groupIRI string) *adminError {
	return &adminError{status: http.StatusConflict,
		public: "community is removed by a Coves moderator",
		err:    &communityRemovedError{groupIRI: groupIRI}}
}

// refuseRemoved answers removedRefusal when community is removed.
func (a *Admin) refuseRemoved(ctx context.Context, community *store.Community) error {
	removed, err := communityRemoved(ctx, a.communities, community.DID)
	if err != nil {
		a.logger.Error("read community removal", "community", community.APGroupID, "error", err)
		return &adminError{status: http.StatusInternalServerError, public: "internal error", err: err}
	}
	if removed {
		a.logger.Info("follow refused: community is removed", "community", community.APGroupID)
		return removedRefusal(community.APGroupID)
	}
	return nil
}

// communityRemoved reports whether the community with did is removed. A
// communities store without removals (a test double) removes nothing.
func communityRemoved(ctx context.Context, communities store.Communities, did string) (bool, error) {
	removals, ok := communities.(store.CommunityRemovals)
	if !ok {
		return false, nil
	}
	return removals.CommunityRemoved(ctx, did)
}

// markUnfollowOwedTimeout bounds recording an owed Undo{Follow}.
const markUnfollowOwedTimeout = 10 * time.Second

// markUnfollowOwed records that the active removal of the community with did
// owes Lemmy an Undo{Follow}, for a Follow sent while the removal committed
// whose take-back did not go out. A community with no active removal owes
// nothing. A communities store without removals (a test double) records
// nothing.
func markUnfollowOwed(ctx context.Context, communities store.Communities, did string) error {
	removals, ok := communities.(store.CommunityRemovals)
	if !ok {
		return nil
	}
	// The take-back usually failed because ctx ended, so the mark runs on a
	// bounded context of its own.
	markCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), markUnfollowOwedTimeout)
	defer cancel()
	if err := removals.MarkUnfollowOwed(markCtx, did); err != nil && !errors.IsNotFound(err) {
		return err
	}
	return nil
}

// canonicalGroupIRI returns the lowercased form of a Group IRI whose path has
// upper case when the peer serves the same Group there. PieFed serves
// /c/TideTest echoing the requested case (piefed routes.py:480-524) but signs
// and addresses everything it sends with the lowercase public_url()
// (models.py:822-824). The lowercase id is adopted only when it serves an actor
// with that exact id and the same public key. The IRI is kept as given when
// the given actor's key is missing or empty (ap clears a PEM over its cap), when
// either spelling is definitively absent (not found, gone, not an actor) or the
// lowercase IRI serves a different actor; every such fall-back is logged. Any
// other fetch failure (timeout, 5xx, 429) is returned, so the subscribe fails
// and is retried instead of minting the community under the wrong IRI.
func (a *Admin) canonicalGroupIRI(ctx context.Context, groupIRI string) (string, error) {
	parsed, err := url.Parse(groupIRI)
	if err != nil {
		a.logger.Warn("canonical group IRI: unparsable; keeping as given", "community", groupIRI, "error", err)
		return groupIRI, nil
	}
	if parsed.Path == strings.ToLower(parsed.Path) {
		return groupIRI, nil
	}
	parsed.Path = strings.ToLower(parsed.Path)
	parsed.RawPath = ""
	lowered := parsed.String()

	given, err := a.client.FetchActor(ctx, groupIRI)
	if err != nil {
		if !definitelyAbsent(err) {
			return groupIRI, fmt.Errorf("fetch group %s: %w", groupIRI, err)
		}
		a.logger.Info("canonical group IRI: given IRI not found; keeping as given",
			"community", groupIRI, "error", err)
		return groupIRI, nil
	}
	if given.PublicKey == nil || strings.TrimSpace(given.PublicKey.PublicKeyPem) == "" {
		a.logger.Warn("canonical group IRI: given actor has no usable public key; keeping as given", "community", groupIRI)
		return groupIRI, nil
	}
	canonical, err := a.client.FetchActor(ctx, lowered)
	if err != nil {
		if !definitelyAbsent(err) {
			return groupIRI, fmt.Errorf("fetch lowercase group %s: %w", lowered, err)
		}
		a.logger.Info("canonical group IRI: lowercase IRI not found; keeping as given",
			"community", groupIRI, "lowered", lowered, "error", err)
		return groupIRI, nil
	}
	if canonical.ID != lowered {
		a.logger.Warn("canonical group IRI: lowercase actor has a different id; keeping as given",
			"community", groupIRI, "lowered", lowered, "lowered_id", canonical.ID)
		return groupIRI, nil
	}
	if canonical.PublicKey == nil ||
		strings.TrimSpace(canonical.PublicKey.PublicKeyPem) != strings.TrimSpace(given.PublicKey.PublicKeyPem) {
		loweredKeyID := ""
		if canonical.PublicKey != nil {
			loweredKeyID = canonical.PublicKey.ID
		}
		a.logger.Warn("canonical group IRI: lowercase actor has a different key; keeping as given",
			"community", groupIRI, "lowered", lowered,
			"given_key_id", given.PublicKey.ID, "lowered_key_id", loweredKeyID)
		return groupIRI, nil
	}
	a.logger.Info("canonical group IRI: adopting lowercase Group IRI", "community", groupIRI, "lowered", lowered)
	return lowered, nil
}

// definitelyAbsent reports whether an actor fetch failure means the IRI serves
// no actor (not found, gone, or not an actor document) rather than a failure
// worth retrying.
func definitelyAbsent(err error) bool {
	return errors.IsNotFound(err) || errors.IsTombstoned(err) || errors.IsValidation(err)
}

// lookupCommunity reads the bridged community for an admin request's Group
// IRI. subscribe stores a mixed-case IRI under its lowercase form when the
// peer serves the same Group there (canonicalGroupIRI), so a NotFound for an
// IRI whose path has upper case is retried with the path lowercased. It does
// no network fetch: unsubscribing from a dead instance must still work.
func (a *Admin) lookupCommunity(ctx context.Context, groupIRI string) (*store.Community, error) {
	community, err := a.communities.GetByAPGroupID(ctx, groupIRI)
	if !errors.IsNotFound(err) {
		return community, err
	}
	parsed, parseErr := url.Parse(groupIRI)
	if parseErr != nil || parsed.Path == strings.ToLower(parsed.Path) {
		return nil, err
	}
	parsed.Path = strings.ToLower(parsed.Path)
	parsed.RawPath = ""
	return a.communities.GetByAPGroupID(ctx, parsed.String())
}

// awaitFollowAfterUndo waits followAfterUndoDelay after a re-subscribe's Undo,
// then records followActivityID as the Follow the row waits on. It runs in
// subscribe's detached tail under the subscription lock, so the wait is not
// cut short by a cancel. A non-nil community means subscribe stops and answers
// with it, sending no Follow: the row left pending meanwhile. With the lock
// held only the Accept inbox path can move it; an Accept of the Follow the
// Undo withdrew matched nothing (no Follow was outstanding), so the row it
// left is still pending.
func (a *Admin) awaitFollowAfterUndo(ctx context.Context, groupIRI, followActivityID string) (*store.Community, error) {
	time.Sleep(a.followAfterUndoDelay)
	recorded, err := a.communities.SetPendingFollowActivity(ctx, groupIRI, followActivityID)
	if err != nil {
		a.logger.Error("subscribe: record outstanding follow", "community", groupIRI, "error", err)
		return nil, &adminError{status: http.StatusInternalServerError,
			public: "failed to record follow state", err: err}
	}
	if recorded {
		return nil, nil
	}
	current, err := a.readFollowState(ctx, groupIRI)
	if err != nil {
		return nil, err
	}
	a.logger.Info("subscribe: subscription left pending between undo and follow; no Follow sent",
		"community", groupIRI, "follow_state", current.FollowState)
	return current, nil
}

// readFollowState re-reads a community subscribe is working on.
func (a *Admin) readFollowState(ctx context.Context, groupIRI string) (*store.Community, error) {
	current, err := a.communities.GetByAPGroupID(ctx, groupIRI)
	if err != nil {
		a.logger.Error("subscribe: read follow state", "community", groupIRI, "error", err)
		return nil, &adminError{status: http.StatusInternalServerError,
			public: "failed to read follow state", err: err}
	}
	return current, nil
}

// sendUndoFollow delivers Undo{Follow} best-effort, under followSendTimeout:
// a failure is logged and the caller's fresh Follow goes out anyway.
func sendUndoFollow(ctx context.Context, client FollowClient, service *ap.ServiceActor, inbox, groupIRI string, logger *slog.Logger) {
	undo, err := buildUndoFollowActivity(service, groupIRI)
	if err == nil {
		err = sendFollowActivity(ctx, client, inbox, undo)
	}
	if err != nil {
		logger.Warn("undo before re-follow failed; sending the Follow anyway", "community", groupIRI, "error", err)
	}
}

// handleUnsubscribe sends Undo{Follow} and clears the follow state. The
// local state is cleared even when the remote can no longer be reached —
// unsubscribing from a dead instance must succeed.
func (a *Admin) handleUnsubscribe(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	var req communityRequest
	if err := decodeJSONBody(r, &req); err != nil || strings.TrimSpace(req.Community) == "" {
		http.Error(w, `body must be {"community":"!name@instance"}`, http.StatusBadRequest)
		return
	}

	groupIRI, err := a.resolveCommunity(ctx, req.Community)
	if err != nil {
		a.writeResolveError(w, req.Community, err)
		return
	}
	community, err := a.unsubscribeByGroupIRI(ctx, groupIRI)
	if err != nil {
		writeAdminError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, communityJSON(community))
}

// unsubscribeByGroupIRI is the transport-agnostic core of handleUnsubscribe,
// shared with the follow-list reconciler (which diffs by canonical group IRI
// and so never needs the resolve step). Undo{Follow} delivery is best-effort;
// clearing local follow state is the authoritative effect. Materialized
// records are never deleted — content just stops flowing. The community's
// subscription lock is held across the Undo send and the state clear, so a
// concurrent subscribe or retrier claim never interleaves with them.
func (a *Admin) unsubscribeByGroupIRI(ctx context.Context, groupIRI string) (*store.Community, error) {
	community, err := a.lookupCommunity(ctx, groupIRI)
	if errors.IsNotFound(err) {
		return nil, &adminError{status: http.StatusNotFound,
			public: "community is not bridged", err: err}
	}
	if err != nil {
		a.logger.Error("unsubscribe: look up community", "community", groupIRI, "error", err)
		return nil, &adminError{status: http.StatusInternalServerError,
			public: "internal error", err: err}
	}
	groupIRI = community.APGroupID

	release, err := lockSubscription(ctx, a.communities, groupIRI, a.logger)
	if err != nil {
		a.logger.Error("unsubscribe: lock subscription", "community", groupIRI, "error", err)
		return nil, &adminError{status: http.StatusInternalServerError,
			public: "failed to lock subscription", err: err}
	}
	defer release()

	if err := a.sendUndoFollow(ctx, groupIRI); err != nil {
		a.logger.Warn("unsubscribe: Undo{Follow} not delivered (state cleared anyway)",
			"community", groupIRI, "error", err)
	}

	if err := a.unfollow(ctx, groupIRI); err != nil {
		a.logger.Error("unsubscribe: clear follow state", "community", groupIRI, "error", err)
		return nil, &adminError{status: http.StatusInternalServerError,
			public: "failed to clear follow state", err: err}
	}
	a.logger.Info("community unfollowed", "community", groupIRI)
	community.FollowState = store.FollowStateNone
	return community, nil
}

// unfollow clears the follow state; with removals it also keeps an active
// removal's negation from following the community again.
func (a *Admin) unfollow(ctx context.Context, groupIRI string) error {
	if removals, ok := a.communities.(store.CommunityRemovals); ok {
		return removals.Unfollow(ctx, groupIRI)
	}
	return a.communities.SetFollowState(ctx, groupIRI, store.FollowStateNone)
}

// sendUndoFollow notifies the community that the service actor no longer
// follows it: the best-effort send path of unsubscribe and of a removal. The
// caller logs a failure and clears the follow state either way.
func (a *Admin) sendUndoFollow(ctx context.Context, groupIRI string) error {
	return sendUndoFollowActivity(ctx, a.client, a.service, groupIRI)
}

// sendUndoFollowActivity delivers the service actor's Undo{Follow} to the
// community's inbox, shared by the admin paths and the follow retrier.
func sendUndoFollowActivity(ctx context.Context, client FollowClient, service *ap.ServiceActor, groupIRI string) error {
	group, err := client.FetchActor(ctx, groupIRI)
	if err != nil {
		return fmt.Errorf("fetch group: %w", err)
	}
	inbox := group.SharedInboxOrInbox()
	if inbox == "" {
		return stderrors.New("community actor advertises no inbox")
	}
	// A crypto/rand failure skips the notification rather than emitting a
	// zero-entropy id.
	undo, err := buildUndoFollowActivity(service, groupIRI)
	if err != nil {
		return fmt.Errorf("build undo: %w", err)
	}
	if err := sendFollowActivity(ctx, client, inbox, undo); err != nil {
		return fmt.Errorf("deliver undo: %w", err)
	}
	return nil
}

// handleList reports every community a Follow went to and that was not
// unfollowed: accepted, pending, rejected (the peer refused it) and gave_up
// (the retrier's final Follow went unanswered), so the operator sees the
// refused and exhausted ones too.
func (a *Admin) handleList(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	out := []communityResponse{}
	for _, state := range []store.FollowState{store.FollowStateAccepted, store.FollowStatePending,
		store.FollowStateRejected, store.FollowStateGaveUp} {
		communities, err := a.communities.ListByFollowState(ctx, state)
		if err != nil {
			a.logger.Error("list communities", "state", state, "error", err)
			http.Error(w, "internal error", http.StatusInternalServerError)
			return
		}
		for _, c := range communities {
			out = append(out, communityJSON(c))
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"communities": out})
}

// handleBackfill triggers an on-demand backfill for a subscribed community.
// A removed community is refused with 409.
func (a *Admin) handleBackfill(w http.ResponseWriter, r *http.Request) {
	if a.backfill == nil {
		http.Error(w, "backfill is not configured", http.StatusNotImplemented)
		return
	}
	ctx := r.Context()
	var req communityRequest
	if err := decodeJSONBody(r, &req); err != nil || strings.TrimSpace(req.Community) == "" {
		http.Error(w, `body must be {"community":"!name@instance"}`, http.StatusBadRequest)
		return
	}
	groupIRI, err := a.resolveCommunity(ctx, req.Community)
	if err != nil {
		a.writeResolveError(w, req.Community, err)
		return
	}
	community, err := a.lookupCommunity(ctx, groupIRI)
	if errors.IsNotFound(err) {
		http.Error(w, "community is not bridged", http.StatusNotFound)
		return
	}
	if err != nil {
		a.logger.Error("backfill: look up community", "community", groupIRI, "error", err)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	if err := a.refuseRemoved(ctx, community); err != nil {
		writeAdminError(w, err)
		return
	}
	a.backfill.TriggerAsync(community, true)
	writeJSON(w, http.StatusAccepted, communityJSON(community))
}

// handleDivergence serves the reconciliation report (task 17e, decision 19).
//
// GET, not POST, and that is a statement rather than a convention: this sweep
// compares local state against local state and CHANGES NOTHING, so it is safe
// to repeat, safe to cache-bust, and safe for an operator to hit while they are
// still working out what is wrong. The moment it needed POST it would have
// stopped being a report.
//
// A sweep failure is a 500 and NO PARTIAL REPORT: a report missing one class
// reads exactly like a class that found nothing, so the classes that happened to
// succeed must not ride out with the error.
//
// The reason goes to the LOG, not to the body, like every other handler here.
// This is admin-authenticated, so the exposure is small, but every read in the
// sweep is raw SQL and a pq error carries table, column and constraint names
// straight out of the schema — detail an operator can read in the log line one
// scroll away, and the only party the body could ever tell is someone who should
// not be reading it.
func (a *Admin) handleDivergence(w http.ResponseWriter, r *http.Request) {
	if a.divergence == nil {
		http.Error(w, "divergence reconciliation is not configured", http.StatusNotImplemented)
		return
	}
	report, err := a.divergence.Sweep(r.Context())
	if err != nil {
		a.logger.Error("divergence sweep failed", "error", err)
		http.Error(w, "divergence sweep failed", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	_ = json.NewEncoder(w).Encode(report)
}

// followReconcileWriteTimeout bounds how long POST /admin/communities/reconcile
// may take to write its response. A sweep's 20 listed adds at 12 seconds each
// are already 4 minutes, past the server's default 30s WriteTimeout.
const followReconcileWriteTimeout = 10 * time.Minute

// handleReconcile runs one synchronous follow-list sweep on demand, so an
// operator can converge right after editing the file instead of waiting for
// the next tick. The sweep runs under baseCtx, so a client that drops cancels
// nothing partway and shutdown still does. 501 when no follow list is configured
// (the handleBackfill nil-dependency pattern).
func (a *Admin) handleReconcile(w http.ResponseWriter, r *http.Request) {
	if a.reconciler == nil {
		http.Error(w, "follow list reconciliation is not configured", http.StatusNotImplemented)
		return
	}
	if err := http.NewResponseController(w).SetWriteDeadline(time.Now().Add(followReconcileWriteTimeout)); err != nil {
		a.logger.WarnContext(r.Context(), "extend follow reconcile write deadline", "error", err)
	}
	result, err := a.reconciler.Sweep(a.baseCtx)
	if err != nil {
		// Parse/list failures abort the pass with no subscription changes;
		// the outbound sets may already be applied. The admin API is
		// operator-facing, so the real reason (file path, entry number) goes
		// straight back.
		http.Error(w, "reconcile failed: "+err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, http.StatusOK, result)
}

// dnsReconcileWriteTimeout bounds how long POST /admin/dns/reconcile may take
// to write its response. A normal pass takes seconds, but the request first
// waits behind any running pass (the startup pass runs right when an operator
// is told to force one) and then runs its own: a zone listing, per-label
// qualification and up to 20 sequential creates, each Cloudflare request with
// its own 30s client timeout. The server's default 30s WriteTimeout would drop
// the result of such a pass after its records were already created.
const dnsReconcileWriteTimeout = 10 * time.Minute

// handleDNSReconcile runs one delegation pass and returns its result, including
// partial results when the pass fails. It extends this response's write
// deadline to dnsReconcileWriteTimeout and logs the pass summary the way the
// scheduled passes do.
func (a *Admin) handleDNSReconcile(w http.ResponseWriter, r *http.Request) {
	if a.dnsReconciler == nil {
		http.Error(w, "DNS delegation reconciliation is not configured", http.StatusNotImplemented)
		return
	}
	ctx := r.Context()
	if err := http.NewResponseController(w).SetWriteDeadline(time.Now().Add(dnsReconcileWriteTimeout)); err != nil {
		a.logger.WarnContext(ctx, "extend DNS reconcile write deadline", "component", "delegation", "error", err)
	}
	result, err := a.dnsReconciler.Reconcile(ctx)
	a.dnsReconciler.LogPass(ctx, result, err)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error(), "result": result})
		return
	}
	writeJSON(w, http.StatusOK, result)
}

// resolveCommunity turns the request's community reference into the Group's
// AP id: URLs pass through, handles go through WebFinger.
func (a *Admin) resolveCommunity(ctx context.Context, ref string) (string, error) {
	ref = strings.TrimSpace(ref)
	if strings.HasPrefix(ref, "https://") || strings.HasPrefix(ref, "http://") {
		return ref, nil
	}
	return a.client.ResolveHandle(ctx, ref)
}

// resolveError maps a resolveCommunity failure onto the admin API's HTTP
// vocabulary (shared by the HTTP handlers and the reconciler-driven
// subscribe core).
func (a *Admin) resolveError(ref string, err error) *adminError {
	switch {
	case errors.IsValidation(err):
		return &adminError{status: http.StatusBadRequest, public: err.Error(), err: err}
	case errors.IsNotFound(err):
		return &adminError{status: http.StatusNotFound, public: "community not found: " + ref, err: err}
	default:
		a.logger.Error("resolve community", "community", ref, "error", err)
		return &adminError{status: http.StatusBadGateway, public: "failed to resolve community", err: err}
	}
}

func (a *Admin) writeResolveError(w http.ResponseWriter, ref string, err error) {
	e := a.resolveError(ref, err)
	http.Error(w, e.public, e.status)
}

// buildFollow constructs the signed Follow activity (delivery signing
// happens in the client; this is the payload Lemmy validates).
func (a *Admin) buildFollow(groupIRI string) (*ap.Object, error) {
	return buildFollowActivity(a.service, groupIRI)
}

// buildFollowActivity is the package-level Follow constructor, shared by
// the admin subscribe path and the follow retrier. Every call mints a
// FRESH activity id — Lemmy dedupes by id, so a re-sent Follow must never
// reuse one (the whole point of the retry is provoking a fresh Accept).
func buildFollowActivity(service *ap.ServiceActor, groupIRI string) (*ap.Object, error) {
	id, err := mintActivityID(service, "follow")
	if err != nil {
		return nil, err
	}
	return &ap.Object{
		Context: json.RawMessage(`"https://www.w3.org/ns/activitystreams"`),
		ID:      id,
		Type:    ap.TypeFollow,
		Actor:   &ap.Object{ID: service.ID},
		Object:  &ap.Object{ID: groupIRI},
		To:      ap.Audience{groupIRI},
	}, nil
}

// buildUndoFollowActivity constructs Undo{Follow}. Lemmy matches the undo by
// the inner Follow's actor and object.
func buildUndoFollowActivity(service *ap.ServiceActor, groupIRI string) (*ap.Object, error) {
	inner, err := buildFollowActivity(service, groupIRI)
	if err != nil {
		return nil, err
	}
	inner.Context = nil
	id, err := mintActivityID(service, "undo")
	if err != nil {
		return nil, err
	}
	return &ap.Object{
		Context: json.RawMessage(`"https://www.w3.org/ns/activitystreams"`),
		ID:      id,
		Type:    ap.TypeUndo,
		Actor:   &ap.Object{ID: service.ID},
		Object:  inner,
		To:      ap.Audience{groupIRI},
	}, nil
}

// mintActivityID mints a unique bridge-side activity id. A crypto/rand failure
// is propagated rather than swallowed: proceeding with the zero buffer would
// emit a constant, remote-deduped id (…/kind/000…0), and Lemmy dedupes by
// activity id — so the first such activity would land and every later
// Follow/Undo{Follow} would be silently ignored while the admin API still
// reports success. The buildFollow callers map this to a 5xx.
func mintActivityID(service *ap.ServiceActor, kind string) (string, error) {
	var buf [16]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", fmt.Errorf("ingest: mint activity id: %w", err)
	}
	return fmt.Sprintf("%s/activities/%s/%s", service.BaseURL(), kind, hex.EncodeToString(buf[:])), nil
}

// writeJSON writes a JSON response body.
func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}
