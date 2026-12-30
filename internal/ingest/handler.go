package ingest

import (
	"context"
	"database/sql"
	"expvar"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"tidepool/internal/ap"
	"tidepool/internal/echo"
	"tidepool/internal/errors"
	"tidepool/internal/groupcache"
	"tidepool/internal/materialize"
	"tidepool/internal/ratelimit"
	"tidepool/internal/store"
)

// echoDropLogInterval throttles the echo-drop log (hostrouter's refusal log is
// the precedent). Echoes are rare by construction, so the sampler costs
// nothing in steady state — but a classifier that started matching genuine
// community traffic would emit one line per announced activity and bury the
// evidence that this log exists to preserve.
const echoDropLogInterval = time.Second

// Materializer is the slice of *materialize.Materializer the dispatcher
// drives (task 05's entry points).
type Materializer interface {
	MaterializePost(ctx context.Context, page *ap.Object, communityIRI string) (*materialize.Result, error)
	MaterializeComment(ctx context.Context, note *ap.Object, communityIRI string) (*materialize.Result, error)
	HandleUpdate(ctx context.Context, obj *ap.Object, communityIRI string) (*materialize.Result, error)
	// HandleDelete branches actor vs content off a FRESH bridged_actors read;
	// HandleDeleteRecord is the content-only entry that never can. Callers
	// that already classified the target (handleDelete, SweepDeleted) use the
	// latter — see materialize.HandleDeleteRecord for the TOCTOU it closes.
	HandleDelete(ctx context.Context, apID string) error
	HandleDeleteRecord(ctx context.Context, apID string) error
	// HandleAuthorDeleteRecord is HandleDeleteRecord for a delete classified
	// as the author's own: a postv2 or comment's image bytes no other record
	// uses go with it.
	HandleAuthorDeleteRecord(ctx context.Context, apID string) error
	// RemovePost/RestorePost are the community-scoped moderation transitions:
	// they rewrite the community's acceptance and removal records and leave
	// the author's post where it is. Deleting content is a different verb, so
	// these are not reachable through the delete entry points above.
	//
	// reason may be EMPTY — Lemmy spells "removed, no reason given" as an
	// empty summary, and a summary-less delete from a non-author is treated as
	// a removal with none. Implementations omit the field from the record
	// rather than writing it blank: a blank reason renders in a moderation log
	// as an empty explanation instead of as no explanation.
	RemovePost(ctx context.Context, mapping *store.APObjectMapping, reason string) error
	RestorePost(ctx context.Context, mapping *store.APObjectMapping) error
	RefreshActor(ctx context.Context, actorRef *ap.Object) (*store.BridgedActor, error)
	RefreshCommunity(ctx context.Context, groupRef *ap.Object) (*store.Community, error)
	EnsureCommunity(ctx context.Context, groupRef *ap.Object) (*store.Community, error)
	// EnsureCommunityWithDocument is EnsureCommunity with a Group document the
	// caller fetched itself by groupIRI.
	EnsureCommunityWithDocument(ctx context.Context, groupIRI string, group *ap.Object) (*store.Community, error)
	// CommunityModerators fetches the Group at groupIRI fresh and returns the
	// actor IRIs of its moderators collection.
	CommunityModerators(ctx context.Context, groupIRI string) ([]string, error)
}

// Fetcher is the slice of *ap.Client the dispatcher uses to re-fetch
// objects it must not trust from a delivery. The same-authority variant is
// required wherever a fetch's ANSWER is the authorization decision — the
// delete sweep's 410 (sweep.go) and the restore's "the origin serves it
// again" (consent.go) — because a redirect off the object's own origin must
// not be able to answer those.
type Fetcher interface {
	FetchObject(ctx context.Context, iri string) (*ap.Object, error)
	FetchObjectSameAuthority(ctx context.Context, iri string) (*ap.Object, error)
}

// EchoClassifier answers whether an inbound envelope is the bridge's own
// traffic coming home (task 17a). *echo.Classifier satisfies it.
//
// It is an INTERFACE, like votes.VoterProbe, for one reason: the fail-safe this
// dispatcher owes — a classification that CANNOT be made must retry, never
// poison the event and never materialize — is only exercisable by injecting a
// classifier that fails, and a concrete type leaves that contract untestable.
type EchoClassifier interface {
	Classify(ctx context.Context, envelope *ap.Object) (echo.Identity, error)
}

// Backfiller is notified when a community's Follow is accepted (the
// backfill trigger). *Backfill implements it; tests inject recorders.
type Backfiller interface {
	TriggerAsync(community *store.Community, force bool)
}

// RecordGetter is the slice of the repo manager the dispatcher reads
// committed records back through: an announced comment delete is authorized
// by the comment's stored reply.root (see authorizeDelete), which no mapping
// column carries.
type RecordGetter interface {
	GetRecord(ctx context.Context, did, collection, rkey string) (record map[string]any, recordCID string, err error)
}

// HandlerOptions configures NewHandler. Materializer, Fetcher, Objects,
// Actors, Communities, Tombstones, Records, Votes, and ServiceActorID are
// required; Backfill and Logger are optional.
type HandlerOptions struct {
	Materializer Materializer
	Fetcher      Fetcher
	Objects      store.APObjects
	Actors       store.BridgedActors
	Communities  store.Communities
	Tombstones   store.Tombstones
	Records      RecordGetter
	Votes        VoteAggregator
	Backfill     Backfiller
	// Instances is the stored nodeinfo discovery per host. The handler reads a
	// community host's software name from it (never runs discovery) to decide
	// whether a summary-less Undo{Delete} lifts a moderator removal.
	Instances store.InstanceDiscovery
	// Bans is the community-ban store an announced Block is recorded in (task
	// 17c-3). Optional in the same wiring sense as Moderation: nil takes the ban
	// view of Communities, which the postgres communities store provides.
	Bans store.CommunityBans
	// Moderation is the bridge-owned moderation state announced Locks and
	// native-comment removals are recorded in (task 17c-2). Optional ONLY in the
	// wiring sense: when it is nil, NewHandler takes the moderation view of
	// Objects, which the postgres mapping store provides. A dispatcher that ends
	// up with neither refuses to moderate rather than silently dropping the
	// decision — see moderationState.
	Moderation store.ObjectModeration
	// Echo classifies inbound ids against the bridge's own serving surface so
	// an activity we sent never re-enters as content (task 17a).
	Echo EchoClassifier
	// ServiceActorID is the bridge's own AP actor id; Accepts must wrap a
	// Follow issued by it.
	ServiceActorID string
	Logger         *slog.Logger
	// Follow and Undo{Follow} of hosted Groups (native community federation,
	// docs/PROTOCOL.md "Follows of hosted Groups"). All five dependencies are needed; with any missing, such
	// activities are skipped and never accepted. DB runs the follower row and
	// the Accept's enqueue in one transaction; UserOrigin is AP_USER_ORIGIN,
	// the origin Group actor ids live under.
	DB                *sql.DB
	UserOrigin        string
	HostedCommunities store.HostedCommunities
	GroupFollowers    store.GroupFollowers
	GroupDeliveries   GroupDeliveryEnqueuer
	// NativeCommunityFederation is the native community federation switch;
	// off, no Group takes a Follow or an Undo{Follow}.
	NativeCommunityFederation bool
	// HoldGroupFollows parks every Follow of a hosted Group in the inbox
	// queue (ErrGroupFollowsHeld) instead of admitting it. It is set only
	// when CONSUMER_ENABLED=false: no delivery worker runs in this process.
	// OUTBOUND_WORKERS=0 and OUTBOUND_DISABLED=true still admit Follows:
	// the Accept is not unsendable there, it queues and goes out in order
	// once workers run again.
	HoldGroupFollows bool
	// BlockedHosts refuses a Follow of a hosted Group from a blocked host
	// that passed the inbox door before the block landed (optional; nil
	// means no check).
	BlockedHosts store.BlockedHosts
	// FollowerSubscriptions writes accepted followers' subscription records
	// (nil means the feature is not wired).
	FollowerSubscriptions *FollowerSubscriptions
	// GroupCache drops a Group's cached serving state after a direct
	// remote-post delete changes it (nil means no-op).
	GroupCache groupcache.Invalidator
	// Reports files admitted Flags in the Coves report queue (nil: Flags
	// are refused and nothing is filed). Set with ReporterMints.
	Reports ReportFiler
	// ReporterMints mints a reporter with no identity under the follower
	// mint limits. Set with Reports.
	ReporterMints *FollowerSubscriptions
}

// Handler dispatches verified, deduplicated inbox activities to the
// materializer, the vote aggregator, and the follow state machine. It is
// the queue's Processor; see that interface for how each return is treated.
type Handler struct {
	mat         Materializer
	fetcher     Fetcher
	objects     store.APObjects
	actors      store.BridgedActors
	communities store.Communities
	tombstones  store.Tombstones
	records     RecordGetter
	votes       VoteAggregator
	backfill    Backfiller
	instances   store.InstanceDiscovery
	moderation  store.ObjectModeration
	bans        store.CommunityBans
	authorMod   AuthorModerator
	// bannedContent acts on upstream bans of BRIDGED Lemmy users (see
	// BannedContentRemover); read off the Materializer like authorMod.
	bannedContent BannedContentRemover
	// commentRemovals publishes comment removal records into community repos;
	// read off the Materializer like authorMod.
	commentRemovals CommentRemovalPublisher
	// banRecords publishes community ban records into community repos; read
	// off the Materializer like authorMod.
	banRecords BanRecordPublisher
	// directComments writes remote authors' comments delivered directly to
	// a hosted Group; read off the Materializer like authorMod.
	directComments DirectCommentWriter
	// directPosts writes remote authors' posts delivered directly to a
	// hosted Group; read off the Materializer like authorMod.
	directPosts DirectPostWriter
	classifier  EchoClassifier
	echoLog     *ratelimit.Sampler
	serviceID   string
	logger      *slog.Logger
	// Hosted-Group follows (see HandlerOptions).
	db                        *sql.DB
	userOrigin                string
	hostedCommunities         store.HostedCommunities
	groupFollowers            store.GroupFollowers
	groupDeliveries           GroupDeliveryEnqueuer
	nativeCommunityFederation bool
	holdGroupFollows          bool
	blockedHosts              store.BlockedHosts
	followerSubscriptions     *FollowerSubscriptions
	groupCache                groupcache.Invalidator
	reports                   ReportFiler
	reporterMints             *FollowerSubscriptions
}

// NewHandler validates options and builds a Handler.
func NewHandler(opts HandlerOptions) (*Handler, error) {
	if opts.Materializer == nil {
		return nil, errors.NewValidationError("materializer", "must not be nil")
	}
	if opts.Fetcher == nil {
		return nil, errors.NewValidationError("fetcher", "must not be nil")
	}
	if opts.Objects == nil {
		return nil, errors.NewValidationError("objects", "must not be nil")
	}
	if opts.Actors == nil {
		return nil, errors.NewValidationError("actors", "must not be nil")
	}
	if opts.Communities == nil {
		return nil, errors.NewValidationError("communities", "must not be nil")
	}
	if opts.Tombstones == nil {
		return nil, errors.NewValidationError("tombstones", "must not be nil")
	}
	if opts.Records == nil {
		return nil, errors.NewValidationError("records", "must not be nil")
	}
	if opts.Votes == nil {
		return nil, errors.NewValidationError("votes", "must not be nil")
	}
	if opts.Instances == nil {
		return nil, errors.NewValidationError("instances", "must not be nil")
	}
	if (opts.Reports == nil) != (opts.ReporterMints == nil) {
		return nil, errors.NewValidationError("reports", "Reports and ReporterMints are set together")
	}
	// REQUIRED, exactly as votes.NewAggregator requires its voter probe. The
	// same guard cannot be mandatory on one path and optional on another: a
	// dispatcher without it re-materializes our own content, mints bridged
	// actors for our own personas and self-moderates, silently, in whichever
	// binary forgot to pass it — which is how it was left out of production the
	// first time.
	if opts.Echo == nil {
		return nil, errors.NewValidationError("echo", "must not be nil")
	}
	if opts.ServiceActorID == "" {
		return nil, errors.NewValidationError("service_actor_id", "must not be empty")
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	// The moderation state and the mapping store are two repositories over two
	// tables, and only the moderation paths may hold the first — so it is a
	// separate option rather than methods on APObjects, which the echo
	// classifier, the vote aggregator, the stats refresher, the materializer and
	// the enqueuer all hold to resolve strongRefs. The default keeps every
	// existing call site working: the postgres mapping store IS also that
	// repository, so callers that pass one and no moderation store get the
	// matching view of the same database rather than a nil.
	moderation := opts.Moderation
	if moderation == nil {
		if fromObjects, ok := opts.Objects.(store.ObjectModeration); ok {
			moderation = fromObjects
		}
	}
	// Same escape, same reason: a ban is a different table from the communities
	// row, and the follow-state readers that hold store.Communities must not
	// gain the power to exclude anyone.
	bans := opts.Bans
	if bans == nil {
		if fromCommunities, ok := opts.Communities.(store.CommunityBans); ok {
			bans = fromCommunities
		}
	}
	// The materializer is the only thing that can act on removeData — it owns
	// the one-commit removal AND holds the admissions ledger that says which
	// posts this community admitted. It is read off the SAME value the
	// dispatcher already drives rather than a second option, because a
	// deployment cannot coherently have one and not the other.
	authorMod, _ := opts.Materializer.(AuthorModerator)
	// Same value, same reason: bridged content is selected from ap_objects and
	// removed by the materializer that wrote it.
	bannedContent, _ := opts.Materializer.(BannedContentRemover)
	commentRemovals, _ := opts.Materializer.(CommentRemovalPublisher)
	banRecords, _ := opts.Materializer.(BanRecordPublisher)
	directComments, _ := opts.Materializer.(DirectCommentWriter)
	directPosts, _ := opts.Materializer.(DirectPostWriter)
	h := &Handler{
		mat:             opts.Materializer,
		fetcher:         opts.Fetcher,
		objects:         opts.Objects,
		actors:          opts.Actors,
		communities:     opts.Communities,
		tombstones:      opts.Tombstones,
		records:         opts.Records,
		votes:           opts.Votes,
		backfill:        opts.Backfill,
		instances:       opts.Instances,
		moderation:      moderation,
		bans:            bans,
		authorMod:       authorMod,
		bannedContent:   bannedContent,
		commentRemovals: commentRemovals,
		banRecords:      banRecords,
		directComments:  directComments,
		directPosts:     directPosts,
		classifier:      opts.Echo,
		echoLog:         ratelimit.NewSampler(echoDropLogInterval),
		serviceID:       opts.ServiceActorID,
		logger:          logger,

		db:                        opts.DB,
		userOrigin:                opts.UserOrigin,
		hostedCommunities:         opts.HostedCommunities,
		groupFollowers:            opts.GroupFollowers,
		groupDeliveries:           opts.GroupDeliveries,
		nativeCommunityFederation: opts.NativeCommunityFederation,
		holdGroupFollows:          opts.HoldGroupFollows,
		blockedHosts:              opts.BlockedHosts,
		groupCache:                opts.GroupCache,
		followerSubscriptions:     opts.FollowerSubscriptions,
		reports:                   opts.Reports,
		reporterMints:             opts.ReporterMints,
	}
	// A remote author's opt-out (#nobridge) scrubs their records in the
	// materializer, which cannot retract their posts and comments from hosted
	// Groups' followers: it calls back here once the scrub is done, on every
	// path that runs it (an activity of theirs, a sweep, a follower mint).
	if hooks, ok := opts.Materializer.(optedOutHookSetter); ok {
		hooks.SetOptedOutHook(h.retractOptedOutAuthorSubjects)
	}
	return h, nil
}

// optedOutHookSetter is the materializer's opted-out hook
// (materialize.Materializer.SetOptedOutHook), read off the Materializer like
// AuthorModerator.
type optedOutHookSetter interface {
	SetOptedOutHook(hook func(ctx context.Context, apActorID string) error)
}

// Process handles one claimed queue event. The error contract mirrors the
// materializer's: nil or IsSkip → processed (skips are logged with their
// reason and never retried); IsValidation → poisoned; anything else →
// retryable.
func (h *Handler) Process(ctx context.Context, event *store.InboxEvent) error {
	if len(event.Payload) == 0 {
		return errors.NewValidationError("payload", "event carries no activity payload")
	}
	activity, err := ap.ParseObject(event.Payload)
	if err != nil {
		return errors.NewValidationError("payload", err.Error())
	}
	// The inbox verified the HTTP signature and bound the activity's actor
	// to the signer's authority; event.ActorID is that bound actor id.
	signer := event.ActorID
	if signer == "" {
		return errors.NewValidationError("actor_id", "event carries no verified actor")
	}

	// An activity the Coves inbox received that names a hosted Group passes
	// the direct-delivery gate instead (docs/PROTOCOL.md "Direct deliveries to hosted Groups").
	if event.CovesInbox {
		if handled, err := h.processDirect(ctx, activity, signer, event); handled {
			return err
		}
	}
	// A remote author's Delete of their post or comment in a hosted Group
	// that names no Group, or reached the bridge inbox, is the Group's too.
	if handled, err := h.processRemoteSubjectDelete(ctx, activity, signer, event); handled {
		return err
	}

	switch activity.Type {
	case ap.TypeAnnounce:
		return h.handleAnnounce(ctx, activity, signer, event.ReceivedAt)
	case ap.TypeCreate, ap.TypeUpdate:
		return h.handleBareCreateUpdate(ctx, activity, signer)
	case ap.TypeDelete:
		// A bare Delete/Undo has no envelope for handleAnnounce's guard to
		// read, and the ordinary path each falls into is DESTRUCTIVE when the
		// target is one of our own ids: the delete lays a tombstone marker and
		// soft-deletes the mapping — which makes ResolveStrongRef answer
		// Tombstoned and silently drops every genuine Lemmy reply beneath the
		// post — while the undo's restore dereferences our own origin and
		// re-materializes what comes back, minting a bridged actor for our own
		// persona along the way.
		//
		// The suppression therefore runs HERE, before the handler: both lay
		// their marker before authorizing, so a check any later leaves behind
		// exactly the damage it was meant to prevent.
		if err := h.suppressEcho(ctx, activity.ID, activity); err != nil {
			return err
		}
		return h.handleDelete(ctx, activity, signer, nil)
	case ap.TypeUndo:
		// Same guard, same reason, on the branch whose restore path is the
		// more dangerous of the two (see the Delete case above).
		if err := h.suppressEcho(ctx, activity.ID, activity); err != nil {
			return err
		}
		return h.handleUndo(ctx, activity, signer, nil)
	case ap.TypeAccept:
		return h.handleAccept(ctx, activity, signer)
	case ap.TypeReject:
		return h.handleReject(ctx, activity, signer)
	case ap.TypeFollow:
		// A Follow of a hosted Group; any other Follow is unsupported.
		return h.handleFollow(ctx, activity, signer)
	case ap.TypeBlock:
		// A Block delivered DIRECTLY. One shape is acted on: a home instance's
		// site ban of its own bridged user with removeData, which Lemmy never
		// announces (see decideSiteBan). Every other direct Block is ignored: see
		// ignoreDirectBlock.
		ban, err := h.decideSiteBan(ctx, activity, signer, event.ReceivedAt)
		if err != nil {
			return err
		}
		if ban == nil && isSiteBanShape(activity, signer) {
			return h.ignoreDirectBlock(activity, signer,
				"site ban of an actor that is not a bridged Person: "+refID(activity.Object))
		}
		if ban == nil {
			return h.ignoreDirectBlock(activity, signer, directBlockIgnoredReason)
		}
		return h.removeBannedContent(ctx, ban)
	case ap.TypeLike, ap.TypeDislike:
		// A vote counts only inside the community's own Announce, which is
		// also where the aggregator checks the subject belongs to that
		// community; Lemmy always fans votes out that way. The inbox accepts
		// any signed host, and a bare vote's only check was that its actor
		// shared the signer's host: one key could sign votes for any number
		// of fabricated voters (voter actors are never fetched) on any
		// bridged subject, and those counts reached Coves where nothing
		// periodically corrects them. Likes sent straight to a persona inbox
		// by Mastodon- or Misskey-style servers are dropped on the same rule.
		return h.dropBareVote(activity, activity, signer,
			"bare "+activity.Type+" is not counted: votes count only inside a community Announce")
	default:
		return skip(activity.ID, "unsupported activity type "+activity.Type)
	}
}

// VoteBareDropped counts bare (not Announce-wrapped) Like/Dislike and bare
// Undo of one, dropped as processed skips: a vote counts only inside its
// community's Announce. A DECIDED non-action, so it is counted: a flat zero
// must not be readable as "this never happens".
var VoteBareDropped = expvar.NewInt("tidepool_vote_bare_dropped")

// dropBareVote counts, logs and skips a bare vote or bare Undo of one.
// activity is what was delivered (the vote itself, or the Undo wrapping it);
// vote is the Like/Dislike whose actor and subject are logged.
func (h *Handler) dropBareVote(activity, vote *ap.Object, signer, reason string) error {
	VoteBareDropped.Add(1)
	h.logger.Info("dropping a bare vote",
		"activity", activity.ID, "signer", signer,
		"actor", refID(vote.Actor), "subject", refID(vote.Object))
	return skip(activity.ID, reason)
}

// ContentBareDropped counts bare (not Announce-wrapped) Create/Update of
// content and bare Undo{Delete} restores of mapped content, dropped as
// processed skips: content is materialized only from its community's
// Announce. A DECIDED non-action, so it is counted: a flat zero must not be
// readable as "this never happens".
var ContentBareDropped = expvar.NewInt("tidepool_content_bare_dropped")

// dropBareContent counts, logs and skips a bare delivery of content or a bare
// restore of it. activity is what was delivered; obj is the delivered object
// (never fetched), whose own claimed audience is logged.
func (h *Handler) dropBareContent(activity, obj *ap.Object, signer, reason string) error {
	ContentBareDropped.Add(1)
	h.logger.Info("dropping bare content",
		"activity", activity.ID, "signer", signer,
		"object", obj.ID, "object_type", obj.Type,
		"audience", communityIRIFrom(obj))
	return skip(activity.ID, reason)
}

// handleAnnounce unwraps FEP-1b12 group fan-out: Announce{Create|Update|
// Delete|Undo|Like|Dislike|...} from a community we follow. receivedAt is when
// the inbox received it, the ban time of a Block that carries no `published`.
func (h *Handler) handleAnnounce(ctx context.Context, announce *ap.Object, signer string, receivedAt time.Time) error {
	// Only communities the bridge subscribed to may push content. pending and
	// gave_up are admitted too, and the Announce itself accepts their Follow
	// (see below): a Lemmy 1.0 Unlisted community records our Follow as
	// Accepted and never sends an Accept (lemmy-1.0
	// crates/apub/activities/src/following/follow.rs:124-136), so its first
	// Announce is the only acceptance that arrives.
	community, err := h.communities.GetByAPGroupID(ctx, signer)
	if errors.IsNotFound(err) {
		return skip(announce.ID, "announce from actor we do not follow: "+signer)
	}
	if err != nil {
		return fmt.Errorf("ingest: look up announcing community %s: %w", signer, err)
	}
	// A rejected community refused our Follow, so it is unfollowed too. A
	// gave_up one still has its final Follow outstanding (a late Accept
	// recovers it), so it is gated like pending.
	if community.FollowState == store.FollowStateNone || community.FollowState == store.FollowStateRejected {
		return skip(announce.ID, "announce from unfollowed community "+signer)
	}

	inner := announce.Object
	if inner == nil || (inner.ID == "" && inner.Type == "") {
		return errors.NewValidationError("announce", "announce carries no object")
	}
	// The community was looked up by the verified signer, so this keys on the
	// Group that delivered the Announce, never on the inner content's
	// audience. It runs before echo suppression and materializing: the Group
	// announcing anything at all is the acceptance, whatever the content.
	// A community that manually approves followers (a Lemmy 1.0 Private one)
	// Announces before a moderator approves our Follow, so the store refuses
	// it, as it refuses an Announce received before the Follow was sent.
	if community.FollowState == store.FollowStatePending || community.FollowState == store.FollowStateGaveUp {
		accepted, err := h.communities.AcceptFollowByAnnounce(ctx, signer, receivedAt)
		if err != nil {
			return fmt.Errorf("ingest: mark follow accepted by announce for %s: %w", signer, err)
		}
		if accepted {
			h.logger.Info("community follow accepted", "community", signer, "via", "announce", "activity", announce.ID)
			if h.backfill != nil {
				community.FollowState = store.FollowStateAccepted
				h.backfill.TriggerAsync(community, false)
			}
		} else {
			h.logger.Debug("announce did not accept community follow",
				"community", signer, "state", community.FollowState, "activity", announce.ID)
		}
	}
	// Echo suppression on the RAW envelope, BEFORE anything is dereferenced.
	// The community fans our own activities straight back at us, and a bare
	// IRI that is ours must be dropped WITHOUT being fetched: dialing our own
	// origin to learn whether we minted an id is a round trip for an answer we
	// already hold, and it makes a remote redirect part of the decision.
	//
	// It runs AFTER the followed-community gate on purpose — an announce from
	// a community we do not follow must skip for THAT reason, or it lands in
	// the echo counters and corrupts the very signal that would expose a
	// classifier false positive.
	if err := h.suppressEcho(ctx, announce.ID, announce); err != nil {
		return err
	}
	// A bare-IRI announce (object is just an id): fetch it. FetchObject
	// fetches exactly inner.ID, and resolveDelivered below re-checks the
	// body's self-asserted id, so cross-host forgery cannot slip in.
	if inner.Type == "" {
		fetched, err := h.fetchBound(ctx, inner.ID)
		if err != nil {
			return err
		}
		inner = fetched
		// Classify the FETCHED body too: the IRI can be one we do not
		// recognize while the document behind it is our own activity re-served
		// under a different id. The embedded shapes need no second pass — the
		// walk above already descended through them.
		if err := h.suppressEcho(ctx, announce.ID, inner); err != nil {
			return err
		}
	}

	switch inner.Type {
	case ap.TypeCreate:
		return h.materializeContent(ctx, inner.Object, signer, false)
	case ap.TypeUpdate:
		return h.materializeContent(ctx, inner.Object, signer, true)
	case ap.TypePage, ap.TypeArticle, ap.TypeNote:
		// Some implementations announce the object itself, not the Create.
		return h.materializeContent(ctx, inner, signer, false)
	case ap.TypeLike, ap.TypeDislike:
		return h.votes.ApplyVote(ctx, inner, signer)
	case ap.TypeDelete:
		// The already-resolved community travels with the activity: the
		// delete authorization needs its repo DID, and re-reading it there
		// would turn a "we do not follow it" miss into a retryable error on
		// an ordering key that would then never drain.
		return h.handleDelete(ctx, inner, signer, community)
	case ap.TypeUndo:
		return h.handleUndo(ctx, inner, signer, community)
	case ap.TypeLock:
		// A community closing one of its own threads. The Undo arrives on the
		// TypeUndo branch above and lands in the same handler with locked=false.
		return h.handleLock(ctx, inner, community, true)
	case ap.TypeBlock:
		// A community banning a native author, or a bridged Lemmy author with
		// removeData (see handleBlock). This is the AUTHORITATIVE copy —
		// the direct one, delivered to the banned user's inbox, is signed by the
		// moderator's Person and cannot satisfy decision 18 by construction.
		return h.handleBlock(ctx, inner, community, true, announce.ID, receivedAt)
	default:
		// Add, Remove, Flag, ... — moderation activities the bridge does not
		// translate yet. Remove in particular is NOT content removal in Lemmy
		// (it is un-pin / demote-moderator, dispatched by `target`), so it must
		// never be folded in beside Lock or Block on the assumption that it is.
		return skip(announce.ID, "unsupported announced activity type "+inner.Type)
	}
}

// suppressEcho drops an activity the bridge itself sent, whether it arrived
// announced by a community or delivered bare. Letting our own content back into
// materialization duplicates it, double-counts our own votes, and — worst —
// reads as MODERATION of our own records.
//
// It returns a skip when the envelope resolves to one of our own entities, nil
// when it is genuine remote traffic, and the classifier's error otherwise. A
// failed lookup is never a verdict: calling it "not ours" re-materializes the
// echo, calling it "ours" drops real Lemmy content permanently, and only the
// retry the wrapped error buys is honest.
func (h *Handler) suppressEcho(ctx context.Context, activityID string, envelope *ap.Object) error {
	identity, err := h.classifyEcho(ctx, activityID, envelope)
	if err != nil {
		return err
	}
	if identity.Class == echo.ClassNone {
		return nil
	}
	// Per-class, never a total: a spike in one class is a different bug from a
	// spike in another, and a false positive is only legible in the split.
	echo.CountDrop(identity.Class)
	// INFO, not Debug: this line is the human-readable half of the
	// false-positive detector, and genuine community content dropped as an
	// echo is invisible at Debug in production.
	if h.echoLog.Allow(time.Now()) {
		h.logger.Info("dropped an echo of our own activity",
			"activity_id", activityID,
			"class", string(identity.Class),
			"did", identity.DID,
			"at_uri", identity.ATURI)
	}
	return skip(activityID, "echo of our own "+string(identity.Class))
}

// classifyEcho is suppressEcho's read-only half: whether the envelope resolves
// to one of our own entities, with nothing counted, logged or skipped. The ban
// replay asks it of a recorded Announce so it drops exactly the echoes the live
// dispatch dropped.
func (h *Handler) classifyEcho(ctx context.Context, activityID string, envelope *ap.Object) (echo.Identity, error) {
	identity, err := h.classifier.Classify(ctx, envelope)
	if err != nil {
		return echo.Identity{}, fmt.Errorf("ingest: echo classification for %s: %w", activityID, err)
	}
	return identity, nil
}

// handleBareCreateUpdate processes a Create/Update delivered directly by a
// user (or community) actor rather than through group fan-out. A bare Create or
// Update of a Person, Service or Group goes to the refresh-only profile path (see
// applyProfileUpdate); everything else is dropped.
func (h *Handler) handleBareCreateUpdate(ctx context.Context, activity *ap.Object, signer string) error {
	obj := activity.Object
	if obj == nil || (obj.ID == "" && obj.Type == "") {
		return errors.NewValidationError(activity.Type, "activity carries no object")
	}
	// Content is materialized only from the community's own Announce. The inbox
	// accepts any signed host, and a bare delivery's audience is whatever the
	// sender wrote: materializing it would mint the author and write the
	// community's acceptance for content the community never carried. Lemmy
	// (verified) always fans community content out through the community's
	// Announce, including its direct copy of a reply to the parent's author;
	// PieFed and Mbin are assumed to follow the same FEP-1b12 fan-out. So the
	// drop loses no genuine traffic. The drop costs a
	// bare delivery no fetch, tombstone work or mint. A bare reference (no
	// type) counts as content here. Application actors are dropped too.
	if obj.Type != ap.TypePerson && obj.Type != ap.TypeService && obj.Type != ap.TypeGroup {
		return h.dropBareContent(activity, obj, signer,
			"bare delivery of a non-profile object; content is materialized only from its community's Announce")
	}
	if obj.ID == "" {
		return errors.NewValidationError("object", "profile object carries no id")
	}
	return h.applyProfileUpdate(ctx, obj, signer)
}

// materializeContent is the single content funnel for announced objects: echo
// suppression, create-after-delete tombstones, embedded-object trust, the
// announcer-owns-the-content check, then the materializer. It is reached only
// from the Announce path, so the signer is always the announcing community.
func (h *Handler) materializeContent(ctx context.Context, obj *ap.Object, signer string, isUpdate bool) error {
	if obj == nil || obj.ID == "" {
		return errors.NewValidationError("object", "content object carries no id")
	}
	// The signer of an Announce is the community that announced it.
	announcer := signer

	// An announced profile update (Announce{Update{Person|Service|Group}}) takes the
	// same refresh-only profile path as a bare one; nothing below applies.
	if obj.Type == ap.TypePerson || obj.Type == ap.TypeService || obj.Type == ap.TypeGroup {
		return h.applyProfileUpdate(ctx, obj, signer)
	}

	// Echo suppression: an activity whose object the bridge itself emitted
	// must never round-trip back in (write-side future-proofing; ap_objects
	// carries the origin flag since task 01).
	if mapping, err := h.objects.GetByAPID(ctx, obj.ID); err == nil {
		if mapping.Origin == store.OriginBridge {
			return skip(obj.ID, "echo of a bridge-authored object")
		}
	} else if !errors.IsNotFound(err) {
		return fmt.Errorf("ingest: echo check for %s: %w", obj.ID, err)
	}

	// Create-after-delete: a Delete for this id may have arrived before any
	// materialization (no mapping to tombstone — task 05's known gap). The
	// ap_tombstones marker closes it here, in the ingest layer.
	//
	// Markers are scoped to whoever laid them, so the lookup needs this
	// delivery's community context — and that context may only come from
	// somewhere the DELIVERY cannot choose: the announcer, which the inbox
	// bound to the HTTP signature, so a community's own marker suppresses its
	// own re-announce right here, before any outbound fetch. (Bare content
	// never gets this far; handleBareCreateUpdate drops it.)
	tombstoned, err := h.tombstones.ExistsFor(ctx, obj.ID, announcer)
	if err != nil {
		return fmt.Errorf("ingest: tombstone check for %s: %w", obj.ID, err)
	}
	if tombstoned {
		return skip(obj.ID, "object was deleted upstream before it was ever materialized")
	}

	obj, err = h.resolveDelivered(ctx, obj, signer)
	if err != nil {
		return err
	}

	// Announced content must belong to the announcing community itself: a
	// followed community may fan out only its own content, never claim
	// another community's (even one co-hosted on the same instance). The
	// authoritative check is the materializer's, which binds every post and
	// comment to the announcer passed below — a post must name it, a comment's
	// thread must belong to it, and stored content keeps the community it was
	// first bound to. This guard is an early filter in front of that: an
	// object naming another community is refused before the materializer
	// fetches any ancestor or bridges any author.
	if objCommunity := communityIRIFrom(obj); objCommunity != "" && objCommunity != announcer {
		return skip(obj.ID, fmt.Sprintf(
			"announced object names community %s but was announced by %s", objCommunity, announcer))
	}

	markRoot := false
	switch obj.Type {
	case ap.TypePage, ap.TypeArticle:
		if isUpdate {
			_, err = h.mat.HandleUpdate(ctx, obj, announcer)
		} else {
			_, err = h.mat.MaterializePost(ctx, obj, announcer)
		}
	case ap.TypeNote:
		if isUpdate {
			_, err = h.mat.HandleUpdate(ctx, obj, announcer)
		} else {
			_, err = h.mat.MaterializeComment(ctx, obj, announcer)
			markRoot = err == nil
		}
	default:
		return skip(obj.ID, "unsupported content type "+obj.Type)
	}
	if err != nil {
		return err
	}
	// Only the community's own Announce makes an object count toward the
	// delegation bar. The mark goes on after the object is mapped and on the
	// announced object, not its fetched ancestors. An object first mapped as
	// a fetched ancestor is re-materialized here as a no-op when its
	// community announces it, and gets the mark then. The one exception is
	// markMbinThreadRoot below.
	if err := h.objects.MarkCommunityAnnounced(ctx, obj.ID); err != nil {
		return fmt.Errorf("ingest: mark %s community announced: %w", obj.ID, err)
	}
	if markRoot {
		return markMbinThreadRoot(ctx, h.objects, h.instances, obj.ID, announcer)
	}
	return nil
}

// markMbinThreadRoot marks the thread root of a comment an Mbin magazine
// relayed as community-announced when the root is a live native post on the
// magazine's host. An Mbin magazine's native entry often reaches Tidepool
// only through the ancestor walk: its Announce predates the follow and Mbin's
// outbox is empty, so no Announce of the entry itself ever arrives. A
// magazine relaying a comment in a thread rooted on its own host vouches for
// that root the way its Announce would. The checks here are host and
// software only; that the root is the magazine's own entry, not another
// community's on the same host, rests on the materializer, which binds a
// relayed comment's whole thread to the announcing community. It changes only
// the arrival marker, and is a no-op when the announcer's host is not
// recorded as Mbin, commentAPID is not a comment, the comment's row has no
// thread root (rows mapped before thread roots were stored), or the root is
// not mapped. The mark is idempotent, so it runs on every relayed comment:
// that covers a retry after a failed mark and a root mapped before the relay.
// Both the inbox and the deferred-item sweep run it on a relayed comment.
func markMbinThreadRoot(ctx context.Context, objects store.APObjects, instances store.InstanceDiscovery, commentAPID, announcer string) error {
	software, err := hostSoftwareName(ctx, instances, announcer)
	if err != nil {
		return err
	}
	if !strings.EqualFold(software, "mbin") {
		return nil
	}
	leaf, err := objects.GetByAPID(ctx, commentAPID)
	if err != nil {
		return fmt.Errorf("ingest: load relayed comment %s: %w", commentAPID, err)
	}
	if leaf.Collection != materialize.CollectionComment || leaf.ThreadRootATURI == "" {
		return nil
	}
	root, err := objects.GetByATURI(ctx, leaf.ThreadRootATURI)
	if errors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("ingest: load thread root %s: %w", leaf.ThreadRootATURI, err)
	}
	isPost := root.Collection == materialize.CollectionPost || root.Collection == materialize.CollectionPostV2
	if !isPost || root.IsDeleted() || root.Origin == store.OriginBridge || !ap.SameAuthority(root.APID, announcer) {
		return nil
	}
	if err := objects.MarkCommunityAnnounced(ctx, root.APID); err != nil {
		return fmt.Errorf("ingest: mark thread root %s community announced: %w", root.APID, err)
	}
	return nil
}

// resolveDelivered decides whether a delivered (embedded) object may be
// used as-is or must be re-fetched. The rule: an embedded copy is trusted
// only when its id lives on the signer's own authority — a community can
// vouch for content on its own instance, but content whose canonical id is
// on ANOTHER instance (a lemmy.zip post announced by a lemmy.world
// community, the normal federation case) is re-fetched from its origin so a
// malicious instance cannot forge bodies under a victim's id. Fetched
// bodies get the same self-asserted-id authority binding task 05 applies.
func (h *Handler) resolveDelivered(ctx context.Context, obj *ap.Object, signer string) (*ap.Object, error) {
	if obj.Type != "" && ap.SameAuthority(obj.ID, signer) {
		return obj, nil
	}
	return h.fetchBound(ctx, obj.ID)
}

// fetchBound fetches an object by IRI and binds the body's self-asserted id
// to the fetch authority (empty ids inherit the request IRI). Redirects stay
// permissive: here the origin's answer is CONTENT, and the id binding below
// is what keeps a redirect from forging another instance's object.
func (h *Handler) fetchBound(ctx context.Context, iri string) (*ap.Object, error) {
	return h.bindFetch(ctx, iri, h.fetcher.FetchObject)
}

// fetchBoundSameAuthority is fetchBound with the redirect authority pinned to
// the requested IRI — for the one dispatch fetch whose ANSWER is an
// authorization decision and not just content: the restore's "the origin
// serves this object again" (handleUndoDelete), which both licenses
// re-materializing the record and supplies its body. An open redirect on the
// origin would otherwise hand both to whoever it points at. The refusal is a
// validation error, so the event poisons instead of retrying against a
// redirect the origin is not about to withdraw.
func (h *Handler) fetchBoundSameAuthority(ctx context.Context, iri string) (*ap.Object, error) {
	return h.bindFetch(ctx, iri, h.fetcher.FetchObjectSameAuthority)
}

// bindFetch runs one of the Fetcher's fetches and applies the shared binding
// rules. Unavailable and tombstoned objects are skips: content that cannot be
// verified at its origin is dropped, not retried.
func (h *Handler) bindFetch(ctx context.Context, iri string,
	fetch func(context.Context, string) (*ap.Object, error)) (*ap.Object, error) {
	fetched, err := fetch(ctx, iri)
	switch {
	case err == nil:
	case errors.IsTombstoned(err):
		return nil, skip(iri, "object is tombstoned upstream")
	case errors.IsNotFound(err):
		return nil, skip(iri, "object is unavailable upstream")
	default:
		return nil, fmt.Errorf("ingest: fetch %s: %w", iri, err)
	}
	if fetched.ID == "" {
		fetched.ID = iri
	} else if !ap.SameAuthority(fetched.ID, iri) {
		return nil, skip(iri, fmt.Sprintf("fetched object served a cross-authority id %s", fetched.ID))
	}
	return fetched, nil
}

// handleAccept marks a community's Follow accepted. Lemmy signs the Accept
// with the community actor itself, so the verified signer must BE the
// community the embedded Follow names.
func (h *Handler) handleAccept(ctx context.Context, accept *ap.Object, signer string) error {
	communityID, err := h.followCommunity(ctx, accept, signer)
	if err != nil {
		return err
	}
	community, err := h.communities.GetByAPGroupID(ctx, communityID)
	if errors.IsNotFound(err) {
		return skip(accept.ID, "accept for a community we never followed: "+communityID)
	}
	if err != nil {
		return fmt.Errorf("ingest: look up community %s: %w", communityID, err)
	}
	switch community.FollowState {
	case store.FollowStateAccepted:
		// Idempotent re-delivery: already accepted, no state change and no
		// fresh backfill.
		return nil
	case store.FollowStateNone:
		// We unsubscribed, or a Coves community removal unfollowed us (state
		// cleared, Undo{Follow} sent or owed) — Lemmy can retry an Accept for
		// hours. A late Accept must not silently re-subscribe us nor trigger a
		// backfill.
		return skip(accept.ID, "accept for a community we unfollowed: "+communityID)
	case store.FollowStateRejected:
		// The community refused our Follow. An Accept arriving after the
		// Reject (redelivered, or reordered by a queueing peer) must not undo
		// that refusal: only an operator's subscribe follows it again.
		return skip(accept.ID, "accept for a community that rejected the follow: "+communityID)
	}
	// pending → accepted and gave_up → accepted are the real transitions (and
	// the sole backfill triggers), and only for the Follow the row waits on. A
	// gave_up row is accepted by an Accept of its recorded final Follow only (see
	// store.Communities.AcceptFollow): PieFed and PyLova queue inbox POSTs, so
	// that Accept can land after the retrier gave up: every target peer
	// echoes our Follow id as the Accept's inner object id, and the Accept of
	// a Follow an Undo{Follow} withdrew is for a membership the peer no longer
	// holds. A row from before migration 074 carries
	// store.UnrecordedFollowActivityID (its Follow was sent, its id never
	// recorded) and takes any Accept while pending or gave_up, until the
	// retrier's next claim records a real id. It is a compare-and-set: a removal (or unsubscribe)
	// that committed after the read above leaves the community unfollowed.
	followActivityID := ""
	if accept.Object != nil {
		followActivityID = accept.Object.ID
	}
	accepted, err := h.communities.AcceptFollow(ctx, communityID, followActivityID)
	if err != nil {
		return fmt.Errorf("ingest: mark follow accepted for %s: %w", communityID, err)
	}
	if !accepted {
		return skip(accept.ID, "accept for a community no longer pending, removed, or waiting on another Follow: "+communityID)
	}
	h.logger.Info("community follow accepted", "community", communityID)
	if h.backfill != nil {
		community.FollowState = store.FollowStateAccepted
		h.backfill.TriggerAsync(community, false)
	}
	return nil
}

// handleReject records that the community refused or revoked our Follow: it
// moves to rejected, which no retrier, reconciler or late Accept follows
// again until an operator subscribes. It keeps the follow bookkeeping for the
// post-mortem.
func (h *Handler) handleReject(ctx context.Context, reject *ap.Object, signer string) error {
	communityID, err := h.followCommunity(ctx, reject, signer)
	if err != nil {
		return err
	}
	// A Reject must name the Follow it refuses, by id: one naming none, or
	// refusing something other than a Follow, would otherwise match whatever
	// Follow the row waits on. A bare id string (an object with no type) is a
	// Follow id.
	if reject.Object == nil || reject.Object.ID == "" {
		return skip(reject.ID, "reject naming no Follow: "+communityID)
	}
	if reject.Object.Type != "" && reject.Object.Type != ap.TypeFollow {
		return skip(reject.ID, "reject of a "+reject.Object.Type+", not a Follow: "+communityID)
	}
	community, err := h.communities.GetByAPGroupID(ctx, communityID)
	if errors.IsNotFound(err) {
		return skip(reject.ID, "reject for a community we never followed: "+communityID)
	}
	if err != nil {
		return fmt.Errorf("ingest: look up community %s: %w", communityID, err)
	}
	switch community.FollowState {
	case store.FollowStateNone:
		// We unsubscribed (or a removal unfollowed us): there is no
		// subscription left to refuse, and none must not become rejected.
		return skip(reject.ID, "reject for a community we unfollowed: "+communityID)
	case store.FollowStateRejected:
		// Idempotent re-delivery: already rejected, no write.
		return nil
	}
	// The same Follow id rule as handleAccept: a Reject of a Follow an
	// Undo{Follow} withdrew answers a Follow the row no longer waits on. It is
	// a compare-and-set, so an unsubscribe that committed after the read
	// above leaves the community none.
	rejected, err := h.communities.RejectFollow(ctx, communityID, reject.Object.ID)
	if err != nil {
		return fmt.Errorf("ingest: mark follow rejected for %s: %w", communityID, err)
	}
	if !rejected {
		return skip(reject.ID, "reject for a community no longer followed or waiting on another Follow: "+communityID)
	}
	h.logger.Warn("community follow rejected", "community", communityID, "prior_state", string(community.FollowState))
	return nil
}

// followCommunity extracts and authorizes the community a Follow response
// (Accept/Reject) refers to: the embedded Follow must be ours (actor == the
// service actor) and the responding signer must be the community itself.
func (h *Handler) followCommunity(_ context.Context, response *ap.Object, signer string) (string, error) {
	follow := response.Object
	communityID := signer
	if follow != nil && follow.Type == ap.TypeFollow {
		if follow.Actor != nil && follow.Actor.ID != "" && follow.Actor.ID != h.serviceID {
			return "", skip(response.ID,
				"embedded follow was issued by "+follow.Actor.ID+", not the bridge")
		}
		if follow.Object != nil && follow.Object.ID != "" {
			communityID = follow.Object.ID
		}
	}
	if communityID != signer {
		return "", skip(response.ID, fmt.Sprintf(
			"follow response signed by %s for community %s (signer must be the community)",
			signer, communityID))
	}
	return communityID, nil
}

// bridgedActorType reports the type the bridge bridged apID as: found is
// false when no bridged_actors row exists for it. applyProfileUpdate compares
// the type against the one its document claims, the same type that routes the
// refresh, so the refresh-only gate and the refresh cannot disagree. An
// ap_objects mapping alone does not count as bridged: content ids have one too.
func (h *Handler) bridgedActorType(ctx context.Context, apID string) (actorType store.ActorType, found bool, err error) {
	actor, err := h.actors.GetByAPActorID(ctx, apID)
	if errors.IsNotFound(err) {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmt.Errorf("ingest: check bridged actor for %s: %w", apID, err)
	}
	return actor.ActorType, true, nil
}

// refID returns the id of a possibly-nil object reference.
func refID(obj *ap.Object) string {
	if obj == nil {
		return ""
	}
	return obj.ID
}

// communityIRIFrom finds the community Group IRI an object/activity is
// addressed to: Lemmy sets `audience` (FEP-1b12); older objects carry the
// group in to/cc next to the public collection (heuristic: Lemmy community
// IRIs live under /c/).
func communityIRIFrom(obj *ap.Object) string {
	for _, iri := range obj.Audience {
		if iri != "" && !isPublicIRI(iri) {
			return iri
		}
	}
	for _, list := range []ap.Audience{obj.To, obj.Cc} {
		for _, iri := range list {
			if iri == "" || isPublicIRI(iri) {
				continue
			}
			if containsCommunityPath(iri) {
				return iri
			}
		}
	}
	return ""
}

func isPublicIRI(iri string) bool {
	return iri == ap.PublicAudience || iri == "as:Public" || iri == "Public"
}

func containsCommunityPath(iri string) bool {
	// Lemmy community IRIs are https://host/c/name; keep the same heuristic
	// the materializer uses (Mbin /m/ deferred with it).
	for i := 0; i+3 <= len(iri); i++ {
		if iri[i] == '/' && iri[i+1] == 'c' && iri[i+2] == '/' {
			return true
		}
	}
	return false
}

// skip builds the shared log-and-never-retry error (the materializer's
// SkipError, so the queue's IsSkip check covers both layers).
func skip(apID, reason string) error {
	return &materialize.SkipError{APID: apID, Reason: reason}
}
