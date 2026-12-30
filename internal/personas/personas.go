// Package personas serves the Coves user origin's ActivityPub identity
// surface (task 13): Person actors keyed by DID under AP_USER_ORIGIN
// (https://coves.social), WebFinger for their local parts, and the shared
// inbox. Key material stays behind internal/identity — the service holds a
// Custodian, never a plaintext PEM.
package personas

import (
	"context"
	"database/sql"
	stderrors "errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/bluesky-social/indigo/atproto/syntax"
	lru "github.com/hashicorp/golang-lru/v2"
	"golang.org/x/sync/singleflight"

	"tidepool/internal/ap"
	"tidepool/internal/errors"
	"tidepool/internal/groupcache"
	"tidepool/internal/identity"
	"tidepool/internal/store"
)

// currentRSAKeyVersion stamps newly minted actor keys. Rotation would mint a
// version 2 alongside the published key it replaces; nothing does yet.
const currentRSAKeyVersion = 1

// ErrLocalPartExhausted reports that every suffix in the collision range is
// taken for one derived local part. It is deliberately NOT a conflict error:
// a caller that read it as "someone else won the race, re-read the row" would
// retry a name that has nowhere left to go, forever. An operator has to widen
// the range or the namespace.
var ErrLocalPartExhausted = stderrors.New("personas: local part namespace exhausted")

// maxLocalPartAttempts bounds the collision search: attempt 1 claims the bare
// local part and the rest append "-2" ... "-99", the suffix range
// MaxLocalPartLen reserves room for. A namespace that has genuinely exhausted
// 99 claimants on one name is a condition to report, not to keep grinding on.
const maxLocalPartAttempts = 99

// Options configures a Service.
type Options struct {
	// DB is the bridge database (ap_actors lives here).
	DB *sql.DB
	// Custodian seals and opens per-actor AP RSA keys.
	Custodian *identity.Custodian
	// UserOrigin is AP_USER_ORIGIN: the scheme+host new actors are minted
	// under, e.g. "https://coves.social". It seeds NEW rows only; serving
	// derives every URL from the stored actor_id.
	UserOrigin string
	// ServiceActor is the bridge's own AP identity. The user origin's
	// instance ("Site") actor is the SAME bridge speaking under a second
	// origin, so it republishes this actor's RSA key under an id derived
	// from UserOrigin; only Key and CreatedAt are read. Optional: without
	// it the origin apex serves no instance actor (Lemmy tolerates that).
	ServiceActor *ap.ServiceActor
	// InboxHandler receives POST /ap/inbox. The user origin does NOT run a
	// second verify pipeline: deliveries go verbatim to the ingest inbox
	// that already does signature verification, authority binding, dedupe,
	// and queueing (ingest.Inbox.InboxHandler). Nil means the origin
	// advertises an inbox it cannot serve, so the route 404s.
	InboxHandler http.Handler
	// Logger receives the conditions nobody sees from a response code: a
	// 500 on the serve path, an exhausted namespace, a missing bridge
	// identity. Nil uses slog.Default().
	Logger *slog.Logger
	// MediaBaseURL (COVES_MEDIA_BASE_URL) is where gallery images are served.
	// GET /ap/object renders #image placements under it, the same base the
	// outbound Translator uses, so a re-fetched object matches the delivered
	// one. Empty renders placements as their covered text.
	MediaBaseURL string
	// FetchProfile reads the native profile for a Person whose avatar is unknown.
	FetchProfile func(context.Context, string) (map[string]any, error)
	// IsAggregator checks the native account's service declaration.
	IsAggregator func(context.Context, string) (bool, error)
	// NativeCommunityFederation is NATIVE_COMMUNITY_FEDERATION_ENABLED, the
	// global switch for native community federation. Off, the service
	// moderation Person is never minted.
	NativeCommunityFederation bool
	// GroupCache caches served Group documents and collections by Group DID.
	// Nil serves every request from the store.
	GroupCache *groupcache.Cache
}

// Service mints and serves Coves user actors.
type Service struct {
	actors     store.APActors
	custodian  *identity.Custodian
	userOrigin string
	// userHost is UserOrigin's scheme-less lowercase host. It is both the
	// native handle suffix new local parts derive against and the
	// normalized_origin they are stored under — the same string Host
	// routing hands the webfinger endpoint, so a lookup needs no reshaping.
	userHost string
	// serviceActor is the bridge identity the origin apex republishes. Nil
	// means the apex publishes nothing.
	serviceActor *ap.ServiceActor
	// inboxHandler is the ingest inbox this origin's shared inbox dispatches
	// to. Nil means the route 404s.
	inboxHandler http.Handler
	// outboundObjects / outboundActivities back the task-15 serving surface:
	// GET /ap/object renders from the object snapshot, GET /ap/activity serves
	// the canonical payload. Constructed from Options.DB (no new Options field).
	outboundObjects    store.OutboundObjects
	outboundActivities store.OutboundActivities
	// outboundTakedowns answers whether a native object is taken down, which
	// GET /ap/object serves as a Tombstone.
	outboundTakedowns store.OutboundTakedowns
	// hostedCommunities backs Group serving: the federating predicate, the
	// community profile and the roster.
	hostedCommunities store.HostedCommunities
	// announceStates backs the Group outbox: each announced subject's
	// Announce{Create}.
	announceStates *store.AnnounceStates
	// groupCache is Options.GroupCache; nil serves every Group request from
	// the store.
	groupCache *groupcache.Cache
	// mediaBaseURL is Options.MediaBaseURL.
	mediaBaseURL    string
	fetchProfile    func(context.Context, string) (map[string]any, error)
	isAggregator    func(context.Context, string) (bool, error)
	aggregatorRetry *lru.Cache[string, time.Time]
	actorTypeFlight singleflight.Group
	avatarFlight    singleflight.Group
	avatarSlots     chan struct{}
	avatarRetry     *lru.Cache[string, time.Time]
	// nativeCommunityFederation is Options.NativeCommunityFederation.
	nativeCommunityFederation bool
	logger                    *slog.Logger
}

// New builds a Service. The origin is canonicalized once here — config
// already did it, but a Service is also constructed directly, and a ":443"
// that slipped through would mint actors under a second namespace whose
// normalized_origin the routed Host could never match. A missing dependency
// is a startup error rather than a nil-panic on the first request.
func New(opts Options) (*Service, error) {
	if opts.DB == nil {
		return nil, errors.NewValidationError("db", "must not be nil")
	}
	if opts.Custodian == nil {
		return nil, errors.NewValidationError("custodian", "must not be nil")
	}
	origin, host, err := CanonicalizeOrigin(opts.UserOrigin)
	if err != nil {
		return nil, fmt.Errorf("personas: user origin: %w", err)
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	if opts.ServiceActor == nil {
		// Not fatal, but not silent either: Lemmy delivers its
		// send-to-all-instances activities — Delete{Person} above all —
		// ONLY to the inbox on a peer's instance-actor row. Without one
		// this origin never receives them, and nothing about that failure
		// is visible from the outside.
		logger.Warn("user origin has no service actor: the origin apex publishes no instance actor, "+
			"so peers cannot deliver instance-wide activities (account deletions) here",
			"user_origin", origin)
	}
	avatarRetry, err := lru.New[string, time.Time](4096)
	if err != nil {
		return nil, fmt.Errorf("create avatar retry cache: %w", err)
	}
	aggregatorRetry, err := lru.New[string, time.Time](4096)
	if err != nil {
		return nil, fmt.Errorf("create actor type cache: %w", err)
	}
	return &Service{
		actors:     store.NewAPActors(opts.DB),
		custodian:  opts.Custodian,
		userOrigin: origin,
		userHost:   host,

		serviceActor:       opts.ServiceActor,
		inboxHandler:       opts.InboxHandler,
		outboundObjects:    store.NewOutboundObjects(opts.DB),
		outboundActivities: store.NewOutboundActivities(opts.DB),
		outboundTakedowns:  store.NewOutboundTakedowns(opts.DB),
		hostedCommunities:  store.NewHostedCommunities(opts.DB),
		announceStates:     store.NewAnnounceStates(opts.DB),
		groupCache:         opts.GroupCache,
		mediaBaseURL:       opts.MediaBaseURL,
		fetchProfile:       opts.FetchProfile,
		isAggregator:       opts.IsAggregator,
		aggregatorRetry:    aggregatorRetry,
		avatarSlots:        make(chan struct{}, 8),
		avatarRetry:        avatarRetry,
		logger:             logger,

		nativeCommunityFederation: opts.NativeCommunityFederation,
	}, nil
}

// GroupCache returns Options.GroupCache, which the writers that change what a
// Group serves invalidate; nil when the service caches nothing.
func (s *Service) GroupCache() *groupcache.Cache {
	return s.groupCache
}

// UserOrigin returns the canonical origin the personas' and Groups' actors
// live under.
func (s *Service) UserOrigin() string {
	return s.userOrigin
}

// CreateActorForDID get-or-creates the AP Person actor for a Coves DID:
// mints an RSA key, seals it via the custodian, derives and freezes the
// local part from handle, and writes the ap_actors row.
//
// It is called on every federating interaction, so the existing-row path
// returns FIRST and handle is then ignored entirely: the local part is frozen
// at creation, and re-deriving it after a rename would strand every federated
// mention of the old name. Re-minting the key would be worse — it would
// orphan every signature the published key has already made.
//
// The actor is Person, not Service: Lemmy classifies Service actors as bots
// and drops their votes.
func (s *Service) CreateActorForDID(ctx context.Context, did, handle string) (*store.APActor, error) {
	if err := validateActorDID(did); err != nil {
		return nil, err
	}
	existing, err := s.actors.GetByDID(ctx, did)
	if err == nil {
		return existing, nil
	}
	if !errors.IsNotFound(err) {
		return nil, fmt.Errorf("personas: look up actor for %s: %w", did, err)
	}

	base, err := DeriveLocalPart(handle, s.userHost)
	if err != nil {
		return nil, err
	}

	// Minting is entirely local — key generation plus one INSERT. Nothing
	// here reads the appview or the PDS: the profile columns start empty
	// and task 14's sync fills them, so a federating interaction never
	// waits on a third party to get an identity.
	actor, err := s.newPersonRecord(did)
	if err != nil {
		return nil, err
	}

	// The collision search is driven by the INSERT's unique violation, not
	// by a SELECT-then-INSERT pre-check: two simultaneous mints of the same
	// derived name would both see a free namespace and one would fail.
	// Letting the constraint arbitrate means the loser simply takes the
	// next name.
	for attempt := 1; attempt <= maxLocalPartAttempts; attempt++ {
		actor.LocalPart = suffixedLocalPart(base, attempt)
		created, createErr := s.actors.Create(ctx, actor)
		if createErr == nil {
			return created, nil
		}
		var conflict errors.ConflictError
		if stderrors.As(createErr, &conflict) {
			switch conflict.Field {
			case "local_part":
				continue
			case "did", "actor_id":
				// Lost a get-or-create race for this DID. The winner's row
				// is the answer: returning it (rather than an error) is
				// what makes concurrent callers converge on ONE key.
				winner, getErr := s.actors.GetByDID(ctx, did)
				if getErr != nil {
					return nil, fmt.Errorf("personas: reload actor for %s after mint race: %w", did, getErr)
				}
				return winner, nil
			}
		}
		return nil, fmt.Errorf("personas: create actor for %s: %w", did, createErr)
	}
	s.logger.Error("local part namespace exhausted: no free suffix left for a derived name",
		"local_part", base, "attempts", maxLocalPartAttempts, "did", did)
	return nil, fmt.Errorf("%w: %q after %d attempts", ErrLocalPartExhausted, base, maxLocalPartAttempts)
}

// newPersonRecord builds an unsaved Person row for did on the user origin: a
// fresh RSA key sealed by the custodian with the DID as AAD, its public PEM,
// and the actor id. The caller sets the local part and inserts it.
func (s *Service) newPersonRecord(did string) (store.APActor, error) {
	key, err := ap.GenerateRSAKey()
	if err != nil {
		return store.APActor{}, fmt.Errorf("personas: generate AP key for %s: %w", did, err)
	}
	sealed, err := s.custodian.EncryptActorRSAKey(did, key)
	if err != nil {
		return store.APActor{}, fmt.Errorf("personas: seal AP key for %s: %w", did, err)
	}
	publicPEM, err := ap.EncodePublicKeyPEM(&key.PublicKey)
	if err != nil {
		return store.APActor{}, fmt.Errorf("personas: encode public key for %s: %w", did, err)
	}
	return store.APActor{
		DID:              did,
		Kind:             store.ActorTypePerson,
		ActorID:          s.userOrigin + "/ap/actor/" + did,
		NormalizedOrigin: s.userHost,
		RSAKeySealed:     sealed,
		RSAKeyVersion:    currentRSAKeyVersion,
		PublicKeyPEM:     string(publicPEM),
	}, nil
}

// validateActorDID gates the OTHER frozen identity input. DeriveLocalPart runs
// the handle through atproto handle syntax before freezing it; the DID is
// frozen just as hard — it is concatenated into actor_id, and from there into
// keyId, the WebFinger href, and the signing identity — and used to arrive with
// no gate at all.
//
// Two rules, both about SERVABILITY, since a minted actor that cannot answer
// its own URL can never be repaired (actor_id is frozen and re-minting would
// orphan every signature the published key has already made):
//
//   - atproto DID syntax, the same library gate the handle gets. It rejects the
//     empty string, a missing "did:" prefix, whitespace, and — the one that
//     matters here — any "/", which ServeHTTP treats as a 404 on /ap/actor/,
//     so such an actor could never serve its own document.
//
//   - no "%". DID syntax permits percent-encoding, but the row stores the DID
//     VERBATIM while r.URL.Path arrives percent-DECODED, so a peer fetching the
//     exact actor_id we published looks up "did:web:example.com:8080" against a
//     row keyed "did:web:example.com%3A8080" and misses forever.
//
// Failure is a ValidationError: permanent, never retryable. A caller that
// re-queued this DID would re-fail on every attempt until something upstream
// stopped handing it a malformed identifier.
func validateActorDID(did string) error {
	if _, err := syntax.ParseDID(did); err != nil {
		return errors.NewValidationError("did", fmt.Sprintf("%q is not a valid DID: %v", did, err))
	}
	if strings.Contains(did, "%") {
		return errors.NewValidationError("did", fmt.Sprintf(
			"%q is percent-encoded: the served path arrives decoded, so this actor could never be looked up again", did))
	}
	return nil
}

// suffixedLocalPart names the attempt'th claimant of base: the first keeps
// the bare local part, later ones get "-2", "-3", ... There is no "-1" —
// the bare name IS the first claim.
func suffixedLocalPart(base string, attempt int) string {
	if attempt <= 1 {
		return base
	}
	return base + "-" + strconv.Itoa(attempt)
}

// SignerFor is THE exported per-actor signer accessor (task 15 seam): the
// outbound delivery worker signs each activity as the persona that authored the
// record, not as the service actor. It promotes the unexported actorSigner to
// the package surface under the name outbound.SignerProvider requires, so main
// injects *Service directly as the worker's signer source (cycle J). Internal
// callers keep using actorSigner.
func (s *Service) SignerFor(ctx context.Context, did string) (*ap.Signer, error) {
	return s.actorSigner(ctx, did)
}

// actorSigner unseals a minted actor's RSA key and returns a Signer whose
// keyID is "{actor_id}#main-key" — the same id the actor document publishes,
// so a verifier that fetches the document finds the key it needs there.
// A DID with no minted actor surfaces as errors.IsNotFound.
func (s *Service) actorSigner(ctx context.Context, did string) (*ap.Signer, error) {
	actor, err := s.actors.GetByDID(ctx, did)
	if err != nil {
		return nil, err
	}
	key, err := s.custodian.DecryptActorRSAKey(did, actor.RSAKeySealed)
	if err != nil {
		return nil, fmt.Errorf("personas: unseal AP key for %s: %w", did, err)
	}
	return ap.NewSigner(actor.ActorID+"#main-key", key), nil
}

// ModerationPersonDID keys the service moderation Person. It is valid DID
// syntax under a method atproto never issues, so no Coves user can hold it,
// and it has no '/' or '%', so /ap/actor/<did> serves it.
const ModerationPersonDID = store.ModerationPersonDID

// ServiceModeratorActorID is the actor id of the service moderation Person
// (Q1): the moderator every Group lists, the actor of the Group's own Update
// and Delete, and of every removal or restore no roster persona acts. It is
// "" when the Person is absent (its name is taken; see
// ErrModerationNameTaken): the caller then sends nothing and says so.
func ServiceModeratorActorID(ctx context.Context, actors interface {
	GetByDID(ctx context.Context, did string) (*store.APActor, error)
}) (string, error) {
	service, err := actors.GetByDID(ctx, ModerationPersonDID)
	if errors.IsNotFound(err) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("personas: read the service moderation Person: %w", err)
	}
	return service.ActorID, nil
}

// ModerationLocalPart is the service moderation Person's name on the user
// origin: @moderation@<user origin host>.
const ModerationLocalPart = "moderation"

// ErrModerationNameTaken reports that a Person other than the service
// moderation Person already holds the name moderation on the user origin. That
// persona is never reused or touched: an operator has to resolve the clash.
var ErrModerationNameTaken = stderrors.New("personas: moderation name taken")

// EnsureModerationPerson get-or-creates the service moderation Person on the
// user origin. With the native community federation switch off it writes
// nothing and returns (nil, nil). It is idempotent and safe against a
// concurrent start: a lost INSERT race re-reads the row and applies the same
// rule, so two starts converge on one row and one key.
func (s *Service) EnsureModerationPerson(ctx context.Context) (*store.APActor, error) {
	if !s.nativeCommunityFederation {
		return nil, nil
	}
	existing, err := s.moderationPersonHolder(ctx)
	if err != nil || existing != nil {
		return existing, err
	}

	actor, err := s.newPersonRecord(ModerationPersonDID)
	if err != nil {
		return nil, err
	}
	actor.LocalPart = ModerationLocalPart
	created, createErr := s.actors.Create(ctx, actor)
	if createErr == nil {
		return created, nil
	}
	var conflict errors.ConflictError
	if !stderrors.As(createErr, &conflict) {
		return nil, fmt.Errorf("personas: create moderation person: %w", createErr)
	}
	// Someone else claimed the name or the DID between the read and the
	// INSERT. The row that won decides.
	winner, err := s.moderationPersonHolder(ctx)
	if err != nil {
		return nil, err
	}
	if winner == nil {
		return nil, fmt.Errorf("personas: create moderation person: %w", createErr)
	}
	return winner, nil
}

// moderationPersonHolder reads the Person holding moderation on the user
// origin: the service Person itself, ErrModerationNameTaken when another DID
// holds it, or (nil, nil) when the name is free.
func (s *Service) moderationPersonHolder(ctx context.Context) (*store.APActor, error) {
	holder, err := s.actors.GetByOriginLocalPart(ctx, s.userHost, ModerationLocalPart)
	if errors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("personas: look up moderation person: %w", err)
	}
	if holder.DID != ModerationPersonDID {
		return nil, fmt.Errorf("%w: %s@%s is held by another persona", ErrModerationNameTaken, ModerationLocalPart, s.userHost)
	}
	return holder, nil
}
