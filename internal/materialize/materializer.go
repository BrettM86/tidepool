// Package materialize is the translation heart of the bridge: given a
// fetched or delivered ActivityPub object, it produces the correct
// social.coves.* record(s) in the correct repo(s), idempotently, with valid
// strongRefs.
//
// Placement rules (PLAN.md locked decision 3): posts are written into the
// COMMUNITY's repo with author = the bridged user's DID (the Coves post
// consumer validates repo DID == record.community); comments are written
// into the AUTHOR's repo. Profiles (rkey "self") are committed before any
// content that references them, so the AppView never sees content whose
// community/author is not indexed yet.
//
// Record keys are deterministic TIDs (repo.DeterministicTID over the AP
// `published` time and canonical AP id), so re-ingesting the same object
// re-puts an identical record — an idempotent no-op at the repo layer — and
// the ap_objects mapping row is simply refreshed.
package materialize

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	stderrors "errors"
	"expvar"
	"fmt"
	"log/slog"
	"net/http"
	"sort"
	"sync/atomic"
	"time"

	"github.com/bluesky-social/indigo/atproto/atdata"
	"github.com/bluesky-social/indigo/atproto/lexicon"
	"github.com/bluesky-social/indigo/atproto/syntax"

	"tidepool/internal/ap"
	"tidepool/internal/blobwithhold"
	"tidepool/internal/errors"
	"tidepool/internal/identity"
	"tidepool/internal/nodeinfo"
	"tidepool/internal/repo"
	"tidepool/internal/store"
	"tidepool/lexicons"
)

// ValidationFailures counts records that failed lexicon validation
// (strict and log-and-write modes alike). Exported via the expvar registry
// as "tidepool_lexicon_validation_failures" — cmd/tidepool serves the
// registry on the admin surface, so a non-zero counter in production (where
// failures log-and-write) is observable without log scraping. Task 05
// deferred a strict-first production rollout; this is the metric that
// decision waits on.
var ValidationFailures = expvar.NewInt("tidepool_lexicon_validation_failures")

// Record collections the materializer produces.
const (
	// CollectionActorProfile and CollectionCommunityProfile are the identity
	// records, each at the fixed rkey "self" in its own subject's repo. They
	// are committed before any content that references them, so an AppView
	// never indexes a post or comment whose author or community is unknown.
	CollectionActorProfile     = "social.coves.actor.profile"
	CollectionCommunityProfile = "social.coves.community.profile"
	// CollectionPost is the DEPRECATED post collection: a post in the
	// COMMUNITY's repo carrying an in-record `author`. Nothing is created
	// under it any more (PLAN.md decision 20 flipped new posts to postv2),
	// but it stays because the records already written under it do not
	// migrate — Coves indexes both collections indefinitely — so update,
	// delete, stats and comment-parent dispatch still meet it.
	CollectionPost = "social.coves.community.post"
	// CollectionPostV2 is the post collection after the author-owned flip:
	// the record lives in the AUTHOR's repo, authorship IS that repo (no
	// in-record author), and `community` names the community it was
	// submitted to.
	CollectionPostV2 = "social.coves.community.postv2"
	// CollectionAcceptance is the community's attestation that it accepts a
	// post. It lives in the COMMUNITY's repo at a digest of the subject's
	// at-uri (SubjectRKey), and it is what makes a postv2 visible in the
	// community at all.
	CollectionAcceptance = "social.coves.community.acceptance"
	// CollectionRemoval is the community's record that a post was removed
	// from it. It shares the acceptance's digest rkey (one derivation per
	// subject) and replaces the acceptance in one atomic commit.
	CollectionRemoval = "social.coves.community.removal"
	// CollectionComment is a reply, in its AUTHOR's repo in both eras — the
	// flip changed where posts live, never comments. Its community is not a
	// field on the record but a property of the thread it hangs from
	// (reply.root), which is why comment mappings carry community_did.
	CollectionComment = "social.coves.community.comment"
)

// ProfileRKey is the fixed record key of actor and community profiles.
const ProfileRKey = "self"

// defaultProfileRefreshTTL is how stale a materialized profile may get
// before a content-triggered EnsureActor/EnsureCommunity re-fetches it.
const defaultProfileRefreshTTL = 24 * time.Hour

// defaultMaxBlobBytes caps one stored media blob.
const defaultMaxBlobBytes int64 = 5 << 20

// defaultMaxMediaDownloadBytes is the download budget for one media file.
const defaultMaxMediaDownloadBytes int64 = 25 << 20

// ErrSkipped marks content the bridge deliberately did not materialize:
// nobridge/deleted authors, tombstoned ancestors, cycles, unusable inputs.
// It is not a failure — callers (task 06) log the reason and move on, and
// must never retry the object.
var ErrSkipped = stderrors.New("materialize: skipped")

// SkipError carries why an object was skipped. Unwraps to ErrSkipped, and to
// Cause when one is set.
type SkipError struct {
	APID   string
	Reason string
	// Cause is the typed condition behind the skip, for a caller that must
	// tell this refusal from the others without matching Reason.
	Cause error
}

func (e *SkipError) Error() string {
	return fmt.Sprintf("materialize: skipped %s: %s", e.APID, e.Reason)
}

func (e *SkipError) Unwrap() []error {
	if e.Cause == nil {
		return []error{ErrSkipped}
	}
	return []error{ErrSkipped, e.Cause}
}

// IsSkip reports whether err is (or wraps) a deliberate skip.
func IsSkip(err error) bool { return stderrors.Is(err, ErrSkipped) }

func skip(apID, reason string) error { return &SkipError{APID: apID, Reason: reason} }

func skipMarkdownLimit(apID string) error {
	return &SkipError{APID: apID, Reason: "markdown exceeds the parser limits", Cause: ErrMarkdownLimit}
}

// skipRefusedDocument is a skip of apID because of a document over a size or
// shape cap; cause is the ap refusal (an ap.ErrPayloadShape), which names the
// field or response and its size.
func skipRefusedDocument(apID, reason string, cause error) error {
	return &SkipError{APID: apID, Reason: reason + ": " + cause.Error(), Cause: cause}
}

// ErrActorOptedOut is the Cause of a skip because the actor withholds
// bridging consent (#nobridge/#nobot), so a caller can tell an opt-out from
// the other skips.
var ErrActorOptedOut = stderrors.New("materialize: actor opted out (#nobridge/#nobot)")

func skipOptedOut(apID string) error {
	return &SkipError{APID: apID, Reason: "actor opted out (#nobridge/#nobot)", Cause: ErrActorOptedOut}
}

// errCommunityBindingRaced marks a content commit whose mapping upsert came
// back bound to a different community than the one the delivery was bound to:
// a concurrent first materialization of the same object bound it first, and the
// COALESCE in the upsert kept that binding. Returned from inside the commit
// transaction so the record write rolls back with it; commitRecord reports it
// as a skip.
var errCommunityBindingRaced = stderrors.New("materialize: content was bound to another community concurrently")

// errPositionRaced marks a content commit that found, inside its transaction,
// the AP id already mapped to a record at another at-uri: a concurrent first
// materialization placed it elsewhere (another rkey from a restated
// `published`, or another author's repo) after this commit's mapping read.
// Committing would sign a second record for the id and repoint the mapping at
// it, orphaning the first. Returned from inside the commit transaction so the
// record write rolls back with it. commitRecord returns it as a retryable
// error, not a skip: the loser is the same object in the same community, so a
// retry finds the winner's mapping, pins the record to its coordinates and
// applies the delivery as an edit there.
var errPositionRaced = stderrors.New("materialize: content was placed at another position concurrently")

// isContentCollection reports whether collection holds community content —
// posts of either era and comments — as opposed to profiles.
func isContentCollection(collection string) bool {
	return collection == CollectionPost || collection == CollectionPostV2 || collection == CollectionComment
}

// requireSameAuthorityAuthor refuses content that attributes itself to an actor
// on a DIFFERENT authority than the object's own id.
//
// Since the postv2 flip, the repo a record lands in IS its authorship claim:
// the commit is signed by that repo's key, and a postv2 carries no `author`
// field for a consumer to disagree with. attributedTo is therefore the field
// that decides whose signature ends up on delivered content, and it is written
// by whoever served the object. Without this check any instance can hand the
// bridge a Page or Note naming any bridged user and have it signed into that
// user's repo.
//
// Lemmy binds the two itself on ITS inbound path (verify_domains_match over an
// object's id and its creator), so genuine Lemmy traffic — including a
// lemmy.zip user's post announced by a lemmy.world community — never fails
// this; only the id's own host may speak for its users.
func requireSameAuthorityAuthor(obj, authorRef *ap.Object) error {
	if !ap.SameAuthority(obj.ID, authorRef.ID) {
		return skip(obj.ID, "attributedTo "+authorRef.ID+" is on another authority")
	}
	return nil
}

// Fetcher is the slice of the AP client the materializer uses. *ap.Client
// implements it; tests may substitute failures.
type Fetcher interface {
	FetchObject(ctx context.Context, iri string) (*ap.Object, error)
	FetchActor(ctx context.Context, iri string) (*ap.Object, error)
	FetchActorSameAuthorityReportingHostGone(ctx context.Context, iri string) (*ap.Object, error)
	FetchMedia(ctx context.Context, iri string, maxBytes int64) (data []byte, contentType string, err error)
	// FetchCollectionSameAuthority reads a Group's moderators collection with
	// every request bound to the collection IRI's authority.
	FetchCollectionSameAuthority(ctx context.Context, iri string, visit func(*ap.Object) error) error
}

// ActorMinter mints atproto identities for unseen fediverse actors.
// *identity.Minter implements it; tests use a local fake so golden and
// postgres tests never need a PLC directory.
type ActorMinter interface {
	MintActor(ctx context.Context, req identity.MintRequest) (*identity.Identity, error)
}

// VoteScrubber erases an actor's vote_events rows — the vote counterpart of
// the record scrub (votes.Aggregator implements it). Optional: a nil
// scrubber skips vote scrubbing (tests that don't exercise votes).
type VoteScrubber interface {
	ScrubVoter(ctx context.Context, voterAPID string) error
}

// LinkPreviewer resolves a link to an absolute thumbnail image URL, or ""
// when the link has none.
type LinkPreviewer interface {
	ThumbnailURL(ctx context.Context, link string) (string, error)
}

// ModerationLedger records a community moderation decision against a NATIVE
// post in the admissions ledger — the operator surface that answers "why is
// this post not in the community?".
//
// It is an INTERFACE rather than an *accept.Admissions so this package keeps no
// dependency on the acceptance engine (which already depends on the stores this
// one writes through); main adapts the concrete type.
type ModerationLedger interface {
	// RecordRemoval marks the post removed by its community, with the removal
	// record's own code. authorDID is the repo the post lives in.
	RecordRemoval(ctx context.Context, communityDID, postURI, authorDID, code string) error
	// RecordRestore marks the post accepted again, pinning the CID the fresh
	// acceptance was written against.
	RecordRestore(ctx context.Context, communityDID, postURI, authorDID, cid string) error
	// LastEvaluatedCID is the CID of the most recent version of the post the
	// acceptance engine DECIDED on — including a decision that wrote nothing
	// outward, which is exactly the case a restore has to pin. "" means the
	// ledger knows of no decision for this (community, post).
	LastEvaluatedCID(ctx context.Context, communityDID, postURI string) (string, error)
	// ListAccepted returns the at-uris of the posts this author currently has
	// ACCEPTED in this community — the input to a ban's removeData purge.
	//
	// The ledger is the only table that knows this. ap_objects knows what was
	// materialized and outbound_objects knows what was federated, but neither
	// records which community ADMITTED a post, which is precisely the scope a
	// ban is entitled to act on: "their content HERE", never everything they
	// ever wrote.
	ListAccepted(ctx context.Context, communityDID, authorDID string) ([]string, error)
}

// Options configures New. Fetcher, Objects, Actors, Communities, Repos,
// Minter, ServiceDID, Instances, and NodeInfoClient are required.
type Options struct {
	Fetcher     Fetcher
	Objects     store.APObjects
	Actors      store.BridgedActors
	Communities store.Communities
	Repos       *repo.Manager
	Minter      ActorMinter
	// Votes scrubs a deleted actor's vote_events rows alongside the record
	// scrub (optional; nil skips it).
	Votes VoteScrubber
	// Ledger records inbound moderation decisions against NATIVE posts in the
	// admissions ledger, so a moderator's removal is visible there when the
	// MODERATOR acts rather than only if the author later edits (which is the
	// only thing that writes a row otherwise). It also frees the author's
	// per-community rate quota, which counts accepted rows.
	//
	// OPTIONAL: nil skips the ledger write and changes nothing else — the
	// community repo records remain the source of truth for removal state.
	Ledger ModerationLedger
	// OutboundObjects is the bridge's own outbound state for NATIVE records.
	// RestorePost needs it: a native post lives in the AUTHOR's repo, which
	// this bridge does not host, so its CID cannot be read back through Repos.
	// OPTIONAL: nil leaves a bridge-origin restore refusing (it logs and leaves
	// the removal standing) exactly as it did before this seam existed.
	OutboundObjects store.OutboundObjects
	// ImageSources records the source URL of each gallery image a post or
	// comment record holds, read on an edit to carry an inline image
	// forward. Nil defaults to the record_image_sources table in Repos'
	// database.
	ImageSources store.RecordImageSources
	// ServiceDID is the bridge's own DID: community.profile createdBy and
	// hostedBy (PLAN.md locked decision 6).
	ServiceDID string
	// ProfileRefreshTTL bounds profile staleness (config.ProfileRefreshTTL;
	// defaults to 24h).
	ProfileRefreshTTL time.Duration
	// MaxBlobBytes caps one stored blob (config.MaxBlobBytes; defaults to
	// 5 MiB). Lexicon slot caps (avatar 1 MB, banner 2 MB, ...) tighten it
	// further; a still image over the cap is shrunk to fit.
	MaxBlobBytes int64
	// MaxMediaDownloadBytes is the download budget for one media file
	// (config.MaxMediaDownloadBytes; defaults to 25 MiB).
	MaxMediaDownloadBytes int64
	// DirectPostMediaBudget bounds the time a remote author's direct post
	// spends fetching its media, all of it together (defaults to
	// defaultDirectPostMediaBudget, well under the inbox queue's lease).
	DirectPostMediaBudget time.Duration
	// StrictValidation makes a record that fails lexicon validation an
	// error (development and tests). When false the record is still
	// validated, but failures are logged loudly and the record is written
	// anyway — production should not silently drop content over a
	// validator disagreement, but it must be visible.
	StrictValidation bool
	Logger           *slog.Logger
	// Instances stores per-host nodeinfo discovery results (required).
	Instances store.Instances
	// OriginStats stores community origin-count observations and what the
	// stats record last wrote; nil means store.NewCommunityOriginStats over
	// Repos' database.
	OriginStats store.CommunityOriginStats
	// NodeInfoClient fetches nodeinfo documents (required).
	NodeInfoClient *http.Client
	// UserAgent is sent on nodeinfo requests.
	UserAgent string
	// NodeInfoDiscoveryDeadline bounds one host's discovery cycle
	// (0 = nodeinfo.DefaultDiscoveryDeadline).
	NodeInfoDiscoveryDeadline time.Duration
	// LinkPreviews unfurls a link post's thumbnail when the Page carries no
	// usable image (optional; nil disables unfurling).
	LinkPreviews LinkPreviewer
	// PersonDisplacer moves a person off the bare handle a new group needs
	// (production wires the handle migration runner). Nil makes such a group
	// mint fail with the *identity.HandleHeldByPersonError.
	PersonDisplacer PersonDisplacer
}

// PersonDisplacer moves the person did, holding expectedHandle, to its u-
// handle. It returns nil when the person no longer holds expectedHandle.
type PersonDisplacer interface {
	DisplacePerson(ctx context.Context, did, expectedHandle string) error
}

// Materializer translates AP objects into social.coves.* records.
type Materializer struct {
	fetcher     Fetcher
	objects     store.APObjects
	outbound    store.OutboundObjects
	ledger      ModerationLedger
	actors      store.BridgedActors
	communities store.Communities
	repos       *repo.Manager
	minter      ActorMinter
	votes       VoteScrubber
	// imageSources is Options.ImageSources.
	imageSources store.RecordImageSources
	// originStats is Options.OriginStats.
	originStats store.CommunityOriginStats
	serviceDID  string
	profileTTL  time.Duration
	maxBlob     int64
	maxDownload int64
	// directMediaBudget is Options.DirectPostMediaBudget.
	directMediaBudget time.Duration
	strict            bool
	catalog           *lexicon.BaseCatalog
	logger            *slog.Logger
	// software serves each origin host's nodeinfo platform label for
	// profiles' originSoftware and posts' federatedFrom.platform.
	software *nodeinfo.Cache
	// linkPreviews unfurls link thumbnails; nil disables unfurling.
	linkPreviews LinkPreviewer
	// personDisplacer moves a person off a new group's bare handle.
	personDisplacer PersonDisplacer
	now             func() time.Time // test seam for profile TTL
	// deleteBlob deletes one blob by (did, cid); defaults to repos.DeleteBlob.
	// A test seam so the scrub's retryable-error path can be exercised
	// without a real storage failure.
	deleteBlob func(ctx context.Context, did, cid string) error
	// removalCheck reports whether a removal stands for a subject; defaults to
	// removalStands. A test seam so acceptPost's check-then-act window can be
	// opened deterministically — the commit-time refusal has to hold even when
	// this read answers stale, and a timing test could only prove that by
	// accident.
	removalCheck func(ctx context.Context, communityDID, rkey string) (bool, error)
	// onFollowsEnded is SetFollowsEndedHook's hook; nil means none.
	onFollowsEnded func(ctx context.Context, apActorID string)
	// onOptedOut holds SetOptedOutHook's hook; nil inside means none.
	// Atomic: the ingest Handler installs it once built, after other users
	// of the materializer may have started.
	onOptedOut *atomic.Pointer[func(ctx context.Context, apActorID string) error]
}

// SetOptedOutHook installs hook, run after an actor's opt-out (#nobridge or
// #nobot) has scrubbed their records and marked them nobridge, and again on
// each stale re-check while they stay opted out (the ingest Handler retracts
// their posts and comments from hosted Groups' followers). An error fails
// the opt-out, which is then not stamped, so the actor's next activity
// scrubs and runs the hook again.
func (m *Materializer) SetOptedOutHook(hook func(ctx context.Context, apActorID string) error) {
	m.onOptedOut.Store(&hook)
}

// optedOut runs the SetOptedOutHook hook, if any.
func (m *Materializer) optedOut(ctx context.Context, apActorID string) error {
	if m.onOptedOut == nil {
		return nil
	}
	hook := m.onOptedOut.Load()
	if hook == nil || *hook == nil {
		return nil
	}
	if err := (*hook)(ctx, apActorID); err != nil {
		return fmt.Errorf("materialize: after the opt-out of %s: %w", apActorID, err)
	}
	return nil
}

// SetFollowsEndedHook installs hook, run after an actor's consent withdrawal
// (ok to nobridge) or deletion has ended its follows of hosted Groups, so a follower's
// subscription records are deleted at once instead of by a later sweep. Set
// it once, before the materializer is used.
func (m *Materializer) SetFollowsEndedHook(hook func(ctx context.Context, apActorID string)) {
	m.onFollowsEnded = hook
}

// followsEnded runs the SetFollowsEndedHook hook, if any.
func (m *Materializer) followsEnded(ctx context.Context, apActorID string) {
	if m.onFollowsEnded != nil {
		m.onFollowsEnded(ctx, apActorID)
	}
}

// New validates options and builds a Materializer. The vendored lexicon
// catalog is loaded once; a broken vendored file fails construction.
func New(opts Options) (*Materializer, error) {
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
	if opts.Repos == nil {
		return nil, errors.NewValidationError("repos", "must not be nil")
	}
	if opts.Minter == nil {
		return nil, errors.NewValidationError("minter", "must not be nil")
	}
	if _, err := syntax.ParseDID(opts.ServiceDID); err != nil {
		return nil, errors.NewValidationError("service_did", err.Error())
	}
	if opts.Instances == nil {
		return nil, errors.NewValidationError("instances", "must not be nil")
	}
	if opts.NodeInfoClient == nil {
		return nil, errors.NewValidationError("node_info_client", "must not be nil")
	}
	catalog, err := lexicons.Catalog()
	if err != nil {
		return nil, err
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	nodeInfoFetcher, err := nodeinfo.NewFetcher(opts.NodeInfoClient, opts.UserAgent)
	if err != nil {
		return nil, err
	}
	software, err := nodeinfo.NewCache(nodeinfo.CacheOptions{
		Fetcher:           nodeInfoFetcher,
		Store:             opts.Instances,
		DiscoveryDeadline: opts.NodeInfoDiscoveryDeadline,
		Logger:            logger,
	})
	if err != nil {
		return nil, err
	}
	m := &Materializer{
		onOptedOut:        &atomic.Pointer[func(ctx context.Context, apActorID string) error]{},
		fetcher:           opts.Fetcher,
		objects:           opts.Objects,
		outbound:          opts.OutboundObjects,
		ledger:            opts.Ledger,
		actors:            opts.Actors,
		communities:       opts.Communities,
		repos:             opts.Repos,
		minter:            opts.Minter,
		votes:             opts.Votes,
		imageSources:      opts.ImageSources,
		originStats:       opts.OriginStats,
		serviceDID:        opts.ServiceDID,
		profileTTL:        opts.ProfileRefreshTTL,
		maxBlob:           opts.MaxBlobBytes,
		maxDownload:       opts.MaxMediaDownloadBytes,
		directMediaBudget: opts.DirectPostMediaBudget,
		strict:            opts.StrictValidation,
		catalog:           catalog,
		logger:            logger,
		software:          software,
		linkPreviews:      opts.LinkPreviews,
		personDisplacer:   opts.PersonDisplacer,
		now:               time.Now,
	}
	m.deleteBlob = m.repos.DeleteBlob
	if m.imageSources == nil {
		m.imageSources = store.NewRecordImageSources(m.repos.DB())
	}
	if m.originStats == nil {
		m.originStats = store.NewCommunityOriginStats(m.repos.DB())
	}
	m.removalCheck = m.removalStands
	if m.profileTTL <= 0 {
		m.profileTTL = defaultProfileRefreshTTL
	}
	if m.maxBlob <= 0 {
		m.maxBlob = defaultMaxBlobBytes
	}
	if m.maxDownload <= 0 {
		m.maxDownload = defaultMaxMediaDownloadBytes
	}
	if m.directMediaBudget <= 0 {
		m.directMediaBudget = defaultDirectPostMediaBudget
	}
	return m, nil
}

// Result reports what a materialization produced.
type Result struct {
	// DID is the repo the record lives in.
	DID string
	// ATURI and CID identify the record version (strongRef material).
	ATURI string
	CID   string
	// NoOp marks an idempotent re-materialization: the identical record
	// already existed, no new commit or firehose event was produced.
	NoOp bool
	// CommunityDID is the community binding the stored mapping holds after
	// this commit (ap_objects.community_did). A binding made by an earlier
	// materialization wins over this delivery's audience, so this, not the
	// incoming object, says which community the content lives in. Set by
	// commitRecord (post/comment materialization), and empty there when it
	// cannot be determined. Empty for profiles and for Results from the
	// stats-stamp and mapping-reload paths.
	CommunityDID string
	// Ancestors lists the AP ids, oldest first, of the ancestors
	// MaterializeComment committed on the way to the comment. Set beside an
	// error too: see MaterializeComment.
	Ancestors []string
}

// commitRecordWith runs then last in the content commit's transaction, after
// the mapping and withholds. Its error rolls the commit back, record included.
func (m *Materializer) commitRecordWith(ctx context.Context, did, collection, rkey string, record map[string]any, obj *ap.Object,
	authorDID, communityDID string, then repo.TxSideEffect) (*Result, error) {
	return m.commitRecord(ctx, did, collection, rkey, record, obj, authorDID, communityDID, then, nil)
}

// commitRecord is the single write path for every materialized record:
// lexicon-validate, then commit the record AND upsert its ap_objects
// mapping in ONE transaction (repo.PutRecordTx + PutMappingTx — task 11
// closed the crash window where a record could land on the firehose with
// no mapping). authorDID records who authored the record (differs from did
// only for LEGACY posts, which sit in the community's repo; for a postv2 and
// for comments the author's repo IS did); communityDID records which
// community's content it is, for the
// membership binding announced deletes and announced votes authorize against.
// For content it is the community THIS delivery was checked against, and a
// mapping bound to any other community refuses the commit. It never rewrites
// a live mapping into a different collection: that is a skip, decided before
// anything is written.
func (m *Materializer) commitRecord(ctx context.Context, did, collection, rkey string, record map[string]any, obj *ap.Object,
	authorDID, communityDID string, then repo.TxSideEffect, restore *store.BridgedActor) (*Result, error) {
	// Don't resurrect deleted content. AP delivery is unordered, so a Create
	// or Update can arrive (or be re-delivered) after a Delete already
	// tombstoned this object's mapping. Re-materializing would un-tombstone it
	// (PutMapping resets deleted_at) and re-commit the record. The ingest
	// layer clears the tombstone explicitly on an Undo(Delete)/restore, and
	// its ap_tombstones marker covers the delete-before-create ordering
	// (a Delete for a never-materialized object).
	//
	// carryForward marks the update path for a live post/comment mapping: only
	// there does the rebuild carry fields it cannot reconstruct forward
	// (bridgedStats, postv2's immutable community, and comments' reply refs),
	// and only there does the commit need the optimistic-concurrency guard
	// against a racing stats stamp. postv2 is gated exactly as the collection
	// it replaced: an edit that skipped the carry would drop the vote counts
	// the refresher stamped and mint a needless firehose event.
	carryForward := false
	// storedCommunityDID is the binding a previous materialization already
	// made. It is preferred over anything derived from THIS delivery: the
	// community a comment belongs to authorizes announced deletes and binds
	// announced votes, so re-deriving it from an edited (attacker-influenced)
	// inReplyTo would hand another community moderation authority over content
	// posted somewhere else.
	var storedCommunityDID string
	// storedThreadRoot is the thread a previous materialization recorded. A
	// comment cannot change threads, so a binding already made wins — exactly
	// like the community above, and for the same reason: it is read back on the
	// moderation path, and re-deriving it from an edited delivery would let an
	// edit move a comment out from under its thread's lock.
	var storedThreadRoot string
	if existing, err := m.objects.GetByAPID(ctx, obj.ID); err == nil {
		// An AP id maps to ONE record for life. A mapping in another
		// collection, live or deleted, means the incoming object claims an id
		// the bridge already holds as something else (a re-fetched profile
		// whose id is a post's, say); committing would orphan that record and
		// hand its id to this one. Refused before the repo write, so nothing is
		// committed. Checked before the deleted shortcut so a caller can tell
		// this refusal apart by its ErrCollectionImmutable cause.
		if existing.Collection != collection {
			return nil, &SkipError{APID: obj.ID, Reason: fmt.Sprintf(
				"id already maps a %s record; refusing to remap it as %s", existing.Collection, collection),
				Cause: errors.ErrCollectionImmutable}
		}
		if existing.IsDeleted() && (restore == nil || !isProfileCollection(collection) || existing.DID != did || existing.RKey != ProfileRKey) {
			return nil, skip(obj.ID, "object was deleted upstream; not resurrecting")
		}
		carryForward = isContentCollection(collection)
		// The caller checked this delivery against communityDID, possibly
		// while the content was still unmapped. A mapping that has appeared
		// since, bound elsewhere, is a concurrent first materialization that
		// won: committing now would carry ITS binding forward and pass as an
		// edit of content nothing checked this delivery against. A NULL
		// binding (pre-016 rows) is filled below instead.
		if carryForward && existing.CommunityDID != "" && existing.CommunityDID != communityDID {
			return nil, skip(obj.ID, "a concurrent materialization bound it to another community first")
		}
		storedCommunityDID = existing.CommunityDID
		storedThreadRoot = existing.ThreadRootATURI
	} else if !errors.IsNotFound(err) {
		return nil, fmt.Errorf("materialize: check mapping for %s: %w", obj.ID, err)
	}

	mapping := store.APObjectMapping{
		APID:           obj.ID,
		APType:         obj.Type,
		OriginInstance: obj.Host(),
		Origin:         store.OriginFediverse,
		DID:            did,
		AuthorDID:      authorDID,
		Collection:     collection,
		RKey:           rkey,
	}
	if obj.Published.OK() {
		published := obj.Published.Time
		mapping.PublishedAt = &published
	}

	subjectURI := "at://" + did + "/" + collection + "/" + rkey

	var stored *store.APObjectMapping
	putMapping := func(ctx context.Context, tx *sql.Tx, res *repo.CommitResult) error {
		if restore != nil {
			// PutMappingTx clears deleted_at. Restore consent in that same
			// transaction only if the opt-out we checked is still current.
			if err := store.LockAccountTx(ctx, tx, did); err != nil {
				return err
			}
			var restored string
			err := tx.QueryRowContext(ctx, `UPDATE bridged_actors SET consent_state = 'ok', profile_synced_at = NULL
				WHERE ap_actor_id = $1 AND did = $2 AND consent_state = 'nobridge'
				AND profile_synced_at IS NOT DISTINCT FROM $3 RETURNING did`, obj.ID, did, restore.ProfileSyncedAt).Scan(&restored)
			if stderrors.Is(err, sql.ErrNoRows) {
				return skip(obj.ID, "consent changed during profile restoration")
			}
			if err != nil {
				return fmt.Errorf("materialize: restore consent for %s: %w", obj.ID, err)
			}
		}
		mapping.CID = res.RecordCID
		// Derived HERE, not above, because carryForwardFields may have
		// rewritten the record between the two points: an update whose
		// audience was retargeted has had the stored (immutable) community
		// restored by then, and the mapping must agree with the record it
		// maps or the two would authorize different communities.
		mapping.CommunityDID = mappingCommunityDID(collection, did, record, communityDID, storedCommunityDID)
		// Same rule, same moment, for the same reason: the thread a comment
		// hangs in is decided once and read off the RECORD being committed, so
		// an update whose reply refs were carried forward maps the thread the
		// record actually names rather than one this delivery asserted.
		mapping.ThreadRootATURI = mappingThreadRootATURI(collection, record, storedThreadRoot)
		// The parent edge too: what the committed record replies to, which a
		// withReplies removal walks down.
		mapping.ParentATURI = mappingParentATURI(collection, record)
		// Content keeps the position its first materialization gave it: an
		// edit or re-delivery is pinned to the stored coordinates before it
		// gets here, so a mapping naming another at-uri can only be a racer
		// that committed after this delivery read "unmapped". Read on the
		// commit's transaction, under the global commit lock, so that racer
		// is seen. Profiles are left out: their position is their actor's.
		if isContentCollection(collection) {
			current, err := m.objects.ATURIInTx(ctx, tx, obj.ID)
			if err != nil && !errors.IsNotFound(err) {
				return fmt.Errorf("materialize: re-check mapping for %s: %w", obj.ID, err)
			}
			if err == nil && current != subjectURI {
				return fmt.Errorf("%w: %s is mapped at %s, this delivery computed %s",
					errPositionRaced, obj.ID, current, subjectURI)
			}
		}
		var mapErr error
		stored, mapErr = m.objects.PutMappingTx(ctx, tx, mapping)
		if mapErr != nil {
			if errors.IsAlreadyExists(mapErr) {
				// A different AP id already claimed this at-uri: a
				// deterministic TID collision (near-impossible after the
				// hash-filled-micros change; see repo.DeterministicTID).
				// Loud by design — this is a bug signal, and failing here
				// now rolls the record write back with it.
				m.logger.Error("deterministic rkey collision: different ap_id claimed the same at-uri",
					"ap_id", obj.ID, "did", did, "collection", collection, "rkey", rkey)
			}
			return fmt.Errorf("materialize: map %s: %w", obj.ID, mapErr)
		}
		// The mapping read above can be stale: two first materializations of
		// one object, bound to different communities, both find no mapping.
		// The upsert keeps whichever binding landed first, so a stored
		// binding other than the delivery's means this record would sit under
		// another community's mapping — refuse it, record write included. The
		// delivery's community, not mapping.CommunityDID: that one may have
		// been carried forward from the very binding being checked.
		if isContentCollection(collection) && stored.CommunityDID != communityDID {
			return errCommunityBindingRaced
		}
		// A subject the community has removed gets a community-removal
		// withhold for every blob of the record being committed, so an edit
		// that swaps an image withholds the new one in the edit's own commit.
		// The write is add-only: a CID the new record no longer references
		// keeps its row, because its bytes stay stored under the author (a
		// transient image fetch failure drops the ref, not the bytes) and
		// lifting it would serve the removed image. Only a restore lifts. The
		// removal is read here, in
		// the commit's transaction under the global commit lock, so a removal
		// or restore of the subject committed just before this one is seen.
		code, removed, err := m.standingRemovalCode(ctx, tx, collection, subjectURI, mapping.CommunityDID)
		if err != nil {
			return err
		}
		if removed {
			cids, err := committedBlobCIDs(record)
			if err != nil {
				return err
			}
			if err := blobwithhold.AddSubjectRemovalWithholds(ctx, tx, did, subjectURI, code, cids); err != nil {
				return fmt.Errorf("materialize: withhold removed %s: %w", subjectURI, err)
			}
		}
		// A standing `!takedown` label of the subject withholds the committed
		// record's blobs the same way, add-only, in this commit; a record
		// first materialized after its label arrived is withheld here too.
		if err := labelWithholdOnCommit(ctx, tx, did, subjectURI, record); err != nil {
			return err
		}
		// A standing `!takedown` on the community the record is bound to
		// withholds its blobs for its owner, add-only, in this commit, so a
		// record materialized or edited into a removed community is withheld.
		if err := communityLabelWithholdOnCommit(ctx, tx, did, stored.CommunityDID, record); err != nil {
			return err
		}
		if then != nil {
			return then(ctx, tx, res)
		}
		return nil
	}

	if !carryForward {
		// Create, or a profile update: no read-modify-write, so no precondition
		// — an idempotent re-put must still reach the repo's NoOp path.
		if err := m.validateRecord(record); err != nil {
			return nil, err
		}
		res, err := m.repos.PutRecordTx(ctx, did, collection, rkey, record, putMapping)
		if errors.IsCollectionImmutable(err) {
			return nil, collectionRaceSkip(obj.ID, collection)
		}
		if stderrors.Is(err, errCommunityBindingRaced) {
			return nil, skip(obj.ID, "a concurrent materialization bound it to another community first")
		}
		if stderrors.Is(err, errPositionRaced) {
			return nil, err
		}
		if err != nil {
			return nil, fmt.Errorf("materialize: put %s/%s/%s for %s: %w", did, collection, rkey, obj.ID, err)
		}
		return &Result{DID: did, ATURI: stored.ATURI, CID: res.RecordCID, NoOp: res.NoOp, CommunityDID: stored.CommunityDID}, nil
	}

	// Update path: carry forward the fields the AP rebuild cannot reconstruct,
	// under a CAS precondition on the stored record's CID. If a concurrent
	// stats stamp (or another edit) changed the record between the read and the
	// commit, the commit fails ErrPreconditionFailed and we re-read and retry —
	// so an edit can neither drop a just-committed stamp nor churn reply refs a
	// stats stamp already moved.
	for attempt := 0; ; attempt++ {
		expectPrevCID, cerr := m.carryForwardFields(ctx, did, collection, rkey, record, obj, attempt)
		if cerr != nil {
			return nil, cerr
		}
		if err := m.validateRecord(record); err != nil {
			return nil, err
		}
		res, err := m.repos.PutRecordCAS(ctx, did, collection, rkey, record, expectPrevCID, putMapping)
		if stderrors.Is(err, repo.ErrPreconditionFailed) {
			if attempt+1 < maxStatsCommitAttempts {
				continue
			}
			return nil, fmt.Errorf("materialize: put %s: record kept changing across %d attempts: %w", obj.ID, maxStatsCommitAttempts, err)
		}
		if errors.IsCollectionImmutable(err) {
			return nil, collectionRaceSkip(obj.ID, collection)
		}
		if stderrors.Is(err, errCommunityBindingRaced) {
			return nil, skip(obj.ID, "a concurrent materialization bound it to another community first")
		}
		if stderrors.Is(err, errPositionRaced) {
			return nil, err
		}
		if err != nil {
			return nil, fmt.Errorf("materialize: put %s/%s/%s for %s: %w", did, collection, rkey, obj.ID, err)
		}
		return &Result{DID: did, ATURI: stored.ATURI, CID: res.RecordCID, NoOp: res.NoOp, CommunityDID: stored.CommunityDID}, nil
	}
}

// collectionRaceSkip is the read-time collection refusal for a commit that
// lost the race to it: another worker mapped the id in another collection
// after this commit's check, the upsert refused, and the repo write rolled
// back with the transaction. Like the read-time refusal, it satisfies
// errors.IsCollectionImmutable as well as IsSkip.
func collectionRaceSkip(apID, collection string) error {
	return &SkipError{APID: apID, Reason: fmt.Sprintf(
		"id already maps a record in another collection; refusing to remap it as %s", collection),
		Cause: errors.ErrCollectionImmutable}
}

// carryForwardFields folds the fields a Lemmy rebuild cannot reconstruct out of
// the currently-stored record onto the freshly-built one, and returns the
// stored record's CID for use as the commit's CAS precondition:
//
//   - bridgedStats: the vote-stats refresher writes it; the rebuild never
//     does. Dropping it would lose the counts until the next sweep and mint a
//     needless firehose event (breaking idempotent re-ingest).
//   - reply (comments only): Coves' comment consumer treats reply root/parent
//     strongRef CIDs as IMMUTABLE across updates, but a stats stamp on the
//     parent churns its CID — so re-resolving would hand Coves changed refs it
//     rejects as thread hijacking. Carrying the stored refs verbatim keeps the
//     thread anchoring stable across edits. The CREATE path still resolves
//     fresh refs (this runs only for a live existing mapping).
//   - community (postv2 only): the lexicon makes it IMMUTABLE, and Coves'
//     consumers discard the WHOLE update event that changes it — so a rebuild
//     that re-derived it from an edited (or hostile) `audience` would not
//     retarget the post, it would freeze the post at its pre-edit version
//     while every later edit was thrown away too. The stored value wins.
//
// A record absent on the FIRST attempt is the crash window between a delete
// commit and its soft-delete: let the rebuild stand as a guarded create
// (expectCID ""). Absent on a RETRY means it was deleted concurrently — skip
// rather than resurrect it.
func (m *Materializer) carryForwardFields(ctx context.Context, did, collection, rkey string, record map[string]any, obj *ap.Object, attempt int) (expectPrevCID string, err error) {
	stored, storedCID, rerr := m.repos.GetRecord(ctx, did, collection, rkey)
	switch {
	case rerr == nil:
		if stats, ok := stored[bridgedStatsField]; ok {
			record[bridgedStatsField] = stats
		} else {
			delete(record, bridgedStatsField) // clear any carried by a prior attempt
		}
		if collection == CollectionComment {
			if reply, ok := stored["reply"]; ok {
				record["reply"] = reply
			}
		}
		if collection == CollectionPostV2 {
			if community, ok := stored["community"]; ok {
				record["community"] = community
			}
			// originalAuthor is provenance about who wrote the post UPSTREAM,
			// and an edit is not a claim about that. attributedTo on an updated
			// Page is proposed by whoever delivered the update, so rebuilding
			// provenance from it would let one delivery reattribute a post to
			// somebody who never wrote it.
			// Only the display name's length cap is applied again, for posts
			// stored before it existed.
			if author, ok := stored["originalAuthor"]; ok {
				if fields, ok := author.(map[string]any); ok {
					if name, ok := fields["displayName"].(string); ok {
						if name = truncateText(name, 64, 640); name != "" {
							fields["displayName"] = name
						} else {
							delete(fields, "displayName")
						}
					}
				}
				record["originalAuthor"] = author
			}
		}
		return storedCID, nil
	case errors.IsNotFound(rerr):
		if attempt > 0 {
			return "", skip(obj.ID, "record deleted concurrently during rebuild; not resurrecting")
		}
		delete(record, bridgedStatsField)
		return "", nil
	default:
		return "", fmt.Errorf("materialize: read record for carry-forward %s: %w", obj.ID, rerr)
	}
}

// validateRecord checks the record against the vendored Coves lexicons —
// the same indigo validator Coves' own lexicon tooling runs. In strict mode
// (dev/tests) a failure is an error; otherwise it is logged loudly and the
// record proceeds (visibility without dropping content in production). A record
// over a size limit is an error in both modes (errors.IsTooLarge).
func (m *Materializer) validateRecord(record map[string]any) error {
	recordType, _ := record["$type"].(string)
	if recordType == "" {
		return errors.NewValidationError("record", "must carry a non-empty $type")
	}
	if err := repo.CheckRecord(record); err != nil {
		return fmt.Errorf("materialize: check record: %w", err)
	}
	data, err := jsonRoundTrip(record)
	if err != nil {
		return fmt.Errorf("materialize: encode record for validation: %w", err)
	}
	if err := lexicon.ValidateRecord(m.catalog, data, recordType, lexicon.ValidateFlags(0)); err != nil {
		// Counted in BOTH modes: the metric is how a production operator
		// (log-and-write mode) notices validator disagreements without log
		// scraping, and strict-mode counts keep dev/prod dashboards
		// comparable.
		ValidationFailures.Add(1)
		if m.strict {
			return errors.NewValidationError("record",
				fmt.Sprintf("%s fails lexicon validation: %v", recordType, err))
		}
		m.logger.Error("materialized record fails lexicon validation (writing anyway; investigate)",
			"type", recordType, "error", err)
	}
	return nil
}

// jsonRoundTrip re-parses a record through the atproto data model
// (atdata.UnmarshalJSON), which is the shape indigo's lexicon validator
// expects: blob refs become typed atdata.Blob values, $link maps become
// CIDLinks, and numbers become int64. HTML characters are left unescaped: the
// six-byte escapes would push a legal record over UnmarshalJSON's size limit.
func jsonRoundTrip(record map[string]any) (map[string]any, error) {
	var raw bytes.Buffer
	encoder := json.NewEncoder(&raw)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(record); err != nil {
		return nil, err
	}
	if raw.Len() > atdata.MAX_JSON_RECORD_SIZE {
		return nil, errors.NewTooLargeError("record JSON bytes", raw.Len(), atdata.MAX_JSON_RECORD_SIZE)
	}
	return atdata.UnmarshalJSON(raw.Bytes())
}

// recordDatetime renders a timestamp in the atproto datetime format
// (RFC3339, UTC, millisecond precision — Coves parses with time.RFC3339).
func recordDatetime(t time.Time) string {
	return t.UTC().Format("2006-01-02T15:04:05.000Z")
}

// recordDatetimeMicros renders a timestamp at MICROSECOND precision — the
// resolution vote_aggregates.updated_at (a postgres timestamptz) actually
// carries. bridgedStats.asOf uses this, not recordDatetime's millisecond
// dialect: two distinct aggregate versions landing in the same millisecond
// (concurrent voters under clock_timestamp()) would otherwise serialize to
// EQUAL asOf strings, letting a newer-or-equal consumer guard and the
// watermark bookkeeping conflate them. atproto's datetime format permits
// fractional-second digits, so six is as valid as three; createdAt keeps its
// existing millisecond dialect (its source `published` time is only that
// precise, and Coves already parses it).
func recordDatetimeMicros(t time.Time) string {
	return t.UTC().Format("2006-01-02T15:04:05.000000Z")
}

// recordRKey derives the deterministic record key for an AP object,
// failing closed (as a skip) when the object has no usable published time.
func recordRKey(obj *ap.Object) (string, error) {
	if !obj.Published.OK() {
		return "", skip(obj.ID, "missing or unparseable `published` timestamp (needed for the deterministic rkey)")
	}
	tid, err := repo.DeterministicTID(obj.Published.Time, obj.ID)
	if err != nil {
		return "", fmt.Errorf("materialize: derive rkey for %s: %w", obj.ID, err)
	}
	return tid.String(), nil
}

// strongRef builds a com.atproto.repo.strongRef object.
func strongRef(uri, cid string) map[string]any {
	return map[string]any{"uri": uri, "cid": cid}
}

// selfLabels builds a com.atproto.label.defs#selfLabels value.
func selfLabels(values ...string) map[string]any {
	list := make([]any, 0, len(values))
	for _, v := range values {
		list = append(list, map[string]any{"val": v})
	}
	return map[string]any{
		"$type":  "com.atproto.label.defs#selfLabels",
		"values": list,
	}
}

// recordLangs extracts up to three valid language tags: from `language`
// when it yields one, else from the contentMap keys (sorted), which is the
// only place Mbin sends a language.
func recordLangs(obj *ap.Object) []any {
	var out []any
	for _, lang := range obj.Language {
		if validLangTag(lang.Identifier) {
			out = append(out, lang.Identifier)
			if len(out) == 3 {
				return out
			}
		}
	}
	if len(out) > 0 {
		return out
	}
	keys := make([]string, 0, len(obj.ContentMap))
	for key := range obj.ContentMap {
		if validLangTag(key) {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)
	for _, key := range keys {
		out = append(out, key)
		if len(out) == 3 {
			break
		}
	}
	return out
}

func validLangTag(tag string) bool {
	if tag == "" {
		return false
	}
	_, err := syntax.ParseLanguage(tag)
	return err == nil
}
