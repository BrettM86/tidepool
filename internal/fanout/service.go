package fanout

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	stderrors "errors"
	"expvar"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bluesky-social/indigo/atproto/atdata"
	"github.com/bluesky-social/indigo/atproto/syntax"
	gocid "github.com/ipfs/go-cid"
	"github.com/ipld/go-car"

	"tidepool/internal/acceptrec"
	"tidepool/internal/apobject"
	"tidepool/internal/consume"
	"tidepool/internal/errors"
	"tidepool/internal/groupcache"
	"tidepool/internal/outbound"
	"tidepool/internal/store"
)

// ErrRecordNotFound is what a RecordFetcher returns when the author's PDS no
// longer holds the record: the author deleted it.
var ErrRecordNotFound = stderrors.New("record not found")

// ErrRecordSuperseded is what a RecordFetcher returns when the author's PDS
// holds the record at a CID other than the one asked for: the author edited
// it after the accepted version. The acceptance is deferred, not retried.
var ErrRecordSuperseded = stderrors.New("record superseded")

// MetricHeldSubjects counts announced posts moved to held, keyed by reason
// (acceptance_deleted: the community removed its acceptance).
const MetricHeldSubjects = "tidepool_fanout_held_subjects"

var heldSubjectCounts = expvar.NewMap(MetricHeldSubjects)

// MetricBanRefusals counts native comments and votes not announced because a
// ban is in force on their author, keyed by store.BanReason.
const MetricBanRefusals = "tidepool_fanout_ban_refusals"

var banRefusalCounts = expvar.NewMap(MetricBanRefusals)

// MetricCommentRefusals counts native comments not announced for a reason
// other than a ban, keyed by reason (CommentRefusalDepth).
const MetricCommentRefusals = "tidepool_fanout_comment_refusals"

// CommentRefusalDepth is a comment beyond Lemmy's nesting cap.
const CommentRefusalDepth = "depth"

var commentRefusalCounts = expvar.NewMap(MetricCommentRefusals)

// CommentRefusals returns how many comments this process refused under
// reason.
func CommentRefusals(reason string) int64 {
	count, _ := commentRefusalCounts.Get(reason).(*expvar.Int)
	if count == nil {
		return 0
	}
	return count.Value()
}

// BanRefusals returns how many comments and votes this process refused
// under reason.
func BanRefusals(reason store.BanReason) int64 {
	count, _ := banRefusalCounts.Get(string(reason)).(*expvar.Int)
	if count == nil {
		return 0
	}
	return count.Value()
}

// RecordFetcher reads a record by at-uri, verified to be the record at a CID.
type RecordFetcher interface {
	FetchRecord(ctx context.Context, uri, cid string) (map[string]any, error)
}

// PDSResolver returns the PDS endpoint that hosts a DID's repo.
type PDSResolver interface {
	PDSEndpoint(ctx context.Context, did string) (string, error)
}

// maxRecordBytes caps a getRecord response: a post record is a few KB, and
// the PDS is named by a DID document its author controls. A sync.getRecord
// CAR also carries the commit and the MST path to the record.
const maxRecordBytes = 1 << 20

// PDSRecordFetcher fetches records from the author's PDS.
type PDSRecordFetcher struct {
	client *http.Client
	pds    PDSResolver
}

// NewPDSRecordFetcher returns a fetcher that reads records from the PDS that
// pds resolves. Production passes a guarded client (ap.NewGuardedHTTPClient).
func NewPDSRecordFetcher(client *http.Client, pds PDSResolver) *PDSRecordFetcher {
	return &PDSRecordFetcher{client: client, pds: pds}
}

// FetchRecord returns the record at uri whose bytes hash to cid. It asks
// com.atproto.repo.getRecord which CID the PDS holds: none is
// ErrRecordNotFound, another is ErrRecordSuperseded. It then reads the record
// block from com.atproto.sync.getRecord and computes its CID, so a PDS that
// names the accepted CID beside other content is refused (a retryable error).
func (f *PDSRecordFetcher) FetchRecord(ctx context.Context, uri, cid string) (map[string]any, error) {
	parsed, err := syntax.ParseATURI(uri)
	if err != nil {
		return nil, fmt.Errorf("fetch record %s: %w", uri, err)
	}
	accepted, err := gocid.Decode(cid)
	if err != nil {
		return nil, fmt.Errorf("%w: fetch record %s: accepted CID %s: %v", consume.ErrPermanentEvent, uri, strconv.Quote(cid), err)
	}
	repo := parsed.Authority().String()
	endpoint, err := f.pds.PDSEndpoint(ctx, repo)
	if err != nil {
		return nil, fmt.Errorf("fetch record %s: resolve PDS: %w", uri, err)
	}
	current, err := f.currentCID(ctx, endpoint, url.Values{
		"repo":       {repo},
		"collection": {parsed.Collection().String()},
		"rkey":       {parsed.RecordKey().String()},
	})
	if err != nil {
		return nil, fmt.Errorf("fetch record %s: %w", uri, err)
	}
	if current != cid {
		return nil, fmt.Errorf("fetch record %s: %w: the PDS holds it at %s, not %s", uri, ErrRecordSuperseded, current, cid)
	}
	block, err := f.recordBlock(ctx, endpoint, url.Values{
		"did":        {repo},
		"collection": {parsed.Collection().String()},
		"rkey":       {parsed.RecordKey().String()},
	}, accepted)
	if err != nil {
		return nil, fmt.Errorf("fetch record %s: %w", uri, err)
	}
	value, err := atdata.UnmarshalCBOR(block)
	if err != nil {
		return nil, fmt.Errorf("fetch record %s: decode record block: %w", uri, err)
	}
	// The JSON form is what the firehose hands the translator.
	encoded, err := json.Marshal(value)
	if err != nil {
		return nil, fmt.Errorf("fetch record %s: encode record: %w", uri, err)
	}
	var record map[string]any
	if err := json.Unmarshal(encoded, &record); err != nil {
		return nil, fmt.Errorf("fetch record %s: decode record: %w", uri, err)
	}
	return record, nil
}

// RecordHost names the host of the PDS that serves uri's repo
// (RecordHoster), resolving it as FetchRecord does, without fetching.
func (f *PDSRecordFetcher) RecordHost(ctx context.Context, uri string) (string, error) {
	parsed, err := syntax.ParseATURI(uri)
	if err != nil {
		return "", fmt.Errorf("record host of %s: %w", uri, err)
	}
	endpoint, err := f.pds.PDSEndpoint(ctx, parsed.Authority().String())
	if err != nil {
		return "", fmt.Errorf("record host of %s: resolve PDS: %w", uri, err)
	}
	parsedEndpoint, err := url.Parse(endpoint)
	if err != nil {
		return "", fmt.Errorf("record host of %s: PDS endpoint %q: %w", uri, endpoint, err)
	}
	return parsedEndpoint.Host, nil
}

// xrpcError is an XRPC error body.
type xrpcError struct {
	Error string `json:"error"`
}

// currentCID asks com.atproto.repo.getRecord for the CID the PDS holds.
func (f *PDSRecordFetcher) currentCID(ctx context.Context, endpoint string, query url.Values) (string, error) {
	body, err := f.get(ctx, endpoint, "com.atproto.repo.getRecord", query, "application/json")
	if err != nil {
		return "", err
	}
	var output struct {
		CID string `json:"cid"`
	}
	if err := json.Unmarshal(body, &output); err != nil {
		return "", fmt.Errorf("getRecord: decode: %w", err)
	}
	if output.CID == "" {
		return "", stderrors.New("getRecord: the PDS answered no cid")
	}
	return output.CID, nil
}

// recordBlock reads com.atproto.sync.getRecord's CAR and returns the block
// whose bytes hash to want.
func (f *PDSRecordFetcher) recordBlock(ctx context.Context, endpoint string, query url.Values, want gocid.Cid) ([]byte, error) {
	body, err := f.get(ctx, endpoint, "com.atproto.sync.getRecord", query, "application/vnd.ipld.car")
	if err != nil {
		return nil, err
	}
	reader, err := car.NewCarReader(bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("sync.getRecord: read CAR: %w", err)
	}
	for {
		block, err := reader.Next()
		if stderrors.Is(err, io.EOF) {
			return nil, fmt.Errorf("sync.getRecord: the CAR holds no block %s", want)
		}
		if err != nil {
			return nil, fmt.Errorf("sync.getRecord: read CAR block: %w", err)
		}
		if !block.Cid().Equals(want) {
			continue
		}
		computed, err := want.Prefix().Sum(block.RawData())
		if err != nil {
			return nil, fmt.Errorf("sync.getRecord: hash record block: %w", err)
		}
		if !computed.Equals(want) {
			return nil, fmt.Errorf("sync.getRecord: the record block hashes to %s, not %s", computed, want)
		}
		return block.RawData(), nil
	}
}

// get makes one XRPC query against the PDS and returns its body. An XRPC
// RecordNotFound is ErrRecordNotFound.
func (f *PDSRecordFetcher) get(ctx context.Context, endpoint, method string, query url.Values, accept string) ([]byte, error) {
	base, err := url.Parse(endpoint)
	if err != nil {
		return nil, fmt.Errorf("parse PDS endpoint: %w", err)
	}
	base.Path = strings.TrimSuffix(base.Path, "/") + "/xrpc/" + method
	base.RawQuery = query.Encode()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, base.String(), nil)
	if err != nil {
		return nil, fmt.Errorf("build %s request: %w", method, err)
	}
	request.Header.Set("Accept", accept)
	response, err := f.client.Do(request)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", method, err)
	}
	defer func() { _ = response.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(response.Body, maxRecordBytes+1))
	if err != nil {
		return nil, fmt.Errorf("%s: read body: %w", method, err)
	}
	if len(body) > maxRecordBytes {
		return nil, fmt.Errorf("%s: response over %d bytes", method, maxRecordBytes)
	}
	if response.StatusCode != http.StatusOK {
		var failure xrpcError
		if json.Unmarshal(body, &failure) == nil && failure.Error == "RecordNotFound" {
			return nil, ErrRecordNotFound
		}
		return nil, fmt.Errorf("%s: status %d", method, response.StatusCode)
	}
	return body, nil
}

// Options configures a Service.
type Options struct {
	DB                        *sql.DB
	UserOrigin                string
	MediaBaseURL              string
	Enqueuer                  *outbound.Enqueuer
	Fetcher                   RecordFetcher
	Actors                    consume.ActorMinter
	Resolver                  consume.DIDResolver
	NativeCommunityFederation bool
	Logger                    *slog.Logger
	// Now is the clock the ban predicate reads. Nil means time.Now.
	Now func() time.Time
	// GroupCache drops a Group's cached serving state after a post-state
	// commit (nil means no-op).
	GroupCache groupcache.Invalidator
	// DisabledActors is OUTBOUND_DISABLED_ACTORS: a moderator in it acts no
	// moderation activity; the service Person acts it instead.
	DisabledActors map[string]struct{}
}

// Service announces native posts accepted into hosted communities. Each
// acceptance or author record event is applied to the stored announce state
// of its (Group, subject) under the hosted community's row lock, and the
// action Decide returns is enqueued in the same transaction.
type Service struct {
	db         *sql.DB
	userOrigin string
	translator *outbound.Translator
	enqueuer   *outbound.Enqueuer
	fetcher    RecordFetcher
	actors     consume.ActorMinter
	resolver   consume.DIDResolver
	apActors   store.APActors
	apObjects  store.APObjects
	hosted     store.HostedCommunities
	followers  store.GroupFollowers
	states     *store.AnnounceStates
	deliveries store.OutboundDeliveries
	votes      store.OutboundVotes
	groupCache groupcache.Invalidator
	switchOn   bool
	now        func() time.Time
	logger     *slog.Logger

	// disabledActors is Options.DisabledActors.
	disabledActors map[string]struct{}

	// serviceModeratorAbsentLogged is set once a replay has warned that the
	// service moderation Person is absent (replayAuthorAccountDeleteTx), so
	// each RetryOwed pass does not warn again; it clears once the Person is
	// found.
	serviceModeratorAbsentLogged atomic.Bool

	// owedRetryMu serializes RetryOwed passes; owedRetryAfter is the last
	// Group the previous pass replayed.
	owedRetryMu    sync.Mutex
	owedRetryAfter string
	// owedNeedCursor is, per Group, the last need a pass tried (the next
	// starts after it); owedNeedBackoff, keyed "<group> <need>", is when a tried need
	// may be tried again. Both are guarded by owedRetryMu.
	owedNeedCursor  map[string]string
	owedNeedBackoff map[string]owedNeedBackoff
}

// New builds the fan-out service.
func New(opts Options) (*Service, error) {
	switch {
	case opts.DB == nil:
		return nil, errors.NewValidationError("DB", "must not be nil")
	case opts.UserOrigin == "":
		return nil, errors.NewValidationError("UserOrigin", "must not be empty")
	case opts.Enqueuer == nil:
		return nil, errors.NewValidationError("Enqueuer", "must not be nil")
	case opts.Fetcher == nil:
		return nil, errors.NewValidationError("Fetcher", "must not be nil")
	case opts.Actors == nil:
		return nil, errors.NewValidationError("Actors", "must not be nil")
	case opts.Resolver == nil:
		return nil, errors.NewValidationError("Resolver", "must not be nil")
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	now := opts.Now
	if now == nil {
		now = time.Now
	}
	return &Service{
		db:              opts.DB,
		userOrigin:      opts.UserOrigin,
		translator:      outbound.NewTranslator(opts.UserOrigin, opts.MediaBaseURL),
		enqueuer:        opts.Enqueuer,
		fetcher:         opts.Fetcher,
		actors:          opts.Actors,
		resolver:        opts.Resolver,
		apActors:        store.NewAPActors(opts.DB),
		apObjects:       store.NewAPObjects(opts.DB),
		hosted:          store.NewHostedCommunities(opts.DB),
		followers:       store.NewGroupFollowers(opts.DB),
		states:          store.NewAnnounceStates(opts.DB),
		deliveries:      store.NewOutboundDeliveries(opts.DB),
		votes:           store.NewOutboundVotes(opts.DB),
		groupCache:      opts.GroupCache,
		disabledActors:  opts.DisabledActors,
		switchOn:        opts.NativeCommunityFederation,
		owedNeedCursor:  map[string]string{},
		owedNeedBackoff: map[string]owedNeedBackoff{},
		now:             now,
		logger:          logger,
	}, nil
}

const (
	operationCreate = "create"
	operationUpdate = "update"
	operationDelete = "delete"
)

// HandleAcceptance applies one acceptance commit in a hosted community repo.
// It returns consume.ErrSkipUnclaimed, before reading the record, when the
// switch is off or the repo is not a minted hosted Group: the acceptance
// collection is wanted from every repo, and only a hosted Group's are the
// fan-out's. A malformed acceptance in a hosted Group is
// consume.ErrPermanentEvent.
func (s *Service) HandleAcceptance(ctx context.Context, communityDID, rkey, operation string, record map[string]any) error {
	if !s.switchOn {
		return consume.ErrSkipUnclaimed
	}
	minted, err := s.hosted.IsMintedGroup(ctx, communityDID)
	if err != nil {
		return err
	}
	if !minted {
		return consume.ErrSkipUnclaimed
	}
	var event Event
	var subjectURI string
	switch operation {
	case operationCreate, operationUpdate:
		var err error
		subjectURI, event, err = parseAcceptance(rkey, operation, record)
		if err != nil {
			return err
		}
	case operationDelete:
		event = Event{Kind: EventAcceptanceDelete}
	default:
		return fmt.Errorf("%w: acceptance operation %s", consume.ErrPermanentEvent, strconv.Quote(operation))
	}
	return s.apply(ctx, communityDID, subjectURI, rkey, event)
}

// parseAcceptance reads the subject post and its accepted CID from an
// acceptance record, whose key must be the subject's acceptance key.
func parseAcceptance(rkey, operation string, record map[string]any) (string, Event, error) {
	subject, _ := record["subject"].(map[string]any)
	uri, _ := subject["uri"].(string)
	cid, _ := subject["cid"].(string)
	if uri == "" || cid == "" {
		return "", Event{}, fmt.Errorf("%w: acceptance %s names no subject uri and cid", consume.ErrPermanentEvent, strconv.Quote(rkey))
	}
	parsed, err := syntax.ParseATURI(uri)
	if err != nil || parsed.Collection().String() != consume.CollectionPostV2 || parsed.RecordKey() == "" {
		return "", Event{}, fmt.Errorf("%w: acceptance %s names %s, not a post", consume.ErrPermanentEvent, strconv.Quote(rkey), strconv.Quote(uri))
	}
	if _, err := parsed.Authority().AsDID(); err != nil {
		return "", Event{}, fmt.Errorf("%w: acceptance %s names a post outside a DID repo", consume.ErrPermanentEvent, strconv.Quote(rkey))
	}
	if acceptrec.SubjectRKey(uri) != rkey {
		return "", Event{}, fmt.Errorf("%w: acceptance %s is not at its subject's key", consume.ErrPermanentEvent, strconv.Quote(rkey))
	}
	kind := EventAcceptanceCreate
	if operation == operationUpdate {
		kind = EventAcceptanceUpdate
	}
	return uri, Event{Kind: kind, CID: cid}, nil
}

// HandleAuthorPost applies one postv2 commit in a native author repo. A
// create or update in a hosted community stores the post, so a later
// acceptance translates it without a fetch; a delete retracts the post from
// the Group that holds it. A create or update naming a community other than
// the one the post is already bound to (a hosted Group's state row, or a
// bridged community's outbound object) is refused: nil, nothing written,
// because postv2's community is immutable. It returns
// consume.ErrSkipUnclaimed for a post in a community that is not a minted
// hosted Group, and for a delete of a post no Group holds. With the switch
// off only a delete is applied (recorded delete_owed, for the owed-transition
// retry once the switch is back on); a create or update is
// consume.ErrSkipUnclaimed.
func (s *Service) HandleAuthorPost(ctx context.Context, authorDID, rkey, operation, cid string, record map[string]any) error {
	if !s.switchOn && operation != operationDelete {
		return consume.ErrSkipUnclaimed
	}
	subjectURI := "at://" + authorDID + "/" + consume.CollectionPostV2 + "/" + rkey
	switch operation {
	case operationCreate, operationUpdate:
		return s.storePost(ctx, authorDID, subjectURI, cid, record)
	case operationDelete:
		held, err := s.states.GetBySubject(ctx, subjectURI)
		if err != nil {
			return err
		}
		if held == nil {
			return consume.ErrSkipUnclaimed
		}
		return s.apply(ctx, held.GroupDID, subjectURI, "", Event{Kind: EventAuthorDelete})
	default:
		return fmt.Errorf("%w: postv2 operation %s", consume.ErrPermanentEvent, strconv.Quote(operation))
	}
}

// storePost records the author's latest post record for its hosted Group.
func (s *Service) storePost(ctx context.Context, authorDID, subjectURI, cid string, record map[string]any) error {
	groupDID, _ := record["community"].(string)
	if groupDID == "" {
		return fmt.Errorf("%w: postv2 %s names no community", consume.ErrPermanentEvent, subjectURI)
	}
	body, err := json.Marshal(record)
	if err != nil {
		return fmt.Errorf("encode post %s: %w", subjectURI, err)
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin store of post %s: %w", subjectURI, err)
	}
	defer func() { _ = tx.Rollback() }()
	elsewhere, err := s.states.SubjectBoundElsewhereTx(ctx, tx, subjectURI, groupDID)
	if err != nil {
		return err
	}
	if elsewhere {
		s.logger.WarnContext(ctx, "fanout: post names a community other than its own, refused",
			slog.String("community", groupDID), slog.String("subject", subjectURI))
		return nil
	}
	if _, err := s.lockGroup(ctx, tx, groupDID); err != nil {
		return err
	}
	current, err := s.states.GetForUpdateTx(ctx, tx, groupDID, subjectURI)
	if err != nil {
		return err
	}
	if current != nil && State(current.State) == StateDeleted {
		// Nothing follows a tombstone, so its content is not kept either.
		return nil
	}
	next := newSubjectState(groupDID, subjectURI, authorDID)
	if current != nil {
		next = *current
	}
	next.RecordCID = cid
	next.Record = body
	if err := s.states.UpsertTx(ctx, tx, next); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit store of post %s: %w", subjectURI, err)
	}
	s.invalidateGroup(groupDID)
	if next.DeferredAcceptedCID != "" && next.DeferredAcceptedCID == cid {
		// The record a deferred acceptance waited for: apply it now.
		return s.apply(ctx, groupDID, subjectURI, "", Event{Kind: EventAcceptanceUpdate, CID: cid, deferred: true})
	}
	return nil
}

// newSubjectState is the announce state row of a post seen for the first time.
func newSubjectState(groupDID, subjectURI, authorDID string) store.AnnounceState {
	return store.AnnounceState{
		GroupDID:       groupDID,
		SubjectURI:     subjectURI,
		SubjectKind:    store.AnnounceSubjectPost,
		AuthorDID:      authorDID,
		AcceptanceRKey: acceptrec.SubjectRKey(subjectURI),
	}
}

// lockGroup locks the hosted community's row (the first lock of every
// fan-out transaction) and returns its federation state. A community that is
// not a minted hosted Group is not the fan-out's: consume.ErrSkipUnclaimed.
func (s *Service) lockGroup(ctx context.Context, tx *sql.Tx, groupDID string) (store.FederationState, error) {
	federation, err := s.hosted.GetFederationStateForUpdateTx(ctx, tx, groupDID)
	if errors.IsNotFound(err) {
		return store.FederationState{}, consume.ErrSkipUnclaimed
	}
	if err != nil {
		return store.FederationState{}, err
	}
	if !federation.GroupMinted {
		return store.FederationState{}, consume.ErrSkipUnclaimed
	}
	return federation, nil
}

// fetchOutcome is what a fetch of the accepted post found.
type fetchOutcome int

const (
	// fetchedRecord: the record at the accepted CID, verified.
	fetchedRecord fetchOutcome = iota + 1
	// fetchedGone: the PDS no longer holds the post; the author deleted it.
	fetchedGone
	// fetchedSuperseded: the PDS holds a newer version; the acceptance waits
	// for its record (DeferredAcceptedCID).
	fetchedSuperseded
)

// preparation is what an announce needs from outside the transaction: the
// author persona (minted lazily) and a post record fetched from the PDS.
type preparation struct {
	authorActorID string
	fetchedURI    string
	fetchedCID    string
	fetched       map[string]any
	outcome       fetchOutcome
	// replaying marks the resume replay of an owed transition: a remote
	// author's stored activity announced before is announced again under
	// its stable id (ReplayOwedTx).
	replaying bool
}

func (p *preparation) holds(uri, cid string) bool {
	return p.fetchedURI == uri && p.fetchedCID == cid
}

// need names what applyTx could not do inside its transaction.
type need struct {
	actorDID  string
	fetchURI  string
	fetchCID  string
	needActor bool
	needFetch bool
}

// maxApplyRounds bounds the prepare-and-retry loop: one round may mint the
// persona and fetch the post, a second applies; a third covers a state that
// moved in between.
const maxApplyRounds = 3

// apply runs event against the subject's stored state. Network work (minting
// the persona, fetching the post) happens between transactions, never while
// the Group's row is locked.
func (s *Service) apply(ctx context.Context, groupDID, subjectURI, acceptanceRKey string, event Event) error {
	var prep preparation
	for range maxApplyRounds {
		missing, err := s.applyTx(ctx, groupDID, subjectURI, acceptanceRKey, event, &prep)
		if err != nil || missing == nil {
			return err
		}
		if err := s.prepare(ctx, missing, &prep); err != nil {
			return err
		}
	}
	return fmt.Errorf("announce %s in %s: the state moved on every attempt", subjectURI, groupDID)
}

func (s *Service) prepare(ctx context.Context, missing *need, prep *preparation) error {
	if missing.needActor {
		handle, err := s.resolver.ResolveDIDHandle(ctx, missing.actorDID)
		if err != nil {
			return fmt.Errorf("fanout: resolve handle for %s: %w", missing.actorDID, err)
		}
		actor, err := s.actors.CreateActorForDID(ctx, missing.actorDID, handle)
		if err != nil {
			return fmt.Errorf("fanout: mint actor for %s: %w", missing.actorDID, err)
		}
		prep.authorActorID = actor.ActorID
	}
	if missing.needFetch {
		record, err := s.fetcher.FetchRecord(ctx, missing.fetchURI, missing.fetchCID)
		switch {
		case stderrors.Is(err, ErrRecordNotFound):
			prep.outcome = fetchedGone
		case stderrors.Is(err, ErrRecordSuperseded):
			prep.outcome = fetchedSuperseded
		case err != nil:
			return fmt.Errorf("fanout: fetch %s at %s: %w", missing.fetchURI, missing.fetchCID, err)
		default:
			prep.outcome = fetchedRecord
		}
		prep.fetchedURI, prep.fetchedCID, prep.fetched = missing.fetchURI, missing.fetchCID, record
	}
	return nil
}

// RemovalReachedPeers reports whether some follower may hold state's
// removal without its restore (removalReachedPeers): an Update of the
// subject must wait for the restore's Undo{Delete}. The direct ingest path
// uses it for a remote author's edit.
func RemovalReachedPeers(state *store.AnnounceState) bool {
	return removalReachedPeers(state)
}

// applyTx applies event in one transaction: the author's account lock and
// the subject's record label lock (lockFirstAnnounceKeysTx), the hosted
// community row lock,
// the subject's state row lock, Decide, the enqueue and the state write. It
// returns a need, and writes nothing, when the announce lacks the persona or
// the post record.
func (s *Service) applyTx(ctx context.Context, groupDID, subjectURI, acceptanceRKey string,
	event Event, prep *preparation) (*need, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("begin announce in %s: %w", groupDID, err)
	}
	defer func() { _ = tx.Rollback() }()

	if subjectURI != "" {
		// A post's author is its at-uri's repo (newSubjectState). Before the
		// Group row, so a takedown of the author or the subject either
		// commits before a first announce reads it or lists the subject
		// after it commits (removedBeforeFirstAnnounceTx). An acceptance
		// delete by rkey alone (subjectURI "") is never a first announce.
		authorDID, err := authorOf(subjectURI)
		if err != nil {
			return nil, err
		}
		if err := lockFirstAnnounceKeysTx(ctx, tx, authorDID, subjectURI); err != nil {
			return nil, err
		}
	}
	federation, err := s.lockGroup(ctx, tx, groupDID)
	if err != nil {
		return nil, err
	}
	var current *store.AnnounceState
	if subjectURI != "" {
		current, err = s.states.GetForUpdateTx(ctx, tx, groupDID, subjectURI)
	} else {
		current, err = s.states.GetByAcceptanceRKeyForUpdateTx(ctx, tx, groupDID, acceptanceRKey)
	}
	if err != nil {
		return nil, err
	}
	if current == nil {
		if subjectURI == "" {
			// An acceptance delete of a subject never seen: nothing to hold.
			return nil, nil
		}
		elsewhere, err := s.states.SubjectBoundElsewhereTx(ctx, tx, subjectURI, groupDID)
		if err != nil {
			return nil, err
		}
		if elsewhere {
			// postv2's community is immutable: a post bound to another
			// community is not this Group's to announce.
			s.logger.WarnContext(ctx, "fanout: acceptance names a post bound to another community, not announced",
				slog.String("group", groupDID), slog.String("subject", subjectURI))
			return nil, nil
		}
		authorDID, err := authorOf(subjectURI)
		if err != nil {
			return nil, err
		}
		fresh := newSubjectState(groupDID, subjectURI, authorDID)
		current = &fresh
	}
	// A release of deliveries held on the author or the subject (a pause
	// lift, a restore) reads this subject's announce state under the
	// subject's takedown lock, after the author's ap_actors row. Taking both
	// here, in that order and before anything is enqueued, makes the release
	// either commit first (a Create it releases sits ahead of this tx's
	// Delete) or read this tx's committed state (a deleted subject cancels
	// it). Lock order: hosted_communities row, state row, for a post whose
	// acceptance may carry its restore the replies held in its thread
	// (lockHeldThreadTx), ap_actors rows (shared: the author's, then the held
	// replies' authors'), subject locks (one call), delivery rows.
	var heldAuthors, heldSubjects []string
	if current.RemovalHold == store.RemovalHoldRestoreOwed {
		if heldAuthors, heldSubjects, err = s.lockHeldThreadTx(ctx, tx, current); err != nil {
			return nil, err
		}
	}
	if _, err := store.LockActorConsentTx(ctx, tx, current.AuthorDID); err != nil {
		return nil, err
	}
	if err := lockActorsTx(ctx, tx, heldAuthors); err != nil {
		return nil, err
	}
	if err := store.LockTakedownSubjectsTx(ctx, tx, append(heldSubjects, current.SubjectURI)...); err != nil {
		return nil, err
	}

	if event.deferred && current.DeferredAcceptedCID != event.CID {
		// A later acceptance (or its delete) superseded the deferred one
		// after storePost read it.
		return nil, nil
	}
	accepting := event.Kind == EventAcceptanceCreate || event.Kind == EventAcceptanceUpdate
	if accepting && prep.outcome == fetchedGone && prep.holds(current.SubjectURI, event.CID) {
		// The author's PDS no longer holds the post: it was deleted before
		// Tidepool saw it, which is the author's delete.
		s.logger.InfoContext(ctx, "fanout: accepted post is gone from the author's PDS, applied as the author's delete",
			slog.String("group", groupDID), slog.String("subject", current.SubjectURI))
		event = Event{Kind: EventAuthorDelete}
	}
	decision := Decide(subjectOf(current), event)

	// LastAnnouncedCID, AnnounceSeq, AnnouncedAt and OutboxItem move only
	// when an announce is enqueued (announce).
	next := *current
	next.State = string(decision.Next.State)
	next.AcceptedCID = decision.Next.AcceptedCID
	next.RemovalHold = removalHoldOf(decision.Next)
	if event.Kind != EventAuthorDelete {
		// Every acceptance event supersedes a deferred one: a delete removes
		// it, and a create or update replaces it (deferring again records
		// its own CID).
		next.DeferredAcceptedCID = ""
	}
	action := decision.Action
	removedFirst := false
	if action == ActionCreate {
		if removedFirst, err = s.removedBeforeFirstAnnounceTx(ctx, tx, groupDID, current.SubjectURI, current.AuthorDID); err != nil {
			return nil, err
		}
	}
	switch {
	case action == ActionNone:
	case removedFirst:
		// The community removed the post before its first acceptance was
		// applied (removedBeforeFirstAnnounceTx): it stays removed and is never
		// announced, nor are its restore, edits and deletes.
		next.State = string(StateRemoved)
		next.UnsentTransition = store.UnsentCreateWithheld
		action = ActionNone
	case current.UnsentTransition == store.UnsentCreateWithheld:
		// First accepted while the Group did not federate: it was private
		// when posted, so neither it nor its edits and deletes are announced.
		action = ActionNone
	case !federation.Federates(s.switchOn):
		// Nothing is sent; the transition is recorded as unsent, for the
		// resume replay of a Group that federates again.
		switch action {
		case ActionCreate:
			next.UnsentTransition = store.UnsentCreateWithheld
		case ActionUpdate:
			if next.UnsentTransition != store.UnsentDeleteOwed {
				next.UnsentTransition = store.UnsentUpdateOwed
			}
		case ActionDelete:
			next.UnsentTransition = store.UnsentDeleteOwed
		}
		// A restore (ActionRestore) is recorded by the state alone: the
		// replay compares the removal sources with AnnouncedRemoval.
		action = ActionNone
	case action == ActionUpdate && removalReachedPeers(current):
		// The restore's Undo{Delete} is still owed (the service Person was
		// absent): a peer ignores an Update of an object it holds removed,
		// so the edit is owed and the replay sends it after the Undo.
		if next.UnsentTransition != store.UnsentDeleteOwed {
			next.UnsentTransition = store.UnsentUpdateOwed
		}
		action = ActionNone
	}
	if next.UnsentTransition == store.UnsentUpdateOwed && next.AcceptedCID == next.LastAnnouncedCID &&
		current.AcceptedCID != next.AcceptedCID {
		// The owed edit was accepted back to what peers hold, unless the
		// Announce of that version was cancelled at claim (peers never
		// received it). An acceptance that leaves the CID where it was (a
		// re-consumed event after a claim-time cancel) keeps the Update owed.
		cancelled, err := store.LatestAnnounceCancelledTx(ctx, tx, groupDID, subjectURI)
		if err != nil {
			return nil, err
		}
		if !cancelled {
			next.UnsentTransition = ""
		}
	}

	// One round for the catch-up Update and the thread flush after it: a
	// root Update refused for good does not hold the thread.
	restoreRound := &replayRound{}
	if decision.Action == ActionRestore {
		// The acceptance a removed post's restore waited for: the service
		// Person's Undo{Delete} is announced, then one Update at the accepted
		// CID when it differs from the version peers last received
		// (catchUpRestoreTx), then the replies held in its thread
		// (flushHeldThreadTx, after the state write); a Group that does not
		// federate records them for its replay.
		if action == ActionRestore {
			if err := s.announceModerationTx(ctx, tx, federation.Community, &next, action); err != nil {
				return nil, err
			}
		}
		if err := s.catchUpRestoreTx(ctx, tx, federation.Community, &next, action == ActionRestore, restoreRound); err != nil {
			return nil, err
		}
	} else if action != ActionNone {
		announced, missing, err := s.announce(ctx, tx, federation.Community, &next, action, event.CID, prep)
		if stderrors.Is(err, errAcceptanceDeferred) {
			return nil, s.deferAcceptanceTx(ctx, tx, *current, event.CID)
		}
		if err != nil || missing != nil {
			return missing, err
		}
		if !announced {
			// Nothing is announced and the state is left as it was, except
			// that this acceptance supersedes a deferred one.
			if current.DeferredAcceptedCID == "" {
				return nil, nil
			}
			current.DeferredAcceptedCID = ""
			if err := s.states.UpsertTx(ctx, tx, *current); err != nil {
				return nil, err
			}
			if err := tx.Commit(); err != nil {
				return nil, fmt.Errorf("commit superseded deferral of %s in %s: %w", current.SubjectURI, groupDID, err)
			}
			s.invalidateGroup(groupDID)
			return nil, nil
		}
		next.LastAnnouncedCID = decision.Next.LastAnnouncedCID
		next.UnsentTransition = ""
		next.DeferredAcceptedCID = ""
		if action == ActionCreate && next.AnnouncedAt == nil {
			now := time.Now().UTC()
			next.AnnouncedAt = &now
		}
	}
	if decision.Next.State == StateDeleted {
		// A deleted subject is served as a Tombstone: neither its record
		// nor its announced object is kept.
		next.RecordCID, next.Record, next.DeferredAcceptedCID, next.AnnouncedObject = "", nil, "", nil
		if next.UnsentTransition != store.UnsentDeleteOwed {
			next.OutboxItem = nil
		}
	}
	if err := s.states.UpsertTx(ctx, tx, next); err != nil {
		return nil, err
	}
	if (State(current.State) == StateHeld && decision.Next.State == StateAnnounced) ||
		(State(current.State) != StateDeleted && decision.Next.State == StateDeleted) {
		// The restore lifts the community's hold: a delivery held on the
		// subject (a pause-held Create the pause's lift re-keyed onto it) is
		// released, read against the announced state written above. The
		// author's delete settles the same rows against the deleted state,
		// which cancels them.
		if _, err := s.deliveries.ReleaseHeldTx(ctx, tx, current.SubjectURI); err != nil {
			return nil, fmt.Errorf("release deliveries held on %s: %w", current.SubjectURI, err)
		}
	}
	if decision.Action == ActionRestore && federation.Federates(s.switchOn) {
		// After the Undo{Delete} and the catch-up Update: the replies held
		// in the thread while the post was removed.
		if err := s.flushHeldThreadTx(ctx, tx, federation.Community, current.SubjectURI, restoreRound); err != nil {
			return nil, err
		}
	}
	if beforeApplyCommitHook != nil {
		beforeApplyCommitHook()
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit announce of %s in %s: %w", current.SubjectURI, groupDID, err)
	}
	s.invalidateGroup(groupDID)
	if decision.Next.State == StateHeld && State(current.State) == StateAnnounced {
		heldSubjectCounts.Add("acceptance_deleted", 1)
		s.logger.InfoContext(ctx, "fanout: subject held, nothing announced",
			slog.String("reason", "acceptance_deleted"),
			slog.String("group", groupDID), slog.String("subject", current.SubjectURI))
	}
	if next.UnsentTransition != "" && next.UnsentTransition != current.UnsentTransition {
		s.logger.InfoContext(ctx, "fanout: Group does not federate, transition recorded unsent",
			slog.String("unsent", next.UnsentTransition),
			slog.String("group", groupDID), slog.String("subject", current.SubjectURI))
	}
	return nil, nil
}

// invalidateGroup drops groupDID's cached serving state after a committed
// announce state write.
func (s *Service) invalidateGroup(groupDID string) {
	if s.groupCache != nil {
		s.groupCache.Invalidate(groupDID)
	}
}

// beforeApplyCommitHook, when set (tests only), runs in applyTx just before
// it commits.
var beforeApplyCommitHook func()

// errAcceptanceDeferred is announce's answer when the author's PDS holds a
// newer version than the accepted CID.
var errAcceptanceDeferred = stderrors.New("acceptance deferred")

// deferAcceptanceTx records acceptedCID as waiting for its record, leaving
// the rest of the subject's state as it was, and commits. The acceptance is
// applied when the author's record at that CID is stored (storePost), and a
// later acceptance supersedes it. Nothing is retried in line.
func (s *Service) deferAcceptanceTx(ctx context.Context, tx *sql.Tx, current store.AnnounceState, acceptedCID string) error {
	current.DeferredAcceptedCID = acceptedCID
	if err := s.states.UpsertTx(ctx, tx, current); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit deferred acceptance of %s in %s: %w", current.SubjectURI, current.GroupDID, err)
	}
	s.invalidateGroup(current.GroupDID)
	s.logger.InfoContext(ctx, "fanout: the author's PDS holds a newer version than the accepted one, acceptance deferred",
		slog.String("group", current.GroupDID), slog.String("subject", current.SubjectURI),
		slog.String("accepted_cid", acceptedCID))
	return nil
}

// announce enqueues the Group's Announce of action for next on tx and bumps
// its sequence. A remote author's post, written by Tidepool from activities
// the Group stored, is announced by announceStoredInbound instead.
// announce=false means nothing may be written (the author opted out, the
// post is not in this Group, or, for a remote author's post, no stored
// activity may be announced for the accepted CID); a non-nil need means the
// persona or the record must be prepared first; errAcceptanceDeferred means
// the author's PDS holds a newer version than acceptedCID.
func (s *Service) announce(ctx context.Context, tx *sql.Tx, group *store.HostedCommunity,
	next *store.AnnounceState, action Action, acceptedCID string, prep *preparation) (bool, *need, error) {
	remote, err := store.HasStoredInboundForSubjectTx(ctx, tx, group.DID, next.SubjectURI)
	if err != nil {
		return false, nil, err
	}
	if remote {
		announced, err := s.announceStoredInbound(ctx, tx, group, next, action, acceptedCID, prep.replaying)
		return announced, nil, err
	}
	missing := &need{actorDID: next.AuthorDID}
	var record map[string]any
	if action == ActionCreate || action == ActionUpdate {
		federates, err := s.states.AuthorMayFederateTx(ctx, tx, next.AuthorDID)
		if err != nil {
			return false, nil, err
		}
		if !federates {
			s.logger.InfoContext(ctx, "fanout: author opted out, not announced",
				slog.String("group", group.DID), slog.String("subject", next.SubjectURI))
			return false, nil, nil
		}
		switch {
		case next.RecordCID == acceptedCID && len(next.Record) > 0:
			if err := json.Unmarshal(next.Record, &record); err != nil {
				return false, nil, fmt.Errorf("decode stored post %s: %w", next.SubjectURI, err)
			}
		case prep.holds(next.SubjectURI, acceptedCID) && prep.outcome == fetchedSuperseded:
			return false, nil, errAcceptanceDeferred
		case prep.holds(next.SubjectURI, acceptedCID) && prep.outcome == fetchedRecord:
			record = prep.fetched
			if len(next.Record) == 0 {
				body, err := json.Marshal(record)
				if err != nil {
					return false, nil, fmt.Errorf("encode fetched post %s: %w", next.SubjectURI, err)
				}
				next.RecordCID, next.Record = acceptedCID, body
			}
		default:
			missing.needFetch, missing.fetchURI, missing.fetchCID = true, next.SubjectURI, acceptedCID
		}
		if record != nil {
			if community, _ := record["community"].(string); community != group.DID {
				s.logger.WarnContext(ctx, "fanout: accepted post names another community, not announced",
					slog.String("group", group.DID), slog.String("subject", next.SubjectURI))
				return false, nil, nil
			}
		}
	}
	authorActorID := prep.authorActorID
	if authorActorID == "" {
		actor, err := s.apActors.GetByDID(ctx, next.AuthorDID)
		switch {
		case err == nil:
			authorActorID = actor.ActorID
		case errors.IsNotFound(err):
			missing.needActor = true
		default:
			return false, nil, fmt.Errorf("read persona of %s: %w", next.AuthorDID, err)
		}
	}
	if missing.needActor || missing.needFetch {
		return false, missing, nil
	}

	next.AnnounceSeq++
	operation := strings.ToLower(string(action))
	snapshot, err := announceSnapshot(next.SubjectURI, group.ActorID, acceptedCID, record, action == ActionUpdate)
	if err != nil {
		return false, nil, err
	}
	activity, err := s.translator.GroupAnnounce(group.ActorID, authorActorID,
		consume.ActivityID(s.userOrigin, next.SubjectURI, "group announce "+operation, next.AnnounceSeq),
		consume.PostIntent{
			Op:            operation,
			ATURI:         next.SubjectURI,
			ID:            consume.ActivityID(s.userOrigin, next.SubjectURI, "group "+operation, next.AnnounceSeq),
			CommunityAPID: group.ActorID,
			CommunityDID:  group.DID,
			Snapshot:      snapshot,
		})
	if err != nil {
		return false, nil, fmt.Errorf("translate announce of %s: %w", next.SubjectURI, err)
	}
	inboxes, err := s.followers.AcceptedInboxesTx(ctx, tx, group.DID)
	if err != nil {
		return false, nil, err
	}
	if err := s.enqueuer.EnqueueGroupAnnounce(ctx, tx, group.DID, group.ActorID, next.AuthorDID, activity, inboxes); err != nil {
		return false, nil, err
	}
	if err := recordAnnouncedObject(next, action, activity.Payload); err != nil {
		return false, nil, err
	}
	switch action {
	case ActionCreate:
		next.OutboxItem = activity.Payload
	case ActionUpdate:
		item, err := s.editedOutboxItem(group.ActorID, authorActorID, next, snapshot)
		if err != nil {
			return false, nil, err
		}
		next.OutboxItem = item
	}
	return true, nil, nil
}

// recordAnnouncedObject sets next.AnnouncedObject to the inner object (Page
// or Note) of a Create or Update announce, the document GET /ap/object
// serves for the subject at its last announced version. A Delete leaves it
// to the caller, which clears it once the subject is deleted.
func recordAnnouncedObject(next *store.AnnounceState, action Action, announce json.RawMessage) error {
	if action != ActionCreate && action != ActionUpdate {
		return nil
	}
	var envelope struct {
		Object struct {
			Object json.RawMessage `json:"object"`
		} `json:"object"`
	}
	if err := json.Unmarshal(announce, &envelope); err != nil {
		return fmt.Errorf("decode announce of %s: %w", next.SubjectURI, err)
	}
	if len(envelope.Object.Object) == 0 || envelope.Object.Object[0] != '{' {
		return fmt.Errorf("announce of %s embeds no object document", next.SubjectURI)
	}
	next.AnnouncedObject = envelope.Object.Object
	return nil
}

// editedOutboxItem rebuilds the subject's outbox Announce{Create} with the
// content of an announced Update, keeping the ids of the Create the followers
// were sent, so a peer backfilling from the outbox gets the accepted edit.
func (s *Service) editedOutboxItem(groupActorID, authorActorID string, next *store.AnnounceState,
	snapshot []byte) (json.RawMessage, error) {
	announceID := consume.ActivityID(s.userOrigin, next.SubjectURI, "group announce create", next.AnnounceSeq)
	createID := consume.ActivityID(s.userOrigin, next.SubjectURI, "group create", next.AnnounceSeq)
	if len(next.OutboxItem) > 0 {
		var delivered struct {
			ID     string `json:"id"`
			Object struct {
				ID string `json:"id"`
			} `json:"object"`
		}
		if err := json.Unmarshal(next.OutboxItem, &delivered); err != nil {
			return nil, fmt.Errorf("decode outbox item of %s: %w", next.SubjectURI, err)
		}
		if delivered.ID != "" && delivered.Object.ID != "" {
			announceID, createID = delivered.ID, delivered.Object.ID
		}
	}
	item, err := s.translator.GroupAnnounce(groupActorID, authorActorID, announceID, consume.PostIntent{
		Op:            "create",
		ATURI:         next.SubjectURI,
		ID:            createID,
		CommunityAPID: groupActorID,
		CommunityDID:  next.GroupDID,
		Snapshot:      snapshot,
	})
	if err != nil {
		return nil, fmt.Errorf("rebuild outbox item of %s: %w", next.SubjectURI, err)
	}
	return item.Payload, nil
}

// announceSnapshot is the translator snapshot of a post: its at-uri and
// Group, plus the record at cid for a Create or Update.
func announceSnapshot(subjectURI, groupActorID, cid string, record map[string]any, edited bool) ([]byte, error) {
	fields := map[string]any{
		"atUri":         subjectURI,
		"collection":    consume.CollectionPostV2,
		"communityApId": groupActorID,
	}
	if record != nil {
		fields["cid"] = cid
		fields["record"] = record
	}
	if edited {
		// The Update's `updated` is when it is announced.
		fields[apobject.SnapshotEditedKey] = true
		fields["timeUs"] = time.Now().UnixMicro()
	}
	snapshot, err := json.Marshal(fields)
	if err != nil {
		return nil, fmt.Errorf("snapshot %s: %w", subjectURI, err)
	}
	return snapshot, nil
}

// authorOf is the DID whose repo holds the record at uri.
func authorOf(uri string) (string, error) {
	parsed, err := syntax.ParseATURI(uri)
	if err != nil {
		return "", fmt.Errorf("%w: subject %s is not an at-uri", consume.ErrPermanentEvent, strconv.Quote(uri))
	}
	did, err := parsed.Authority().AsDID()
	if err != nil {
		return "", fmt.Errorf("%w: subject %s is not in a DID repo", consume.ErrPermanentEvent, strconv.Quote(uri))
	}
	return did.String(), nil
}

var _ consume.HostedPostHandler = (*Service)(nil)
