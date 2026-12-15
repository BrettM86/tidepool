package ingest

import (
	"bytes"
	"context"
	"crypto/rsa"
	"crypto/sha256"
	"database/sql"
	"encoding/base32"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bluesky-social/indigo/atproto/atcrypto"
	"github.com/go-chi/chi/v5"
	"github.com/stretchr/testify/require"

	"tidepool/internal/accept"
	"tidepool/internal/ap"
	"tidepool/internal/echo"
	"tidepool/internal/hostgate"
	"tidepool/internal/identity"
	"tidepool/internal/linkpreview"
	"tidepool/internal/materialize"
	"tidepool/internal/repo"
	"tidepool/internal/store"
	"tidepool/internal/testutil"
)

// Fixture ids (internal/ap/testdata, captured off live Lemmy).
const (
	groupID     = "https://lemmy.world/c/technology"
	personID    = "https://lemmy.world/u/LeftLeaningFreedomFighters"
	pageID      = "https://lemmy.world/post/49131386"
	noteID      = "https://lemmy.zip/comment/27485395"
	noteAuthor  = "https://lemmy.zip/u/tixooo"
	parentNote  = "https://sh.itjust.works/comment/26248018"
	parentActor = "https://sh.itjust.works/u/DemandtheOxfordComma"

	bridgeHost     = "bridge.test"
	testServiceDID = "did:web:bridge.test"
	testAdminToken = "test-admin-token"
)

// testKEK seals test signing keys.
var testKEK = []byte("0123456789abcdef0123456789abcdef")

// pngBytes is a valid 1x1 transparent PNG (blob fetches).
var pngBytes = []byte{
	0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, 0x00, 0x00, 0x00, 0x0d,
	0x49, 0x48, 0x44, 0x52, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01,
	0x08, 0x06, 0x00, 0x00, 0x00, 0x1f, 0x15, 0xc4, 0x89, 0x00, 0x00, 0x00,
	0x0d, 0x49, 0x44, 0x41, 0x54, 0x78, 0x9c, 0x62, 0x00, 0x01, 0x00, 0x00,
	0x05, 0x00, 0x01, 0x0d, 0x0a, 0x2d, 0xb4, 0x00, 0x00, 0x00, 0x00, 0x49,
	0x45, 0x4e, 0x44, 0xae, 0x42, 0x60, 0x82,
}

var jpegBytes = []byte{0xff, 0xd8, 0xff, 0xe0, 0x00, 0x10, 0x4a, 0x46, 0x49, 0x46, 0x00, 0xff, 0xd9}

// rewriteTransport routes every outbound request to the local fixture
// server, preserving the original URL via the Host header (same trick as
// the materialize tests): fixture JSON keeps its real fediverse ids while
// tests never touch the network.
type rewriteTransport struct{ target string }

func (rt rewriteTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	clone := req.Clone(req.Context())
	clone.Host = req.URL.Host
	clone.URL.Scheme = "http"
	clone.URL.Host = rt.target
	return http.DefaultTransport.RoundTrip(clone)
}

// fakeMinter mints deterministic local identities (no PLC directory).
type fakeMinter struct {
	custodian *identity.Custodian
	mu        sync.Mutex
	mints     int
}

func (f *fakeMinter) MintActor(_ context.Context, req identity.MintRequest) (*identity.Identity, error) {
	f.mu.Lock()
	f.mints++
	f.mu.Unlock()
	key, err := atcrypto.GeneratePrivateKeyK256()
	if err != nil {
		return nil, err
	}
	pub, err := key.PublicKey()
	if err != nil {
		return nil, err
	}
	sum := sha256.Sum256([]byte(req.PreferredUsername + "@" + req.Instance))
	did := "did:plc:" + strings.ToLower(base32.StdEncoding.EncodeToString(sum[:]))[:24]
	sealed, err := f.custodian.EncryptActorKey(did, key)
	if err != nil {
		return nil, err
	}
	// Underscores become dashes, as the real minter's label normalization
	// does: an atproto handle label cannot hold '_', and preferredUsername
	// often does.
	handle := strings.ReplaceAll(strings.ToLower(req.PreferredUsername), "_", "-") + "." +
		strings.ReplaceAll(req.Instance, ".", "-") + "." + bridgeHost
	return &identity.Identity{
		DID: did, Handle: handle, DIDKey: pub.DIDKey(), SigningKeyEncrypted: sealed,
	}, nil
}

// testDIDFor mirrors fakeMinter's derivation for assertions.
func testDIDFor(username, instance string) string {
	sum := sha256.Sum256([]byte(username + "@" + instance))
	return "did:plc:" + strings.ToLower(base32.StdEncoding.EncodeToString(sum[:]))[:24]
}

// remoteActor is a fake fediverse actor that can sign deliveries to the
// bridge's inbox.
type remoteActor struct {
	id  string
	key *rsa.PrivateKey
}

func (a *remoteActor) signer() *ap.Signer { return ap.NewSigner(a.id+"#main-key", a.key) }

// recordingBackfill captures follow-accepted triggers.
type recordingBackfill struct {
	mu       sync.Mutex
	triggers []string
	retried  []string
	// backlog is what UnfinishedBacklog answers. A test sets it.
	backlog int
}

func (r *recordingBackfill) TriggerAsync(c *store.Community, _ bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.triggers = append(r.triggers, c.APGroupID)
}

func (r *recordingBackfill) RetryUnfinished(c *store.Community) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.retried = append(r.retried, c.APGroupID)
}

func (r *recordingBackfill) UnfinishedBacklog([]*store.Community) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.backlog
}

func (r *recordingBackfill) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.triggers)
}

// recordingVotes captures vote-aggregator hand-offs.
type recordingVotes struct {
	mu        sync.Mutex
	applied   []string
	retracted []string
	// appliedIn is the communityIRI each ApplyVote was handed, in order.
	appliedIn []string
	// delegate, when set, receives the hand-off after it is recorded: the echo
	// tests need the REAL aggregator behind the dispatcher, because the
	// aggregator-level voter guard is a different guard from the classifier and
	// only vote_events can tell them apart.
	delegate VoteAggregator
}

func (v *recordingVotes) ApplyVote(ctx context.Context, vote *ap.Object, communityIRI string) error {
	v.mu.Lock()
	v.applied = append(v.applied, vote.Type+" "+refID(vote.Object))
	v.appliedIn = append(v.appliedIn, communityIRI)
	delegate := v.delegate
	v.mu.Unlock()
	if delegate != nil {
		return delegate.ApplyVote(ctx, vote, communityIRI)
	}
	return nil
}

func (v *recordingVotes) RetractVote(ctx context.Context, vote *ap.Object, communityIRI string) error {
	v.mu.Lock()
	v.retracted = append(v.retracted, vote.Type+" "+refID(vote.Object))
	delegate := v.delegate
	v.mu.Unlock()
	if delegate != nil {
		return delegate.RetractVote(ctx, vote, communityIRI)
	}
	return nil
}

func (v *recordingVotes) ApplyDirectVote(ctx context.Context, vote *ap.Object, groupActorID string,
	counted func(context.Context, *sql.Tx) error) error {
	v.mu.Lock()
	v.applied = append(v.applied, vote.Type+" "+refID(vote.Object))
	v.appliedIn = append(v.appliedIn, groupActorID)
	delegate := v.delegate
	v.mu.Unlock()
	if delegate != nil {
		return delegate.ApplyDirectVote(ctx, vote, groupActorID, counted)
	}
	return nil
}

func (v *recordingVotes) RetractDirectVote(ctx context.Context, vote *ap.Object, groupActorID string,
	retracted func(context.Context, *sql.Tx) error) error {
	v.mu.Lock()
	v.retracted = append(v.retracted, vote.Type+" "+refID(vote.Object))
	delegate := v.delegate
	v.mu.Unlock()
	if delegate != nil {
		return delegate.RetractDirectVote(ctx, vote, groupActorID, retracted)
	}
	return nil
}

type harness struct {
	t *testing.T

	// db and custodian are the raw seams the outbound half of the echo
	// acceptance test needs (it wires the real enqueuer/worker against this
	// same database and unseals the personas' AP keys).
	db        *sql.DB
	custodian *identity.Custodian
	// classifier is the harness's echo classifier over the real stores. It is
	// kept so a rebuilt dispatcher keeps the SAME guard: echo suppression is
	// mandatory, and a swap that quietly dropped it would disable it for the
	// swapped test only.
	classifier EchoClassifier
	// logs captures the dispatcher's own log output, so a test can assert that
	// a drop was INTENTIONAL — an incidental drop and a deliberate one are
	// indistinguishable from state alone.
	logs *syncBuffer

	router      chi.Router
	queue       *Queue
	handler     *Handler
	inbox       *Inbox
	admin       *Admin
	client      *ap.Client
	mat         *materialize.Materializer
	manager     *repo.Manager
	minter      *fakeMinter
	service     *ap.ServiceActor
	objects     store.APObjects
	actors      store.BridgedActors
	communities store.Communities
	tombstones  store.Tombstones
	events      store.InboxEvents
	backfills   *recordingBackfill
	votes       *recordingVotes

	// materializerOptions built mat, for a rig that swaps one dependency.
	materializerOptions materialize.Options
	// repoOptions built manager; a second manager over the same byte store
	// passes them too.
	repoOptions []repo.Option
	// blobBucket is the test bucket of an s3-mode harness (nil in postgres
	// mode), as testutil.BlobsHoldingBytes takes it.
	blobBucket *testutil.S3Bucket

	mux      *http.ServeMux
	fixtures *httptest.Server
	mu       sync.Mutex
	served   map[string][]byte
	hits     map[string]int
	onFetch  map[string]func() // runs inside a GET of the path, outside mu
	// statuses, when set for a path, is the status a GET of it answers
	// (with its served body, if any) instead of 200 (serveStatus).
	statuses map[string]int
	inboxLog [][]byte // POSTs captured at the fake Lemmy shared inbox
	// inboxURLs is the https://host/path each inboxLog entry was POSTed to.
	inboxURLs []string
	// inboxHeaders are the request headers of each inboxLog entry.
	inboxHeaders []http.Header
	// onInbox, when set, runs inside every POST to a captured shared inbox
	// with its body, outside mu and before the answer.
	onInbox func(body []byte)
	// handlerExtras, when set, adjusts the HandlerOptions rebuildDispatch
	// builds (the hosted-Group follow wiring sets its fields through it).
	handlerExtras func(*HandlerOptions)
}

// serviceRSAKey is generated once: the bridge service actor's key is not
// under test and RSA keygen is the slowest part of harness setup.
var (
	serviceRSAKey     *rsa.PrivateKey
	serviceRSAKeyOnce sync.Once
)

func testServiceActor(t *testing.T) *ap.ServiceActor {
	t.Helper()
	serviceRSAKeyOnce.Do(func() {
		key, err := ap.GenerateRSAKey()
		require.NoError(t, err)
		serviceRSAKey = key
	})
	return &ap.ServiceActor{
		ID:       "https://" + bridgeHost + "/actor",
		Hostname: bridgeHost,
		Key:      serviceRSAKey,
	}
}

// harnessOption adjusts the bridge's service actor before the harness wires
// the client, inbox and admin that sign with it.
type harnessOption func(*ap.ServiceActor)

// withBridgeScheme replaces the service actor with the one production's
// ap.LoadOrCreateServiceActor (service_actor.go:76-128) builds for the
// harness hostname under scheme (config BRIDGE_SCHEME). The key store hands
// back the harness's key, so only the ids LoadOrCreateServiceActor derives
// change.
func withBridgeScheme(t *testing.T, scheme string) harnessOption {
	return func(service *ap.ServiceActor) {
		pemBytes, err := ap.EncodePrivateKeyPEM(service.Key)
		require.NoError(t, err)
		loaded, err := ap.LoadOrCreateServiceActor(context.Background(),
			fixedServiceKeys{keyMaterial: pemBytes}, service.Hostname, scheme)
		require.NoError(t, err)
		*service = *loaded
	}
}

// fixedServiceKeys is a store.ServiceKeys that always holds one key.
type fixedServiceKeys struct{ keyMaterial []byte }

// Create is never reached (Get always finds the key); it returns the held key.
func (k fixedServiceKeys) Create(ctx context.Context, name string, _ []byte) (*store.ServiceKey, error) {
	return k.Get(ctx, name)
}

func (k fixedServiceKeys) Get(_ context.Context, name string) (*store.ServiceKey, error) {
	return &store.ServiceKey{Name: name, KeyMaterial: k.keyMaterial}, nil
}

func newHarness(t *testing.T, options ...harnessOption) *harness {
	t.Helper()
	return newHarnessWithRepoOptions(t, nil, options...)
}

// newHarnessWithRepoOptions is newHarness with repoOptions passed to the
// harness's repo manager (kept in h.repoOptions for a second manager).
func newHarnessWithRepoOptions(t *testing.T, repoOptions []repo.Option, options ...harnessOption) *harness {
	t.Helper()
	database := testutil.DB(t)
	testutil.Truncate(t, database,
		"ap_objects", "bridged_actors", "communities", "inbox_events",
		"ap_tombstones", "blocks", "repo_state", "firehose_events", "blobs",
		// The outbound half (echo acceptance test): a leftover activity or
		// persona from an earlier test or run would make an echo look like
		// someone else's.
		"outbound_deliveries", "outbound_activities", "outbound_objects",
		"outbound_votes", "ap_actors", "vote_events", "vote_aggregates",
		// Consumer + engine state, for the tests that drive a real Jetstream
		// commit through the acceptance engine. The rev gate is the one that
		// bites: a leftover jetstream_record_revs row makes the SECOND test to
		// use a given rev skip its own fixture as already-applied, and the
		// failure surfaces as a missing acceptance record rather than as
		// anything about revs.
		"jetstream_record_revs", "jetstream_dead_letters", "consumer_cursors",
		"admissions", "federation_prefs",
		// The moderation state the bridge owns (migration 025). It MUST be
		// cleared: the moderation fixtures' at-uris are package-level constants,
		// so a lock left by one run refuses the next run's comment before the
		// test that locks it has run — green first, red second, which a single CI
		// run never sees.
		"object_moderation",
		// Bans (migration 027) are the same trap one turn worse. The moderation
		// fixtures' community and author DIDs are package constants, so a
		// standing ban refuses the NEXT test's post at admission — and because
		// nothing here truncated it, a row survived across `go test`
		// invocations, poisoning tests that run BEFORE the ban tests as well as
		// after. The failure reads as "my post was not accepted", which names
		// neither bans nor the test that left one.
		"community_bans",
		// Nodeinfo discovery results (migration 042): a cached software name
		// or failure left by one test would decide the next test's fetches.
		"instances",
		// Blob withholds (migration 047): the blobs table is cleared above, so a
		// withhold row left by one test would refuse the next test's image of
		// the same bytes (fixture images are deterministic, so their CIDs are).
		"blob_withholds",
		// Coves labels (migration 052): a standing community !takedown left by
		// one test would refuse the next test's subscribe of the same
		// deterministic community DID.
		"coves_labels", "coves_label_cursor")
	// Community removal suppressions (migration 060).
	testutil.TruncateIfExists(t, database, "community_removal_suppressions")
	// Deferred backfill items (migration 066) have no foreign key, so nothing
	// cascades into them.
	testutil.TruncateIfExists(t, database, "backfill_deferred_items")
	// The blob reference index (migration 070): the repos above are cleared,
	// so a reference left by one test would count as a live reference of the
	// next test's deterministic CID under the same deterministic DID.
	testutil.TruncateIfExists(t, database, "record_blob_refs")
	// Community id walks (migration 071): a walk left by one test would make
	// the next test's host of the same name resume or skip it.
	testutil.TruncateIfExists(t, database, "instance_id_walks", "instance_id_walk_communities")
	// Community origin stats (migration 117) have no foreign key, so nothing
	// cascades into them.
	testutil.TruncateIfExists(t, database, "community_origin_stats")

	custodian, err := identity.NewCustodian(testKEK)
	require.NoError(t, err)
	actors := store.NewBridgedActors(database)
	objects := store.NewAPObjects(database)
	communities := store.NewCommunities(database)
	tombstones := store.NewTombstones(database)
	events := store.NewInboxEvents(database)
	manager, err := repo.NewManager(database, identity.NewActorKeys(actors, custodian), nil, repoOptions...)
	require.NoError(t, err)

	h := &harness{
		t:           t,
		repoOptions: repoOptions,
		db:          database,
		custodian:   custodian,
		objects:     objects,
		actors:      actors,
		communities: communities,
		tombstones:  tombstones,
		events:      events,
		manager:     manager,
		served:      map[string][]byte{},
		hits:        map[string]int{},
		onFetch:     map[string]func(){},
		statuses:    map[string]int{},
	}
	h.mux = http.NewServeMux()
	h.fixtures = httptest.NewServer(h.mux)
	t.Cleanup(h.fixtures.Close)

	// The fake Lemmy shared inbox: captures the bridge's outbound
	// deliveries (Follow, Undo{Follow}). Mbin's shared inbox is /f/inbox
	// (mbin config/mbin_routes/activity_pub.yaml:45-48), captured the same
	// way; inboxURLs records which inbox each capture reached.
	h.captureInboxAt("/inbox")
	h.captureInboxAt("/f/inbox")
	h.mux.HandleFunc("/pictrs/image/", func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, ".jpeg") || strings.HasSuffix(r.URL.Path, ".jpg") {
			w.Header().Set("Content-Type", "image/jpeg")
			_, _ = w.Write(jpegBytes)
			return
		}
		w.Header().Set("Content-Type", "image/png")
		_, _ = w.Write(pngBytes)
	})

	h.service = testServiceActor(t)
	for _, option := range options {
		option(h.service)
	}
	h.client = h.newClient(nil)

	h.minter = &fakeMinter{custodian: custodian}
	h.materializerOptions = materialize.Options{
		Fetcher:     h.client,
		Objects:     objects,
		Actors:      actors,
		Communities: communities,
		Repos:       manager,
		Minter:      h.minter,
		// Wired because PRODUCTION wires it: without it restorePin's entire
		// bridge-origin branch takes the outbound == nil warn-and-refuse path,
		// so the origin dispatch, the tombstone refusal and the empty-CID
		// refusal are all dead code in every ingest test — passing by never
		// running.
		OutboundObjects: store.NewOutboundObjects(database),
		// Same rule, same reason (main.go passes *accept.Admissions here): with
		// a nil ledger restorePin silently takes its LastCID FALLBACK, so the
		// primary source is never exercised and a restore pins whatever was last
		// federated — which is the pre-removal version exactly when an author
		// edited while removed.
		Ledger:           accept.NewAdmissions(database),
		ServiceDID:       testServiceDID,
		StrictValidation: true,
		Instances:        store.NewInstances(database),
		// Nodeinfo discovery goes to the fixture server like every other
		// outbound request, never the network.
		NodeInfoClient: &http.Client{Transport: rewriteTransport{target: h.fixtures.Listener.Addr().String()}},
		UserAgent:      "tidepool-test/1.0",
	}
	h.mat, err = materialize.New(h.materializerOptions)
	require.NoError(t, err)

	h.backfills = &recordingBackfill{}
	h.votes = &recordingVotes{}
	h.logs = &syncBuffer{}
	// The echo classifier reads the same database the outbound half writes:
	// what the bridge sent is what must not come back in.
	classifier, err := echo.New(echo.Options{
		Objects:         objects,
		OutboundObjects: store.NewOutboundObjects(database),
		Activities:      store.NewOutboundActivities(database),
		Actors:          store.NewAPActors(database),
	})
	require.NoError(t, err)
	h.classifier = classifier
	h.handler, err = NewHandler(HandlerOptions{
		Materializer:   h.mat,
		Fetcher:        h.client,
		Objects:        objects,
		Actors:         actors,
		Communities:    communities,
		Tombstones:     tombstones,
		Records:        manager,
		Votes:          h.votes,
		Backfill:       h.backfills,
		Instances:      store.NewInstances(database),
		Echo:           classifier,
		ServiceActorID: h.service.ID,
		Logger: slog.New(slog.NewTextHandler(h.logs,
			&slog.HandlerOptions{Level: slog.LevelDebug})),
	})
	require.NoError(t, err)

	h.queue, err = NewQueue(QueueOptions{
		Events:      events,
		Processor:   h.handler,
		Workers:     1,
		MaxAttempts: 3,
		Lease:       time.Minute,
		// Captured for the same reason the handler's is: a SKIP reason is not
		// stored on the event row (the queue logs it and marks the event
		// processed), so this log line is the only place the bridge says WHY it
		// decided to do nothing — and "did nothing for reason X" versus "did
		// nothing for reason Y" is a distinction some behaviours are made of.
		Logger: slog.New(slog.NewTextHandler(h.logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
	})
	require.NoError(t, err)

	h.inbox, err = NewInbox(h.inboxOptions())
	require.NoError(t, err)

	h.admin, err = NewAdmin(h.adminOptions())
	require.NoError(t, err)

	h.rebuildRouter()
	return h
}

// newClient builds the harness's ap client against the fixture server; gate,
// when set, is the per-host gate the client takes its turns from.
func (h *harness) newClient(gate *hostgate.Gate) *ap.Client {
	return ap.NewClient(ap.ClientOptions{
		HTTPClient:            &http.Client{Transport: rewriteTransport{target: h.fixtures.Listener.Addr().String()}},
		Signer:                h.service.Signer(),
		AllowPrivateAddresses: true,
		PerHostRPS:            100000,
		PerHostBurst:          100000,
		MaxAttempts:           1,
		Gate:                  gate,
	})
}

// useGate rebuilds the harness client over gate and the Inbox (verifier and
// tombstone-confirmation fetcher) over that client. Call it before any
// delivery.
func (h *harness) useGate(gate *hostgate.Gate) {
	h.t.Helper()
	h.client = h.newClient(gate)
	h.rebuildInbox(nil)
}

// inboxOptions is the harness's Inbox wiring, shared by newHarness and by
// rebuildInbox.
func (h *harness) inboxOptions() InboxOptions {
	return InboxOptions{
		Verifier:     ap.NewVerifier(h.client),
		Events:       h.events,
		Queue:        h.queue,
		Service:      h.service,
		Fetcher:      h.client,
		BlockedHosts: store.NewBlockedHosts(h.db),
		HostContacts: store.NewHostContacts(h.db),
	}
}

// rebuildInbox rebuilds the Inbox over the harness wiring with extras
// applied, and the router over it. Call it before any delivery.
func (h *harness) rebuildInbox(extras func(*InboxOptions)) {
	h.t.Helper()
	options := h.inboxOptions()
	if extras != nil {
		extras(&options)
	}
	inbox, err := NewInbox(options)
	require.NoError(h.t, err)
	h.inbox = inbox
	h.rebuildRouter()
}

// rebuildRouter mounts the current Inbox and Admin on a fresh router.
func (h *harness) rebuildRouter() {
	router := chi.NewRouter()
	h.inbox.Routes(router)
	h.admin.Routes(router)
	h.router = router
}

// useConcreteLinkPreviews rebuilds the materializer with the real
// linkpreview.Resolver over the fixture-rewriting transport (production wires
// one; newHarness leaves LinkPreviews nil, which disables link-thumbnail
// unfurling), then rebuilds the dispatcher and the queue drain() pumps over
// it. Call it before any delivery.
func (h *harness) useConcreteLinkPreviews() {
	h.t.Helper()
	h.materializerOptions.LinkPreviews = linkpreview.NewResolver(
		&http.Client{Transport: rewriteTransport{target: h.fixtures.Listener.Addr().String()}}, "tidepool-test/1.0")
	materializer, err := materialize.New(h.materializerOptions)
	require.NoError(h.t, err)
	h.rebuildDispatch(materializer, h.client, QueueOptions{MaxAttempts: 3})
}

// rebuildDispatch rebuilds the dispatcher over materializer and fetcher, and
// the queue drain() pumps over it with queueOptions (Events, Processor,
// Workers, Lease and Logger are filled in). Call it before any delivery.
func (h *harness) rebuildDispatch(materializer *materialize.Materializer, fetcher Fetcher, queueOptions QueueOptions) {
	h.t.Helper()
	h.mat = materializer
	handlerOptions := HandlerOptions{
		Materializer:   h.mat,
		Fetcher:        fetcher,
		Objects:        h.objects,
		Actors:         h.actors,
		Communities:    h.communities,
		Tombstones:     h.tombstones,
		Records:        h.manager,
		Votes:          h.votes,
		Backfill:       h.backfills,
		Instances:      store.NewInstances(h.db),
		Echo:           h.classifier,
		ServiceActorID: h.service.ID,
		Logger:         slog.New(slog.NewTextHandler(h.logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
	}
	if h.handlerExtras != nil {
		h.handlerExtras(&handlerOptions)
	}
	handler, err := NewHandler(handlerOptions)
	require.NoError(h.t, err)
	h.handler = handler
	queueOptions.Events = h.events
	queueOptions.Processor = handler
	queueOptions.Workers = 1
	queueOptions.Lease = time.Minute
	queueOptions.Logger = slog.New(slog.NewTextHandler(h.logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	queue, err := NewQueue(queueOptions)
	require.NoError(h.t, err)
	h.queue = queue
}

// adminOptions is the harness's Admin wiring, shared by newHarness and by
// tests that need a second Admin over the same dependencies (a cancellable
// BaseContext, say). Call it after newHarness has built the materializer,
// handler, and backfill recorder.
func (h *harness) adminOptions() AdminOptions {
	return AdminOptions{
		Token:          testAdminToken,
		BlockedHosts:   store.NewBlockedHosts(h.db),
		GroupFollowers: store.NewGroupFollowers(h.db),
		Client:         h.client,
		Materializer:   h.mat,
		Communities:    h.communities,
		Actors:         h.actors,
		Service:        h.service,
		Backfill:       h.backfills,
		Sweeper:        h.handler,
		BanReplayer:    NewBanReplayer(h.handler, h.events),
		// The outbound stores production wires (the operator purge and the
		// task-15 queue endpoints read them).
		Deliveries:    store.NewOutboundDeliveries(h.db),
		APActors:      store.NewAPActors(h.db),
		OutboundVotes: store.NewOutboundVotes(h.db),
		// A re-subscribe's Undo-to-Follow wait, shrunk from its 3s default.
		FollowAfterUndoDelay: 5 * time.Millisecond,
		// The walks report only through the log (the 202 precedes the
		// work), so their summaries land in h.logs for tests to assert.
		Logger: slog.New(slog.NewTextHandler(h.logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
	}
}

// syncBuffer is a concurrency-safe log sink: the queue worker and the harness
// goroutine both write through the handler's logger.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// captureInboxAt answers POSTs at the mux pattern (a path, or host+path)
// with 200 and captures each into inboxLog, inboxURLs and inboxHeaders.
func (h *harness) captureInboxAt(pattern string) {
	h.mux.HandleFunc("POST "+pattern, func(w http.ResponseWriter, r *http.Request) {
		body, _ := readAll(r)
		h.mu.Lock()
		h.inboxLog = append(h.inboxLog, body)
		h.inboxURLs = append(h.inboxURLs, "https://"+r.Host+r.URL.Path)
		h.inboxHeaders = append(h.inboxHeaders, r.Header.Clone())
		onInbox := h.onInbox
		h.mu.Unlock()
		if onInbox != nil {
			onInbox(body)
		}
		w.WriteHeader(http.StatusOK)
	})
}

func readAll(r *http.Request) ([]byte, error) {
	defer func() { _ = r.Body.Close() }()
	var buf bytes.Buffer
	_, err := buf.ReadFrom(r.Body)
	return buf.Bytes(), err
}

// serveJSON serves (or re-serves) body at path on any host, counting hits. A
// nil body answers 410 Gone.
func (h *harness) serveJSON(path string, body []byte) {
	h.serveJSONKey(path, body)
}

// serveJSONKey serves (or re-serves) body at the mux pattern "GET "+key,
// where key is a path or host+path; served, hits and onFetch use key.
func (h *harness) serveJSONKey(key string, body []byte) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if _, registered := h.served[key]; !registered {
		h.mux.HandleFunc("GET "+key, func(w http.ResponseWriter, r *http.Request) {
			h.mu.Lock()
			current := h.served[key]
			h.hits[key]++
			onFetch := h.onFetch[key]
			status := h.statuses[key]
			h.mu.Unlock()
			if onFetch != nil {
				onFetch()
			}
			if status != 0 {
				w.Header().Set("Content-Type", ap.ContentTypeActivityJSON)
				w.WriteHeader(status)
				_, _ = w.Write(current)
				return
			}
			if current == nil {
				w.WriteHeader(http.StatusGone)
				return
			}
			w.Header().Set("Content-Type", ap.ContentTypeActivityJSON)
			_, _ = w.Write(current)
		})
	}
	h.served[key] = body
}

// serveGone answers path with 410 Gone, the way Lemmy serves a removed or
// deleted object.
func (h *harness) serveGone(path string) {
	h.serveJSON(path, nil)
}

func (h *harness) serveObject(path string, obj map[string]any) {
	h.t.Helper()
	body, err := json.Marshal(obj)
	require.NoError(h.t, err)
	h.serveJSON(path, body)
}

func (h *harness) hitCount(path string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.hits[path]
}

// loadFixture parses a testdata fixture into a Go map for tweaking.
func loadFixture(t *testing.T, file string) map[string]any {
	t.Helper()
	body, err := os.ReadFile(filepath.Join("..", "ap", "testdata", file))
	require.NoError(t, err)
	var doc map[string]any
	require.NoError(t, json.Unmarshal(body, &doc))
	return doc
}

// urlPath extracts the path of an absolute AP id.
func urlPath(t *testing.T, id string) string {
	t.Helper()
	idx := strings.Index(id, "//")
	require.GreaterOrEqual(t, idx, 0)
	rest := id[idx+2:]
	slash := strings.IndexByte(rest, '/')
	require.Greater(t, slash, 0)
	return rest[slash:]
}

// newRemoteActor generates an RSA key for an actor, serves its document
// (synthetic or fixture-derived) with the matching public key, and returns
// the signing handle for deliveries.
func (h *harness) newRemoteActor(id string, doc map[string]any) *remoteActor {
	h.t.Helper()
	key, err := ap.GenerateRSAKey()
	require.NoError(h.t, err)
	h.serveActorDoc(id, doc, &key.PublicKey)
	return &remoteActor{id: id, key: key}
}

// serveActorDoc publishes an actor document whose publicKey is pub.
func (h *harness) serveActorDoc(id string, doc map[string]any, pub *rsa.PublicKey) {
	h.t.Helper()
	publicPEM, err := ap.EncodePublicKeyPEM(pub)
	require.NoError(h.t, err)
	doc["publicKey"] = map[string]any{
		"id":           id + "#main-key",
		"owner":        id,
		"publicKeyPem": string(publicPEM),
	}
	h.serveObject(urlPath(h.t, id), doc)
}

// person builds a minimal synthetic Person document.
func person(id, username string, extra map[string]any) map[string]any {
	doc := map[string]any{
		"type":              "Person",
		"id":                id,
		"preferredUsername": username,
		"inbox":             id + "/inbox",
		"published":         "2024-01-01T00:00:00.000000Z",
	}
	for k, v := range extra {
		doc[k] = v
	}
	return doc
}

// note builds a minimal synthetic Lemmy comment.
func note(id, author, inReplyTo, markdown, published string) map[string]any {
	return map[string]any{
		"type":         "Note",
		"id":           id,
		"attributedTo": author,
		"to":           []any{ap.PublicAudience},
		"audience":     groupID,
		"content":      "<p>" + markdown + "</p>",
		"source":       map[string]any{"content": markdown, "mediaType": "text/markdown"},
		"published":    published,
		"inReplyTo":    inReplyTo,
	}
}

// technologyGroup returns the lemmy.world group fixture as a remote actor
// (its published RSA key replaced with a locally generated one so the actor
// can sign deliveries).
func (h *harness) technologyGroup() *remoteActor {
	h.t.Helper()
	doc := loadFixture(h.t, "group_lemmy_world.json")
	return h.newRemoteActor(groupID, doc)
}

// serveLemmyWorldContent registers the standard page/person fixtures.
func (h *harness) serveLemmyWorldContent() {
	h.t.Helper()
	page, err := os.ReadFile(filepath.Join("..", "ap", "testdata", "page_lemmy_world.json"))
	require.NoError(h.t, err)
	h.serveJSON("/post/49131386", page)
	personDoc, err := os.ReadFile(filepath.Join("..", "ap", "testdata", "person_lemmy_world.json"))
	require.NoError(h.t, err)
	h.serveJSON("/u/LeftLeaningFreedomFighters", personDoc)
}

// bridgePost materializes one post under an ap id the caller owns, so the
// test controls what that id's origin path serves. serveJSON's fixture
// handlers always answer 200 and cannot be re-registered, but the
// interesting authorization cases (404, 500, a redirect) are all non-200 —
// and the announce's embedded Page is same-authority, so bridging it needs
// no fetch of the post path at all.
func (h *harness) bridgePost(group *remoteActor, slug string) string {
	h.t.Helper()
	postID := "https://lemmy.world/post/" + slug
	announce := loadFixture(h.t, "announce_create_page_lemmy_world.json")
	announce["id"] = "https://lemmy.world/activities/announce/create/" + slug
	create := announce["object"].(map[string]any)
	create["id"] = "https://lemmy.world/activities/create/" + slug
	create["object"].(map[string]any)["id"] = postID
	require.Equal(h.t, http.StatusAccepted, h.deliver(group, announce))
	h.drain()
	mapping, err := h.objects.GetByAPID(context.Background(), postID)
	require.NoError(h.t, err)
	require.False(h.t, mapping.IsDeleted())
	return postID
}

// deliver signs and posts an activity to the bridge inbox, returning the
// HTTP status.
func (h *harness) deliver(actor *remoteActor, activity map[string]any) int {
	h.t.Helper()
	return h.deliverTo("/inbox", actor, activity)
}

func (h *harness) deliverTo(path string, actor *remoteActor, activity map[string]any) int {
	h.t.Helper()
	return h.deliverThrough(h.router, path, actor, activity)
}

// deliverToUserInbox posts to the Coves user origin's /ap/inbox — the inbox
// every persona advertises — through the exported handler the user origin
// mounts (the harness router serves only the bridge host's paths). The
// request is addressed to the user origin's host (groupFollowOrigin), as
// production routes it.
func (h *harness) deliverToUserInbox(actor *remoteActor, activity map[string]any) int {
	h.t.Helper()
	code, err := deliverSignedAt(h.inbox.InboxHandler(), groupFollowOrigin, "/ap/inbox", actor, activity)
	require.NoError(h.t, err)
	return code
}

// deliverRawToUserInbox is deliverToUserInbox for a body the caller wrote by
// hand: body is signed and POSTed exactly as given.
func (h *harness) deliverRawToUserInbox(actor *remoteActor, body []byte) int {
	h.t.Helper()
	code, err := deliverRawSignedAt(h.inbox.InboxHandler(), groupFollowOrigin, "/ap/inbox", actor, body)
	require.NoError(h.t, err)
	return code
}

func (h *harness) deliverThrough(handler http.Handler, path string, actor *remoteActor, activity map[string]any) int {
	h.t.Helper()
	code, err := deliverSigned(handler, path, actor, activity)
	require.NoError(h.t, err)
	return code
}

// deliverSigned is deliverThrough without the test assertions, for callers
// off the test goroutine (a fake peer's httptest handler), which must not call
// require.
func deliverSigned(handler http.Handler, path string, actor *remoteActor, activity map[string]any) (int, error) {
	return deliverSignedAt(handler, "https://"+bridgeHost, path, actor, activity)
}

// deliverSignedAt is deliverSigned with the request addressed to origin
// (scheme and host) instead of the bridge host.
func deliverSignedAt(handler http.Handler, origin, path string, actor *remoteActor, activity map[string]any) (int, error) {
	body, err := json.Marshal(activity)
	if err != nil {
		return 0, err
	}
	return deliverRawSignedAt(handler, origin, path, actor, body)
}

// deliverRawSignedAt signs body as actor and POSTs those exact bytes to
// origin+path.
func deliverRawSignedAt(handler http.Handler, origin, path string, actor *remoteActor, body []byte) (int, error) {
	req := httptest.NewRequest(http.MethodPost, origin+path, bytes.NewReader(body))
	req.Header.Set("Content-Type", ap.ContentTypeActivityJSON)
	if err := actor.signer().SignRequest(req, body); err != nil {
		return 0, err
	}
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	return rec.Code, nil
}

// drain synchronously processes queued events until the queue idles.
func (h *harness) drain() {
	h.t.Helper()
	for h.queue.processNext(context.Background()) {
	}
}

// adminRequest performs an authenticated admin API call.
func (h *harness) adminRequest(method, path string, body map[string]any) *httptest.ResponseRecorder {
	h.t.Helper()
	var reader *bytes.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		require.NoError(h.t, err)
		reader = bytes.NewReader(raw)
	} else {
		reader = bytes.NewReader(nil)
	}
	req := httptest.NewRequest(method, "https://"+bridgeHost+path, reader)
	req.Header.Set("Authorization", "Bearer "+testAdminToken)
	rec := httptest.NewRecorder()
	h.router.ServeHTTP(rec, req)
	return rec
}

// subscribeTechnology drives the whole follow lifecycle with the fixture
// community: admin subscribe → Follow captured → Accept delivered →
// follow_state accepted. Returns the community's signing handle.
func (h *harness) subscribeTechnology() *remoteActor {
	h.t.Helper()
	group := h.technologyGroup()
	webfinger, err := os.ReadFile(filepath.Join("..", "ap", "testdata", "webfinger_group.json"))
	require.NoError(h.t, err)
	h.serveJSON("/.well-known/webfinger", webfinger)

	rec := h.adminRequest(http.MethodPost, "/admin/communities",
		map[string]any{"community": "!technology@lemmy.world"})
	require.Equal(h.t, http.StatusAccepted, rec.Code, rec.Body.String())

	// The bridge delivered a Follow to the fake Lemmy inbox.
	h.mu.Lock()
	require.NotEmpty(h.t, h.inboxLog, "subscribe must deliver a Follow")
	followRaw := h.inboxLog[len(h.inboxLog)-1]
	h.mu.Unlock()
	follow, err := ap.ParseObject(followRaw)
	require.NoError(h.t, err)
	require.Equal(h.t, ap.TypeFollow, follow.Type)
	require.Equal(h.t, h.service.ID, follow.Actor.ID)
	require.Equal(h.t, groupID, follow.Object.ID)
	require.True(h.t, strings.HasPrefix(follow.ID, "https://"+bridgeHost+"/activities/follow/"),
		"follow activity id %q must live under the bridge's BaseURL", follow.ID)

	// Lemmy answers with Accept{Follow}, signed by the community.
	status := h.deliver(group, map[string]any{
		"id":     "https://lemmy.world/activities/accept/follow-1",
		"type":   "Accept",
		"actor":  groupID,
		"object": map[string]any{"id": follow.ID, "type": "Follow", "actor": h.service.ID, "object": groupID},
	})
	require.Equal(h.t, http.StatusAccepted, status)
	h.drain()

	community, err := h.communities.GetByAPGroupID(context.Background(), groupID)
	require.NoError(h.t, err)
	require.Equal(h.t, store.FollowStateAccepted, community.FollowState)
	return group
}

// originOf is the scheme://host of an AP id.
func originOf(apID string) string {
	parsed, err := url.Parse(apID)
	if err != nil || parsed.Host == "" {
		return apID
	}
	return parsed.Scheme + "://" + parsed.Host
}

// subscribeCommunityURL subscribes to a SECOND community through the real admin
// path — resolve, mint, Follow, Accept — and returns its signing handle.
//
// It takes the AP URL rather than a !name@instance handle because
// resolveCommunity passes URLs straight through: the harness serves ONE
// WebFinger document, so a handle-based second subscribe would have to overwrite
// the first community's and the two would race for the same path.
//
// The Group document advertises the shared inbox the harness captures, exactly
// as the lemmy.world fixture does. Without it the bridge POSTs the Follow to a
// per-community inbox nothing answers, and the subscribe fails as a bad gateway
// — a fixture that looks like a bug in follow delivery.
//
// Options swap the synthetic Group document for a peer's own (withGroupDocument)
// or stop before the Accept so the test can deliver the peer's own
// (leaveFollowPending).
func (h *harness) subscribeCommunityURL(apGroupID, username string, options ...subscribeOption) *remoteActor {
	h.t.Helper()
	config := subscribeConfig{groupDoc: communityGroupDocument(apGroupID, username)}
	for _, option := range options {
		option(&config)
	}
	group := h.newRemoteActor(apGroupID, config.groupDoc)

	rec := h.adminRequest(http.MethodPost, "/admin/communities",
		map[string]any{"community": apGroupID})
	require.Equal(h.t, http.StatusAccepted, rec.Code, rec.Body.String())

	h.mu.Lock()
	require.NotEmpty(h.t, h.inboxLog, "subscribe must deliver a Follow")
	followRaw := h.inboxLog[len(h.inboxLog)-1]
	h.mu.Unlock()
	follow, err := ap.ParseObject(followRaw)
	require.NoError(h.t, err)
	require.Equal(h.t, apGroupID, follow.Object.ID, "the Follow must name THIS community")
	if config.pendingFollowID != nil {
		*config.pendingFollowID = follow.ID
		community, err := h.communities.GetByAPGroupID(context.Background(), apGroupID)
		require.NoError(h.t, err)
		require.Equal(h.t, store.FollowStatePending, community.FollowState)
		return group
	}

	status := h.deliver(group, map[string]any{
		"id":     apGroupID + "/activities/accept/follow-1",
		"type":   "Accept",
		"actor":  apGroupID,
		"object": map[string]any{"id": follow.ID, "type": "Follow", "actor": h.service.ID, "object": apGroupID},
	})
	require.Equal(h.t, http.StatusAccepted, status)
	h.drain()

	community, err := h.communities.GetByAPGroupID(context.Background(), apGroupID)
	require.NoError(h.t, err)
	require.Equal(h.t, store.FollowStateAccepted, community.FollowState)
	require.NotEmpty(h.t, community.DID, "a subscribed community holds a minted repo")
	return group
}

// subscribeConfig is what subscribeCommunityURL's options set.
type subscribeConfig struct {
	// groupDoc is the Group document served at the community IRI. Its
	// publicKey is replaced with the harness-generated one.
	groupDoc map[string]any
	// pendingFollowID, when set, receives the Follow's id and the subscribe
	// stops before any Accept, leaving follow_state pending.
	pendingFollowID *string
}

type subscribeOption func(*subscribeConfig)

// withGroupDocument serves doc (a peer fixture) as the community's Group
// document instead of the synthetic one. doc must advertise a sharedInbox the
// harness captures (any host's /inbox).
func withGroupDocument(doc map[string]any) subscribeOption {
	return func(c *subscribeConfig) { c.groupDoc = doc }
}

// leaveFollowPending stops the subscribe after the Follow, storing its id in
// *followID, so the test delivers the peer's own Accept.
func leaveFollowPending(followID *string) subscribeOption {
	return func(c *subscribeConfig) { c.pendingFollowID = followID }
}

// serveCommunityGroup serves the Group document subscribeCommunityURL
// subscribes to by default, and returns its signing handle.
func (h *harness) serveCommunityGroup(apGroupID, username string) *remoteActor {
	h.t.Helper()
	return h.newRemoteActor(apGroupID, communityGroupDocument(apGroupID, username))
}

// communityGroupDocument is the synthetic Group document of a community.
func communityGroupDocument(apGroupID, username string) map[string]any {
	return map[string]any{
		"type":              "Group",
		"id":                apGroupID,
		"preferredUsername": username,
		"inbox":             apGroupID + "/inbox",
		// The shared inbox is derived from the community's OWN host, so
		// co-hosted communities share one (which is what makes ordering_key
		// rather than target_inbox the thing that carries scope) while
		// communities on different instances do not (which is what makes a
		// fan-out across instances expressible at all).
		"endpoints": map[string]any{"sharedInbox": originOf(apGroupID) + "/inbox"},
		"published": "2024-01-01T00:00:00.000000Z",
	}
}

// firehoseOpCount counts firehose ops (any action, any repo) in collection.
func (h *harness) firehoseOpCount(collection string) int {
	h.t.Helper()
	count := 0
	for _, path := range h.firehoseOps() {
		if strings.HasPrefix(path, collection+"/") {
			count++
		}
	}
	return count
}

// firehoseOps flattens all firehose event op paths.
func (h *harness) firehoseOps() []string {
	h.t.Helper()
	events, err := h.manager.ListEvents(context.Background(), 0, 1000)
	require.NoError(h.t, err)
	var paths []string
	for _, evt := range events {
		for _, op := range evt.Ops {
			paths = append(paths, op.Path)
		}
	}
	return paths
}

// iriKey is the host+path key of a full IRI (scheme ignored); the mux
// matches it as a host pattern, which beats any path-only pattern. IRIs the
// mux would misroute fail the test: ServeMux strips the port from r.Host,
// ignores the query and fragment, treats a trailing slash as a subtree and
// "{" as a wildcard.
func (h *harness) iriKey(iri string) string {
	h.t.Helper()
	parsed, err := url.Parse(iri)
	if err != nil || parsed.Host == "" || parsed.Path == "" {
		h.t.Fatalf("harness IRI %q needs a host and a path (err: %v)", iri, err)
	}
	if parsed.Port() != "" || parsed.RawQuery != "" || parsed.Fragment != "" ||
		strings.HasSuffix(parsed.Path, "/") || strings.ContainsAny(parsed.Path, "{}") {
		h.t.Fatalf("harness IRI %q must have no port, query, fragment, trailing slash or braces", iri)
	}
	return parsed.Host + parsed.Path
}

// serveJSONIRI serves (or re-serves) body at the full IRI only.
func (h *harness) serveJSONIRI(iri string, body []byte) {
	h.t.Helper()
	h.serveJSONKey(h.iriKey(iri), body)
}

func (h *harness) serveObjectIRI(iri string, obj map[string]any) {
	h.t.Helper()
	body, err := json.Marshal(obj)
	require.NoError(h.t, err)
	h.serveJSONIRI(iri, body)
}

// hitCountIRI is how many GETs the full IRI has answered.
func (h *harness) hitCountIRI(iri string) int {
	h.t.Helper()
	return h.hitCount(h.iriKey(iri))
}
