//go:build e2e

// Package e2e drives the docker-compose.e2e.yml stack end to end: a real
// Lemmy (debug build, plain-HTTP federation) federating with Tidepool, a
// real did:plc directory backing DID minting, a real reference PDS
// (ghcr.io/bluesky-social/pds) hosting a natively-registered test account, a
// the relay production runs (indigo cmd/relay, e2e/relay/Dockerfile)
// crawling BOTH repo hosts — the bridge and that PDS — with DID resolution
// against the local PLC and per-commit validation, and a real Jetstream decoding the RELAY's firehose — every
// event the suite consumes has therefore survived relay validation.
//
// The reference PDS is the one repo host in the stack this repo did not
// write (see native_pds_test.go): without it, every commit the suite
// validates was produced and consumed by a single reading of the atproto
// spec, and a misreading shared by both ends is invisible.
//
// Coves-style: E2E tests test REAL infrastructure, not mocks. Run them with
// `make e2e` (compose up --build → wait for health → go test -tags e2e,nodynamic →
// compose down -v), or against an already-running stack with
// `go test -tags e2e,nodynamic ./tests/e2e/...`.
//
// Everything here is LOCAL-ONLY: the stack never touches plc.directory,
// public relays, or public Lemmy instances.
package e2e

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"database/sql"
	"encoding/base32"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	comatproto "github.com/bluesky-social/indigo/api/atproto"
	"github.com/bluesky-social/indigo/atproto/atdata"
	"github.com/bluesky-social/indigo/atproto/lexicon"
	"github.com/bluesky-social/indigo/atproto/syntax"
	indigoevents "github.com/bluesky-social/indigo/events"
	"github.com/gorilla/websocket"
	"github.com/ipfs/go-cid"
	_ "github.com/lib/pq"
	"github.com/miekg/dns"
	"github.com/multiformats/go-multihash"

	"tidepool/internal/identity"
	"tidepool/internal/store"
	"tidepool/lexicons"
)

// ── Configuration ──────────────────────────────────────────────────────────

// envOr reads an env var with a default (the docker-compose.e2e.yml host
// ports).
func envOr(name, fallback string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return fallback
}

func tidepoolURL() string { return envOr("TIDEPOOL_E2E_URL", "http://localhost:8092") }
func lemmyURL() string    { return envOr("LEMMY_E2E_URL", "http://localhost:8541") }

// lemmy10URL is the Lemmy 1.0 peer (compose service lemmy10, profile
// lemmy10) through handle-tls. LEMMY10_E2E_URL overrides the whole URL,
// LEMMY10_E2E_PORT the loopback port.
func lemmy10URL() string {
	return envOr("LEMMY10_E2E_URL", "http://localhost:"+envOr("LEMMY10_E2E_PORT", "8543"))
}

// lanePeerName is the lane's peer, named by TIDEPOOL_E2E_PEER (default
// lemmy019). TestMain has already rejected unknown names, so an error here
// is a harness bug.
func lanePeerName() string {
	name, err := selectedPeerName(os.Getenv("TIDEPOOL_E2E_PEER"))
	if err != nil {
		panic(err)
	}
	return name
}

// lanePeerURL is the host-side origin of the lane peer's HTTP API.
func lanePeerURL() string {
	switch lanePeerName() {
	case "lemmy10":
		return lemmy10URL()
	}
	if cfg, ok := httpsLanePeer(lanePeerName()); ok {
		return "https://" + cfg.loopbackAddress()
	}
	return lemmyURL()
}

// httpsPeerAddresses is where the host reaches an https lane peer through
// handle-tls (the PieFed-family peers and Mbin).
type httpsPeerAddresses interface {
	// loopbackAddress is handle-tls's published port for the peer.
	loopbackAddress() string
	// tlsAddress is the peer's host on that port, the address host-side
	// clients put in a request so SNI and Host are the peer's host.
	tlsAddress() string
}

// httpsLanePeer returns the addresses of the lane's peer when the host
// reaches it over https through handle-tls, or false for a plain-http
// (Lemmy) lane.
func httpsLanePeer(peerName string) (httpsPeerAddresses, bool) {
	if peerName == mbinLane.name {
		return &mbinLane, true
	}
	if cfg, ok := piefedLaneConfig(peerName); ok {
		return cfg, true
	}
	return nil, false
}

// laneIsLemmy reports whether the lane's peer is a Lemmy (lemmy019, lemmy10):
// plain-http peers that do not fetch the suite's body links.
func laneIsLemmy() bool {
	return strings.HasPrefix(lanePeerName(), "lemmy")
}

// fixtureURL is the URL of path (it starts with "/") on the lane's fixture
// host: https://example.com on the Lemmy lanes, for body links, which the
// Lemmy peers do not fetch, and https://fixtures.test (handle-tls file_server over e2e/fixtures/,
// serving /page, an HTML page with OpenGraph tags, and /p.png) on every other
// lane, whose peer fetches link and image URLs at runtime.
func fixtureURL(path string) string {
	if laneIsLemmy() {
		return "https://example.com" + path
	}
	return "https://fixtures.test" + path
}

// handleTLSRootCAs is the pool holding handle-tls's local CA root (copied from
// the handle-tls-ca volume), which host-side clients of an https peer origin
// (piefed.test) trust. It is nil on the Lemmy lanes, whose peers the host
// reaches over plain http.
func handleTLSRootCAs(t *testing.T) *x509.CertPool {
	t.Helper()
	if laneIsLemmy() {
		return nil
	}
	pool, err := loadHandleTLSRootCAs()
	if err != nil {
		t.Fatalf("handle-tls root CA: %v", err)
	}
	return pool
}

var (
	handleTLSRootMu   sync.Mutex
	handleTLSRootPool *x509.CertPool
)

// loadHandleTLSRootCAs reads handle-tls's root certificate out of the
// handle-tls-ca volume once it is there and returns the system roots plus it.
// A failure is not cached: the stack may still be starting.
func loadHandleTLSRootCAs() (*x509.CertPool, error) {
	handleTLSRootMu.Lock()
	defer handleTLSRootMu.Unlock()
	if handleTLSRootPool != nil {
		return handleTLSRootPool, nil
	}
	file, err := composeFilePath()
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "docker", "compose", "-f", file, "exec", "-T", "handle-tls", "cat", "/handle-tls-ca/root.crt")
	cmd.Env = composeEnv()
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	root, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("read /handle-tls-ca/root.crt from handle-tls: %w (%s)", err, strings.TrimSpace(stderr.String()))
	}
	// handle-tls's root is the only CA the lane's peer chains to, so a host
	// without a readable system pool still verifies the peer from an empty
	// pool; the system roots are a convenience, not a requirement.
	pool, err := x509.SystemCertPool()
	if err != nil {
		pool = x509.NewCertPool()
	}
	if !pool.AppendCertsFromPEM(root) {
		return nil, fmt.Errorf("handle-tls root.crt holds no PEM certificate (%d bytes)", len(root))
	}
	handleTLSRootPool = pool
	return pool, nil
}

// laneHTTPClient is the host-side HTTP client of the lane. On the https
// lanes (piefed, pylova, mbin) it trusts roots (handle-tls's CA) and
// sends a request for the peer's loopback address, or for its host on the
// published port, to handle-tls's published port with the peer's host as TLS
// server name and Host, which handle-tls and the peer's SERVER_NAME need.
func laneHTTPClient(roots *x509.CertPool, timeout time.Duration) *http.Client {
	if roots == nil {
		return &http.Client{Timeout: timeout}
	}
	cfg, ok := httpsLanePeer(lanePeerName())
	if !ok {
		// roots are loaded only off the Lemmy lanes, and every other lane's
		// peer is reached over https, so this is a harness bug.
		panic(fmt.Sprintf("lane %s has handle-tls roots but no https peer", lanePeerName()))
	}
	return peerHTTPClient(roots, timeout, cfg)
}

// peerHTTPClient is a host-side HTTP client for one https peer behind
// handle-tls: it trusts roots and sends a request for cfg's loopback address,
// or for its host on the published port, to the loopback port with cfg's host
// as TLS server name and Host. Requests for any other address go out as they
// are.
func peerHTTPClient(roots *x509.CertPool, timeout time.Duration, cfg httpsPeerAddresses) *http.Client {
	base := http.DefaultTransport.(*http.Transport).Clone()
	// No proxy: a proxied request would skip the loopback redirect below.
	base.Proxy = nil
	base.TLSClientConfig = &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}
	dialer := &net.Dialer{Timeout: 10 * time.Second}
	base.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
		if address == cfg.tlsAddress() {
			address = cfg.loopbackAddress()
		}
		return dialer.DialContext(ctx, network, address)
	}
	return &http.Client{Timeout: timeout, Transport: peerAddressTransport{base: base, config: cfg}}
}

// peerAddressTransport readdresses a request for the peer's loopback address
// to the peer's host on the same port (see laneHTTPClient).
type peerAddressTransport struct {
	base   http.RoundTripper
	config httpsPeerAddresses
}

func (transport peerAddressTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	if request.URL.Host == transport.config.loopbackAddress() {
		request = request.Clone(request.Context())
		request.URL.Host = transport.config.tlsAddress()
		request.Host = ""
	}
	return transport.base.RoundTrip(request)
}

// lemmy2URL is the second Lemmy instance (compose service lemmy2), which
// federates with lemmy and tidepool. LEMMY2_E2E_URL overrides the whole URL,
// LEMMY2_E2E_PORT the loopback port.
func lemmy2URL() string {
	return envOr("LEMMY2_E2E_URL", "http://127.0.0.1:"+envOr("LEMMY2_E2E_PORT", "8542"))
}
func relayURL() string  { return envOr("RELAY_E2E_URL", "http://localhost:2480") }
func plcE2EURL() string { return "http://127.0.0.1:" + envOr("PLC_E2E_PORT", "3012") }
func plcFixtureURL() string {
	return "http://127.0.0.1:" + envOr("PLC_FIXTURE_E2E_PORT", "3013")
}
func dnsAddress() string { return "127.0.0.1:" + envOr("TIDEPOOL_E2E_DNS_PORT", "5380") }

// dnsPublicIPv4 is the A answer the e2e Tidepool serves. It must match
// DNS_PUBLIC_IPV4 on the tidepool service in docker-compose.e2e.yml.
func dnsPublicIPv4() string { return "192.0.2.80" }
func jetstreamURL() string {
	return envOr("JETSTREAM_E2E_URL", "ws://localhost:6028")
}
func adminToken() string     { return envOr("TIDEPOOL_E2E_ADMIN_TOKEN", "e2e-admin-token") }
func relayAdminKey() string  { return envOr("RELAY_E2E_ADMIN_KEY", "e2e-relay-admin-key") }
func bridgeHostname() string { return envOr("TIDEPOOL_E2E_HOSTNAME", "tidepool") }

// stackTimeout bounds the initial wait-for-healthy loop. Container startup
// (Lemmy migrations, PLC boot) can be slow on a cold machine; `make e2e`
// already waited for compose health, so this is usually instant.
const stackTimeout = 5 * time.Minute

// eventTimeout bounds one wait for a federation → bridge firehose → relay →
// Jetstream round trip. LEMMY_TEST_FAST_FEDERATION makes Lemmy deliveries
// near-instant, but the relay hop adds real work per event — first sight of
// a DID costs the relay a PLC resolution plus handle verification, and on
// Apple Silicon the (amd64-only) relay image runs emulated — so this budget
// is deliberately looser than the pre-relay 90s.
const eventTimeout = 120 * time.Second

// burstTimeout bounds scenario 8's whole 12-post burst arriving (a single
// shared budget: the collection loop is drain-based rather than one
// eventTimeout per await).
const burstTimeout = 3 * time.Minute

// crawlTimeout bounds waiting for the bridge's startup requestCrawl to land
// in the relay's PDS registry. The announcement retries inside the bridge
// (internal/sync/crawl.go: 24 attempts × 5s interval, 10s per-attempt cap)
// because the relay validates the hostname by calling back into the bridge's
// describeServer — the budget must cover the realistic retry window (attempts
// fail near-instantly in this stack: connection-refused or the relay's fast 400)
// plus the relay's first subscribe. A stack where every attempt hangs to the
// 10s cap is broken, and failing at this deadline is then the right signal.
const crawlTimeout = 3 * time.Minute

// negativeWindow bounds the "and nothing else arrived" drain in the bounded
// NEGATIVE assertions (consent suppression, unsubscribe). Every such window
// is anchored by a positive control that already arrived — where the control
// shares the suppressed event's queue ordering key (same community) the
// suppressed event's fate was decided BEFORE the control was emitted, so
// this window is a belt on top of causality, not the proof itself.
const negativeWindow = 8 * time.Second

// profileStaleWait guarantees a bridged actor's stored profile has gone
// stale: the e2e compose sets PROFILE_REFRESH_TTL=2s (see
// docker-compose.e2e.yml — Lemmy 0.19.x never federates Update{Person} on
// bio edits, so the TTL re-fetch on the actor's next activity is the ONLY
// path by which the bridge discovers a bio marker change). The wait is
// TTL + slack over the gap between the profile-sync stamp (materialization
// time) and our observation of the materialized event on Jetstream.
const profileStaleWait = 5 * time.Second

// sweepTimeout bounds the suite-end full-firehose replay reaching its
// sentinel: the whole suite's history replays from local disk in seconds,
// plus one fresh subscribe round trip for the sentinel itself.
const sweepTimeout = 3 * time.Minute

// ── Firehose vocabulary ────────────────────────────────────────────────────

// Collections the bridge emits (task 05's materializer, task 19's flip).
const (
	colCommunityProfile = "social.coves.community.profile"
	colActorProfile     = "social.coves.actor.profile"
	// colPost is the DEPRECATED post collection: a post in the COMMUNITY's
	// repo carrying an in-record author. Nothing is created under it since
	// the author-owned flip (PLAN.md decision 20), but records written
	// before it are never migrated — Coves indexes both collections
	// indefinitely — so the suite must still tolerate it on the firehose.
	colPost = "social.coves.community.post"
	// colPostV2 is the post collection after the flip: the record lives in
	// the AUTHOR's repo and only NAMES its community.
	colPostV2 = "social.coves.community.postv2"
	// colAcceptance is the community's attestation that makes a postv2
	// visible in it; colRemoval is the moderation record that replaces it.
	// Both live in the COMMUNITY's repo at the subject digest rkey.
	colAcceptance = "social.coves.community.acceptance"
	colRemoval    = "social.coves.community.removal"
	colComment    = "social.coves.community.comment"
	// colVote is a bridged voter's own vote record, in that voter's repo.
	// Only voters who already have a repo (they authored content) get one;
	// every other Lemmy vote stays in the aggregate (PLAN.md decision 21).
	colVote = "social.coves.feed.vote"
	// colCommunityModerator is a role record (owner or moderator) in a
	// community's own repo. Tidepool never writes one; Coves writes the
	// owner's when social.coves.community.create makes a Coves-hosted
	// community, which the hosted-community scenarios do on the shared stack.
	colCommunityModerator = "social.coves.community.moderator"
	// colCommunitySubscription is a subscription record in the subscriber's
	// repo. Coves writes one when a Coves user subscribes to a community, and
	// Tidepool writes one in a remote follower's repo when that follower's
	// Follow of a hosted Group is accepted; Coves counts both.
	colCommunitySubscription = "social.coves.community.subscription"
	// colCommunityBridgedStats is the origin-count record the bridge's stats
	// writer keeps at rkey self in a bridged community's repo.
	colCommunityBridgedStats = "social.coves.community.bridgedStats"
)

// The Coves AppView's server account (coves-server-account in
// docker-compose.e2e.yml) has the instance DID as its repo. Coves writes its
// built-in feed generator records there at startup, and a Coves with hosting
// records (94f5ee2e and later) writes one hosting record per community it
// creates. Neither collection may come from any other repo.
const (
	covesServerDID      = "did:web:coves-appview.test"
	colFeedGenerator    = "social.coves.feed.generator"
	colCommunityHosting = "social.coves.community.hosting"
)

// serverAccountCollections are the collections only covesServerDID may
// write.
var serverAccountCollections = map[string]bool{
	colFeedGenerator:    true,
	colCommunityHosting: true,
}

// collectionAllowed reports whether a commit's collection may appear on the
// firehose from its repo: any expectedCollections entry, or a server
// account collection from covesServerDID.
func collectionAllowed(ev *jsEvent) bool {
	return expectedCollections[ev.Commit.Collection] ||
		(ev.Did == covesServerDID && serverAccountCollections[ev.Commit.Collection])
}

// subjectRKey derives an acceptance/removal record key from its subject's
// at-uri: unpadded lowercase base32 of the SHA-256 digest, a fixed 52
// characters.
//
// Re-derived HERE rather than called from internal/materialize on purpose.
// This suite's job is to catch a change in the production derivation, and a
// test that computed the key with the same function under test would follow
// it silently wherever it went — including into a fork with Coves, whose
// engine writes acceptance records into these same community repos. The
// golden vectors that pin the encoding itself live in
// internal/materialize/subject_rkey_test.go.
func subjectRKey(subjectURI string) string {
	digest := sha256.Sum256([]byte(subjectURI))
	return strings.ToLower(base32.StdEncoding.WithPadding(base32.NoPadding).EncodeToString(digest[:]))
}

// Event kinds, operations, and rkeys as they appear on the Jetstream wire.
// Consts, not inline strings: a typo'd operation in an await predicate would
// not fail compilation — it would burn a 90s timeout instead.
const (
	kindCommit = "commit"

	opCreate = "create"
	opUpdate = "update"
	opDelete = "delete"

	rkeySelf = "self"
)

// pendingSoftCap is the listener's early-warning threshold for the pending
// buffer (await's consumed-but-unmatched events): crossing it t.Logf's once
// as a leak signal, without failing — a busy shared stack can legitimately
// buffer plenty of foreign traffic.
const pendingSoftCap = 512

// expectedCollections is the complete set of record collections that may
// legally appear on the firehose. Anything else is a bug, and the listener
// enforces this on every consumed commit event (vetEvent). Vote records are
// legal since PLAN.md decision 21 (votes by bridged voters who have a repo);
// votes by voters without one must never become records, which the vote
// scenarios assert per subject. Community role records come from Coves
// creating a hosted community. Subscription records come from a Coves user
// subscribing to one, and from the bridge for a hosted Group's remote
// follower.
var expectedCollections = map[string]bool{
	colCommunityProfile:      true,
	colActorProfile:          true,
	colPost:                  true,
	colPostV2:                true,
	colAcceptance:            true,
	colRemoval:               true,
	colComment:               true,
	colBan:                   true,
	colVote:                  true,
	colCommunityModerator:    true,
	colCommunitySubscription: true,
	colCommunityBridgedStats: true,
}

// ── Harness ────────────────────────────────────────────────────────────────

// harness bundles the service endpoints plus a logged-in Lemmy admin.
type harness struct {
	http *http.Client
	// admin is the Lemmy 0.19 admin (setup credentials from lemmy.hjson). It
	// is nil on any other lane; only the lemmy019-only scenarios use it.
	admin *lemmyClient
	// peer is the admin account on the lane's peer (TIDEPOOL_E2E_PEER);
	// peer-parameterized scenarios talk to the peer through it.
	peer peer
	// suffix makes names unique per run so the suite can run repeatedly
	// against a long-lived stack (deterministic rkeys make true re-runs
	// idempotent, but distinct communities keep scenarios independent).
	suffix string
}

var (
	// stackOnce/stackErr record the full wait (bridge side plus the lane
	// peer); bridgeStackOnce/bridgeStackErr the bridge-side-only wait. They
	// are separate so a peer-free wait never satisfies newHarness's.
	stackOnce       sync.Once
	stackErr        error
	bridgeStackOnce sync.Once
	bridgeStackErr  error
	setupOnce       sync.Once
	setupErr        error
	adminJWT        string
	nameSerial      int
	// The second Lemmy's site setup runs once, on first use by a test.
	lemmy2SetupOnce sync.Once
	lemmy2SetupErr  error
	lemmy2AdminJWT  string
	// lemmy10AdminJWT is the Lemmy 1.0 admin's token (lemmy10 lane).
	lemmy10AdminJWT string
	nameMu          sync.Mutex
)

// parallelScenarios counts the scenarios marked with parallel that have not
// finished, so the suite-end sweep can wait for them.
var parallelScenarios sync.WaitGroup

// parallel runs a scenario beside the other parallel ones, after every serial
// scenario has finished. A scenario stays serial when it changes state the
// rest of the stack shares: it restarts or recreates tidepool, stops Lemmy,
// pauses the AppView, arms the PLC fixture, starts a handle migration run,
// bans or deactivates the shared native-alice account, or hammers Lemmy with
// concurrent requests (Lemmy answered the vote hammer 408 beside the other
// scenarios), or reads a Lemmy-wide listing that other scenarios' posts would
// push its own out of, or proves an absence with a fixed window whose control
// event does not share the suppressed event's queue (TestUnsubscribe: under
// parallel load a late emission could land after the window). Every parallel
// scenario works on its own communities,
// users and posts, and its negative windows only look at those. It may post
// as native-alice or act as the instance admin, but only on its own
// community or post: anything account-wide stays serial. Its AppView calls go
// through h.http or covesSignIn, which give it a client address of its own
// (appview_client_address.go); a client of its own would share the host's
// one AppView rate-limit budget with every scenario.
func parallel(t *testing.T) {
	t.Helper()
	parallelScenarios.Add(1)
	t.Cleanup(parallelScenarios.Done)
	t.Parallel()
}

// usedSuffixes holds every harness suffix this process has handed out.
var usedSuffixes = map[int64]bool{}

// newSuffix returns a short time-derived suffix no other harness in this
// process has, so scenarios whose harnesses start in the same instant still
// title their records apart.
func newSuffix() string {
	nameMu.Lock()
	defer nameMu.Unlock()
	value := time.Now().UnixNano() % 0xffffff
	for usedSuffixes[value] {
		value = (value + 1) % 0xffffff
	}
	usedSuffixes[value] = true
	return fmt.Sprintf("%x", value)
}

// newHarness waits for the stack once per process, logs in the lane peer's
// admin, and (once) applies the site settings the suite needs: open
// registration, no captcha, federation on, and the bridge's hosts
// allowlisted.
func newHarness(t *testing.T) *harness {
	t.Helper()

	stackOnce.Do(func() { stackErr = waitForStack(true) })
	if stackErr != nil {
		t.Fatalf("e2e stack not ready: %v (start it with `make e2e-up`)", stackErr)
	}

	h := newBareHarness(t)

	peerName := lanePeerName()
	setupOnce.Do(func() {
		switch peerName {
		case "lemmy10":
			setupErr = h.setupLemmy10Site()
		case mbinLane.name:
			setupErr = h.setupMbinSite()
		default:
			if cfg, ok := piefedLaneConfig(peerName); ok {
				setupErr = h.setupPiefedSite(cfg)
				return
			}
			setupErr = h.setupLemmySite()
		}
	})
	if setupErr != nil {
		t.Fatalf("%s site setup: %v", peerName, setupErr)
	}
	if peerName == "lemmy019" {
		h.admin = &lemmyClient{h: h, jwt: adminJWT}
	}
	h.peer = h.selectedPeer(t)
	return h
}

// newStackHarness is newHarness for tests that touch no peer: it waits once
// per process for the bridge-side stack only (tidepool, relay, reference PDS,
// Jetstream), so those tests also run on a stack started with no peer lane,
// e.g. the https compose profile. It runs no peer site setup and leaves
// h.peer and h.admin nil, so its tests must not call anything that reads
// them (uniqueName does, through h.peer.NameLimit).
func newStackHarness(t *testing.T) *harness {
	t.Helper()

	bridgeStackOnce.Do(func() { bridgeStackErr = waitForStack(false) })
	if bridgeStackErr != nil {
		t.Fatalf("e2e bridge-side stack not ready: %v (start it with `make e2e-up`, or the HTTPS bridge profile command in docs/E2E.md)", bridgeStackErr)
	}
	return newBareHarness(t)
}

// newBareHarness builds the harness fields both constructors share: the HTTP
// client and the per-run name suffix.
func newBareHarness(t *testing.T) *harness {
	t.Helper()
	return &harness{
		http:   withAppViewClientAddress(t, laneHTTPClient(handleTLSRootCAs(t), 30*time.Second)),
		suffix: newSuffix(),
	}
}

// withAppViewClientAddress returns a copy of client whose requests to the
// stack's AppView (covesAppViewURL) carry an address of their own.
func withAppViewClientAddress(t *testing.T, client *http.Client) *http.Client {
	t.Helper()
	origin, err := url.Parse(covesAppViewURL())
	if err != nil {
		t.Fatalf("covesAppViewURL %q: %v", covesAppViewURL(), err)
	}
	if !covesLoopbackHost(origin.Hostname()) || origin.Port() == "" {
		// The transport matches the AppView by loopback host and port; any
		// other URL would silently get no address of its own.
		t.Fatalf("covesAppViewURL %q: want a loopback host with an explicit port", covesAppViewURL())
	}
	wrapped := *client
	wrapped.Transport = appViewClientAddressTransport{next: client.Transport, origin: origin, address: nextAppViewClientAddress()}
	return &wrapped
}

// uniqueName mints a peer-legal name ([a-z0-9_], at most the lane peer's
// NameLimit) unique across the process and across runs. Truncating would cut
// off the unique suffix and silently collide across runs, so an over-long
// compose is fatal.
func (h *harness) uniqueName(t *testing.T, prefix string) string {
	t.Helper()
	if h.peer == nil {
		t.Fatalf("uniqueName needs a peer; use newHarness, not newStackHarness")
	}
	nameMu.Lock()
	defer nameMu.Unlock()
	nameSerial++
	name := fmt.Sprintf("%s_%s%d", prefix, h.suffix, nameSerial)
	if limit := h.peer.NameLimit(); len(name) > limit {
		t.Fatalf("uniqueName(%q) = %q exceeds %s's %d-char limit — shorten the prefix", prefix, name, h.peer.Name(), limit)
	}
	return name
}

// stackProbe is one service waitForStack polls until it answers.
type stackProbe struct {
	name  string
	check func() error
}

// waitForStack polls every service the tests talk to until healthy:
// the bridge side always, and the lane peer's API when includePeer is set
// (false for tests that touch no peer, see newStackHarness).
// Wait-for-healthy loops, not fixed sleeps: container startup time varies
// wildly between a warm laptop and cold CI.
func waitForStack(includePeer bool) error {
	deadline := time.Now().Add(stackTimeout)
	client := &http.Client{Timeout: 5 * time.Second}

	probes := []stackProbe{
		{"tidepool /healthz", func() error {
			return probeHTTP(client, tidepoolURL()+"/healthz")
		}},
	}
	if includePeer {
		probes = append(probes, stackProbe{lanePeerName() + " " + lanePeerProbePath(), func() error {
			peerClient := client
			if !laneIsLemmy() {
				roots, err := loadHandleTLSRootCAs()
				if err != nil {
					return err
				}
				peerClient = laneHTTPClient(roots, 5*time.Second)
			}
			return probeHTTP(peerClient, lanePeerURL()+lanePeerProbePath())
		}})
	}
	probes = append(probes, []stackProbe{
		{"relay /xrpc/_health", func() error {
			return probeHTTP(client, relayURL()+"/xrpc/_health")
		}},
		{"reference pds /xrpc/_health", func() error {
			return probeHTTP(client, pdsURL()+"/xrpc/_health")
		}},
		{"jetstream /subscribe", func() error {
			u := jetstreamURL() + "/subscribe?cursor=" + fmt.Sprint(time.Now().UnixMicro())
			conn, _, err := websocket.DefaultDialer.Dial(u, nil)
			if err != nil {
				return err
			}
			return conn.Close()
		}},
	}...)

	for _, probe := range probes {
		for {
			err := probe.check()
			if err == nil {
				break
			}
			if time.Now().After(deadline) {
				return fmt.Errorf("%s: %w", probe.name, err)
			}
			time.Sleep(2 * time.Second)
		}
	}
	return nil
}

// lanePeerProbePath is the API path whose 200 means the lane's peer is up:
// Lemmy's site, Mbin's instance info, or PieFed's /api/alpha/site.
func lanePeerProbePath() string {
	switch {
	case laneIsLemmy():
		return "/api/v3/site"
	case lanePeerName() == mbinLane.name:
		return "/api/info"
	}
	return "/api/alpha/site"
}

func probeHTTP(client *http.Client, url string) error {
	resp, err := client.Get(url)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("GET %s: status %d", url, resp.StatusCode)
	}
	return nil
}

// setupLemmySite logs in the setup admin and applies idempotent site
// settings: open registration (the default is require-application, which
// blocks user creation), captcha off, federation on, and — per the task
// spec — the tidepool host allowlisted (Lemmy then federates ONLY with the
// bridge, which doubles as a guard against accidental external federation).
func (h *harness) setupLemmySite() error {
	admin := &lemmyClient{h: h}
	if err := admin.login(lemmyAdminUsername, lemmyAdminPassword); err != nil {
		return fmt.Errorf("admin login: %w", err)
	}
	adminJWT = admin.jwt

	body := map[string]any{
		"registration_mode":  "Open",
		"captcha_enabled":    false,
		"federation_enabled": true,
		// apUserHost is AP_USER_ORIGIN's host (docker-compose.e2e.yml,
		// coves-users.test on this lane): the authority native Coves
		// authors' Person actors and hosted Groups are served under.
		// lemmy2 is the second Lemmy instance, whose users follow communities
		// here.
		"allowed_instances": []string{"tidepool", apUserHost(), "lemmy2"},
	}
	var out json.RawMessage
	if err := admin.do(http.MethodPut, "/api/v3/site", body, &out); err != nil {
		return fmt.Errorf("edit site: %w", err)
	}
	return nil
}

// The setup admin both Lemmy instances create from their lemmy.hjson.
const (
	lemmyAdminUsername = "admin"
	lemmyAdminPassword = "lemmylemmy"
)

// lemmy2Admin returns a logged-in admin client for the second Lemmy
// instance, applying its site settings once: open registration, captcha off,
// federation on, and an allowlist of the first Lemmy and the bridge's two
// hosts. Fatal, naming the URL, when the instance cannot be reached.
func (h *harness) lemmy2Admin(t *testing.T) *lemmyClient {
	t.Helper()
	lemmy2SetupOnce.Do(func() {
		admin := &lemmyClient{h: h, baseURL: lemmy2URL()}
		if err := admin.login(lemmyAdminUsername, lemmyAdminPassword); err != nil {
			lemmy2SetupErr = fmt.Errorf("admin login: %w", err)
			return
		}
		body := map[string]any{
			"registration_mode":  "Open",
			"captcha_enabled":    false,
			"federation_enabled": true,
			"allowed_instances":  []string{"lemmy", "tidepool", apUserHost()},
		}
		var out json.RawMessage
		if err := admin.do(http.MethodPut, "/api/v3/site", body, &out); err != nil {
			lemmy2SetupErr = fmt.Errorf("edit site: %w", err)
			return
		}
		lemmy2AdminJWT = admin.jwt
	})
	if lemmy2SetupErr != nil {
		t.Fatalf("second Lemmy instance at %s not ready: %v (it is compose service lemmy2; start it with `make e2e-up`)",
			lemmy2URL(), lemmy2SetupErr)
	}
	return &lemmyClient{h: h, baseURL: lemmy2URL(), jwt: lemmy2AdminJWT}
}

// ── Tidepool admin client ──────────────────────────────────────────────────

type adminCommunity struct {
	Community      string `json:"community"`
	DID            string `json:"did"`
	FollowState    string `json:"follow_state"`
	LastBackfillAt string `json:"last_backfill_at"` // RFC3339, empty until first backfill completes
}

func (h *harness) adminDo(method, path string, body, out any) error {
	var reqBody io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return err
		}
		reqBody = bytes.NewReader(raw)
	}
	req, err := http.NewRequest(method, tidepoolURL()+path, reqBody)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+adminToken())
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := h.http.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	if resp.StatusCode/100 != 2 {
		return fmt.Errorf("tidepool %s %s: status %d: %s", method, path, resp.StatusCode, truncate(raw, 300))
	}
	if out != nil {
		if err := json.Unmarshal(raw, out); err != nil {
			return fmt.Errorf("tidepool %s %s: decode: %w", method, path, err)
		}
	}
	return nil
}

// subscribeCommunity drives POST /admin/communities until the Follow is
// accepted and returns the community's DID.
//
// The retry loop is deliberate, not paranoia: Lemmy's federation queue
// skips all activities queued before an instance's per-instance worker
// first starts ("skip all past activities", crates/federate/src/worker.rs).
// On FIRST contact the instance row is created by our Follow itself, so the
// Accept usually races the worker spawn and is dropped. Re-sending the
// Follow (each send has a fresh activity id) makes Lemmy emit a new Accept,
// which the by-now-running worker delivers. Real deployments hit the same
// race at most once (usually) per peer instance.
//
// Only pending/empty states are retried: an explicit rejection or failure
// state is a real answer and fails immediately instead of masquerading as a
// timeout.
func (h *harness) subscribeCommunity(t *testing.T, community string) adminCommunity {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	attempt := 0
	requirePending := func(state adminCommunity) {
		switch state.FollowState {
		case "", "pending", "accepted":
		default:
			t.Fatalf("subscribe %s: follow state %q (community %s) — explicit non-pending answer, not retrying",
				community, state.FollowState, state.Community)
		}
	}
	var last adminCommunity
	for {
		attempt++
		var resp adminCommunity
		if err := h.adminDo(http.MethodPost, "/admin/communities",
			map[string]any{"community": community}, &resp); err != nil {
			t.Fatalf("subscribe %s (attempt %d): %v", community, attempt, err)
		}
		last = resp
		if resp.FollowState == "accepted" {
			return resp
		}
		requirePending(resp)
		// Poll for the Accept before re-sending.
		pollUntil := time.Now().Add(10 * time.Second)
		for time.Now().Before(pollUntil) {
			time.Sleep(time.Second)
			if state, ok := h.findCommunity(t, community, resp.Community); ok {
				last = state
				if state.FollowState == "accepted" {
					return state
				}
				requirePending(state)
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("subscribe %s: follow not accepted after %d attempts (last state %q, community %s)",
				community, attempt, last.FollowState, last.Community)
		}
		t.Logf("subscribe %s: still pending after attempt %d, re-sending follow (lemmy first-contact race)", community, attempt)
	}
}

// findCommunity looks a community up in GET /admin/communities by either
// the requested handle or the resolved group IRI.
func (h *harness) findCommunity(t *testing.T, handle, groupIRI string) (adminCommunity, bool) {
	t.Helper()
	var list struct {
		Communities []adminCommunity `json:"communities"`
	}
	if err := h.adminDo(http.MethodGet, "/admin/communities", nil, &list); err != nil {
		t.Fatalf("list communities: %v", err)
	}
	for _, c := range list.Communities {
		if c.Community == groupIRI || c.Community == handle {
			return c, true
		}
	}
	return adminCommunity{}, false
}

// unsubscribeCommunity drives DELETE /admin/communities: the bridge sends a
// best-effort Undo{Follow} to the group and records follow_state=none, after
// which Announces from that community are dropped (and Lemmy, having lost
// its follower, stops announcing at all).
func (h *harness) unsubscribeCommunity(t *testing.T, community string) adminCommunity {
	t.Helper()
	var resp adminCommunity
	if err := h.adminDo(http.MethodDelete, "/admin/communities",
		map[string]any{"community": community}, &resp); err != nil {
		t.Fatalf("unsubscribe %s: %v", community, err)
	}
	if resp.FollowState != "none" {
		t.Fatalf("unsubscribe %s: follow_state = %q, want %q", community, resp.FollowState, "none")
	}
	return resp
}

// triggerBackfill forces a backfill run for a subscribed community.
func (h *harness) triggerBackfill(t *testing.T, community string) {
	t.Helper()
	if err := h.adminDo(http.MethodPost, "/admin/communities/backfill",
		map[string]any{"community": community}, nil); err != nil {
		t.Fatalf("trigger backfill %s: %v", community, err)
	}
}

// getVoteAggregates reads the side-channel XRPC.
type voteAggregate struct {
	URI       string `json:"uri"`
	Upvotes   int64  `json:"upvotes"`
	Downvotes int64  `json:"downvotes"`
}

func (h *harness) getVoteAggregates(t *testing.T, uris ...string) map[string]voteAggregate {
	t.Helper()
	q := url.Values{}
	for _, u := range uris {
		q.Add("uris", u)
	}
	resp, err := h.http.Get(tidepoolURL() + "/xrpc/social.coves.bridge.getVoteAggregates?" + q.Encode())
	if err != nil {
		t.Fatalf("getVoteAggregates: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("getVoteAggregates: read body: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("getVoteAggregates: status %d: %s", resp.StatusCode, truncate(raw, 200))
	}
	var out struct {
		Aggregates []voteAggregate `json:"aggregates"`
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("getVoteAggregates: decode: %v", err)
	}
	byURI := make(map[string]voteAggregate, len(out.Aggregates))
	for _, a := range out.Aggregates {
		byURI[a.URI] = a
	}
	return byURI
}

// ── Bridge sync-surface client ─────────────────────────────────────────────
//
// The bridge's OWN com.atproto.sync.* + identity endpoints (tidepool :8092).
// Repo lifecycle state (active/deactivated) must be asserted here rather
// than through the relay: cmd/relay FILTERS inactive repos out of its
// listRepos (relay/account.go ListAccountsDetailed). Since task 11 the
// bridge emits an #account{active:false, status:"deleted"} frame on
// Delete(Actor), so the relay-side signal IS observable — as the repo
// DISAPPEARING from the relay's listRepos and the relay's getRepoStatus
// answering active:false status:deleted (asserted in TestDeleteActor) —
// while the bridge's own sync surface is asserted here.

// xrpcResult is the decoded outcome of one bridge XRPC GET: the HTTP status
// plus either the success body or the standard XRPC error shape.
type xrpcResult struct {
	status  int
	body    []byte
	errCode string // "error" field of the XRPC error body, "" on 2xx
}

// bridgeXRPC issues one GET against the bridge and decodes the XRPC error
// envelope on non-2xx. Error-returning (transport only) so poll loops can
// wait out restarts; non-2xx statuses are DATA here, not errors — lifecycle
// scenarios assert on exact refusal codes.
func (h *harness) bridgeXRPC(path string, query url.Values) (xrpcResult, error) {
	u := tidepoolURL() + path
	if enc := query.Encode(); enc != "" {
		u += "?" + enc
	}
	resp, err := h.http.Get(u)
	if err != nil {
		return xrpcResult{}, err
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return xrpcResult{}, err
	}
	res := xrpcResult{status: resp.StatusCode, body: raw}
	if resp.StatusCode/100 != 2 {
		var xe struct {
			Error string `json:"error"`
		}
		_ = json.Unmarshal(raw, &xe) // non-JSON error bodies leave errCode ""
		res.errCode = xe.Error
	}
	return res, nil
}

// repoStatus is the bridge's getRepoStatus / listRepos entry shape.
type repoStatus struct {
	Did    string `json:"did"`
	Active bool   `json:"active"`
	Status string `json:"status"`
	Rev    string `json:"rev"`
}

// bridgeGetRepoStatus reads com.atproto.sync.getRepoStatus from the bridge.
func (h *harness) bridgeGetRepoStatus(did string) (repoStatus, xrpcResult, error) {
	res, err := h.bridgeXRPC("/xrpc/com.atproto.sync.getRepoStatus", url.Values{"did": {did}})
	if err != nil || res.status != http.StatusOK {
		return repoStatus{}, res, err
	}
	var out repoStatus
	if err := json.Unmarshal(res.body, &out); err != nil {
		return repoStatus{}, res, fmt.Errorf("getRepoStatus(%s): decode: %w (%s)", did, err, truncate(res.body, 200))
	}
	return out, res, nil
}

// dialBridgeFirehose opens a raw WebSocket on the BRIDGE's own
// subscribeRepos (live tail — no cursor), for asserting frames Jetstream's
// JSON view abstracts away. The caller reads with readBridgeAccountFrame.
func (h *harness) dialBridgeFirehose(t *testing.T) *websocket.Conn {
	return h.dialBridgeFirehoseCursor(t, "")
}

// dialBridgeFirehoseCursor replays the bridge's own subscribeRepos from a
// cursor; cursor "0" includes the complete retained history.
func (h *harness) dialBridgeFirehoseCursor(t *testing.T, cursor string) *websocket.Conn {
	t.Helper()
	wsURL := "ws" + strings.TrimPrefix(tidepoolURL(), "http") + "/xrpc/com.atproto.sync.subscribeRepos"
	if cursor != "" {
		wsURL += "?" + url.Values{"cursor": {cursor}}.Encode()
	}
	conn, resp, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if resp != nil && resp.Body != nil {
		defer func() { _ = resp.Body.Close() }()
	}
	if err != nil {
		t.Fatalf("dial bridge firehose %s: %v", wsURL, err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func (h *harness) dialRelayFirehoseCursor(t *testing.T, cursor string) *websocket.Conn {
	t.Helper()
	u := "ws" + strings.TrimPrefix(relayURL(), "http") + "/xrpc/com.atproto.sync.subscribeRepos"
	if cursor != "" {
		u += "?" + url.Values{"cursor": {cursor}}.Encode()
	}
	conn, response, err := websocket.DefaultDialer.Dial(u, nil)
	if response != nil && response.Body != nil {
		defer response.Body.Close()
	}
	if err != nil {
		t.Fatalf("dial relay firehose %s: %v", u, err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

// readBridgeFrame reads one decoded binary frame under the caller's absolute
// deadline, so unrelated replayed events cannot extend the wait indefinitely.
func readBridgeFrame(t *testing.T, conn *websocket.Conn, deadline time.Time) *indigoevents.XRPCStreamEvent {
	t.Helper()
	for {
		if err := conn.SetReadDeadline(deadline); err != nil {
			t.Fatalf("bridge firehose: set read deadline: %v", err)
		}
		msgType, payload, err := conn.ReadMessage()
		if err != nil {
			t.Fatalf("bridge firehose: no frame before deadline: %v", err)
		}
		if msgType != websocket.BinaryMessage {
			continue
		}
		var evt indigoevents.XRPCStreamEvent
		if err := evt.Deserialize(bytes.NewReader(payload)); err != nil {
			t.Fatalf("bridge firehose: undecodable frame: %v", err)
		}
		return &evt
	}
}

func awaitIdentityFrames(t *testing.T, conn *websocket.Conn, handles map[string]string, after map[string]int64) map[string]int64 {
	t.Helper()
	return identityFrameSeqs(awaitIdentityFrameEvents(t, conn, handles, after))
}

// awaitIdentityFrameEvents reads the bridge's firehose until each DID in
// handles has an #identity frame naming its wanted handle at a seq above
// after, and returns those frames.
func awaitIdentityFrameEvents(t *testing.T, conn *websocket.Conn, handles map[string]string, after map[string]int64) map[string]*comatproto.SyncSubscribeRepos_Identity {
	t.Helper()
	seen := make(map[string]*comatproto.SyncSubscribeRepos_Identity, len(handles))
	deadline := time.Now().Add(eventTimeout)
	for len(seen) < len(handles) {
		frame := readBridgeFrame(t, conn, deadline)
		if frame.Error != nil {
			t.Fatalf("identity firehose error: %s", frame.Error.Error)
		}
		if frame.RepoInfo != nil && frame.RepoInfo.Name == "OutdatedCursor" {
			t.Fatal("identity firehose cursor was pruned")
		}
		if identity := frame.RepoIdentity; identity != nil && identity.Handle != nil {
			if wanted, ok := handles[identity.Did]; ok && wanted == *identity.Handle && identity.Seq > after[identity.Did] {
				seen[identity.Did] = identity
			}
		}
	}
	return seen
}

func identityFrameSeqs(frames map[string]*comatproto.SyncSubscribeRepos_Identity) map[string]int64 {
	seqs := make(map[string]int64, len(frames))
	for did, frame := range frames {
		seqs[did] = frame.Seq
	}
	return seqs
}

// awaitRelayIdentityFrames reads the relay's firehose until each bridge
// #identity frame in bridgeFrames has come through, matched by DID and the
// frame's time, which cmd/relay passes through unchanged. It returns the
// relay's seq for each. cmd/relay resolves identities with
// SkipHandleVerification (cmd/relay/main.go), so its identity carries the
// handle "handle.invalid" and it drops the event's handle as unconfirmed
// (relay/ingest.go processIdentityEvent): every relayed #identity frame has
// no handle, and consumers resolve the handle themselves. That is asserted
// here, because it is what production's relay sends.
func awaitRelayIdentityFrames(t *testing.T, conn *websocket.Conn, bridgeFrames map[string]*comatproto.SyncSubscribeRepos_Identity) map[string]int64 {
	t.Helper()
	seen := make(map[string]int64, len(bridgeFrames))
	deadline := time.Now().Add(eventTimeout)
	for len(seen) < len(bridgeFrames) {
		frame := readBridgeFrame(t, conn, deadline)
		if frame.Error != nil {
			t.Fatalf("relay identity firehose error: %s", frame.Error.Error)
		}
		if frame.RepoInfo != nil && frame.RepoInfo.Name == "OutdatedCursor" {
			t.Fatal("relay identity firehose cursor was pruned")
		}
		identity := frame.RepoIdentity
		if identity == nil {
			continue
		}
		bridgeFrame, ok := bridgeFrames[identity.Did]
		if !ok || identity.Time != bridgeFrame.Time {
			continue
		}
		if identity.Handle != nil {
			t.Fatalf("relay #identity for %s carries handle %q; cmd/relay drops unverified handles, so the relay under test is not production's",
				identity.Did, *identity.Handle)
		}
		seen[identity.Did] = identity.Seq
	}
	return seen
}

// readBridgeAccountFrame consumes the bridge's CBOR event stream until an
// #account frame for did arrives (skipping #commit and #info frames), or
// fails the test at the deadline. Uses indigo's frame decoder — the exact
// bytes a relay consumes.
func readBridgeAccountFrame(t *testing.T, conn *websocket.Conn, did string, timeout time.Duration) *comatproto.SyncSubscribeRepos_Account {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		evt := readBridgeFrame(t, conn, deadline)
		if evt.RepoAccount != nil && evt.RepoAccount.Did == did {
			return evt.RepoAccount
		}
	}
}

// bridgeListRepos walks the bridge's own listRepos (which, unlike the
// relay's, DOES include deactivated repos with active:false).
func (h *harness) bridgeListRepos(t *testing.T) map[string]repoStatus {
	t.Helper()
	repos := map[string]repoStatus{}
	cursor := ""
	for page := 0; ; page++ {
		if page >= relayListReposPageCap {
			t.Fatalf("bridge listRepos: still paginating after %d pages — runaway paging", relayListReposPageCap)
		}
		q := url.Values{"limit": {"500"}}
		if cursor != "" {
			q.Set("cursor", cursor)
		}
		res, err := h.bridgeXRPC("/xrpc/com.atproto.sync.listRepos", q)
		if err != nil {
			t.Fatalf("bridge listRepos: %v", err)
		}
		if res.status != http.StatusOK {
			t.Fatalf("bridge listRepos: status %d: %s", res.status, truncate(res.body, 300))
		}
		var out struct {
			Cursor string       `json:"cursor"`
			Repos  []repoStatus `json:"repos"`
		}
		if err := json.Unmarshal(res.body, &out); err != nil {
			t.Fatalf("bridge listRepos: decode: %v", err)
		}
		for _, r := range out.Repos {
			repos[r.Did] = r
		}
		if out.Cursor == "" || out.Cursor == cursor {
			return repos
		}
		cursor = out.Cursor
	}
}

// bridgeResolveHandle resolves a handle via the bridge's
// com.atproto.identity.resolveHandle. Callers assert on the result: 200 +
// DID for live actors, 400 HandleNotFound for unknown AND tombstoned ones
// (a tombstoned actor's identity is frozen — its handle stops resolving).
func (h *harness) bridgeResolveHandle(t *testing.T, handle string) (did string, res xrpcResult) {
	t.Helper()
	res, err := h.bridgeXRPC("/xrpc/com.atproto.identity.resolveHandle", url.Values{"handle": {handle}})
	if err != nil {
		t.Fatalf("resolveHandle(%s): %v", handle, err)
	}
	if res.status == http.StatusOK {
		var out struct {
			Did string `json:"did"`
		}
		if err := json.Unmarshal(res.body, &out); err != nil {
			t.Fatalf("resolveHandle(%s): decode: %v", handle, err)
		}
		did = out.Did
	}
	return did, res
}

// bridgeRecord is one record read back from the bridge's repo surface.
type bridgeRecord struct {
	URI   string         `json:"uri"`
	CID   string         `json:"cid"`
	Value map[string]any `json:"value"`
}

// bridgeGetRecord reads one record through com.atproto.repo.getRecord — the
// END-STATE surface, as distinct from the firehose. Both matter to this
// suite: the firehose proves the transition was PUBLISHED (a consumer that
// only ever tails the stream must be able to follow the moderation state),
// and the record read proves the repo actually converged. found=false is a
// clean not-found, not a transport failure (which fails the test).
func (h *harness) bridgeGetRecord(t *testing.T, did, collection, rkey string) (rec bridgeRecord, found bool) {
	t.Helper()
	res, err := h.bridgeXRPC("/xrpc/com.atproto.repo.getRecord", url.Values{
		"repo": {did}, "collection": {collection}, "rkey": {rkey},
	})
	if err != nil {
		t.Fatalf("getRecord(%s/%s/%s): %v", did, collection, rkey, err)
	}
	if res.status == http.StatusOK {
		if err := json.Unmarshal(res.body, &rec); err != nil {
			t.Fatalf("getRecord(%s/%s/%s): decode: %v", did, collection, rkey, err)
		}
		return rec, true
	}
	// ONLY RecordNotFound means the record is absent. Every other refusal is
	// a bug in the CALLER — an InvalidRequest from a malformed rkey, a
	// RepoNotFound from the wrong DID — and each would otherwise read as
	// "the record is gone", turning the absence assertions above into
	// false greens that pass no matter what the bridge did.
	if res.errCode == "RecordNotFound" {
		return bridgeRecord{}, false
	}
	t.Fatalf("getRecord(%s/%s/%s): status %d %s (want 200 or RecordNotFound): %s",
		did, collection, rkey, res.status, res.errCode, truncate(res.body, 200))
	return bridgeRecord{}, false
}

// awaitRecordGone polls the repo surface until a record disappears. The
// firehose delete op and the repo read are separate observations of one
// commit, and the suite asserts both — but Jetstream delivery and the
// bridge's own read path settle independently, so the end-state check gets a
// bounded poll rather than a single racy read.
func (h *harness) awaitRecordGone(t *testing.T, did, collection, rkey, desc string) {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	for time.Now().Before(deadline) {
		if _, found := h.bridgeGetRecord(t, did, collection, rkey); !found {
			return
		}
		time.Sleep(250 * time.Millisecond)
	}
	t.Fatalf("%s: %s/%s/%s still present after %s", desc, did, collection, rkey, eventTimeout)
}

// awaitRecordPresent is awaitRecordGone's positive twin.
func (h *harness) awaitRecordPresent(t *testing.T, did, collection, rkey, desc string) bridgeRecord {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	for time.Now().Before(deadline) {
		if rec, found := h.bridgeGetRecord(t, did, collection, rkey); found {
			return rec
		}
		time.Sleep(250 * time.Millisecond)
	}
	t.Fatalf("%s: %s/%s/%s never appeared within %s", desc, did, collection, rkey, eventTimeout)
	return bridgeRecord{}
}

// awaitAcceptanceConverged asserts the END STATE of the acceptance flow: the
// community's acceptance exists at the subject digest rkey and pins the
// post's CURRENT version.
//
// Convergence, not a fixed CID, is the assertion. The pinned CID is a moving
// target by design — every edit and every vote-stats stamp rewrites the post
// and drives a repin — so comparing against a CID captured earlier races any
// stamp that lands in between and fails on correct behavior. What must always
// hold is that the two agree once the system settles: an acceptance naming a
// version the post no longer has is exactly the state the lexicon tells Coves
// not to render, i.e. the post silently gone from its community.
//
// The per-transition assertions (a repin followed THIS edit, THIS stamp) live
// on the firehose awaits, where the specific commit is identified.
func (h *harness) awaitAcceptanceConverged(t *testing.T, communityDID, postRepoDID, postRKey string) {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	lastPost, lastPin := "", ""
	for time.Now().Before(deadline) {
		post, found := h.bridgeGetRecord(t, postRepoDID, colPostV2, postRKey)
		if !found {
			t.Fatalf("post %s/%s/%s is gone — cannot check its acceptance",
				postRepoDID, colPostV2, postRKey)
		}
		acceptance, found := h.bridgeGetRecord(t, communityDID, colAcceptance, subjectRKey(post.URI))
		if found {
			pinnedURI, _ := softString(acceptance.Value, "subject", "uri")
			pinnedCID, _ := softString(acceptance.Value, "subject", "cid")
			if pinnedURI != post.URI {
				t.Fatalf("acceptance subject.uri = %q, want %q", pinnedURI, post.URI)
			}
			if _, ok := softString(acceptance.Value, "createdAt"); !ok {
				t.Fatalf("acceptance carries no createdAt: %+v", acceptance.Value)
			}
			lastPost, lastPin = post.CID, pinnedCID
			if pinnedCID == post.CID {
				return
			}
		}
		time.Sleep(500 * time.Millisecond)
	}
	t.Fatalf("acceptance never converged on the post's current version within %s: pins %q, post is at %q — "+
		"a stale pin means Coves stops rendering the post", eventTimeout, lastPin, lastPost)
}

// softString reads a nested string without failing the test when it is
// absent (the polling loops above need to retry, not abort).
func softString(root map[string]any, path ...string) (string, bool) {
	var cur any = root
	for _, key := range path {
		m, ok := cur.(map[string]any)
		if !ok {
			return "", false
		}
		if cur, ok = m[key]; !ok {
			return "", false
		}
	}
	s, ok := cur.(string)
	return s, ok
}

// bridgeGetBlob fetches a stored blob from the bridge's
// com.atproto.sync.getBlob (the AppView's media path for bridged images),
// returning the bytes and the served Content-Type.
func (h *harness) bridgeGetBlob(t *testing.T, did, cid string) (data []byte, contentType string) {
	t.Helper()
	q := url.Values{"did": {did}, "cid": {cid}}
	resp, err := h.http.Get(tidepoolURL() + "/xrpc/com.atproto.sync.getBlob?" + q.Encode())
	if err != nil {
		t.Fatalf("getBlob(%s, %s): %v", did, cid, err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("getBlob(%s, %s): read body: %v", did, cid, err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("getBlob(%s, %s): status %d: %s", did, cid, resp.StatusCode, truncate(raw, 200))
	}
	return raw, resp.Header.Get("Content-Type")
}

// ── Relay (cmd/relay) clients ──────────────────────────────────────────────

// relayPDS is the slice of cmd/relay's /admin/pds/list response the suite
// asserts on (an enriched gorm models.PDS; Go field names, no json tags).
type relayPDS struct {
	Host                string `json:"Host"`
	Registered          bool   `json:"Registered"`
	HasActiveConnection bool   `json:"HasActiveConnection"`
	RepoCount           int64  `json:"RepoCount"`
}

// relayPDSList reads the relay's crawled-PDS registry via its admin API.
// Error-returning (not Fatalf) because its only callers are poll loops: one
// transient admin-API hiccup must not kill a minutes-long wait — the loop
// logs the error and Fatalf's at its own deadline.
func (h *harness) relayPDSList() ([]relayPDS, error) {
	req, err := http.NewRequest(http.MethodGet, relayURL()+"/admin/pds/list", nil)
	if err != nil {
		return nil, fmt.Errorf("relay pds/list: build request: %w", err)
	}
	// cmd/relay's admin API takes HTTP Basic auth as user "admin".
	req.SetBasicAuth("admin", relayAdminKey())
	resp, err := h.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("relay pds/list: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("relay pds/list: read body: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("relay pds/list: status %d: %s", resp.StatusCode, truncate(raw, 300))
	}
	var out []relayPDS
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, fmt.Errorf("relay pds/list: decode: %w (%s)", err, truncate(raw, 300))
	}
	return out, nil
}

// relayListReposPageCap bounds relayListRepos pagination: the e2e relay
// holds a few dozen repos (≪ one 500-repo page), so hitting the cap — or a
// cursor that stops advancing — means the relay's paging is broken, and the
// walk must error out rather than spin until the 20m test timeout.
const relayListReposPageCap = 100

// relayListRepos walks the relay's public com.atproto.sync.listRepos and
// returns did → head. cmd/relay lists only accounts whose status and
// upstream status are both active (relay/account.go ListAccountsDetailed),
// so absence after a tombstone or takedown is the observable signal there.
// Error-returning for the same poll-loop reason as relayPDSList.
func (h *harness) relayListRepos() (map[string]string, error) {
	repos := map[string]string{}
	cursor := ""
	for page := 0; ; page++ {
		if page >= relayListReposPageCap {
			return nil, fmt.Errorf("relay listRepos: still paginating after %d pages (cursor %q) — runaway paging", relayListReposPageCap, cursor)
		}
		u := relayURL() + "/xrpc/com.atproto.sync.listRepos?limit=500"
		if cursor != "" {
			u += "&cursor=" + url.QueryEscape(cursor)
		}
		resp, err := h.http.Get(u)
		if err != nil {
			return nil, fmt.Errorf("relay listRepos: %w", err)
		}
		raw, err := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if err != nil {
			return nil, fmt.Errorf("relay listRepos: read body: %w", err)
		}
		if resp.StatusCode != http.StatusOK {
			return nil, fmt.Errorf("relay listRepos: status %d: %s", resp.StatusCode, truncate(raw, 300))
		}
		var out struct {
			Cursor string `json:"cursor"`
			Repos  []struct {
				Did  string `json:"did"`
				Head string `json:"head"`
			} `json:"repos"`
		}
		if err := json.Unmarshal(raw, &out); err != nil {
			return nil, fmt.Errorf("relay listRepos: decode: %w", err)
		}
		for _, r := range out.Repos {
			repos[r.Did] = r.Head
		}
		if out.Cursor == "" {
			return repos, nil
		}
		if out.Cursor == cursor {
			return nil, fmt.Errorf("relay listRepos: cursor %q did not advance between pages", cursor)
		}
		cursor = out.Cursor
	}
}

// relayGetLatestCommit reads the relay's view of a repo head. Returns an
// error (rather than failing) so poll loops can wait out the relay's
// asynchronous indexing of a commit it just received.
func (h *harness) relayGetLatestCommit(did string) (cid, rev string, err error) {
	resp, err := h.http.Get(relayURL() + "/xrpc/com.atproto.sync.getLatestCommit?did=" + url.QueryEscape(did))
	if err != nil {
		return "", "", err
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", "", err
	}
	if resp.StatusCode != http.StatusOK {
		return "", "", fmt.Errorf("relay getLatestCommit(%s): status %d: %s", did, resp.StatusCode, truncate(raw, 200))
	}
	var out struct {
		CID string `json:"cid"`
		Rev string `json:"rev"`
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		return "", "", fmt.Errorf("relay getLatestCommit(%s): decode: %w", did, err)
	}
	return out.CID, out.Rev, nil
}

// relayGetRepoStatus reads the relay's com.atproto.sync.getRepoStatus. An
// error, not a failure, so poll loops can wait out the relay's asynchronous
// processing of an #account frame.
func (h *harness) relayGetRepoStatus(did string) (repoStatus, error) {
	resp, err := h.http.Get(relayURL() + "/xrpc/com.atproto.sync.getRepoStatus?did=" + url.QueryEscape(did))
	if err != nil {
		return repoStatus{}, err
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return repoStatus{}, err
	}
	if resp.StatusCode != http.StatusOK {
		return repoStatus{}, fmt.Errorf("relay getRepoStatus(%s): status %d: %s", did, resp.StatusCode, truncate(raw, 200))
	}
	var out repoStatus
	if err := json.Unmarshal(raw, &out); err != nil {
		return repoStatus{}, fmt.Errorf("relay getRepoStatus(%s): decode: %w", did, err)
	}
	return out, nil
}

// ── Jetstream WebSocket listener ───────────────────────────────────────────

// jsEvent is Jetstream's JSON event shape. Commit is a pointer because
// identity and account frames carry no commit; await still matches only
// commits, while awaitIdentity reads the relay's identity payload.
type jsEvent struct {
	Did      string    `json:"did"`
	TimeUs   int64     `json:"time_us"`
	Kind     string    `json:"kind"`
	Commit   *jsCommit `json:"commit"`
	Identity *struct {
		Handle string `json:"handle"`
		Time   string `json:"time"`
	} `json:"identity"`
}

type jsCommit struct {
	Rev        string          `json:"rev"`
	Operation  string          `json:"operation"`
	Collection string          `json:"collection"`
	RKey       string          `json:"rkey"`
	Record     json.RawMessage `json:"record"`
	CID        string          `json:"cid"`
}

func (e *jsEvent) String() string {
	if e.Commit == nil {
		return fmt.Sprintf("%s %s", e.Kind, e.Did)
	}
	return fmt.Sprintf("%s %s %s/%s (%s)", e.Commit.Operation, e.Did, e.Commit.Collection, e.Commit.RKey, e.Kind)
}

// atURI is the at-uri of the committed record.
func (e *jsEvent) atURI() string {
	return fmt.Sprintf("at://%s/%s/%s", e.Did, e.Commit.Collection, e.Commit.RKey)
}

// jsListener consumes /subscribe and buffers events for matching.
type jsListener struct {
	t      *testing.T
	conn   *websocket.Conn
	events chan *jsEvent
	closed chan struct{} // closed by close(): deliberate shutdown
	done   chan struct{} // closed by readLoop's defer: goroutine exited
	once   sync.Once

	// pending holds events consumed by an await that did not match its
	// predicate, for rescanning by LATER awaits. Load-bearing since the
	// relay entered the pipeline: cmd/relay indexes its inbound firehose
	// with a parallel scheduler keyed by repo DID (relay/slurper.go,
	// ConcurrencyPerHost workers), so per-repo event order is preserved but
	// CROSS-repo order is not — an author's actor.profile (author repo) and
	// their post (community repo) may legally swap on the relay's output.
	// Sequential awaits would otherwise silently discard the reordered
	// event and burn a full eventTimeout. Only touched from the test
	// goroutine (await/drain), never from readLoop.
	pending []*jsEvent

	// lastRev tracks the newest commit rev THIS listener has consumed per
	// repo DID (revs are TIDs: strictly increasing per repo). The pending
	// buffer made the suite order-tolerant, but PLAN.md locked decision 3's
	// per-repo discipline — and the FOLLOWUPS "Relay pipeline" carve-out —
	// lean on the relay preserving PER-repo order even while shuffling repos
	// against each other; vetEvent asserts that property on every consumed
	// event so a relay/bridge ordering regression cannot hide behind the
	// listener's own tolerance. Per-listener (like pending): overlapping
	// listeners each see a per-repo-ordered stream of their own. Only
	// touched from the test goroutine.
	lastRev map[string]string
	// revPaths tracks which record paths have already been seen at the
	// CURRENT rev per repo, so a multi-op commit's several events (which
	// share one rev) are told apart from the same record emitted twice.
	revPaths map[string]map[string]bool

	mu      sync.Mutex
	readErr error // readLoop's terminal error, nil on deliberate close
}

// setReadErr records why readLoop died — unless the listener was closed
// deliberately, in which case the read error is just the connection teardown.
func (l *jsListener) setReadErr(err error) {
	select {
	case <-l.closed:
		return
	default:
	}
	l.mu.Lock()
	l.readErr = err
	l.mu.Unlock()
}

// readError returns readLoop's terminal error (nil if the listener was
// closed deliberately or is still running).
func (l *jsListener) readError() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.readErr
}

// newListener subscribes from cursorMicros. A zero or negative cursor OMITS
// the cursor param entirely, which Jetstream treats as live-tail (no replay)
// — so a subscriber that wants to replay all retained history must pass
// cursor 1 (the sweep does; its 1 is load-bearing, not a stylistic 0).
// Collections filter server-side via wantedCollections; none means all
// collections (used for negative assertions like "votes never hit the
// firehose").
//
// Anti-flake convention (from the Coves harness): capture the cursor BEFORE
// triggering the action under test, so a subscription opened after the
// write still replays it.
func (h *harness) newListener(t *testing.T, cursorMicros int64, collections ...string) *jsListener {
	t.Helper()
	q := url.Values{}
	if cursorMicros > 0 {
		q.Set("cursor", fmt.Sprint(cursorMicros))
	}
	for _, c := range collections {
		q.Add("wantedCollections", c)
	}
	u := jetstreamURL() + "/subscribe"
	if enc := q.Encode(); enc != "" {
		u += "?" + enc
	}
	// Dial with retries: Jetstream exits when its upstream drops (the
	// restart scenario provokes exactly that) and docker revives it, so a
	// fresh listener may race the reboot.
	var conn *websocket.Conn
	dialDeadline := time.Now().Add(eventTimeout)
	for {
		var err error
		conn, _, err = websocket.DefaultDialer.Dial(u, nil)
		if err == nil {
			break
		}
		if time.Now().After(dialDeadline) {
			t.Fatalf("dial jetstream %s: %v", u, err)
		}
		t.Logf("dial jetstream: %v (retrying)", err)
		time.Sleep(2 * time.Second)
	}
	l := &jsListener{
		t:        t,
		conn:     conn,
		events:   make(chan *jsEvent, 1024),
		closed:   make(chan struct{}),
		done:     make(chan struct{}),
		lastRev:  map[string]string{},
		revPaths: map[string]map[string]bool{},
	}
	go l.readLoop()
	t.Cleanup(l.close)
	return l
}

// cursorNow returns a Jetstream cursor a couple of seconds in the past —
// capture it immediately before the action under test.
//
// KNOWN SEMANTICS of the pinned Jetstream (measured live, task 10): a
// cursor at or before its newest stored event replays precisely from that
// point (inclusive, µs-exact); a cursor beyond server-now live-tails; but a
// cursor BETWEEN the newest stored event and now — which "now minus 2s" IS
// whenever the stream has been quiet for a couple of seconds, i.e. usually —
// replays the ENTIRE retained store. Listeners built on cursorNow therefore
// often receive full-history replays. That is safe for every await (they
// match on per-scenario titles/DIDs/rkeys and buffer the rest) but it means
// a negative assertion must NEVER be scoped by "this listener only sees new
// traffic" — scope negatives by content plus a STREAM-derived boundary (an
// observed event's TimeUs), as the unsubscribe scenario does.
func cursorNow() int64 {
	return time.Now().Add(-2 * time.Second).UnixMicro()
}

func (l *jsListener) readLoop() {
	defer close(l.done)
	defer close(l.events)
	for {
		select {
		case <-l.closed:
			return
		default:
		}
		_ = l.conn.SetReadDeadline(time.Now().Add(5 * time.Minute))
		_, raw, err := l.conn.ReadMessage()
		if err != nil {
			l.setReadErr(err)
			return
		}
		var ev jsEvent
		if err := json.Unmarshal(raw, &ev); err != nil {
			// Guarded log: never Logf after a deliberate close (close()
			// joins this goroutine, but belt-and-braces).
			select {
			case <-l.closed:
				return
			default:
				l.t.Logf("jetstream: undecodable event: %v (%s)", err, truncate(raw, 200))
			}
			continue
		}
		select {
		case l.events <- &ev:
		case <-l.closed:
			return
		}
	}
}

// close shuts the listener down and JOINS the read goroutine, so readLoop
// can never touch t after the test (and its cleanup) completed.
func (l *jsListener) close() {
	l.once.Do(func() {
		close(l.closed)
		_ = l.conn.Close()
		<-l.done
	})
}

// vetEvent enforces the suite-wide wire contract on EVERY consumed commit
// event, matched or skipped:
//
//   - only the known emitted collections may appear (expectedCollections) —
//     anything else is an immediate failure, no matter which scenario's
//     await/drain window it lands in;
//   - every create/update record must validate against the vendored Coves
//     lexicons (deletes carry no record);
//   - commit revs must be non-decreasing per repo DID (see lastRev), with
//     equal revs admitted only across DISTINCT records — a multi-op commit
//     reaches Jetstream as one event per op, all carrying its single rev:
//     the relay guarantees per-repo order even though cross-repo order is
//     lost, and this is the one place every consumed event passes through.
func (l *jsListener) vetEvent(ev *jsEvent) {
	l.t.Helper()
	if ev.Kind != kindCommit || ev.Commit == nil {
		return
	}
	if !collectionAllowed(ev) {
		l.t.Fatalf("unexpected collection on firehose: %s — only community/actor profiles, posts (both eras), acceptances, removals, ban records, community role records, comments, subscriptions, votes of voters with a repo, and the Coves server account's feed generator and hosting records may ever appear", ev)
	}
	// Per-repo rev order. NON-decreasing, not strictly increasing: one
	// commit may carry SEVERAL ops (the moderation transitions commit
	// delete-acceptance + write-removal together so the firehose never shows
	// a half-completed action), and Jetstream flattens a commit into one
	// event per op — so those events legitimately share a rev. Equal revs are
	// therefore admitted, but only for DISTINCT records: the same record
	// twice at one rev, or any rev going backwards, is still the ordering bug
	// this check exists to catch.
	if prev, ok := l.lastRev[ev.Did]; ok {
		path := ev.Commit.Collection + "/" + ev.Commit.RKey
		switch {
		case ev.Commit.Rev < prev:
			l.t.Fatalf("per-repo rev order violated on firehose: %s has rev %q after rev %q — the relay preserves per-repo commit order and drops any commit whose rev is not newer than the stored one, so this is a relay/bridge ordering bug",
				ev, ev.Commit.Rev, prev)
		case ev.Commit.Rev == prev:
			if l.revPaths[ev.Did][path] {
				l.t.Fatalf("record %s emitted twice at the same rev %q on repo %s: %s — one commit may carry several ops, but never two ops on one record",
					path, ev.Commit.Rev, ev.Did, ev)
			}
		default:
			l.revPaths[ev.Did] = map[string]bool{}
		}
		if l.revPaths[ev.Did] == nil {
			l.revPaths[ev.Did] = map[string]bool{}
		}
		l.revPaths[ev.Did][path] = true
	} else {
		l.revPaths[ev.Did] = map[string]bool{ev.Commit.Collection + "/" + ev.Commit.RKey: true}
	}
	l.lastRev[ev.Did] = ev.Commit.Rev
	if op := ev.Commit.Operation; op == opCreate || op == opUpdate {
		validateLexicon(l.t, ev.Commit)
	}
}

// isBridgedStatsUpdate reports whether a commit is the vote-stats refresher's
// debounced bridgedStats emission: an UPDATE to a post/comment record carrying
// a bridgedStats object (FOLLOWUPS "Votes-as-records" locked decision 7 final
// direction — bridged vote counts ride the CONTENT record). With
// SEED_COUNTS_FROM_API on, EVERY backfilled/seeded subject gets one of these
// shortly after materialization, plus more as its origin vote counts change —
// so the content-dedup ("exactly once per rkey") and post-unsubscribe negative
// windows must not mistake a legitimate stats update for a duplicate emission
// or a bridging violation.
//
// Caveat, deliberate: a genuine CONTENT edit ALSO carries bridgedStats
// (commitRecord carries the field forward). The scenarios that use this helper
// perform no content edits on the affected records, so an update-with-stats
// there is unambiguously a stats emission — the helper is not a general
// "is this only a stats change" classifier.
func isBridgedStatsUpdate(ev *jsEvent) bool {
	if ev.Kind != kindCommit || ev.Commit == nil || ev.Commit.Operation != opUpdate {
		return false
	}
	if !isContentCollection(ev.Commit.Collection) {
		return false
	}
	if len(ev.Commit.Record) == 0 {
		return false
	}
	var m map[string]any
	if err := json.Unmarshal(ev.Commit.Record, &m); err != nil {
		return false
	}
	_, ok := m["bridgedStats"].(map[string]any)
	return ok
}

// statsDedup tracks the last record seen per (did, collection, rkey) so a
// scenario can tell a PURE vote-stats emission (safe to exclude from a
// content-dedup count) from a genuine re-commit. isBridgedStatsUpdate alone can
// no longer do this: once a record is stamped, EVERY later update carries the
// field via carry-forward, so a non-idempotent rebuild that duplicated the
// record would also look like a stats update and slip past the dedup. The
// distinguisher is equality MODULO bridgedStats — a stats emission changes only
// that field; a real duplicate changes content too.
type statsDedup struct {
	last map[string]json.RawMessage
}

func newStatsDedup() *statsDedup { return &statsDedup{last: map[string]json.RawMessage{}} }

// isPureStatsEmission reports whether ev is an update that differs from the
// previously-seen record for its key ONLY in the bridgedStats field, then
// records ev as the new latest for that key. A create, a first sighting, or an
// update that also changed content returns false (and is the thing a dedup
// count must catch).
func (s *statsDedup) isPureStatsEmission(ev *jsEvent, key string) bool {
	if ev.Kind != kindCommit || ev.Commit == nil {
		return false
	}
	prev, seen := s.last[key]
	s.last[key] = ev.Commit.Record
	if !seen || ev.Commit.Operation != opUpdate {
		return false
	}
	if !isContentCollection(ev.Commit.Collection) {
		return false
	}
	return recordEqualsModuloBridgedStats(prev, ev.Commit.Record)
}

// recordEqualsModuloBridgedStats reports whether two firehose records are
// identical after dropping bridgedStats from both — i.e. the only thing that
// changed (if anything) is the vote-stats stamp.
func recordEqualsModuloBridgedStats(a, b json.RawMessage) bool {
	return canonicalWithoutBridgedStats(a) == canonicalWithoutBridgedStats(b)
}

func canonicalWithoutBridgedStats(raw json.RawMessage) string {
	var m map[string]any
	if len(raw) == 0 || json.Unmarshal(raw, &m) != nil {
		return string(raw)
	}
	delete(m, "bridgedStats")
	canon, err := json.Marshal(m) // encoding/json sorts map keys → canonical
	if err != nil {
		return string(raw)
	}
	return string(canon)
}

// bridgedStatsUpvotes reads bridgedStats.upvotes off a record; ok is false when
// the field is absent or malformed.
func bridgedStatsUpvotes(record json.RawMessage) (int, bool) {
	var m struct {
		BridgedStats *struct {
			Upvotes *int   `json:"upvotes"`
			AsOf    string `json:"asOf"`
		} `json:"bridgedStats"`
	}
	if err := json.Unmarshal(record, &m); err != nil || m.BridgedStats == nil || m.BridgedStats.Upvotes == nil {
		return 0, false
	}
	return *m.BridgedStats.Upvotes, true
}

// bridgedStatsAsOfParses reports whether bridgedStats.asOf is present and a
// valid atproto datetime (the field the AppView uses to discard stale updates).
func bridgedStatsAsOfParses(record json.RawMessage) bool {
	var m struct {
		BridgedStats *struct {
			AsOf string `json:"asOf"`
		} `json:"bridgedStats"`
	}
	if err := json.Unmarshal(record, &m); err != nil || m.BridgedStats == nil || m.BridgedStats.AsOf == "" {
		return false
	}
	_, err := syntax.ParseDatetime(m.BridgedStats.AsOf)
	return err == nil
}

// await returns the first commit event matching pred — scanning events an
// earlier await consumed-but-buffered FIRST (see pending: the relay does
// not preserve cross-repo ordering), then the live stream — failing the
// test after eventTimeout. Non-matching events are vetted (vetEvent),
// logged, and buffered for later awaits (each scenario matches on its own
// community/author to stay independent of concurrent traffic). A matched
// buffered event is removed, so repeat awaits with the same predicate
// consume distinct events.
//
// Because buffered events are re-tested by later awaits' predicates,
// predicates must be PURE — accounting sweeps belong in drain loops (which
// return every consumed event exactly once), not in predicate side effects.
func (l *jsListener) await(desc string, pred func(*jsEvent) bool) *jsEvent {
	l.t.Helper()
	for i, ev := range l.pending {
		if ev.Kind == kindCommit && ev.Commit != nil && pred(ev) {
			copy(l.pending[i:], l.pending[i+1:])
			l.pending[len(l.pending)-1] = nil // let the shifted-out *jsEvent GC
			l.pending = l.pending[:len(l.pending)-1]
			l.t.Logf("await %s: matched buffered %s", desc, ev)
			return ev
		}
	}
	timer := time.NewTimer(eventTimeout)
	defer timer.Stop()
	for {
		select {
		case ev, ok := <-l.events:
			if !ok {
				l.t.Fatalf("await %s: jetstream events channel closed unexpectedly (read error: %v)", desc, l.readError())
				return nil
			}
			l.vetEvent(ev)
			if ev.Kind != kindCommit || ev.Commit == nil {
				l.t.Logf("await %s: skipping %s", desc, ev)
				continue
			}
			if pred(ev) {
				l.t.Logf("await %s: matched %s", desc, ev)
				return ev
			}
			l.pending = append(l.pending, ev)
			if len(l.pending) == pendingSoftCap {
				l.t.Logf("await %s: pending buffer reached %d unmatched events — a scenario may be leaking unmatched traffic (soft warning, not fatal)", desc, pendingSoftCap)
			}
			l.t.Logf("await %s: buffering %s", desc, ev)
		case <-timer.C:
			l.t.Fatalf("await %s: no matching jetstream event within %s", desc, eventTimeout)
			return nil
		}
	}
}

// awaitIdentity keeps commit predicates in await untouched while allowing a
// caller to consume identity events twice on the same connection. It
// matches the identity event Jetstream decoded from the relay's frame for
// one bridge #identity frame, by DID and that frame's time. The relay drops
// the handle (see awaitRelayIdentityFrames), so the event must carry none.
func (l *jsListener) awaitIdentity(desc, did, frameTime string) *jsEvent {
	l.t.Helper()
	match := func(ev *jsEvent) bool {
		if ev.Did != did || ev.Kind != "identity" || ev.Identity == nil || ev.Identity.Time != frameTime {
			return false
		}
		if ev.Identity.Handle != "" {
			l.t.Fatalf("await %s: Jetstream identity event carries handle %q; the relay drops unverified handles", desc, ev.Identity.Handle)
		}
		return true
	}
	for i, ev := range l.pending {
		if match(ev) {
			l.pending = append(l.pending[:i], l.pending[i+1:]...)
			return ev
		}
	}
	timer := time.NewTimer(eventTimeout)
	defer timer.Stop()
	for {
		select {
		case ev, ok := <-l.events:
			if !ok {
				l.t.Fatalf("await %s: jetstream closed: %v", desc, l.readError())
				return nil
			}
			l.vetEvent(ev)
			if match(ev) {
				return ev
			}
			if ev.Kind == kindCommit && ev.Commit != nil || ev.Kind == "identity" {
				l.pending = append(l.pending, ev)
			}
		case <-timer.C:
			l.t.Fatalf("await %s: no matching jetstream identity within %s", desc, eventTimeout)
			return nil
		}
	}
}

func queryHandleTXT(t *testing.T, handle string) *dns.Msg {
	t.Helper()
	request := new(dns.Msg)
	request.SetQuestion("_atproto."+handle+".", dns.TypeTXT)
	response, _, err := (&dns.Client{Net: "udp", Timeout: 2 * time.Second}).Exchange(request, dnsAddress())
	if err != nil {
		t.Fatalf("TXT query for %s: %v", handle, err)
	}
	return response
}

func (h *harness) wellKnownDID(t *testing.T, handle string) (int, string) {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, tidepoolURL()+"/.well-known/atproto-did", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Host = handle
	response, err := h.http.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	return response.StatusCode, strings.TrimSpace(string(body))
}

func (h *harness) plcLastOperation(t *testing.T, did string) map[string]any {
	t.Helper()
	response, err := h.http.Get(plcE2EURL() + "/" + did + "/log/last")
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("PLC last op for %s: status %d", did, response.StatusCode)
	}
	var operation map[string]any
	if err := json.NewDecoder(response.Body).Decode(&operation); err != nil {
		t.Fatal(err)
	}
	return operation
}

func plcOperationCID(t *testing.T, operation map[string]any) string {
	t.Helper()
	encoded, err := atdata.MarshalCBOR(operation)
	if err != nil {
		t.Fatal(err)
	}
	id, err := (cid.Prefix{Version: 1, Codec: cid.DagCBOR, MhType: multihash.SHA2_256, MhLength: 32}).Sum(encoded)
	if err != nil {
		t.Fatal(err)
	}
	return id.String()
}

// openTidepoolDB opens Tidepool's own database in the local stack (closed at
// test end).
func openTidepoolDB(t *testing.T) *sql.DB {
	t.Helper()
	db, err := sql.Open("postgres", "postgres://tidepool:tidepool@127.0.0.1:"+envOr("TIDEPOOL_E2E_PG_PORT", "5453")+"/tidepool?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	ctx, cancel := context.WithTimeout(t.Context(), eventTimeout)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		t.Fatal(err)
	}
	return db
}

// prepareOldFormatActor rewinds an already-minted actor on the real local PLC
// and in Tidepool's DB. The signed update is deliberately built by the test.
func (h *harness) prepareOldFormatActor(t *testing.T, did string) string {
	t.Helper()
	db, err := sql.Open("postgres", "postgres://tidepool:tidepool@127.0.0.1:"+envOr("TIDEPOOL_E2E_PG_PORT", "5453")+"/tidepool?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx, cancel := context.WithTimeout(t.Context(), eventTimeout)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		t.Fatal(err)
	}
	var username, actorType, newHandle string
	err = db.QueryRowContext(ctx, `SELECT preferred_username, actor_type, handle FROM bridged_actors WHERE did = $1`, did).Scan(&username, &actorType, &newHandle)
	if err != nil {
		t.Fatal(err)
	}
	if actorType != string(store.ActorTypePerson) && actorType != string(store.ActorTypeGroup) {
		t.Fatalf("unsupported actor type %q", actorType)
	}
	// Lemmy permits '_' in names; the old DNS label replaced it with '-'.
	old := strings.ReplaceAll(username, "_", "-") + ".lemmy." + bridgeHostname()
	h.submitPLCHandleUpdate(t, db, did, old)
	transaction, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer transaction.Rollback()
	actorUpdate, err := transaction.ExecContext(ctx, `UPDATE bridged_actors SET handle = $1 WHERE did = $2`, old, did)
	if err != nil {
		t.Fatal(err)
	}
	claimUpdate, err := transaction.ExecContext(ctx, `UPDATE handle_claims SET handle = $1 WHERE handle = $2`, old, newHandle)
	if err != nil {
		t.Fatal(err)
	}
	actorCount, err := actorUpdate.RowsAffected()
	if err != nil || actorCount != 1 {
		t.Fatalf("fixture actor rows updated = %d, err = %v", actorCount, err)
	}
	claimCount, err := claimUpdate.RowsAffected()
	if err != nil || claimCount != 1 {
		t.Fatalf("fixture claim rows updated = %d, err = %v", claimCount, err)
	}
	if err = transaction.Commit(); err != nil {
		t.Fatal(err)
	}
	return old
}

// submitPLCHandleUpdate signs against the current local PLC head using the
// bridge's escrow rotation key, then submits the operation to the real PLC.
func (h *harness) submitPLCHandleUpdate(t *testing.T, db *sql.DB, did, handle string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), eventTimeout)
	defer cancel()
	kek, err := hex.DecodeString("9a80812a2a5e298fe6b36ba6ba99f33ca42a7a5b1cae7ff43a4b338bbbdd6a34")
	if err != nil {
		t.Fatal(err)
	}
	custodian, err := identity.NewCustodian(kek)
	if err != nil {
		t.Fatal(err)
	}
	keys := store.NewServiceKeys(db)
	if _, err := keys.Get(ctx, identity.RotationKeyName); err != nil {
		t.Fatalf("rotation key must already exist for a minted actor: %v", err)
	}
	rotationKey, err := identity.LoadOrCreateRotationKey(ctx, db, keys, custodian)
	if err != nil {
		t.Fatal(err)
	}
	last := h.plcLastOperation(t, did)
	update := map[string]any{
		"type": last["type"], "rotationKeys": last["rotationKeys"],
		"verificationMethods": last["verificationMethods"], "services": last["services"],
		"alsoKnownAs": []any{"at://" + handle}, "prev": plcOperationCID(t, last),
	}
	unsigned, err := atdata.MarshalCBOR(update)
	if err != nil {
		t.Fatal(err)
	}
	signature, err := rotationKey.HashAndSign(unsigned)
	if err != nil {
		t.Fatal(err)
	}
	update["sig"] = base64.RawURLEncoding.EncodeToString(signature)
	body, err := json.Marshal(update)
	if err != nil {
		t.Fatal(err)
	}
	response, err := h.http.Post(plcE2EURL()+"/"+did, "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	responseBody, readErr := io.ReadAll(response.Body)
	_ = response.Body.Close()
	if readErr != nil {
		t.Fatal(readErr)
	}
	if response.StatusCode/100 != 2 {
		t.Fatalf("PLC fixture update: status %d: %s", response.StatusCode, truncate(responseBody, 300))
	}
}

// drain returns everything the listener has consumed-but-not-matched so
// far (the pending buffer, cleared here so repeated drains cannot return
// an event twice) plus everything that arrives LIVE within d — for
// negative assertions ("nothing else showed up") and order-agnostic
// accounting sweeps. Including pending is load-bearing, not a convenience:
// a drain running AFTER an await on the same listener would otherwise
// silently miss events that await consumed and buffered, turning negative
// assertions vacuous. It cannot double-count either — pending events were
// vetted at consumption but never matched/counted by any await. A dead
// reader would make every negative assertion pass vacuously, so an
// unexpectedly closed channel is fatal — silence must mean "connected and
// nothing arrived".
func (l *jsListener) drain(d time.Duration) []*jsEvent {
	l.t.Helper()
	timer := time.NewTimer(d)
	defer timer.Stop()
	out := l.pending
	l.pending = nil
	for {
		select {
		case ev, ok := <-l.events:
			if !ok {
				l.t.Fatalf("drain: jetstream events channel closed unexpectedly after %d events (read error: %v)", len(out), l.readError())
				return out
			}
			l.vetEvent(ev)
			out = append(out, ev)
		case <-timer.C:
			return out
		}
	}
}

// ── Lexicon conformance ────────────────────────────────────────────────────

// validateLexicon checks a firehose record against the vendored Coves
// lexicons with the same indigo validator (and flags) the materializer uses
// — but on the CONSUMER side of the wire: what Jetstream decoded is what
// the AppView would index.
//
// The record is decoded with atdata.UnmarshalJSON, NOT plain encoding/json:
// indigo's validator demands the atproto data model — a blob must arrive as
// a typed atdata.Blob, which a raw map[string]any can never satisfy (its
// SchemaBlob.Validate fails with "expected a blob"). This mirrors the
// materializer's write-side validation (internal/materialize/
// materializer.go, lexiconData) and is what ANY JSON consumer of Jetstream
// — the Coves AppView included — must do before validating records that
// carry blobs. Discovered the hard way by the image-post scenario, the
// first record with a blob ever to cross the suite's validation.
func validateLexicon(t *testing.T, commit *jsCommit) {
	t.Helper()
	catalog, err := lexicons.Catalog()
	if err != nil {
		t.Fatalf("load lexicon catalog: %v", err)
	}
	rec, err := atdata.UnmarshalJSON(commit.Record)
	if err != nil {
		t.Fatalf("decode %s record as atproto data: %v (%s)",
			commit.Collection, err, truncate(commit.Record, 300))
	}
	recType, _ := rec["$type"].(string)
	if recType != commit.Collection {
		t.Fatalf("record $type %q != collection %q", recType, commit.Collection)
	}
	if err := lexicon.ValidateRecord(catalog, rec, recType, lexicon.ValidateFlags(0)); err != nil {
		t.Errorf("%s record fails lexicon validation: %v\nrecord: %s",
			recType, err, truncate(commit.Record, 600))
	}
}

// fieldOf digs a string field out of a raw record, reporting ok=false for
// anything that doesn't match: empty/null records (delete events!),
// undecodable bytes, non-object intermediates, missing keys, non-string
// leaves. Total over every event shape, so it is the ONLY record accessor
// allowed inside await predicates, which see foreign and delete events.
func fieldOf(record json.RawMessage, path ...string) (string, bool) {
	if len(record) == 0 {
		return "", false
	}
	var cur any
	if err := json.Unmarshal(record, &cur); err != nil {
		return "", false
	}
	for _, key := range path {
		m, ok := cur.(map[string]any)
		if !ok {
			return "", false
		}
		if cur, ok = m[key]; !ok {
			return "", false
		}
	}
	s, ok := cur.(string)
	return s, ok
}

// recordField is the fatal variant of fieldOf for post-match assertions on
// an event that is already known to carry the record.
func recordField(t *testing.T, record json.RawMessage, path ...string) string {
	t.Helper()
	s, ok := fieldOf(record, path...)
	if !ok {
		t.Fatalf("record field %q missing or not a string in: %s",
			strings.Join(path, "."), truncate(record, 300))
	}
	return s
}

// ── Container control (scenario 7) ─────────────────────────────────────────

// composeFile locates docker-compose.e2e.yml relative to this source file.
func composeFile(t *testing.T) string {
	t.Helper()
	file, err := composeFilePath()
	if err != nil {
		t.Fatal(err)
	}
	return file
}

// composeFilePath is composeFile for callers without a test.
func composeFilePath() (string, error) {
	if v := os.Getenv("TIDEPOOL_E2E_COMPOSE"); v != "" {
		return v, nil
	}
	_, self, _, ok := runtime.Caller(0)
	if !ok {
		return "", fmt.Errorf("cannot locate test source for compose file discovery")
	}
	return filepath.Join(filepath.Dir(self), "..", "..", "docker-compose.e2e.yml"), nil
}

// composeEnv is the environment for every `docker compose` call the suite
// makes. Each peer's services sit behind the compose profile named after the
// peer (lemmy019, lemmy10); `make` exports COMPOSE_PROFILES, but a suite run
// outside make would otherwise address a project without the peer, so an
// unset COMPOSE_PROFILES becomes the lane's profiles (laneComposeProfiles).
// An explicit COMPOSE_PROFILES, even an empty one, is left as it is.
func composeEnv() []string {
	env := os.Environ()
	if _, set := os.LookupEnv("COMPOSE_PROFILES"); !set {
		env = append(env, "COMPOSE_PROFILES="+laneComposeProfiles())
	}
	return env
}

// laneComposeProfiles is the lane's default COMPOSE_PROFILES, as `make`
// exports it: the peer's name, plus the https bridge profile on the mbin
// lane (Makefile PEER=mbin).
func laneComposeProfiles() string {
	if lanePeerName() == mbinLane.name {
		return "mbin,https"
	}
	return lanePeerName()
}

// composeProfileActive reports whether the suite's `docker compose` calls
// run with profile among their COMPOSE_PROFILES.
func composeProfileActive(profile string) bool {
	profiles, set := os.LookupEnv("COMPOSE_PROFILES")
	if !set {
		profiles = laneComposeProfiles()
	}
	for _, active := range strings.Split(profiles, ",") {
		if strings.TrimSpace(active) == profile {
			return true
		}
	}
	return false
}

// tidepoolTLSActive reports whether tidepool-tls runs in this lane: its
// compose profiles are https and piefed (PieFed resolves WebFinger over https
// only). It joins tidepool's network namespace, so whatever restarts or
// recreates tidepool must do the same to it.
func tidepoolTLSActive() bool {
	return composeProfileActive("https") || composeProfileActive("piefed")
}

// restartTidepool restarts the bridge container and waits for /healthz —
// the scenario-7 crash/redeploy simulation.
func (h *harness) restartTidepool(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, "docker", "compose", "-f", composeFile(t), "restart", "tidepool")
	cmd.Env = composeEnv()
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("restart tidepool: %v\n%s", err, out)
	}
	if err := awaitTidepoolHealthy(); err != nil {
		t.Fatal(err)
	}
	// coves-appview-forwarder shares tidepool's network namespace, which the
	// restart replaced; restart it so the label consumer reaches the AppView.
	cmd = exec.CommandContext(ctx, "docker", "compose", "-f", composeFile(t), "restart", "coves-appview-forwarder")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("restart coves-appview-forwarder: %v\n%s", err, out)
	}
	// tidepool-tls (profiles https and piefed) shares that namespace too:
	// restart it and wait until https://tidepool answers through it again, or
	// the peer's deliveries, fetches and WebFinger lookups fail after this
	// returns.
	if tidepoolTLSActive() {
		cmd = exec.CommandContext(ctx, "docker", "compose", "-f", composeFile(t), "restart", "tidepool-tls")
		cmd.Env = composeEnv()
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("restart tidepool-tls: %v\n%s", err, out)
		}
		if err := awaitTidepoolTLSServing(ctx); err != nil {
			t.Fatal(err)
		}
	}
}

// awaitTidepoolTLSServing polls https://tidepool/healthz inside tidepool-tls
// (the healthcheck's own probe, certificate unchecked: the chain is
// TestHTTPSBridge_TLSFrontChainsToHandleTLSRootAndIDsAreHTTPS's) until the
// front proxies to the bridge again.
func awaitTidepoolTLSServing(ctx context.Context) error {
	file, err := composeFilePath()
	if err != nil {
		return err
	}
	deadline := time.Now().Add(time.Minute)
	for {
		cmd := exec.CommandContext(ctx, "docker", "compose", "-f", file, "exec", "-T", "tidepool-tls",
			"wget", "--spider", "-q", "--no-check-certificate", "https://tidepool/healthz")
		cmd.Env = composeEnv()
		out, err := cmd.CombinedOutput()
		if err == nil {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("tidepool-tls did not serve https://tidepool/healthz within a minute of its restart: %v\n%s", err, out)
		}
		time.Sleep(time.Second)
	}
}

// awaitTidepoolHealthy polls /healthz after the bridge container has been
// restarted or recreated. It returns an error rather than failing the test so a
// t.Cleanup can report it too.
func awaitTidepoolHealthy() error {
	client := &http.Client{Timeout: 5 * time.Second}
	deadline := time.Now().Add(2 * time.Minute)
	for {
		if err := probeHTTP(client, tidepoolURL()+"/healthz"); err == nil {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("tidepool did not come back healthy after restart")
		}
		time.Sleep(time.Second)
	}
}

// peerCompose runs one docker compose action on one peer service alone.
func peerCompose(t *testing.T, service, action string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, "docker", "compose", "-f", composeFile(t), action, service)
	cmd.Env = composeEnv()
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("%s %s: %v\n%s", action, service, err, out)
	}
}

// stopPeerContainer stops a peer's container and keeps it, so
// startPeerContainer brings back the same container. Pair it with a
// t.Cleanup(startPeerContainer): the rest of the suite needs the peer.
func stopPeerContainer(t *testing.T, service string) {
	t.Helper()
	peerCompose(t, service, "stop")
}

// startPeerContainer starts a peer's container and waits until its API at
// baseURL answers. It is a no-op on a running peer.
func startPeerContainer(t *testing.T, service, baseURL string) {
	t.Helper()
	peerCompose(t, service, "start")
	client := &http.Client{Timeout: 5 * time.Second}
	deadline := time.Now().Add(stackTimeout)
	for {
		err := probeHTTP(client, baseURL+"/api/v3/site")
		if err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s did not come back within %s: %v", service, stackTimeout, err)
		}
		time.Sleep(time.Second)
	}
}

// isPostCollection reports whether a collection holds POST records of either
// era — the deprecated community-repo collection or the author-repo postv2.
func isPostCollection(collection string) bool {
	return collection == colPost || collection == colPostV2
}

// isContentCollection reports whether a collection carries bridged CONTENT —
// the records the vote-stats refresher stamps bridgedStats onto. Posts of BOTH
// eras qualify: the deprecated collection because its records still exist and
// still get swept, postv2 because it is what every new post is. Acceptance and
// removal are excluded on purpose: they are the community's attestations ABOUT
// content, they carry no bridgedStats, and an acceptance repin riding a stats
// sweep is a different event from the stamp that caused it.
func isContentCollection(collection string) bool {
	return isPostCollection(collection) || collection == colComment
}

// isAcceptanceRepinOf reports whether a commit is an update to the acceptance
// of one specific post — the community-repo event a stats stamp or an edit on
// that post produces. Scoped to the subject on purpose: it is used to excuse a
// legitimate settle inside a negative window, and an excuse that matched ANY
// acceptance would excuse exactly the leak the window exists to catch.
func isAcceptanceRepinOf(ev *jsEvent, postURI string) bool {
	if ev.Kind != kindCommit || ev.Commit == nil || ev.Commit.Operation != opUpdate {
		return false
	}
	if ev.Commit.Collection != colAcceptance || ev.Commit.RKey != subjectRKey(postURI) {
		return false
	}
	uri, ok := fieldOf(ev.Commit.Record, "subject", "uri")
	return ok && uri == postURI
}

// newNativeAccount creates a fresh account on the reference PDS
// (com.atproto.server.createAccount, invites off) with a unique handle under
// .pds.test built from prefix, and returns it logged in with its password, for
// a Coves sign-in as it. A native persona is minted on the peer by its first
// delivered post, and PieFed refuses a persona younger than a day its fifth
// post (piefed app/utils.py:2105), so every outbound scenario writes from its
// own accounts and at most 4 posts from each.
func newNativeAccount(t *testing.T, h *harness, prefix string) (pds *pdsClient, password string) {
	t.Helper()
	nameMu.Lock()
	nameSerial++
	label := fmt.Sprintf("%s%s%d", prefix, h.suffix, nameSerial)
	nameMu.Unlock()
	// Truncating would cut off the unique suffix, so an over-long label is
	// fatal.
	if !validPDSHandleLabel(label) {
		t.Fatalf("newNativeAccount(%q): handle label %q is not 3-18 characters of [a-z0-9-]; shorten the prefix", prefix, label)
	}
	return createPDSAccount(t, h, label+".pds.test", label)
}

// validPDSHandleLabel reports whether label can be the first label of a
// service-domain handle on the reference PDS: 3 to 18 characters of [a-z0-9-]
// (atproto PDS handle service constraints).
func validPDSHandleLabel(label string) bool {
	return len(label) >= 3 && len(label) <= 18 && strings.Trim(label, "abcdefghijklmnopqrstuvwxyz0123456789-") == ""
}

// createPDSAccount creates handle on the reference PDS
// (com.atproto.server.createAccount, invites off) and returns it logged in
// with its password; label names its email and password.
func createPDSAccount(t *testing.T, h *harness, handle, label string) (pds *pdsClient, password string) {
	t.Helper()
	password = "native-" + label + "-e2e-pass"
	pds = &pdsClient{http: h.http}
	var out struct {
		DID       string `json:"did"`
		Handle    string `json:"handle"`
		AccessJWT string `json:"accessJwt"`
	}
	err := pds.do(http.MethodPost, "com.atproto.server.createAccount",
		map[string]any{"handle": handle, "email": label + "@pds.test", "password": password}, &out)
	if err != nil {
		t.Fatalf("create native account %s on the reference PDS: %v", handle, err)
	}
	if out.DID == "" || out.AccessJWT == "" {
		t.Fatalf("create native account %s: no did or accessJwt in the answer", handle)
	}
	pds.did, pds.handle, pds.accessJWT = out.DID, out.Handle, out.AccessJWT
	t.Logf("native account %s is %s", handle, out.DID)
	return pds, password
}

// newNativeSpaceAccount creates a fresh account on the reference PDS whose
// handle is label.coves-users.test, in the native handle space, so its
// persona's local part is label itself (internal/personas/localpart.go). The
// caller picks label (unique per run) for its exact length; default personas
// come from newNativeAccount instead. The reference PDS serves
// .coves-users.test as a second handle domain, and handle-tls and CoreDNS
// answer its well-known (docker-compose.e2e.yml, e2e/handle-tls/Caddyfile,
// tests/e2e/dns/test.zone). The local part is label only where
// AP_USER_ORIGIN's host is coves-users.test (every lane but lemmy10).
func newNativeSpaceAccount(t *testing.T, h *harness, label string) (pds *pdsClient, password string) {
	t.Helper()
	if !validPDSHandleLabel(label) {
		t.Fatalf("newNativeSpaceAccount(%q): the label is not 3-18 characters of [a-z0-9-]", label)
	}
	return createPDSAccount(t, h, label+".coves-users.test", label)
}
