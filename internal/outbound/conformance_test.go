package outbound

import (
	"context"
	"crypto"
	"crypto/rsa"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/consume"
	tidepoolerrors "tidepool/internal/errors"
	"tidepool/internal/identity"
	"tidepool/internal/personas"
	"tidepool/internal/store"
	"tidepool/internal/testutil"
)

// Peer conformance rows for the outbound path (docs/PRD_PEER_INTEROP_TESTS.md
// §1.4). Each row is named "<peer>/<cell>/<case>" and builds its own world: a
// minted Coves persona served by the real personas service, the real enqueuer,
// translator and worker, and a fake peer whose behaviour is cited from that
// peer's source. Later peers and cells add rows to peerConformanceRows.
//
// piefed/outbound/piefed_application_doc lives in the ingest runner
// (internal/ingest/conformance_test.go): the bridge origin's apex Application
// document is served only by the ingest inbox router.

const (
	// The Coves user origin the personas are minted under.
	pfUserOrigin = "https://coves.test"
	pfUserHost   = "coves.test"

	// The PieFed community, served from testdata/piefed-1.8.8/actor_group.json:
	// inbox /c/tidetest/inbox, endpoints.sharedInbox /inbox, and
	// postingRestrictedToMods true.
	pfHost         = "piefed.test"
	pfCommunityAPI = "https://piefed.test/c/tidetest"
	pfSharedInbox  = "https://piefed.test/inbox"
	pfCommunityDID = "did:plc:pfcommunity0000000000000"
	// A PieFed-origin post the native persona votes on and replies to.
	pfRemotePost = "https://piefed.test/post/42"

	pfPersonaDID    = "did:plc:pfpersonaalice00000000000"
	pfPersonaHandle = "alice.coves.test"

	// The PyLova 0.3.0 community, served from
	// testdata/pylova-0.3.0/actor_group.json: inbox /c/gardening/inbox,
	// endpoints.sharedInbox /inbox, and postingRestrictedToMods false.
	plHost         = "pylova.test"
	plCommunityAPI = "https://pylova.test/c/gardening"
	plSharedInbox  = "https://pylova.test/inbox"
	plCommunityDID = "did:plc:plcommunity0000000000000"
	// A PyLova-origin post the native persona votes on.
	plRemotePost = "https://pylova.test/post/42"
	// A PyLova community with local_only set. PyLova answers 403 to an
	// ActivityPub GET of it (pylova app/activitypub/routes.py:483-484), so
	// Tidepool can only hold its inbox from a discovery made before the
	// flag was set; the world pins it as already discovered.
	plLocalOnlyPath         = "/c/localgarden"
	plLocalOnlyCommunityAPI = "https://pylova.test/c/localgarden"
)

// peerTarget is the remote community a world's personas send into, and the
// fixture directory its Group document comes from.
type peerTarget struct {
	fixtureDir   string
	host         string
	groupPath    string
	communityAPI string
	sharedInbox  string
	communityDID string
	remotePost   string
	// forbiddenPaths answer 403 to a GET (a community PyLova refuses to
	// serve); discoveredInboxes are the inboxes the resolver already holds
	// for such communities.
	forbiddenPaths    []string
	discoveredInboxes map[string]string
	// userOrigin is the persona origin (AP_USER_ORIGIN) the world mints
	// under; empty means pfUserOrigin. Its host must be pfUserHost.
	userOrigin string
	// objects are further GET paths the fake peer serves, each from a file
	// in fixtureDir.
	objects map[string]string
	// queueInbox, when set, makes the fake peer's inbox queue every POST and
	// answer 200 before any check (Mbin's SharedInboxController); the
	// verdict queueInbox returns is what the peer's own later processing
	// concludes, recorded as the request's verifyErr.
	queueInbox func(piefedRequest, map[string]any) error
	// receiveInbox, when set, makes the fake peer serve POSTs like Lemmy
	// 1.0's shared_inbox (lemmy-1.0 crates/apub/apub/src/http/mod.rs:45-60,
	// routes.rs:66-90): only POST /inbox with an application/ Content-Type is
	// routed (every other POST answers 404), the signature is checked, and
	// receiveInbox, the peer's verify+receive, runs BEFORE the answer: nil
	// answers 200, an error answers its peerStatus (400 unless it carries
	// one).
	receiveInbox func(piefedRequest, map[string]any) error
	// productionResolver resolves inboxes with production's NewInboxResolver
	// (its same-authority check included) instead of discoveredInboxResolver.
	productionResolver bool
	// productionSigner signs deliveries with production's personas.Service
	// SignerFor (the signer main injects into the worker) instead of the
	// sealedSigners test double.
	productionSigner bool
}

var piefedTarget = peerTarget{
	fixtureDir: "piefed-1.8.8", host: pfHost, groupPath: "/c/tidetest",
	communityAPI: pfCommunityAPI, sharedInbox: pfSharedInbox,
	communityDID: pfCommunityDID, remotePost: pfRemotePost,
}

var pylovaTarget = peerTarget{
	fixtureDir: "pylova-0.3.0", host: plHost, groupPath: "/c/gardening",
	communityAPI: plCommunityAPI, sharedInbox: plSharedInbox,
	communityDID: plCommunityDID, remotePost: plRemotePost,
	forbiddenPaths:    []string{plLocalOnlyPath},
	discoveredInboxes: map[string]string{plLocalOnlyCommunityAPI: plSharedInbox},
}

// The Mbin 1.11.0 magazine, served from testdata/mbin-1.11.0/actor_group.json:
// inbox /m/tech/inbox and endpoints.sharedInbox /f/inbox, Mbin's shared inbox
// (mbin src/Factory/ActivityPub/GroupFactory.php:79-85,
// config/mbin_routes/activity_pub.yaml:45-48).
const (
	mbHost         = "mbin.test"
	mbCommunityAPI = "https://mbin.test/m/tech"
	mbSharedInbox  = "https://mbin.test/f/inbox"
	mbCommunityDID = "did:plc:mbcommunity0000000000000"
	// The Mbin entry the personas vote on (page_entry.json).
	mbRemotePost = "https://mbin.test/m/tech/t/42"
)

var mbinTarget = peerTarget{
	fixtureDir: "mbin-1.11.0", host: mbHost, groupPath: "/m/tech",
	communityAPI: mbCommunityAPI, sharedInbox: mbSharedInbox,
	communityDID: mbCommunityDID, remotePost: mbRemotePost,
	objects:            map[string]string{"/m/tech/t/42": "page_entry.json"},
	queueInbox:         mbinValidateIDs,
	productionResolver: true,
	productionSigner:   true,
}

// mbinValidateIDs is the id half of Mbin 1.11.0's SignatureValidator::validate
// (src/Service/ActivityPub/SignatureValidator.php:42-111), written here from
// that source: the Signature header's keyId and the payload id must each be a
// valid https URL (validateUrl :135-146, called at :54 and :60), every actor's
// host must equal the keyId's host (:69-87), and the keyId's host must equal
// the id's host (:90-93), or the activity is rejected (:106-111; the inbox
// forwarding branch :95-104 needs a receiver on the keyId's host, which none
// of the rows sends). The RSA check after it (:113-133) is not modelled.
// mbinRejection is an InvalidApSignatureException message, verbatim.
type mbinRejection string

func (m mbinRejection) Error() string { return string(m) }

func mbinValidateIDs(r piefedRequest, activity map[string]any) error {
	keyID := ""
	for _, item := range strings.Split(r.header.Get("Signature"), ",") {
		if name, value, ok := strings.Cut(item, "="); ok && name == "keyId" {
			keyID = strings.Trim(value, `"`)
		}
	}
	validateURL := func(raw string) error {
		parsed, err := url.Parse(raw)
		if err != nil || parsed.Scheme == "" || parsed.Host == "" {
			return mbinRejection("Necessary supplied URL not valid.")
		}
		if parsed.Scheme != "https" {
			return mbinRejection("Necessary supplied URL does not use HTTPS.")
		}
		return nil
	}
	if err := validateURL(keyID); err != nil {
		return err
	}
	id, _ := activity["id"].(string)
	if id == "" {
		return mbinRejection(`Missing required "id" field in the payload`)
	}
	if err := validateURL(id); err != nil {
		return err
	}
	keyURL, _ := url.Parse(keyID)
	idURL, _ := url.Parse(id)
	actor, _ := activity["actor"].(string)
	actorURL, err := url.Parse(actor)
	if err != nil || actorURL.Hostname() != keyURL.Hostname() {
		return mbinRejection(fmt.Sprintf("Supplied key domain does not match domain of incoming activities 'actor' property. actor: '%s', keyId : '%s'", actor, keyURL.Hostname()))
	}
	if keyURL.Hostname() != idURL.Hostname() {
		return mbinRejection(fmt.Sprintf("Supplied key domain does not match domain of incoming activity. idDomain: '%s' keyDomain: '%s'", idURL.Hostname(), keyURL.Hostname()))
	}
	return nil
}

type peerConformanceRow struct {
	name string
	run  func(t *testing.T)
}

var peerConformanceRows = []peerConformanceRow{
	{"piefed/outbound/piefed_wire", piefedOutboundWire},
	{"piefed/outbound/piefed_signature_shape", piefedOutboundSignatureShape},
	{"piefed/outbound/piefed_200_marks_delivered", piefedOutbound200MarksDelivered},
	{"piefed/outbound/piefed_markdown_dialect", piefedOutboundMarkdownDialect},
	{"pylova/outbound/pylova_signature_shape", pylovaOutboundSignatureShape},
	{"pylova/outbound/pylova_200_marks_delivered", pylovaOutbound200MarksDelivered},
	{"mbin/outbound/mbin_persona_webfinger", mbinOutboundPersonaWebfinger},
	{"mbin/outbound/mbin_accept_header", mbinOutboundAcceptHeader},
	{"mbin/outbound/mbin_https_ids", mbinOutboundHTTPSIDs},
	{"mbin/outbound/mbin_200_marks_delivered", mbinOutbound200MarksDelivered},
	{"mbin/outbound/mbin_http_scheme_ids", mbinOutboundHTTPSchemeIDs},
	{"lemmy10/outbound/lemmy10_wire", lemmy10OutboundWire},
	{"lemmy10/outbound/lemmy10_inbox_reresolve", lemmy10OutboundInboxReresolve},
	{"lemmy10/outbound/lemmy10_duplicate", lemmy10OutboundDuplicate},
	{"lemmy10/outbound/lemmy10_retry_after_4xx", lemmy10OutboundRetryAfter4xx},
	{"lemmy10/outbound/lemmy10_vote_not_allowed", lemmy10OutboundVoteNotAllowed},
	{"lemmy019/outbound/lemmy019_duplicate", lemmy019OutboundDuplicate},
}

func TestPeerConformance(t *testing.T) {
	for _, row := range peerConformanceRows {
		t.Run(row.name, row.run)
	}
}

// ---------------------------------------------------------------------------
// The fake PieFed 1.8.8 inbox
// ---------------------------------------------------------------------------

// piefedRequest is one POST the fake PieFed received, with the request headers
// and body bytes exactly as they arrived, and the verdict of PieFed's own
// inbox checks on it.
type piefedRequest struct {
	method string
	path   string
	host   string
	header http.Header
	body   []byte
	// verifyErr is nil when PieFed's precheck and verify_request both pass,
	// and errPiefedSkippedVerification when PieFed answered 200 without
	// checking the signature at all.
	verifyErr error
}

// errPiefedSkippedVerification marks a request PieFed answered 200 before
// verifying it: a body missing a required field or an id already seen.
var errPiefedSkippedVerification = errors.New("PieFed answered 200 without verifying the signature")

func (r piefedRequest) activity(t *testing.T) map[string]any {
	t.Helper()
	var activity map[string]any
	require.NoError(t, json.Unmarshal(r.body, &activity), "the delivered body is JSON")
	return activity
}

// fakePiefed answers like PieFed 1.8.8's shared_inbox
// (app/activitypub/routes.py:594-734), which serves /inbox and every
// /c/<x>/inbox, /u/<x>/inbox and /site_inbox alias (:736-750):
//   - a body missing id, type, actor or object answers 200 (:620-622);
//   - an id already seen answers 200 (:646-648, the redis dedupe);
//   - a failed precheck (Digest or Date) answers 400 (:656-661);
//   - a failed HTTP signature against the key of the body's `actor` answers
//     400 (:673, :686, :694-709);
//   - everything else is queued for process_inbox_request and answered 200
//     with an empty body BEFORE any processing (:727-735), so a vote or post
//     PieFed later refuses is indistinguishable on the wire from one it
//     accepted.
//
// GET /c/tidetest serves the Group document from actor_group.json.
//
// PyLova 0.3.0's shared_inbox (pylova app/activitypub/routes.py:585-721, the
// same /site_inbox, /u/<x>/inbox and /c/<x>/inbox aliases at :724-736) is
// PieFed's with one difference this fake does not model, PieFed's allowlist
// 403 (piefed routes.py:642-644): missing fields 200 (pylova :611-613),
// redis dedupe 200 (:635-637), precheck 400 (:645-649), signature 400 against
// the body actor's key (:661, :674, :696-697), and 200 after .delay() before any
// processing (:716-721). Its HttpSignature class (pylova signature.py:236-519)
// differs from PieFed's only in the User-Agent its own signed_request sends,
// so piefedCheckRequest applies to PyLova unchanged.
type fakePiefed struct {
	group []byte
	// groupPath is where GET serves group; forbidden paths answer 403.
	groupPath string
	forbidden map[string]bool
	// keys fetches the signing actor's document (through the same rewritten
	// client the bridge uses), the find_actor_or_create_cached step.
	keys *ap.Client

	// objects are further GET paths served as activity+json.
	objects map[string][]byte
	// queueInbox: see peerTarget.queueInbox.
	queueInbox func(piefedRequest, map[string]any) error
	// receiveInbox: see peerTarget.receiveInbox.
	receiveInbox func(piefedRequest, map[string]any) error

	mu       sync.Mutex
	received []piefedRequest
	fetched  []piefedRequest
	seen     map[string]bool
}

func (p *fakePiefed) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodGet {
		p.mu.Lock()
		p.fetched = append(p.fetched, piefedRequest{method: r.Method, path: r.URL.Path, host: r.Host, header: r.Header.Clone()})
		p.mu.Unlock()
	}
	switch {
	case r.Method == http.MethodPost && p.receiveInbox != nil:
		p.serveReceivingInbox(w, r)
	case r.Method == http.MethodPost && p.queueInbox != nil && strings.HasSuffix(r.URL.Path, "/inbox"):
		p.serveQueuedInbox(w, r)
	case r.Method == http.MethodGet && p.objects[r.URL.Path] != nil:
		w.Header().Set("Content-Type", ap.ContentTypeActivityJSON)
		_, _ = w.Write(p.objects[r.URL.Path])
	case r.Method == http.MethodGet && r.URL.Path == p.groupPath:
		w.Header().Set("Content-Type", ap.ContentTypeActivityJSON)
		p.mu.Lock()
		group := p.group
		p.mu.Unlock()
		_, _ = w.Write(group)
	case r.Method == http.MethodGet && p.forbidden[r.URL.Path]:
		w.WriteHeader(http.StatusForbidden) // pylova routes.py:483-484
	case r.Method == http.MethodPost && (r.URL.Path == "/inbox" || r.URL.Path == "/site_inbox" ||
		strings.HasPrefix(r.URL.Path, "/c/") || strings.HasPrefix(r.URL.Path, "/u/")) &&
		strings.HasSuffix(r.URL.Path, "inbox"):
		p.serveInbox(w, r)
	default:
		http.Error(w, "not found", http.StatusNotFound)
	}
}

func (p *fakePiefed) serveInbox(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	request := piefedRequest{
		method: r.Method, path: r.URL.Path, host: r.Host,
		header: r.Header.Clone(), body: body,
	}
	var activity map[string]any
	if err := json.Unmarshal(body, &activity); err != nil {
		request.verifyErr = err
		p.record(request)
		w.WriteHeader(http.StatusBadRequest) // routes.py:596-604
		return
	}
	id, _ := activity["id"].(string)
	actor, _ := activity["actor"].(string)
	if id == "" || activity["type"] == nil || actor == "" || activity["object"] == nil {
		request.verifyErr = errPiefedSkippedVerification
		p.record(request)
		w.WriteHeader(http.StatusOK) // routes.py:620-622
		return
	}
	p.mu.Lock()
	duplicate := p.seen[id]
	p.seen[id] = true
	p.mu.Unlock()
	if duplicate {
		request.verifyErr = errPiefedSkippedVerification
		p.record(request)
		w.WriteHeader(http.StatusOK) // routes.py:646-648
		return
	}
	request.verifyErr = piefedCheckRequest(r.Context(), p.keys, request, actor)
	p.record(request)
	if request.verifyErr != nil {
		w.WriteHeader(http.StatusBadRequest) // routes.py:656-661, :694-709
		return
	}
	w.WriteHeader(http.StatusOK) // routes.py:727-735: return '' after .delay()
}

// serveQueuedInbox answers like Mbin 1.11.0's SharedInboxController
// (src/Controller/ActivityPub/SharedInboxController.php:37-47), which serves
// /f/inbox, /m/{name}/inbox and /u/{username}/inbox
// (config/mbin_routes/activity_pub.yaml:45-48, :64, :93): it dispatches the
// raw request to the message bus and returns an empty JsonResponse ("{}",
// 200, application/activity+json) without reading it. Signature validation
// runs later, in ActivityHandler (src/MessageHandler/ActivityPub/Inbox/
// ActivityHandler.php:80), so a request Mbin later rejects gets the same 200.
func (p *fakePiefed) serveQueuedInbox(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	request := piefedRequest{
		method: r.Method, path: r.URL.Path, host: r.Host,
		header: r.Header.Clone(), body: body,
	}
	var activity map[string]any
	if request.verifyErr = json.Unmarshal(body, &activity); request.verifyErr == nil {
		request.verifyErr = p.queueInbox(request, activity)
	}
	p.record(request)
	w.Header().Set("Content-Type", ap.ContentTypeActivityJSON)
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("{}"))
}

// fetches is every GET the fake peer received, with its request headers.
func (p *fakePiefed) fetches() []piefedRequest {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]piefedRequest(nil), p.fetched...)
}

func (p *fakePiefed) record(request piefedRequest) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.received = append(p.received, request)
}

func (p *fakePiefed) requests() []piefedRequest {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]piefedRequest(nil), p.received...)
}

// piefedCheckRequest applies PieFed 1.8.8's inbox signature rules
// (app/activitypub/signature.py), written here from that source rather than
// through ap.Verifier:
//   - precheck (:380-396): a Digest header equal to "SHA-256=" +
//     base64(sha256(body)) (calculate_digest :298-307), and a Date header
//     within 3600 seconds of now;
//   - verify_request (:398-423): a Signature header whose keyId, headers,
//     signature and algorithm parameters are all present (parse_signature
//     :332-351), algorithm rsa-sha256 or hs2019, and an RSA PKCS#1 v1.5
//     SHA-256 signature (verify_signature :362-378) over the lines
//     "<name>: <value>" joined by "\n" that headers_from_request (:310-330)
//     builds for the listed headers;
//   - the key is the public key of the actor named in the body
//     (routes.py:673 find_actor_or_create_cached(request_json['actor']), :686
//     verify_request(request, actor.public_key)); keyId is never used to pick
//     it.
func piefedCheckRequest(ctx context.Context, keys *ap.Client, r piefedRequest, actorID string) error {
	sum := sha256.Sum256(r.body)
	if got, want := r.header.Get("Digest"), "SHA-256="+base64.StdEncoding.EncodeToString(sum[:]); got != want {
		return fmt.Errorf("precheck: Digest %q, want %q", got, want)
	}
	date, err := http.ParseTime(r.header.Get("Date"))
	if err != nil {
		return fmt.Errorf("precheck: Date %q: %w", r.header.Get("Date"), err)
	}
	if skew := time.Since(date); skew > time.Hour || skew < -time.Hour {
		return fmt.Errorf("precheck: Date is %s away", skew)
	}

	params, err := piefedSignatureParams(r.header.Get("Signature"))
	if err != nil {
		return err
	}
	if params["algorithm"] != "rsa-sha256" && params["algorithm"] != "hs2019" {
		return fmt.Errorf("verify_request: unknown signature algorithm %q", params["algorithm"])
	}
	signature, err := base64.StdEncoding.DecodeString(params["signature"])
	if err != nil {
		return fmt.Errorf("verify_request: signature is not base64: %w", err)
	}
	lines := make([]string, 0, 5)
	for _, name := range strings.Fields(params["headers"]) {
		var value string
		switch name {
		case "(request-target)":
			value = strings.ToLower(r.method) + " " + r.path
		case "host":
			value = r.host
		default:
			value = r.header.Get(name)
		}
		lines = append(lines, strings.ToLower(name)+": "+value)
	}
	cleartext := strings.Join(lines, "\n")

	actor, err := keys.FetchActor(ctx, actorID)
	if err != nil {
		return fmt.Errorf("find actor %s: %w", actorID, err)
	}
	if actor.PublicKey == nil {
		return fmt.Errorf("actor %s has no public key", actorID)
	}
	key, err := ap.ParsePublicKeyPEM([]byte(actor.PublicKey.PublicKeyPem))
	if err != nil {
		return fmt.Errorf("actor %s public key: %w", actorID, err)
	}
	digest := sha256.Sum256([]byte(cleartext))
	if err := rsa.VerifyPKCS1v15(key, crypto.SHA256, digest[:], signature); err != nil {
		return fmt.Errorf("verify_signature: signature mismatch for %s: %w", actorID, err)
	}
	return nil
}

// piefedSignatureParams parses a Signature header the way parse_signature
// does (signature.py:332-351): split on ",", then on the first "=", strip
// double quotes, lowercase the name; keyid, headers, signature and algorithm
// are all required.
func piefedSignatureParams(header string) (map[string]string, error) {
	if header == "" {
		return nil, fmt.Errorf("verify_request: no signature header present")
	}
	params := map[string]string{}
	for _, item := range strings.Split(header, ",") {
		name, value, found := strings.Cut(item, "=")
		if !found {
			return nil, fmt.Errorf("parse_signature: item %q has no '='", item)
		}
		params[strings.ToLower(name)] = strings.Trim(value, `"`)
	}
	for _, required := range []string{"keyid", "headers", "signature", "algorithm"} {
		if _, ok := params[required]; !ok {
			return nil, fmt.Errorf("parse_signature: missing %s", required)
		}
	}
	return params, nil
}

// ---------------------------------------------------------------------------
// The world each row builds
// ---------------------------------------------------------------------------

type piefedWorld struct {
	target   peerTarget
	conn     *sql.DB
	personas *personas.Service
	piefed   *fakePiefed
	enqueuer *Enqueuer
	worker   *Worker

	// userOrigin is the persona origin the world minted under; client and
	// httpClient reach the personas service and the fake peer by host.
	userOrigin string
	client     *ap.Client
	httpClient *http.Client
}

func newPiefedWorld(t *testing.T) *piefedWorld {
	t.Helper()
	return newPeerWorld(t, piefedTarget)
}

// discoveredInboxResolver answers from inboxes it already holds and resolves
// every other community through the served Group document.
type discoveredInboxResolver struct {
	known map[string]string
	inboxResolver
}

func (r discoveredInboxResolver) ResolveInbox(ctx context.Context, communityAPID string) (string, error) {
	if inbox, ok := r.known[communityAPID]; ok {
		return inbox, nil
	}
	return r.inboxResolver.ResolveInbox(ctx, communityAPID)
}

// newPeerWorld builds the world for target: the fake peer serves target's
// Group fixture at target.groupPath.
func newPeerWorld(t *testing.T, target peerTarget) *piefedWorld {
	t.Helper()
	conn := outboundAcceptanceDB(t)
	// Beyond outboundAcceptanceDB's tables: the vote ledger, the object
	// mappings the enqueuer writes, and consent prefs the worker reads.
	testutil.Truncate(t, conn, "outbound_votes", "ap_objects", "federation_prefs")

	userOrigin := target.userOrigin
	if userOrigin == "" {
		userOrigin = pfUserOrigin
	}
	custodian, err := identity.NewCustodian(outKEK)
	require.NoError(t, err)
	svc, err := personas.New(personas.Options{DB: conn, Custodian: custodian, UserOrigin: userOrigin})
	require.NoError(t, err)
	personasServer := httptest.NewServer(svc)
	t.Cleanup(personasServer.Close)

	group, err := os.ReadFile(filepath.Join("..", "ap", "testdata", target.fixtureDir, "actor_group.json"))
	require.NoError(t, err)
	forbidden := map[string]bool{}
	for _, path := range target.forbiddenPaths {
		forbidden[path] = true
	}
	objects := map[string][]byte{}
	for path, file := range target.objects {
		body, err := os.ReadFile(filepath.Join("..", "ap", "testdata", target.fixtureDir, file))
		require.NoError(t, err)
		objects[path] = body
	}
	piefed := &fakePiefed{
		group: group, groupPath: target.groupPath, forbidden: forbidden, seen: map[string]bool{},
		objects: objects, queueInbox: target.queueInbox, receiveInbox: target.receiveInbox,
	}
	piefedServer := httptest.NewServer(piefed)
	t.Cleanup(piefedServer.Close)

	httpClient := &http.Client{Transport: hostRewrite{routes: map[string]string{
		pfUserHost:  personasServer.Listener.Addr().String(),
		target.host: piefedServer.Listener.Addr().String(),
	}}}
	client := ap.NewClient(ap.ClientOptions{HTTPClient: httpClient})
	piefed.keys = client
	var inboxes InboxResolver = discoveredInboxResolver{known: target.discoveredInboxes, inboxResolver: inboxResolver{client: client}}
	if target.productionResolver {
		inboxes = NewInboxResolver(client, time.Minute)
	}

	var signers SignerProvider = sealedSigners{actors: store.NewAPActors(conn), custodian: custodian}
	if target.productionSigner {
		signers = svc
	}

	enqueuer, err := NewEnqueuer(EnqueuerOptions{
		DB: conn, Translator: NewTranslator(userOrigin, ""), Inboxes: inboxes,
		Actors: store.NewAPActors(conn), UserOrigin: userOrigin,
	})
	require.NoError(t, err)
	worker, err := NewWorker(WorkerOptions{
		DB: conn, Actors: store.NewAPActors(conn),
		Signers: signers,
		Inboxes: inboxes, Sender: client, Lease: time.Minute,
	})
	require.NoError(t, err)
	return &piefedWorld{
		target: target, conn: conn, userOrigin: userOrigin, client: client, httpClient: httpClient,
		personas: svc, piefed: piefed, enqueuer: enqueuer, worker: worker,
	}
}

// mint creates the persona for did and returns its actor id.
func (w *piefedWorld) mint(t *testing.T, did, handle string) string {
	t.Helper()
	actor, err := w.personas.CreateActorForDID(context.Background(), did, handle)
	require.NoError(t, err)
	return actor.ActorID
}

func (w *piefedWorld) enqueue(t *testing.T, actorDID, parentATURI string, intent consume.Intent) {
	t.Helper()
	w.enqueueInto(t, w.target.communityAPI, actorDID, parentATURI, intent)
}

// enqueueInto enqueues intent for the community communityAPI.
func (w *piefedWorld) enqueueInto(t *testing.T, communityAPI, actorDID, parentATURI string, intent consume.Intent) {
	t.Helper()
	ctx := context.Background()
	tx, err := w.conn.BeginTx(ctx, nil)
	require.NoError(t, err)
	require.NoError(t, w.enqueuer.EnqueueActivity(ctx, tx, actorDID, communityAPI, parentATURI, intent))
	require.NoError(t, tx.Commit())
}

// deliveryState reads the delivery of activityID to the peer's shared inbox.
func (w *piefedWorld) deliveryState(t *testing.T, activityID string) store.DeliveryState {
	t.Helper()
	delivery, err := store.NewOutboundDeliveries(w.conn).Get(context.Background(), activityID, w.target.sharedInbox)
	require.NoError(t, err)
	require.NotNil(t, delivery)
	return delivery.State
}

// recordVote writes the vote ledger row the consumer writes before it enqueues
// a Like/Dislike, keyed on the activity id the worker settles.
func (w *piefedWorld) recordVote(t *testing.T, actorDID, voteATURI, direction, activityID string) {
	t.Helper()
	_, err := store.NewOutboundVotes(w.conn).Upsert(context.Background(), store.OutboundVote{
		VoteATURI:         voteATURI,
		ActorDID:          actorDID,
		SubjectATURI:      "at://" + w.target.communityDID + "/social.coves.community.post/3lzpiefed42aa",
		SubjectAPID:       w.target.remotePost,
		CommunityDID:      w.target.communityDID,
		Direction:         direction,
		CurrentActivityID: activityID,
	})
	require.NoError(t, err)
}

func pfPostATURI(did, rkey string) string {
	return "at://" + did + "/social.coves.community.postv2/" + rkey
}

func pfPostIntent(t *testing.T, op, atURI, title, content string, seq int) consume.PostIntent {
	t.Helper()
	return postIntentInto(t, pfCommunityAPI, pfCommunityDID, op, atURI, title, content, seq)
}

// postIntentInto is a post intent for the community communityAPI.
func postIntentInto(t *testing.T, communityAPI, communityDID, op, atURI, title, content string, seq int) consume.PostIntent {
	t.Helper()
	return postIntentFrom(t, pfUserOrigin, communityAPI, communityDID, op, atURI, title, content, seq)
}

// postIntentFrom is postIntentInto with its activity id minted under the
// persona origin userOrigin, as the consumer mints it (consume.ActivityID).
func postIntentFrom(t *testing.T, userOrigin, communityAPI, communityDID, op, atURI, title, content string, seq int) consume.PostIntent {
	t.Helper()
	return consume.PostIntent{
		Op: op, ATURI: atURI,
		ID:            consume.ActivityID(userOrigin, atURI, op, seq),
		CommunityAPID: communityAPI, CommunityDID: communityDID,
		Snapshot: postSnapshotAt(t, atURI, communityAPI, map[string]any{
			"$type":     "social.coves.community.postv2",
			"community": communityDID,
			"title":     title,
			"content":   content,
			"createdAt": "2026-11-03T10:00:00.000Z",
		}),
	}
}

func pfVoteIntent(op, voteATURI, direction, id, inner string) consume.VoteIntent {
	return voteIntentFor(piefedTarget, op, voteATURI, direction, id, inner)
}

// voteIntentFor is a vote on target's remote post.
func voteIntentFor(target peerTarget, op, voteATURI, direction, id, inner string) consume.VoteIntent {
	return consume.VoteIntent{
		Op: op, VoteATURI: voteATURI, SubjectAPID: target.remotePost, Direction: direction,
		ID: id, InnerActivityID: inner, CommunityAPID: target.communityAPI,
	}
}

func iriHost(t *testing.T, iri any) string {
	t.Helper()
	s, ok := iri.(string)
	require.True(t, ok, "an id must be a string, got %T", iri)
	parsed, err := url.Parse(s)
	require.NoError(t, err)
	return parsed.Host
}

// ---------------------------------------------------------------------------
// Rows
// ---------------------------------------------------------------------------

// piefedOutboundWire (O1, E). Every activity a native persona sends into a
// PieFed community, delivered through the real worker to the fake PieFed, and
// checked against what PieFed's receive path reads:
//   - every body carries id, type, actor and object (routes.py:620-622);
//   - every request verifies against the key of the body's actor
//     (routes.py:673, :686), and its keyId is "<actor>#main-key", the form
//     PieFed itself signs with (shared/tasks/likes.py:167), so a vote is
//     signed by the Person persona and never by the bridge service actor;
//   - Like/Dislike: object is the subject id as a string (process_upvote and
//     process_downvote, routes.py:2363, :2389);
//   - Undo: object is an inline vote with type Like or Dislike and object the
//     subject (routes.py:1733-1735);
//   - Create{Page}: a non-empty name, or Post.new treats it as a titleless
//     microblog post (app/models.py:1872-1886); source.mediaType
//     "text/markdown", read without a guard (models.py:1919-1922); object id
//     host equal to attributedTo host (ensure_domains_match, util.py:3642-3673,
//     called at routes.py:1203);
//   - Create{Note}: source.mediaType "text/markdown" (util.py:2378-2381), the
//     same domain rule, and no name: a Note with name, inReplyTo and
//     attributedTo is read as a poll vote (routes.py:1182-1197);
//   - Delete: object is the deleted object's id as a string
//     (routes.py:1278-1279).
//
// Each delivery is answered 200 and ends delivered.
func piefedOutboundWire(t *testing.T) {
	w := newPiefedWorld(t)
	actorID := w.mint(t, pfPersonaDID, pfPersonaHandle)

	voteATURI := "at://" + pfPersonaDID + "/social.coves.feed.vote/3lzpfvote001"
	likeID := consume.ActivityID(pfUserOrigin, voteATURI, "create", 0)
	w.recordVote(t, pfPersonaDID, voteATURI, "up", likeID)
	w.enqueue(t, pfPersonaDID, "", pfVoteIntent("create", voteATURI, "up", likeID, ""))

	downATURI := "at://" + pfPersonaDID + "/social.coves.feed.vote/3lzpfvote002"
	dislikeID := consume.ActivityID(pfUserOrigin, downATURI, "create", 0)
	w.enqueue(t, pfPersonaDID, "", pfVoteIntent("create", downATURI, "down", dislikeID, ""))

	undoID := consume.ActivityID(pfUserOrigin, voteATURI, "undo", 1)
	w.enqueue(t, pfPersonaDID, "", pfVoteIntent("undo", voteATURI, "up", undoID, likeID))

	postATURI := pfPostATURI(pfPersonaDID, "3lzpfpost0001")
	postObjectID := pfUserOrigin + "/ap/object/" + pfPersonaDID + "/social.coves.community.postv2/3lzpfpost0001"
	create := pfPostIntent(t, "create", postATURI, "A native post", "Body in **markdown**", 0)
	w.enqueue(t, pfPersonaDID, "", create)

	commentATURI := "at://" + pfPersonaDID + "/social.coves.community.comment/3lzpfcmnt001"
	comment := consume.CommentIntent{
		Op: "create", ATURI: commentATURI,
		ID:            consume.ActivityID(pfUserOrigin, commentATURI, "create", 0),
		CommunityAPID: pfCommunityAPI, CommunityDID: pfCommunityDID, ParentAPID: pfRemotePost,
		Snapshot: commentSnapshotAt(t, commentATURI,
			"at://"+pfCommunityDID+"/social.coves.community.post/3lzpiefed42aa", pfRemotePost,
			pfCommunityAPI, "a native reply"),
	}
	w.enqueue(t, pfPersonaDID, "", comment)

	del := pfPostIntent(t, "delete", postATURI, "A native post", "Body in **markdown**", 1)
	w.enqueue(t, pfPersonaDID, "", del)

	drainWorker(t, context.Background(), w.worker)

	byID := map[string]piefedRequest{}
	for _, request := range w.piefed.requests() {
		id := request.activity(t)["id"].(string)
		_, seen := byID[id]
		require.False(t, seen, "%s reached PieFed exactly once", id)
		byID[id] = request
	}
	require.Len(t, byID, 6, "six distinct activities reached PieFed")

	for _, id := range []string{likeID, dislikeID, undoID, create.ID, comment.ID, del.ID} {
		request, ok := byID[id]
		require.True(t, ok, "PieFed received %s", id)
		assert.Equal(t, "/inbox", request.path, "delivered to the Group's endpoints.sharedInbox")
		assert.NoError(t, request.verifyErr, "%s passes PieFed's signature rules", id)
		activity := request.activity(t)
		for _, field := range []string{"id", "type", "actor", "object"} {
			assert.NotNil(t, activity[field], "%s carries %s", id, field)
		}
		assert.Equal(t, actorID, activity["actor"], "%s is sent by the persona", id)
		params, err := piefedSignatureParams(request.header.Get("Signature"))
		require.NoError(t, err)
		assert.Equal(t, actorID+"#main-key", params["keyid"], "%s is signed with the persona key", id)
		assert.Equal(t, store.DeliveryStateDelivered, w.deliveryState(t, id), "%s is delivered", id)
	}

	like := byID[likeID].activity(t)
	assert.Equal(t, "Like", like["type"])
	assert.Equal(t, pfRemotePost, like["object"], "a Like's object is the subject id string")
	dislike := byID[dislikeID].activity(t)
	assert.Equal(t, "Dislike", dislike["type"])
	assert.Equal(t, pfRemotePost, dislike["object"], "a Dislike's object is the subject id string")

	undo := byID[undoID].activity(t)
	assert.Equal(t, "Undo", undo["type"])
	inner := asMap(t, undo["object"], "Undo.object")
	assert.Equal(t, "Like", inner["type"], "the Undo embeds the vote it withdraws")
	assert.Equal(t, pfRemotePost, inner["object"])

	createBody := byID[create.ID].activity(t)
	assert.Equal(t, "Create", createBody["type"])
	page := asMap(t, createBody["object"], "Create.object")
	assert.Equal(t, "Page", page["type"])
	assert.Equal(t, "A native post", page["name"], "a Page carries its title as name")
	assert.Equal(t, "text/markdown", asMap(t, page["source"], "Page.source")["mediaType"])
	assert.Equal(t, pfUserHost, iriHost(t, page["id"]))
	assert.Equal(t, pfUserHost, iriHost(t, page["attributedTo"]),
		"ensure_domains_match: the object id host equals the author host")

	noteBody := byID[comment.ID].activity(t)
	assert.Equal(t, "Create", noteBody["type"])
	note := asMap(t, noteBody["object"], "Create.object")
	assert.Equal(t, "Note", note["type"])
	assert.Equal(t, pfRemotePost, note["inReplyTo"])
	assert.Equal(t, "text/markdown", asMap(t, note["source"], "Note.source")["mediaType"])
	_, hasName := note["name"]
	assert.False(t, hasName, "a Note carries no name, or PieFed reads it as a poll vote")
	assert.Equal(t, iriHost(t, note["attributedTo"]), iriHost(t, note["id"]),
		"ensure_domains_match: the object id host equals the author host")
	assert.Equal(t, pfUserHost, iriHost(t, note["id"]))

	deleteBody := byID[del.ID].activity(t)
	assert.Equal(t, "Delete", deleteBody["type"])
	assert.Equal(t, postObjectID, deleteBody["object"], "a Delete's object is the post id string")
}

// piefedOutboundSignatureShape (O2, E). The request headers of one delivered
// Like, read off the wire and checked against PieFed's verifier:
//   - Digest is "SHA-256=" + base64(sha256(body)) over the exact body bytes
//     (calculate_digest signature.py:298-307, compared verbatim at :386-388),
//     computed here from the captured bytes;
//   - Date parses as an HTTP date within one hour of now (:390-394);
//   - algorithm is rsa-sha256 (:409-414 also accepts hs2019);
//   - the signed headers are "(request-target) host date digest
//     content-type", the set and order PieFed signs its own POSTs with
//     (signed_request :446-458, joined at :465-467), and the signature
//     verifies under headers_from_request (:310-330).
func piefedOutboundSignatureShape(t *testing.T) {
	w := newPiefedWorld(t)
	w.mint(t, pfPersonaDID, pfPersonaHandle)
	voteATURI := "at://" + pfPersonaDID + "/social.coves.feed.vote/3lzpfsig0001"
	likeID := consume.ActivityID(pfUserOrigin, voteATURI, "create", 0)
	w.enqueue(t, pfPersonaDID, "", pfVoteIntent("create", voteATURI, "up", likeID, ""))
	drainWorker(t, context.Background(), w.worker)

	requests := w.piefed.requests()
	require.Len(t, requests, 1)
	request := requests[0]

	sum := sha256.Sum256(request.body)
	assert.Equal(t, "SHA-256="+base64.StdEncoding.EncodeToString(sum[:]), request.header.Get("Digest"),
		"Digest is over the exact body bytes")

	date, err := http.ParseTime(request.header.Get("Date"))
	require.NoError(t, err, "Date is an HTTP date")
	assert.WithinDuration(t, time.Now(), date, time.Hour, "Date is within one hour of now")

	params, err := piefedSignatureParams(request.header.Get("Signature"))
	require.NoError(t, err, "the Signature header has keyId, headers, signature and algorithm")
	assert.Equal(t, "rsa-sha256", params["algorithm"])
	assert.Equal(t, "(request-target) host date digest content-type", params["headers"])
	assert.Equal(t, ap.ContentTypeActivityJSON, request.header.Get("Content-Type"))
	assert.NoError(t, request.verifyErr, "the request passes PieFed's precheck and verify_request")
	assert.Equal(t, store.DeliveryStateDelivered, w.deliveryState(t, likeID))
}

// piefedOutbound200MarksDelivered (O4, P). PieFed answers 200 for every
// signed activity before it is processed (routes.py:727-735) and drops the
// following ones later, in process_inbox_request, without telling the sender:
//   - a downvote the community or site does not accept (can_downvote,
//     app/utils.py:2025-2050: enable_downvotes off, downvote_accept_mode),
//     gap piefed-downvotes-silently-dropped-by-policy;
//   - the 4th and later post from an account created in the last 24 hours
//     (can_create_post, utils.py:2105-2106: post_count > 3), so the 5th post
//     of a new persona, gap piefed-new-persona-post-cap-silent-drop;
//   - a post by a non-moderator into a community with
//     postingRestrictedToMods (utils.py:2114-2115; actor_group.json carries
//     postingRestrictedToMods true). Refusing it before enqueue is the R row
//     piefed_posting_restricted (gap
//     piefed-posting-restricted-community-silent-drop, G10), not this chunk.
//
// Tidepool can only see the 200: each delivery is marked delivered, and the
// downvote's ledger row reads delivered. This pins that (gap
// piefed-dropped-deliveries-look-delivered, no fix chunk).
func piefedOutbound200MarksDelivered(t *testing.T) {
	w := newPiefedWorld(t)

	var group map[string]any
	require.NoError(t, json.Unmarshal(w.piefed.group, &group))
	require.Equal(t, true, group["postingRestrictedToMods"], "the community restricts posting to moderators")

	// The downvote.
	w.mint(t, pfPersonaDID, pfPersonaHandle)
	voteATURI := "at://" + pfPersonaDID + "/social.coves.feed.vote/3lzpfdown001"
	dislikeID := consume.ActivityID(pfUserOrigin, voteATURI, "create", 0)
	w.recordVote(t, pfPersonaDID, voteATURI, "down", dislikeID)
	w.enqueue(t, pfPersonaDID, "", pfVoteIntent("create", voteATURI, "down", dislikeID, ""))

	// Five posts from a persona minted now, each into the restricted
	// community.
	const newDID = "did:plc:pfpersonanewbie000000000"
	w.mint(t, newDID, "newbie.coves.test")
	var postIDs []string
	for i := 1; i <= 5; i++ {
		atURI := pfPostATURI(newDID, fmt.Sprintf("3lzpfnew000%d", i))
		intent := pfPostIntent(t, "create", atURI, fmt.Sprintf("Post %d", i), "body", 0)
		w.enqueue(t, newDID, "", intent)
		postIDs = append(postIDs, intent.ID)
	}

	drainWorker(t, context.Background(), w.worker)

	assert.Equal(t, store.DeliveryStateDelivered, w.deliveryState(t, dislikeID), "the downvote is delivered")
	vote, err := store.NewOutboundVotes(w.conn).GetByATURI(context.Background(), voteATURI)
	require.NoError(t, err)
	assert.Equal(t, store.DeliveredStateDelivered, vote.DeliveredState, "the vote ledger reads delivered")
	for i, id := range postIDs {
		assert.Equal(t, store.DeliveryStateDelivered, w.deliveryState(t, id), "post %d is delivered", i+1)
	}
	require.Len(t, w.piefed.requests(), 6, "the downvote and five posts each reached PieFed once")
	for _, request := range w.piefed.requests() {
		assert.NoError(t, request.verifyErr, "every request passed PieFed's checks, so each got the 200")
	}
}

// piefedOutboundMarkdownDialect (O5, P). Tidepool writes a spoiler as a
// lemmy-ui container and widens the colon fence past any colon run that starts
// a content line, here the ":::" line of a code block inside the spoiler
// (writeSpoilerMarkdown and maximumLeadingColonRun,
// internal/apobject/richtext.go:1068-1098). PieFed renders source with
// markdown_to_html (app/utils.py:983-1052), which does not read that fence the
// way lemmy-ui does:
//   - every preprocessor stashes fenced code with stash_code_md
//     (utils.py:1282-1301), whose ^```[^\n]*\n([\s\S]*?)^```[ \t]*$ closes the
//     "````" fence on the inner "```" line, so the code block's ":::" line is
//     left exposed;
//   - handle_naked_spoilers (utils.py:654) and the opening rule of
//     handle_spoiler_spacing (:674) need exactly three colons then whitespace,
//     so "::::" is untouched, but the closing rule ^:{3}\s*?$ (:675) rewrites
//     the exposed ":::" line to "\n:::\n", adding a blank line inside the code
//     block;
//   - markdown2's fenced-code-blocks (:1004-1018) matches the four-backtick
//     fence, so the paragraphs are "<p>:::: spoiler Ending\nhidden</p>" and
//     "<p>::::</p>";
//   - handle_lemmy_spoilers (:1047, :613-641) finds no ^<p>:{3}\s opening or
//     ^<p>:{3}\s*?</p>$ closing, so it changes nothing;
//   - allowlist_html (:1052) stashes <code> and applies the unanchored
//     re_spoiler (:349-350, re.S), whose :{3} takes the last three colons of
//     the opening "::::" and the first three of the closing one.
//
// PieFed therefore does open the spoiler, but in its asymmetric fallback
// markup and with a stray colon on each side. Read by hand from that source,
// after allowlist_html's BeautifulSoup parse (:449), where re_spoiler's stray
// </p> closes the div, details and outer p and the later </div></details> and
// </p> are dropped, PieFed stores:
//
//	<p>Literal *stars* and C:\dir</p>
//	<p>:<details><summary>Ending</summary><div class="spoiler_block"><p>hidden</p>
//	<pre><code>```
//
//	:::
//
//	</code></pre>
//	</div></details></p>:
//
// In plain text Tidepool backslash-escapes Markdown metacharacters, the stars
// and the backslash itself; markdown2 honours those escapes, so that half
// matches. A colon run in plain text is escaped too ("\:::"), so only a code
// block can widen the fence. Gap piefed-markdown-dialect-outbound (no fix
// chunk): the spoiler opens, with a ":" before and after it and an extra blank
// line inside the code block. The literals are Tidepool's output today,
// written out by hand from the rules above.
func piefedOutboundMarkdownDialect(t *testing.T) {
	const actorID = pfUserOrigin + "/ap/actor/" + pfPersonaDID
	const plaintext = "Literal *stars* and C:\\dir\n\nhidden\n```\n:::"
	spoilerStart := strings.Index(plaintext, "hidden")
	codeStart := strings.Index(plaintext, "```")
	facet := func(start int, feature map[string]any) map[string]any {
		return map[string]any{
			"index":    map[string]any{"byteStart": start, "byteEnd": len(plaintext)},
			"features": []any{feature},
		}
	}
	record := map[string]any{
		"$type":     "social.coves.community.postv2",
		"community": pfCommunityDID,
		"title":     "Dialect",
		"content":   plaintext,
		"facets": []any{
			facet(codeStart, map[string]any{"$type": "social.coves.richtext.facet#codeBlock"}),
			facet(spoilerStart, map[string]any{"$type": "social.coves.richtext.facet#spoiler", "reason": "Ending"}),
		},
		"createdAt": "2026-11-03T10:00:00.000Z",
	}
	atURI := pfPostATURI(pfPersonaDID, "3lzpfdialect1")
	out, err := NewTranslator(pfUserOrigin, "").Translate(actorID, consume.PostIntent{
		Op: "create", ATURI: atURI, ID: consume.ActivityID(pfUserOrigin, atURI, "create", 0),
		CommunityAPID: pfCommunityAPI,
		Snapshot:      postSnapshotAt(t, atURI, pfCommunityAPI, record),
	})
	require.NoError(t, err)
	var activity map[string]any
	require.NoError(t, json.Unmarshal(out.Payload, &activity))
	page := asMap(t, activity["object"], "Create.object")
	source := asMap(t, page["source"], "Page.source")

	assert.Equal(t, "Literal \\*stars\\* and C:\\\\dir\n\n"+
		":::: spoiler Ending\nhidden\n\n````\n```\n:::\n````\n::::",
		source["content"], "a four-colon fence that PieFed opens with a stray colon on each side")
	assert.Equal(t, "<p>Literal *stars* and C:\\dir</p>\n"+
		"<details>\n<summary>Ending</summary>\n<p>hidden</p>\n<pre><code>```\n:::</code></pre>\n</details>\n",
		page["content"], "the HTML Tidepool sends beside it, which PieFed replaces with its own render of source")
}

// pylovaOutboundSignatureShape (O1, E). The request headers of one Like
// delivered into the PyLova community, read off the wire and checked against
// PyLova 0.3.0's verifier. PyLova's HttpSignature (pylova
// app/activitypub/signature.py:236-519) is PieFed's but for the User-Agent of
// its own signed_request, so the rules are:
//   - Digest is "SHA-256=" + base64(sha256(body)) over the exact body bytes
//     (calculate_digest signature.py:300-309, compared verbatim in precheck
//     :389-391), computed here from the captured bytes;
//   - Date parses as an HTTP date within one hour of now (precheck :393-397);
//   - algorithm is rsa-sha256 (verify_request :412-416 also accepts hs2019);
//   - the signed headers are "(request-target) host date digest
//     content-type", the set PieFed's row pins, and the signature verifies
//     under headers_from_request (:312-332) against the key of the body's
//     actor (routes.py:661, :674), which piefedCheckRequest checks.
func pylovaOutboundSignatureShape(t *testing.T) {
	w := newPeerWorld(t, pylovaTarget)
	w.mint(t, pfPersonaDID, pfPersonaHandle)
	voteATURI := "at://" + pfPersonaDID + "/social.coves.feed.vote/3lzplsig0001"
	likeID := consume.ActivityID(pfUserOrigin, voteATURI, "create", 0)
	w.enqueue(t, pfPersonaDID, "", voteIntentFor(pylovaTarget, "create", voteATURI, "up", likeID, ""))
	drainWorker(t, context.Background(), w.worker)

	requests := w.piefed.requests()
	require.Len(t, requests, 1)
	request := requests[0]
	assert.Equal(t, "/inbox", request.path, "delivered to the Group's endpoints.sharedInbox")

	sum := sha256.Sum256(request.body)
	assert.Equal(t, "SHA-256="+base64.StdEncoding.EncodeToString(sum[:]), request.header.Get("Digest"),
		"Digest is over the exact body bytes")

	date, err := http.ParseTime(request.header.Get("Date"))
	require.NoError(t, err, "Date is an HTTP date")
	assert.WithinDuration(t, time.Now(), date, time.Hour, "Date is within one hour of now")

	params, err := piefedSignatureParams(request.header.Get("Signature"))
	require.NoError(t, err, "the Signature header has keyId, headers, signature and algorithm")
	assert.Equal(t, "rsa-sha256", params["algorithm"])
	assert.Equal(t, "(request-target) host date digest content-type", params["headers"])
	assert.Equal(t, ap.ContentTypeActivityJSON, request.header.Get("Content-Type"))
	assert.NoError(t, request.verifyErr, "the request passes PyLova's precheck and verify_request")
	assert.Equal(t, store.DeliveryStateDelivered, w.deliveryState(t, likeID))
}

// pylovaOutbound200MarksDelivered (O2, P, no fix chunk). PyLova answers 200
// for every signed activity before it is processed (pylova
// app/activitypub/routes.py:716-721: an empty body after process_inbox_request
// .delay()) and refuses the following later without telling the sender:
//
//	(a) a downvote from a persona that is not a member of the community. The
//	    gate applies only when the community's downvote_accept_mode is
//	    members-only (can_downvote, pylova app/utils.py:1797-1802; called for
//	    an inbound Dislike at routes.py:2293); a persona never joins, so it is
//	    never a member. Gap pylova-outbound-downvotes-gated-by-membership.
//	(b) a vote from a persona whose user_name is exactly 8 characters: PyLova
//	    stores a remote user's preferredUsername as user_name (util.py:1063)
//	    and cannot_vote (models.py:1248-1252) zeroes the vote's effect for a
//	    remote user with zero posts and zero replies there (models.py:2606,
//	    :2619), which a persona that only votes is. Gap
//	    pylova-outbound-votes-8char-personas-unscored.
//	(c) a post into a local_only Group: can_create_post (utils.py:1865,
//	    called at routes.py:2184) refuses a remote author. PyLova answers 403
//	    to a GET of that Group (routes.py:483-484), so the inbox is modelled
//	    as discovered before the flag was set (pylovaTarget.discoveredInboxes).
//	    That stand-in is the test's discoveredInboxResolver, not production's
//	    cachedInboxResolver (inbox_resolver.go:53-97): once that cache's TTL
//	    expires, the re-fetch gets the 403 and resolution fails, which this
//	    row does not pin. Gap pylova-outbound-200-for-silent-rejections,
//	    local_only half.
//	(d) a post from a persona PyLova has site-banned: can_create_post refuses
//	    a banned user (utils.py:1841). PyLova does send the ban: a bare
//	    moderator-signed site Block to every known instance inbox
//	    (app/shared/user.py:205 ban_from_site; app/shared/tasks/blocks.py:157-162,
//	    removeData false for a remote user). Tidepool does not record it as a
//	    ban of the native persona: the Block's subject is our persona, whose
//	    authority is not the signer's, so isSiteBanShape
//	    (internal/ingest/upstream_ban.go:143) fails and the direct-Block branch
//	    ignores it (internal/ingest/handler.go:319-333, ignoreDirectBlock with
//	    directBlockIgnoredReason). So Tidepool never learns of the ban and the
//	    persona looks fresh. Same gap, banned half.
//
// (c) and (d) are enqueued directly through EnqueueActivity, below the
// consumer's admission checks, so they pin the translator and worker only.
// Only the 200 is visible to Tidepool: each delivery is marked delivered and
// each vote's ledger row reads delivered.
func pylovaOutbound200MarksDelivered(t *testing.T) {
	w := newPeerWorld(t, pylovaTarget)
	ctx := context.Background()
	votes := store.NewOutboundVotes(w.conn)

	// (a) The non-member's downvote.
	w.mint(t, pfPersonaDID, pfPersonaHandle)
	downATURI := "at://" + pfPersonaDID + "/social.coves.feed.vote/3lzpldown001"
	dislikeID := consume.ActivityID(pfUserOrigin, downATURI, "create", 0)
	w.recordVote(t, pfPersonaDID, downATURI, "down", dislikeID)
	w.enqueue(t, pfPersonaDID, "", voteIntentFor(pylovaTarget, "create", downATURI, "down", dislikeID, ""))

	// (b) A vote from a persona whose served preferredUsername is 8
	// characters long.
	const eightDID = "did:plc:plpersonaeightchr0000000"
	eightActorID := w.mint(t, eightDID, "eightchr.coves.test")
	served, err := w.piefed.keys.FetchActor(ctx, eightActorID)
	require.NoError(t, err)
	require.Equal(t, "eightchr", served.PreferredUsername, "the persona PyLova stores as user_name")
	require.Len(t, served.PreferredUsername, 8)
	eightATURI := "at://" + eightDID + "/social.coves.feed.vote/3lzpleight01"
	likeID := consume.ActivityID(pfUserOrigin, eightATURI, "create", 0)
	w.recordVote(t, eightDID, eightATURI, "up", likeID)
	w.enqueue(t, eightDID, "", voteIntentFor(pylovaTarget, "create", eightATURI, "up", likeID, ""))

	// (c) A post into the local_only Group, whose document PyLova refuses.
	// ap.Client maps a 403 on an AP object to NotFoundError (client.go:990-1002),
	// so the status is read off the fake directly.
	groupGET := httptest.NewRecorder()
	w.piefed.ServeHTTP(groupGET, httptest.NewRequest(http.MethodGet, plLocalOnlyCommunityAPI, nil))
	require.Equal(t, http.StatusForbidden, groupGET.Code, "PyLova answers 403 to a GET of a local_only Group")
	_, err = NewInboxResolver(w.piefed.keys, time.Minute).ResolveInbox(ctx, plLocalOnlyCommunityAPI)
	require.ErrorIs(t, err, tidepoolerrors.ErrNotFound,
		"production's resolver, holding no inbox, cannot resolve the local_only Group")
	const localOnlyDID = "did:plc:pllocalonly00000000000000"
	localOnlyATURI := pfPostATURI(pfPersonaDID, "3lzpllocal001")
	localOnly := postIntentInto(t, plLocalOnlyCommunityAPI, localOnlyDID, "create", localOnlyATURI, "Local only", "body", 0)
	w.enqueueInto(t, plLocalOnlyCommunityAPI, pfPersonaDID, "", localOnly)

	// (d) A post from a persona PyLova has banned.
	const bannedDID = "did:plc:plpersonabanned00000000000"
	bannedActorID := w.mint(t, bannedDID, "banned.coves.test")
	bannedATURI := pfPostATURI(bannedDID, "3lzplbanned01")
	banned := postIntentInto(t, plCommunityAPI, plCommunityDID, "create", bannedATURI, "Banned", "body", 0)
	w.enqueue(t, bannedDID, "", banned)

	drainWorker(t, ctx, w.worker)

	byID := map[string]piefedRequest{}
	for _, request := range w.piefed.requests() {
		id := request.activity(t)["id"].(string)
		_, seen := byID[id]
		require.False(t, seen, "%s reached PyLova exactly once", id)
		byID[id] = request
		assert.Equal(t, "/inbox", request.path)
		assert.NoError(t, request.verifyErr, "every request passed PyLova's checks, so each got the 200")
	}
	require.Len(t, byID, 4, "each activity reached PyLova once")
	activityOf := func(id string) map[string]any {
		request, ok := byID[id]
		require.True(t, ok, "PyLova received %s", id)
		return request.activity(t)
	}

	dislike := activityOf(dislikeID)
	assert.Equal(t, "Dislike", dislike["type"], "(a) the downvote is a Dislike")
	assert.Equal(t, plRemotePost, dislike["object"], "(a) the Dislike's subject is the PyLova post")
	like := activityOf(likeID)
	assert.Equal(t, "Like", like["type"], "(b) the upvote is a Like")
	assert.Equal(t, plRemotePost, like["object"], "(b) the Like's subject is the PyLova post")
	assert.Equal(t, eightActorID, like["actor"], "(b) the Like is sent by the 8-character persona")

	localOnlyBody := activityOf(localOnly.ID)
	assert.Equal(t, plLocalOnlyCommunityAPI, localOnlyBody["audience"], "(c) the Create names the local_only Group")
	assert.Equal(t, []any{plLocalOnlyCommunityAPI}, localOnlyBody["cc"], "(c) the Create cc's the local_only Group")
	localOnlyPage := asMap(t, localOnlyBody["object"], "(c) Create.object")
	assert.Equal(t, plLocalOnlyCommunityAPI, localOnlyPage["audience"], "(c) the Page names the local_only Group")

	bannedBody := activityOf(banned.ID)
	assert.Equal(t, "Create", bannedBody["type"])
	assert.Equal(t, bannedActorID, bannedBody["actor"], "(d) the Create is sent by the banned persona")
	assert.Equal(t, plCommunityAPI, bannedBody["audience"], "(d) the Create names the PyLova community")
	for _, id := range []string{dislikeID, likeID, localOnly.ID, banned.ID} {
		assert.Equal(t, store.DeliveryStateDelivered, w.deliveryState(t, id), "%s is delivered", id)
	}
	for _, voteATURI := range []string{downATURI, eightATURI} {
		vote, err := votes.GetByATURI(ctx, voteATURI)
		require.NoError(t, err)
		assert.Equal(t, store.DeliveredStateDelivered, vote.DeliveredState, "%s: the vote ledger reads delivered", voteATURI)
	}
}

// ---------------------------------------------------------------------------
// Mbin 1.11.0 rows
// ---------------------------------------------------------------------------

const (
	mbPersonaActor = "https://coves.test/ap/actor/did:plc:pfpersonaalice00000000000"
	mbBobDID       = "did:plc:mbpersonabob000000000000"
)

// mbinOutboundPersonaWebfinger (O1, E). Mbin resolves a remote actor through
// WebFinger and takes as its profile id only a link whose rel is "self" and
// whose type is exactly "application/activity+json", with an href
// (src/Service/ActivityPub/Webfinger/WebFinger.php:86-95 isLinkProfileId); it
// asks over https (WebFingerFactory.php:30, scheme 'https'). The persona's
// JRD, served by the real personas service (internal/personas/serving.go:446-456),
// carries such a link whose href is the persona's actor at its https origin.
func mbinOutboundPersonaWebfinger(t *testing.T) {
	w := newPeerWorld(t, mbinTarget)
	w.mint(t, pfPersonaDID, pfPersonaHandle)

	resp, err := w.httpClient.Get("https://coves.test/.well-known/webfinger?resource=acct:alice@coves.test")
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	var jrd struct {
		Subject string `json:"subject"`
		Links   []struct {
			Rel  string `json:"rel"`
			Type string `json:"type"`
			Href string `json:"href"`
		} `json:"links"`
	}
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&jrd))
	assert.Equal(t, "acct:alice@coves.test", jrd.Subject)

	var profileIDs []string
	for _, link := range jrd.Links {
		if link.Rel == "self" && link.Type == "application/activity+json" && link.Href != "" {
			profileIDs = append(profileIDs, link.Href)
		}
	}
	assert.Equal(t, []string{mbPersonaActor}, profileIDs,
		"exactly one link passes isLinkProfileId, and its href is the persona at https://coves.test")
}

// mbinOutboundAcceptHeader (O2, E). Mbin routes a request to its ActivityPub
// controllers only when the FIRST acceptable content type is one of
// application/activity+json, application/ld+json, application/json or the
// ld+json activitystreams profile (config/services.yaml:27
// kbin_ap_route_condition); anything else gets the HTML frontend. Tidepool's
// GETs through the real ap.Client (internal/ap/client.go:930) of the magazine
// (production NewInboxResolver's FetchActor) and of an entry (FetchObject)
// arrive with Accept "application/activity+json".
func mbinOutboundAcceptHeader(t *testing.T) {
	w := newPeerWorld(t, mbinTarget)
	ctx := context.Background()

	inbox, err := NewInboxResolver(w.client, time.Minute).ResolveInbox(ctx, mbCommunityAPI)
	require.NoError(t, err)
	assert.Equal(t, "https://mbin.test/f/inbox", inbox)
	entry, err := w.client.FetchObject(ctx, "https://mbin.test/m/tech/t/42")
	require.NoError(t, err)
	assert.Equal(t, "Page", entry.Type)

	// Every GET Mbin received is checked, not one per path: a second GET of
	// the same path with another Accept would get Mbin's HTML frontend.
	fetched := map[string]int{}
	for i, fetch := range w.piefed.fetches() {
		fetched[fetch.path]++
		accept := fetch.header.Get("Accept")
		assert.Equal(t, "application/activity+json", accept,
			"GET #%d %s: the whole Accept header", i, fetch.path)
		first, _, _ := strings.Cut(accept, ",")
		assert.Equal(t, "application/activity+json", strings.TrimSpace(first),
			"GET #%d %s: the first acceptable type is one Mbin routes to ActivityPub", i, fetch.path)
	}
	for _, path := range []string{"/m/tech", "/m/tech/t/42"} {
		assert.Equal(t, 1, fetched[path], "Mbin received exactly one GET of %s", path)
	}
}

// mbinWireIDs is what Mbin's SignatureValidator reads off one captured
// request: the Signature keyId, the payload id and the payload actor.
type mbinWireIDs struct {
	keyID, id, actor, activityType string
	verifyErr                      error
}

// mbinPersonaSendsLikeAndCreate mints alice under the world's persona origin,
// sends a Like of the Mbin entry and a Create{Page} into the magazine through
// the real enqueuer and worker, with activity ids minted the way the consumer
// mints them (consume.ActivityID with AP_USER_ORIGIN, internal/consume/
// votes.go:139), and returns the two requests Mbin received, keyed by type.
func mbinPersonaSendsLikeAndCreate(t *testing.T, w *piefedWorld) map[string]mbinWireIDs {
	t.Helper()
	w.mint(t, pfPersonaDID, pfPersonaHandle)
	voteATURI := "at://" + pfPersonaDID + "/social.coves.feed.vote/3lzmbids0001"
	likeID := consume.ActivityID(w.userOrigin, voteATURI, "create", 0)
	w.enqueue(t, pfPersonaDID, "", voteIntentFor(w.target, "create", voteATURI, "up", likeID, ""))
	postATURI := pfPostATURI(pfPersonaDID, "3lzmbids0002")
	w.enqueue(t, pfPersonaDID, "", postIntentFrom(t, w.userOrigin, mbCommunityAPI, mbCommunityDID,
		"create", postATURI, "A native post", "body", 0))
	drainWorker(t, context.Background(), w.worker)

	byType := map[string]mbinWireIDs{}
	for _, request := range w.piefed.requests() {
		assert.Equal(t, "/f/inbox", request.path, "delivered to the magazine's endpoints.sharedInbox")
		activity := request.activity(t)
		ids := mbinWireIDs{verifyErr: request.verifyErr}
		ids.id, _ = activity["id"].(string)
		ids.actor, _ = activity["actor"].(string)
		ids.activityType, _ = activity["type"].(string)
		for _, item := range strings.Split(request.header.Get("Signature"), ",") {
			if name, value, ok := strings.Cut(item, "="); ok && name == "keyId" {
				ids.keyID = strings.Trim(value, `"`)
			}
		}
		_, seen := byType[ids.activityType]
		require.False(t, seen, "one %s reached Mbin", ids.activityType)
		byType[ids.activityType] = ids
		assert.Equal(t, store.DeliveryStateDelivered, w.deliveryState(t, ids.id), "%s is delivered", ids.activityType)
	}
	require.Len(t, byType, 2, "the Like and the Create each reached Mbin once")
	return byType
}

// mbinOutboundHTTPSIDs (O3, E), persona half. Mbin rejects an activity unless
// the keyId and the id are https (SignatureValidator.php:54, :60, validateUrl
// :135-146) and the keyId's host equals the actor's host (:69-87) and the id's
// host (:90-93, :106-111). With AP_USER_ORIGIN https://coves.test, a persona's
// Like and Create carry one https origin in all three. The bridge actor's
// Follow, built by internal/ingest (follow.go:743-760), is the ingest runner's
// mbin/outbound/mbin_https_ids_bridge_follow.
func mbinOutboundHTTPSIDs(t *testing.T) {
	w := newPeerWorld(t, mbinTarget)
	byType := mbinPersonaSendsLikeAndCreate(t, w)
	for _, activityType := range []string{"Like", "Create"} {
		ids, ok := byType[activityType]
		require.True(t, ok, "Mbin received a %s", activityType)
		assert.Equal(t, mbPersonaActor+"#main-key", ids.keyID, "%s keyId", activityType)
		assert.Equal(t, mbPersonaActor, ids.actor, "%s actor", activityType)
		assert.Regexp(t, `^https://coves\.test/ap/activity/[0-9a-f]{64}$`, ids.id, "%s id", activityType)
		assert.NoError(t, ids.verifyErr, "%s passes Mbin's keyId/id/actor checks", activityType)
	}
}

// mbinOutbound200MarksDelivered (O4, P, no fix chunk). Mbin's
// SharedInboxController answers 200 for every POST before reading it
// (src/Controller/ActivityPub/SharedInboxController.php:37-47) and decides
// later, in its message handlers, without telling the sender:
//   - a Dislike is dropped whenever the instance's downvotes mode is Disabled
//     (src/MessageHandler/ActivityPub/Inbox/DislikeHandler.php:58-60), gap
//     mbin-outbound-dislike-silently-dropped;
//   - a Like is recorded as a favourite (LikeHandler.php:62-71,
//     favouriteManager->toggle TYPE_LIKE), not as an upvote, gap
//     mbin-outbound-like-becomes-favourite.
//
// The inbox is resolved through production's NewInboxResolver, whose
// same-authority check accepts /f/inbox on the magazine's host. Tidepool can
// only see the 200: both deliveries are marked delivered and both votes'
// ledger rows read delivered (gap mbin-inbox-always-200). Both requests pass
// Mbin's later id checks, so each does reach its handler.
func mbinOutbound200MarksDelivered(t *testing.T) {
	w := newPeerWorld(t, mbinTarget)
	ctx := context.Background()

	w.mint(t, pfPersonaDID, pfPersonaHandle)
	downATURI := "at://" + pfPersonaDID + "/social.coves.feed.vote/3lzmbdown001"
	dislikeID := consume.ActivityID(pfUserOrigin, downATURI, "create", 0)
	w.recordVote(t, pfPersonaDID, downATURI, "down", dislikeID)
	w.enqueue(t, pfPersonaDID, "", voteIntentFor(mbinTarget, "create", downATURI, "down", dislikeID, ""))

	w.mint(t, mbBobDID, "bob.coves.test")
	upATURI := "at://" + mbBobDID + "/social.coves.feed.vote/3lzmbup00001"
	likeID := consume.ActivityID(pfUserOrigin, upATURI, "create", 0)
	w.recordVote(t, mbBobDID, upATURI, "up", likeID)
	w.enqueue(t, mbBobDID, "", voteIntentFor(mbinTarget, "create", upATURI, "up", likeID, ""))

	drainWorker(t, ctx, w.worker)

	byID := map[string]piefedRequest{}
	for _, request := range w.piefed.requests() {
		id := request.activity(t)["id"].(string)
		_, seen := byID[id]
		require.False(t, seen, "%s reached Mbin exactly once", id)
		byID[id] = request
		assert.Equal(t, "/f/inbox", request.path, "delivered to the magazine's endpoints.sharedInbox")
		assert.NoError(t, request.verifyErr, "the request passes Mbin's id checks and reaches its handler")
	}
	require.Len(t, byID, 2, "the Dislike and the Like each reached Mbin once")
	dislike := byID[dislikeID].activity(t)
	assert.Equal(t, "Dislike", dislike["type"])
	assert.Equal(t, "https://mbin.test/m/tech/t/42", dislike["object"])
	like := byID[likeID].activity(t)
	assert.Equal(t, "Like", like["type"])
	assert.Equal(t, "https://mbin.test/m/tech/t/42", like["object"])

	votes := store.NewOutboundVotes(w.conn)
	for _, c := range []struct{ id, voteATURI string }{{dislikeID, downATURI}, {likeID, upATURI}} {
		assert.Equal(t, store.DeliveryStateDelivered, w.deliveryState(t, c.id), "%s is delivered", c.id)
		vote, err := votes.GetByATURI(ctx, c.voteATURI)
		require.NoError(t, err)
		assert.Equal(t, store.DeliveredStateDelivered, vote.DeliveredState, "%s: the vote ledger reads delivered", c.voteATURI)
	}
}

// mbinOutboundHTTPSchemeIDs (O5, P, no fix chunk), persona half. Gap
// mbin-https-only-blocks-http-dev (the reconstructed 84th gap): Mbin rejects
// any keyId or activity id that is not https (SignatureValidator.php:54, :60,
// validateUrl :135-146) and WebFingers over https (WebFingerFactory.php:30).
// The dev/e2e config sets AP_USER_ORIGIN=http://coves-users
// (docker-compose.e2e.yml:203; the persona origin, cmd/tidepool/main.go:976,
// :1022). Under an http persona origin (http://coves.test here) a persona's
// Like and Create carry http:// keyId, id and actor; Mbin still answers 200
// (SharedInboxController.php:37-47) and then rejects each with "Necessary
// supplied URL does not use HTTPS.", so Tidepool marks both delivered. The
// bridge actor's Follow under BRIDGE_SCHEME=http (docker-compose.e2e.yml:154)
// is the ingest runner's mbin/outbound/mbin_http_scheme_ids_bridge_follow.
func mbinOutboundHTTPSchemeIDs(t *testing.T) {
	target := mbinTarget
	target.userOrigin = "http://coves.test"
	w := newPeerWorld(t, target)
	byType := mbinPersonaSendsLikeAndCreate(t, w)
	const actor = "http://coves.test/ap/actor/did:plc:pfpersonaalice00000000000"
	for _, activityType := range []string{"Like", "Create"} {
		ids, ok := byType[activityType]
		require.True(t, ok, "Mbin received a %s", activityType)
		assert.Equal(t, actor+"#main-key", ids.keyID, "%s keyId", activityType)
		assert.Equal(t, actor, ids.actor, "%s actor", activityType)
		assert.Regexp(t, `^http://coves\.test/ap/activity/[0-9a-f]{64}$`, ids.id, "%s id", activityType)
		assert.EqualError(t, ids.verifyErr, "Necessary supplied URL does not use HTTPS.",
			"P pin (mbin-https-only-blocks-http-dev): Mbin rejects the %s after its 200", activityType)
	}
}
