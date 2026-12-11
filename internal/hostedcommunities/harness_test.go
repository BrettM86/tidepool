package hostedcommunities_test

import (
	"context"
	"crypto/rsa"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/consume"
	"tidepool/internal/groupcache"
	"tidepool/internal/hostedcommunities"
	"tidepool/internal/identity"
	"tidepool/internal/outbound"
	"tidepool/internal/personas"
	"tidepool/internal/store"
	"tidepool/internal/testutil"
)

const (
	userOrigin  = "https://coves.social"
	userHost    = "coves.social"
	instanceDID = "did:web:coves.social"

	servicePersonID = "https://coves.social/ap/actor/did:tidepool:moderation"
)

// testKEK seals actor RSA keys (32 bytes, AES-256).
var testKEK = []byte("0123456789abcdef0123456789abcdef")

// fakeRole is one roleView the fake AppView's getModerators answers.
type fakeRole struct {
	Subject   string
	Role      string // "owner" or "moderator"
	CreatedAt string
}

// fakeCommunity is one community the fake AppView knows.
type fakeCommunity struct {
	DID             string
	Handle          string
	Name            string
	DisplayName     string
	Description     string
	Avatar          string
	Banner          string
	ContentWarnings []string
	HostedBy        string
	ListVisibility  string // visibility in social.coves.community.list
	GetVisibility   string // visibility in social.coves.community.get
	Status          string // "" for live, "removed" when the instance removed it
	SubscriberCount int64
	// CountShape is how community.get carries the subscriber count:
	// countTopLevel (the zero value) is what Coves's AppView answers
	// (CommunityViewDetailed.SubscriberCount), countNested is the lexicon's
	// stats.subscriberCount, and countMissing leaves it out.
	CountShape     countShape
	FailModerators bool // getModerators answers 500
	Roster         []fakeRole
	// GetFault is how community.get fails for this community: getAnswers
	// (the zero value) answers the view.
	GetFault getFault
}

type getFault int

const (
	getAnswers getFault = iota
	// getNotFound answers 404 with Coves's NotFound error body.
	getNotFound
	// getServerError answers 500.
	getServerError
	// getHangUp closes the connection without answering.
	getHangUp
	// getNotFoundHTML answers 404 with an HTML page, as a proxy in front of
	// the AppView does, not an XRPC error body.
	getNotFoundHTML
)

type countShape int

const (
	countTopLevel countShape = iota
	countNested
	countMissing
)

// fakeAppView is an httptest Coves AppView answering community.list (paged by
// cursor), community.get and community.getModerators in the wire shapes the
// Coves AppView sends (coves internal/core/communities CommunityViewDetailed:
// subscriberCount at the top level). It ignores list filter params.
type fakeAppView struct {
	server *httptest.Server

	mu          sync.Mutex
	pages       [][]string // community DIDs per list page, in order
	communities map[string]*fakeCommunity
	failGet     bool
	failList    bool
	requests    int
	// requestsByPath counts requests by path and community parameter
	// (requestsFor).
	requestsByPath map[string]int
	// limit, when set, is asked about every request (under mu) and makes the
	// AppView answer 429 as Coves's rate limiter does: text/plain body, and a
	// Retry-After header only when retryAfter is not "".
	limit       func(r *http.Request) (limited bool, retryAfter string)
	rateLimited int
	// beforeServe, when set, runs before each request is answered, outside
	// mu, so it may itself make AppView requests.
	beforeServe func(r *http.Request)
}

func newFakeAppView(t *testing.T, pages [][]*fakeCommunity) *fakeAppView {
	t.Helper()
	f := &fakeAppView{communities: map[string]*fakeCommunity{}, requestsByPath: map[string]int{}}
	for _, page := range pages {
		var dids []string
		for _, c := range page {
			f.communities[c.DID] = c
			dids = append(dids, c.DID)
		}
		f.pages = append(f.pages, dids)
	}
	f.server = httptest.NewServer(http.HandlerFunc(f.serve))
	t.Cleanup(f.server.Close)
	return f
}

func (f *fakeAppView) URL() string { return f.server.URL }

// requestCount is how many requests the AppView has answered.
func (f *fakeAppView) requestCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.requests
}

// requestsFor is how many requests the AppView has had for path with the
// community parameter community ("" for none, as community.list sends).
func (f *fakeAppView) requestsFor(path, community string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.requestsByPath[path+"?"+community]
}

// requestedPaths lists the path of every request the AppView has had.
func (f *fakeAppView) requestedPaths() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	paths := []string{}
	for key := range f.requestsByPath {
		path, _, _ := strings.Cut(key, "?")
		paths = append(paths, path)
	}
	return paths
}

// setLimit installs (nil removes) the AppView's rate-limit decision.
func (f *fakeAppView) setLimit(limit func(r *http.Request) (limited bool, retryAfter string)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.limit = limit
}

// rateLimitedCount is how many requests the AppView answered 429.
func (f *fakeAppView) rateLimitedCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.rateLimited
}

func (f *fakeAppView) setSubscriberCount(did string, count int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.communities[did].SubscriberCount = count
}

func (f *fakeAppView) setRoster(did string, roster []fakeRole) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.communities[did].Roster = roster
}

func (f *fakeAppView) setDisplayName(did, displayName string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.communities[did].DisplayName = displayName
}

// edit changes the community did as the AppView serves it.
func (f *fakeAppView) edit(did string, mutate func(*fakeCommunity)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	mutate(f.communities[did])
}

func (f *fakeAppView) setCountShape(did string, shape countShape) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.communities[did].CountShape = shape
}

func (f *fakeAppView) setFailModerators(did string, fail bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.communities[did].FailModerators = fail
}

func (f *fakeAppView) setGetVisibility(did, visibility string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.communities[did].GetVisibility = visibility
}

func (f *fakeAppView) setHostedBy(did, hostedBy string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.communities[did].HostedBy = hostedBy
}

func (f *fakeAppView) setStatus(did, status string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.communities[did].Status = status
}

func (f *fakeAppView) setGetFault(did string, fault getFault) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.communities[did].GetFault = fault
}

// unlist removes did from every list page; community.get still knows it.
func (f *fakeAppView) unlist(did string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for i, page := range f.pages {
		f.pages[i] = slices.DeleteFunc(slices.Clone(page), func(d string) bool { return d == did })
	}
}

func (f *fakeAppView) setFailGet(fail bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failGet = fail
}

func (f *fakeAppView) setFailList(fail bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failList = fail
}

// setBeforeServe installs (nil removes) the hook run before each request.
func (f *fakeAppView) setBeforeServe(hook func(r *http.Request)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.beforeServe = hook
}

func (f *fakeAppView) serve(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	hook := f.beforeServe
	f.mu.Unlock()
	if hook != nil {
		hook(r)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.requests++
	f.requestsByPath[r.URL.Path+"?"+r.URL.Query().Get("community")]++
	if f.limit != nil {
		if limited, retryAfter := f.limit(r); limited {
			f.rateLimited++
			if retryAfter != "" {
				w.Header().Set("Retry-After", retryAfter)
			}
			http.Error(w, "Rate limit exceeded. Please try again later.", http.StatusTooManyRequests)
			return
		}
	}
	switch r.URL.Path {
	case "/xrpc/social.coves.community.list":
		if f.failList {
			http.Error(w, `{"error":"InternalServerError"}`, http.StatusInternalServerError)
			return
		}
		page := 0
		if cursor := r.URL.Query().Get("cursor"); cursor != "" {
			n, err := strconv.Atoi(cursor)
			if err != nil || n < 0 || n >= len(f.pages) {
				http.Error(w, `{"error":"InvalidRequest"}`, http.StatusBadRequest)
				return
			}
			page = n
		}
		views := []map[string]any{}
		for _, did := range f.pages[page] {
			c := f.communities[did]
			views = append(views, map[string]any{
				"did":             c.DID,
				"handle":          c.Handle,
				"name":            c.Name,
				"displayName":     c.DisplayName,
				"visibility":      c.ListVisibility,
				"subscriberCount": c.SubscriberCount,
			})
		}
		out := map[string]any{"communities": views}
		if page+1 < len(f.pages) {
			out["cursor"] = strconv.Itoa(page + 1)
		}
		writeJSON(w, out)
	case "/xrpc/social.coves.community.get":
		if f.failGet {
			http.Error(w, `{"error":"InternalServerError"}`, http.StatusInternalServerError)
			return
		}
		c, ok := f.communities[r.URL.Query().Get("community")]
		if !ok {
			http.Error(w, `{"error":"CommunityNotFound"}`, http.StatusNotFound)
			return
		}
		switch c.GetFault {
		case getAnswers:
		case getNotFound:
			http.Error(w, `{"error":"NotFound","message":"community not found"}`, http.StatusNotFound)
			return
		case getServerError:
			http.Error(w, `{"error":"InternalServerError"}`, http.StatusInternalServerError)
			return
		case getNotFoundHTML:
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, "<html><body><h1>404 Not Found</h1></body></html>")
			return
		case getHangUp:
			conn, _, err := w.(http.Hijacker).Hijack()
			if err == nil {
				_ = conn.Close()
			}
			return
		}
		view := map[string]any{
			"did":         c.DID,
			"handle":      c.Handle,
			"name":        c.Name,
			"displayName": c.DisplayName,
			"description": c.Description,
			"hostedBy":    c.HostedBy,
			"visibility":  c.GetVisibility,
			"createdAt":   "2026-11-01T00:00:00Z",
		}
		switch c.CountShape {
		case countTopLevel:
			view["subscriberCount"] = c.SubscriberCount
		case countNested:
			view["stats"] = map[string]any{"subscriberCount": c.SubscriberCount}
		case countMissing:
		}
		if c.Avatar != "" {
			view["avatar"] = c.Avatar
		}
		if c.Banner != "" {
			view["banner"] = c.Banner
		}
		if len(c.ContentWarnings) > 0 {
			view["contentWarnings"] = c.ContentWarnings
		}
		if c.Status != "" {
			view["status"] = c.Status
		}
		writeJSON(w, view)
	case "/xrpc/social.coves.community.getModerators":
		c, ok := f.communities[r.URL.Query().Get("community")]
		if !ok {
			http.Error(w, `{"error":"CommunityNotFound"}`, http.StatusNotFound)
			return
		}
		if c.FailModerators {
			http.Error(w, `{"error":"InternalServerError"}`, http.StatusInternalServerError)
			return
		}
		out := map[string]any{"community": c.DID}
		moderators := []map[string]any{}
		for _, role := range c.Roster {
			view := map[string]any{"subject": role.Subject, "role": role.Role, "createdAt": role.CreatedAt}
			if role.Role == "owner" {
				out["owner"] = view
				continue
			}
			moderators = append(moderators, view)
		}
		out["moderators"] = moderators
		writeJSON(w, out)
	default:
		http.NotFound(w, r)
	}
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

// fakeResolver resolves member DIDs from a fixed map. A DID missing from it
// fails transiently, as an outage does; a DID mapped to permanentMismatch
// fails permanently, as a handle naming another DID does.
type fakeResolver map[string]string

// permanentMismatch is the fakeResolver value for a handle whose binding is
// permanently refused.
const permanentMismatch = "!permanent-mismatch"

func (r fakeResolver) ResolveDIDHandle(_ context.Context, did string) (string, error) {
	handle, ok := r[did]
	if !ok {
		return "", fmt.Errorf("fake resolver: no handle for %s", did)
	}
	if handle == permanentMismatch {
		return "", fmt.Errorf("%w: fake resolver: handle of %s claims another DID", consume.ErrPermanentEvent, did)
	}
	return handle, nil
}

// manualClock is a controllable Options.Now.
type manualClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *manualClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *manualClock) Set(now time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = now
}

// hostedTestDB returns a migrated database with the actor and hosted tables
// emptied.
func hostedTestDB(t *testing.T) *sql.DB {
	t.Helper()
	database := testutil.DB(t)
	testutil.Truncate(t, database, "ap_actors", "federation_prefs")
	testutil.TruncateIfExists(t, database, "hosted_communities", "hosted_community_roles", "hosted_community_bans")
	return database
}

// newPersonasService builds a personas service with the federation switch on
// and ensures the service moderation Person.
func newPersonasService(t *testing.T, database *sql.DB) (*personas.Service, *identity.Custodian) {
	t.Helper()
	return newCachedPersonasService(t, database, nil)
}

// newCachedPersonasService is newPersonasService serving Groups through
// cache (nil: no cache).
func newCachedPersonasService(t *testing.T, database *sql.DB, cache *groupcache.Cache) (*personas.Service, *identity.Custodian) {
	t.Helper()
	custodian, err := identity.NewCustodian(testKEK)
	require.NoError(t, err)
	svc, err := personas.New(personas.Options{
		DB:                        database,
		Custodian:                 custodian,
		UserOrigin:                userOrigin,
		NativeCommunityFederation: true,
		GroupCache:                cache,
	})
	require.NoError(t, err)
	_, err = svc.EnsureModerationPerson(t.Context())
	require.NoError(t, err)
	return svc, custodian
}

func newReconciler(t *testing.T, opts hostedcommunities.Options) *hostedcommunities.Reconciler {
	t.Helper()
	if opts.HTTPClient == nil {
		opts.HTTPClient = ap.NewGuardedHTTPClient(true, 5*time.Second)
	}
	opts.InstanceDID = instanceDID
	opts.Enabled = true
	if opts.GroupDeliveries == nil {
		opts.GroupDeliveries = newGroupEnqueuer(t, opts.DB)
	}
	r, err := hostedcommunities.NewReconciler(opts)
	require.NoError(t, err)
	require.NotNil(t, r)
	return r
}

// serveOnUserOrigin drives the personas handler with Host set to the user
// origin.
func serveOnUserOrigin(h http.Handler, method, target string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, "https://"+userHost+target, nil)
	req.Host = userHost
	req.Header.Set("Accept", ap.ContentTypeActivityJSON)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

// groupDocument fetches a Group's served actor document.
func groupDocument(t *testing.T, svc http.Handler, communityDID string) map[string]any {
	t.Helper()
	rec := serveOnUserOrigin(svc, http.MethodGet, "/ap/actor/"+communityDID)
	require.Equal(t, http.StatusOK, rec.Code, "body=%s", rec.Body.String())
	var doc map[string]any
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &doc), "body=%s", rec.Body.String())
	return doc
}

// moderatorsOf fetches a Group's served moderators collection items.
func moderatorsOf(t *testing.T, svc http.Handler, communityDID string) []string {
	t.Helper()
	rec := serveOnUserOrigin(svc, http.MethodGet, "/ap/actor/"+communityDID+"/moderators")
	require.Equal(t, http.StatusOK, rec.Code, "body=%s", rec.Body.String())
	var collection struct {
		OrderedItems []string `json:"orderedItems"`
	}
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &collection), "body=%s", rec.Body.String())
	return collection.OrderedItems
}

// followersOf fetches a Group's served followers collection, numbers kept as
// json.Number so an integer is told apart from a float or a string.
func followersOf(t *testing.T, svc http.Handler, communityDID string) map[string]any {
	t.Helper()
	rec := serveOnUserOrigin(svc, http.MethodGet, "/ap/actor/"+communityDID+"/followers")
	require.Equal(t, http.StatusOK, rec.Code, "body=%s", rec.Body.String())
	decoder := json.NewDecoder(rec.Body)
	decoder.UseNumber()
	var doc map[string]any
	require.NoError(t, decoder.Decode(&doc))
	return doc
}

// personaID is the actor id of the Person minted for did.
func personaID(t *testing.T, database *sql.DB, did string) string {
	t.Helper()
	var actorID string
	require.NoError(t, database.QueryRowContext(t.Context(),
		`SELECT actor_id FROM ap_actors WHERE did = $1 AND kind = 'person'`, did).Scan(&actorID),
		"no Person row for %s", did)
	return actorID
}

// optOut records that did opted out of federation.
func optOut(t *testing.T, database *sql.DB, did string) {
	t.Helper()
	_, err := store.NewFederationPrefs(database).Upsert(t.Context(), store.FederationPref{
		DID:     did,
		Enabled: false,
		Source:  store.FederationPrefSourceRecord,
	})
	require.NoError(t, err)
}

// consumeFederationOptOut applies did's social.coves.bridge.federation
// opt-out commit (enabled false, soft tier) through the production
// consumer, as Jetstream delivers it.
func consumeFederationOptOut(t *testing.T, f *recordsFixture, did string) {
	t.Helper()
	testutil.TruncateIfExists(t, f.db, "jetstream_record_revs", "jetstream_dead_letters", "repo_state")
	dispatcher, err := consume.NewDispatcher(consume.Options{
		DB:         f.db,
		Actors:     f.svc,
		Enqueuer:   newGroupEnqueuer(t, f.db),
		Resolver:   f.resolver,
		UserOrigin: userOrigin,
	})
	require.NoError(t, err)
	require.NoError(t, dispatcher.HandleEvent(t.Context(), &consume.JetstreamEvent{
		DID:    did,
		Kind:   "commit",
		TimeUS: 7200,
		Commit: &consume.CommitEvent{
			Rev:        "3mhcfedrev01",
			Operation:  "create",
			Collection: consume.CollectionFederation,
			RKey:       "self",
			CID:        "bafyreievgu2ty7qbiaaom5zhmkznsnajuzideek3lo7e65dwqlrvrxnmo4",
			Record: map[string]any{
				"$type":        consume.CollectionFederation,
				"enabled":      false,
				"deleteRemote": false,
			},
		},
	}), "consume %s's federation opt-out", did)
	var enabled bool
	require.NoError(t, f.db.QueryRowContext(t.Context(),
		`SELECT enabled FROM federation_prefs WHERE did = $1`, did).Scan(&enabled), "the opt-out of %s is recorded", did)
	require.False(t, enabled, "%s opted out", did)
}

// groupRowCount is how many Group rows ap_actors holds for did.
func groupRowCount(t *testing.T, database *sql.DB, did string) int {
	t.Helper()
	var n int
	require.NoError(t, database.QueryRowContext(t.Context(),
		`SELECT count(*) FROM ap_actors WHERE did = $1 AND kind = 'group'`, did).Scan(&n))
	return n
}

// personaRowCount is how many Person rows ap_actors holds for did.
func personaRowCount(t *testing.T, database *sql.DB, did string) int {
	t.Helper()
	var n int
	require.NoError(t, database.QueryRowContext(t.Context(),
		`SELECT count(*) FROM ap_actors WHERE did = $1 AND kind = 'person'`, did).Scan(&n))
	return n
}

// groupIdentity is a Group's actor id and published public key.
type groupIdentity struct {
	ActorID   string
	PublicKey string
}

func groupIdentityOf(t *testing.T, database *sql.DB, did string) groupIdentity {
	t.Helper()
	var id groupIdentity
	require.NoError(t, database.QueryRowContext(t.Context(),
		`SELECT actor_id, public_key_pem FROM ap_actors WHERE did = $1 AND kind = 'group'`, did).
		Scan(&id.ActorID, &id.PublicKey), "no Group row for %s", did)
	return id
}

// frozenAt reads hosted_communities.frozen_at for did.
func frozenAt(t *testing.T, database *sql.DB, did string) sql.NullTime {
	t.Helper()
	var at sql.NullTime
	require.NoError(t, database.QueryRowContext(t.Context(),
		`SELECT frozen_at FROM hosted_communities WHERE did = $1`, did).Scan(&at), "no hosted row for %s", did)
	return at
}

// visibilityOf reads hosted_communities.visibility for did.
func visibilityOf(t *testing.T, database *sql.DB, did string) string {
	t.Helper()
	var visibility string
	require.NoError(t, database.QueryRowContext(t.Context(),
		`SELECT visibility FROM hosted_communities WHERE did = $1`, did).Scan(&visibility), "no hosted row for %s", did)
	return visibility
}

// failWrites installs a trigger named name that makes every row write to
// table matching condition (a trigger WHEN clause over NEW) fail, so a test
// can fail one statement of a multi-write step. The returned func removes it;
// it is also removed when the test ends.
func failWrites(t *testing.T, database *sql.DB, name, table, condition string) func() {
	t.Helper()
	_, err := database.ExecContext(t.Context(), fmt.Sprintf(`
		CREATE FUNCTION %[1]s() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN RAISE EXCEPTION 'injected write failure (%[1]s)'; END $$;
		CREATE TRIGGER %[1]s BEFORE INSERT OR UPDATE ON %[2]s
			FOR EACH ROW WHEN (%[3]s) EXECUTE FUNCTION %[1]s();`, name, table, condition))
	require.NoError(t, err)
	var once sync.Once
	drop := func() {
		once.Do(func() {
			_, err := database.ExecContext(context.Background(), fmt.Sprintf(
				`DROP TRIGGER IF EXISTS %[1]s ON %[2]s; DROP FUNCTION IF EXISTS %[1]s();`, name, table))
			require.NoError(t, err)
		})
	}
	t.Cleanup(drop)
	return drop
}

// ---------------------------------------------------------------------------
// Group lifecycle announces: a records fixture whose reconciler enqueues
// through the real outbound enqueuer, followers on two hosts, inboxes that
// verify the Group's signature, and the real delivery worker.
// ---------------------------------------------------------------------------

// Follower hosts of the announcing fixture.
const (
	followerAliceID = "https://a.test/u/alice"
	followerBobID   = "https://b.test/u/bob"
	followerInboxA  = "https://a.test/inbox"
	followerInboxB  = "https://b.test/inbox"
)

// newAnnouncingFixture is newRecordsFixture whose reconciler enqueues the
// Group's activities through the real outbound enqueuer, over emptied
// outbound and follower tables.
func newAnnouncingFixture(t *testing.T, resolver fakeResolver, communities ...*fakeCommunity) *recordsFixture {
	t.Helper()
	return newCachedAnnouncingFixture(t, nil, resolver, communities...)
}

// newCachedAnnouncingFixture is newAnnouncingFixture whose personas service
// and reconciler share cache (nil: no cache).
func newCachedAnnouncingFixture(t *testing.T, cache *groupcache.Cache, resolver fakeResolver, communities ...*fakeCommunity) *recordsFixture {
	t.Helper()
	database := hostedTestDB(t)
	testutil.Truncate(t, database, "outbound_deliveries", "outbound_activities", "outbound_objects")
	testutil.TruncateIfExists(t, database, "group_followers")
	return buildCachedRecordsFixture(t, database, newGroupEnqueuer(t, database), resolver, communities, cache)
}

// newGroupEnqueuer is the real outbound enqueuer over database, enqueuing
// Group activities to the followers' stored inboxes.
func newGroupEnqueuer(t *testing.T, database *sql.DB) *outbound.Enqueuer {
	t.Helper()
	enqueuer, err := outbound.NewEnqueuer(outbound.EnqueuerOptions{
		DB:         database,
		Translator: outbound.NewTranslator(userOrigin, ""),
		Inboxes:    refusingInboxes{},
		Actors:     store.NewAPActors(database),
		UserOrigin: userOrigin,
	})
	require.NoError(t, err)
	return enqueuer
}

// restartedAnnouncingReconciler is a fresh announcing reconciler over the
// fixture's database and AppView, as a Tidepool restart builds it, reading
// the fixture's PDS and using its HTTP client when those are set. mutate
// adjusts the options (disabled actors).
func restartedAnnouncingReconciler(t *testing.T, f *recordsFixture, mutate ...func(*hostedcommunities.Options)) *hostedcommunities.Reconciler {
	t.Helper()
	opts := hostedcommunities.Options{
		DB:              f.db,
		AppViewURL:      f.appView.URL(),
		Personas:        f.svc,
		Resolver:        f.resolver,
		GroupDeliveries: newGroupEnqueuer(t, f.db),
		HTTPClient:      f.httpClient,
		Now:             f.now,
	}
	if f.pds != nil {
		opts.PDS = f.pds
	}
	for _, m := range mutate {
		m(&opts)
	}
	return newReconciler(t, opts)
}

// seedGroupFollowers records two accepted followers of groupDID, one on
// a.test and one on b.test.
func seedGroupFollowers(t *testing.T, database *sql.DB, groupDID string) {
	t.Helper()
	followers := store.NewGroupFollowers(database)
	for _, f := range []struct{ id, inbox string }{
		{followerAliceID, followerInboxA}, {followerBobID, followerInboxB},
	} {
		require.NoError(t, followers.Upsert(t.Context(), store.GroupFollower{
			GroupDID:        groupDID,
			FollowerActorID: f.id,
			FollowerInbox:   f.inbox,
			State:           store.GroupFollowerAccepted,
		}))
	}
}

// groupDeliveryInboxes lists the target inbox of every outbound delivery of
// every activity groupDID signs, sorted.
func groupDeliveryInboxes(t *testing.T, database *sql.DB, groupDID string) []string {
	t.Helper()
	return groupDeliveryInboxesOfKind(t, database, groupDID, "")
}

// groupDeliveryInboxesOfKind is groupDeliveryInboxes limited to Announces of
// an activity of kind (the announced activity's type, such as Delete); "" is
// every activity.
func groupDeliveryInboxesOfKind(t *testing.T, database *sql.DB, groupDID, kind string) []string {
	t.Helper()
	rows, err := database.QueryContext(t.Context(), `
		SELECT d.target_inbox
		  FROM outbound_deliveries d
		  JOIN outbound_activities a ON a.activity_id = d.activity_id
		 WHERE a.actor_did = $1
		   AND ($2 = '' OR (a.kind = 'Announce' AND a.payload->'object'->>'type' = $2))
		 ORDER BY d.target_inbox`, groupDID, kind)
	require.NoError(t, err)
	defer rows.Close()
	inboxes := []string{}
	for rows.Next() {
		var inbox string
		require.NoError(t, rows.Scan(&inbox))
		inboxes = append(inboxes, inbox)
	}
	require.NoError(t, rows.Err())
	return inboxes
}

// groupAnnounce is one Announce the Group signs: the announced activity,
// its inner author DID and the inboxes it is delivered to.
type groupAnnounce struct {
	ActivityID     string
	InnerAuthorDID sql.NullString
	Inner          map[string]any
	Inboxes        []string
}

// groupAnnouncesOfKind lists groupDID's Announces of an activity of kind
// (the announced activity's type), in enqueue order.
func groupAnnouncesOfKind(t *testing.T, database *sql.DB, groupDID, kind string) []groupAnnounce {
	t.Helper()
	rows, err := database.QueryContext(t.Context(), `
		SELECT a.activity_id, a.inner_author_did, a.payload->'object'
		  FROM outbound_activities a
		 WHERE a.actor_did = $1
		   AND a.kind = 'Announce'
		   AND a.payload->'object'->>'type' = $2
		 ORDER BY (SELECT min(d.seq) FROM outbound_deliveries d WHERE d.activity_id = a.activity_id) NULLS LAST,
		          a.created_at, a.activity_id`, groupDID, kind)
	require.NoError(t, err)
	defer rows.Close()
	announces := []groupAnnounce{}
	for rows.Next() {
		var announce groupAnnounce
		var inner []byte
		require.NoError(t, rows.Scan(&announce.ActivityID, &announce.InnerAuthorDID, &inner))
		require.NoError(t, json.Unmarshal(inner, &announce.Inner))
		announces = append(announces, announce)
	}
	require.NoError(t, rows.Err())
	for i := range announces {
		inboxes, err := database.QueryContext(t.Context(),
			`SELECT target_inbox FROM outbound_deliveries WHERE activity_id = $1 ORDER BY target_inbox`, announces[i].ActivityID)
		require.NoError(t, err)
		announces[i].Inboxes = []string{}
		for inboxes.Next() {
			var inbox string
			require.NoError(t, inboxes.Scan(&inbox))
			announces[i].Inboxes = append(announces[i].Inboxes, inbox)
		}
		require.NoError(t, inboxes.Err())
		require.NoError(t, inboxes.Close())
	}
	return announces
}

// refusingInboxes fails every inbox resolution: Group activities address the
// followers' stored inboxes.
type refusingInboxes struct{}

func (refusingInboxes) ResolveInbox(_ context.Context, actorID string) (string, error) {
	return "", fmt.Errorf("no inbox resolution expected for %s", actorID)
}

// hostRewrite routes follower hosts onto httptest listeners, keeping the
// authority the request was addressed to.
type hostRewrite struct{ routes map[string]string }

func (rt hostRewrite) RoundTrip(req *http.Request) (*http.Response, error) {
	target, ok := rt.routes[strings.ToLower(req.URL.Hostname())]
	if !ok {
		return nil, fmt.Errorf("refusing outbound request to %s: no route", req.URL)
	}
	clone := req.Clone(req.Context())
	clone.Host = req.URL.Host
	clone.URL.Scheme = "http"
	clone.URL.Host = target
	return http.DefaultTransport.RoundTrip(clone)
}

// inboxPost is one POST a follower inbox received.
type inboxPost struct {
	verifiedActor string
	verifyErr     error
	body          map[string]any
}

// verifyingInbox records every POST with the outcome of verifying its HTTP
// signature against the Group's published key.
type verifyingInbox struct {
	mu    sync.Mutex
	posts []inboxPost
}

func (v *verifyingInbox) received() []inboxPost {
	v.mu.Lock()
	defer v.mu.Unlock()
	return append([]inboxPost(nil), v.posts...)
}

// serveGroupFollowerInboxes starts one inbox server for a.test and one for
// b.test, each verifying signatures against groupDID's published Group key,
// and returns them with an AP client whose requests to those hosts land on
// them.
func serveGroupFollowerInboxes(t *testing.T, database *sql.DB, groupDID string) (inboxA, inboxB *verifyingInbox, client *ap.Client) {
	t.Helper()
	verifier := ap.NewVerifier(ap.KeyResolverFunc(func(_ context.Context, keyID string) (*rsa.PublicKey, string, error) {
		group := groupIdentityOf(t, database, groupDID)
		if keyID != group.ActorID+"#main-key" {
			return nil, "", fmt.Errorf("unexpected keyId %q", keyID)
		}
		key, err := ap.ParsePublicKeyPEM([]byte(group.PublicKey))
		if err != nil {
			return nil, "", err
		}
		return key, group.ActorID, nil
	}))
	serve := func(inbox *verifyingInbox) string {
		server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
			body, _ := io.ReadAll(r.Body)
			actorID, verifyErr := verifier.Verify(r.Context(), r, body)
			var doc map[string]any
			_ = json.Unmarshal(body, &doc)
			inbox.mu.Lock()
			inbox.posts = append(inbox.posts, inboxPost{verifiedActor: actorID, verifyErr: verifyErr, body: doc})
			inbox.mu.Unlock()
			rw.WriteHeader(http.StatusOK)
		}))
		t.Cleanup(server.Close)
		return server.Listener.Addr().String()
	}
	inboxA, inboxB = &verifyingInbox{}, &verifyingInbox{}
	client = ap.NewClient(ap.ClientOptions{HTTPClient: &http.Client{
		Transport: hostRewrite{routes: map[string]string{"a.test": serve(inboxA), "b.test": serve(inboxB)}},
		Timeout:   10 * time.Second,
	}})
	return inboxA, inboxB, client
}

// drainGroupDeliveries runs the real delivery worker, signing with svc's
// keys, until no delivery is claimable.
func drainGroupDeliveries(t *testing.T, database *sql.DB, svc *personas.Service, client *ap.Client) {
	t.Helper()
	drainGroupDeliveriesWithSwitch(t, database, svc, client, true)
}

// drainGroupDeliveriesWithSwitch is drainGroupDeliveries with the worker's
// NATIVE_COMMUNITY_FEDERATION_ENABLED switch set to switchOn.
func drainGroupDeliveriesWithSwitch(t *testing.T, database *sql.DB, svc *personas.Service, client *ap.Client, switchOn bool) {
	t.Helper()
	worker, err := outbound.NewWorker(outbound.WorkerOptions{
		DB:                        database,
		Actors:                    store.NewAPActors(database),
		Signers:                   svc,
		Inboxes:                   refusingInboxes{},
		Sender:                    client,
		Lease:                     time.Minute,
		HostedCommunities:         store.NewHostedCommunities(database),
		GroupFollowers:            store.NewGroupFollowers(database),
		NativeCommunityFederation: switchOn,
	})
	require.NoError(t, err)
	for range 50 {
		worked, err := worker.DeliverNext(t.Context())
		require.NoError(t, err)
		if !worked {
			return
		}
	}
	require.FailNow(t, "the worker never went idle after 50 claims")
}

// moderationActorID is the service moderation Person's actor id on the user
// origin.
const moderationActorID = "https://coves.social/ap/actor/did:tidepool:moderation"

// announcedLifecycle asserts post is the Group's Announce, signed with the
// Group key, addressed to Public with the Group's followers in cc, of the
// service moderation Person's activity of kind on the Group, addressed to
// Public with the Group in cc and audience, and returns that activity.
func announcedLifecycle(t *testing.T, host string, post inboxPost, groupActorID, kind string) map[string]any {
	t.Helper()
	require.NoError(t, post.verifyErr, "%s verifies the signature against the Group key", host)
	assert.Equal(t, groupActorID, post.verifiedActor, host)
	assert.Equal(t, "Announce", post.body["type"], host)
	assert.Equal(t, groupActorID, post.body["actor"], host)
	assert.Equal(t, []any{"https://www.w3.org/ns/activitystreams#Public"}, post.body["to"], "%s: the Announce is public", host)
	assert.Equal(t, []any{groupActorID + "/followers"}, post.body["cc"], host)
	inner, ok := post.body["object"].(map[string]any)
	require.True(t, ok, "%s: the Announce embeds the %s, got %v", host, kind, post.body["object"])
	assert.Equal(t, kind, inner["type"], host)
	assert.Equal(t, moderationActorID, inner["actor"], "%s: the %s's actor is the service moderation Person", host, kind)
	assert.Equal(t, []any{"https://www.w3.org/ns/activitystreams#Public"}, inner["to"], "%s: the %s is public", host, kind)
	assert.Equal(t, []any{groupActorID}, inner["cc"], host)
	assert.Equal(t, groupActorID, inner["audience"], host)
	return inner
}
