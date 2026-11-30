package ingest

import (
	"cmp"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Strict stand-ins for the list endpoints of PieFed 1.8.8 and PyLova 0.3.0
// (/api/alpha, ~/Code/piefed, ~/Code/pylova) and Mbin 1.11.0 (/api, ~/Code/mbin)
// as an anonymous caller reaches them. Paths, query values and limits are
// literals, so the fixtures never move with production constants.
const (
	alphaCommunityListPath = "/api/alpha/community/list" // piefed app/api/alpha/routes.py:210
	alphaPostListPath      = "/api/alpha/post/list"      // piefed app/api/alpha/routes.py:508
	mbinMagazinesPath      = "/api/magazines"            // mbin config/mbin_routes/magazine_api.yaml:64-69
	mbinEntriesPath        = "/api/entries"

	// alphaDefaultPageLength is PAGE_LENGTH's default (piefed config.py:129,
	// pylova config.py:122); both list handlers clamp limit to it.
	alphaDefaultPageLength = 100
	// alphaFastPathRows is the fast post query's LIMIT 1000 (piefed
	// app/api/alpha/utils/post.py:546-561).
	alphaFastPathRows = 1000
	// mbinMaxPerPage is BaseApi::MAX_PER_PAGE (src/Controller/Api/BaseApi.php:92-93).
	mbinMaxPerPage = 100
	// mbinEntriesPerPage is ContentRepository::PER_PAGE (src/Repository/
	// ContentRepository.php:29); /api/entries never reads perPage.
	mbinEntriesPerPage = 25

	piefedFixtureHost = "piefed.test"
	pylovaFixtureHost = "pylova.test"
	mbinFixtureHost   = "mbin.test"

	// alphaPublishedFormat is isoformat(timespec="microseconds") + 'Z'
	// (piefed app/api/alpha/views.py:44, :616).
	alphaPublishedFormat = "2006-01-02T15:04:05.000000Z"
)

// peerRequest is one request a peer fixture answered.
type peerRequest struct {
	host, scheme, path, userAgent string
	query                         url.Values
	status                        int
}

// peerServer is the httptest half every peer fixture shares: it records each
// request and fails the owning test at cleanup for every request answer
// refused that the test did not declare with expectRejected. answer runs with
// mutex held. One server plays every host through lemmyFixtureTransport.
type peerServer struct {
	t      testing.TB
	name   string
	server *httptest.Server
	answer func(r *http.Request) (status int, body, refusal string)

	mutex              sync.Mutex
	requests           []peerRequest
	rejected           []string
	expectedRejections int
}

func newPeerServer(t testing.TB, name string) *peerServer {
	t.Helper()
	peer := &peerServer{t: t, name: name}
	peer.server = httptest.NewServer(peer)
	t.Cleanup(func() {
		peer.server.Close()
		peer.mutex.Lock()
		defer peer.mutex.Unlock()
		if len(peer.rejected) != peer.expectedRejections {
			t.Errorf("the %s fixture rejected %d requests and the test declared %d: %v",
				peer.name, len(peer.rejected), peer.expectedRejections, peer.rejected)
		}
	})
	return peer
}

func (p *peerServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	p.mutex.Lock()
	status, body, refusal := p.answer(r)
	if refusal != "" {
		p.rejected = append(p.rejected, r.Host+r.URL.RequestURI()+": "+refusal)
	}
	p.requests = append(p.requests, peerRequest{
		host: r.Host, scheme: r.Header.Get(lemmySchemeHeader), path: r.URL.Path,
		userAgent: r.UserAgent(), query: r.URL.Query(), status: status,
	})
	p.mutex.Unlock()
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = io.WriteString(w, body)
}

// client is an HTTP client whose every request reaches this fixture, keeping
// the request's host and scheme.
func (p *peerServer) client() *http.Client { return &http.Client{Transport: p.transport()} }

func (p *peerServer) transport() http.RoundTripper {
	return lemmyFixtureTransport{target: p.server.Listener.Addr().String()}
}

// expectRejected declares how many rejected requests this test sends on purpose.
func (p *peerServer) expectRejected(count int) {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	p.expectedRejections = count
}

// recorded is every request so far, in arrival order.
func (p *peerServer) recorded() []peerRequest {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	return slices.Clone(p.requests)
}

// pagesRequested lists the value of the page parameter key of each request of
// host for path, in arrival order.
func (p *peerServer) pagesRequested(host, path, key string) []string {
	pages := []string{}
	for _, request := range p.recorded() {
		if request.host == host && request.path == path {
			pages = append(pages, request.query.Get(key))
		}
	}
	return pages
}

// exactQuery checks that query holds exactly modeled's keys plus the integer
// keys, with modeled's values, and gives the integer values.
func exactQuery(query, modeled url.Values, integerKeys ...string) (map[string]int, string) {
	rest := url.Values{}
	integers := map[string]int{}
	for key, values := range query {
		if slices.Contains(integerKeys, key) {
			if len(values) != 1 {
				return nil, fmt.Sprintf("%s given %d times", key, len(values))
			}
			value, err := strconv.Atoi(values[0])
			if err != nil {
				return nil, fmt.Sprintf("%s is not an integer", key)
			}
			integers[key] = value
			continue
		}
		rest[key] = values
	}
	if !maps.EqualFunc(rest, modeled, slices.Equal[[]string]) {
		return nil, fmt.Sprintf("this fixture models only %v plus %v", modeled, integerKeys)
	}
	for _, key := range integerKeys {
		if _, given := integers[key]; !given {
			return nil, fmt.Sprintf("%s missing", key)
		}
	}
	return integers, ""
}

// fixtureJSON marshals a fixture document; it cannot fail for these types.
func fixtureJSON(t testing.TB, value any) string {
	t.Helper()
	body, err := json.Marshal(value)
	require.NoError(t, err)
	return string(body)
}

// alphaCommunity is one local community of a PieFed or PyLova host. A zero
// actorID takes https://<host>/c/<name>, community.public_url() keeping the
// name's case (piefed app/models.py:822-824).
type alphaCommunity struct {
	id        int64
	name      string
	actorID   string
	published time.Time
	nsfw      bool
}

// alphaPost is one local post a PieFed or PyLova host lists anonymously.
type alphaPost struct {
	id             int64
	published      time.Time
	instanceSticky bool
	// community is the actor_id of the post's community.
	community string
}

// alphaNextPageRule is how the fast post query decides next_page.
type alphaNextPageRule int

const (
	// piefedNextPage is PieFed 1.8.8's `len(post_ids) > page + 1 * limit`
	// (app/api/alpha/utils/post.py:563): a next_page on the last page whenever
	// more than page + limit rows exist.
	piefedNextPage alphaNextPageRule = iota
	// pylovaNextPage is PyLova 0.3.0's `len(post_ids) > (page + 1) * limit`
	// (app/api/alpha/utils/post.py:534): null on page 1 of a host with between
	// limit and 2*limit posts, while page 2 still holds some.
	pylovaNextPage
)

type alphaKey struct{ host, path, page string }

// alphaFixture is a strict stand-in for the alpha API's community list and
// post list. It models only the walk's queries: community list
// type_=Local&sort=Old&show_nsfw=true with an integer limit and page
// (schema.py:802-807, sort and type lists :18, :21), post list
// type_=Local&sort=New&nsfw=Include&ignore_sticky=true with an integer limit
// and page (schema.py:1559-1572). Anything else, an unknown host, a limit or
// page below 1, fails the owning test at cleanup.
//
// The community list pages as Flask-SQLAlchemy paginate(error_out=False)
// (community.py:113-121): oldest first, next_page the next page number as a
// string while one exists, else null. The post list pages as the fast path
// (post.py:546-561): newest first (ignore_sticky leaves instance stickies in
// place, :456-458), at most 1000 rows, sliced by page, next_page from the
// fixture's rule. Both clamp limit to pageLength.
type alphaFixture struct {
	*peerServer
	pageLength  int
	nextPage    alphaNextPageRule
	communities map[string][]alphaCommunity
	posts       map[string][]alphaPost
	bodies      map[alphaKey]string
}

func newAlphaFixture(t testing.TB, rule alphaNextPageRule) *alphaFixture {
	t.Helper()
	fixture := &alphaFixture{
		peerServer:  newPeerServer(t, "alpha API"),
		pageLength:  alphaDefaultPageLength,
		nextPage:    rule,
		communities: map[string][]alphaCommunity{},
		posts:       map[string][]alphaPost{},
		bodies:      map[alphaKey]string{},
	}
	fixture.answer = fixture.answerRequest
	return fixture
}

// known makes host an alpha host, holding nothing yet.
func (f *alphaFixture) known(host string) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	if _, found := f.communities[host]; !found {
		f.communities[host] = []alphaCommunity{}
	}
}

// add gives host one community, at the next id; a zero published takes
// lemmyPublishedAt of that id.
func (f *alphaFixture) add(host string, community alphaCommunity) {
	f.known(host)
	f.mutex.Lock()
	defer f.mutex.Unlock()
	id := int64(len(f.communities[host]) + 1)
	community.id = id
	if community.name == "" {
		community.name = lemmyCommunityName(int(id))
	}
	if community.actorID == "" {
		community.actorID = "https://" + host + "/c/" + community.name
	}
	if community.published.IsZero() {
		community.published = lemmyPublishedAt(int(id))
	}
	f.communities[host] = append(f.communities[host], community)
}

// addCommunities gives host count default communities, so community n has
// actor id lemmyActorID(host, n).
func (f *alphaFixture) addCommunities(host string, count int) {
	for range count {
		f.add(host, alphaCommunity{})
	}
}

func (f *alphaFixture) addPosts(host string, posts ...alphaPost) {
	f.known(host)
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.posts[host] = append(f.posts[host], posts...)
}

// serveBody makes the request of host for path with this page answer 200 with
// body.
func (f *alphaFixture) serveBody(host, path, page, body string) {
	f.known(host)
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.bodies[alphaKey{host, path, page}] = body
}

var alphaQueries = map[string]url.Values{
	alphaCommunityListPath: {"type_": {"Local"}, "sort": {"Old"}, "show_nsfw": {"true"}},
	alphaPostListPath:      {"type_": {"Local"}, "sort": {"New"}, "nsfw": {"Include"}, "ignore_sticky": {"true"}},
}

func (f *alphaFixture) answerRequest(r *http.Request) (status int, body, refusal string) {
	modeled, isModeled := alphaQueries[r.URL.Path]
	if r.Method != http.MethodGet || !isModeled {
		return http.StatusNotFound, `{"code":404,"status":"Not Found"}`, "not a modeled alpha list endpoint"
	}
	if _, known := f.communities[r.Host]; !known {
		return http.StatusNotFound, `{"code":404,"status":"Not Found"}`, "unknown host"
	}
	integers, refusal := exactQuery(r.URL.Query(), modeled, "limit", "page")
	if refusal != "" {
		return http.StatusBadRequest, `{"code":400,"status":"Bad Request"}`, refusal
	}
	limit, page := integers["limit"], integers["page"]
	if limit < 1 || page < 1 {
		return http.StatusBadRequest, `{"code":400,"status":"Bad Request"}`, "limit or page below 1"
	}
	if body, injected := f.bodies[alphaKey{r.Host, r.URL.Path, strconv.Itoa(page)}]; injected {
		return http.StatusOK, body, ""
	}
	limit = min(limit, f.pageLength)
	if r.URL.Path == alphaCommunityListPath {
		return http.StatusOK, f.communityPage(r.Host, page, limit), ""
	}
	return http.StatusOK, f.postPage(r.Host, page, limit), ""
}

// alphaCommunityDocument is community_view variant 1 (views.py:612-623).
type alphaCommunityDocument struct {
	ID         int64  `json:"id"`
	Name       string `json:"name"`
	Title      string `json:"title"`
	Banned     bool   `json:"banned"`
	NSFW       bool   `json:"nsfw"`
	Published  string `json:"published"`
	Updated    string `json:"updated"`
	Deleted    bool   `json:"deleted"`
	Removed    bool   `json:"removed"`
	ActorID    string `json:"actor_id"`
	Local      bool   `json:"local"`
	Hidden     bool   `json:"hidden"`
	InstanceID int64  `json:"instance_id"`
	APDomain   string `json:"ap_domain"`
}

func alphaCommunityJSON(host string, community alphaCommunity) alphaCommunityDocument {
	published := community.published.UTC().Format(alphaPublishedFormat)
	return alphaCommunityDocument{
		ID: community.id, Name: community.name, Title: community.name, Published: published, Updated: published,
		ActorID: community.actorID, Local: true, InstanceID: 1, APDomain: host, NSFW: community.nsfw,
	}
}

// communityPage is one page of get_community_list (community.py:113-121) with
// community_view variant 2 items (views.py:640-680).
func (f *alphaFixture) communityPage(host string, page, limit int) string {
	communities := slices.SortedStableFunc(slices.Values(f.communities[host]), func(a, b alphaCommunity) int {
		return cmp.Or(a.published.Compare(b.published), cmp.Compare(a.id, b.id))
	})
	items := []map[string]any{}
	for _, community := range pageSlice(communities, page, limit) {
		items = append(items, map[string]any{
			"community":      alphaCommunityJSON(host, community),
			"subscribed":     "NotSubscribed",
			"blocked":        false,
			"activity_alert": false,
			"counts":         map[string]any{"id": community.id, "published": community.published.UTC().Format(alphaPublishedFormat)},
			"flair_list":     []any{},
		})
	}
	pages := (len(communities) + limit - 1) / limit
	var nextPage *string
	if page < pages {
		next := strconv.Itoa(page + 1)
		nextPage = &next
	}
	return fixtureJSON(f.t, map[string]any{"communities": items, "next_page": nextPage})
}

// postPage is one page of the fast path of get_post_list (post.py:546-561,
// :632-636) with post_view variant 2 items (views.py:113-232).
func (f *alphaFixture) postPage(host string, page, limit int) string {
	posts := slices.SortedStableFunc(slices.Values(f.posts[host]), func(a, b alphaPost) int {
		return cmp.Or(b.published.Compare(a.published), cmp.Compare(b.id, a.id))
	})
	if len(posts) > alphaFastPathRows {
		posts = posts[:alphaFastPathRows]
	}
	hasNext := len(posts) > page+1*limit
	if f.nextPage == pylovaNextPage {
		hasNext = len(posts) > (page+1)*limit
	}
	items := []map[string]any{}
	for _, post := range pageSlice(posts, page, limit) {
		published := post.published.UTC().Format(alphaPublishedFormat)
		items = append(items, map[string]any{
			"post": map[string]any{
				"id": post.id, "title": fmt.Sprintf("post %d", post.id), "published": published,
				"ap_id": fmt.Sprintf("https://%s/post/%d", host, post.id), "local": true,
				"sticky": false, "instance_sticky": post.instanceSticky, "nsfw": false, "deleted": false,
				"removed": false, "locked": false, "post_type": "Discussion",
			},
			"counts":    map[string]any{"post_id": post.id, "published": published},
			"community": map[string]any{"id": 1, "name": "c", "actor_id": post.community, "local": true},
			"creator":   map[string]any{"id": 1, "user_name": "alice", "actor_id": "https://" + host + "/u/alice"},
		})
	}
	var nextPage *string
	if hasNext {
		next := strconv.Itoa(page + 1)
		nextPage = &next
	}
	return fixtureJSON(f.t, map[string]any{"posts": items, "next_page": nextPage})
}

// pageSlice is page (from 1) of items at limit per page; past the end it is
// empty.
func pageSlice[T any](items []T, page, limit int) []T {
	start := (page - 1) * limit
	if start >= len(items) {
		return nil
	}
	return items[start:min(start+limit, len(items))]
}

// mbinMagazine is one magazine an Mbin host lists. A nil apProfileID is a
// local magazine (apId and apProfileId null, MagazineResponseDto.php:107-138).
type mbinMagazine struct {
	id          int64
	name        string
	apProfileID *string
	created     time.Time
	// adult is MagazineResponseDto's isAdult (MagazineResponseDto.php:26).
	adult bool
}

// mbinListedEntry is one entry (thread) an Mbin host lists. private entries are
// counted and paged, then dropped from the page (EntriesRetrieveApi.php:215-224).
type mbinListedEntry struct {
	id       int64
	created  time.Time
	pinned   bool
	private  bool
	magazine mbinMagazine
}

type mbinKey struct{ host, path, page string }

// mbinFixture is a strict stand-in for Mbin 1.11.0's /api/magazines and
// /api/entries. It models only the walk's queries: magazines
// federation=local&hide_adult=show&sort=newest with integer perPage and p
// (MagazineRetrieveApi.php:221-237), entries federation=local&sort=newest
// with integer p (EntriesRetrieveApi.php:186-233). Anything else, an unknown
// host, or a p past maxPage (404 for magazines, MagazineRepository.php:132-138;
// 500 for entries, src/Pagination/Pagerfanta.php:197-224) fails the owning test.
//
// Both answer {"items":[...],"pagination":{count,currentPage,maxPage,perPage}}
// (BaseApi.php:236-242, PaginationSchema.php:31-37), newest first, maxPage at
// least 1. perPage is clamped to 1..100 (BaseApi.php:349-352); entries page at
// a fixed 25.
type mbinFixture struct {
	*peerServer
	magazines map[string][]mbinMagazine
	entries   map[string][]mbinListedEntry
	bodies    map[mbinKey]string
}

func newMbinFixture(t testing.TB) *mbinFixture {
	t.Helper()
	fixture := &mbinFixture{
		peerServer: newPeerServer(t, "Mbin"),
		magazines:  map[string][]mbinMagazine{},
		entries:    map[string][]mbinListedEntry{},
		bodies:     map[mbinKey]string{},
	}
	fixture.answer = fixture.answerRequest
	return fixture
}

func (f *mbinFixture) known(host string) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	if _, found := f.magazines[host]; !found {
		f.magazines[host] = []mbinMagazine{}
	}
}

// addMagazine gives host one magazine at the next id; a zero created takes
// lemmyPublishedAt of that id, so a later id is newer.
func (f *mbinFixture) addMagazine(host string, magazine mbinMagazine) {
	f.known(host)
	f.mutex.Lock()
	defer f.mutex.Unlock()
	magazine.id = int64(len(f.magazines[host]) + 1)
	if magazine.name == "" {
		magazine.name = lemmyCommunityName(int(magazine.id))
	}
	if magazine.created.IsZero() {
		magazine.created = lemmyPublishedAt(int(magazine.id))
	}
	f.magazines[host] = append(f.magazines[host], magazine)
}

// addMagazines gives host count local magazines, magazine n named
// lemmyCommunityName(n).
func (f *mbinFixture) addMagazines(host string, count int) {
	for range count {
		f.addMagazine(host, mbinMagazine{})
	}
}

func (f *mbinFixture) addEntries(host string, entries ...mbinListedEntry) {
	f.known(host)
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.entries[host] = append(f.entries[host], entries...)
}

func (f *mbinFixture) serveBody(host, path, page, body string) {
	f.known(host)
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.bodies[mbinKey{host, path, page}] = body
}

var mbinModeledQueries = map[string]url.Values{
	mbinMagazinesPath: {"federation": {"local"}, "hide_adult": {"show"}, "sort": {"newest"}},
	mbinEntriesPath:   {"federation": {"local"}, "sort": {"newest"}},
}

func (f *mbinFixture) answerRequest(r *http.Request) (status int, body, refusal string) {
	modeled, isModeled := mbinModeledQueries[r.URL.Path]
	if r.Method != http.MethodGet || !isModeled {
		return http.StatusNotFound, `{"type":"https://tools.ietf.org/html/rfc2616#section-10","title":"An error occurred","status":404,"detail":"Not Found"}`, "not a modeled Mbin list endpoint"
	}
	if _, known := f.magazines[r.Host]; !known {
		return http.StatusNotFound, `{"status":404,"detail":"Not Found"}`, "unknown host"
	}
	integerKeys := []string{"p"}
	if r.URL.Path == mbinMagazinesPath {
		integerKeys = append(integerKeys, "perPage")
	}
	integers, refusal := exactQuery(r.URL.Query(), modeled, integerKeys...)
	if refusal != "" {
		return http.StatusBadRequest, `{"status":400,"detail":"Bad Request"}`, refusal
	}
	page := integers["p"]
	if body, injected := f.bodies[mbinKey{r.Host, r.URL.Path, strconv.Itoa(page)}]; injected {
		return http.StatusOK, body, ""
	}
	if r.URL.Path == mbinMagazinesPath {
		perPage := min(max(integers["perPage"], 1), mbinMaxPerPage)
		magazines := slices.SortedStableFunc(slices.Values(f.magazines[r.Host]), func(a, b mbinMagazine) int {
			return cmp.Or(b.created.Compare(a.created), cmp.Compare(b.id, a.id))
		})
		maxPage := mbinMaxPage(len(magazines), perPage)
		if page < 1 || page > maxPage {
			return http.StatusNotFound, `{"status":404,"detail":"Not Found"}`, "p past maxPage"
		}
		items := []any{}
		for _, magazine := range pageSlice(magazines, page, perPage) {
			items = append(items, mbinMagazineJSON(magazine))
		}
		return http.StatusOK, f.paginated(items, len(magazines), page, maxPage, perPage), ""
	}
	entries := slices.SortedStableFunc(slices.Values(f.entries[r.Host]), func(a, b mbinListedEntry) int {
		return cmp.Or(b.created.Compare(a.created), cmp.Compare(b.id, a.id))
	})
	maxPage := mbinMaxPage(len(entries), mbinEntriesPerPage)
	if page < 1 || page > maxPage {
		return http.StatusInternalServerError, `{"status":500,"detail":"Internal Server Error"}`, "p past maxPage"
	}
	items := []any{}
	for _, entry := range pageSlice(entries, page, mbinEntriesPerPage) {
		if entry.private {
			continue
		}
		items = append(items, mbinListedEntryJSON(r.Host, entry))
	}
	return http.StatusOK, f.paginated(items, len(entries), page, maxPage, mbinEntriesPerPage), ""
}

// mbinMaxPage is Pagerfanta's page count: at least 1.
func mbinMaxPage(count, perPage int) int {
	return max(1, (count+perPage-1)/perPage)
}

func (f *mbinFixture) paginated(items []any, count, page, maxPage, perPage int) string {
	return fixtureJSON(f.t, map[string]any{
		"items": items,
		"pagination": map[string]any{
			"count": count, "currentPage": page, "maxPage": maxPage, "perPage": perPage,
		},
	})
}

// mbinMagazineJSON is MagazineResponseDto (MagazineResponseDto.php:107-138),
// apId the remote handle for a remote magazine.
func mbinMagazineJSON(magazine mbinMagazine) map[string]any {
	var apID *string
	if magazine.apProfileID != nil {
		handle := magazine.name + "@remote"
		apID = &handle
	}
	return map[string]any{
		"magazineId": magazine.id, "owner": nil, "icon": nil, "banner": nil,
		"name": magazine.name, "title": magazine.name, "description": nil, "rules": nil,
		"subscriptionsCount": 0, "entryCount": 0, "entryCommentCount": 0, "postCount": 0, "postCommentCount": 0,
		"isAdult": magazine.adult, "isUserSubscribed": nil, "isBlockedByUser": nil, "tags": nil, "badges": []any{},
		"moderators": []any{}, "apId": apID, "apProfileId": magazine.apProfileID,
		"serverSoftware": nil, "serverSoftwareVersion": nil, "isPostingRestrictedToMods": false,
		"localSubscribers": 0, "notificationStatus": nil, "discoverable": true, "indexable": true,
	}
}

// mbinListedEntryJSON is EntryResponseDto (EntryResponseDto.php:156-183) with a
// MagazineSmallResponseDto (MagazineSmallResponseDto.php:40-49).
func mbinListedEntryJSON(host string, entry mbinListedEntry) map[string]any {
	var apID *string
	if entry.magazine.apProfileID != nil {
		handle := entry.magazine.name + "@remote"
		apID = &handle
	}
	return map[string]any{
		"entryId": entry.id,
		"magazine": map[string]any{
			"magazineId": entry.magazine.id, "name": entry.magazine.name, "icon": nil, "banner": nil,
			"isUserSubscribed": nil, "isBlockedByUser": nil, "apId": apID, "apProfileId": entry.magazine.apProfileID,
			"discoverable": true, "indexable": true,
		},
		"user":     map[string]any{"userId": 1, "username": "alice", "apId": nil, "apProfileId": nil},
		"title":    fmt.Sprintf("entry %d", entry.id),
		"isPinned": entry.pinned, "isLocked": false, "isAdult": false, "isOc": false,
		"createdAt": entry.created.UTC().Format(time.RFC3339), "editedAt": nil, "lastActive": entry.created.UTC().Format(time.RFC3339),
		"visibility": "visible", "type": "article", "slug": fmt.Sprintf("entry-%d", entry.id), "apId": nil,
		"numComments": 0, "uv": 0, "dv": 0, "favourites": 0,
		"url": fmt.Sprintf("https://%s/m/%s/t/%d", host, entry.magazine.name, entry.id),
	}
}

// peerGet sends one request through the fixture and decodes the answer.
func peerGet(t *testing.T, peer *peerServer, host, path, rawQuery string) (int, map[string]any) {
	t.Helper()
	response, err := peer.client().Get("https://" + host + path + "?" + rawQuery)
	require.NoError(t, err)
	defer func() { _ = response.Body.Close() }()
	var document map[string]any
	require.NoError(t, json.NewDecoder(response.Body).Decode(&document))
	return response.StatusCode, document
}

// alphaPagePostIDs lists the post.id of each item of an alpha post list page.
func alphaPagePostIDs(t *testing.T, document map[string]any) []float64 {
	t.Helper()
	items, ok := document["posts"].([]any)
	require.True(t, ok, "posts array in %v", document)
	ids := []float64{}
	for _, item := range items {
		ids = append(ids, item.(map[string]any)["post"].(map[string]any)["id"].(float64))
	}
	return ids
}

// The alpha fixture pages as the upstream code cited on alphaFixture does.
func TestAlphaFixture_PagesAsUpstream(t *testing.T) {
	t.Run("community list next_page is the next page number until the last page", func(t *testing.T) {
		fixture := newAlphaFixture(t, piefedNextPage)
		fixture.addCommunities(piefedFixtureHost, 100)
		query := "type_=Local&sort=Old&show_nsfw=true&limit=50&page="
		_, first := peerGet(t, fixture.peerServer, piefedFixtureHost, alphaCommunityListPath, query+"1")
		_, last := peerGet(t, fixture.peerServer, piefedFixtureHost, alphaCommunityListPath, query+"2")
		assert.Equal(t, "2", first["next_page"])
		assert.Len(t, first["communities"], 50)
		assert.Len(t, last["communities"], 50)
		assert.Nil(t, last["next_page"], "a full last page has no next page")
	})
	for _, tc := range []struct {
		name     string
		rule     alphaNextPageRule
		posts    int
		page     string
		wantNext any
		wantIDs  []float64
	}{
		{"PieFed: spurious next_page on the full last page", piefedNextPage, 6, "3", "4", []float64{2, 1}},
		{"PieFed: the page after is empty", piefedNextPage, 6, "4", nil, []float64{}},
		{"PieFed: null on page 1 with page 2 holding one", piefedNextPage, 3, "1", nil, []float64{3, 2}},
		{"PyLova: null on a full page 1 with page 2 full", pylovaNextPage, 4, "1", nil, []float64{4, 3}},
		{"PyLova: next_page once page 3 exists", pylovaNextPage, 5, "1", "2", []float64{5, 4}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := newAlphaFixture(t, tc.rule)
			for n := 1; n <= tc.posts; n++ {
				fixture.addPosts(piefedFixtureHost, alphaPost{id: int64(n), published: postMinute(n), community: "https://piefed.test/c/a"})
			}
			_, page := peerGet(t, fixture.peerServer, piefedFixtureHost, alphaPostListPath,
				"type_=Local&sort=New&nsfw=Include&ignore_sticky=true&limit=2&page="+tc.page)
			assert.Equal(t, tc.wantNext, page["next_page"])
			assert.Equal(t, tc.wantIDs, alphaPagePostIDs(t, page))
		})
	}
	t.Run("PAGE_LENGTH clamps limit", func(t *testing.T) {
		fixture := newAlphaFixture(t, piefedNextPage)
		fixture.pageLength = 20
		for n := 1; n <= 21; n++ {
			fixture.addPosts(piefedFixtureHost, alphaPost{id: int64(n), published: postMinute(n), community: "https://piefed.test/c/a"})
		}
		_, page := peerGet(t, fixture.peerServer, piefedFixtureHost, alphaPostListPath,
			"type_=Local&sort=New&nsfw=Include&ignore_sticky=true&limit=50&page=1")
		assert.Len(t, alphaPagePostIDs(t, page), 20)
	})
	t.Run("a query it does not model is refused", func(t *testing.T) {
		fixture := newAlphaFixture(t, piefedNextPage)
		fixture.known(piefedFixtureHost)
		fixture.expectRejected(1)
		status, _ := peerGet(t, fixture.peerServer, piefedFixtureHost, alphaPostListPath,
			"type_=Local&sort=New&limit=50&page=1")
		assert.Equal(t, http.StatusBadRequest, status)
	})
}

// The Mbin fixture pages as the upstream code cited on mbinFixture does.
func TestMbinFixture_PagesAsUpstream(t *testing.T) {
	magazinesQuery := "federation=local&hide_adult=show&sort=newest&perPage=100&p="
	t.Run("an empty instance has maxPage 1", func(t *testing.T) {
		fixture := newMbinFixture(t)
		fixture.known(mbinFixtureHost)
		_, page := peerGet(t, fixture.peerServer, mbinFixtureHost, mbinMagazinesPath, magazinesQuery+"1")
		assert.Equal(t, []any{}, page["items"])
		assert.Equal(t, map[string]any{"count": 0.0, "currentPage": 1.0, "maxPage": 1.0, "perPage": 100.0}, page["pagination"])
	})
	t.Run("magazines past maxPage are a 404", func(t *testing.T) {
		fixture := newMbinFixture(t)
		fixture.addMagazines(mbinFixtureHost, 101)
		fixture.expectRejected(1)
		_, last := peerGet(t, fixture.peerServer, mbinFixtureHost, mbinMagazinesPath, magazinesQuery+"2")
		status, _ := peerGet(t, fixture.peerServer, mbinFixtureHost, mbinMagazinesPath, magazinesQuery+"3")
		assert.Len(t, last["items"], 1)
		assert.Equal(t, 2.0, last["pagination"].(map[string]any)["maxPage"])
		assert.Equal(t, http.StatusNotFound, status)
	})
	t.Run("entries page at 25, drop private entries, and 500 past maxPage", func(t *testing.T) {
		fixture := newMbinFixture(t)
		magazine := mbinMagazine{id: 1, name: "tech"}
		for n := 1; n <= 26; n++ {
			fixture.addEntries(mbinFixtureHost, mbinListedEntry{id: int64(n), created: postMinute(n), private: n == 26, magazine: magazine})
		}
		fixture.expectRejected(1)
		_, first := peerGet(t, fixture.peerServer, mbinFixtureHost, mbinEntriesPath, "federation=local&sort=newest&p=1")
		status, _ := peerGet(t, fixture.peerServer, mbinFixtureHost, mbinEntriesPath, "federation=local&sort=newest&p=3")
		assert.Len(t, first["items"], 24, "entry 26 is private, so page 1 holds 24")
		assert.Equal(t, map[string]any{"count": 26.0, "currentPage": 1.0, "maxPage": 2.0, "perPage": 25.0}, first["pagination"])
		assert.Equal(t, http.StatusInternalServerError, status)
	})
}
