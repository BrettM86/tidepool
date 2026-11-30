package ingest

import (
	"cmp"
	"encoding/base64"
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

// Lemmy 1.0.0-beta.3's API v4 list endpoints (~/Code/lemmy-1.0,
// crates/api/routes/src/lib.rs:195 scope /api/v4, :232 community list, :290
// post list). Literals, so the fixture never moves with production constants.
const (
	v4CommunityListPath = "/api/v4/community/list"
	v4PostListPath      = "/api/v4/post/list"
	// v4FixtureMaxLimit is FETCH_LIMIT_MAX, enforced by limit_fetch_check
	// (crates/db_schema/src/utils/mod.rs:10-11,28-33).
	v4FixtureMaxLimit = 50
	// v4InvalidFetchLimitBody is LemmyError's body for InvalidFetchLimit
	// (crates/utils/src/error.rs:124, :176-206, :245-250).
	v4InvalidFetchLimitBody = `{"error":"invalid_fetch_limit","cause":"InvalidFetchLimit"}`
	// v4BadQueryBody stands for actix's query deserialize refusal; the
	// lister reads only the status.
	v4BadQueryBody = `{"error":"unknown","message":"Query deserialize error"}`
	// v4CursorAlphabet is BASE64_ENGINE's alphabet, no padding
	// (crates/diesel_utils/src/pagination.rs:26-30).
	v4CursorAlphabet = "AphruVFwvCetlckdZ2g-foxXBGNbyHnD96qUj3KL_YsE7P1OQiaIR0z4T58mMWJS"
	v4FixtureHost    = "lemmy10.test"
)

var v4CursorEncoding = base64.NewEncoding(v4CursorAlphabet).WithPadding(base64.NoPadding)

// v4Cursor is the page_cursor Lemmy 1.0 builds for the item with id:
// PaginationCursorInternal {b: back, d: id, r: recovery}, urlencoded, then
// base64 in BASE64_ENGINE (pagination.rs:142-150, :176-186). Both CommunityView
// and PostView put their own id in d (community impls.rs:102, post impls.rs:78).
func v4Cursor(back bool, id int64, recovery bool) string {
	return v4CursorEncoding.EncodeToString(
		fmt.Appendf(nil, "b=%t&d=%d&r=%t", back, id, recovery))
}

// v4ForwardCursorID decodes a forward, non-recovery cursor to its item id.
func v4ForwardCursorID(cursor string) (int64, bool) {
	raw, err := v4CursorEncoding.DecodeString(cursor)
	if err != nil {
		return 0, false
	}
	values, err := url.ParseQuery(string(raw))
	if err != nil || values.Get("b") != "false" || values.Get("r") != "false" {
		return 0, false
	}
	id, err := strconv.ParseInt(values.Get("d"), 10, 64)
	return id, err == nil
}

// v4Community is one local community of a Lemmy 1.0 host. Zero fields take
// the defaults of its ordinal, which is also its id.
type v4Community struct {
	id        int64
	name      string
	apID      string
	published time.Time
	nsfw      bool
}

// v4Post is one local post a Lemmy 1.0 host lists anonymously.
type v4Post struct {
	id            int64
	published     time.Time
	featuredLocal bool
	// community is the ap_id of the post's community.
	community string
}

// v4Key names one request of a host: its path and its page_cursor, "" for
// none.
type v4Key struct {
	host, path, cursor string
}

// v4Request is one request the fixture answered.
type v4Request struct {
	host, scheme, path, userAgent string
	query                         url.Values
	status                        int
}

// v4Fixture is a strict stand-in for Lemmy 1.0.0-beta.3's API v4
// community list and post list, as an anonymous caller reaches them. It models
// only the walk's queries: community list type_=local&sort=old&show_nsfw=true,
// post list type_=local&sort=new&time_range_seconds=0&show_nsfw=true, each with
// limit 1 to 50 and a forward page_cursor. Anything else, an unknown host, or a
// cursor it did not issue, is answered as Lemmy would refuse it and fails the
// owning test at cleanup (unless declared with expectRejected). One server plays
// every host through lemmyFixtureTransport.
//
// Paging follows paginate_response (crates/diesel_utils/src/pagination.rs
// :238-309): a full page has next_page (also the last full page), a short page
// does not, a page after a cursor has prev_page, and the empty page after the
// last full one has only a recovery prev_page. skip_serializing_none
// (:191-199) leaves an absent cursor's key out.
type v4Fixture struct {
	t      testing.TB
	server *httptest.Server

	mutex              sync.Mutex
	communities        map[string][]v4Community
	posts              map[string][]v4Post
	bodies             map[v4Key]string
	requests           []v4Request
	rejected           []string
	expectedRejections int
}

func newV4Fixture(t testing.TB) *v4Fixture {
	t.Helper()
	fixture := &v4Fixture{
		t:           t,
		communities: map[string][]v4Community{},
		posts:       map[string][]v4Post{},
		bodies:      map[v4Key]string{},
	}
	fixture.server = httptest.NewServer(fixture)
	t.Cleanup(func() {
		fixture.server.Close()
		fixture.mutex.Lock()
		defer fixture.mutex.Unlock()
		if len(fixture.rejected) != fixture.expectedRejections {
			t.Errorf("the Lemmy 1.0 fixture rejected %d requests and the test declared %d: %v",
				len(fixture.rejected), fixture.expectedRejections, fixture.rejected)
		}
	})
	return fixture
}

// client is an HTTP client whose every request reaches this fixture, keeping
// the request's host and scheme.
func (f *v4Fixture) client() *http.Client {
	return &http.Client{Transport: f.transport()}
}

func (f *v4Fixture) transport() http.RoundTripper {
	return lemmyFixtureTransport{target: f.server.Listener.Addr().String()}
}

// known makes host a Lemmy 1.0 host, holding nothing yet.
func (f *v4Fixture) known(host string) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	if _, found := f.communities[host]; !found {
		f.communities[host] = nil
	}
}

// add gives host one community at the next ordinal.
func (f *v4Fixture) add(host string, community v4Community) {
	f.known(host)
	f.mutex.Lock()
	defer f.mutex.Unlock()
	ordinal := len(f.communities[host]) + 1
	if community.id == 0 {
		community.id = int64(ordinal)
	}
	if community.name == "" {
		community.name = lemmyCommunityName(ordinal)
	}
	if community.apID == "" {
		community.apID = "https://" + host + "/c/" + community.name
	}
	if community.published.IsZero() {
		community.published = lemmyPublishedAt(ordinal)
	}
	f.communities[host] = append(f.communities[host], community)
}

// addCommunities gives host count default communities: ordinal n has id n,
// actor lemmyActorID(host, n) and published lemmyPublishedAt(n).
func (f *v4Fixture) addCommunities(host string, count int) {
	f.known(host)
	for range count {
		f.add(host, v4Community{})
	}
}

// addPosts gives host these posts.
func (f *v4Fixture) addPosts(host string, posts ...v4Post) {
	f.known(host)
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.posts[host] = append(f.posts[host], posts...)
}

// serveBody makes the request of host for path with this page_cursor ("" for
// none) answer 200 with body.
func (f *v4Fixture) serveBody(host, path, cursor, body string) {
	f.known(host)
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.bodies[v4Key{host, path, cursor}] = body
}

// expectRejected declares how many rejected requests this test sends on purpose.
func (f *v4Fixture) expectRejected(count int) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.expectedRejections = count
}

// recorded is every request so far, in arrival order.
func (f *v4Fixture) recorded() []v4Request {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	return slices.Clone(f.requests)
}

// cursorsRequested lists the page_cursor of each request of host for path, in
// arrival order, "" for a request with none.
func (f *v4Fixture) cursorsRequested(host, path string) []string {
	cursors := []string{}
	for _, request := range f.recorded() {
		if request.host == host && request.path == path {
			cursors = append(cursors, request.query.Get("page_cursor"))
		}
	}
	return cursors
}

func (f *v4Fixture) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mutex.Lock()
	status, body, refusal := f.answer(r)
	if refusal != "" {
		f.rejected = append(f.rejected, r.Host+r.URL.RequestURI()+": "+refusal)
	}
	f.requests = append(f.requests, v4Request{
		host: r.Host, scheme: r.Header.Get(lemmySchemeHeader), path: r.URL.Path,
		userAgent: r.UserAgent(), query: r.URL.Query(), status: status,
	})
	f.mutex.Unlock()
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = io.WriteString(w, body)
}

// v4Queries is the exact query each modeled endpoint takes, less limit and
// page_cursor.
var v4Queries = map[string]url.Values{
	v4CommunityListPath: {"type_": {"local"}, "sort": {"old"}, "show_nsfw": {"true"}},
	v4PostListPath: {
		"type_": {"local"}, "sort": {"new"}, "time_range_seconds": {"0"}, "show_nsfw": {"true"},
	},
}

func (f *v4Fixture) answer(r *http.Request) (status int, body, refusal string) {
	modeled, isModeled := v4Queries[r.URL.Path]
	if r.Method != http.MethodGet || !isModeled {
		return http.StatusNotFound, `{"error":"not_found"}`, "not a modeled API v4 list endpoint"
	}
	if _, known := f.communities[r.Host]; !known {
		return http.StatusNotFound, `{"error":"not_found"}`, "unknown host"
	}
	query := r.URL.Query()
	cursor := query.Get("page_cursor")
	rest := url.Values{}
	for key, values := range query {
		if key != "limit" && key != "page_cursor" {
			rest[key] = values
		}
	}
	if !maps.EqualFunc(rest, modeled, slices.Equal[[]string]) {
		return http.StatusBadRequest, v4BadQueryBody, fmt.Sprintf("this fixture models only %v plus limit and page_cursor", modeled)
	}
	limit, err := strconv.Atoi(query.Get("limit"))
	if err != nil || limit < 1 || limit > v4FixtureMaxLimit {
		return http.StatusBadRequest, v4InvalidFetchLimitBody, "limit out of range"
	}
	if body, injected := f.bodies[v4Key{r.Host, r.URL.Path, cursor}]; injected {
		return http.StatusOK, body, ""
	}
	afterID := int64(0)
	if query.Has("page_cursor") {
		id, ok := v4ForwardCursorID(cursor)
		if !ok {
			return http.StatusBadRequest, v4BadQueryBody, "not a forward cursor this fixture issues"
		}
		afterID = id
	}
	if r.URL.Path == v4CommunityListPath {
		return f.communityPage(r.Host, query.Has("page_cursor"), afterID, limit)
	}
	return f.postPage(r.Host, query.Has("page_cursor"), afterID, limit)
}

// v4Page is PagedResponse (pagination.rs:191-199).
type v4Page[T any] struct {
	Items    []T     `json:"items"`
	NextPage *string `json:"next_page,omitempty"`
	PrevPage *string `json:"prev_page,omitempty"`
}

// v4PageCursors applies paginate_response's rules to a page of ids.
func v4PageCursors(ids []int64, hasCursor bool, afterID int64, limit int) (next, prev *string) {
	cursor := func(back bool, id int64, recovery bool) *string {
		value := v4Cursor(back, id, recovery)
		return &value
	}
	if len(ids) == 0 {
		if hasCursor {
			prev = cursor(true, afterID, true)
		}
		return nil, prev
	}
	if len(ids) == limit {
		next = cursor(false, ids[len(ids)-1], false)
	}
	if hasCursor {
		prev = cursor(true, ids[0], false)
	}
	return next, prev
}

// v4CommunityDocument is the part of Community (crates/db_schema/src/
// source/community.rs:25-101) the fixture serves.
type v4CommunityDocument struct {
	ID          int64  `json:"id"`
	Name        string `json:"name"`
	Title       string `json:"title"`
	Removed     bool   `json:"removed"`
	PublishedAt string `json:"published_at"`
	Deleted     bool   `json:"deleted"`
	NSFW        bool   `json:"nsfw"`
	APID        string `json:"ap_id"`
	Local       bool   `json:"local"`
	Visibility  string `json:"visibility"`
}

type v4CommunityViewDocument struct {
	Community v4CommunityDocument `json:"community"`
	CanMod    bool                `json:"can_mod"`
	Tags      []any               `json:"tags"`
}

func v4CommunityJSON(community v4Community) v4CommunityDocument {
	return v4CommunityDocument{
		ID: community.id, Name: community.name, Title: community.name,
		PublishedAt: community.published.UTC().Format(time.RFC3339Nano),
		APID:        community.apID, Local: true, Visibility: "public", NSFW: community.nsfw,
	}
}

// communityPage serves sort=old: published_at ascending, then id (crates/
// db_views/community/src/impls.rs:216-239).
func (f *v4Fixture) communityPage(host string, hasCursor bool, afterID int64, limit int) (int, string, string) {
	communities := slices.Clone(f.communities[host])
	slices.SortFunc(communities, func(a, b v4Community) int {
		return cmp.Or(a.published.Compare(b.published), cmp.Compare(a.id, b.id))
	})
	start := 0
	if hasCursor {
		index := slices.IndexFunc(communities, func(c v4Community) bool { return c.id == afterID })
		if index < 0 {
			return http.StatusNotFound, `{"error":"not_found"}`, "cursor names no community"
		}
		start = index + 1
	}
	page := communities[start:min(start+limit, len(communities))]
	document := v4Page[v4CommunityViewDocument]{Items: []v4CommunityViewDocument{}}
	ids := make([]int64, 0, len(page))
	for _, community := range page {
		document.Items = append(document.Items, v4CommunityViewDocument{
			Community: v4CommunityJSON(community), Tags: []any{},
		})
		ids = append(ids, community.id)
	}
	document.NextPage, document.PrevPage = v4PageCursors(ids, hasCursor, afterID, limit)
	return http.StatusOK, v4JSON(f.t, document), ""
}

// v4PostDocument is the part of Post (crates/db_schema/src/source/post.rs
// :28-97) the fixture serves.
type v4PostDocument struct {
	ID                int64  `json:"id"`
	Name              string `json:"name"`
	PublishedAt       string `json:"published_at"`
	APID              string `json:"ap_id"`
	Local             bool   `json:"local"`
	FeaturedCommunity bool   `json:"featured_community"`
	FeaturedLocal     bool   `json:"featured_local"`
}

type v4PostViewDocument struct {
	Post      v4PostDocument      `json:"post"`
	Community v4CommunityDocument `json:"community"`
	CanMod    bool                `json:"can_mod"`
	Tags      []any               `json:"tags"`
}

// postPage serves sort=new: published_at descending, then id descending, with
// featured posts not lifted (crates/db_views/post/src/impls.rs:570-610).
func (f *v4Fixture) postPage(host string, hasCursor bool, afterID int64, limit int) (int, string, string) {
	posts := slices.Clone(f.posts[host])
	slices.SortFunc(posts, func(a, b v4Post) int {
		return cmp.Or(b.published.Compare(a.published), cmp.Compare(b.id, a.id))
	})
	start := 0
	if hasCursor {
		index := slices.IndexFunc(posts, func(p v4Post) bool { return p.id == afterID })
		if index < 0 {
			return http.StatusNotFound, `{"error":"not_found"}`, "cursor names no post"
		}
		start = index + 1
	}
	page := posts[start:min(start+limit, len(posts))]
	document := v4Page[v4PostViewDocument]{Items: []v4PostViewDocument{}}
	ids := make([]int64, 0, len(page))
	for _, post := range page {
		document.Items = append(document.Items, v4PostViewDocument{
			Post: v4PostDocument{
				ID: post.id, Name: fmt.Sprintf("post %d", post.id),
				PublishedAt:   post.published.UTC().Format(time.RFC3339Nano),
				APID:          fmt.Sprintf("https://%s/post/%d", host, post.id),
				Local:         true,
				FeaturedLocal: post.featuredLocal,
			},
			Community: v4CommunityDocument{
				ID: 1, Name: "posted", PublishedAt: lemmyFirstPublished.Format(time.RFC3339Nano),
				APID: post.community, Local: true, Visibility: "public",
			},
			Tags: []any{},
		})
		ids = append(ids, post.id)
	}
	document.NextPage, document.PrevPage = v4PageCursors(ids, hasCursor, afterID, limit)
	return http.StatusOK, v4JSON(f.t, document), ""
}

func v4JSON(t testing.TB, value any) string {
	encoded, err := json.Marshal(value)
	if err != nil {
		t.Errorf("encode fixture page: %v", err)
	}
	return string(encoded)
}

// v4Get sends one request straight to the fixture.
func v4Get(t *testing.T, fixture *v4Fixture, path, rawQuery string) (int, map[string]any) {
	t.Helper()
	target := url.URL{Scheme: "https", Host: v4FixtureHost, Path: path, RawQuery: rawQuery}
	response, err := fixture.client().Get(target.String())
	require.NoError(t, err)
	defer func() { _ = response.Body.Close() }()
	var document map[string]any
	require.NoError(t, json.NewDecoder(response.Body).Decode(&document))
	return response.StatusCode, document
}

// The fixture's cursors are Lemmy's own encoding: these literals were computed
// apart from the fixture, from pagination.rs's alphabet and field names.
func TestLemmy10Fixture_CursorsAreLemmysEncoding(t *testing.T) {
	assert.Equal(t, "BU0KBxiIGgGjd-fQCLvWGKV7yzf", v4Cursor(false, 50, false))
	assert.Equal(t, "BU0RyLo3CKZWc-AKyU0KBxiIGZ", v4Cursor(true, 50, false))
	assert.Equal(t, "BU0RyLo3CKZWl-AQCLvWHwC0GZ", v4Cursor(true, 100, true))
}

// The fixture pages as paginate_response does: next_page on every full page,
// the empty page after the last full one has no next_page, and keys of absent
// cursors are left out.
func TestLemmy10Fixture_PagesAsPaginateResponse(t *testing.T) {
	fixture := newV4Fixture(t)
	fixture.addCommunities(v4FixtureHost, 100)
	base := "type_=local&sort=old&show_nsfw=true&limit=50"

	status, first := v4Get(t, fixture, v4CommunityListPath, base)
	require.Equal(t, http.StatusOK, status)
	assert.Len(t, first["items"], 50)
	assert.Equal(t, "BU0KBxiIGgGjd-fQCLvWGKV7yzf", first["next_page"])
	assert.NotContains(t, first, "prev_page")

	status, second := v4Get(t, fixture, v4CommunityListPath, base+"&page_cursor=BU0KBxiIGgGjd-fQCLvWGKV7yzf")
	require.Equal(t, http.StatusOK, status)
	assert.Len(t, second["items"], 50)
	assert.Equal(t, "BU0KBxiIGgGjd-uQlhGadxG6bwc3", second["next_page"], "a full last page still has next_page")

	status, third := v4Get(t, fixture, v4CommunityListPath, base+"&page_cursor=BU0KBxiIGgGjd-uQlhGadxG6bwc3")
	require.Equal(t, http.StatusOK, status)
	assert.Equal(t, []any{}, third["items"])
	assert.NotContains(t, third, "next_page")
	assert.Equal(t, "BU0RyLo3CKZWl-AQCLvWHwC0GZ", third["prev_page"], "the recovery cursor")

	fixture.expectRejected(1)
	status, _ = v4Get(t, fixture, v4CommunityListPath, "type_=local&sort=old&show_nsfw=true&limit=51")
	assert.Equal(t, http.StatusBadRequest, status)
}

// The post list is newest first with featured posts in place, and a short page
// after a cursor has prev_page but no next_page.
func TestLemmy10Fixture_PostListOrdersNewestFirst(t *testing.T) {
	fixture := newV4Fixture(t)
	fixture.addPosts(v4FixtureHost,
		v4Post{id: 1, published: postMinute(1), community: "https://lemmy10.test/c/a"},
		v4Post{id: 3, published: postMinute(1), community: "https://lemmy10.test/c/a"},
		v4Post{id: 2, published: postMinute(2), featuredLocal: true, community: "https://lemmy10.test/c/b"},
	)
	base := "type_=local&sort=new&time_range_seconds=0&show_nsfw=true&limit=2"

	status, first := v4Get(t, fixture, v4PostListPath, base)
	require.Equal(t, http.StatusOK, status)
	items := first["items"].([]any)
	require.Len(t, items, 2)
	assert.InDelta(t, 2, items[0].(map[string]any)["post"].(map[string]any)["id"], 0)
	assert.InDelta(t, 3, items[1].(map[string]any)["post"].(map[string]any)["id"], 0, "same time: higher id first")
	assert.Equal(t, "BU0KBxiIGgGjd-lKyU0KBxiIGZ", first["next_page"])

	status, second := v4Get(t, fixture, v4PostListPath, base+"&page_cursor=BU0KBxiIGgGjd-lKyU0KBxiIGZ")
	require.Equal(t, http.StatusOK, status)
	require.Len(t, second["items"], 1)
	assert.NotContains(t, second, "next_page")
	assert.Equal(t, "BU0RyLo3CKZWlgGadxG6bwc3", second["prev_page"])
}
