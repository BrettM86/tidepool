package ingest

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/errors"
)

// The tests below pin the Lemmy 1.0 API v4 walks (~/Code/lemmy-1.0 at
// 1.0.0-beta.3). Lemmy 1.0's /api/v3 community list ignores page (crates/api/
// routes_v3/src/handlers.rs:688-701) and its /api/v3 post list never answers a
// next_page (:202), so a Lemmy 1.0 host must be walked over /api/v4.

// lemmy10Software is what a Lemmy 1.0.0-beta.3 host's nodeinfo states
// (crates/routes/src/nodeinfo.rs:54-55).
var lemmy10Software = fixedSoftwareVersion{name: "lemmy", version: "1.0.0-beta.3"}

// Lemmy's forward cursors for the item with id n, "b=false&d=n&r=false" in
// BASE64_ENGINE (crates/diesel_utils/src/pagination.rs:26-30, :142-150),
// computed apart from the code under test and the fixture.
const (
	v4CursorAfter1   = "BU0KBxiIGgGjd-uKyU0KBxiIGZ"
	v4CursorAfter3   = "BU0KBxiIGgGjd-lKyU0KBxiIGZ"
	v4CursorAfter5   = "BU0KBxiIGgGjd-fKyU0KBxiIGZ"
	v4CursorAfter7   = "BU0KBxiIGgGjd-yKyU0KBxiIGZ"
	v4CursorAfter50  = "BU0KBxiIGgGjd-fQCLvWGKV7yzf"
	v4CursorAfter100 = "BU0KBxiIGgGjd-uQlhGadxG6bwc3"
)

// newV4Lister is a real lister over the Lemmy 1.0 fixture whose lookup answers
// lemmy10Software unless options sets another.
func newV4Lister(t *testing.T, fixture *v4Fixture, options LemmyListerOptions) (*LemmyLister, *syncBuffer) {
	t.Helper()
	if options.Software == nil {
		options.Software = lemmy10Software
	}
	return newListerOverClient(t, fixture.client(), options)
}

// v4CommunityListQuery is the query of every v4 community list request, with
// the page_cursor when cursor is not empty (crates/db_views/community/src/
// api.rs:211-223; snake_case enums, crates/db_schema_file/src/enums.rs:50-61
// and crates/db_schema/src/lib.rs:28-47).
func v4CommunityListQuery(cursor string) url.Values {
	query := url.Values{"type_": {"local"}, "sort": {"old"}, "show_nsfw": {"true"}, "limit": {"50"}}
	if cursor != "" {
		query.Set("page_cursor", cursor)
	}
	return query
}

// v4PostListQuery is the query of every v4 post list request (crates/db_views/
// post/src/api.rs:114-158); time_range_seconds=0 overrides a site default range
// (crates/api/api/src/federation/mod.rs:52-67).
func v4PostListQuery(limit, cursor string) url.Values {
	query := url.Values{
		"type_": {"local"}, "sort": {"new"}, "time_range_seconds": {"0"}, "show_nsfw": {"true"}, "limit": {limit},
	}
	if cursor != "" {
		query.Set("page_cursor", cursor)
	}
	return query
}

// requireV4Requests checks every request the fixture saw: host, scheme, user
// agent, path and the literal query of each, in order.
func requireV4Requests(t *testing.T, fixture *v4Fixture, path string, want []url.Values) {
	t.Helper()
	requests := fixture.recorded()
	require.Len(t, requests, len(want), "one request per page and no more: %+v", requests)
	for index, request := range requests {
		assert.Equal(t, v4FixtureHost, request.host)
		assert.Equal(t, "https", request.scheme)
		assert.Equal(t, listingUserAgent, request.userAgent)
		assert.Equal(t, path, request.path)
		assert.Equal(t, want[index], request.query, "request %d", index)
	}
}

// TestLemmy10Listing_WalksPagesByCursor is B1/B2's acceptance: a Lemmy 1.0
// host's community list is read over /api/v4 by following next_page, and the
// read ends where next_page is absent: a short page, or the empty page after a
// full last one (pagination.rs:268-309).
func TestLemmy10Listing_WalksPagesByCursor(t *testing.T) {
	for _, tc := range []struct {
		name        string
		count       int
		wantCursors []string
	}{
		{"no communities", 0, []string{""}},
		{"one short page", 49, []string{""}},
		{"three pages, the last short", 120, []string{"", v4CursorAfter50, v4CursorAfter100}},
		{"a full last page, then the empty page", 100, []string{"", v4CursorAfter50, v4CursorAfter100}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := newV4Fixture(t)
			fixture.addCommunities(v4FixtureHost, tc.count)
			lister, _ := newV4Lister(t, fixture, LemmyListerOptions{})

			listing := lister.ListCommunities(context.Background(), v4FixtureHost, oldPosition(1))

			want := make([]url.Values, 0, len(tc.wantCursors))
			for _, cursor := range tc.wantCursors {
				want = append(want, v4CommunityListQuery(cursor))
			}
			requireV4Requests(t, fixture, "/api/v4/community/list", want)
			require.NoError(t, listing.Err)
			assert.ElementsMatch(t, lemmyActorIDs(v4FixtureHost, 1, tc.count), listing.ActorIDs)
			requirePosition(t, oldPosition(1), listing.Next)
			assert.False(t, listing.ReachedLimit)
		})
	}
}

// At the page cap the read's Next carries the cursor of the page not yet read,
// keeping the first position's sort and page (a v4 listing has one order and
// no page number), and the next read starts there and finishes.
func TestLemmy10Listing_PageCapGivesTheNextCursor(t *testing.T) {
	fixture := newV4Fixture(t)
	fixture.addCommunities(v4FixtureHost, 120)
	lister, _ := newV4Lister(t, fixture, LemmyListerOptions{MaxPages: 2})

	first := lister.ListCommunities(context.Background(), v4FixtureHost, oldPosition(1))

	require.NoError(t, first.Err)
	assert.Equal(t, []string{"", v4CursorAfter50}, fixture.cursorsRequested(v4FixtureHost, "/api/v4/community/list"))
	assert.ElementsMatch(t, lemmyActorIDs(v4FixtureHost, 1, 100), first.ActorIDs)
	requirePosition(t, ListingPosition{Sort: "Old", Page: 1, Cursor: v4CursorAfter100}, first.Next)

	second := lister.ListCommunities(context.Background(), v4FixtureHost, first.Next)

	require.NoError(t, second.Err)
	assert.Equal(t, []string{"", v4CursorAfter50, v4CursorAfter100},
		fixture.cursorsRequested(v4FixtureHost, "/api/v4/community/list"))
	assert.ElementsMatch(t, lemmyActorIDs(v4FixtureHost, 101, 120), second.ActorIDs)
	requirePosition(t, oldPosition(1), second.Next)
}

// v4CommunityItems is n community list items on lemmy10.test, ids from 1.
func v4CommunityItems(n int) string {
	items := make([]string, 0, n)
	for id := 1; id <= n; id++ {
		items = append(items, fmt.Sprintf(
			`{"community":{"id":%d,"name":"c%d","ap_id":"https://lemmy10.test/c/c%d","published_at":"2026-01-01T00:00:00Z","local":true}}`,
			id, id, id))
	}
	return strings.Join(items, ",")
}

// A body Lemmy 1.0 would not send fails the read and keeps nothing from it.
func TestLemmy10Listing_RejectsBodiesLemmyWouldNotSend(t *testing.T) {
	for _, tc := range []struct {
		name string
		body string
	}{
		{"no items array", `{"next_page":"` + v4CursorAfter50 + `"}`},
		{"more than 50 items", `{"items":[` + v4CommunityItems(51) + `],"next_page":"` + v4CursorAfter50 + `"}`},
		{"an item with no published_at", `{"items":[{"community":{"id":1,"name":"c1","ap_id":"https://lemmy10.test/c/c1","local":true}}]}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := newV4Fixture(t)
			fixture.serveBody(v4FixtureHost, "/api/v4/community/list", "", tc.body)
			lister, _ := newV4Lister(t, fixture, LemmyListerOptions{})

			listing := lister.ListCommunities(context.Background(), v4FixtureHost, oldPosition(1))

			assert.Equal(t, []string{""}, fixture.cursorsRequested(v4FixtureHost, "/api/v4/community/list"))
			require.Error(t, listing.Err)
			assert.NotContains(t, listing.Err.Error(), "unexpected status", "the body failed the read, not the status")
			assert.Empty(t, listing.ActorIDs)
		})
	}
}

// A next_page naming a cursor this read already sent, its start included,
// fails the read instead of being followed to the page cap.
func TestLemmy10Listing_RejectsARepeatedCursor(t *testing.T) {
	page := func(next string) string {
		return `{"items":[` + v4CommunityItems(1) + `],"next_page":"` + next + `"}`
	}
	for _, tc := range []struct {
		name        string
		start       ListingPosition
		bodies      map[string]string
		wantCursors []string
	}{
		{"a page naming its own cursor", oldPosition(1),
			map[string]string{"": page("cursorA"), "cursorA": page("cursorA")},
			[]string{"", "cursorA"}},
		{"a page naming the start cursor", ListingPosition{Sort: "Old", Page: 1, Cursor: "cursorA"},
			map[string]string{"cursorA": page("cursorA")},
			[]string{"cursorA"}},
		{"two pages naming each other", oldPosition(1),
			map[string]string{"": page("cursorA"), "cursorA": page("cursorB"), "cursorB": page("cursorA")},
			[]string{"", "cursorA", "cursorB"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := newV4Fixture(t)
			for cursor, body := range tc.bodies {
				fixture.serveBody(v4FixtureHost, "/api/v4/community/list", cursor, body)
			}
			lister, _ := newV4Lister(t, fixture, LemmyListerOptions{MaxPages: 10})

			listing := lister.ListCommunities(context.Background(), v4FixtureHost, tc.start)

			assert.Equal(t, tc.wantCursors, fixture.cursorsRequested(v4FixtureHost, "/api/v4/community/list"))
			require.Error(t, listing.Err)
			assert.NotContains(t, listing.Err.Error(), "unexpected status", "the body failed the read, not the status")
		})
	}
}

// A listed community whose ap_id is on another host is dropped and logged.
func TestLemmy10Listing_DropsCommunitiesOfOtherHosts(t *testing.T) {
	fixture := newV4Fixture(t)
	fixture.addCommunities(v4FixtureHost, 2)
	fixture.add(v4FixtureHost, lemmy10CommunityOnAnotherHost)
	lister, logs := newV4Lister(t, fixture, LemmyListerOptions{})

	listing := lister.ListCommunities(context.Background(), v4FixtureHost, oldPosition(1))

	require.NoError(t, listing.Err)
	assert.ElementsMatch(t, []string{
		"https://lemmy10.test/c/community-00001", "https://lemmy10.test/c/community-00002",
	}, listing.ActorIDs)
	assert.True(t, listingLogMentions(t, logs, "WARN", "https://elsewhere.test/c/visitor"),
		"the dropped actor id is logged")
}

var lemmy10CommunityOnAnotherHost = v4Community{name: "visitor", apID: "https://elsewhere.test/c/visitor"}

// lemmy10APIFixture reads an upstream-derived API body from
// internal/ap/testdata/lemmy-1.0.0-beta.3 (MANIFEST.md cites each).
func lemmy10APIFixture(t *testing.T, name string) string {
	t.Helper()
	body, err := os.ReadFile(filepath.Join("..", "ap", "testdata", "lemmy-1.0.0-beta.3", name))
	require.NoError(t, err)
	return string(body)
}

// The upstream-derived v4 community list page decodes to its three ap_ids.
func TestLemmy10Listing_DecodesTheUpstreamPage(t *testing.T) {
	fixture := newV4Fixture(t)
	fixture.serveBody(v4FixtureHost, "/api/v4/community/list", "", lemmy10APIFixture(t, "api_v4_community_list.json"))
	lister, _ := newV4Lister(t, fixture, LemmyListerOptions{})

	listing := lister.ListCommunities(context.Background(), v4FixtureHost, oldPosition(1))

	require.NoError(t, listing.Err)
	assert.Equal(t, []string{
		"https://lemmy10.test/c/tech", "https://lemmy10.test/c/news", "https://lemmy10.test/c/meta",
	}, listing.ActorIDs)
	requirePosition(t, oldPosition(1), listing.Next)
}

// v4PostedPosts are posts first to last on lemmy10.test, post n published at
// postMinute(n) in https://lemmy10.test/c/posted-n.
func v4PostedPosts(first, last int) []v4Post {
	posts := make([]v4Post, 0, last-first+1)
	for n := first; n <= last; n++ {
		posts = append(posts, v4Post{
			id: int64(n), published: postMinute(n), community: fmt.Sprintf("https://lemmy10.test/c/posted-%d", n),
		})
	}
	return posts
}

// B1/B3: a Lemmy 1.0 post walk follows next_page over /api/v4 down to the page
// holding the since mark. Post 8 is featured_local and newest; sort=new does
// not lift it (crates/db_views/post/src/impls.rs:576-583) but it still must not
// move Newest, while its community is kept.
func TestLemmy10PostWalk_WalksByCursorToTheSinceMark(t *testing.T) {
	fixture := newV4Fixture(t)
	fixture.addPosts(v4FixtureHost, v4PostedPosts(1, 7)...)
	fixture.addPosts(v4FixtureHost, v4Post{
		id: 8, published: postMinute(8), featuredLocal: true, community: "https://lemmy10.test/c/featured",
	})
	lister, _ := newV4Lister(t, fixture, LemmyListerOptions{PostLimit: 2})

	walk := lister.RecentPostCommunities(context.Background(), v4FixtureHost,
		PostMark{Published: postMinute(4), PostID: 4})

	requireV4Requests(t, fixture, "/api/v4/post/list", []url.Values{
		v4PostListQuery("2", ""), v4PostListQuery("2", v4CursorAfter7), v4PostListQuery("2", v4CursorAfter5),
	})
	require.NoError(t, walk.Err)
	assert.ElementsMatch(t, []string{
		"https://lemmy10.test/c/featured", "https://lemmy10.test/c/posted-7", "https://lemmy10.test/c/posted-6",
		"https://lemmy10.test/c/posted-5", "https://lemmy10.test/c/posted-4", "https://lemmy10.test/c/posted-3",
	}, walk.ActorIDs)
	requireMark(t, PostMark{Published: time.Date(2026, time.October, 1, 0, 7, 0, 0, time.UTC), PostID: 7}, walk.Newest)
}

// A walk with no mark reads to the empty page after the last full one, which
// has no next_page, and ends there without failing.
func TestLemmy10PostWalk_EndsAtTheEmptyTrailingPage(t *testing.T) {
	fixture := newV4Fixture(t)
	fixture.addPosts(v4FixtureHost, v4PostedPosts(1, 4)...)
	lister, _ := newV4Lister(t, fixture, LemmyListerOptions{PostLimit: 2})

	walk := lister.RecentPostCommunities(context.Background(), v4FixtureHost, PostMark{})

	requireV4Requests(t, fixture, "/api/v4/post/list", []url.Values{
		v4PostListQuery("2", ""), v4PostListQuery("2", v4CursorAfter3), v4PostListQuery("2", v4CursorAfter1),
	})
	require.NoError(t, walk.Err)
	assert.ElementsMatch(t, []string{
		"https://lemmy10.test/c/posted-4", "https://lemmy10.test/c/posted-3",
		"https://lemmy10.test/c/posted-2", "https://lemmy10.test/c/posted-1",
	}, walk.ActorIDs)
	requireMark(t, PostMark{Published: time.Date(2026, time.October, 1, 0, 4, 0, 0, time.UTC), PostID: 4}, walk.Newest)
}

// A full v4 post page with no next_page cannot be followed: Lemmy 1.0 never
// sends one (pagination.rs:268-283), so the walk fails rather than end early.
func TestLemmy10PostWalk_FullPageWithoutNextPageFails(t *testing.T) {
	fixture := newV4Fixture(t)
	fixture.serveBody(v4FixtureHost, "/api/v4/post/list", "", `{"items":[`+
		`{"post":{"id":2,"published_at":"2026-10-01T00:02:00Z","featured_local":false},"community":{"ap_id":"https://lemmy10.test/c/two"}},`+
		`{"post":{"id":1,"published_at":"2026-10-01T00:01:00Z","featured_local":false},"community":{"ap_id":"https://lemmy10.test/c/one"}}]}`)
	lister, _ := newV4Lister(t, fixture, LemmyListerOptions{PostLimit: 2})

	walk := lister.RecentPostCommunities(context.Background(), v4FixtureHost, PostMark{})

	assert.Equal(t, []string{""}, fixture.cursorsRequested(v4FixtureHost, "/api/v4/post/list"))
	require.Error(t, walk.Err)
	assert.NotContains(t, walk.Err.Error(), "unexpected status", "the body failed the walk, not the status")
}

// A full post page whose next_page names a cursor this walk already sent
// fails the walk instead of being followed to the page cap, which would count
// as a finished walk and move the mark.
func TestLemmy10PostWalk_RejectsARepeatedCursor(t *testing.T) {
	page := func(first int, next string) string {
		return fmt.Sprintf(`{"items":[`+
			`{"post":{"id":%[1]d,"published_at":"2026-10-01T00:%02[1]d:00Z","featured_local":false},"community":{"ap_id":"https://lemmy10.test/c/one"}},`+
			`{"post":{"id":%[2]d,"published_at":"2026-10-01T00:%02[2]d:00Z","featured_local":false},"community":{"ap_id":"https://lemmy10.test/c/one"}}],"next_page":"%[3]s"}`,
			first, first-1, next)
	}
	for _, tc := range []struct {
		name        string
		bodies      map[string]string
		wantCursors []string
	}{
		{"a page naming its own cursor",
			map[string]string{"": page(6, "cursorA"), "cursorA": page(4, "cursorA")},
			[]string{"", "cursorA"}},
		{"two pages naming each other",
			map[string]string{"": page(6, "cursorA"), "cursorA": page(4, "cursorB"), "cursorB": page(2, "cursorA")},
			[]string{"", "cursorA", "cursorB"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := newV4Fixture(t)
			for cursor, body := range tc.bodies {
				fixture.serveBody(v4FixtureHost, "/api/v4/post/list", cursor, body)
			}
			lister, _ := newV4Lister(t, fixture, LemmyListerOptions{PostLimit: 2, MaxPostPages: 10})

			walk := lister.RecentPostCommunities(context.Background(), v4FixtureHost, PostMark{})

			assert.Equal(t, tc.wantCursors, fixture.cursorsRequested(v4FixtureHost, "/api/v4/post/list"))
			require.Error(t, walk.Err)
			assert.NotContains(t, walk.Err.Error(), "unexpected status", "the body failed the walk, not the status")
		})
	}
}

// The upstream-derived v4 post list page decodes: both communities kept, and
// Newest is /post/1, since /post/9 is featured_local.
func TestLemmy10PostWalk_DecodesTheUpstreamPage(t *testing.T) {
	fixture := newV4Fixture(t)
	fixture.serveBody(v4FixtureHost, "/api/v4/post/list", "", lemmy10APIFixture(t, "api_v4_post_list.json"))
	lister, _ := newV4Lister(t, fixture, LemmyListerOptions{})

	walk := lister.RecentPostCommunities(context.Background(), v4FixtureHost, PostMark{})

	require.NoError(t, walk.Err)
	assert.Equal(t, []string{"https://lemmy10.test/c/news", "https://lemmy10.test/c/tech"}, walk.ActorIDs)
	requireMark(t, PostMark{Published: time.Date(2026, time.October, 1, 10, 0, 0, 123456000, time.UTC), PostID: 1}, walk.Newest)
}

// softwareByHost is an InstanceSoftwareLookup with an answer per host; a host
// it does not name answers "", "".
type softwareByHost map[string]fixedSoftwareVersion

func (s softwareByHost) SoftwareVersion(_ context.Context, _, host string) (string, string) {
	return s[host].name, s[host].version
}

// pathRecordingRouter sends each request to the transport of its host and
// records the host and path the lister asked for.
type pathRecordingRouter struct {
	routes map[string]http.RoundTripper
	mutex  sync.Mutex
	paths  map[string][]string
}

func (r *pathRecordingRouter) RoundTrip(req *http.Request) (*http.Response, error) {
	r.mutex.Lock()
	r.paths[req.URL.Host] = append(r.paths[req.URL.Host], req.URL.Path)
	r.mutex.Unlock()
	route, found := r.routes[req.URL.Host]
	if !found {
		return nil, fmt.Errorf("no route for host %q", req.URL.Host)
	}
	return route.RoundTrip(req)
}

// B8: one lister over hosts whose lookups differ picks the API per host. Only
// name "lemmy" with major version 1 or more reads /api/v4; every other answer,
// including an empty or unparsable version, keeps today's /api/v3 walk. Only
// the unparsable non-empty version is logged.
func TestLemmyLister_ChoosesTheAPIPerHost(t *testing.T) {
	v3 := []string{"/api/v3/community/list", "/api/v3/post/list"}
	v4 := []string{"/api/v4/community/list", "/api/v4/post/list"}
	hosts := []struct {
		host     string
		software fixedSoftwareVersion
		want     []string
	}{
		{"lemmy019.test", fixedSoftwareVersion{"lemmy", "0.19.20"}, v3},
		{"noversion.test", fixedSoftwareVersion{"lemmy", ""}, v3},
		{"garbage.test", fixedSoftwareVersion{"lemmy", "garbage"}, v3},
		{"unknown.test", fixedSoftwareVersion{"", ""}, v3},
		{"other.test", fixedSoftwareVersion{"someothersoftware", "2.0.0"}, v3},
		{"gitbuild.test", fixedSoftwareVersion{"lemmy", "1.0.0-beta.3-4-gabc123"}, v4},
		{"nightly.test", fixedSoftwareVersion{"lemmy", "1.0.0-nightly-2026-01-01"}, v4},
	}
	lemmy019 := newLemmyFixture(t)
	lemmy10 := newV4Fixture(t)
	router := &pathRecordingRouter{routes: map[string]http.RoundTripper{}, paths: map[string][]string{}}
	software := softwareByHost{}
	for _, entry := range hosts {
		software[entry.host] = entry.software
		community := "https://" + entry.host + "/c/community-00001"
		if entry.want[0] == v4[0] {
			lemmy10.addCommunities(entry.host, 1)
			lemmy10.addPosts(entry.host, v4Post{id: 1, published: postMinute(1), community: community})
			router.routes[entry.host] = lemmy10.transport()
			continue
		}
		lemmy019.addCommunities(entry.host, 1)
		lemmy019.addPosts(entry.host, lemmyPost{id: 1, published: postMinute(1), community: community})
		router.routes[entry.host] = lemmy019.client().Transport
	}
	lister, logs := newListerOverClient(t, &http.Client{Transport: router}, LemmyListerOptions{Software: software})

	for _, entry := range hosts {
		listing := lister.ListCommunities(context.Background(), entry.host, oldPosition(1))
		walk := lister.RecentPostCommunities(context.Background(), entry.host, PostMark{})

		community := "https://" + entry.host + "/c/community-00001"
		assert.Equal(t, entry.want, router.paths[entry.host], "paths read on %s (%+v)", entry.host, entry.software)
		assert.NoError(t, listing.Err, entry.host)
		assert.Equal(t, []string{community}, listing.ActorIDs, entry.host)
		assert.NoError(t, walk.Err, entry.host)
		assert.Equal(t, []string{community}, walk.ActorIDs, entry.host)
	}
	assert.True(t, listingLogMentions(t, logs, "INFO", "garbage.test"),
		"an unparsable Lemmy version is logged")
	assert.False(t, listingLogMentions(t, logs, "INFO", "noversion.test"),
		"an empty Lemmy version is not logged")
}

func TestNewLemmyLister_RejectsNilSoftware(t *testing.T) {
	_, err := NewLemmyLister(LemmyListerOptions{
		Client: http.DefaultClient, Scheme: "https", UserAgent: listingUserAgent, Limiter: permitAllLimiter{},
	})
	require.Error(t, err)
	assert.True(t, errors.IsValidation(err), "got %v", err)
}

// Every peer API's listing flags its NSFW communities, keyed by actor id, so a
// skip_nsfw host leaves them out before any Group fetch: Lemmy 1.0's
// community.nsfw (crates/db_schema/src/source/community.rs:44), PieFed's and
// PyLova's alpha community.nsfw, and Mbin's magazine isAdult
// (src/DTO/MagazineResponseDto.php:26).
func TestPeerListings_FlagNSFWCommunities(t *testing.T) {
	for _, tc := range []struct {
		name        string
		host        string
		lister      func(t *testing.T) *LemmyLister
		wantFlagged string
		wantPlain   string
	}{
		{"Lemmy 1.0", v4FixtureHost, func(t *testing.T) *LemmyLister {
			fixture := newV4Fixture(t)
			fixture.add(v4FixtureHost, v4Community{name: "plain"})
			fixture.add(v4FixtureHost, v4Community{name: "flagged", nsfw: true})
			lister, _ := newV4Lister(t, fixture, LemmyListerOptions{})
			return lister
		}, "https://lemmy10.test/c/flagged", "https://lemmy10.test/c/plain"},
		{"PieFed", piefedFixtureHost, func(t *testing.T) *LemmyLister {
			fixture := newAlphaFixture(t, piefedNextPage)
			fixture.add(piefedFixtureHost, alphaCommunity{name: "plain"})
			fixture.add(piefedFixtureHost, alphaCommunity{name: "flagged", nsfw: true})
			lister, _ := newAlphaLister(t, fixture, piefedSoftware, LemmyListerOptions{})
			return lister
		}, "https://piefed.test/c/flagged", "https://piefed.test/c/plain"},
		{"PyLova", pylovaFixtureHost, func(t *testing.T) *LemmyLister {
			fixture := newAlphaFixture(t, piefedNextPage)
			fixture.add(pylovaFixtureHost, alphaCommunity{name: "plain"})
			fixture.add(pylovaFixtureHost, alphaCommunity{name: "flagged", nsfw: true})
			lister, _ := newAlphaLister(t, fixture, pylovaSoftware, LemmyListerOptions{})
			return lister
		}, "https://pylova.test/c/flagged", "https://pylova.test/c/plain"},
		{"Mbin", mbinFixtureHost, func(t *testing.T) *LemmyLister {
			fixture := newMbinFixture(t)
			fixture.addMagazine(mbinFixtureHost, mbinMagazine{name: "plain"})
			fixture.addMagazine(mbinFixtureHost, mbinMagazine{name: "flagged", adult: true})
			lister, _ := newMbinLister(t, fixture, LemmyListerOptions{})
			return lister
		}, "https://mbin.test/m/flagged", "https://mbin.test/m/plain"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			listing := tc.lister(t).ListCommunities(context.Background(), tc.host, oldPosition(1))

			require.NoError(t, listing.Err)
			assert.ElementsMatch(t, []string{tc.wantFlagged, tc.wantPlain}, listing.ActorIDs)
			assert.True(t, listing.NSFW[tc.wantFlagged], "the NSFW community is flagged")
			assert.False(t, listing.NSFW[tc.wantPlain], "the SFW community is not flagged")
		})
	}
}
