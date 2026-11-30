package ingest

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests below pin the Mbin 1.11.0 walks (~/Code/mbin): /api/magazines for
// the community list and /api/entries for the post walk. Both page by p and
// answer pagination.maxPage; a p past it is a 404 (magazines) or a 500
// (entries), so the walks stop at currentPage == maxPage.

// mbinSoftware is what an Mbin 1.11.0 host's nodeinfo states
// (src/Service/ProjectInfoService.php:13-16).
var mbinSoftware = fixedSoftwareVersion{name: "mbin", version: "1.11.0"}

func newMbinLister(t *testing.T, fixture *mbinFixture, options LemmyListerOptions) (*LemmyLister, *syncBuffer) {
	t.Helper()
	if options.Software == nil {
		options.Software = mbinSoftware
	}
	return newListerOverClient(t, fixture.client(), options)
}

// mbinMagazinesQuery is the query of every magazines request
// (MagazineRetrieveApi.php:221-237): perPage at BaseApi::MAX_PER_PAGE.
func mbinMagazinesQuery(page string) url.Values {
	return url.Values{
		"federation": {"local"}, "hide_adult": {"show"}, "sort": {"newest"}, "perPage": {"100"}, "p": {page},
	}
}

// mbinEntriesQuery is the query of every entries request
// (EntriesRetrieveApi.php:186-233); the handler never reads perPage.
func mbinEntriesQuery(page string) url.Values {
	return url.Values{"federation": {"local"}, "sort": {"newest"}, "p": {page}}
}

func mbinQueries(query func(string) url.Values, pages ...string) []url.Values {
	queries := make([]url.Values, 0, len(pages))
	for _, page := range pages {
		queries = append(queries, query(page))
	}
	return queries
}

// mbinMagazineActorIDs are the actor ids of the default magazines first to
// last on mbin.test: the ap_magazine URL /m/<name> (GroupFactory.php:113-124,
// activity_pub.yaml:85-88).
func mbinMagazineActorIDs(first, last int) []string {
	ids := make([]string, 0, max(last-first+1, 0))
	for n := first; n <= last; n++ {
		ids = append(ids, fmt.Sprintf("https://mbin.test/m/community-%05d", n))
	}
	return ids
}

func stringPointer(value string) *string { return &value }

// B6: the magazine list pages to currentPage == maxPage and never asks for a
// p past it. An empty instance answers count 0, maxPage 1, items [].
func TestMbinListing_PagesToMaxPage(t *testing.T) {
	for _, tc := range []struct {
		name      string
		count     int
		wantPages []string
	}{
		{"an empty instance", 0, []string{"1"}},
		{"one short page", 99, []string{"1"}},
		{"one full page is the last", 100, []string{"1"}},
		{"three pages, the last short", 250, []string{"1", "2", "3"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := newMbinFixture(t)
			fixture.known(mbinFixtureHost)
			fixture.addMagazines(mbinFixtureHost, tc.count)
			lister, _ := newMbinLister(t, fixture, LemmyListerOptions{})

			listing := lister.ListCommunities(context.Background(), mbinFixtureHost, oldPosition(1))

			requirePeerRequests(t, fixture.recorded(), mbinFixtureHost, "/api/magazines",
				mbinQueries(mbinMagazinesQuery, tc.wantPages...))
			require.NoError(t, listing.Err)
			assert.ElementsMatch(t, mbinMagazineActorIDs(1, tc.count), listing.ActorIDs)
			requirePosition(t, oldPosition(1), listing.Next)
			assert.False(t, listing.ReachedLimit)
		})
	}
}

// A local magazine (apProfileId null) is "<scheme>://<host>/m/<name>"; a
// magazine with apProfileId is that id, dropped and logged when it is on
// another host.
func TestMbinListing_MapsMagazineActorIDs(t *testing.T) {
	fixture := newMbinFixture(t)
	fixture.addMagazine(mbinFixtureHost, mbinMagazine{name: "tech"})
	fixture.addMagazine(mbinFixtureHost, mbinMagazine{name: "alias", apProfileID: stringPointer("https://mbin.test/m/alias-profile")})
	fixture.addMagazine(mbinFixtureHost, mbinMagazine{name: "remote", apProfileID: stringPointer("https://lemmy3.test/c/remote")})
	lister, logs := newMbinLister(t, fixture, LemmyListerOptions{})

	listing := lister.ListCommunities(context.Background(), mbinFixtureHost, oldPosition(1))

	require.NoError(t, listing.Err)
	assert.ElementsMatch(t, []string{"https://mbin.test/m/tech", "https://mbin.test/m/alias-profile"}, listing.ActorIDs)
	assert.True(t, listingLogMentions(t, logs, "WARN", "https://lemmy3.test/c/remote"), "the dropped actor id is logged")
}

// At the page cap the read's Next is the page not yet read, and the next read
// starts there and finishes back at the first position.
func TestMbinListing_PageCapGivesTheNextPage(t *testing.T) {
	fixture := newMbinFixture(t)
	fixture.addMagazines(mbinFixtureHost, 250)
	lister, _ := newMbinLister(t, fixture, LemmyListerOptions{MaxPages: 2})

	first := lister.ListCommunities(context.Background(), mbinFixtureHost, oldPosition(1))

	require.NoError(t, first.Err)
	assert.Equal(t, []string{"1", "2"}, fixture.pagesRequested(mbinFixtureHost, "/api/magazines", "p"))
	assert.ElementsMatch(t, mbinMagazineActorIDs(51, 250), first.ActorIDs, "newest first")
	requirePosition(t, ListingPosition{Sort: "Old", Page: 3}, first.Next)

	second := lister.ListCommunities(context.Background(), mbinFixtureHost, first.Next)

	require.NoError(t, second.Err)
	assert.Equal(t, []string{"1", "2", "3"}, fixture.pagesRequested(mbinFixtureHost, "/api/magazines", "p"))
	assert.ElementsMatch(t, mbinMagazineActorIDs(1, 50), second.ActorIDs)
	requirePosition(t, oldPosition(1), second.Next)
}

// A body Mbin would not send fails the read and keeps nothing from it.
func TestMbinListing_RejectsBodiesMbinWouldNotSend(t *testing.T) {
	for _, tc := range []struct {
		name string
		body string
	}{
		{"no items array", `{"pagination":{"count":1,"currentPage":1,"maxPage":1,"perPage":100}}`},
		{"no pagination", `{"items":[{"magazineId":1,"name":"tech","apId":null,"apProfileId":null}]}`},
		{"an empty pagination", `{"items":[],"pagination":{}}`},
		{"a currentPage that is not the page asked for", `{"items":[],"pagination":{"count":0,"currentPage":2,"maxPage":2,"perPage":100}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := newMbinFixture(t)
			fixture.serveBody(mbinFixtureHost, "/api/magazines", "1", tc.body)
			lister, _ := newMbinLister(t, fixture, LemmyListerOptions{})

			listing := lister.ListCommunities(context.Background(), mbinFixtureHost, oldPosition(1))

			assert.Equal(t, []string{"1"}, fixture.pagesRequested(mbinFixtureHost, "/api/magazines", "p"))
			require.Error(t, listing.Err)
			assert.NotContains(t, listing.Err.Error(), "unexpected status", "the body failed the read, not the status")
			assert.Empty(t, listing.ActorIDs)
		})
	}
}

// The upstream-derived magazines page decodes to its two local magazines.
func TestMbinListing_DecodesTheUpstreamPage(t *testing.T) {
	fixture := newMbinFixture(t)
	fixture.serveBody(mbinFixtureHost, "/api/magazines", "1", peerAPIFixture(t, "mbin-1.11.0", "api_magazines.json"))
	lister, _ := newMbinLister(t, fixture, LemmyListerOptions{})

	listing := lister.ListCommunities(context.Background(), mbinFixtureHost, oldPosition(1))

	assert.Equal(t, []string{"1"}, fixture.pagesRequested(mbinFixtureHost, "/api/magazines", "p"))
	require.NoError(t, listing.Err)
	assert.Equal(t, []string{"https://mbin.test/m/books", "https://mbin.test/m/tech"}, listing.ActorIDs)
	requirePosition(t, oldPosition(1), listing.Next)
}

// mbinPostedEntries are entries first to last on mbin.test, entry n created
// at postMinute(n) in the local magazine posted-n.
func mbinPostedEntries(first, last int) []mbinListedEntry {
	entries := make([]mbinListedEntry, 0, last-first+1)
	for n := first; n <= last; n++ {
		entries = append(entries, mbinListedEntry{
			id: int64(n), created: postMinute(n), magazine: mbinMagazine{id: int64(n), name: fmt.Sprintf("posted-%d", n)},
		})
	}
	return entries
}

// mbinPostedActorIDs are the magazine actor ids of mbinPostedEntries.
func mbinPostedActorIDs(first, last int, except ...int) []string {
	ids := []string{}
	for n := first; n <= last; n++ {
		if !containsInt(except, n) {
			ids = append(ids, fmt.Sprintf("https://mbin.test/m/posted-%d", n))
		}
	}
	return ids
}

func containsInt(values []int, value int) bool {
	for _, candidate := range values {
		if candidate == value {
			return true
		}
	}
	return false
}

// B7: the entry walk reads 25-entry pages newest first down to the page
// holding the since mark (createdAt, then entryId).
func TestMbinPostWalk_WalksToTheSinceMark(t *testing.T) {
	fixture := newMbinFixture(t)
	fixture.addEntries(mbinFixtureHost, mbinPostedEntries(1, 60)...)
	lister, _ := newMbinLister(t, fixture, LemmyListerOptions{})

	walk := lister.RecentPostCommunities(context.Background(), mbinFixtureHost,
		PostMark{Published: postMinute(30), PostID: 30})

	requirePeerRequests(t, fixture.recorded(), mbinFixtureHost, "/api/entries",
		mbinQueries(mbinEntriesQuery, "1", "2"))
	require.NoError(t, walk.Err)
	assert.ElementsMatch(t, mbinPostedActorIDs(11, 60), walk.ActorIDs)
	requireMark(t, PostMark{Published: time.Date(2026, time.October, 1, 1, 0, 0, 0, time.UTC), PostID: 60}, walk.Newest)
}

// Entries page at a fixed 25 that PostLimit does not change (the handler never
// reads perPage, ContentRepository.php:29,:60), and private entries are dropped
// after paging, so a page can hold fewer than 25 or fewer than PostLimit without
// being the last. The walk reads to maxPage and never past it (a 500).
func TestMbinPostWalk_PagesToMaxPage(t *testing.T) {
	for _, tc := range []struct {
		name      string
		entries   int
		private   []int
		postLimit int
		wantPages []string
	}{
		{"a page short of PostLimit", 60, nil, 0, []string{"1", "2", "3"}},
		{"a page short by a private entry", 60, []int{55}, 0, []string{"1", "2", "3"}},
		{"PostLimit below the page size", 30, nil, 2, []string{"1", "2"}},
		{"no entries", 0, nil, 0, []string{"1"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := newMbinFixture(t)
			fixture.known(mbinFixtureHost)
			for _, entry := range mbinPostedEntries(1, tc.entries) {
				entry.private = containsInt(tc.private, int(entry.id))
				fixture.addEntries(mbinFixtureHost, entry)
			}
			lister, _ := newMbinLister(t, fixture, LemmyListerOptions{PostLimit: tc.postLimit})

			walk := lister.RecentPostCommunities(context.Background(), mbinFixtureHost, PostMark{})

			requirePeerRequests(t, fixture.recorded(), mbinFixtureHost, "/api/entries",
				mbinQueries(mbinEntriesQuery, tc.wantPages...))
			require.NoError(t, walk.Err)
			assert.ElementsMatch(t, mbinPostedActorIDs(1, tc.entries, tc.private...), walk.ActorIDs)
		})
	}
}

// An entry's magazine maps as on the magazine list: a local magazine to
// /m/<name>, a remote one to its apProfileId, dropped and logged off-host.
func TestMbinPostWalk_MapsMagazineActorIDs(t *testing.T) {
	fixture := newMbinFixture(t)
	fixture.addEntries(mbinFixtureHost,
		mbinListedEntry{id: 2, created: postMinute(2), magazine: mbinMagazine{id: 1, name: "tech"}},
		mbinListedEntry{id: 1, created: postMinute(1), magazine: mbinMagazine{
			id: 2, name: "remote", apProfileID: stringPointer("https://lemmy3.test/c/remote"),
		}},
	)
	lister, logs := newMbinLister(t, fixture, LemmyListerOptions{})

	walk := lister.RecentPostCommunities(context.Background(), mbinFixtureHost, PostMark{})

	require.NoError(t, walk.Err)
	assert.Equal(t, []string{"https://mbin.test/m/tech"}, walk.ActorIDs)
	assert.True(t, postLogHas(t, logs, "WARN", "https://lemmy3.test/c/remote"), "the dropped actor id is logged")
}

// isPinned is a magazine pin, not an instance feature: sort=newest does not lift
// it (ContentRepository.php:643-645), so a pinned entry moves Newest like any
// other.
func TestMbinPostWalk_PinnedEntryMovesNewest(t *testing.T) {
	fixture := newMbinFixture(t)
	fixture.addEntries(mbinFixtureHost, mbinPostedEntries(1, 3)...)
	fixture.addEntries(mbinFixtureHost, mbinListedEntry{
		id: 4, created: postMinute(4), pinned: true, magazine: mbinMagazine{id: 4, name: "pinned"},
	})
	lister, _ := newMbinLister(t, fixture, LemmyListerOptions{})

	walk := lister.RecentPostCommunities(context.Background(), mbinFixtureHost, PostMark{})

	require.NoError(t, walk.Err)
	assert.Contains(t, walk.ActorIDs, "https://mbin.test/m/pinned")
	requireMark(t, PostMark{Published: time.Date(2026, time.October, 1, 0, 4, 0, 0, time.UTC), PostID: 4}, walk.Newest)
}

// A body Mbin would not send fails the walk.
func TestMbinPostWalk_RejectsBodiesMbinWouldNotSend(t *testing.T) {
	for _, tc := range []struct {
		name string
		body string
	}{
		{"no items array", `{"pagination":{"count":1,"currentPage":1,"maxPage":1,"perPage":25}}`},
		{"no pagination", `{"items":[{"entryId":1,"createdAt":"2026-10-01T00:01:00+00:00","isPinned":false,"magazine":{"name":"tech","apId":null,"apProfileId":null}}]}`},
		{"an entry with no createdAt", `{"items":[{"entryId":1,"isPinned":false,"magazine":{"name":"tech","apId":null,"apProfileId":null}}],"pagination":{"count":1,"currentPage":1,"maxPage":1,"perPage":25}}`},
		{"more than 25 entries", `{"items":[` + mbinEntryItems(26) + `],"pagination":{"count":26,"currentPage":1,"maxPage":1,"perPage":25}}`},
		{"an empty pagination", `{"items":[],"pagination":{}}`},
		{"a currentPage that is not the page asked for", `{"items":[],"pagination":{"count":0,"currentPage":2,"maxPage":2,"perPage":25}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := newMbinFixture(t)
			fixture.serveBody(mbinFixtureHost, "/api/entries", "1", tc.body)
			lister, _ := newMbinLister(t, fixture, LemmyListerOptions{})

			walk := lister.RecentPostCommunities(context.Background(), mbinFixtureHost, PostMark{})

			assert.Equal(t, []string{"1"}, fixture.pagesRequested(mbinFixtureHost, "/api/entries", "p"))
			require.Error(t, walk.Err)
			assert.NotContains(t, walk.Err.Error(), "unexpected status", "the body failed the walk, not the status")
		})
	}
}

// mbinEntryItems is n minimal entries list items on mbin.test, ids from 1.
func mbinEntryItems(n int) string {
	items := make([]string, 0, n)
	for id := 1; id <= n; id++ {
		items = append(items, fmt.Sprintf(
			`{"entryId":%d,"createdAt":"2026-10-01T00:01:00+00:00","isPinned":false,"magazine":{"name":"tech","apId":null,"apProfileId":null}}`, id))
	}
	return strings.Join(items, ",")
}

// A page whose currentPage stays at 1 while maxPage is 3 fails the read at
// the second page, on both Mbin lists, instead of being followed to maxPage
// by the page numbers the lister asks for.
func TestMbin_RejectsACurrentPageStuckBelowTheRequestedOne(t *testing.T) {
	const stuckMagazines = `{"items":[{"magazineId":1,"name":"tech","apId":null,"apProfileId":null}],"pagination":{"count":3,"currentPage":1,"maxPage":3,"perPage":100}}`
	const stuckEntries = `{"items":[{"entryId":1,"createdAt":"2026-10-01T00:01:00+00:00","isPinned":false,"magazine":{"name":"tech","apId":null,"apProfileId":null}}],"pagination":{"count":75,"currentPage":1,"maxPage":3,"perPage":25}}`
	t.Run("magazines", func(t *testing.T) {
		fixture := newMbinFixture(t)
		for _, page := range []string{"1", "2", "3"} {
			fixture.serveBody(mbinFixtureHost, "/api/magazines", page, stuckMagazines)
		}
		lister, _ := newMbinLister(t, fixture, LemmyListerOptions{})

		listing := lister.ListCommunities(context.Background(), mbinFixtureHost, oldPosition(1))

		assert.Equal(t, []string{"1", "2"}, fixture.pagesRequested(mbinFixtureHost, "/api/magazines", "p"))
		require.Error(t, listing.Err)
		assert.NotContains(t, listing.Err.Error(), "unexpected status", "the body failed the read, not the status")
	})
	t.Run("entries", func(t *testing.T) {
		fixture := newMbinFixture(t)
		for _, page := range []string{"1", "2", "3"} {
			fixture.serveBody(mbinFixtureHost, "/api/entries", page, stuckEntries)
		}
		lister, _ := newMbinLister(t, fixture, LemmyListerOptions{})

		walk := lister.RecentPostCommunities(context.Background(), mbinFixtureHost, PostMark{})

		assert.Equal(t, []string{"1", "2"}, fixture.pagesRequested(mbinFixtureHost, "/api/entries", "p"))
		require.Error(t, walk.Err)
		assert.NotContains(t, walk.Err.Error(), "unexpected status", "the body failed the walk, not the status")
	})
}

// The upstream-derived entries page decodes: both magazines, and Newest is the
// pinned entry 45.
func TestMbinPostWalk_DecodesTheUpstreamPage(t *testing.T) {
	fixture := newMbinFixture(t)
	fixture.serveBody(mbinFixtureHost, "/api/entries", "1", peerAPIFixture(t, "mbin-1.11.0", "api_entries.json"))
	lister, _ := newMbinLister(t, fixture, LemmyListerOptions{})

	walk := lister.RecentPostCommunities(context.Background(), mbinFixtureHost, PostMark{})

	assert.Equal(t, []string{"1"}, fixture.pagesRequested(mbinFixtureHost, "/api/entries", "p"))
	require.NoError(t, walk.Err)
	assert.Equal(t, []string{"https://mbin.test/m/tech", "https://mbin.test/m/books"}, walk.ActorIDs)
	requireMark(t, PostMark{Published: time.Date(2026, time.October, 2, 9, 0, 0, 0, time.UTC), PostID: 45}, walk.Newest)
}

// B8 across peers: one lister over a PieFed, a PyLova, an Mbin and a Lemmy
// 0.19 host, called in an interleaved order through both walks, reads each host
// over its own API and never carries one host's choice to another.
func TestLemmyLister_ChoosesThePeerAPIPerHost(t *testing.T) {
	const (
		piefedHost = "piefed.test"
		pylovaHost = "pylova.test"
		mbinHost   = "mbin.test"
		lemmyHost  = "lemmy019.test"
	)
	alpha := newAlphaFixture(t, piefedNextPage)
	mbin := newMbinFixture(t)
	lemmy := newLemmyFixture(t)
	for _, host := range []string{piefedHost, pylovaHost} {
		alpha.addCommunities(host, 1)
		alpha.addPosts(host, alphaPost{id: 1, published: postMinute(1), community: "https://" + host + "/c/community-00001"})
	}
	mbin.addMagazines(mbinHost, 1)
	mbin.addEntries(mbinHost, mbinListedEntry{id: 1, created: postMinute(1), magazine: mbinMagazine{id: 1, name: "community-00001"}})
	lemmy.addCommunities(lemmyHost, 1)
	lemmy.addPosts(lemmyHost, lemmyPost{id: 1, published: postMinute(1), community: "https://" + lemmyHost + "/c/community-00001"})
	router := &pathRecordingRouter{
		routes: map[string]http.RoundTripper{
			piefedHost: alpha.transport(), pylovaHost: alpha.transport(),
			mbinHost: mbin.transport(), lemmyHost: lemmy.client().Transport,
		},
		paths: map[string][]string{},
	}
	software := softwareByHost{
		piefedHost: piefedSoftware, pylovaHost: pylovaSoftware, mbinHost: mbinSoftware, lemmyHost: lemmy019Software,
	}
	lister, _ := newListerOverClient(t, &http.Client{Transport: router}, LemmyListerOptions{Software: software})

	communities := map[string]string{
		piefedHost: "https://piefed.test/c/community-00001",
		pylovaHost: "https://pylova.test/c/community-00001",
		mbinHost:   "https://mbin.test/m/community-00001",
		lemmyHost:  "https://lemmy019.test/c/community-00001",
	}
	for _, call := range []struct {
		host  string
		walks bool
	}{
		{piefedHost, false}, {mbinHost, true}, {lemmyHost, false}, {pylovaHost, true},
		{mbinHost, false}, {piefedHost, true}, {pylovaHost, false}, {lemmyHost, true},
	} {
		if call.walks {
			walk := lister.RecentPostCommunities(context.Background(), call.host, PostMark{})
			assert.NoError(t, walk.Err, "post walk of %s", call.host)
			assert.Equal(t, []string{communities[call.host]}, walk.ActorIDs, "post walk of %s", call.host)
			continue
		}
		listing := lister.ListCommunities(context.Background(), call.host, oldPosition(1))
		assert.NoError(t, listing.Err, "listing of %s", call.host)
		assert.Equal(t, []string{communities[call.host]}, listing.ActorIDs, "listing of %s", call.host)
	}

	assert.Equal(t, map[string][]string{
		piefedHost: {"/api/alpha/community/list", "/api/alpha/post/list", "/api/alpha/post/list"},
		pylovaHost: {"/api/alpha/post/list", "/api/alpha/post/list", "/api/alpha/community/list"},
		mbinHost:   {"/api/entries", "/api/magazines"},
		lemmyHost:  {"/api/v3/community/list", "/api/v3/post/list"},
	}, router.paths)
}
