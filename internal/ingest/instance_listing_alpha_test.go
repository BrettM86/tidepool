package ingest

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests below pin the PieFed 1.8.8 and PyLova 0.3.0 walks over /api/alpha
// (~/Code/piefed, ~/Code/pylova). Both name their software "piefed" in nodeinfo
// (pylova app/activitypub/routes.py:181, :208), so the lister reads any
// "piefed" host this way whatever its version.

// What a PieFed 1.8.8 and a PyLova 0.3.0 host's nodeinfo state.
var (
	piefedSoftware = fixedSoftwareVersion{name: "piefed", version: "1.8.8"}
	pylovaSoftware = fixedSoftwareVersion{name: "piefed", version: "0.3.0"}
)

// newAlphaLister is a real lister over the alpha fixture whose lookup answers
// software unless options sets another.
func newAlphaLister(t *testing.T, fixture *alphaFixture, software fixedSoftwareVersion, options LemmyListerOptions) (*LemmyLister, *syncBuffer) {
	t.Helper()
	if options.Software == nil {
		options.Software = software
	}
	return newListerOverClient(t, fixture.client(), options)
}

// alphaCommunityListQuery is the query of every alpha community list request
// (schema.py:802-807; PascalCase sort and type, :18, :21).
func alphaCommunityListQuery(page string) url.Values {
	return url.Values{
		"type_": {"Local"}, "sort": {"Old"}, "show_nsfw": {"true"}, "limit": {"50"}, "page": {page},
	}
}

// alphaPostListQuery is the query of every alpha post list request
// (schema.py:1559-1572): nsfw=Include because an absent nsfw drops nsfw posts
// (post.py:438-440), ignore_sticky=true so instance stickies keep date order
// (:456-458).
func alphaPostListQuery(limit, page string) url.Values {
	return url.Values{
		"type_": {"Local"}, "sort": {"New"}, "nsfw": {"Include"}, "ignore_sticky": {"true"},
		"limit": {limit}, "page": {page},
	}
}

// requirePeerRequests checks every request a peer fixture saw: host, scheme,
// user agent, path and the literal query of each, in order.
func requirePeerRequests(t *testing.T, requests []peerRequest, host, path string, want []url.Values) {
	t.Helper()
	require.Len(t, requests, len(want), "one request per page and no more: %+v", requests)
	for index, request := range requests {
		assert.Equal(t, host, request.host)
		assert.Equal(t, "https", request.scheme)
		assert.Equal(t, listingUserAgent, request.userAgent)
		assert.Equal(t, path, request.path)
		assert.Equal(t, want[index], request.query, "request %d", index)
	}
}

// alphaHosts are the two alpha peers, each on its fixture host.
var alphaHosts = []struct {
	name     string
	host     string
	software fixedSoftwareVersion
	rule     alphaNextPageRule
}{
	{"PieFed", piefedFixtureHost, piefedSoftware, piefedNextPage},
	{"PyLova", pylovaFixtureHost, pylovaSoftware, pylovaNextPage},
}

// B4: the community list follows next_page, a page number string, until it is
// null (community.py:118-121), and returns every local community.
func TestAlphaListing_FollowsNextPageToNull(t *testing.T) {
	for _, peer := range alphaHosts {
		for _, tc := range []struct {
			name      string
			count     int
			wantPages []string
		}{
			{"no communities", 0, []string{"1"}},
			{"one short page", 49, []string{"1"}},
			{"a full last page has a null next_page", 100, []string{"1", "2"}},
			{"three pages, the last short", 120, []string{"1", "2", "3"}},
		} {
			t.Run(peer.name+"/"+tc.name, func(t *testing.T) {
				fixture := newAlphaFixture(t, peer.rule)
				fixture.known(peer.host)
				fixture.addCommunities(peer.host, tc.count)
				lister, _ := newAlphaLister(t, fixture, peer.software, LemmyListerOptions{})

				listing := lister.ListCommunities(context.Background(), peer.host, oldPosition(1))

				want := make([]url.Values, 0, len(tc.wantPages))
				for _, page := range tc.wantPages {
					want = append(want, alphaCommunityListQuery(page))
				}
				requirePeerRequests(t, fixture.recorded(), peer.host, "/api/alpha/community/list", want)
				require.NoError(t, listing.Err)
				assert.ElementsMatch(t, lemmyActorIDs(peer.host, 1, tc.count), listing.ActorIDs)
				requirePosition(t, oldPosition(1), listing.Next)
				assert.False(t, listing.ReachedLimit)
			})
		}
	}
}

// The alpha actor_id is public_url(), which keeps the name's case (piefed
// app/models.py:822-824), while the community's ActivityPub id is lowercased
// (profile_id :818-820; app/community/routes.py:126 vs :127). The lister
// returns the ActivityPub id.
func TestAlphaListing_LowercasesActorIDs(t *testing.T) {
	fixture := newAlphaFixture(t, piefedNextPage)
	fixture.add(piefedFixtureHost, alphaCommunity{name: "TechNews"})
	fixture.add(piefedFixtureHost, alphaCommunity{name: "meta"})
	lister, _ := newAlphaLister(t, fixture, piefedSoftware, LemmyListerOptions{})

	listing := lister.ListCommunities(context.Background(), piefedFixtureHost, oldPosition(1))

	require.NoError(t, listing.Err)
	assert.Equal(t, []string{"https://piefed.test/c/technews", "https://piefed.test/c/meta"}, listing.ActorIDs)
}

// At the page cap the read's Next is the page not yet read, and the next read
// starts there and finishes back at the first position.
func TestAlphaListing_PageCapGivesTheNextPage(t *testing.T) {
	fixture := newAlphaFixture(t, piefedNextPage)
	fixture.addCommunities(piefedFixtureHost, 120)
	lister, _ := newAlphaLister(t, fixture, piefedSoftware, LemmyListerOptions{MaxPages: 2})

	first := lister.ListCommunities(context.Background(), piefedFixtureHost, oldPosition(1))

	require.NoError(t, first.Err)
	assert.Equal(t, []string{"1", "2"}, fixture.pagesRequested(piefedFixtureHost, "/api/alpha/community/list", "page"))
	assert.ElementsMatch(t, lemmyActorIDs(piefedFixtureHost, 1, 100), first.ActorIDs)
	requirePosition(t, ListingPosition{Sort: "Old", Page: 3}, first.Next)

	second := lister.ListCommunities(context.Background(), piefedFixtureHost, first.Next)

	require.NoError(t, second.Err)
	assert.Equal(t, []string{"1", "2", "3"}, fixture.pagesRequested(piefedFixtureHost, "/api/alpha/community/list", "page"))
	assert.ElementsMatch(t, lemmyActorIDs(piefedFixtureHost, 101, 120), second.ActorIDs)
	requirePosition(t, oldPosition(1), second.Next)
}

// A body PieFed would not send fails the read and keeps nothing from it.
func TestAlphaListing_RejectsBodiesPieFedWouldNotSend(t *testing.T) {
	for _, tc := range []struct {
		name string
		body string
	}{
		{"no communities array", `{"next_page":null}`},
		{"a community with no published", `{"communities":[{"community":{"id":1,"name":"a","actor_id":"https://piefed.test/c/a","local":true}}],"next_page":null}`},
		{"a next_page naming the page read", `{"communities":[],"next_page":"1"}`},
		{"a next_page before the page read", `{"communities":[],"next_page":"0"}`},
		{"a next_page that is not a number", `{"communities":[],"next_page":"abc"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := newAlphaFixture(t, piefedNextPage)
			fixture.serveBody(piefedFixtureHost, "/api/alpha/community/list", "1", tc.body)
			lister, _ := newAlphaLister(t, fixture, piefedSoftware, LemmyListerOptions{})

			listing := lister.ListCommunities(context.Background(), piefedFixtureHost, oldPosition(1))

			assert.Equal(t, []string{"1"}, fixture.pagesRequested(piefedFixtureHost, "/api/alpha/community/list", "page"))
			require.Error(t, listing.Err)
			assert.NotContains(t, listing.Err.Error(), "unexpected status", "the body failed the read, not the status")
			assert.Empty(t, listing.ActorIDs)
		})
	}
}

// A listed community whose actor_id is on another host is dropped and logged.
func TestAlphaListing_DropsCommunitiesOfOtherHosts(t *testing.T) {
	fixture := newAlphaFixture(t, piefedNextPage)
	fixture.addCommunities(piefedFixtureHost, 2)
	fixture.add(piefedFixtureHost, alphaCommunity{name: "visitor", actorID: "https://elsewhere.test/c/visitor"})
	lister, logs := newAlphaLister(t, fixture, piefedSoftware, LemmyListerOptions{})

	listing := lister.ListCommunities(context.Background(), piefedFixtureHost, oldPosition(1))

	require.NoError(t, listing.Err)
	assert.ElementsMatch(t, []string{
		"https://piefed.test/c/community-00001", "https://piefed.test/c/community-00002",
	}, listing.ActorIDs)
	assert.True(t, listingLogMentions(t, logs, "WARN", "https://elsewhere.test/c/visitor"),
		"the dropped actor id is logged")
}

// peerAPIFixture reads an upstream-derived API body from
// internal/ap/testdata/<dir> (MANIFEST.md cites each).
func peerAPIFixture(t *testing.T, dir, name string) string {
	t.Helper()
	body, err := os.ReadFile(filepath.Join("..", "ap", "testdata", dir, name))
	require.NoError(t, err)
	return string(body)
}

// The upstream-derived community list pages decode to their lowercased actor ids.
func TestAlphaListing_DecodesTheUpstreamPage(t *testing.T) {
	for _, tc := range []struct {
		name     string
		dir      string
		host     string
		software fixedSoftwareVersion
		want     []string
	}{
		{"PieFed", "piefed-1.8.8", piefedFixtureHost, piefedSoftware, []string{
			"https://piefed.test/c/tidetest", "https://piefed.test/c/technews", "https://piefed.test/c/meta",
		}},
		{"PyLova", "pylova-0.3.0", pylovaFixtureHost, pylovaSoftware, []string{
			"https://pylova.test/c/gardening", "https://pylova.test/c/seedswap", "https://pylova.test/c/meta",
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := newAlphaFixture(t, piefedNextPage)
			fixture.serveBody(tc.host, "/api/alpha/community/list", "1", peerAPIFixture(t, tc.dir, "api_alpha_community_list.json"))
			lister, _ := newAlphaLister(t, fixture, tc.software, LemmyListerOptions{})

			listing := lister.ListCommunities(context.Background(), tc.host, oldPosition(1))

			assert.Equal(t, []string{"1"}, fixture.pagesRequested(tc.host, "/api/alpha/community/list", "page"))
			require.NoError(t, listing.Err)
			assert.Equal(t, tc.want, listing.ActorIDs)
			requirePosition(t, oldPosition(1), listing.Next)
		})
	}
}

// alphaPostedPosts are posts first to last on host, post n published at
// postMinute(n) in https://<host>/c/posted-n.
func alphaPostedPosts(host string, first, last int) []alphaPost {
	posts := make([]alphaPost, 0, last-first+1)
	for n := first; n <= last; n++ {
		posts = append(posts, alphaPost{
			id: int64(n), published: postMinute(n), community: fmt.Sprintf("https://%s/c/posted-%d", host, n),
		})
	}
	return posts
}

// alphaPostListQueries is one alphaPostListQuery per page.
func alphaPostListQueries(limit string, pages ...string) []url.Values {
	queries := make([]url.Values, 0, len(pages))
	for _, page := range pages {
		queries = append(queries, alphaPostListQuery(limit, page))
	}
	return queries
}

// B5: the post walk reads pages newest first down to the page holding the
// since mark. Post 8 is instance_sticky and newest; ignore_sticky keeps it in
// date order, and like Lemmy's featured_local it must not move Newest, while
// its community is kept.
func TestAlphaPostWalk_WalksToTheSinceMark(t *testing.T) {
	fixture := newAlphaFixture(t, piefedNextPage)
	fixture.addPosts(piefedFixtureHost, alphaPostedPosts(piefedFixtureHost, 1, 7)...)
	fixture.addPosts(piefedFixtureHost, alphaPost{
		id: 8, published: postMinute(8), instanceSticky: true, community: "https://piefed.test/c/featured",
	})
	lister, _ := newAlphaLister(t, fixture, piefedSoftware, LemmyListerOptions{PostLimit: 2})

	walk := lister.RecentPostCommunities(context.Background(), piefedFixtureHost,
		PostMark{Published: postMinute(4), PostID: 4})

	requirePeerRequests(t, fixture.recorded(), piefedFixtureHost, "/api/alpha/post/list",
		alphaPostListQueries("2", "1", "2", "3"))
	require.NoError(t, walk.Err)
	assert.ElementsMatch(t, []string{
		"https://piefed.test/c/featured", "https://piefed.test/c/posted-7", "https://piefed.test/c/posted-6",
		"https://piefed.test/c/posted-5", "https://piefed.test/c/posted-4", "https://piefed.test/c/posted-3",
	}, walk.ActorIDs)
	requireMark(t, PostMark{Published: time.Date(2026, time.October, 1, 0, 7, 0, 0, time.UTC), PostID: 7}, walk.Newest)
}

// PAGE_LENGTH silently clamps limit (post.py:46-47): a server at 20 answers
// limit=50 with 20 posts, so a short page that is not empty is not the end.
// PieFed's next_page is null there too (21 > 1 + 20 is false), so only the
// empty page ends the walk, and the 21st post's community is found.
func TestAlphaPostWalk_AShortPageFromAClampedLimitIsNotTheEnd(t *testing.T) {
	fixture := newAlphaFixture(t, piefedNextPage)
	fixture.pageLength = 20
	fixture.addPosts(piefedFixtureHost, alphaPostedPosts(piefedFixtureHost, 1, 21)...)
	lister, _ := newAlphaLister(t, fixture, piefedSoftware, LemmyListerOptions{})

	walk := lister.RecentPostCommunities(context.Background(), piefedFixtureHost, PostMark{})

	requirePeerRequests(t, fixture.recorded(), piefedFixtureHost, "/api/alpha/post/list",
		alphaPostListQueries("50", "1", "2", "3"))
	require.NoError(t, walk.Err)
	assert.Len(t, walk.ActorIDs, 21)
	assert.Contains(t, walk.ActorIDs, "https://piefed.test/c/posted-1", "the 21st post, alone on page 2")
	requireMark(t, PostMark{Published: time.Date(2026, time.October, 1, 0, 21, 0, 0, time.UTC), PostID: 21}, walk.Newest)
}

// next_page is ignored: PyLova's (page + 1) * limit (post.py:534) is null on a
// full page 1 while page 2 holds more, and PieFed's page + 1 * limit
// (post.py:563) names a page 4 after the last full page 3. Either way the walk
// reads to the empty page and ends there without failing.
func TestAlphaPostWalk_IgnoresNextPage(t *testing.T) {
	for _, tc := range []struct {
		name      string
		host      string
		software  fixedSoftwareVersion
		rule      alphaNextPageRule
		posts     int
		wantPages []string
	}{
		{"PyLova null next_page on a full page", pylovaFixtureHost, pylovaSoftware, pylovaNextPage, 4, []string{"1", "2", "3"}},
		{"PieFed spurious next_page on the last page", piefedFixtureHost, piefedSoftware, piefedNextPage, 6, []string{"1", "2", "3", "4"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := newAlphaFixture(t, tc.rule)
			fixture.addPosts(tc.host, alphaPostedPosts(tc.host, 1, tc.posts)...)
			lister, _ := newAlphaLister(t, fixture, tc.software, LemmyListerOptions{PostLimit: 2})

			walk := lister.RecentPostCommunities(context.Background(), tc.host, PostMark{})

			requirePeerRequests(t, fixture.recorded(), tc.host, "/api/alpha/post/list",
				alphaPostListQueries("2", tc.wantPages...))
			require.NoError(t, walk.Err)
			want := []string{}
			for n := 1; n <= tc.posts; n++ {
				want = append(want, fmt.Sprintf("https://%s/c/posted-%d", tc.host, n))
			}
			assert.ElementsMatch(t, want, walk.ActorIDs)
		})
	}
}

// The page cap ends a walk without failing, keeping what it read.
func TestAlphaPostWalk_CapStopsTheWalkWithoutFailing(t *testing.T) {
	fixture := newAlphaFixture(t, piefedNextPage)
	fixture.addPosts(piefedFixtureHost, alphaPostedPosts(piefedFixtureHost, 1, 6)...)
	lister, _ := newAlphaLister(t, fixture, piefedSoftware, LemmyListerOptions{PostLimit: 2, MaxPostPages: 2})

	walk := lister.RecentPostCommunities(context.Background(), piefedFixtureHost, PostMark{})

	requirePeerRequests(t, fixture.recorded(), piefedFixtureHost, "/api/alpha/post/list",
		alphaPostListQueries("2", "1", "2"))
	require.NoError(t, walk.Err)
	assert.ElementsMatch(t, []string{
		"https://piefed.test/c/posted-6", "https://piefed.test/c/posted-5",
		"https://piefed.test/c/posted-4", "https://piefed.test/c/posted-3",
	}, walk.ActorIDs)
}

// A post's community actor_id is lowercased, as the community list's is.
func TestAlphaPostWalk_LowercasesCommunityActorIDs(t *testing.T) {
	fixture := newAlphaFixture(t, piefedNextPage)
	fixture.addPosts(piefedFixtureHost, alphaPost{id: 1, published: postMinute(1), community: "https://piefed.test/c/TechNews"})
	lister, _ := newAlphaLister(t, fixture, piefedSoftware, LemmyListerOptions{})

	walk := lister.RecentPostCommunities(context.Background(), piefedFixtureHost, PostMark{})

	require.NoError(t, walk.Err)
	assert.Equal(t, []string{"https://piefed.test/c/technews"}, walk.ActorIDs)
}

// A post body PieFed would not send fails the walk.
func TestAlphaPostWalk_RejectsBodiesPieFedWouldNotSend(t *testing.T) {
	for _, tc := range []struct {
		name string
		body string
	}{
		{"no posts array", `{"next_page":null}`},
		{"a post with no published", `{"posts":[{"post":{"id":1,"instance_sticky":false},"community":{"actor_id":"https://piefed.test/c/a"}}],"next_page":null}`},
		{"a post with no id", `{"posts":[{"post":{"published":"2026-10-01T00:01:00.000000Z","instance_sticky":false},"community":{"actor_id":"https://piefed.test/c/a"}}],"next_page":null}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := newAlphaFixture(t, piefedNextPage)
			fixture.serveBody(piefedFixtureHost, "/api/alpha/post/list", "1", tc.body)
			lister, _ := newAlphaLister(t, fixture, piefedSoftware, LemmyListerOptions{})

			walk := lister.RecentPostCommunities(context.Background(), piefedFixtureHost, PostMark{})

			assert.Equal(t, []string{"1"}, fixture.pagesRequested(piefedFixtureHost, "/api/alpha/post/list", "page"))
			require.Error(t, walk.Err)
			assert.NotContains(t, walk.Err.Error(), "unexpected status", "the body failed the walk, not the status")
		})
	}
}

// The upstream-derived post list pages decode: every community kept and
// lowercased, and Newest is post 42, since post 50 is instance_sticky. The
// fixture page is not empty, so the walk reads page 2, which is.
func TestAlphaPostWalk_DecodesTheUpstreamPage(t *testing.T) {
	for _, tc := range []struct {
		name     string
		dir      string
		host     string
		software fixedSoftwareVersion
		want     []string
	}{
		{"PieFed", "piefed-1.8.8", piefedFixtureHost, piefedSoftware, []string{
			"https://piefed.test/c/meta", "https://piefed.test/c/tidetest", "https://piefed.test/c/technews",
		}},
		{"PyLova", "pylova-0.3.0", pylovaFixtureHost, pylovaSoftware, []string{
			"https://pylova.test/c/meta", "https://pylova.test/c/gardening", "https://pylova.test/c/seedswap",
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := newAlphaFixture(t, piefedNextPage)
			fixture.serveBody(tc.host, "/api/alpha/post/list", "1", peerAPIFixture(t, tc.dir, "api_alpha_post_list.json"))
			lister, _ := newAlphaLister(t, fixture, tc.software, LemmyListerOptions{})

			walk := lister.RecentPostCommunities(context.Background(), tc.host, PostMark{})

			assert.Equal(t, []string{"1", "2"}, fixture.pagesRequested(tc.host, "/api/alpha/post/list", "page"))
			require.NoError(t, walk.Err)
			assert.Equal(t, tc.want, walk.ActorIDs)
			requireMark(t, PostMark{Published: time.Date(2026, time.October, 1, 10, 0, 0, 123456000, time.UTC), PostID: 42}, walk.Newest)
		})
	}
}
