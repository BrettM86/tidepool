package ingest

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/store"
)

// The tests below pin the counts each peer API's community list carries
// (docs/PRD_COMMUNITY_STATS.md, "Reading the counts"), read off one list item:
//
//	Lemmy 1.0 /api/v4    community.subscribers|posts|comments|users_active_month
//	Lemmy 0.19 /api/v3   counts.subscribers|posts|comments|users_active_month
//	PieFed, PyLova alpha counts.total_subscriptions_count|post_count|post_reply_count|active_monthly
//	Mbin /api/magazines  subscriptionsCount|entryCount|entryCommentCount (no active month)

// lemmy019CountsHost is the host of the Lemmy 0.19 list pages these tests serve.
const lemmy019CountsHost = "lemmy019.test"

// countsPeerAPI is one peer API's community list, as these tests write and
// serve it. counts is the raw JSON object members of one item's counts, in
// the API's own names; the API places them where it carries them.
type countsPeerAPI struct {
	name   string
	host   string
	scheme string
	// keys are the API's names for subscribers, posts, comments and active
	// month; an empty name is a count the API does not carry.
	keys [4]string
	// actorID is the actor id the listing keeps for the on-host community name.
	actorID func(name string) string
	// item is one list item; actorID "" is the on-host community of that name.
	item func(id int, name, actorID string, nsfw bool, counts string) string
	page func(items []string) string
	// lister serves body as the host's first (and only) list page and gives a
	// lister that reads the host over this API.
	lister func(t *testing.T, host, scheme, body string) *LemmyLister
}

func (api countsPeerAPI) list(t *testing.T, items []string) CommunityListing {
	t.Helper()
	return api.listBody(t, api.page(items))
}

func (api countsPeerAPI) listBody(t *testing.T, body string) CommunityListing {
	t.Helper()
	lister := api.lister(t, api.host, api.scheme, body)
	return lister.ListCommunities(context.Background(), api.host, oldPosition(1))
}

// counts writes count members from logical values in the API's names. A value
// of "" leaves the member out; the others are raw JSON.
func (api countsPeerAPI) counts(subscribers, posts, comments, activeMonth string) string {
	var members []string
	for index, value := range []string{subscribers, posts, comments, activeMonth} {
		if value == "" || api.keys[index] == "" {
			continue
		}
		members = append(members, fmt.Sprintf("%q:%s", api.keys[index], value))
	}
	return strings.Join(members, ",")
}

var lemmyV3CountsAPI = countsPeerAPI{
	name: "Lemmy 0.19", host: lemmy019CountsHost, scheme: "https",
	keys:    [4]string{"subscribers", "posts", "comments", "users_active_month"},
	actorID: func(name string) string { return "https://" + lemmy019CountsHost + "/c/" + name },
	item: func(id int, name, actorID string, nsfw bool, counts string) string {
		if actorID == "" {
			actorID = "https://" + lemmy019CountsHost + "/c/" + name
		}
		return fmt.Sprintf(`{"community":{"id":%d,"name":%q,"actor_id":%q,"published":"2026-01-01T00:%02d:00.000000Z","nsfw":%t},"counts":{%s}}`,
			id, name, actorID, id, nsfw, counts)
	},
	page: func(items []string) string { return `{"communities":[` + strings.Join(items, ",") + `]}` },
	lister: func(t *testing.T, host, scheme, body string) *LemmyLister {
		fixture := newLemmyFixture(t)
		fixture.addCommunities(host, 0)
		fixture.servePageBody(host, "Old", 1, body)
		lister, _ := newFixtureListerWith(t, fixture, LemmyListerOptions{Scheme: scheme})
		return lister
	},
}

var lemmyV4CountsAPI = countsPeerAPI{
	name: "Lemmy 1.0", host: v4FixtureHost, scheme: "https",
	keys:    [4]string{"subscribers", "posts", "comments", "users_active_month"},
	actorID: func(name string) string { return "https://" + v4FixtureHost + "/c/" + name },
	item: func(id int, name, actorID string, nsfw bool, counts string) string {
		if actorID == "" {
			actorID = "https://" + v4FixtureHost + "/c/" + name
		}
		if counts != "" {
			counts = "," + counts
		}
		return fmt.Sprintf(`{"community":{"id":%d,"name":%q,"ap_id":%q,"published_at":"2026-01-01T00:%02d:00Z","local":true,"nsfw":%t%s}}`,
			id, name, actorID, id, nsfw, counts)
	},
	page: func(items []string) string { return `{"items":[` + strings.Join(items, ",") + `]}` },
	lister: func(t *testing.T, host, scheme, body string) *LemmyLister {
		fixture := newV4Fixture(t)
		fixture.serveBody(host, "/api/v4/community/list", "", body)
		lister, _ := newV4Lister(t, fixture, LemmyListerOptions{Scheme: scheme})
		return lister
	},
}

// alphaCountsAPI is the alpha community list of PieFed or PyLova on host.
func alphaCountsAPI(name, host string, software fixedSoftwareVersion) countsPeerAPI {
	return countsPeerAPI{
		name: name, host: host, scheme: "https",
		keys:    [4]string{"total_subscriptions_count", "post_count", "post_reply_count", "active_monthly"},
		actorID: func(community string) string { return "https://" + host + "/c/" + community },
		item: func(id int, community, actorID string, nsfw bool, counts string) string {
			if actorID == "" {
				actorID = "https://" + host + "/c/" + community
			}
			return fmt.Sprintf(`{"community":{"id":%d,"name":%q,"actor_id":%q,"published":"2026-01-01T00:%02d:00.000000Z","nsfw":%t,"local":true},"counts":{"id":%d,%s}}`,
				id, community, actorID, id, nsfw, id, counts)
		},
		page: func(items []string) string {
			return `{"communities":[` + strings.Join(items, ",") + `],"next_page":null}`
		},
		lister: func(t *testing.T, host, scheme, body string) *LemmyLister {
			fixture := newAlphaFixture(t, piefedNextPage)
			fixture.serveBody(host, "/api/alpha/community/list", "1", body)
			lister, _ := newAlphaLister(t, fixture, software, LemmyListerOptions{Scheme: scheme})
			return lister
		},
	}
}

var (
	piefedCountsAPI = alphaCountsAPI("PieFed", piefedFixtureHost, piefedSoftware)
	pylovaCountsAPI = alphaCountsAPI("PyLova", pylovaFixtureHost, pylovaSoftware)
)

var mbinCountsAPI = countsPeerAPI{
	name: "Mbin", host: mbinFixtureHost, scheme: "https",
	keys:    [4]string{"subscriptionsCount", "entryCount", "entryCommentCount", ""},
	actorID: func(name string) string { return "https://" + mbinFixtureHost + "/m/" + name },
	item: func(id int, name, actorID string, nsfw bool, counts string) string {
		profile := "null"
		if actorID != "" {
			profile = fmt.Sprintf("%q", actorID)
		}
		if counts != "" {
			counts = "," + counts
		}
		return fmt.Sprintf(`{"magazineId":%d,"name":%q,"title":%q,"apId":null,"apProfileId":%s,"isAdult":%t%s}`,
			id, name, name, profile, nsfw, counts)
	},
	page: func(items []string) string {
		return fmt.Sprintf(`{"items":[%s],"pagination":{"count":%d,"currentPage":1,"maxPage":1,"perPage":100}}`,
			strings.Join(items, ","), len(items))
	},
	lister: func(t *testing.T, host, scheme, body string) *LemmyLister {
		fixture := newMbinFixture(t)
		fixture.serveBody(host, "/api/magazines", "1", body)
		lister, _ := newMbinLister(t, fixture, LemmyListerOptions{Scheme: scheme})
		return lister
	},
}

func countOf(value int64) *int64 { return &value }

// Each pinned list fixture, read over the API the lister picks for its
// software, gives the counts read off the fixture for every kept community.
func TestPeerListings_CountsFromThePinnedFixtures(t *testing.T) {
	lemmy019Fixture := lemmyV3CountsAPI
	lemmy019Fixture.host, lemmy019Fixture.scheme = "lemmy", "http" // captured from the e2e peer as http://lemmy
	for _, tc := range []struct {
		name string
		api  countsPeerAPI
		body string
		want map[string]store.OriginCounts
	}{
		{"Lemmy 1.0", lemmyV4CountsAPI, lemmy10APIFixture(t, "api_v4_community_list.json"), map[string]store.OriginCounts{
			"https://lemmy10.test/c/tech": {Subscribers: 1, Posts: countOf(0), Comments: countOf(0), ActiveUsersMonth: countOf(0)},
			"https://lemmy10.test/c/news": {Subscribers: 1, Posts: countOf(0), Comments: countOf(0), ActiveUsersMonth: countOf(0)},
			"https://lemmy10.test/c/meta": {Subscribers: 1, Posts: countOf(0), Comments: countOf(0), ActiveUsersMonth: countOf(0)},
		}},
		{"Lemmy 0.19", lemmy019Fixture, peerAPIFixture(t, "lemmy-0.19.20", "api_v3_community_list.json"), map[string]store.OriginCounts{
			"http://lemmy/c/tech":  {Subscribers: 1, Posts: countOf(2), Comments: countOf(1), ActiveUsersMonth: countOf(0)},
			"http://lemmy/c/adult": {Subscribers: 1, Posts: countOf(0), Comments: countOf(0), ActiveUsersMonth: countOf(0)},
		}},
		{"PieFed", piefedCountsAPI, peerAPIFixture(t, "piefed-1.8.8", "api_alpha_community_list.json"), map[string]store.OriginCounts{
			"https://piefed.test/c/tidetest": {Subscribers: 3, Posts: countOf(2), Comments: countOf(1), ActiveUsersMonth: countOf(1)},
			"https://piefed.test/c/technews": {Subscribers: 1, Posts: countOf(1), Comments: countOf(0), ActiveUsersMonth: countOf(1)},
			"https://piefed.test/c/meta":     {Subscribers: 0, Posts: countOf(1), Comments: countOf(0), ActiveUsersMonth: countOf(0)},
		}},
		{"PyLova", pylovaCountsAPI, peerAPIFixture(t, "pylova-0.3.0", "api_alpha_community_list.json"), map[string]store.OriginCounts{
			"https://pylova.test/c/gardening": {Subscribers: 3, Posts: countOf(2), Comments: countOf(1), ActiveUsersMonth: countOf(1)},
			"https://pylova.test/c/seedswap":  {Subscribers: 1, Posts: countOf(1), Comments: countOf(0), ActiveUsersMonth: countOf(1)},
			"https://pylova.test/c/meta":      {Subscribers: 0, Posts: countOf(1), Comments: countOf(0), ActiveUsersMonth: countOf(0)},
		}},
		{"Mbin", mbinCountsAPI, peerAPIFixture(t, "mbin-1.11.0", "api_magazines.json"), map[string]store.OriginCounts{
			"https://mbin.test/m/books": {Subscribers: 1, Posts: countOf(1), Comments: countOf(0)},
			"https://mbin.test/m/tech":  {Subscribers: 3, Posts: countOf(4), Comments: countOf(1)},
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			listing := tc.api.listBody(t, tc.body)

			require.NoError(t, listing.Err)
			assert.Equal(t, tc.want, listing.Counts)
		})
	}
}

// Hand-written items whose neighbouring fields differ from the ones read make
// the field choice observable: Lemmy's subscribers over subscribers_local and
// users_active_month over the other windows, PieFed's total_subscriptions_count
// over subscriptions_count and active_monthly over the other windows, and
// Mbin's entry counts over its microblog post counts. Each page also holds an
// item of another host with usable counts, which has no entry.
func TestPeerListings_CountsReadTheDocumentedFields(t *testing.T) {
	for _, tc := range []struct {
		name    string
		api     countsPeerAPI
		counts  string
		visitor string
		want    map[string]store.OriginCounts
	}{
		{"Lemmy 0.19", lemmyV3CountsAPI,
			`"community_id":1,"subscribers":41,"subscribers_local":7,"posts":13,"comments":29,"users_active_day":2,"users_active_week":3,"users_active_month":17,"users_active_half_year":23,"published":"2026-01-01T00:01:00.000000Z"`,
			"https://elsewhere.test/c/visitor",
			map[string]store.OriginCounts{
				"https://lemmy019.test/c/home": {Subscribers: 41, Posts: countOf(13), Comments: countOf(29), ActiveUsersMonth: countOf(17)},
			}},
		{"Lemmy 1.0", lemmyV4CountsAPI,
			`"subscribers":52,"subscribers_local":8,"posts":14,"comments":31,"users_active_day":4,"users_active_week":5,"users_active_month":19,"users_active_half_year":26`,
			"https://elsewhere.test/c/visitor",
			map[string]store.OriginCounts{
				"https://lemmy10.test/c/home": {Subscribers: 52, Posts: countOf(14), Comments: countOf(31), ActiveUsersMonth: countOf(19)},
			}},
		{"PieFed", piefedCountsAPI,
			`"subscriptions_count":6,"total_subscriptions_count":44,"post_count":15,"post_reply_count":33,"active_daily":1,"active_weekly":9,"active_monthly":21,"active_6monthly":27,"average_rating":null`,
			"https://elsewhere.test/c/visitor",
			map[string]store.OriginCounts{
				"https://piefed.test/c/home": {Subscribers: 44, Posts: countOf(15), Comments: countOf(33), ActiveUsersMonth: countOf(21)},
			}},
		{"Mbin", mbinCountsAPI,
			`"subscriptionsCount":38,"localSubscribers":5,"entryCount":16,"entryCommentCount":34,"postCount":61,"postCommentCount":62`,
			"https://elsewhere.test/m/visitor",
			map[string]store.OriginCounts{
				"https://mbin.test/m/home": {Subscribers: 38, Posts: countOf(16), Comments: countOf(34)},
			}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			listing := tc.api.list(t, []string{
				tc.api.item(1, "home", "", false, tc.counts),
				tc.api.item(2, "visitor", tc.visitor, false, tc.counts),
			})

			require.NoError(t, listing.Err)
			require.Equal(t, []string{tc.api.actorID("home")}, listing.ActorIDs, "the visitor is dropped as before")
			assert.Equal(t, tc.want, listing.Counts)
		})
	}
}

// A count that is missing, negative, not an integer or above the lexicon
// maximum (100000000) is absent for its field; a community with no usable
// subscriber count has no entry but stays listed with its NSFW flag, and the
// page does not fail.
func TestPeerListings_MalformedCountsKeepTheCommunity(t *testing.T) {
	for _, api := range []countsPeerAPI{lemmyV3CountsAPI, lemmyV4CountsAPI, piefedCountsAPI, mbinCountsAPI} {
		t.Run(api.name, func(t *testing.T) {
			listing := api.list(t, []string{
				api.item(1, "missing", "", true, api.counts("", "3", "4", "5")),
				api.item(2, "negative", "", false, api.counts("-1", "3", "4", "5")),
				api.item(3, "fraction", "", false, api.counts("1.5", "3", "4", "5")),
				api.item(4, "quoted", "", false, api.counts(`"12"`, "3", "4", "5")),
				api.item(5, "abovemax", "", false, api.counts("100000001", "3", "4", "5")),
				api.item(6, "oddposts", "", false, api.counts("9", "true", "{}", "6")),
				api.item(7, "atmax", "", false, api.counts("100000000", "1", "2", "3")),
			})

			require.NoError(t, listing.Err)
			assert.ElementsMatch(t, []string{
				api.actorID("missing"), api.actorID("negative"), api.actorID("fraction"), api.actorID("quoted"),
				api.actorID("abovemax"), api.actorID("oddposts"), api.actorID("atmax"),
			}, listing.ActorIDs)
			assert.Equal(t, map[string]bool{api.actorID("missing"): true}, listing.NSFW)
			oddPosts := store.OriginCounts{Subscribers: 9, ActiveUsersMonth: countOf(6)}
			atMax := store.OriginCounts{Subscribers: 100000000, Posts: countOf(1), Comments: countOf(2), ActiveUsersMonth: countOf(3)}
			if api.keys[3] == "" { // Mbin carries no active month.
				oddPosts.ActiveUsersMonth, atMax.ActiveUsersMonth = nil, nil
			}
			assert.Equal(t, map[string]store.OriginCounts{
				api.actorID("oddposts"): oddPosts,
				api.actorID("atmax"):    atMax,
			}, listing.Counts)
		})
	}
}

// An item whose counts member is not an object (a string, false, an array)
// has no counts entry but stays listed with its NSFW flag; the page does not
// fail and its neighbours keep their counts. Lemmy 0.19 and the alpha API
// carry counts in their own member; Lemmy 1.0 and Mbin do not.
func TestPeerListings_CountsMemberNotAnObjectKeepsThePage(t *testing.T) {
	for _, api := range []countsPeerAPI{lemmyV3CountsAPI, piefedCountsAPI, pylovaCountsAPI} {
		for _, member := range []string{`"x"`, `false`, `[]`} {
			t.Run(api.name+" "+member, func(t *testing.T) {
				odd := api.item(2, "odd", "", true, api.counts("5", "6", "7", "8"))
				odd = odd[:strings.LastIndex(odd, `"counts":`)] + `"counts":` + member + "}"
				listing := api.list(t, []string{
					api.item(1, "before", "", false, api.counts("11", "1", "2", "3")),
					odd,
					api.item(3, "after", "", false, api.counts("13", "4", "5", "6")),
				})

				require.NoError(t, listing.Err)
				assert.Equal(t, []string{api.actorID("before"), api.actorID("odd"), api.actorID("after")}, listing.ActorIDs)
				assert.Equal(t, map[string]bool{api.actorID("odd"): true}, listing.NSFW)
				assert.Equal(t, map[string]store.OriginCounts{
					api.actorID("before"): {Subscribers: 11, Posts: countOf(1), Comments: countOf(2), ActiveUsersMonth: countOf(3)},
					api.actorID("after"):  {Subscribers: 13, Posts: countOf(4), Comments: countOf(5), ActiveUsersMonth: countOf(6)},
				}, listing.Counts)
			})
		}
	}
}

// fullCountsPage is a full page (lemmyMaxLimit items) of api's on-host
// communities with ids from firstID, each with subscribers equal to its id,
// and the counts the listing keeps for them.
func fullCountsPage(api countsPeerAPI, firstID, size int) ([]string, map[string]store.OriginCounts) {
	items := make([]string, 0, size)
	want := make(map[string]store.OriginCounts, size)
	for id := firstID; id < firstID+size; id++ {
		name := fmt.Sprintf("c%d", id)
		items = append(items, api.item(id, name, "", false, api.counts(fmt.Sprint(id), "1", "2", "3")))
		want[api.actorID(name)] = store.OriginCounts{Subscribers: int64(id), Posts: countOf(1), Comments: countOf(2), ActiveUsersMonth: countOf(3)}
	}
	return items, want
}

// A read over several pages keeps every page's counts, and a read that fails
// on a later page keeps the counts of the pages it read.
func TestPeerListings_CountsAcrossPages(t *testing.T) {
	pageOne, wantOne := fullCountsPage(lemmyV3CountsAPI, 1, lemmyMaxLimit)
	pageTwo, wantTwo := fullCountsPage(lemmyV3CountsAPI, lemmyMaxLimit+1, 1)
	wantBoth := make(map[string]store.OriginCounts)
	for actorID, counts := range wantOne {
		wantBoth[actorID] = counts
	}
	for actorID, counts := range wantTwo {
		wantBoth[actorID] = counts
	}

	t.Run("Lemmy 0.19 two pages", func(t *testing.T) {
		fixture := newLemmyFixture(t)
		fixture.addCommunities(lemmy019CountsHost, 0)
		fixture.servePageBody(lemmy019CountsHost, "Old", 1, lemmyV3CountsAPI.page(pageOne))
		fixture.servePageBody(lemmy019CountsHost, "Old", 2, lemmyV3CountsAPI.page(pageTwo))
		lister, _ := newFixtureListerWith(t, fixture, LemmyListerOptions{Scheme: "https"})

		listing := lister.ListCommunities(context.Background(), lemmy019CountsHost, oldPosition(1))

		require.NoError(t, listing.Err)
		assert.Equal(t, wantBoth, listing.Counts)
	})

	t.Run("Lemmy 0.19 second page fails", func(t *testing.T) {
		fixture := newLemmyFixture(t)
		fixture.addCommunities(lemmy019CountsHost, 0)
		fixture.servePageBody(lemmy019CountsHost, "Old", 1, lemmyV3CountsAPI.page(pageOne))
		fixture.failPage(lemmy019CountsHost, "Old", 2, 500)
		lister, _ := newFixtureListerWith(t, fixture, LemmyListerOptions{Scheme: "https"})

		listing := lister.ListCommunities(context.Background(), lemmy019CountsHost, oldPosition(1))

		require.Error(t, listing.Err)
		assert.Equal(t, wantOne, listing.Counts)
	})

	t.Run("Lemmy 1.0 two pages", func(t *testing.T) {
		v4One, wantV4One := fullCountsPage(lemmyV4CountsAPI, 1, 2)
		v4Two, wantV4Two := fullCountsPage(lemmyV4CountsAPI, 3, 1)
		for actorID, counts := range wantV4Two {
			wantV4One[actorID] = counts
		}
		fixture := newV4Fixture(t)
		fixture.serveBody(v4FixtureHost, "/api/v4/community/list", "",
			`{"items":[`+strings.Join(v4One, ",")+`],"next_page":"second"}`)
		fixture.serveBody(v4FixtureHost, "/api/v4/community/list", "second", lemmyV4CountsAPI.page(v4Two))
		lister, _ := newV4Lister(t, fixture, LemmyListerOptions{Scheme: "https"})

		listing := lister.ListCommunities(context.Background(), v4FixtureHost, oldPosition(1))

		require.NoError(t, listing.Err)
		assert.Equal(t, wantV4One, listing.Counts)
	})
}
