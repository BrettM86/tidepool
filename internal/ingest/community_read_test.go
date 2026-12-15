package ingest

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/store"
)

// The tests below pin the single-community read (docs/PRD_COMMUNITY_STATS.md,
// "Reading the counts", "A bridged community is not always in a listing"):
// one request per community to its software's single-community endpoint,
// counts at the same paths as the listing, and no counts unless the returned
// community is the stored Group.
//
//	Lemmy 0.19     GET /api/v3/community?name=     community_view.counts.subscribers|posts|comments|users_active_month
//	Lemmy 1.0      GET /api/v4/community?name=     community_view.community.subscribers|posts|comments|users_active_month
//	PieFed, PyLova GET /api/alpha/community?name=  community_view.counts.total_subscriptions_count|post_count|post_reply_count|active_monthly
//	Mbin           GET /api/magazine/name/{name}   subscriptionsCount|entryCount|entryCommentCount (no active month)

// singleReadAPI is one peer API's single-community read as these tests serve it.
type singleReadAPI struct {
	name     string
	software fixedSoftwareVersion
	// path and query are the read of community name.
	path  func(name string) string
	query func(name string) url.Values
	// keys are the API's names for subscribers, posts, comments and active
	// month; an empty name is a count the API does not carry.
	keys [4]string
	// body is a minimal response for community name whose actor id is
	// actorID, carrying the raw JSON count members counts.
	body func(name, actorID, counts string) string
}

// counts writes count members from logical values in the API's names. A value
// of "" leaves the member out; the others are raw JSON.
func (api singleReadAPI) counts(subscribers, posts, comments, activeMonth string) string {
	var members []string
	for index, value := range []string{subscribers, posts, comments, activeMonth} {
		if value == "" || api.keys[index] == "" {
			continue
		}
		members = append(members, fmt.Sprintf("%q:%s", api.keys[index], value))
	}
	return strings.Join(members, ",")
}

var lemmyV3SingleRead = singleReadAPI{
	name: "Lemmy 0.19", software: lemmy019Software,
	path:  func(string) string { return "/api/v3/community" },
	query: func(name string) url.Values { return url.Values{"name": {name}} },
	keys:  [4]string{"subscribers", "posts", "comments", "users_active_month"},
	body: func(name, actorID, counts string) string {
		return fmt.Sprintf(`{"community_view":{"community":{"id":2,"name":%q,"actor_id":%q,"local":true,"nsfw":false},"subscribed":"NotSubscribed","blocked":false,"counts":{"community_id":2,%s},"banned_from_community":false},"moderators":[],"discussion_languages":[]}`,
			name, actorID, counts)
	},
}

var lemmyV4SingleRead = singleReadAPI{
	name: "Lemmy 1.0", software: lemmy10Software,
	path:  func(string) string { return "/api/v4/community" },
	query: func(name string) url.Values { return url.Values{"name": {name}} },
	keys:  [4]string{"subscribers", "posts", "comments", "users_active_month"},
	body: func(name, actorID, counts string) string {
		if counts != "" {
			counts = "," + counts
		}
		return fmt.Sprintf(`{"community_view":{"community":{"id":2,"name":%q,"ap_id":%q,"local":true,"nsfw":false%s},"can_mod":false,"tags":[]},"moderators":[],"discussion_languages":[]}`,
			name, actorID, counts)
	},
}

// alphaSingleRead is the alpha single-community read of PieFed or PyLova.
func alphaSingleRead(name string, software fixedSoftwareVersion) singleReadAPI {
	return singleReadAPI{
		name: name, software: software,
		path:  func(string) string { return "/api/alpha/community" },
		query: func(community string) url.Values { return url.Values{"name": {community}} },
		keys:  [4]string{"total_subscriptions_count", "post_count", "post_reply_count", "active_monthly"},
		body: func(community, actorID, counts string) string {
			return fmt.Sprintf(`{"community_view":{"activity_alert":false,"blocked":false,"community":{"actor_id":%q,"id":1,"local":true,"name":%q,"nsfw":false},"counts":{"id":1,%s},"flair_list":[],"subscribed":"NotSubscribed"},"discussion_languages":[],"moderators":[]}`,
				actorID, community, counts)
		},
	}
}

var (
	piefedSingleRead = alphaSingleRead("PieFed", piefedSoftware)
	pylovaSingleRead = alphaSingleRead("PyLova", pylovaSoftware)
)

var mbinSingleRead = singleReadAPI{
	name: "Mbin", software: mbinSoftware,
	path:  func(name string) string { return "/api/magazine/name/" + name },
	query: func(string) url.Values { return url.Values{} },
	keys:  [4]string{"subscriptionsCount", "entryCount", "entryCommentCount", ""},
	body: func(name, actorID, counts string) string {
		if counts != "" {
			counts = "," + counts
		}
		return fmt.Sprintf(`{"magazineId":2,"name":%q,"title":%q,"isAdult":false,"apId":null,"apProfileId":%q%s}`,
			name, name, actorID, counts)
	},
}

// singleReadAPIs is every API a single-community read goes over.
var singleReadAPIs = []singleReadAPI{lemmyV3SingleRead, lemmyV4SingleRead, piefedSingleRead, pylovaSingleRead, mbinSingleRead}

// singleReadPeer serves one community's single-community read on host: the
// request for name over api answers status with body; any other request is
// refused (404) and fails the test at cleanup.
func singleReadPeer(t *testing.T, api singleReadAPI, name string, status int, body string) *peerServer {
	t.Helper()
	peer := newPeerServer(t, api.name+" single-community read")
	wantPath, wantQuery := api.path(name), api.query(name)
	peer.answer = func(r *http.Request) (int, string, string) {
		if r.Method != http.MethodGet || r.URL.Path != wantPath || r.URL.Query().Encode() != wantQuery.Encode() {
			return http.StatusNotFound, `{"error":"not_found"}`, "not the modeled single-community read"
		}
		return status, body, ""
	}
	return peer
}

// readSingle reads community through a lister of api's software over peer.
func readSingle(t *testing.T, api singleReadAPI, scheme string, peer *peerServer, community store.StatsReadCommunity) (store.OriginCounts, error) {
	t.Helper()
	lister, _ := newListerOverClient(t, peer.client(), LemmyListerOptions{Scheme: scheme, Software: api.software})
	return lister.ReadCommunity(context.Background(), community)
}

// requireOneSingleRead checks that the read made exactly one request: to host
// over scheme, at api's path and query for name.
func requireOneSingleRead(t *testing.T, peer *peerServer, api singleReadAPI, scheme, host, name string) {
	t.Helper()
	requests := peer.recorded()
	require.Len(t, requests, 1, "one single-community request: %+v", requests)
	assert.Equal(t, host, requests[0].host)
	assert.Equal(t, scheme, requests[0].scheme)
	assert.Equal(t, api.path(name), requests[0].path)
	assert.Equal(t, api.query(name), requests[0].query)
}

// singleReadHost is the host the hand-written single-community bodies serve.
const singleReadHost = "peer.test"

// singleReadActorID is the actor id of community name on singleReadHost.
func singleReadActorID(api singleReadAPI, name string) string {
	if api.keys[0] == "subscriptionsCount" {
		return "https://" + singleReadHost + "/m/" + name
	}
	return "https://" + singleReadHost + "/c/" + name
}

// singleReadCommunity is the stored community name on singleReadHost.
func singleReadCommunity(api singleReadAPI, name string) store.StatsReadCommunity {
	return store.StatsReadCommunity{
		CommunityDID: "did:plc:" + name, ActorID: singleReadActorID(api, name), Host: singleReadHost, Name: name,
	}
}

// Each pinned single-community fixture, captured from its e2e peer, read over
// the API the lister picks for its software, gives the counts read off the
// fixture, and the read is one request to the software's endpoint for the
// stored name.
func TestReadCommunity_CountsFromThePinnedFixtures(t *testing.T) {
	for _, tc := range []struct {
		api                  singleReadAPI
		dir, file            string
		scheme, host, prefix string
		want                 store.OriginCounts
	}{
		{lemmyV3SingleRead, "lemmy-0.19.20", "api_v3_community.json", "http", "lemmy", "/c/",
			store.OriginCounts{Subscribers: 2, Posts: countOf(3), Comments: countOf(4), ActiveUsersMonth: countOf(0)}},
		{lemmyV4SingleRead, "lemmy-1.0.0-beta.3", "api_v4_community.json", "http", "lemmy10", "/c/",
			store.OriginCounts{Subscribers: 2, Posts: countOf(3), Comments: countOf(4), ActiveUsersMonth: countOf(0)}},
		{piefedSingleRead, "piefed-1.8.8", "api_alpha_community.json", "https", "piefed.test", "/c/",
			store.OriginCounts{Subscribers: 2, Posts: countOf(3), Comments: countOf(4), ActiveUsersMonth: countOf(0)}},
		{pylovaSingleRead, "pylova-0.3.0", "api_alpha_community.json", "https", "pylova.test", "/c/",
			store.OriginCounts{Subscribers: 2, Posts: countOf(3), Comments: countOf(4), ActiveUsersMonth: countOf(0)}},
		{mbinSingleRead, "mbin-1.11.0", "api_magazine_name.json", "https", "mbin.test", "/m/",
			store.OriginCounts{Subscribers: 2, Posts: countOf(3), Comments: countOf(4)}},
	} {
		t.Run(tc.api.name, func(t *testing.T) {
			peer := singleReadPeer(t, tc.api, "statsread", http.StatusOK, peerAPIFixture(t, tc.dir, tc.file))

			counts, err := readSingle(t, tc.api, tc.scheme, peer, store.StatsReadCommunity{
				CommunityDID: "did:plc:statsread", ActorID: tc.scheme + "://" + tc.host + tc.prefix + "statsread",
				Host: tc.host, Name: "statsread",
			})

			require.NoError(t, err)
			assert.Equal(t, tc.want, counts)
			requireOneSingleRead(t, peer, tc.api, tc.scheme, tc.host, "statsread")
		})
	}
}

// Hand-written bodies whose neighbouring fields differ from the ones read make
// the field choice observable, as in the listing: Lemmy's subscribers over
// subscribers_local and users_active_month over the other windows, the alpha
// API's total_subscriptions_count over subscriptions_count and active_monthly
// over the other windows, and Mbin's entry counts over its microblog counts.
func TestReadCommunity_ReadsTheDocumentedFields(t *testing.T) {
	for _, tc := range []struct {
		api    singleReadAPI
		counts string
		want   store.OriginCounts
	}{
		{lemmyV3SingleRead,
			`"subscribers":41,"subscribers_local":7,"posts":13,"comments":29,"users_active_day":2,"users_active_week":3,"users_active_month":17,"users_active_half_year":23`,
			store.OriginCounts{Subscribers: 41, Posts: countOf(13), Comments: countOf(29), ActiveUsersMonth: countOf(17)}},
		{lemmyV4SingleRead,
			`"subscribers":52,"subscribers_local":8,"posts":14,"comments":31,"users_active_day":4,"users_active_week":5,"users_active_month":19,"users_active_half_year":26`,
			store.OriginCounts{Subscribers: 52, Posts: countOf(14), Comments: countOf(31), ActiveUsersMonth: countOf(19)}},
		{piefedSingleRead,
			`"subscriptions_count":6,"total_subscriptions_count":44,"post_count":15,"post_reply_count":33,"active_daily":1,"active_weekly":9,"active_monthly":21,"active_6monthly":27`,
			store.OriginCounts{Subscribers: 44, Posts: countOf(15), Comments: countOf(33), ActiveUsersMonth: countOf(21)}},
		{pylovaSingleRead,
			`"subscriptions_count":5,"total_subscriptions_count":46,"post_count":16,"post_reply_count":35,"active_daily":2,"active_weekly":10,"active_monthly":22,"active_6monthly":28`,
			store.OriginCounts{Subscribers: 46, Posts: countOf(16), Comments: countOf(35), ActiveUsersMonth: countOf(22)}},
		{mbinSingleRead,
			`"subscriptionsCount":38,"localSubscribers":5,"entryCount":16,"entryCommentCount":34,"postCount":61,"postCommentCount":62`,
			store.OriginCounts{Subscribers: 38, Posts: countOf(16), Comments: countOf(34)}},
	} {
		t.Run(tc.api.name, func(t *testing.T) {
			peer := singleReadPeer(t, tc.api, "home", http.StatusOK, tc.api.body("home", singleReadActorID(tc.api, "home"), tc.counts))

			counts, err := readSingle(t, tc.api, "https", peer, singleReadCommunity(tc.api, "home"))

			require.NoError(t, err)
			assert.Equal(t, tc.want, counts)
		})
	}
}

// The listing's per-field rules hold for a single read: a subscriber count
// that is missing, a string or negative gives no counts and an error; one
// unusable optional count (posts as a fraction) is absent and the rest stay.
func TestReadCommunity_FieldRules(t *testing.T) {
	for _, api := range singleReadAPIs {
		for _, tc := range []struct {
			name    string
			counts  string
			wantErr bool
			want    store.OriginCounts
		}{
			{"subscribers missing", api.counts("", "3", "4", "5"), true, store.OriginCounts{}},
			{"subscribers a string", api.counts(`"12"`, "3", "4", "5"), true, store.OriginCounts{}},
			{"subscribers negative", api.counts("-1", "3", "4", "5"), true, store.OriginCounts{}},
			{"posts a fraction", api.counts("9", "1.5", "4", "5"), false,
				store.OriginCounts{Subscribers: 9, Comments: countOf(4), ActiveUsersMonth: countOf(5)}},
		} {
			t.Run(api.name+"/"+tc.name, func(t *testing.T) {
				want := tc.want
				if api.keys[3] == "" { // Mbin carries no active month.
					want.ActiveUsersMonth = nil
				}
				peer := singleReadPeer(t, api, "home", http.StatusOK, api.body("home", singleReadActorID(api, "home"), tc.counts))

				counts, err := readSingle(t, api, "https", peer, singleReadCommunity(api, "home"))

				if tc.wantErr {
					require.Error(t, err)
				} else {
					require.NoError(t, err)
				}
				assert.Equal(t, want, counts)
			})
		}
	}
}

// A response that is not the stored Group gives no counts and an error: its
// actor id names another community on the host, or the same name on another
// host. Each API carries the actor id in its own member.
func TestReadCommunity_IdentityMismatchGivesNoCounts(t *testing.T) {
	for _, api := range singleReadAPIs {
		other := strings.Replace(singleReadActorID(api, "home"), "/home", "/other", 1)
		elsewhere := strings.Replace(singleReadActorID(api, "home"), singleReadHost, "elsewhere.test", 1)
		for _, tc := range []struct{ name, actorID string }{
			{"another community on the host", other},
			{"the name on another host", elsewhere},
		} {
			t.Run(api.name+"/"+tc.name, func(t *testing.T) {
				peer := singleReadPeer(t, api, "home", http.StatusOK,
					api.body("home", tc.actorID, api.counts("9", "3", "4", "5")))

				counts, err := readSingle(t, api, "https", peer, singleReadCommunity(api, "home"))

				require.Error(t, err)
				assert.Equal(t, store.OriginCounts{}, counts)
			})
		}
	}
}

// A failed read gives no counts and an error: a 404, Lemmy's
// couldnt_find_community (0.19 answers it with a 404, captured), a 400 with
// that body, a body that is not JSON, and an answer with no community in it.
func TestReadCommunity_FailedReadGivesNoCounts(t *testing.T) {
	api := lemmyV3SingleRead
	for _, tc := range []struct {
		name   string
		status int
		body   string
	}{
		{"404", http.StatusNotFound, `{"error":"not_found"}`},
		{"404 couldnt_find_community", http.StatusNotFound, `{"error":"couldnt_find_community"}`},
		{"400 couldnt_find_community", http.StatusBadRequest, `{"error":"couldnt_find_community"}`},
		{"malformed body", http.StatusOK, `{"community_view":{"community":`},
		{"no community", http.StatusOK, `{"moderators":[],"discussion_languages":[]}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			peer := singleReadPeer(t, api, "home", tc.status, tc.body)

			counts, err := readSingle(t, api, "https", peer, singleReadCommunity(api, "home"))

			require.Error(t, err)
			assert.Equal(t, store.OriginCounts{}, counts)
			requireOneSingleRead(t, peer, api, "https", singleReadHost, "home")
		})
	}
}

// A host whose software is known and has no single-community read (Mastodon)
// gives no counts and an error without a request.
func TestReadCommunity_UnsupportedSoftwareMakesNoRequest(t *testing.T) {
	api := lemmyV3SingleRead
	api.software = fixedSoftwareVersion{name: "mastodon", version: "4.3.0"}
	peer := singleReadPeer(t, api, "home", http.StatusOK,
		api.body("home", singleReadActorID(api, "home"), api.counts("9", "3", "4", "5")))

	counts, err := readSingle(t, api, "https", peer, singleReadCommunity(api, "home"))

	require.Error(t, err)
	assert.Equal(t, store.OriginCounts{}, counts)
	assert.Empty(t, peer.recorded(), "no request reaches the host")
}

// The identity check compares the host ignoring case, like the listing's
// actorIDOnHost, the port exactly, and the path exactly; a host whose software is unknown is
// read over /api/v3 like the listing.
func TestReadCommunity_IdentityNormalization(t *testing.T) {
	counts := lemmyV3SingleRead.counts("9", "3", "4", "5")
	want := store.OriginCounts{Subscribers: 9, Posts: countOf(3), Comments: countOf(4), ActiveUsersMonth: countOf(5)}
	unknown := lemmyV3SingleRead
	unknown.software = fixedSoftwareVersion{}
	for _, tc := range []struct {
		name     string
		api      singleReadAPI
		stored   string
		returned string
		wantErr  bool
	}{
		{"host case ignored", lemmyV3SingleRead, "https://LEMMY.TEST/c/tech", "https://lemmy.test/c/tech", false},
		{"path case kept", lemmyV3SingleRead, "https://lemmy.test/c/tech", "https://lemmy.test/c/Tech", true},
		{"unknown software reads /api/v3", unknown, "https://lemmy.test/c/tech", "https://lemmy.test/c/tech", false},
		{"matching ports", lemmyV3SingleRead, "https://lemmy.test:8443/c/tech", "https://lemmy.test:8443/c/tech", false},
		{"differing ports", lemmyV3SingleRead, "https://lemmy.test:8443/c/tech", "https://lemmy.test:9443/c/tech", true},
		{"returned id with a query", lemmyV3SingleRead, "https://lemmy.test/c/tech", "https://lemmy.test/c/tech?x=1", true},
		{"returned id with a fragment", lemmyV3SingleRead, "https://lemmy.test/c/tech", "https://lemmy.test/c/tech#top", true},
		{"returned id with userinfo", lemmyV3SingleRead, "https://lemmy.test/c/tech", "https://someone@lemmy.test/c/tech", true},
		{"stored id with a query", lemmyV3SingleRead, "https://lemmy.test/c/tech?x=1", "https://lemmy.test/c/tech", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			peer := singleReadPeer(t, tc.api, "tech", http.StatusOK, tc.api.body("tech", tc.returned, counts))
			stored, err := url.Parse(tc.stored)
			require.NoError(t, err)
			host := strings.ToLower(stored.Host)

			got, err := readSingle(t, tc.api, "https", peer, store.StatsReadCommunity{
				CommunityDID: "did:plc:tech", ActorID: tc.stored, Host: host, Name: "tech",
			})

			if tc.wantErr {
				require.Error(t, err)
				assert.Equal(t, store.OriginCounts{}, got)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, want, got)
			requireOneSingleRead(t, peer, tc.api, "https", host, "tech")
		})
	}
}

// Mbin's read path-escapes the magazine name, so a name holding a slash
// stays one path segment.
func TestReadCommunity_MbinNameIsPathEscaped(t *testing.T) {
	const name = "a/b"
	var escapedPaths []string
	peer := newPeerServer(t, "Mbin single-community read")
	peer.answer = func(r *http.Request) (int, string, string) {
		escapedPaths = append(escapedPaths, r.URL.EscapedPath())
		return http.StatusOK, mbinSingleRead.body(name, singleReadActorID(mbinSingleRead, name),
			mbinSingleRead.counts("9", "3", "4", "")), ""
	}

	_, err := readSingle(t, mbinSingleRead, "https", peer, singleReadCommunity(mbinSingleRead, name))

	require.NoError(t, err)
	assert.Equal(t, []string{"/api/magazine/name/a%2Fb"}, escapedPaths)
}

// The error for a returned actor id that is not the stored community carries
// that untrusted id cut to maxDirectIRIBytes, so a peer cannot inflate the
// log line.
func TestReadCommunity_IdentityMismatchErrorTruncatesTheReturnedID(t *testing.T) {
	api := lemmyV3SingleRead
	returned := "https://" + singleReadHost + "/c/" + strings.Repeat("x", 64<<10)
	peer := singleReadPeer(t, api, "home", http.StatusOK, api.body("home", returned, api.counts("9", "3", "4", "5")))

	_, err := readSingle(t, api, "https", peer, singleReadCommunity(api, "home"))

	require.Error(t, err)
	assert.Less(t, len(err.Error()), maxDirectIRIBytes+512, "the error is bounded: %d bytes", len(err.Error()))
}
