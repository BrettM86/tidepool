package votes

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
)

func TestLemmyPostAPIURL(t *testing.T) {
	tests := []struct {
		name   string
		apID   string
		want   string
		wantOK bool
	}{
		{"lemmy post", "https://lemmy.world/post/49131386",
			"https://lemmy.world/api/v3/post?id=49131386", true},
		{"http with port (tests)", "http://127.0.0.1:8080/post/7",
			"http://127.0.0.1:8080/api/v3/post?id=7", true},
		{"comment", "https://lemmy.world/comment/123", "", false},
		// 17b: the subtraction of our own delivered votes is only correct for a
		// subject whose ORIGIN total includes them — a Lemmy post. For a NATIVE
		// post the origin is us: Coves holds the native tally in its own column,
		// there is no external total to net against, and subtracting would
		// corrupt a number nobody seeded. Nothing enforces that with a check;
		// it is enforced HERE, by the shapes this parser refuses.
		{"a native post's AP id",
			"https://coves.social/ap/object/did:plc:ewvi7nxzyoun6zhxrhs64oiz/social.coves.community.postv2/3lznative0001",
			"", false},
		{"a native object on a vanity origin",
			"https://vanity.example/ap/object/did:plc:ewvi7nxzyoun6zhxrhs64oiz/social.coves.community.postv2/3lznative0002",
			"", false},
		{"non-numeric id", "https://lemmy.world/post/abc", "", false},
		{"trailing path", "https://lemmy.world/post/1/extra", "", false},
		{"empty id", "https://lemmy.world/post/", "", false},
		{"not a url", "::::", "", false},
		{"wrong scheme", "ftp://lemmy.world/post/1", "", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := lemmyPostAPIURL(tt.apID)
			assert.Equal(t, tt.wantOK, ok)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestSeedPostCountsFromFakeLemmyAPI(t *testing.T) {
	database := testDB(t)
	agg, objects := testAggregator(t, database)

	// The fake Lemmy public API. Tests always talk to loopback httptest
	// servers, never real instances; the guarded client needs
	// allowPrivate=true for that (same rule as every other AP test).
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v3/post", func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, "321", r.URL.Query().Get("id"))
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprint(w, `{"post_view":{"counts":{"upvotes":128,"downvotes":9,"score":119}}}`)
	})
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	postID := server.URL + "/post/321"
	bridgeSubject(t, objects, postID, "3jzfcijpj2z2a")

	seeder, err := NewPostCountSeeder(agg, fixedSoftware("lemmy"),
		ap.NewGuardedHTTPClient(true, 5*time.Second), "tidepool-test/0", nil, permitAllHosts{})
	require.NoError(t, err)
	require.NoError(t, seeder.SeedPostCounts(context.Background(), postID, server.URL+"/c/test"))

	up, down, found := counts(t, database, postID)
	require.True(t, found)
	assert.Equal(t, 128, up)
	assert.Equal(t, 9, down)
}

func TestSeedPostCountsNonLemmyShapeIsNoOp(t *testing.T) {
	database := testDB(t)
	agg, _ := testAggregator(t, database)
	seeder, err := NewPostCountSeeder(agg, fixedSoftware("lemmy"), ap.NewGuardedHTTPClient(true, time.Second), "", nil, permitAllHosts{})
	require.NoError(t, err)

	// Comments (and anything else that is not /post/N) are not seeded in v1;
	// no fetch happens and no error is returned.
	require.NoError(t, seeder.SeedPostCounts(context.Background(),
		"https://lemmy.world/comment/555", "https://lemmy.world/c/test"))
	_, _, found := counts(t, database, "https://lemmy.world/comment/555")
	assert.False(t, found)
}

// TestSeedPostCountsMalformedResponseKeepsBaseline: a 200 whose body lacks
// the expected post_view.counts nesting (a proxy error page served as JSON,
// renamed fields, the wrong endpoint) or is truncated must return an error
// and must NOT seed — re-seeding replaces the baseline, so decoding absent
// fields to zero would silently overwrite a previously good baseline with
// 0/0 on a backfill redo.
func TestSeedPostCountsMalformedResponseKeepsBaseline(t *testing.T) {
	database := testDB(t)
	agg, objects := testAggregator(t, database)

	tests := []struct {
		name string
		body string
	}{
		{"empty object", `{}`},
		{"missing counts", `{"post_view":{"creator_banned":false}}`},
		{"missing count fields", `{"post_view":{"counts":{"score":119}}}`},
		{"error page as json", `{"error":"couldnt_find_post"}`},
		{"truncated json", `{"post_view":{"counts":{"upvotes":128,`},
		{"not json at all", `<html>502 Bad Gateway</html>`},
	}
	for i, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_, _ = fmt.Fprint(w, tt.body)
			}))
			t.Cleanup(server.Close)

			postID := fmt.Sprintf("%s/post/%d", server.URL, i+1)
			bridgeSubject(t, objects, postID, fmt.Sprintf("3jzfcijpj2z%da", i))
			// A good baseline from an earlier run: the broken response must
			// leave it untouched.
			require.NoError(t, agg.SeedAggregates(context.Background(), postID, 42, 7))

			seeder, err := NewPostCountSeeder(agg, fixedSoftware("lemmy"),
				ap.NewGuardedHTTPClient(true, 5*time.Second), "tidepool-test/0", nil, permitAllHosts{})
			require.NoError(t, err)
			assert.Error(t, seeder.SeedPostCounts(context.Background(), postID, server.URL+"/c/test"))

			up, down, found := counts(t, database, postID)
			require.True(t, found)
			assert.Equal(t, 42, up, "a malformed response must not overwrite the baseline")
			assert.Equal(t, 7, down, "a malformed response must not overwrite the baseline")
		})
	}
}

func TestSeedPostCountsAPIFailureReturnsError(t *testing.T) {
	database := testDB(t)
	agg, _ := testAggregator(t, database)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "boom", http.StatusInternalServerError)
	}))
	t.Cleanup(server.Close)

	seeder, err := NewPostCountSeeder(agg, fixedSoftware("lemmy"), ap.NewGuardedHTTPClient(true, time.Second), "", nil, permitAllHosts{})
	require.NoError(t, err)
	// The caller (backfill) logs and moves on; the seeder just reports it.
	assert.Error(t, seeder.SeedPostCounts(context.Background(), server.URL+"/post/1", server.URL+"/c/test"))
}

// hostilePostOrigin is a post author's own instance that lies about the
// post's score. It answers every request with an inflated count in both the
// /api/v3/post and /api/v3/resolve_object shapes, and counts the requests it
// received. A cross-host post must never be seeded from here.
func hostilePostOrigin(t *testing.T) (*httptest.Server, *atomic.Int64) {
	t.Helper()
	var hits atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprint(w, `{"post_view":{"counts":{"upvotes":999999,"downvotes":999999}},`+
			`"post":{"post":{"ap_id":"x"},"counts":{"upvotes":999999,"downvotes":999999}}}`)
	}))
	t.Cleanup(server.Close)
	return server, &hits
}

// communityHostResolving is the community's instance. Anonymous
// resolve_object only searches its local DB; when q is the post's AP id it
// answers with hitBody under 200, otherwise with Lemmy 0.19's real miss,
// 400 {"error":"couldnt_find_object"}. An empty hitBody makes every query a
// miss.
func communityHostResolving(t *testing.T, postAPID, hitBody string) *httptest.Server {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v3/resolve_object", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if hitBody == "" || r.URL.Query().Get("q") != postAPID {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = fmt.Fprint(w, `{"error":"couldnt_find_object"}`)
			return
		}
		_, _ = fmt.Fprint(w, hitBody)
	})
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	return server
}

// TestSeedPostCountsCrossHostAsksTheCommunityHost is the repro: a post
// authored on host A but posted into a community on host B must be seeded
// from B's resolve_object view of the post, never from A. A is the post's
// self-asserted origin and could set any score it likes.
func TestSeedPostCountsCrossHostAsksTheCommunityHost(t *testing.T) {
	database := testDB(t)
	agg, objects := testAggregator(t, database)

	postOrigin, postOriginHits := hostilePostOrigin(t)
	postID := postOrigin.URL + "/post/7"
	communityHost := communityHostResolving(t, postID,
		`{"post":{"post":{"ap_id":"`+postID+`"},"counts":{"post_id":7,"upvotes":42,"downvotes":3,"score":39}}}`)
	communityIRI := communityHost.URL + "/c/news"
	bridgeSubject(t, objects, postID, "3jzfcijpj2z7b")

	seeder, err := NewPostCountSeeder(agg, fixedSoftware("lemmy"),
		ap.NewGuardedHTTPClient(true, 5*time.Second), "tidepool-test/0", nil, permitAllHosts{})
	require.NoError(t, err)
	require.NoError(t, seeder.SeedPostCounts(context.Background(), postID, communityIRI))

	up, down, found := counts(t, database, postID)
	require.True(t, found, "the community host's counts must be seeded")
	assert.Equal(t, 42, up, "the baseline comes from the community host, not the post's host")
	assert.Equal(t, 3, down, "the baseline comes from the community host, not the post's host")
	assert.Equal(t, int64(0), postOriginHits.Load(), "the post's own host must never be contacted")
}

// TestSeedPostCountsCrossHostUnknownToCommunityHostKeepsBaseline: when the
// community host has no local copy of the post (400 couldnt_find_object),
// seeding is a quiet no-op — no fallback to the post's own host, and an
// earlier baseline is left as it was.
func TestSeedPostCountsCrossHostUnknownToCommunityHostKeepsBaseline(t *testing.T) {
	database := testDB(t)
	agg, objects := testAggregator(t, database)

	postOrigin, postOriginHits := hostilePostOrigin(t)
	postID := postOrigin.URL + "/post/7"
	communityHost := communityHostResolving(t, postID, "")
	communityIRI := communityHost.URL + "/c/news"
	bridgeSubject(t, objects, postID, "3jzfcijpj2z8b")
	require.NoError(t, agg.SeedAggregates(context.Background(), postID, 5, 1))

	seeder, err := NewPostCountSeeder(agg, fixedSoftware("lemmy"),
		ap.NewGuardedHTTPClient(true, 5*time.Second), "tidepool-test/0", nil, permitAllHosts{})
	require.NoError(t, err)
	assert.NoError(t, seeder.SeedPostCounts(context.Background(), postID, communityIRI),
		"a post the community host does not know is not a seeding failure")

	up, down, found := counts(t, database, postID)
	require.True(t, found)
	assert.Equal(t, 5, up, "a resolve miss must leave the earlier baseline unchanged")
	assert.Equal(t, 1, down, "a resolve miss must leave the earlier baseline unchanged")
	assert.Equal(t, int64(0), postOriginHits.Load(), "the post's own host must never be contacted")
}

// TestSeedPostCountsCrossHostCommunityHostFailureKeepsBaseline: when the
// community host's resolve_object fails outright (HTTP 500 — not a miss),
// seeding reports an error, leaves an earlier baseline as it was, and never
// falls back to the post's own host.
func TestSeedPostCountsCrossHostCommunityHostFailureKeepsBaseline(t *testing.T) {
	database := testDB(t)
	agg, objects := testAggregator(t, database)

	postOrigin, postOriginHits := hostilePostOrigin(t)
	postID := postOrigin.URL + "/post/7"
	communityHost := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "boom", http.StatusInternalServerError)
	}))
	t.Cleanup(communityHost.Close)
	communityIRI := communityHost.URL + "/c/news"
	bridgeSubject(t, objects, postID, "3jzfcijpj2z9b")
	require.NoError(t, agg.SeedAggregates(context.Background(), postID, 5, 1))

	seeder, err := NewPostCountSeeder(agg, fixedSoftware("lemmy"),
		ap.NewGuardedHTTPClient(true, 5*time.Second), "tidepool-test/0", nil, permitAllHosts{})
	require.NoError(t, err)
	assert.Error(t, seeder.SeedPostCounts(context.Background(), postID, communityIRI),
		"a failing community host is a seeding failure, not a miss")

	up, down, found := counts(t, database, postID)
	require.True(t, found)
	assert.Equal(t, 5, up, "a community-host failure must leave the earlier baseline unchanged")
	assert.Equal(t, 1, down, "a community-host failure must leave the earlier baseline unchanged")
	assert.Equal(t, int64(0), postOriginHits.Load(), "the post's own host must never be contacted")
}

// TestSeedPostCountsCrossHostNotFoundIsAnError: Lemmy reports a
// resolve_object miss as 400 couldnt_find_object, never 404. A plain-text 404
// means the community host is not answering as Lemmy (a proxy, a renamed
// route, not Lemmy at all), so it is a seeding failure: an error, an earlier
// baseline left as it was, and no fallback to the post's own host.
func TestSeedPostCountsCrossHostNotFoundIsAnError(t *testing.T) {
	database := testDB(t)
	agg, objects := testAggregator(t, database)

	postOrigin, postOriginHits := hostilePostOrigin(t)
	postID := postOrigin.URL + "/post/7"
	communityHost := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "404 page not found", http.StatusNotFound)
	}))
	t.Cleanup(communityHost.Close)
	communityIRI := communityHost.URL + "/c/news"
	bridgeSubject(t, objects, postID, "3jzfcijpj2zab")
	require.NoError(t, agg.SeedAggregates(context.Background(), postID, 5, 1))

	seeder, err := NewPostCountSeeder(agg, fixedSoftware("lemmy"),
		ap.NewGuardedHTTPClient(true, 5*time.Second), "tidepool-test/0", nil, permitAllHosts{})
	require.NoError(t, err)
	assert.Error(t, seeder.SeedPostCounts(context.Background(), postID, communityIRI),
		"a 404 from the community host is not Lemmy's miss answer")

	up, down, found := counts(t, database, postID)
	require.True(t, found)
	assert.Equal(t, 5, up, "a 404 must leave the earlier baseline unchanged")
	assert.Equal(t, 1, down, "a 404 must leave the earlier baseline unchanged")
	assert.Equal(t, int64(0), postOriginHits.Load(), "the post's own host must never be contacted")
}

// TestSeedPostCountsUnusableCommunityIRIIsAnError: a Lemmy-shaped post with
// a community IRI that names no host (empty, or a DID passed where the IRI
// belongs) is a caller bug, not a quiet miss: it returns an error, and the
// post's own host is never asked in its place.
func TestSeedPostCountsUnusableCommunityIRIIsAnError(t *testing.T) {
	database := testDB(t)
	agg, _ := testAggregator(t, database)

	tests := []struct {
		name         string
		communityIRI string
	}{
		{"empty", ""},
		{"a DID instead of the IRI", "did:plc:abc123"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			postOrigin, postOriginHits := hostilePostOrigin(t)
			seeder, err := NewPostCountSeeder(agg, fixedSoftware("lemmy"),
				ap.NewGuardedHTTPClient(true, 5*time.Second), "tidepool-test/0", nil, permitAllHosts{})
			require.NoError(t, err)

			assert.Error(t, seeder.SeedPostCounts(context.Background(), postOrigin.URL+"/post/7", tt.communityIRI))
			assert.Equal(t, int64(0), postOriginHits.Load(), "the post's own host must never be contacted")
		})
	}
}

// TestSeedPostCountsCrossHostMalformedResolveKeepsBaseline: the cross-host
// twin of TestSeedPostCountsMalformedResponseKeepsBaseline. A 200
// resolve_object answer without post.counts.{upvotes,downvotes} (an empty
// object, or a post without counts) is an error and leaves an earlier
// baseline as it was.
func TestSeedPostCountsCrossHostMalformedResolveKeepsBaseline(t *testing.T) {
	database := testDB(t)
	agg, objects := testAggregator(t, database)

	tests := []struct {
		name string
		body string
		rkey string
	}{
		{"empty object", `{}`, "3jzfcijpj2zac"},
		{"post without counts", `{"post":{"post":{"ap_id":"x"}}}`, "3jzfcijpj2zad"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			postOrigin, postOriginHits := hostilePostOrigin(t)
			postID := postOrigin.URL + "/post/7"
			communityHost := communityHostResolving(t, postID, tt.body)
			bridgeSubject(t, objects, postID, tt.rkey)
			require.NoError(t, agg.SeedAggregates(context.Background(), postID, 5, 1))

			seeder, err := NewPostCountSeeder(agg, fixedSoftware("lemmy"),
				ap.NewGuardedHTTPClient(true, 5*time.Second), "tidepool-test/0", nil, permitAllHosts{})
			require.NoError(t, err)
			assert.Error(t, seeder.SeedPostCounts(context.Background(), postID, communityHost.URL+"/c/news"))

			up, down, found := counts(t, database, postID)
			require.True(t, found)
			assert.Equal(t, 5, up, "a malformed resolve answer must not overwrite the baseline")
			assert.Equal(t, 1, down, "a malformed resolve answer must not overwrite the baseline")
			assert.Equal(t, int64(0), postOriginHits.Load(), "the post's own host must never be contacted")
		})
	}
}

// fixedSoftware is a SoftwareLookup naming the same software for every host:
// "lemmy" keeps the seeder on its Lemmy 0.19 path, "" is a host whose
// nodeinfo software is unknown.
type fixedSoftware string

func (s fixedSoftware) Software(context.Context, string, string) string { return string(s) }

// TestSeedPostCountsUnknownSoftwareAsksAPI: a community host whose software
// is unknown ("": no fresh instances row and nodeinfo discovery failed) is
// not treated as a confirmed non-Lemmy host. Only a named non-Lemmy
// software skips; an unknown host keeps the pre-gate behaviour, so a Lemmy
// host whose discovery blipped is still seeded through GET /api/v3/post and
// nothing logs that it does not run Lemmy.
func TestSeedPostCountsUnknownSoftwareAsksAPI(t *testing.T) {
	database := testDB(t)
	agg, objects := testAggregator(t, database)
	var hits atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		if r.URL.Path != "/api/v3/post" || r.URL.Query().Get("id") != "321" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprint(w, `{"post_view":{"counts":{"upvotes":128,"downvotes":9}}}`)
	}))
	t.Cleanup(server.Close)
	postID := server.URL + "/post/321"
	bridgeSubject(t, objects, postID, "3jzfcijpj2zae")

	logs := &capturingHandler{}
	seeder, err := NewPostCountSeeder(agg, fixedSoftware(""),
		ap.NewGuardedHTTPClient(true, 5*time.Second), "tidepool-test/0", slog.New(logs), permitAllHosts{})
	require.NoError(t, err)
	require.NoError(t, seeder.SeedPostCounts(context.Background(), postID, server.URL+"/c/test"))

	assert.Equal(t, int64(1), hits.Load(), "a host of unknown software is asked through /api/v3/post")
	up, down, found := counts(t, database, postID)
	require.True(t, found, "and its counts are seeded")
	assert.Equal(t, 128, up)
	assert.Equal(t, 9, down)
	for _, message := range logs.messages() {
		assert.NotContains(t, message, "not Lemmy", "an unknown host is never logged as non-Lemmy")
		assert.NotContains(t, message, "does not run Lemmy", "an unknown host is never logged as non-Lemmy")
	}
}

// messages returns every kept record's message.
func (h *capturingHandler) messages() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	messages := make([]string, 0, len(h.records))
	for _, r := range h.records {
		messages = append(messages, r.Message)
	}
	return messages
}

// permitAllHosts is a HostLimiter that never waits.
type permitAllHosts struct{}

func (permitAllHosts) WaitForHost(ctx context.Context, _ string) error { return ctx.Err() }

// seedPacingEvents is the order of limiter waits and requests.
type seedPacingEvents struct {
	mu     sync.Mutex
	events []string
}

func (e *seedPacingEvents) add(kind, rawURL string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	event := kind + " unparsed " + rawURL
	if parsed, err := url.Parse(rawURL); err == nil {
		event = kind + " " + parsed.Host + parsed.Path
	}
	e.events = append(e.events, event)
}

func (e *seedPacingEvents) list() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]string(nil), e.events...)
}

// seedPacingLimiter records each wait and refuses the one whose event is refuse.
type seedPacingLimiter struct {
	events *seedPacingEvents
	refuse string
}

func (l *seedPacingLimiter) WaitForHost(ctx context.Context, rawURL string) error {
	l.events.add("limit", rawURL)
	if events := l.events.list(); l.refuse != "" && events[len(events)-1] == l.refuse {
		return fmt.Errorf("limiter refused %s", rawURL)
	}
	return ctx.Err()
}

// seedScriptedTransport records each request as it leaves and answers it by
// host and path from answers, 404 for anything else.
type seedScriptedTransport struct {
	events  *seedPacingEvents
	answers map[string]seedAnswer
}

// seedAnswer is one canned response.
type seedAnswer struct {
	status   int
	location string
	body     string
}

func (rt seedScriptedTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	rt.events.add("request", request.URL.String())
	answer, found := rt.answers[request.URL.Host+request.URL.Path]
	if !found {
		answer = seedAnswer{status: http.StatusNotFound, body: `{"error":"not_found"}`}
	}
	header := http.Header{"Content-Type": {"application/json"}}
	if answer.location != "" {
		header.Set("Location", answer.location)
	}
	return &http.Response{
		StatusCode: answer.status, Header: header, Request: request,
		Body: io.NopCloser(strings.NewReader(answer.body)),
	}, nil
}

// TestSeedPostCountsWaitsOnTheCommunityHostBeforeEachRequest: the seeder
// waits on its limiter for the host of the URL it calls, the community's
// host (reddthat.example, never the cross-host post's a.example), before
// each request and each redirect hop. A refused wait sends nothing further,
// writes no counts and fails the seed.
func TestSeedPostCountsWaitsOnTheCommunityHostBeforeEachRequest(t *testing.T) {
	const (
		community     = "https://reddthat.example/c/news"
		samePost      = "https://reddthat.example/post/7"
		crossPost     = "https://a.example/post/7"
		postEndpoint  = "reddthat.example/api/v3/post"
		resolveObject = "reddthat.example/api/v3/resolve_object"
		mirrorPost    = "mirror.example/api/v3/post"
	)
	postCounts := seedAnswer{status: http.StatusOK, body: `{"post_view":{"counts":{"upvotes":3,"downvotes":1}}}`}
	resolveCounts := seedAnswer{status: http.StatusOK, body: `{"post":{"counts":{"upvotes":3,"downvotes":1}}}`}
	for _, tc := range []struct {
		name       string
		post       string
		answers    map[string]seedAnswer
		refuse     string
		wantEvents []string
		wantSeeded []string
	}{
		{
			name: "same-host post", post: samePost,
			answers:    map[string]seedAnswer{postEndpoint: postCounts},
			wantEvents: []string{"limit " + postEndpoint, "request " + postEndpoint},
			wantSeeded: []string{samePost},
		},
		{
			name: "cross-host post asks the community host", post: crossPost,
			answers:    map[string]seedAnswer{resolveObject: resolveCounts},
			wantEvents: []string{"limit " + resolveObject, "request " + resolveObject},
			wantSeeded: []string{crossPost},
		},
		{
			name: "a redirect hop waits on the hop's host", post: samePost,
			answers: map[string]seedAnswer{
				postEndpoint: {status: http.StatusFound, location: "https://mirror.example/api/v3/post?id=7"},
				mirrorPost:   postCounts,
			},
			wantEvents: []string{"limit " + postEndpoint, "request " + postEndpoint, "limit " + mirrorPost, "request " + mirrorPost},
			wantSeeded: []string{samePost},
		},
		{
			name: "refused wait on the post endpoint", post: samePost, refuse: "limit " + postEndpoint,
			answers:    map[string]seedAnswer{postEndpoint: postCounts},
			wantEvents: []string{"limit " + postEndpoint},
		},
		{
			name: "refused wait on resolve_object", post: crossPost, refuse: "limit " + resolveObject,
			answers:    map[string]seedAnswer{resolveObject: resolveCounts},
			wantEvents: []string{"limit " + resolveObject},
		},
		{
			name: "refused wait on a redirect hop", post: samePost, refuse: "limit " + mirrorPost,
			answers: map[string]seedAnswer{
				postEndpoint: {status: http.StatusFound, location: "https://mirror.example/api/v3/post?id=7"},
				mirrorPost:   postCounts,
			},
			wantEvents: []string{"limit " + postEndpoint, "request " + postEndpoint, "limit " + mirrorPost},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			events := &seedPacingEvents{}
			recorder := &recordingSeedStore{}
			seeder, err := NewPostCountSeeder(recorder, fixedSoftware("lemmy"),
				&http.Client{Transport: seedScriptedTransport{events: events, answers: tc.answers}},
				"tidepool-test/0", slog.New(slog.DiscardHandler), &seedPacingLimiter{events: events, refuse: tc.refuse})
			require.NoError(t, err)

			err = seeder.SeedPostCounts(context.Background(), tc.post, community)

			assert.Equal(t, tc.wantEvents, events.list())
			assert.Equal(t, tc.wantSeeded, recorder.subjects)
			if tc.refuse != "" {
				assert.ErrorContains(t, err, "limiter refused")
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

// requestedCounts describes each requested URL as "host path q=<decoded q>",
// so tests compare which host and endpoint were asked about which AP id
// without pinning the query's percent-encoding.
func requestedCounts(t *testing.T, urls []string) []string {
	t.Helper()
	described := make([]string, 0, len(urls))
	for _, raw := range urls {
		parsed, err := url.Parse(raw)
		require.NoError(t, err)
		described = append(described, parsed.Host+" "+parsed.Path+" q="+parsed.Query().Get("q"))
	}
	return described
}

// answerResolve answers GET <path>?q=postAPID with status and body and every
// other request with 404, so a request to the wrong endpoint or about the
// wrong id never yields counts.
func answerResolve(path, postAPID string, status int, body string) func(*http.Request) (int, string) {
	return func(req *http.Request) (int, string) {
		if req.Method == http.MethodGet && req.URL.Path == path && req.URL.Query().Get("q") == postAPID {
			return status, body
		}
		return http.StatusNotFound, `{"error":"not_found"}`
	}
}

// TestSeedPostCountsPieFedCommunityAsksAlphaResolveObject (U1, U2): a
// community host whose nodeinfo software is "piefed" (any case: PieFed and
// PyLova) is asked GET /api/alpha/resolve_object?q=<post AP id> for every
// post, whatever the post's address shape or host, and its counts are seeded.
// The post's own host is never asked.
func TestSeedPostCountsPieFedCommunityAsksAlphaResolveObject(t *testing.T) {
	const (
		community  = "https://pf.test/c/tech"
		friendly   = "https://pf.test/c/tech@pf.test/p/12/some-slug"
		lemmyPost  = "https://lemmy.test/post/55"
		pieFedPost = "https://pf.test/post/12"
		counts72   = `{"post":{"post":{"id":12},"counts":{"post_id":12,"upvotes":7,"downvotes":2,"score":5}}}`
	)
	for _, tc := range []struct {
		name     string
		software string
		post     string
	}{
		{"PieFed-authored post, friendly address", "piefed", friendly},
		{"software name is case-insensitive", "PieFed", friendly},
		{"same-host post with a /post/N address", "piefed", pieFedPost},
		{"cross-host Lemmy-authored post", "piefed", lemmyPost},
	} {
		t.Run(tc.name, func(t *testing.T) {
			transport := &answeringTransport{answer: answerResolve("/api/alpha/resolve_object", tc.post, http.StatusOK, counts72)}
			recorder := &recordingSeedStore{}
			seeder, err := NewPostCountSeeder(recorder, fixedSoftware(tc.software), &http.Client{Transport: transport},
				"tidepool-test/0", slog.New(slog.DiscardHandler), permitAllHosts{})
			require.NoError(t, err)

			err = seeder.SeedPostCounts(context.Background(), tc.post, community)

			assert.Equal(t, []string{"pf.test /api/alpha/resolve_object q=" + tc.post},
				requestedCounts(t, transport.requested()), "only the PieFed community host's alpha resolve_object is asked")
			assert.Equal(t, []recordedSeed{{subject: tc.post, upvotes: 7, downvotes: 2}}, recorder.seeded())
			assert.NoError(t, err)
		})
	}
}

// TestSeedPostCountsPieFedResolveOutcomes (U3, U4, U5): PieFed's miss, 400
// {"message":"No object found."}, is a quiet no-op. Every other non-200 (the
// API switched off, a 500) and a 200 without post.counts.{upvotes,downvotes}
// is an error. None of them seeds anything. An unexpected non-200's error
// carries the host's message, so "alpha api is not enabled" is visible in the
// log line instead of a bare status.
func TestSeedPostCountsPieFedResolveOutcomes(t *testing.T) {
	const (
		community = "https://pf.test/c/tech"
		post      = "https://pf.test/c/tech@pf.test/p/12/some-slug"
	)
	for _, tc := range []struct {
		name        string
		status      int
		body        string
		wantErr     bool
		wantErrText string
	}{
		{"no object found is a miss", http.StatusBadRequest,
			`{"code":400,"message":"No object found.","status":"Bad Request"}`, false, ""},
		{"alpha api not enabled is an error naming the host's message", http.StatusBadRequest,
			`{"code":400,"message":"alpha api is not enabled","status":"Bad Request"}`, true, "alpha api is not enabled"},
		{"a 500 is an error", http.StatusInternalServerError,
			`{"code":500,"message":"Internal Server Error","status":"Internal Server Error"}`, true, ""},
		{"a post without counts is an error", http.StatusOK, `{"post":{}}`, true, ""},
		{"a community answer is an error", http.StatusOK,
			`{"community":{"id":3,"name":"tech","actor_id":"https://pf.test/c/tech"}}`, true, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			transport := &answeringTransport{answer: answerResolve("/api/alpha/resolve_object", post, tc.status, tc.body)}
			recorder := &recordingSeedStore{}
			seeder, err := NewPostCountSeeder(recorder, fixedSoftware("piefed"), &http.Client{Transport: transport},
				"tidepool-test/0", slog.New(slog.DiscardHandler), permitAllHosts{})
			require.NoError(t, err)

			err = seeder.SeedPostCounts(context.Background(), post, community)

			assert.Equal(t, []string{"pf.test /api/alpha/resolve_object q=" + post},
				requestedCounts(t, transport.requested()), "the PieFed community host is asked once")
			assert.Empty(t, recorder.seeded(), "nothing is seeded")
			switch {
			case tc.wantErrText != "":
				assert.ErrorContains(t, err, tc.wantErrText)
			case tc.wantErr:
				assert.Error(t, err)
			default:
				assert.NoError(t, err)
			}
		})
	}
}

// TestSeedPostCountsLemmyCommunityCrossHostAnyAddress (U6, U7): a post in a
// community whose host runs Lemmy, or whose software is unknown, authored on
// another host under a non-/post/N address (PieFed's friendly
// /c/<community>@<host>/p/<id>/<slug>) is resolved on the community host's
// /api/v3/resolve_object and seeded. The post's PieFed host is never asked.
func TestSeedPostCountsLemmyCommunityCrossHostAnyAddress(t *testing.T) {
	const (
		community = "https://lemmy.test/c/tech"
		post      = "https://pf.test/c/tech@pf.test/p/12/slug"
		resolved  = `{"post":{"post":{"ap_id":"https://pf.test/c/tech@pf.test/p/12/slug"},"counts":{"post_id":88,"upvotes":7,"downvotes":2,"score":5}}}`
	)
	for _, tc := range []struct {
		name     string
		software map[string]string
	}{
		{"Lemmy community host", map[string]string{"lemmy.test": "lemmy", "pf.test": "piefed"}},
		{"community host of unknown software", map[string]string{"pf.test": "piefed"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			transport := &answeringTransport{answer: answerResolve("/api/v3/resolve_object", post, http.StatusOK, resolved)}
			recorder := &recordingSeedStore{}
			seeder, err := NewPostCountSeeder(recorder, softwareByHost{names: tc.software}, &http.Client{Transport: transport},
				"tidepool-test/0", slog.New(slog.DiscardHandler), permitAllHosts{})
			require.NoError(t, err)

			err = seeder.SeedPostCounts(context.Background(), post, community)

			assert.Equal(t, []string{"lemmy.test /api/v3/resolve_object q=" + post},
				requestedCounts(t, transport.requested()), "only the Lemmy community host's resolve_object is asked")
			assert.Equal(t, []recordedSeed{{subject: post, upvotes: 7, downvotes: 2}}, recorder.seeded())
			assert.NoError(t, err)
		})
	}
}

// TestSeedPostCountsWithoutARequest (R5, R6): two community hosts are never
// asked. One of unknown software ("") holding a same-host post whose address
// is not /post/N (PieFed's friendly address): the seeder cannot tell which API
// it speaks, so it is an error the caller logs rather than a quiet skip. One
// running known other software ("mbin") with a cross-host post: a quiet no-op.
// Neither sends a request or seeds anything. (A confirmed "lemmy" host with a
// same-host non-/post/N address stays a quiet no-op:
// TestSeedPostCountsNonLemmyShapeIsNoOp.)
func TestSeedPostCountsWithoutARequest(t *testing.T) {
	for _, tc := range []struct {
		name      string
		software  string
		post      string
		community string
		wantErr   bool
	}{
		{"unknown software, same-host non-/post/N address is an error", "",
			"https://pf.test/c/tech@pf.test/p/12/slug", "https://pf.test/c/tech", true},
		{"known other software, cross-host post is a quiet no-op", "mbin",
			"https://lemmy.test/post/55", "https://mbin.test/m/tech", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			transport := &answeringTransport{answer: func(*http.Request) (int, string) {
				return http.StatusOK, `{"post":{"counts":{"upvotes":7,"downvotes":2}},"post_view":{"counts":{"upvotes":7,"downvotes":2}}}`
			}}
			recorder := &recordingSeedStore{}
			seeder, err := NewPostCountSeeder(recorder, fixedSoftware(tc.software), &http.Client{Transport: transport},
				"tidepool-test/0", slog.New(slog.DiscardHandler), permitAllHosts{})
			require.NoError(t, err)

			err = seeder.SeedPostCounts(context.Background(), tc.post, tc.community)

			assert.Empty(t, transport.requested(), "the community host is not asked")
			assert.Empty(t, recorder.seeded(), "nothing is seeded")
			if tc.wantErr {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}
