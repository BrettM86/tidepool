package ingest

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/errors"
)

const listingUserAgent = "tidepool-listing-test/1.0"

// oldPosition and newPosition spell positions out with Lemmy's literal sort
// names, not the production constants.
func oldPosition(page int) ListingPosition { return ListingPosition{Sort: "Old", Page: page} }

func newPosition(page int, boundary time.Time) ListingPosition {
	return ListingPosition{Sort: "New", Page: page, Boundary: boundary}
}

// requirePosition compares two positions, boundaries as instants.
func requirePosition(t *testing.T, want, got ListingPosition) {
	t.Helper()
	require.Equal(t, want.Sort, got.Sort, "next sort, in %+v", got)
	require.Equal(t, want.Page, got.Page, "next page, in %+v", got)
	require.True(t, want.Boundary.Equal(got.Boundary), "next boundary: want %s, got %s", want.Boundary, got.Boundary)
	require.Equal(t, want.BoundaryID, got.BoundaryID, "next boundary id, in %+v", got)
	require.Equal(t, want.Cursor, got.Cursor, "next cursor, in %+v", got)
}

// fixedSoftwareVersion is an InstanceSoftwareLookup that gives every host one answer.
type fixedSoftwareVersion struct{ name, version string }

func (s fixedSoftwareVersion) SoftwareVersion(context.Context, string, string) (string, string) {
	return s.name, s.version
}

// lemmy019Software is what a Lemmy 0.19.20 host's nodeinfo states: the answer
// every lister over lemmyFixture gets unless its test sets another.
var lemmy019Software = fixedSoftwareVersion{name: "lemmy", version: "0.19.20"}

// permitAllLimiter is a HostLimiter that never waits.
type permitAllLimiter struct{}

func (permitAllLimiter) WaitForHost(ctx context.Context, _ string) error { return ctx.Err() }

// noWait is an IDWalkWait that returns at once.
func noWait(ctx context.Context, _ time.Duration) error { return ctx.Err() }

// newFixtureLister is a real lister over the fixture. Its log lines are JSON,
// so a test can read their level and attributes.
func newFixtureLister(t *testing.T, fixture *lemmyFixture, maxPages int) (*LemmyLister, *syncBuffer) {
	t.Helper()
	return newFixtureListerWith(t, fixture, LemmyListerOptions{MaxPages: maxPages})
}

// newFixtureListerWith is newFixtureLister with the caps, page size, software
// and pacing a test sets in options; the scheme, user agent and logger are the
// fixture's. The client is the fixture's unless options sets one. A nil
// Software answers lemmy019Software, the version lemmyFixture models.
func newFixtureListerWith(t *testing.T, fixture *lemmyFixture, options LemmyListerOptions) (*LemmyLister, *syncBuffer) {
	t.Helper()
	if options.Software == nil {
		options.Software = lemmy019Software
	}
	client := options.Client
	if client == nil {
		client = fixture.client()
	}
	return newListerOverClient(t, client, options)
}

// newListerOverClient builds a real lister over client with the listing user
// agent and a JSON logger, so a test can read the log lines' level and
// attributes. The scheme is https unless options sets one. An unset Limiter or
// IDWalkWait never waits.
func newListerOverClient(t *testing.T, client *http.Client, options LemmyListerOptions) (*LemmyLister, *syncBuffer) {
	t.Helper()
	logs := &syncBuffer{}
	options.Client = client
	if options.Limiter == nil {
		options.Limiter = permitAllLimiter{}
	}
	if options.IDWalkWait == nil {
		options.IDWalkWait = noWait
	}
	if options.Scheme == "" {
		options.Scheme = "https"
	}
	options.UserAgent = listingUserAgent
	options.Logger = slog.New(slog.NewJSONHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	lister, err := NewLemmyLister(options)
	require.NoError(t, err)
	return lister, logs
}

// listingLogRecords decodes the lister's log lines. An empty level gives all.
func listingLogRecords(t *testing.T, logs *syncBuffer, level string) []map[string]any {
	t.Helper()
	var records []map[string]any
	for line := range strings.Lines(logs.String()) {
		var record map[string]any
		require.NoError(t, json.Unmarshal([]byte(line), &record))
		if level == "" || record["level"] == level {
			delete(record, "time")
			records = append(records, record)
		}
	}
	return records
}

// listingLogMentions reports whether any record's message or attributes hold text.
func listingLogMentions(t *testing.T, logs *syncBuffer, level, text string) bool {
	t.Helper()
	for _, record := range listingLogRecords(t, logs, level) {
		if strings.Contains(fmt.Sprint(record), text) {
			return true
		}
	}
	return false
}

func TestNewLemmyLister_RejectsNilClient(t *testing.T) {
	_, err := NewLemmyLister(LemmyListerOptions{
		Scheme: "https", UserAgent: listingUserAgent, Software: lemmy019Software, Limiter: permitAllLimiter{},
	})
	require.Error(t, err)
	assert.True(t, errors.IsValidation(err), "got %v", err)
}

func TestNewLemmyLister_RejectsNilLimiter(t *testing.T) {
	_, err := NewLemmyLister(LemmyListerOptions{
		Client: http.DefaultClient, Scheme: "https", UserAgent: listingUserAgent, Software: lemmy019Software,
	})
	require.Error(t, err, "a lister with no limiter could walk ids unpaced")
	assert.True(t, errors.IsValidation(err), "got %v", err)
}

func TestLemmyLister_ReadsEveryPageToTheShortOne(t *testing.T) {
	for _, tc := range []struct {
		name      string
		count     int
		wantPages []int
	}{
		{"no communities", 0, []int{1}},
		{"one short page", 49, []int{1}},
		{"exactly full pages need one more request", 100, []int{1, 2, 3}},
		{"partly filled last page", 120, []int{1, 2, 3}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := newLemmyFixture(t)
			fixture.addCommunities(lemmyFixtureHost, tc.count)
			lister, _ := newFixtureLister(t, fixture, 0)

			listing := lister.ListCommunities(context.Background(), lemmyFixtureHost, oldPosition(1))

			requests := fixture.recorded()
			require.Len(t, requests, len(tc.wantPages), "one request per page and no more")
			for index, page := range tc.wantPages {
				request := requests[index]
				assert.Equal(t, lemmyFixtureHost, request.host)
				assert.Equal(t, "https", request.scheme)
				assert.Equal(t, listingUserAgent, request.userAgent)
				assert.Equal(t, url.Values{
					"type_": {"Local"}, "show_nsfw": {"true"}, "limit": {"50"},
					"page": {strconv.Itoa(page)}, "sort": {"Old"},
				}, request.query)
			}
			assert.ElementsMatch(t, lemmyActorIDs(lemmyFixtureHost, 1, tc.count), listing.ActorIDs)
			assert.NoError(t, listing.Err)
			requirePosition(t, oldPosition(1), listing.Next)
		})
	}
}

func TestLemmyLister_UsesTheConfiguredScheme(t *testing.T) {
	fixture := newLemmyFixture(t)
	fixture.addCommunities("lemmy", 1) // Its actor_id is https, so this lister drops it.
	fixture.add("lemmy", lemmyCommunity{name: "plain", actorID: "http://lemmy/c/plain"})
	lister, err := NewLemmyLister(LemmyListerOptions{
		Client: fixture.client(), Scheme: "http", UserAgent: listingUserAgent,
		Logger: slog.New(slog.DiscardHandler), Software: lemmy019Software, Limiter: permitAllLimiter{},
	})
	require.NoError(t, err)

	listing := lister.ListCommunities(context.Background(), "lemmy", oldPosition(1))

	require.NoError(t, listing.Err)
	requests := fixture.recorded()
	require.Len(t, requests, 1)
	assert.Equal(t, "http", requests[0].scheme)
	assert.Equal(t, []string{"http://lemmy/c/plain"}, listing.ActorIDs)
}

// A dropped result still counts toward the page's fullness: page 1 below holds
// 49 good results plus the row's, and page 2 must still be read.
func TestLemmyLister_DropsResultsFromOtherHosts(t *testing.T) {
	for _, tc := range []struct {
		name     string
		actorID  string
		wantKept bool
	}{
		{"another host", "https://other.example/c/foreign", false},
		{"listed host only as user info", "https://lemmy.world@other.example/c/foreign", false},
		{"listed host only as a prefix", "https://lemmy.world.other.example/c/foreign", false},
		{"listed host only in the path", "https://other.example/lemmy.world/c/foreign", false},
		{"not http", "ftp://lemmy.world/c/foreign", false},
		{"no scheme", "lemmy.world/c/foreign", false},
		{"does not parse", "http://lemmy.world:port/c/foreign", false},
		// resolveCommunity matches the scheme exactly, so these reach WebFinger on
		// the host after the @.
		{"uppercase http scheme", "HTTP://lemmy.world/c/x@lemmy.world", false},
		{"uppercase https scheme", "HTTPS://lemmy.world/c/x@other.example", false},
		{"mixed case scheme", "hTTps://lemmy.world/c/x@other.example", false},
		{"not the configured scheme", "http://lemmy.world/c/foreign", false},
		{"user info on the listed host", "https://someone@lemmy.world/c/foreign", false},
		{"empty user info on the listed host", "https://@lemmy.world/c/foreign", false},
		{"a query", "https://lemmy.world/c/foreign?page=2", false},
		{"a fragment", "https://lemmy.world/c/foreign#top", false},
		{"host in another case is the same host", "https://LEMMY.World/c/upper", true},
		{"a port does not change the host", "https://lemmy.world:8536/c/ported", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := newLemmyFixture(t)
			fixture.addCommunities(lemmyFixtureHost, 20)
			fixture.add(lemmyFixtureHost, lemmyCommunity{name: "foreign", actorID: tc.actorID})
			fixture.addCommunities(lemmyFixtureHost, 32) // Ordinals 22 to 53: 50 on page 1, 3 on page 2.
			lister, logs := newFixtureLister(t, fixture, 0)

			listing := lister.ListCommunities(context.Background(), lemmyFixtureHost, oldPosition(1))

			assert.Equal(t, []int{1, 2}, fixture.pagesRequested(lemmyFixtureHost, "Old"),
				"a dropped result must not make a full page short")
			want := append(lemmyActorIDs(lemmyFixtureHost, 1, 20), lemmyActorIDs(lemmyFixtureHost, 22, 53)...)
			if tc.wantKept {
				want = append(want, tc.actorID)
			}
			assert.ElementsMatch(t, want, listing.ActorIDs)
			assert.Equal(t, !tc.wantKept, listingLogMentions(t, logs, "", tc.actorID),
				"a dropped result is logged, a kept one is not")
			assert.NoError(t, listing.Err)
		})
	}
}

func TestLemmyLister_StartsAtTheGivenPosition(t *testing.T) {
	for _, tc := range []struct {
		name      string
		start     ListingPosition
		wantSort  string
		wantPages []int
		wantHolds []string
	}{
		{
			name: "sort=Old past page 1", start: oldPosition(3),
			wantSort: "Old", wantPages: []int{3, 4, 5}, wantHolds: lemmyActorIDs(lemmyFixtureHost, 101, 230),
		},
		{
			// Page 2 holds ordinals 131 to 180, page 3 ordinals 81 to 130, and
			// ordinal 100 is on page 3.
			name: "sort=New past page 1 ends at the boundary", start: newPosition(2, lemmyPublishedAt(100)),
			wantSort: "New", wantPages: []int{2, 3}, wantHolds: lemmyActorIDs(lemmyFixtureHost, 101, 180),
		},
		{
			name: "a short sort=New page ends the pass", start: newPosition(5, lemmyPublishedAt(1).Add(-time.Hour)),
			wantSort: "New", wantPages: []int{5}, wantHolds: lemmyActorIDs(lemmyFixtureHost, 1, 30),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := newLemmyFixture(t)
			fixture.addCommunities(lemmyFixtureHost, 230)
			lister, logs := newFixtureLister(t, fixture, 0)

			listing := lister.ListCommunities(context.Background(), lemmyFixtureHost, tc.start)

			assert.Equal(t, tc.wantPages, fixture.pagesRequested(lemmyFixtureHost, tc.wantSort))
			assert.Subset(t, listing.ActorIDs, tc.wantHolds)
			assert.NoError(t, listing.Err)
			requirePosition(t, oldPosition(1), listing.Next)
			assert.Empty(t, listingLogRecords(t, logs, "WARN"), "the pass ended by meeting its end")
		})
	}
}

func TestLemmyLister_FailedReadReturnsWhatItHas(t *testing.T) {
	boundary := lemmyPublishedAt(1).Add(-time.Hour)
	failPage := func(sort string, page int) func(*lemmyFixture) {
		return func(fixture *lemmyFixture) {
			fixture.failPage(lemmyFixtureHost, sort, page, http.StatusInternalServerError)
		}
	}
	serveBody := func(page int, body string) func(*lemmyFixture) {
		return func(fixture *lemmyFixture) {
			fixture.servePageBody(lemmyFixtureHost, "Old", page, body)
		}
	}
	for _, tc := range []struct {
		name      string
		start     ListingPosition
		inject    func(*lemmyFixture)
		wantSort  string
		wantPages []int
		wantIDs   []string
		wantNext  ListingPosition
	}{
		{
			name: "500 on page 3", start: oldPosition(1), inject: failPage("Old", 3),
			wantSort: "Old", wantPages: []int{1, 2, 3},
			wantIDs: lemmyActorIDs(lemmyFixtureHost, 1, 100), wantNext: oldPosition(3),
		},
		{
			name: "oversized body on page 3", start: oldPosition(1),
			inject: func(fixture *lemmyFixture) {
				fixture.padPage(lemmyFixtureHost, "Old", 3, maxListingBodyBytes+1)
			},
			wantSort: "Old", wantPages: []int{1, 2, 3},
			wantIDs: lemmyActorIDs(lemmyFixtureHost, 1, 100), wantNext: oldPosition(3),
		},
		{
			name: "body that does not decode", start: oldPosition(1), inject: serveBody(3, "<html>bad gateway</html>"),
			wantSort: "Old", wantPages: []int{1, 2, 3},
			wantIDs: lemmyActorIDs(lemmyFixtureHost, 1, 100), wantNext: oldPosition(3),
		},
		{
			name: "published that does not decode", start: oldPosition(1),
			inject:   serveBody(3, `{"communities":[{"community":{"id":1,"name":"a","actor_id":"https://lemmy.world/c/a","published":"yesterday"}}]}`),
			wantSort: "Old", wantPages: []int{1, 2, 3},
			wantIDs: lemmyActorIDs(lemmyFixtureHost, 1, 100), wantNext: oldPosition(3),
		},
		{
			name: "empty object", start: oldPosition(1), inject: serveBody(3, `{}`),
			wantSort: "Old", wantPages: []int{1, 2, 3},
			wantIDs: lemmyActorIDs(lemmyFixtureHost, 1, 100), wantNext: oldPosition(3),
		},
		{
			name: "null document", start: oldPosition(1), inject: serveBody(3, `null`),
			wantSort: "Old", wantPages: []int{1, 2, 3},
			wantIDs: lemmyActorIDs(lemmyFixtureHost, 1, 100), wantNext: oldPosition(3),
		},
		{
			name: "null communities", start: oldPosition(1), inject: serveBody(3, `{"communities":null}`),
			wantSort: "Old", wantPages: []int{1, 2, 3},
			wantIDs: lemmyActorIDs(lemmyFixtureHost, 1, 100), wantNext: oldPosition(3),
		},
		{
			name: "error document with status 200", start: oldPosition(1), inject: serveBody(3, `{"error":"unknown"}`),
			wantSort: "Old", wantPages: []int{1, 2, 3},
			wantIDs: lemmyActorIDs(lemmyFixtureHost, 1, 100), wantNext: oldPosition(3),
		},
		{
			name: "no communities array on the first page", start: oldPosition(1), inject: serveBody(1, `{}`),
			wantSort: "Old", wantPages: []int{1}, wantNext: oldPosition(1),
		},
		{
			name: "result with no published", start: oldPosition(1),
			inject:   serveBody(3, `{"communities":[{"community":{"id":1,"name":"a","actor_id":"https://lemmy.world/c/a"}}]}`),
			wantSort: "Old", wantPages: []int{1, 2, 3},
			wantIDs: lemmyActorIDs(lemmyFixtureHost, 1, 100), wantNext: oldPosition(3),
		},
		{
			name: "result with a null published", start: oldPosition(1),
			inject:   serveBody(3, `{"communities":[{"community":{"id":1,"name":"a","actor_id":"https://lemmy.world/c/a","published":null}}]}`),
			wantSort: "Old", wantPages: []int{1, 2, 3},
			wantIDs: lemmyActorIDs(lemmyFixtureHost, 1, 100), wantNext: oldPosition(3),
		},
		{
			name: "result with the zero published in sort=New", start: newPosition(2, boundary),
			inject: func(fixture *lemmyFixture) {
				fixture.servePageBody(lemmyFixtureHost, "New", 3,
					`{"communities":[{"community":{"id":1,"name":"a","actor_id":"https://lemmy.world/c/a","published":"0001-01-01T00:00:00Z"}}]}`)
			},
			wantSort: "New", wantPages: []int{2, 3},
			wantIDs: lemmyActorIDs(lemmyFixtureHost, 131, 180), wantNext: newPosition(3, boundary),
		},
		{
			// A gap is computed from the ids, so a result without a positive id
			// fails the read like one without a published time.
			name: "result with no id", start: oldPosition(1),
			inject:   serveBody(3, `{"communities":[{"community":{"name":"a","actor_id":"https://lemmy.world/c/a","published":"2024-01-01T00:00:00Z"}}]}`),
			wantSort: "Old", wantPages: []int{1, 2, 3},
			wantIDs: lemmyActorIDs(lemmyFixtureHost, 1, 100), wantNext: oldPosition(3),
		},
		{
			name: "result with a zero id", start: oldPosition(1),
			inject:   serveBody(3, `{"communities":[{"community":{"id":0,"name":"a","actor_id":"https://lemmy.world/c/a","published":"2024-01-01T00:00:00Z"}}]}`),
			wantSort: "Old", wantPages: []int{1, 2, 3},
			wantIDs: lemmyActorIDs(lemmyFixtureHost, 1, 100), wantNext: oldPosition(3),
		},
		{
			name: "result with a negative id in sort=New", start: newPosition(2, boundary),
			inject: func(fixture *lemmyFixture) {
				fixture.servePageBody(lemmyFixtureHost, "New", 3,
					`{"communities":[{"community":{"id":-7,"name":"a","actor_id":"https://lemmy.world/c/a","published":"2024-01-01T00:00:00Z"}}]}`)
			},
			wantSort: "New", wantPages: []int{2, 3},
			wantIDs: lemmyActorIDs(lemmyFixtureHost, 131, 180), wantNext: newPosition(3, boundary),
		},
		{
			name: "more results than a page holds", start: oldPosition(1),
			inject: func(fixture *lemmyFixture) {
				fixture.servePageBody(lemmyFixtureHost, "Old", 3,
					fixture.page(fixture.hosts[lemmyFixtureHost], "Old", 1, 51))
			},
			wantSort: "Old", wantPages: []int{1, 2, 3},
			wantIDs: lemmyActorIDs(lemmyFixtureHost, 1, 100), wantNext: oldPosition(3),
		},
		{
			name: "first request of a fresh read", start: oldPosition(1), inject: failPage("Old", 1),
			wantSort: "Old", wantPages: []int{1}, wantNext: oldPosition(1),
		},
		{
			name: "first request of a read resumed in sort=Old", start: oldPosition(4), inject: failPage("Old", 4),
			wantSort: "Old", wantPages: []int{4}, wantNext: oldPosition(1),
		},
		{
			name: "first request of a sort=New pass", start: newPosition(1, boundary), inject: failPage("New", 1),
			wantSort: "New", wantPages: []int{1}, wantNext: oldPosition(1),
		},
		{
			name: "first request of a read resumed in sort=New", start: newPosition(3, boundary), inject: failPage("New", 3),
			wantSort: "New", wantPages: []int{3}, wantNext: oldPosition(1),
		},
		{
			name: "later request of a resumed read", start: oldPosition(3), inject: failPage("Old", 4),
			wantSort: "Old", wantPages: []int{3, 4},
			wantIDs: lemmyActorIDs(lemmyFixtureHost, 101, 150), wantNext: oldPosition(4),
		},
		{
			name: "later request of a resumed sort=New read keeps the boundary", start: newPosition(2, boundary), inject: failPage("New", 3),
			wantSort: "New", wantPages: []int{2, 3},
			wantIDs: lemmyActorIDs(lemmyFixtureHost, 131, 180), wantNext: newPosition(3, boundary),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := newLemmyFixture(t)
			fixture.addCommunities(lemmyFixtureHost, 230)
			tc.inject(fixture)
			lister, logs := newFixtureLister(t, fixture, 0)

			listing := lister.ListCommunities(context.Background(), lemmyFixtureHost, tc.start)

			assert.Equal(t, tc.wantPages, fixture.pagesRequested(lemmyFixtureHost, tc.wantSort),
				"the read stops at the failure")
			assert.ElementsMatch(t, tc.wantIDs, listing.ActorIDs)
			assert.Error(t, listing.Err)
			requirePosition(t, tc.wantNext, listing.Next)
			assert.True(t, listingLogMentions(t, logs, "", lemmyFixtureHost), "a failed listing is logged with its host")
		})
	}
}

func TestLemmyLister_ReadsABodyOfExactlyTheSizeLimit(t *testing.T) {
	fixture := newLemmyFixture(t)
	fixture.addCommunities(lemmyFixtureHost, 3)
	fixture.padPage(lemmyFixtureHost, "Old", 1, maxListingBodyBytes)
	lister, _ := newFixtureLister(t, fixture, 0)

	listing := lister.ListCommunities(context.Background(), lemmyFixtureHost, oldPosition(1))

	assert.NoError(t, listing.Err)
	assert.ElementsMatch(t, lemmyActorIDs(lemmyFixtureHost, 1, 3), listing.ActorIDs)
}

// The walk of one list in steps of the cap: each read stops at the cap with no
// failure, and the next starts where it left off.
func TestLemmyLister_CapStopsAReadWithoutFailing(t *testing.T) {
	fixture := newLemmyFixture(t)
	fixture.addCommunities(lemmyFixtureHost, 230) // Five pages, the last short.
	lister, logs := newFixtureLister(t, fixture, 2)
	ctx := context.Background()

	listing := lister.ListCommunities(ctx, lemmyFixtureHost, oldPosition(1))
	assert.Equal(t, []int{1, 2}, fixture.pagesRequested(lemmyFixtureHost, "Old"))
	assert.ElementsMatch(t, lemmyActorIDs(lemmyFixtureHost, 1, 100), listing.ActorIDs)
	require.NoError(t, listing.Err, "reaching the cap is not a failure")
	requirePosition(t, oldPosition(3), listing.Next)
	assert.True(t, listingLogMentions(t, logs, "INFO", lemmyFixtureHost), "the cap is logged at info")
	assert.Empty(t, listingLogRecords(t, logs, "WARN"))
	assert.Empty(t, listingLogRecords(t, logs, "ERROR"))

	listing = lister.ListCommunities(ctx, lemmyFixtureHost, listing.Next)
	assert.Equal(t, []int{1, 2, 3, 4}, fixture.pagesRequested(lemmyFixtureHost, "Old"))
	assert.ElementsMatch(t, lemmyActorIDs(lemmyFixtureHost, 101, 200), listing.ActorIDs)
	require.NoError(t, listing.Err)
	requirePosition(t, oldPosition(5), listing.Next)

	listing = lister.ListCommunities(ctx, lemmyFixtureHost, listing.Next)
	assert.Equal(t, []int{1, 2, 3, 4, 5}, fixture.pagesRequested(lemmyFixtureHost, "Old"))
	assert.ElementsMatch(t, lemmyActorIDs(lemmyFixtureHost, 201, 230), listing.ActorIDs)
	require.NoError(t, listing.Err)
	requirePosition(t, oldPosition(1), listing.Next)
}

// The boundary is the last result of the page as Lemmy served it, so a dropped
// last result still sets it.
func TestLemmyLister_DroppedLastResultStillSetsTheBoundary(t *testing.T) {
	fixture := newLemmyFixture(t)
	fixture.addCommunities(lemmyFixtureHost, 4999)
	fixture.add(lemmyFixtureHost, lemmyCommunity{name: "foreign", actorID: "https://other.example/c/foreign"})
	lister, _ := newFixtureLister(t, fixture, 0)

	listing := lister.ListCommunities(context.Background(), lemmyFixtureHost, oldPosition(100))

	assert.ElementsMatch(t, lemmyActorIDs(lemmyFixtureHost, 4951, 4999), listing.ActorIDs)
	require.NoError(t, listing.Err)
	want := newPosition(1, lemmyPublishedAt(5000))
	want.BoundaryID = 5000
	requirePosition(t, want, listing.Next)
}

func TestLemmyLister_WalksBothEndsOfTheList(t *testing.T) {
	for _, tc := range []struct {
		name             string
		count            int
		maxPages         int
		wantReads        int
		wantNewPages     int
		wantDistinct     int
		wantMissing      []int
		wantReachedLimit int
	}{
		{name: "4,999 never sends sort=New", count: 4999, wantReads: 1, wantDistinct: 4999},
		{name: "5,000 stops on sort=New page 1", count: 5000, wantReads: 2, wantNewPages: 1, wantDistinct: 5000},
		{name: "5,001 stops on sort=New page 1", count: 5001, wantReads: 2, wantNewPages: 1, wantDistinct: 5001},
		{name: "9,999 meets the boundary on sort=New page 100", count: 9999, wantReads: 2, wantNewPages: 100, wantDistinct: 9999},
		{name: "10,000 fills sort=New page 100", count: 10000, wantReads: 2, wantNewPages: 100, wantDistinct: 10000, wantReachedLimit: 1},
		{
			name: "10,001 loses the middle community", count: 10001, wantReads: 2, wantNewPages: 100,
			wantDistinct: 10000, wantMissing: []int{5001}, wantReachedLimit: 1,
		},
		{
			name: "10,001 at a cap of 30", count: 10001, maxPages: 30, wantReads: 8, wantNewPages: 100,
			wantDistinct: 10000, wantMissing: []int{5001}, wantReachedLimit: 1,
		},
		{
			// The third sort=New page, in a read of its own, holds the boundary.
			name: "the boundary survives a capped sort=New read", count: 5101, maxPages: 2,
			wantReads: 52, wantNewPages: 3, wantDistinct: 5101,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := newLemmyFixture(t) // A rejected request fails this subtest at cleanup.
			fixture.addCommunities(lemmyFixtureHost, tc.count)
			lister, logs := newFixtureLister(t, fixture, tc.maxPages)

			seen := map[string]struct{}{}
			reachedLimit := 0
			position := oldPosition(1)
			for read := range tc.wantReads {
				listing := lister.ListCommunities(context.Background(), lemmyFixtureHost, position)
				require.NoError(t, listing.Err, "read %d", read+1)
				if listing.ReachedLimit {
					reachedLimit++
				}
				for _, actorID := range listing.ActorIDs {
					seen[actorID] = struct{}{}
				}
				position = listing.Next
				if read+1 < tc.wantReads {
					require.NotEqual(t, oldPosition(1), position, "wrapped early, after read %d", read+1)
				}
			}
			requirePosition(t, oldPosition(1), position)

			oldPages := fixture.pagesRequested(lemmyFixtureHost, "Old")
			require.Len(t, oldPages, 100, "every sort=Old page is read once")
			assert.Equal(t, 1, oldPages[0])
			assert.Equal(t, 100, oldPages[99])
			newPages := fixture.pagesRequested(lemmyFixtureHost, "New")
			require.Len(t, newPages, tc.wantNewPages, "sort=New pages read")
			for index, page := range newPages {
				assert.Equal(t, index+1, page)
			}

			assert.Len(t, seen, tc.wantDistinct)
			for ordinal := 1; ordinal <= tc.count; ordinal++ {
				_, returned := seen[lemmyActorID(lemmyFixtureHost, ordinal)]
				require.Equal(t, !slices.Contains(tc.wantMissing, ordinal), returned, "community %d", ordinal)
			}

			assert.Equal(t, tc.wantReachedLimit, reachedLimit, "listings reporting the limit")
			assert.Empty(t, listingLogRecords(t, logs, "WARN"), "the sweep warns, when the host moves")
		})
	}
}

// TestLemmyLister_FlagsNSFWCommunities: the listing keeps each community's
// community.nsfw, keyed by actor id, so a host with skip_nsfw can leave the
// flagged ones out before any Group fetch.
func TestLemmyLister_FlagsNSFWCommunities(t *testing.T) {
	fixture := newLemmyFixture(t)
	fixture.add(lemmyFixtureHost, lemmyCommunity{name: "plain"})
	fixture.add(lemmyFixtureHost, lemmyCommunity{name: "flagged", nsfw: true})
	lister, _ := newFixtureLister(t, fixture, 0)

	listing := lister.ListCommunities(context.Background(), lemmyFixtureHost, oldPosition(1))

	require.NoError(t, listing.Err)
	assert.ElementsMatch(t, []string{"https://lemmy.world/c/plain", "https://lemmy.world/c/flagged"}, listing.ActorIDs)
	assert.True(t, listing.NSFW["https://lemmy.world/c/flagged"], "the nsfw:true community is flagged")
	assert.False(t, listing.NSFW["https://lemmy.world/c/plain"], "the nsfw:false community is not flagged")
}

// TestLemmyLister_ReachedLimitReportsTheIDGap: a listing that reaches the limit
// names the community ids strictly between the last result of sort=Old page 100
// and the last result of sort=New page 100. The fixture serves communities in
// published order, ordinal 1 first.
func TestLemmyLister_ReachedLimitReportsTheIDGap(t *testing.T) {
	sequential := func(count int) func(*lemmyFixture) {
		return func(fixture *lemmyFixture) { fixture.addCommunities(lemmyFixtureHost, count) }
	}
	for _, tc := range []struct {
		name           string
		setup          func(*lemmyFixture)
		maxPages       int
		wantBoundaryID int64
		wantReached    bool
		wantGapStart   int64
		wantGapEnd     int64
	}{
		{
			// sort=Old page 100 ends at id 5000, sort=New page 100 at id 5002.
			name: "10,001 sequential ids leave one id", setup: sequential(10001),
			wantBoundaryID: 5000, wantReached: true, wantGapStart: 5001, wantGapEnd: 5001,
		},
		{
			name: "10,001 at a cap of 30 keeps the boundary id across reads", setup: sequential(10001), maxPages: 30,
			wantBoundaryID: 5000, wantReached: true, wantGapStart: 5001, wantGapEnd: 5001,
		},
		{
			// The two ends are ids 5000 and 5001: nothing lies between them.
			name: "exactly 10,000 leave an empty range", setup: sequential(10000),
			wantBoundaryID: 5000, wantReached: true, wantGapStart: 5001, wantGapEnd: 5000,
		},
		{
			// Ordinals 5000, 5001 and 5002 hold ids 7000, 7005 and 7010.
			name: "sparse ids", setup: func(fixture *lemmyFixture) {
				fixture.addCommunities(lemmyFixtureHost, 4999)
				fixture.add(lemmyFixtureHost, lemmyCommunity{id: 7000})
				fixture.add(lemmyFixtureHost, lemmyCommunity{id: 7005})
				fixture.add(lemmyFixtureHost, lemmyCommunity{id: 7010})
				fixture.addCommunities(lemmyFixtureHost, 4999)
			},
			wantBoundaryID: 7000, wantReached: true, wantGapStart: 7001, wantGapEnd: 7009,
		},
		{
			// Ordinal n holds id 20000-n: sort=Old page 100 ends at id 15000 and
			// sort=New page 100 at id 14998.
			name: "ids falling with creation still give the ids between", setup: func(fixture *lemmyFixture) {
				for ordinal := int64(1); ordinal <= 10001; ordinal++ {
					fixture.add(lemmyFixtureHost, lemmyCommunity{id: 20000 - ordinal})
				}
			},
			wantBoundaryID: 15000, wantReached: true, wantGapStart: 14999, wantGapEnd: 14999,
		},
		{
			name: "9,999 meet on sort=New page 100 and report no gap", setup: sequential(9999),
			wantBoundaryID: 5000,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := newLemmyFixture(t)
			tc.setup(fixture)
			lister, _ := newFixtureLister(t, fixture, tc.maxPages)
			ctx := context.Background()

			listing := lister.ListCommunities(ctx, lemmyFixtureHost, oldPosition(100))
			require.NoError(t, listing.Err)
			want := newPosition(1, lemmyPublishedAt(5000))
			want.BoundaryID = tc.wantBoundaryID
			requirePosition(t, want, listing.Next)
			assert.Zero(t, listing.GapStartID, "the sort=Old read reports no gap")
			assert.Zero(t, listing.GapEndID, "the sort=Old read reports no gap")

			for range 10 {
				listing = lister.ListCommunities(ctx, lemmyFixtureHost, listing.Next)
				require.NoError(t, listing.Err)
				if listing.Next.Sort == "Old" && listing.Next.Page == 1 {
					break
				}
				assert.Equal(t, tc.wantBoundaryID, listing.Next.BoundaryID, "a capped sort=New read keeps the boundary id")
				assert.Zero(t, listing.GapStartID, "a read that has not reached the limit reports no gap")
				assert.Zero(t, listing.GapEndID, "a read that has not reached the limit reports no gap")
			}
			requirePosition(t, oldPosition(1), listing.Next)
			assert.Equal(t, tc.wantReached, listing.ReachedLimit)
			assert.Equal(t, tc.wantGapStart, listing.GapStartID, "gap start")
			assert.Equal(t, tc.wantGapEnd, listing.GapEndID, "gap end")
		})
	}
}

// pacingEvent is "<kind> <host><path>" for one limiter wait or request, then
// the post walk's page_cursor as "cursor=..." or the listing's "page=...".
func pacingEvent(kind, rawURL string) string {
	parsed, err := url.Parse(rawURL)
	if err != nil {
		return kind + " unparsed " + rawURL
	}
	event := kind + " " + parsed.Host + parsed.Path
	query := parsed.Query()
	switch {
	case strings.HasSuffix(parsed.Path, "/post/list"):
		event += " cursor=" + query.Get("page_cursor")
	case query.Has("page"):
		event += " page=" + query.Get("page")
	}
	return event
}

// pacingLimiter records each wait and refuses the one whose event is refuse.
type pacingLimiter struct {
	events *idWalkEvents
	refuse string
}

func (l *pacingLimiter) WaitForHost(ctx context.Context, rawURL string) error {
	event := pacingEvent("limit", rawURL)
	l.events.add(event)
	if l.refuse != "" && event == l.refuse {
		return fmt.Errorf("limiter refused %s", rawURL)
	}
	return ctx.Err()
}

// pacingTransport records each request as it leaves, then sends it on.
type pacingTransport struct {
	events *idWalkEvents
	next   http.RoundTripper
}

func (rt pacingTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	rt.events.add(pacingEvent("request", request.URL.String()))
	return rt.next.RoundTrip(request)
}

// TestLemmyLister_PacesEveryListingAndPostPage: every page of a community
// listing and of a post walk waits on the host's limiter before it is sent,
// one wait per request. A refused wait sends nothing and fails the read.
func TestLemmyLister_PacesEveryListingAndPostPage(t *testing.T) {
	const (
		listPage1 = "lemmy.world/api/v3/community/list page=1"
		listPage2 = "lemmy.world/api/v3/community/list page=2"
		postPage1 = "lemmy.world/api/v3/post/list cursor="
		postPage2 = "lemmy.world/api/v3/post/list cursor=P2"
	)
	for _, tc := range []struct {
		name string
		// posts walks the posts; otherwise the communities are listed.
		posts      bool
		refuse     string
		wantEvents []string
		wantErr    bool
	}{
		{
			name: "two listing pages",
			wantEvents: []string{
				"limit " + listPage1, "request " + listPage1,
				"limit " + listPage2, "request " + listPage2,
			},
		},
		{
			name: "a refused wait for listing page 2 sends no page 2", refuse: "limit " + listPage2,
			wantEvents: []string{"limit " + listPage1, "request " + listPage1, "limit " + listPage2},
			wantErr:    true,
		},
		{
			name: "two post pages", posts: true,
			wantEvents: []string{
				"limit " + postPage1, "request " + postPage1,
				"limit " + postPage2, "request " + postPage2,
			},
		},
		{
			name: "a refused wait for the first post page sends nothing", posts: true, refuse: "limit " + postPage1,
			wantEvents: []string{"limit " + postPage1},
			wantErr:    true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := newLemmyFixture(t)
			fixture.addCommunities(lemmyFixtureHost, 60)
			fixture.addPosts(lemmyFixtureHost, postedPosts(1, 3)...)
			events := &idWalkEvents{}
			lister, _ := newFixtureListerWith(t, fixture, LemmyListerOptions{
				Client:    &http.Client{Transport: pacingTransport{events: events, next: fixture.client().Transport}},
				Limiter:   &pacingLimiter{events: events, refuse: tc.refuse},
				PostLimit: 2,
			})

			var err error
			if tc.posts {
				err = lister.RecentPostCommunities(context.Background(), lemmyFixtureHost, PostMark{}).Err
			} else {
				err = lister.ListCommunities(context.Background(), lemmyFixtureHost, oldPosition(1)).Err
			}

			assert.Equal(t, tc.wantEvents, events.list())
			if tc.wantErr {
				assert.ErrorContains(t, err, "limiter refused")
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

// scriptedHop is one canned answer of redirectTransport.
type scriptedHop struct {
	status   int
	location string
	body     string
}

// redirectTransport answers each request by its host and path from hops, and
// 404 for anything else.
type redirectTransport map[string]scriptedHop

func (rt redirectTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	hop, found := rt[request.URL.Host+request.URL.Path]
	if !found {
		hop = scriptedHop{status: http.StatusNotFound, body: `{"error":"not_found"}`}
	}
	header := http.Header{"Content-Type": {"application/json"}}
	if hop.location != "" {
		header.Set("Location", hop.location)
	}
	return &http.Response{
		StatusCode: hop.status, Header: header, Request: request,
		Body: io.NopCloser(strings.NewReader(hop.body)),
	}, nil
}

// TestLemmyLister_PacesEachRedirectHop: a redirected listing page waits on the
// hop's own host before the hop is sent, on the same host or another one, and
// a refused hop wait sends no hop and fails the read.
func TestLemmyLister_PacesEachRedirectHop(t *testing.T) {
	const (
		first     = "lemmy.world/api/v3/community/list page=1"
		sameHop   = "lemmy.world/moved/community/list page=1"
		mirrorHop = "mirror.example/api/v3/community/list page=1"
	)
	emptyPage := scriptedHop{status: http.StatusOK, body: `{"communities":[]}`}
	for _, tc := range []struct {
		name       string
		location   string
		refuse     string
		wantEvents []string
		wantErr    bool
	}{
		{
			name: "a hop on the same host", location: "https://" + strings.Replace(sameHop, " ", "?", 1),
			wantEvents: []string{"limit " + first, "request " + first, "limit " + sameHop, "request " + sameHop},
		},
		{
			name: "a hop to another host", location: "https://" + strings.Replace(mirrorHop, " ", "?", 1),
			wantEvents: []string{"limit " + first, "request " + first, "limit " + mirrorHop, "request " + mirrorHop},
		},
		{
			name: "a refused hop wait sends no hop", location: "https://" + strings.Replace(mirrorHop, " ", "?", 1),
			refuse:     "limit " + mirrorHop,
			wantEvents: []string{"limit " + first, "request " + first, "limit " + mirrorHop},
			wantErr:    true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			events := &idWalkEvents{}
			transport := redirectTransport{
				"lemmy.world/api/v3/community/list":    {status: http.StatusFound, location: tc.location},
				"lemmy.world/moved/community/list":     emptyPage,
				"mirror.example/api/v3/community/list": emptyPage,
			}
			lister, _ := newListerOverClient(t, &http.Client{Transport: pacingTransport{events: events, next: transport}},
				LemmyListerOptions{Software: lemmy019Software, Limiter: &pacingLimiter{events: events, refuse: tc.refuse}})

			listing := lister.ListCommunities(context.Background(), lemmyFixtureHost, oldPosition(1))

			assert.Equal(t, tc.wantEvents, events.list())
			if tc.wantErr {
				assert.ErrorContains(t, listing.Err, "limiter refused")
			} else {
				assert.NoError(t, listing.Err)
			}
		})
	}
}
