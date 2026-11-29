package ingest

import (
	"context"
	stderrors "errors"
	"fmt"
	"net/http"
	"net/url"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// addIDWalkCommunities gives the fixture host ids 1 to 9, with 2 and 8 naming
// no community and one community of each kind the walk must leave out.
func addIDWalkCommunities(fixture *lemmyFixture) {
	fixture.add(lemmyFixtureHost, lemmyCommunity{id: 1, name: "alpha", title: "Alpha"})
	fixture.add(lemmyFixtureHost, lemmyCommunity{id: 3, name: "beta", title: "Beta", nsfw: true})
	// Its actor id is on the host, so only community.local leaves it out.
	fixture.add(lemmyFixtureHost, lemmyCommunity{id: 4, name: "elsewhere", remote: true})
	fixture.add(lemmyFixtureHost, lemmyCommunity{id: 5, name: "gone", deleted: true})
	fixture.add(lemmyFixtureHost, lemmyCommunity{id: 6, name: "taken-down", removed: true})
	fixture.add(lemmyFixtureHost, lemmyCommunity{id: 7, name: "misplaced", actorID: "https://other.example/c/misplaced"})
	fixture.add(lemmyFixtureHost, lemmyCommunity{id: 9, name: "gamma", title: "Gamma"})
}

var (
	foundAlpha = FoundCommunity{ActorID: "https://lemmy.world/c/alpha", Name: "alpha", Title: "Alpha"}
	foundBeta  = FoundCommunity{ActorID: "https://lemmy.world/c/beta", Name: "beta", Title: "Beta", NSFW: true}
	foundGamma = FoundCommunity{ActorID: "https://lemmy.world/c/gamma", Name: "gamma", Title: "Gamma"}
)

func TestLemmyLister_ReadCommunityIDsKeepsLocalLiveCommunities(t *testing.T) {
	for _, tc := range []struct {
		name      string
		setup     func(*lemmyFixture)
		from, end int64
		max       int
		wantIDs   []int64
		wantFound []FoundCommunity
		wantNext  int64
		wantDone  bool
	}{
		{
			name: "the whole range", setup: addIDWalkCommunities, from: 1, end: 9, max: 100,
			wantIDs:   []int64{1, 2, 3, 4, 5, 6, 7, 8, 9},
			wantFound: []FoundCommunity{foundAlpha, foundBeta, foundGamma}, wantNext: 10, wantDone: true,
		},
		{
			name: "stops at max ids", setup: addIDWalkCommunities, from: 1, end: 9, max: 4,
			wantIDs:   []int64{1, 2, 3, 4},
			wantFound: []FoundCommunity{foundAlpha, foundBeta}, wantNext: 5,
		},
		{
			name: "max ids that reach the end is done", setup: addIDWalkCommunities, from: 1, end: 9, max: 9,
			wantIDs:   []int64{1, 2, 3, 4, 5, 6, 7, 8, 9},
			wantFound: []FoundCommunity{foundAlpha, foundBeta, foundGamma}, wantNext: 10, wantDone: true,
		},
		{
			name: "resumes inside the range", setup: addIDWalkCommunities, from: 4, end: 9, max: 100,
			wantIDs:   []int64{4, 5, 6, 7, 8, 9},
			wantFound: []FoundCommunity{foundGamma}, wantNext: 10, wantDone: true,
		},
		{
			// The gap of 10,001 sequential communities.
			name: "a one-id range reads only that id",
			setup: func(fixture *lemmyFixture) {
				fixture.add(lemmyFixtureHost, lemmyCommunity{id: 5000, name: "old-end"})
				fixture.add(lemmyFixtureHost, lemmyCommunity{id: 5001, name: "middle", title: "Middle"})
				fixture.add(lemmyFixtureHost, lemmyCommunity{id: 5002, name: "new-end"})
			},
			from: 5001, end: 5001, max: 100,
			wantIDs: []int64{5001},
			wantFound: []FoundCommunity{
				{ActorID: "https://lemmy.world/c/middle", Name: "middle", Title: "Middle"},
			},
			wantNext: 5002, wantDone: true,
		},
		{
			// The gap of exactly 10,000 sequential communities.
			name: "an empty range is done with no request",
			setup: func(fixture *lemmyFixture) {
				fixture.add(lemmyFixtureHost, lemmyCommunity{id: 5000, name: "old-end"})
				fixture.add(lemmyFixtureHost, lemmyCommunity{id: 5001, name: "new-end"})
			},
			from: 5001, end: 5000, max: 100,
			wantNext: 5001, wantDone: true,
		},
		{
			name: "a sparse range reads both endpoints and nothing outside",
			setup: func(fixture *lemmyFixture) {
				fixture.add(lemmyFixtureHost, lemmyCommunity{id: 7000, name: "old-end"})
				fixture.add(lemmyFixtureHost, lemmyCommunity{id: 7001, name: "first", title: "First"})
				fixture.add(lemmyFixtureHost, lemmyCommunity{id: 7009, name: "last", title: "Last"})
				fixture.add(lemmyFixtureHost, lemmyCommunity{id: 7010, name: "new-end"})
			},
			from: 7001, end: 7009, max: 100,
			wantIDs: []int64{7001, 7002, 7003, 7004, 7005, 7006, 7007, 7008, 7009},
			wantFound: []FoundCommunity{
				{ActorID: "https://lemmy.world/c/first", Name: "first", Title: "First"},
				{ActorID: "https://lemmy.world/c/last", Name: "last", Title: "Last"},
			},
			wantNext: 7010, wantDone: true,
		},
		{
			// The listing never returns a hidden community, so the walk must not
			// either.
			name: "a hidden community is left out",
			setup: func(fixture *lemmyFixture) {
				fixture.add(lemmyFixtureHost, lemmyCommunity{id: 1, name: "alpha", title: "Alpha"})
				fixture.add(lemmyFixtureHost, lemmyCommunity{id: 2, name: "tucked-away", title: "Tucked Away", hidden: true})
				fixture.add(lemmyFixtureHost, lemmyCommunity{id: 3, name: "gamma", title: "Gamma"})
			},
			from: 1, end: 3, max: 100,
			wantIDs:   []int64{1, 2, 3},
			wantFound: []FoundCommunity{foundAlpha, foundGamma}, wantNext: 4, wantDone: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := newLemmyFixture(t)
			tc.setup(fixture)
			lister, _ := newFixtureLister(t, fixture, 0)

			walk := lister.ReadCommunityIDs(context.Background(), lemmyFixtureHost, tc.from, tc.end, tc.max)

			require.NoError(t, walk.Err)
			assert.Equal(t, tc.wantIDs, fixture.idsRequested(lemmyFixtureHost), "ids read, in order")
			assert.Equal(t, tc.wantFound, walk.Found)
			assert.Equal(t, tc.wantNext, walk.Next, "next id")
			assert.Equal(t, tc.wantDone, walk.Done, "done")
		})
	}
}

func TestLemmyLister_ReadCommunityIDsSendsAnAnonymousReadByID(t *testing.T) {
	fixture := newLemmyFixture(t)
	fixture.add(lemmyFixtureHost, lemmyCommunity{id: 41})
	lister, _ := newFixtureLister(t, fixture, 0)

	walk := lister.ReadCommunityIDs(context.Background(), lemmyFixtureHost, 41, 42, 100)

	require.NoError(t, walk.Err)
	assert.Equal(t, []lemmyListRequest{
		{host: lemmyFixtureHost, scheme: "https", query: url.Values{"id": {"41"}}, userAgent: listingUserAgent, status: http.StatusOK},
		{host: lemmyFixtureHost, scheme: "https", query: url.Values{"id": {"42"}}, userAgent: listingUserAgent, status: http.StatusBadRequest},
	}, fixture.recordedIDs())
}

// TestLemmyLister_ReadCommunityIDsStopsAtAFailedID: anything but a community or
// couldnt_find_community stops the walk at that id, so the next sweep retries
// it, and keeps what came before.
func TestLemmyLister_ReadCommunityIDsStopsAtAFailedID(t *testing.T) {
	failWith := func(status int) func(*lemmyFixture) {
		return func(fixture *lemmyFixture) { fixture.failID(lemmyFixtureHost, 3, status) }
	}
	serveBody := func(body string) func(*lemmyFixture) {
		return func(fixture *lemmyFixture) { fixture.serveIDBody(lemmyFixtureHost, 3, body) }
	}
	for _, tc := range []struct {
		name   string
		inject func(*lemmyFixture)
	}{
		{"429", failWith(http.StatusTooManyRequests)},
		{"500", failWith(http.StatusInternalServerError)},
		{"400 that is not couldnt_find_community", failWith(http.StatusBadRequest)},
		{"200 with a null community_view", serveBody(`{"community_view":null,"moderators":[],"discussion_languages":[]}`)},
		{"200 with no community_view", serveBody(`{"moderators":[],"discussion_languages":[]}`)},
		{"200 that does not decode", serveBody(`<html>bad gateway</html>`)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := newLemmyFixture(t)
			addIDWalkCommunities(fixture)
			tc.inject(fixture)
			lister, _ := newFixtureLister(t, fixture, 0)

			walk := lister.ReadCommunityIDs(context.Background(), lemmyFixtureHost, 1, 9, 100)

			assert.Error(t, walk.Err)
			assert.Equal(t, int64(3), walk.Next, "the failed id is read again next sweep")
			assert.False(t, walk.Done)
			assert.Equal(t, []FoundCommunity{foundAlpha}, walk.Found, "communities before the failure are kept")
			assert.Equal(t, []int64{1, 2, 3}, fixture.idsRequested(lemmyFixtureHost), "no id after the failure is read")
		})
	}
}

// idWalkEvents is the order of spacing waits, limiter waits and requests.
type idWalkEvents struct {
	mutex  sync.Mutex
	events []string
}

func (e *idWalkEvents) add(event string) {
	e.mutex.Lock()
	defer e.mutex.Unlock()
	e.events = append(e.events, event)
}

func (e *idWalkEvents) list() []string {
	e.mutex.Lock()
	defer e.mutex.Unlock()
	return append([]string(nil), e.events...)
}

// eventName is "<kind> <host> <id>" for a URL of a by-id read.
func eventName(kind, rawURL string) string {
	parsed, err := url.Parse(rawURL)
	if err != nil {
		return kind + " unparsed " + rawURL
	}
	return kind + " " + parsed.Hostname() + " " + parsed.Query().Get("id")
}

// recordingLimiter records each wait, and refuses the one for refuseID.
type recordingLimiter struct {
	events   *idWalkEvents
	refuseID string
}

func (l *recordingLimiter) WaitForHost(ctx context.Context, rawURL string) error {
	l.events.add(eventName("limit", rawURL))
	if parsed, err := url.Parse(rawURL); err == nil && l.refuseID != "" && parsed.Query().Get("id") == l.refuseID {
		return stderrors.New("limiter refused")
	}
	return ctx.Err()
}

// recordingTransport records each request, then sends it to the fixture.
type recordingTransport struct {
	events *idWalkEvents
	next   http.RoundTripper
}

func (rt recordingTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	rt.events.add(eventName("request", request.URL.String()))
	return rt.next.RoundTrip(request)
}

// TestLemmyLister_ReadCommunityIDsPacesEachRequest: before each id the walk
// waits out the spacing, then the host's limiter, then sends.
func TestLemmyLister_ReadCommunityIDsPacesEachRequest(t *testing.T) {
	community := func(ordinal int) FoundCommunity {
		name := lemmyCommunityName(ordinal)
		return FoundCommunity{ActorID: lemmyActorID(lemmyFixtureHost, ordinal), Name: name, Title: name}
	}
	for _, tc := range []struct {
		name string
		// spacing is IDWalkSpacing; zero takes the default.
		spacing time.Duration
		// refuseID makes the limiter refuse that id.
		refuseID string
		// cancelAtWait cancels the walk's context inside that spacing wait,
		// counting from 1.
		cancelAtWait int
		wantEvents   []string
		wantFound    []FoundCommunity
		wantNext     int64
		wantDone     bool
		wantCanceled bool
	}{
		{
			name: "spacing, then limiter, then request", spacing: 250 * time.Millisecond,
			wantEvents: []string{
				"wait 250ms", "limit lemmy.world 1", "request lemmy.world 1",
				"wait 250ms", "limit lemmy.world 2", "request lemmy.world 2",
				"wait 250ms", "limit lemmy.world 3", "request lemmy.world 3",
			},
			wantFound: []FoundCommunity{community(1), community(2), community(3)}, wantNext: 4, wantDone: true,
		},
		{
			name: "zero spacing takes one second",
			wantEvents: []string{
				"wait 1s", "limit lemmy.world 1", "request lemmy.world 1",
				"wait 1s", "limit lemmy.world 2", "request lemmy.world 2",
				"wait 1s", "limit lemmy.world 3", "request lemmy.world 3",
			},
			wantFound: []FoundCommunity{community(1), community(2), community(3)}, wantNext: 4, wantDone: true,
		},
		{
			name: "a refused limiter wait sends no request", spacing: 250 * time.Millisecond, refuseID: "2",
			wantEvents: []string{
				"wait 250ms", "limit lemmy.world 1", "request lemmy.world 1",
				"wait 250ms", "limit lemmy.world 2",
			},
			wantFound: []FoundCommunity{community(1)}, wantNext: 2,
		},
		{
			name: "a context canceled during the spacing stops the walk", spacing: 250 * time.Millisecond, cancelAtWait: 2,
			wantEvents: []string{
				"wait 250ms", "limit lemmy.world 1", "request lemmy.world 1",
				"wait 250ms",
			},
			wantFound: []FoundCommunity{community(1)}, wantNext: 2, wantCanceled: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := newLemmyFixture(t)
			fixture.addCommunities(lemmyFixtureHost, 3)
			events := &idWalkEvents{}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			waits := 0
			lister, _ := newFixtureListerWith(t, fixture, LemmyListerOptions{
				Client:        &http.Client{Transport: recordingTransport{events: events, next: fixture.client().Transport}},
				Limiter:       &recordingLimiter{events: events, refuseID: tc.refuseID},
				IDWalkSpacing: tc.spacing,
				IDWalkWait: func(waitCtx context.Context, d time.Duration) error {
					events.add(fmt.Sprintf("wait %s", d))
					waits++
					if waits == tc.cancelAtWait {
						cancel()
					}
					return waitCtx.Err()
				},
			})

			walk := lister.ReadCommunityIDs(ctx, lemmyFixtureHost, 1, 3, 100)

			assert.Equal(t, tc.wantEvents, events.list())
			assert.Equal(t, tc.wantFound, walk.Found)
			assert.Equal(t, tc.wantNext, walk.Next, "next id")
			assert.Equal(t, tc.wantDone, walk.Done, "done")
			if tc.wantDone {
				assert.NoError(t, walk.Err)
			} else {
				assert.Error(t, walk.Err)
			}
			if tc.wantCanceled {
				assert.ErrorIs(t, walk.Err, context.Canceled)
			}
		})
	}
}
