package hostedcommunities_test

import (
	"database/sql"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/groupcache"
	"tidepool/internal/hostedcommunities"
)

// TestRefreshSubscriberCounts_ClockAndFailure (I2): a minted Group's
// followers count is re-read from Coves only once the refresh interval has
// passed; a due refresh stores the new count and its fetch time and serves it
// as an integer on a Collection; a failed read keeps both and is counted.
func TestRefreshSubscriberCounts_ClockAndFailure(t *testing.T) {
	database := hostedTestDB(t)
	svc, _ := newPersonasService(t, database)
	appView := newFakeAppView(t, [][]*fakeCommunity{{{
		DID: communityA, Handle: "c-tech.coves.social", Name: "tech",
		HostedBy: instanceDID, ListVisibility: "public", GetVisibility: "public", SubscriberCount: 3,
		Roster: []fakeRole{{Subject: alice, Role: "owner", CreatedAt: "2026-11-01T00:00:00Z"}},
	}}})
	t0 := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	clock := &manualClock{now: t0}
	reconciler := newReconciler(t, hostedcommunities.Options{
		DB:              database,
		AppViewURL:      appView.URL(),
		Personas:        svc,
		Resolver:        fakeResolver{alice: "alice.coves.social"},
		RefreshInterval: 5 * time.Minute,
		Now:             clock.Now,
	})
	ctx := t.Context()
	require.NoError(t, reconciler.Reconcile(ctx))
	appView.setSubscriberCount(communityA, 5)

	fetchedAt := func() time.Time {
		t.Helper()
		var at time.Time
		require.NoError(t, database.QueryRowContext(ctx,
			`SELECT subscriber_count_fetched_at FROM hosted_communities WHERE did = $1`, communityA).Scan(&at))
		return at.UTC()
	}

	t.Run("before the interval the count is not refreshed", func(t *testing.T) {
		clock.Set(t0.Add(time.Minute))
		_ = reconciler.RefreshSubscriberCounts(ctx)
		assert.Equal(t, json.Number("3"), followersOf(t, svc, communityA)["totalItems"])
	})

	due := t0.Add(6 * time.Minute)
	t.Run("a due refresh stores and serves the new count", func(t *testing.T) {
		clock.Set(due)
		require.NoError(t, reconciler.RefreshSubscriberCounts(ctx))
		followers := followersOf(t, svc, communityA)
		assert.Equal(t, "Collection", followers["type"])
		assert.Equal(t, json.Number("5"), followers["totalItems"], "totalItems is the JSON integer 5")
		assert.Equal(t, []any{}, followers["items"], "items is present and an empty array")
		assert.NotContains(t, followers, "orderedItems")
		assert.Equal(t, due, fetchedAt(), "the fetch time is the refresh's clock")
	})

	t.Run("a failed read keeps the count and fetch time and is counted", func(t *testing.T) {
		appView.setFailGet(true)
		baseline := hostedcommunities.SubscriberRefreshFailures()
		clock.Set(t0.Add(12 * time.Minute))
		_ = reconciler.RefreshSubscriberCounts(ctx)
		assert.Equal(t, json.Number("5"), followersOf(t, svc, communityA)["totalItems"])
		assert.Equal(t, due, fetchedAt(), "a failed read leaves the fetch time")
		assert.Equal(t, baseline+1, hostedcommunities.SubscriberRefreshFailures(), "one failed read is counted once")
	})
}

// oneCommunityReconciler reconciles community A (owner alice, three
// subscribers) at t0 with a five-minute refresh interval.
func oneCommunityReconciler(t *testing.T, shape countShape) (*hostedcommunities.Reconciler, *fakeAppView, *manualClock, http.Handler, *sql.DB) {
	t.Helper()
	return oneCommunityCachedReconciler(t, shape, nil)
}

// oneCommunityCachedReconciler is oneCommunityReconciler whose personas
// service and reconciler share cache (nil: no cache).
func oneCommunityCachedReconciler(t *testing.T, shape countShape, cache *groupcache.Cache) (*hostedcommunities.Reconciler, *fakeAppView, *manualClock, http.Handler, *sql.DB) {
	t.Helper()
	database := hostedTestDB(t)
	svc, _ := newCachedPersonasService(t, database, cache)
	appView := newFakeAppView(t, [][]*fakeCommunity{{{
		DID: communityA, Handle: "c-tech.coves.social", Name: "tech",
		HostedBy: instanceDID, ListVisibility: "public", GetVisibility: "public", SubscriberCount: 3,
		CountShape: shape,
		Roster:     []fakeRole{{Subject: alice, Role: "owner", CreatedAt: "2026-11-01T00:00:00Z"}},
	}}})
	clock := &manualClock{now: refreshT0}
	reconciler := newReconciler(t, hostedcommunities.Options{
		DB:              database,
		AppViewURL:      appView.URL(),
		Personas:        svc,
		Resolver:        fakeResolver{alice: "alice.coves.social"},
		RefreshInterval: 5 * time.Minute,
		Now:             clock.Now,
		GroupCache:      cache,
	})
	return reconciler, appView, clock, svc, database
}

var refreshT0 = time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)

func subscriberCountFetchedAt(t *testing.T, database *sql.DB, did string) time.Time {
	t.Helper()
	var at time.Time
	require.NoError(t, database.QueryRowContext(t.Context(),
		`SELECT subscriber_count_fetched_at FROM hosted_communities WHERE did = $1`, did).Scan(&at))
	return at.UTC()
}

// TestReconcile_ReadsTheLexiconNestedSubscriberCount: a community.get that
// carries the count as the lexicon's stats.subscriberCount is read too.
func TestReconcile_ReadsTheLexiconNestedSubscriberCount(t *testing.T) {
	reconciler, _, _, svc, _ := oneCommunityReconciler(t, countNested)
	require.NoError(t, reconciler.Reconcile(t.Context()))
	assert.Equal(t, json.Number("3"), followersOf(t, svc, communityA)["totalItems"])
}

// TestReconcile_MissingSubscriberCountPublishesNothing: a community.get with
// no subscriber count is a failed read for that community, not a count of 0.
func TestReconcile_MissingSubscriberCountPublishesNothing(t *testing.T) {
	reconciler, _, _, svc, database := oneCommunityReconciler(t, countMissing)
	require.Error(t, reconciler.Reconcile(t.Context()))
	var rows int
	require.NoError(t, database.QueryRowContext(t.Context(),
		`SELECT count(*) FROM hosted_communities WHERE did = $1`, communityA).Scan(&rows))
	assert.Zero(t, rows, "no hosted row for a community whose count could not be read")
	rec := serveOnUserOrigin(svc, http.MethodGet, "/ap/actor/"+communityA)
	assert.Equal(t, http.StatusNotFound, rec.Code, "no Group is served")
}

// TestRefreshSubscriberCounts_MissingCountIsAFailure: a refresh whose
// community.get carries no subscriber count keeps the last value and fetch
// time and is counted as a failed read.
func TestRefreshSubscriberCounts_MissingCountIsAFailure(t *testing.T) {
	reconciler, appView, clock, svc, database := oneCommunityReconciler(t, countTopLevel)
	ctx := t.Context()
	require.NoError(t, reconciler.Reconcile(ctx))
	appView.setSubscriberCount(communityA, 5)
	appView.setCountShape(communityA, countMissing)

	baseline := hostedcommunities.SubscriberRefreshFailures()
	clock.Set(refreshT0.Add(6 * time.Minute))
	require.Error(t, reconciler.RefreshSubscriberCounts(ctx))
	assert.Equal(t, json.Number("3"), followersOf(t, svc, communityA)["totalItems"], "the last count is kept")
	assert.Equal(t, refreshT0, subscriberCountFetchedAt(t, database, communityA), "the fetch time is kept")
	assert.Equal(t, baseline+1, hostedcommunities.SubscriberRefreshFailures(), "the missing count is counted once")
}

// TestRefreshSubscriberCounts_ATickOneIntervalLaterRefreshes: the refresh
// loop ticks every interval, and a count stored a little after the previous
// tick fired is still due at the next one, so the count refreshes every
// interval rather than every other.
func TestRefreshSubscriberCounts_ATickOneIntervalLaterRefreshes(t *testing.T) {
	reconciler, appView, clock, svc, database := oneCommunityReconciler(t, countTopLevel)
	ctx := t.Context()
	require.NoError(t, reconciler.Reconcile(ctx))
	appView.setSubscriberCount(communityA, 5)

	nextTick := refreshT0.Add(5*time.Minute - 5*time.Second)
	clock.Set(nextTick)
	require.NoError(t, reconciler.RefreshSubscriberCounts(ctx))
	assert.Equal(t, json.Number("5"), followersOf(t, svc, communityA)["totalItems"])
	assert.Equal(t, nextTick, subscriberCountFetchedAt(t, database, communityA))
}
