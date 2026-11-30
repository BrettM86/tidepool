package nodeinfo_test

import (
	"context"
	"database/sql"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/nodeinfo"
	"tidepool/internal/store"
	"tidepool/internal/testutil"
)

func TestCacheSoftwareDiscoversAndStoresUnknownHost(t *testing.T) {
	database := testutil.DB(t)

	tests := []struct {
		name    string
		host    string
		rel     string
		docPath string
		version string
		rawName string
		want    string
	}{
		{name: "2.0 Lemmy", host: "lemmy.test", rel: rel20, docPath: "/nodeinfo/2.0", version: "2.0", rawName: `"Lemmy"`, want: "lemmy"},
		{name: "2.1 mbin", host: "mbin.test", rel: rel21, docPath: "/nodeinfo/2.1", version: "2.1", rawName: `"mbin"`, want: "mbin"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			testutil.Truncate(t, database, "instances")
			instance := newFixtureInstance(t, map[string]fixtureDocument{
				"/.well-known/nodeinfo": {body: wellKnown([2]string{tt.rel, "https://" + tt.host + tt.docPath})},
				tt.docPath:              {body: nodeinfoDoc(tt.version, tt.rawName)},
			})
			fetcher, err := nodeinfo.NewFetcher(instance.testClient(), testUserAgent)
			require.NoError(t, err)
			cache, err := nodeinfo.NewCache(nodeinfo.CacheOptions{
				Fetcher: fetcher,
				Store:   store.NewInstances(database),
			})
			require.NoError(t, err)

			// Postgres stores microseconds; widen the window to that grain.
			start := time.Now().Truncate(time.Microsecond)
			got := cache.Software(context.Background(), "https", tt.host)
			end := time.Now().Truncate(time.Microsecond).Add(time.Microsecond)

			assert.Equal(t, tt.want, got)

			var softwareName sql.NullString
			var fetchedAt time.Time
			err = database.QueryRowContext(context.Background(),
				`SELECT software_name, fetched_at FROM instances WHERE host = $1`, tt.host).
				Scan(&softwareName, &fetchedAt)
			require.NoError(t, err, "instances row for %s", tt.host)
			assert.Equal(t, sql.NullString{String: tt.want, Valid: true}, softwareName)
			assert.WithinRange(t, fetchedAt, start, end)
		})
	}
}

// blockingInstances is a store.Instances whose Get calls after the first
// unblocked ones hang until release closes: a stuck Postgres read. They
// give up when their context ends, as the driver does, unless ignoreContext
// is set (a read stuck past cancellation). Records succeed without storing
// anything.
type blockingInstances struct {
	stale         *store.Instance // returned by the unblocked Get calls
	unblocked     int             // how many Get calls return stale before hanging
	ignoreContext bool
	release       <-chan struct{}

	mu    sync.Mutex
	calls int
}

func (b *blockingInstances) Get(ctx context.Context, _ string) (*store.Instance, error) {
	b.mu.Lock()
	b.calls++
	call := b.calls
	b.mu.Unlock()
	if call <= b.unblocked {
		copied := *b.stale
		return &copied, nil
	}
	if b.ignoreContext {
		<-b.release
		return nil, context.Canceled
	}
	select {
	case <-b.release:
		return nil, context.Canceled
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (b *blockingInstances) RecordSoftware(context.Context, string, string, string, string, time.Time) error {
	return nil
}

func (b *blockingInstances) RecordFetchFailure(context.Context, string, time.Time) error {
	return nil
}

// TestCacheSoftwareBoundedByDeadlineWhenStoreHangs: a caller whose context
// has no deadline returns within the discovery deadline even when the
// store read hangs, with the last name it knows.
func TestCacheSoftwareBoundedByDeadlineWhenStoreHangs(t *testing.T) {
	const (
		host     = "lemmy.test"
		deadline = 200 * time.Millisecond
		// slack covers timer and scheduling latency; the unbounded cycle
		// never returns, and the old worst case was the deadline plus 5s.
		slack = 250 * time.Millisecond
	)
	stale := &store.Instance{Host: host, SoftwareName: "lemmy", FetchedAt: time.Now().Add(-25 * time.Hour)}

	tests := []struct {
		name          string
		unblocked     int
		ignoreContext bool
		want          string
	}{
		{name: "the shared cycle's re-read hangs past cancellation: the stale name is returned", unblocked: 1, ignoreContext: true, want: "lemmy"},
		{name: "the shared cycle's re-read hangs: the stale name is returned", unblocked: 1, want: "lemmy"},
		{name: "the caller's first read hangs: no name is returned", unblocked: 0, want: ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			release := make(chan struct{})
			t.Cleanup(func() { close(release) })
			instance := newFixtureInstance(t, map[string]fixtureDocument{})
			fetcher, err := nodeinfo.NewFetcher(instance.testClient(), testUserAgent)
			require.NoError(t, err)
			cache, err := nodeinfo.NewCache(nodeinfo.CacheOptions{
				Fetcher:           fetcher,
				Store:             &blockingInstances{stale: stale, unblocked: tt.unblocked, ignoreContext: tt.ignoreContext, release: release},
				DiscoveryDeadline: deadline,
			})
			require.NoError(t, err)

			returned := make(chan string, 1)
			start := time.Now()
			go func() { returned <- cache.Software(context.Background(), "https", host) }()

			select {
			case got := <-returned:
				elapsed := time.Since(start)
				assert.Equal(t, tt.want, got)
				assert.LessOrEqual(t, elapsed, deadline+slack)
			case <-time.After(deadline + 5*time.Second):
				t.Fatalf("Software did not return within %s of a %s deadline", deadline+5*time.Second, deadline)
			}
		})
	}
}

const pylovaHost = "pylova.test"

// pylovaInstance serves the PyLova 0.3.0 nodeinfo fixtures: the well-known
// listing names the 2.0 document first, then the 2.1 document.
func pylovaInstance(t *testing.T) *fixtureInstance {
	t.Helper()
	read := func(name string) string {
		body, err := os.ReadFile(filepath.Join("..", "ap", "testdata", "pylova-0.3.0", name))
		require.NoError(t, err)
		return string(body)
	}
	return newFixtureInstance(t, map[string]fixtureDocument{
		"/.well-known/nodeinfo": {body: read("nodeinfo_wellknown.json")},
		"/nodeinfo/2.0":         {body: read("nodeinfo_2_0.json")},
		"/nodeinfo/2.1":         {body: read("nodeinfo_2_1.json")},
	})
}

func newTestCache(t *testing.T, instance *fixtureInstance, database *sql.DB) *nodeinfo.Cache {
	t.Helper()
	fetcher, err := nodeinfo.NewFetcher(instance.testClient(), testUserAgent)
	require.NoError(t, err)
	cache, err := nodeinfo.NewCache(nodeinfo.CacheOptions{Fetcher: fetcher, Store: store.NewInstances(database)})
	require.NoError(t, err)
	return cache
}

// requestPaths lists the paths of the requests instance has received.
func requestPaths(instance *fixtureInstance) []string {
	paths := []string{}
	for _, r := range instance.requests() {
		paths = append(paths, r.Path)
	}
	return paths
}

// insertLegacyRow stores a fresh row as it stood before migration 081: a
// software name and a fetch time, no platform.
func insertLegacyRow(t *testing.T, database *sql.DB, host, softwareName string) {
	t.Helper()
	_, err := database.ExecContext(context.Background(),
		`INSERT INTO instances (host, software_name, fetched_at) VALUES ($1, $2, now())`, host, softwareName)
	require.NoError(t, err)
}

// TestCachePlatformStoredByDiscovery: one discovery cycle stores both the
// raw software name and the platform label, so a second cache over the
// same store answers the label without asking the instance again.
func TestCachePlatformStoredByDiscovery(t *testing.T) {
	database := testutil.DB(t)
	testutil.Truncate(t, database, "instances")
	instance := pylovaInstance(t)
	ctx := context.Background()

	assert.Equal(t, "piefed", newTestCache(t, instance, database).Software(ctx, "https", pylovaHost))
	requestsAfterDiscovery := requestPaths(instance)

	assert.Equal(t, "pylova", newTestCache(t, instance, database).Platform(ctx, "https", pylovaHost))
	assert.Equal(t, requestsAfterDiscovery, requestPaths(instance), "a fresh row answers the platform without a nodeinfo request")

	stored, err := store.NewInstances(database).Get(ctx, pylovaHost)
	require.NoError(t, err)
	assert.Equal(t, "piefed", stored.SoftwareName)
	require.NotNil(t, stored.Platform)
	assert.Equal(t, "pylova", *stored.Platform)
}

// TestCacheRediscoversRowWithoutPlatform: a fresh row from before migration
// 078 has no platform recorded, so Platform and Software both rediscover it.
func TestCacheRediscoversRowWithoutPlatform(t *testing.T) {
	database := testutil.DB(t)
	ctx := context.Background()

	t.Run("Platform", func(t *testing.T) {
		testutil.Truncate(t, database, "instances")
		insertLegacyRow(t, database, pylovaHost, "piefed")
		instance := pylovaInstance(t)

		assert.Equal(t, "pylova", newTestCache(t, instance, database).Platform(ctx, "https", pylovaHost))
	})

	t.Run("Software", func(t *testing.T) {
		testutil.Truncate(t, database, "instances")
		insertLegacyRow(t, database, pylovaHost, "piefed")
		instance := pylovaInstance(t)

		assert.Equal(t, "piefed", newTestCache(t, instance, database).Software(ctx, "https", pylovaHost))
		assert.Equal(t, []string{"/.well-known/nodeinfo", "/nodeinfo/2.1"}, requestPaths(instance),
			"a row without a platform is rediscovered once")
	})
}

// TestCachePlatformFailedRediscovery: a failed rediscovery keeps the last
// known label, as Software keeps the last known name, and the failure is
// cached, so the next Platform call asks nothing. A host with no label ever
// recorded answers none.
func TestCachePlatformFailedRediscovery(t *testing.T) {
	database := testutil.DB(t)
	ctx := context.Background()
	instances := store.NewInstances(database)
	failingInstance := func(t *testing.T) *fixtureInstance {
		return newFixtureInstance(t, map[string]fixtureDocument{
			"/.well-known/nodeinfo": {status: http.StatusInternalServerError, body: `{}`},
		})
	}

	t.Run("stale row keeps its label", func(t *testing.T) {
		testutil.Truncate(t, database, "instances")
		staleAt := time.Now().Add(-25 * time.Hour)
		require.NoError(t, instances.RecordSoftware(ctx, pylovaHost, "piefed", "pylova", "", staleAt))
		instance := failingInstance(t)
		cache := newTestCache(t, instance, database)

		assert.Equal(t, "pylova", cache.Platform(ctx, "https", pylovaHost))
		assert.Equal(t, []string{"/.well-known/nodeinfo"}, requestPaths(instance), "a stale row is rediscovered")

		assert.Equal(t, "piefed", cache.Software(ctx, "https", pylovaHost))
		assert.Equal(t, "pylova", cache.Platform(ctx, "https", pylovaHost))
		assert.Equal(t, []string{"/.well-known/nodeinfo"}, requestPaths(instance), "the cached failure is not retried")

		stored, err := instances.Get(ctx, pylovaHost)
		require.NoError(t, err)
		assert.Equal(t, "piefed", stored.SoftwareName)
		require.NotNil(t, stored.Platform)
		assert.Equal(t, "pylova", *stored.Platform)
		assert.True(t, stored.FetchedAt.After(staleAt.Add(time.Hour)),
			"the failure advances fetched_at: got %v, stale at %v", stored.FetchedAt, staleAt)
	})

	t.Run("legacy row without a label answers none", func(t *testing.T) {
		testutil.Truncate(t, database, "instances")
		insertLegacyRow(t, database, pylovaHost, "piefed")
		instance := failingInstance(t)
		cache := newTestCache(t, instance, database)

		assert.Equal(t, "", cache.Platform(ctx, "https", pylovaHost))
		assert.Equal(t, []string{"/.well-known/nodeinfo"}, requestPaths(instance), "a row without a platform is rediscovered")

		stored, err := instances.Get(ctx, pylovaHost)
		require.NoError(t, err)
		require.NotNil(t, stored.Platform, "the failure records an empty platform")
		assert.Equal(t, "", *stored.Platform)

		assert.Equal(t, "", cache.Platform(ctx, "https", pylovaHost))
		assert.Equal(t, []string{"/.well-known/nodeinfo"}, requestPaths(instance), "the cached failure is not retried")
	})
}
