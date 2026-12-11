package personas

import (
	"context"
	"database/sql"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/db"
	"tidepool/internal/groupcache"
	"tidepool/internal/identity"
	"tidepool/internal/testutil"
)

// newCachedGroupService builds a switched-on Service with a Group cache on
// its own connection pool to the test database, so closing that pool cuts
// the service off from the store while the shared pool stays usable.
func newCachedGroupService(t *testing.T) (*Service, *groupcache.Cache, *sql.DB) {
	t.Helper()
	ownPool, err := db.Open(t.Context(), testutil.DatabaseURL(t))
	require.NoError(t, err)
	t.Cleanup(func() { _ = ownPool.Close() })
	custodian, err := identity.NewCustodian(testKEK)
	require.NoError(t, err)
	cache := groupcache.New(groupcache.Options{})
	svc, err := New(Options{
		DB:                        ownPool,
		Custodian:                 custodian,
		UserOrigin:                userOrigin,
		NativeCommunityFederation: true,
		GroupCache:                cache,
	})
	require.NoError(t, err)
	return svc, cache, ownPool
}

// TestServeGroupActor_CacheServesWithoutStore: once a Group's actor document
// and its followers, outbox and moderators collections were served, each is
// served again with the same body after the service's pool is closed. A
// Person actor and an unknown DID are not cached: with the pool closed
// neither answers 200.
func TestServeGroupActor_CacheServesWithoutStore(t *testing.T) {
	database := personasTestDB(t)
	group := insertFederatingTestGroup(t, database, "tech")
	_, err := database.ExecContext(t.Context(),
		`UPDATE hosted_communities SET description = 'Cached description' WHERE did = $1`, group.DID)
	require.NoError(t, err)

	plain, _ := newTestService(t, database)
	person := mintTestActor(t, plain, testHandle)
	unknownDID := testDID(t)

	svc, _, ownPool := newCachedGroupService(t)
	accept := http.Header{"Accept": {"application/activity+json"}}
	groupPaths := []string{
		actorPath(group.DID),
		actorPath(group.DID) + "/followers",
		actorPath(group.DID) + "/outbox",
		actorPath(group.DID) + "/moderators",
	}

	warmBodies := map[string]string{}
	for _, path := range groupPaths {
		rec := serveOnUserOrigin(svc, http.MethodGet, path, accept)
		require.Equal(t, http.StatusOK, rec.Code, "warm %s; body: %s", path, rec.Body.String())
		warmBodies[path] = rec.Body.String()
	}
	rec := serveOnUserOrigin(svc, http.MethodGet, actorPath(person.DID), accept)
	require.Equal(t, http.StatusOK, rec.Code, "warm Person; body: %s", rec.Body.String())
	rec = serveOnUserOrigin(svc, http.MethodGet, actorPath(unknownDID), accept)
	require.Equal(t, http.StatusNotFound, rec.Code, "warm unknown DID; body: %s", rec.Body.String())

	require.NoError(t, ownPool.Close())

	for _, path := range groupPaths {
		rec := serveOnUserOrigin(svc, http.MethodGet, path, accept)
		assert.Equal(t, http.StatusOK, rec.Code, "%s served from the cache; body: %s", path, rec.Body.String())
		assert.Equal(t, warmBodies[path], rec.Body.String(), "%s body", path)
	}
	rec = serveOnUserOrigin(svc, http.MethodGet, actorPath(person.DID), accept)
	assert.NotEqual(t, http.StatusOK, rec.Code, "a Person is not cached; body: %s", rec.Body.String())
	rec = serveOnUserOrigin(svc, http.MethodGet, actorPath(unknownDID), accept)
	assert.NotEqual(t, http.StatusOK, rec.Code, "an unknown DID is not cached; body: %s", rec.Body.String())
}

// TestServeGroupActor_CacheInvalidateServesNewSummary: a description changed
// behind the cache's back is not served while the entry is warm; after
// Invalidate the next request serves the new summary.
func TestServeGroupActor_CacheInvalidateServesNewSummary(t *testing.T) {
	database := personasTestDB(t)
	group := insertFederatingTestGroup(t, database, "tech")
	_, err := database.ExecContext(t.Context(),
		`UPDATE hosted_communities SET description = 'Old description' WHERE did = $1`, group.DID)
	require.NoError(t, err)

	svc, cache, _ := newCachedGroupService(t)
	accept := http.Header{"Accept": {"application/activity+json"}}

	rec := serveOnUserOrigin(svc, http.MethodGet, actorPath(group.DID), accept)
	require.Equal(t, http.StatusOK, rec.Code, "body: %s", rec.Body.String())
	require.Equal(t, "<p>Old description</p>", decodeJSON(t, rec)["summary"])

	_, err = database.ExecContext(t.Context(),
		`UPDATE hosted_communities SET description = 'New description' WHERE did = $1`, group.DID)
	require.NoError(t, err)

	rec = serveOnUserOrigin(svc, http.MethodGet, actorPath(group.DID), accept)
	require.Equal(t, http.StatusOK, rec.Code, "body: %s", rec.Body.String())
	assert.Equal(t, "<p>Old description</p>", decodeJSON(t, rec)["summary"],
		"the warm entry is served until it is invalidated")

	cache.Invalidate(group.DID)

	rec = serveOnUserOrigin(svc, http.MethodGet, actorPath(group.DID), accept)
	require.Equal(t, http.StatusOK, rec.Code, "body: %s", rec.Body.String())
	assert.Equal(t, "<p>New description</p>", decodeJSON(t, rec)["summary"])
}

// I6: a cache hit still passes the host gate: a Group cached through the
// user origin answers 404 on another Host.
func TestServeGroupActor_CacheHitChecksTheHost(t *testing.T) {
	database := personasTestDB(t)
	group := insertFederatingTestGroup(t, database, "tech")
	svc, cache, _ := newCachedGroupService(t)
	accept := http.Header{"Accept": {"application/activity+json"}}

	rec := serveOnUserOrigin(svc, http.MethodGet, actorPath(group.DID), accept)
	require.Equal(t, http.StatusOK, rec.Code, "body: %s", rec.Body.String())
	_, cached := cache.Get(group.DID)
	require.True(t, cached, "precondition: the Group is cached")

	for _, path := range []string{actorPath(group.DID), actorPath(group.DID) + "/outbox"} {
		rec = serveOnHost(svc, "other.example", http.MethodGet, path, accept)
		assert.Equal(t, http.StatusNotFound, rec.Code, "%s on another Host; body: %s", path, rec.Body.String())
	}
}

// I6: a fill through the actor document caches every collection: with the
// store cut off, the outbox and moderators served from that fill equal what
// an uncached service serves.
func TestServeGroupActor_DocumentFillCachesEveryCollection(t *testing.T) {
	database := personasTestDB(t)
	group := insertFederatingTestGroup(t, database, "tech")
	custodian, err := identity.NewCustodian(testKEK)
	require.NoError(t, err)
	uncached, err := New(Options{DB: database, Custodian: custodian, UserOrigin: userOrigin, NativeCommunityFederation: true})
	require.NoError(t, err)
	svc, _, ownPool := newCachedGroupService(t)
	accept := http.Header{"Accept": {"application/activity+json"}}
	collections := []string{"/outbox", "/moderators", "/featured", "/followers"}
	want := map[string]string{}
	for _, collection := range collections {
		rec := serveOnUserOrigin(uncached, http.MethodGet, actorPath(group.DID)+collection, accept)
		require.Equal(t, http.StatusOK, rec.Code, "uncached %s; body: %s", collection, rec.Body.String())
		want[collection] = rec.Body.String()
	}

	rec := serveOnUserOrigin(svc, http.MethodGet, actorPath(group.DID), accept)
	require.Equal(t, http.StatusOK, rec.Code, "body: %s", rec.Body.String())
	require.NoError(t, ownPool.Close())

	for _, collection := range collections {
		rec := serveOnUserOrigin(svc, http.MethodGet, actorPath(group.DID)+collection, accept)
		assert.Equal(t, http.StatusOK, rec.Code, "%s; body: %s", collection, rec.Body.String())
		assert.JSONEq(t, want[collection], rec.Body.String(), "%s served from the document's fill", collection)
	}
}

// S3: the cached entry does not hold the Group's sealed signing key.
func TestServeGroupActor_CachedEntryHoldsNoSealedKey(t *testing.T) {
	database := personasTestDB(t)
	group := insertFederatingTestGroup(t, database, "tech")
	svc, cache, _ := newCachedGroupService(t)

	rec := serveOnUserOrigin(svc, http.MethodGet, actorPath(group.DID), http.Header{"Accept": {"application/activity+json"}})
	require.Equal(t, http.StatusOK, rec.Code, "body: %s", rec.Body.String())
	entry, cached := cache.Get(group.DID)
	require.True(t, cached)
	assert.Nil(t, entry.Actor.RSAKeySealed)
	assert.Equal(t, group.PublicKeyPEM, entry.Actor.PublicKeyPEM, "the published key stays")
}

// S4: a failed roster read on a document request still serves the document,
// which peers need for the Group's key, and caches nothing.
func TestServeGroupActor_RosterReadFailureServesTheDocumentUncached(t *testing.T) {
	database := personasTestDB(t)
	group := insertFederatingTestGroup(t, database, "tech")
	svc, cache, _ := newCachedGroupService(t)

	lock, err := database.BeginTx(t.Context(), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = lock.Rollback() })
	_, err = lock.ExecContext(t.Context(), `LOCK TABLE hosted_community_roles IN ACCESS EXCLUSIVE MODE`)
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer cancel()
	req := httptest.NewRequestWithContext(ctx, http.MethodGet, "https://"+userHost+actorPath(group.DID), nil)
	req.Host = userHost
	req.Header.Set("Accept", "application/activity+json")
	rec := httptest.NewRecorder()
	svc.ServeHTTP(rec, req)
	require.NoError(t, lock.Rollback())

	assert.Equal(t, http.StatusOK, rec.Code, "body: %s", rec.Body.String())
	assert.Equal(t, group.ActorID, decodeJSON(t, rec)["id"])
	_, cached := cache.Get(group.DID)
	assert.False(t, cached, "an entry missing its moderators is not cached")
}
