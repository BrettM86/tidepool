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
	"tidepool/internal/testutil"
)

// Chunk 19: each Reconciler write that changes what a Group serves drops the
// Group's cached entry, so the next request through the personas service
// sharing the cache serves the new state. Every test first proves the cache
// is warm: a raw-SQL change that bypasses invalidation is not served.

// execRaw runs a statement that bypasses every invalidation.
func execRaw(t *testing.T, database *sql.DB, statement string, args ...any) {
	t.Helper()
	_, err := database.ExecContext(t.Context(), statement, args...)
	require.NoError(t, err)
}

// setDescriptionRaw changes the stored description behind the cache's back.
func setDescriptionRaw(t *testing.T, database *sql.DB, did, description string) {
	t.Helper()
	execRaw(t, database, `UPDATE hosted_communities SET description = $2 WHERE did = $1`, did, description)
}

// requireSummaryCached sets the stored description to raw behind the cache's
// back and requires the Group document still serves want.
func requireSummaryCached(t *testing.T, svc http.Handler, database *sql.DB, did, raw, want string) {
	t.Helper()
	setDescriptionRaw(t, database, did, raw)
	require.Equal(t, want, groupDocument(t, svc, did)["summary"],
		"precondition: the warm entry is served, not the raw-SQL description")
}

// B2: a cached Group document serves the new summary once the Reconciler
// handles a profile update carrying a new description.
func TestGroupCache_ProfileUpdateServesNewSummary(t *testing.T) {
	cache := groupcache.New(groupcache.Options{})
	f := newCachedUpdateFixture(t, cache)
	require.Equal(t, "<p>Old description.</p>", groupDocument(t, f.svc, updateCommunity)["summary"])
	requireSummaryCached(t, f.svc, f.db, updateCommunity, "Changed behind the cache.", "<p>Old description.</p>")

	f.profile(t, updateCommunity, "update", updateRecord("Old Name", "A fresh description.", "public"))

	assert.Equal(t, "<p>A fresh description.</p>", groupDocument(t, f.svc, updateCommunity)["summary"])
}

// B5 (a): a cached Group document whose description was changed by raw SQL
// serves the new summary, still 200, once the Group is frozen through the
// record path.
func TestGroupCache_FreezeServesNewSummary(t *testing.T) {
	cache := groupcache.New(groupcache.Options{})
	f := newCachedUpdateFixture(t, cache)
	require.Equal(t, "<p>Old description.</p>", groupDocument(t, f.svc, updateCommunity)["summary"])
	requireSummaryCached(t, f.svc, f.db, updateCommunity, "Frozen description.", "<p>Old description.</p>")

	f.profile(t, updateCommunity, "update", updateRecord("Old Name", "Frozen description.", "private"))
	require.True(t, frozenAt(t, f.db, updateCommunity).Valid, "the private update froze the Group")

	assert.Equal(t, "<p>Frozen description.</p>", groupDocument(t, f.svc, updateCommunity)["summary"],
		"the frozen Group is served (200) with the new summary")
}

// B5 (b): a cached actor document, outbox and followers collection each
// answer 410 once the Group is deleted through the deletion path.
func TestGroupCache_DeletionServesGone(t *testing.T) {
	cache := groupcache.New(groupcache.Options{})
	f := newCachedUpdateFixture(t, cache)
	paths := []string{
		"/ap/actor/" + updateCommunity,
		"/ap/actor/" + updateCommunity + "/outbox",
		"/ap/actor/" + updateCommunity + "/followers",
	}
	for _, path := range paths {
		rec := serveOnUserOrigin(f.svc, http.MethodGet, path)
		require.Equal(t, http.StatusOK, rec.Code, "warm %s; body=%s", path, rec.Body.String())
	}

	execRaw(t, f.db, `UPDATE hosted_communities SET deleted_at = now() WHERE did = $1`, updateCommunity)
	for _, path := range paths {
		rec := serveOnUserOrigin(f.svc, http.MethodGet, path)
		require.Equal(t, http.StatusOK, rec.Code,
			"precondition: %s is served from the warm entry, not the raw-SQL deletion; body=%s", path, rec.Body.String())
	}
	execRaw(t, f.db, `UPDATE hosted_communities SET deleted_at = NULL WHERE did = $1`, updateCommunity)

	f.profile(t, updateCommunity, "delete", nil)

	for _, path := range paths {
		rec := serveOnUserOrigin(f.svc, http.MethodGet, path)
		assert.Equal(t, http.StatusGone, rec.Code, "%s after the deletion; body=%s", path, rec.Body.String())
	}
}

// B4: a cached followers collection with totalItems 3 serves totalItems 5,
// on a Collection, once the subscriber-count refresh stores 5.
func TestGroupCache_SubscriberRefreshServesNewCount(t *testing.T) {
	cache := groupcache.New(groupcache.Options{})
	reconciler, appView, clock, svc, database := oneCommunityCachedReconciler(t, countTopLevel, cache)
	require.NoError(t, reconciler.Reconcile(t.Context()))
	require.Equal(t, json.Number("3"), followersOf(t, svc, communityA)["totalItems"])

	execRaw(t, database, `UPDATE hosted_communities SET subscriber_count = 4 WHERE did = $1`, communityA)
	require.Equal(t, json.Number("3"), followersOf(t, svc, communityA)["totalItems"],
		"precondition: the warm entry is served, not the raw-SQL count")

	appView.setSubscriberCount(communityA, 5)
	clock.Set(refreshT0.Add(6 * time.Minute))
	require.NoError(t, reconciler.RefreshSubscriberCounts(t.Context()))

	followers := followersOf(t, svc, communityA)
	assert.Equal(t, "Collection", followers["type"])
	assert.Equal(t, json.Number("5"), followers["totalItems"])
}

// B11: a cached moderators collection listing a member's persona no longer
// lists it once the member's role record is deleted through the record path.
func TestGroupCache_RoleDeleteDropsModerator(t *testing.T) {
	const (
		community     = "did:plc:c19communitymods"
		owner         = "did:plc:c19owner"
		member        = "did:plc:c19member"
		memberPersona = "https://coves.social/ap/actor/did:plc:c19member"
		ownerPersona  = "https://coves.social/ap/actor/did:plc:c19owner"
	)
	cache := groupcache.New(groupcache.Options{})
	f := buildCachedRecordsFixture(t, hostedTestDB(t), nil,
		fakeResolver{community: "c-c19mods.coves.social", owner: "c19owner.coves.social", member: "c19member.coves.social"},
		[]*fakeCommunity{{
			DID: community, Handle: "c-c19mods.coves.social", Name: "c19mods", DisplayName: "Mods",
			HostedBy: instanceDID, ListVisibility: "public", GetVisibility: "public", SubscriberCount: 1,
			Roster: []fakeRole{
				{Subject: owner, Role: "owner", CreatedAt: "2026-11-01T00:00:00Z"},
				{Subject: member, Role: "moderator", CreatedAt: "2026-11-02T00:00:00Z"},
			},
		}}, cache)
	require.NoError(t, f.reconciler.Reconcile(t.Context()))
	require.ElementsMatch(t, []string{ownerPersona, memberPersona, servicePersonID}, moderatorsOf(t, f.svc, community))

	execRaw(t, f.db, `DELETE FROM hosted_community_roles WHERE community_did = $1 AND member_did = $2`, community, owner)
	require.ElementsMatch(t, []string{ownerPersona, memberPersona, servicePersonID}, moderatorsOf(t, f.svc, community),
		"precondition: the warm entry is served, not the raw-SQL roster")

	f.moderator(t, community, hostedcommunities.RoleRecordKey(member), "delete", nil)

	moderators := moderatorsOf(t, f.svc, community)
	assert.NotContains(t, moderators, memberPersona, "the deleted role's persona is no longer listed")
	assert.Equal(t, []string{servicePersonID}, moderators)
}

// rewarmingInvalidator invalidates the cache and at once serves the Group
// again through svc, so the entry is warm again with what is stored at that
// moment: the next request sees a write only if an Invalidate follows it.
type rewarmingInvalidator struct {
	cache *groupcache.Cache
	svc   http.Handler
}

func (r *rewarmingInvalidator) Invalidate(did string) {
	r.cache.Invalidate(did)
	_ = serveOnUserOrigin(r.svc, http.MethodGet, "/ap/actor/"+did)
}

// newRewarmingFixture is a records fixture whose personas service serves
// through a cache the reconciler invalidates through a rewarmingInvalidator.
func newRewarmingFixture(t *testing.T, resolver fakeResolver, communities ...*fakeCommunity) (*recordsFixture, *groupcache.Cache) {
	t.Helper()
	database := hostedTestDB(t)
	testutil.Truncate(t, database, "outbound_deliveries", "outbound_activities", "outbound_objects")
	testutil.TruncateIfExists(t, database, "group_followers")
	cache := groupcache.New(groupcache.Options{})
	svc, _ := newCachedPersonasService(t, database, cache)
	appView := newFakeAppView(t, [][]*fakeCommunity{communities})
	return &recordsFixture{
		db:       database,
		svc:      svc,
		appView:  appView,
		resolver: resolver,
		reconciler: newReconciler(t, hostedcommunities.Options{
			DB:         database,
			AppViewURL: appView.URL(),
			Personas:   svc,
			Resolver:   resolver,
			GroupCache: &rewarmingInvalidator{cache: cache, svc: svc},
		}),
	}, cache
}

const (
	c19Community       = "did:plc:c19reconcilegroup"
	c19Owner           = "did:plc:c19reconcileowner"
	c19OwnerPersona    = "https://coves.social/ap/actor/did:plc:c19reconcileowner"
	c19Member          = "did:plc:c19reconcilemember"
	c19MemberPersona   = "https://coves.social/ap/actor/did:plc:c19reconcilemember"
	c19CommunityHandle = "c-c19reconcile.coves.social"
)

func c19Resolver() fakeResolver {
	return fakeResolver{c19Community: c19CommunityHandle, c19Owner: "c19owner.coves.social", c19Member: "c19member.coves.social"}
}

func c19FakeCommunity() *fakeCommunity {
	return &fakeCommunity{
		DID: c19Community, Handle: c19CommunityHandle, Name: "c19reconcile", DisplayName: "Reconcile",
		Description: "First description.", HostedBy: instanceDID, ListVisibility: "public", GetVisibility: "public",
		SubscriberCount: 1,
		Roster:          []fakeRole{{Subject: c19Owner, Role: "owner", CreatedAt: "2026-11-01T00:00:00Z"}},
	}
}

// I5: a Reconcile that mints a Group lists the roster personas it mints
// after the Group's write: the mint invalidates again once they exist.
func TestGroupCache_ReconcileMintListsMintedModerators(t *testing.T) {
	f, _ := newRewarmingFixture(t, c19Resolver(), c19FakeCommunity())

	require.NoError(t, f.reconciler.Reconcile(t.Context()))

	assert.ElementsMatch(t, []string{c19OwnerPersona, servicePersonID}, moderatorsOf(t, f.svc, c19Community))
}

// I5: a Reconcile of a minted Group whose AppView description changed
// serves the new summary: the refresh's write invalidates after it commits.
func TestGroupCache_ReconcileServesTheRefreshedProfile(t *testing.T) {
	community := c19FakeCommunity()
	f, _ := newRewarmingFixture(t, c19Resolver(), community)
	require.NoError(t, f.reconciler.Reconcile(t.Context()))
	require.Equal(t, "<p>First description.</p>", groupDocument(t, f.svc, c19Community)["summary"])

	f.appView.mu.Lock()
	community.Description = "Second description."
	f.appView.mu.Unlock()
	require.NoError(t, f.reconciler.Reconcile(t.Context()))

	assert.Equal(t, "<p>Second description.</p>", groupDocument(t, f.svc, c19Community)["summary"])
}

// I5: a Reconcile that freezes a minted Group (the AppView answers it
// private) drops its cached entry, though nothing is refreshed.
func TestGroupCache_ReconcileFreezeDropsTheEntry(t *testing.T) {
	cache := groupcache.New(groupcache.Options{})
	f := newCachedUpdateFixture(t, cache)
	require.Equal(t, "<p>Old description.</p>", groupDocument(t, f.svc, updateCommunity)["summary"])
	_, cached := cache.Get(updateCommunity)
	require.True(t, cached, "precondition: the Group is cached")

	f.appView.mu.Lock()
	f.appView.communities[updateCommunity].GetVisibility = "private"
	f.appView.mu.Unlock()
	require.NoError(t, f.reconciler.Reconcile(t.Context()))
	require.True(t, frozenAt(t, f.db, updateCommunity).Valid, "the Reconcile froze the Group")

	_, cached = cache.Get(updateCommunity)
	assert.False(t, cached)
}

// I5, S11: a role create for a member whose persona exists lists it; the
// write invalidates before any mint.
func TestGroupCache_RoleCreateListsExistingPersona(t *testing.T) {
	f, _ := newRewarmingFixture(t, c19Resolver(), c19FakeCommunity())
	require.NoError(t, f.reconciler.Reconcile(t.Context()))
	_, err := f.svc.CreateActorForDID(t.Context(), c19Member, "c19member.coves.social")
	require.NoError(t, err)
	require.NotContains(t, moderatorsOf(t, f.svc, c19Community), c19MemberPersona)

	f.moderator(t, c19Community, hostedcommunities.RoleRecordKey(c19Member), "create",
		moderatorRecord(c19Member, "moderator", "2026-11-03T00:00:00Z"))

	assert.Contains(t, moderatorsOf(t, f.svc, c19Community), c19MemberPersona)
}

// I5: a role create for a member with no persona lists the persona it then
// mints: the mint invalidates again.
func TestGroupCache_RoleCreateListsMintedPersona(t *testing.T) {
	f, _ := newRewarmingFixture(t, c19Resolver(), c19FakeCommunity())
	require.NoError(t, f.reconciler.Reconcile(t.Context()))
	require.NotContains(t, moderatorsOf(t, f.svc, c19Community), c19MemberPersona)

	f.moderator(t, c19Community, hostedcommunities.RoleRecordKey(c19Member), "create",
		moderatorRecord(c19Member, "moderator", "2026-11-03T00:00:00Z"))

	assert.Contains(t, moderatorsOf(t, f.svc, c19Community), c19MemberPersona)
}
