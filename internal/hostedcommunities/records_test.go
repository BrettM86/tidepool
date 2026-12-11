package hostedcommunities_test

import (
	"database/sql"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/consume"
	tperrors "tidepool/internal/errors"
	"tidepool/internal/groupcache"
	"tidepool/internal/hostedcommunities"
	"tidepool/internal/personas"
	"tidepool/internal/store"
)

const (
	collectionProfile   = "social.coves.community.profile"
	collectionModerator = "social.coves.community.moderator"
)

// profileRecord is a social.coves.community.profile record.
func profileRecord(name, displayName, description, hostedBy, visibility string) map[string]any {
	return map[string]any{
		"$type":       collectionProfile,
		"name":        name,
		"displayName": displayName,
		"description": description,
		"hostedBy":    hostedBy,
		"visibility":  visibility,
		"createdAt":   "2026-11-01T00:00:00Z",
	}
}

// moderatorRecord is a social.coves.community.moderator record.
func moderatorRecord(subject, role, createdAt string) map[string]any {
	return map[string]any{
		"$type":     collectionModerator,
		"subject":   subject,
		"role":      role,
		"createdAt": createdAt,
	}
}

// recordsFixture is a switched-on reconciler over a fake AppView that knows
// the given communities (one list page) and a resolver the test may edit.
type recordsFixture struct {
	db         *sql.DB
	svc        *personas.Service
	appView    *fakeAppView
	resolver   fakeResolver
	reconciler *hostedcommunities.Reconciler
	// pds and httpClient, when set, are the community repos' PDS and the
	// HTTP client of a reconciler restartedAnnouncingReconciler builds.
	pds        *fakePDS
	httpClient *http.Client
	// now, when set, is the clock (Options.Now) of a reconciler
	// restartedAnnouncingReconciler builds.
	now func() time.Time
}

func newRecordsFixture(t *testing.T, resolver fakeResolver, communities ...*fakeCommunity) *recordsFixture {
	t.Helper()
	return buildRecordsFixture(t, hostedTestDB(t), nil, resolver, communities)
}

// buildRecordsFixture is newRecordsFixture over database, whose reconciler
// enqueues Group activities through deliveries (nil: the real enqueuer).
func buildRecordsFixture(t *testing.T, database *sql.DB, deliveries hostedcommunities.GroupDeliveryEnqueuer,
	resolver fakeResolver, communities []*fakeCommunity) *recordsFixture {
	t.Helper()
	return buildCachedRecordsFixture(t, database, deliveries, resolver, communities, nil)
}

// buildCachedRecordsFixture is buildRecordsFixture whose personas service
// and reconciler share cache (nil: no cache).
func buildCachedRecordsFixture(t *testing.T, database *sql.DB, deliveries hostedcommunities.GroupDeliveryEnqueuer,
	resolver fakeResolver, communities []*fakeCommunity, cache *groupcache.Cache) *recordsFixture {
	t.Helper()
	svc, _ := newCachedPersonasService(t, database, cache)
	appView := newFakeAppView(t, [][]*fakeCommunity{communities})
	return &recordsFixture{
		db:       database,
		svc:      svc,
		appView:  appView,
		resolver: resolver,
		reconciler: newReconciler(t, hostedcommunities.Options{
			DB:              database,
			AppViewURL:      appView.URL(),
			Personas:        svc,
			Resolver:        resolver,
			GroupDeliveries: deliveries,
			GroupCache:      cache,
		}),
	}
}

func (f *recordsFixture) profile(t *testing.T, communityDID, operation string, record map[string]any) {
	t.Helper()
	require.NoError(t, f.reconciler.HandleCommunityRecord(t.Context(), communityDID, collectionProfile, "self", operation, record))
}

func (f *recordsFixture) moderator(t *testing.T, communityDID, rkey, operation string, record map[string]any) {
	t.Helper()
	require.NoError(t, f.reconciler.HandleCommunityRecord(t.Context(), communityDID, collectionModerator, rkey, operation, record))
}

// federating reports whether GetFederating finds the community.
func federating(t *testing.T, database *sql.DB, did string) bool {
	t.Helper()
	_, err := store.NewHostedCommunities(database).GetFederating(t.Context(), did, true)
	if err != nil {
		require.True(t, tperrors.IsNotFound(err), "GetFederating: %v", err)
		return false
	}
	return true
}

// servable reports whether GetServable finds the community.
func servable(t *testing.T, database *sql.DB, did string) bool {
	t.Helper()
	_, err := store.NewHostedCommunities(database).GetServable(t.Context(), did, true)
	if err != nil {
		require.True(t, tperrors.IsNotFound(err), "GetServable: %v", err)
		return false
	}
	return true
}

// assertNoGroup asserts did has no Group row and is not served.
func assertNoGroup(t *testing.T, database *sql.DB, did, msg string) {
	t.Helper()
	assert.Zero(t, groupRowCount(t, database, did), "%s: no Group row", msg)
	assert.False(t, servable(t, database, did), "%s: not servable", msg)
}

// TestHandleCommunityRecord_ProfileCreateMintsPublicHostedGroup (I1): a
// public profile create hosted here, whose handle binds, mints a served,
// federating Group whose moderators collection lists the roster read at mint
// and the service Person. A private or unlisted create mints nothing; a later
// update to public mints.
func TestHandleCommunityRecord_ProfileCreateMintsPublicHostedGroup(t *testing.T) {
	const (
		community = "did:plc:i1communitytech"
		owner     = "did:plc:i1owner"
		private   = "did:plc:i1communityprivate"
		privOwner = "did:plc:i1privateowner"
		unlisted  = "did:plc:i1communityunlisted"
		unlOwner  = "did:plc:i1unlistedowner"
	)
	f := newRecordsFixture(t,
		fakeResolver{
			community: "c-i1tech.coves.social", owner: "i1owner.coves.social",
			private: "c-i1private.coves.social", privOwner: "i1privateowner.coves.social",
			unlisted: "c-i1unlisted.coves.social", unlOwner: "i1unlistedowner.coves.social",
		},
		&fakeCommunity{DID: community, Handle: "c-i1tech.coves.social", Name: "i1tech", HostedBy: instanceDID, GetVisibility: "public",
			Roster: []fakeRole{{Subject: owner, Role: "owner", CreatedAt: "2026-11-01T00:00:00Z"}}},
		&fakeCommunity{DID: private, Handle: "c-i1private.coves.social", Name: "i1private", HostedBy: instanceDID, GetVisibility: "public",
			Roster: []fakeRole{{Subject: privOwner, Role: "owner", CreatedAt: "2026-11-01T00:00:00Z"}}},
		&fakeCommunity{DID: unlisted, Handle: "c-i1unlisted.coves.social", Name: "i1unlisted", HostedBy: instanceDID, GetVisibility: "public",
			Roster: []fakeRole{{Subject: unlOwner, Role: "owner", CreatedAt: "2026-11-01T00:00:00Z"}}},
	)

	f.profile(t, community, "create", profileRecord("i1tech", "I1 Tech", "Technology talk.", instanceDID, "public"))
	require.Equal(t, 1, groupRowCount(t, f.db, community), "a public hosted profile create mints the Group")
	assert.Equal(t, "https://coves.social/ap/actor/did:plc:i1communitytech", groupDocument(t, f.svc, community)["id"])
	assert.True(t, federating(t, f.db, community), "the minted Group federates")
	assert.Equal(t, []string{"https://coves.social/ap/actor/did:plc:i1owner", servicePersonID},
		moderatorsOf(t, f.svc, community), "the roster owner read at mint and the service Person")

	for _, row := range []struct {
		name, did, recordName, visibility, ownerDID, ownerPersona string
	}{
		{"private", private, "i1private", "private", privOwner, "https://coves.social/ap/actor/did:plc:i1privateowner"},
		{"unlisted", unlisted, "i1unlisted", "unlisted", unlOwner, "https://coves.social/ap/actor/did:plc:i1unlistedowner"},
	} {
		t.Run(row.name, func(t *testing.T) {
			f.profile(t, row.did, "create", profileRecord(row.recordName, "Quiet", "Quiet place.", instanceDID, row.visibility))
			assertNoGroup(t, f.db, row.did, "a "+row.visibility+" create")
			assert.Zero(t, personaRowCount(t, f.db, row.ownerDID), "no roster persona for a %s create", row.visibility)

			f.profile(t, row.did, "update", profileRecord(row.recordName, "Quiet", "Quiet place.", instanceDID, "public"))
			require.Equal(t, 1, groupRowCount(t, f.db, row.did), "an update to public mints the Group")
			assert.True(t, federating(t, f.db, row.did), "the Group minted by the update federates")
			assert.Equal(t, []string{row.ownerPersona, servicePersonID}, moderatorsOf(t, f.svc, row.did))
		})
	}
}

// TestHandleCommunityRecord_RefusesUnverifiedHostingClaim (I2): a profile
// create whose hosting claim does not verify mints nothing and counts one
// refusal.
func TestHandleCommunityRecord_RefusesUnverifiedHostingClaim(t *testing.T) {
	const (
		otherHost  = "did:plc:i2otherhost"
		noHandle   = "did:plc:i2nohandle"
		otherZone  = "did:plc:i2otherzone"
		lookalike  = "did:plc:i2lookalike"
		owner      = "did:plc:i2owner"
		ownerHndle = "i2owner.coves.social"
	)
	roster := []fakeRole{{Subject: owner, Role: "owner", CreatedAt: "2026-11-01T00:00:00Z"}}
	f := newRecordsFixture(t,
		fakeResolver{
			otherHost: "c-i2other.coves.social",
			noHandle:  permanentMismatch,
			otherZone: "c-x.other.example",
			lookalike: "c-x.evilcoves.social",
			owner:     ownerHndle,
		},
		&fakeCommunity{DID: otherHost, Handle: "c-i2other.coves.social", Name: "i2other", HostedBy: "did:web:other.example", Roster: roster},
		&fakeCommunity{DID: noHandle, Handle: "c-i2nohandle.coves.social", Name: "i2nohandle", HostedBy: instanceDID, Roster: roster},
		&fakeCommunity{DID: otherZone, Handle: "c-x.other.example", Name: "x", HostedBy: instanceDID, Roster: roster},
		&fakeCommunity{DID: lookalike, Handle: "c-x.evilcoves.social", Name: "x", HostedBy: instanceDID, Roster: roster},
	)

	for _, row := range []struct {
		name, did, recordName, hostedBy string
	}{
		{"hosted by another instance", otherHost, "i2other", "did:web:other.example"},
		{"handle does not bind", noHandle, "i2nohandle", instanceDID},
		{"handle in another domain", otherZone, "x", instanceDID},
		{"handle in a lookalike domain", lookalike, "x", instanceDID},
	} {
		t.Run(row.name, func(t *testing.T) {
			before := hostedcommunities.HostingRefusals()
			f.profile(t, row.did, "create", profileRecord(row.recordName, "Claimed", "Claimed here.", row.hostedBy, "public"))
			assert.Equal(t, int64(1), hostedcommunities.HostingRefusals()-before, "one refusal per refused claim")
			assertNoGroup(t, f.db, row.did, row.name)
			assert.Zero(t, personaRowCount(t, f.db, owner), "no roster persona for a refused claim")
		})
	}
}

// TestHandleCommunityRecord_VisibilityFreezesAndResumes (I3): a minted Group
// whose profile turns non-public freezes (stops federating, keeps being
// served) and resumes when public again, with the same actor and key
// throughout. A handle-resolution outage does not stop the freeze.
func TestHandleCommunityRecord_VisibilityFreezesAndResumes(t *testing.T) {
	const (
		privateDID  = "did:plc:i3communityprivate"
		unlistedDID = "did:plc:i3communityunlisted"
		outageDID   = "did:plc:i3communityoutage"
		owner       = "did:plc:i3owner"
	)
	roster := []fakeRole{{Subject: owner, Role: "owner", CreatedAt: "2026-11-01T00:00:00Z"}}
	f := newRecordsFixture(t,
		fakeResolver{
			privateDID:  "c-i3private.coves.social",
			unlistedDID: "c-i3unlisted.coves.social",
			outageDID:   "c-i3outage.coves.social",
			owner:       "i3owner.coves.social",
		},
		&fakeCommunity{DID: privateDID, Handle: "c-i3private.coves.social", Name: "i3private", HostedBy: instanceDID, GetVisibility: "public", Roster: roster},
		&fakeCommunity{DID: unlistedDID, Handle: "c-i3unlisted.coves.social", Name: "i3unlisted", HostedBy: instanceDID, GetVisibility: "public", Roster: roster},
		&fakeCommunity{DID: outageDID, Handle: "c-i3outage.coves.social", Name: "i3outage", HostedBy: instanceDID, GetVisibility: "public", Roster: roster},
	)

	for _, row := range []struct {
		name, did, recordName, visibility, actorID string
		resolverOutage                             bool
	}{
		{"private", privateDID, "i3private", "private", "https://coves.social/ap/actor/did:plc:i3communityprivate", false},
		{"unlisted", unlistedDID, "i3unlisted", "unlisted", "https://coves.social/ap/actor/did:plc:i3communityunlisted", false},
		{"private during a resolution outage", outageDID, "i3outage", "private", "https://coves.social/ap/actor/did:plc:i3communityoutage", true},
	} {
		t.Run(row.name, func(t *testing.T) {
			f.profile(t, row.did, "create", profileRecord(row.recordName, "Freezer", "Freezes.", instanceDID, "public"))
			require.True(t, federating(t, f.db, row.did), "the public create mints a federating Group")
			minted := groupIdentityOf(t, f.db, row.did)
			assert.Equal(t, row.actorID, minted.ActorID)

			if row.resolverOutage {
				delete(f.resolver, row.did)
			}
			f.profile(t, row.did, "update", profileRecord(row.recordName, "Freezer", "Freezes.", instanceDID, row.visibility))
			assert.False(t, federating(t, f.db, row.did), "a %s update stops federation", row.visibility)
			assert.True(t, frozenAt(t, f.db, row.did).Valid, "a %s update sets frozen_at", row.visibility)
			assert.Equal(t, row.actorID, groupDocument(t, f.svc, row.did)["id"], "the frozen Group is still served")
			assert.Equal(t, minted, groupIdentityOf(t, f.db, row.did), "freezing keeps the actor and key")

			if row.resolverOutage {
				// Only a verified claim lifts a freeze: the update back to
				// public fails, is retried, and resumes once the handle
				// resolves.
				require.Error(t, f.reconciler.HandleCommunityRecord(t.Context(), row.did, collectionProfile, "self", "update",
					profileRecord(row.recordName, "Freezer", "Freezes.", instanceDID, "public")))
				assert.True(t, frozenAt(t, f.db, row.did).Valid, "an unverified claim keeps the freeze")
				f.resolver[row.did] = "c-" + row.recordName + ".coves.social"
			}
			f.profile(t, row.did, "update", profileRecord(row.recordName, "Freezer", "Freezes.", instanceDID, "public"))
			assert.True(t, federating(t, f.db, row.did), "an update back to public resumes federation")
			assert.False(t, frozenAt(t, f.db, row.did).Valid, "an update back to public clears frozen_at")
			assert.Equal(t, minted, groupIdentityOf(t, f.db, row.did), "resuming keeps the actor and key")
		})
	}
}

// TestHandleCommunityRecord_ProfileUpdateRefreshesNameAndSummary (I4): a
// profile update on a minted Group changes the served name and summary.
func TestHandleCommunityRecord_ProfileUpdateRefreshesNameAndSummary(t *testing.T) {
	const (
		community = "did:plc:i4communityrename"
		owner     = "did:plc:i4owner"
	)
	f := newRecordsFixture(t,
		fakeResolver{community: "c-i4rename.coves.social", owner: "i4owner.coves.social"},
		&fakeCommunity{
			DID: community, Handle: "c-i4rename.coves.social", Name: "i4rename", DisplayName: "Old Name",
			Description: "Old description.", HostedBy: instanceDID, ListVisibility: "public", GetVisibility: "public",
			Avatar: "https://coves.social/media/i4rename/bafkreii4renameavatar", SubscriberCount: 2,
			Roster: []fakeRole{{Subject: owner, Role: "owner", CreatedAt: "2026-11-01T00:00:00Z"}},
		},
	)
	require.NoError(t, f.reconciler.Reconcile(t.Context()))
	before := groupDocument(t, f.svc, community)
	require.Equal(t, "Old Name", before["name"])
	require.NotNil(t, before["icon"], "the reconciled Group serves the community avatar")

	renamed := profileRecord("i4rename", "Brand New Name", "A fresh description of the place.", instanceDID, "public")
	renamed["avatar"] = blob("bafkreii4renameavatar")
	f.profile(t, community, "update", renamed)
	doc := groupDocument(t, f.svc, community)
	assert.Equal(t, "Brand New Name", doc["name"], "the served name is the record's new displayName")
	assert.Contains(t, doc["summary"], "A fresh description of the place.", "the served summary carries the new description")
	assert.Equal(t, before["icon"], doc["icon"], "a profile update keeps the avatar the reconcile stored")
}

// TestHandleCommunityRecord_RosterRecords (I5): moderator records in the repo
// of a minted Group mirror the roster: a create mints the member's persona and
// adds it to the moderators collection, an update rewrites the one role row,
// a delete removes the member, including a role loaded at mint. An opted-out
// member gets no persona; a repo with no Group is ignored.
func TestHandleCommunityRecord_RosterRecords(t *testing.T) {
	const (
		community   = "did:plc:i5communityroster"
		owner       = "did:plc:i5owner"
		newMod      = "did:plc:i5newmod"
		optedOut    = "did:plc:i5optedout"
		noGroupRepo = "did:plc:i5nogroup"
		stranger    = "did:plc:i5stranger"

		ownerPersona  = "https://coves.social/ap/actor/did:plc:i5owner"
		newModPersona = "https://coves.social/ap/actor/did:plc:i5newmod"
	)
	f := newRecordsFixture(t,
		fakeResolver{
			community: "c-i5roster.coves.social", owner: "i5owner.coves.social", newMod: "i5newmod.coves.social",
			optedOut: "i5optedout.coves.social", noGroupRepo: "c-i5nogroup.coves.social", stranger: "i5stranger.coves.social",
		},
		&fakeCommunity{
			DID: community, Handle: "c-i5roster.coves.social", Name: "i5roster", DisplayName: "Roster",
			HostedBy: instanceDID, ListVisibility: "public", GetVisibility: "public", SubscriberCount: 1,
			Roster: []fakeRole{{Subject: owner, Role: "owner", CreatedAt: "2026-11-01T00:00:00Z"}},
		},
	)
	require.NoError(t, f.reconciler.Reconcile(t.Context()))
	require.Equal(t, []string{ownerPersona, servicePersonID}, moderatorsOf(t, f.svc, community))

	newModKey := hostedcommunities.RoleRecordKey(newMod)
	f.moderator(t, community, newModKey, "create", moderatorRecord(newMod, "moderator", "2026-11-10T00:00:00Z"))
	assert.Equal(t, 1, personaRowCount(t, f.db, newMod), "a moderator create mints the member's persona")
	assert.ElementsMatch(t, []string{ownerPersona, newModPersona, servicePersonID}, moderatorsOf(t, f.svc, community),
		"the new moderator joins the moderators collection")

	f.moderator(t, community, newModKey, "update", moderatorRecord(newMod, "owner", "2026-11-20T00:00:00Z"))
	rows, err := f.db.QueryContext(t.Context(),
		`SELECT role, record_uri FROM hosted_community_roles WHERE community_did = $1 AND member_did = $2`, community, newMod)
	require.NoError(t, err)
	type roleRow struct{ Role, RecordURI string }
	var got []roleRow
	for rows.Next() {
		var row roleRow
		require.NoError(t, rows.Scan(&row.Role, &row.RecordURI))
		got = append(got, row)
	}
	require.NoError(t, rows.Err())
	_ = rows.Close()
	assert.Equal(t, []roleRow{{Role: "owner", RecordURI: "at://" + community + "/social.coves.community.moderator/" + newModKey}}, got,
		"a moderator update leaves one role row carrying the new role")

	f.moderator(t, community, newModKey, "delete", nil)
	assert.Equal(t, []string{ownerPersona, servicePersonID}, moderatorsOf(t, f.svc, community),
		"a moderator delete removes the member from the moderators collection")

	f.moderator(t, community, hostedcommunities.RoleRecordKey(owner), "delete", nil)
	assert.Equal(t, []string{servicePersonID}, moderatorsOf(t, f.svc, community),
		"deleting the role loaded at mint removes that member")

	t.Run("record not at the subject's role key", func(t *testing.T) {
		const misKeyed = "did:plc:i5miskeyed"
		f.resolver[misKeyed] = "i5miskeyed.coves.social"
		f.moderator(t, community, hostedcommunities.RoleRecordKey(newMod), "create",
			moderatorRecord(misKeyed, "moderator", "2026-11-13T00:00:00Z"))
		var roles int
		require.NoError(t, f.db.QueryRowContext(t.Context(),
			`SELECT count(*) FROM hosted_community_roles WHERE community_did = $1 AND member_did = $2`, community, misKeyed).Scan(&roles))
		assert.Zero(t, roles, "a mis-keyed role record writes no roster row")
		assert.Equal(t, []string{servicePersonID}, moderatorsOf(t, f.svc, community),
			"a mis-keyed role record does not join the moderators collection")
		assert.Zero(t, personaRowCount(t, f.db, misKeyed), "a mis-keyed role record mints no persona")
	})

	t.Run("opted-out member", func(t *testing.T) {
		optOut(t, f.db, optedOut)
		f.moderator(t, community, hostedcommunities.RoleRecordKey(optedOut), "create",
			moderatorRecord(optedOut, "moderator", "2026-11-11T00:00:00Z"))
		assert.Zero(t, personaRowCount(t, f.db, optedOut), "an opted-out member gets no persona")
	})

	t.Run("repo with no Group", func(t *testing.T) {
		f.moderator(t, noGroupRepo, hostedcommunities.RoleRecordKey(stranger), "create",
			moderatorRecord(stranger, "moderator", "2026-11-12T00:00:00Z"))
		assert.Zero(t, personaRowCount(t, f.db, stranger), "a role in a repo with no Group mints no persona")
		var roles int
		require.NoError(t, f.db.QueryRowContext(t.Context(),
			`SELECT count(*) FROM hosted_community_roles WHERE community_did = $1`, noGroupRepo).Scan(&roles))
		assert.Zero(t, roles, "a role in a repo with no Group writes no roster row")
	})
}

// TestHandleCommunityRecord_SwitchOff (I8): with the switch off, or no
// reconciler at all, a valid hosted public profile create and a moderator
// create mint nothing; the same events through a switched-on reconciler mint
// the Group and the persona.
func TestHandleCommunityRecord_SwitchOff(t *testing.T) {
	const (
		community = "did:plc:i8communityoff"
		owner     = "did:plc:i8owner"
		member    = "did:plc:i8member"
	)
	resolver := fakeResolver{community: "c-i8off.coves.social", owner: "i8owner.coves.social", member: "i8member.coves.social"}
	f := newRecordsFixture(t, resolver,
		&fakeCommunity{DID: community, Handle: "c-i8off.coves.social", Name: "i8off", HostedBy: instanceDID, GetVisibility: "public",
			Roster: []fakeRole{{Subject: owner, Role: "owner", CreatedAt: "2026-11-01T00:00:00Z"}}},
	)
	disabled, err := hostedcommunities.NewReconciler(hostedcommunities.Options{
		DB:          f.db,
		AppViewURL:  f.appView.URL(),
		HTTPClient:  ap.NewGuardedHTTPClient(true, 5*time.Second),
		InstanceDID: instanceDID,
		Personas:    f.svc,
		Resolver:    resolver,
		Enabled:     false,
	})
	require.NoError(t, err)

	profile := profileRecord("i8off", "Off", "Switched off.", instanceDID, "public")
	memberKey := hostedcommunities.RoleRecordKey(member)
	role := moderatorRecord(member, "moderator", "2026-11-10T00:00:00Z")

	for _, row := range []struct {
		name       string
		reconciler *hostedcommunities.Reconciler
	}{
		{"switch off", disabled},
		{"nil reconciler", (*hostedcommunities.Reconciler)(nil)},
	} {
		t.Run(row.name, func(t *testing.T) {
			ctx := t.Context()
			require.NotPanics(t, func() {
				// Skipped without claiming the gate row: a later start with
				// the switch on replays them.
				require.ErrorIs(t, row.reconciler.HandleCommunityRecord(ctx, community, collectionProfile, "self", "create", profile),
					consume.ErrSkipUnclaimed)
				require.ErrorIs(t, row.reconciler.HandleCommunityRecord(ctx, community, collectionModerator, memberKey, "create", role),
					consume.ErrSkipUnclaimed)
			})
			assertNoGroup(t, f.db, community, row.name)
			assert.Zero(t, personaRowCount(t, f.db, member), "%s: no persona for the member", row.name)
		})
	}

	// The events are valid: switched on, they mint.
	f.profile(t, community, "create", profile)
	f.moderator(t, community, memberKey, "create", role)
	assert.Equal(t, 1, groupRowCount(t, f.db, community), "switched on, the same profile create mints the Group")
	assert.Equal(t, 1, personaRowCount(t, f.db, member), "switched on, the same moderator create mints the persona")
}
