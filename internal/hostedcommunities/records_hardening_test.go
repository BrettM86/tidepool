package hostedcommunities_test

import (
	stderrors "errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/consume"
	"tidepool/internal/hostedcommunities"
)

const otherInstanceDID = "did:web:other.example"

// localPartOf reads the local part of did's Group.
func localPartOf(t *testing.T, f *recordsFixture, did string) string {
	t.Helper()
	var localPart string
	require.NoError(t, f.db.QueryRowContext(t.Context(),
		`SELECT local_part FROM ap_actors WHERE did = $1 AND kind = 'group'`, did).Scan(&localPart), "no Group row for %s", did)
	return localPart
}

// roleCount is how many roster rows community holds for member.
func roleCount(t *testing.T, f *recordsFixture, community, member string) int {
	t.Helper()
	var n int
	require.NoError(t, f.db.QueryRowContext(t.Context(),
		`SELECT count(*) FROM hosted_community_roles WHERE community_did = $1 AND member_did = $2`, community, member).Scan(&n))
	return n
}

// TestHandleCommunityRecord_HandleOutageOnCreateIsRetried: a transient
// handle-resolution failure on an unminted community is not a refusal: the
// event fails retryably, nothing is counted or minted, and the retry after the
// resolver recovers mints the Group.
func TestHandleCommunityRecord_HandleOutageOnCreateIsRetried(t *testing.T) {
	const (
		community = "did:plc:h1outage"
		owner     = "did:plc:h1owner"
	)
	f := newRecordsFixture(t, fakeResolver{owner: "h1owner.coves.social"},
		&fakeCommunity{DID: community, Handle: "c-h1outage.coves.social", Name: "h1outage", HostedBy: instanceDID,
			GetVisibility: "public", Roster: []fakeRole{{Subject: owner, Role: "owner", CreatedAt: "2026-11-01T00:00:00Z"}}},
	)
	record := profileRecord("h1outage", "Outage", "Resolver down.", instanceDID, "public")

	before := hostedcommunities.HostingRefusals()
	err := f.reconciler.HandleCommunityRecord(t.Context(), community, collectionProfile, "self", "create", record)
	require.Error(t, err, "a resolver outage fails the event so it is retried")
	assert.False(t, stderrors.Is(err, consume.ErrPermanentEvent), "the failure is not permanent: %v", err)
	assert.Equal(t, before, hostedcommunities.HostingRefusals(), "an outage is not counted as a refused claim")
	assertNoGroup(t, f.db, community, "during the outage")

	f.resolver[community] = "c-h1outage.coves.social"
	f.profile(t, community, "create", record)
	assert.True(t, federating(t, f.db, community), "the retry after the outage mints the Group")
}

// TestHandleCommunityRecord_MintedGroupFreezesOnRefusedClaim: a minted Group
// whose profile update carries a hosting claim that is refused (another
// instance, or a handle that permanently names another DID) is frozen, keeping
// its actor and key, and counted.
func TestHandleCommunityRecord_MintedGroupFreezesOnRefusedClaim(t *testing.T) {
	const (
		moved   = "did:plc:h2moved"
		rebound = "did:plc:h2rebound"
		owner   = "did:plc:h2owner"
	)
	roster := []fakeRole{{Subject: owner, Role: "owner", CreatedAt: "2026-11-01T00:00:00Z"}}
	f := newRecordsFixture(t,
		fakeResolver{moved: "c-h2moved.coves.social", rebound: "c-h2rebound.coves.social", owner: "h2owner.coves.social"},
		&fakeCommunity{DID: moved, Handle: "c-h2moved.coves.social", Name: "h2moved", HostedBy: instanceDID, GetVisibility: "public", Roster: roster},
		&fakeCommunity{DID: rebound, Handle: "c-h2rebound.coves.social", Name: "h2rebound", HostedBy: instanceDID, GetVisibility: "public", Roster: roster},
	)

	for _, row := range []struct {
		name, did, recordName, hostedBy string
		permanentHandle                 bool
	}{
		{"hosted by another instance", moved, "h2moved", otherInstanceDID, false},
		{"handle names another DID", rebound, "h2rebound", instanceDID, true},
	} {
		t.Run(row.name, func(t *testing.T) {
			f.profile(t, row.did, "create", profileRecord(row.recordName, "Moving", "Moves.", instanceDID, "public"))
			require.True(t, federating(t, f.db, row.did))
			minted := groupIdentityOf(t, f.db, row.did)

			if row.permanentHandle {
				f.resolver[row.did] = permanentMismatch
			}
			before := hostedcommunities.HostingRefusals()
			f.profile(t, row.did, "update", profileRecord(row.recordName, "Moving", "Moves.", row.hostedBy, "public"))
			assert.Equal(t, int64(1), hostedcommunities.HostingRefusals()-before, "the refused claim is counted")
			assert.False(t, federating(t, f.db, row.did), "a refused claim stops the minted Group federating")
			assert.True(t, frozenAt(t, f.db, row.did).Valid, "a refused claim freezes the Group")
			assert.Equal(t, minted, groupIdentityOf(t, f.db, row.did), "freezing keeps the actor and key")
		})
	}
}

// TestReconcile_ForeignHostedByFreezesMintedGroup: a minted Group whose
// community.get names another instance as host is frozen at reconcile, and
// counted, even while the community is public; hosted here again, it resumes.
func TestReconcile_ForeignHostedByFreezesMintedGroup(t *testing.T) {
	const (
		community = "did:plc:h3moved"
		owner     = "did:plc:h3owner"
	)
	f := newRecordsFixture(t, fakeResolver{community: "c-h3moved.coves.social", owner: "h3owner.coves.social"},
		&fakeCommunity{DID: community, Handle: "c-h3moved.coves.social", Name: "h3moved", HostedBy: instanceDID,
			ListVisibility: "public", GetVisibility: "public", SubscriberCount: 1,
			Roster: []fakeRole{{Subject: owner, Role: "owner", CreatedAt: "2026-11-01T00:00:00Z"}}},
	)
	require.NoError(t, f.reconciler.Reconcile(t.Context()))
	require.True(t, federating(t, f.db, community))

	f.appView.setHostedBy(community, otherInstanceDID)
	before := hostedcommunities.HostingRefusals()
	require.NoError(t, f.reconciler.Reconcile(t.Context()))
	assert.Equal(t, int64(1), hostedcommunities.HostingRefusals()-before, "the foreign host is counted")
	assert.False(t, federating(t, f.db, community), "a public community hosted elsewhere does not federate")
	assert.True(t, frozenAt(t, f.db, community).Valid, "the reconcile freezes it")

	f.appView.setHostedBy(community, instanceDID)
	require.NoError(t, f.reconciler.Reconcile(t.Context()))
	assert.True(t, federating(t, f.db, community), "hosted here again, the Group resumes")
}

// TestRefusedClaimFreezeOutlivesUnverifiedClaims (final review suggestion):
// a Group frozen because its handle permanently names another DID stays
// frozen when a later profile update's handle resolution fails transiently
// (the event fails and is retried),
// and when a reconcile reads a public, hosted-here view of it (the AppView's
// hostedBy is not a verified claim) while its handle still does not bind or
// cannot be resolved; once the handle binds again, the reconcile resumes it.
func TestRefusedClaimFreezeOutlivesUnverifiedClaims(t *testing.T) {
	const (
		community = "did:plc:h11refused"
		owner     = "did:plc:h11owner"
	)
	f := newRecordsFixture(t, fakeResolver{community: "c-h11refused.coves.social", owner: "h11owner.coves.social"},
		&fakeCommunity{DID: community, Handle: "c-h11refused.coves.social", Name: "h11refused", HostedBy: instanceDID,
			ListVisibility: "public", GetVisibility: "public", SubscriberCount: 1,
			Roster: []fakeRole{{Subject: owner, Role: "owner", CreatedAt: "2026-11-01T00:00:00Z"}}},
	)
	require.NoError(t, f.reconciler.Reconcile(t.Context()))
	require.True(t, federating(t, f.db, community))

	f.resolver[community] = permanentMismatch
	f.profile(t, community, "update", profileRecord("h11refused", "Refused", "Refused.", instanceDID, "public"))
	require.True(t, frozenAt(t, f.db, community).Valid, "setup: the refused claim freezes the Group")

	delete(f.resolver, community)
	assert.Error(t, f.reconciler.HandleCommunityRecord(t.Context(), community, collectionProfile, "self", "update",
		profileRecord("h11refused", "Refused", "Edited.", instanceDID, "public")),
		"an unresolved claim of a frozen Group fails the event, which is retried")
	assert.True(t, frozenAt(t, f.db, community).Valid, "a transient resolution failure does not unfreeze the Group")

	assert.Error(t, f.reconciler.Reconcile(t.Context()), "an unresolved claim of a frozen Group is retried")
	assert.True(t, frozenAt(t, f.db, community).Valid, "a reconcile that cannot verify the claim keeps the freeze")

	f.resolver[community] = permanentMismatch
	require.NoError(t, f.reconciler.Reconcile(t.Context()))
	assert.True(t, frozenAt(t, f.db, community).Valid, "the AppView's hostedBy does not unfreeze a refused claim")
	assert.False(t, federating(t, f.db, community))

	f.resolver[community] = "c-h11refused.coves.social"
	require.NoError(t, f.reconciler.Reconcile(t.Context()))
	assert.True(t, federating(t, f.db, community), "a verified claim resumes the Group")
}

// TestHandleCommunityRecord_FirehoseMintFollowsTheAppView: the firehose mints
// only what community.get says federates, and from the view: a repo the
// AppView does not know fails retryably (it may not be indexed yet), a view
// hosted elsewhere mints nothing, and the Group's name comes from the view,
// not the record.
func TestHandleCommunityRecord_FirehoseMintFollowsTheAppView(t *testing.T) {
	const (
		userRepo  = "did:plc:h4user"
		foreign   = "did:plc:h4foreign"
		renamed   = "did:plc:h4renamed"
		owner     = "did:plc:h4owner"
		createdAt = "2026-11-01T00:00:00Z"
	)
	roster := []fakeRole{{Subject: owner, Role: "owner", CreatedAt: createdAt}}
	f := newRecordsFixture(t,
		fakeResolver{
			userRepo: "h4user.coves.social", foreign: "c-h4foreign.coves.social",
			renamed: "c-h4renamed.coves.social", owner: "h4owner.coves.social",
		},
		&fakeCommunity{DID: foreign, Handle: "c-h4foreign.coves.social", Name: "h4foreign", HostedBy: otherInstanceDID,
			GetVisibility: "public", Roster: roster},
		&fakeCommunity{DID: renamed, Handle: "c-h4renamed.coves.social", Name: "h4real", HostedBy: instanceDID,
			GetVisibility: "public", Roster: roster},
	)

	t.Run("repo the AppView does not know", func(t *testing.T) {
		err := f.reconciler.HandleCommunityRecord(t.Context(), userRepo, collectionProfile, "self", "create",
			profileRecord("news", "News", "Squatted.", instanceDID, "public"))
		require.Error(t, err, "an unknown community may be indexing lag: retried")
		assert.False(t, stderrors.Is(err, consume.ErrPermanentEvent), "indexing lag is not permanent: %v", err)
		assertNoGroup(t, f.db, userRepo, "a repo the AppView does not know")
		assert.Zero(t, personaRowCount(t, f.db, owner))
	})

	t.Run("AppView says hosted elsewhere", func(t *testing.T) {
		f.profile(t, foreign, "create", profileRecord("h4foreign", "Foreign", "Claims here.", instanceDID, "public"))
		assertNoGroup(t, f.db, foreign, "a view hosted elsewhere")
	})

	t.Run("name from the view", func(t *testing.T) {
		f.profile(t, renamed, "create", profileRecord("squat", "Real", "Real place.", instanceDID, "public"))
		require.Equal(t, 1, groupRowCount(t, f.db, renamed))
		assert.Equal(t, "h4real", localPartOf(t, f, renamed), "the Group's name is the AppView's, not the record's")
	})

	t.Run("roster read fails", func(t *testing.T) {
		const failing = "did:plc:h4roster"
		f.resolver[failing] = "c-h4roster.coves.social"
		f.appView.mu.Lock()
		f.appView.communities[failing] = &fakeCommunity{DID: failing, Handle: "c-h4roster.coves.social", Name: "h4roster",
			HostedBy: instanceDID, GetVisibility: "public", FailModerators: true, Roster: roster}
		f.appView.mu.Unlock()
		err := f.reconciler.HandleCommunityRecord(t.Context(), failing, collectionProfile, "self", "create",
			profileRecord("h4roster", "Roster", "Roster down.", instanceDID, "public"))
		require.Error(t, err, "a roster read failure fails the event so it is retried")
		assertNoGroup(t, f.db, failing, "a community whose roster cannot be read")
	})
}

// TestHandleCommunityRecord_PermanentOutcomesAreNotRetried: outcomes a retry
// cannot change (a name that makes no Group name, a DID already a Person, a
// roster member whose handle names another DID) are logged, counted and
// handled, not returned.
func TestHandleCommunityRecord_PermanentOutcomesAreNotRetried(t *testing.T) {
	const (
		badName   = "did:plc:h5badname"
		person    = "did:plc:h5person"
		lostOwner = "did:plc:h5lostowner"
		withLost  = "did:plc:h5withlost"
		owner     = "did:plc:h5owner"
		createdAt = "2026-11-01T00:00:00Z"
	)
	roster := []fakeRole{{Subject: owner, Role: "owner", CreatedAt: createdAt}}
	f := newRecordsFixture(t,
		fakeResolver{
			badName: "c-h5badname.coves.social", person: "c-h5person.coves.social", withLost: "c-h5withlost.coves.social",
			owner: "h5owner.coves.social", lostOwner: permanentMismatch,
		},
		&fakeCommunity{DID: badName, Handle: "c-h5badname.coves.social", Name: "Bad Name!", HostedBy: instanceDID,
			GetVisibility: "public", Roster: roster},
		&fakeCommunity{DID: person, Handle: "c-h5person.coves.social", Name: "h5person", HostedBy: instanceDID,
			GetVisibility: "public", Roster: roster},
		&fakeCommunity{DID: withLost, Handle: "c-h5withlost.coves.social", Name: "h5withlost", HostedBy: instanceDID,
			GetVisibility: "public", Roster: []fakeRole{{Subject: lostOwner, Role: "owner", CreatedAt: createdAt}}},
	)
	_, err := f.svc.CreateActorForDID(t.Context(), person, "c-h5person.coves.social")
	require.NoError(t, err)

	t.Run("name makes no Group name", func(t *testing.T) {
		before := hostedcommunities.RecordSkips()
		f.profile(t, badName, "create", profileRecord("Bad Name!", "Bad", "Bad name.", instanceDID, "public"))
		assert.Equal(t, int64(1), hostedcommunities.RecordSkips()-before)
		assertNoGroup(t, f.db, badName, "an invalid name")
	})

	t.Run("DID is already a Person", func(t *testing.T) {
		before := hostedcommunities.RecordSkips()
		f.profile(t, person, "create", profileRecord("h5person", "Person", "A person.", instanceDID, "public"))
		assert.Equal(t, int64(1), hostedcommunities.RecordSkips()-before)
		assert.Zero(t, groupRowCount(t, f.db, person))
	})

	t.Run("roster member whose handle names another DID", func(t *testing.T) {
		before := hostedcommunities.RecordSkips()
		f.profile(t, withLost, "create", profileRecord("h5withlost", "Lost", "Lost owner.", instanceDID, "public"))
		assert.Equal(t, int64(1), hostedcommunities.RecordSkips()-before)
		assert.True(t, federating(t, f.db, withLost), "the Group is minted without the member's persona")
		assert.Zero(t, personaRowCount(t, f.db, lostOwner))

		before = hostedcommunities.RecordSkips()
		f.moderator(t, withLost, hostedcommunities.RoleRecordKey(lostOwner), "update",
			moderatorRecord(lostOwner, "moderator", "2026-11-02T00:00:00Z"))
		assert.Equal(t, int64(1), hostedcommunities.RecordSkips()-before, "a role record for the member is skipped the same way")
	})
}

// TestHandleCommunityRecord_RetryFinishesPartialMint: a mint whose roster
// persona failed transiently fails the event; the retry, finding the Group
// already minted, mints the missing persona.
func TestHandleCommunityRecord_RetryFinishesPartialMint(t *testing.T) {
	const (
		community = "did:plc:h6partial"
		owner     = "did:plc:h6owner"
	)
	f := newRecordsFixture(t, fakeResolver{community: "c-h6partial.coves.social"},
		&fakeCommunity{DID: community, Handle: "c-h6partial.coves.social", Name: "h6partial", HostedBy: instanceDID,
			GetVisibility: "public", Roster: []fakeRole{{Subject: owner, Role: "owner", CreatedAt: "2026-11-01T00:00:00Z"}}},
	)
	record := profileRecord("h6partial", "Partial", "Half minted.", instanceDID, "public")

	err := f.reconciler.HandleCommunityRecord(t.Context(), community, collectionProfile, "self", "create", record)
	require.Error(t, err, "a transient persona failure fails the event")
	assert.Zero(t, personaRowCount(t, f.db, owner))

	f.resolver[owner] = "h6owner.coves.social"
	f.profile(t, community, "create", record)
	assert.Equal(t, 1, personaRowCount(t, f.db, owner), "the retry mints the missing roster persona")
	assert.Equal(t, []string{"https://coves.social/ap/actor/did:plc:h6owner", servicePersonID}, moderatorsOf(t, f.svc, community))
}

// TestHandleCommunityRecord_RetryRedoesAFailedRosterWrite: a mint whose
// roster write fails publishes no hosted row, so the retry bootstraps the
// roster from the AppView again instead of finding a Group with no roster.
func TestHandleCommunityRecord_RetryRedoesAFailedRosterWrite(t *testing.T) {
	const (
		community = "did:plc:h10roster"
		owner     = "did:plc:h10owner"
	)
	f := newRecordsFixture(t, fakeResolver{community: "c-h10roster.coves.social", owner: "h10owner.coves.social"},
		&fakeCommunity{DID: community, Handle: "c-h10roster.coves.social", Name: "h10roster", HostedBy: instanceDID,
			GetVisibility: "public", Roster: []fakeRole{{Subject: owner, Role: "owner", CreatedAt: "2026-11-01T00:00:00Z"}}},
	)
	record := profileRecord("h10roster", "Roster", "Roster write fails.", instanceDID, "public")

	restore := failWrites(t, f.db, "test_fail_h10_roster", "hosted_community_roles",
		"NEW.community_did = '"+community+"'")
	err := f.reconciler.HandleCommunityRecord(t.Context(), community, collectionProfile, "self", "create", record)
	require.Error(t, err, "a failed roster write fails the event")
	assert.False(t, stderrors.Is(err, consume.ErrPermanentEvent), "the failure is retryable: %v", err)
	assert.False(t, servable(t, f.db, community), "no hosted row is published without its roster")

	restore()
	f.profile(t, community, "create", record)
	assert.True(t, federating(t, f.db, community), "the retry mints the Group")
	assert.Equal(t, 1, roleCount(t, f, community, owner), "the retry writes the roster")
	assert.Equal(t, 1, personaRowCount(t, f.db, owner), "the retry mints the roster persona")
	assert.Equal(t, []string{"https://coves.social/ap/actor/did:plc:h10owner", servicePersonID}, moderatorsOf(t, f.svc, community))
}

// TestHandleCommunityRecord_ProfileOnlyAtSelf: a profile record at any key but
// self is skipped: it neither mints nor changes a minted Group.
func TestHandleCommunityRecord_ProfileOnlyAtSelf(t *testing.T) {
	const (
		unminted = "did:plc:h7unminted"
		minted   = "did:plc:h7minted"
		owner    = "did:plc:h7owner"
	)
	roster := []fakeRole{{Subject: owner, Role: "owner", CreatedAt: "2026-11-01T00:00:00Z"}}
	f := newRecordsFixture(t,
		fakeResolver{unminted: "c-h7unminted.coves.social", minted: "c-h7minted.coves.social", owner: "h7owner.coves.social"},
		&fakeCommunity{DID: unminted, Handle: "c-h7unminted.coves.social", Name: "h7unminted", HostedBy: instanceDID, GetVisibility: "public", Roster: roster},
		&fakeCommunity{DID: minted, Handle: "c-h7minted.coves.social", Name: "h7minted", HostedBy: instanceDID, GetVisibility: "public", Roster: roster},
	)

	require.NoError(t, f.reconciler.HandleCommunityRecord(t.Context(), unminted, collectionProfile, "other", "create",
		profileRecord("h7unminted", "Side", "Side record.", instanceDID, "public")))
	assertNoGroup(t, f.db, unminted, "a profile at another key")

	f.profile(t, minted, "create", profileRecord("h7minted", "Main", "Main record.", instanceDID, "public"))
	require.True(t, federating(t, f.db, minted))
	servedName := groupDocument(t, f.svc, minted)["name"]
	require.NoError(t, f.reconciler.HandleCommunityRecord(t.Context(), minted, collectionProfile, "other", "update",
		profileRecord("h7minted", "Side", "Side record.", instanceDID, "private")))
	assert.True(t, federating(t, f.db, minted), "a profile at another key does not freeze the Group")
	assert.Equal(t, servedName, groupDocument(t, f.svc, minted)["name"], "a profile at another key does not rename the Group")
}

// TestHandleCommunityRecord_ProfileDeleteOfNonHostedDIDIsLeftUnclaimed: a
// profile delete in a repo with no hosted community bridges nothing and is
// skipped without claiming the gate row.
func TestHandleCommunityRecord_ProfileDeleteOfNonHostedDIDIsLeftUnclaimed(t *testing.T) {
	f := newRecordsFixture(t, fakeResolver{})
	err := f.reconciler.HandleCommunityRecord(t.Context(), "did:plc:h8gone", collectionProfile, "self", "delete", nil)
	assert.ErrorIs(t, err, consume.ErrSkipUnclaimed)
}

// TestHandleCommunityRecord_UnknownProfileOperationIsLeftUnclaimed: a profile
// operation this build does not know claims no gate row, so a later build
// that handles it replays it.
func TestHandleCommunityRecord_UnknownProfileOperationIsLeftUnclaimed(t *testing.T) {
	f := newRecordsFixture(t, fakeResolver{})
	err := f.reconciler.HandleCommunityRecord(t.Context(), "did:plc:h8gone", collectionProfile, "self", "archive", nil)
	assert.ErrorIs(t, err, consume.ErrSkipUnclaimed)
}

// TestReconcile_PersistsVisibilityWithTheFreeze: the reconcile writes the
// community.get visibility together with the freeze, whether or not the
// roster read then succeeds, so a Group frozen by a live private update
// resumes once community.get says public.
func TestReconcile_PersistsVisibilityWithTheFreeze(t *testing.T) {
	const (
		community = "did:plc:h9drift"
		owner     = "did:plc:h9owner"
	)
	f := newRecordsFixture(t, fakeResolver{community: "c-h9drift.coves.social", owner: "h9owner.coves.social"},
		&fakeCommunity{DID: community, Handle: "c-h9drift.coves.social", Name: "h9drift", HostedBy: instanceDID,
			ListVisibility: "public", GetVisibility: "public", SubscriberCount: 1,
			Roster: []fakeRole{{Subject: owner, Role: "owner", CreatedAt: "2026-11-01T00:00:00Z"}}},
	)
	require.NoError(t, f.reconciler.Reconcile(t.Context()))
	f.profile(t, community, "update", profileRecord("h9drift", "Drift", "Drifts.", instanceDID, "private"))
	require.False(t, federating(t, f.db, community))

	f.appView.setFailModerators(community, true)
	_ = f.reconciler.Reconcile(t.Context())
	assert.Equal(t, "public", visibilityOf(t, f.db, community), "the reconciled visibility is stored despite the roster failure")
	assert.False(t, frozenAt(t, f.db, community).Valid)
	assert.True(t, federating(t, f.db, community), "public again in community.get, the Group resumes")

	f.appView.setGetVisibility(community, "private")
	_ = f.reconciler.Reconcile(t.Context())
	assert.Equal(t, "private", visibilityOf(t, f.db, community), "a reconcile freeze stores the visibility too")
	assert.False(t, federating(t, f.db, community))
}

// TestHandleCommunityRecord_RoleChanges: a role record rewritten to an
// unknown role demotes the member; a record created with an unknown role and
// later updated to moderator adds the member and mints their persona.
func TestHandleCommunityRecord_RoleChanges(t *testing.T) {
	const (
		community = "did:plc:h10roles"
		owner     = "did:plc:h10owner"
		demoted   = "did:plc:h10demoted"
		promoted  = "did:plc:h10promoted"

		ownerPersona    = "https://coves.social/ap/actor/did:plc:h10owner"
		demotedPersona  = "https://coves.social/ap/actor/did:plc:h10demoted"
		promotedPersona = "https://coves.social/ap/actor/did:plc:h10promoted"
	)
	f := newRecordsFixture(t,
		fakeResolver{community: "c-h10roles.coves.social", owner: "h10owner.coves.social",
			demoted: "h10demoted.coves.social", promoted: "h10promoted.coves.social"},
		&fakeCommunity{DID: community, Handle: "c-h10roles.coves.social", Name: "h10roles", HostedBy: instanceDID,
			ListVisibility: "public", GetVisibility: "public", SubscriberCount: 1,
			Roster: []fakeRole{{Subject: owner, Role: "owner", CreatedAt: "2026-11-01T00:00:00Z"}}},
	)
	require.NoError(t, f.reconciler.Reconcile(t.Context()))

	demotedKey := hostedcommunities.RoleRecordKey(demoted)
	f.moderator(t, community, demotedKey, "create", moderatorRecord(demoted, "moderator", "2026-11-02T00:00:00Z"))
	require.ElementsMatch(t, []string{ownerPersona, demotedPersona, servicePersonID}, moderatorsOf(t, f.svc, community))
	f.moderator(t, community, demotedKey, "update", moderatorRecord(demoted, "emeritus", "2026-11-03T00:00:00Z"))
	assert.Zero(t, roleCount(t, f, community, demoted), "an unknown role removes the member's row")
	assert.Equal(t, []string{ownerPersona, servicePersonID}, moderatorsOf(t, f.svc, community), "the demoted member leaves the collection")

	promotedKey := hostedcommunities.RoleRecordKey(promoted)
	f.moderator(t, community, promotedKey, "create", moderatorRecord(promoted, "emeritus", "2026-11-04T00:00:00Z"))
	assert.Zero(t, roleCount(t, f, community, promoted))
	assert.Zero(t, personaRowCount(t, f.db, promoted), "an unknown role mints no persona")
	f.moderator(t, community, promotedKey, "update", moderatorRecord(promoted, "moderator", "2026-11-05T00:00:00Z"))
	assert.Equal(t, 1, personaRowCount(t, f.db, promoted), "an update to moderator mints the persona")
	assert.ElementsMatch(t, []string{ownerPersona, promotedPersona, servicePersonID}, moderatorsOf(t, f.svc, community))
}

// TestReconcile_RefusedClaimFrozenGroupIsNotRefreshed (S22): a reconcile of
// a Group frozen because its hosting claim is refused keeps the freeze and
// neither refreshes its profile and roster from the view nor mints a persona
// for a roster member the view added.
func TestReconcile_RefusedClaimFrozenGroupIsNotRefreshed(t *testing.T) {
	const (
		community = "did:plc:s22refused"
		owner     = "did:plc:s22owner"
		newcomer  = "did:plc:s22newcomer"
	)
	f := newRecordsFixture(t, fakeResolver{community: "c-s22refused.coves.social", owner: "s22owner.coves.social",
		newcomer: "s22newcomer.coves.social"},
		&fakeCommunity{DID: community, Handle: "c-s22refused.coves.social", Name: "s22refused", DisplayName: "Before",
			HostedBy: instanceDID, ListVisibility: "public", GetVisibility: "public", SubscriberCount: 1,
			Roster: []fakeRole{{Subject: owner, Role: "owner", CreatedAt: "2026-11-01T00:00:00Z"}}},
	)
	require.NoError(t, f.reconciler.Reconcile(t.Context()))
	require.True(t, federating(t, f.db, community))

	f.resolver[community] = permanentMismatch
	f.profile(t, community, "update", profileRecord("s22refused", "Before", "", instanceDID, "public"))
	require.True(t, frozenAt(t, f.db, community).Valid, "setup: the refused claim freezes the Group")

	f.appView.edit(community, func(c *fakeCommunity) {
		c.DisplayName = "After"
		c.Roster = append(c.Roster, fakeRole{Subject: newcomer, Role: "moderator", CreatedAt: "2026-11-02T00:00:00Z"})
	})
	require.NoError(t, f.reconciler.Reconcile(t.Context()))
	assert.True(t, frozenAt(t, f.db, community).Valid, "the refused claim keeps the freeze")
	assert.Equal(t, "Before", groupDocument(t, f.svc, community)["name"], "the refused Group's profile is not refreshed")
	assert.Zero(t, personaRowCount(t, f.db, newcomer), "no persona is minted for the refused Group's roster")
}
