package hostedcommunities_test

import (
	"database/sql"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/hostedcommunities"
)

// restartedReconciler is a fresh reconciler over the fixture's database and
// AppView, as a Tidepool restart builds it.
func restartedReconciler(t *testing.T, f *recordsFixture) *hostedcommunities.Reconciler {
	t.Helper()
	return newReconciler(t, hostedcommunities.Options{
		DB:         f.db,
		AppViewURL: f.appView.URL(),
		Personas:   f.svc,
		Resolver:   f.resolver,
	})
}

// newMintedFixture lists one public community hosted here, mints its Group
// with a reconcile, and returns the fixture.
func newMintedFixture(t *testing.T, community, handle, name, owner string) *recordsFixture {
	t.Helper()
	f := newRecordsFixture(t,
		fakeResolver{community: handle, owner: name + "owner.coves.social"},
		&fakeCommunity{DID: community, Handle: handle, Name: name, HostedBy: instanceDID,
			ListVisibility: "public", GetVisibility: "public", SubscriberCount: 1,
			Roster: []fakeRole{{Subject: owner, Role: "owner", CreatedAt: "2026-11-01T00:00:00Z"}}},
	)
	require.NoError(t, f.reconciler.Reconcile(t.Context()))
	require.Equal(t, 1, groupRowCount(t, f.db, community), "setup: the listed public community is minted")
	require.True(t, federating(t, f.db, community), "setup: the minted Group federates")
	return f
}

// hostedState is the persisted state a reconcile may change for one Group.
type hostedState struct {
	Frozen        bool
	StatusRemoved bool
	LabelRemoved  bool
	Deleted       bool
	Identity      groupIdentity
}

func hostedStateOf(t *testing.T, database *sql.DB, did string) hostedState {
	t.Helper()
	var frozen, deleted sql.NullTime
	var state hostedState
	require.NoError(t, database.QueryRowContext(t.Context(),
		`SELECT frozen_at, status_removed, label_removed, deleted_at FROM hosted_communities WHERE did = $1`, did).
		Scan(&frozen, &state.StatusRemoved, &state.LabelRemoved, &deleted), "no hosted row for %s", did)
	state.Frozen = frozen.Valid
	state.Deleted = deleted.Valid
	state.Identity = groupIdentityOf(t, database, did)
	return state
}

// TestReconcile_FreezesAndResumesListedGroupFromCommunityGet (I6): a minted
// Group the AppView still lists but whose community.get answers a non-public
// visibility is frozen by the reconcile at restart and stays served; once get
// answers public again it federates, under the actor id and key it was minted
// with.
func TestReconcile_FreezesAndResumesListedGroupFromCommunityGet(t *testing.T) {
	for _, tc := range []struct {
		visibility string
		community  string
		owner      string
		handle     string
		name       string
		actorID    string
	}{
		{
			visibility: "private",
			community:  "did:plc:i6communityprivate",
			owner:      "did:plc:i6privateowner",
			handle:     "c-i6private.coves.social",
			name:       "i6private",
			actorID:    "https://coves.social/ap/actor/did:plc:i6communityprivate",
		},
		{
			visibility: "unlisted",
			community:  "did:plc:i6communityunlisted",
			owner:      "did:plc:i6unlistedowner",
			handle:     "c-i6unlisted.coves.social",
			name:       "i6unlisted",
			actorID:    "https://coves.social/ap/actor/did:plc:i6communityunlisted",
		},
	} {
		t.Run(tc.visibility, func(t *testing.T) {
			f := newMintedFixture(t, tc.community, tc.handle, tc.name, tc.owner)
			minted := groupIdentityOf(t, f.db, tc.community)
			ctx := t.Context()

			f.appView.setGetVisibility(tc.community, tc.visibility)
			restarted := restartedReconciler(t, f)
			require.NoError(t, restarted.Reconcile(ctx))
			assert.False(t, federating(t, f.db, tc.community), "a community get answers %s for does not federate", tc.visibility)
			assert.True(t, frozenAt(t, f.db, tc.community).Valid, "frozen_at is set while get answers %s", tc.visibility)
			assert.Equal(t, tc.actorID, groupDocument(t, f.svc, tc.community)["id"], "the frozen Group is still served")

			f.appView.setGetVisibility(tc.community, "public")
			require.NoError(t, restarted.Reconcile(ctx))
			assert.True(t, federating(t, f.db, tc.community), "public again: the Group federates")
			assert.False(t, frozenAt(t, f.db, tc.community).Valid, "frozen_at is cleared once get answers public")
			assert.Equal(t, minted, groupIdentityOf(t, f.db, tc.community), "actor id and key never change")
			assert.Equal(t, tc.actorID, minted.ActorID)
		})
	}
}

// TestReconcile_UnlistedMintedGroupStatusFromCommunityGet (I7): a minted Group
// the AppView no longer lists is still read with community.get at reconcile;
// a get that fails (5xx, closed connection, or a 404 that is not an XRPC
// NotFound) changes nothing.
func TestReconcile_UnlistedMintedGroupStatusFromCommunityGet(t *testing.T) {
	const (
		community = "did:plc:i7communitytech"
		owner     = "did:plc:i7owner"
		handle    = "c-i7tech.coves.social"
		name      = "i7tech"
		actorID   = "https://coves.social/ap/actor/did:plc:i7communitytech"
	)
	mintUnlisted := func(t *testing.T) *recordsFixture {
		t.Helper()
		f := newMintedFixture(t, community, handle, name, owner)
		f.appView.unlist(community)
		return f
	}
	// seedFrozenRemoved puts the Group in a frozen + status_removed state and
	// makes community.get answer that state too.
	seedFrozenRemoved := func(t *testing.T, f *recordsFixture) {
		t.Helper()
		_, err := f.db.ExecContext(t.Context(),
			`UPDATE hosted_communities SET frozen_at = '2026-11-20T00:00:00Z', status_removed = true WHERE did = $1`, community)
		require.NoError(t, err)
		f.appView.setGetVisibility(community, "private")
		f.appView.setStatus(community, "removed")
	}

	t.Run("status removed then live", func(t *testing.T) {
		f := mintUnlisted(t)
		ctx := t.Context()

		f.appView.setStatus(community, "removed")
		require.NoError(t, f.reconciler.Reconcile(ctx))
		assert.False(t, federating(t, f.db, community), "a removed community does not federate")
		assert.True(t, servable(t, f.db, community), "a removed community stays servable")
		assert.Equal(t, actorID, groupDocument(t, f.svc, community)["id"], "the removed Group is still served")
		state := hostedStateOf(t, f.db, community)
		assert.True(t, state.StatusRemoved, "status_removed is set from community.get")
		assert.False(t, state.Deleted, "a reconcile never sets deleted_at")

		f.appView.setStatus(community, "")
		require.NoError(t, f.reconciler.Reconcile(ctx))
		assert.False(t, hostedStateOf(t, f.db, community).StatusRemoved, "a live status clears status_removed")
		assert.True(t, federating(t, f.db, community), "live again: the Group federates")
	})

	t.Run("a label removal survives a live status", func(t *testing.T) {
		f := mintUnlisted(t)
		ctx := t.Context()
		_, err := f.db.ExecContext(ctx,
			`UPDATE hosted_communities SET status_removed = true, label_removed = true WHERE did = $1`, community)
		require.NoError(t, err)

		require.NoError(t, f.reconciler.Reconcile(ctx))
		state := hostedStateOf(t, f.db, community)
		assert.False(t, state.StatusRemoved, "a live status clears status_removed")
		assert.True(t, state.LabelRemoved, "a reconcile never clears label_removed")
		assert.False(t, federating(t, f.db, community), "the label removal still stops federation")
		assert.Equal(t, actorID, groupDocument(t, f.svc, community)["id"], "the label-removed Group is still served")
	})

	frozenRemoved := hostedState{
		Frozen:        true,
		StatusRemoved: true,
		LabelRemoved:  false,
		Deleted:       false,
	}
	for _, tc := range []struct {
		name     string
		fault    getFault
		notFound int64
		failures int64
	}{
		// A 404 whose body is not an XRPC NotFound (a proxy's HTML page) is
		// a failed read, not evidence the community is gone: it counts as a
		// failure and deletes nothing. An XRPC NotFound deletes the Group
		// only when the community's PDS confirms it is gone
		// (group_delete_test.go, group_delete_pds_test.go).
		{name: "get 404 without an XRPC NotFound", fault: getNotFoundHTML, notFound: 0, failures: 1},
		{name: "get server error", fault: getServerError, notFound: 0, failures: 1},
		{name: "get connection closed", fault: getHangUp, notFound: 0, failures: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := mintUnlisted(t)
			ctx := t.Context()
			seedFrozenRemoved(t, f)
			want := frozenRemoved
			want.Identity = groupIdentityOf(t, f.db, community)
			require.Equal(t, want, hostedStateOf(t, f.db, community), "setup: frozen and status-removed")
			f.appView.setGetFault(community, tc.fault)

			notFoundBefore, failuresBefore := hostedcommunities.ReconcileNotFound(), hostedcommunities.ReconcileFailures()
			_ = f.reconciler.Reconcile(ctx)
			assert.Equal(t, tc.notFound, hostedcommunities.ReconcileNotFound()-notFoundBefore, "not-found counter delta")
			assert.Equal(t, tc.failures, hostedcommunities.ReconcileFailures()-failuresBefore, "failure counter delta")
			assert.Equal(t, want, hostedStateOf(t, f.db, community), "a failed get changes nothing")

			if tc.fault != getHangUp {
				return
			}
			f.appView.setGetFault(community, getAnswers)
			f.appView.setGetVisibility(community, "public")
			f.appView.setStatus(community, "")
			require.NoError(t, f.reconciler.Reconcile(ctx))
			assert.True(t, federating(t, f.db, community), "the next reconcile with get answering public and live resumes federation")
			assert.Equal(t, want.Identity, groupIdentityOf(t, f.db, community), "actor id and key never change")
		})
	}
}

// TestReconcile_ListFailureStillFreezesMintedGroup: a restart reconcile whose
// community.list fails still reads each minted Group with community.get and
// freezes one that answers private, and reports the list failure.
func TestReconcile_ListFailureStillFreezesMintedGroup(t *testing.T) {
	const community = "did:plc:i9communitylistfail"
	f := newMintedFixture(t, community, "c-i9listfail.coves.social", "i9listfail", "did:plc:i9owner")

	f.appView.setFailList(true)
	f.appView.setGetVisibility(community, "private")
	assert.Error(t, restartedReconciler(t, f).Reconcile(t.Context()), "a failed community.list is reported")
	assert.True(t, frozenAt(t, f.db, community).Valid, "frozen_at is set from community.get despite the list failure")
	assert.False(t, federating(t, f.db, community), "the frozen Group does not federate")
}

// TestReconcile_RemovedPublicToActivePrivateNeverFederates: a Group stored
// public and status-removed, whose community.get turns active and private,
// moves to unremoved, private and frozen in one write: when that write fails
// the Group stays removed, never unremoved while still public and unfrozen.
func TestReconcile_RemovedPublicToActivePrivateNeverFederates(t *testing.T) {
	const (
		community = "did:plc:i9communitytech"
		owner     = "did:plc:i9owner"
	)
	f := newMintedFixture(t, community, "c-i9tech.coves.social", "i9tech", owner)
	f.appView.setStatus(community, "removed")
	require.NoError(t, f.reconciler.Reconcile(t.Context()))
	require.True(t, hostedStateOf(t, f.db, community).StatusRemoved, "setup: stored status-removed")
	require.Equal(t, "public", visibilityOf(t, f.db, community), "setup: stored public")
	require.False(t, frozenAt(t, f.db, community).Valid, "setup: stored unfrozen")

	f.appView.setStatus(community, "")
	f.appView.setGetVisibility(community, "private")
	restore := failWrites(t, f.db, "test_fail_i9_freeze", "hosted_communities",
		"NEW.did = '"+community+"' AND NEW.frozen_at IS NOT NULL")
	require.Error(t, f.reconciler.Reconcile(t.Context()), "the failed freeze fails the reconcile")
	assert.False(t, federating(t, f.db, community), "a failed write leaves the Group not federating")
	assert.True(t, hostedStateOf(t, f.db, community).StatusRemoved, "a failed write leaves status_removed as it was")

	restore()
	require.NoError(t, f.reconciler.Reconcile(t.Context()))
	state := hostedStateOf(t, f.db, community)
	assert.False(t, state.StatusRemoved, "active in community.get clears status_removed")
	assert.True(t, state.Frozen, "private in community.get freezes the Group")
	assert.Equal(t, "private", visibilityOf(t, f.db, community))
	assert.False(t, federating(t, f.db, community))
}
