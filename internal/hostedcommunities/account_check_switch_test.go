package hostedcommunities_test

import (
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/consume"
	"tidepool/internal/hostedcommunities"
	"tidepool/internal/testutil"
)

// consumeCommunityAccountDeleted hands the production consumer did's
// #account status=deleted frame, as Jetstream delivers it, with accounts as
// its handler of hosted community repos' #account frames.
func consumeCommunityAccountDeleted(t *testing.T, f *recordsFixture, accounts consume.CommunityAccountHandler, did string) {
	t.Helper()
	testutil.TruncateIfExists(t, f.db, "jetstream_record_revs", "jetstream_dead_letters", "repo_state")
	dispatcher, err := consume.NewDispatcher(consume.Options{
		DB:                f.db,
		Actors:            f.svc,
		Enqueuer:          newGroupEnqueuer(t, f.db),
		Resolver:          f.resolver,
		UserOrigin:        userOrigin,
		CommunityAccounts: accounts,
	})
	require.NoError(t, err)
	require.NoError(t, dispatcher.HandleEvent(t.Context(), &consume.JetstreamEvent{
		DID:    did,
		Kind:   "account",
		TimeUS: 7300,
		Account: &consume.AccountEvent{
			DID: did, Seq: 42, Time: "2026-12-08T10:00:00.000Z", Active: false, Status: "deleted",
		},
	}), "consume %s's #account frame", did)
}

// Final review r11 R11-2: a community account deleted at its PDS while
// NATIVE_COMMUNITY_FEDERATION_ENABLED=false (consumer on) still deletes its
// Group. Only the #account status=deleted frame arrives, no profile-record
// delete. The frame queues the durable account check whatever the switch,
// so once the switch is back on the start reconcile asks the PDS, which
// proves the deletion, and Delete{Group} goes out although community.get
// still answers 200 (Coves ignores deleted-account events).
func TestCommunityAccountChanged_QueuedWithTheSwitchOffDeletesGroupAfterSwitchOn(t *testing.T) {
	for _, row := range []struct {
		name string
		// accounts is the consumer's #account handler with the switch off.
		accounts func(t *testing.T, f *recordsFixture) consume.CommunityAccountHandler
	}{
		{name: "account check writer (production wiring)", accounts: func(_ *testing.T, f *recordsFixture) consume.CommunityAccountHandler {
			return hostedcommunities.NewAccountChecks(f.db)
		}},
		{name: "switched-off reconciler", accounts: func(t *testing.T, f *recordsFixture) consume.CommunityAccountHandler {
			off, err := hostedcommunities.NewReconciler(hostedcommunities.Options{DB: f.db, Enabled: false})
			require.NoError(t, err)
			return off
		}},
	} {
		t.Run(row.name, func(t *testing.T) {
			f := newUpdateFixture(t)
			require.True(t, federating(t, f.db, updateCommunity), "setup: the reconciled Group federates")
			pds := attachProfilePDS(t, f)

			pds.deleteRepo()
			consumeCommunityAccountDeleted(t, f, row.accounts(t, f), updateCommunity)
			require.Equal(t, 1, pendingAccountChecks(t, f, updateCommunity),
				"the frame queues the account check with the switch off")

			on := restartedAnnouncingReconciler(t, f)
			require.NoError(t, on.Reconcile(t.Context()))
			assertUpdateGroupDeleted(t, f, "the switched-on start reconcile asks the PDS, which proves the deletion")
			require.Equal(t, 0, pendingAccountChecks(t, f, updateCommunity), "the answered check is cleared")
		})
	}
}

// Final review r11 suggestion 2: the start reconcile reads whether each
// community is minted under that community's lock, not from the snapshot
// it took before its paced pass. Community B is minted by the consumer
// while the pass is still on community A, and B's account is then deleted
// at its PDS and its check queued before the pass reaches B. The pass must
// delete B's Group, not find it "not minted", say there is nothing to mint
// and clear the check while the Group federates on.
func TestReconcile_GroupMintedDuringThePassThenDeletedAtPDSIsDeleted(t *testing.T) {
	const (
		communityA = "did:plc:s2communityaaaa"
		communityB = "did:plc:s2communitybbbb"
		ownerA     = "did:plc:s2owneraaaa"
		ownerB     = "did:plc:s2ownerbbbb"
	)
	f := newAnnouncingFixture(t,
		fakeResolver{
			communityA: "c-s2a.coves.social", ownerA: "s2aowner.coves.social",
			communityB: "c-s2b.coves.social", ownerB: "s2bowner.coves.social",
		},
		&fakeCommunity{DID: communityA, Handle: "c-s2a.coves.social", Name: "s2a", HostedBy: instanceDID,
			ListVisibility: "public", GetVisibility: "public",
			Roster: []fakeRole{{Subject: ownerA, Role: "owner", CreatedAt: "2026-11-01T00:00:00Z"}}},
		&fakeCommunity{DID: communityB, Handle: "c-s2b.coves.social", Name: "s2b", HostedBy: instanceDID,
			ListVisibility: "public", GetVisibility: "public",
			Roster: []fakeRole{{Subject: ownerB, Role: "owner", CreatedAt: "2026-11-01T00:00:00Z"}}},
	)
	pds := newFakePDS(t, communityB)
	pds.setProfile(profileRecord("s2b", "S2 B", "", instanceDID, "public"))
	f.pds = pds
	reconciler := restartedAnnouncingReconciler(t, f)

	var once sync.Once
	f.appView.setBeforeServe(func(r *http.Request) {
		if r.URL.Path != "/xrpc/social.coves.community.get" || r.URL.Query().Get("community") != communityA {
			return
		}
		once.Do(func() {
			// The consumer mints B from its profile commit, then B's
			// account is deleted at its PDS and the #account frame queues
			// its check, all while the pass reads A.
			require.NoError(t, reconciler.HandleCommunityRecord(t.Context(), communityB, collectionProfile, "self",
				"create", profileRecord("s2b", "S2 B", "", instanceDID, "public")))
			require.Equal(t, 1, groupRowCount(t, f.db, communityB), "the consumer minted B during the pass")
			pds.deleteRepo()
			require.NoError(t, hostedcommunities.NewAccountChecks(f.db).CommunityAccountChanged(t.Context(), communityB))
		})
	})

	// A's ban load reads a PDS that does not host A, so the pass reports a
	// failure; B's outcome is what this test is about.
	_ = reconciler.Reconcile(t.Context())

	require.Equal(t, 1, groupRowCount(t, f.db, communityB), "setup: B was minted during the pass")
	assert.True(t, hostedStateOf(t, f.db, communityB).Deleted,
		"B's Group is deleted: its PDS proved the account deleted")
	assertGroupTombstoned(t, f.svc, communityB, groupIdentityOf(t, f.db, communityB).ActorID)
}

// Final review r11 suggestion 3: a queued account check whose PDS gives no
// verified answer keeps the check queued and deletes nothing, but no longer
// holds back the Group's AppView reconcile: a Coves-side removal or freeze
// is applied meanwhile. Once the PDS proves the deletion, the Group is
// deleted.
func TestCommunityAccountChanged_UnverifiedPDSAnswerStillAppliesTheAppView(t *testing.T) {
	for _, row := range []struct {
		name    string
		arrange func(f *recordsFixture)
		assert  func(t *testing.T, state hostedState)
	}{
		{name: "removed by Coves", arrange: func(f *recordsFixture) { f.appView.setStatus(updateCommunity, "removed") },
			assert: func(t *testing.T, state hostedState) {
				assert.True(t, state.StatusRemoved, "the Coves removal is applied")
			}},
		{name: "made private", arrange: func(f *recordsFixture) { f.appView.setGetVisibility(updateCommunity, "private") },
			assert: func(t *testing.T, state hostedState) { assert.True(t, state.Frozen, "the freeze is applied") }},
	} {
		t.Run(row.name, func(t *testing.T) {
			f := newUpdateFixture(t)
			require.True(t, federating(t, f.db, updateCommunity), "setup: the reconciled Group federates")
			pds := attachProfilePDS(t, f)
			pds.setRepoStatus(http.StatusInternalServerError, `{"error":"InternalServerError","message":"Internal Server Error"}`)
			row.arrange(f)
			reconciler := restartedAnnouncingReconciler(t, f)

			require.NoError(t, reconciler.CommunityAccountChanged(t.Context(), updateCommunity))
			require.Error(t, reconciler.RetryFailedReconciles(t.Context()), "a PDS with no verified answer is a reconcile failure")
			state := hostedStateOf(t, f.db, updateCommunity)
			row.assert(t, state)
			assert.False(t, state.Deleted, "an unverified PDS answer deletes nothing")
			assert.False(t, federating(t, f.db, updateCommunity), "the Group stops federating")
			assert.Equal(t, 1, pendingAccountChecks(t, f, updateCommunity), "the check stays queued")

			pds.setRepoStatus(http.StatusBadRequest, `{"error":"RepoNotFound","message":"Could not find repo for DID"}`)
			require.NoError(t, reconciler.RetryFailedReconciles(t.Context()))
			assert.True(t, hostedStateOf(t, f.db, updateCommunity).Deleted, "the PDS's proof deletes the Group")
			assert.Equal(t, 0, pendingAccountChecks(t, f, updateCommunity), "the answered check is cleared")
		})
	}
}

// Final review r11 suggestion 8: a check queued again (a newer generation)
// while the reconcile is answering the older one survives that reconcile's
// clear, so the newer frame is asked about again. Here the PDS still holds
// the community both times, and the next tick clears the newer check.
func TestCommunityAccountChanged_RequeuedCheckSurvivesTheOlderClear(t *testing.T) {
	f := newUpdateFixture(t)
	require.True(t, federating(t, f.db, updateCommunity), "setup: the reconciled Group federates")
	pds := attachProfilePDS(t, f)
	reconciler := restartedAnnouncingReconciler(t, f)
	require.NoError(t, reconciler.CommunityAccountChanged(t.Context(), updateCommunity))

	arrived, release := pds.holdGetRecord()
	defer release()
	done := make(chan error, 1)
	go func() { done <- reconciler.RetryFailedReconciles(t.Context()) }()
	select {
	case <-arrived:
	case <-time.After(10 * time.Second):
		t.Fatal("the reconcile never asked the PDS for the profile record")
	}
	require.NoError(t, reconciler.CommunityAccountChanged(t.Context(), updateCommunity),
		"a new frame queues the check again while the older one is answered")
	release()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(30 * time.Second):
		t.Fatal("the reconcile did not finish")
	}
	assert.Equal(t, 1, pendingAccountChecks(t, f, updateCommunity),
		"the newer check survives the clear of the one the reconcile answered")
	assertGroupKept(t, f, updateCommunity, "the PDS holds the community")

	require.NoError(t, reconciler.RetryFailedReconciles(t.Context()))
	assert.Equal(t, 0, pendingAccountChecks(t, f, updateCommunity), "the next tick answers and clears the newer check")
	assertGroupKept(t, f, updateCommunity, "the PDS still holds the community")
}
