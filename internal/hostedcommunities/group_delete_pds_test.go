package hostedcommunities_test

import (
	stderrors "errors"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/hostedcommunities"
)

// Chunk 08b: the start reconcile deletes a minted Group only when the
// community's own PDS confirms the community is gone. community.get
// answering an XRPC NotFound only starts that check; any PDS answer that is
// not a deletion leaves the Group and is retried by RetryFailedReconciles.

// attachProfilePDS gives the fixture's restarted reconcilers a PDS hosting
// updateCommunity's repo, whose profile record still exists and whose
// getRepoStatus answers active.
func attachProfilePDS(t *testing.T, f *recordsFixture) *fakePDS {
	t.Helper()
	pds := newFakePDS(t, updateCommunity)
	pds.setProfile(updateRecord("Old Name", "Old description.", "public"))
	f.pds = pds
	return pds
}

// assertGroupKept asserts communityDID's Group is not deleted, has no
// Delete enqueued and is still served.
func assertGroupKept(t *testing.T, f *recordsFixture, communityDID, msg string) {
	t.Helper()
	assert.False(t, hostedStateOf(t, f.db, communityDID).Deleted, "%s: the Group is not deleted", msg)
	assert.Empty(t, groupDeliveryInboxesOfKind(t, f.db, communityDID, "Delete"), "%s: no Delete is enqueued", msg)
	assertGroupServed(t, f.svc, communityDID, msg+": the Group is still served")
}

// assertUpdateGroupDeleted asserts updateCommunity's Group is deleted: one
// Delete row per follower inbox and a tombstoned actor URL.
func assertUpdateGroupDeleted(t *testing.T, f *recordsFixture, msg string) {
	t.Helper()
	assert.Equal(t, []string{"https://a.test/inbox", "https://b.test/inbox"},
		groupDeliveryInboxesOfKind(t, f.db, updateCommunity, "Delete"), "%s: one Delete row per follower inbox", msg)
	assertGroupTombstoned(t, f.svc, updateCommunity, "https://coves.social/ap/actor/did:plc:u1communitygroup")
}

// TestReconcile_NotFoundWithProfileOnPDSKeepsGroup (B1): a minted, followed
// Group whose community.get answers NotFound while its PDS still serves the
// profile record is not deleted by the start reconcile; once the PDS
// answers RecordNotFound, RetryFailedReconciles alone deletes it.
func TestReconcile_NotFoundWithProfileOnPDSKeepsGroup(t *testing.T) {
	f := newUpdateFixture(t)
	require.True(t, federating(t, f.db, updateCommunity), "setup: the reconciled Group federates")
	f.appView.unlist(updateCommunity)
	f.appView.setGetFault(updateCommunity, getNotFound)
	pds := attachProfilePDS(t, f)
	reconciler := restartedAnnouncingReconciler(t, f)

	require.Error(t, reconciler.Reconcile(t.Context()), "an AppView NotFound the PDS contradicts is a reconcile failure")
	assertGroupKept(t, f, updateCommunity, "the PDS still serves the profile")

	pds.answerRecordNotFound()
	require.NoError(t, reconciler.RetryFailedReconciles(t.Context()))
	assertUpdateGroupDeleted(t, f, "the retry finds the profile gone")
}

// TestReconcile_NotFoundWithoutPDSConfirmationKeepsGroup (B3): a minted
// Group whose community.get answers NotFound is not deleted when its PDS
// gives no deletion answer: a getRepoStatus failure or an unusable body, a
// repo that is taken down, suspended or deactivated, a profile record taken
// down but still in the repo (its sync.getRecord proof includes it), a
// sync.getRecord failure (even one whose body names RecordNotFound) or a
// proof that does not verify, a redirect off the PDS the DID document
// names, a timeout, an unresolvable PDS, or no PDS resolver at all. Each is
// a reconcile error counted as a NotFound and a failure. The community stays
// recorded, so once the PDS proves the profile absent from an active repo
// RetryFailedReconciles (no new full reconcile) deletes it.
func TestReconcile_NotFoundWithoutPDSConfirmationKeepsGroup(t *testing.T) {
	const invalidRequest = `{"error":"InvalidRequest","message":"Could not locate record"}`
	for _, row := range []struct {
		name    string
		arrange func(t *testing.T, f *recordsFixture, pds *fakePDS)
		// noPDS reconciles without a PDS resolver; there is nothing to
		// retry against, so the row has no retry half.
		noPDS bool
	}{
		{name: "profile record taken down, still in the repo", arrange: func(_ *testing.T, _ *recordsFixture, pds *fakePDS) {
			pds.takeDownProfile()
		}},
		{name: "sync.getRecord 500 with a RecordNotFound body", arrange: func(_ *testing.T, _ *recordsFixture, pds *fakePDS) {
			pds.setProfile(nil)
			pds.setSyncGetRecordAnswer(http.StatusInternalServerError, `{"error":"RecordNotFound"}`)
		}},
		{name: "sync.getRecord 429 with a RecordNotFound body", arrange: func(_ *testing.T, _ *recordsFixture, pds *fakePDS) {
			pds.setProfile(nil)
			pds.setSyncGetRecordAnswer(http.StatusTooManyRequests, `{"error":"RecordNotFound"}`)
		}},
		{name: "sync.getRecord 400 RecordNotFound in an active repo", arrange: func(_ *testing.T, _ *recordsFixture, pds *fakePDS) {
			pds.setProfile(nil)
			pds.setSyncGetRecordAnswer(http.StatusBadRequest, `{"error":"RecordNotFound","message":"Could not locate record"}`)
		}},
		{name: "sync.getRecord 400 InvalidRequest in an active repo", arrange: func(_ *testing.T, _ *recordsFixture, pds *fakePDS) {
			pds.setProfile(nil)
			pds.setSyncGetRecordAnswer(http.StatusBadRequest, invalidRequest)
		}},
		{name: "sync.getRecord 500", arrange: func(_ *testing.T, _ *recordsFixture, pds *fakePDS) {
			pds.setGetRecordAnswer(http.StatusInternalServerError, `{"error":"InternalServerError","message":"Internal Server Error"}`)
		}},
		{name: "sync.getRecord answers JSON, not a CAR", arrange: func(_ *testing.T, _ *recordsFixture, pds *fakePDS) {
			pds.setProfile(nil)
			pds.setSyncGetRecordAnswer(http.StatusOK, `{"records":[]}`)
		}},
		{name: "forged absence proof whose root block does not hash to its CID", arrange: func(_ *testing.T, _ *recordsFixture, pds *fakePDS) {
			pds.setProofFault(proofTampered)
		}},
		{name: "absence proof missing a node on the path", arrange: func(_ *testing.T, _ *recordsFixture, pds *fakePDS) {
			pds.setProfile(nil)
			pds.setProofFault(proofMissingNode)
		}},
		{name: "absence proof from another repo's commit", arrange: func(_ *testing.T, _ *recordsFixture, pds *fakePDS) {
			pds.setProfile(nil)
			pds.setProofFault(proofOtherDID)
		}},
		{name: "proof whose nodes repeat a child CID", arrange: func(_ *testing.T, _ *recordsFixture, pds *fakePDS) {
			pds.setProfile(nil)
			pds.setProofFault(proofRepeatedChild)
		}},
		{name: "sync.getRecord hangs past the client timeout", arrange: func(_ *testing.T, f *recordsFixture, pds *fakePDS) {
			f.httpClient = ap.NewGuardedHTTPClient(true, 300*time.Millisecond)
			pds.hangGetRecord()
		}},
		{name: "getRepoStatus 500", arrange: func(_ *testing.T, _ *recordsFixture, pds *fakePDS) {
			pds.setProfile(nil)
			pds.setRepoStatus(http.StatusInternalServerError, `{"error":"InternalServerError","message":"Internal Server Error"}`)
		}},
		{name: "getRepoStatus 429", arrange: func(_ *testing.T, _ *recordsFixture, pds *fakePDS) {
			pds.setProfile(nil)
			pds.setRepoStatus(http.StatusTooManyRequests, `{"error":"RateLimitExceeded","message":"Rate Limit Exceeded"}`)
		}},
		{name: "getRepoStatus 400 InvalidRequest", arrange: func(_ *testing.T, _ *recordsFixture, pds *fakePDS) {
			pds.setProfile(nil)
			pds.setRepoStatus(http.StatusBadRequest, invalidRequest)
		}},
		{name: "getRepoStatus 500 with a RepoNotFound body", arrange: func(_ *testing.T, _ *recordsFixture, pds *fakePDS) {
			pds.setRepoStatus(http.StatusInternalServerError, `{"error":"RepoNotFound"}`)
		}},
		{name: "getRepoStatus deleted without active", arrange: func(_ *testing.T, _ *recordsFixture, pds *fakePDS) {
			pds.setRepoStatus(http.StatusOK, `{"did":"did:plc:u1communitygroup","status":"deleted"}`)
		}},
		{name: "getRepoStatus deleted for another DID", arrange: func(_ *testing.T, _ *recordsFixture, pds *fakePDS) {
			pds.setRepoStatus(http.StatusOK, `{"did":"did:plc:someoneelsesrepo","active":false,"status":"deleted"}`)
		}},
		{name: "takendown repo", arrange: func(_ *testing.T, _ *recordsFixture, pds *fakePDS) {
			pds.setProfile(nil)
			pds.setRepoStatus(http.StatusOK, `{"did":"did:plc:u1communitygroup","active":false,"status":"takendown"}`)
		}},
		{name: "suspended repo", arrange: func(_ *testing.T, _ *recordsFixture, pds *fakePDS) {
			pds.setProfile(nil)
			pds.setRepoStatus(http.StatusOK, `{"did":"did:plc:u1communitygroup","active":false,"status":"suspended"}`)
		}},
		{name: "deactivated repo", arrange: func(_ *testing.T, _ *recordsFixture, pds *fakePDS) {
			pds.setProfile(nil)
			pds.setRepoStatus(http.StatusOK, `{"did":"did:plc:u1communitygroup","active":false,"status":"deactivated"}`)
		}},
		{name: "getRepoStatus redirected to another host that has no such repo", arrange: func(t *testing.T, _ *recordsFixture, pds *fakePDS) {
			other := newFakePDS(t, "did:plc:someoneelsesrepo")
			pds.redirect("com.atproto.sync.getRepoStatus", other.server.URL)
		}},
		{name: "sync.getRecord redirected to another host proving absence", arrange: func(t *testing.T, _ *recordsFixture, pds *fakePDS) {
			other := newFakePDS(t, updateCommunity)
			pds.redirect("com.atproto.sync.getRecord", other.server.URL)
		}},
		{name: "PDS not resolvable", arrange: func(_ *testing.T, _ *recordsFixture, pds *fakePDS) {
			pds.setResolveErr(stderrors.New("resolve did:plc:u1communitygroup: DID document not found"))
		}},
		{name: "no PDS resolver", noPDS: true, arrange: func(_ *testing.T, f *recordsFixture, _ *fakePDS) {
			f.pds = nil
		}},
	} {
		t.Run(row.name, func(t *testing.T) {
			f := newUpdateFixture(t)
			require.True(t, federating(t, f.db, updateCommunity), "setup: the reconciled Group federates")
			f.appView.unlist(updateCommunity)
			f.appView.setGetFault(updateCommunity, getNotFound)
			pds := attachProfilePDS(t, f)
			row.arrange(t, f, pds)
			reconciler := restartedAnnouncingReconciler(t, f)

			notFoundBefore, failuresBefore := hostedcommunities.ReconcileNotFound(), hostedcommunities.ReconcileFailures()
			require.Error(t, reconciler.Reconcile(t.Context()), "an AppView NotFound the PDS does not confirm is a reconcile failure")
			assert.Equal(t, int64(1), hostedcommunities.ReconcileNotFound()-notFoundBefore, "not-found counter delta")
			assert.Equal(t, int64(1), hostedcommunities.ReconcileFailures()-failuresBefore, "failure counter delta")
			assertGroupKept(t, f, updateCommunity, "the PDS did not confirm the deletion")
			if row.noPDS {
				return
			}

			pds.answerRecordNotFound()
			require.NoError(t, reconciler.RetryFailedReconciles(t.Context()))
			assertUpdateGroupDeleted(t, f, "the retry finds the profile gone")
		})
	}
}

// TestReconcile_AppViewOutageKeepsEveryGroup (B4): two minted Groups whose
// community.get both answer NotFound while both profile records exist on
// their PDS (an AppView outage) are both kept by the start reconcile.
func TestReconcile_AppViewOutageKeepsEveryGroup(t *testing.T) {
	const (
		communityOne = "did:plc:b4communityone"
		communityTwo = "did:plc:b4communitytwo"
		owner        = "did:plc:b4owner"
	)
	community := func(did, handle, name string) *fakeCommunity {
		return &fakeCommunity{
			DID: did, Handle: handle, Name: name, HostedBy: instanceDID,
			ListVisibility: "public", GetVisibility: "public",
			Roster: []fakeRole{{Subject: owner, Role: "owner", CreatedAt: "2026-11-01T00:00:00Z"}},
		}
	}
	f := newAnnouncingFixture(t,
		fakeResolver{
			communityOne: "c-b4one.coves.social",
			communityTwo: "c-b4two.coves.social",
			owner:        "b4owner.coves.social",
		},
		community(communityOne, "c-b4one.coves.social", "b4one"),
		community(communityTwo, "c-b4two.coves.social", "b4two"))
	require.NoError(t, f.reconciler.Reconcile(t.Context()))
	pds := newFakePDS(t, communityOne)
	for _, did := range []string{communityOne, communityTwo} {
		require.True(t, federating(t, f.db, did), "setup: %s's Group federates", did)
		seedGroupFollowers(t, f.db, did)
		f.appView.unlist(did)
		f.appView.setGetFault(did, getNotFound)
		pds.setRepoProfile(did, profileRecord("b4", "B4", "Still here.", instanceDID, "public"))
	}
	f.pds = pds

	require.Error(t, restartedAnnouncingReconciler(t, f).Reconcile(t.Context()), "unconfirmed NotFounds are reconcile failures")

	assertGroupKept(t, f, communityOne, "an AppView outage")
	assertGroupKept(t, f, communityTwo, "an AppView outage")
}

// TestReconcile_PDSReadDoesNotBlockConsumerAndStaleAnswerDeletesNothing
// (B5): the reconcile's PDS read runs outside the community's lock, so a
// community.profile update the consumer handles while that read is held
// completes; the reconcile then writes nothing from its stale read (the
// PDS's RecordNotFound arrived after the update), and the community stays
// recorded, so RetryFailedReconciles later deletes it.
func TestReconcile_PDSReadDoesNotBlockConsumerAndStaleAnswerDeletesNothing(t *testing.T) {
	f := newUpdateFixture(t)
	require.True(t, federating(t, f.db, updateCommunity), "setup: the reconciled Group federates")
	f.appView.unlist(updateCommunity)
	f.appView.setGetFault(updateCommunity, getNotFound)
	pds := attachProfilePDS(t, f)
	// The client outlasts every bounded wait below, so a PDS read held under
	// the community's lock cannot time out and free the update in time.
	f.httpClient = ap.NewGuardedHTTPClient(true, time.Minute)
	reconciler := restartedAnnouncingReconciler(t, f)
	arrived, release := pds.holdGetRecord()
	t.Cleanup(release)

	reconciled := make(chan error, 1)
	go func() { reconciled <- reconciler.Reconcile(t.Context()) }()
	select {
	case <-arrived:
	case err := <-reconciled:
		t.Fatalf("the reconcile finished without reading the community's PDS (err %v)", err)
	case <-time.After(10 * time.Second):
		t.Fatal("the reconcile never read the community's PDS")
	}

	updated := make(chan error, 1)
	go func() {
		updated <- reconciler.HandleCommunityRecord(t.Context(), updateCommunity, collectionProfile, "self", "update",
			updateRecord("New Name", "Old description.", "public"))
	}()
	select {
	case err := <-updated:
		require.NoError(t, err, "the profile update is applied")
	case <-time.After(10 * time.Second):
		t.Fatal("the profile update waited on the reconcile's held PDS read")
	}

	pds.answerRecordNotFound()
	release()
	select {
	case err := <-reconciled:
		_ = err // a community changed mid-reconcile is retried, not reported
	case <-time.After(10 * time.Second):
		t.Fatal("the reconcile did not return after the PDS read was released")
	}
	assertGroupKept(t, f, updateCommunity, "the reconcile's read predates the profile update")

	require.NoError(t, reconciler.RetryFailedReconciles(t.Context()))
	assertUpdateGroupDeleted(t, f, "the retry reads the community afresh")
}

// Final review r8 owner decision (the PDS is the source of truth): Coves
// ignores a deleted account event, so community.get keeps answering 200 for
// a community whose account its PDS deleted. A queued account change asks
// the community's PDS first, whatever community.get answers, and deletes
// the Group through the PDS-proof path: a repo gone (getRepoStatus
// RepoNotFound) or a profile record the sync.getRecord proof shows absent.
func TestCommunityAccountChanged_PDSDeletionDeletesGroupTheAppViewStillServes(t *testing.T) {
	for _, row := range []struct {
		name    string
		arrange func(pds *fakePDS)
	}{
		{name: "repo gone", arrange: func(pds *fakePDS) { pds.deleteRepo() }},
		{name: "profile record proven absent", arrange: func(pds *fakePDS) { pds.answerRecordNotFound() }},
	} {
		t.Run(row.name, func(t *testing.T) {
			f := newUpdateFixture(t)
			require.True(t, federating(t, f.db, updateCommunity), "setup: the reconciled Group federates")
			pds := attachProfilePDS(t, f)
			row.arrange(pds)
			reconciler := restartedAnnouncingReconciler(t, f)

			require.NoError(t, reconciler.CommunityAccountChanged(t.Context(), updateCommunity))
			require.NoError(t, reconciler.RetryFailedReconciles(t.Context()))
			assertUpdateGroupDeleted(t, f, "the PDS proves the deletion while community.get answers 200")
		})
	}
}

// The negative of the test above: a queued account change whose PDS still
// holds the repo and its profile record (or whose repo or record is only
// taken down or deactivated) leaves the Group, which the AppView's 200
// reconciles as before. A PDS that gives no verified answer (unreachable,
// unresolvable, a proof that does not verify) also deletes nothing; the
// change stays queued, so the next retry asks the PDS again and deletes
// once it proves the deletion.
func TestCommunityAccountChanged_NoPDSDeletionProofKeepsGroup(t *testing.T) {
	for _, row := range []struct {
		name    string
		arrange func(pds *fakePDS)
		// unverified rows are a reconcile failure that stays queued.
		unverified bool
	}{
		{name: "repo and profile record held", arrange: func(*fakePDS) {}},
		{name: "profile record taken down, still in the repo", arrange: func(pds *fakePDS) { pds.takeDownProfile() }},
		{name: "deactivated repo", arrange: func(pds *fakePDS) {
			pds.setRepoStatus(http.StatusOK, `{"did":"did:plc:u1communitygroup","active":false,"status":"deactivated"}`)
		}},
		{name: "takendown repo", arrange: func(pds *fakePDS) {
			pds.setRepoStatus(http.StatusOK, `{"did":"did:plc:u1communitygroup","active":false,"status":"takendown"}`)
		}},
		{name: "getRepoStatus 500", unverified: true, arrange: func(pds *fakePDS) {
			pds.setRepoStatus(http.StatusInternalServerError, `{"error":"InternalServerError","message":"Internal Server Error"}`)
		}},
		{name: "PDS not resolvable", unverified: true, arrange: func(pds *fakePDS) {
			pds.setResolveErr(stderrors.New("resolve did:plc:u1communitygroup: DID document not found"))
		}},
		{name: "forged absence proof", unverified: true, arrange: func(pds *fakePDS) { pds.setProofFault(proofTampered) }},
	} {
		t.Run(row.name, func(t *testing.T) {
			f := newUpdateFixture(t)
			require.True(t, federating(t, f.db, updateCommunity), "setup: the reconciled Group federates")
			pds := attachProfilePDS(t, f)
			row.arrange(pds)
			reconciler := restartedAnnouncingReconciler(t, f)

			require.NoError(t, reconciler.CommunityAccountChanged(t.Context(), updateCommunity))
			err := reconciler.RetryFailedReconciles(t.Context())
			if !row.unverified {
				require.NoError(t, err, "a PDS that holds the community answers; the AppView reconciles it")
				assertGroupKept(t, f, updateCommunity, "the PDS does not prove the deletion")
				assert.Equal(t, 0, pendingAccountChecks(t, f, updateCommunity),
					"a check the PDS answered by holding the community is cleared")
				return
			}
			require.Error(t, err, "a PDS with no verified answer is a reconcile failure")
			assertGroupKept(t, f, updateCommunity, "the PDS gave no verified answer")

			pds.answerRecordNotFound()
			require.NoError(t, reconciler.RetryFailedReconciles(t.Context()))
			assertUpdateGroupDeleted(t, f, "the queued account change asks the PDS again")
		})
	}
}

// Final review r9 R9-1: the account change is queued durably before the
// consumer acknowledges the #account frame, so a restart before its PDS
// check succeeds loses nothing. The frame's PDS check fails (the PDS gives
// no verified answer), Tidepool restarts, and once the PDS proves the
// deletion the restarted reconciler deletes the Group, from its start
// reconcile or from its first retry tick, while community.get still answers
// 200.
func TestCommunityAccountChanged_PendingPDSCheckSurvivesRestart(t *testing.T) {
	for _, row := range []struct {
		name  string
		drain func(t *testing.T, reconciler *hostedcommunities.Reconciler) error
	}{
		{name: "start reconcile", drain: func(t *testing.T, reconciler *hostedcommunities.Reconciler) error {
			return reconciler.Reconcile(t.Context())
		}},
		{name: "first retry tick", drain: func(t *testing.T, reconciler *hostedcommunities.Reconciler) error {
			return reconciler.RetryFailedReconciles(t.Context())
		}},
	} {
		t.Run(row.name, func(t *testing.T) {
			f := newUpdateFixture(t)
			require.True(t, federating(t, f.db, updateCommunity), "setup: the reconciled Group federates")
			pds := attachProfilePDS(t, f)
			pds.setRepoStatus(http.StatusInternalServerError, `{"error":"InternalServerError","message":"Internal Server Error"}`)
			before := restartedAnnouncingReconciler(t, f)

			require.NoError(t, before.CommunityAccountChanged(t.Context(), updateCommunity))
			require.Error(t, before.RetryFailedReconciles(t.Context()), "the PDS gives no verified answer")
			assertGroupKept(t, f, updateCommunity, "the PDS gave no verified answer before the restart")

			pds.answerRecordNotFound()
			pds.deleteRepo()
			after := restartedAnnouncingReconciler(t, f)
			require.NoError(t, row.drain(t, after))
			assertUpdateGroupDeleted(t, f, "the restarted reconciler asks the PDS again")

			require.NoError(t, after.RetryFailedReconciles(t.Context()))
			assert.Equal(t, 0, pendingAccountChecks(t, f, updateCommunity),
				"a check the PDS answered is not asked again")
		})
	}
}

// pendingAccountChecks counts communityDID's queued account checks.
func pendingAccountChecks(t *testing.T, f *recordsFixture, communityDID string) int {
	t.Helper()
	var n int
	require.NoError(t, f.db.QueryRowContext(t.Context(),
		`SELECT count(*) FROM hosted_community_account_checks WHERE community_did = $1`, communityDID).Scan(&n))
	return n
}
