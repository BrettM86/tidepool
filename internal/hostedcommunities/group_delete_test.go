package hostedcommunities_test

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/hostedcommunities"
	"tidepool/internal/store"
)

// assertGroupTombstoned asserts the Group's actor URL answers 410 with a
// Tombstone of the Group.
func assertGroupTombstoned(t *testing.T, svc http.Handler, communityDID, actorID string) {
	t.Helper()
	rec := serveOnUserOrigin(svc, http.MethodGet, "/ap/actor/"+communityDID)
	require.Equal(t, http.StatusGone, rec.Code, "a deleted Group answers 410; body=%s", rec.Body.String())
	var doc map[string]any
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &doc), "body=%s", rec.Body.String())
	assert.Equal(t, "Tombstone", doc["type"])
	assert.Equal(t, actorID, doc["id"])
	assert.Equal(t, "Group", doc["formerType"])
}

// assertGroupServed asserts the Group's actor URL still answers 200.
func assertGroupServed(t *testing.T, svc http.Handler, communityDID, msg string) {
	t.Helper()
	rec := serveOnUserOrigin(svc, http.MethodGet, "/ap/actor/"+communityDID)
	assert.Equal(t, http.StatusOK, rec.Code, "%s; body=%s", msg, rec.Body.String())
}

// assertOneGroupDelete asserts inbox received exactly one activity, the
// Group's Announce, signed with the Group key, of the service moderation
// Person's Delete of the Group, naming the Group by its id and carrying no
// summary (with one Lemmy reads a removal).
func assertOneGroupDelete(t *testing.T, host string, inbox *verifyingInbox) {
	t.Helper()
	posts := inbox.received()
	require.Len(t, posts, 1, "%s receives exactly one activity", host)
	deletion := announcedLifecycle(t, host, posts[0], updateActorID, "Delete")
	assert.Equal(t, updateActorID, deletion["object"], "%s: the Delete's object is the Group's id", host)
	assert.NotContains(t, deletion, "summary", host)
}

// TestHandleCommunityRecord_ProfileDeleteDeletesGroup (B5): deleting a
// federating Group's profile record cancels the Group's pending Announce,
// delivers one Delete{Group} to each follower inbox, tombstones the actor URL
// and leaves only the Person of the same name in WebFinger.
func TestHandleCommunityRecord_ProfileDeleteDeletesGroup(t *testing.T) {
	const (
		namesake   = "did:plc:u1namesake"
		announceID = "https://coves.social/ap/activity/b5-announce"
	)
	f := newUpdateFixture(t)
	require.True(t, federating(t, f.db, updateCommunity), "setup: the reconciled Group federates")
	inboxA, inboxB, client := serveGroupFollowerInboxes(t, f.db, updateCommunity)

	person, err := f.svc.CreateActorForDID(t.Context(), namesake, "u1group.coves.social")
	require.NoError(t, err)
	require.Equal(t, "https://coves.social/ap/actor/did:plc:u1namesake", person.ActorID)

	tx, err := f.db.BeginTx(t.Context(), nil)
	require.NoError(t, err)
	require.NoError(t, newGroupEnqueuer(t, f.db).EnqueueGroupDelivery(t.Context(), tx, updateCommunity, updateActorID,
		&ap.Object{
			Context: json.RawMessage(`"https://www.w3.org/ns/activitystreams"`),
			ID:      announceID,
			Type:    "Announce",
			Actor:   &ap.Object{ID: updateActorID},
			Object:  &ap.Object{ID: "https://coves.social/ap/activity/b5-create"},
		}, []string{followerInboxA}))
	require.NoError(t, tx.Commit())

	f.profile(t, updateCommunity, "delete", nil)
	drainGroupDeliveries(t, f.db, f.svc, client)

	announce, err := store.NewOutboundDeliveries(f.db).Get(t.Context(), announceID, followerInboxA)
	require.NoError(t, err)
	assert.Equal(t, store.DeliveryStateCancelled, announce.State, "the pending Announce is cancelled")
	assert.Equal(t, store.CancelClassGroupNotFederating, announce.LastErrorClass)

	assertOneGroupDelete(t, "a.test", inboxA)
	assertOneGroupDelete(t, "b.test", inboxB)
	assertGroupTombstoned(t, f.svc, updateCommunity, "https://coves.social/ap/actor/did:plc:u1communitygroup")

	rec := serveOnUserOrigin(f.svc, http.MethodGet,
		"/.well-known/webfinger?resource="+url.QueryEscape("acct:u1group@coves.social"))
	require.Equal(t, http.StatusOK, rec.Code, "the Person still answers WebFinger; body=%s", rec.Body.String())
	var jrd ap.WebFingerResponse
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &jrd), "body=%s", rec.Body.String())
	hrefs := map[string]bool{}
	for _, link := range jrd.Links {
		if link.Rel == "self" {
			hrefs[link.Href] = true
		}
	}
	assert.Equal(t, map[string]bool{"https://coves.social/ap/actor/did:plc:u1namesake": true}, hrefs,
		"WebFinger lists only the Person")
}

// TestReconcile_PDSConfirmedDeletionDeletesGroupOnce (08b B2, was B6): a
// community deleted while Tidepool was down (absent from community.list,
// community.get answers an XRPC NotFound) whose own PDS confirms the
// deletion is deleted by the restart reconcile; two more restarts announce
// nothing further. The PDS confirms it by answering getRepoStatus with the
// repo gone (RepoNotFound) or its account status deleted, or, for an active
// repo, with a sync.getRecord proof of the profile record's absence.
func TestReconcile_PDSConfirmedDeletionDeletesGroupOnce(t *testing.T) {
	for _, row := range []struct {
		name    string
		arrange func(pds *fakePDS)
	}{
		{"sync.getRecord proves the profile absent from an active repo", func(pds *fakePDS) {
			pds.setProfile(nil)
		}},
		{"getRepoStatus RepoNotFound", func(pds *fakePDS) {
			pds.deleteRepo()
		}},
		{"getRepoStatus status deleted", func(pds *fakePDS) {
			pds.setRepoStatus(http.StatusOK, `{"did":"did:plc:u1communitygroup","active":false,"status":"deleted"}`)
		}},
	} {
		t.Run(row.name, func(t *testing.T) {
			f := newUpdateFixture(t)
			require.True(t, federating(t, f.db, updateCommunity), "setup: the reconciled Group federates")
			inboxA, inboxB, client := serveGroupFollowerInboxes(t, f.db, updateCommunity)
			f.appView.unlist(updateCommunity)
			f.appView.setGetFault(updateCommunity, getNotFound)
			row.arrange(attachProfilePDS(t, f))

			for range 3 {
				require.NoError(t, restartedAnnouncingReconciler(t, f).Reconcile(t.Context()))
				drainGroupDeliveries(t, f.db, f.svc, client)
			}

			assertOneGroupDelete(t, "a.test", inboxA)
			assertOneGroupDelete(t, "b.test", inboxB)
			assert.Equal(t, []string{"https://a.test/inbox", "https://b.test/inbox"},
				groupDeliveryInboxesOfKind(t, f.db, updateCommunity, "Delete"), "one Delete row per follower inbox")
			assertGroupTombstoned(t, f.svc, updateCommunity, "https://coves.social/ap/actor/did:plc:u1communitygroup")
		})
	}
}

// TestReconcile_UnlistedCommunityIsNotDeletedWithoutNotFound (B7): a
// community absent from community.list is not deleted when community.get
// answers it removed, fails, or answers a 404 that is not an XRPC NotFound.
func TestReconcile_UnlistedCommunityIsNotDeletedWithoutNotFound(t *testing.T) {
	for _, row := range []struct {
		name   string
		mutate func(f *recordsFixture)
		// failed is whether the reconcile reports the community's read as
		// failed.
		failed bool
	}{
		{"status removed", func(f *recordsFixture) { f.appView.setStatus(updateCommunity, "removed") }, false},
		{"server error", func(f *recordsFixture) { f.appView.setGetFault(updateCommunity, getServerError) }, true},
		{"404 with an HTML body", func(f *recordsFixture) { f.appView.setGetFault(updateCommunity, getNotFoundHTML) }, true},
	} {
		t.Run(row.name, func(t *testing.T) {
			f := newUpdateFixture(t)
			f.appView.unlist(updateCommunity)
			row.mutate(f)

			err := restartedAnnouncingReconciler(t, f).Reconcile(t.Context())
			if row.failed {
				assert.Error(t, err, "a failed read is reported")
			} else {
				assert.NoError(t, err)
			}

			assert.Empty(t, groupDeliveryInboxesOfKind(t, f.db, updateCommunity, "Delete"), "no Delete is enqueued")
			assert.False(t, hostedStateOf(t, f.db, updateCommunity).Deleted, "the Group is not deleted")
			assertGroupServed(t, f.svc, updateCommunity, "the Group is still served")
		})
	}
}

// TestHandleCommunityRecord_FailedDeleteEnqueueKeepsGroup (B10b): a failure
// enqueueing the Delete{Group} fails the event and leaves the Group
// undeleted; processing the delete again announces it and tombstones the
// Group.
func TestHandleCommunityRecord_FailedDeleteEnqueueKeepsGroup(t *testing.T) {
	f := newUpdateFixture(t)
	restore := failWrites(t, f.db, "fail_group_delete_delivery", "outbound_deliveries", "true")

	err := f.reconciler.HandleCommunityRecord(t.Context(), updateCommunity, collectionProfile, "self", "delete", nil)
	require.Error(t, err, "a failed enqueue fails the event so it is retried")
	assertGroupServed(t, f.svc, updateCommunity, "the deletion rolled back")
	assert.False(t, hostedStateOf(t, f.db, updateCommunity).Deleted, "the deletion rolled back")

	restore()
	f.profile(t, updateCommunity, "delete", nil)
	assert.Equal(t, []string{"https://a.test/inbox", "https://b.test/inbox"},
		groupDeliveryInboxesOfKind(t, f.db, updateCommunity, "Delete"), "the retry announces the Delete to each follower inbox")
	assertGroupTombstoned(t, f.svc, updateCommunity, "https://coves.social/ap/actor/did:plc:u1communitygroup")
}

// TestHandleCommunityRecord_ProfileDeleteWithoutFollowers (B11): a Group
// nobody follows is still deleted, and nothing is enqueued.
func TestHandleCommunityRecord_ProfileDeleteWithoutFollowers(t *testing.T) {
	const (
		community = "did:plc:u11communitylonely"
		owner     = "did:plc:u11owner"
	)
	f := newAnnouncingFixture(t,
		fakeResolver{community: "c-u11lonely.coves.social", owner: "u11owner.coves.social"},
		&fakeCommunity{
			DID: community, Handle: "c-u11lonely.coves.social", Name: "u11lonely", HostedBy: instanceDID,
			ListVisibility: "public", GetVisibility: "public",
			Roster: []fakeRole{{Subject: owner, Role: "owner", CreatedAt: "2026-11-01T00:00:00Z"}},
		})
	require.NoError(t, f.reconciler.Reconcile(t.Context()))
	require.True(t, federating(t, f.db, community), "setup: the reconciled Group federates")

	f.profile(t, community, "delete", nil)

	assertGroupTombstoned(t, f.svc, community, "https://coves.social/ap/actor/did:plc:u11communitylonely")
	assert.Empty(t, groupDeliveryInboxes(t, f.db, community), "no delivery rows are written")
}

// TestHandleCommunityRecord_ProfileDeleteAtOtherKeyKeepsGroup (B12): a
// community.profile delete at a record key other than self is not the
// community's profile and leaves the Group servable.
func TestHandleCommunityRecord_ProfileDeleteAtOtherKeyKeepsGroup(t *testing.T) {
	f := newUpdateFixture(t)

	// Whether the event is skipped or handled is not this test's concern;
	// the Group must survive it either way.
	_ = f.reconciler.HandleCommunityRecord(t.Context(), updateCommunity, collectionProfile, "other", "delete", nil)

	assertGroupServed(t, f.svc, updateCommunity, "a profile delete at another key keeps the Group")
	assert.False(t, hostedStateOf(t, f.db, updateCommunity).Deleted)
	assert.Empty(t, groupDeliveryInboxesOfKind(t, f.db, updateCommunity, "Delete"), "no Delete is enqueued")
}

// TestHandleCommunityRecord_ProfileWriteOfDeletedGroupIsIgnored: a profile
// create or update replayed after the Group was deleted is claimed (no error,
// so it never dead-letters) and changes nothing: the Group stays deleted and
// its row keeps the profile it had.
func TestHandleCommunityRecord_ProfileWriteOfDeletedGroupIsIgnored(t *testing.T) {
	for _, operation := range []string{"create", "update"} {
		t.Run(operation, func(t *testing.T) {
			f := newUpdateFixture(t)
			f.profile(t, updateCommunity, "delete", nil)
			requestsBefore := f.appView.requestCount()

			f.profile(t, updateCommunity, operation, updateRecord("Old Name", "Written after the deletion.", "public"))

			state, err := store.NewHostedCommunities(f.db).GetFederationState(t.Context(), updateCommunity)
			require.NoError(t, err)
			require.NotNil(t, state.Community.DeletedAt, "the Group stays deleted")
			assert.Equal(t, "Old description.", state.Community.Description, "the deleted row is not written")
			assert.Equal(t, requestsBefore, f.appView.requestCount(), "nothing is read from the AppView")
			assertGroupTombstoned(t, f.svc, updateCommunity, updateActorID)
		})
	}
}

// TestReconcile_LaggingViewOfDeletedGroupWritesNothing: a community whose
// Group was deleted but that community.list and community.get still serve
// (an AppView that has not caught up) is not written or minted again.
func TestReconcile_LaggingViewOfDeletedGroupWritesNothing(t *testing.T) {
	f := newUpdateFixture(t)
	f.profile(t, updateCommunity, "delete", nil)
	f.appView.edit(updateCommunity, func(c *fakeCommunity) { c.Description = "A lagging view." })

	require.NoError(t, restartedAnnouncingReconciler(t, f).Reconcile(t.Context()))

	state, err := store.NewHostedCommunities(f.db).GetFederationState(t.Context(), updateCommunity)
	require.NoError(t, err)
	require.NotNil(t, state.Community.DeletedAt, "the Group stays deleted")
	assert.Equal(t, "Old description.", state.Community.Description, "the deleted row is not written")
	assertGroupTombstoned(t, f.svc, updateCommunity, updateActorID)
}

// TestRefreshSubscriberCounts_SkipsDeletedGroups: a deleted Group's
// subscriber count is never refreshed, so its community.get is not called.
func TestRefreshSubscriberCounts_SkipsDeletedGroups(t *testing.T) {
	f := newUpdateFixture(t)
	f.profile(t, updateCommunity, "delete", nil)
	later := newReconciler(t, hostedcommunities.Options{
		DB:         f.db,
		AppViewURL: f.appView.URL(),
		Personas:   f.svc,
		Resolver:   f.resolver,
		Now:        func() time.Time { return time.Now().Add(time.Hour) },
	})
	requestsBefore := f.appView.requestCount()
	failuresBefore := hostedcommunities.SubscriberRefreshFailures()

	require.NoError(t, later.RefreshSubscriberCounts(t.Context()))

	assert.Equal(t, requestsBefore, f.appView.requestCount(), "no community.get for a deleted Group")
	assert.Equal(t, failuresBefore, hostedcommunities.SubscriberRefreshFailures())
}

// I3 (final review): a Group deleted while the service moderation Person is
// absent is still deleted (the PDS is the source of truth), and its
// Delete{Group} is owed: the retry pass sends it once the service Person
// exists, and only once.
func TestHandleCommunityRecord_GroupDeleteWithServicePersonAbsentIsOwed(t *testing.T) {
	f := newUpdateFixture(t)
	require.True(t, federating(t, f.db, updateCommunity), "setup: the reconciled Group federates")
	inboxA, inboxB, client := serveGroupFollowerInboxes(t, f.db, updateCommunity)
	_, err := f.db.ExecContext(t.Context(), `DELETE FROM ap_actors WHERE did = 'did:tidepool:moderation'`)
	require.NoError(t, err, "setup: the service moderation Person is absent")

	f.profile(t, updateCommunity, "delete", nil)
	require.NoError(t, f.reconciler.RetryOwedModeration(t.Context()))
	drainGroupDeliveries(t, f.db, f.svc, client)
	assertGroupTombstoned(t, f.svc, updateCommunity, "https://coves.social/ap/actor/did:plc:u1communitygroup")
	assert.Empty(t, inboxA.received(), "nobody can act the Delete yet")
	assert.Empty(t, inboxB.received(), "nobody can act the Delete yet")

	_, err = f.svc.EnsureModerationPerson(t.Context())
	require.NoError(t, err, "setup: the service moderation Person is back")
	for range 2 {
		require.NoError(t, f.reconciler.RetryOwedModeration(t.Context()))
		drainGroupDeliveries(t, f.db, f.svc, client)
	}
	assertOneGroupDelete(t, "a.test", inboxA)
	assertOneGroupDelete(t, "b.test", inboxB)
}

// TestRetryFailedReconciles_LaggingViewOfDeletedGroupKeepsItsState (final
// review suggestion): a community whose reconcile failed and whose Group was
// deleted before the retry is skipped by the retry: a lagging view that would
// freeze it (hostedBy elsewhere) or change its visibility and status is not
// written to the deleted row.
func TestRetryFailedReconciles_LaggingViewOfDeletedGroupKeepsItsState(t *testing.T) {
	f := newUpdateFixture(t)
	f.appView.setFailModerators(updateCommunity, true)
	require.Error(t, f.reconciler.Reconcile(t.Context()), "setup: the reconcile fails and is recorded for retry")
	f.profile(t, updateCommunity, "delete", nil)
	before, err := store.NewHostedCommunities(f.db).GetFederationState(t.Context(), updateCommunity)
	require.NoError(t, err)
	require.NotNil(t, before.Community.DeletedAt, "setup: the Group is deleted")
	f.appView.setFailModerators(updateCommunity, false)
	f.appView.edit(updateCommunity, func(c *fakeCommunity) {
		c.GetVisibility = "unlisted"
		c.Status = "removed"
		c.HostedBy = "did:web:other.example"
	})

	require.NoError(t, f.reconciler.RetryFailedReconciles(t.Context()))

	after, err := store.NewHostedCommunities(f.db).GetFederationState(t.Context(), updateCommunity)
	require.NoError(t, err)
	assert.Equal(t, before.Community.Visibility, after.Community.Visibility, "the deleted row's visibility is not written")
	assert.Equal(t, before.Community.FrozenAt, after.Community.FrozenAt, "the deleted row is not frozen")
	assert.Equal(t, before.Community.StatusRemoved, after.Community.StatusRemoved, "the deleted row's status is not written")
}

// N3 (final review r2): a Group's Delete{Group} whose deliveries were
// cancelled at claim because the switch was off by then is still owed: once
// the switch is back on, the retry pass sends it to every follower, once.
func TestRetryOwedModeration_ResendsAGroupDeleteCancelledWhileTheSwitchWasOff(t *testing.T) {
	f := newUpdateFixture(t)
	require.True(t, federating(t, f.db, updateCommunity), "setup: the reconciled Group federates")
	inboxA, inboxB, client := serveGroupFollowerInboxes(t, f.db, updateCommunity)

	f.profile(t, updateCommunity, "delete", nil)
	drainGroupDeliveriesWithSwitch(t, f.db, f.svc, client, false)
	assert.Empty(t, inboxA.received(), "nothing is sent while the switch is off")
	assert.Empty(t, inboxB.received(), "nothing is sent while the switch is off")
	groups, err := store.DeletedGroupsWithFollowers(t.Context(), f.db, "", 10)
	require.NoError(t, err)
	assert.Len(t, groups, 1, "the cancelled Delete is owed again")

	for range 2 {
		require.NoError(t, f.reconciler.RetryOwedModeration(t.Context()))
		drainGroupDeliveries(t, f.db, f.svc, client)
	}
	assertOneGroupDelete(t, "a.test", inboxA)
	assertOneGroupDelete(t, "b.test", inboxB)
	groups, err = store.DeletedGroupsWithFollowers(t.Context(), f.db, "", 10)
	require.NoError(t, err)
	assert.Empty(t, groups, "the revived Delete is marked enqueued, so it is not read again")
}

// S9 (final review r4): the owed Delete{Group} retry reads every deleted
// Group that owes one, not only the first page in DID order: a full page of
// Groups whose retry fails for good does not starve the Group after them.
func TestRetryOwedModeration_GroupDeletesBehindAFullPageOfFailuresAreSent(t *testing.T) {
	f := newUpdateFixture(t)
	require.True(t, federating(t, f.db, updateCommunity), "setup: the reconciled Group federates")
	inboxA, inboxB, client := serveGroupFollowerInboxes(t, f.db, updateCommunity)
	f.profile(t, updateCommunity, "delete", nil)
	drainGroupDeliveriesWithSwitch(t, f.db, f.svc, client, false)
	require.Empty(t, inboxA.received(), "setup: the Delete is cancelled at claim and owed")

	// 50 deleted Groups sorting before it whose retry always fails (their
	// actor id is no absolute URL).
	for i := range 50 {
		did := fmt.Sprintf("did:plc:a0starved%02d", i)
		_, err := f.db.ExecContext(t.Context(), `
			INSERT INTO hosted_communities
			SELECT (jsonb_populate_record(NULL::hosted_communities,
			        to_jsonb(hc) || jsonb_build_object('did', $2::text, 'actor_id', 'not a url ' || $2))).*
			FROM hosted_communities hc WHERE hc.did = $1`, updateCommunity, did)
		require.NoError(t, err)
		_, err = f.db.ExecContext(t.Context(), `
			INSERT INTO ap_actors
			SELECT (jsonb_populate_record(NULL::ap_actors,
			        to_jsonb(a) || jsonb_build_object('did', $2::text, 'actor_id', 'not a url ' || $2,
			                                          'local_part', $2::text))).*
			FROM ap_actors a WHERE a.did = $1`, updateCommunity, did)
		require.NoError(t, err)
		_, err = f.db.ExecContext(t.Context(), `
			INSERT INTO group_followers
			SELECT (jsonb_populate_record(NULL::group_followers,
			        to_jsonb(g) || jsonb_build_object('group_did', $2::text))).*
			FROM group_followers g WHERE g.group_did = $1`, updateCommunity, did)
		require.NoError(t, err)
	}
	groups, err := store.DeletedGroupsWithFollowers(t.Context(), f.db, "", 100)
	require.NoError(t, err)
	require.Len(t, groups, 51, "setup: 51 deleted Groups owe their Delete")

	require.Error(t, f.reconciler.RetryOwedModeration(t.Context()), "the failing Groups are reported")
	drainGroupDeliveries(t, f.db, f.svc, client)
	assertOneGroupDelete(t, "a.test", inboxA)
	assertOneGroupDelete(t, "b.test", inboxB)
}

// N3 (final review r2): a deleted Group whose Delete{Group} went out, or
// whose only remaining followers are ending their follow (removing), is not
// read again by the owed-Delete pass.
func TestDeletedGroupsWithFollowers_SkipsSentAndRemovingOnlyGroups(t *testing.T) {
	f := newUpdateFixture(t)
	require.True(t, federating(t, f.db, updateCommunity), "setup: the reconciled Group federates")
	_, _, client := serveGroupFollowerInboxes(t, f.db, updateCommunity)

	f.profile(t, updateCommunity, "delete", nil)
	drainGroupDeliveries(t, f.db, f.svc, client)
	groups, err := store.DeletedGroupsWithFollowers(t.Context(), f.db, "", 10)
	require.NoError(t, err)
	assert.Empty(t, groups, "a Group whose Delete went out owes nothing")

	_, err = f.db.ExecContext(t.Context(), `UPDATE hosted_communities SET group_delete_enqueued_at = NULL WHERE did = $1`,
		updateCommunity)
	require.NoError(t, err, "setup: the Delete is owed again")
	_, err = f.db.ExecContext(t.Context(), `UPDATE group_followers
		SET subscription_state = $2, follower_did = 'did:plc:u1follower',
		    subscription_uri = 'at://did:plc:u1follower/social.coves.community.subscription/' || md5(follower_actor_id)
		WHERE group_did = $1`, updateCommunity, store.SubscriptionRemoving)
	require.NoError(t, err, "setup: every follower is ending its follow")
	groups, err = store.DeletedGroupsWithFollowers(t.Context(), f.db, "", 10)
	require.NoError(t, err)
	assert.Empty(t, groups, "a Group whose only followers are removing owes no Delete")
}

// Final review r4 I6: the PDS deletes a community's account. The consumer
// hands the repo's #account frame to the reconcile
// (CommunityAccountChanged), and the next retry tick deletes the Group once
// its PDS proves the deletion: Delete{Group} reaches every follower inbox
// and the Group is tombstoned, with no restart.
func TestCommunityAccountChanged_PDSDeletionDeletesGroupOnTheNextTick(t *testing.T) {
	f := newUpdateFixture(t)
	require.True(t, federating(t, f.db, updateCommunity), "setup: the reconciled Group federates")
	inboxA, inboxB, client := serveGroupFollowerInboxes(t, f.db, updateCommunity)
	f.appView.unlist(updateCommunity)
	f.appView.setGetFault(updateCommunity, getNotFound)
	attachProfilePDS(t, f).deleteRepo()
	reconciler := restartedAnnouncingReconciler(t, f)

	require.NoError(t, reconciler.CommunityAccountChanged(t.Context(), updateCommunity))
	require.NoError(t, reconciler.RetryFailedReconciles(t.Context()))
	drainGroupDeliveries(t, f.db, f.svc, client)

	assertOneGroupDelete(t, "a.test", inboxA)
	assertOneGroupDelete(t, "b.test", inboxB)
	assertGroupTombstoned(t, f.svc, updateCommunity, "https://coves.social/ap/actor/did:plc:u1communitygroup")
}
