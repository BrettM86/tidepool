package hostedcommunities_test

import (
	stderrors "errors"
	"net/http"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/consume"
	tperrors "tidepool/internal/errors"
	"tidepool/internal/groupcache"
	"tidepool/internal/hostedcommunities"
)

const (
	updateCommunity = "did:plc:u1communitygroup"
	updateOwner     = "did:plc:u1owner"
	updateActorID   = "https://coves.social/ap/actor/did:plc:u1communitygroup"

	// The fixture's avatar and banner blobs, and the URLs the AppView
	// serves them at (coves HydrateImageProxyURL names the CID).
	oldAvatarCID = "bafkreioldavatar"
	oldBannerCID = "bafkreioldbanner"
	newAvatarCID = "bafkreinewavatar"
	oldAvatarURL = "https://img.coves.social/img/avatar/plain/did:plc:u1communitygroup/" + oldAvatarCID
	oldBannerURL = "https://img.coves.social/img/banner/plain/did:plc:u1communitygroup/" + oldBannerCID
	newAvatarURL = "https://img.coves.social/img/avatar/plain/did:plc:u1communitygroup/" + newAvatarCID
)

// newUpdateFixture mints a public federating Group (displayName "Old Name",
// description "Old description.", not sensitive) through the reconcile, with
// an announcing reconciler and two accepted followers on a.test and b.test.
// mutate adjusts the fake community before the reconcile.
func newUpdateFixture(t *testing.T, mutate ...func(*fakeCommunity)) *recordsFixture {
	t.Helper()
	return newCachedUpdateFixture(t, nil, mutate...)
}

// newCachedUpdateFixture is newUpdateFixture whose personas service and
// reconciler share cache (nil: no cache).
func newCachedUpdateFixture(t *testing.T, cache *groupcache.Cache, mutate ...func(*fakeCommunity)) *recordsFixture {
	t.Helper()
	community := &fakeCommunity{
		DID: updateCommunity, Handle: "c-u1group.coves.social", Name: "u1group", DisplayName: "Old Name",
		Description: "Old description.", HostedBy: instanceDID, ListVisibility: "public", GetVisibility: "public",
		Avatar: oldAvatarURL, Banner: oldBannerURL,
		Roster: []fakeRole{{Subject: updateOwner, Role: "owner", CreatedAt: "2026-11-01T00:00:00Z"}},
	}
	for _, m := range mutate {
		m(community)
	}
	f := newCachedAnnouncingFixture(t, cache,
		fakeResolver{updateCommunity: "c-u1group.coves.social", updateOwner: "u1owner.coves.social"},
		community)
	require.NoError(t, f.reconciler.Reconcile(t.Context()))
	seedGroupFollowers(t, f.db, updateCommunity)
	return f
}

// updateRecord is the Group's profile record with the given displayName,
// description and visibility, and the fixture's avatar and banner.
func updateRecord(displayName, description, visibility string) map[string]any {
	record := profileRecord("u1group", displayName, description, instanceDID, visibility)
	record["avatar"] = blob(oldAvatarCID)
	record["banner"] = blob(oldBannerCID)
	return record
}

// blob is an atproto blob reference to cid.
func blob(cid string) map[string]any {
	return map[string]any{"$type": "blob", "ref": map[string]any{"$link": cid}, "mimeType": "image/jpeg", "size": 1024}
}

// assertAnnouncedUpdates asserts each follower inbox received exactly one
// activity, the Group's Announce of the service moderation Person's
// Update{Group}, whose Group document serves the string fields Lemmy and
// PieFed read as strings, and returns the Group documents by host.
func assertAnnouncedUpdates(t *testing.T, inboxes map[string]*verifyingInbox) map[string]map[string]any {
	t.Helper()
	documents := map[string]map[string]any{}
	for host, inbox := range inboxes {
		posts := inbox.received()
		require.Len(t, posts, 1, "%s receives exactly one activity", host)
		update := announcedLifecycle(t, host, posts[0], updateActorID, "Update")
		object, ok := update["object"].(map[string]any)
		require.True(t, ok, "%s: the Update embeds the Group document, got %v", host, update["object"])
		assert.Equal(t, updateActorID, object["id"], host)
		assert.Equal(t, "Group", object["type"], host)
		assert.Equal(t, updateActorID+"/moderators", object["attributedTo"],
			"%s: attributedTo is the moderators URL as a string", host)
		for _, field := range []string{"icon", "image"} {
			if image, ok := object[field].(map[string]any); ok {
				assert.IsType(t, "", image["url"], "%s: %s.url is a string", host, field)
			}
		}
		documents[host] = object
	}
	return documents
}

// TestHandleCommunityRecord_ProfileEditAnnouncesUpdateGroup (B1): a profile
// update that changes a served field of a federating Group delivers one
// Update{Group} to each follower inbox, signed by the Group, whose object is
// the Group's new document.
func TestHandleCommunityRecord_ProfileEditAnnouncesUpdateGroup(t *testing.T) {
	sensitive := updateRecord("Old Name", "Old description.", "public")
	sensitive["contentWarnings"] = []any{"nsfw"}

	for _, row := range []struct {
		name   string
		record map[string]any
		check  func(t *testing.T, object map[string]any)
	}{
		{"description changed", updateRecord("Old Name", "A fresh description of the place.", "public"),
			func(t *testing.T, object map[string]any) {
				assert.Contains(t, object["summary"], "A fresh description of the place.")
			}},
		{"displayName changed", updateRecord("Brand New Name", "Old description.", "public"),
			func(t *testing.T, object map[string]any) {
				assert.Equal(t, "Brand New Name", object["name"])
			}},
		{"description cleared", updateRecord("Old Name", "", "public"),
			func(t *testing.T, object map[string]any) {
				assert.NotContains(t, object, "summary", "a cleared description serves no summary")
			}},
		{"sensitive flipped", sensitive,
			func(t *testing.T, object map[string]any) {
				assert.Equal(t, true, object["sensitive"])
			}},
	} {
		t.Run(row.name, func(t *testing.T) {
			f := newUpdateFixture(t)
			require.True(t, federating(t, f.db, updateCommunity), "the reconciled Group federates")
			inboxA, inboxB, client := serveGroupFollowerInboxes(t, f.db, updateCommunity)

			f.profile(t, updateCommunity, "update", row.record)
			drainGroupDeliveries(t, f.db, f.svc, client)

			for host, object := range assertAnnouncedUpdates(t, map[string]*verifyingInbox{"a.test": inboxA, "b.test": inboxB}) {
				t.Run(host, func(t *testing.T) { row.check(t, object) })
				icon, ok := object["icon"].(map[string]any)
				require.True(t, ok, "%s: the Group document keeps its icon, got %v", host, object["icon"])
				assert.Equal(t, oldAvatarURL, icon["url"], host)
			}
		})
	}
}

// TestHandleCommunityRecord_UnchangedProfileRedeliveryAnnouncesNothing (B2):
// the same profile update delivered a second time changes no field and adds
// no delivery.
func TestHandleCommunityRecord_UnchangedProfileRedeliveryAnnouncesNothing(t *testing.T) {
	f := newUpdateFixture(t)
	record := updateRecord("Old Name", "A fresh description of the place.", "public")

	f.profile(t, updateCommunity, "update", record)
	require.Equal(t, []string{"https://a.test/inbox", "https://b.test/inbox"}, groupDeliveryInboxes(t, f.db, updateCommunity),
		"the first update announces one delivery per follower inbox")

	f.profile(t, updateCommunity, "update", record)
	assert.Equal(t, []string{"https://a.test/inbox", "https://b.test/inbox"}, groupDeliveryInboxes(t, f.db, updateCommunity),
		"a redelivered unchanged record adds no delivery")
}

// TestHandleCommunityRecord_ProfileEditOfNonFederatingGroupAnnouncesNothing
// (B3): an edit of a Group that does not federate after the write (frozen,
// turned unlisted by the same update, or removed by the instance) updates the
// served document and enqueues nothing.
func TestHandleCommunityRecord_ProfileEditOfNonFederatingGroupAnnouncesNothing(t *testing.T) {
	t.Run("already frozen", func(t *testing.T) {
		f := newUpdateFixture(t)
		f.profile(t, updateCommunity, "update", updateRecord("Old Name", "Old description.", "unlisted"))
		require.False(t, federating(t, f.db, updateCommunity), "the unlisted update freezes the Group")

		f.profile(t, updateCommunity, "update", updateRecord("Old Name", "A frozen description.", "unlisted"))
		assert.Empty(t, groupDeliveryInboxes(t, f.db, updateCommunity), "a frozen Group announces nothing")
		assert.Contains(t, groupDocument(t, f.svc, updateCommunity)["summary"], "A frozen description.",
			"the served document shows the edit")
	})

	t.Run("turned unlisted by the same update", func(t *testing.T) {
		f := newUpdateFixture(t)
		require.True(t, federating(t, f.db, updateCommunity))

		f.profile(t, updateCommunity, "update", updateRecord("Old Name", "Leaving the fediverse.", "unlisted"))
		assert.Empty(t, groupDeliveryInboxes(t, f.db, updateCommunity),
			"an update that stops federation announces nothing")
	})

	t.Run("removed by the instance", func(t *testing.T) {
		f := newUpdateFixture(t)
		f.appView.setStatus(updateCommunity, "removed")
		require.NoError(t, f.reconciler.Reconcile(t.Context()))
		require.False(t, federating(t, f.db, updateCommunity), "the removed Group stops federating")

		f.profile(t, updateCommunity, "update", updateRecord("Old Name", "A removed description.", "public"))
		assert.Empty(t, groupDeliveryInboxes(t, f.db, updateCommunity), "a removed Group announces nothing")
		assert.Contains(t, groupDocument(t, f.svc, updateCommunity)["summary"], "A removed description.",
			"the served document shows the edit")
	})
}

// TestHandleCommunityRecord_FailedUpdateEnqueueRollsBackProfile (B10a): a
// failure enqueueing the Update{Group} fails the event and rolls the profile
// write back; processing the record again announces it.
func TestHandleCommunityRecord_FailedUpdateEnqueueRollsBackProfile(t *testing.T) {
	f := newUpdateFixture(t)
	record := updateRecord("Old Name", "A fresh description of the place.", "public")
	restore := failWrites(t, f.db, "fail_group_update_delivery", "outbound_deliveries", "true")

	err := f.reconciler.HandleCommunityRecord(t.Context(), updateCommunity, collectionProfile, "self", "update", record)
	require.Error(t, err, "a failed enqueue fails the event so it is retried")
	summary := groupDocument(t, f.svc, updateCommunity)["summary"]
	assert.Contains(t, summary, "Old description.", "the profile write rolled back")
	assert.NotContains(t, summary, "A fresh description of the place.", "the profile write rolled back")

	restore()
	f.profile(t, updateCommunity, "update", record)
	assert.Equal(t, []string{"https://a.test/inbox", "https://b.test/inbox"}, groupDeliveryInboxes(t, f.db, updateCommunity),
		"the retry announces the Update to each follower inbox")
}

// TestHandleCommunityRecord_AvatarEditAnnouncesUpdateGroup: a profile update
// whose avatar blob changed takes the new avatar URL from community.get and
// announces it; while community.get still serves the old avatar the event
// fails, writing nothing, so it is retried.
func TestHandleCommunityRecord_AvatarEditAnnouncesUpdateGroup(t *testing.T) {
	f := newUpdateFixture(t)
	inboxA, inboxB, client := serveGroupFollowerInboxes(t, f.db, updateCommunity)
	record := updateRecord("Old Name", "Old description.", "public")
	record["avatar"] = blob(newAvatarCID)

	err := f.reconciler.HandleCommunityRecord(t.Context(), updateCommunity, collectionProfile, "self", "update", record)
	require.Error(t, err, "an AppView that has not indexed the new avatar fails the event")
	assert.Empty(t, groupDeliveryInboxes(t, f.db, updateCommunity), "nothing is announced yet")

	f.appView.edit(updateCommunity, func(c *fakeCommunity) { c.Avatar = newAvatarURL })
	f.profile(t, updateCommunity, "update", record)
	drainGroupDeliveries(t, f.db, f.svc, client)

	for host, object := range assertAnnouncedUpdates(t, map[string]*verifyingInbox{"a.test": inboxA, "b.test": inboxB}) {
		assert.Equal(t, map[string]any{"type": "Image", "url": newAvatarURL}, object["icon"], host)
	}
	assert.Equal(t, map[string]any{"type": "Image", "url": newAvatarURL}, groupDocument(t, f.svc, updateCommunity)["icon"])
}

// pdsReconciler is an announcing reconciler over the fixture's database and
// AppView whose community repo PDS is pds.
func pdsReconciler(t *testing.T, f *recordsFixture, pds *fakePDS) *hostedcommunities.Reconciler {
	t.Helper()
	return newReconciler(t, hostedcommunities.Options{
		DB:              f.db,
		AppViewURL:      f.appView.URL(),
		Personas:        f.svc,
		Resolver:        f.resolver,
		PDS:             pds,
		GroupDeliveries: newGroupEnqueuer(t, f.db),
	})
}

// TestHandleCommunityRecord_SupersededImageCommitIsClaimed: an avatar commit
// older than the repo's current profile record (replayed after the restart
// reconcile stored a later image, or consumed after the AppView indexed a
// later edit) is claimed and ignored: no error, no write, nothing announced.
// The retry stays only for a commit that is still the current record.
func TestHandleCommunityRecord_SupersededImageCommitIsClaimed(t *testing.T) {
	const midAvatarCID = "bafkreimidavatar"
	older := updateRecord("Mid Name", "Old description.", "public")
	older["avatar"] = blob(midAvatarCID)
	current := updateRecord("Old Name", "Old description.", "public")
	current["avatar"] = blob(newAvatarCID)

	t.Run("replayed after the restart reconcile stored a later image", func(t *testing.T) {
		f := newUpdateFixture(t)
		pds := newFakePDS(t, updateCommunity)
		pds.setProfile(current)
		f.appView.edit(updateCommunity, func(c *fakeCommunity) { c.Avatar = newAvatarURL })
		reconciler := pdsReconciler(t, f, pds)
		require.NoError(t, reconciler.Reconcile(t.Context()))
		announced := groupDeliveryInboxes(t, f.db, updateCommunity)

		require.NoError(t, reconciler.HandleCommunityRecord(t.Context(), updateCommunity, collectionProfile, "self", "update", older),
			"a superseded commit is not retried")
		document := groupDocument(t, f.svc, updateCommunity)
		assert.Equal(t, map[string]any{"type": "Image", "url": newAvatarURL}, document["icon"], "the later image is kept")
		assert.Equal(t, "Old Name", document["name"], "the superseded commit writes nothing")
		assert.Equal(t, announced, groupDeliveryInboxes(t, f.db, updateCommunity), "nothing more is announced")
	})

	t.Run("consumed after the AppView indexed a later edit", func(t *testing.T) {
		f := newUpdateFixture(t)
		pds := newFakePDS(t, updateCommunity)
		pds.setProfile(current)
		f.appView.edit(updateCommunity, func(c *fakeCommunity) { c.Avatar = newAvatarURL })
		reconciler := pdsReconciler(t, f, pds)

		require.NoError(t, reconciler.HandleCommunityRecord(t.Context(), updateCommunity, collectionProfile, "self", "update", older),
			"a superseded commit is not retried")
		assert.Equal(t, map[string]any{"type": "Image", "url": oldAvatarURL}, groupDocument(t, f.svc, updateCommunity)["icon"],
			"the superseded commit writes nothing")
		assert.Empty(t, groupDeliveryInboxes(t, f.db, updateCommunity), "nothing is announced")

		require.NoError(t, reconciler.HandleCommunityRecord(t.Context(), updateCommunity, collectionProfile, "self", "update", current))
		assert.Equal(t, map[string]any{"type": "Image", "url": newAvatarURL}, groupDocument(t, f.svc, updateCommunity)["icon"],
			"the later commit applies the later image")
		assert.Equal(t, []string{"https://a.test/inbox", "https://b.test/inbox"}, groupDeliveryInboxes(t, f.db, updateCommunity),
			"the later commit announces it")
	})

	t.Run("profile record deleted since", func(t *testing.T) {
		f := newUpdateFixture(t)
		reconciler := pdsReconciler(t, f, newFakePDS(t, updateCommunity))

		require.NoError(t, reconciler.HandleCommunityRecord(t.Context(), updateCommunity, collectionProfile, "self", "update", older),
			"a commit whose record was deleted since is superseded by the delete")
		assert.Equal(t, map[string]any{"type": "Image", "url": oldAvatarURL}, groupDocument(t, f.svc, updateCommunity)["icon"])
		assert.Empty(t, groupDeliveryInboxes(t, f.db, updateCommunity))
	})

	// Only a 400 RecordNotFound says the record is gone: the same error
	// name on a 5xx or 429 says nothing, so the commit is retried, not
	// dropped as superseded.
	for _, status := range []int{http.StatusInternalServerError, http.StatusTooManyRequests, http.StatusBadGateway} {
		t.Run("getRecord "+strconv.Itoa(status)+" with a RecordNotFound body is retried", func(t *testing.T) {
			f := newUpdateFixture(t)
			pds := newFakePDS(t, updateCommunity)
			pds.setGetRecordAnswer(status, `{"error":"RecordNotFound"}`)
			reconciler := pdsReconciler(t, f, pds)

			err := reconciler.HandleCommunityRecord(t.Context(), updateCommunity, collectionProfile, "self", "update", older)
			require.Error(t, err, "the PDS gave no answer about the current record")
			assert.False(t, stderrors.Is(err, consume.ErrPermanentEvent), "a failed read is not permanent: %v", err)
			assert.Equal(t, "Old Name", groupDocument(t, f.svc, updateCommunity)["name"], "nothing is written yet")
			assert.Empty(t, groupDeliveryInboxes(t, f.db, updateCommunity))
		})
	}

	t.Run("still the current record: AppView lag is retried", func(t *testing.T) {
		f := newUpdateFixture(t)
		pds := newFakePDS(t, updateCommunity)
		pds.setProfile(current)
		reconciler := pdsReconciler(t, f, pds)

		err := reconciler.HandleCommunityRecord(t.Context(), updateCommunity, collectionProfile, "self", "update", current)
		require.Error(t, err, "the AppView has not indexed the current record's avatar yet")
		assert.False(t, stderrors.Is(err, consume.ErrPermanentEvent), "indexing lag is not permanent: %v", err)
		assert.Empty(t, groupDeliveryInboxes(t, f.db, updateCommunity))
	})
}

// TestHandleCommunityRecord_ImageRemovalWithLaggingView (final review
// suggestion): a profile commit that drops the avatar while community.get
// still shows it is not applied with the old avatar kept. When the repo's
// current record confirms the removal, the avatar is removed at once and
// announced; without a PDS to ask, the commit is retried until the view
// shows the removal.
func TestHandleCommunityRecord_ImageRemovalWithLaggingView(t *testing.T) {
	removed := updateRecord("Old Name", "Old description.", "public")
	delete(removed, "avatar")

	t.Run("the current record confirms the removal", func(t *testing.T) {
		f := newUpdateFixture(t)
		pds := newFakePDS(t, updateCommunity)
		pds.setProfile(removed)
		reconciler := pdsReconciler(t, f, pds)

		require.NoError(t, reconciler.HandleCommunityRecord(t.Context(), updateCommunity, collectionProfile, "self", "update", removed))
		assert.NotContains(t, groupDocument(t, f.svc, updateCommunity), "icon", "the removed avatar is not served")
		assert.Equal(t, []string{"https://a.test/inbox", "https://b.test/inbox"}, groupDeliveryInboxes(t, f.db, updateCommunity),
			"the removal is announced")
	})

	t.Run("no PDS: retried until the view shows the removal", func(t *testing.T) {
		f := newUpdateFixture(t)

		err := f.reconciler.HandleCommunityRecord(t.Context(), updateCommunity, collectionProfile, "self", "update", removed)
		require.Error(t, err, "the view still shows the avatar the record dropped")
		assert.False(t, stderrors.Is(err, consume.ErrPermanentEvent), "indexing lag is not permanent: %v", err)

		f.appView.edit(updateCommunity, func(c *fakeCommunity) { c.Avatar = "" })
		f.profile(t, updateCommunity, "update", removed)
		assert.NotContains(t, groupDocument(t, f.svc, updateCommunity), "icon", "the removed avatar is not served")
	})
}

// TestReconcile_RefreshAnnouncesServedChanges: the restart reconcile's
// refresh of a federating Group announces an Update{Group} when it changed
// a served field (an avatar, or a description edited while Tidepool was
// down), and nothing when it changed none.
func TestReconcile_RefreshAnnouncesServedChanges(t *testing.T) {
	for _, row := range []struct {
		name  string
		edit  func(*fakeCommunity)
		check func(t *testing.T, object map[string]any)
	}{
		{"avatar changed", func(c *fakeCommunity) { c.Avatar = newAvatarURL },
			func(t *testing.T, object map[string]any) {
				assert.Equal(t, map[string]any{"type": "Image", "url": newAvatarURL}, object["icon"])
			}},
		{"banner removed", func(c *fakeCommunity) { c.Banner = "" },
			func(t *testing.T, object map[string]any) {
				assert.NotContains(t, object, "image")
			}},
		{"description edited while down", func(c *fakeCommunity) { c.Description = "Edited while Tidepool was down." },
			func(t *testing.T, object map[string]any) {
				assert.Contains(t, object["summary"], "Edited while Tidepool was down.")
			}},
	} {
		t.Run(row.name, func(t *testing.T) {
			f := newUpdateFixture(t)
			inboxA, inboxB, client := serveGroupFollowerInboxes(t, f.db, updateCommunity)
			f.appView.edit(updateCommunity, row.edit)

			require.NoError(t, restartedAnnouncingReconciler(t, f).Reconcile(t.Context()))
			drainGroupDeliveries(t, f.db, f.svc, client)

			for host, object := range assertAnnouncedUpdates(t, map[string]*verifyingInbox{"a.test": inboxA, "b.test": inboxB}) {
				t.Run(host, func(t *testing.T) { row.check(t, object) })
			}
		})
	}

	t.Run("unchanged", func(t *testing.T) {
		f := newUpdateFixture(t)
		require.NoError(t, restartedAnnouncingReconciler(t, f).Reconcile(t.Context()))
		assert.Empty(t, groupDeliveryInboxes(t, f.db, updateCommunity), "an unchanged refresh announces nothing")
	})
}

// TestNewReconciler_RequiresGroupDeliveries: with the switch on, a
// reconciler without a Group delivery enqueuer is a startup error, not a
// deletion committed with no Delete{Group}.
func TestNewReconciler_RequiresGroupDeliveries(t *testing.T) {
	database := hostedTestDB(t)
	svc, _ := newPersonasService(t, database)
	_, err := hostedcommunities.NewReconciler(hostedcommunities.Options{
		DB:          database,
		AppViewURL:  "http://127.0.0.1:1",
		HTTPClient:  ap.NewGuardedHTTPClient(true, time.Second),
		InstanceDID: instanceDID,
		Personas:    svc,
		Resolver:    fakeResolver{},
		Enabled:     true,
	})
	require.Error(t, err)
	assert.True(t, tperrors.IsValidation(err), "a validation error, got %v", err)
}

// TestHandleCommunityRecord_ProfileEditWithServicePersonAbsentIsSentByRetryPass
// (S11): a profile edit of a federating Group while the service moderation
// Person is absent commits and announces nothing, and is recorded owed;
// once the Person is back, the reconciler's retry pass announces the
// Group's current document to each follower inbox.
func TestHandleCommunityRecord_ProfileEditWithServicePersonAbsentIsSentByRetryPass(t *testing.T) {
	f := newUpdateFixture(t)
	require.True(t, federating(t, f.db, updateCommunity), "the reconciled Group federates")
	_, err := f.db.ExecContext(t.Context(), `DELETE FROM ap_actors WHERE did = 'did:tidepool:moderation'`)
	require.NoError(t, err, "setup: the service moderation Person is absent")

	f.profile(t, updateCommunity, "update", updateRecord("Old Name", "Edited while nobody could act it.", "public"))
	assert.Contains(t, groupDocument(t, f.svc, updateCommunity)["summary"], "Edited while nobody could act it.",
		"the profile write commits")
	assert.Empty(t, groupDeliveryInboxes(t, f.db, updateCommunity), "nothing is announced while nobody can act it")
	require.NoError(t, f.reconciler.RetryOwedModeration(t.Context()))
	assert.Empty(t, groupDeliveryInboxes(t, f.db, updateCommunity), "the retry pass waits for the service Person")

	_, err = f.svc.EnsureModerationPerson(t.Context())
	require.NoError(t, err, "setup: the service moderation Person is back")
	inboxA, inboxB, client := serveGroupFollowerInboxes(t, f.db, updateCommunity)
	require.NoError(t, f.reconciler.RetryOwedModeration(t.Context()))
	drainGroupDeliveries(t, f.db, f.svc, client)
	for host, object := range assertAnnouncedUpdates(t, map[string]*verifyingInbox{"a.test": inboxA, "b.test": inboxB}) {
		assert.Contains(t, object["summary"], "Edited while nobody could act it.", host)
	}

	require.NoError(t, f.reconciler.RetryOwedModeration(t.Context()))
	assert.Equal(t, []string{"https://a.test/inbox", "https://b.test/inbox"}, groupDeliveryInboxes(t, f.db, updateCommunity),
		"the owed Update is sent once")
}

// TestHandleCommunityRecord_SupersededPublicCommitDoesNotUnfreeze (S21):
// after a restart reconcile froze a Group whose repo's current profile
// record is private, an older public commit replayed with the stored images
// is superseded: the Group stays frozen and private and nothing is
// announced. A public commit that is the current record still resumes it.
func TestHandleCommunityRecord_SupersededPublicCommitDoesNotUnfreeze(t *testing.T) {
	older := updateRecord("Old Name", "Old description.", "public")
	private := updateRecord("Old Name", "Old description.", "private")

	t.Run("an older public commit is superseded", func(t *testing.T) {
		f := newUpdateFixture(t)
		pds := newFakePDS(t, updateCommunity)
		pds.setProfile(private)
		f.appView.edit(updateCommunity, func(c *fakeCommunity) { c.GetVisibility = "private" })
		reconciler := pdsReconciler(t, f, pds)
		require.NoError(t, reconciler.Reconcile(t.Context()))
		require.True(t, frozenAt(t, f.db, updateCommunity).Valid, "setup: the restart reconcile freezes the now-private Group")

		require.NoError(t, reconciler.HandleCommunityRecord(t.Context(), updateCommunity, collectionProfile, "self", "update", older),
			"a superseded commit is not retried")
		assert.True(t, frozenAt(t, f.db, updateCommunity).Valid, "the older public commit does not unfreeze the Group")
		assert.Equal(t, "private", visibilityOf(t, f.db, updateCommunity), "the older public commit writes nothing")
		assert.False(t, federating(t, f.db, updateCommunity))
		assert.Empty(t, groupDeliveryInboxes(t, f.db, updateCommunity), "nothing is announced")
	})

	t.Run("the current public commit resumes the Group", func(t *testing.T) {
		f := newUpdateFixture(t)
		pds := newFakePDS(t, updateCommunity)
		pds.setProfile(private)
		f.appView.edit(updateCommunity, func(c *fakeCommunity) { c.GetVisibility = "private" })
		reconciler := pdsReconciler(t, f, pds)
		require.NoError(t, reconciler.Reconcile(t.Context()))
		require.True(t, frozenAt(t, f.db, updateCommunity).Valid, "setup: the restart reconcile freezes the now-private Group")

		pds.setProfile(older)
		require.NoError(t, reconciler.HandleCommunityRecord(t.Context(), updateCommunity, collectionProfile, "self", "update", older))
		assert.True(t, federating(t, f.db, updateCommunity), "the current public record resumes the Group")
	})
}
