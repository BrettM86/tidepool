package fanout

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/store"
)

// S7 (final review r4): a removed Group's subject whose Create no peer
// received (announced while the Group had no follower) owes no removal
// Delete. The replay settles
// it instead of leaving it owed, so RetryOwed stops selecting the Group;
// nothing is sent. A later restore of the subject and the Group leaves
// nothing owed either.
func TestFanoutRetry_RemovedGroupSettlesARemovalNoPeerHolds(t *testing.T) {
	ctx := context.Background()
	w := newFanoutWorld(t)
	w.mintServicePerson(t)
	svc := w.newService(t)
	inbox, client := w.serveFollowerInbox(t)
	worker := w.worker(t, client)
	_, err := w.db.ExecContext(ctx, `DELETE FROM group_followers WHERE group_did = $1`, fanGroupDID)
	require.NoError(t, err)
	announcePost(t, svc, fanPostRKey, fanPostURI)
	for _, f := range []struct{ id, inbox string }{
		{fanAliceID, fanInboxA}, {fanCarolID, fanInboxA}, {fanBobID, fanInboxB},
	} {
		require.NoError(t, w.followers.Upsert(ctx, store.GroupFollower{
			GroupDID: fanGroupDID, FollowerActorID: f.id, FollowerInbox: f.inbox,
			State: store.GroupFollowerAccepted,
		}))
	}

	_, err = w.db.ExecContext(ctx, `UPDATE hosted_communities SET status_removed = true WHERE did = $1`, fanGroupDID)
	require.NoError(t, err)
	removal(t, svc, "create", fanPostURI, "")
	runWorkerUntilIdle(t, worker)
	requireInboxesReceived(t, inbox, []string{}, "setup: no peer holds the post")
	groups, err := store.FederatingGroupsWithOwedTransitions(ctx, w.db, "", 10)
	require.NoError(t, err)
	require.Equal(t, []string{fanGroupDID}, groups, "setup: the removal is recorded owed")
	announces := len(groupAnnounces(t, w.db))

	require.NoError(t, svc.RetryOwed(ctx, DefaultOwedRetryLimits))
	runWorkerUntilIdle(t, worker)
	groups, err = store.FederatingGroupsWithOwedTransitions(ctx, w.db, "", 10)
	require.NoError(t, err)
	assert.Empty(t, groups, "a removal no peer holds is settled, not reselected every tick")
	assert.Len(t, groupAnnounces(t, w.db), announces, "no Delete of a post no peer holds")
	requireInboxesReceived(t, inbox, []string{}, "nothing is sent")

	_, err = w.db.ExecContext(ctx, `UPDATE hosted_communities SET status_removed = false WHERE did = $1`, fanGroupDID)
	require.NoError(t, err)
	removal(t, svc, "delete", fanPostURI, "")
	for range 2 {
		require.NoError(t, svc.RetryOwed(ctx, DefaultOwedRetryLimits))
		runWorkerUntilIdle(t, worker)
	}
	groups, err = store.FederatingGroupsWithOwedTransitions(ctx, w.db, "", 10)
	require.NoError(t, err)
	assert.Empty(t, groups, "the restore of a settled removal leaves nothing owed")
}

// S16 (final review r4): an Update of a comment owed from a freeze waits
// while its thread's root post is removed: the resume sends the root's
// Delete and no Update, keeps the marker and does not make RetryOwed
// revisit the Group; the root's restore sends the Update once, after its
// Undo.
func TestFanoutReplay_OwedCommentUpdateWaitsForItsRemovedRoot(t *testing.T) {
	ctx := context.Background()
	r := newReplyWorld(t)
	announcePost(t, r.svc, fanPostRKey, fanPostURI)
	comment(t, r.svc, fanCommenterDID, "create", fanCommentRKey, fanCIDA,
		commentRecord(fanPostURI, fanPostURI, "first words"))
	r.drain(t)
	requireInboxesReceived(t, r.inbox, []string{"Create", "Create"}, "setup: the post and comment are delivered")

	freezeGroup(t, r.w)
	comment(t, r.svc, fanCommenterDID, "update", fanCommentRKey, fanCIDB,
		commentRecord(fanPostURI, fanPostURI, "edited while frozen"))
	removeRoot(t, r)
	require.Equal(t, store.UnsentUpdateOwed, announceState(t, r.w.db, fanCommentURI).UnsentTransition,
		"setup: the edit is owed")
	resumeGroupWith(t, r.w, r.svc)
	r.drain(t)
	requireInboxesReceived(t, r.inbox, []string{"Create", "Create", "Delete"},
		"the root's removal goes out, no Update under the removed root")
	assert.Equal(t, store.UnsentUpdateOwed, announceState(t, r.w.db, fanCommentURI).UnsentTransition,
		"the comment's Update stays owed")
	groups, err := store.FederatingGroupsWithOwedTransitions(ctx, r.w.db, "", 10)
	require.NoError(t, err)
	assert.Empty(t, groups, "an Update waiting for its root's restore does not make RetryOwed revisit the Group")

	before := inboxCounts(r)
	restoreRoot(t, r, fanCIDA)
	r.drain(t)
	for _, path := range []string{"a.test/inbox", "b.test/inbox"} {
		since := receivedSince(r, before, path)
		assert.Equal(t, []string{"Undo", "Update"}, receivedInnerTypes(since), "%s: the root's Undo, then the comment's Update", path)
		requireCommentUpdate(t, since, path, fanNoteID, "edited while frozen")
	}
	state := announceState(t, r.w.db, fanCommentURI)
	assert.Empty(t, state.UnsentTransition, "nothing is owed once the Update is sent")
	assert.Equal(t, fanCIDB, state.LastAnnouncedCID)
	require.NoError(t, r.svc.RetryOwed(ctx, DefaultOwedRetryLimits))
	r.drain(t)
	for _, path := range []string{"a.test/inbox", "b.test/inbox"} {
		assert.Len(t, updatedNotes(receivedSince(r, before, path)), 1, "%s: the Update is sent once", path)
	}
}

// S8 (final review r4): the catch-up Update of a comment edited while its
// root was removed is retried by RetryOwed when the root's restore could
// not send it: its announce failed, or the root's own catch-up Update held
// the thread and was then reverted (the post accepted back to the version
// peers hold), which sends no thread catch-up of its own.
func TestFanoutRestore_AThreadCatchUpUpdateNotSentIsRetried(t *testing.T) {
	ctx := context.Background()
	announceAndEditUnderRemovedRoot := func(t *testing.T, r replayWorld) {
		announcePost(t, r.svc, fanPostRKey, fanPostURI)
		comment(t, r.svc, fanCommenterDID, "create", fanCommentRKey, fanCIDA,
			commentRecord(fanPostURI, fanPostURI, "first words"))
		r.drain(t)
		removeRoot(t, r)
		r.drain(t)
		comment(t, r.svc, fanCommenterDID, "update", fanCommentRKey, fanCIDB,
			commentRecord(fanPostURI, fanPostURI, "edited while removed"))
		requireInboxesReceived(t, r.inbox, []string{"Create", "Create", "Delete"}, "setup: the removal is delivered")
	}
	requireRetrySendsTheUpdate := func(t *testing.T, r replayWorld) {
		t.Helper()
		groups, err := store.FederatingGroupsWithOwedTransitions(ctx, r.w.db, "", 10)
		require.NoError(t, err)
		require.Equal(t, []string{fanGroupDID}, groups, "RetryOwed revisits the Group of the unsent catch-up Update")
		before := inboxCounts(r)
		require.NoError(t, r.svc.RetryOwed(ctx, DefaultOwedRetryLimits))
		r.drain(t)
		for _, path := range []string{"a.test/inbox", "b.test/inbox"} {
			since := receivedSince(r, before, path)
			assert.Equal(t, []string{"Update"}, receivedInnerTypes(since), "%s: RetryOwed sends the Update", path)
			requireCommentUpdate(t, since, path, fanNoteID, "edited while removed")
		}
		groups, err = store.FederatingGroupsWithOwedTransitions(ctx, r.w.db, "", 10)
		require.NoError(t, err)
		assert.Empty(t, groups, "nothing is owed once it is sent")
	}

	t.Run("the catch-up Update fails", func(t *testing.T) {
		r := newReplyWorld(t)
		announceAndEditUnderRemovedRoot(t, r)
		// The edited record no longer renders (over the lexicon's length).
		_, err := r.w.db.ExecContext(ctx, `
			UPDATE group_announce_states SET record = jsonb_set(record, '{content}', to_jsonb(repeat('x', 200000)))
			WHERE subject_uri = $1`, fanCommentURI)
		require.NoError(t, err)
		restoreRoot(t, r, fanCIDA)
		r.drain(t)
		requireInboxesReceived(t, r.inbox, []string{"Create", "Create", "Delete", "Undo"},
			"the restore goes out without the failing Update")

		_, err = r.w.db.ExecContext(ctx, `
			UPDATE group_announce_states SET record = jsonb_set(record, '{content}', to_jsonb('edited while removed'::text))
			WHERE subject_uri = $1`, fanCommentURI)
		require.NoError(t, err)
		requireRetrySendsTheUpdate(t, r)
	})

	t.Run("the root's catch-up Update held the thread and was reverted", func(t *testing.T) {
		r := newReplyWorld(t)
		announceAndEditUnderRemovedRoot(t, r)
		removal(t, r.svc, "delete", fanPostURI, "")
		// Coves pins a version Tidepool has not consumed yet: the root's
		// catch-up Update is owed and holds the thread.
		accept(t, r.svc, "create", fanPostURI, fanCIDC)
		r.drain(t)
		requireInboxesReceived(t, r.inbox, []string{"Create", "Create", "Delete", "Undo"},
			"setup: the thread waits for the root's owed Update")
		accept(t, r.svc, "update", fanPostURI, fanCIDA)
		r.drain(t)
		require.Empty(t, announceState(t, r.w.db, fanPostURI).UnsentTransition,
			"setup: the post accepted back to what peers hold owes no Update")

		requireRetrySendsTheUpdate(t, r)
	})
}

// S10 (final review r4): an owed post Update whose record the author's PDS
// answers gone is the author's delete, as at an acceptance: RetryOwed
// applies it, so the post is deleted, its Delete is announced once, and
// the Group is not revisited (nor the post refetched every six hours).
func TestFanoutRetry_AnOwedUpdateOfAPostGoneFromThePDSIsItsDelete(t *testing.T) {
	ctx := context.Background()
	w := newFanoutWorld(t)
	fetcher := &scriptedFetcher{answers: []func(uri, cid string) (map[string]any, error){
		func(uri, cid string) (map[string]any, error) {
			if uri != fanPostURI || cid != fanCIDB {
				return nil, fmt.Errorf("unexpected fetch of %s@%s", uri, cid)
			}
			return nil, ErrRecordNotFound
		},
	}}
	svc := w.newService(t, func(o *Options) { o.Fetcher = fetcher }, atClock(fanNow))
	announcePost(t, svc, fanPostRKey, fanPostURI)
	freezeGroup(t, w)
	// Coves accepts version B while frozen; the author's record at B was
	// never consumed, and the author deleted the post since.
	accept(t, svc, "update", fanPostURI, fanCIDB)
	resumeGroupWith(t, w, svc)
	require.Equal(t, store.UnsentUpdateOwed, announceState(t, w.db, fanPostURI).UnsentTransition,
		"setup: the Update is owed for want of the record")
	before := groupAnnounces(t, w.db)

	require.NoError(t, svc.RetryOwed(ctx, DefaultOwedRetryLimits))
	replayed := announcesSince(before, groupAnnounces(t, w.db))
	assert.Equal(t, []string{"Delete"}, innerKinds(replayed), "the author's delete is announced, once")
	state := announceState(t, w.db, fanPostURI)
	assert.Equal(t, string(StateDeleted), state.State)
	assert.Empty(t, state.UnsentTransition, "nothing is owed")
	groups, err := store.FederatingGroupsWithOwedTransitions(ctx, w.db, "", 10)
	require.NoError(t, err)
	assert.Empty(t, groups, "the Group is not revisited")

	require.NoError(t, svc.RetryOwed(ctx, DefaultOwedRetryLimits))
	assert.Len(t, announcesSince(before, groupAnnounces(t, w.db)), 1, "a second pass sends nothing more")
	assert.Equal(t, 1, fetcher.calls, "the post is fetched once")
}
