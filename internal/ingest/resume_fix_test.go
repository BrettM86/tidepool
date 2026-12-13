package ingest

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/store"
)

// Chunk 14a fix round 1: remote authors' owed transitions.

// announcesOfInner counts the Announces among bodies that embed innerID.
func announcesOfInner(bodies []map[string]any, innerID string) int {
	n := 0
	for _, body := range bodies {
		object, _ := body["object"].(map[string]any)
		if body["type"] == "Announce" && object["id"] == innerID {
			n++
		}
	}
	return n
}

// freezeGroupFollowGroup freezes the Group without a replay hook.
func freezeGroupFollowGroup(t *testing.T, w *groupFollowWorld) {
	t.Helper()
	frozenAt := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	require.NoError(t, w.hosted.SetFrozen(context.Background(), groupFollowDID, &frozenAt))
}

// I1 (remote voter): the Group's re-announce of a remote voter's Undo,
// cancelled at its claim because the Group froze, has no outbound_votes row
// to mark owed; it still reaches the follower inbox that is not on the
// voter's own host once on unfreeze.
func TestDirectResumeRevivesAClaimCancelledRemoteVoteUndo(t *testing.T) {
	w, aggregator := newReannounceWorld(t)
	h := w.h
	ctx := context.Background()
	withVoteRecords(t, h, aggregator)
	lemmyInbox := w.serveVerifyingInbox(t)
	lemmy2Inbox := w.serveVerifyingInboxAt(t, "lemmy2.test")
	worker := newReannounceWorker(t, w, nil)
	bob := lemmyTestUser(h, groupFollowBobID, "bob")
	likeID := "https://lemmy.test/activities/like/0d1e0000-0000-4000-8000-00000000a001"
	undoID := "https://lemmy.test/activities/undo/0d1e0000-0000-4000-8000-00000000a002"
	like := lemmy019Vote(likeID, "Like", groupFollowBobID, directPostObjectID, groupFollowActorID)
	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob, like))
	h.drain()
	drainDeliveries(t, ctx, worker)
	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob, directUndo(undoID, groupFollowBobID, like)))
	h.drain()
	require.Len(t, reannouncesOf(t, h.db, undoID), 1, "setup: the Group announces bob's Undo")

	freezeGroupFollowGroup(t, w)
	drainDeliveries(t, ctx, worker)
	for _, inbox := range []*verifyingInbox{lemmyInbox, lemmy2Inbox} {
		_, bodies := inbox.received()
		require.Zero(t, announcesOfInner(bodies, undoID), "setup: the Undo is cancelled at its claims")
	}

	resumeGroupFollowGroup(t, w, newPostFanout(t, w))
	drainDeliveries(t, ctx, worker)

	assertNothingReceived(t, lemmyInbox, "lemmy.test, bob's own host")
	_, lemmy2Bodies := lemmy2Inbox.received()
	assert.Equal(t, 1, announcesOfInner(lemmy2Bodies, undoID), "lemmy2.test receives the Undo once")
}

// claimCancelledBobCommentUpdate announces bob's comment and his Update of
// it, has the Update cancelled at its claim by a freeze, and returns the
// comment's at-uri, bob's DID, the follower inbox and the worker.
func claimCancelledBobCommentUpdate(t *testing.T, w *groupFollowWorld) (string, string, *verifyingInbox, func()) {
	t.Helper()
	h := w.h
	ctx := context.Background()
	inbox := w.serveVerifyingInboxAt(t, "lemmy2.test")
	worker := newReannounceWorker(t, w, nil)
	bob, bobDID, record := createBobComment(t, w)
	drainDeliveries(t, ctx, worker)
	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob,
		lemmyUpdateNote(directBobUpdateID, groupFollowBobID, directBobNoteID, directPostObjectID, "edited by bob")))
	h.drain()
	freezeGroupFollowGroup(t, w)
	drainDeliveries(t, ctx, worker)
	uri := commentATURI(bobDID, record)
	require.Equal(t, "update_owed", unsentTransitionOf(t, h.db, uri), "setup: the cancelled Update is owed")
	return uri, bobDID, inbox, func() { drainDeliveries(t, ctx, worker) }
}

// I3: a remote commenter who withdrew consent or was banned from the
// community while it was frozen has no owed comment Update re-announced on
// resume; the marker stays.
func TestDirectResumeDoesNotReplayAnOwedCommentUpdateOfAnIneligibleAuthor(t *testing.T) {
	for _, tc := range []struct {
		name    string
		disable func(t *testing.T, w *groupFollowWorld, bobDID string)
	}{
		{name: "consent withdrawn", disable: func(t *testing.T, w *groupFollowWorld, _ string) {
			require.NoError(t, w.h.actors.SetConsentState(context.Background(), groupFollowBobID, store.ConsentStateNoBridge))
		}},
		{name: "banned from the community", disable: func(t *testing.T, w *groupFollowWorld, bobDID string) {
			require.NoError(t, store.NewHostedCommunityBans(w.h.db).Upsert(context.Background(), store.HostedCommunityBan{
				CommunityDID: groupFollowDID,
				SubjectDID:   bobDID,
				RecordURI:    directBanRecordURI,
				RecordCID:    directBanRecordCID,
				ModeratorDID: directModeratorDID,
			}))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newDirectCommentWorld(t)
			uri, bobDID, inbox, drain := claimCancelledBobCommentUpdate(t, w)
			tc.disable(t, w, bobDID)

			resumeGroupFollowGroup(t, w, newPostFanout(t, w))
			drain()

			_, bodies := inbox.received()
			assert.Zero(t, announcesOfInner(bodies, directBobUpdateID), "the Update is not sent")
			assert.Equal(t, "update_owed", unsentTransitionOf(t, w.h.db, uri), "the Update stays owed")
		})
	}
}

// I6a: an accepted remote post's Update announced while the Group
// federates, then cancelled at its claim because the Group froze, is owed
// and reaches the follower inbox once on unfreeze, under its stable id.
func TestDirectResumeReannouncesAClaimCancelledRemotePostUpdate(t *testing.T) {
	w := newDirectPostWorld(t)
	h := w.h
	ctx := context.Background()
	inbox := w.serveVerifyingInboxAt(t, "lemmy2.test")
	w.serveVerifyingInbox(t)
	worker := newReannounceWorker(t, w, nil)
	bob, bobDID, postURI, _, svc := acceptedBobPost(t, w)
	drainDeliveries(t, ctx, worker)
	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob,
		lemmyUpdatePage(directBobPageUpdateBID, groupFollowBobID, directBobPageID, "A post from bob", "edit B from bob")))
	h.drain()
	records := postRecordsOf(t, h, bobDID)
	require.Len(t, records, 1)
	acceptPost(t, svc, "update", postURI, records[0].CID)
	require.Len(t, reannouncesOf(t, h.db, directBobPageUpdateBID), 1, "setup: the accepted Update is announced")
	freezeGroupFollowGroup(t, w)
	drainDeliveries(t, ctx, worker)
	_, bodies := inbox.received()
	require.Zero(t, announcesOfInner(bodies, directBobPageUpdateBID), "setup: the Update is cancelled at its claim")
	require.Equal(t, "update_owed", unsentTransitionOf(t, h.db, postURI), "the cancelled Update is owed")

	resumeGroupFollowGroup(t, w, svc)
	drainDeliveries(t, ctx, worker)

	_, bodies = inbox.received()
	assert.Equal(t, 1, announcesOfInner(bodies, directBobPageUpdateBID), "frank receives the owed Update once")
	assert.Len(t, reannouncesOf(t, h.db, directBobPageUpdateBID), 1, "under the Announce's own id")
	assert.Empty(t, unsentTransitionOf(t, h.db, postURI), "the owed Update is sent")
}

// I6b: a remote commenter's Delete re-announced while the Group federates,
// then cancelled at its claim because the Group froze, is recorded
// delete_owed through its stored activity and reaches the follower inbox
// once on unfreeze.
func TestDirectResumeReannouncesAClaimCancelledRemoteDelete(t *testing.T) {
	w := newDirectCommentWorld(t)
	h := w.h
	ctx := context.Background()
	inbox := w.serveVerifyingInboxAt(t, "lemmy2.test")
	worker := newReannounceWorker(t, w, nil)
	bob, bobDID, record := createBobComment(t, w)
	uri := commentATURI(bobDID, record)
	drainDeliveries(t, ctx, worker)
	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob,
		lemmyDeleteNote(directBobDeleteID, groupFollowBobID, directBobNoteID)))
	h.drain()
	require.Len(t, reannouncesOf(t, h.db, directBobDeleteID), 1, "setup: bob's Delete is re-announced")
	freezeGroupFollowGroup(t, w)
	drainDeliveries(t, ctx, worker)
	_, bodies := inbox.received()
	require.Zero(t, announcesOfInner(bodies, directBobDeleteID), "setup: the Delete is cancelled at its claim")
	require.Equal(t, "delete_owed", unsentTransitionOf(t, h.db, uri), "the cancelled Delete is owed")

	resumeGroupFollowGroup(t, w, newPostFanout(t, w))
	drainDeliveries(t, ctx, worker)

	_, bodies = inbox.received()
	assert.Equal(t, 1, announcesOfInner(bodies, directBobDeleteID), "frank receives the owed Delete once")
	assert.Empty(t, unsentTransitionOf(t, h.db, uri), "the owed Delete is sent")
}
