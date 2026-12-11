package ingest

import (
	"context"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	blockedHostCarolCreateID = "https://lemmy.test/activities/create/0c0e0000-0000-4000-8000-0000000003c1"
	blockedHostCarolPageID   = "https://lemmy.test/post/9301"
	blockedHostCarolLikeID   = "https://lemmy.test/activities/like/0c0e0000-0000-4000-8000-0000000003c2"
)

// Owner decision (final review r11): a remote author's own Delete of their
// own post or comment in a hosted Group is applied after their host is
// blocked, through the door and the worker: each subject moves to deleted
// and the Group announces the author's Delete to its remaining followers.
// Every other kind from the blocked host is still refused host_blocked, and
// a Delete of another author's object from it still changes nothing.
func TestAuthorDeleteFromABlockedHostIsApplied(t *testing.T) {
	ctx := context.Background()
	s := newBobSubjects(t, false)
	h := s.w.h
	blockHost(t, h, "lemmy.test")
	carol := lemmyTestUser(h, directCarolID, "carol")

	t.Run("other kinds from the blocked host are refused", func(t *testing.T) {
		before := directRefusals(t, "host_blocked")
		assert.Equal(t, http.StatusForbidden, h.deliverToUserInbox(carol,
			lemmyCreatePage(blockedHostCarolCreateID, directCarolID, blockedHostCarolPageID, "A post from carol", "hi")),
			"carol's Create is refused at the door")
		assert.Equal(t, http.StatusForbidden, h.deliverToUserInbox(carol,
			lemmy019Vote(blockedHostCarolLikeID, "Like", directCarolID, directPostObjectID, groupFollowActorID)),
			"carol's Like is refused at the door")
		h.drain()
		assert.Equal(t, int64(2), directRefusals(t, "host_blocked")-before, "two host_blocked refusals")
		assert.Equal(t, 0, inboxEventsFor(t, h, blockedHostCarolCreateID), "carol's Create is not queued")
		assertUncounted(t, h, directPostATURI, "a Like from a blocked host")
	})

	t.Run("a Delete of another author's object from the blocked host changes nothing", func(t *testing.T) {
		postsBefore := postRecordSnapshot(t, h, s.bobDID)
		h.deliverToUserInbox(carol, lemmyDeleteNote(directCarolDeleteID, directCarolID, directBobPageID))
		h.drain()
		drainDeliveries(t, ctx, s.worker)

		assert.Equal(t, announced, postAnnounceStateOf(t, h.db, s.postURI).State, "bob's post stays announced")
		assert.Equal(t, postsBefore, postRecordSnapshot(t, h, s.bobDID), "bob's post is unchanged")
		_, bodies := s.receivedSince("lemmy2.test")
		assert.Empty(t, bodies, "nothing is announced for carol's Delete")
	})

	t.Run("bob's Deletes of his post and comment are applied and announced", func(t *testing.T) {
		require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(s.bob, bobPageDelete()), "bob's post Delete passes the door")
		require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(s.bob,
			lemmyDeleteNote(directBobDeleteID, groupFollowBobID, directBobNoteID)), "bob's comment Delete passes the door")
		h.drain()
		drainDeliveries(t, ctx, s.worker)

		assert.Equal(t, "deleted", postAnnounceStateOf(t, h.db, s.postURI).State.String, "bob's post is deleted")
		_, commentState := announceStateOf(t, h.db, s.commentURI)
		assert.Equal(t, "deleted", commentState, "bob's comment is deleted")
		assert.Empty(t, postRecordsOf(t, h, s.bobDID), "bob's post is gone from his repo")
		assert.Empty(t, commentRecordsOf(t, h, s.bobDID), "bob's comment is gone from his repo")
		assert.Len(t, reannouncesOf(t, h.db, directBobPageDeleteID), 1, "the Group announces bob's post Delete once")
		assert.Len(t, reannouncesOf(t, h.db, directBobDeleteID), 1, "the Group announces bob's comment Delete once")
		_, bodies := s.receivedSince("lemmy2.test")
		got := receivedActivities(bodies)
		assert.ElementsMatch(t, []receivedActivity{
			{Type: "Announce", Actor: groupFollowActorID, InnerType: "Delete", InnerActor: groupFollowBobID, Object: directBobPageID},
			{Type: "Announce", Actor: groupFollowActorID, InnerType: "Delete", InnerActor: groupFollowBobID, Object: directBobNoteID},
		}, got, "lemmy2.test receives the Group's Announce of each of bob's Deletes")
	})
}
