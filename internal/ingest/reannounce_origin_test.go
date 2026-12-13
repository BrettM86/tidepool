package ingest

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/testutil"
)

// The Group's Announce of a remote author's activity is never sent to the
// author's own host: bob is on lemmy.test, so a follower inbox on lemmy.test
// receives no Announce of what bob sent, and every other follower still does.

// A remote comment's Create is announced to the other follower host only.
func TestDirectCommentIsNotReannouncedToItsAuthorsHost(t *testing.T) {
	w := newDirectCommentWorld(t)
	w.seedFollower(t, groupFollowAliceID)
	h := w.h
	ctx := context.Background()
	lemmyInbox := w.serveVerifyingInbox(t)
	lemmy2Inbox := w.serveVerifyingInboxAt(t, "lemmy2.test")
	worker := newReannounceWorker(t, w, nil)

	createBobComment(t, w)
	drainDeliveries(t, ctx, worker)

	assertOneAnnounceOf(t, lemmy2Inbox, "https://lemmy2.test/inbox",
		"https://lemmy.test/activities/create/0c0e0000-0000-4000-8000-0000000000b1")
	_, lemmyBodies := lemmyInbox.received()
	assert.Empty(t, lemmyBodies, "lemmy.test, bob's own host, receives nothing")
	assert.Equal(t, map[string][2]string{"https://lemmy2.test/inbox": {"delivered", ""}},
		announceDeliveryStates(t, h.db, reannounceIDOf(t,
			"https://lemmy.test/activities/create/0c0e0000-0000-4000-8000-0000000000b1")),
		"the Announce has no delivery to bob's own host")
}

// A remote comment's Delete owed from a freeze is re-announced by the resume
// replay to the other follower host only.
func TestDirectResumeDoesNotReannounceAnOwedRemoteDeleteToItsAuthorsHost(t *testing.T) {
	w := newDirectCommentWorld(t)
	w.seedFollower(t, groupFollowAliceID)
	h := w.h
	bob, bobDID, record := createBobComment(t, w)
	frozenAt := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	require.NoError(t, w.hosted.SetFrozen(context.Background(), groupFollowDID, &frozenAt))
	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob,
		lemmyDeleteNote(directBobDeleteID, groupFollowBobID, directBobNoteID)))
	h.drain()
	require.Equal(t, "delete_owed", unsentTransitionOf(t, h.db, commentATURI(bobDID, record)), "setup: the Delete is owed")

	resumeGroupFollowGroup(t, w, newPostFanout(t, w))

	announces := reannouncesOf(t, h.db, "https://lemmy.test/activities/delete/0c0e0000-0000-4000-8000-0000000000b6")
	require.Len(t, announces, 1, "the stored Delete is re-announced once")
	assert.Equal(t, []string{"https://lemmy2.test/inbox"}, announces[0].Inboxes,
		"queued to the other follower host, not to bob's own")
}

// A Group followed only from the remote author's host announces nothing of
// his comment: no outbound activity and no delivery is written for the
// Create, which is still applied and stored. The author's host holds the
// comment all the same, so the community's removal of it, in a Group that
// was itself removed, is still announced to that host as a Delete.
func TestDirectCommentRemovalReachesAnAuthorsHostThatWasSentNoAnnounce(t *testing.T) {
	w, _ := newDirectVoteWorld(t, true)
	testutil.TruncateIfExists(t, w.h.db, "stored_inbound_activities")
	w.seedFollower(t, groupFollowAliceID)
	h := w.h
	ctx := context.Background()
	_, err := w.personas.EnsureModerationPerson(ctx)
	require.NoError(t, err, "mint the service moderation Person, as the service does at start")

	_, bobDID, record := createBobComment(t, w)
	uri := commentATURI(bobDID, record)

	assert.Len(t, storedInboundOf(t, h.db, "https://lemmy.test/activities/create/0c0e0000-0000-4000-8000-0000000000b1"), 1,
		"bob's Create is stored")
	assert.Empty(t, outboundActivities(t, h.db), "no outbound activity is written for bob's Create")
	assert.Equal(t, 0, outboundDeliveryCount(t, h.db), "no delivery is written for bob's Create")

	_, err = h.db.ExecContext(ctx, `UPDATE hosted_communities SET status_removed = true WHERE did = $1`, groupFollowDID)
	require.NoError(t, err)
	groupRemoval(t, newPostFanout(t, w), "create", uri, record.CID)

	rows := groupModerationAnnounces(t, w)
	require.Equal(t, []string{"Delete"}, moderationInnerTypes(rows), "the removal is announced as one Delete")
	deleted, _ := rows[0].Payload["object"].(map[string]any)
	assert.Equal(t, "https://lemmy.test/comment/9001", objectReferenceID(deleted["object"]),
		"the Delete names bob's comment")
	assert.Equal(t, []string{"https://lemmy.test/inbox"}, rows[0].Inboxes, "queued to bob's host")
}

// A removed Group whose only follower host is not the remote author's own,
// and was never sent the Announce of his comment, announces no Delete when
// the community removes that comment: the stored Create shows only that the
// author's host holds it, and the Group delivers nothing to that host.
func TestDirectCommentRemovalIsNotAnnouncedWhenTheAuthorsHostDoesNotFollow(t *testing.T) {
	w := newDirectCommentWorld(t)
	h := w.h
	ctx := context.Background()
	_, err := w.personas.EnsureModerationPerson(ctx)
	require.NoError(t, err, "mint the service moderation Person, as the service does at start")

	_, bobDID, record := createBobComment(t, w)
	uri := commentATURI(bobDID, record)
	require.Len(t, storedInboundOf(t, h.db, "https://lemmy.test/activities/create/0c0e0000-0000-4000-8000-0000000000b1"), 1,
		"setup: bob's Create is stored")
	require.Equal(t, map[string][2]string{"https://lemmy2.test/inbox": {"pending", ""}},
		announceDeliveryStates(t, h.db, reannounceIDOf(t,
			"https://lemmy.test/activities/create/0c0e0000-0000-4000-8000-0000000000b1")),
		"setup: the Announce of bob's Create is queued to lemmy2.test only and was never attempted")

	_, err = h.db.ExecContext(ctx, `UPDATE hosted_communities SET status_removed = true WHERE did = $1`, groupFollowDID)
	require.NoError(t, err)
	groupRemoval(t, newPostFanout(t, w), "create", uri, record.CID)

	assert.Equal(t, []string{}, moderationInnerTypes(groupModerationAnnounces(t, w)),
		"no peer the Group delivers to may hold bob's comment, so no Delete is announced")
}
