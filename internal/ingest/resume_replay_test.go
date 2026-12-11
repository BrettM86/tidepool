package ingest

import (
	"context"
	"database/sql"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/fanout"
	"tidepool/internal/store"
)

// Chunk 14a: a remote author's transition owed while the Group did not
// federate is re-announced, verbatim and once, when the Group unfreezes.

// resumeGroupFollowGroup unfreezes the Group through a hosted-communities
// store whose resume hook is svc's replay of the owed transitions.
func resumeGroupFollowGroup(t *testing.T, w *groupFollowWorld, svc *fanout.Service) {
	t.Helper()
	hosted := store.NewHostedCommunitiesWithResume(w.h.db, svc.ReplayOwedTx)
	require.NoError(t, hosted.SetFrozen(context.Background(), groupFollowDID, nil))
}

// reannounceIDOf is the Group's re-announce id of the remote activity innerID.
func reannounceIDOf(t *testing.T, innerID string) string {
	t.Helper()
	id, err := fanout.GroupReannounceID("https://coves.test/ap/actor/did:plc:gfollowtech00000000000001", innerID)
	require.NoError(t, err)
	return id
}

// B8: an announced remote comment's or post's Delete by its author, stored
// while the Group is frozen (delete_owed), is re-announced once, verbatim,
// when the Group unfreezes.
func TestDirectResumeReannouncesOwedRemoteDeletes(t *testing.T) {
	frozenAt := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name string
		// setup announces bob's subject and returns bob, its at-uri, the
		// replaying fan-out and his Delete.
		setup    func(t *testing.T, w *groupFollowWorld) (*remoteActor, string, *fanout.Service, map[string]any)
		world    func(t *testing.T) *groupFollowWorld
		deleteID string
		objectID string
	}{
		{
			name:  "remote comment",
			world: newDirectCommentWorld,
			setup: func(t *testing.T, w *groupFollowWorld) (*remoteActor, string, *fanout.Service, map[string]any) {
				bob, bobDID, record := createBobComment(t, w)
				require.Len(t, reannouncesOf(t, w.h.db, "https://lemmy.test/activities/create/0c0e0000-0000-4000-8000-0000000000b1"), 1,
					"setup: bob's comment is announced")
				return bob, commentATURI(bobDID, record), newPostFanout(t, w),
					lemmyDeleteNote(directBobDeleteID, groupFollowBobID, directBobNoteID)
			},
			deleteID: "https://lemmy.test/activities/delete/0c0e0000-0000-4000-8000-0000000000b6",
			objectID: "https://lemmy.test/comment/9001",
		},
		{
			name:  "remote post",
			world: newDirectPostWorld,
			setup: func(t *testing.T, w *groupFollowWorld) (*remoteActor, string, *fanout.Service, map[string]any) {
				bob, _, postURI, _, svc := acceptedBobPost(t, w)
				return bob, postURI, svc, bobPageDelete()
			},
			deleteID: "https://lemmy.test/activities/delete/0c0e0000-0000-4000-8000-0000000001b7",
			objectID: "https://lemmy.test/post/9101",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := tc.world(t)
			h := w.h
			bob, subjectURI, svc, del := tc.setup(t, w)
			require.NoError(t, w.hosted.SetFrozen(context.Background(), groupFollowDID, &frozenAt))
			require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob, del))
			h.drain()
			require.Equal(t, "delete_owed", unsentTransitionOf(t, h.db, subjectURI), "setup: the Delete is owed")
			require.Empty(t, reannouncesOf(t, h.db, tc.deleteID), "setup: nothing is announced while frozen")

			resumeGroupFollowGroup(t, w, svc)

			announces := reannouncesOf(t, h.db, tc.deleteID)
			require.Len(t, announces, 1, "the stored Delete is re-announced once")
			assert.Equal(t, reannounceIDOf(t, tc.deleteID), announces[0].ActivityID)
			assert.Equal(t, "Announce", announces[0].Payload["type"])
			assert.Equal(t, "https://coves.test/ap/actor/did:plc:gfollowtech00000000000001", announces[0].Payload["actor"])
			inner, ok := announces[0].Payload["object"].(map[string]any)
			require.True(t, ok, "the Announce embeds the stored Delete")
			assert.Equal(t, tc.deleteID, inner["id"])
			assert.Equal(t, "Delete", inner["type"])
			assert.Equal(t, "https://lemmy.test/u/bob", inner["actor"])
			assert.Equal(t, tc.objectID, inner["object"])
			assert.Equal(t, sql.NullString{String: "Delete", Valid: true}, announces[0].InnerKind)
			assert.Empty(t, unsentTransitionOf(t, h.db, subjectURI), "the owed Delete is sent")
		})
	}
}

// B8: a remote comment's Update re-announced while the Group federates, then
// cancelled at its claim because the Group froze, is owed (update_owed) and
// reaches the follower inbox once when the Group unfreezes.
func TestDirectResumeReannouncesAClaimCancelledRemoteUpdate(t *testing.T) {
	w := newDirectCommentWorld(t)
	h := w.h
	ctx := context.Background()
	inbox := w.serveVerifyingInboxAt(t, "lemmy2.test")
	worker := newReannounceWorker(t, w, nil)
	bob, bobDID, record := createBobComment(t, w)
	uri := commentATURI(bobDID, record)
	drainDeliveries(t, ctx, worker)
	_, delivered := inbox.received()
	require.Len(t, delivered, 1, "setup: frank received bob's Create")

	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob,
		lemmyUpdateNote(directBobUpdateID, groupFollowBobID, directBobNoteID, directPostObjectID, "edited by bob")))
	h.drain()
	require.Len(t, reannouncesOf(t, h.db, "https://lemmy.test/activities/update/0c0e0000-0000-4000-8000-0000000000b5"), 1,
		"setup: bob's Update is re-announced")
	frozenAt := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	require.NoError(t, w.hosted.SetFrozen(ctx, groupFollowDID, &frozenAt))
	drainDeliveries(t, ctx, worker)
	_, afterFreeze := inbox.received()
	require.Len(t, afterFreeze, 1, "the Update is cancelled at its claim, not delivered")

	assert.Equal(t, "update_owed", unsentTransitionOf(t, h.db, uri), "the cancelled Update is owed")

	resumeGroupFollowGroup(t, w, newPostFanout(t, w))
	drainDeliveries(t, ctx, worker)

	verifyErrs, bodies := inbox.received()
	require.Len(t, bodies, 2, "frank receives the owed Update once")
	assert.NoError(t, verifyErrs[1])
	assert.Equal(t, "Announce", bodies[1]["type"])
	assert.Equal(t, reannounceIDOf(t, "https://lemmy.test/activities/update/0c0e0000-0000-4000-8000-0000000000b5"), bodies[1]["id"])
	object, _ := bodies[1]["object"].(map[string]any)
	assert.Equal(t, "https://lemmy.test/activities/update/0c0e0000-0000-4000-8000-0000000000b5", object["id"])
	assert.Equal(t, "Update", object["type"])
	assert.Empty(t, unsentTransitionOf(t, h.db, uri), "the owed Update is sent")
}
