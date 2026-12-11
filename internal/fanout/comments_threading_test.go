package fanout

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/store"
	"tidepool/internal/testutil"
)

// Chunk 07 fix round 1: nested replies, edits that move a comment, edits by
// a banned author, Lemmy's nesting cap, deleted parents and edits reverted
// while the Group does not federate.

const (
	fanThirdCommentRKey = "3mfancmnt0003"
	fanThirdCommentURI  = "at://did:plc:fanoutcommenter000000001/social.coves.community.comment/3mfancmnt0003"
	fanThirdNoteID      = "https://coves.social/ap/object/did:plc:fanoutcommenter000000001/social.coves.community.comment/3mfancmnt0003"
)

// noteOf is the Note an Announce{Create/Update{Note}} carries.
func noteOf(t *testing.T, row announceRow) map[string]any {
	t.Helper()
	return objectAt(t, row.Payload, "object", "object")
}

// I6: a reply to an announced comment is announced in reply to that
// comment's Note; a reply to a comment peers were never sent is not
// announced.
func TestFanout_NestedRepliesAreThreadedUnderTheirParent(t *testing.T) {
	t.Run("a reply to an announced comment", func(t *testing.T) {
		w := newFanoutWorld(t)
		svc := w.newService(t, atClock(fanNow))
		announcePost(t, svc, fanPostRKey, fanPostURI)
		comment(t, svc, fanCommenterDID, "create", fanCommentRKey, fanCIDA,
			commentRecord(fanPostURI, fanPostURI, "top level"))
		comment(t, svc, fanCommenterDID, "create", fanSecondCommentRKey, fanCIDA,
			commentRecord(fanPostURI, fanCommentURI, "nested"))

		rows := announcesBy(groupAnnounces(t, w.db), fanCommenterDID)
		require.Equal(t, []string{"Create", "Create"}, innerKinds(rows))
		assert.Equal(t, fanNoteID, noteOf(t, rows[1])["inReplyTo"], "the reply hangs under its parent comment")
	})

	t.Run("a reply to a comment whose create was withheld", func(t *testing.T) {
		w := newFanoutWorld(t)
		svc := w.newService(t, atClock(fanNow))
		announcePost(t, svc, fanPostRKey, fanPostURI)
		freezeGroup(t, w)
		comment(t, svc, fanCommenterDID, "create", fanCommentRKey, fanCIDA,
			commentRecord(fanPostURI, fanPostURI, "while frozen"))
		resumeGroup(t, w)

		comment(t, svc, fanCommenterDID, "create", fanSecondCommentRKey, fanCIDA,
			commentRecord(fanPostURI, fanCommentURI, "reply to a withheld comment"))
		assert.Empty(t, announcesBy(groupAnnounces(t, w.db), fanCommenterDID), "nothing is announced")
	})
}

// I2: an edit whose reply.root or reply.parent differs from the comment's
// announced ones is refused (Coves keeps threading references immutable).
func TestFanout_EditThatMovesACommentIsNotAnnounced(t *testing.T) {
	for _, tc := range []struct {
		name   string
		record map[string]any
	}{
		{"a new parent", commentRecord(fanPostURI, fanCommentURI, "moved under a comment")},
		{"a new root", commentRecord(fanSecondPostURI, fanSecondPostURI, "moved to another post")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newFanoutWorld(t)
			svc := w.newService(t, atClock(fanNow))
			announcePost(t, svc, fanPostRKey, fanPostURI)
			announcePost(t, svc, fanSecondPostRKey, fanSecondPostURI)
			comment(t, svc, fanCommenterDID, "create", fanCommentRKey, fanCIDA,
				commentRecord(fanPostURI, fanPostURI, "first"))
			comment(t, svc, fanCommenterDID, "create", fanSecondCommentRKey, fanCIDA,
				commentRecord(fanPostURI, fanPostURI, "second"))

			comment(t, svc, fanCommenterDID, "update", fanSecondCommentRKey, fanCIDB, tc.record)
			assert.Equal(t, []string{"Create", "Create"}, innerKinds(announcesBy(groupAnnounces(t, w.db), fanCommenterDID)),
				"the moving edit is not announced")
			state := announceState(t, w.db, fanSecondCommentURI)
			require.NotNil(t, state)
			assert.Equal(t, fanCIDA, state.LastAnnouncedCID)
		})
	}
}

// I7: a banned author's edit of a comment announced before the ban is not
// announced and is counted.
func TestFanout_BannedAuthorsEditIsNotAnnounced(t *testing.T) {
	ctx := context.Background()
	w := newFanoutWorld(t)
	svc := w.newService(t, atClock(fanNow))
	reconciler := banReconciler(t, w)
	announcePost(t, svc, fanPostRKey, fanPostURI)
	comment(t, svc, fanBannedDID, "create", fanBannedCommentRKey, fanCIDA,
		commentRecord(fanPostURI, fanPostURI, "before the ban"))

	require.NoError(t, reconciler.HandleBanRecord(ctx, fanGroupDID, fanBannedBanRKey, "create", fanBanCIDA,
		banRecord(fanBannedDID, "")))
	refusals := banRefusalsDelta(store.BanReasonCommunityBan)
	comment(t, svc, fanBannedDID, "update", fanBannedCommentRKey, fanCIDB,
		commentRecord(fanPostURI, fanPostURI, "edited under the ban"))

	assert.Equal(t, []string{"Create"}, innerKinds(announcesBy(groupAnnounces(t, w.db), fanBannedDID)),
		"the edit is not announced")
	assert.Equal(t, int64(1), refusals(), "the edit is counted as a community_ban refusal")
}

// S1: a comment past Lemmy's nesting cap of 50 is not announced and is
// counted; one at the cap is announced.
func TestFanout_CommentPastLemmysNestingCapIsNotAnnounced(t *testing.T) {
	w := newFanoutWorld(t)
	svc := w.newService(t, atClock(fanNow))
	announcePost(t, svc, fanPostRKey, fanPostURI)
	uri := func(depth int) string {
		return fmt.Sprintf("at://%s/social.coves.community.comment/3mfandeep%04d", fanCommenterDID, depth)
	}
	parent := fanPostURI
	for depth := 1; depth <= 50; depth++ {
		comment(t, svc, fanCommenterDID, "create", fmt.Sprintf("3mfandeep%04d", depth), fanCIDA,
			commentRecord(fanPostURI, parent, fmt.Sprintf("depth %d", depth)))
		parent = uri(depth)
	}
	require.Len(t, announcesBy(groupAnnounces(t, w.db), fanCommenterDID), 50, "depth 50 is announced")

	before := CommentRefusals(CommentRefusalDepth)
	comment(t, svc, fanCommenterDID, "create", "3mfandeep0051", fanCIDA,
		commentRecord(fanPostURI, parent, "depth 51"))
	assert.Len(t, announcesBy(groupAnnounces(t, w.db), fanCommenterDID), 50, "depth 51 is not announced")
	assert.Equal(t, int64(1), CommentRefusals(CommentRefusalDepth)-before, "the refusal is counted")
}

// S5: Coves keeps a deleted comment as its thread's placeholder, so an edit
// of an announced reply under it, and a new reply to it, are still
// announced.
func TestFanout_RepliesUnderADeletedCommentAreAnnounced(t *testing.T) {
	w := newFanoutWorld(t)
	svc := w.newService(t, atClock(fanNow))
	announcePost(t, svc, fanPostRKey, fanPostURI)
	comment(t, svc, fanCommenterDID, "create", fanCommentRKey, fanCIDA,
		commentRecord(fanPostURI, fanPostURI, "parent"))
	comment(t, svc, fanCommenterDID, "create", fanSecondCommentRKey, fanCIDA,
		commentRecord(fanPostURI, fanCommentURI, "child"))
	comment(t, svc, fanCommenterDID, "delete", fanCommentRKey, "", nil)

	comment(t, svc, fanCommenterDID, "update", fanSecondCommentRKey, fanCIDB,
		commentRecord(fanPostURI, fanCommentURI, "child, edited"))
	comment(t, svc, fanCommenterDID, "create", fanThirdCommentRKey, fanCIDA,
		commentRecord(fanPostURI, fanCommentURI, "another child"))

	rows := announcesBy(groupAnnounces(t, w.db), fanCommenterDID)
	require.Equal(t, []string{"Create", "Create", "Delete", "Update", "Create"}, innerKinds(rows))
	assert.Equal(t, fanNoteID, noteOf(t, rows[4])["inReplyTo"])
	assert.Equal(t, fanThirdNoteID, noteOf(t, rows[4])["id"])
}

// S7: an edit made while the Group is frozen and then reverted to the
// announced version owes peers nothing.
func TestFanout_CommentEditRevertedWhileFrozenOwesNothing(t *testing.T) {
	w := newFanoutWorld(t)
	svc := w.newService(t, atClock(fanNow))
	announcePost(t, svc, fanPostRKey, fanPostURI)
	comment(t, svc, fanCommenterDID, "create", fanCommentRKey, fanCIDA,
		commentRecord(fanPostURI, fanPostURI, "first"))
	freezeGroup(t, w)
	comment(t, svc, fanCommenterDID, "update", fanCommentRKey, fanCIDB,
		commentRecord(fanPostURI, fanPostURI, "edited"))
	require.Equal(t, store.UnsentUpdateOwed, announceState(t, w.db, fanCommentURI).UnsentTransition)

	comment(t, svc, fanCommenterDID, "update", fanCommentRKey, fanCIDA,
		commentRecord(fanPostURI, fanPostURI, "first"))
	state := announceState(t, w.db, fanCommentURI)
	require.NotNil(t, state)
	assert.Empty(t, state.UnsentTransition, "the reverted edit owes nothing")
	assert.Equal(t, fanCIDA, state.RecordCID, "the stored record is the announced one")
}

// Chunk 11 (B11): a remote author's comment in a hosted Group lives in their
// Tidepool-hosted repo, and its AP id is the remote Note's own id, recorded
// in ap_objects the way the bridged path records every bridged comment.
const (
	fanRemoteBobDID        = "did:plc:fanoutremotebob00000001"
	fanRemoteBobCommentURI = "at://did:plc:fanoutremotebob00000001/social.coves.community.comment/3mfanbob00001"
)

// seedRemoteComment registers https://lemmy.test/u/bob as a bridged person
// and his comment on fanPostURI as one the Group announced, mapped to the
// remote Note https://lemmy.test/comment/1.
func seedRemoteComment(t *testing.T, w *fanoutWorld) {
	t.Helper()
	ctx := context.Background()
	testutil.Truncate(t, w.db, "bridged_actors")
	_, err := w.db.ExecContext(ctx, `
		INSERT INTO bridged_actors (ap_actor_id, actor_type, did, handle, consent_state)
		VALUES ('https://lemmy.test/u/bob', 'person', $1, 'bob.lemmy-test.tidepool.test', 'ok')`,
		fanRemoteBobDID)
	require.NoError(t, err, "seed Bob as a bridged person")
	seedRemoteBobComment(t, w, "3mfanbob00001", "https://lemmy.test/comment/1")
}

// seedRemoteBobComment registers Bob's comment at rkey on fanPostURI as one
// the Group announced, mapped to the remote Note noteID. Bob is already
// seeded (seedRemoteComment).
func seedRemoteBobComment(t *testing.T, w *fanoutWorld, rkey, noteID string) {
	t.Helper()
	ctx := context.Background()
	_, err := store.NewAPObjects(w.db).PutMapping(ctx, store.APObjectMapping{
		APID:            noteID,
		APType:          "Note",
		OriginInstance:  "lemmy.test",
		Origin:          store.OriginFediverse,
		DID:             "did:plc:fanoutremotebob00000001",
		AuthorDID:       "did:plc:fanoutremotebob00000001",
		CommunityDID:    "did:plc:fanoutgroup0000000000001",
		ThreadRootATURI: fanPostURI,
		ParentATURI:     fanPostURI,
		Collection:      "social.coves.community.comment",
		RKey:            rkey,
		CID:             fanCIDA,
	})
	require.NoError(t, err, "map Bob's comment to its remote Note id")

	record, err := json.Marshal(commentRecord(fanPostURI, fanPostURI, "bob's remote comment"))
	require.NoError(t, err)
	announcedAt := fanNow.Add(-time.Hour)
	tx, err := w.db.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	require.NoError(t, store.NewAnnounceStates(w.db).UpsertTx(ctx, tx, store.AnnounceState{
		GroupDID:         "did:plc:fanoutgroup0000000000001",
		SubjectURI:       "at://did:plc:fanoutremotebob00000001/social.coves.community.comment/" + rkey,
		SubjectKind:      store.AnnounceSubjectComment,
		AuthorDID:        "did:plc:fanoutremotebob00000001",
		State:            "announced",
		LastAnnouncedCID: fanCIDA,
		AcceptedCID:      fanCIDA,
		RecordCID:        fanCIDA,
		Record:           record,
		AnnounceSeq:      1,
		AnnouncedAt:      &announcedAt,
	}), "register Bob's comment as announced in the Group")
	require.NoError(t, tx.Commit())
}

// B11: a native reply to a remote author's comment is announced in reply to
// the remote Note's own id, so the second instance threads it under the
// comment it already holds.
func TestFanout_ReplyToARemoteCommentIsThreadedUnderTheRemoteNote(t *testing.T) {
	w := newFanoutWorld(t)
	svc := w.newService(t, atClock(fanNow))
	announcePost(t, svc, fanPostRKey, fanPostURI)
	seedRemoteComment(t, w)

	comment(t, svc, fanCommenterDID, "create", fanCommentRKey, fanCIDA,
		commentRecord(fanPostURI, fanRemoteBobCommentURI, "a native reply to bob"))

	rows := announcesBy(groupAnnounces(t, w.db), fanCommenterDID)
	require.Equal(t, []string{"Create"}, innerKinds(rows), "the native reply is announced once")
	requireGroupAnnounce(t, rows[0], "did:plc:fanoutcommenter000000001", "Create")
	assert.Equal(t, "https://lemmy.test/comment/1", noteOf(t, rows[0])["inReplyTo"],
		"the reply hangs under the remote Note's own id")
}
