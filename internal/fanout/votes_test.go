package fanout

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Chunk 07 batch 2: a native vote on a subject the hosted Group announced
// reaches its followers as the Group's Announce of the voter's Like or
// Dislike, and its delete as the Group's Announce of the voter's Undo.

// innerID is the id of an Announce's inner activity.
func innerID(t *testing.T, row announceRow) string {
	t.Helper()
	id, _ := innerActivity(t, row)["id"].(string)
	return id
}

// requireVoteAnnounce asserts a Group Announce of the voter's inner vote
// activity of kind on objectID.
func requireVoteAnnounce(t *testing.T, row announceRow, kind, objectID string) {
	t.Helper()
	requireGroupAnnounce(t, row, "did:plc:fanoutvoter0000000000001", kind)
	inner := innerActivity(t, row)
	assert.Equal(t, kind, inner["type"])
	assert.Regexp(t, fanActivityIDPattern, inner["id"])
	assert.Equal(t, "https://coves.social/ap/actor/did:plc:fanoutvoter0000000000001", inner["actor"])
	assert.Equal(t, objectID, innerObjectID(row.Payload))
}

// requireUndoOf asserts a Group Announce of the voter's Undo embedding the
// vote activity undone (kind, id) on objectID.
func requireUndoOf(t *testing.T, row announceRow, undoneKind, undoneID, objectID string) {
	t.Helper()
	requireGroupAnnounce(t, row, "did:plc:fanoutvoter0000000000001", "Undo")
	inner := innerActivity(t, row)
	assert.Equal(t, "Undo", inner["type"])
	assert.Equal(t, "https://coves.social/ap/actor/did:plc:fanoutvoter0000000000001", inner["actor"])
	undone := objectAt(t, row.Payload, "object", "object")
	assert.Equal(t, undoneKind, undone["type"])
	assert.Equal(t, undoneID, undone["id"], "the Undo embeds the original vote activity")
	assert.Equal(t, objectID, undone["object"])
}

// B4 (DoD2): votes on announced subjects are announced once each, a re-cast
// is a new activity, a delete is an Undo of the live vote, and a replayed
// event announces nothing more.
func TestFanout_NativeVotesAreAnnouncedAndUndone(t *testing.T) {
	const (
		page = "https://coves.social/ap/object/did:plc:fanoutauthor000000000001/social.coves.community.postv2/3mfanpost0001"
		note = "https://coves.social/ap/object/did:plc:fanoutcommenter000000001/social.coves.community.comment/3mfancmnt0001"
	)
	for _, tc := range []struct {
		name  string
		steps func(t *testing.T, svc *Service)
		want  []string
		check func(t *testing.T, rows []announceRow)
	}{
		{
			name: "an upvote on the post, then its delete",
			steps: func(t *testing.T, svc *Service) {
				vote(t, svc, fanVoterDID, "create", fanVoteRKey, fanCIDA, fanPostURI, "up")
				vote(t, svc, fanVoterDID, "delete", fanVoteRKey, "", fanPostURI, "")
			},
			want: []string{"Like", "Undo"},
			check: func(t *testing.T, rows []announceRow) {
				requireVoteAnnounce(t, rows[0], "Like", page)
				requireUndoOf(t, rows[1], "Like", innerID(t, rows[0]), page)
			},
		},
		{
			name: "an upvote on an announced comment",
			steps: func(t *testing.T, svc *Service) {
				comment(t, svc, fanCommenterDID, "create", fanCommentRKey, fanCIDA,
					commentRecord(fanPostURI, fanPostURI, "a comment to vote on"))
				vote(t, svc, fanVoterDID, "create", fanVoteRKey, fanCIDA, fanCommentURI, "up")
			},
			want: []string{"Like"},
			check: func(t *testing.T, rows []announceRow) {
				requireVoteAnnounce(t, rows[0], "Like", note)
			},
		},
		{
			name: "a re-cast from up to down at the same key, then its delete",
			steps: func(t *testing.T, svc *Service) {
				vote(t, svc, fanVoterDID, "create", fanVoteRKey, fanCIDA, fanPostURI, "up")
				vote(t, svc, fanVoterDID, "update", fanVoteRKey, fanCIDB, fanPostURI, "down")
				vote(t, svc, fanVoterDID, "delete", fanVoteRKey, "", fanPostURI, "")
			},
			want: []string{"Like", "Dislike", "Undo"},
			check: func(t *testing.T, rows []announceRow) {
				requireVoteAnnounce(t, rows[0], "Like", page)
				requireVoteAnnounce(t, rows[1], "Dislike", page)
				assert.NotEqual(t, innerID(t, rows[0]), innerID(t, rows[1]), "the re-cast is a new activity")
				requireUndoOf(t, rows[2], "Dislike", innerID(t, rows[1]), page)
			},
		},
		{
			name: "a replayed create and a replayed delete",
			steps: func(t *testing.T, svc *Service) {
				vote(t, svc, fanVoterDID, "create", fanVoteRKey, fanCIDA, fanPostURI, "up")
				vote(t, svc, fanVoterDID, "create", fanVoteRKey, fanCIDA, fanPostURI, "up")
				vote(t, svc, fanVoterDID, "delete", fanVoteRKey, "", fanPostURI, "")
				vote(t, svc, fanVoterDID, "delete", fanVoteRKey, "", fanPostURI, "")
			},
			want: []string{"Like", "Undo"},
			check: func(t *testing.T, rows []announceRow) {
				requireVoteAnnounce(t, rows[0], "Like", page)
				requireUndoOf(t, rows[1], "Like", innerID(t, rows[0]), page)
			},
		},
		{
			name: "the same vote cast again with the same CID after its retraction",
			steps: func(t *testing.T, svc *Service) {
				vote(t, svc, fanVoterDID, "create", fanVoteRKey, fanCIDA, fanPostURI, "up")
				vote(t, svc, fanVoterDID, "delete", fanVoteRKey, "", fanPostURI, "")
				vote(t, svc, fanVoterDID, "create", fanVoteRKey, fanCIDA, fanPostURI, "up")
			},
			want: []string{"Like", "Undo", "Like"},
			check: func(t *testing.T, rows []announceRow) {
				requireVoteAnnounce(t, rows[0], "Like", page)
				requireUndoOf(t, rows[1], "Like", innerID(t, rows[0]), page)
				requireVoteAnnounce(t, rows[2], "Like", page)
				assert.NotEqual(t, innerID(t, rows[0]), innerID(t, rows[2]), "the second cast is a new activity")
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newFanoutWorld(t)
			svc := w.newService(t, atClock(fanNow))
			announcePost(t, svc, fanPostRKey, fanPostURI)

			tc.steps(t, svc)

			rows := announcesBy(groupAnnounces(t, w.db), fanVoterDID)
			require.Equal(t, tc.want, innerKinds(rows))
			tc.check(t, rows)
		})
	}
}

// A native vote on a remote author's comment names the remote Note's own id,
// the object peers hold, in its Like and in the Undo of it; the subject's
// /ap/object URL answers 404 for a remote record.
func TestFanout_NativeVoteOnARemoteSubjectNamesItsOriginalID(t *testing.T) {
	w := newFanoutWorld(t)
	svc := w.newService(t, atClock(fanNow))
	announcePost(t, svc, fanPostRKey, fanPostURI)
	seedRemoteComment(t, w)

	vote(t, svc, fanVoterDID, "create", fanVoteRKey, fanCIDA, fanRemoteBobCommentURI, "up")
	vote(t, svc, fanVoterDID, "delete", fanVoteRKey, "", fanRemoteBobCommentURI, "")

	rows := announcesBy(groupAnnounces(t, w.db), fanVoterDID)
	require.Equal(t, []string{"Like", "Undo"}, innerKinds(rows))
	requireVoteAnnounce(t, rows[0], "Like", "https://lemmy.test/comment/1")
	requireUndoOf(t, rows[1], "Like", innerID(t, rows[0]), "https://lemmy.test/comment/1")
}
