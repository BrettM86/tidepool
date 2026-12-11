package fanout

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/store"
)

// Chunk 07 batch 2: a native comment in the thread of a post the hosted Group
// announced reaches the Group's followers as the Group's Announce of the
// commenter's Create/Update{Note} and Delete.

const fanSecondNoteID = "https://coves.social/ap/object/did:plc:fanoutcommenter000000001/social.coves.community.comment/3mfancmnt0002"

// B3 (DoD1): a comment on an announced post, its edit and its delete are each
// announced once to both follower inboxes, attributed to the commenter
// persona, and the comment's announce state follows them.
func TestFanout_NativeCommentIsAnnouncedEditedAndDeleted(t *testing.T) {
	t.Run("create, edit and delete", func(t *testing.T) {
		w := newFanoutWorld(t)
		svc := w.newService(t, atClock(fanNow))
		announcePost(t, svc, fanPostRKey, fanPostURI)

		comment(t, svc, fanCommenterDID, "create", fanCommentRKey, fanCIDA,
			commentRecord(fanPostURI, fanPostURI, "first words"))
		state := announceState(t, w.db, fanCommentURI)
		require.NotNil(t, state, "the comment has an announce state in the Group")
		assert.Equal(t, "comment", state.SubjectKind)
		assert.Equal(t, "announced", state.State)
		assert.Equal(t, "did:plc:fanoutcommenter000000001", state.AuthorDID)

		comment(t, svc, fanCommenterDID, "update", fanCommentRKey, fanCIDB,
			commentRecord(fanPostURI, fanPostURI, "edited words"))
		comment(t, svc, fanCommenterDID, "delete", fanCommentRKey, "", nil)

		rows := announcesBy(groupAnnounces(t, w.db), fanCommenterDID)
		require.Equal(t, []string{"Create", "Update", "Delete"}, innerKinds(rows))
		for i, want := range []struct {
			kind    string
			content string
		}{{"Create", "first words"}, {"Update", "edited words"}} {
			row := rows[i]
			requireGroupAnnounce(t, row, "did:plc:fanoutcommenter000000001", want.kind)
			inner := innerActivity(t, row)
			assert.Equal(t, want.kind, inner["type"])
			assert.Equal(t, "https://coves.social/ap/actor/did:plc:fanoutcommenter000000001", inner["actor"])
			note := objectAt(t, row.Payload, "object", "object")
			assert.Equal(t, "Note", note["type"])
			assert.Equal(t, "https://coves.social/ap/object/did:plc:fanoutcommenter000000001/social.coves.community.comment/3mfancmnt0001", note["id"])
			assert.Equal(t, "https://coves.social/ap/actor/did:plc:fanoutcommenter000000001", note["attributedTo"])
			assert.Equal(t, "https://coves.social/ap/object/did:plc:fanoutauthor000000000001/social.coves.community.postv2/3mfanpost0001", note["inReplyTo"])
			assert.Equal(t, "https://coves.social/ap/actor/did:plc:fanoutgroup0000000000001", note["audience"])
			assert.Contains(t, note["content"], want.content)
		}
		deleted := rows[2]
		requireGroupAnnounce(t, deleted, "did:plc:fanoutcommenter000000001", "Delete")
		inner := innerActivity(t, deleted)
		assert.Equal(t, "Delete", inner["type"])
		assert.Equal(t, "https://coves.social/ap/actor/did:plc:fanoutcommenter000000001", inner["actor"])
		assert.Equal(t, "https://coves.social/ap/object/did:plc:fanoutcommenter000000001/social.coves.community.comment/3mfancmnt0001",
			innerObjectID(deleted.Payload), "the Delete names the Note")

		state = announceState(t, w.db, fanCommentURI)
		require.NotNil(t, state)
		assert.Equal(t, "comment", state.SubjectKind)
		assert.Equal(t, "deleted", state.State)
	})

	t.Run("a replayed create and a replayed edit are announced once", func(t *testing.T) {
		w := newFanoutWorld(t)
		svc := w.newService(t, atClock(fanNow))
		announcePost(t, svc, fanPostRKey, fanPostURI)

		for range 2 {
			comment(t, svc, fanCommenterDID, "create", fanCommentRKey, fanCIDA,
				commentRecord(fanPostURI, fanPostURI, "first words"))
		}
		for range 2 {
			comment(t, svc, fanCommenterDID, "update", fanCommentRKey, fanCIDB,
				commentRecord(fanPostURI, fanPostURI, "edited words"))
		}

		rows := announcesBy(groupAnnounces(t, w.db), fanCommenterDID)
		assert.Equal(t, []string{"Create", "Update"}, innerKinds(rows))
		state := announceState(t, w.db, fanCommentURI)
		require.NotNil(t, state)
		assert.Equal(t, "announced", state.State)
	})
}

// B7 (DoD6): a comment in the thread of a post the Group has not accepted
// (stored but never accepted, or whose acceptance was deleted) is claimed and
// announces nothing, while the commenter's comment on an announced post in
// the same Group is announced.
func TestFanout_CommentOnAPostTheGroupDoesNotAnnounceIsNotAnnounced(t *testing.T) {
	for _, tc := range []struct {
		name string
		root func(t *testing.T, w *fanoutWorld, svc *Service)
	}{
		{
			name: "root stored but never accepted",
			root: func(t *testing.T, w *fanoutWorld, svc *Service) {
				authorPost(t, svc, "create", fanPostRKey, fanCIDA, "never accepted")
				state := announceState(t, w.db, fanPostURI)
				require.NotNil(t, state, "the post is stored for its Group")
				require.Empty(t, state.State, "no acceptance was applied")
			},
		},
		{
			name: "root announced, then its acceptance deleted",
			root: func(t *testing.T, w *fanoutWorld, svc *Service) {
				announcePost(t, svc, fanPostRKey, fanPostURI)
				accept(t, svc, "delete", fanPostURI, "")
				state := announceState(t, w.db, fanPostURI)
				require.NotNil(t, state)
				require.Equal(t, "held", state.State, "the community removed its acceptance")
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newFanoutWorld(t)
			svc := w.newService(t, atClock(fanNow))
			announcePost(t, svc, fanSecondPostRKey, fanSecondPostURI)
			tc.root(t, w, svc)

			comment(t, svc, fanCommenterDID, "create", fanCommentRKey, fanCIDA,
				commentRecord(fanPostURI, fanPostURI, "on the unannounced post"))
			comment(t, svc, fanCommenterDID, "create", fanSecondCommentRKey, fanCIDA,
				commentRecord(fanSecondPostURI, fanSecondPostURI, "on the announced post"))

			rows := announcesBy(groupAnnounces(t, w.db), fanCommenterDID)
			require.Equal(t, []string{"Create"}, innerKinds(rows),
				"only the comment on the announced post is announced")
			assert.Equal(t, fanSecondNoteID, innerObjectID(rows[0].Payload))
			if state := announceState(t, w.db, fanCommentURI); state != nil {
				assert.NotEqual(t, "announced", state.State, "the comment on the unannounced post is not announced")
			}
		})
	}
}

// B8 (DoD7): while the Group is frozen a native comment and a native vote on
// its announced post enqueue nothing; the comment's create is recorded as
// withheld and the vote writes no vote row. Once the Group federates again a
// new vote is announced.
func TestFanout_FrozenGroupAnnouncesNoCommentOrVote(t *testing.T) {
	w := newFanoutWorld(t)
	svc := w.newService(t, atClock(fanNow))
	announcePost(t, svc, fanPostRKey, fanPostURI)
	freezeGroup(t, w)

	comment(t, svc, fanCommenterDID, "create", fanCommentRKey, fanCIDA,
		commentRecord(fanPostURI, fanPostURI, "while frozen"))
	vote(t, svc, fanVoterDID, "create", fanVoteRKey, fanCIDA, fanPostURI, "up")

	rows := groupAnnounces(t, w.db)
	assert.Empty(t, announcesBy(rows, fanCommenterDID), "no comment is announced")
	assert.Empty(t, announcesBy(rows, fanVoterDID), "no vote is announced")
	state := announceState(t, w.db, fanCommentURI)
	require.NotNil(t, state, "the comment's create is recorded")
	assert.Equal(t, "comment", state.SubjectKind)
	assert.Equal(t, store.UnsentCreateWithheld, state.UnsentTransition)
	assert.Empty(t, state.LastAnnouncedCID, "nothing was announced")
	assert.Zero(t, state.AnnounceSeq)
	assert.Zero(t, outboundVoteRows(t, w, fanVoteURI), "the frozen vote writes no vote row")

	resumeGroup(t, w)
	vote(t, svc, fanVoterDID, "create", fanSecondVoteRKey, fanCIDA, fanPostURI, "up")
	assert.Equal(t, []string{"Like"}, innerKinds(announcesBy(groupAnnounces(t, w.db), fanVoterDID)),
		"a vote cast once the Group federates again is announced")
}

// outboundVoteRows counts the vote rows of voteURI.
func outboundVoteRows(t *testing.T, w *fanoutWorld, voteURI string) int {
	t.Helper()
	var n int
	require.NoError(t, w.db.QueryRowContext(context.Background(),
		`SELECT count(*) FROM outbound_votes WHERE vote_at_uri = $1`, voteURI).Scan(&n))
	return n
}
