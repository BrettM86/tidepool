package fanout

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/store"
)

// Chunk 14a fix round 1: owed transitions that the first replay lost or
// blocked on.

// groupUndoAnnounceID is the id of the Group's only Announce of a vote Undo.
func groupUndoAnnounceID(t *testing.T, w *fanoutWorld) string {
	t.Helper()
	ids := []string{}
	for _, row := range groupAnnounces(t, w.db) {
		if row.InnerKind.String == "Undo" {
			ids = append(ids, row.ActivityID)
		}
	}
	require.Len(t, ids, 1, "setup: one Group Announce of a vote Undo")
	return ids[0]
}

// setDeliveryDue moves activityID's delivery to host's inbox out of the
// worker's reach (later) or back into it (now).
func setDeliveryDue(t *testing.T, w *fanoutWorld, activityID, host string, later bool) {
	t.Helper()
	at := "now()"
	if later {
		at = "now() + interval '1 hour'"
	}
	result, err := w.db.ExecContext(context.Background(), `
		UPDATE outbound_deliveries SET next_attempt_at = `+at+`
		WHERE activity_id = $1 AND target_inbox = $2`, activityID, "https://"+host+"/inbox")
	require.NoError(t, err)
	n, err := result.RowsAffected()
	require.NoError(t, err)
	require.Equal(t, int64(1), n, "setup: one delivery of %s to %s", activityID, host)
}

// containsKind reports whether any receipt carries an inner activity of kind.
func containsKind(receipts []string, kind string) bool {
	for _, r := range receipts {
		if strings.Contains(r, " "+kind+" ") {
			return true
		}
	}
	return false
}

// I1: the Group's Announce of a vote Undo delivered to one follower inbox
// and cancelled at its claim for the other because the Group froze reaches
// the other inbox once when the Group unfreezes, whichever delivery settled
// first (the delivered one deletes the vote row and its owed marker). An
// Undo a later live vote of the voter on the same post superseded is not
// sent: the peer would drop that vote.
func TestFanoutResume_VoteUndoCancelledForOneInboxReachesIt(t *testing.T) {
	for _, tc := range []struct {
		name string
		// settle delivers the Undo to a.test and has b.test's cancelled at
		// claim, leaving the Group frozen.
		settle func(t *testing.T, s setup, undoID string)
		// recast, when set, has the voter vote again on the post while the
		// Group federates, before the final freeze.
		recast bool
		want   func(likeID string) []string
	}{
		{
			name: "delivered to a.test first",
			settle: func(t *testing.T, s setup, undoID string) {
				setDeliveryDue(t, s.w, undoID, "b.test", true)
				runWorkerUntilIdle(t, s.worker)
				require.Nil(t, voteRow(t, s.w, fanVoteURI), "setup: the delivered Undo settles the vote row")
				freezeGroup(t, s.w)
				setDeliveryDue(t, s.w, undoID, "b.test", false)
				runWorkerUntilIdle(t, s.worker)
			},
			want: func(likeID string) []string { return []string{"b.test/inbox Undo " + likeID} },
		},
		{
			name: "cancelled for b.test first",
			settle: func(t *testing.T, s setup, undoID string) {
				setDeliveryDue(t, s.w, undoID, "a.test", true)
				freezeGroup(t, s.w)
				runWorkerUntilIdle(t, s.worker)
				require.Equal(t, store.UnsentUndoOwed, voteRow(t, s.w, fanVoteURI).UnsentTransition,
					"setup: the cancel records the Undo owed")
				// The Group federates again without a replay, long enough for
				// a.test's delivery to settle the vote row and its marker.
				resumeGroup(t, s.w)
				setDeliveryDue(t, s.w, undoID, "a.test", false)
				runWorkerUntilIdle(t, s.worker)
				require.Nil(t, voteRow(t, s.w, fanVoteURI), "setup: the delivered Undo settles the vote row")
				freezeGroup(t, s.w)
			},
			want: func(likeID string) []string { return []string{"b.test/inbox Undo " + likeID} },
		},
		{
			name: "superseded by a re-cast",
			settle: func(t *testing.T, s setup, undoID string) {
				setDeliveryDue(t, s.w, undoID, "b.test", true)
				runWorkerUntilIdle(t, s.worker)
				freezeGroup(t, s.w)
				setDeliveryDue(t, s.w, undoID, "b.test", false)
				runWorkerUntilIdle(t, s.worker)
			},
			recast: true,
			want: func(string) []string {
				return []string{"a.test/inbox Like " + fanPageID, "b.test/inbox Like " + fanPageID}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, inbox := newClaimCancelSetup(t)
			announcePost(t, s.svc, fanPostRKey, fanPostURI)
			vote(t, s.svc, fanVoterDID, "create", fanVoteRKey, fanCIDA, fanPostURI, "up")
			runWorkerUntilIdle(t, s.worker)
			likes := announcesBy(groupAnnounces(t, s.w.db), fanVoterDID)
			require.Len(t, likes, 1)
			likeID := innerID(t, likes[0])
			vote(t, s.svc, fanVoterDID, "delete", fanVoteRKey, "", fanPostURI, "")
			undoID := groupUndoAnnounceID(t, s.w)

			tc.settle(t, s, undoID)
			if tc.recast {
				resumeGroup(t, s.w)
				vote(t, s.svc, fanVoterDID, "create", fanSecondVoteRKey, fanCIDB, fanPostURI, "up")
				freezeGroup(t, s.w)
			}

			received := len(inbox.received())
			resumeGroupWith(t, s.w, s.svc)
			runWorkerUntilIdle(t, s.worker)

			got := receivedInner(inbox.received()[received:])
			assert.ElementsMatch(t, tc.want(likeID), got, "the owed Undo reaches the inbox that lacks it, once")
			if tc.recast {
				assert.False(t, containsKind(got, "Undo"), "a superseded Undo is not sent")
			}
		})
	}
}

// I2: an Update cancelled at its claim leaves last_announced_cid at a
// version peers never received. An edit away from it and back while the
// Group is frozen is no revert to what peers hold: the Update stays owed and
// reaches each follower once, with the reverted content, on unfreeze.
func TestFanoutResume_RevertToAClaimCancelledVersionStaysOwed(t *testing.T) {
	for _, tc := range []struct {
		name       string
		subjectURI string
		objectID   string
		// announce sends version A and enqueues the Update to version B.
		announce func(t *testing.T, s setup)
		// edit edits to cid with text while the Group is frozen.
		edit func(t *testing.T, s setup, cid, text string)
		// content is the edited text an Update carries.
		content func(t *testing.T, body map[string]any) string
	}{
		{
			name:       "post",
			subjectURI: fanPostURI,
			objectID:   fanPageID,
			announce: func(t *testing.T, s setup) {
				announcePost(t, s.svc, fanPostRKey, fanPostURI)
				runWorkerUntilIdle(t, s.worker)
				authorPost(t, s.svc, "update", fanPostRKey, fanCIDB, "version B")
				accept(t, s.svc, "update", fanPostURI, fanCIDB)
			},
			edit: func(t *testing.T, s setup, cid, text string) {
				authorPost(t, s.svc, "update", fanPostRKey, cid, text)
				accept(t, s.svc, "update", fanPostURI, cid)
			},
			content: func(t *testing.T, body map[string]any) string {
				object, _ := body["object"].(map[string]any)
				page, _ := object["object"].(map[string]any)
				name, _ := page["name"].(string)
				return name
			},
		},
		{
			name:       "comment",
			subjectURI: fanCommentURI,
			objectID:   fanNoteID,
			announce: func(t *testing.T, s setup) {
				announcePost(t, s.svc, fanPostRKey, fanPostURI)
				comment(t, s.svc, fanCommenterDID, "create", fanCommentRKey, fanCIDA,
					commentRecord(fanPostURI, fanPostURI, "version A"))
				runWorkerUntilIdle(t, s.worker)
				comment(t, s.svc, fanCommenterDID, "update", fanCommentRKey, fanCIDB,
					commentRecord(fanPostURI, fanPostURI, "version B"))
			},
			edit: func(t *testing.T, s setup, cid, text string) {
				comment(t, s.svc, fanCommenterDID, "update", fanCommentRKey, cid,
					commentRecord(fanPostURI, fanPostURI, text))
			},
			content: func(t *testing.T, body map[string]any) string {
				object, _ := body["object"].(map[string]any)
				note, _ := object["object"].(map[string]any)
				content, _ := note["content"].(string)
				return content
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, inbox := newClaimCancelSetup(t)
			tc.announce(t, s)
			freezeGroup(t, s.w)
			runWorkerUntilIdle(t, s.worker)
			require.Equal(t, store.UnsentUpdateOwed, announceState(t, s.w.db, tc.subjectURI).UnsentTransition,
				"setup: the Update to B is cancelled at its claim")

			tc.edit(t, s, fanCIDC, "version C")
			tc.edit(t, s, fanCIDB, "version B")
			require.Equal(t, store.UnsentUpdateOwed, announceState(t, s.w.db, tc.subjectURI).UnsentTransition,
				"peers never received B: the Update stays owed")

			received := len(inbox.received())
			resumeGroupWith(t, s.w, s.svc)
			runWorkerUntilIdle(t, s.worker)

			posts := inbox.received()[received:]
			assert.ElementsMatch(t,
				[]string{"a.test/inbox Update " + tc.objectID, "b.test/inbox Update " + tc.objectID},
				receivedInner(posts), "each follower inbox receives the owed Update once")
			for _, p := range posts {
				assert.Contains(t, tc.content(t, p.body), "version B", "%s: the Update carries B", p.path)
			}
		})
	}
}

// I4: a subject whose replay fails every time (Postgres refuses its
// Announce, or its stored record no longer decodes) neither rolls back the
// unfreeze nor keeps the other owed subjects from being sent: it stays owed,
// and the next time the Group federates again it is replayed.
func TestFanoutResume_AFailingSubjectStaysOwedAndTheGroupFederates(t *testing.T) {
	for _, tc := range []struct {
		name string
		// fail makes the comment's replay fail; it returns the repair.
		fail func(t *testing.T, w *fanoutWorld) (repair func())
	}{
		{
			name: "Postgres refuses the Announce",
			fail: func(t *testing.T, w *fanoutWorld) func() {
				ctx := context.Background()
				_, err := w.db.ExecContext(ctx, `
					CREATE OR REPLACE FUNCTION refuse_owed_comment_announce() RETURNS trigger AS $$
					BEGIN
						IF NEW.object_at_uri = '`+fanCommentURI+`' THEN
							RAISE EXCEPTION 'refused for the test';
						END IF;
						RETURN NEW;
					END $$ LANGUAGE plpgsql;
					CREATE TRIGGER refuse_owed_comment_announce BEFORE INSERT ON outbound_activities
						FOR EACH ROW EXECUTE FUNCTION refuse_owed_comment_announce();`)
				require.NoError(t, err)
				repair := func() {
					_, err := w.db.ExecContext(ctx, `
						DROP TRIGGER IF EXISTS refuse_owed_comment_announce ON outbound_activities;
						DROP FUNCTION IF EXISTS refuse_owed_comment_announce();`)
					require.NoError(t, err)
				}
				t.Cleanup(repair)
				return repair
			},
		},
		{
			name: "the stored record does not decode",
			fail: func(t *testing.T, w *fanoutWorld) func() {
				ctx := context.Background()
				var record []byte
				require.NoError(t, w.db.QueryRowContext(ctx,
					`SELECT record FROM group_announce_states WHERE subject_uri = $1`, fanCommentURI).Scan(&record))
				_, err := w.db.ExecContext(ctx,
					`UPDATE group_announce_states SET record = '[]'::jsonb WHERE subject_uri = $1`, fanCommentURI)
				require.NoError(t, err)
				return func() {
					_, err := w.db.ExecContext(ctx,
						`UPDATE group_announce_states SET record = $2::jsonb WHERE subject_uri = $1`, fanCommentURI, string(record))
					require.NoError(t, err)
				}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newFanoutWorld(t)
			svc := w.newService(t, atClock(fanNow))
			announcePost(t, svc, fanPostRKey, fanPostURI)
			comment(t, svc, fanCommenterDID, "create", fanCommentRKey, fanCIDA,
				commentRecord(fanPostURI, fanPostURI, "first words"))
			freezeGroup(t, w)
			authorPost(t, svc, "update", fanPostRKey, fanCIDB, "edited while frozen")
			accept(t, svc, "update", fanPostURI, fanCIDB)
			comment(t, svc, fanCommenterDID, "update", fanCommentRKey, fanCIDB,
				commentRecord(fanPostURI, fanPostURI, "comment edited while frozen"))
			repair := tc.fail(t, w)
			before := groupAnnounces(t, w.db)

			resumeGroupWith(t, w, svc)

			state, err := w.hosted.GetFederationState(context.Background(), fanGroupDID)
			require.NoError(t, err)
			assert.Nil(t, state.Community.FrozenAt, "the Group federates again")
			replayed := announcesSince(before, groupAnnounces(t, w.db))
			require.Equal(t, []string{"Update"}, innerKinds(replayed), "the other owed subject is sent")
			assert.Equal(t, fanPageID, innerObjectID(replayed[0].Payload))
			assert.Empty(t, announceState(t, w.db, fanPostURI).UnsentTransition)
			assert.Equal(t, store.UnsentUpdateOwed, announceState(t, w.db, fanCommentURI).UnsentTransition,
				"the failing subject stays owed")

			repair()
			sent := groupAnnounces(t, w.db)
			freezeGroup(t, w)
			resumeGroupWith(t, w, svc)
			again := announcesSince(sent, groupAnnounces(t, w.db))
			require.Equal(t, []string{"Update"}, innerKinds(again), "the next resume replays it")
			assert.Equal(t, fanNoteID, innerObjectID(again[0].Payload))
			assert.Empty(t, announceState(t, w.db, fanCommentURI).UnsentTransition)
		})
	}
}

// I6c: an edit then a delete of an announced post, both enqueued while the
// Group federates and both cancelled at their claims after it froze: the
// Update's cancel finds the subject deleted and records nothing, the
// Delete's records delete_owed, and the Delete reaches each follower once.
func TestFanoutResume_CancelledUpdateOfADeletedPostLeavesItsDeleteOwed(t *testing.T) {
	s, inbox := newClaimCancelSetup(t)
	announcePost(t, s.svc, fanPostRKey, fanPostURI)
	runWorkerUntilIdle(t, s.worker)
	authorPost(t, s.svc, "update", fanPostRKey, fanCIDB, "edited before the freeze")
	accept(t, s.svc, "update", fanPostURI, fanCIDB)
	authorPost(t, s.svc, "delete", fanPostRKey, "", "")
	freezeGroup(t, s.w)
	runWorkerUntilIdle(t, s.worker)
	require.Equal(t, store.UnsentDeleteOwed, announceState(t, s.w.db, fanPostURI).UnsentTransition)

	received := len(inbox.received())
	resumeGroupWith(t, s.w, s.svc)
	runWorkerUntilIdle(t, s.worker)

	assert.ElementsMatch(t, []string{"a.test/inbox Delete " + fanPageID, "b.test/inbox Delete " + fanPageID},
		receivedInner(inbox.received()[received:]), "each follower inbox receives the owed Delete once")
}

// I6d: a resume revives only the deliveries cancelled because the Group did
// not federate: a vote Undo's delivery cancelled for another reason (a
// blocked host) stays cancelled.
func TestFanoutResume_RevivesOnlyGroupNotFederatingCancels(t *testing.T) {
	s, inbox := newClaimCancelSetup(t)
	announcePost(t, s.svc, fanPostRKey, fanPostURI)
	vote(t, s.svc, fanVoterDID, "create", fanVoteRKey, fanCIDA, fanPostURI, "up")
	runWorkerUntilIdle(t, s.worker)
	likeID := innerID(t, announcesBy(groupAnnounces(t, s.w.db), fanVoterDID)[0])
	vote(t, s.svc, fanVoterDID, "delete", fanVoteRKey, "", fanPostURI, "")
	undoID := groupUndoAnnounceID(t, s.w)
	freezeGroup(t, s.w)
	runWorkerUntilIdle(t, s.worker)
	_, err := s.w.db.ExecContext(context.Background(), `
		UPDATE outbound_deliveries SET last_error_class = 'host_blocked'
		WHERE activity_id = $1 AND target_inbox = 'https://b.test/inbox' AND state = 'cancelled'`, undoID)
	require.NoError(t, err)

	received := len(inbox.received())
	resumeGroupWith(t, s.w, s.svc)
	runWorkerUntilIdle(t, s.worker)

	assert.Equal(t, []string{"a.test/inbox Undo " + likeID}, receivedInner(inbox.received()[received:]),
		"only the delivery cancelled for the Group is sent again")
}
