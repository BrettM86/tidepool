package ingest

import (
	"context"
	"database/sql"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/store"
)

// Final review r5 Suggestion 9 (S25 gap): a delivery held on a remote
// author's subject (a pause-held Announce{Create} the pause's lift re-keyed
// onto its held or removed subject) is settled against the deleted state
// when the author deletes the subject, directly or with their account, and
// is cancelled instead of staying held for good.

// groupCreateAnnounceOf is the Group's Announce{Create} of subjectURI.
func groupCreateAnnounceOf(t *testing.T, db *sql.DB, subjectURI string) string {
	t.Helper()
	var activityID string
	require.NoError(t, db.QueryRowContext(context.Background(), `
		SELECT activity_id FROM outbound_activities
		WHERE kind = 'Announce' AND inner_kind = 'Create' AND object_at_uri = $1`, subjectURI).Scan(&activityID))
	return activityID
}

// holdOnSubject puts every delivery of activityID back held on subjectURI,
// as the pause's lift re-keys a held Create onto its removed subject.
func holdOnSubject(t *testing.T, db *sql.DB, activityID, subjectURI string) {
	t.Helper()
	result, err := db.ExecContext(context.Background(), `
		UPDATE outbound_deliveries SET state = 'held', held_reason = $2, held_subject = $3
		WHERE activity_id = $1`, activityID, store.HeldReasonObject, subjectURI)
	require.NoError(t, err)
	rows, err := result.RowsAffected()
	require.NoError(t, err)
	require.Positive(t, rows, "setup: %s has deliveries to hold", activityID)
}

// assertAllCancelled asserts every delivery of activityID is cancelled.
func assertAllCancelled(t *testing.T, db *sql.DB, activityID, msg string) {
	t.Helper()
	states := deliveryStatesOnly(t, db, activityID)
	require.NotEmpty(t, states)
	for inbox, state := range states {
		assert.Equal(t, "cancelled", state, "%s: %s", msg, inbox)
	}
}

func TestHeldOnASubjectIsCancelledByItsRemoteAuthorsDelete(t *testing.T) {
	for _, tc := range []struct {
		name string
		// deleted is the subject the delete removes (the post or the comment).
		deleted func(s *bobSubjects) string
		apply   func(t *testing.T, s *bobSubjects)
	}{
		{
			name:    "direct Delete of the post",
			deleted: func(s *bobSubjects) string { return s.postURI },
			apply: func(t *testing.T, s *bobSubjects) {
				require.Equal(t, http.StatusAccepted, s.w.h.deliverToUserInbox(s.bob, bobPageDelete()))
			},
		},
		{
			name:    "direct Delete of the comment",
			deleted: func(s *bobSubjects) string { return s.commentURI },
			apply: func(t *testing.T, s *bobSubjects) {
				require.Equal(t, http.StatusAccepted, s.w.h.deliverToUserInbox(s.bob,
					lemmyDeleteNote(directBobDeleteID, groupFollowBobID, directBobNoteID)))
			},
		},
		{
			name:    "account Delete (the post)",
			deleted: func(s *bobSubjects) string { return s.postURI },
			apply: func(t *testing.T, s *bobSubjects) {
				require.Equal(t, http.StatusAccepted, s.w.h.deliverToUserInbox(s.bob,
					lemmyDeletePerson(remoteDeleteBobPersonID, groupFollowBobID, groupFollowBobID)))
			},
		},
		{
			name:    "account Delete (the comment)",
			deleted: func(s *bobSubjects) string { return s.commentURI },
			apply: func(t *testing.T, s *bobSubjects) {
				require.Equal(t, http.StatusAccepted, s.w.h.deliverToUserInbox(s.bob,
					lemmyDeletePerson(remoteDeleteBobPersonID, groupFollowBobID, groupFollowBobID)))
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newBobSubjects(t, false)
			h := s.w.h
			subject := tc.deleted(s)
			createID := groupCreateAnnounceOf(t, h.db, subject)
			holdOnSubject(t, h.db, createID, subject)

			tc.apply(t, s)
			h.drain()

			_, state := announceStateOf(t, h.db, subject)
			require.Equal(t, "deleted", state, "the subject is deleted")
			assertAllCancelled(t, h.db, createID, "the Create held on the deleted subject is cancelled")
		})
	}
}
