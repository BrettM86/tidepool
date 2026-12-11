package fanout

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/labels"
)

// Chunk 16, review round 1: stored labels at first announce, labels stored
// while the hosted applier was not running, first announces racing a
// takedown, and the removed Group's "may have reached peers" read.

// removalSourcesOf lists subject's removal sources in the Group as
// "<kind> <key>", sorted.
func removalSourcesOf(t *testing.T, db *sql.DB, subjectURI string) []string {
	t.Helper()
	rows, err := db.QueryContext(context.Background(), `
		SELECT source_kind || ' ' || source_key FROM group_removal_sources
		WHERE group_did = $1 AND subject_uri = $2 ORDER BY 1`, fanGroupDID, subjectURI)
	require.NoError(t, err)
	defer func() { _ = rows.Close() }()
	out := []string{}
	for rows.Next() {
		var line string
		require.NoError(t, rows.Scan(&line))
		out = append(out, line)
	}
	require.NoError(t, rows.Err())
	return out
}

// I-5 (a, c): an account `!takedown` stored before its author's post is
// accepted keeps the post from being announced, records the account_label
// source, and its negation sends no Undo{Delete} of a Delete peers never
// received, and clears the source.
func TestFanoutLabels_StoredAccountTakedownBeforeAcceptanceIsHonored(t *testing.T) {
	w := newFanoutWorld(t)
	w.mintServicePerson(t)
	svc := w.newService(t)
	labeler := w.newLabeler(t, svc)
	authorPost(t, svc, "create", fanPostRKey, fanCIDA, "first title")
	labeler.takedown(t, fanAuthorDID, "", false)

	accept(t, svc, "create", fanPostURI, fanCIDA)

	assert.Equal(t, []string{}, innerTypes(t, groupAnnounces(t, w.db)), "no Announce{Create}")
	state := announceState(t, w.db, fanPostURI)
	require.NotNil(t, state)
	assert.Equal(t, "removed", state.State, "the post is recorded removed")
	assert.Equal(t, []string{"account_label " + fanAuthorDID}, removalSourcesOf(t, w.db, fanPostURI),
		"the stored account label is the post's source")

	labeler.takedown(t, fanAuthorDID, "", true)
	assert.Equal(t, []string{}, innerTypes(t, groupAnnounces(t, w.db)), "no Undo{Delete} of a post never announced")
	assert.Equal(t, []string{}, removalSourcesOf(t, w.db, fanPostURI), "the negation clears the source")
}

// I-5 (b): an account `!takedown` stored before its author's native comment
// keeps the comment from being announced.
func TestFanoutLabels_StoredAccountTakedownBeforeCommentIsHonored(t *testing.T) {
	w := newFanoutWorld(t)
	w.mintServicePerson(t)
	svc := w.newService(t)
	labeler := w.newLabeler(t, svc)
	announcePost(t, svc, fanPostRKey, fanPostURI)
	labeler.takedown(t, fanCommenterDID, "", false)

	comment(t, svc, fanCommenterDID, "create", fanCommentRKey, fanCIDA, commentRecord(fanPostURI, fanPostURI, "words"))

	assert.Empty(t, announcesBy(groupAnnounces(t, w.db), fanCommenterDID), "no Announce of the comment")
	if state := announceState(t, w.db, fanCommentURI); state != nil {
		assert.NotEqual(t, "announced", state.State)
	}
}

// I-5 (b): the comment's first announce reads its author's account label
// itself, not only through the ban check: with the service clock past the
// label's exp and the database clock before it (the label lapsing between
// the two reads), the ban check lets the comment through and the stored
// label still keeps it unannounced, as its account_label source.
func TestFanoutLabels_CommentFirstAnnounceReadsTheAuthorsLabel(t *testing.T) {
	w := newFanoutWorld(t)
	w.mintServicePerson(t)
	svc := w.newService(t, atClock(time.Now().Add(time.Hour)))
	labeler := w.newLabeler(t, svc)
	announcePost(t, svc, fanPostRKey, fanPostURI)
	labeler.takedown(t, fanCommenterDID, w.dbExp(t, 30*time.Minute), false)

	comment(t, svc, fanCommenterDID, "create", fanCommentRKey, fanCIDA, commentRecord(fanPostURI, fanPostURI, "words"))

	assert.Empty(t, announcesBy(groupAnnounces(t, w.db), fanCommenterDID), "no Announce of the comment")
	assert.Equal(t, []string{"account_label " + fanCommenterDID}, removalSourcesOf(t, w.db, fanCommentURI))
}

// I-5: a community `!takedown` standing when a post of its Group is first
// accepted records the community_label source on it.
func TestFanoutLabels_StoredCommunityTakedownAtFirstAnnounceIsRecorded(t *testing.T) {
	w := newFanoutWorld(t)
	w.mintServicePerson(t)
	svc := w.newService(t)
	labeler := w.newLabeler(t, svc)
	labeler.takedown(t, fanGroupDID, "", false)
	authorPost(t, svc, "create", fanPostRKey, fanCIDA, "first title")

	accept(t, svc, "create", fanPostURI, fanCIDA)

	assert.Equal(t, []string{}, innerTypes(t, groupAnnounces(t, w.db)), "no Announce{Create}")
	assert.Equal(t, []string{"community_label " + fanGroupDID}, removalSourcesOf(t, w.db, fanPostURI),
		"the stored community label is the post's source")
}

// S-2: a PDS takedown of the author's account standing when the post is
// first accepted records the account_status source on it.
func TestFanoutLabels_StandingAccountStatusTakedownAtFirstAnnounceIsRecorded(t *testing.T) {
	w := newFanoutWorld(t)
	w.mintServicePerson(t)
	svc := w.newService(t)
	authorPost(t, svc, "create", fanPostRKey, fanCIDA, "first title")
	announcePost(t, svc, fanSecondPostRKey, fanSecondPostURI) // mints the author's persona
	_, err := w.db.ExecContext(context.Background(), `
		UPDATE ap_actors SET pause_sources = pause_sources || '{"account-status:x": "takendown"}'::jsonb,
		       delivery_paused = true
		WHERE did = $1`, fanAuthorDID)
	require.NoError(t, err)

	accept(t, svc, "create", fanPostURI, fanCIDA)

	assert.Equal(t, []string{"account_status " + fanAuthorDID}, removalSourcesOf(t, w.db, fanPostURI))
	state := announceState(t, w.db, fanPostURI)
	require.NotNil(t, state)
	assert.Equal(t, "removed", state.State)
}

// I-3: labels stored while the hosted applier was not registered (the
// switch off, or a consumer before this build) take effect at start through
// Activate: an announced post gets one Delete for its record label, the
// community label sets label_removed, and a second start changes nothing.
func TestFanoutLabels_ActivateAppliesLabelsStoredWithoutTheApplier(t *testing.T) {
	w := newFanoutWorld(t)
	w.mintServicePerson(t)
	svc := w.newService(t)
	announcePost(t, svc, fanPostRKey, fanPostURI)
	_, client := w.serveFollowerInbox(t)
	runWorkerUntilIdle(t, w.worker(t, client))

	without := &labelWorld{store: labels.NewPostgresStore(w.db), key: w.newLabeler(t, svc).key}
	without.takedown(t, fanPostURI, "", false)
	without.takedown(t, fanGroupDID, "", false)
	require.Equal(t, []string{"Create"}, innerTypes(t, groupAnnounces(t, w.db)), "precondition: nothing applied yet")
	require.False(t, labelRemoved(t, w), "precondition: label_removed unset")

	activating := labels.NewPostgresStore(w.db, svc.LabelApplier())
	require.NoError(t, activating.Activate(context.Background()))

	const deleted = "Delete https://coves.social/ap/actor/did:tidepool:moderation https://coves.social/ap/object/did:plc:fanoutauthor000000000001/social.coves.community.postv2/3mfanpost0001"
	assert.Equal(t, []string{deleted}, moderationRows(t, w), "one Delete of the announced post")
	assert.True(t, labelRemoved(t, w), "the community label sets label_removed")
	assert.Equal(t, []string{"community_label " + fanGroupDID, "record_label " + fanPostURI},
		removalSourcesOf(t, w.db, fanPostURI))

	require.NoError(t, activating.Activate(context.Background()))
	assert.Equal(t, []string{deleted}, moderationRows(t, w), "a second start announces nothing")
}

// blockingApplier holds a label's transaction open after the appliers before
// it ran, until release is closed.
type blockingApplier struct {
	entered chan struct{}
	release chan struct{}
}

func (b blockingApplier) ApplyLabel(context.Context, *sql.Tx, labels.Stored) error {
	close(b.entered)
	<-b.release
	return nil
}

// I-2: a first announce that runs while a takedown of its subject or author
// is applied but not yet committed waits for it, reads it, and announces
// nothing.
func TestFanoutLabels_FirstAnnounceWaitsForAnUncommittedTakedown(t *testing.T) {
	for _, tc := range []struct {
		name    string
		subject string
		source  string
	}{
		{"record label", fanPostURI, "record_label " + fanPostURI},
		{"account label", fanAuthorDID, "account_label " + fanAuthorDID},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newFanoutWorld(t)
			w.mintServicePerson(t)
			svc := w.newService(t)
			// The author's persona exists, so the acceptance mints nothing
			// (a mint takes the account lock on its own), and the author has
			// no announced, held or removed subject, so the takedown locks no
			// Group row.
			announcePost(t, svc, fanSecondPostRKey, fanSecondPostURI)
			authorPost(t, svc, "delete", fanSecondPostRKey, "", "")
			require.Equal(t, "deleted", announceState(t, w.db, fanSecondPostURI).State)
			authorPost(t, svc, "create", fanPostRKey, fanCIDA, "first title")
			block := blockingApplier{entered: make(chan struct{}), release: make(chan struct{})}
			labeler := &labelWorld{
				store: labels.NewPostgresStore(w.db, svc.LabelApplier(), block),
				key:   w.newLabeler(t, svc).key,
			}

			labelDone := make(chan struct{})
			go func() {
				defer close(labelDone)
				labeler.takedown(t, tc.subject, "", false)
			}()
			<-block.entered

			acceptDone := make(chan error, 1)
			go func() {
				acceptDone <- acceptCommit(svc, "create", fanPostURI, fanCIDA)
			}()
			finished := false
			select {
			case err := <-acceptDone:
				require.NoError(t, err)
				finished = true
				t.Errorf("the acceptance committed while the takedown was uncommitted")
			case <-time.After(500 * time.Millisecond):
			}
			close(block.release)
			<-labelDone
			if !finished {
				select {
				case err := <-acceptDone:
					require.NoError(t, err)
				case <-time.After(10 * time.Second):
					t.Fatal("the acceptance did not finish after the takedown committed")
				}
			}

			for _, row := range groupAnnounces(t, w.db) {
				assert.NotEqual(t, "https://coves.social/ap/object/did:plc:fanoutauthor000000000001/social.coves.community.postv2/3mfanpost0001",
					innerObjectID(row.Payload), "no Announce of the post")
			}
			assert.Equal(t, []string{tc.source}, removalSourcesOf(t, w.db, fanPostURI))
		})
	}
}

// I-4: a removed Group announces the Delete of a subject whose only Create
// deliveries were attempted and then poisoned or cancelled: a peer may hold
// it (the last POST's answer may have been lost).
func TestFanoutLabels_RemovedGroupDeletesASubjectWhoseCreateWasAttempted(t *testing.T) {
	for _, state := range []string{"poisoned", "cancelled"} {
		t.Run(state, func(t *testing.T) {
			w := newFanoutWorld(t)
			w.mintServicePerson(t)
			svc := w.newService(t)
			labeler := w.newLabeler(t, svc)
			announcePost(t, svc, fanPostRKey, fanPostURI)
			rows := groupAnnounces(t, w.db)
			require.Len(t, rows, 1)
			_, err := w.db.ExecContext(context.Background(), `
				UPDATE outbound_deliveries SET state = $2, attempts = 1 WHERE activity_id = $1`,
				rows[0].ActivityID, state)
			require.NoError(t, err)

			labeler.takedown(t, fanGroupDID, "", false)

			assert.Equal(t, []string{
				"Delete https://coves.social/ap/actor/did:tidepool:moderation https://coves.social/ap/object/did:plc:fanoutauthor000000000001/social.coves.community.postv2/3mfanpost0001",
			}, moderationRows(t, w), "the Delete is announced")
		})
	}
}
