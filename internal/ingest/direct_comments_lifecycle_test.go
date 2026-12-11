package ingest

import (
	"context"
	"database/sql"
	"expvar"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/materialize"
)

// announceObjectATURI is the object_at_uri recorded on the Group's Announce
// activityID.
func announceObjectATURI(t *testing.T, db *sql.DB, activityID string) string {
	t.Helper()
	var objectATURI string
	require.NoError(t, db.QueryRowContext(context.Background(),
		`SELECT object_at_uri FROM outbound_activities WHERE activity_id = $1`, activityID).Scan(&objectATURI))
	return objectATURI
}

// unsentTransitionOf is the comment's unsent transition in the Group.
func unsentTransitionOf(t *testing.T, db *sql.DB, subjectURI string) string {
	t.Helper()
	var unsent sql.NullString
	require.NoError(t, db.QueryRowContext(context.Background(), `
		SELECT unsent_transition FROM group_announce_states
		 WHERE group_did = $1 AND subject_uri = $2`, groupFollowDID, subjectURI).Scan(&unsent))
	return unsent.String
}

// Round 1 (I1): the Group's Announce of a remote comment's Create or Update
// records the comment's at-uri as its object, as a native comment's does, so
// the held-subject and /ap/activity rules read the comment's announce state.
// A Create held under bob's standing account takedown, then deleted by bob,
// is cancelled when the label lifts: peers never get the Create after the
// Delete.
func TestDirectCommentHeldCreateIsCancelledOnceDeleted(t *testing.T) {
	w := newDirectCommentWorld(t)
	h := w.h
	ctx := context.Background()
	labelsRig := newTakedownLabelCommitter(t, h)
	lemmy2Inbox := w.serveVerifyingInboxAt(t, "lemmy2.test")
	worker := newReannounceWorker(t, w, nil)
	bob, bobDID, record := createBobComment(t, w)
	bobURI := commentATURI(bobDID, record)
	creates := reannouncesOf(t, h.db, directBobCreateID)
	require.Len(t, creates, 1)
	assert.Equal(t, bobURI, announceObjectATURI(t, h.db, creates[0].ActivityID),
		"the Create's Announce names bob's comment as its object")

	labelsRig.commit(t, bobDID, materialize.LabelTakedown, false)
	drainDeliveries(t, ctx, worker)
	require.Equal(t, map[string]string{"https://lemmy2.test/inbox": "held"},
		deliveryStatesOnly(t, h.db, creates[0].ActivityID), "precondition: the Create's Announce is held")

	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob,
		lemmyDeleteNote(directBobDeleteID, groupFollowBobID, directBobNoteID)))
	h.drain()
	deletes := reannouncesOf(t, h.db, directBobDeleteID)
	require.Len(t, deletes, 1, "bob's Delete is admitted and announced")
	assert.Equal(t, "", announceObjectATURI(t, h.db, deletes[0].ActivityID),
		"a Delete's Announce links no object (it is never withheld as a gone subject)")
	drainDeliveries(t, ctx, worker)

	labelsRig.commit(t, bobDID, materialize.LabelTakedown, true)
	drainDeliveries(t, ctx, worker)

	assert.Equal(t, map[string]string{"https://lemmy2.test/inbox": "cancelled"},
		deliveryStatesOnly(t, h.db, creates[0].ActivityID), "the deleted comment's held Create is cancelled")
	_, bodies := lemmy2Inbox.received()
	for _, body := range bodies {
		object, _ := body["object"].(map[string]any)
		assert.NotEqual(t, directBobCreateID, object["id"], "lemmy2.test never receives the Create")
	}
}

// Round 1 (I6): carol's reply to bob's comment is a nested reply (its parent
// is bob's comment, its root the post); her Update naming the same parent is
// written and announced once, and its Announce names her comment.
func TestDirectCommentEditOfANestedReply(t *testing.T) {
	w := newDirectCommentWorld(t)
	h := w.h
	_, bobDID, bobRecord := createBobComment(t, w)
	carol := lemmyTestUser(h, directCarolID, "carol")
	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(carol,
		lemmyCreateNote(directCarolCreateID, directCarolID, directCarolNoteID, directBobNoteID, "hello bob")))
	h.drain()
	carolDID := bridgedDIDOf(t, h.db, directCarolID)
	records := commentRecordsOf(t, h, carolDID)
	require.Len(t, records, 1, "setup: carol's reply is written")
	bobParent := map[string]any{"uri": commentATURI(bobDID, bobRecord), "cid": bobRecord.CID}
	require.Equal(t, bobParent, commentRef(t, records[0].Value, "parent"))

	before := refusalSnapshot(t)
	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(carol,
		lemmyUpdateNote(directCarolUpdateID, directCarolID, directCarolNoteID, directBobNoteID, "hello again bob")))
	h.drain()

	assert.Equal(t, before, refusalSnapshot(t), "carol's edit is refused under no reason")
	records = commentRecordsOf(t, h, carolDID)
	require.Len(t, records, 1)
	assert.Equal(t, "hello again bob", records[0].Value["content"], "carol's edit is written")
	assert.Equal(t, bobParent, commentRef(t, records[0].Value, "parent"), "her reply still hangs under bob's comment")
	updates := reannouncesOf(t, h.db, directCarolUpdateID)
	require.Len(t, updates, 1, "the Group announces carol's Update once")
	assert.Equal(t, commentATURI(carolDID, records[0]), announceObjectATURI(t, h.db, updates[0].ActivityID))
}

// refusalSnapshot copies every DirectDeliveryRefusals count.
func refusalSnapshot(t *testing.T) map[string]int64 {
	t.Helper()
	out := map[string]int64{}
	DirectDeliveryRefusals.Do(func(kv expvar.KeyValue) { out[kv.Key] = directRefusals(t, kv.Key) })
	return out
}

// Round 1 (I2): a second Delete of bob's deleted comment (a new activity id)
// is refused comment_deleted under the comment's row lock even when its
// ap_objects mapping still reads live (the first Delete's commit landed but
// its mapping's soft delete did not): nothing is stored or announced again.
func TestDirectCommentSecondDeleteIsRefusedUnderLock(t *testing.T) {
	w := newDirectCommentWorld(t)
	h := w.h
	bob, uri, _ := deleteBobComment(t, w)
	_, err := h.db.Exec(`UPDATE ap_objects SET deleted_at = NULL WHERE ap_id = $1`, directBobNoteID)
	require.NoError(t, err, "the mapping's soft delete never landed")
	announcesBefore := groupAnnounceCount(t, h.db)
	storedBefore := storedInboundCount(t, h)
	before := directRefusals(t, "comment_deleted")

	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob,
		lemmyDeleteNote(directCommentActivityID("delete", 901), groupFollowBobID, directBobNoteID)))
	h.drain()

	assert.Equal(t, int64(1), directRefusals(t, "comment_deleted")-before, "one comment_deleted refusal")
	assert.Equal(t, announcesBefore, groupAnnounceCount(t, h.db), "nothing announced again")
	assert.Equal(t, storedBefore, storedInboundCount(t, h), "nothing stored again")
	_, state := announceStateOf(t, h.db, uri)
	assert.Equal(t, "deleted", state)
}

// Round 1 (I10): bob's Delete of his comment while the Group does not
// federate (frozen) is applied, not refused: his record is deleted and the
// comment's state is deleted with the delete owed to peers (delete_owed, for
// the resume replay), and nothing is announced. A later Delete is refused
// comment_deleted.
func TestDirectCommentDeleteWhileTheGroupDoesNotFederate(t *testing.T) {
	w := newDirectCommentWorld(t)
	h := w.h
	ctx := context.Background()
	bob, bobDID, record := createBobComment(t, w)
	uri := commentATURI(bobDID, record)
	frozenAt := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	require.NoError(t, w.hosted.SetFrozen(ctx, groupFollowDID, &frozenAt))
	announcesBefore := groupAnnounceCount(t, h.db)
	notFederating := directRefusals(t, "group_not_federating")

	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob,
		lemmyDeleteNote(directBobDeleteID, groupFollowBobID, directBobNoteID)))
	h.drain()

	assert.Zero(t, directRefusals(t, "group_not_federating")-notFederating, "the author's Delete is not refused")
	assert.Empty(t, commentRecordsOf(t, h, bobDID), "bob's record is deleted")
	kind, state := announceStateOf(t, h.db, uri)
	assert.Equal(t, [2]string{"comment", "deleted"}, [2]string{kind, state})
	assert.Equal(t, "delete_owed", unsentTransitionOf(t, h.db, uri), "the delete is owed to peers")
	assert.Equal(t, announcesBefore, groupAnnounceCount(t, h.db), "nothing is announced while the Group does not federate")
	assert.Len(t, storedInboundOf(t, h.db, directBobDeleteID), 1, "bob's Delete is stored for the resume replay")

	before := directRefusals(t, "comment_deleted")
	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob,
		lemmyDeleteNote(directCommentActivityID("delete", 902), groupFollowBobID, directBobNoteID)))
	h.drain()
	assert.Equal(t, int64(1), directRefusals(t, "comment_deleted")-before, "a later Delete is refused")
	assert.Equal(t, announcesBefore, groupAnnounceCount(t, h.db))
}

// Round 1 (I7): a data exception (class 22) or program limit (class 54)
// from storing a direct Create{Note} or Delete refuses it as malformed_body
// and finishes the event (no retry stalls the Group's ordering key); nothing
// is written: no record, no state change, no Announce.
func TestDirectCommentTheStoreRejectsIsRefused(t *testing.T) {
	rows := []struct {
		name, code string
		// deliver delivers the activity and returns its id.
		deliver func(t *testing.T, w *groupFollowWorld) string
		after   func(t *testing.T, w *groupFollowWorld)
	}{
		{name: "Create, data exception", code: "22001",
			deliver: func(t *testing.T, w *groupFollowWorld) string {
				bob := lemmyTestUser(w.h, groupFollowBobID, "bob")
				require.Equal(t, http.StatusAccepted, w.h.deliverToUserInbox(bob,
					lemmyCreateNote(directBobCreateID, groupFollowBobID, directBobNoteID, directPostObjectID, "hello")))
				return directBobCreateID
			},
			after: func(t *testing.T, w *groupFollowWorld) {
				assert.Empty(t, commentRecordsOf(t, w.h, bridgedDIDOf(t, w.h.db, groupFollowBobID)), "no record")
				assert.Equal(t, 0, commentAnnounceStateCount(t, w.h.db), "no announce state")
			}},
		{name: "Delete, program limit", code: "54000",
			deliver: func(t *testing.T, w *groupFollowWorld) string {
				bob, _, _ := createBobComment(t, w)
				require.Equal(t, http.StatusAccepted, w.h.deliverToUserInbox(bob,
					lemmyDeleteNote(directBobDeleteID, groupFollowBobID, directBobNoteID)))
				return directBobDeleteID
			},
			after: func(t *testing.T, w *groupFollowWorld) {
				bobDID := bridgedDIDOf(t, w.h.db, groupFollowBobID)
				records := commentRecordsOf(t, w.h, bobDID)
				require.Len(t, records, 1, "bob's comment is not deleted")
				_, state := announceStateOf(t, w.h.db, commentATURI(bobDID, records[0]))
				assert.Equal(t, "announced", state)
			}},
	}
	for i, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			w := newDirectCommentWorld(t)
			h := w.h
			ctx := context.Background()
			activityID := row.deliver(t, w)
			event := inboxEventOf(t, h.db, activityID)
			function := fmt.Sprintf("direct_comment_test_refuse_%d", i)
			_, err := h.db.ExecContext(ctx, `
				CREATE FUNCTION `+function+`() RETURNS trigger LANGUAGE plpgsql AS $$
				BEGIN RAISE EXCEPTION 'refused by the test' USING ERRCODE = '`+row.code+`'; END $$`)
			require.NoError(t, err)
			t.Cleanup(func() {
				_, err := h.db.ExecContext(context.Background(), `DROP FUNCTION IF EXISTS `+function+`() CASCADE`)
				assert.NoError(t, err)
			})
			_, err = h.db.ExecContext(ctx, `CREATE TRIGGER `+function+` BEFORE INSERT ON stored_inbound_activities
				FOR EACH ROW EXECUTE FUNCTION `+function+`()`)
			require.NoError(t, err)
			announcesBefore := groupAnnounceCount(t, h.db)
			before := directRefusals(t, "malformed_body")

			err = h.handler.Process(ctx, event)

			require.Error(t, err)
			assert.Truef(t, materialize.IsSkip(err), "a refusal finishes the event, not a retry: %v", err)
			assert.Equal(t, int64(1), directRefusals(t, "malformed_body")-before, "one malformed_body refusal")
			assert.Empty(t, storedInboundOf(t, h.db, activityID), "nothing is stored")
			assert.Equal(t, announcesBefore, groupAnnounceCount(t, h.db), "nothing is announced")
			row.after(t, w)
		})
	}
}

// Round 1 (lock order): a direct comment's thread rows are locked ancestors
// first, as the native fan-out locks them. With the root post's state row
// held by another transaction, bob's Update waits on the root before it
// locks his comment's row, so that row stays free meanwhile.
func TestDirectCommentEditLocksItsThreadRootBeforeItself(t *testing.T) {
	w := newDirectCommentWorld(t)
	h := w.h
	ctx := context.Background()
	bob, bobDID, record := createBobComment(t, w)
	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob, lemmyUpdateNote(directBobUpdateID,
		groupFollowBobID, directBobNoteID, directPostObjectID, "hello again from bob")))
	event := inboxEventOf(t, h.db, directBobUpdateID)

	holder, err := h.db.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = holder.Rollback() }()
	_, err = holder.ExecContext(ctx, `SELECT 1 FROM group_announce_states
		WHERE group_did = $1 AND subject_uri = $2 FOR UPDATE`, groupFollowDID, directPostATURI)
	require.NoError(t, err, "hold the root post's state row")

	done := make(chan error, 1)
	go func() { done <- h.handler.Process(ctx, event) }()
	require.Eventually(t, func() bool {
		var n int
		require.NoError(t, h.db.QueryRow(`SELECT count(*) FROM pg_stat_activity
			WHERE datname = current_database() AND wait_event_type = 'Lock' AND pid <> pg_backend_pid()`).Scan(&n))
		return n > 0
	}, 10*time.Second, 20*time.Millisecond, "bob's Update waits on a lock")

	probe, err := h.db.BeginTx(ctx, nil)
	require.NoError(t, err)
	_, probeErr := probe.ExecContext(ctx, `SELECT 1 FROM group_announce_states
		WHERE group_did = $1 AND subject_uri = $2 FOR UPDATE NOWAIT`, groupFollowDID, commentATURI(bobDID, record))
	_ = probe.Rollback()
	assert.NoError(t, probeErr, "bob's Update has not locked his comment's row while it waits on the root")

	require.NoError(t, holder.Rollback())
	select {
	case err := <-done:
		require.NoError(t, err, "bob's Update completes once the root is free")
	case <-time.After(30 * time.Second):
		t.Fatal("bob's Update never completed")
	}
	assert.Len(t, reannouncesOf(t, h.db, directBobUpdateID), 1)
}

// Bob's Delete of his comment whose mapping soft-delete fails after the
// record delete and the announce state committed: the retry of the same
// Delete finishes the soft-delete and records no comment_deleted refusal.
func TestDirectCommentDeleteFailingAfterCommitRetries(t *testing.T) {
	w := newDirectCommentWorld(t)
	h := w.h
	ctx := context.Background()
	bob, bobDID, record := createBobComment(t, w)
	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob,
		lemmyDeleteNote(directBobDeleteID, groupFollowBobID, directBobNoteID)))
	event := inboxEventOf(t, h.db, directBobDeleteID)
	drop := installFaultTrigger(t, h, "direct_comment_test_fail_soft_delete", "ap_objects", "UPDATE",
		"NEW.deleted_at IS NOT NULL AND OLD.deleted_at IS NULL",
		"RAISE EXCEPTION 'injected ap_objects soft-delete failure'")

	err := h.handler.Process(ctx, event)
	require.Error(t, err, "the soft-delete fails")
	require.Falsef(t, materialize.IsSkip(err), "the failure is retried: %v", err)
	_, state := announceStateOf(t, h.db, commentATURI(bobDID, record))
	require.Equal(t, "deleted", state, "precondition: the delete's state committed")

	drop()
	before := directRefusals(t, "comment_deleted")
	require.NoError(t, h.handler.Process(ctx, event), "the retry completes the delete")

	assert.Equal(t, before, directRefusals(t, "comment_deleted"), "the retry records no refusal")
	var softDeleted bool
	require.NoError(t, h.db.QueryRowContext(ctx,
		`SELECT deleted_at IS NOT NULL FROM ap_objects WHERE ap_id = $1`, directBobNoteID).Scan(&softDeleted))
	assert.True(t, softDeleted, "the retry soft-deletes the mapping")
}
