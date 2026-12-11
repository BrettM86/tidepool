package ingest

import (
	"cmp"
	"context"
	"database/sql"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/materialize"
	"tidepool/internal/store"
)

// Chunk 21 review round 1: the remote delete paths' fixes.

// carol, on bob's own instance, deletes bob's account (an instance admin's
// Delete{Person}): the bridge's authority rule scrubs bob's records, so his
// hosted-Group subjects are retracted too, as for his own account deletion.
func TestSameInstanceAccountDeleteRetractsTheUsersHostedSubjects(t *testing.T) {
	s := newBobSubjects(t, false)
	h := s.w.h
	carol := lemmyTestUser(h, directCarolID, "carol")

	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(carol,
		lemmyDeletePerson(remoteDeleteCarolPersonID, directCarolID, groupFollowBobID)))
	h.drain()
	drainDeliveries(t, context.Background(), s.worker)

	assert.Empty(t, postRecordsOf(t, h, s.bobDID), "bob's post is scrubbed")
	assert.Empty(t, commentRecordsOf(t, h, s.bobDID), "bob's comment is scrubbed")
	assert.Equal(t, sql.NullString{String: "deleted", Valid: true}, postAnnounceStateOf(t, h.db, s.postURI).State,
		"bob's post in G is deleted")
	_, commentState := announceStateOf(t, h.db, s.commentURI)
	assert.Equal(t, "deleted", commentState, "bob's comment in G is deleted")
	gDeletes := []receivedActivity{
		serviceDeleteIn(groupFollowActorID, "https://lemmy.test/post/9101"),
		serviceDeleteIn(groupFollowActorID, "https://lemmy.test/comment/9001"),
	}
	s.assertServiceDeletes(t, map[string][]receivedActivity{"lemmy.test": gDeletes, "lemmy2.test": gDeletes})
}

// A Delete of bob's post or comment that reaches the shared inbox before its
// Create (the two travel on different ordering keys), whether or not it
// names the Group, keeps the object deleted: the Create delivered to the Group afterwards is refused, nothing
// is written and nothing announced.
func TestRemoteDeleteBeforeItsCreateKeepsTheSubjectDeleted(t *testing.T) {
	const (
		latePageID   = "https://lemmy.test/post/9103"
		lateNoteID   = "https://lemmy.test/comment/9003"
		lateCreateID = "https://lemmy.test/activities/create/0c0e0000-0000-4000-8000-0000000002e1"
		lateDeleteID = "https://lemmy.test/activities/delete/0c0e0000-0000-4000-8000-0000000002e2"
	)
	rows := []struct {
		name    string
		comment bool
		// groupAddressed sends the Delete to the Group (cc and audience), as
		// Lemmy and PieFed address one: the direct path takes it, not the
		// legacy delete path.
		groupAddressed bool
	}{
		{name: "post"},
		{name: "comment", comment: true},
		{name: "Group-addressed post", groupAddressed: true},
		{name: "Group-addressed comment", comment: true, groupAddressed: true},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			s := newBobSubjects(t, false)
			h := s.w.h
			objectID := latePageID
			create := lemmyCreatePage(lateCreateID, groupFollowBobID, latePageID, "A late post", "late")
			if row.comment {
				objectID = lateNoteID
				create = lemmyCreateNote(lateCreateID, groupFollowBobID, lateNoteID, directPostObjectID, "late")
			}
			outboundBefore := outboundActivities(t, h.db)

			del := publicDelete(lateDeleteID, groupFollowBobID, objectID)
			if row.groupAddressed {
				del = groupAddressed(del)
			}
			require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(s.bob, del))
			h.drain()
			require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(s.bob, create))
			h.drain()
			drainDeliveries(t, context.Background(), s.worker)

			assert.Len(t, postRecordsOf(t, h, s.bobDID), 1, "only bob's earlier post is written")
			assert.Len(t, commentRecordsOf(t, h, s.bobDID), 1, "only bob's earlier comment is written")
			assert.Empty(t, reannouncesOf(t, h.db, lateCreateID), "the deleted object's Create is not announced")
			assert.Empty(t, newOutboundRows(t, h.db, outboundBefore), "nothing is enqueued")
			s.assertServiceDeletes(t, map[string][]receivedActivity{"lemmy.test": {}, "lemmy2.test": {}})
		})
	}
}

// consentFlippingWriter is the materializer's direct post and comment writer
// with bob's account marked deleted (another connection, committed) just
// before a Create's side effect runs in the record's commit: the window
// between the repo reading bob's signing key and the commit.
type consentFlippingWriter struct {
	DirectPostWriter
	DirectCommentWriter
	db     *sql.DB
	bobDID string
	// consent is the state bob's account flips to: deleted when empty.
	consent string
}

func (c *consentFlippingWriter) flipping(sideEffect materialize.DirectCommentSideEffect) materialize.DirectCommentSideEffect {
	return func(ctx context.Context, tx *sql.Tx, commit materialize.DirectCommentCommit) error {
		flipCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		consent := cmp.Or(c.consent, "deleted")
		_, err := c.db.ExecContext(flipCtx, `UPDATE bridged_actors SET consent_state = $2 WHERE did = $1`, c.bobDID, consent)
		if err != nil {
			return fmt.Errorf("test: mark bob's account deleted: %w", err)
		}
		return sideEffect(ctx, tx, commit)
	}
}

func (c *consentFlippingWriter) WriteDirectPost(ctx context.Context, page *ap.Object, communityDID string,
	sideEffect materialize.DirectCommentSideEffect) (*materialize.Result, error) {
	return c.DirectPostWriter.WriteDirectPost(ctx, page, communityDID, c.flipping(sideEffect))
}

func (c *consentFlippingWriter) WriteDirectComment(ctx context.Context, note *ap.Object, reply map[string]any,
	communityDID string, sideEffect materialize.DirectCommentSideEffect) (*materialize.Result, error) {
	return c.DirectCommentWriter.WriteDirectComment(ctx, note, reply, communityDID, c.flipping(sideEffect))
}

// A Create whose author's account is marked deleted while its record commits
// is refused in that commit: nothing is written, recorded or announced, so
// the account deletion's sweep, which lists the author's subjects after the
// mark, misses nothing.
func TestDirectCreateOfAnAuthorDeletedMidCommitIsRefused(t *testing.T) {
	const (
		racePageID   = "https://lemmy.test/post/9104"
		raceNoteID   = "https://lemmy.test/comment/9004"
		raceCreateID = "https://lemmy.test/activities/create/0c0e0000-0000-4000-8000-0000000002f1"
	)
	rows := []struct {
		name    string
		comment bool
		// consent is the state bob's account flips to mid-commit: deleted
		// (an account deletion) when empty, or nobridge (a #nobridge opt-out,
		// whose scrub runs again once the flip committed).
		consent string
	}{
		{name: "post"},
		{name: "comment", comment: true},
		{name: "post, #nobridge", consent: "nobridge"},
		{name: "comment, #nobridge", comment: true, consent: "nobridge"},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			s := newBobSubjects(t, false)
			h := s.w.h
			h.handler.directPosts = &consentFlippingWriter{DirectPostWriter: h.handler.directPosts,
				DirectCommentWriter: h.handler.directComments, db: h.db, bobDID: s.bobDID, consent: row.consent}
			h.handler.directComments = h.handler.directPosts.(*consentFlippingWriter)
			create := lemmyCreatePage(raceCreateID, groupFollowBobID, racePageID, "A racing post", "race")
			if row.comment {
				create = lemmyCreateNote(raceCreateID, groupFollowBobID, raceNoteID, directPostObjectID, "race")
			}
			outboundBefore := outboundActivities(t, h.db)
			var statesBefore int
			require.NoError(t, h.db.QueryRow(`SELECT count(*) FROM group_announce_states WHERE author_did = $1`,
				s.bobDID).Scan(&statesBefore))

			require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(s.bob, create))
			h.drain()
			drainDeliveries(t, context.Background(), s.worker)

			var statesAfter int
			require.NoError(t, h.db.QueryRow(`SELECT count(*) FROM group_announce_states WHERE author_did = $1`,
				s.bobDID).Scan(&statesAfter))
			assert.Equal(t, statesBefore, statesAfter, "no subject of bob's is recorded")
			assert.Len(t, postRecordsOf(t, h, s.bobDID), 1, "only bob's earlier post is written")
			assert.Len(t, commentRecordsOf(t, h, s.bobDID), 1, "only bob's earlier comment is written")
			assert.Empty(t, newOutboundRows(t, h.db, outboundBefore), "nothing is enqueued")
		})
	}
}

// bob's Delete{Person} marks his account deleted and lists his hosted
// subjects under his account lock: a Create holding that lock
// (a direct comment's commit takes it) commits first and its subject is
// retracted with the rest. The held transaction below stands in for that
// Create: bob's comment is hidden from the listing until it commits.
func TestRemoteAccountDeleteListsSubjectsAfterTheMarkUnderTheAccountLock(t *testing.T) {
	s := newBobSubjects(t, false)
	h := s.w.h
	ctx := context.Background()
	_, err := h.db.ExecContext(ctx, `UPDATE group_announce_states SET author_did = 'did:plc:notbob0000000000000000000'
		WHERE subject_uri = $1`, s.commentURI)
	require.NoError(t, err)
	tx, err := h.db.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	require.NoError(t, store.LockAccountTx(ctx, tx, s.bobDID))

	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(s.bob,
		lemmyDeletePerson(remoteDeleteBobPersonID, groupFollowBobID, groupFollowBobID)))
	done := make(chan struct{})
	go func() {
		defer close(done)
		h.drain()
	}()

	waiting := func() (bool, string) {
		var consent string
		require.NoError(t, h.db.QueryRowContext(ctx,
			`SELECT consent_state FROM bridged_actors WHERE did = $1`, s.bobDID).Scan(&consent))
		var waiter bool
		require.NoError(t, h.db.QueryRowContext(ctx, `
			SELECT EXISTS (SELECT 1 FROM pg_locks WHERE locktype = 'advisory' AND NOT granted
			  AND classid::bigint = ($1::bigint & 4294967295) AND objid::bigint = ($2::bigint & 4294967295)
			  AND objsubid = 2)`, store.AccountLockNamespace, store.AccountLockKey(s.bobDID)).Scan(&waiter))
		return waiter, consent
	}
	deadline := time.Now().Add(20 * time.Second)
	for {
		waiter, consent := waiting()
		// The mark (SetConsentState takes the account lock first) or the
		// listing after it waits on the lock; either way the held Create
		// commits before the subjects are listed.
		if waiter {
			break
		}
		select {
		case <-done:
			require.FailNow(t, "the Delete{Person} finished without waiting on bob's account lock",
				"consent %q, waiting %v", consent, waiter)
		default:
		}
		if time.Now().After(deadline) {
			require.NoError(t, tx.Rollback())
			<-done
			require.FailNow(t, "the account deletion never waited on bob's account lock",
				"consent %q, waiting %v", consent, waiter)
		}
		time.Sleep(20 * time.Millisecond)
	}
	_, err = tx.ExecContext(ctx, `UPDATE group_announce_states SET author_did = $1 WHERE subject_uri = $2`,
		s.bobDID, s.commentURI)
	require.NoError(t, err)
	require.NoError(t, tx.Commit())
	<-done
	drainDeliveries(t, ctx, s.worker)

	_, commentState := announceStateOf(t, h.db, s.commentURI)
	assert.Equal(t, "deleted", commentState, "the subject committed under the lock is retracted")
	gDeletes := []receivedActivity{
		serviceDeleteIn(groupFollowActorID, "https://lemmy.test/post/9101"),
		serviceDeleteIn(groupFollowActorID, "https://lemmy.test/comment/9001"),
	}
	s.assertServiceDeletes(t, map[string][]receivedActivity{"lemmy.test": gDeletes, "lemmy2.test": gDeletes})
}

// One subject whose deletion fails does not stop bob's account deletion:
// his records are scrubbed and his other hosted Group's subjects are
// retracted; the failed one is left for the retry.
func TestRemoteAccountDeleteOneFailingSubjectDoesNotBlockTheRest(t *testing.T) {
	s := newBobSubjects(t, true)
	h := s.w.h
	ctx := context.Background()
	// bob's post in H (listed first: H's DID sorts before G's) cannot be
	// written deleted.
	require.True(t, strings.Compare(directOtherGroupDID, groupFollowDID) < 0, "setup: H is listed first")
	_, err := h.db.ExecContext(ctx, fmt.Sprintf(`
		CREATE OR REPLACE FUNCTION chunk21_fail_subject() RETURNS trigger AS $$
		BEGIN
			IF NEW.subject_uri = '%s' AND NEW.state = 'deleted' THEN
				RAISE EXCEPTION 'test: this subject cannot be written deleted';
			END IF;
			RETURN NEW;
		END $$ LANGUAGE plpgsql;
		CREATE TRIGGER chunk21_fail_subject BEFORE UPDATE ON group_announce_states
			FOR EACH ROW EXECUTE FUNCTION chunk21_fail_subject();`, s.otherPostURI))
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = h.db.ExecContext(context.Background(), `
			DROP TRIGGER IF EXISTS chunk21_fail_subject ON group_announce_states;
			DROP FUNCTION IF EXISTS chunk21_fail_subject();`)
	})

	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(s.bob,
		lemmyDeletePerson(remoteDeleteBobPersonID, groupFollowBobID, groupFollowBobID)))
	h.drain()
	drainDeliveries(t, ctx, s.worker)

	assert.Empty(t, postRecordsOf(t, h, s.bobDID), "bob's posts are scrubbed")
	assert.Empty(t, commentRecordsOf(t, h, s.bobDID), "bob's comment is scrubbed")
	assert.Equal(t, sql.NullString{String: "deleted", Valid: true}, postAnnounceStateOf(t, h.db, s.postURI).State,
		"bob's post in G is deleted")
	_, commentState := announceStateOf(t, h.db, s.commentURI)
	assert.Equal(t, "deleted", commentState, "bob's comment in G is deleted")
	gDeletes := []receivedActivity{
		serviceDeleteIn(groupFollowActorID, "https://lemmy.test/post/9101"),
		serviceDeleteIn(groupFollowActorID, "https://lemmy.test/comment/9001"),
	}
	s.assertServiceDeletes(t, map[string][]receivedActivity{"lemmy.test": gDeletes, "lemmy2.test": gDeletes})
	_, otherState := announceStateIn(t, h.db, directOtherGroupDID, s.otherPostURI)
	assert.Equal(t, "announced", otherState, "the failing subject is left for the retry")
}

// gateRemoteSubjectDelete applies the gate's Delete checks to a Delete that
// names no Group: each refusal, then a clean admit.
func TestGateRemoteSubjectDelete(t *testing.T) {
	const (
		deleteID = "https://lemmy.test/activities/delete/0c0e0000-0000-4000-8000-000000000301"
		pageID   = "https://lemmy.test/post/9101"
	)
	long := "https://lemmy.test/post/" + strings.Repeat("a", maxDirectIRIBytes)
	base := func() map[string]any { return publicDelete(deleteID, gateBobID, pageID) }
	with := func(key string, value any) map[string]any {
		activity := base()
		activity[key] = value
		return activity
	}
	cases := []struct {
		name     string
		activity map[string]any
		want     directVerdict
	}{
		{name: "an overlong object IRI", activity: with("object", long), want: directRefuse(refusalMalformedBody)},
		{name: "an actor other than the signer", activity: with("actor", gateCarolID), want: directRefuse(refusalSignerMismatch)},
		{name: "an id on another authority", activity: with("id", "https://evil.test/activities/delete/1"),
			want: directRefuse(refusalForeignActivityID)},
		{name: "a summary (a moderator's removal)", activity: with("summary", "spam"), want: directRefuse(refusalModeratorDelete)},
		{name: "an object on another authority", activity: with("object", "https://evil.test/post/1"),
			want: directRefuse(refusalUnsupportedType)},
		{name: "the author's own Delete", activity: base(), want: directAdmit(gateGroupID, directKindDelete)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := gateRemoteSubjectDelete(gateParse(t, tc.activity), gateBobID, gateGroupID)
			assert.Equal(t, tc.want, got)
		})
	}
}

// tombstoningWriter is the materializer's direct post and comment writer with
// the object's origin-wide tombstone marker laid (another connection,
// committed) just before a Create's side effect runs in the record's commit:
// the object's Delete reaching the Group between the Create's tombstone
// check and its commit.
type tombstoningWriter struct {
	DirectPostWriter
	DirectCommentWriter
	db *sql.DB
}

func (c *tombstoningWriter) tombstoning(objectID string, sideEffect materialize.DirectCommentSideEffect) materialize.DirectCommentSideEffect {
	return func(ctx context.Context, tx *sql.Tx, commit materialize.DirectCommentCommit) error {
		markCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if _, err := c.db.ExecContext(markCtx,
			`INSERT INTO ap_tombstones (ap_id, announcer) VALUES ($1, '') ON CONFLICT DO NOTHING`, objectID); err != nil {
			return fmt.Errorf("test: lay the tombstone marker of %s: %w", objectID, err)
		}
		return sideEffect(ctx, tx, commit)
	}
}

func (c *tombstoningWriter) WriteDirectPost(ctx context.Context, page *ap.Object, communityDID string,
	sideEffect materialize.DirectCommentSideEffect) (*materialize.Result, error) {
	return c.DirectPostWriter.WriteDirectPost(ctx, page, communityDID, c.tombstoning(page.ID, sideEffect))
}

func (c *tombstoningWriter) WriteDirectComment(ctx context.Context, note *ap.Object, reply map[string]any,
	communityDID string, sideEffect materialize.DirectCommentSideEffect) (*materialize.Result, error) {
	return c.DirectCommentWriter.WriteDirectComment(ctx, note, reply, communityDID, c.tombstoning(note.ID, sideEffect))
}

// A Create whose object's Delete lays the tombstone marker after the Create
// checked for it, but before its record commits, is refused in that commit:
// the check is repeated on the commit's transaction, under the object's
// lock the Delete's marker takes too.
func TestDirectCreateOfAnObjectDeletedMidCommitIsRefused(t *testing.T) {
	const (
		racePageID   = "https://lemmy.test/post/9105"
		raceNoteID   = "https://lemmy.test/comment/9005"
		raceCreateID = "https://lemmy.test/activities/create/0c0e0000-0000-4000-8000-0000000002f2"
	)
	rows := []struct {
		name    string
		comment bool
	}{
		{name: "post"},
		{name: "comment", comment: true},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			s := newBobSubjects(t, false)
			h := s.w.h
			writer := &tombstoningWriter{DirectPostWriter: h.handler.directPosts,
				DirectCommentWriter: h.handler.directComments, db: h.db}
			h.handler.directPosts = writer
			h.handler.directComments = writer
			create := lemmyCreatePage(raceCreateID, groupFollowBobID, racePageID, "A racing post", "race")
			if row.comment {
				create = lemmyCreateNote(raceCreateID, groupFollowBobID, raceNoteID, directPostObjectID, "race")
			}
			outboundBefore := outboundActivities(t, h.db)

			require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(s.bob, create))
			h.drain()
			drainDeliveries(t, context.Background(), s.worker)

			assert.Len(t, postRecordsOf(t, h, s.bobDID), 1, "only bob's earlier post is written")
			assert.Len(t, commentRecordsOf(t, h, s.bobDID), 1, "only bob's earlier comment is written")
			assert.Empty(t, newOutboundRows(t, h.db, outboundBefore), "nothing is enqueued")
		})
	}
}

// S37 (final review r4): carol's Delete{Person} of bob, from bob's instance,
// that also names the Group in its cc keeps the actor lifecycle dispatch
// rather than the direct gate's: bob's account is deleted and his
// hosted-Group subjects retracted.
func TestSameInstanceAccountDeleteAddressedToAGroupKeepsTheActorDispatch(t *testing.T) {
	s := newBobSubjects(t, false)
	h := s.w.h
	carol := lemmyTestUser(h, directCarolID, "carol")
	deletePerson := lemmyDeletePerson(remoteDeleteCarolPersonID, directCarolID, groupFollowBobID)
	deletePerson["cc"] = []any{groupFollowActorID}

	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(carol, deletePerson))
	h.drain()
	drainDeliveries(t, context.Background(), s.worker)

	assert.Empty(t, postRecordsOf(t, h, s.bobDID), "bob's post is scrubbed")
	assert.Equal(t, sql.NullString{String: "deleted", Valid: true}, postAnnounceStateOf(t, h.db, s.postURI).State,
		"bob's post in G is deleted")
}

// Final review r11 S4: an edit whose author opts out (#nobridge) after the
// edit's consent pre-check and before its commit is refused in that commit,
// as a Create is: the edit's upsert would otherwise rewrite the record the
// opt-out's scrub takes (and clear its mapping's tombstone), bringing it
// back on Coves until the author acts again.
func TestDirectEditOfAnAuthorOptedOutMidCommitIsRefused(t *testing.T) {
	const raceUpdateID = "https://lemmy.test/activities/update/0c0e0000-0000-4000-8000-0000000002f2"
	rows := []struct {
		name    string
		comment bool
	}{
		{name: "post edit"},
		{name: "comment edit", comment: true},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			s := newBobSubjects(t, false)
			h := s.w.h
			h.handler.directPosts = &consentFlippingWriter{DirectPostWriter: h.handler.directPosts,
				DirectCommentWriter: h.handler.directComments, db: h.db, bobDID: s.bobDID, consent: "nobridge"}
			h.handler.directComments = h.handler.directPosts.(*consentFlippingWriter)
			update := lemmyUpdatePage(raceUpdateID, groupFollowBobID, directBobPageID, "A post from bob", "a racing edit")
			if row.comment {
				update = lemmyUpdateNote(raceUpdateID, groupFollowBobID, directBobNoteID, directPostObjectID, "a racing edit")
			}
			postsBefore := postRecordSnapshot(t, h, s.bobDID)
			commentsBefore := commentRecordSnapshot(t, h, groupFollowBobID)
			outboundBefore := outboundActivities(t, h.db)
			before := directRefusals(t, "author_not_bridgeable")

			require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(s.bob, update))
			h.drain()
			drainDeliveries(t, context.Background(), s.worker)

			assert.Equal(t, int64(1), directRefusals(t, "author_not_bridgeable")-before, "one author_not_bridgeable refusal")
			assert.Equal(t, postsBefore, postRecordSnapshot(t, h, s.bobDID), "bob's post record is not rewritten")
			assert.Equal(t, commentsBefore, commentRecordSnapshot(t, h, groupFollowBobID), "bob's comment record is not rewritten")
			assert.Empty(t, reannouncesOf(t, h.db, raceUpdateID), "the edit is not announced")
			assert.Empty(t, newOutboundRows(t, h.db, outboundBefore), "nothing is enqueued")
		})
	}
}
