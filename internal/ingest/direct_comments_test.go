package ingest

import (
	"context"
	"database/sql"
	stderrors "errors"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/errors"
	"tidepool/internal/materialize"
	"tidepool/internal/repo"
	"tidepool/internal/testutil"
)

// Remote comments in the hosted Group of newGroupFollowWorld (chunk 11): Lemmy
// users reply to the Group's announced native post (directPostATURI,
// directPostCID) by delivering Create{Note} straight to the Coves inbox.
const (
	directCommentCollection = "social.coves.community.comment"

	directBobCreateID   = "https://lemmy.test/activities/create/0c0e0000-0000-4000-8000-0000000000b1"
	directBobNoteID     = "https://lemmy.test/comment/9001"
	directCarolCreateID = "https://lemmy.test/activities/create/0c0e0000-0000-4000-8000-0000000000c1"
	directCarolNoteID   = "https://lemmy.test/comment/9002"
	directLongCreateID  = "https://lemmy.test/activities/create/0c0e0000-0000-4000-8000-0000000000b2"
	directLongNoteID    = "https://lemmy.test/comment/9003"
)

// newDirectCommentWorld is newDirectVoteWorld (the Group's native post
// announced) with one accepted follower, frank on lemmy2.test (shared inbox
// https://lemmy2.test/inbox), and an empty stored_inbound_activities.
func newDirectCommentWorld(t *testing.T) *groupFollowWorld {
	t.Helper()
	w, _ := newDirectVoteWorld(t, true)
	testutil.TruncateIfExists(t, w.h.db, "stored_inbound_activities")
	w.seedFollower(t, reannounceFrankID)
	return w
}

// lemmyCreateNote is a Create{Note} as Lemmy 0.19 sends it to a community:
// actor's Note noteID replying to inReplyTo, with markdown as its source and
// <p>markdown</p> as its content, addressed to the Group by to and audience.
func lemmyCreateNote(createID, actor, noteID, inReplyTo, markdown string) map[string]any {
	return map[string]any{
		"id":       createID,
		"type":     "Create",
		"actor":    actor,
		"to":       []any{groupFollowActorID, "https://www.w3.org/ns/activitystreams#Public"},
		"cc":       []any{actor + "/followers"},
		"audience": groupFollowActorID,
		"object": map[string]any{
			"id":           noteID,
			"type":         "Note",
			"attributedTo": actor,
			"to":           []any{groupFollowActorID, "https://www.w3.org/ns/activitystreams#Public"},
			"cc":           []any{actor + "/followers"},
			"audience":     groupFollowActorID,
			"content":      "<p>" + markdown + "</p>",
			"mediaType":    "text/html",
			"source":       map[string]any{"content": markdown, "mediaType": "text/markdown"},
			"inReplyTo":    inReplyTo,
			"published":    "2026-12-05T10:00:00Z",
		},
	}
}

// bridgedDIDOf is the DID of the bridged actor minted for actorID, or "".
func bridgedDIDOf(t *testing.T, db *sql.DB, actorID string) string {
	t.Helper()
	var did sql.NullString
	err := db.QueryRowContext(context.Background(),
		`SELECT did FROM bridged_actors WHERE ap_actor_id = $1`, actorID).Scan(&did)
	if stderrors.Is(err, sql.ErrNoRows) {
		return ""
	}
	require.NoError(t, err)
	return did.String
}

// commentRecordsOf lists the social.coves.community.comment records in did's
// Tidepool repo (none when did has no repo).
func commentRecordsOf(t *testing.T, h *harness, did string) []repo.RecordEntry {
	t.Helper()
	return collectionRecordsOf(t, h, did, directCommentCollection)
}

// collectionRecordsOf lists the records of collection in did's Tidepool repo
// (none when did has no repo).
func collectionRecordsOf(t *testing.T, h *harness, did, collection string) []repo.RecordEntry {
	t.Helper()
	if did == "" {
		return nil
	}
	entries, err := h.manager.ListRecords(context.Background(), did)
	if errors.IsNotFound(err) {
		return nil
	}
	require.NoError(t, err, "list %s's records", did)
	var out []repo.RecordEntry
	for _, entry := range entries {
		if entry.Collection == collection {
			out = append(out, entry)
		}
	}
	return out
}

// commentRef is a record's reply.root or reply.parent strongRef.
func commentRef(t *testing.T, record map[string]any, which string) map[string]any {
	t.Helper()
	reply, _ := record["reply"].(map[string]any)
	ref, _ := reply[which].(map[string]any)
	return map[string]any{"uri": ref["uri"], "cid": ref["cid"]}
}

// announceStateOf is the comment's group_announce_states (subject_kind,
// state) in the Group, or empty strings when there is no row.
func announceStateOf(t *testing.T, db *sql.DB, subjectURI string) (kind, state string) {
	t.Helper()
	return announceStateIn(t, db, groupFollowDID, subjectURI)
}

// announceStateIn is announceStateOf in the hosted Group groupDID.
func announceStateIn(t *testing.T, db *sql.DB, groupDID, subjectURI string) (kind, state string) {
	t.Helper()
	err := db.QueryRowContext(context.Background(), `
		SELECT subject_kind, state FROM group_announce_states
		 WHERE group_did = $1 AND subject_uri = $2`, groupDID, subjectURI).Scan(&kind, &state)
	if stderrors.Is(err, sql.ErrNoRows) {
		return "", ""
	}
	require.NoError(t, err)
	return kind, state
}

// commentATURI is the at-uri of a record in did's repo.
func commentATURI(did string, entry repo.RecordEntry) string {
	return "at://" + did + "/" + entry.Collection + "/" + entry.Rkey
}

// B4 (acceptance): an unminted Lemmy user's Create{Note} replying to the
// Group's announced native post is admitted: the author is minted, the
// comment is written in the author's Tidepool repo replying to the post, and
// the Group re-announces the Create once to its follower with the author's
// DID as the inner author. A reply to that comment threads under it; a long
// comment is kept whole; a replayed Create writes and announces nothing more.
func TestDirectCommentFromRemoteAuthorIsWrittenAndReannounced(t *testing.T) {
	w := newDirectCommentWorld(t)
	h := w.h
	ctx := context.Background()
	bob := lemmyTestUser(h, groupFollowBobID, "bob")
	carol := lemmyTestUser(h, directCarolID, "carol")
	postRef := map[string]any{
		"uri": "at://did:plc:gfollowauthor0000000000001/social.coves.community.postv2/3mdirectvote1",
		"cid": "bafyreigh2akiscaildcqabsyg3dfr6chu3fgpregiymsck7e7aqa4s52zy",
	}
	require.Equal(t, "", bridgedDIDOf(t, h.db, groupFollowBobID), "bob is not minted before he comments")

	bobCreate := lemmyCreateNote(directBobCreateID, groupFollowBobID, directBobNoteID,
		"https://coves.test/ap/object/did:plc:gfollowauthor0000000000001/social.coves.community.postv2/3mdirectvote1",
		"hello from bob")
	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob, bobCreate))
	h.drain()

	bobDID := bridgedDIDOf(t, h.db, groupFollowBobID)
	assert.True(t, strings.HasPrefix(bobDID, "did:plc:"), "bob is minted a bridged actor with a DID, got %q", bobDID)
	bobRecords := commentRecordsOf(t, h, bobDID)
	require.Len(t, bobRecords, 1, "one comment record in bob's repo")
	bobRecord := bobRecords[0]
	assert.Equal(t, postRef, commentRef(t, bobRecord.Value, "root"), "bob's comment's root is the post")
	assert.Equal(t, postRef, commentRef(t, bobRecord.Value, "parent"), "bob's comment's parent is the post")
	assert.Equal(t, "hello from bob", bobRecord.Value["content"])

	announces := reannouncesOf(t, h.db, directBobCreateID)
	require.Len(t, announces, 1, "the Group announces bob's Create once")
	assert.Equal(t, sql.NullString{String: bobDID, Valid: true}, announces[0].InnerAuthorDID,
		"the Announce's inner author is bob's DID")
	assert.Equal(t, []string{"https://lemmy2.test/inbox"}, announces[0].Inboxes, "addressed to the follower inbox")
	assert.Len(t, storedInboundOf(t, h.db, directBobCreateID), 1, "bob's Create is stored once")
	bobURI := commentATURI(bobDID, bobRecord)
	kind, state := announceStateOf(t, h.db, bobURI)
	assert.Equal(t, [2]string{"comment", "announced"}, [2]string{kind, state}, "bob's comment's announce state")

	t.Run("a reply to bob's comment threads under it", func(t *testing.T) {
		carolCreate := lemmyCreateNote(directCarolCreateID, directCarolID, directCarolNoteID, directBobNoteID, "hello bob")
		require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(carol, carolCreate))
		h.drain()

		carolDID := bridgedDIDOf(t, h.db, directCarolID)
		carolRecords := commentRecordsOf(t, h, carolDID)
		require.Len(t, carolRecords, 1, "one comment record in carol's repo")
		assert.Equal(t, postRef, commentRef(t, carolRecords[0].Value, "root"), "carol's comment's root is the post")
		assert.Equal(t, map[string]any{"uri": bobURI, "cid": bobRecord.CID},
			commentRef(t, carolRecords[0].Value, "parent"), "carol's comment's parent is bob's comment")
		assert.Equal(t, "hello bob", carolRecords[0].Value["content"])
		assert.Len(t, reannouncesOf(t, h.db, directCarolCreateID), 1, "the Group announces carol's Create once")
	})

	t.Run("a 5000-grapheme comment is kept whole", func(t *testing.T) {
		long := strings.Repeat("a", 5000)
		longCreate := lemmyCreateNote(directLongCreateID, groupFollowBobID, directLongNoteID,
			"https://coves.test/ap/object/did:plc:gfollowauthor0000000000001/social.coves.community.postv2/3mdirectvote1",
			long)
		require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob, longCreate))
		h.drain()

		var contents []any
		for _, entry := range commentRecordsOf(t, h, bobDID) {
			contents = append(contents, entry.Value["content"])
		}
		assert.Contains(t, contents, long, "bob's long comment is stored with its full text")
		assert.Len(t, reannouncesOf(t, h.db, directLongCreateID), 1, "the Group announces the long comment once")
	})

	t.Run("replaying bob's Create writes and announces nothing more", func(t *testing.T) {
		err := h.handler.Process(ctx, inboxEventOf(t, h.db, directBobCreateID))
		assert.Truef(t, err == nil || materialize.IsSkip(err), "the replay is applied or skipped, got %v", err)

		var noteContents int
		for _, entry := range commentRecordsOf(t, h, bobDID) {
			if entry.Value["content"] == "hello from bob" {
				noteContents++
			}
		}
		assert.Equal(t, 1, noteContents, "still one record of bob's comment")
		assert.Len(t, reannouncesOf(t, h.db, directBobCreateID), 1, "still one Announce of bob's Create")
		assert.Len(t, storedInboundOf(t, h.db, directBobCreateID), 1, "still one stored Create")
	})
}

// B4 rows: the Create{Note} Lemmy 1.0 and Mbin send, readdressed to the
// Group and replying to its announced post, is admitted and written in the
// sender's repo with the post as root and parent.
func TestDirectCommentPeerShapesAreWritten(t *testing.T) {
	const postObjectID = "https://coves.test/ap/object/did:plc:gfollowauthor0000000000001/social.coves.community.postv2/3mdirectvote1"
	postRef := map[string]any{
		"uri": "at://did:plc:gfollowauthor0000000000001/social.coves.community.postv2/3mdirectvote1",
		"cid": "bafyreigh2akiscaildcqabsyg3dfr6chu3fgpregiymsck7e7aqa4s52zy",
	}
	rows := []struct {
		name, actorID, username, createID, content string
		activity                                   func(t *testing.T) map[string]any
	}{
		{
			name: "Lemmy 1.0", actorID: "https://lemmy10.test/u/alice", username: "alice",
			createID: "https://lemmy10.test/activities/create/2ca23bb9bea996a22882169fb69ee74f48d45a3424fd3592e00754521c73a9f8",
			content:  "hello",
			activity: func(t *testing.T) map[string]any { return lemmy10CreateNote(t, groupFollowActorID, postObjectID) },
		},
		{
			name: "Mbin", actorID: "https://mbin.test/u/alice", username: "alice",
			createID: "https://mbin.test/f/object/6a1f0c2e-4b7d-4e19-9a3c-000000000012",
			content:  "test",
			activity: func(t *testing.T) map[string]any { return mbinCreateEntryComment(t, groupFollowActorID, postObjectID) },
		},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			w := newDirectCommentWorld(t)
			h := w.h
			author := lemmyTestUser(h, row.actorID, row.username)

			require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(author, row.activity(t)))
			h.drain()

			did := bridgedDIDOf(t, h.db, row.actorID)
			records := commentRecordsOf(t, h, did)
			require.Len(t, records, 1, "one comment record in the author's repo")
			assert.Equal(t, postRef, commentRef(t, records[0].Value, "root"))
			assert.Equal(t, postRef, commentRef(t, records[0].Value, "parent"))
			assert.Equal(t, row.content, records[0].Value["content"])
			announces := reannouncesOf(t, h.db, row.createID)
			require.Len(t, announces, 1, "the Group announces the Create once")
			assert.Equal(t, sql.NullString{String: did, Valid: true}, announces[0].InnerAuthorDID)
		})
	}
}

// Bob's edit and delete of his direct comment (chunk 11, B5).
const (
	directCarolUpdateID = "https://lemmy.test/activities/update/0c0e0000-0000-4000-8000-0000000000c5"
	directCarolDeleteID = "https://lemmy.test/activities/delete/0c0e0000-0000-4000-8000-0000000000c6"
	directBobUpdateID   = "https://lemmy.test/activities/update/0c0e0000-0000-4000-8000-0000000000b5"
	directBobDeleteID   = "https://lemmy.test/activities/delete/0c0e0000-0000-4000-8000-0000000000b6"

	// directEditedPostCID is a later record CID of the Group's announced post
	// (its author edited it after bob replied).
	directEditedPostCID = "bafyreib6x4fnf3wwy6rjz4ewcsl3dpq5ypmzxh3kk3opsg7l7vqgdzvzmi"
)

// lemmyUpdateNote is an Update{Note} as Lemmy 0.19 sends a comment edit: the
// edited Note whole, addressed to the Group like lemmyCreateNote.
func lemmyUpdateNote(updateID, actor, noteID, inReplyTo, markdown string) map[string]any {
	update := lemmyCreateNote(updateID, actor, noteID, inReplyTo, markdown)
	update["type"] = "Update"
	update["object"].(map[string]any)["updated"] = "2026-12-05T11:00:00Z"
	return update
}

// lemmyDeleteNote is a Delete of noteID by actor as Lemmy 0.19 sends it to a
// community: the Note by its id, addressed to the Group by cc and audience.
func lemmyDeleteNote(deleteID, actor, noteID string) map[string]any {
	return map[string]any{
		"id":       deleteID,
		"type":     "Delete",
		"actor":    actor,
		"object":   noteID,
		"to":       []any{"https://www.w3.org/ns/activitystreams#Public"},
		"cc":       []any{groupFollowActorID},
		"audience": groupFollowActorID,
	}
}

// createBobComment delivers bob's direct Create{Note} replying to the
// Group's announced post ("hello from bob") and returns bob, his DID and the
// comment record it wrote in his repo.
func createBobComment(t *testing.T, w *groupFollowWorld) (*remoteActor, string, repo.RecordEntry) {
	t.Helper()
	h := w.h
	bob := lemmyTestUser(h, groupFollowBobID, "bob")
	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob,
		lemmyCreateNote(directBobCreateID, groupFollowBobID, directBobNoteID, directPostObjectID, "hello from bob")))
	h.drain()
	bobDID := bridgedDIDOf(t, h.db, groupFollowBobID)
	records := commentRecordsOf(t, h, bobDID)
	require.Len(t, records, 1, "setup: bob's direct Create{Note} is admitted and his comment written (bob's DID %q)", bobDID)
	return bob, bobDID, records[0]
}

// groupAnnounceCount counts every hosted Group's Announce activities.
func groupAnnounceCount(t *testing.T, db *sql.DB) int {
	t.Helper()
	var n int
	require.NoError(t, db.QueryRowContext(context.Background(),
		`SELECT count(*) FROM outbound_activities WHERE kind = 'Announce'`).Scan(&n))
	return n
}

// B5: an Update or Delete of bob's comment from carol (her own actor and
// attributedTo, bob's Note id) is refused and changes nothing. Bob's own edit
// rewrites his record's content and keeps its reply refs verbatim even after
// the root post's record CID moved, and is announced once (a replay adds
// nothing); his Delete removes the record, is announced once, and leaves the
// comment's announce state deleted.
func TestDirectCommentEditAndDeleteByItsAuthor(t *testing.T) {
	w := newDirectCommentWorld(t)
	h := w.h
	ctx := context.Background()
	postRef := map[string]any{
		"uri": "at://did:plc:gfollowauthor0000000000001/social.coves.community.postv2/3mdirectvote1",
		"cid": "bafyreigh2akiscaildcqabsyg3dfr6chu3fgpregiymsck7e7aqa4s52zy",
	}
	bob, bobDID, bobRecord := createBobComment(t, w)
	bobURI := commentATURI(bobDID, bobRecord)
	carol := lemmyTestUser(h, directCarolID, "carol")

	t.Run("carol's Update and Delete of bob's comment are refused", func(t *testing.T) {
		announcesBefore := groupAnnounceCount(t, h.db)
		before := directRefusals(t, "not_stored_author")
		h.deliverToUserInbox(carol, lemmyUpdateNote(directCarolUpdateID, directCarolID, directBobNoteID,
			directPostObjectID, "carol rewrites bob"))
		h.drain()
		assert.Equal(t, int64(1), directRefusals(t, "not_stored_author")-before, "carol's Update: one not_stored_author refusal")

		before = directRefusals(t, "not_stored_author")
		h.deliverToUserInbox(carol, lemmyDeleteNote(directCarolDeleteID, directCarolID, directBobNoteID))
		h.drain()
		assert.Equal(t, int64(1), directRefusals(t, "not_stored_author")-before, "carol's Delete: one not_stored_author refusal")

		records := commentRecordsOf(t, h, bobDID)
		require.Len(t, records, 1, "bob's comment is still in his repo")
		assert.Equal(t, bobRecord.CID, records[0].CID, "bob's record is unchanged")
		assert.Equal(t, "hello from bob", records[0].Value["content"])
		assert.Equal(t, announcesBefore, groupAnnounceCount(t, h.db), "nothing announced for carol's deliveries")
	})

	t.Run("bob's Update rewrites the content and keeps the reply refs", func(t *testing.T) {
		_, err := h.db.ExecContext(ctx, `
			UPDATE group_announce_states SET record_cid = $1
			 WHERE group_did = $2 AND subject_uri = $3`,
			directEditedPostCID, groupFollowDID, directPostATURI)
		require.NoError(t, err, "the root post's record moved to an edited CID")
		announcesBefore := groupAnnounceCount(t, h.db)

		require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob, lemmyUpdateNote(directBobUpdateID,
			groupFollowBobID, directBobNoteID, directPostObjectID, "hello again from bob")))
		h.drain()

		records := commentRecordsOf(t, h, bobDID)
		require.Len(t, records, 1, "still one comment record in bob's repo")
		assert.Equal(t, bobRecord.Rkey, records[0].Rkey, "the edit rewrites the same record")
		assert.Equal(t, "hello again from bob", records[0].Value["content"])
		assert.Equal(t, postRef, commentRef(t, records[0].Value, "root"), "reply.root keeps its original uri and cid")
		assert.Equal(t, postRef, commentRef(t, records[0].Value, "parent"), "reply.parent keeps its original uri and cid")
		announces := reannouncesOf(t, h.db, directBobUpdateID)
		require.Len(t, announces, 1, "the Group announces bob's Update once")
		assert.Equal(t, sql.NullString{String: bobDID, Valid: true}, announces[0].InnerAuthorDID,
			"the Announce's inner author is bob's DID")
		assert.Equal(t, announcesBefore+1, groupAnnounceCount(t, h.db), "exactly one more Announce")

		err = h.handler.Process(ctx, inboxEventOf(t, h.db, directBobUpdateID))
		assert.Truef(t, err == nil || materialize.IsSkip(err), "the replay is applied or skipped, got %v", err)
		assert.Len(t, reannouncesOf(t, h.db, directBobUpdateID), 1, "a replayed Update is not announced again")
		assert.Equal(t, announcesBefore+1, groupAnnounceCount(t, h.db), "no further Announce after the replay")
	})

	t.Run("bob's Delete removes the record and is announced once", func(t *testing.T) {
		announcesBefore := groupAnnounceCount(t, h.db)

		require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob,
			lemmyDeleteNote(directBobDeleteID, groupFollowBobID, directBobNoteID)))
		h.drain()

		assert.Empty(t, commentRecordsOf(t, h, bobDID), "bob's comment is gone from his repo")
		announces := reannouncesOf(t, h.db, directBobDeleteID)
		require.Len(t, announces, 1, "the Group announces bob's Delete once")
		assert.Equal(t, sql.NullString{String: bobDID, Valid: true}, announces[0].InnerAuthorDID)
		assert.Equal(t, announcesBefore+1, groupAnnounceCount(t, h.db), "exactly one more Announce")
		kind, state := announceStateOf(t, h.db, bobURI)
		assert.Equal(t, [2]string{"comment", "deleted"}, [2]string{kind, state}, "bob's comment's announce state")
	})
}

// Owner decision (b): a reply under a comment of an announced post that the
// community removed after announcing it is admitted and announced at once,
// as the native path does (Coves shows it under a placeholder).
func TestDirectCommentReplyUnderRemovedCommentIsAdmitted(t *testing.T) {
	w := newDirectCommentWorld(t)
	h := w.h
	_, bobDID, bobRecord := createBobComment(t, w)
	bobURI := commentATURI(bobDID, bobRecord)
	_, err := h.db.ExecContext(context.Background(), `
		UPDATE group_announce_states SET state = 'removed'
		 WHERE group_did = $1 AND subject_uri = $2`, groupFollowDID, bobURI)
	require.NoError(t, err)

	carol := lemmyTestUser(h, directCarolID, "carol")
	carolCreate := lemmyCreateNote(directCarolCreateID, directCarolID, directCarolNoteID, directBobNoteID, "under the removed one")
	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(carol, carolCreate))
	h.drain()

	carolDID := bridgedDIDOf(t, h.db, directCarolID)
	carolRecords := commentRecordsOf(t, h, carolDID)
	require.Len(t, carolRecords, 1, "carol's reply is written")
	assert.Equal(t, map[string]any{"uri": bobURI, "cid": bobRecord.CID},
		commentRef(t, carolRecords[0].Value, "parent"), "carol's reply's parent is bob's removed comment")
	assert.Len(t, reannouncesOf(t, h.db, directCarolCreateID), 1, "the Group announces carol's Create once")
	kind, state := announceStateOf(t, h.db, commentATURI(carolDID, carolRecords[0]))
	assert.Equal(t, [2]string{"comment", "announced"}, [2]string{kind, state})
}
