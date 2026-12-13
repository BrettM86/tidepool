package ingest

import (
	"context"
	"database/sql"
	"encoding/json"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/acceptrec"
	"tidepool/internal/fanout"
)

// Chunk 14: community removals of remote subjects in the hosted Group. A
// removal is a social.coves.community.removal record in the Group's repo
// whose rkey is acceptrec.SubjectRKey of the subject.
const (
	// directRemovalCID is the removal record's own CID.
	directRemovalCID = "bafyreie5737gdxlw5i64vzichcalba3z2v5n6icifvx5xytvske7mr3hpm"
)

// groupRemoval feeds one removal commit of subjectURI (pinned at subjectCID)
// in the Group's repo to the fan-out. A create carries code "spam" and no
// moderator; a delete carries no CID and no record.
func groupRemoval(t *testing.T, svc *fanout.Service, operation, subjectURI, subjectCID string) {
	t.Helper()
	cid, record := "", map[string]any(nil)
	if operation != "delete" {
		cid = directRemovalCID
		record = map[string]any{
			"$type":     "social.coves.community.removal",
			"subject":   map[string]any{"uri": subjectURI, "cid": subjectCID},
			"code":      "spam",
			"createdAt": "2026-12-05T12:00:00.000Z",
		}
	}
	require.NoError(t, svc.HandleRemovalRecord(context.Background(), groupFollowDID,
		acceptrec.SubjectRKey(subjectURI), operation, cid, record), "removal %s of %s", operation, subjectURI)
}

// removeAnnouncedPost seeds the Group's native post atURI as announced (its
// acceptance at acceptrec.SubjectRKey(atURI)) and removes it through the
// fan-out, as Coves's removal commit arrives: the acceptance delete, then the
// removal create (code "spam", no moderator).
func (w *groupFollowWorld) removeAnnouncedPost(t *testing.T, atURI string) {
	t.Helper()
	ctx := context.Background()
	w.seedAnnouncedPost(t, groupFollowDID, atURI, acceptrec.SubjectRKey(atURI), directPostCID)
	_, err := w.personas.EnsureModerationPerson(ctx)
	require.NoError(t, err, "mint the service moderation Person, as the service does at start")
	svc := newPostFanout(t, w)
	require.NoError(t, svc.HandleAcceptance(ctx, groupFollowDID, acceptrec.SubjectRKey(atURI), "delete", nil),
		"acceptance delete of %s", atURI)
	groupRemoval(t, svc, "create", atURI, directPostCID)
}

// moderationAnnounce is one Group Announce of a Delete or an Undo.
type moderationAnnounce struct {
	ActivityID string
	Payload    map[string]any
	Inboxes    []string
}

// groupModerationAnnounces lists the Group's Announces whose inner activity
// is a Delete or an Undo, oldest first.
func groupModerationAnnounces(t *testing.T, w *groupFollowWorld) []moderationAnnounce {
	t.Helper()
	db := w.h.db
	rows, err := db.QueryContext(context.Background(), `
		SELECT activity_id, payload FROM outbound_activities
		 WHERE actor_did = $1 AND kind = 'Announce' AND payload->'object'->>'type' IN ('Delete', 'Undo')
		 ORDER BY created_at, activity_id`, groupFollowDID)
	require.NoError(t, err)
	defer rows.Close()
	var out []moderationAnnounce
	for rows.Next() {
		var row moderationAnnounce
		var payload []byte
		require.NoError(t, rows.Scan(&row.ActivityID, &payload))
		require.NoError(t, json.Unmarshal(payload, &row.Payload))
		out = append(out, row)
	}
	require.NoError(t, rows.Err())
	for i := range out {
		out[i].Inboxes = deliveryInboxesOf(t, db, out[i].ActivityID)
	}
	return out
}

// moderationInnerTypes lists each row's inner activity type.
func moderationInnerTypes(rows []moderationAnnounce) []string {
	types := []string{}
	for _, row := range rows {
		inner, _ := row.Payload["object"].(map[string]any)
		kind, _ := inner["type"].(string)
		types = append(types, kind)
	}
	return types
}

// objectReferenceID is an object reference's id: the string itself, or an
// object's id.
func objectReferenceID(reference any) string {
	switch value := reference.(type) {
	case string:
		return value
	case map[string]any:
		id, _ := value["id"].(string)
		return id
	}
	return ""
}

// B7 (remote halves): an announced remote comment (chunk 11) and an
// announced remote post (chunk 12) are removed then restored. Each is
// announced as one service Person Delete with the code as summary, then one
// Undo of that Delete, every object being the subject's original AP id; each
// subject ends announced.
func TestDirectSubjectRemovalAndRestoreAreAnnounced(t *testing.T) {
	const servicePerson = "https://coves.test/ap/actor/did:tidepool:moderation"
	for _, tc := range []struct {
		name  string
		world func(t *testing.T) *groupFollowWorld
		// announce makes the subject announced and returns its at-uri and CID.
		announce        func(t *testing.T, w *groupFollowWorld, svc *fanout.Service) (string, string)
		remove, restore func(t *testing.T, svc *fanout.Service, subjectURI, subjectCID string)
		wantObjectID    string
		wantInboxes     []string
		wantSubjectKind string
	}{
		{
			name:  "remote comment",
			world: newDirectCommentWorld,
			announce: func(t *testing.T, w *groupFollowWorld, _ *fanout.Service) (string, string) {
				_, bobDID, record := createBobComment(t, w)
				return commentATURI(bobDID, record), record.CID
			},
			remove: func(t *testing.T, svc *fanout.Service, subjectURI, subjectCID string) {
				groupRemoval(t, svc, "create", subjectURI, subjectCID)
			},
			restore: func(t *testing.T, svc *fanout.Service, subjectURI, _ string) {
				groupRemoval(t, svc, "delete", subjectURI, "")
			},
			wantObjectID:    "https://lemmy.test/comment/9001",
			wantInboxes:     []string{"https://lemmy2.test/inbox"},
			wantSubjectKind: "comment",
		},
		{
			name:  "remote post",
			world: newDirectPostWorld,
			announce: func(t *testing.T, w *groupFollowWorld, svc *fanout.Service) (string, string) {
				bobDID, record := createBobPost(t, w)
				postURI := "at://" + bobDID + "/social.coves.community.postv2/" + record.Rkey
				acceptPost(t, svc, "create", postURI, record.CID)
				return postURI, record.CID
			},
			remove: func(t *testing.T, svc *fanout.Service, subjectURI, subjectCID string) {
				require.NoError(t, svc.HandleAcceptance(context.Background(), groupFollowDID,
					acceptrec.SubjectRKey(subjectURI), "delete", nil), "acceptance delete of %s", subjectURI)
				groupRemoval(t, svc, "create", subjectURI, subjectCID)
			},
			restore: func(t *testing.T, svc *fanout.Service, subjectURI, subjectCID string) {
				groupRemoval(t, svc, "delete", subjectURI, "")
				acceptPost(t, svc, "create", subjectURI, subjectCID)
			},
			wantObjectID:    "https://lemmy.test/post/9101",
			wantInboxes:     []string{"https://lemmy.test/inbox", "https://lemmy2.test/inbox"},
			wantSubjectKind: "post",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := tc.world(t)
			_, err := w.personas.EnsureModerationPerson(context.Background())
			require.NoError(t, err, "mint the service moderation Person, as the service does at start")
			svc := newPostFanout(t, w)
			subjectURI, subjectCID := tc.announce(t, w, svc)
			kind, state := announceStateOf(t, w.h.db, subjectURI)
			require.Equal(t, [2]string{tc.wantSubjectKind, "announced"}, [2]string{kind, state},
				"setup: the subject is announced")
			require.Empty(t, groupModerationAnnounces(t, w), "setup: no Delete or Undo is announced")

			tc.remove(t, svc, subjectURI, subjectCID)
			rows := groupModerationAnnounces(t, w)
			require.Equal(t, []string{"Delete"}, moderationInnerTypes(rows), "the removal is one Delete")
			deleted, _ := rows[0].Payload["object"].(map[string]any)
			assert.Equal(t, "https://coves.test/ap/actor/did:plc:gfollowtech00000000000001", rows[0].Payload["actor"])
			assert.Equal(t, servicePerson, deleted["actor"])
			assert.Equal(t, tc.wantObjectID, objectReferenceID(deleted["object"]), "the Delete names the original object")
			assert.Equal(t, "spam", deleted["summary"])
			assert.Equal(t, tc.wantInboxes, rows[0].Inboxes)
			_, state = announceStateOf(t, w.h.db, subjectURI)
			assert.Equal(t, "removed", state)

			tc.restore(t, svc, subjectURI, subjectCID)
			rows = groupModerationAnnounces(t, w)
			require.Equal(t, []string{"Delete", "Undo"}, moderationInnerTypes(rows), "the restore is one Undo")
			undo, _ := rows[1].Payload["object"].(map[string]any)
			assert.Equal(t, "https://coves.test/ap/actor/did:plc:gfollowtech00000000000001", rows[1].Payload["actor"])
			assert.Equal(t, servicePerson, undo["actor"])
			undone, _ := undo["object"].(map[string]any)
			assert.Equal(t, "Delete", undone["type"])
			assert.Equal(t, servicePerson, undone["actor"])
			assert.Equal(t, tc.wantObjectID, objectReferenceID(undone["object"]),
				"the embedded Delete names the original object")
			assert.Equal(t, "spam", undone["summary"])
			assert.Equal(t, tc.wantInboxes, rows[1].Inboxes)
			_, state = announceStateOf(t, w.h.db, subjectURI)
			assert.Equal(t, "announced", state)
		})
	}
}

// I1: a remote author's edit of a comment the community removed is refused
// comment_removed: nothing is written or announced, and the comment's last
// announced version stays the one peers hold.
func TestDirectCommentEditOfARemovedCommentIsRefused(t *testing.T) {
	w := newDirectCommentWorld(t)
	h := w.h
	ctx := context.Background()
	_, err := w.personas.EnsureModerationPerson(ctx)
	require.NoError(t, err, "mint the service moderation Person, as the service does at start")
	svc := newPostFanout(t, w)
	bob, bobDID, record := createBobComment(t, w)
	subjectURI := commentATURI(bobDID, record)
	groupRemoval(t, svc, "create", subjectURI, record.CID)
	_, state := announceStateOf(t, h.db, subjectURI)
	require.Equal(t, "removed", state, "setup: bob's comment is removed")
	var lastAnnounced string
	require.NoError(t, h.db.QueryRowContext(ctx, `
		SELECT last_announced_cid FROM group_announce_states WHERE group_did = $1 AND subject_uri = $2`,
		groupFollowDID, subjectURI).Scan(&lastAnnounced))
	outboundBefore := outboundActivities(t, h.db)
	before := directRefusals(t, "comment_removed")

	h.deliverToUserInbox(bob, lemmyUpdateNote(directBobUpdateID, groupFollowBobID, directBobNoteID,
		directPostObjectID, "edited while removed"))
	h.drain()

	assert.Equal(t, int64(1), directRefusals(t, "comment_removed")-before, "one comment_removed refusal")
	assert.Empty(t, newOutboundRows(t, h.db, outboundBefore), "nothing enqueued")
	records := commentRecordsOf(t, h, bobDID)
	require.Len(t, records, 1)
	assert.Equal(t, record.CID, records[0].CID, "bob's record is unchanged")
	var after string
	require.NoError(t, h.db.QueryRowContext(ctx, `
		SELECT last_announced_cid FROM group_announce_states WHERE group_did = $1 AND subject_uri = $2`,
		groupFollowDID, subjectURI).Scan(&after))
	assert.Equal(t, lastAnnounced, after, "the last announced version is unchanged")
	_, state = announceStateOf(t, h.db, subjectURI)
	assert.Equal(t, "removed", state)
}

// Suggestion 2 (final review r2): bob's edit of his comment while its
// restore's Undo{Delete} is still owed (the service Person was absent at the
// restore) is not announced before that Undo: a peer ignores an Update of an
// object it holds removed. The Update is stored and recorded owed
// (update_owed); once the service Person exists the retry sends the Undo,
// then the stored Update.
func TestDirectCommentEditWhileTheRestoreUndoIsOwedIsSentAfterIt(t *testing.T) {
	s := newBobSubjects(t, false)
	w, h := s.w, s.w.h
	ctx := context.Background()
	records := commentRecordsOf(t, h, s.bobDID)
	require.Len(t, records, 1)
	groupRemoval(t, s.svc, "create", s.commentURI, records[0].CID)
	drainDeliveries(t, ctx, s.worker)
	for host := range s.inboxes {
		_, bodies := s.receivedSince(host)
		require.Equal(t, []string{"Delete"}, innerTypesOf(bodies), "setup: %s receives the removal", host)
	}

	// The service Person is absent at the restore, so its Undo is owed.
	_, err := h.db.ExecContext(ctx, `DELETE FROM ap_actors WHERE did = 'did:tidepool:moderation'`)
	require.NoError(t, err)
	groupRemoval(t, s.svc, "delete", s.commentURI, "")
	_, state := announceStateOf(t, h.db, s.commentURI)
	require.Equal(t, "announced", state, "setup: bob's comment is restored")

	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(s.bob, lemmyUpdateNote(directBobUpdateID,
		groupFollowBobID, directBobNoteID, directPostObjectID, "edited after the restore")))
	h.drain()
	drainDeliveries(t, ctx, s.worker)

	assert.Equal(t, "edited after the restore", commentRecordsOf(t, h, s.bobDID)[0].Value["content"],
		"bob's edit is written")
	assert.Empty(t, reannouncesOf(t, h.db, directBobUpdateID), "the Update is not announced before the Undo")
	assert.Equal(t, "update_owed", unsentTransitionOf(t, h.db, s.commentURI), "the Update is owed")
	for host := range s.inboxes {
		_, bodies := s.receivedSince(host)
		assert.Equal(t, []string{"Delete"}, innerTypesOf(bodies), "%s receives nothing more yet", host)
	}

	_, err = w.personas.EnsureModerationPerson(ctx)
	require.NoError(t, err)
	for range 2 {
		require.NoError(t, s.svc.RetryOwed(ctx, fanout.DefaultOwedRetryLimits))
		drainDeliveries(t, ctx, s.worker)
	}
	assert.Empty(t, unsentTransitionOf(t, h.db, s.commentURI), "the owed Update is sent")
	_, ownHostBodies := s.receivedSince("lemmy.test")
	assert.Equal(t, []string{"Delete", "Undo"}, innerTypesOf(ownHostBodies),
		"lemmy.test, bob's own host, receives the Undo and no Announce of bob's Update")
	_, otherHostBodies := s.receivedSince("lemmy2.test")
	assert.Equal(t, []string{"Delete", "Undo", "Update"}, innerTypesOf(otherHostBodies),
		"lemmy2.test receives the Undo, then bob's Update")
}

// innerTypesOf lists each delivered Announce's inner activity type.
func innerTypesOf(bodies []map[string]any) []string {
	types := []string{}
	for _, activity := range receivedActivities(bodies) {
		types = append(types, activity.InnerType)
	}
	return types
}

// S17 (final review r4): bob edits his accepted post, the community removes
// the post before Coves accepts the edit, and the restore comes with Coves's
// acceptance of the edited version. Coves shows the edit once the post is
// restored, so peers get it: after the Undo{Delete} the Group announces bob's
// stored Update as he sent it.
func TestDirectPostEditAcceptedAtTheRestoreIsAnnouncedAfterTheUndo(t *testing.T) {
	w := newDirectPostWorld(t)
	h := w.h
	ctx := context.Background()
	_, err := w.personas.EnsureModerationPerson(ctx)
	require.NoError(t, err, "mint the service moderation Person, as the service does at start")
	bob, bobDID, postURI, postCID, svc := acceptedBobPost(t, w)

	edit := lemmyUpdatePage(directBobPageUpdateBID, groupFollowBobID, directBobPageID, "A post from bob", "edit B from bob")
	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob, edit))
	h.drain()
	records := postRecordsOf(t, h, bobDID)
	require.Len(t, records, 1)
	cidB := records[0].CID
	require.NotEqual(t, postCID, cidB, "setup: the edit produced a new record CID")

	require.NoError(t, svc.HandleAcceptance(ctx, groupFollowDID, acceptrec.SubjectRKey(postURI), "delete", nil))
	groupRemoval(t, svc, "create", postURI, postCID)
	require.Equal(t, sql.NullString{String: "removed", Valid: true}, postAnnounceStateOf(t, h.db, postURI).State,
		"setup: bob's post is removed")
	before := outboundActivities(t, h.db)

	groupRemoval(t, svc, "delete", postURI, "")
	acceptPost(t, svc, "create", postURI, cidB)

	added := newOutboundRows(t, h.db, before)
	require.Len(t, added, 2, "the restore enqueues the Undo and the edit")
	firstSeq := func(activityID string) int64 {
		var seq int64
		require.NoError(t, h.db.QueryRowContext(ctx,
			`SELECT min(seq) FROM outbound_deliveries WHERE activity_id = $1`, activityID).Scan(&seq))
		return seq
	}
	if firstSeq(added[0].ActivityID) > firstSeq(added[1].ActivityID) {
		added[0], added[1] = added[1], added[0]
	}
	assert.Equal(t, "Undo", added[0].Payload["object"].(map[string]any)["type"])
	assert.Equal(t, edit, added[1].Payload["object"], "the Announce embeds bob's Update as he sent it")
	assert.Equal(t, sql.NullString{String: postURI, Valid: true}, added[1].ObjectATURI)
	state := postAnnounceStateOf(t, h.db, postURI)
	assert.Equal(t, announced, state.State)
}
