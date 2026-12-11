package fanout

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/acceptrec"
	"tidepool/internal/store"
)

// Chunk 14: community removals. A removal is a social.coves.community.removal
// record in the Group's repo whose rkey is acceptrec.SubjectRKey of the
// subject; for a post, Coves deletes the acceptance in the same commit.
const (
	// fanRemovalCID is the removal record's own CID.
	fanRemovalCID = "bafyreie5737gdxlw5i64vzichcalba3z2v5n6icifvx5xytvske7mr3hpm"
	// fanServicePersonID is the service moderation Person's actor id.
	fanServicePersonID = "https://coves.social/ap/actor/did:tidepool:moderation"
	// fanRosterModeratorActorID is fanRosterModeratorDID's persona.
	fanRosterModeratorActorID = "https://coves.social/ap/actor/did:plc:fanoutrostermod000000001"
)

// removalRecord is a community.removal of subjectURI (pinned at subjectCID)
// with code; moderatorDID is left out when "".
func removalRecord(subjectURI, subjectCID, code, moderatorDID string) map[string]any {
	record := map[string]any{
		"$type":     "social.coves.community.removal",
		"subject":   map[string]any{"uri": subjectURI, "cid": subjectCID},
		"code":      code,
		"createdAt": "2026-12-01T12:00:00.000Z",
	}
	if moderatorDID != "" {
		record["moderator"] = moderatorDID
	}
	return record
}

// removal feeds one removal commit of subjectURI in the Group's repo that
// must succeed. A create carries fanRemovalCID and a record with code "spam"
// naming moderatorDID ("" for none); a delete carries no CID and no record.
func removal(t *testing.T, svc *Service, operation, subjectURI, moderatorDID string) {
	t.Helper()
	cid, record := "", map[string]any(nil)
	if operation != "delete" {
		cid, record = fanRemovalCID, removalRecord(subjectURI, fanCIDA, "spam", moderatorDID)
	}
	require.NoError(t, svc.HandleRemovalRecord(context.Background(), fanGroupDID,
		acceptrec.SubjectRKey(subjectURI), operation, cid, record),
		"removal %s of %s", operation, subjectURI)
}

// mintServicePerson mints the service moderation Person, as the service does
// at start.
func (w *fanoutWorld) mintServicePerson(t *testing.T) {
	t.Helper()
	actor, err := w.personas.EnsureModerationPerson(context.Background())
	require.NoError(t, err)
	require.NotNil(t, actor)
	require.Equal(t, fanServicePersonID, actor.ActorID)
}

// seedRemovalModerator mints fanRosterModeratorDID's persona and puts it on
// the Group's roster as a moderator.
func (w *fanoutWorld) seedRemovalModerator(t *testing.T) {
	t.Helper()
	ctx := context.Background()
	actor, err := w.personas.CreateActorForDID(ctx, fanRosterModeratorDID, fanRosterModeratorHandle)
	require.NoError(t, err)
	require.Equal(t, fanRosterModeratorActorID, actor.ActorID)
	require.NoError(t, w.hosted.UpsertRole(ctx, store.HostedCommunityRole{
		CommunityDID:    fanGroupDID,
		MemberDID:       fanRosterModeratorDID,
		Role:            "moderator",
		RecordURI:       "at://did:plc:fanoutgroup0000000000001/social.coves.community.moderator/3kremovalmod",
		RecordCreatedAt: time.Date(2026, time.November, 1, 0, 0, 0, 0, time.UTC),
	}))
	// The Group's peers know the moderator: their Add went out.
	w.listModerator(t, fanGroupDID, fanRosterModeratorDID, fanRosterModeratorActorID,
		"at://did:plc:fanoutgroup0000000000001/social.coves.community.moderator/3kremovalmod")
}

// listModerator keeps the moderator listing of memberDID's role record in
// communityDID, as an announced Add does: the Group's peers know them.
func (w *fanoutWorld) listModerator(t *testing.T, communityDID, memberDID, objectID, recordURI string) {
	t.Helper()
	_, err := w.db.ExecContext(context.Background(), `
		INSERT INTO hosted_community_moderator_listings (record_uri, community_did, member_did, object_id)
		VALUES ($1, $2, $3, $4)
		ON CONFLICT (record_uri) DO NOTHING`, recordURI, communityDID, memberDID, objectID)
	require.NoError(t, err)
}

// innerTypes lists each Group activity's inner activity type as its payload
// carries it, oldest first (a moderation Delete or Undo may be stored under
// its own inner kind).
func innerTypes(t *testing.T, rows []announceRow) []string {
	t.Helper()
	types := []string{}
	for _, r := range rows {
		inner, _ := r.Payload["object"].(map[string]any)
		kind, _ := inner["type"].(string)
		types = append(types, kind)
	}
	return types
}

// referenceID is an object reference's id: the string itself, or an
// object's id.
func referenceID(reference any) string {
	switch value := reference.(type) {
	case string:
		return value
	case map[string]any:
		id, _ := value["id"].(string)
		return id
	}
	return ""
}

// requireModerationAnnounce asserts the envelope of the Group's Announce of
// a moderation activity: signed by the Group, one delivery per follower
// shared inbox, innerAuthorDID stored as the inner author (NULL for "").
func requireModerationAnnounce(t *testing.T, row announceRow, innerAuthorDID string) {
	t.Helper()
	assert.Regexp(t, fanActivityIDPattern, row.ActivityID)
	assert.Equal(t, "Announce", row.Kind)
	assert.Equal(t, "did:plc:fanoutgroup0000000000001", row.ActorDID, "the Group signs the row")
	assert.Equal(t, sql.NullString{String: innerAuthorDID, Valid: innerAuthorDID != ""}, row.InnerAuthorDID)
	assert.Equal(t, []string{"https://a.test/inbox", "https://b.test/inbox"}, row.Inboxes,
		"one delivery per distinct follower shared inbox")
	assert.Equal(t, "Announce", row.Payload["type"])
	assert.Equal(t, "https://coves.social/ap/actor/did:plc:fanoutgroup0000000000001", row.Payload["actor"])
}

// requireRemovalDelete asserts row announces a removal Delete of objectID by
// actorID with summary "spam".
func requireRemovalDelete(t *testing.T, row announceRow, innerAuthorDID, actorID, objectID string) {
	t.Helper()
	requireModerationAnnounce(t, row, innerAuthorDID)
	inner := innerActivity(t, row)
	assert.Equal(t, "Delete", inner["type"])
	assert.Equal(t, actorID, inner["actor"], "the Delete's actor")
	assert.Equal(t, objectID, referenceID(inner["object"]), "the Delete's object is the subject")
	assert.Equal(t, "spam", inner["summary"], "the removal code is the Delete's summary")
}

// requireRestoreUndo asserts row announces the service Person's Undo of its
// own removal Delete of objectID with summary "spam", with no inner author.
func requireRestoreUndo(t *testing.T, row announceRow, objectID string) {
	t.Helper()
	requireModerationAnnounce(t, row, "")
	inner := innerActivity(t, row)
	assert.Equal(t, "Undo", inner["type"])
	assert.Equal(t, "https://coves.social/ap/actor/did:tidepool:moderation", inner["actor"], "the Undo's actor")
	deleted := objectAt(t, row.Payload, "object", "object")
	assert.Equal(t, "Delete", deleted["type"])
	assert.Equal(t, "https://coves.social/ap/actor/did:tidepool:moderation", deleted["actor"],
		"the embedded Delete's actor matches the Undo's")
	assert.Equal(t, objectID, referenceID(deleted["object"]), "the embedded Delete's object is the subject")
	assert.Equal(t, "spam", deleted["summary"])
}

// removeAnnouncedPost announces the native post, then consumes its removal
// by the roster moderator: the acceptance delete and the removal create, in
// the order acceptanceFirst says.
func removeAnnouncedPost(t *testing.T, w *fanoutWorld, svc *Service, acceptanceFirst bool) {
	t.Helper()
	authorPost(t, svc, "create", fanPostRKey, fanCIDA, "first title")
	accept(t, svc, "create", fanPostURI, fanCIDA)
	require.Equal(t, []string{"Create"}, innerTypes(t, groupAnnounces(t, w.db)), "setup: the post is announced")
	if acceptanceFirst {
		accept(t, svc, "delete", fanPostURI, "")
		removal(t, svc, "create", fanPostURI, fanRosterModeratorDID)
	} else {
		removal(t, svc, "create", fanPostURI, fanRosterModeratorDID)
		accept(t, svc, "delete", fanPostURI, "")
	}
}

// B5 (acceptance): an announced native post's removal by a roster moderator
// with a persona, its acceptance delete and removal create consumed in
// either order, is announced once as the moderator persona's Delete of the
// Page with the removal code as summary; no author Delete is sent.
func TestFanout_RemovalIsAnnouncedAsTheModeratorsDeleteInEitherOrder(t *testing.T) {
	for _, tc := range []struct {
		name            string
		acceptanceFirst bool
	}{
		{"acceptance delete consumed before the removal create", true},
		{"removal create consumed before the acceptance delete", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newFanoutWorld(t)
			w.mintServicePerson(t)
			w.seedRemovalModerator(t)
			svc := w.newService(t)

			removeAnnouncedPost(t, w, svc, tc.acceptanceFirst)

			rows := groupAnnounces(t, w.db)
			require.Equal(t, []string{"Create", "Delete"}, innerTypes(t, rows),
				"exactly one Delete, the moderator's; no author Delete")
			requireRemovalDelete(t, rows[1], "did:plc:fanoutrostermod000000001",
				"https://coves.social/ap/actor/did:plc:fanoutrostermod000000001",
				"https://coves.social/ap/object/did:plc:fanoutauthor000000000001/social.coves.community.postv2/3mfanpost0001")
			state := announceState(t, w.db, fanPostURI)
			require.NotNil(t, state)
			assert.Equal(t, "removed", state.State)
		})
	}
}

// B6: from that removal, the restore (removal delete and a fresh acceptance
// create at the edited post's new CID) in either order is announced once as
// the service Person's Undo of its own Delete, then one Update at the edited
// version (chunk 20: peers are brought to what Coves shows); no Create. With
// the removal delete first, the post is held and nothing is announced until
// the acceptance create.
func TestFanout_RestoreIsAnnouncedAsTheServicePersonsUndoInEitherOrder(t *testing.T) {
	for _, tc := range []struct {
		name           string
		first, second  func(t *testing.T, svc *Service)
		wantAfterFirst string
	}{
		{
			name:           "removal delete consumed before the acceptance create",
			first:          func(t *testing.T, svc *Service) { removal(t, svc, "delete", fanPostURI, "") },
			second:         func(t *testing.T, svc *Service) { accept(t, svc, "create", fanPostURI, fanCIDB) },
			wantAfterFirst: "held",
		},
		{
			name:           "acceptance create consumed before the removal delete",
			first:          func(t *testing.T, svc *Service) { accept(t, svc, "create", fanPostURI, fanCIDB) },
			second:         func(t *testing.T, svc *Service) { removal(t, svc, "delete", fanPostURI, "") },
			wantAfterFirst: "removed",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newFanoutWorld(t)
			w.mintServicePerson(t)
			w.seedRemovalModerator(t)
			svc := w.newService(t)
			removeAnnouncedPost(t, w, svc, true)
			authorPost(t, svc, "update", fanPostRKey, fanCIDB, "edited while removed")

			tc.first(t, svc)
			assert.Equal(t, []string{"Create", "Delete"}, innerTypes(t, groupAnnounces(t, w.db)),
				"the removal was announced, and half a restore announces nothing")
			state := announceState(t, w.db, fanPostURI)
			require.NotNil(t, state)
			assert.Equal(t, tc.wantAfterFirst, state.State)

			tc.second(t, svc)
			rows := groupAnnounces(t, w.db)
			require.Equal(t, []string{"Create", "Delete", "Undo", "Update"}, innerTypes(t, rows),
				"exactly one Undo, then one Update at the edited version; no Create")
			requireRestoreUndo(t, rows[2],
				"https://coves.social/ap/object/did:plc:fanoutauthor000000000001/social.coves.community.postv2/3mfanpost0001")
			requireGroupAnnounce(t, rows[3], "did:plc:fanoutauthor000000000001", "Update")
			page := objectAt(t, rows[3].Payload, "object", "object")
			assert.Equal(t, "Page", page["type"])
			assert.Equal(t, "edited while removed", page["name"], "the Update carries the edit made while removed")
			restored := announceState(t, w.db, fanPostURI)
			require.NotNil(t, restored)
			assert.Equal(t, "announced", restored.State)
		})
	}
}

// B7 (native comment, chunk 07 path): an announced native comment's removal
// record written then deleted, with no other record, is announced as one
// Delete then one Undo{Delete}, both naming the comment's Note, and the
// comment ends announced.
func TestFanout_NativeCommentRemovalAndRestoreAreAnnounced(t *testing.T) {
	const noteID = "https://coves.social/ap/object/did:plc:fanoutcommenter000000001/social.coves.community.comment/3mfancmnt0001"
	w := newFanoutWorld(t)
	w.mintServicePerson(t)
	svc := w.newService(t, atClock(fanNow))
	announcePost(t, svc, fanPostRKey, fanPostURI)
	comment(t, svc, fanCommenterDID, "create", fanCommentRKey, fanCIDA,
		commentRecord(fanPostURI, fanPostURI, "first words"))
	require.Equal(t, []string{"Create", "Create"}, innerTypes(t, groupAnnounces(t, w.db)),
		"setup: the post and the comment are announced")

	removal(t, svc, "create", fanCommentURI, "")
	rows := groupAnnounces(t, w.db)
	require.Equal(t, []string{"Create", "Create", "Delete"}, innerTypes(t, rows), "one Delete")
	requireRemovalDelete(t, rows[2], "", "https://coves.social/ap/actor/did:tidepool:moderation", noteID)
	removed := announceState(t, w.db, fanCommentURI)
	require.NotNil(t, removed)
	assert.Equal(t, "removed", removed.State)

	removal(t, svc, "delete", fanCommentURI, "")
	rows = groupAnnounces(t, w.db)
	require.Equal(t, []string{"Create", "Create", "Delete", "Undo"}, innerTypes(t, rows), "then one Undo")
	requireRestoreUndo(t, rows[3], noteID)
	restored := announceState(t, w.db, fanCommentURI)
	require.NotNil(t, restored)
	assert.Equal(t, "announced", restored.State)
}

// B8: a removal create consumed again, as on a restart replay, enqueues
// nothing new.
func TestFanout_ReplayedRemovalCreateEnqueuesNothing(t *testing.T) {
	w := newFanoutWorld(t)
	w.mintServicePerson(t)
	w.seedRemovalModerator(t)
	svc := w.newService(t)
	removeAnnouncedPost(t, w, svc, true)
	require.Equal(t, []string{"Create", "Delete"}, innerTypes(t, groupAnnounces(t, w.db)),
		"setup: the removal is announced")
	activities, deliveries := outboundActivityCount(t, w.db), outboundDeliveryCount(t, w.db)

	removal(t, svc, "create", fanPostURI, fanRosterModeratorDID)

	assert.Equal(t, activities, outboundActivityCount(t, w.db), "no activity is enqueued")
	assert.Equal(t, deliveries, outboundDeliveryCount(t, w.db), "no delivery is enqueued")
	state := announceState(t, w.db, fanPostURI)
	require.NotNil(t, state)
	assert.Equal(t, "removed", state.State)
}

// outboundDeliveryCount counts every outbound_deliveries row.
func outboundDeliveryCount(t *testing.T, db *sql.DB) int {
	t.Helper()
	var n int
	require.NoError(t, db.QueryRowContext(context.Background(),
		`SELECT count(*) FROM outbound_deliveries`).Scan(&n))
	return n
}
