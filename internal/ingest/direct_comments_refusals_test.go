package ingest

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/store"
)

// Posts of the Group of newDirectCommentWorld besides its announced native
// post, seeded per row in the states a reply's root is checked against.
const (
	directSecondPostRKey     = "3mdirectsecnd1"
	directSecondPostATURI    = "at://" + directPostAuthorDID + "/social.coves.community.postv2/" + directSecondPostRKey
	directSecondPostObjectID = "https://coves.test/ap/object/" + directPostAuthorDID + "/social.coves.community.postv2/" + directSecondPostRKey

	directNeverStoredNoteID = "https://lemmy.test/comment/9404"
)

// directCommentActivityID is a lemmy.test activity id of kind (create,
// update, delete, undo), distinct per seq.
func directCommentActivityID(kind string, seq int) string {
	return fmt.Sprintf("https://lemmy.test/activities/%s/0c0e0000-0000-4000-8000-%012d", kind, seq)
}

// seedUnacceptedPost records a post of groupDID, with acceptance record
// rkey, whose author's record is stored but whose acceptance event has not
// been applied (state "").
func (w *groupFollowWorld) seedUnacceptedPost(t *testing.T, groupDID, atURI, rkey, cid string) {
	t.Helper()
	ctx := context.Background()
	tx, err := w.h.db.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	require.NoError(t, store.NewAnnounceStates(w.h.db).UpsertTx(ctx, tx, store.AnnounceState{
		GroupDID:       groupDID,
		SubjectURI:     atURI,
		SubjectKind:    store.AnnounceSubjectPost,
		AuthorDID:      directPostAuthorDID,
		AcceptanceRKey: rkey,
		RecordCID:      cid,
	}))
	require.NoError(t, tx.Commit())
}

// commentRecordSnapshot maps each comment record in actorID's repo (none
// while actorID is not minted) to its CID.
func commentRecordSnapshot(t *testing.T, h *harness, actorID string) map[string]string {
	t.Helper()
	out := map[string]string{}
	for _, entry := range commentRecordsOf(t, h, bridgedDIDOf(t, h.db, actorID)) {
		out[entry.Rkey] = entry.CID
	}
	return out
}

// storedInboundCount counts every stored_inbound_activities row.
func storedInboundCount(t *testing.T, h *harness) int {
	t.Helper()
	var n int
	require.NoError(t, h.db.QueryRowContext(context.Background(),
		`SELECT count(*) FROM stored_inbound_activities`).Scan(&n))
	return n
}

// deleteBobComment creates bob's comment and deletes it through his admitted
// Delete, and returns bob and the deleted comment's at-uri.
func deleteBobComment(t *testing.T, w *groupFollowWorld) (*remoteActor, string, map[string]any) {
	t.Helper()
	h := w.h
	bob, bobDID, record := createBobComment(t, w)
	bobDelete := lemmyDeleteNote(directBobDeleteID, groupFollowBobID, directBobNoteID)
	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob, bobDelete))
	h.drain()
	uri := commentATURI(bobDID, record)
	kind, state := announceStateOf(t, h.db, uri)
	require.Equal(t, [2]string{"comment", "deleted"}, [2]string{kind, state}, "setup: bob's Delete is admitted")
	require.Empty(t, commentRecordsOf(t, h, bobDID), "setup: bob's comment is deleted")
	return bob, uri, bobDelete
}

// familyEmoji is one grapheme of seven code points, 25 bytes in UTF-8.
const familyEmoji = "\U0001F468\u200d\U0001F469\u200d\U0001F467\u200d\U0001F466"

// B8: a direct comment delivery breaking a comment rule is refused under its
// own key, and nothing is written: no comment record written or changed, no
// Announce enqueued, no inbound activity stored.
func TestDirectCommentRefusals(t *testing.T) {
	reply := func(seq int, actor, noteID, inReplyTo, markdown string) map[string]any {
		return lemmyCreateNote(directCommentActivityID("create", seq), actor, noteID, inReplyTo, markdown)
	}
	rows := []struct {
		name string
		// arrange prepares the world and returns the signer, the AP id of the
		// author whose comment records must not change, and the delivery.
		arrange func(t *testing.T, w *groupFollowWorld) (*remoteActor, string, map[string]any)
		wantKey string
		// after checks what else the refusal must leave as it was.
		after func(t *testing.T, w *groupFollowWorld)
	}{
		{name: "Create whose attributedTo is not the actor",
			arrange: func(t *testing.T, w *groupFollowWorld) (*remoteActor, string, map[string]any) {
				create := reply(801, groupFollowBobID, "https://lemmy.test/comment/9801", directPostObjectID, "not mine")
				create["object"].(map[string]any)["attributedTo"] = directCarolID
				return lemmyTestUser(w.h, groupFollowBobID, "bob"), directCarolID, create
			},
			wantKey: "attributed_to_mismatch"},
		{name: "Create of a Note on another host",
			arrange: func(t *testing.T, w *groupFollowWorld) (*remoteActor, string, map[string]any) {
				return lemmyTestUser(w.h, groupFollowBobID, "bob"), groupFollowBobID,
					reply(802, groupFollowBobID, "https://evil.test/comment/9802", directPostObjectID, "elsewhere")
			},
			wantKey: "foreign_object_id"},
		{name: "Delete by the author carrying a summary",
			arrange: func(t *testing.T, w *groupFollowWorld) (*remoteActor, string, map[string]any) {
				bob, _, _ := createBobComment(t, w)
				del := lemmyDeleteNote(directCommentActivityID("delete", 803), groupFollowBobID, directBobNoteID)
				del["summary"] = "spam"
				return bob, groupFollowBobID, del
			},
			wantKey: "moderator_delete"},
		{name: "Delete by the author carrying an empty summary",
			arrange: func(t *testing.T, w *groupFollowWorld) (*remoteActor, string, map[string]any) {
				bob, _, _ := createBobComment(t, w)
				del := lemmyDeleteNote(directCommentActivityID("delete", 804), groupFollowBobID, directBobNoteID)
				del["summary"] = ""
				return bob, groupFollowBobID, del
			},
			wantKey: "moderator_delete"},
		{name: "Undo of the author's admitted Delete",
			arrange: func(t *testing.T, w *groupFollowWorld) (*remoteActor, string, map[string]any) {
				bob, _, bobDelete := deleteBobComment(t, w)
				return bob, groupFollowBobID,
					directUndo(directCommentActivityID("undo", 805), groupFollowBobID, bobDelete)
			},
			wantKey: "undo_delete_unsupported",
			after: func(t *testing.T, w *groupFollowWorld) {
				bobDID := bridgedDIDOf(t, w.h.db, groupFollowBobID)
				var uri string
				require.NoError(t, w.h.db.QueryRowContext(context.Background(), `
					SELECT subject_uri FROM group_announce_states
					 WHERE group_did = $1 AND subject_kind = 'comment' AND author_did = $2`,
					groupFollowDID, bobDID).Scan(&uri))
				_, state := announceStateOf(t, w.h.db, uri)
				assert.Equal(t, "deleted", state, "bob's comment's announce state stays deleted")
			}},
		{name: "Create naming the author's deleted Note",
			arrange: func(t *testing.T, w *groupFollowWorld) (*remoteActor, string, map[string]any) {
				bob, _, _ := deleteBobComment(t, w)
				return bob, groupFollowBobID,
					reply(806, groupFollowBobID, directBobNoteID, directPostObjectID, "back again")
			},
			wantKey: "comment_deleted"},
		{name: "Update naming the author's deleted Note",
			arrange: func(t *testing.T, w *groupFollowWorld) (*remoteActor, string, map[string]any) {
				bob, _, _ := deleteBobComment(t, w)
				return bob, groupFollowBobID, lemmyUpdateNote(directCommentActivityID("update", 807),
					groupFollowBobID, directBobNoteID, directPostObjectID, "back again")
			},
			wantKey: "comment_deleted"},
		{name: "Update of a Note never stored that its origin serves",
			arrange: func(t *testing.T, w *groupFollowWorld) (*remoteActor, string, map[string]any) {
				update := lemmyUpdateNote(directCommentActivityID("update", 808),
					groupFollowBobID, directNeverStoredNoteID, directPostObjectID, "from the origin")
				w.h.serveObjectIRI(directNeverStoredNoteID, update["object"].(map[string]any))
				return lemmyTestUser(w.h, groupFollowBobID, "bob"), groupFollowBobID, update
			},
			wantKey: "subject_not_in_group"},
		{name: "Delete of a Note never stored that its origin serves",
			arrange: func(t *testing.T, w *groupFollowWorld) (*remoteActor, string, map[string]any) {
				note := lemmyCreateNote(directCommentActivityID("create", 809),
					groupFollowBobID, directNeverStoredNoteID, directPostObjectID, "from the origin")["object"]
				w.h.serveObjectIRI(directNeverStoredNoteID, note.(map[string]any))
				return lemmyTestUser(w.h, groupFollowBobID, "bob"), groupFollowBobID,
					lemmyDeleteNote(directCommentActivityID("delete", 809), groupFollowBobID, directNeverStoredNoteID)
			},
			wantKey: "subject_not_in_group"},
		{name: "reply to a post announced in another hosted Group",
			arrange: func(t *testing.T, w *groupFollowWorld) (*remoteActor, string, map[string]any) {
				require.Equal(t, directOtherGroupActorID, w.addGroup(t, directOtherGroupDID, "other"))
				w.seedAnnouncedPost(t, directOtherGroupDID, directOtherPostATURI, directOtherPostRKey, directPostCID)
				return lemmyTestUser(w.h, groupFollowBobID, "bob"), groupFollowBobID,
					reply(810, groupFollowBobID, "https://lemmy.test/comment/9810", directOtherPostObjectID, "wrong group")
			},
			wantKey: "subject_not_in_group"},
		{name: "reply to a post never accepted",
			arrange: func(t *testing.T, w *groupFollowWorld) (*remoteActor, string, map[string]any) {
				w.seedUnacceptedPost(t, groupFollowDID, directSecondPostATURI, directSecondPostRKey, directPostCID)
				return lemmyTestUser(w.h, groupFollowBobID, "bob"), groupFollowBobID,
					reply(811, groupFollowBobID, "https://lemmy.test/comment/9811", directSecondPostObjectID, "too early")
			},
			wantKey: "root_not_accepted"},
		{name: "reply to a held post",
			arrange: func(t *testing.T, w *groupFollowWorld) (*remoteActor, string, map[string]any) {
				w.seedPostState(t, groupFollowDID, directSecondPostATURI, directSecondPostRKey, directPostCID, "held")
				return lemmyTestUser(w.h, groupFollowBobID, "bob"), groupFollowBobID,
					reply(812, groupFollowBobID, "https://lemmy.test/comment/9812", directSecondPostObjectID, "held")
			},
			wantKey: "root_held"},
		{name: "reply to a deleted post",
			arrange: func(t *testing.T, w *groupFollowWorld) (*remoteActor, string, map[string]any) {
				w.seedPostState(t, groupFollowDID, directSecondPostATURI, directSecondPostRKey, directPostCID, "announced")
				w.seedPostState(t, groupFollowDID, directSecondPostATURI, directSecondPostRKey, "", "deleted")
				return lemmyTestUser(w.h, groupFollowBobID, "bob"), groupFollowBobID,
					reply(813, groupFollowBobID, "https://lemmy.test/comment/9813", directSecondPostObjectID, "gone")
			},
			wantKey: "root_deleted"},
		{name: "reply to a removed post",
			arrange: func(t *testing.T, w *groupFollowWorld) (*remoteActor, string, map[string]any) {
				w.removeAnnouncedPost(t, directSecondPostATURI)
				return lemmyTestUser(w.h, groupFollowBobID, "bob"), groupFollowBobID,
					reply(828, groupFollowBobID, "https://lemmy.test/comment/9828", directSecondPostObjectID, "removed")
			},
			wantKey: "root_removed"},
		{name: "author under a community ban",
			arrange: func(t *testing.T, w *groupFollowWorld) (*remoteActor, string, map[string]any) {
				bob := lemmyTestUser(w.h, groupFollowBobID, "bob")
				bobDID := repoVoter(t, w.h, groupFollowBobID, "bob")
				require.NoError(t, store.NewHostedCommunityBans(w.h.db).Upsert(context.Background(), store.HostedCommunityBan{
					CommunityDID: groupFollowDID,
					SubjectDID:   bobDID,
					RecordURI:    directBanRecordURI,
					RecordCID:    directBanRecordCID,
					ModeratorDID: directModeratorDID,
				}))
				return bob, groupFollowBobID,
					reply(814, groupFollowBobID, "https://lemmy.test/comment/9814", directPostObjectID, "banned")
			},
			wantKey: "author_community_banned"},
		{name: "author under a standing account takedown label",
			arrange: func(t *testing.T, w *groupFollowWorld) (*remoteActor, string, map[string]any) {
				bob := lemmyTestUser(w.h, groupFollowBobID, "bob")
				bobDID := repoVoter(t, w.h, groupFollowBobID, "bob")
				newLabelCommitterWith(t, w.h).commit(t, bobDID, "!takedown", false)
				return bob, groupFollowBobID,
					reply(815, groupFollowBobID, "https://lemmy.test/comment/9815", directPostObjectID, "taken down")
			},
			wantKey: "author_account_takedown"},
		{name: "content of 10001 graphemes",
			arrange: func(t *testing.T, w *groupFollowWorld) (*remoteActor, string, map[string]any) {
				return lemmyTestUser(w.h, groupFollowBobID, "bob"), groupFollowBobID,
					reply(816, groupFollowBobID, "https://lemmy.test/comment/9816", directPostObjectID, strings.Repeat("a", 10001))
			},
			wantKey: "content_too_long"},
		{name: "content of 4200 graphemes over 100000 bytes",
			arrange: func(t *testing.T, w *groupFollowWorld) (*remoteActor, string, map[string]any) {
				content := strings.Repeat(familyEmoji, 4200) // 105000 bytes
				return lemmyTestUser(w.h, groupFollowBobID, "bob"), groupFollowBobID,
					reply(817, groupFollowBobID, "https://lemmy.test/comment/9817", directPostObjectID, content)
			},
			wantKey: "content_too_long"},
		{name: "record over 1 MiB",
			arrange: func(t *testing.T, w *groupFollowWorld) (*remoteActor, string, map[string]any) {
				content := oversizedRecordPage("a")["source"].(map[string]any)["content"].(string)
				return lemmyTestUser(w.h, groupFollowBobID, "bob"), groupFollowBobID,
					reply(899, groupFollowBobID, "https://lemmy.test/comment/9899", directPostObjectID, content)
			},
			wantKey: "content_too_long"},
		{name: "Update moving the comment to another post",
			arrange: func(t *testing.T, w *groupFollowWorld) (*remoteActor, string, map[string]any) {
				w.seedAnnouncedPost(t, groupFollowDID, directSecondPostATURI, directSecondPostRKey, directPostCID)
				bob, _, _ := createBobComment(t, w)
				return bob, groupFollowBobID, lemmyUpdateNote(directCommentActivityID("update", 818),
					groupFollowBobID, directBobNoteID, directSecondPostObjectID, "moved")
			},
			wantKey: "edit_moves_comment",
			after: func(t *testing.T, w *groupFollowWorld) {
				records := commentRecordsOf(t, w.h, bridgedDIDOf(t, w.h.db, groupFollowBobID))
				require.Len(t, records, 1)
				postRef := map[string]any{
					"uri": "at://did:plc:gfollowauthor0000000000001/social.coves.community.postv2/3mdirectvote1",
					"cid": "bafyreigh2akiscaildcqabsyg3dfr6chu3fgpregiymsck7e7aqa4s52zy",
				}
				assert.Equal(t, postRef, commentRef(t, records[0].Value, "root"), "reply.root unchanged")
				assert.Equal(t, postRef, commentRef(t, records[0].Value, "parent"), "reply.parent unchanged")
				assert.Equal(t, "hello from bob", records[0].Value["content"])
			}},
		{name: "reply to a post first accepted while the Group did not federate",
			arrange: func(t *testing.T, w *groupFollowWorld) (*remoteActor, string, map[string]any) {
				w.seedPostState(t, groupFollowDID, directSecondPostATURI, directSecondPostRKey, directPostCID, "announced")
				_, err := w.h.db.Exec(`UPDATE group_announce_states
					SET unsent_transition = 'create_withheld', last_announced_cid = ''
					WHERE group_did = $1 AND subject_uri = $2`, groupFollowDID, directSecondPostATURI)
				require.NoError(t, err)
				return lemmyTestUser(w.h, groupFollowBobID, "bob"), groupFollowBobID,
					reply(820, groupFollowBobID, "https://lemmy.test/comment/9820", directSecondPostObjectID, "withheld")
			},
			wantKey: "root_not_accepted"},
		{name: "Create addressed to followers only",
			arrange: func(t *testing.T, w *groupFollowWorld) (*remoteActor, string, map[string]any) {
				create := reply(821, groupFollowBobID, "https://lemmy.test/comment/9821", directPostObjectID, "psst")
				followers := []any{groupFollowActorID, groupFollowBobID + "/followers"}
				create["to"], create["cc"] = followers, []any{}
				note := create["object"].(map[string]any)
				note["to"], note["cc"] = followers, []any{}
				return lemmyTestUser(w.h, groupFollowBobID, "bob"), groupFollowBobID, create
			},
			wantKey: "not_public"},
		{name: "excessive spoiler nesting",
			arrange: func(t *testing.T, w *groupFollowWorld) (*remoteActor, string, map[string]any) {
				create := reply(830, groupFollowBobID, "https://lemmy.test/comment/9830", directPostObjectID,
					strings.Repeat("::: spoiler\n", 20000))
				// Keep the 240 KB Markdown source without duplicating it in the HTML.
				create["object"].(map[string]any)["content"] = "<p>summary</p>"
				require.Empty(t, directBodyRefusal([]byte(mustJSON(t, create)), directKindComment))
				return lemmyTestUser(w.h, groupFollowBobID, "bob"), groupFollowBobID, create
			},
			wantKey: "malformed_body",
			after: func(t *testing.T, w *groupFollowWorld) {
				event := queuedEventOf(t, w.h, directCommentActivityID("create", 830))
				assert.Equal(t, 1, event.Attempts)
				assert.NotNil(t, event.ProcessedAt, "the queue must not retry the rejected body")
			}},
		{name: "more spoilers than the facet cap",
			arrange: func(t *testing.T, w *groupFollowWorld) (*remoteActor, string, map[string]any) {
				return lemmyTestUser(w.h, groupFollowBobID, "bob"), groupFollowBobID,
					reply(822, groupFollowBobID, "https://lemmy.test/comment/9822", directPostObjectID, spoilers(201))
			},
			wantKey: "too_many_spoilers"},
		{name: "spoilers over the cap ahead of content over the lexicon's bounds",
			arrange: func(t *testing.T, w *groupFollowWorld) (*remoteActor, string, map[string]any) {
				return lemmyTestUser(w.h, groupFollowBobID, "bob"), groupFollowBobID,
					reply(823, groupFollowBobID, "https://lemmy.test/comment/9823", directPostObjectID,
						spoilers(201)+"\n\n"+strings.Repeat("a", 10001))
			},
			wantKey: "content_too_long"},
		{name: "comment with no text (an attachment-only reply)",
			arrange: func(t *testing.T, w *groupFollowWorld) (*remoteActor, string, map[string]any) {
				create := reply(824, groupFollowBobID, "https://lemmy.test/comment/9824", directPostObjectID, "")
				note := create["object"].(map[string]any)
				note["content"] = ""
				delete(note, "source")
				note["attachment"] = []any{map[string]any{"type": "Image", "url": "https://lemmy.test/pictrs/image/a.png"}}
				return lemmyTestUser(w.h, groupFollowBobID, "bob"), groupFollowBobID, create
			},
			wantKey: "comment_empty"},
		{name: "author whose profile withholds bridging consent",
			arrange: func(t *testing.T, w *groupFollowWorld) (*remoteActor, string, map[string]any) {
				bob := w.h.newRemoteActor(groupFollowBobID, person(groupFollowBobID, "bob", map[string]any{
					"summary":   "<p>#nobridge</p>",
					"endpoints": map[string]any{"sharedInbox": "https://lemmy.test/inbox"},
				}))
				return bob, groupFollowBobID,
					reply(825, groupFollowBobID, "https://lemmy.test/comment/9825", directPostObjectID, "no bridge")
			},
			wantKey: "author_not_bridgeable",
			after: func(t *testing.T, w *groupFollowWorld) {
				assert.Equal(t, "", bridgedDIDOf(t, w.h.db, groupFollowBobID), "bob is never minted")
			}},
		{name: "Note with no published time",
			arrange: func(t *testing.T, w *groupFollowWorld) (*remoteActor, string, map[string]any) {
				create := reply(826, groupFollowBobID, "https://lemmy.test/comment/9826", directPostObjectID, "undated")
				delete(create["object"].(map[string]any), "published")
				return lemmyTestUser(w.h, groupFollowBobID, "bob"), groupFollowBobID, create
			},
			wantKey: "malformed_body"},
		{name: "reply beyond the nesting cap",
			arrange: func(t *testing.T, w *groupFollowWorld) (*remoteActor, string, map[string]any) {
				deepest := w.seedCommentChain(t, 50)
				return lemmyTestUser(w.h, groupFollowBobID, "bob"), groupFollowBobID,
					reply(827, groupFollowBobID, "https://lemmy.test/comment/9827", deepest, "too deep")
			},
			wantKey: "comment_too_deep"},
		{name: "Create to a frozen Group",
			arrange: func(t *testing.T, w *groupFollowWorld) (*remoteActor, string, map[string]any) {
				frozenAt := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
				require.NoError(t, w.hosted.SetFrozen(context.Background(), groupFollowDID, &frozenAt))
				return lemmyTestUser(w.h, groupFollowBobID, "bob"), groupFollowBobID,
					reply(819, groupFollowBobID, "https://lemmy.test/comment/9819", directPostObjectID, "frozen")
			},
			wantKey: "group_not_federating"},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			w := newDirectCommentWorld(t)
			h := w.h
			signer, authorID, activity := row.arrange(t, w)

			recordsBefore := commentRecordSnapshot(t, h, authorID)
			announcesBefore := groupAnnounceCount(t, h.db)
			storedBefore := storedInboundCount(t, h)
			before := directRefusals(t, row.wantKey)
			h.deliverToUserInbox(signer, activity)
			h.drain()

			assert.Equal(t, int64(1), directRefusals(t, row.wantKey)-before, "one %s refusal", row.wantKey)
			assert.Equal(t, recordsBefore, commentRecordSnapshot(t, h, authorID), "no comment record written or changed")
			assert.Equal(t, announcesBefore, groupAnnounceCount(t, h.db), "no Announce enqueued")
			assert.Equal(t, storedBefore, storedInboundCount(t, h), "no inbound activity stored")
			if row.after != nil {
				row.after(t, w)
			}
		})
	}
}

// spoilers is n Lemmy spoiler blocks, each its own facet range.
func spoilers(n int) string {
	blocks := make([]string, n)
	for i := range blocks {
		blocks[i] = fmt.Sprintf("::: spoiler s%d\nhidden %d\n:::", i, i)
	}
	return strings.Join(blocks, "\n\n")
}

// seedCommentChain records n native comments of the Group, peers sent, each
// replying to the one before under the Group's announced post, and returns
// the deepest one's object id: a reply to it is n+1 deep.
func (w *groupFollowWorld) seedCommentChain(t *testing.T, n int) string {
	t.Helper()
	ctx := context.Background()
	announcedAt := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	root := map[string]any{"uri": directPostATURI, "cid": directPostCID}
	parent := root
	tx, err := w.h.db.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	var uri string
	for i := 0; i < n; i++ {
		uri = fmt.Sprintf("at://%s/social.coves.community.comment/3mchain%06d", directPostAuthorDID, i)
		record, err := json.Marshal(map[string]any{"reply": map[string]any{"root": root, "parent": parent}})
		require.NoError(t, err)
		require.NoError(t, store.NewAnnounceStates(w.h.db).UpsertTx(ctx, tx, store.AnnounceState{
			GroupDID:         groupFollowDID,
			SubjectURI:       uri,
			SubjectKind:      store.AnnounceSubjectComment,
			AuthorDID:        directPostAuthorDID,
			State:            "announced",
			Record:           record,
			RecordCID:        directPostCID,
			AcceptedCID:      directPostCID,
			LastAnnouncedCID: directPostCID,
			AnnounceSeq:      1,
			AnnouncedAt:      &announcedAt,
		}))
		parent = map[string]any{"uri": uri, "cid": directPostCID}
	}
	require.NoError(t, tx.Commit())
	return "https://coves.test/ap/object/" + uri[len("at://"):]
}
