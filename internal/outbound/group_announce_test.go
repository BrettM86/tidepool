package outbound

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/consume"
)

// Chunk 06 (native community federation): a native post accepted into a
// Coves-hosted community reaches the Group's followers as the Group's
// Announce of the author's Create{Page}. The Group signs the outer Announce;
// the inner Create and its Page stay attributed to the author's persona.

const (
	announceUserOrigin   = "https://tidepool.test"
	announceGroupDID     = "did:plc:grouphosted0000000000001"
	announceGroupActorID = "https://tidepool.test/ap/actor/did:plc:grouphosted0000000000001"
	announceAuthorID     = "https://tidepool.test/ap/actor/did:plc:authornative000000000001"
	announcePostATURI    = "at://did:plc:authornative000000000001/social.coves.community.postv2/3mapost00000aa"
	announcePageID       = "https://tidepool.test/ap/object/did:plc:authornative000000000001/social.coves.community.postv2/3mapost00000aa"
	announceCreateID     = "https://tidepool.test/ap/activity/0f1e2d3c4b5a69788796a5b4c3d2e1f00f1e2d3c4b5a69788796a5b4c3d2e1f0"
	announceID           = "https://tidepool.test/ap/activity/a1b2c3d4e5f60718293a4b5c6d7e8f90a1b2c3d4e5f60718293a4b5c6d7e8f90"
	announceTitle        = "A native post in a hosted community"
)

// acceptedNativePostIntent is the post intent for a native post accepted into
// the hosted Group: CommunityAPID is the Group actor id.
func acceptedNativePostIntent(t *testing.T) consume.PostIntent {
	t.Helper()
	return consume.PostIntent{
		Op:            "create",
		ATURI:         announcePostATURI,
		ID:            announceCreateID,
		CommunityAPID: announceGroupActorID,
		CommunityDID:  announceGroupDID,
		Snapshot: postSnapshotAt(t, announcePostATURI, announceGroupActorID, map[string]any{
			"$type":     "social.coves.community.postv2",
			"community": announceGroupDID,
			"title":     announceTitle,
			"content":   "posted from Coves into a Coves-hosted community",
			"createdAt": "2026-12-01T09:30:00.000Z",
		}),
	}
}

// groupAnnounceCreate renders the Announce{Create{Page}} and decodes it.
func groupAnnounceCreate(t *testing.T) (*TranslatedActivity, map[string]any) {
	t.Helper()
	tr := NewTranslator(announceUserOrigin, "")
	out, err := tr.GroupAnnounce(announceGroupActorID, announceAuthorID, announceID, acceptedNativePostIntent(t))
	require.NoError(t, err)
	require.NotNil(t, out, "GroupAnnounce must render an Announce for an accepted native post")
	var activity map[string]any
	require.NoError(t, json.Unmarshal(out.Payload, &activity), "the payload must be valid activity JSON")
	return out, activity
}

func TestTranslator_GroupAnnounceCreatePage(t *testing.T) {
	out, activity := groupAnnounceCreate(t)

	assert.Equal(t, "Announce", out.Kind, "the row kind is the outer Announce")
	assert.Equal(t, "Create", out.InnerKind, "the inner activity kind travels on the row")
	assert.Equal(t, announceID, out.ActivityID, "the activity id is the Announce id")

	assert.Equal(t, "Announce", activity["type"])
	assert.Equal(t, announceGroupActorID, activity["actor"], "the Group signs and sends the Announce")
	assert.Equal(t, announceID, activity["id"])

	create := mustMap(t, activity["object"], "Announce.object")
	assert.Equal(t, "Create", create["type"])
	assert.Equal(t, announceCreateID, create["id"], "the inner Create keeps the post intent's id")
	assert.Equal(t, announceAuthorID, create["actor"], "the inner Create is the author's, not the Group's")

	page := mustMap(t, create["object"], "Create.object")
	assert.Equal(t, "Page", page["type"])
	assert.Equal(t, announcePageID, page["id"])
	assert.Equal(t, announceTitle, page["name"])
	attributedTo, isString := page["attributedTo"].(string)
	assert.True(t, isString, "attributedTo must be a single string")
	assert.Equal(t, announceAuthorID, attributedTo, "the Page stays attributed to the author persona")
	assert.Equal(t, announceGroupActorID, page["audience"], "audience is the Group")
	assert.Contains(t, mustStringSet(t, page["to"], "Page.to"), announceGroupActorID,
		"the Page carries the Group in `to`")
}

// announceFieldKind is the JSON kind a peer needs an Announce field to have.
type announceFieldKind string

const (
	announceKindString announceFieldKind = "string"
	announceKindObject announceFieldKind = "object"
	announceKindArray  announceFieldKind = "array"
	// announceKindReference is an object reference: an id string, or an
	// object with a string id (Lemmy's IdOrNestedObject, Mbin's Delete
	// object, DeleteHandler.php:60).
	announceKindReference announceFieldKind = "reference"
)

// announceRequiredField names one field a peer requires to accept a Group's
// Announce{Create{Page}}. path is dot-separated for nested fields.
type announceRequiredField struct {
	path string
	kind announceFieldKind
}

// Required fields per peer, read from upstream source (each fixture dir's
// MANIFEST.md names the upstream checkout and commit). Optional fields are
// not listed: only what makes the peer reject or drop the announced Page is.
// build renders Tidepool's own Announce of the same shape as the fixture.
// base, when set, is the key of Tidepool's document the fields are checked
// under (a peer that sends the inner activity bare is compared with
// Tidepool's inner activity).
var announceRequiredFields = map[string]struct {
	fixture string
	build   func(t *testing.T) map[string]any
	base    string
	fields  []announceRequiredField
}{
	// Lemmy 1.0.0-beta.3 (`~/Code/lemmy-1.0`, commit dff7956):
	// crates/apub/activities/src/protocol/community/announce.rs:14-24
	// `AnnounceActivity` (actor, to, object, cc, type, id; to/cc have no
	// serde default); :29-34 `RawAnnouncableActivities` (id, actor);
	// crates/apub/activities/src/protocol/create_or_update/page.rs:19-30
	// `CreateOrUpdatePage` (actor, to, object, cc, type, id);
	// crates/apub/objects/src/protocol/page.rs:48-81 `Page` (type, id,
	// attributedTo; `to` is how the community is found, :219-237);
	// crates/apub/objects/src/objects/post.rs:228-248 rejects a Page without
	// name or content.
	"lemmy-1.0.0-beta.3/create-page": {
		fixture: filepath.Join("..", "ap", "testdata", "lemmy-1.0.0-beta.3", "in_announce_create_page.json"),
		build:   announcedPage,
		fields: []announceRequiredField{
			{path: "type", kind: announceKindString},
			{path: "id", kind: announceKindString},
			{path: "actor", kind: announceKindString},
			{path: "to", kind: announceKindArray},
			{path: "cc", kind: announceKindArray},
			{path: "object", kind: announceKindObject},
			{path: "object.type", kind: announceKindString},
			{path: "object.id", kind: announceKindString},
			{path: "object.actor", kind: announceKindString},
			{path: "object.to", kind: announceKindArray},
			{path: "object.cc", kind: announceKindArray},
			{path: "object.object", kind: announceKindObject},
			{path: "object.object.type", kind: announceKindString},
			{path: "object.object.id", kind: announceKindString},
			{path: "object.object.attributedTo", kind: announceKindString},
			{path: "object.object.to", kind: announceKindArray},
			{path: "object.object.name", kind: announceKindString},
		},
	},
	// Mbin 1.11.0 (`~/Code/mbin`, tag v1.11.0):
	// src/MessageHandler/ActivityPub/Inbox/AnnounceHandler.php:54-59 reads
	// `type`, `object` and `actor` unguarded;
	// src/MessageHandler/ActivityPub/Inbox/ActivityHandler.php:169-194 unwraps
	// the announced `object` and dispatches on its `type` ('Create') with its
	// `object`; src/MessageHandler/ActivityPub/Inbox/CreateHandler.php:81-91
	// branches on the object's `type` (Page); src/Service/ActivityPub/Page.php
	// reads `id` (:52), `attributedTo` (:56), `to` (:76), `cc` (:80), `name`
	// (:91) and `published` (:102) unguarded.
	// Lemmy 1.0.0-beta.3 (`~/Code/lemmy-1.0`, commit dff7956), Announce as
	// above; crates/apub/activities/src/protocol/create_or_update/note.rs:21-34
	// `CreateOrUpdateNote` (actor, to, object, cc, type, id);
	// crates/apub/objects/src/protocol/note.rs:34-44 `Note` (type, id,
	// attributedTo, to, content, inReplyTo; cc has a serde default).
	"lemmy-1.0.0-beta.3/create-note": {
		fixture: filepath.Join("..", "ap", "testdata", "lemmy-1.0.0-beta.3", "in_announce_create_note.json"),
		build:   announcedNote,
		fields: []announceRequiredField{
			{path: "type", kind: announceKindString},
			{path: "id", kind: announceKindString},
			{path: "actor", kind: announceKindString},
			{path: "to", kind: announceKindArray},
			{path: "cc", kind: announceKindArray},
			{path: "object", kind: announceKindObject},
			{path: "object.type", kind: announceKindString},
			{path: "object.id", kind: announceKindString},
			{path: "object.actor", kind: announceKindString},
			{path: "object.to", kind: announceKindArray},
			{path: "object.cc", kind: announceKindArray},
			{path: "object.object", kind: announceKindObject},
			{path: "object.object.type", kind: announceKindString},
			{path: "object.object.id", kind: announceKindString},
			{path: "object.object.attributedTo", kind: announceKindString},
			{path: "object.object.to", kind: announceKindArray},
			{path: "object.object.content", kind: announceKindString},
			{path: "object.object.inReplyTo", kind: announceKindString},
		},
	},
	// Lemmy 1.0.0-beta.3 (`~/Code/lemmy-1.0`, commit dff7956), Announce as
	// above; crates/apub/activities/src/protocol/voting/vote.rs:19-26 `Vote`
	// (actor, object, type, id; audience optional).
	"lemmy-1.0.0-beta.3/like": {
		fixture: filepath.Join("..", "ap", "testdata", "lemmy-1.0.0-beta.3", "in_announce_like_note.json"),
		build:   announcedLike,
		fields: []announceRequiredField{
			{path: "type", kind: announceKindString},
			{path: "id", kind: announceKindString},
			{path: "actor", kind: announceKindString},
			{path: "to", kind: announceKindArray},
			{path: "cc", kind: announceKindArray},
			{path: "object", kind: announceKindObject},
			{path: "object.type", kind: announceKindString},
			{path: "object.id", kind: announceKindString},
			{path: "object.actor", kind: announceKindString},
			{path: "object.object", kind: announceKindString},
		},
	},
	"mbin-1.11.0/create-entry": {
		fixture: filepath.Join("..", "ap", "testdata", "mbin-1.11.0", "in_announce_create_entry.json"),
		build:   announcedPage,
		fields: []announceRequiredField{
			{path: "type", kind: announceKindString},
			{path: "actor", kind: announceKindString},
			{path: "object", kind: announceKindObject},
			{path: "object.type", kind: announceKindString},
			{path: "object.object", kind: announceKindObject},
			{path: "object.object.type", kind: announceKindString},
			{path: "object.object.id", kind: announceKindString},
			{path: "object.object.attributedTo", kind: announceKindString},
			{path: "object.object.to", kind: announceKindArray},
			{path: "object.object.cc", kind: announceKindArray},
			{path: "object.object.name", kind: announceKindString},
			{path: "object.object.published", kind: announceKindString},
		},
	},
	// Chunk 14: a community removal and its restore.
	// Lemmy 1.0.0-beta.3 (`~/Code/lemmy-1.0`, commit dff7956), Announce as
	// above; crates/apub/activities/src/protocol/deletion/delete.rs:28-53
	// `Delete` (actor, to, object as IdOrNestedObject, type, id; cc has a
	// serde default; a `summary` makes it a moderator remove, :42-44).
	"lemmy-1.0.0-beta.3/remove-post": {
		fixture: filepath.Join("..", "ap", "testdata", "lemmy-1.0.0-beta.3", "in_announce_remove_post_with_replies.json"),
		build:   announcedRemoval(announcePageID),
		fields:  announceRemovalFields,
	},
	"lemmy-1.0.0-beta.3/remove-note": {
		fixture: filepath.Join("..", "ap", "testdata", "lemmy-1.0.0-beta.3", "in_announce_remove_note.json"),
		build:   announcedRemoval(announceNoteID),
		fields:  announceRemovalFields,
	},
	// crates/apub/activities/src/protocol/deletion/undo_delete.rs:22-34
	// `UndoDelete` (actor, to, object as IdOrNestedObject<Delete>, type, id;
	// cc has a serde default); the embedded Delete as above.
	"lemmy-1.0.0-beta.3/undo-remove": {
		fixture: filepath.Join("..", "ap", "testdata", "lemmy-1.0.0-beta.3", "in_announce_undo_remove_note_with_replies.json"),
		build:   announcedRestore,
		fields: []announceRequiredField{
			{path: "type", kind: announceKindString},
			{path: "id", kind: announceKindString},
			{path: "actor", kind: announceKindString},
			{path: "to", kind: announceKindArray},
			{path: "cc", kind: announceKindArray},
			{path: "object", kind: announceKindObject},
			{path: "object.type", kind: announceKindString},
			{path: "object.id", kind: announceKindString},
			{path: "object.actor", kind: announceKindString},
			{path: "object.to", kind: announceKindArray},
			{path: "object.object", kind: announceKindObject},
			{path: "object.object.type", kind: announceKindString},
			{path: "object.object.id", kind: announceKindString},
			{path: "object.object.actor", kind: announceKindString},
			{path: "object.object.to", kind: announceKindArray},
			{path: "object.object.object", kind: announceKindReference},
			{path: "object.object.summary", kind: announceKindString},
		},
	},
	// Mbin 1.11.0 (`~/Code/mbin`, tag v1.11.0): a moderator Delete is sent
	// bare (DeleteWrapper.php:98-111), so it is compared with Tidepool's inner
	// Delete. Inbound, ActivityHandler.php:164-187 unwraps a magazine's
	// Announce and :191-216 dispatches on the inner `type`;
	// src/MessageHandler/ActivityPub/Inbox/DeleteHandler.php reads `actor`
	// (:58) and `object` as an id string or an object's `id` (:60). Mbin has
	// no Undo{Delete}: the Mbin Undo check is not applicable (MANIFEST.md,
	// "Undo{Delete}").
	"mbin-1.11.0/delete-by-moderator": {
		fixture: filepath.Join("..", "ap", "testdata", "mbin-1.11.0", "in_delete_entry_by_moderator.json"),
		build:   announcedRemoval(announcePageID),
		base:    "object",
		fields: []announceRequiredField{
			{path: "type", kind: announceKindString},
			{path: "actor", kind: announceKindString},
			{path: "object", kind: announceKindReference},
		},
	},
	// Chunk 15: a community ban, its lifting, and a moderators roster change.
	// The Block carries no summary: Coves keeps a ban reason private to the
	// banned account.
	// Lemmy 1.0.0-beta.3 (`~/Code/lemmy-1.0`, commit dff7956), Announce as
	// above; crates/apub/activities/src/protocol/block/block_user.rs:20-42
	// `BlockUser` (actor, to, object, cc, target, type, id; cc has no serde
	// default). removeData, summary, endTime and audience are Options
	// (:37-41) and not required; endTime is the ban's expiry
	// (crates/apub/activities/src/block/block_user.rs:135), checked by value
	// in TestGroupAnnounce_BanAndRosterValues.
	"lemmy-1.0.0-beta.3/block-user": {
		fixture: filepath.Join("..", "ap", "testdata", "lemmy-1.0.0-beta.3", "in_announce_block_user.json"),
		build:   announcedBlock(nil),
		fields:  announceBlockFields,
	},
	"lemmy-1.0.0-beta.3/block-user-endtime": {
		fixture: filepath.Join("..", "ap", "testdata", "lemmy-1.0.0-beta.3", "in_announce_block_user_endtime_only.json"),
		build:   announcedBlock(&announceBanEndTime),
		fields: append(append([]announceRequiredField{}, announceBlockFields...),
			announceRequiredField{path: "object.endTime", kind: announceKindString}),
	},
	// crates/apub/activities/src/protocol/block/undo_block_user.rs:80-98
	// `UndoBlockUser` (actor, to, object as IdOrNestedObject<BlockUser>, cc,
	// type, id; audience and restoreData optional). The Block is embedded,
	// not referenced: crates/apub/activities/src/block/undo_block_user.rs:95-98
	// reads its actor (matched against the Undo's) and verifies it, and
	// Tidepool serves no activity document to dereference.
	"lemmy-1.0.0-beta.3/undo-block-user": {
		fixture: filepath.Join("..", "ap", "testdata", "lemmy-1.0.0-beta.3", "in_announce_undo_block_user.json"),
		build:   announcedUnblock,
		fields: []announceRequiredField{
			{path: "type", kind: announceKindString},
			{path: "id", kind: announceKindString},
			{path: "actor", kind: announceKindString},
			{path: "to", kind: announceKindArray},
			{path: "cc", kind: announceKindArray},
			{path: "object", kind: announceKindObject},
			{path: "object.type", kind: announceKindString},
			{path: "object.id", kind: announceKindString},
			{path: "object.actor", kind: announceKindString},
			{path: "object.to", kind: announceKindArray},
			{path: "object.cc", kind: announceKindArray},
			{path: "object.object", kind: announceKindObject},
			{path: "object.object.type", kind: announceKindString},
			{path: "object.object.id", kind: announceKindString},
			{path: "object.object.actor", kind: announceKindString},
			{path: "object.object.to", kind: announceKindArray},
			{path: "object.object.cc", kind: announceKindArray},
			{path: "object.object.object", kind: announceKindString},
			{path: "object.object.target", kind: announceKindString},
		},
	},
	// crates/apub/activities/src/protocol/community/collection_add.rs:17-31
	// `CollectionAdd` and collection_remove.rs:59-73 `CollectionRemove`
	// (actor, to, object, target, cc, type, id; audience optional). The
	// target is the moderators collection URL
	// (crates/apub/activities/src/community/collection_add.rs:52,117).
	"lemmy-1.0.0-beta.3/add-mod": {
		fixture: filepath.Join("..", "ap", "testdata", "lemmy-1.0.0-beta.3", "in_announce_add_mod.json"),
		build:   announcedRosterChange(GroupAnnounceAddModerator, "GroupAnnounceAddModerator"),
		fields:  announceRosterFields,
	},
	"lemmy-1.0.0-beta.3/remove-mod": {
		fixture: filepath.Join("..", "ap", "testdata", "lemmy-1.0.0-beta.3", "in_announce_remove_mod.json"),
		build:   announcedRosterChange(GroupAnnounceRemoveModerator, "GroupAnnounceRemoveModerator"),
		fields:  announceRosterFields,
	},
	// Mbin 1.11.0 (`~/Code/mbin`, tag v1.11.0): a magazine ban, its Undo and
	// a moderator Add/Remove are sent bare (MANIFEST.md rows for these
	// fixtures), so they are compared with Tidepool's inner activity.
	// ActivityHandler.php:164-187 unwraps a magazine's Announce and :191-243
	// dispatches on the inner `type`;
	// src/MessageHandler/ActivityPub/Inbox/BlockHandler.php:59-61 requires
	// id, actor and object of the activity, :72-74 id, actor, object and
	// target of the Block, and reads object (:81) and target (:90) as actor
	// ids. summary (:100) and expires (:102) are optional to accept the
	// Block, but Mbin reads the ban's expiry only from `expires`, not
	// `endTime` (:102-103): an expiring ban without it is kept as permanent,
	// so the expiring row requires it.
	"mbin-1.11.0/block-user": {
		fixture: filepath.Join("..", "ap", "testdata", "mbin-1.11.0", "in_block_user_magazine_ban.json"),
		build:   announcedBlock(nil),
		base:    "object",
		fields: []announceRequiredField{
			{path: "type", kind: announceKindString},
			{path: "id", kind: announceKindString},
			{path: "actor", kind: announceKindString},
			{path: "object", kind: announceKindString},
			{path: "target", kind: announceKindString},
		},
	},
	// in_block_user_magazine_ban_expires.json is a synthetic variant with an
	// expiry (MANIFEST.md).
	"mbin-1.11.0/block-user-expires": {
		fixture: filepath.Join("..", "ap", "testdata", "mbin-1.11.0", "in_block_user_magazine_ban_expires.json"),
		build:   announcedBlock(&announceBanEndTime),
		base:    "object",
		fields: []announceRequiredField{
			{path: "type", kind: announceKindString},
			{path: "id", kind: announceKindString},
			{path: "actor", kind: announceKindString},
			{path: "object", kind: announceKindString},
			{path: "target", kind: announceKindString},
			{path: "expires", kind: announceKindString},
		},
	},
	// ActivityHandler.php:246-274 (`handleUndo`) dispatches an Undo to the
	// BlockHandler only when its `object` is an object with `type` Block (a
	// string object falls to the Undo's own type and is dropped);
	// BlockHandler.php:66 takes that embedded Block, checked as above.
	"mbin-1.11.0/undo-block-user": {
		fixture: filepath.Join("..", "ap", "testdata", "mbin-1.11.0", "in_undo_block_user_magazine_ban.json"),
		build:   announcedUnblock,
		base:    "object",
		fields: []announceRequiredField{
			{path: "type", kind: announceKindString},
			{path: "id", kind: announceKindString},
			{path: "actor", kind: announceKindString},
			{path: "object", kind: announceKindObject},
			{path: "object.type", kind: announceKindString},
			{path: "object.id", kind: announceKindString},
			{path: "object.actor", kind: announceKindString},
			{path: "object.object", kind: announceKindString},
			{path: "object.target", kind: announceKindString},
		},
	},
	// src/MessageHandler/ActivityPub/Inbox/AddHandler.php:63-66 and
	// RemoveHandler.php:59-62 read actor, target (matched to the magazine's
	// moderators URL) and object (an actor id, AddHandler.php:84).
	"mbin-1.11.0/add-moderator": {
		fixture: filepath.Join("..", "ap", "testdata", "mbin-1.11.0", "in_add_moderator.json"),
		build:   announcedRosterChange(GroupAnnounceAddModerator, "GroupAnnounceAddModerator"),
		base:    "object",
		fields:  announceMbinRosterFields,
	},
	"mbin-1.11.0/remove-moderator": {
		fixture: filepath.Join("..", "ap", "testdata", "mbin-1.11.0", "in_remove_moderator.json"),
		build:   announcedRosterChange(GroupAnnounceRemoveModerator, "GroupAnnounceRemoveModerator"),
		base:    "object",
		fields:  announceMbinRosterFields,
	},
}

// announceBlockFields are the fields Lemmy 1.0 requires of a Group's
// Announce of a moderator's Block of a user.
var announceBlockFields = []announceRequiredField{
	{path: "type", kind: announceKindString},
	{path: "id", kind: announceKindString},
	{path: "actor", kind: announceKindString},
	{path: "to", kind: announceKindArray},
	{path: "cc", kind: announceKindArray},
	{path: "object", kind: announceKindObject},
	{path: "object.type", kind: announceKindString},
	{path: "object.id", kind: announceKindString},
	{path: "object.actor", kind: announceKindString},
	{path: "object.to", kind: announceKindArray},
	{path: "object.cc", kind: announceKindArray},
	{path: "object.object", kind: announceKindString},
	{path: "object.target", kind: announceKindString},
}

// announceRosterFields are the fields Lemmy 1.0 requires of a Group's
// Announce of an Add or Remove on its moderators collection.
var announceRosterFields = []announceRequiredField{
	{path: "type", kind: announceKindString},
	{path: "id", kind: announceKindString},
	{path: "actor", kind: announceKindString},
	{path: "to", kind: announceKindArray},
	{path: "cc", kind: announceKindArray},
	{path: "object", kind: announceKindObject},
	{path: "object.type", kind: announceKindString},
	{path: "object.id", kind: announceKindString},
	{path: "object.actor", kind: announceKindString},
	{path: "object.to", kind: announceKindArray},
	{path: "object.cc", kind: announceKindArray},
	{path: "object.object", kind: announceKindString},
	{path: "object.target", kind: announceKindString},
}

// announceMbinRosterFields are the fields Mbin 1.11.0 requires of a bare
// Add or Remove on a magazine's moderators collection.
var announceMbinRosterFields = []announceRequiredField{
	{path: "type", kind: announceKindString},
	{path: "actor", kind: announceKindString},
	{path: "object", kind: announceKindString},
	{path: "target", kind: announceKindString},
}

// announceRemovalFields are the fields Lemmy 1.0 requires of a Group's
// Announce of a moderator Delete.
var announceRemovalFields = []announceRequiredField{
	{path: "type", kind: announceKindString},
	{path: "id", kind: announceKindString},
	{path: "actor", kind: announceKindString},
	{path: "to", kind: announceKindArray},
	{path: "cc", kind: announceKindArray},
	{path: "object", kind: announceKindObject},
	{path: "object.type", kind: announceKindString},
	{path: "object.id", kind: announceKindString},
	{path: "object.actor", kind: announceKindString},
	{path: "object.to", kind: announceKindArray},
	{path: "object.object", kind: announceKindReference},
	{path: "object.summary", kind: announceKindString},
}

// announcedPage, announcedNote and announcedLike are Tidepool's own
// Announce{Create{Page}}, Announce{Create{Note}} and Announce{Like}.
func announcedPage(t *testing.T) map[string]any {
	_, built := groupAnnounceCreate(t)
	return built
}

func announcedNote(t *testing.T) map[string]any {
	_, built := buildGroupAnnounce(t, announceCommenterID, announcedCommentIntent(t, "create", announceCommentCreateID))
	return built
}

func announcedLike(t *testing.T) map[string]any {
	_, built := buildGroupAnnounce(t, announceVoterID, consume.VoteIntent{Op: "create", VoteATURI: announceVoteATURI,
		SubjectAPID: announcePageID, Direction: "up", ID: announceLikeID, CommunityAPID: announceGroupActorID})
	return built
}

// announceKindFor is announceKindAt, except that a reference field reports
// announceKindReference when the value is an id string or an object with a
// string id.
func announceKindFor(doc map[string]any, field announceRequiredField) announceFieldKind {
	kind := announceKindAt(doc, field.path)
	if field.kind == announceKindReference && (kind == announceKindString ||
		(kind == announceKindObject && announceKindAt(doc, field.path+".id") == announceKindString)) {
		return announceKindReference
	}
	return kind
}

// announceKindAt returns the JSON kind of the value at a dot-separated path,
// or "" when the path is absent or null. (Same shape as personas' jsonKindAt,
// which lives in that package's tests and cannot be imported here.)
func announceKindAt(doc map[string]any, path string) announceFieldKind {
	var value any = doc
	for _, part := range strings.Split(path, ".") {
		object, ok := value.(map[string]any)
		if !ok {
			return ""
		}
		value, ok = object[part]
		if !ok {
			return ""
		}
	}
	switch value.(type) {
	case string:
		return announceKindString
	case map[string]any:
		return announceKindObject
	case []any:
		return announceKindArray
	default:
		return ""
	}
}

// TestGroupAnnounce_PeerRequiredFields: Tidepool's Announce{Create{Page}} has
// every field each peer requires, with the JSON kind the peer reads. Each
// peer's own announced-Page fixture is checked against its table first.
func TestGroupAnnounce_PeerRequiredFields(t *testing.T) {
	for peer, table := range announceRequiredFields {
		t.Run(peer+"/fixture", func(t *testing.T) {
			raw, err := os.ReadFile(table.fixture)
			require.NoError(t, err)
			var fixture map[string]any
			require.NoError(t, json.Unmarshal(raw, &fixture))
			for _, field := range table.fields {
				assert.Equal(t, field.kind, announceKindFor(fixture, field),
					"oracle: %s's own announced Page must have %s as %s", peer, field.path, field.kind)
			}
		})
		t.Run(peer+"/tidepool", func(t *testing.T) {
			built := table.build(t)
			if table.base != "" {
				built = mustMap(t, built[table.base], table.base)
			}
			for _, field := range table.fields {
				assert.Equal(t, field.kind, announceKindFor(built, field),
					"%s requires %s as %s", peer, field.path, field.kind)
			}
		})
	}
}

// Chunk 07: a native comment on, or a native vote on, an announced subject in
// a hosted Group reaches its followers as the Group's Announce of the
// commenter's Create/Update{Note}/Delete or the voter's Like/Dislike/Undo.
const (
	announceCommenterID  = "https://tidepool.test/ap/actor/did:plc:commenternative000000001"
	announceCommentATURI = "at://did:plc:commenternative000000001/social.coves.community.comment/3macomment00aa"
	announceNoteID       = "https://tidepool.test/ap/object/did:plc:commenternative000000001/social.coves.community.comment/3macomment00aa"
	announceVoterID      = "https://tidepool.test/ap/actor/did:plc:voternative0000000000001"
	announceVoteATURI    = "at://did:plc:voternative0000000000001/social.coves.community.vote/3mavote000000aa"
	announceGroupFollows = "https://tidepool.test/ap/actor/did:plc:grouphosted0000000000001/followers"
	announcePublic       = "https://www.w3.org/ns/activitystreams#Public"

	announceCommentCreateID = "https://tidepool.test/ap/activity/1111111111111111111111111111111111111111111111111111111111111111"
	announceCommentUpdateID = "https://tidepool.test/ap/activity/2222222222222222222222222222222222222222222222222222222222222222"
	announceCommentDeleteID = "https://tidepool.test/ap/activity/3333333333333333333333333333333333333333333333333333333333333333"
	announceLikeID          = "https://tidepool.test/ap/activity/4444444444444444444444444444444444444444444444444444444444444444"
	announceDislikeID       = "https://tidepool.test/ap/activity/5555555555555555555555555555555555555555555555555555555555555555"
	announceUndoID          = "https://tidepool.test/ap/activity/6666666666666666666666666666666666666666666666666666666666666666"
	announceOuterID         = "https://tidepool.test/ap/activity/7777777777777777777777777777777777777777777777777777777777777777"
)

// announcedCommentIntent is a native comment replying to the announced Page
// in the hosted Group.
func announcedCommentIntent(t *testing.T, op, id string) consume.CommentIntent {
	t.Helper()
	return consume.CommentIntent{
		Op:            op,
		ATURI:         announceCommentATURI,
		ID:            id,
		CommunityAPID: announceGroupActorID,
		CommunityDID:  announceGroupDID,
		ParentAPID:    announcePageID,
		Snapshot: commentSnapshotAt(t, announceCommentATURI, announcePostATURI, announcePageID,
			announceGroupActorID, "a native reply in a hosted community"),
	}
}

// buildGroupAnnounce renders an Announce of intent by actorID from the Group
// and decodes it.
func buildGroupAnnounce(t *testing.T, actorID string, intent consume.Intent) (*TranslatedActivity, map[string]any) {
	t.Helper()
	tr := NewTranslator(announceUserOrigin, "")
	out, err := tr.GroupAnnounce(announceGroupActorID, actorID, announceOuterID, intent)
	require.NoError(t, err)
	require.NotNil(t, out, "GroupAnnounce must render an Announce for %T", intent)
	var activity map[string]any
	require.NoError(t, json.Unmarshal(out.Payload, &activity), "the payload must be valid activity JSON")
	return out, activity
}

func TestTranslator_GroupAnnounceCommentsAndVotes(t *testing.T) {
	cases := []struct {
		name      string
		actorID   string
		intent    func(t *testing.T) consume.Intent
		innerID   string
		innerKind string
		check     func(t *testing.T, inner map[string]any)
	}{
		{
			name:    "comment create",
			actorID: announceCommenterID,
			intent: func(t *testing.T) consume.Intent {
				return announcedCommentIntent(t, "create", announceCommentCreateID)
			},
			innerID:   announceCommentCreateID,
			innerKind: "Create",
			check:     checkAnnouncedNote,
		},
		{
			name:    "comment update",
			actorID: announceCommenterID,
			intent: func(t *testing.T) consume.Intent {
				return announcedCommentIntent(t, "update", announceCommentUpdateID)
			},
			innerID:   announceCommentUpdateID,
			innerKind: "Update",
			check:     checkAnnouncedNote,
		},
		{
			name:    "comment delete",
			actorID: announceCommenterID,
			intent: func(t *testing.T) consume.Intent {
				return announcedCommentIntent(t, "delete", announceCommentDeleteID)
			},
			innerID:   announceCommentDeleteID,
			innerKind: "Delete",
			check: func(t *testing.T, inner map[string]any) {
				assert.Equal(t, announceNoteID, inner["object"], "the Delete names the Note id")
			},
		},
		{
			name:    "upvote create",
			actorID: announceVoterID,
			intent: func(t *testing.T) consume.Intent {
				return consume.VoteIntent{Op: "create", VoteATURI: announceVoteATURI, SubjectAPID: announcePageID,
					Direction: "up", ID: announceLikeID, CommunityAPID: announceGroupActorID}
			},
			innerID:   announceLikeID,
			innerKind: "Like",
			check: func(t *testing.T, inner map[string]any) {
				assert.Equal(t, announcePageID, inner["object"], "the Like names the voted Page")
				assert.Equal(t, announceGroupActorID, inner["audience"], "audience is the Group")
			},
		},
		{
			name:    "downvote create",
			actorID: announceVoterID,
			intent: func(t *testing.T) consume.Intent {
				return consume.VoteIntent{Op: "create", VoteATURI: announceVoteATURI, SubjectAPID: announceNoteID,
					Direction: "down", ID: announceDislikeID, CommunityAPID: announceGroupActorID}
			},
			innerID:   announceDislikeID,
			innerKind: "Dislike",
			check: func(t *testing.T, inner map[string]any) {
				assert.Equal(t, announceNoteID, inner["object"], "the Dislike names the voted Note")
				assert.Equal(t, announceGroupActorID, inner["audience"], "audience is the Group")
			},
		},
		{
			name:    "undo of an upvote",
			actorID: announceVoterID,
			intent: func(t *testing.T) consume.Intent {
				return consume.VoteIntent{Op: "undo", VoteATURI: announceVoteATURI, SubjectAPID: announcePageID,
					Direction: "up", ID: announceUndoID, InnerActivityID: announceLikeID,
					CommunityAPID: announceGroupActorID}
			},
			innerID:   announceUndoID,
			innerKind: "Undo",
			check: func(t *testing.T, inner map[string]any) {
				like := mustMap(t, inner["object"], "Undo.object")
				assert.Equal(t, "Like", like["type"])
				assert.Equal(t, announceLikeID, like["id"], "the Undo embeds the original Like by its id")
				assert.Equal(t, announceVoterID, like["actor"])
				assert.Equal(t, announcePageID, like["object"])
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			out, activity := buildGroupAnnounce(t, tc.actorID, tc.intent(t))

			assert.Equal(t, "Announce", out.Kind, "the row kind is the outer Announce")
			assert.Equal(t, tc.innerKind, out.InnerKind, "InnerKind is the inner activity's type")
			assert.Equal(t, announceOuterID, out.ActivityID)

			assert.Equal(t, "Announce", activity["type"])
			assert.Equal(t, announceOuterID, activity["id"])
			assert.Equal(t, announceGroupActorID, activity["actor"], "the Group signs and sends the Announce")
			assert.ElementsMatch(t, []string{announceGroupActorID, announcePublic}, mustStringSet(t, activity["to"], "Announce.to"))
			assert.ElementsMatch(t, []string{announceGroupFollows}, mustStringSet(t, activity["cc"], "Announce.cc"))

			inner := mustMap(t, activity["object"], "Announce.object")
			assert.Equal(t, tc.innerKind, inner["type"])
			assert.Equal(t, tc.innerID, inner["id"], "the inner activity keeps the intent's id")
			assert.Equal(t, tc.actorID, inner["actor"], "the inner activity is the commenter's or voter's, not the Group's")
			tc.check(t, inner)
		})
	}
}

// checkAnnouncedNote asserts the inner Create/Update carries the comment's
// Note, attributed to the commenter and replying to the announced Page.
func checkAnnouncedNote(t *testing.T, inner map[string]any) {
	t.Helper()
	note := mustMap(t, inner["object"], "inner.object")
	assert.Equal(t, "Note", note["type"])
	assert.Equal(t, announceNoteID, note["id"])
	assert.Equal(t, announceCommenterID, note["attributedTo"], "the Note stays attributed to the commenter persona")
	assert.Equal(t, announcePageID, note["inReplyTo"], "inReplyTo is the parent's AP id")
	assert.Equal(t, announceGroupActorID, note["audience"], "audience is the Group")
}

// Chunk 14: a community removal reaches the Group's followers as the Group's
// Announce of a moderator Delete with a summary, and its restore as the
// Group's Announce of an Undo of that Delete, acted by the service Person.
const (
	announceModeratorID       = "https://tidepool.test/ap/actor/did:plc:moderatornative000000001"
	announceServicePersonID   = "https://tidepool.test/ap/actor/did:plc:moderationservice0000001"
	announceRemovalDeleteID   = "https://tidepool.test/ap/activity/8888888888888888888888888888888888888888888888888888888888888888"
	announceRemovalAnnounceID = "https://tidepool.test/ap/activity/9999999999999999999999999999999999999999999999999999999999999999"
	announceRestoreUndoID     = "https://tidepool.test/ap/activity/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	announceRestoreAnnounceID = "https://tidepool.test/ap/activity/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
)

// decodeGroupActivity checks a builder's result and decodes its payload.
func decodeGroupActivity(t *testing.T, out *TranslatedActivity, err error, what string) map[string]any {
	t.Helper()
	require.NoError(t, err)
	require.NotNil(t, out, "%s must render an activity", what)
	var activity map[string]any
	require.NoError(t, json.Unmarshal(out.Payload, &activity), "the payload must be valid activity JSON")
	return activity
}

// announcedRemoval is Tidepool's Announce{Delete} removing objectID, acted
// by the moderator's persona.
func announcedRemoval(objectID string) func(t *testing.T) map[string]any {
	return func(t *testing.T) map[string]any {
		out, err := GroupAnnounceRemoval(GroupRemoval{
			GroupActorID: announceGroupActorID,
			ActorID:      announceModeratorID,
			ObjectID:     objectID,
			Summary:      "spam",
			DeleteID:     announceRemovalDeleteID,
		}, announceRemovalAnnounceID)
		return decodeGroupActivity(t, out, err, "GroupAnnounceRemoval")
	}
}

// announcedRestore is Tidepool's Announce{Undo{Delete}} restoring the Page,
// acted by the service Person.
func announcedRestore(t *testing.T) map[string]any {
	out, err := GroupAnnounceRestore(GroupRemoval{
		GroupActorID: announceGroupActorID,
		ActorID:      announceServicePersonID,
		ObjectID:     announcePageID,
		Summary:      "spam",
		DeleteID:     announceRemovalDeleteID,
	}, announceRestoreUndoID, announceRestoreAnnounceID)
	return decodeGroupActivity(t, out, err, "GroupAnnounceRestore")
}

func TestGroupAnnounce_RemovalAndRestore(t *testing.T) {
	t.Run("removal: Announce{Delete} with the code as summary, acted by the given actor", func(t *testing.T) {
		out, err := GroupAnnounceRemoval(GroupRemoval{
			GroupActorID: announceGroupActorID,
			ActorID:      announceModeratorID,
			ObjectID:     announcePageID,
			Summary:      "spam",
			DeleteID:     announceRemovalDeleteID,
		}, announceRemovalAnnounceID)
		activity := decodeGroupActivity(t, out, err, "GroupAnnounceRemoval")

		assert.Equal(t, "Announce", out.Kind, "the row kind is the outer Announce")
		assert.Equal(t, "https://tidepool.test/ap/activity/9999999999999999999999999999999999999999999999999999999999999999", out.ActivityID)
		assert.Equal(t, "Announce", activity["type"])
		assert.Equal(t, "https://tidepool.test/ap/activity/9999999999999999999999999999999999999999999999999999999999999999", activity["id"])
		assert.Equal(t, "https://tidepool.test/ap/actor/did:plc:grouphosted0000000000001", activity["actor"],
			"the Group signs and sends the Announce")

		remove := mustMap(t, activity["object"], "Announce.object")
		assert.Equal(t, "Delete", remove["type"])
		assert.Equal(t, "https://tidepool.test/ap/activity/8888888888888888888888888888888888888888888888888888888888888888", remove["id"])
		assert.Equal(t, "https://tidepool.test/ap/actor/did:plc:moderatornative000000001", remove["actor"],
			"the Delete is the moderator's, not the Group's")
		assert.Equal(t, "https://tidepool.test/ap/object/did:plc:authornative000000000001/social.coves.community.postv2/3mapost00000aa",
			remove["object"], "the Delete names the removed subject's AP id")
		assert.Equal(t, "spam", remove["summary"], "the summary is the removal code")
		assert.Equal(t, "https://tidepool.test/ap/actor/did:plc:grouphosted0000000000001", remove["audience"], "audience is the Group")
	})

	t.Run("restore: Announce{Undo{Delete}}, the Undo and its Delete both acted by removal.ActorID", func(t *testing.T) {
		out, err := GroupAnnounceRestore(GroupRemoval{
			GroupActorID: announceGroupActorID,
			ActorID:      announceServicePersonID,
			ObjectID:     announcePageID,
			Summary:      "spam",
			DeleteID:     announceRemovalDeleteID,
		}, announceRestoreUndoID, announceRestoreAnnounceID)
		activity := decodeGroupActivity(t, out, err, "GroupAnnounceRestore")

		assert.Equal(t, "Announce", out.Kind, "the row kind is the outer Announce")
		assert.Equal(t, "https://tidepool.test/ap/activity/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", out.ActivityID)
		assert.Equal(t, "Announce", activity["type"])
		assert.Equal(t, "https://tidepool.test/ap/activity/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", activity["id"])
		assert.Equal(t, "https://tidepool.test/ap/actor/did:plc:grouphosted0000000000001", activity["actor"])

		undo := mustMap(t, activity["object"], "Announce.object")
		assert.Equal(t, "Undo", undo["type"])
		assert.Equal(t, "https://tidepool.test/ap/activity/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", undo["id"])
		assert.Equal(t, "https://tidepool.test/ap/actor/did:plc:moderationservice0000001", undo["actor"],
			"the Undo is acted by removal.ActorID")

		// Lemmy 1.0 undo_delete.rs requires the Undo's actor to match the
		// embedded Delete's actor.
		removed := mustMap(t, undo["object"], "Undo.object")
		assert.Equal(t, "Delete", removed["type"])
		assert.Equal(t, "https://tidepool.test/ap/activity/8888888888888888888888888888888888888888888888888888888888888888", removed["id"])
		assert.Equal(t, "https://tidepool.test/ap/actor/did:plc:moderationservice0000001", removed["actor"],
			"the embedded Delete is acted by removal.ActorID too")
		assert.Equal(t, "https://tidepool.test/ap/object/did:plc:authornative000000000001/social.coves.community.postv2/3mapost00000aa",
			removed["object"], "the embedded Delete keeps the subject's AP id")
		assert.Equal(t, "spam", removed["summary"], "the embedded Delete keeps the removal code")
	})
}

// Chunk 15: a community ban reaches the Group's followers as the Group's
// Announce of a moderator's Block of the user, its lifting as an Announce of
// an Undo of that Block acted by the service Person, and a roster change as
// an Announce of an Add or Remove on the Group's moderators collection.
const (
	announceBanSubjectID      = "https://lemmy.test/u/bob"
	announceBlockID           = "https://tidepool.test/ap/activity/cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
	announceBlockAnnounceID   = "https://tidepool.test/ap/activity/dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd"
	announceUnblockUndoID     = "https://tidepool.test/ap/activity/eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"
	announceUnblockAnnounceID = "https://tidepool.test/ap/activity/ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"
	announceRosterMemberID    = "https://tidepool.test/ap/actor/did:plc:newmoderatornative000001"
	announceRosterChangeID    = "https://tidepool.test/ap/activity/0101010101010101010101010101010101010101010101010101010101010101"
	announceRosterAnnounceID  = "https://tidepool.test/ap/activity/0202020202020202020202020202020202020202020202020202020202020202"
)

// announceBanEndTime is the ban's expiresAt, 2030-01-02T03:04:05Z.
var announceBanEndTime = time.Date(2030, time.January, 2, 3, 4, 5, 0, time.UTC)

// announcedBlock is Tidepool's Announce{Block} of the ban of bob, acted by
// the moderator's persona, expiring at endTime (nil: permanent).
func announcedBlock(endTime *time.Time) func(t *testing.T) map[string]any {
	return func(t *testing.T) map[string]any {
		out, err := GroupAnnounceBlock(GroupBan{
			GroupActorID: announceGroupActorID,
			ActorID:      announceModeratorID,
			ObjectID:     announceBanSubjectID,
			BlockID:      announceBlockID,
			EndTime:      endTime,
		}, announceBlockAnnounceID)
		return decodeGroupActivity(t, out, err, "GroupAnnounceBlock")
	}
}

// announcedUnblock is Tidepool's Announce{Undo{Block}} lifting the ban of
// bob, acted by the service Person.
func announcedUnblock(t *testing.T) map[string]any {
	out, err := GroupAnnounceUnblock(GroupBan{
		GroupActorID: announceGroupActorID,
		ActorID:      announceServicePersonID,
		ObjectID:     announceBanSubjectID,
		BlockID:      announceBlockID,
		EndTime:      &announceBanEndTime,
	}, announceUnblockUndoID, announceUnblockAnnounceID)
	return decodeGroupActivity(t, out, err, "GroupAnnounceUnblock")
}

// announcedRosterChange is Tidepool's Announce of an Add or Remove of the
// new moderator's persona on the Group's moderators collection, acted by
// the moderator's persona.
func announcedRosterChange(build func(GroupRosterChange, string) (*TranslatedActivity, error), what string) func(t *testing.T) map[string]any {
	return func(t *testing.T) map[string]any {
		out, err := build(GroupRosterChange{
			GroupActorID: announceGroupActorID,
			ActorID:      announceModeratorID,
			ObjectID:     announceRosterMemberID,
			ActivityID:   announceRosterChangeID,
		}, announceRosterAnnounceID)
		return decodeGroupActivity(t, out, err, what)
	}
}

// TestGroupAnnounce_BanAndRosterValues: the values the peers act on in a
// Group's Announce of a Block, an Undo{Block}, and an Add or Remove on its
// moderators collection.
func TestGroupAnnounce_BanAndRosterValues(t *testing.T) {
	t.Run("expiring ban: Block of the user in the Group, endTime the expiry", func(t *testing.T) {
		activity := announcedBlock(&announceBanEndTime)(t)
		assert.Equal(t, "Announce", activity["type"])
		assert.Equal(t, "https://tidepool.test/ap/actor/did:plc:grouphosted0000000000001", activity["actor"],
			"the Group signs and sends the Announce")

		block := mustMap(t, activity["object"], "Announce.object")
		assert.Equal(t, "Block", block["type"])
		assert.Equal(t, "https://tidepool.test/ap/actor/did:plc:moderatornative000000001", block["actor"],
			"the Block is the moderator's")
		assert.Equal(t, "https://lemmy.test/u/bob", block["object"], "the Block names the banned user")
		assert.Equal(t, "https://tidepool.test/ap/actor/did:plc:grouphosted0000000000001", block["target"],
			"the ban is in the Group")
		assert.Equal(t, "2030-01-02T03:04:05Z", block["endTime"], "endTime is the ban's expiresAt (Lemmy 1.0)")
		assert.Equal(t, "2030-01-02T03:04:05Z", block["expires"], "expires is the ban's expiresAt (Mbin BlockHandler.php:102)")
		assert.Equal(t, false, block["removeData"], "removeData is false: a ban keeps the user's content")
		assert.NotContains(t, block, "summary", "the ban reason is private to the banned account")
	})

	t.Run("permanent ban: no endTime", func(t *testing.T) {
		activity := announcedBlock(nil)(t)
		block := mustMap(t, activity["object"], "Announce.object")
		assert.Equal(t, "Block", block["type"])
		assert.NotContains(t, block, "endTime", "a permanent ban has no endTime")
		assert.NotContains(t, block, "expires", "a permanent ban has no expires")
		assert.Equal(t, false, block["removeData"], "removeData is false: a ban keeps the user's content")
		assert.NotContains(t, block, "summary", "the ban reason is private to the banned account")
	})

	t.Run("unban: Undo and its embedded Block acted by ban.ActorID, same object and target", func(t *testing.T) {
		activity := announcedUnblock(t)
		assert.Equal(t, "Announce", activity["type"])
		assert.Equal(t, "https://tidepool.test/ap/actor/did:plc:grouphosted0000000000001", activity["actor"])

		undo := mustMap(t, activity["object"], "Announce.object")
		assert.Equal(t, "Undo", undo["type"])
		assert.Equal(t, "https://tidepool.test/ap/actor/did:plc:moderationservice0000001", undo["actor"],
			"the Undo is acted by ban.ActorID")

		// Lemmy 1.0 undo_block_user.rs:95-98 requires the Undo's actor to
		// match the embedded Block's actor.
		block := mustMap(t, undo["object"], "Undo.object")
		assert.Equal(t, "Block", block["type"])
		assert.Equal(t, "https://tidepool.test/ap/actor/did:plc:moderationservice0000001", block["actor"],
			"the embedded Block is acted by ban.ActorID too")
		assert.Equal(t, "https://lemmy.test/u/bob", block["object"], "the embedded Block names the banned user")
		assert.Equal(t, "https://tidepool.test/ap/actor/did:plc:grouphosted0000000000001", block["target"],
			"the embedded Block keeps the Group as target")
	})

	for _, row := range []struct {
		name  string
		kind  string
		build func(GroupRosterChange, string) (*TranslatedActivity, error)
	}{
		{name: "add moderator", kind: "Add", build: GroupAnnounceAddModerator},
		{name: "remove moderator", kind: "Remove", build: GroupAnnounceRemoveModerator},
	} {
		t.Run(row.name+": the persona on the Group's moderators collection", func(t *testing.T) {
			activity := announcedRosterChange(row.build, row.name)(t)
			assert.Equal(t, "Announce", activity["type"])
			assert.Equal(t, "https://tidepool.test/ap/actor/did:plc:grouphosted0000000000001", activity["actor"])

			change := mustMap(t, activity["object"], "Announce.object")
			assert.Equal(t, row.kind, change["type"])
			assert.Equal(t, "https://tidepool.test/ap/actor/did:plc:moderatornative000000001", change["actor"],
				"the change is acted by change.ActorID")
			assert.Equal(t, "https://tidepool.test/ap/actor/did:plc:newmoderatornative000001", change["object"],
				"the object is the member's persona")
			assert.Equal(t, "https://tidepool.test/ap/actor/did:plc:grouphosted0000000000001/moderators", change["target"],
				"the target is the Group's moderators collection")
		})
	}
}
