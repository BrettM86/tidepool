package ingest

import (
	"database/sql"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Lemmy lane: a Lemmy user posts in the hosted Group, a Coves user
// replies, and the reply reaches a second Lemmy instance through the Group's
// Announce. Here: bob (lemmy.test) delivers his Create{Page}, Coves accepts
// it, and carol's native comment replying to it is announced by the Group to
// both follower inboxes, its Note naming bob's Page by bob's own AP id.
func TestNativeReplyToAcceptedRemotePostIsAnnounced(t *testing.T) {
	const (
		carolDID     = "did:plc:nativereplycarol0000000001"
		carolRkey    = "3mnativereply"
		carolCID     = "bafyreic6ncjbkxgwtabwht7taohnm4h3htgdla3zyuai4dypch7hr55x3q"
		replyContent = "a reply from carol"
	)
	w := newDirectPostWorld(t)
	h := w.h
	ctx := t.Context()
	bobDID, record := createBobPost(t, w)
	postURI := "at://" + bobDID + "/social.coves.community.postv2/" + record.Rkey
	svc := newPostFanout(t, w)
	acceptPost(t, svc, "create", postURI, record.CID)
	assert.Len(t, outboundActivities(t, h.db), 1, "setup: the Group announces bob's accepted post")
	_, err := w.personas.CreateActorForDID(ctx, carolDID, "carol.coves.test")
	require.NoError(t, err, "setup: carol's persona")

	require.NoError(t, svc.HandleComment(ctx, carolDID, carolRkey, "create", carolCID, map[string]any{
		"$type": "social.coves.community.comment",
		"reply": map[string]any{
			"root":   map[string]any{"uri": postURI, "cid": record.CID},
			"parent": map[string]any{"uri": postURI, "cid": record.CID},
		},
		"content":   replyContent,
		"createdAt": "2026-12-05T11:00:00.000Z",
	}))

	commentURI := "at://" + carolDID + "/social.coves.community.comment/" + carolRkey
	var reply *outboundRow
	for _, activity := range outboundActivities(t, h.db) {
		if activity.ObjectATURI.String == commentURI {
			reply = &activity
		}
	}
	require.NotNil(t, reply, "carol's reply is announced")
	assert.Equal(t, "Announce", reply.Kind)
	assert.Equal(t, groupFollowActorID, reply.Payload["actor"], "the Group announces carol's reply")
	assert.Equal(t, sql.NullString{String: carolDID, Valid: true}, reply.InnerAuthorDID)
	create, _ := reply.Payload["object"].(map[string]any)
	require.Equal(t, "Create", create["type"], "the Announce embeds carol's Create")
	note, _ := create["object"].(map[string]any)
	require.Equal(t, "Note", note["type"], "carol's Create carries a Note")
	assert.Equal(t, directBobPageID, note["inReplyTo"], "the Note replies to bob's Page by its own AP id")
	assert.Equal(t, []string{"https://lemmy.test/inbox", "https://lemmy2.test/inbox"},
		deliveryInboxesOf(t, h.db, reply.ActivityID), "queued to both Lemmy instances' inboxes")
}
