package ingest

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/errors"
	"tidepool/internal/materialize"
)

// Admission caps through the inbox queue and the backfill walk. Limits are
// written as literals: activity summary 262144 bytes, content 524288, object
// response 3145728.

// pageWithSource is a technology Page with body as its Markdown source.
func pageWithSource(id, author, body string) map[string]any {
	return map[string]any{
		"type":         "Page",
		"id":           id,
		"attributedTo": author,
		"audience":     groupID,
		"to":           []any{groupID, ap.PublicAudience},
		"name":         "a post",
		"source":       map[string]any{"content": body, "mediaType": "text/markdown"},
		"published":    "2026-12-01T10:00:00.000000Z",
	}
}

// oversizedPage is pageWithSource with a 524289-byte source. The padding is
// trimmed on conversion, so only the size cap refuses it.
func oversizedPage(id, author string) map[string]any {
	return pageWithSource(id, author, "body"+strings.Repeat(" ", 524285))
}

// TestModerationOverAdmissionCapsStillApplies: an over-limit reason, or an
// oversized Page embedded as the target, does not stop a moderation or delete
// activity from taking effect.
func TestModerationOverAdmissionCapsStillApplies(t *testing.T) {
	ctx := context.Background()
	overLimitReason := strings.Repeat("r", 262145)

	t.Run("moderator removal", func(t *testing.T) {
		h := newHarness(t)
		post := setupModeratedPost(t, h)
		const activityID = "https://lemmy.world/activities/announce/delete/caps-removal"
		h.announceDeleteAs(post.group, activityID, activityID+"/delete",
			oversizedPage(pageID, personID), modActorID, &overLimitReason)

		_, _, err := h.manager.GetRecord(ctx, post.communityDID, materialize.CollectionRemoval, post.digestRKey)
		assert.NoError(t, err, "the removal record is written")
		_, _, err = h.manager.GetRecord(ctx, post.authorDID, materialize.CollectionPostV2, post.rkey)
		assert.NoError(t, err, "the author's record survives")
		mapping, err := h.objects.GetByAPID(ctx, pageID)
		require.NoError(t, err)
		assert.False(t, mapping.IsDeleted(), "a removal is not an author delete")
	})

	t.Run("author delete", func(t *testing.T) {
		h := newHarness(t)
		post := setupModeratedPost(t, h)
		const activityID = "https://lemmy.world/activities/announce/delete/caps-self"
		h.announceDeleteAs(post.group, activityID, activityID+"/delete",
			oversizedPage(pageID, personID), personID, nil)

		_, _, err := h.manager.GetRecord(ctx, post.authorDID, materialize.CollectionPostV2, post.rkey)
		assert.True(t, errors.IsNotFound(err), "the post is deleted (err=%v)", err)
		_, _, err = h.manager.GetRecord(ctx, post.communityDID, materialize.CollectionRemoval, post.digestRKey)
		assert.True(t, errors.IsNotFound(err), "an author delete is not a removal (err=%v)", err)
	})

	t.Run("ban", func(t *testing.T) {
		h := newHarness(t)
		world := newModerationWorld(t, h)
		h.announceBlock(world.groupA, "https://lemmy.world/activities/announce/block/caps", mtAuthorDID, groupID,
			map[string]any{"summary": overLimitReason})

		_, found := banFor(t, h.db, world.communityADID, mtAuthorDID)
		assert.True(t, found, "the ban is recorded")
		_, _, found = banRecord(t, h, world.communityADID, mtAuthorDID)
		assert.True(t, found, "the ban record is written")
	})
}

// TestAnnouncedOversizedPageIsTerminal: an announced Create of a Page over the
// content cap is processed on its first attempt and writes nothing.
func TestAnnouncedOversizedPageIsTerminal(t *testing.T) {
	h := newHarness(t)
	group := h.subscribeTechnology()
	h.serveLemmyWorldContent()
	const postID = "https://lemmy.world/post/60001"
	announce := announceOf(map[string]any{
		"id":     "https://lemmy.world/activities/create/caps",
		"type":   "Create",
		"actor":  personID,
		"object": oversizedPage(postID, personID),
	})
	activityID := announce["id"].(string)

	require.Equal(t, http.StatusAccepted, h.deliver(group, announce))
	h.drain()
	h.makeEventDue(activityID)
	h.drain()

	_, err := h.objects.GetByAPID(context.Background(), postID)
	assert.True(t, errors.IsNotFound(err), "the oversized post is not materialized (err=%v)", err)
	event := h.storedEvent(activityID)
	assert.NotNil(t, event.ProcessedAt, "decided, not left for a retry: %s", event.Error)
	assert.Equal(t, 1, event.Attempts)
}

// TestBackfillSkipsItemsOverAdmissionCaps: one embedded item over the content
// cap and one cross-host item over the response cap are skipped; the other
// items land and the walk completes.
func TestBackfillSkipsItemsOverAdmissionCaps(t *testing.T) {
	const (
		embeddedID = "https://lemmy.world/post/60001"
		farPostID  = "https://other.test/post/60002"
		farAuthor  = "https://other.test/u/farposter"
	)
	h := newHarness(t)
	h.subscribeTechnology()
	serveOutboxFixtures(t, h)
	h.serveObjectIRI(farAuthor, person(farAuthor, "farposter", nil))
	farPost := pageWithSource(farPostID, farAuthor, "body")
	farPost["padding"] = strings.Repeat("p", 3145728)
	h.serveObjectIRI(farPostID, farPost)

	outbox := loadFixture(t, "outbox_lemmy_world.json")
	outbox["orderedItems"] = append([]any{
		map[string]any{"type": "Create", "actor": personID, "object": oversizedPage(embeddedID, personID)},
		map[string]any{"type": "Create", "actor": farAuthor, "object": map[string]any{"type": "Page", "id": farPostID}},
	}, outbox["orderedItems"].([]any)...)
	h.serveObject("/c/technology/outbox", outbox)

	ctx := context.Background()
	community, err := h.communities.GetByAPGroupID(ctx, groupID)
	require.NoError(t, err)
	assert.NoError(t, newBackfill(t, h, 10).Run(ctx, community, true))

	for _, id := range []string{pageID, secondPageID} {
		_, err := h.objects.GetByAPID(ctx, id)
		assert.NoError(t, err, "outbox post %s lands", id)
	}
	for _, id := range []string{embeddedID, farPostID} {
		_, err := h.objects.GetByAPID(ctx, id)
		assert.True(t, errors.IsNotFound(err), "%s is refused (err=%v)", id, err)
	}
	assert.Equal(t, 1, h.hitCountIRI(farPostID), "the over-cap response is requested once")
	community, err = h.communities.GetByAPGroupID(ctx, groupID)
	require.NoError(t, err)
	assert.NotNil(t, community.LastBackfillAt, "the walk completes")
}
