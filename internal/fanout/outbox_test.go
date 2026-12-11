package fanout

import (
	"context"
	"fmt"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Chunk 06 batch 3b: the Group outbox serves the 50 most recent announced
// posts as Announce{Create{Page}}, newest first, so a following instance
// backfills.

// The outbox fixture: 53 posts by the one native author, rkeys
// 3moutbox00001 .. 3moutbox00053. Post n is created at 2026-12-01T10:nn:00Z
// AND accepted n-th, so "newest" is the same order whether it is read from
// the post's createdAt or from the order the acceptances were consumed.
const (
	outboxGroupPath  = "/ap/actor/did:plc:fanoutgroup0000000000001/outbox"
	outboxPagePrefix = "https://coves.social/ap/object/did:plc:fanoutauthor000000000001/social.coves.community.postv2/3moutbox"
	outboxPostPrefix = "at://did:plc:fanoutauthor000000000001/social.coves.community.postv2/3moutbox"
)

// outboxPageID is the Page id of fixture post n.
func outboxPageID(n int) string { return fmt.Sprintf("%s%05d", outboxPagePrefix, n) }

// outboxPostURI is the at-uri of fixture post n.
func outboxPostURI(n int) string { return fmt.Sprintf("%s%05d", outboxPostPrefix, n) }

// announcePosts stores and accepts fixture posts from..to, in that order.
func announcePosts(t *testing.T, svc *Service, from, to int) {
	t.Helper()
	for n := from; n <= to; n++ {
		rkey := fmt.Sprintf("3moutbox%05d", n)
		require.NoError(t, svc.HandleAuthorPost(context.Background(), fanAuthorDID, rkey, "create", fanCIDA,
			postRecordAt(fmt.Sprintf("outbox post %d", n), fmt.Sprintf("2026-12-01T10:%02d:00.000Z", n))),
			"author post %d", n)
		accept(t, svc, "create", outboxPostURI(n), fanCIDA)
	}
}

// outboxPageIDs fetches the Group outbox through the personas handler and
// returns its items' Page ids in served order, requiring every item to be an
// Announce by the Group of a Create of a Page.
func outboxPageIDs(t *testing.T, w *fanoutWorld) []string {
	t.Helper()
	code, outbox := w.getUserOrigin(t, outboxGroupPath)
	require.Equal(t, http.StatusOK, code)
	require.NotNil(t, outbox, "the outbox is JSON")
	require.Equal(t, "OrderedCollection", outbox["type"])
	require.Equal(t, "https://coves.social/ap/actor/did:plc:fanoutgroup0000000000001/outbox", outbox["id"])
	items, ok := outbox["orderedItems"].([]any)
	require.True(t, ok, "orderedItems is a list: %v", outbox)
	ids := []string{}
	for i, raw := range items {
		item, ok := raw.(map[string]any)
		require.True(t, ok, "item %d is an object", i)
		require.Equal(t, "Announce", item["type"], "item %d", i)
		require.Equal(t, "https://coves.social/ap/actor/did:plc:fanoutgroup0000000000001", actorIDOf(item["actor"]), "item %d", i)
		create := objectAt(t, item, "object")
		require.Equal(t, "Create", create["type"], "item %d", i)
		page := objectAt(t, create, "object")
		require.Equal(t, "Page", page["type"], "item %d", i)
		id, _ := page["id"].(string)
		ids = append(ids, id)
	}
	return ids
}

// actorIDOf reads an actor given as an IRI or as an object with an id.
func actorIDOf(actor any) string {
	switch v := actor.(type) {
	case string:
		return v
	case map[string]any:
		id, _ := v["id"].(string)
		return id
	}
	return ""
}

// B14: 53 announced posts, post 50 then deleted by its author and post 52
// held (its acceptance deleted): the outbox holds exactly 50
// Announce{Create{Page}} items, newest first — 53, 51, then 49 down to 2 —
// and neither the deleted nor the held post (nor post 1, past the 50).
func TestGroupOutbox_Serves50NewestAnnouncedPosts(t *testing.T) {
	w := newFanoutWorld(t)
	svc := w.newService(t)
	announcePosts(t, svc, 1, 53)
	require.Len(t, groupAnnounces(t, w.db), 53, "each of the 53 posts is announced once")

	authorPost(t, svc, "delete", "3moutbox00050", "", "")
	accept(t, svc, "delete", outboxPostURI(52), "")
	deleted := announceState(t, w.db, outboxPostURI(50))
	require.NotNil(t, deleted, "post 50 has an announce state")
	require.Equal(t, "deleted", deleted.State)
	held := announceState(t, w.db, outboxPostURI(52))
	require.NotNil(t, held, "post 52 has an announce state")
	require.Equal(t, "held", held.State)

	want := []string{outboxPageID(53), outboxPageID(51)}
	for n := 49; n >= 2; n-- {
		want = append(want, outboxPageID(n))
	}
	require.Len(t, want, 50)
	require.Equal(t,
		"https://coves.social/ap/object/did:plc:fanoutauthor000000000001/social.coves.community.postv2/3moutbox00053",
		want[0])
	require.Equal(t,
		"https://coves.social/ap/object/did:plc:fanoutauthor000000000001/social.coves.community.postv2/3moutbox00002",
		want[49])

	got := outboxPageIDs(t, w)
	assert.Equal(t, want, got, "the 50 newest announced posts, newest first")
	assert.NotContains(t, got, outboxPageID(50), "the author-deleted post is not served")
	assert.NotContains(t, got, outboxPageID(52), "the held post is not served")
}
