package ingest

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/materialize"
	"tidepool/internal/repo"
	"tidepool/internal/store"
)

const (
	oversizedPostID   = "https://lemmy.world/post/oversized"
	oversizedAuthorID = "https://lemmy.world/u/oversized"
)

// eachPadding runs test on URIs of plain letters, and of ampersands, which
// HTML-escaped JSON writes as six bytes each.
func eachPadding(t *testing.T, test func(t *testing.T, padding string)) {
	for name, padding := range map[string]string{"letters": "a", "ampersands": "&"} {
		t.Run(name, func(t *testing.T) { test(t, padding) })
	}
}

// oversizedRecordPage is a small Page whose record is over 1 MiB: 180 links share
// one 8000-byte reference definition, and each link's facet stores the URI in
// full. That passes the inbox's own 1 MiB body limit. The URI is made of
// padding, one byte.
func oversizedRecordPage(padding string) map[string]any {
	var body strings.Builder
	for i := range 180 {
		fmt.Fprintf(&body, "[link%d][long] ", i)
	}
	body.WriteString("\n\n[long]: https://example.com/" + strings.Repeat(padding, 7980) + "\n")
	return map[string]any{
		"id":           oversizedPostID,
		"type":         "Page",
		"attributedTo": oversizedAuthorID,
		"audience":     groupID,
		"to":           []any{groupID, ap.PublicAudience},
		"name":         "an oversized post",
		"source":       map[string]any{"content": body.String(), "mediaType": "text/markdown"},
		"published":    "2026-11-07T09:00:00.000000Z",
	}
}

func TestInboxOversizedPostIsPoisonedAtOnce(t *testing.T) {
	eachPadding(t, func(t *testing.T, padding string) {
		const announceID = "https://lemmy.world/activities/announce/create/oversized"
		h := newHarness(t)
		group := h.subscribeTechnology()
		h.serveObject("/u/oversized", person(oversizedAuthorID, "oversized", nil))

		require.Equal(t, http.StatusAccepted,
			h.deliver(group, announceCreateNote(announceID, oversizedAuthorID, oversizedRecordPage(padding))))
		h.drain()

		event := h.storedEvent(announceID)
		assert.NotNil(t, event.FailedAt, "a refusal that can never succeed poisons the event")
		assert.Nil(t, event.ProcessedAt)
		assert.Equal(t, 1, event.Attempts)
		requireNotMaterialized(t, h, oversizedPostID)
		assert.Zero(t, h.firehoseOpCount(materialize.CollectionPostV2))
	})
}

func TestBackfillCompletesPastAnOversizedPost(t *testing.T) {
	eachPadding(t, func(t *testing.T, padding string) {
		h := newHarness(t)
		h.subscribeTechnology()
		serveOutboxFixtures(t, h)
		h.serveObject("/u/oversized", person(oversizedAuthorID, "oversized", nil))
		ordinary := loadFixture(t, "outbox_lemmy_world.json")["orderedItems"].([]any)[0]
		h.serveObject("/c/technology/outbox", map[string]any{
			"type":       "OrderedCollection",
			"id":         "https://lemmy.world/c/technology/outbox",
			"totalItems": 2,
			"orderedItems": []any{
				map[string]any{"type": "Create", "actor": oversizedAuthorID, "object": oversizedRecordPage(padding)},
				ordinary,
			},
		})
		ctx := context.Background()
		community, err := h.communities.GetByAPGroupID(ctx, groupID)
		require.NoError(t, err)

		assert.NoError(t, newBackfill(t, h, 10).Run(ctx, community, true))

		requireNotMaterialized(t, h, oversizedPostID)
		_, err = h.objects.GetByAPID(ctx, pageID)
		assert.NoError(t, err, "the ordinary post lands")
		assert.NotNil(t, h.lastBackfillAt(groupID), "the walk completes, so it is not repeated forever")
	})
}

func TestRetryDeferredDropsAnOversizedPost(t *testing.T) {
	eachPadding(t, func(t *testing.T, padding string) {
		h := newHarness(t)
		h.subscribeTechnology()
		h.serveObject("/u/oversized", person(oversizedAuthorID, "oversized", nil))
		h.serveObject("/post/oversized", oversizedRecordPage(padding))
		ctx := context.Background()
		require.NoError(t, store.NewDeferredBackfillItems(h.db).DeferItem(ctx, store.DeferredItem{
			ObjectIRI: oversizedPostID, CommunityAPID: groupID, CommunityDID: h.communityDID(groupID),
			Host: "lemmy.world", ObjectType: "Page",
			CreatedAt: backfillNow.Add(-2 * time.Hour), NextRetryAt: backfillNow.Add(-time.Hour),
		}))
		backfill := newBackfill(t, h, 10)
		backfill.now = func() time.Time { return backfillNow }

		require.NoError(t, backfill.RetryDeferred(ctx, 50))

		assert.Equal(t, 1, h.hitCount("/post/oversized"), "the sweep attempts the item")
		requireNotMaterialized(t, h, oversizedPostID)
		assert.Equal(t, []store.DeferredItem{}, deferredRows(t, h), "a post that can never be written is not kept")
	})
}

// TestReemitRepoKeepsAnOversizedRecord: the recreate after the delete would be
// refused, which would lose the stored record.
func TestReemitRepoKeepsAnOversizedRecord(t *testing.T) {
	oversized := entry(materialize.CollectionPostV2, "p1")
	oversized.Value["content"] = strings.Repeat("a", 1048576)
	f := &fakeReemitter{records: map[string][]repo.RecordEntry{"did:plc:c": {oversized}}}
	res := reemitRepo(t.Context(), f, noBans{}, fakeMappings{}, noClear{}, "did:plc:c", slog.Default())
	assert.Empty(t, f.calls, "the record is neither deleted nor recreated")
	assert.NotEmpty(t, res.Error)
}
