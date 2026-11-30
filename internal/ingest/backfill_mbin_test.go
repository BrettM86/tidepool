package ingest

import (
	"context"
	"log/slog"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/materialize"
)

// Mbin magazine history (testdata/mbin-1.11.0, see its MANIFEST.md). Mbin's
// magazine outbox is always `{}` (mbin
// src/Controller/ActivityPub/Magazine/MagazineOutboxController.php:15-18), so
// the only history a magazine exposes is its featured (pinned) collection,
// an OrderedCollection of inline Pages (src/Factory/ActivityPub/
// CollectionFactory.php:128-150, MagazinePinnedController.php:19-26).
const (
	mbinFeatured     = "https://mbin.test/m/tech/pinned"
	mbinPinnedEntry  = "https://mbin.test/m/tech/t/46"
	mbinPinnedSource = "https://example.invalid/article"
)

// newMbinBackfill subscribes the harness to the Mbin magazine and serves its
// `{}` outbox and entry author alice; the caller serves the featured
// collection. The Backfill logs to logs so a failure can name the per-item
// cause, which the run's error only counts.
func newMbinBackfill(t *testing.T, h *harness, logs *syncBuffer) *Backfill {
	t.Helper()
	subscribePeer(t, h, mbinPeer)
	h.serveJSONIRI(mbinPeer.outbox, mbinPeer.fixtureBytes(t, "outbox_empty.json"))
	h.serveObject("/u/alice", mbinPeer.fixture(t, "actor_person.json"))
	options := h.backfillOptions(h.mat, 10)
	options.Logger = slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	b, err := NewBackfill(options)
	require.NoError(t, err)
	return b
}

// TestBackfillMaterializesMbinPinnedLinkPage is row
// mbin/communities/featured_backfill. The magazine's outbox is `{}` and its
// featured collection carries one pinned link entry as an inline Page whose
// `source` is the bare link URL string rather than Lemmy's {content,
// mediaType} markdown object (EntryPageFactory.php:88-94). The backfill must
// materialize the pinned Page as a post whose body is the plaintext of the
// Page's HTML `content` (the URL string is never markdown source), and the
// run completes cleanly.
func TestBackfillMaterializesMbinPinnedLinkPage(t *testing.T) {
	h := newHarness(t)
	logs := &syncBuffer{}
	b := newMbinBackfill(t, h, logs)
	pinned := mbinPeer.fixture(t, "collection_pinned.json")
	page := pinned["orderedItems"].([]any)[0].(map[string]any)
	require.Equal(t, mbinPinnedEntry, page["id"], "precondition: the fixture pins /m/tech/t/46")
	require.Equal(t, mbinPinnedSource, page["source"],
		"precondition: the fixture carries Mbin's bare-URL-string source")
	h.serveJSONIRI(mbinFeatured, mbinPeer.fixtureBytes(t, "collection_pinned.json"))
	ctx := context.Background()

	community, err := h.communities.GetByAPGroupID(ctx, mbinGroupID)
	require.NoError(t, err)
	err = b.Run(ctx, community, true)
	require.NoError(t, err, "backfill log:\n%s", logs.String())

	mapping, record := h.postRecord(t, mbinPinnedEntry)
	assert.Equal(t, materialize.CollectionPostV2, mapping.Collection)
	content, _ := record["content"].(string)
	assert.Equal(t, "Pinned link entry body text", content,
		"the body is the plaintext of the Page's HTML content")
	assert.NotContains(t, content, mbinPinnedSource,
		"the string source is a URL, never the post's markdown body")

	community, err = h.communities.GetByAPGroupID(ctx, mbinGroupID)
	require.NoError(t, err)
	assert.NotNil(t, community.LastBackfillAt, "a clean walk stamps last_backfill_at")
}

// TestBackfillMbinFeaturedErrorFailsRun: with the outbox `{}`, the featured
// collection is the magazine's only history, so a featured fetch that answers
// an error status fails the run like an outbox fetch error: Run returns an
// error and last_backfill_at stays unset, so the walk is retried.
func TestBackfillMbinFeaturedErrorFailsRun(t *testing.T) {
	h := newHarness(t)
	logs := &syncBuffer{}
	b := newMbinBackfill(t, h, logs)
	h.serveStatus(h.iriKey(mbinFeatured), http.StatusInternalServerError)
	ctx := context.Background()

	community, err := h.communities.GetByAPGroupID(ctx, mbinGroupID)
	require.NoError(t, err)
	err = b.Run(ctx, community, true)
	require.Error(t, err, "a failed featured fetch must fail the run; backfill log:\n%s", logs.String())

	community, err = h.communities.GetByAPGroupID(ctx, mbinGroupID)
	require.NoError(t, err)
	assert.Nil(t, community.LastBackfillAt, "a failed walk leaves last_backfill_at unset")
}

// TestBackfillMbinFeaturedRefusedFailsRun: a featured fetch refused with 403
// (secure mode, a CDN block) is not "featured is not served". The magazine's
// history exists but was not read, so the run fails and last_backfill_at
// stays unset, and an un-forced re-trigger re-walks.
func TestBackfillMbinFeaturedRefusedFailsRun(t *testing.T) {
	h := newHarness(t)
	logs := &syncBuffer{}
	b := newMbinBackfill(t, h, logs)
	h.serveStatus(h.iriKey(mbinFeatured), http.StatusForbidden)
	ctx := context.Background()

	community, err := h.communities.GetByAPGroupID(ctx, mbinGroupID)
	require.NoError(t, err)
	err = b.Run(ctx, community, true)
	require.Error(t, err, "a refused featured fetch must fail the run; backfill log:\n%s", logs.String())

	community, err = h.communities.GetByAPGroupID(ctx, mbinGroupID)
	require.NoError(t, err)
	assert.Nil(t, community.LastBackfillAt, "a refused featured walk leaves last_backfill_at unset")
}

// TestBackfillMbinFeaturedLaterPage404FailsRun: only a 404 on the featured
// collection itself means it is not served. A 404 on a later page, after the
// first page's entries were collected, is a broken walk: the run fails and
// last_backfill_at stays unset.
func TestBackfillMbinFeaturedLaterPage404FailsRun(t *testing.T) {
	h := newHarness(t)
	logs := &syncBuffer{}
	b := newMbinBackfill(t, h, logs)
	pinned := mbinPeer.fixture(t, "collection_pinned.json")
	const firstPage = "https://mbin.test/m/tech/pinned/page1"
	const secondPage = "https://mbin.test/m/tech/pinned/page2"
	h.serveObjectIRI(mbinFeatured, map[string]any{
		"@context": "https://www.w3.org/ns/activitystreams",
		"id":       mbinFeatured,
		"type":     "OrderedCollection",
		"first":    firstPage,
	})
	h.serveObjectIRI(firstPage, map[string]any{
		"@context":     "https://www.w3.org/ns/activitystreams",
		"id":           firstPage,
		"type":         "OrderedCollectionPage",
		"orderedItems": pinned["orderedItems"],
		"next":         secondPage,
	})
	h.serveStatus(h.iriKey(secondPage), http.StatusNotFound)
	ctx := context.Background()

	community, err := h.communities.GetByAPGroupID(ctx, mbinGroupID)
	require.NoError(t, err)
	err = b.Run(ctx, community, true)
	require.Error(t, err, "a 404 on a later featured page must fail the run; backfill log:\n%s", logs.String())
	require.Equal(t, 1, h.hitCountIRI(secondPage), "precondition: the walk reached the 404 page")

	community, err = h.communities.GetByAPGroupID(ctx, mbinGroupID)
	require.NoError(t, err)
	assert.Nil(t, community.LastBackfillAt, "a broken featured walk leaves last_backfill_at unset")
}
