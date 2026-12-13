package materialize

import (
	"fmt"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Held-gallery fallback and inline images. When an edit's image attachments
// yield no image and one failed transiently, the record keeps the images it
// holds; the inline images among them are decided by the edited body alone.
// Each test stores a record with source rows, then edits it while a new
// attachment answers 503. Fixture conventions are post_gallery_test.go's;
// switchable origins are post_gallery_edit_test.go's.

const fallbackInlineURL = "https://lemmy.world/media/i0.png"

// storeInlineOnly stores "Look ![x](I)" with no attachments: gallery [I]
// (width 11) placed at index 0. It returns the post and the origin status
// switches (/media/b.png serves width 12).
func storeInlineOnly(t *testing.T, h *harness) (map[string]any, map[string]any) {
	t.Helper()
	statuses := serveSwitchableGalleryMedia(t, h, map[string]int{"/media/i0.png": 11, "/media/b.png": 12})
	statuses["/media/b.png"].Store(http.StatusServiceUnavailable)
	// Rendered "Look x": "x" [5,6).
	post := galleryPage("Look ![x](" + fallbackInlineURL + ")")
	first := materializeGalleryPage(t, h, post)
	require.Equal(t, "Look x", first["content"])
	require.Equal(t, []galleryImage{{Alt: "x", Width: 11, Height: 20}}, recordGallery(t, first), "stored gallery is [I]")
	require.JSONEq(t, `[`+facetJSONAt(5, 6, imageFeatureJSON(0))+`]`, recordFacetsJSON(t, first))
	require.Len(t, recordImageSources(t, h, galleryPostID), 1, "the stored record has I's source row")
	return post, first
}

// #2a: the edit moves I into a spoiler and adds attachment B, which answers
// 503. The spoilered image is never fetched, placed or carried, so the
// held-gallery fallback does not keep I as an unplaced gallery image.
func TestPostGalleryFallbackDropsHeldImageMovedIntoSpoiler(t *testing.T) {
	h := newHarness(t)
	h.serveLemmyWorldFixtures()
	post, _ := storeInlineOnly(t, h)

	// Rendered "Look\n\nx": "x" [6,7) under the spoiler.
	post["source"] = map[string]any{
		"content":   "Look\n\n::: spoiler title\n![x](" + fallbackInlineURL + ")\n:::",
		"mediaType": "text/markdown",
	}
	post["attachment"] = []any{imageAttachment("/media/b.png", "")}
	record := editGalleryPage(t, h, post)

	require.Equal(t, "Look\n\nx", record["content"])
	assert.Nil(t, record["embed"], "the record holds no gallery: I is spoilered and B failed")
	assert.JSONEq(t, `[
		{"index":{"byteStart":6,"byteEnd":7},"features":[{"$type":"social.coves.richtext.facet#link","uri":"https://lemmy.world/media/i0.png"},{"$type":"social.coves.richtext.facet#spoiler","reason":"title"}]}
	]`, recordFacetsJSON(t, record))
	assert.Equal(t, 1, h.requestCount("lemmy.world", "/media/i0.png"), "the spoilered image is not fetched by the edit")
	assert.Equal(t, []imageSource{}, recordImageSources(t, h, galleryPostID), "no source row survives")
}

// #2b: the edit removes I from the body and adds attachment B, which
// answers 503. The fallback does not keep the inline image the author
// removed.
func TestPostGalleryFallbackDropsHeldImageRemovedFromBody(t *testing.T) {
	h := newHarness(t)
	h.serveLemmyWorldFixtures()
	post, _ := storeInlineOnly(t, h)

	post["source"] = map[string]any{"content": "Look", "mediaType": "text/markdown"}
	post["attachment"] = []any{imageAttachment("/media/b.png", "")}
	record := editGalleryPage(t, h, post)

	require.Equal(t, "Look", record["content"])
	assert.Nil(t, record["embed"], "the record holds no gallery: I is gone from the body and B failed")
	assert.Nil(t, record["facets"])
	assert.Equal(t, []imageSource{}, recordImageSources(t, h, galleryPostID), "no source row survives")
}

// #2c: stored [A, I] where attachment A and inline I served identical
// bytes (one CID c, rows {A,c} and {I,c}), I placed at 1. Each edit
// replaces A with attachment B (503) while I answers 503: the fallback
// keeps A's held image and carries I's to its placement once, so the
// gallery stays [c, c] edit after edit instead of growing by one.
func TestPostGalleryFallbackDoesNotDoubleSharedCIDInlineImage(t *testing.T) {
	h := newHarness(t)
	h.serveLemmyWorldFixtures()
	statuses := serveSwitchableGalleryMedia(t, h, map[string]int{"/media/a.png": 10, "/media/i0.png": 10, "/media/b.png": 12})

	// Rendered "Look x": "x" [5,6).
	post := galleryPage("Look ![x]("+fallbackInlineURL+")", imageAttachment("/media/a.png", "attachment alt"))
	first := materializeGalleryPage(t, h, post)
	require.Equal(t, "Look x", first["content"])
	require.Equal(t, []galleryImage{
		{Alt: "attachment alt", Width: 10, Height: 20},
		{Alt: "x", Width: 10, Height: 20},
	}, recordGallery(t, first), "stored gallery is [A, I]")
	held := galleryCIDs(t, first)
	require.Len(t, held, 2)
	require.Equal(t, held[0], held[1], "A and I served identical bytes")
	c := held[0]
	require.JSONEq(t, `[`+facetJSONAt(5, 6, imageFeatureJSON(1))+`]`, recordFacetsJSON(t, first))
	require.Equal(t, []imageSource{
		{CID: c, URL: "https://lemmy.world/media/a.png"},
		{CID: c, URL: fallbackInlineURL},
	}, recordImageSources(t, h, galleryPostID))

	statuses["/media/b.png"].Store(http.StatusServiceUnavailable)
	statuses["/media/i0.png"].Store(http.StatusServiceUnavailable)
	post["attachment"] = []any{imageAttachment("/media/b.png", "")}
	for k, updated := range []string{"2026-12-01T10:05:00.000000Z", "2026-12-01T10:06:00.000000Z", "2026-12-01T10:07:00.000000Z"} {
		record := reEditGalleryPage(t, h, post, updated)

		require.Equal(t, "Look x", record["content"], "edit %d", k)
		assert.Equal(t, []galleryImage{
			{Alt: "attachment alt", Width: 10, Height: 20},
			{Alt: "x", Width: 10, Height: 20},
		}, recordGallery(t, record), "edit %d: A's held image, then I carried once", k)
		assert.Equal(t, []string{c, c}, galleryCIDs(t, record), "edit %d", k)
		assert.JSONEq(t, `[`+facetJSONAt(5, 6, imageFeatureJSON(1))+`]`, recordFacetsJSON(t, record),
			"edit %d: I is placed at its carried image", k)
		assert.Equal(t, []imageSource{
			{CID: c, URL: "https://lemmy.world/media/a.png"},
			{CID: c, URL: fallbackInlineURL},
		}, recordImageSources(t, h, galleryPostID), "edit %d", k)
		assertPassesCovesImageRules(t, record)
	}
}

// #3: a direct post stored [A0, A1, A2] with source rows is edited to add
// 7 inline images whose origin answers 503. A0 and the 7 inline fetches use
// up the 8-attempt cap before A1 and A2: they are not fetched, but keep
// the images the record holds for them.
func TestDirectPostEditCarriesAttachmentsPastAttemptCap(t *testing.T) {
	h := newHarness(t)
	h.serveDirectMediaAuthor()
	widths := map[string]int{"/media/a-0.png": 10, "/media/a-1.png": 11, "/media/a-2.png": 12}
	for k := range 7 {
		widths[fmt.Sprintf("/media/i%d.png", k)] = 30 + k
	}
	statuses := serveSwitchableGalleryMedia(t, h, widths)

	post := directGalleryPage(t, "No inline images yet.", 3)
	first := writeDirectGalleryPage(t, h, post)
	require.Equal(t, []int{10, 11, 12}, galleryWidths(t, first), "stored gallery is [A0, A1, A2]")
	held := galleryCIDs(t, first)
	require.Len(t, held, 3)
	require.Len(t, recordImageSources(t, h, post["id"].(string)), 3, "each attachment has a source row")

	for k := range 7 {
		statuses[fmt.Sprintf("/media/i%d.png", k)].Store(http.StatusServiceUnavailable)
	}
	// Rendered "a b c d e f g": each alt one byte at 2k.
	editNoteMarkdown(post, inlineImagesBody("lemmy.test", "a", "b", "c", "d", "e", "f", "g"))
	record := writeDirectGalleryPage(t, h, post)

	require.Equal(t, "a b c d e f g", record["content"])
	assert.Equal(t, []int{10, 11, 12}, galleryWidths(t, record), "A1 and A2 keep their held images")
	assert.Equal(t, held, galleryCIDs(t, record))
	assert.Equal(t, 1, h.requestCount("lemmy.test", "/media/a-1.png"), "A1 is not fetched again past the cap")
	assert.Equal(t, 1, h.requestCount("lemmy.test", "/media/a-2.png"), "A2 is not fetched again past the cap")
	assert.JSONEq(t, `[`+
		facetJSONAt(0, 1, linkFeatureJSON("https://lemmy.test/media/i0.png"))+`,`+
		facetJSONAt(2, 3, linkFeatureJSON("https://lemmy.test/media/i1.png"))+`,`+
		facetJSONAt(4, 5, linkFeatureJSON("https://lemmy.test/media/i2.png"))+`,`+
		facetJSONAt(6, 7, linkFeatureJSON("https://lemmy.test/media/i3.png"))+`,`+
		facetJSONAt(8, 9, linkFeatureJSON("https://lemmy.test/media/i4.png"))+`,`+
		facetJSONAt(10, 11, linkFeatureJSON("https://lemmy.test/media/i5.png"))+`,`+
		facetJSONAt(12, 13, linkFeatureJSON("https://lemmy.test/media/i6.png"))+`]`,
		recordFacetsJSON(t, record))
	assertPassesCovesImageRules(t, record)
}
