package materialize

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A held inline image with a long source URL is not carried once the edit
// takes it out of the gallery's reach. The record stores "Look ![x](I)"
// where I's URL is about 4 KB, so gallery [I] has I's source row. Each edit
// takes I out of reach (spoiler, or removed from the body) and adds new
// attachments that answer 503 (one, B, or two, B and C): the held-gallery
// fallback must not keep I as an unplaced gallery image.
func TestPostGalleryFallbackDropsLongURLHeldInlineImage(t *testing.T) {
	for _, attachments := range [][]string{{"/media/b.png"}, {"/media/b.png", "/media/c.png"}} {
		name := map[int]string{1: "one attachment", 2: "two attachments"}[len(attachments)]
		t.Run(name, func(t *testing.T) {
			testPostGalleryFallbackDropsLongURLHeldInlineImage(t, attachments)
		})
	}
}

func testPostGalleryFallbackDropsLongURLHeldInlineImage(t *testing.T, attachmentPaths []string) {
	newAttachments := func() []any {
		attachments := make([]any, 0, len(attachmentPaths))
		for _, path := range attachmentPaths {
			attachments = append(attachments, imageAttachment(path, ""))
		}
		return attachments
	}
	store := func(t *testing.T) (*harness, map[string]any, string) {
		t.Helper()
		h := newHarness(t)
		h.serveLemmyWorldFixtures()
		statuses := serveSwitchableGalleryMedia(t, h, map[string]int{
			"/media/i0.png": 11, "/media/b.png": 12, "/media/c.png": 13,
		})
		statuses["/media/b.png"].Store(http.StatusServiceUnavailable)
		statuses["/media/c.png"].Store(http.StatusServiceUnavailable)
		longURL := longQueryImageURL(t, "/media/i0.png")
		require.Greater(t, len(longURL), 4000)

		// Rendered "Look x": "x" [5,6).
		post := galleryPage("Look ![x](" + longURL + ")")
		first := materializeGalleryPage(t, h, post)
		require.Equal(t, "Look x", first["content"])
		require.Equal(t, []galleryImage{{Alt: "x", Width: 11, Height: 20}}, recordGallery(t, first), "stored gallery is [I]")
		require.JSONEq(t, `[`+facetJSONAt(5, 6, imageFeatureJSON(0))+`]`, recordFacetsJSON(t, first))
		require.Equal(t, []imageSource{{CID: galleryCIDs(t, first)[0], URL: longURL}},
			recordImageSources(t, h, galleryPostID), "the long URL has its source row")
		return h, post, longURL
	}

	t.Run("moved into a spoiler", func(t *testing.T) {
		h, post, longURL := store(t)

		// Rendered "Look\n\nx": "x" [6,7) under the spoiler.
		post["source"] = map[string]any{
			"content":   "Look\n\n::: spoiler title\n![x](" + longURL + ")\n:::",
			"mediaType": "text/markdown",
		}
		post["attachment"] = newAttachments()
		record := editGalleryPage(t, h, post)

		require.Equal(t, "Look\n\nx", record["content"])
		assert.Nil(t, record["embed"], "the record holds no gallery: I is spoilered and the attachments failed")
		assert.JSONEq(t, `[`+facetJSONAt(6, 7,
			linkFeatureJSON(longURL), `{"$type":"social.coves.richtext.facet#spoiler","reason":"title"}`)+`]`,
			recordFacetsJSON(t, record))
		assert.Equal(t, 1, h.requestCount("lemmy.world", "/media/i0.png"), "the spoilered image is not fetched by the edit")
		assert.Equal(t, []imageSource{}, recordImageSources(t, h, galleryPostID))
	})

	t.Run("removed from the body", func(t *testing.T) {
		h, post, _ := store(t)

		post["source"] = map[string]any{"content": "Look", "mediaType": "text/markdown"}
		post["attachment"] = newAttachments()
		record := editGalleryPage(t, h, post)

		require.Equal(t, "Look", record["content"])
		assert.Nil(t, record["embed"], "the record holds no gallery: I is gone from the body and the attachments failed")
		assert.Nil(t, record["facets"])
		assert.Equal(t, []imageSource{}, recordImageSources(t, h, galleryPostID))
	})
}
