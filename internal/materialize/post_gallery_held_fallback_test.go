package materialize

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Stored [A0, A1] with no inline images, in a record stored without source
// rows. An edit adds attachment A2 and an
// inline image I0 that serves, while A0, A1 and A2 answer 503. With 3
// attachments and 2 held images no held image maps to an attachment, so
// none of the attachments yields an image: the record keeps every image it
// holds, with their stored alts, and I0, though it fetched, stays a link
// rather than being placed over an unrelated held image.
func TestPostGalleryEditKeepsHeldImagesWhenAttachmentsFail(t *testing.T) {
	const inlineURL = "https://lemmy.world/media/i0.png"
	h := newHarness(t)
	h.serveLemmyWorldFixtures()
	statuses := serveSwitchableGalleryMedia(t, h, map[string]int{
		"/media/a0.png": 10, "/media/a1.png": 11, "/media/a2.png": 12, "/media/i0.png": 30,
	})

	a0 := imageAttachment("/media/a0.png", "first")
	a1 := imageAttachment("/media/a1.png", "second")
	a2 := imageAttachment("/media/a2.png", "third")
	post := galleryPage("No inline images here.", a0, a1)
	first := materializeGalleryPage(t, h, post)
	require.Equal(t, []galleryImage{
		{Alt: "first", Width: 10, Height: 20},
		{Alt: "second", Width: 11, Height: 20},
	}, recordGallery(t, first), "stored gallery is [A0, A1]")
	require.Empty(t, recordFacets(first), "the stored record has no facets")
	held := galleryBlobRefs(t, first)
	require.Len(t, held, 2)
	clearRecordImageSources(t, h, galleryPostID)

	for _, path := range []string{"/media/a0.png", "/media/a1.png", "/media/a2.png"} {
		statuses[path].Store(http.StatusServiceUnavailable)
	}
	// Rendered "Look cat": "cat" [5,8).
	post["source"] = map[string]any{"content": "Look ![cat](" + inlineURL + ")", "mediaType": "text/markdown"}
	post["attachment"] = []any{a0, a1, a2}
	record := editGalleryPage(t, h, post)

	require.Equal(t, "Look cat", record["content"])
	embed, ok := record["embed"].(map[string]any)
	require.True(t, ok, "the edited post keeps an embed")
	assert.Equal(t, "social.coves.embed.images", embed["$type"])
	assert.Equal(t, []galleryImage{
		{Alt: "first", Width: 10, Height: 20},
		{Alt: "second", Width: 11, Height: 20},
	}, recordGallery(t, record), "the held images are kept with their stored alts; I0 is not added")
	assert.Equal(t, held, galleryBlobRefs(t, record), "the gallery holds A0's and A1's held blobs")
	assert.JSONEq(t, `[`+facetJSONAt(5, 8, linkFeatureJSON(inlineURL))+`]`, recordFacetsJSON(t, record),
		"I0 stays a link")
	assertPassesCovesImageRules(t, record)
}
