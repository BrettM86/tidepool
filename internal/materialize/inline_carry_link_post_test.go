package materialize

import (
	"image/color"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A link post's body image is carried only by fetchInlineImages' held
// gallery: stored "Look ![x](I)" with a Link attachment, an edit moves the
// image while I fails. A transient failure keeps the held image at the new
// range in the imagesWithAttachment embed; removal at origin leaves the
// external embed alone and a link facet.
func TestInlineCarryLinkPostBodyImageOnEdit(t *testing.T) {
	const (
		articleURL   = "https://example.com/article"
		articleTitle = "An article"
	)
	for _, tc := range []struct {
		name    string
		status  int
		carried bool
	}{
		{name: "503 keeps the held image", status: http.StatusServiceUnavailable, carried: true},
		{name: "404 falls back to the link", status: http.StatusNotFound},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			h.serveLemmyWorldFixtures()
			thumb := linkThumbnailJPEG(t, 4, 3, color.NRGBA{G: 200, A: 255})
			h.mux.HandleFunc("GET /media/thumb.jpg", func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "image/jpeg")
				_, _ = w.Write(thumb)
			})
			statuses := serveSwitchableGalleryMedia(t, h, map[string]int{"/media/i0.png": 11})

			// Rendered "Look x": "x" [5,6).
			post := galleryPage("Look ![x]("+carryInlineURL+")",
				map[string]any{"type": "Link", "href": articleURL, "name": articleTitle})
			post["image"] = map[string]any{"type": "Image", "url": "https://lemmy.world/media/thumb.jpg"}
			first := materializeGalleryPage(t, h, post)
			require.Equal(t, "Look x", first["content"])
			firstEmbed, ok := first["embed"].(map[string]any)
			require.True(t, ok)
			require.Equal(t, "social.coves.embed.imagesWithAttachment", firstEmbed["$type"])
			require.JSONEq(t, `[`+facetJSONAt(5, 6, imageFeatureJSON(0))+`]`, recordFacetsJSON(t, first))
			held := galleryCIDs(t, first)
			require.Len(t, held, 1)
			require.Equal(t, []imageSource{{CID: held[0], URL: carryInlineURL}}, recordImageSources(t, h, galleryPostID))

			statuses["/media/i0.png"].Store(int32(tc.status))
			// Rendered "Look\n\nNow x": "x" [10,11).
			post["source"] = map[string]any{"content": "Look\n\nNow ![x](" + carryInlineURL + ")", "mediaType": "text/markdown"}
			record := editGalleryPage(t, h, post)

			require.Equal(t, "Look\n\nNow x", record["content"])
			embed, ok := record["embed"].(map[string]any)
			require.True(t, ok, "the link post carries an embed, got %v", record["embed"])
			external := embed
			if tc.carried {
				require.Equal(t, "social.coves.embed.imagesWithAttachment", embed["$type"])
				assert.Equal(t, []galleryImage{{Alt: "x", Width: 11, Height: 20}}, recordGallery(t, record))
				assert.Equal(t, held, galleryCIDs(t, record), "the gallery holds I's held blob")
				assert.JSONEq(t, `[`+facetJSONAt(10, 11, imageFeatureJSON(0))+`]`, recordFacetsJSON(t, record))
				assert.Equal(t, []imageSource{{CID: held[0], URL: carryInlineURL}}, recordImageSources(t, h, galleryPostID))
				external, ok = embed["attachment"].(map[string]any)
				require.True(t, ok, "imagesWithAttachment carries its attachment")
			} else {
				assert.JSONEq(t, `[`+facetJSONAt(10, 11, linkFeatureJSON(carryInlineURL))+`]`, recordFacetsJSON(t, record))
				assert.Equal(t, []imageSource{}, recordImageSources(t, h, galleryPostID))
			}
			assert.Equal(t, "social.coves.embed.external", external["$type"])
			link, ok := external["external"].(map[string]any)
			require.True(t, ok, "the external embed carries external")
			assert.Equal(t, articleURL, link["uri"])
			assertPassesCovesImageRules(t, record)
		})
	}
}
