package materialize

import (
	"fmt"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A direct post stored with attachments [A, A] (one href, as a PieFed
// gallery can carry) is edited to add 7 inline images whose origin answers
// 503 while A now answers 404. Attachment 0 fetches A and learns it was
// removed at origin; the 7 inline fetches use up the 8-attempt cap, so
// attachment 1 is past the cap. It must not carry A's held image: the
// origin removed it earlier in the same pass.
func TestDirectPostEditPastCapDoesNotCarryDuplicateHrefRemovedAtOrigin(t *testing.T) {
	const href = "https://lemmy.test/media/a-0.png"
	h := newHarness(t)
	h.serveDirectMediaAuthor()
	widths := map[string]int{"/media/a-0.png": 10}
	for k := range 7 {
		widths[fmt.Sprintf("/media/i%d.png", k)] = 30 + k
	}
	statuses := serveSwitchableGalleryMedia(t, h, widths)

	post := directGalleryPage(t, "No inline images yet.", 2)
	post["attachment"] = []any{
		map[string]any{"type": "Image", "url": href},
		map[string]any{"type": "Image", "url": href},
	}
	first := writeDirectGalleryPage(t, h, post)
	require.Equal(t, []int{10, 10}, galleryWidths(t, first), "stored gallery is [A, A]")
	held := galleryCIDs(t, first)
	require.Len(t, held, 2)
	require.Equal(t, held[0], held[1], "one href, one CID")
	removed := held[0]
	require.Equal(t, []imageSource{{CID: removed, URL: href}}, recordImageSources(t, h, post["id"].(string)),
		"A has one source row")

	statuses["/media/a-0.png"].Store(http.StatusNotFound)
	for k := range 7 {
		statuses[fmt.Sprintf("/media/i%d.png", k)].Store(http.StatusServiceUnavailable)
	}
	// Rendered "a b c d e f g": each alt one byte at 2k.
	editNoteMarkdown(post, inlineImagesBody("lemmy.test", "a", "b", "c", "d", "e", "f", "g"))
	record := writeDirectGalleryPage(t, h, post)

	require.Equal(t, "a b c d e f g", record["content"])
	assert.Equal(t, 3, h.requestCount("lemmy.test", "/media/a-0.png"),
		"two fetches by the first write; in the edit attachment 0 fetches A, attachment 1 is past the cap")
	for k := range 7 {
		assert.Equal(t, 1, h.requestCount("lemmy.test", fmt.Sprintf("/media/i%d.png", k)), "inline %d is tried once", k)
	}
	assert.NotContains(t, galleryCIDs(t, record), removed, "the image removed at origin leaves the gallery")
	assert.Equal(t, []imageSource{}, recordImageSources(t, h, post["id"].(string)), "A's source row is gone")
	assertPassesCovesImageRules(t, record)
}
