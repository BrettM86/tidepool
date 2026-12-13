package materialize

import (
	"crypto/rand"
	"encoding/base64"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// longQueryImageURL is https://lemmy.world<path> with a query string of
// 4000 random base64url characters, as a presigned CDN URL carries: too
// long, and too incompressible, for a btree index entry (about 2704 bytes).
// The test origin serves by path, so the query does not change the image.
func longQueryImageURL(t *testing.T, path string) string {
	t.Helper()
	random := make([]byte, 3000)
	_, err := rand.Read(random)
	require.NoError(t, err)
	return "https://lemmy.world" + path + "?sig=" + base64.RawURLEncoding.EncodeToString(random)
}

// A gallery image whose source URL is about 4 KB, over the btree entry
// limit, bridges with its record_image_sources row: the key holds the URL's
// sha256, so the commit does not fail and no image is left without a row.
func TestPostGalleryLongSourceURLCommitsWithSourceRow(t *testing.T) {
	t.Run("image attachment", func(t *testing.T) {
		h := newHarness(t)
		h.serveLemmyWorldFixtures()
		serveGalleryMedia(t, h, map[string]int{"/media/a.png": 10})
		longURL := longQueryImageURL(t, "/media/a.png")
		require.Greater(t, len(longURL), 4000)

		record := materializeGalleryPage(t, h, galleryPage("Look",
			map[string]any{"type": "Image", "href": longURL, "name": "attachment alt"}))

		assert.Equal(t, "Look", record["content"])
		assert.Equal(t, []galleryImage{{Alt: "attachment alt", Width: 10, Height: 20}}, recordGallery(t, record))
		cids := galleryCIDs(t, record)
		require.Len(t, cids, 1, "the gallery image carries its blob")
		assert.Equal(t, []imageSource{{CID: cids[0], URL: longURL}}, recordImageSources(t, h, galleryPostID),
			"the long URL has its row")
	})

	t.Run("inline image", func(t *testing.T) {
		h := newHarness(t)
		h.serveLemmyWorldFixtures()
		serveGalleryMedia(t, h, map[string]int{"/media/a.png": 10, "/media/i0.png": 11})
		longURL := longQueryImageURL(t, "/media/i0.png")

		// Rendered "Look x": "x" [5,6).
		record := materializeGalleryPage(t, h, galleryPage("Look ![x]("+longURL+")",
			imageAttachment("/media/a.png", "attachment alt")))

		assert.Equal(t, "Look x", record["content"])
		assert.Equal(t, []galleryImage{
			{Alt: "attachment alt", Width: 10, Height: 20},
			{Alt: "x", Width: 11, Height: 20},
		}, recordGallery(t, record))
		assert.JSONEq(t, `[`+facetJSONAt(5, 6, imageFeatureJSON(1))+`]`, recordFacetsJSON(t, record))
		cids := galleryCIDs(t, record)
		require.Len(t, cids, 2)
		assert.ElementsMatch(t, []imageSource{
			{CID: cids[0], URL: "https://lemmy.world/media/a.png"},
			{CID: cids[1], URL: longURL},
		}, recordImageSources(t, h, galleryPostID), "both URLs have a row")
		assertPassesCovesImageRules(t, record)
	})
}

// Stored attachments [A, B], B's URL about 4 KB. An unchanged edit where A
// fetches and B answers 503 keeps B's held blob at index 1, found by its
// source row.
func TestPostGalleryEditCarriesLongURLAttachmentByItsRow(t *testing.T) {
	h := newHarness(t)
	h.serveLemmyWorldFixtures()
	statuses := serveSwitchableGalleryMedia(t, h, map[string]int{"/media/a.png": 10, "/media/b.png": 12})
	longURL := longQueryImageURL(t, "/media/b.png")

	post := galleryPage("Look",
		imageAttachment("/media/a.png", "a alt"),
		map[string]any{"type": "Image", "href": longURL, "name": "b alt"})
	first := materializeGalleryPage(t, h, post)
	require.Equal(t, []galleryImage{
		{Alt: "a alt", Width: 10, Height: 20},
		{Alt: "b alt", Width: 12, Height: 20},
	}, recordGallery(t, first))
	firstRefs := galleryBlobRefs(t, first)

	statuses["/media/b.png"].Store(http.StatusServiceUnavailable)
	record := editGalleryPage(t, h, post)

	assert.Equal(t, "an edited gallery post", record["title"])
	assert.Equal(t, []galleryImage{
		{Alt: "a alt", Width: 10, Height: 20},
		{Alt: "b alt", Width: 12, Height: 20},
	}, recordGallery(t, record))
	assert.Equal(t, firstRefs, galleryBlobRefs(t, record), "A refetched to the same blob, B's held blob kept")
	cids := galleryCIDs(t, record)
	require.Len(t, cids, 2)
	assert.ElementsMatch(t, []imageSource{
		{CID: cids[0], URL: "https://lemmy.world/media/a.png"},
		{CID: cids[1], URL: longURL},
	}, recordImageSources(t, h, galleryPostID))
	assertPassesCovesImageRules(t, record)
}

// Two image attachments with one href give two gallery images with one CID
// and a single source row: the duplicate (cid, url) row does not fail the
// commit.
func TestPostGalleryDuplicateAttachmentHrefStoresOneSourceRow(t *testing.T) {
	const href = "https://lemmy.world/media/a.png"
	h := newHarness(t)
	h.serveLemmyWorldFixtures()
	serveGalleryMedia(t, h, map[string]int{"/media/a.png": 10})

	record := materializeGalleryPage(t, h, galleryPage("Look",
		imageAttachment("/media/a.png", "first"), imageAttachment("/media/a.png", "second")))

	assert.Equal(t, []galleryImage{
		{Alt: "first", Width: 10, Height: 20},
		{Alt: "second", Width: 10, Height: 20},
	}, recordGallery(t, record))
	cids := galleryCIDs(t, record)
	require.Len(t, cids, 2)
	require.Equal(t, cids[0], cids[1], "one href, one CID")
	assert.Equal(t, []imageSource{{CID: cids[0], URL: href}}, recordImageSources(t, h, galleryPostID))
	assertPassesCovesImageRules(t, record)
}
