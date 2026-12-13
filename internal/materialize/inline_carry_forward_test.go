package materialize

import (
	"context"
	"encoding/json"
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/testutil"
)

// Inline image carry-forward on edit (chunk 04). The materializer records,
// per committed post, the source URL of every gallery image it holds in
// record_image_sources (did, "collection/rkey", cid, source_url). On an
// edit, an inline image whose fetch fails transiently (5xx) reuses the held
// image its URL row names, placed at its new range; 404/410 at origin and a
// missing row leave today's link facet. Each test first asserts the stored
// layout, then edits while the origin fails, so a gallery CID equal to the
// stored record's can only be the held blob. Fixture conventions are
// post_gallery_test.go's; switchable origins are post_gallery_edit_test.go's.

// imageSource is one record_image_sources row as the test reads it.
type imageSource struct {
	CID string
	URL string
}

// recordImageSources is the record_image_sources rows of apID's record,
// ordered by cid then source_url.
func recordImageSources(t *testing.T, h *harness, apID string) []imageSource {
	t.Helper()
	mapping, err := h.objects.GetByAPID(context.Background(), apID)
	require.NoError(t, err)
	rows, err := testutil.DB(t).Query(
		`SELECT cid, source_url FROM record_image_sources WHERE did = $1 AND path = $2 ORDER BY cid, source_url`,
		mapping.DID, mapping.Collection+"/"+mapping.RKey)
	require.NoError(t, err)
	defer func() { _ = rows.Close() }()
	out := []imageSource{}
	for rows.Next() {
		var row imageSource
		require.NoError(t, rows.Scan(&row.CID, &row.URL))
		out = append(out, row)
	}
	require.NoError(t, rows.Err())
	return out
}

// clearRecordImageSources deletes the record_image_sources rows of apID's
// record, so it reads as a record stored before the table existed, whose
// attachments carry by the D5 layout position.
func clearRecordImageSources(t *testing.T, h *harness, apID string) {
	t.Helper()
	mapping, err := h.objects.GetByAPID(context.Background(), apID)
	require.NoError(t, err)
	_, err = testutil.DB(t).Exec(`DELETE FROM record_image_sources WHERE did = $1 AND path = $2`,
		mapping.DID, mapping.Collection+"/"+mapping.RKey)
	require.NoError(t, err)
}

// galleryCIDs is the blob CID of each image in the record's gallery, in
// order.
func galleryCIDs(t *testing.T, record map[string]any) []string {
	t.Helper()
	cids := []string{}
	for _, image := range recordGalleryRefs(t, record) {
		var blob struct {
			Ref struct {
				Link string `json:"$link"`
			} `json:"ref"`
		}
		require.NoError(t, json.Unmarshal(image.Image, &blob))
		require.NotEmpty(t, blob.Ref.Link, "gallery image carries a blob CID")
		cids = append(cids, blob.Ref.Link)
	}
	return cids
}

// reEditGalleryPage re-delivers post as a further edit stamped updated.
func reEditGalleryPage(t *testing.T, h *harness, post map[string]any, updated string) map[string]any {
	t.Helper()
	post["updated"] = updated
	return materializeGalleryPage(t, h, post)
}

const (
	carryAttachmentURL = "https://lemmy.world/media/a.png"
	carryInlineURL     = "https://lemmy.world/media/i0.png"
)

// storeAttachmentAndInline stores [A, I]: attachment A (width 10) and
// inline "![x](I)" (width 11) placed at index 1, and returns the post, the
// stored record and the origin status switches.
func storeAttachmentAndInline(t *testing.T, h *harness, alt string) (map[string]any, map[string]any, map[string]*atomic.Int32) {
	t.Helper()
	statuses := serveSwitchableGalleryMedia(t, h, map[string]int{"/media/a.png": 10, "/media/i0.png": 11, "/media/a2.png": 12, "/media/a3.png": 13, "/media/a4.png": 14})
	// Rendered "Look <alt>": alt at [5, 5+len(alt)).
	post := galleryPage("Look !["+alt+"]("+carryInlineURL+")", imageAttachment("/media/a.png", "attachment alt"))
	first := materializeGalleryPage(t, h, post)
	require.Equal(t, "Look "+alt, first["content"])
	require.Equal(t, []int{10, 11}, galleryWidths(t, first), "stored gallery is [A, I]")
	require.JSONEq(t, `[`+facetJSONAt(5, 5+len(alt), imageFeatureJSON(1))+`]`, recordFacetsJSON(t, first),
		"stored record places I at index 1")
	return post, first, statuses
}

// B1 (acceptance): an edit moves the placed inline image to another
// paragraph while its URL fails transiently; the held blob stays in the
// gallery and its #image facet covers the new range.
func TestInlineCarryTransientFailureKeepsHeldBlobAtNewRange(t *testing.T) {
	for _, code := range []int{http.StatusInternalServerError, http.StatusServiceUnavailable} {
		t.Run(http.StatusText(code), func(t *testing.T) {
			h := newHarness(t)
			h.serveLemmyWorldFixtures()
			post, first, statuses := storeAttachmentAndInline(t, h, "x")
			held := galleryCIDs(t, first)

			statuses["/media/i0.png"].Store(int32(code))
			// Rendered "Look\n\nNow x": "x" [10,11).
			post["source"] = map[string]any{"content": "Look\n\nNow ![x](" + carryInlineURL + ")", "mediaType": "text/markdown"}
			record := editGalleryPage(t, h, post)

			require.Equal(t, "Look\n\nNow x", record["content"])
			assert.JSONEq(t, `[`+facetJSONAt(10, 11, imageFeatureJSON(1))+`]`, recordFacetsJSON(t, record),
				"the held inline image is placed at its new range")
			assert.Equal(t, []galleryImage{
				{Alt: "attachment alt", Width: 10, Height: 20},
				{Alt: "x", Width: 11, Height: 20},
			}, recordGallery(t, record))
			assert.Equal(t, held, galleryCIDs(t, record), "index 1 holds I's held blob")
			assertPassesCovesImageRules(t, record)
		})
	}
}

// B2: the same edit with I removed at origin (404, 410) leaves today's link
// facet; I's CID is no longer referenced and its source row is gone.
func TestInlineCarryRemovedAtOriginFallsBackToLink(t *testing.T) {
	for _, code := range []int{http.StatusNotFound, http.StatusGone} {
		t.Run(http.StatusText(code), func(t *testing.T) {
			h := newHarness(t)
			h.serveLemmyWorldFixtures()
			post, first, statuses := storeAttachmentAndInline(t, h, "x")
			held := galleryCIDs(t, first)
			require.Len(t, held, 2)

			statuses["/media/i0.png"].Store(int32(code))
			post["source"] = map[string]any{"content": "Look\n\nNow ![x](" + carryInlineURL + ")", "mediaType": "text/markdown"}
			record := editGalleryPage(t, h, post)

			require.Equal(t, "Look\n\nNow x", record["content"])
			assert.JSONEq(t, `[`+facetJSONAt(10, 11, linkFeatureJSON(carryInlineURL))+`]`, recordFacetsJSON(t, record))
			assert.Equal(t, []string{held[0]}, galleryCIDs(t, record), "only A's blob remains")
			assert.NotContains(t, recordBlobRefCIDs(t, h, galleryPostID), held[1], "I's CID is not referenced")
			assert.Equal(t, []imageSource{{CID: held[0], URL: carryAttachmentURL}},
				recordImageSources(t, h, galleryPostID), "source rows describe the committed gallery")
		})
	}
}

// B4: two inline uses with identical alts and different bytes, stored
// [U1, U2]. The edit swaps their order; U2 fails transiently and U1 serves.
// U2's placement, now first, gets U2's held blob: not the first held image
// with a matching alt, nor the held image at its placement's position.
func TestInlineCarryIdenticalAltsCarryByURL(t *testing.T) {
	h := newHarness(t)
	h.serveLemmyWorldFixtures()
	statuses := serveSwitchableGalleryMedia(t, h, map[string]int{"/media/i0.png": 11, "/media/i1.png": 12})

	// Rendered "same same": first [0,4), second [5,9).
	post := galleryPage(inlineImagesBody("lemmy.world", "same", "same"))
	first := materializeGalleryPage(t, h, post)
	require.Equal(t, "same same", first["content"])
	require.Equal(t, []int{11, 12}, galleryWidths(t, first), "stored gallery is [U1, U2]")
	held := galleryCIDs(t, first)
	require.Len(t, held, 2)
	require.NotEqual(t, held[0], held[1])

	statuses["/media/i1.png"].Store(http.StatusBadGateway)
	// Rendered "same same": U2 [0,4), U1 [5,9).
	post["source"] = map[string]any{
		"content":   "![same](https://lemmy.world/media/i1.png) ![same](https://lemmy.world/media/i0.png)",
		"mediaType": "text/markdown",
	}
	record := editGalleryPage(t, h, post)

	require.Equal(t, "same same", record["content"])
	assert.JSONEq(t, `[`+
		facetJSONAt(0, 4, imageFeatureJSON(0))+`,`+
		facetJSONAt(5, 9, imageFeatureJSON(1))+`]`,
		recordFacetsJSON(t, record))
	assert.Equal(t, []int{12, 11}, galleryWidths(t, record), "U2 carried first, U1 fetched second")
	assert.Equal(t, []string{held[1], held[0]}, galleryCIDs(t, record), "U2's placement holds U2's held blob")
	assertPassesCovesImageRules(t, record)
}

// B5: two URLs serving identical bytes give two source rows with one CID;
// an edit with A transient and B removed at origin places C for A, leaves
// B a link and keeps only A's row.
func TestInlineCarrySharedCIDRowsPerURL(t *testing.T) {
	const (
		urlA = "https://lemmy.world/media/ia.png"
		urlB = "https://lemmy.world/media/ib.png"
	)
	h := newHarness(t)
	h.serveLemmyWorldFixtures()
	// Same width: identical PNG bytes, so one CID.
	statuses := serveSwitchableGalleryMedia(t, h, map[string]int{"/media/ia.png": 10, "/media/ib.png": 10})

	// Rendered "a b": a [0,1), b [2,3).
	post := galleryPage("![a](" + urlA + ") ![b](" + urlB + ")")
	first := materializeGalleryPage(t, h, post)
	require.Equal(t, "a b", first["content"])
	require.JSONEq(t, `[`+
		facetJSONAt(0, 1, imageFeatureJSON(0))+`,`+
		facetJSONAt(2, 3, imageFeatureJSON(1))+`]`,
		recordFacetsJSON(t, first), "stored record places a at 0 and b at 1")
	held := galleryCIDs(t, first)
	require.Len(t, held, 2)
	require.Equal(t, held[0], held[1], "A and B share CID C")
	c := held[0]

	assert.Equal(t, []imageSource{{CID: c, URL: urlA}, {CID: c, URL: urlB}},
		recordImageSources(t, h, galleryPostID), "one row per source URL")

	statuses["/media/ia.png"].Store(http.StatusServiceUnavailable)
	statuses["/media/ib.png"].Store(http.StatusNotFound)
	record := editGalleryPage(t, h, post)

	assert.JSONEq(t, `[`+
		facetJSONAt(0, 1, imageFeatureJSON(0))+`,`+
		facetJSONAt(2, 3, linkFeatureJSON(urlB))+`]`,
		recordFacetsJSON(t, record))
	assert.Equal(t, []string{c}, galleryCIDs(t, record), "C is placed for A")
	assert.Equal(t, []imageSource{{CID: c, URL: urlA}}, recordImageSources(t, h, galleryPostID))
	assertPassesCovesImageRules(t, record)
}

// B6b: a record whose inline image is a link with no source row has
// nothing to carry: a transient failure keeps the link; a later edit whose
// fetch succeeds places the image.
func TestInlineCarryWithoutSourceRowKeepsLink(t *testing.T) {
	h := newHarness(t)
	h.serveLemmyWorldFixtures()
	statuses := serveSwitchableGalleryMedia(t, h, map[string]int{"/media/i0.png": 11})

	statuses["/media/i0.png"].Store(http.StatusInternalServerError)
	// Rendered "Look x": "x" [5,6).
	post := galleryPage("Look ![x](" + carryInlineURL + ")")
	first := materializeGalleryPage(t, h, post)
	require.Equal(t, "Look x", first["content"])
	require.JSONEq(t, `[`+facetJSONAt(5, 6, linkFeatureJSON(carryInlineURL))+`]`, recordFacetsJSON(t, first),
		"stored record keeps I as a link")
	assert.Empty(t, recordImageSources(t, h, galleryPostID), "the record has no source rows")

	// Rendered "Look\n\nNow x": "x" [10,11).
	post["source"] = map[string]any{"content": "Look\n\nNow ![x](" + carryInlineURL + ")", "mediaType": "text/markdown"}
	record := editGalleryPage(t, h, post)
	require.Equal(t, "Look\n\nNow x", record["content"])
	assert.JSONEq(t, `[`+facetJSONAt(10, 11, linkFeatureJSON(carryInlineURL))+`]`, recordFacetsJSON(t, record),
		"nothing held: still a link")
	assert.Nil(t, record["embed"])

	statuses["/media/i0.png"].Store(0)
	record = reEditGalleryPage(t, h, post, "2026-12-01T10:10:00.000000Z")
	assert.JSONEq(t, `[`+facetJSONAt(10, 11, imageFeatureJSON(0))+`]`, recordFacetsJSON(t, record),
		"a fetch that succeeds places the image")
	assert.Equal(t, []int{11}, galleryWidths(t, record))
	assertPassesCovesImageRules(t, record)
}

// A record stored before record_image_sources existed holds [A, I] but has
// no source rows. An edit that moves I while I fails transiently and A
// serves leaves I a link: no held image is reused for I without a row
// naming I's URL.
func TestInlineCarryHeldImagesWithoutSourceRowsKeepLink(t *testing.T) {
	h := newHarness(t)
	h.serveLemmyWorldFixtures()
	post, first, statuses := storeAttachmentAndInline(t, h, "x")
	held := galleryCIDs(t, first)
	require.Len(t, held, 2)

	mapping, err := h.objects.GetByAPID(context.Background(), galleryPostID)
	require.NoError(t, err)
	_, err = testutil.DB(t).Exec(`DELETE FROM record_image_sources WHERE did = $1 AND path = $2`,
		mapping.DID, mapping.Collection+"/"+mapping.RKey)
	require.NoError(t, err)
	require.Empty(t, recordImageSources(t, h, galleryPostID), "record stored before the table existed")

	statuses["/media/i0.png"].Store(http.StatusInternalServerError)
	// Rendered "Look\n\nNow x": "x" [10,11).
	post["source"] = map[string]any{"content": "Look\n\nNow ![x](" + carryInlineURL + ")", "mediaType": "text/markdown"}
	record := editGalleryPage(t, h, post)

	require.Equal(t, "Look\n\nNow x", record["content"])
	assert.JSONEq(t, `[`+facetJSONAt(10, 11, linkFeatureJSON("https://lemmy.world/media/i0.png"))+`]`,
		recordFacetsJSON(t, record), "no row names I: today's link facet")
	assert.Equal(t, []galleryImage{{Alt: "attachment alt", Width: 10, Height: 20}}, recordGallery(t, record),
		"the gallery holds only A's image")
	assert.NotContains(t, galleryCIDs(t, record), held[1], "I's held blob is not reused")
}

// B11: stored [A, I]; an edit replaces the attachment with three new ones
// that all fail transiently (3 attachments over 2 held images: none maps,
// so today's code restores the held gallery wholesale) and moves I. The fallback must not override I's own decision: removed at
// origin drops it to the link, a transient failure carries it to its new
// range.
func TestInlineCarryWholeGalleryFallbackHonorsInlineDecisions(t *testing.T) {
	for _, tc := range []struct {
		name      string
		inlineErr int
		// carried: I's held blob is placed at the new range; otherwise I is
		// the link and its CID is not in the record.
		carried bool
	}{
		{name: "inline 404", inlineErr: http.StatusNotFound},
		{name: "inline 503", inlineErr: http.StatusServiceUnavailable, carried: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			h.serveLemmyWorldFixtures()
			post, first, statuses := storeAttachmentAndInline(t, h, "cat")
			held := galleryCIDs(t, first)
			require.Len(t, held, 2)

			for _, path := range []string{"/media/a2.png", "/media/a3.png", "/media/a4.png"} {
				statuses[path].Store(http.StatusServiceUnavailable)
			}
			statuses["/media/i0.png"].Store(int32(tc.inlineErr))
			// Rendered "Look\n\nMoved cat": "cat" [12,15).
			post["source"] = map[string]any{"content": "Look\n\nMoved ![cat](" + carryInlineURL + ")", "mediaType": "text/markdown"}
			post["attachment"] = []any{
				imageAttachment("/media/a2.png", "second"),
				imageAttachment("/media/a3.png", "third"),
				imageAttachment("/media/a4.png", "fourth"),
			}
			record := editGalleryPage(t, h, post)

			require.Equal(t, "Look\n\nMoved cat", record["content"])
			if tc.carried {
				assert.JSONEq(t, `[`+facetJSONAt(12, 15, imageFeatureJSON(1))+`]`, recordFacetsJSON(t, record),
					"I's held blob is placed at its new range")
				assert.Equal(t, held, galleryCIDs(t, record))
				assert.ElementsMatch(t, []imageSource{{CID: held[0], URL: carryAttachmentURL}, {CID: held[1], URL: carryInlineURL}},
					recordImageSources(t, h, galleryPostID), "the fallback keeps A's row and I's row")
				assertPassesCovesImageRules(t, record)

				// A second edit under the same failures carries I again by
				// the row the first edit kept.
				record = reEditGalleryPage(t, h, post, "2026-12-01T10:10:00.000000Z")
				assert.JSONEq(t, `[`+facetJSONAt(12, 15, imageFeatureJSON(1))+`]`, recordFacetsJSON(t, record),
					"I is still carried on the second edit")
				assert.Equal(t, held, galleryCIDs(t, record))
				assert.ElementsMatch(t, []imageSource{{CID: held[0], URL: carryAttachmentURL}, {CID: held[1], URL: carryInlineURL}},
					recordImageSources(t, h, galleryPostID))
				return
			}
			assert.JSONEq(t, `[`+facetJSONAt(12, 15, linkFeatureJSON(carryInlineURL))+`]`, recordFacetsJSON(t, record))
			assert.NotContains(t, galleryCIDs(t, record), held[1], "I removed at origin is not kept by the fallback")
			assert.NotContains(t, recordBlobRefCIDs(t, h, galleryPostID), held[1])
			assert.Equal(t, []imageSource{{CID: held[0], URL: carryAttachmentURL}}, recordImageSources(t, h, galleryPostID),
				"only A's row is kept")
		})
	}
}

// Stored [A] where A's URL is also used inline (placed at 0). An edit while A
// answers 404 drops A; the Page's thumbnail must not replace the image the
// record held, since it is another file under a CID no withhold covers.
func TestInlineCarryRemovedAttachmentAlsoUsedInlineTakesNoThumbnail(t *testing.T) {
	h := newHarness(t)
	h.serveLemmyWorldFixtures()
	statuses := serveSwitchableGalleryMedia(t, h, map[string]int{"/media/a.png": 10, "/media/thumb.png": 50})

	// Rendered "Look x": "x" [5,6).
	post := galleryPage("Look ![x]("+carryAttachmentURL+")", imageAttachment("/media/a.png", "attachment alt"))
	post["image"] = map[string]any{"type": "Image", "url": "https://lemmy.world/media/thumb.png"}
	first := materializeGalleryPage(t, h, post)
	require.Equal(t, "Look x", first["content"])
	require.Equal(t, []int{10}, galleryWidths(t, first), "stored gallery is [A]")
	require.JSONEq(t, `[`+facetJSONAt(5, 6, imageFeatureJSON(0))+`]`, recordFacetsJSON(t, first),
		"stored record places A at index 0")

	statuses["/media/a.png"].Store(http.StatusNotFound)
	record := editGalleryPage(t, h, post)

	assert.Nil(t, record["embed"], "the thumbnail does not replace the image the record held")
	assert.JSONEq(t, `[`+facetJSONAt(5, 6, linkFeatureJSON(carryAttachmentURL))+`]`, recordFacetsJSON(t, record))
	assert.Empty(t, recordImageSources(t, h, galleryPostID))
}

// Stored [I0, A1] with source rows: attachment A0 failed when the record was
// stored, so I0 took index 0. An edit while A0 still fails transiently does
// not carry I0's blob for A0 by layout position (no row names A0's URL);
// I0 removed at origin on a later edit then leaves the record.
func TestInlineCarryFailedFirstAttachmentDoesNotTakeInlineImage(t *testing.T) {
	const a1URL = "https://lemmy.world/media/a2.png"
	h := newHarness(t)
	h.serveLemmyWorldFixtures()
	statuses := serveSwitchableGalleryMedia(t, h, map[string]int{"/media/a.png": 10, "/media/a2.png": 12, "/media/i0.png": 11})
	statuses["/media/a.png"].Store(http.StatusServiceUnavailable)

	// Rendered "Look x": "x" [5,6).
	post := galleryPage("Look ![x]("+carryInlineURL+")",
		imageAttachment("/media/a.png", "first"),
		imageAttachment("/media/a2.png", "second"))
	first := materializeGalleryPage(t, h, post)
	require.Equal(t, "Look x", first["content"])
	want := []galleryImage{{Alt: "x", Width: 11, Height: 20}, {Alt: "second", Width: 12, Height: 20}}
	require.Equal(t, want, recordGallery(t, first), "stored gallery is [I0, A1]")
	require.JSONEq(t, `[`+facetJSONAt(5, 6, imageFeatureJSON(0))+`]`, recordFacetsJSON(t, first))
	held := galleryCIDs(t, first)
	require.Len(t, held, 2)
	require.ElementsMatch(t, []imageSource{{CID: held[0], URL: carryInlineURL}, {CID: held[1], URL: a1URL}},
		recordImageSources(t, h, galleryPostID), "the record has source rows")

	record := editGalleryPage(t, h, post)

	assert.Equal(t, want, recordGallery(t, record), "A0 holds no image; I0 is not carried under A0's alt")
	assert.Equal(t, held, galleryCIDs(t, record), "I0's blob appears once")
	assert.JSONEq(t, `[`+facetJSONAt(5, 6, imageFeatureJSON(0))+`]`, recordFacetsJSON(t, record))
	assert.ElementsMatch(t, []imageSource{{CID: held[0], URL: carryInlineURL}, {CID: held[1], URL: a1URL}},
		recordImageSources(t, h, galleryPostID), "no row names I0's blob for A0's URL")

	statuses["/media/i0.png"].Store(http.StatusNotFound)
	record = reEditGalleryPage(t, h, post, "2026-12-01T10:10:00.000000Z")

	assert.Equal(t, []galleryImage{{Alt: "second", Width: 12, Height: 20}}, recordGallery(t, record),
		"I0 removed at origin leaves the record")
	assert.JSONEq(t, `[`+facetJSONAt(5, 6, linkFeatureJSON(carryInlineURL))+`]`, recordFacetsJSON(t, record))
	assert.NotContains(t, recordBlobRefCIDs(t, h, galleryPostID), held[0], "I0's CID is not referenced")
	assert.Equal(t, []imageSource{{CID: held[1], URL: a1URL}}, recordImageSources(t, h, galleryPostID))
}

// Stored [I0..I7], all placed. An edit puts a new inline image N first that
// answers 404 and fails I0..I7 transiently: N and I0..I6 use the 8 inline
// fetch attempts, and I7, never tried, still keeps the image its row names
// instead of dropping to a link.
func TestInlineCarryUntriedPlacementAfterAttemptCapKeepsHeldImage(t *testing.T) {
	h := newHarness(t)
	h.serveLemmyWorldFixtures()
	widths := map[string]int{"/media/n0.png": 30}
	for k := 0; k < 8; k++ {
		widths["/media/i"+string(rune('0'+k))+".png"] = 11 + k
	}
	statuses := serveSwitchableGalleryMedia(t, h, widths)

	// Rendered "a b c d e f g h": alt k at [2k, 2k+1).
	post := galleryPage(inlineImagesBody("lemmy.world", "a", "b", "c", "d", "e", "f", "g", "h"))
	first := materializeGalleryPage(t, h, post)
	require.Equal(t, "a b c d e f g h", first["content"])
	require.Equal(t, []int{11, 12, 13, 14, 15, 16, 17, 18}, galleryWidths(t, first), "stored gallery is [I0..I7]")
	held := galleryCIDs(t, first)
	require.Len(t, held, 8)

	statuses["/media/n0.png"].Store(http.StatusNotFound)
	for k := 0; k < 8; k++ {
		statuses["/media/i"+string(rune('0'+k))+".png"].Store(http.StatusServiceUnavailable)
	}
	// Rendered "n a b c d e f g h": n [0,1), alt k at [2k+2, 2k+3).
	post["source"] = map[string]any{
		"content":   "![n](https://lemmy.world/media/n0.png) " + inlineImagesBody("lemmy.world", "a", "b", "c", "d", "e", "f", "g", "h"),
		"mediaType": "text/markdown",
	}
	record := editGalleryPage(t, h, post)

	require.Equal(t, "n a b c d e f g h", record["content"])
	assert.JSONEq(t, `[`+
		facetJSONAt(0, 1, linkFeatureJSON("https://lemmy.world/media/n0.png"))+`,`+
		facetJSONAt(2, 3, imageFeatureJSON(0))+`,`+
		facetJSONAt(4, 5, imageFeatureJSON(1))+`,`+
		facetJSONAt(6, 7, imageFeatureJSON(2))+`,`+
		facetJSONAt(8, 9, imageFeatureJSON(3))+`,`+
		facetJSONAt(10, 11, imageFeatureJSON(4))+`,`+
		facetJSONAt(12, 13, imageFeatureJSON(5))+`,`+
		facetJSONAt(14, 15, imageFeatureJSON(6))+`,`+
		facetJSONAt(16, 17, imageFeatureJSON(7))+`]`,
		recordFacetsJSON(t, record))
	assert.Equal(t, []int{11, 12, 13, 14, 15, 16, 17, 18}, galleryWidths(t, record))
	assert.Equal(t, held, galleryCIDs(t, record), "every held inline image is kept, I7 included")
	assertPassesCovesImageRules(t, record)
}
