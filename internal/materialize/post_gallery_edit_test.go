package materialize

import (
	"encoding/json"
	"fmt"
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Post galleries, batch 3: attachment carry-forward on edit with the D5
// gallery layout [A0, inline-only images, A1..]. With N current image
// attachments and a held gallery below 8, m = len(held) − N inline-only
// images sit at indices 1..m and attachment i maps to index 0 (i = 0) or
// m + i; at the 8 cap, m is the run of placed indices starting at 1, and
// nothing maps when m + N is below 8 or when m = 0 and N is not 8. A placed
// index maps to attachment i > 0 only when that attachment's URL is also
// used inline. A held
// attachment image is kept on a transient failure (5xx) and dropped on
// removal at origin (404). A held inline-only image is not carried forward.
// Each test first asserts the stored layout, then edits the post while the
// origin fails: a gallery entry whose blob ref equals the first record's
// can then only be the held blob. Fixture conventions are
// post_gallery_test.go's.

// serveSwitchableGalleryMedia serves /media/<name> on every host: each path
// in widths as a PNG of that width and height 20, anything else as a 404.
// Setting a path's returned status makes it answer that status instead.
func serveSwitchableGalleryMedia(t *testing.T, h *harness, widths map[string]int) map[string]*atomic.Int32 {
	t.Helper()
	images := make(map[string][]byte, len(widths))
	statuses := make(map[string]*atomic.Int32, len(widths))
	for path, width := range widths {
		images[path] = pngFixture(t, width, 20)
		statuses[path] = &atomic.Int32{}
	}
	h.mux.HandleFunc("GET /media/", func(w http.ResponseWriter, r *http.Request) {
		body, ok := images[r.URL.Path]
		if !ok {
			http.NotFound(w, r)
			return
		}
		if code := int(statuses[r.URL.Path].Load()); code != 0 {
			http.Error(w, http.StatusText(code), code)
			return
		}
		w.Header().Set("Content-Type", "image/png")
		_, _ = w.Write(body)
	})
	return statuses
}

// editGalleryPage re-delivers post as an edit with a new title and returns
// the record.
func editGalleryPage(t *testing.T, h *harness, post map[string]any) map[string]any {
	t.Helper()
	post["name"] = "an edited gallery post"
	post["updated"] = "2026-12-01T10:05:00.000000Z"
	return materializeGalleryPage(t, h, post)
}

// galleryBlobRefs is the JSON of each blob ref in the record's gallery.
func galleryBlobRefs(t *testing.T, record map[string]any) []string {
	t.Helper()
	refs := []string{}
	for _, image := range recordGalleryRefs(t, record) {
		refs = append(refs, string(image.Image))
	}
	return refs
}

// firstFacetJSON is the record's first facet as JSON.
func firstFacetJSON(t *testing.T, record map[string]any) string {
	t.Helper()
	facets := recordFacets(record)
	require.NotEmpty(t, facets, "the record carries facets")
	raw, err := json.Marshal(facets[0])
	require.NoError(t, err)
	return string(raw)
}

// B10: stored [A, I] with I placed at 1. On an edit, a transient failure of
// A keeps its held blob at index 0; A removed at origin is dropped and I
// moves to index 0; I failing transiently alongside A keeps I's held blob
// at index 1 (URL-keyed carry-forward through record_image_sources).
func TestPostGalleryEditCarriesAttachmentBesideInlineImage(t *testing.T) {
	const inlineURL = "https://lemmy.world/media/i0.png"
	for _, tc := range []struct {
		name          string
		attachmentErr int
		inlineErr     int
		wantGallery   []galleryImage
		// heldAt is the index holding A's held blob, -1 when A is dropped.
		heldAt int
		// inlineHeld asserts I's held blob is kept at index 1.
		inlineHeld bool
		wantFacets string
	}{
		{
			name:          "attachment 502",
			attachmentErr: http.StatusBadGateway,
			wantGallery: []galleryImage{
				{Alt: "attachment alt", Width: 10, Height: 20},
				{Alt: "cat", Width: 11, Height: 20},
			},
			heldAt:     0,
			wantFacets: `[` + facetJSONAt(5, 8, imageFeatureJSON(1)) + `]`,
		},
		{
			name:          "attachment 404",
			attachmentErr: http.StatusNotFound,
			wantGallery:   []galleryImage{{Alt: "cat", Width: 11, Height: 20}},
			heldAt:        -1,
			wantFacets:    `[` + facetJSONAt(5, 8, imageFeatureJSON(0)) + `]`,
		},
		{
			name:          "attachment and inline 503",
			attachmentErr: http.StatusServiceUnavailable,
			inlineErr:     http.StatusServiceUnavailable,
			wantGallery: []galleryImage{
				{Alt: "attachment alt", Width: 10, Height: 20},
				{Alt: "cat", Width: 11, Height: 20},
			},
			heldAt:     0,
			inlineHeld: true,
			wantFacets: `[` + facetJSONAt(5, 8, imageFeatureJSON(1)) + `]`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			h.serveLemmyWorldFixtures()
			statuses := serveSwitchableGalleryMedia(t, h, map[string]int{"/media/a.png": 10, "/media/i0.png": 11})

			// Rendered "Look cat": "cat" [5,8).
			post := galleryPage("Look ![cat]("+inlineURL+")", imageAttachment("/media/a.png", "attachment alt"))
			first := materializeGalleryPage(t, h, post)
			require.Equal(t, "Look cat", first["content"])
			require.Equal(t, []galleryImage{
				{Alt: "attachment alt", Width: 10, Height: 20},
				{Alt: "cat", Width: 11, Height: 20},
			}, recordGallery(t, first), "stored gallery is [A, I]")
			require.JSONEq(t, `[`+facetJSONAt(5, 8, imageFeatureJSON(1))+`]`, recordFacetsJSON(t, first),
				"stored record places I at index 1")
			held := galleryBlobRefs(t, first)

			statuses["/media/a.png"].Store(int32(tc.attachmentErr))
			statuses["/media/i0.png"].Store(int32(tc.inlineErr))
			record := editGalleryPage(t, h, post)

			assert.Equal(t, tc.wantGallery, recordGallery(t, record))
			if tc.heldAt >= 0 {
				refs := galleryBlobRefs(t, record)
				require.Greater(t, len(refs), tc.heldAt)
				assert.Equal(t, held[0], refs[tc.heldAt], "A's held blob is kept")
			}
			if tc.inlineHeld {
				require.Len(t, held, 2)
				refs := galleryBlobRefs(t, record)
				require.Len(t, refs, 2)
				assert.Equal(t, held[1], refs[1], "I's held blob is kept at index 1")
			}
			assert.JSONEq(t, tc.wantFacets, recordFacetsJSON(t, record))
			assertPassesCovesImageRules(t, record)
		})
	}
}

// B11: stored [A] where A's URL is also used inline and placed at 0. An
// edit removes the inline use and keeps attachment A: a transient failure
// keeps A's held blob at index 0, removal at origin drops it. Row: the
// stored record is a link post (imagesWithAttachment with gallery [A]);
// the edit drops the link and the inline use, and the nested gallery's
// held blob is kept for A.
func TestPostGalleryEditCarriesAttachmentAlsoUsedInline(t *testing.T) {
	const imageURL = "https://lemmy.world/media/a.png"
	for _, tc := range []struct {
		name          string
		withLink      bool
		attachmentErr int
		kept          bool
	}{
		{name: "attachment 502", attachmentErr: http.StatusBadGateway, kept: true},
		{name: "attachment 404", attachmentErr: http.StatusNotFound, kept: false},
		{name: "link post, attachment 504", withLink: true, attachmentErr: http.StatusGatewayTimeout, kept: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			h.serveLemmyWorldFixtures()
			statuses := serveSwitchableGalleryMedia(t, h, map[string]int{"/media/a.png": 10})

			attachment := imageAttachment("/media/a.png", "attachment alt")
			attachments := []any{attachment}
			if tc.withLink {
				attachments = []any{
					map[string]any{"type": "Link", "href": "https://example.com/article", "name": "An article"},
					attachment,
				}
			}
			// Rendered "Look cat": "cat" [5,8).
			post := galleryPage("Look ![cat]("+imageURL+")", attachments...)
			first := materializeGalleryPage(t, h, post)
			require.Equal(t, "Look cat", first["content"])
			if tc.withLink {
				embed, ok := first["embed"].(map[string]any)
				require.True(t, ok, "the stored link post carries an embed")
				require.Equal(t, "social.coves.embed.imagesWithAttachment", embed["$type"],
					"the stored link post's embed is imagesWithAttachment")
			}
			require.Equal(t, []int{10}, galleryWidths(t, first), "stored gallery is [A]")
			require.JSONEq(t, `[`+facetJSONAt(5, 8, imageFeatureJSON(0))+`]`, recordFacetsJSON(t, first),
				"stored record places the inline use of A at index 0")
			held := galleryBlobRefs(t, first)

			statuses["/media/a.png"].Store(int32(tc.attachmentErr))
			post["source"] = map[string]any{"content": "Look.", "mediaType": "text/markdown"}
			post["attachment"] = []any{attachment}
			record := editGalleryPage(t, h, post)

			require.Equal(t, "Look.", record["content"])
			if !tc.kept {
				assert.Nil(t, record["embed"], "A removed at origin is dropped")
				return
			}
			embed, ok := record["embed"].(map[string]any)
			require.True(t, ok, "the edited post keeps an embed")
			assert.Equal(t, "social.coves.embed.images", embed["$type"])
			assert.Equal(t, []int{10}, galleryWidths(t, record))
			assert.Equal(t, held, galleryBlobRefs(t, record), "A's held blob is kept at index 0")
			assertPassesCovesImageRules(t, record)
		})
	}
}

// B12: stored [A0, I0, A1] where A1's URL is also used inline after I0. An
// edit keeps both attachments while A1 fails transiently: A1's held blob is
// kept at its attachment index 2 (m = 3 − 2 = 1, A1 maps to 1 + 1).
func TestPostGalleryEditCarriesTailAttachmentAlsoUsedInline(t *testing.T) {
	h := newHarness(t)
	h.serveLemmyWorldFixtures()
	statuses := serveSwitchableGalleryMedia(t, h,
		map[string]int{"/media/a0.png": 10, "/media/a1.png": 11, "/media/i0.png": 30})

	// Rendered "i0 a1": "i0" [0,2), "a1" [3,5).
	body := "![i0](https://lemmy.world/media/i0.png) ![a1](https://lemmy.world/media/a1.png)"
	post := galleryPage(body, imageAttachment("/media/a0.png", "first"), imageAttachment("/media/a1.png", "second"))
	first := materializeGalleryPage(t, h, post)
	require.Equal(t, "i0 a1", first["content"])
	require.Equal(t, []int{10, 30, 11}, galleryWidths(t, first), "stored gallery is [A0, I0, A1]")
	require.JSONEq(t, `[`+
		facetJSONAt(0, 2, imageFeatureJSON(1))+`,`+
		facetJSONAt(3, 5, imageFeatureJSON(2))+`]`,
		recordFacetsJSON(t, first), "stored record places I0 at 1 and the inline use of A1 at 2")
	held := galleryBlobRefs(t, first)

	statuses["/media/a1.png"].Store(http.StatusBadGateway)
	record := editGalleryPage(t, h, post)

	assert.Equal(t, []int{10, 30, 11}, galleryWidths(t, record))
	refs := galleryBlobRefs(t, record)
	require.Len(t, refs, 3)
	assert.Equal(t, held[2], refs[2], "A1's held blob is kept at index 2")
	assert.JSONEq(t, facetJSONAt(0, 2, imageFeatureJSON(1)), firstFacetJSON(t, record), "I0 stays placed at 1")
	assertPassesCovesImageRules(t, record)
}

// B12b: B3's stored 8-image PieFed gallery [A0, I0, I1, A1..A5]. An edit
// with A1 failing transiently keeps A1's held blob at index 3: at the cap m
// is the run of placed indices 1..2, so A1 maps to 2 + 1.
func TestPostGalleryEditCarriesAttachmentAtCap(t *testing.T) {
	h := newHarness(t)
	h.serveLemmyWorldFixtures()
	widths := map[string]int{"/media/i0.png": 30, "/media/i1.png": 31}
	attachments := make([]any, 8)
	for k := range attachments {
		path := fmt.Sprintf("/media/a%d.png", k)
		widths[path] = 10 + k
		attachments[k] = galleryFile(path, fmt.Sprintf("a%d.png", k))
	}
	statuses := serveSwitchableGalleryMedia(t, h, widths)

	// Rendered "x y": x at bytes [0,1), y at [2,3).
	post := galleryPage(inlineImagesBody("lemmy.world", "x", "y"), attachments...)
	first := materializeGalleryPage(t, h, post)
	require.Equal(t, "x y", first["content"])
	require.Equal(t, []int{10, 30, 31, 11, 12, 13, 14, 15}, galleryWidths(t, first),
		"stored gallery is [A0, I0, I1, A1..A5]")
	wantFacets := `[` + facetJSONAt(0, 1, imageFeatureJSON(1)) + `,` + facetJSONAt(2, 3, imageFeatureJSON(2)) + `]`
	require.JSONEq(t, wantFacets, recordFacetsJSON(t, first), "stored record places I0 at 1 and I1 at 2")
	held := galleryBlobRefs(t, first)

	statuses["/media/a1.png"].Store(http.StatusServiceUnavailable)
	record := editGalleryPage(t, h, post)

	assert.Equal(t, []int{10, 30, 31, 11, 12, 13, 14, 15}, galleryWidths(t, record),
		"the gallery is as before, A1 held at index 3")
	assert.Equal(t, held, galleryBlobRefs(t, record), "A1's held blob is kept at index 3; the rest re-fetch to the same blobs")
	assert.JSONEq(t, wantFacets, recordFacetsJSON(t, record))
	assertPassesCovesImageRules(t, record)
}

// Stored [A0, A1, A2] with no inline images, in a record stored without
// source rows. An edit removes A2 while A1 fails transiently: with 2 attachments and 3 held images the layout puts a
// placed inline-only image at held index 1, and none is placed, so the
// layout is unconfirmed and A1's held blob is not carried forward (held
// index 2 is A2's blob, not A1's). The gallery holds only A0.
func TestPostGalleryEditDropsAttachmentWhenLayoutUnconfirmed(t *testing.T) {
	h := newHarness(t)
	h.serveLemmyWorldFixtures()
	statuses := serveSwitchableGalleryMedia(t, h,
		map[string]int{"/media/a0.png": 10, "/media/a1.png": 11, "/media/a2.png": 12})

	a0 := imageAttachment("/media/a0.png", "first")
	a1 := imageAttachment("/media/a1.png", "second")
	a2 := imageAttachment("/media/a2.png", "third")
	post := galleryPage("No inline images here.", a0, a1, a2)
	first := materializeGalleryPage(t, h, post)
	require.Equal(t, []int{10, 11, 12}, galleryWidths(t, first), "stored gallery is [A0, A1, A2]")
	require.Empty(t, recordFacets(first), "the stored record has no facets")
	held := galleryBlobRefs(t, first)
	clearRecordImageSources(t, h, galleryPostID)

	statuses["/media/a1.png"].Store(http.StatusBadGateway)
	post["attachment"] = []any{a0, a1}
	record := editGalleryPage(t, h, post)

	assert.Equal(t, []galleryImage{{Alt: "first", Width: 10, Height: 20}}, recordGallery(t, record),
		"only A0 remains; neither A1's nor A2's held blob is carried")
	assert.Equal(t, []string{held[0]}, galleryBlobRefs(t, record), "A0 re-fetches to its stored blob")
	assertPassesCovesImageRules(t, record)
}

// Ten image attachments whose A3 fails transiently at creation: the stored
// gallery is [A0, A1, A2, A4..A8] (capped at 8, nothing placed). An edit
// while A3 still fails carries nothing (10 attachments do not match 8 held
// images with no inline-only run), so A3 is omitted: the gallery is A0, A1,
// A2, A4..A8 fetched afresh, with no second copy of A4's blob under A3's alt.
func TestPostGalleryEditAtCapDoesNotShiftAfterOriginalAttachmentFailure(t *testing.T) {
	h := newHarness(t)
	h.serveLemmyWorldFixtures()
	widths := map[string]int{}
	attachments := make([]any, 10)
	for k := range attachments {
		path := fmt.Sprintf("/media/a%d.png", k)
		widths[path] = 10 + k
		attachments[k] = imageAttachment(path, fmt.Sprintf("alt %d", k))
	}
	statuses := serveSwitchableGalleryMedia(t, h, widths)
	statuses["/media/a3.png"].Store(http.StatusServiceUnavailable)

	post := galleryPage("No inline images here.", attachments...)
	first := materializeGalleryPage(t, h, post)
	want := []galleryImage{
		{Alt: "alt 0", Width: 10, Height: 20},
		{Alt: "alt 1", Width: 11, Height: 20},
		{Alt: "alt 2", Width: 12, Height: 20},
		{Alt: "alt 4", Width: 14, Height: 20},
		{Alt: "alt 5", Width: 15, Height: 20},
		{Alt: "alt 6", Width: 16, Height: 20},
		{Alt: "alt 7", Width: 17, Height: 20},
		{Alt: "alt 8", Width: 18, Height: 20},
	}
	require.Equal(t, want, recordGallery(t, first), "stored gallery is [A0, A1, A2, A4..A8]")
	require.Empty(t, recordFacets(first), "the stored record has no facets")
	held := galleryBlobRefs(t, first)

	record := editGalleryPage(t, h, post)

	assert.Equal(t, want, recordGallery(t, record), "A3 is omitted; no held blob is carried under its alt")
	assert.Equal(t, held, galleryBlobRefs(t, record), "each image re-fetches to its stored blob, none twice")
	assertPassesCovesImageRules(t, record)
}

// Stored [A0..A7] at the cap with no inline images, in a record stored
// without source rows. An edit shrinks the
// attachments to [A0, A5] while A5 fails transiently: the held layout does
// not match two attachments, so nothing carries and A1's held blob (an image
// the author removed) does not appear under A5's alt. The gallery holds only
// A0.
func TestPostGalleryEditAtCapCarriesNothingWhenAttachmentsShrink(t *testing.T) {
	h := newHarness(t)
	h.serveLemmyWorldFixtures()
	widths := map[string]int{}
	attachments := make([]any, 8)
	for k := range attachments {
		path := fmt.Sprintf("/media/a%d.png", k)
		widths[path] = 10 + k
		attachments[k] = imageAttachment(path, fmt.Sprintf("alt %d", k))
	}
	statuses := serveSwitchableGalleryMedia(t, h, widths)

	post := galleryPage("No inline images here.", attachments...)
	first := materializeGalleryPage(t, h, post)
	require.Equal(t, []int{10, 11, 12, 13, 14, 15, 16, 17}, galleryWidths(t, first), "stored gallery is [A0..A7]")
	require.Empty(t, recordFacets(first), "the stored record has no facets")
	held := galleryBlobRefs(t, first)
	clearRecordImageSources(t, h, galleryPostID)

	statuses["/media/a5.png"].Store(http.StatusServiceUnavailable)
	post["attachment"] = []any{attachments[0], attachments[5]}
	record := editGalleryPage(t, h, post)

	assert.Equal(t, []galleryImage{{Alt: "alt 0", Width: 10, Height: 20}}, recordGallery(t, record),
		"only A0 remains; A1's held blob is not carried for A5")
	assert.Equal(t, []string{held[0]}, galleryBlobRefs(t, record), "A0 re-fetches to its stored blob")
	assertPassesCovesImageRules(t, record)
}

// Attachments [A0, A1, A2] and inline I0, with A1 failing transiently at
// creation: the stored gallery is [A0, I0, A2] with I0 placed at 1. An edit
// while A1 still fails does not map A1 onto held index 1 (I0's blob, placed,
// and A1's URL is not used inline), so A1 is omitted and I0 is placed once.
func TestPostGalleryEditDoesNotCarryInlineImageForFailedAttachment(t *testing.T) {
	const inlineURL = "https://lemmy.world/media/i0.png"
	h := newHarness(t)
	h.serveLemmyWorldFixtures()
	statuses := serveSwitchableGalleryMedia(t, h,
		map[string]int{"/media/a0.png": 10, "/media/a1.png": 11, "/media/a2.png": 12, "/media/i0.png": 30})
	statuses["/media/a1.png"].Store(http.StatusServiceUnavailable)

	// Rendered "Look cat": "cat" [5,8).
	post := galleryPage("Look ![cat]("+inlineURL+")",
		imageAttachment("/media/a0.png", "first"),
		imageAttachment("/media/a1.png", "second"),
		imageAttachment("/media/a2.png", "third"))
	first := materializeGalleryPage(t, h, post)
	require.Equal(t, "Look cat", first["content"])
	want := []galleryImage{
		{Alt: "first", Width: 10, Height: 20},
		{Alt: "cat", Width: 30, Height: 20},
		{Alt: "third", Width: 12, Height: 20},
	}
	require.Equal(t, want, recordGallery(t, first), "stored gallery is [A0, I0, A2]")
	wantFacets := `[` + facetJSONAt(5, 8, imageFeatureJSON(1)) + `]`
	require.JSONEq(t, wantFacets, recordFacetsJSON(t, first), "stored record places I0 at index 1")
	held := galleryBlobRefs(t, first)

	record := editGalleryPage(t, h, post)

	assert.Equal(t, want, recordGallery(t, record), "A1 is omitted; I0's blob is not carried under A1's alt")
	assert.Equal(t, held, galleryBlobRefs(t, record), "I0's blob appears once")
	assert.JSONEq(t, wantFacets, recordFacetsJSON(t, record), "I0 is placed once, at index 1")
	assertPassesCovesImageRules(t, record)
}
