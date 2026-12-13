package materialize

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Post galleries: a post's inline markdown images join its gallery in the
// order first image attachment, inline images in body order, remaining
// attachments, up to 8 images. A fetched inline image is placed with an
// #image facet over its alt; an unplaced one stays today's link facet.
// Every origin image is a PNG of a distinct width, so each gallery entry's
// aspectRatio names its source. Expected galleries, request sequences and
// facets are literals written from the fixture text.

const (
	galleryPostID      = "https://lemmy.world/post/70501"
	hostedCommunityDID = "did:plc:hostedcommunity00000000001"
)

// galleryImage is one gallery entry as the test reads it back.
type galleryImage struct {
	Alt    string
	Width  int
	Height int
}

// serveGalleryMedia serves /media/<name> on every host: each path in widths
// as a PNG of that width and height 20, each path in failing as a 500, and
// anything else as a 404.
func serveGalleryMedia(t *testing.T, h *harness, widths map[string]int, failing ...string) {
	t.Helper()
	images := make(map[string][]byte, len(widths))
	for path, width := range widths {
		images[path] = pngFixture(t, width, 20)
	}
	failed := make(map[string]bool, len(failing))
	for _, path := range failing {
		failed[path] = true
	}
	h.mux.HandleFunc("GET /media/", func(w http.ResponseWriter, r *http.Request) {
		if failed[r.URL.Path] {
			http.Error(w, "origin error", http.StatusInternalServerError)
			return
		}
		body, ok := images[r.URL.Path]
		if !ok {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "image/png")
		_, _ = w.Write(body)
	})
}

// inlineImagesBody is a markdown paragraph of inline images, one per alt,
// separated by single spaces: alt k links https://<host>/media/i<k>.png. Its
// rendered text is the alts joined by spaces.
func inlineImagesBody(host string, alts ...string) string {
	parts := make([]string, len(alts))
	for k, alt := range alts {
		parts[k] = fmt.Sprintf("![%s](https://%s/media/i%d.png)", alt, host, k)
	}
	return strings.Join(parts, " ")
}

// galleryPage is a bridged Lemmy Page with body markdown and attachments.
func galleryPage(body string, attachments ...any) map[string]any {
	post := page(galleryPostID, personID, groupID, "a gallery post", "2026-12-01T10:00:00.000000Z")
	post["source"] = map[string]any{"content": body, "mediaType": "text/markdown"}
	if len(attachments) > 0 {
		post["attachment"] = attachments
	}
	return post
}

// materializeGalleryPage materializes post as a bridged post and returns its
// record.
func materializeGalleryPage(t *testing.T, h *harness, post map[string]any) map[string]any {
	t.Helper()
	_, err := h.m.MaterializePost(context.Background(), mustObject(t, post), groupID)
	require.NoError(t, err)
	return h.recordFor(t, galleryPostID)
}

// directGalleryPage is a hosted-Group Page by directMediaAuthorID with body
// markdown and n Image attachments at https://lemmy.test/media/a-<k>.png.
func directGalleryPage(t *testing.T, body string, n int) map[string]any {
	t.Helper()
	post := directMediaPage(t, "a", n)
	if n == 0 {
		delete(post, "attachment")
	}
	post["source"] = map[string]any{"content": body, "mediaType": "text/markdown"}
	return post
}

// writeDirectGalleryPage writes post through the hosted-Group path and
// returns its record.
func writeDirectGalleryPage(t *testing.T, h *harness, post map[string]any) map[string]any {
	t.Helper()
	_, err := h.m.WriteDirectPost(context.Background(), mustObject(t, post), hostedCommunityDID, noSideEffect)
	require.NoError(t, err)
	return h.recordFor(t, post["id"].(string))
}

// recordGallery returns the record's gallery: the images of an images
// embed, or of an imagesWithAttachment embed's nested images; nil when the
// record has neither.
func recordGallery(t *testing.T, record map[string]any) []galleryImage {
	t.Helper()
	embed, ok := record["embed"].(map[string]any)
	if !ok {
		return nil
	}
	var gallery any
	switch embed["$type"] {
	case "social.coves.embed.images":
		gallery = embed
	case "social.coves.embed.imagesWithAttachment":
		gallery = embed["images"]
	default:
		return nil
	}
	raw, err := json.Marshal(gallery)
	require.NoError(t, err)
	var decoded struct {
		Images []struct {
			Alt         string `json:"alt"`
			AspectRatio *struct {
				Width  int `json:"width"`
				Height int `json:"height"`
			} `json:"aspectRatio"`
		} `json:"images"`
	}
	require.NoError(t, json.Unmarshal(raw, &decoded))
	out := make([]galleryImage, 0, len(decoded.Images))
	for _, image := range decoded.Images {
		require.NotNil(t, image.AspectRatio, "every gallery PNG carries its aspect ratio")
		out = append(out, galleryImage{Alt: image.Alt, Width: image.AspectRatio.Width, Height: image.AspectRatio.Height})
	}
	return out
}

// galleryWidths is the widths of the record's gallery, in order.
func galleryWidths(t *testing.T, record map[string]any) []int {
	t.Helper()
	widths := []int{}
	for _, image := range recordGallery(t, record) {
		widths = append(widths, image.Width)
	}
	return widths
}

// recordFacets is the record's facets (nil when it has none).
func recordFacets(record map[string]any) []any {
	facets, _ := record["facets"].([]any)
	return facets
}

// recordFacetsJSON is the record's facets as JSON ("null" when it has none).
func recordFacetsJSON(t *testing.T, record map[string]any) string {
	t.Helper()
	return facetsJSON(t, recordFacets(record))
}

// assertPassesCovesImageRules checks the record against Coves' #image write
// rules.
func assertPassesCovesImageRules(t *testing.T, record map[string]any) {
	t.Helper()
	embed, _ := record["embed"].(map[string]any)
	content, _ := record["content"].(string)
	assert.NoError(t, covesCheckImageFacets(recordFacets(record), embed, len(content)),
		"the record must pass Coves' #image write rules")
}

// mediaRequestPaths is the /media/ paths the origin saw, in arrival order.
func mediaRequestPaths(h *harness) []string {
	paths := []string{}
	for _, request := range h.fixtureRequests() {
		if strings.HasPrefix(request.Path, "/media/") {
			paths = append(paths, request.Path)
		}
	}
	return paths
}

// B1 (acceptance): a Lemmy Page with one image attachment and two inline
// images gets the gallery [attachment, inline1, inline2]; each inline image
// is placed with an #image facet over its alt, its alt taken from the
// markdown.
func TestPostGalleryPlacesInlineImagesAfterFirstAttachment(t *testing.T) {
	h := newHarness(t)
	h.serveLemmyWorldFixtures()
	serveGalleryMedia(t, h, map[string]int{"/media/a.png": 10, "/media/i1.png": 11, "/media/i2.png": 12})

	// Rendered: "Look first cat and second cat." "first cat" is bytes
	// [5,14), "second cat" bytes [19,29).
	body := "Look ![first cat](https://lemmy.world/media/i1.png) and ![second cat](https://lemmy.world/media/i2.png)."
	record := materializeGalleryPage(t, h, galleryPage(body, imageAttachment("/media/a.png", "attachment alt")))

	require.Equal(t, "Look first cat and second cat.", record["content"])
	assert.Equal(t, []galleryImage{
		{Alt: "attachment alt", Width: 10, Height: 20},
		{Alt: "first cat", Width: 11, Height: 20},
		{Alt: "second cat", Width: 12, Height: 20},
	}, recordGallery(t, record))
	assert.JSONEq(t, `[`+
		facetJSONAt(5, 14, imageFeatureJSON(1))+`,`+
		facetJSONAt(19, 29, imageFeatureJSON(2))+`]`,
		recordFacetsJSON(t, record))
	assertPassesCovesImageRules(t, record)
}

// B2: the gallery holds at most 8 images; inline images past the cap stay
// today's link facets.
func TestPostGalleryCapsAtEightImages(t *testing.T) {
	widths := map[string]int{"/media/a.png": 30}
	for k := range 9 {
		widths[fmt.Sprintf("/media/i%d.png", k)] = 10 + k
	}

	t.Run("nine inline", func(t *testing.T) {
		h := newHarness(t)
		h.serveLemmyWorldFixtures()
		serveGalleryMedia(t, h, widths)

		// Rendered "a b c d e f g h i": alt k at bytes [2k, 2k+1).
		body := inlineImagesBody("lemmy.world", "a", "b", "c", "d", "e", "f", "g", "h", "i")
		record := materializeGalleryPage(t, h, galleryPage(body))

		require.Equal(t, "a b c d e f g h i", record["content"])
		assert.Equal(t, []int{10, 11, 12, 13, 14, 15, 16, 17}, galleryWidths(t, record))
		assert.JSONEq(t, `[`+
			facetJSONAt(0, 1, imageFeatureJSON(0))+`,`+
			facetJSONAt(2, 3, imageFeatureJSON(1))+`,`+
			facetJSONAt(4, 5, imageFeatureJSON(2))+`,`+
			facetJSONAt(6, 7, imageFeatureJSON(3))+`,`+
			facetJSONAt(8, 9, imageFeatureJSON(4))+`,`+
			facetJSONAt(10, 11, imageFeatureJSON(5))+`,`+
			facetJSONAt(12, 13, imageFeatureJSON(6))+`,`+
			facetJSONAt(14, 15, imageFeatureJSON(7))+`,`+
			facetJSONAt(16, 17, linkFeatureJSON("https://lemmy.world/media/i8.png"))+`]`,
			recordFacetsJSON(t, record))
		assertPassesCovesImageRules(t, record)
	})

	t.Run("one attachment and eight inline", func(t *testing.T) {
		h := newHarness(t)
		h.serveLemmyWorldFixtures()
		serveGalleryMedia(t, h, widths)

		// Rendered "a b c d e f g h": alt k at bytes [2k, 2k+1).
		body := inlineImagesBody("lemmy.world", "a", "b", "c", "d", "e", "f", "g", "h")
		record := materializeGalleryPage(t, h, galleryPage(body, imageAttachment("/media/a.png", "")))

		require.Equal(t, "a b c d e f g h", record["content"])
		assert.Equal(t, []int{30, 10, 11, 12, 13, 14, 15, 16}, galleryWidths(t, record))
		assert.JSONEq(t, `[`+
			facetJSONAt(0, 1, imageFeatureJSON(1))+`,`+
			facetJSONAt(2, 3, imageFeatureJSON(2))+`,`+
			facetJSONAt(4, 5, imageFeatureJSON(3))+`,`+
			facetJSONAt(6, 7, imageFeatureJSON(4))+`,`+
			facetJSONAt(8, 9, imageFeatureJSON(5))+`,`+
			facetJSONAt(10, 11, imageFeatureJSON(6))+`,`+
			facetJSONAt(12, 13, imageFeatureJSON(7))+`,`+
			facetJSONAt(14, 15, linkFeatureJSON("https://lemmy.world/media/i7.png"))+`]`,
			recordFacetsJSON(t, record))
		assertPassesCovesImageRules(t, record)
	})
}

// B3 (D5): a PieFed Page with eight gallery files A0–A7 and two inline
// images gets exactly [A0, I0, I1, A1, A2, A3, A4, A5]; A6 and A7 are never
// requested.
func TestPostGalleryPieFedOrderFirstAttachmentInlineThenRest(t *testing.T) {
	h := newHarness(t)
	h.serveLemmyWorldFixtures()
	widths := map[string]int{"/media/i0.png": 30, "/media/i1.png": 31}
	attachments := make([]any, 8)
	for k := range attachments {
		path := fmt.Sprintf("/media/a%d.png", k)
		widths[path] = 10 + k
		attachments[k] = galleryFile(path, fmt.Sprintf("a%d.png", k))
	}
	serveGalleryMedia(t, h, widths)

	// Rendered "x y": x at bytes [0,1), y at [2,3).
	body := inlineImagesBody("lemmy.world", "x", "y")
	record := materializeGalleryPage(t, h, galleryPage(body, attachments...))

	require.Equal(t, "x y", record["content"])
	assert.Equal(t, []int{10, 30, 31, 11, 12, 13, 14, 15}, galleryWidths(t, record))
	assert.JSONEq(t, `[`+
		facetJSONAt(0, 1, imageFeatureJSON(1))+`,`+
		facetJSONAt(2, 3, imageFeatureJSON(2))+`]`,
		recordFacetsJSON(t, record))
	assert.Zero(t, h.requestCount("lemmy.world", "/media/a6.png"), "A6 is past the cap and never requested")
	assert.Zero(t, h.requestCount("lemmy.world", "/media/a7.png"), "A7 is past the cap and never requested")
	assertPassesCovesImageRules(t, record)
}

// B4 (D6): with every image answering 500, the origin sees one request per
// URL, attachment first then inline images in body order, under the bounds:
// at most 8 inline fetch attempts per record, attachments uncapped on the
// bridged path, and the hosted-Group path's shared 8-attempt cap.
func TestPostGalleryFetchAttemptBounds(t *testing.T) {
	nineAlts := []string{"a", "b", "c", "d", "e", "f", "g", "h", "i"}
	for _, tc := range []struct {
		name        string
		direct      bool
		attachments int
		alts        []string
		want        []string
		// wantFacets is the record's literal facets, checked when set.
		wantFacets string
	}{
		{
			name: "bridged nine inline",
			alts: nineAlts,
			want: []string{"/media/i0.png", "/media/i1.png", "/media/i2.png", "/media/i3.png",
				"/media/i4.png", "/media/i5.png", "/media/i6.png", "/media/i7.png"},
			// Rendered "a b c d e f g h i": alt k at bytes [2k, 2k+1).
			wantFacets: `[` +
				facetJSONAt(0, 1, linkFeatureJSON("https://lemmy.world/media/i0.png")) + `,` +
				facetJSONAt(2, 3, linkFeatureJSON("https://lemmy.world/media/i1.png")) + `,` +
				facetJSONAt(4, 5, linkFeatureJSON("https://lemmy.world/media/i2.png")) + `,` +
				facetJSONAt(6, 7, linkFeatureJSON("https://lemmy.world/media/i3.png")) + `,` +
				facetJSONAt(8, 9, linkFeatureJSON("https://lemmy.world/media/i4.png")) + `,` +
				facetJSONAt(10, 11, linkFeatureJSON("https://lemmy.world/media/i5.png")) + `,` +
				facetJSONAt(12, 13, linkFeatureJSON("https://lemmy.world/media/i6.png")) + `,` +
				facetJSONAt(14, 15, linkFeatureJSON("https://lemmy.world/media/i7.png")) + `,` +
				facetJSONAt(16, 17, linkFeatureJSON("https://lemmy.world/media/i8.png")) + `]`,
		},
		{
			name:   "hosted-Group nine inline",
			direct: true,
			alts:   nineAlts,
			want: []string{"/media/i0.png", "/media/i1.png", "/media/i2.png", "/media/i3.png",
				"/media/i4.png", "/media/i5.png", "/media/i6.png", "/media/i7.png"},
			wantFacets: `[` +
				facetJSONAt(0, 1, linkFeatureJSON("https://lemmy.test/media/i0.png")) + `,` +
				facetJSONAt(2, 3, linkFeatureJSON("https://lemmy.test/media/i1.png")) + `,` +
				facetJSONAt(4, 5, linkFeatureJSON("https://lemmy.test/media/i2.png")) + `,` +
				facetJSONAt(6, 7, linkFeatureJSON("https://lemmy.test/media/i3.png")) + `,` +
				facetJSONAt(8, 9, linkFeatureJSON("https://lemmy.test/media/i4.png")) + `,` +
				facetJSONAt(10, 11, linkFeatureJSON("https://lemmy.test/media/i5.png")) + `,` +
				facetJSONAt(12, 13, linkFeatureJSON("https://lemmy.test/media/i6.png")) + `,` +
				facetJSONAt(14, 15, linkFeatureJSON("https://lemmy.test/media/i7.png")) + `,` +
				facetJSONAt(16, 17, linkFeatureJSON("https://lemmy.test/media/i8.png")) + `]`,
		},
		{
			name:        "bridged one attachment and eight inline",
			attachments: 1,
			alts:        nineAlts[:8],
			want: []string{"/media/a-0.png", "/media/i0.png", "/media/i1.png", "/media/i2.png", "/media/i3.png",
				"/media/i4.png", "/media/i5.png", "/media/i6.png", "/media/i7.png"},
		},
		{
			name:        "hosted-Group one attachment and eight inline",
			direct:      true,
			attachments: 1,
			alts:        nineAlts[:8],
			want: []string{"/media/a-0.png", "/media/i0.png", "/media/i1.png", "/media/i2.png", "/media/i3.png",
				"/media/i4.png", "/media/i5.png", "/media/i6.png"},
		},
		{
			name:        "bridged one attachment and nine inline",
			attachments: 1,
			alts:        nineAlts,
			want: []string{"/media/a-0.png", "/media/i0.png", "/media/i1.png", "/media/i2.png", "/media/i3.png",
				"/media/i4.png", "/media/i5.png", "/media/i6.png", "/media/i7.png"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			failing := []string{"/media/a-0.png"}
			for k := range 9 {
				failing = append(failing, fmt.Sprintf("/media/i%d.png", k))
			}
			serveGalleryMedia(t, h, nil, failing...)

			var record map[string]any
			if tc.direct {
				h.serveDirectMediaAuthor()
				record = writeDirectGalleryPage(t, h,
					directGalleryPage(t, inlineImagesBody("lemmy.test", tc.alts...), tc.attachments))
			} else {
				h.serveLemmyWorldFixtures()
				attachments := make([]any, tc.attachments)
				for k := range attachments {
					attachments[k] = imageAttachment(fmt.Sprintf("/media/a-%d.png", k), "")
				}
				record = materializeGalleryPage(t, h,
					galleryPage(inlineImagesBody("lemmy.world", tc.alts...), attachments...))
			}

			assert.Equal(t, tc.want, mediaRequestPaths(h),
				"each URL is requested at most once, attachment first, then inline images in body order, within the bounds")
			assert.Empty(t, recordGallery(t, record), "no image fetched, so the gallery is empty")
			assert.Zero(t, countImageFacets(t, recordFacets(record)),
				"every image stays a link facet")
			if tc.wantFacets != "" {
				assert.JSONEq(t, tc.wantFacets, recordFacetsJSON(t, record))
			}
		})
	}
}

// B5 (guard): a bridged post's attachments have no attempt cap. With ten
// image attachments and attachment 3 failing, the gallery holds the first
// eight that fetched, in order.
func TestPostGalleryBridgedAttachmentFailureDoesNotShortenGallery(t *testing.T) {
	h := newHarness(t)
	h.serveLemmyWorldFixtures()
	widths := map[string]int{}
	attachments := make([]any, 10)
	for k := range attachments {
		path := fmt.Sprintf("/media/a%d.png", k)
		widths[path] = 10 + k
		attachments[k] = imageAttachment(path, "")
	}
	serveGalleryMedia(t, h, widths, "/media/a3.png")

	record := materializeGalleryPage(t, h, galleryPage("no inline images", attachments...))

	assert.Equal(t, []int{10, 11, 12, 14, 15, 16, 17, 18}, galleryWidths(t, record),
		"attachments 0, 1, 2, 4, 5, 6, 7, 8 in order")
}

// B14: an inline image that fails before others succeed stays a link and
// does not take a gallery index; the later ones are placed after the
// attachment.
func TestPostGalleryInlineFailureBeforeSuccess(t *testing.T) {
	h := newHarness(t)
	h.serveLemmyWorldFixtures()
	serveGalleryMedia(t, h,
		map[string]int{"/media/a.png": 10, "/media/i1.png": 12, "/media/i2.png": 13},
		"/media/i0.png")

	// Rendered "x y z": x [0,1), y [2,3), z [4,5).
	body := inlineImagesBody("lemmy.world", "x", "y", "z")
	record := materializeGalleryPage(t, h, galleryPage(body, imageAttachment("/media/a.png", "")))

	require.Equal(t, "x y z", record["content"])
	assert.Equal(t, []int{10, 12, 13}, galleryWidths(t, record))
	assert.JSONEq(t, `[`+
		facetJSONAt(0, 1, linkFeatureJSON("https://lemmy.world/media/i0.png"))+`,`+
		facetJSONAt(2, 3, imageFeatureJSON(1))+`,`+
		facetJSONAt(4, 5, imageFeatureJSON(2))+`]`,
		recordFacetsJSON(t, record))
	assertPassesCovesImageRules(t, record)
}
