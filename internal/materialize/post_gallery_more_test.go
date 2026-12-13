package materialize

import (
	"bytes"
	"context"
	"encoding/json"
	"image"
	"image/color"
	"image/jpeg"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Post galleries, batch 2: duplicate URLs, link posts with inline images,
// the hosted-Group media deadline, transcoded and fitted inline images,
// spoilered inline images and long inline alts. Fixture conventions are
// post_gallery_test.go's.

// galleryAuthorDID is the repo of galleryPage's author (personID).
func galleryAuthorDID() string {
	return testDIDFor("LeftLeaningFreedomFighters", "lemmy.world")
}

// recordGalleryRefs is the JSON of each image blob ref in the record's
// gallery (images embed, or an imagesWithAttachment embed's nested images),
// with its aspect ratio.
func recordGalleryRefs(t *testing.T, record map[string]any) []aspectImage {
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
		Images []aspectImage `json:"images"`
	}
	require.NoError(t, json.Unmarshal(raw, &decoded))
	return decoded.Images
}

// B6: one URL used as the image attachment and twice inline is in the
// gallery once; its first inline use is placed at that index, the second
// stays a link.
func TestPostGalleryDuplicateURLPlacedOnce(t *testing.T) {
	h := newHarness(t)
	h.serveLemmyWorldFixtures()
	serveGalleryMedia(t, h, map[string]int{"/media/a.png": 10})

	// Rendered "one and two": "one" [0,3), "two" [8,11).
	body := "![one](https://lemmy.world/media/a.png) and ![two](https://lemmy.world/media/a.png)"
	record := materializeGalleryPage(t, h, galleryPage(body, imageAttachment("/media/a.png", "attachment alt")))

	require.Equal(t, "one and two", record["content"])
	assert.Equal(t, []int{10}, galleryWidths(t, record), "the shared URL is in the gallery once")
	assert.JSONEq(t, `[`+
		facetJSONAt(0, 3, imageFeatureJSON(0))+`,`+
		facetJSONAt(8, 11, linkFeatureJSON("https://lemmy.world/media/a.png"))+`]`,
		recordFacetsJSON(t, record))
	assertPassesCovesImageRules(t, record)
}

// B7: a link Page with an inline image gets an imagesWithAttachment embed:
// the gallery of fetched inline images and, as its attachment, the external
// embed the Page makes today (uri and title from the link attachment, thumb
// from the Page image). With no inline image fetched, the embed is that
// external embed alone.
func TestPostGalleryLinkPostWithInlineImage(t *testing.T) {
	const (
		articleURL   = "https://example.com/article"
		articleTitle = "An article"
		inlineURL    = "https://lemmy.world/media/i0.png"
	)
	for _, tc := range []struct {
		name         string
		inlineWidths map[string]int
		// wantGallery, when set, expects an imagesWithAttachment embed with
		// this gallery; otherwise the embed is the external embed alone.
		wantGallery []galleryImage
		wantFacets  string
	}{
		{
			name:         "inline image fetched",
			inlineWidths: map[string]int{"/media/i0.png": 11},
			wantGallery:  []galleryImage{{Alt: "shot", Width: 11, Height: 20}},
			// Rendered "See shot": "shot" [4,8).
			wantFacets: `[` + facetJSONAt(4, 8, imageFeatureJSON(0)) + `]`,
		},
		{
			// Guard: today's output.
			name:         "inline image 404",
			inlineWidths: map[string]int{},
			wantFacets:   `[` + facetJSONAt(4, 8, linkFeatureJSON(inlineURL)) + `]`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			h.serveLemmyWorldFixtures()
			thumb := linkThumbnailJPEG(t, 4, 3, color.NRGBA{G: 200, A: 255})
			h.mux.HandleFunc("GET /media/thumb.jpg", func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "image/jpeg")
				_, _ = w.Write(thumb)
			})
			serveGalleryMedia(t, h, tc.inlineWidths)

			post := galleryPage("See ![shot]("+inlineURL+")",
				map[string]any{"type": "Link", "href": articleURL, "name": articleTitle})
			post["image"] = map[string]any{"type": "Image", "url": "https://lemmy.world/media/thumb.jpg"}
			record := materializeGalleryPage(t, h, post)

			require.Equal(t, "See shot", record["content"])
			embed, ok := record["embed"].(map[string]any)
			require.True(t, ok, "the link post carries an embed, got %v", record["embed"])
			attachment := embed
			if tc.wantGallery != nil {
				require.Equal(t, "social.coves.embed.imagesWithAttachment", embed["$type"])
				images, ok := embed["images"].(map[string]any)
				require.True(t, ok, "imagesWithAttachment carries an images object")
				assert.Equal(t, "social.coves.embed.images", images["$type"])
				assert.Equal(t, tc.wantGallery, recordGallery(t, record))
				attachment, ok = embed["attachment"].(map[string]any)
				require.True(t, ok, "imagesWithAttachment carries its attachment")
			}
			assert.Equal(t, "social.coves.embed.external", attachment["$type"])
			external, ok := attachment["external"].(map[string]any)
			require.True(t, ok, "the external embed carries external")
			assert.ElementsMatch(t, []string{"uri", "title", "thumb"}, keysOf(external),
				"the external embed is today's: uri, title and thumb")
			assert.Equal(t, articleURL, external["uri"])
			assert.Equal(t, articleTitle, external["title"])
			assert.Equal(t, thumb, thumbBytes(t, h, external), "the thumb is the Page image")
			assert.JSONEq(t, tc.wantFacets, recordFacetsJSON(t, record))
			assertPassesCovesImageRules(t, record)
		})
	}
}

func keysOf(m map[string]any) []string {
	keys := make([]string, 0, len(m))
	for key := range m {
		keys = append(keys, key)
	}
	return keys
}

// B8: a hosted-Group post's inline fetches fall under its media deadline.
// The attachment and the first inline image answer; the second stalls past
// the deadline; the third is never requested. A bridged post's inline
// fetches get the same budget, starting when they start: its attachments
// are not bounded by it.
func TestPostGalleryDirectInlineFetchesUnderMediaDeadline(t *testing.T) {
	const budget = time.Second

	t.Run("hosted-Group stall ends at the deadline", func(t *testing.T) {
		h := newHarness(t, func(o *Options) { o.DirectPostMediaBudget = budget })
		h.serveDirectMediaAuthor()
		images := map[string][]byte{
			"/media/a-0.png": pngFixture(t, 10, 20),
			"/media/i0.png":  pngFixture(t, 11, 20),
			"/media/i2.png":  pngFixture(t, 13, 20),
		}
		var (
			mu         sync.Mutex
			starts     = map[string]time.Time{}
			stallEnded time.Time
		)
		// stallDone closes once the stalled request's context has ended
		// and stallEnded is set.
		stallDone := make(chan struct{})
		h.mux.HandleFunc("GET /media/", func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			starts[r.URL.Path] = time.Now()
			mu.Unlock()
			if r.URL.Path == "/media/i1.png" {
				<-r.Context().Done()
				mu.Lock()
				stallEnded = time.Now()
				mu.Unlock()
				close(stallDone)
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

		// Rendered "x y z": x [0,1), y [2,3), z [4,5).
		post := directGalleryPage(t, inlineImagesBody("lemmy.test", "x", "y", "z"), 1)
		start := time.Now()
		_, err := h.m.WriteDirectPost(context.Background(), mustObject(t, post), hostedCommunityDID, noSideEffect)
		elapsed := time.Since(start)
		require.NoError(t, err)
		record := h.recordFor(t, post["id"].(string))

		require.Equal(t, "x y z", record["content"])
		assert.Equal(t, []int{10, 11}, galleryWidths(t, record), "the attachment and the first inline image")
		assert.JSONEq(t, `[`+
			facetJSONAt(0, 1, imageFeatureJSON(1))+`,`+
			facetJSONAt(2, 3, linkFeatureJSON("https://lemmy.test/media/i1.png"))+`,`+
			facetJSONAt(4, 5, linkFeatureJSON("https://lemmy.test/media/i2.png"))+`]`,
			recordFacetsJSON(t, record))
		assertPassesCovesImageRules(t, record)
		assert.Less(t, elapsed, budget+3*time.Second, "the media deadline bounds the write")

		// The server sees the client give up asynchronously, so wait for
		// the handler to observe it.
		select {
		case <-stallDone:
		case <-time.After(5 * time.Second):
			t.Fatal("the stalled inline image was never requested, or its request never ended")
		}
		mu.Lock()
		defer mu.Unlock()
		_, i2Requested := starts["/media/i2.png"]
		assert.False(t, i2Requested, "no inline image is requested after the deadline")
		for path, started := range starts {
			assert.False(t, started.After(stallEnded), "%s started after the stalled request ended", path)
		}
	})

	t.Run("bridged inline stall ends at the budget; attachments are not bounded", func(t *testing.T) {
		const bridgedBudget = 500 * time.Millisecond
		h := newHarness(t, func(o *Options) { o.DirectPostMediaBudget = bridgedBudget })
		h.serveLemmyWorldFixtures()
		images := map[string][]byte{
			"/media/a0.png": pngFixture(t, 10, 20),
			"/media/a1.png": pngFixture(t, 14, 20),
			"/media/i0.png": pngFixture(t, 11, 20),
			"/media/i2.png": pngFixture(t, 13, 20),
		}
		var (
			mu     sync.Mutex
			starts = map[string]time.Time{}
		)
		h.mux.HandleFunc("GET /media/", func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			starts[r.URL.Path] = time.Now()
			mu.Unlock()
			var delay time.Duration
			switch r.URL.Path {
			case "/media/a0.png", "/media/a1.png":
				// Each attachment answers after longer than the whole
				// budget: an attachment is never bounded by it.
				delay = 700 * time.Millisecond
			case "/media/i1.png":
				// A host that accepts the connection and stalls.
				delay = 10 * time.Second
			}
			select {
			case <-r.Context().Done():
				return
			case <-time.After(delay):
			}
			body, ok := images[r.URL.Path]
			if !ok {
				http.NotFound(w, r)
				return
			}
			w.Header().Set("Content-Type", "image/png")
			_, _ = w.Write(body)
		})

		// Rendered "x y z": x [0,1), y [2,3), z [4,5).
		post := galleryPage(inlineImagesBody("lemmy.world", "x", "y", "z"),
			imageAttachment("/media/a0.png", ""), imageAttachment("/media/a1.png", ""))
		start := time.Now()
		record := materializeGalleryPage(t, h, post)
		elapsed := time.Since(start)

		require.Equal(t, "x y z", record["content"])
		// The budget starts with the inline fetches, after A0's 700ms, so
		// I0 still lands; A1, fetched after the budget ended, lands too.
		assert.Equal(t, []int{10, 11, 14}, galleryWidths(t, record), "A0, I0, then A1")
		assert.JSONEq(t, `[`+
			facetJSONAt(0, 1, imageFeatureJSON(1))+`,`+
			facetJSONAt(2, 3, linkFeatureJSON("https://lemmy.world/media/i1.png"))+`,`+
			facetJSONAt(4, 5, linkFeatureJSON("https://lemmy.world/media/i2.png"))+`]`,
			recordFacetsJSON(t, record))
		assertPassesCovesImageRules(t, record)
		assert.Less(t, elapsed, 2*700*time.Millisecond+bridgedBudget+2*time.Second,
			"the stalled inline image is cut at the budget")

		mu.Lock()
		defer mu.Unlock()
		_, i2Requested := starts["/media/i2.png"]
		assert.False(t, i2Requested, "no inline image is requested after the budget")
	})
}

// B9: inline images are stored as attachments are: an AVIF one is
// transcoded to JPEG, one over the store cap is fitted into it. Both are
// placed.
func TestPostGalleryInlineImagesTranscodedAndFitted(t *testing.T) {
	const storeCap = 512 * 1024
	h := newHarnessWithMediaBudget(t, 0, storeCap)
	h.serveLemmyWorldFixtures()
	avifBytes := encodeAVIFFixture(t, filledImage(64, 48, color.NRGBA{R: 200, G: 80, B: 40, A: 255}), avifFixtureOptions)
	bigBytes := noiseJPEG(t, 1620, 1080)
	require.Greater(t, len(bigBytes), storeCap, "fixture: the big JPEG is over the store cap")
	h.mux.HandleFunc("GET /media/i0.avif", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "image/avif")
		_, _ = w.Write(avifBytes)
	})
	h.mux.HandleFunc("GET /media/i1.jpg", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "image/jpeg")
		_, _ = w.Write(bigBytes)
	})

	// Rendered "avif big": "avif" [0,4), "big" [5,8).
	body := "![avif](https://lemmy.world/media/i0.avif) ![big](https://lemmy.world/media/i1.jpg)"
	record := materializeGalleryPage(t, h, galleryPage(body))

	require.Equal(t, "avif big", record["content"])
	images := recordGalleryRefs(t, record)
	require.Len(t, images, 2, "both inline images join the gallery")
	assertStoredImage(t, h, galleryAuthorDID(), images[0].Image, "image/jpeg", 64, 48)

	data, mimeType := storedMedia(t, h, galleryAuthorDID(), images[1].Image)
	assert.Equal(t, "image/jpeg", mimeType, "fitted image type")
	assert.LessOrEqual(t, len(data), storeCap, "the fitted image fits the store cap")
	decoded, err := jpeg.Decode(bytes.NewReader(data))
	require.NoError(t, err)
	width, height := decoded.Bounds().Dx(), decoded.Bounds().Dy()
	assert.LessOrEqual(t, max(width, height), 4096, "fitted image long edge")
	assert.InDelta(t, float64(width)*1080/1620, float64(height), 1.0, "the fitted image keeps 1620x1080 proportions")
	require.NotNil(t, images[1].AspectRatio)
	assert.Equal(t, image.Pt(width, height), image.Pt(images[1].AspectRatio.Width, images[1].AspectRatio.Height),
		"aspectRatio is the stored image's")

	assert.JSONEq(t, `[`+
		facetJSONAt(0, 4, imageFeatureJSON(0))+`,`+
		facetJSONAt(5, 8, imageFeatureJSON(1))+`]`,
		recordFacetsJSON(t, record))
	assertPassesCovesImageRules(t, record)
}

// B15: an inline image inside a spoiler is never fetched and keeps today's
// link and spoiler facets; a visible inline image beside it is placed.
func TestPostGallerySpoileredInlineImageNotFetched(t *testing.T) {
	h := newHarness(t)
	h.serveLemmyWorldFixtures()
	serveGalleryMedia(t, h, map[string]int{"/media/i0.png": 10, "/media/i1.png": 11})

	// Rendered "hidden\n\nshown": "hidden" [0,6) under the spoiler, "shown"
	// [8,13).
	body := "::: spoiler title\n![hidden](https://lemmy.world/media/i0.png)\n:::\n\n" +
		"![shown](https://lemmy.world/media/i1.png)"
	record := materializeGalleryPage(t, h, galleryPage(body))

	require.Equal(t, "hidden\n\nshown", record["content"])
	assert.Zero(t, h.requestCount("lemmy.world", "/media/i0.png"), "the spoilered image is never requested")
	assert.Equal(t, []galleryImage{{Alt: "shown", Width: 11, Height: 20}}, recordGallery(t, record))
	assert.JSONEq(t, `[
		{"index":{"byteStart":0,"byteEnd":6},"features":[{"$type":"social.coves.richtext.facet#link","uri":"https://lemmy.world/media/i0.png"},{"$type":"social.coves.richtext.facet#spoiler","reason":"title"}]},
		{"index":{"byteStart":8,"byteEnd":13},"features":[{"$type":"social.coves.richtext.facet#image","index":0}]}
	]`, recordFacetsJSON(t, record))
	assertPassesCovesImageRules(t, record)
}

// B16: an inline alt over 1000 graphemes becomes the gallery image's alt
// truncated as an attachment's is: its first 999 graphemes, trailing
// whitespace trimmed, then "…".
func TestPostGalleryLongInlineAltTruncated(t *testing.T) {
	h := newHarness(t)
	h.serveLemmyWorldFixtures()
	serveGalleryMedia(t, h, map[string]int{"/media/i0.png": 10})

	// 1001 graphemes: 998 "a", a space, "bb". The first 999 end in the
	// space, which is trimmed.
	alt := strings.Repeat("a", 998) + " bb"
	wantAlt := strings.Repeat("a", 998) + "…"
	record := materializeGalleryPage(t, h, galleryPage("!["+alt+"](https://lemmy.world/media/i0.png)"))

	require.Equal(t, alt, record["content"])
	assert.Equal(t, []galleryImage{{Alt: wantAlt, Width: 10, Height: 20}}, recordGallery(t, record))
	assert.JSONEq(t, `[`+facetJSONAt(0, 1001, imageFeatureJSON(0))+`]`, recordFacetsJSON(t, record))
	assertPassesCovesImageRules(t, record)
}
