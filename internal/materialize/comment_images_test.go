package materialize

import (
	"context"
	"fmt"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/testutil"
)

// Comment images: bridged comments (MaterializeComment) and remote comments
// in hosted Groups (WriteDirectComment) carry a social.coves.embed.images
// embed of their fetched inline images, placed with #image facets over each
// image's alt, stored under the comment's at-uri. Comments fetch inline
// images only, at most 8 inline fetch attempts per record, failures
// included. Fixture conventions are post_gallery_test.go's: every origin
// image is a PNG of a distinct width, so each embed entry's aspectRatio
// names its source. Expected embeds, request sequences and facets are
// literals written from the fixture text.

const (
	// commentImagesCommentID is the bridged comment under test, by personID
	// on the fixture page.
	commentImagesCommentID = "https://lemmy.world/comment/90501"
	// directImagesCommentID is the hosted-Group comment under test, by
	// directMediaAuthorID on directGalleryPage's post.
	directImagesCommentID = "https://lemmy.test/comment/88001"
	// directImagesPostID is directGalleryPage's post id.
	directImagesPostID = "https://lemmy.test/post/77001"
)

// commentImagesThread materializes the fixture page (and with it its author
// personID and the community), so a bridged comment on pageID needs no
// ancestor walk and its author is already bridged.
func commentImagesThread(t *testing.T, h *harness) {
	t.Helper()
	h.serveLemmyWorldFixtures()
	_, err := h.m.MaterializePost(context.Background(), loadFixtureObject(t, "page_lemmy_world.json"), groupID)
	require.NoError(t, err)
}

// bridgedImageComment is a Lemmy comment by personID on pageID with body
// markdown.
func bridgedImageComment(id, markdown string) map[string]any {
	return note(id, personID, pageID, markdown, "2026-12-02T10:00:00.000000Z")
}

// materializeBridgedComment materializes comment as a bridged comment and
// returns its record.
func materializeBridgedComment(t *testing.T, h *harness, comment map[string]any) map[string]any {
	t.Helper()
	_, err := h.m.MaterializeComment(context.Background(), mustObject(t, comment), groupID)
	require.NoError(t, err)
	return h.recordFor(t, comment["id"].(string))
}

// directCommentThread writes the hosted-Group post the direct comment
// replies to (bridging directMediaAuthorID with it) and returns the comment's
// reply refs: that post as both root and parent.
func directCommentThread(t *testing.T, h *harness) map[string]any {
	t.Helper()
	h.serveDirectMediaAuthor()
	writeDirectGalleryPage(t, h, directGalleryPage(t, "the parent post", 0))
	mapping, err := h.objects.GetByAPID(context.Background(), directImagesPostID)
	require.NoError(t, err)
	return map[string]any{
		"root":   strongRef(mapping.ATURI, mapping.CID),
		"parent": strongRef(mapping.ATURI, mapping.CID),
	}
}

// directImageComment is a comment by directMediaAuthorID on
// directGalleryPage's post with body markdown.
func directImageComment(markdown string) map[string]any {
	comment := note(directImagesCommentID, directMediaAuthorID, directImagesPostID, markdown, "2026-12-05T11:00:00.000000Z")
	delete(comment, "audience")
	return comment
}

// writeDirectComment writes comment through the hosted-Group path with reply
// refs reply and returns its record.
func writeDirectComment(t *testing.T, h *harness, comment, reply map[string]any) map[string]any {
	t.Helper()
	_, err := h.m.WriteDirectComment(context.Background(), mustObject(t, comment), reply, hostedCommunityDID, noSideEffect)
	require.NoError(t, err)
	return h.recordFor(t, comment["id"].(string))
}

// servePNGAt serves body as image/png at path on every host.
func servePNGAt(h *harness, path string, body []byte) {
	h.mux.HandleFunc("GET "+path, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "image/png")
		_, _ = w.Write(body)
	})
}

// recordBlobRefCIDs is the CIDs record_blob_refs indexes for apID's record
// (its repo and collection/rkey path), sorted.
func recordBlobRefCIDs(t *testing.T, h *harness, apID string) []string {
	t.Helper()
	mapping, err := h.objects.GetByAPID(context.Background(), apID)
	require.NoError(t, err)
	rows, err := testutil.DB(t).Query(`SELECT cid FROM record_blob_refs WHERE did = $1 AND path = $2 ORDER BY cid`,
		mapping.DID, mapping.Collection+"/"+mapping.RKey)
	require.NoError(t, err)
	defer func() { _ = rows.Close() }()
	cids := []string{}
	for rows.Next() {
		var cid string
		require.NoError(t, rows.Scan(&cid))
		cids = append(cids, cid)
	}
	require.NoError(t, rows.Err())
	return cids
}

// B1 (acceptance): a bridged comment with text and one inline image gets an
// images embed of that one blob with the markdown alt, an #image facet
// index 0 over the alt, the blob indexed under the comment's at-uri in the
// author's repo, and the bytes the origin served stored under the author.
func TestCommentInlineImagePlaced(t *testing.T) {
	h := newHarness(t)
	commentImagesThread(t, h)
	imageBytes := pngFixture(t, 51, 20)
	servePNGAt(h, "/media/comment-cat.png", imageBytes)

	// Rendered "Look a cat here": "a cat" is bytes [5,10).
	record := materializeBridgedComment(t, h, bridgedImageComment(commentImagesCommentID,
		"Look ![a cat](https://lemmy.world/media/comment-cat.png) here"))

	require.Equal(t, "Look a cat here", record["content"])
	assert.Equal(t, []galleryImage{{Alt: "a cat", Width: 51, Height: 20}}, recordGallery(t, record))
	assert.JSONEq(t, `[`+facetJSONAt(5, 10, imageFeatureJSON(0))+`]`, recordFacetsJSON(t, record))
	assertPassesCovesImageRules(t, record)

	images := recordGalleryRefs(t, record)
	require.Len(t, images, 1, "the comment's embed holds the one inline image")
	ref := embedImageRef(t, record)
	assert.Equal(t, []string{ref.CID}, recordBlobRefCIDs(t, h, commentImagesCommentID),
		"the blob is referenced by the comment's at-uri")
	data, mimeType := storedMedia(t, h, galleryAuthorDID(), images[0].Image)
	assert.Equal(t, "image/png", mimeType)
	assert.Equal(t, imageBytes, data, "the author's repo holds the bytes the origin served")
}

// B2: a hosted-Group comment that is only `![](url)` is accepted with
// content "image" and the image placed over it.
func TestDirectCommentImageOnlyAccepted(t *testing.T) {
	h := newHarness(t)
	reply := directCommentThread(t, h)
	imageBytes := pngFixture(t, 52, 20)
	servePNGAt(h, "/media/only.png", imageBytes)

	comment := directImageComment("![](https://lemmy.test/media/only.png)")
	_, err := h.m.WriteDirectComment(context.Background(), mustObject(t, comment), reply, hostedCommunityDID, noSideEffect)
	require.NoError(t, err, "an image-only comment is accepted")
	record := h.recordFor(t, directImagesCommentID)

	// Rendered "image": bytes [0,5).
	require.Equal(t, "image", record["content"])
	assert.Equal(t, []int{52}, galleryWidths(t, record))
	assert.JSONEq(t, `[`+facetJSONAt(0, 5, imageFeatureJSON(0))+`]`, recordFacetsJSON(t, record))
	assertPassesCovesImageRules(t, record)

	images := recordGalleryRefs(t, record)
	require.Len(t, images, 1, "the comment's embed holds the one inline image")
	data, _ := storedMedia(t, h, testDIDFor("mediaposter", "lemmy.test"), images[0].Image)
	assert.Equal(t, imageBytes, data, "the author's repo holds the bytes the origin served")
}

// B3: a bridged comment places at most 8 distinct fetched inline images;
// the 9th, a repeat of a placed URL and an image that fails at origin stay
// today's link facets, and an image in a fenced code block is code text,
// never fetched.
func TestCommentInlineImagesCapRepeatCodeAndFailure(t *testing.T) {
	t.Run("nine distinct, a repeat and a code block", func(t *testing.T) {
		h := newHarness(t)
		commentImagesThread(t, h)
		widths := map[string]int{"/media/code.png": 40}
		for k := range 9 {
			widths[fmt.Sprintf("/media/i%d.png", k)] = 10 + k
		}
		serveGalleryMedia(t, h, widths)

		// Rendered "a b c d e f g h i j\n\n![k](https://lemmy.world/media/code.png)":
		// alt k of the first nine at bytes [2k, 2k+1), the repeat "j" at
		// [18,19), the code block at [21,61).
		body := inlineImagesBody("lemmy.world", "a", "b", "c", "d", "e", "f", "g", "h", "i") +
			" ![j](https://lemmy.world/media/i0.png)" +
			"\n\n```\n![k](https://lemmy.world/media/code.png)\n```"
		record := materializeBridgedComment(t, h, bridgedImageComment(commentImagesCommentID, body))

		require.Equal(t, "a b c d e f g h i j\n\n![k](https://lemmy.world/media/code.png)", record["content"])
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
			facetJSONAt(16, 17, linkFeatureJSON("https://lemmy.world/media/i8.png"))+`,`+
			facetJSONAt(18, 19, linkFeatureJSON("https://lemmy.world/media/i0.png"))+`,`+
			facetJSONAt(21, 61, `{"$type":"social.coves.richtext.facet#codeBlock"}`)+`]`,
			recordFacetsJSON(t, record))
		assert.Zero(t, h.requestCount("lemmy.world", "/media/code.png"), "the code block's image is never requested")
		assertPassesCovesImageRules(t, record)
	})

	t.Run("middle image fails at origin", func(t *testing.T) {
		h := newHarness(t)
		commentImagesThread(t, h)
		serveGalleryMedia(t, h, map[string]int{"/media/i0.png": 10, "/media/i2.png": 12}, "/media/i1.png")

		// Rendered "x y z": x [0,1), y [2,3), z [4,5).
		record := materializeBridgedComment(t, h, bridgedImageComment(commentImagesCommentID,
			inlineImagesBody("lemmy.world", "x", "y", "z")))

		require.Equal(t, "x y z", record["content"])
		assert.Equal(t, []int{10, 12}, galleryWidths(t, record))
		assert.JSONEq(t, `[`+
			facetJSONAt(0, 1, imageFeatureJSON(0))+`,`+
			facetJSONAt(2, 3, linkFeatureJSON("https://lemmy.world/media/i1.png"))+`,`+
			facetJSONAt(4, 5, imageFeatureJSON(1))+`]`,
			recordFacetsJSON(t, record))
		assertPassesCovesImageRules(t, record)
	})
}

// B4: on both comment paths, with every inline image answering 500, the
// origin sees exactly the first 8 URLs in body order, each once, and every
// image stays a link facet with no embed.
func TestCommentInlineFetchAttemptCap(t *testing.T) {
	alts := []string{"a", "b", "c", "d", "e", "f", "g", "h", "i"}
	wantRequests := []string{"/media/i0.png", "/media/i1.png", "/media/i2.png", "/media/i3.png",
		"/media/i4.png", "/media/i5.png", "/media/i6.png", "/media/i7.png"}
	for _, tc := range []struct {
		name   string
		direct bool
		host   string
	}{
		{name: "bridged", host: "lemmy.world"},
		{name: "hosted-Group", direct: true, host: "lemmy.test"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			failing := make([]string, 0, len(alts))
			for k := range alts {
				failing = append(failing, fmt.Sprintf("/media/i%d.png", k))
			}
			serveGalleryMedia(t, h, nil, failing...)

			body := inlineImagesBody(tc.host, alts...)
			var record map[string]any
			if tc.direct {
				reply := directCommentThread(t, h)
				record = writeDirectComment(t, h, directImageComment(body), reply)
			} else {
				commentImagesThread(t, h)
				record = materializeBridgedComment(t, h, bridgedImageComment(commentImagesCommentID, body))
			}

			assert.Equal(t, wantRequests, mediaRequestPaths(h),
				"exactly the first 8 inline URLs in body order, each once")
			assert.NotContains(t, record, "embed", "no image fetched, so no embed")
			// Rendered "a b c d e f g h i": alt k at bytes [2k, 2k+1).
			want := `[`
			for k := range alts {
				if k > 0 {
					want += `,`
				}
				want += facetJSONAt(2*k, 2*k+1, linkFeatureJSON(fmt.Sprintf("https://%s/media/i%d.png", tc.host, k)))
			}
			want += `]`
			assert.JSONEq(t, want, recordFacetsJSON(t, record))
		})
	}
}
