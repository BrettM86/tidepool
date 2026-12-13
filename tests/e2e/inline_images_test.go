//go:build e2e

package e2e

// Inline markdown images in a bridged peer post, through the real stack: the
// bridge re-hosts each inline image as a blob in the post's gallery, after the
// post image (the lead image) and before any other attachment, and places it
// in the body with an #image facet over its alt text. A link post with an
// inline image becomes imagesWithAttachment, the link its external attachment.
// The Coves AppView's post view is where a reader sees the result.

import (
	"bytes"
	"encoding/json"
	"fmt"
	"image"
	"image/color"
	"image/png"
	"net/http"
	"net/url"
	"reflect"
	"strings"
	"testing"
	"time"
)

// TestInlineImagePost_GalleryAndPlacementsInAppView posts, as a peer user, an
// image post whose body references a second upload inline and a link post
// whose body references a third, and reads both back from the Coves AppView.
// Each upload has its own pixel size, so a gallery entry's aspectRatio names
// the upload it came from.
func TestInlineImagePost_GalleryAndPlacementsInAppView(t *testing.T) {
	if !peerRunsScenario(t) {
		return
	}
	parallel(t)
	h := newHarness(t)
	community, sub := setupSubscribedCommunity(t, h, "inlimg")
	h.awaitAppViewCommunityIndexed(t, sub.DID)
	user := h.peer.RegisterUser(t, h.uniqueName(t, "ines"))

	leadURL := user.UploadImage(t, "lead.png", sizedTestPNG(t, 30, 10))
	inlineURL := user.UploadImage(t, "inline.png", sizedTestPNG(t, 10, 30))
	linkInlineURL := user.UploadImage(t, "link-inline.png", sizedTestPNG(t, 20, 20))
	lane, ok := postProvenanceByLane[h.peer.Name()]
	if !ok {
		t.Fatalf("postProvenanceByLane has no %s row", h.peer.Name())
	}
	linkURL := lane.linkURL(h.suffix)

	l := h.newListener(t, cursorNow(), colPostV2)

	// A post carries one url on Lemmy and PieFed: an uploaded image there makes
	// it an image post (the lead image), a page makes it a link post.
	imageTitle := "Inline image post " + h.suffix
	user.CreateLinkPost(t, community.ID, imageTitle, "Before ![second pic]("+inlineURL+") after", leadURL)
	linkTitle := "Inline image link post " + h.suffix
	user.CreateLinkPost(t, community.ID, linkTitle, "Look ![third pic]("+linkInlineURL+") here", linkURL)

	awaitCreate := func(title string) *jsEvent {
		return l.await("post create "+title, func(e *jsEvent) bool {
			got, _ := fieldOf(e.Commit.Record, "title")
			return e.Commit.Collection == colPostV2 && e.Commit.Operation == opCreate && got == title
		})
	}
	imageEvent := awaitCreate(imageTitle)
	linkEvent := awaitCreate(linkTitle)

	// ── Image post: gallery [lead, inline], #image index 1 over "second pic" ──
	imageView := h.awaitCovesPostView(t, imageEvent.atURI(), imageEvent.Commit.CID)
	// The body as both peers federate it in source.content, rendered to text:
	// "Before " is bytes 0..7, "second pic" bytes 7..17.
	if got, _ := valueAtOK(imageView, "record", "content").(string); got != "Before second pic after" {
		t.Fatalf("image post record.content = %q, want %q", got, "Before second pic after")
	}
	if got, _ := valueAtOK(imageView, "embed", "$type").(string); got != "social.coves.embed.images#view" {
		t.Errorf("image post embed $type = %q, want social.coves.embed.images#view (embed %s)", got, jsonOf(valueAtOK(imageView, "embed")))
	}
	gallery := viewGallery(valueAtOK(imageView, "embed", "images"))
	wantGallery := []galleryImage{{Width: 30, Height: 10}, {Width: 10, Height: 30, Alt: "second pic"}}
	if !reflect.DeepEqual(sansLeadAlt(gallery), wantGallery) {
		t.Errorf("image post gallery = %+v, want %+v (lead upload, then the inline upload with its markdown alt)", gallery, wantGallery)
	}
	if got, want := imageFacets(valueAtOK(imageView, "record", "facets")), []imageFacet{{ByteStart: 7, ByteEnd: 17, Index: 1, Features: 1}}; !reflect.DeepEqual(got, want) {
		t.Errorf("image post #image facets = %+v, want %+v (facets %s)", got, want, jsonOf(valueAtOK(imageView, "record", "facets")))
	}

	// ── Link post: imagesWithAttachment, the inline image at index 0 ──
	linkView := h.awaitCovesPostView(t, linkEvent.atURI(), linkEvent.Commit.CID)
	// "Look " is bytes 0..5, "third pic" bytes 5..14.
	if got, _ := valueAtOK(linkView, "record", "content").(string); got != "Look third pic here" {
		t.Fatalf("link post record.content = %q, want %q", got, "Look third pic here")
	}
	if got, _ := valueAtOK(linkView, "embed", "$type").(string); got != "social.coves.embed.imagesWithAttachment#view" {
		t.Errorf("link post embed $type = %q, want social.coves.embed.imagesWithAttachment#view (embed %s)", got, jsonOf(valueAtOK(linkView, "embed")))
	}
	if got, _ := valueAtOK(linkView, "embed", "attachment", "$type").(string); got != "social.coves.embed.external#viewExternal" {
		t.Errorf("link post embed.attachment $type = %q, want social.coves.embed.external#viewExternal", got)
	}
	if got, _ := valueAtOK(linkView, "embed", "attachment", "uri").(string); got != linkURL {
		t.Errorf("link post embed.attachment uri = %q, want the shared link %q", got, linkURL)
	}
	if got, want := viewGallery(valueAtOK(linkView, "embed", "images", "images")), []galleryImage{{Width: 20, Height: 20, Alt: "third pic"}}; !reflect.DeepEqual(got, want) {
		t.Errorf("link post gallery = %+v, want %+v", got, want)
	}
	if got, want := imageFacets(valueAtOK(linkView, "record", "facets")), []imageFacet{{ByteStart: 5, ByteEnd: 14, Index: 0, Features: 1}}; !reflect.DeepEqual(got, want) {
		t.Errorf("link post #image facets = %+v, want %+v (facets %s)", got, want, jsonOf(valueAtOK(linkView, "record", "facets")))
	}
}

// TestInlineImageComment_PlacedInAppViewAndWithheldOnRemoval comments, as a
// peer user on a bridged post, with an inline image uploaded to the peer. The
// bridge re-hosts it as a blob in the comment's images embed, placed by an
// #image facet over its alt text, and the Coves AppView's comment view shows
// it. Once a moderator removes the comment, Tidepool's getBlob answers for that
// blob as for an absent one.
func TestInlineImageComment_PlacedInAppViewAndWithheldOnRemoval(t *testing.T) {
	if !peerRunsScenario(t) {
		return
	}
	parallel(t)
	h := newHarness(t)
	community, sub := setupSubscribedCommunity(t, h, "cmtimg")
	h.awaitAppViewCommunityIndexed(t, sub.DID)
	user := h.peer.RegisterUser(t, h.uniqueName(t, "ciro"))

	// Bytes unique to this run (8x8): a withhold left by a failed run must not
	// reach another run's image.
	inlineURL := user.UploadImage(t, "comment-inline.png", makeUniqueTestPNG(t, h.suffix+"/"+t.Name()))

	l := h.newListener(t, cursorNow(), colPostV2, colComment, colRemoval)
	title := "Inline image comment thread " + h.suffix
	post := user.CreatePost(t, community.ID, title, "a thread for an inline image comment")
	postEvent := l.await("post create "+title, func(e *jsEvent) bool {
		got, _ := fieldOf(e.Commit.Record, "title")
		return e.Commit.Collection == colPostV2 && e.Commit.Operation == opCreate && got == title
	})

	// "Before " is bytes 0..7, "comment pic" bytes 7..18.
	const wantContent = "Before comment pic after"
	comment := user.CreateComment(t, post.ID, 0, "Before ![comment pic]("+inlineURL+") after")
	commentEvent := l.await("comment create", func(e *jsEvent) bool {
		got, _ := fieldOf(e.Commit.Record, "content")
		return e.Commit.Collection == colComment && e.Commit.Operation == opCreate && got == wantContent
	})
	commentURI := commentEvent.atURI()

	// ── The AppView's comment view: images#view, #image index 0 over the alt ──
	view := h.awaitCovesComment(t, postEvent.atURI(), commentURI, "at the created cid",
		func(v covesCommentView) bool { return v.CID == commentEvent.Commit.CID })
	var record map[string]any
	if err := json.Unmarshal(view.Record, &record); err != nil {
		t.Fatalf("decode comment view record: %v (%s)", err, truncate(view.Record, 300))
	}
	if got, _ := valueAtOK(record, "content").(string); got != wantContent {
		t.Fatalf("comment record.content = %q, want %q", got, wantContent)
	}
	if got, _ := valueAtOK(view.Embed, "$type").(string); got != "social.coves.embed.images#view" {
		t.Errorf("comment embed $type = %q, want social.coves.embed.images#view (embed %s)", got, jsonOf(view.Embed))
	}
	if got, want := viewGallery(valueAtOK(view.Embed, "images")), []galleryImage{{Width: 8, Height: 8, Alt: "comment pic"}}; !reflect.DeepEqual(got, want) {
		t.Errorf("comment gallery = %+v, want %+v (the inline upload with its markdown alt)", got, want)
	}
	if got, want := imageFacets(valueAtOK(record, "facets")), []imageFacet{{ByteStart: 7, ByteEnd: 18, Index: 0, Features: 1}}; !reflect.DeepEqual(got, want) {
		t.Errorf("comment #image facets = %+v, want %+v (facets %s)", got, want, jsonOf(valueAtOK(record, "facets")))
	}

	// ── Tidepool serves the comment's blob ──
	authorDID := commentEvent.Did
	images, _ := valueAtOK(decodeRecord(t, commentEvent.Commit.Record), "embed", "images").([]any)
	if len(images) != 1 {
		t.Fatalf("comment record embed.images = %s, want exactly one image", jsonOf(images))
	}
	cid, _ := valueAtOK(images[0], "image", "ref", "$link").(string)
	if cid == "" {
		t.Fatalf("comment record embed image ref.$link is empty (image %s)", jsonOf(images[0]))
	}
	h.bridgeGetBlob(t, authorDID, cid)

	// ── A moderator removes the comment: the blob is withheld ──
	h.lemmy(t).RemoveComment(t, comment.ID, true, "removed inline image comment e2e")
	digest := subjectRKey(commentURI)
	l.await("comment removal record written", func(e *jsEvent) bool {
		uri, _ := fieldOf(e.Commit.Record, "subject", "uri")
		return e.Commit.Collection == colRemoval && e.Commit.Operation != opDelete &&
			e.Did == sub.DID && uri == commentURI
	})
	h.awaitRecordPresent(t, sub.DID, colRemoval, digest, "comment removal after the moderator's remove")
	assertBlobAbsent(t, h, authorDID, cid, "while the comment is removed")
}

// sizedTestPNG is a width x height PNG, so a stored image's aspectRatio names
// the upload it came from.
func sizedTestPNG(t *testing.T, width, height int) []byte {
	t.Helper()
	img := image.NewRGBA(image.Rect(0, 0, width, height))
	for x := range width {
		for y := range height {
			img.Set(x, y, color.RGBA{R: uint8(x * 8), G: uint8(y * 8), B: 0x60, A: 0xff})
		}
	}
	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		t.Fatalf("encode %dx%d test png: %v", width, height, err)
	}
	return buf.Bytes()
}

// awaitCovesPostView polls the AppView's social.coves.community.post.get
// until it serves the postView of postURI at cid, and returns it decoded.
func (h *harness) awaitCovesPostView(t *testing.T, postURI, cid string) map[string]any {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	var last string
	for {
		status, body, err := h.covesXRPC(http.MethodGet, "social.coves.community.post.get", url.Values{"uris": {postURI}}, nil, "")
		switch {
		case err != nil:
			last = "error: " + err.Error()
		case status != http.StatusOK:
			last = fmt.Sprintf("HTTP %d: %s", status, truncate(body, 300))
		default:
			var out struct {
				Posts []map[string]any `json:"posts"`
			}
			if err := json.Unmarshal(body, &out); err != nil {
				last = fmt.Sprintf("decode: %v (%s)", err, truncate(body, 300))
				break
			}
			for _, post := range out.Posts {
				if post["uri"] == postURI && post["cid"] == cid {
					return post
				}
			}
			last = "no postView at cid " + cid + ": " + truncate(body, 300)
		}
		if time.Now().After(deadline) {
			t.Fatalf("Coves AppView never served post %s at %s within %s (last: %s)", postURI, cid, eventTimeout, last)
		}
		time.Sleep(time.Second)
	}
}

// valueAtOK walks root by map keys, returning nil where the path is missing,
// so an assertion on a wrong-shaped view reports instead of stopping.
func valueAtOK(root any, path ...string) any {
	current := root
	for _, key := range path {
		object, ok := current.(map[string]any)
		if !ok {
			return nil
		}
		current = object[key]
	}
	return current
}

func jsonOf(value any) string {
	raw, err := json.Marshal(value)
	if err != nil {
		return fmt.Sprintf("%v", value)
	}
	return truncate(raw, 600)
}

// galleryImage is one #viewImage entry by its aspectRatio and alt.
type galleryImage struct {
	Width, Height int
	Alt           string
}

// viewGallery reads a social.coves.embed.images#view (or its images list) in
// order. An entry with no aspectRatio reads as 0x0.
func viewGallery(value any) []galleryImage {
	if object, ok := value.(map[string]any); ok {
		value = object["images"]
	}
	entries, _ := value.([]any)
	var gallery []galleryImage
	for _, entry := range entries {
		width, _ := valueAtOK(entry, "aspectRatio", "width").(float64)
		height, _ := valueAtOK(entry, "aspectRatio", "height").(float64)
		alt, _ := valueAtOK(entry, "alt").(string)
		gallery = append(gallery, galleryImage{Width: int(width), Height: int(height), Alt: alt})
	}
	return gallery
}

// sansLeadAlt drops the lead image's alt: the lead upload was posted with no
// alt text, and whether a peer fills the attachment's name is not this
// scenario's concern.
func sansLeadAlt(gallery []galleryImage) []galleryImage {
	out := append([]galleryImage(nil), gallery...)
	if len(out) > 0 {
		out[0].Alt = ""
	}
	return out
}

// imageFacet is one facet carrying a social.coves.richtext.facet#image
// feature: its byte range, the feature's gallery index, and how many features
// the facet has in all (an #image facet has exactly one).
type imageFacet struct {
	ByteStart, ByteEnd, Index, Features int
}

func imageFacets(value any) []imageFacet {
	facets, _ := value.([]any)
	var out []imageFacet
	for _, facet := range facets {
		features, _ := valueAtOK(facet, "features").([]any)
		for _, feature := range features {
			if valueAtOK(feature, "$type") != facetImage {
				continue
			}
			start, _ := valueAtOK(facet, "index", "byteStart").(float64)
			end, _ := valueAtOK(facet, "index", "byteEnd").(float64)
			index, _ := valueAtOK(feature, "index").(float64)
			out = append(out, imageFacet{ByteStart: int(start), ByteEnd: int(end), Index: int(index), Features: len(features)})
		}
	}
	return out
}

// TestInlineImagePost_EditCarriesBlobAndOriginDeleteDropsToLink (B10) posts,
// as a Lemmy 0.19 user, a text post with an inline image in its first
// paragraph. An edit that moves the image to the second paragraph, with the
// image still served, keeps the same blob, now placed at the new range. Once
// the image is deleted from the peer's pictrs, a further edit leaves the
// image as a link facet with its blob gone from the post view.
func TestInlineImagePost_EditCarriesBlobAndOriginDeleteDropsToLink(t *testing.T) {
	if !peerRunsScenario(t) {
		return
	}
	parallel(t)
	h := newHarness(t)
	community, sub := setupSubscribedCommunity(t, h, "inlmove")
	h.awaitAppViewCommunityIndexed(t, sub.DID)
	user, ok := h.peer.RegisterUser(t, h.uniqueName(t, "milo")).(*lemmyClient)
	if !ok {
		t.Fatalf("peer %s user is not a Lemmy 0.19 client; this scenario deletes through Lemmy 0.19's pictrs delete token", h.peer.Name())
	}

	// Bytes unique to this run, so the blob is this run's alone.
	upload := user.uploadDeletableImage(t, "moved.png", makeUniqueTestPNG(t, h.suffix+"/"+t.Name()))
	inlineURL := upload.URL

	l := h.newListener(t, cursorNow(), colPostV2)
	title := "Inline image moved post " + h.suffix
	post := user.CreatePost(t, community.ID, title, "Lead ![moved pic]("+inlineURL+") here\n\nSecond paragraph")
	createEvent := l.await("post create "+title, func(e *jsEvent) bool {
		got, _ := fieldOf(e.Commit.Record, "title")
		return e.Commit.Collection == colPostV2 && e.Commit.Operation == opCreate && got == title
	})
	postURI := createEvent.atURI()
	awaitUpdate := func(what, content string) *jsEvent {
		return l.await(what, func(e *jsEvent) bool {
			got, _ := fieldOf(e.Commit.Record, "content")
			return e.Commit.Collection == colPostV2 && e.Commit.Operation == opUpdate &&
				e.atURI() == postURI && got == content
		})
	}

	// ── Created: the image placed in the first paragraph ──
	// "Lead " is bytes 0..5, "moved pic" bytes 5..14.
	createdView := h.awaitCovesPostView(t, postURI, createEvent.Commit.CID)
	if got, want := valueAtOK(createdView, "record", "content"), "Lead moved pic here\n\nSecond paragraph"; got != want {
		t.Fatalf("created record.content = %q, want %q", got, want)
	}
	if got, want := imageFacets(valueAtOK(createdView, "record", "facets")), []imageFacet{{ByteStart: 5, ByteEnd: 14, Index: 0, Features: 1}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("created #image facets = %+v, want %+v (facets %s)", got, want, jsonOf(valueAtOK(createdView, "record", "facets")))
	}
	createdCIDs := viewRecordImageCIDs(createdView)
	if len(createdCIDs) != 1 || createdCIDs[0] == "" {
		t.Fatalf("created view record embed image CIDs = %q, want exactly one (embed %s)", createdCIDs, jsonOf(valueAtOK(createdView, "record", "embed")))
	}
	blobCID := createdCIDs[0]
	if !viewGalleryNamesCID(createdView, blobCID) {
		t.Fatalf("created view gallery does not serve blob %s (embed %s)", blobCID, jsonOf(valueAtOK(createdView, "embed")))
	}

	// ── Edit 1: the image moves to the second paragraph, still served ──
	// "Lead here" is bytes 0..9, "\n\n" 9..11, "Second paragraph " 11..28,
	// "moved pic" 28..37.
	const movedContent = "Lead here\n\nSecond paragraph moved pic"
	user.EditPost(t, post.ID, "Lead here\n\nSecond paragraph ![moved pic]("+inlineURL+")")
	movedEvent := awaitUpdate("post update moving the image", movedContent)
	movedView := h.awaitCovesPostView(t, postURI, movedEvent.Commit.CID)
	if got, want := imageFacets(valueAtOK(movedView, "record", "facets")), []imageFacet{{ByteStart: 28, ByteEnd: 37, Index: 0, Features: 1}}; !reflect.DeepEqual(got, want) {
		t.Errorf("moved #image facets = %+v, want %+v (facets %s)", got, want, jsonOf(valueAtOK(movedView, "record", "facets")))
	}
	if got := viewRecordImageCIDs(movedView); !reflect.DeepEqual(got, []string{blobCID}) {
		t.Errorf("moved view record embed image CIDs = %q, want the created blob [%s]", got, blobCID)
	}
	if !viewGalleryNamesCID(movedView, blobCID) {
		t.Errorf("moved view gallery does not serve the created blob %s (embed %s)", blobCID, jsonOf(valueAtOK(movedView, "embed")))
	}

	// ── The image is deleted at the peer, then the post is edited again ──
	user.deleteImage(t, upload)
	// "Lead here, edited" is bytes 0..17, "\n\n" 17..19, "Second paragraph "
	// 19..36, "moved pic" 36..45.
	const linkContent = "Lead here, edited\n\nSecond paragraph moved pic"
	user.EditPost(t, post.ID, "Lead here, edited\n\nSecond paragraph ![moved pic]("+inlineURL+")")
	linkEvent := awaitUpdate("post update after the origin delete", linkContent)
	linkView := h.awaitCovesPostView(t, postURI, linkEvent.Commit.CID)
	if got := imageFacets(valueAtOK(linkView, "record", "facets")); len(got) != 0 {
		t.Errorf("after the origin delete #image facets = %+v, want none (facets %s)", got, jsonOf(valueAtOK(linkView, "record", "facets")))
	}
	wantFacets := []any{map[string]any{
		"index":    map[string]any{"byteStart": float64(36), "byteEnd": float64(45)},
		"features": []any{map[string]any{"$type": facetLink, "uri": inlineURL}},
	}}
	if got := valueAtOK(linkView, "record", "facets"); !reflect.DeepEqual(got, wantFacets) {
		t.Errorf("after the origin delete facets = %s, want the link facet %s", jsonOf(got), jsonOf(wantFacets))
	}
	if got := viewRecordImageCIDs(linkView); len(got) != 0 {
		t.Errorf("after the origin delete view record embed image CIDs = %q, want none", got)
	}
	if viewGalleryNamesCID(linkView, blobCID) {
		t.Errorf("after the origin delete the view gallery still serves blob %s (embed %s)", blobCID, jsonOf(valueAtOK(linkView, "embed")))
	}
}

// viewRecordImageCIDs reads the blob CIDs of a post view's record embed
// images (embed.images, or embed.images.images for imagesWithAttachment), in
// order.
func viewRecordImageCIDs(view map[string]any) []string {
	images := valueAtOK(view, "record", "embed", "images")
	if object, ok := images.(map[string]any); ok {
		images = object["images"]
	}
	entries, _ := images.([]any)
	var cids []string
	for _, entry := range entries {
		cid, _ := valueAtOK(entry, "image", "ref", "$link").(string)
		cids = append(cids, cid)
	}
	return cids
}

// viewGalleryNamesCID reports whether any gallery entry of a post view's
// embed has a thumb or fullsize URL naming cid: the AppView builds both from
// the blob's CID, through its image proxy or as a getBlob URL.
func viewGalleryNamesCID(view map[string]any, cid string) bool {
	for _, images := range []any{valueAtOK(view, "embed", "images"), valueAtOK(view, "embed", "images", "images")} {
		entries, _ := images.([]any)
		for _, entry := range entries {
			for _, key := range []string{"thumb", "fullsize"} {
				if u, _ := valueAtOK(entry, key).(string); u != "" && strings.Contains(u, cid) {
					return true
				}
			}
		}
	}
	return false
}
