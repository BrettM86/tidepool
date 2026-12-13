package materialize

import (
	"context"
	"encoding/json"
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const carryForwardPostID = "https://lemmy.world/post/70401"

// embedImageRefs returns the JSON of each image blob ref in the post's
// images embed, in order, failing when the embed is not an images embed.
func embedImageRefs(t *testing.T, h *harness, apID string) []string {
	t.Helper()
	record := h.recordFor(t, apID)
	raw, err := json.Marshal(record["embed"])
	require.NoError(t, err)
	var embed struct {
		Type   string `json:"$type"`
		Images []struct {
			Image json.RawMessage `json:"image"`
		} `json:"images"`
	}
	require.NoError(t, json.Unmarshal(raw, &embed))
	require.Equal(t, "social.coves.embed.images", embed.Type, "post must carry an images embed")
	refs := make([]string, 0, len(embed.Images))
	for _, image := range embed.Images {
		refs = append(refs, string(image.Image))
	}
	return refs
}

// TestRematerializeKeepsImageBlobWhenAttachmentFetchFails: Lemmy 0.19 sends
// every post twice (Announce{Create} then an update) and edits re-send it.
// When the attachment fetch fails transiently on such a re-materialization,
// the record keeps the image blob it already holds for that attachment
// rather than swapping in the Page's thumbnail, whose different CID no
// community-removal or operator withhold of the original covers.
func TestRematerializeKeepsImageBlobWhenAttachmentFetchFails(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	h.serveLemmyWorldFixtures()

	full := jpegFixture(t, 120, 80)
	thumb := jpegFixture(t, 60, 40)
	var failFull atomic.Bool
	h.mux.HandleFunc("GET /media/full.jpg", func(w http.ResponseWriter, _ *http.Request) {
		if failFull.Load() {
			http.Error(w, "connection closed", http.StatusBadGateway)
			return
		}
		w.Header().Set("Content-Type", "image/jpeg")
		_, _ = w.Write(full)
	})
	h.mux.HandleFunc("GET /media/thumb.jpg", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "image/jpeg")
		_, _ = w.Write(thumb)
	})

	post := page(carryForwardPostID, personID, groupID, "an image post", "2026-12-01T10:00:00.000000Z")
	post["attachment"] = []any{map[string]any{
		"type": "Image", "href": "https://lemmy.world/media/full.jpg", "name": "alt text",
	}}
	post["image"] = map[string]any{"type": "Image", "url": "https://lemmy.world/media/thumb.jpg"}

	_, err := h.m.MaterializePost(ctx, mustObject(t, post), groupID)
	require.NoError(t, err)
	first := embedImageRefs(t, h, carryForwardPostID)
	require.Len(t, first, 1)

	failFull.Store(true)
	post["updated"] = "2026-12-01T10:05:00.000000Z"
	_, err = h.m.MaterializePost(ctx, mustObject(t, post), groupID)
	require.NoError(t, err)

	second := embedImageRefs(t, h, carryForwardPostID)
	require.Len(t, second, 1)
	assert.Equal(t, first[0], second[0],
		"a failed re-fetch of the same attachment must keep the stored image blob, not swap in the thumbnail")
}

// serveSwitchableImage serves body as a JPEG at path until the returned
// status is set, then answers that status instead.
func serveSwitchableImage(h *harness, path string, body []byte) *atomic.Int32 {
	var status atomic.Int32
	h.mux.HandleFunc("GET "+path, func(w http.ResponseWriter, _ *http.Request) {
		if code := int(status.Load()); code != 0 {
			http.Error(w, http.StatusText(code), code)
			return
		}
		w.Header().Set("Content-Type", "image/jpeg")
		_, _ = w.Write(body)
	})
	return &status
}

// imageAttachment is a Lemmy Image attachment of the lemmy.world media path.
func imageAttachment(path, name string) map[string]any {
	attachment := map[string]any{"type": "Image", "href": "https://lemmy.world" + path}
	if name != "" {
		attachment["name"] = name
	}
	return attachment
}

// carryForwardPost is an image post whose Page thumbnail is served at
// /media/thumb.jpg, always answering 200.
func carryForwardPost(t *testing.T, h *harness, id string, attachments ...any) map[string]any {
	t.Helper()
	serveSwitchableImage(h, "/media/thumb.jpg", jpegFixture(t, 60, 40))
	post := page(id, personID, groupID, "an image post", "2026-12-01T10:00:00.000000Z")
	post["attachment"] = attachments
	post["image"] = map[string]any{"type": "Image", "url": "https://lemmy.world/media/thumb.jpg"}
	return post
}

// rematerialize re-delivers post as an edit.
func rematerialize(t *testing.T, h *harness, post map[string]any) {
	t.Helper()
	post["updated"] = "2026-12-01T10:05:00.000000Z"
	_, err := h.m.MaterializePost(context.Background(), mustObject(t, post), groupID)
	require.NoError(t, err)
}

// TestRematerializeDropsImageRemovedAtOriginWithoutThumbnail: when the
// attachment of an image the record holds answers 404 or 410 on a
// re-materialization, the image is gone at origin, so the record drops it;
// the Page's thumbnail, another file under another CID, does not take its
// place.
func TestRematerializeDropsImageRemovedAtOriginWithoutThumbnail(t *testing.T) {
	for _, status := range []int{http.StatusNotFound, http.StatusGone} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			h := newHarness(t)
			h.serveLemmyWorldFixtures()
			full := serveSwitchableImage(h, "/media/full.jpg", jpegFixture(t, 120, 80))
			post := carryForwardPost(t, h, carryForwardPostID, imageAttachment("/media/full.jpg", "alt text"))

			_, err := h.m.MaterializePost(context.Background(), mustObject(t, post), groupID)
			require.NoError(t, err)
			require.Len(t, embedImageRefs(t, h, carryForwardPostID), 1)

			full.Store(int32(status))
			rematerialize(t, h, post)

			assert.Nil(t, h.recordFor(t, carryForwardPostID)["embed"],
				"an image removed at origin is dropped, not replaced by the Page thumbnail")
		})
	}
}

// TestRematerializeAddedAttachmentKeepsHeldImagesWhenAllFail: an edit adds
// a second attachment and both fail transiently. The images no longer map
// onto the attachments by position, so the record keeps the images it holds
// as they are, and the thumbnail does not replace them.
func TestRematerializeAddedAttachmentKeepsHeldImagesWhenAllFail(t *testing.T) {
	h := newHarness(t)
	h.serveLemmyWorldFixtures()
	first := serveSwitchableImage(h, "/media/a.jpg", jpegFixture(t, 120, 80))
	second := serveSwitchableImage(h, "/media/c.jpg", jpegFixture(t, 90, 90))
	post := carryForwardPost(t, h, carryForwardPostID, imageAttachment("/media/a.jpg", "first"))

	_, err := h.m.MaterializePost(context.Background(), mustObject(t, post), groupID)
	require.NoError(t, err)
	held := embedImageRefs(t, h, carryForwardPostID)
	require.Len(t, held, 1)

	first.Store(http.StatusBadGateway)
	second.Store(http.StatusBadGateway)
	post["attachment"] = []any{imageAttachment("/media/a.jpg", "first"), imageAttachment("/media/c.jpg", "added")}
	rematerialize(t, h, post)

	assert.Equal(t, held, embedImageRefs(t, h, carryForwardPostID),
		"the held image stays and the thumbnail does not replace it")
}

// TestRematerializeKeepsHeldImageAtItsPosition: of two attachments, the
// second fails transiently; the record keeps the image it holds for the
// second position, after the re-fetched first.
func TestRematerializeKeepsHeldImageAtItsPosition(t *testing.T) {
	h := newHarness(t)
	h.serveLemmyWorldFixtures()
	serveSwitchableImage(h, "/media/a.jpg", jpegFixture(t, 120, 80))
	second := serveSwitchableImage(h, "/media/b.jpg", jpegFixture(t, 90, 90))
	post := carryForwardPost(t, h, carryForwardPostID,
		imageAttachment("/media/a.jpg", "first"), imageAttachment("/media/b.jpg", "second"))

	_, err := h.m.MaterializePost(context.Background(), mustObject(t, post), groupID)
	require.NoError(t, err)
	held := embedImageRefs(t, h, carryForwardPostID)
	require.Len(t, held, 2)
	require.NotEqual(t, held[0], held[1])

	second.Store(http.StatusBadGateway)
	rematerialize(t, h, post)

	assert.Equal(t, held, embedImageRefs(t, h, carryForwardPostID),
		"each image stays at its attachment's position")
}

// TestRematerializeCarriedImageTakesCurrentAlt: a carried image's alt comes
// from the attachment as the edit sends it, not from the stored record.
func TestRematerializeCarriedImageTakesCurrentAlt(t *testing.T) {
	for _, test := range []struct {
		name    string
		newName string
	}{
		{name: "renamed", newName: "new alt"},
		{name: "cleared", newName: ""},
	} {
		t.Run(test.name, func(t *testing.T) {
			h := newHarness(t)
			h.serveLemmyWorldFixtures()
			full := serveSwitchableImage(h, "/media/full.jpg", jpegFixture(t, 120, 80))
			post := carryForwardPost(t, h, carryForwardPostID, imageAttachment("/media/full.jpg", "old alt"))

			_, err := h.m.MaterializePost(context.Background(), mustObject(t, post), groupID)
			require.NoError(t, err)
			held := embedImageRefs(t, h, carryForwardPostID)
			require.Len(t, held, 1)

			full.Store(http.StatusBadGateway)
			post["attachment"] = []any{imageAttachment("/media/full.jpg", test.newName)}
			rematerialize(t, h, post)

			require.Equal(t, held, embedImageRefs(t, h, carryForwardPostID))
			embed, ok := h.recordFor(t, carryForwardPostID)["embed"].(map[string]any)
			require.True(t, ok)
			images, ok := embed["images"].([]any)
			require.True(t, ok)
			image, ok := images[0].(map[string]any)
			require.True(t, ok)
			if test.newName == "" {
				assert.NotContains(t, image, "alt", "a cleared name clears the carried image's alt")
			} else {
				assert.Equal(t, test.newName, image["alt"])
			}
		})
	}
}

// TestRematerializeDoesNotRestoreImageTombstonedAtOrigin: stored [A, B] in a
// record stored without source rows, an edit sends [A, B, C], A answers 410 and B and C fail transiently. The
// images no longer map by position, and A is gone at origin, so the record
// does not fall back to the images it holds: the tombstoned A is not
// restored, and the thumbnail does not replace them either.
func TestRematerializeDoesNotRestoreImageTombstonedAtOrigin(t *testing.T) {
	h := newHarness(t)
	h.serveLemmyWorldFixtures()
	first := serveSwitchableImage(h, "/media/a.jpg", jpegFixture(t, 120, 80))
	second := serveSwitchableImage(h, "/media/b.jpg", jpegFixture(t, 90, 90))
	third := serveSwitchableImage(h, "/media/c.jpg", jpegFixture(t, 70, 50))
	post := carryForwardPost(t, h, carryForwardPostID,
		imageAttachment("/media/a.jpg", "first"), imageAttachment("/media/b.jpg", "second"))

	_, err := h.m.MaterializePost(context.Background(), mustObject(t, post), groupID)
	require.NoError(t, err)
	require.Len(t, embedImageRefs(t, h, carryForwardPostID), 2)
	clearRecordImageSources(t, h, carryForwardPostID)

	first.Store(http.StatusGone)
	second.Store(http.StatusBadGateway)
	third.Store(http.StatusBadGateway)
	post["attachment"] = []any{
		imageAttachment("/media/a.jpg", "first"),
		imageAttachment("/media/b.jpg", "second"),
		imageAttachment("/media/c.jpg", "third"),
	}
	rematerialize(t, h, post)

	assert.Nil(t, h.recordFor(t, carryForwardPostID)["embed"],
		"an image tombstoned at origin is not restored from the stored record")
}

// galleryFile is a PieFed gallery file: a Document with no mediaType.
func galleryFile(path, name string) map[string]any {
	return map[string]any{"type": "Document", "url": "https://lemmy.world" + path, "name": name}
}

// rematerializeGalleryToUnsupportedFile materializes a PieFed gallery whose
// PNG is stored, then re-delivers it edited to hold only a HEIC file, which
// fetches but no embed slot accepts. withThumbnail also gives the Page a
// thumbnail.
func rematerializeGalleryToUnsupportedFile(t *testing.T, h *harness, withThumbnail bool) map[string]any {
	t.Helper()
	h.serveLemmyWorldFixtures()
	serveSwitchableImage(h, "/media/thumb.jpg", jpegFixture(t, 60, 40))
	h.mux.HandleFunc("GET /media/a.png", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "image/png")
		_, _ = w.Write(pngFixture(t, 120, 80))
	})
	h.mux.HandleFunc("GET /media/b.heic", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "image/heic")
		_, _ = w.Write([]byte("\x00\x00\x00\x18ftypheic\x00\x00\x00\x00heicmif1"))
	})

	post := page(carryForwardPostID, personID, groupID, "a gallery post", "2026-12-01T10:00:00.000000Z")
	post["attachment"] = []any{galleryFile("/media/a.png", "a.png"), galleryFile("/media/b.heic", "b.heic")}
	_, err := h.m.MaterializePost(context.Background(), mustObject(t, post), groupID)
	require.NoError(t, err)
	require.Len(t, embedImageRefs(t, h, carryForwardPostID), 1, "the PNG is stored, the HEIC is not")

	post["attachment"] = []any{galleryFile("/media/b.heic", "b.heic")}
	if withThumbnail {
		post["image"] = map[string]any{"type": "Image", "url": "https://lemmy.world/media/thumb.jpg"}
	}
	rematerialize(t, h, post)

	embed, ok := h.recordFor(t, carryForwardPostID)["embed"].(map[string]any)
	require.True(t, ok, "the edited gallery keeps an embed")
	require.Equal(t, "social.coves.embed.external", embed["$type"])
	external, ok := embed["external"].(map[string]any)
	require.True(t, ok)
	assert.Equal(t, "https://lemmy.world/media/b.heic", external["uri"])
	assert.Equal(t, "b.heic", external["title"])
	return external
}

// TestRematerializeGalleryOfUnsupportedFileLinksToIt: a gallery the record
// holds an image for is edited to hold only a HEIC file, which no embed slot
// accepts. As on a first materialization, the post links to the file rather
// than losing its embed.
func TestRematerializeGalleryOfUnsupportedFileLinksToIt(t *testing.T) {
	h := newHarness(t)
	rematerializeGalleryToUnsupportedFile(t, h, false)
}

// TestRematerializeGalleryLinkTakesNoThumbnail: the same edit with a Page
// thumbnail links to the gallery file without a thumb, neither the Page's
// thumbnail nor an unfurled one: either is another file under a CID no
// withhold of the held image covers.
func TestRematerializeGalleryLinkTakesNoThumbnail(t *testing.T) {
	previews := &recordingLinkPreviewer{thumbURL: "https://lemmy.world/media/thumb.jpg"}
	h := newHarness(t, func(o *Options) { o.LinkPreviews = previews })

	external := rematerializeGalleryToUnsupportedFile(t, h, true)

	assert.NotContains(t, external, "thumb", "the gallery link of a record holding images takes no thumbnail")
	assert.Empty(t, previews.recordedCalls(), "the gallery link is not unfurled")
}
