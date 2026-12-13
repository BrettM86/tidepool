package materialize

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Inline image carry-forward on edit, batch 2: bridged comments, the
// at-cap attachment also used inline, the hosted-Group (direct) post and
// comment paths, and the direct comment commit's rollback. Conventions are
// inline_carry_forward_test.go's.

// editNoteMarkdown re-delivers note (a Note or Page) with body markdown,
// stamped as an edit.
func editNoteMarkdown(note map[string]any, markdown string) {
	note["content"] = "<p>" + markdown + "</p>"
	note["source"] = map[string]any{"content": markdown, "mediaType": "text/markdown"}
	note["updated"] = "2026-12-06T10:05:00.000000Z"
}

// B3: a bridged comment's placed inline image, moved by an edit while its
// URL fails transiently, keeps its held blob at the new range; removed at
// origin it is today's link and its CID leaves the record.
func TestInlineCarryBridgedComment(t *testing.T) {
	const imageURL = "https://lemmy.world/media/c0.png"
	for _, tc := range []struct {
		name    string
		code    int
		carried bool
	}{
		{name: "503", code: http.StatusServiceUnavailable, carried: true},
		{name: "404", code: http.StatusNotFound},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			commentImagesThread(t, h)
			statuses := serveSwitchableGalleryMedia(t, h, map[string]int{"/media/c0.png": 51})

			// Rendered "Look x": "x" [5,6).
			comment := bridgedImageComment(commentImagesCommentID, "Look ![x]("+imageURL+")")
			first := materializeBridgedComment(t, h, comment)
			require.Equal(t, "Look x", first["content"])
			require.Equal(t, []int{51}, galleryWidths(t, first))
			require.JSONEq(t, `[`+facetJSONAt(5, 6, imageFeatureJSON(0))+`]`, recordFacetsJSON(t, first),
				"stored comment places the image at index 0")
			held := galleryCIDs(t, first)
			require.Len(t, held, 1)

			statuses["/media/c0.png"].Store(int32(tc.code))
			// Rendered "Look\n\nNow x": "x" [10,11).
			editNoteMarkdown(comment, "Look\n\nNow ![x]("+imageURL+")")
			record := materializeBridgedComment(t, h, comment)

			require.Equal(t, "Look\n\nNow x", record["content"])
			if tc.carried {
				assert.JSONEq(t, `[`+facetJSONAt(10, 11, imageFeatureJSON(0))+`]`, recordFacetsJSON(t, record),
					"the held image is placed at its new range")
				assert.Equal(t, []int{51}, galleryWidths(t, record))
				assert.Equal(t, held, galleryCIDs(t, record), "the comment holds the held blob")
				assertPassesCovesImageRules(t, record)
				return
			}
			assert.JSONEq(t, `[`+facetJSONAt(10, 11, linkFeatureJSON(imageURL))+`]`, recordFacetsJSON(t, record))
			assert.Nil(t, record["embed"], "no image is held for a URL removed at origin")
			assert.NotContains(t, recordBlobRefCIDs(t, h, commentImagesCommentID), held[0])
		})
	}
}

// B7: at the 8-image cap, attachment A1's URL is also used inline (stored
// [A0..A7], index 1 placed). An edit with A1 failing transiently keeps A1's
// held blob in A1's slot, still placed, not A2's blob.
func TestInlineCarryAtCapAttachmentAlsoUsedInline(t *testing.T) {
	h := newHarness(t)
	h.serveLemmyWorldFixtures()
	widths := map[string]int{}
	attachments := make([]any, 8)
	for k := range attachments {
		path := fmt.Sprintf("/media/a%d.png", k)
		widths[path] = 10 + k
		attachments[k] = galleryFile(path, fmt.Sprintf("a%d.png", k))
	}
	statuses := serveSwitchableGalleryMedia(t, h, widths)

	// Rendered "Look x": "x" [5,6).
	post := galleryPage("Look ![x](https://lemmy.world/media/a1.png)", attachments...)
	first := materializeGalleryPage(t, h, post)
	require.Equal(t, "Look x", first["content"])
	require.Equal(t, []int{10, 11, 12, 13, 14, 15, 16, 17}, galleryWidths(t, first), "stored gallery is [A0..A7]")
	wantFacets := `[` + facetJSONAt(5, 6, imageFeatureJSON(1)) + `]`
	require.JSONEq(t, wantFacets, recordFacetsJSON(t, first), "stored record places the inline use of A1 at 1")
	held := galleryCIDs(t, first)
	require.Len(t, held, 8)

	statuses["/media/a1.png"].Store(http.StatusServiceUnavailable)
	record := editGalleryPage(t, h, post)

	assert.Equal(t, []int{10, 11, 12, 13, 14, 15, 16, 17}, galleryWidths(t, record),
		"slot 1 holds A1's image, not A2's")
	assert.Equal(t, held, galleryCIDs(t, record), "A1's held blob is kept at index 1; the rest re-fetch to the same blobs")
	assert.JSONEq(t, wantFacets, recordFacetsJSON(t, record), "A1's slot is still placed")
	assertPassesCovesImageRules(t, record)
}

// B8 (wiring): a hosted-Group direct post's placed inline image, moved by
// an edit while its URL fails transiently, keeps its held blob.
func TestInlineCarryDirectPost(t *testing.T) {
	const imageURL = "https://lemmy.test/media/i0.png"
	h := newHarness(t)
	h.serveDirectMediaAuthor()
	statuses := serveSwitchableGalleryMedia(t, h, map[string]int{"/media/i0.png": 11})

	// Rendered "Look x": "x" [5,6).
	post := directGalleryPage(t, "Look ![x]("+imageURL+")", 0)
	first := writeDirectGalleryPage(t, h, post)
	require.Equal(t, "Look x", first["content"])
	require.Equal(t, []int{11}, galleryWidths(t, first))
	require.JSONEq(t, `[`+facetJSONAt(5, 6, imageFeatureJSON(0))+`]`, recordFacetsJSON(t, first),
		"stored direct post places the image at index 0")
	held := galleryCIDs(t, first)

	statuses["/media/i0.png"].Store(http.StatusBadGateway)
	// Rendered "Look\n\nNow x": "x" [10,11).
	editNoteMarkdown(post, "Look\n\nNow ![x]("+imageURL+")")
	record := writeDirectGalleryPage(t, h, post)

	require.Equal(t, "Look\n\nNow x", record["content"])
	assert.JSONEq(t, `[`+facetJSONAt(10, 11, imageFeatureJSON(0))+`]`, recordFacetsJSON(t, record),
		"the held image is placed at its new range")
	assert.Equal(t, []int{11}, galleryWidths(t, record))
	assert.Equal(t, held, galleryCIDs(t, record), "the direct post holds the held blob")
	assertPassesCovesImageRules(t, record)
}

const (
	directCarryURL1 = "https://lemmy.test/media/c1.png"
	directCarryURL2 = "https://lemmy.test/media/c2.png"
)

// storeDirectImageComment stores a hosted-Group comment "Look ![x](U1)"
// with U1 (width 51) placed at index 0 and returns the comment, its reply
// refs, the stored record and the origin status switches (U2 serves width
// 52).
func storeDirectImageComment(t *testing.T, h *harness) (map[string]any, map[string]any, map[string]any, map[string]*atomic.Int32) {
	t.Helper()
	reply := directCommentThread(t, h)
	statuses := serveSwitchableGalleryMedia(t, h, map[string]int{"/media/c1.png": 51, "/media/c2.png": 52})

	// Rendered "Look x": "x" [5,6).
	comment := directImageComment("Look ![x](" + directCarryURL1 + ")")
	first := writeDirectComment(t, h, comment, reply)
	require.Equal(t, "Look x", first["content"])
	require.Equal(t, []int{51}, galleryWidths(t, first))
	require.JSONEq(t, `[`+facetJSONAt(5, 6, imageFeatureJSON(0))+`]`, recordFacetsJSON(t, first),
		"stored direct comment places U1 at index 0")
	return comment, reply, first, statuses
}

// B9 (wiring): a direct comment's placed inline image, moved by an edit
// while its URL fails transiently, keeps its held blob.
func TestInlineCarryDirectComment(t *testing.T) {
	h := newHarness(t)
	comment, reply, first, statuses := storeDirectImageComment(t, h)
	held := galleryCIDs(t, first)

	statuses["/media/c1.png"].Store(http.StatusInternalServerError)
	// Rendered "Look\n\nNow x": "x" [10,11).
	editNoteMarkdown(comment, "Look\n\nNow ![x]("+directCarryURL1+")")
	record := writeDirectComment(t, h, comment, reply)

	require.Equal(t, "Look\n\nNow x", record["content"])
	assert.JSONEq(t, `[`+facetJSONAt(10, 11, imageFeatureJSON(0))+`]`, recordFacetsJSON(t, record),
		"the held image is placed at its new range")
	assert.Equal(t, []int{51}, galleryWidths(t, record))
	assert.Equal(t, held, galleryCIDs(t, record), "the direct comment holds the held blob")
	assertPassesCovesImageRules(t, record)
}

// B12: an edit of the direct comment replacing U1 by U2 (both fetch) whose
// side effect fails rolls back the record and its source rows together:
// the stored comment still holds C1 and the rows are exactly (C1, U1).
func TestInlineCarryDirectCommentSideEffectFailureRollsBackSources(t *testing.T) {
	h := newHarness(t)
	comment, reply, first, _ := storeDirectImageComment(t, h)
	held := galleryCIDs(t, first)
	require.Len(t, held, 1)
	c1 := held[0]

	refused := errors.New("side effect refused")
	editNoteMarkdown(comment, "Look ![x]("+directCarryURL2+")")
	_, err := h.m.WriteDirectComment(context.Background(), mustObject(t, comment), reply, hostedCommunityDID,
		func(context.Context, *sql.Tx, DirectCommentCommit) error { return refused })
	require.ErrorIs(t, err, refused)

	record := h.recordFor(t, directImagesCommentID)
	assert.Equal(t, []int{51}, galleryWidths(t, record), "the stored comment still holds U1's image")
	assert.Equal(t, []string{c1}, galleryCIDs(t, record))
	assert.Equal(t, []imageSource{{CID: c1, URL: directCarryURL1}}, recordImageSources(t, h, directImagesCommentID),
		"the source rows roll back with the record")
}
