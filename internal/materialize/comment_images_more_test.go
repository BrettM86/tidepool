package materialize

import (
	"context"
	"database/sql"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/blobstore"
	"tidepool/internal/blobwithhold"
	"tidepool/internal/errors"
	"tidepool/internal/repo"
	"tidepool/internal/testutil"
)

// Comment images, batch 2: the hosted-Group media deadline, a standing
// community removal at re-materialization, and byte-store outages. Fixture
// conventions are comment_images_test.go's.

// B5: a hosted-Group comment's inline fetches end at the direct media
// deadline: image 1 answers, image 2 stalls past the deadline, image 3 is
// never requested. A bridged comment's inline fetches get the same budget:
// an edit whose image stalls keeps the held image and commits promptly.
func TestCommentInlineFetchesUnderDirectMediaDeadline(t *testing.T) {
	const budget = time.Second

	t.Run("hosted-Group stall ends at the deadline", func(t *testing.T) {
		h := newHarness(t, func(o *Options) { o.DirectPostMediaBudget = budget })
		reply := directCommentThread(t, h)
		first, third := pngFixture(t, 11, 20), pngFixture(t, 13, 20)
		var (
			mu         sync.Mutex
			starts     = map[string]time.Time{}
			stallEnded time.Time
		)
		// stallDone closes once the stalled request's context has ended and
		// stallEnded is set.
		stallDone := make(chan struct{})
		h.mux.HandleFunc("GET /media/", func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			starts[r.URL.Path] = time.Now()
			mu.Unlock()
			switch r.URL.Path {
			case "/media/i0.png":
				w.Header().Set("Content-Type", "image/png")
				_, _ = w.Write(first)
			case "/media/i1.png":
				<-r.Context().Done()
				mu.Lock()
				stallEnded = time.Now()
				mu.Unlock()
				close(stallDone)
			default:
				w.Header().Set("Content-Type", "image/png")
				_, _ = w.Write(third)
			}
		})

		// Rendered "x y z": x [0,1), y [2,3), z [4,5).
		comment := directImageComment(inlineImagesBody("lemmy.test", "x", "y", "z"))
		start := time.Now()
		_, err := h.m.WriteDirectComment(context.Background(), mustObject(t, comment), reply, hostedCommunityDID, noSideEffect)
		elapsed := time.Since(start)
		require.NoError(t, err)
		record := h.recordFor(t, directImagesCommentID)

		require.Equal(t, "x y z", record["content"])
		assert.Equal(t, []int{11}, galleryWidths(t, record), "the image fetched before the deadline")
		assert.JSONEq(t, `[`+
			facetJSONAt(0, 1, imageFeatureJSON(0))+`,`+
			facetJSONAt(2, 3, linkFeatureJSON("https://lemmy.test/media/i1.png"))+`,`+
			facetJSONAt(4, 5, linkFeatureJSON("https://lemmy.test/media/i2.png"))+`]`,
			recordFacetsJSON(t, record))
		assertPassesCovesImageRules(t, record)
		assert.Less(t, elapsed, budget+3*time.Second, "the media deadline bounds the write")

		// The server sees the client give up asynchronously, so wait for the
		// handler to observe it.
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

	t.Run("bridged inline stall ends at the budget", func(t *testing.T) {
		const bridgedBudget = 500 * time.Millisecond
		h := newHarness(t, func(o *Options) { o.DirectPostMediaBudget = bridgedBudget })
		commentImagesThread(t, h)
		images := map[string][]byte{
			"/media/i0.png": pngFixture(t, 11, 20),
			"/media/i1.png": pngFixture(t, 12, 20),
			"/media/i2.png": pngFixture(t, 13, 20),
		}
		var (
			stall   atomic.Bool
			mu      sync.Mutex
			starts  = map[string]time.Time{}
			stalled = make(chan struct{}, 1)
		)
		h.mux.HandleFunc("GET /media/", func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			starts[r.URL.Path] = time.Now()
			mu.Unlock()
			if r.URL.Path == "/media/i1.png" && stall.Load() {
				// A host that accepts the connection and stalls.
				select {
				case <-r.Context().Done():
				case <-time.After(10 * time.Second):
				}
				stalled <- struct{}{}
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

		// Rendered "x y": x [0,1), y [2,3).
		comment := bridgedImageComment(commentImagesCommentID, inlineImagesBody("lemmy.world", "x", "y"))
		first := materializeBridgedComment(t, h, comment)
		require.Equal(t, []int{11, 12}, galleryWidths(t, first), "stored gallery is [I0, I1]")
		held := galleryCIDs(t, first)

		stall.Store(true)
		mu.Lock()
		clear(starts)
		mu.Unlock()
		// Rendered "x y z": x [0,1), y [2,3), z [4,5).
		editNoteMarkdown(comment, inlineImagesBody("lemmy.world", "x", "y", "z"))
		start := time.Now()
		record := materializeBridgedComment(t, h, comment)
		elapsed := time.Since(start)

		require.Equal(t, "x y z", record["content"])
		assert.Equal(t, []int{11, 12}, galleryWidths(t, record), "I1 keeps its held image when its fetch is cut")
		assert.Equal(t, held, galleryCIDs(t, record))
		assert.JSONEq(t, `[`+
			facetJSONAt(0, 1, imageFeatureJSON(0))+`,`+
			facetJSONAt(2, 3, imageFeatureJSON(1))+`,`+
			facetJSONAt(4, 5, linkFeatureJSON("https://lemmy.world/media/i2.png"))+`]`,
			recordFacetsJSON(t, record))
		assertPassesCovesImageRules(t, record)
		assert.Less(t, elapsed, bridgedBudget+2*time.Second, "the budget bounds the comment's inline fetches")

		select {
		case <-stalled:
		case <-time.After(5 * time.Second):
			t.Fatal("the stalled inline image was never requested, or its request never ended")
		}
		mu.Lock()
		defer mu.Unlock()
		_, i2Requested := starts["/media/i2.png"]
		assert.False(t, i2Requested, "no inline image is requested after the budget")
	})
}

// B6: a bridged comment re-materialized while the community's removal of it
// stands stores its media under an empty subject URI, and its new image is
// withheld: covered for the author and not served. The subject URI is the
// comment's at-uri while no removal stands.
func TestCommentImageUnderStandingRemovalWithheld(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t)
	commentImagesThread(t, h)
	// Bytes no other record of the author references.
	imageBytes := pngFixture(t, 61, 20)
	servePNGAt(h, "/media/removed-comment.png", imageBytes)
	withholds := blobwithhold.NewStore(testutil.DB(t), blobstore.NewPostgres(testutil.DB(t)))

	comment := bridgedImageComment(commentImagesCommentID, "a comment with no image yet")
	materializeBridgedComment(t, h, comment)
	mapping, err := h.objects.GetByAPID(ctx, commentImagesCommentID)
	require.NoError(t, err)
	communityDID := testDIDFor("technology", "lemmy.world")
	require.Equal(t, CollectionComment, mapping.Collection)

	subject, err := h.m.mediaSubjectURI(ctx, mapping.DID, CollectionComment, mapping.RKey, communityDID)
	require.NoError(t, err)
	assert.Equal(t, mapping.ATURI, subject, "with no removal standing, the media subject is the comment's at-uri")

	require.NoError(t, h.m.RemoveBridgedComment(ctx, mapping, RemovalCodeModeratorDiscretion, "removed"))

	subject, err = h.m.mediaSubjectURI(ctx, mapping.DID, CollectionComment, mapping.RKey, communityDID)
	require.NoError(t, err)
	assert.Empty(t, subject, "while the comment's removal stands, its media subject is empty")

	// Rendered "removed cat": bytes [0,11).
	comment["source"] = map[string]any{
		"content":   "![removed cat](https://lemmy.world/media/removed-comment.png)",
		"mediaType": "text/markdown",
	}
	_, err = h.m.HandleUpdate(ctx, mustObject(t, comment), groupID)
	require.NoError(t, err)
	record := h.recordFor(t, commentImagesCommentID)

	require.Equal(t, "removed cat", record["content"], "the update landed")
	assert.JSONEq(t, `[`+facetJSONAt(0, 11, imageFeatureJSON(0))+`]`, recordFacetsJSON(t, record))
	ref := embedImageRef(t, record)
	assert.True(t, covered(t, withholds, mapping.DID, ref.CID),
		"the removed comment's new image is withheld for its author")
	_, _, err = h.manager.GetBlob(ctx, mapping.DID, ref.CID)
	assert.True(t, errors.IsNotFound(err), "while withheld the image answers as absent, got %v", err)
}

// B7: a comment whose inline image fetches fine while the byte store is down
// fails with IsBlobStoreUnavailable and commits nothing for the comment, on
// both paths, so it is retried with its image. The thread and author are
// written first, with the store up.
func TestCommentImageByteStoreOutageFailsComment(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name   string
		direct bool
	}{
		{name: "bridged"},
		{name: "hosted-Group", direct: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, byteStore := newOutageHarness(t)
			servePNGAt(h, "/media/outage.png", pngFixture(t, 71, 20))

			var (
				reply     map[string]any
				authorDID string
				commentID string
				host      string
			)
			if tc.direct {
				reply = directCommentThread(t, h)
				authorDID, commentID, host = testDIDFor("mediaposter", "lemmy.test"), directImagesCommentID, "lemmy.test"
			} else {
				commentImagesThread(t, h)
				authorDID, commentID, host = galleryAuthorDID(), commentImagesCommentID, "lemmy.world"
			}
			body := "look ![outage](https://" + host + "/media/outage.png)"
			authorHead, _, err := h.manager.Head(ctx, authorDID)
			require.NoError(t, err)
			eventsBefore := len(h.firehoseEvents())

			byteStore.failing.Store(true)
			var sideEffectRan atomic.Bool
			if tc.direct {
				_, err = h.m.WriteDirectComment(ctx, mustObject(t, directImageComment(body)), reply, hostedCommunityDID,
					func(context.Context, *sql.Tx, DirectCommentCommit) error {
						sideEffectRan.Store(true)
						return nil
					})
			} else {
				_, err = h.m.MaterializeComment(ctx, mustObject(t, bridgedImageComment(commentID, body)), groupID)
			}

			assert.Equal(t, 1, h.requestCount(host, "/media/outage.png"), "the row must reach its image fetch")
			require.Error(t, err, "a byte store outage must fail the comment")
			assert.True(t, errors.IsBlobStoreUnavailable(err), "err=%v", err)
			assert.Equal(t, 0, countMappings(t, h, commentID), "no ap_id mapping for the failed comment")
			gotAuthorHead, _, err := h.manager.Head(ctx, authorDID)
			require.NoError(t, err)
			assert.Equal(t, authorHead, gotAuthorHead, "no commit in the author repo")
			assert.Equal(t, eventsBefore, len(h.firehoseEvents()), "no firehose event for the failed comment")
			assert.False(t, sideEffectRan.Load(), "the direct comment's side effect does not run")
		})
	}
}

// B6, live reuse: a live comment whose inline image is bytes another,
// removed record of the same author withholds stores them, on both paths,
// because the comment passes its own at-uri as the pending subject: the
// community-removal withhold of the other record does not refuse a store for
// a record that is not removed. The bytes are not stored before the comment,
// so a store refused under an empty subject leaves the comment's ref without
// bytes.
func TestCommentImageReusingAnotherRemovedRecordsBytesIsStored(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name         string
		direct       bool
		authorDID    string
		communityDID string
		commentID    string
		host         string
	}{
		{
			name:         "bridged",
			authorDID:    galleryAuthorDID(),
			communityDID: testDIDFor("technology", "lemmy.world"),
			commentID:    commentImagesCommentID,
			host:         "lemmy.world",
		},
		{
			name:         "hosted-Group",
			direct:       true,
			authorDID:    testDIDFor("mediaposter", "lemmy.test"),
			communityDID: hostedCommunityDID,
			commentID:    directImagesCommentID,
			host:         "lemmy.test",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			var reply map[string]any
			if tc.direct {
				reply = directCommentThread(t, h)
			} else {
				commentImagesThread(t, h)
			}
			imageBytes := pngFixture(t, 63, 20)
			servePNGAt(h, "/media/shared.png", imageBytes)
			imageCID, err := repo.BlobCID(imageBytes)
			require.NoError(t, err)
			withholds := blobwithhold.NewStore(testutil.DB(t), blobstore.NewPostgres(testutil.DB(t)))

			// Another record of the author, removed by the community,
			// withholds the bytes; nothing has stored them.
			cleanupWithhold(t, imageCID.String())
			_, err = withholds.Insert(ctx, blobwithhold.Withhold{
				CID:          imageCID.String(),
				Source:       blobwithhold.SourceCommunityRemoval,
				Scope:        blobwithhold.ScopeSubject,
				OwnerDID:     tc.authorDID,
				SubjectURI:   "at://" + tc.authorDID + "/" + CollectionComment + "/removedsibling",
				CommunityDID: tc.communityDID,
				ReasonCode:   "moderator-discretion",
				CreatedBy:    "b6-community-moderator",
			})
			require.NoError(t, err)
			require.Empty(t, blobHoldersOfCID(t, imageCID.String()), "setup: the bytes are not stored yet")

			// Rendered "shared cat": bytes [0,10).
			body := "![shared cat](https://" + tc.host + "/media/shared.png)"
			var record map[string]any
			if tc.direct {
				record = writeDirectComment(t, h, directImageComment(body), reply)
			} else {
				record = materializeBridgedComment(t, h, bridgedImageComment(tc.commentID, body))
			}

			require.Equal(t, "shared cat", record["content"])
			assert.JSONEq(t, `[`+facetJSONAt(0, 10, imageFeatureJSON(0))+`]`, recordFacetsJSON(t, record))
			ref := embedImageRef(t, record)
			require.Equal(t, imageCID.String(), ref.CID, "the comment references the withheld bytes")
			assert.Equal(t, []string{tc.authorDID}, blobHoldersOfCID(t, ref.CID),
				"the live comment's store is not refused by the other record's removal")
			data, mimeType, err := h.manager.GetBlob(ctx, tc.authorDID, ref.CID)
			require.NoError(t, err, "the live comment's image serves")
			assert.Equal(t, imageBytes, data)
			assert.Equal(t, "image/png", mimeType)
		})
	}
}
