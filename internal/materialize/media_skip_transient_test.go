package materialize

import (
	"context"
	"errors"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestFetchAndStoreMediaSkippedFitIsTransient: a fit that never looked at the
// media (here the store context ended; a busy decoder takes the same branch)
// returns an error a post re-materialization counts as transient, so the
// held image is kept rather than replaced by the Page's thumbnail. Media
// that is itself unusable (a content type no slot takes) stays (nil, nil,
// nil): no removal signal and no transient failure.
func TestFetchAndStoreMediaSkippedFitIsTransient(t *testing.T) {
	const (
		oversizedURL = "https://lemmy.world/media/skip-transient-oversized"
		wrongTypeURL = "https://lemmy.world/media/skip-transient-wrong-type"
	)
	oversized := noiseJPEG(t, 400, 400)
	blobCap := int64(len(oversized) / 2)

	h := newHarnessWithMediaBudget(t, 0, blobCap)
	h.mux.HandleFunc("GET /media/skip-transient-oversized", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "image/jpeg")
		_, _ = w.Write(oversized)
	})
	h.mux.HandleFunc("GET /media/skip-transient-wrong-type", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		_, _ = w.Write([]byte("not an image"))
	})
	target := mediaTarget{did: testDIDFor("LeftLeaningFreedomFighters", "lemmy.world")}

	t.Run("fit skipped because the store context ended", func(t *testing.T) {
		storeCtx, cancel := context.WithCancel(context.Background())
		cancel()

		blob, data, err := h.m.fetchAndStoreMedia(context.Background(), storeCtx, target, oversizedURL, slotEmbedImage)

		assert.Nil(t, blob, "a skipped fit stores nothing")
		assert.Nil(t, data)
		require.Error(t, err, "a skipped fit says nothing about the media and must be reported")
		assert.True(t, errors.Is(err, context.Canceled), "the error must carry the context's: %v", err)
		assert.True(t, isTransientFetchFailure(err), "a skipped fit must count as a transient failure")
	})

	t.Run("unusable content type is no failure", func(t *testing.T) {
		blob, data, err := h.m.fetchAndStoreMedia(context.Background(), context.Background(), target, wrongTypeURL, slotEmbedImage)

		assert.Nil(t, blob)
		assert.Nil(t, data)
		assert.NoError(t, err, "unusable media is omitted without an error")
		assert.False(t, isTransientFetchFailure(err))
	})
}
