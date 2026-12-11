package materialize

import (
	"context"
	"database/sql"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// directMediaAuthorID is the synthetic author of directMediaPage.
const directMediaAuthorID = "https://lemmy.test/u/mediaposter"

// serveDirectMediaAuthor serves directMediaPage's author.
func (h *harness) serveDirectMediaAuthor() {
	h.serveObject("/u/mediaposter", person(directMediaAuthorID, "mediaposter", nil))
}

// directMediaPage is a direct Create's Page by directMediaAuthorID with n
// Image attachments at /media/<prefix>-<i>.png.
func directMediaPage(t *testing.T, prefix string, n int) map[string]any {
	t.Helper()
	attachments := make([]any, n)
	for i := range attachments {
		attachments[i] = map[string]any{"type": "Image", "url": fmt.Sprintf("https://lemmy.test/media/%s-%d.png", prefix, i)}
	}
	return map[string]any{
		"type":         "Page",
		"id":           "https://lemmy.test/post/77001",
		"attributedTo": directMediaAuthorID,
		"name":         "A gallery",
		"published":    "2026-12-05T10:00:00Z",
		"attachment":   attachments,
	}
}

// noSideEffect commits the record alone.
func noSideEffect(context.Context, *sql.Tx, DirectCommentCommit) error { return nil }

// I2: a direct post's image attachments are fetched at most
// maxDirectPostImageAttempts times, failures included, so a Page with many
// unreachable images costs a bounded number of fetches.
func TestWriteDirectPostCapsImageAttempts(t *testing.T) {
	h := newHarness(t)
	h.serveDirectMediaAuthor()
	h.mux.HandleFunc("GET /media/", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	})

	_, err := h.m.WriteDirectPost(context.Background(), mustObject(t, directMediaPage(t, "down", 40)),
		"did:plc:hostedcommunity00000000001", noSideEffect)
	require.NoError(t, err, "the post is written without its images")

	fetched := 0
	for _, request := range h.fixtureRequests() {
		if strings.HasPrefix(request.Path, "/media/down-") {
			fetched++
		}
	}
	assert.Equal(t, maxDirectPostImageAttempts, fetched, "image fetches are capped by attempts, not successes")
}

// I2: a direct post's media work has one overall time budget: images that
// never answer cost no more than the budget, and the post is written
// without them.
func TestWriteDirectPostMediaHasOneTimeBudget(t *testing.T) {
	h := newHarness(t, func(o *Options) { o.DirectPostMediaBudget = 300 * time.Millisecond })
	h.serveDirectMediaAuthor()
	h.mux.HandleFunc("GET /media/", func(_ http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-time.After(5 * time.Second):
		}
	})

	start := time.Now()
	res, err := h.m.WriteDirectPost(context.Background(), mustObject(t, directMediaPage(t, "stall", 8)),
		"did:plc:hostedcommunity00000000001", noSideEffect)
	elapsed := time.Since(start)

	require.NoError(t, err, "the post is written without its images")
	require.NotNil(t, res)
	assert.Less(t, elapsed, 3*time.Second, "the media budget bounds the write")
}
