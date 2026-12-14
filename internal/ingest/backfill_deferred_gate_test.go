package ingest

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/materialize"
	"tidepool/internal/store"
)

// TestBackfillRetryDeferredOnAFetchHold is DoD 03 item 26 (Decided default
// 7): a due deferred item at attempts 2 whose fetches reach a host under a
// fetch 429 hold sends that host nothing, counts the attempt and moves to its
// next retry step, whether the held host is reached by a later fetch (the
// item's own fetch answers 200) or is its own origin. The hold is not
// host-gone: no streak is recorded and no instances row reads host-gone.
//
// The later fetch is the item's parent (an ancestor fetch): an author is
// bound to its object's authority (requireSameAuthorityAuthor), so an author
// on a held host other than the item's own cannot be arranged.
func TestBackfillRetryDeferredOnAFetchHold(t *testing.T) {
	const (
		heldHost     = "held.example"
		servingHost  = "y.example"
		servedAuthor = "https://y.example/u/deferred"
		heldAuthor   = "https://held.example/u/held"
		// parentHeldIRI is a comment served by y.example (200) whose parent
		// post, heldParentIRI, is on the held host.
		parentHeldIRI  = "https://y.example/comment/held-parent"
		parentHeldPath = "/comment/held-parent"
		heldParentIRI  = "https://held.example/post/parent"
		heldParentPath = "/post/parent"
		// originHeldIRI is on the held host (which serves it, 200, when asked).
		originHeldIRI  = "https://held.example/post/held-origin"
		originHeldPath = "/post/held-origin"
	)
	// The item was first skipped at 2026-11-05 12:00 and is due at its 72h
	// retry (2026-11-08 12:00, backfillNow) with two retries spent. Its next
	// step is 1 week from the skip.
	createdAt := time.Date(2026, 11, 5, 12, 0, 0, 0, time.UTC)
	dueAt := time.Date(2026, 11, 8, 12, 0, 0, 0, time.UTC)
	nextStep := time.Date(2026, 11, 12, 12, 0, 0, 0, time.UTC)

	page := func(id, author string) map[string]any {
		return map[string]any{
			"id":           id,
			"type":         "Page",
			"attributedTo": author,
			"audience":     groupID,
			"to":           []any{groupID, ap.PublicAudience},
			"name":         "a post fetched under a fetch hold",
			"content":      "<p>held</p>",
			"published":    "2026-11-04T09:00:00.000000Z",
		}
	}
	tests := []struct {
		name       string
		iri        string
		host       string
		objectType string
	}{
		{name: "the parent's host is held", iri: parentHeldIRI, host: servingHost, objectType: "Note"},
		{name: "the item's own origin host is held", iri: originHeldIRI, host: heldHost, objectType: "Page"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := newHarness(t)
			h.subscribeTechnology()
			ctx := context.Background()
			h.serveObject("/u/deferred", person(servedAuthor, "deferred", nil))
			h.serveObject(parentHeldPath, note(parentHeldIRI, servedAuthor, heldParentIRI,
				"a reply whose parent is on a held host", "2026-11-04T10:00:00.000000Z"))
			heldRequests := serveEdgeHost(t, h, heldHost, map[string]map[string]any{
				originHeldPath: page(originHeldIRI, heldAuthor),
				heldParentPath: page(heldParentIRI, heldAuthor),
				"/u/held":      person(heldAuthor, "held", nil),
			})

			b, streaks := newFetchHeldBackfill(t, h, heldHost)

			communityDID := h.communityDID(groupID)
			seeded := store.DeferredItem{
				ObjectIRI: tt.iri, CommunityAPID: groupID, CommunityDID: communityDID, Host: tt.host,
				ObjectType: tt.objectType, Attempts: 2, CreatedAt: createdAt, NextRetryAt: dueAt,
			}
			require.NoError(t, store.NewDeferredBackfillItems(h.db).DeferItem(ctx, seeded))
			require.False(t, hostGoneSince(t, h, heldHost).Valid, "the held host is not host-gone before the sweep")
			require.False(t, hostGoneSince(t, h, servingHost).Valid, "the serving host is not host-gone before the sweep")

			_ = b.RetryDeferred(ctx, 50)

			assert.Equal(t, int64(0), heldRequests.Load(), "requests that reached the held host during the sweep")
			want := seeded
			want.Attempts = 3
			want.NextRetryAt = nextStep
			assert.Equal(t, []store.DeferredItem{want}, deferredRows(t, h),
				"the item counts the attempt and moves to its 1-week retry")
			assert.Empty(t, streaks.recordedHosts(), "host-gone streaks recorded during the sweep")
			assert.False(t, hostGoneSince(t, h, heldHost).Valid, "the held host is not host-gone after the sweep")
			assert.False(t, hostGoneSince(t, h, servingHost).Valid, "the serving host is not host-gone after the sweep")
			requireNotMaterialized(t, h, tt.iri)
		})
	}
}

// newFetchHeldBackfill is a Backfill whose fetches (its own and its
// materializer's) take turns from a gate holding heldHost's fetches, with its
// clock at backfillNow, and the streak recorder it counts host-gone records
// on.
func newFetchHeldBackfill(t *testing.T, h *harness, heldHost string) (*Backfill, *countingHostGoneStreaks) {
	t.Helper()
	client := h.newClient(newFetchHeldGate(t, heldHost))
	logger := slog.New(slog.NewTextHandler(h.logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	materializerOptions := h.materializerOptions
	materializerOptions.Fetcher = NewHostHealthFetcher(client, h.materializerOptions.Instances, logger)
	materializer, err := materialize.New(materializerOptions)
	require.NoError(t, err)
	streaks := &countingHostGoneStreaks{HostGoneStreaks: h.materializerOptions.Instances}
	opts := h.backfillOptions(materializer, 100)
	opts.Fetcher = client
	opts.Prober = client
	opts.Instances = streaks
	opts.Logger = logger
	b, err := NewBackfill(opts)
	require.NoError(t, err)
	b.now = func() time.Time { return backfillNow }
	return b, streaks
}

// TestBackfillRetryDeferredKeepsAPostWhoseReplyIsHeld (Decided default 7, the
// replies fetch): a due deferred post at attempts 2 lands, but its one reply
// is on a host under a fetch hold (the reply and its author both live there).
// The held host is sent nothing, and the row stays: it counts the attempt and
// moves to its next retry step, so the held reply is walked again later.
func TestBackfillRetryDeferredKeepsAPostWhoseReplyIsHeld(t *testing.T) {
	const (
		heldHost   = "held.example"
		authorIRI  = "https://y.example/u/deferred"
		postIRI    = "https://y.example/post/held-reply"
		postPath   = "/post/held-reply"
		replyIRI   = "https://held.example/comment/held-reply"
		replyPath  = "/comment/held-reply"
		heldAuthor = "https://held.example/u/held"
	)
	createdAt := time.Date(2026, 11, 5, 12, 0, 0, 0, time.UTC)
	dueAt := time.Date(2026, 11, 8, 12, 0, 0, 0, time.UTC)
	nextStep := time.Date(2026, 11, 12, 12, 0, 0, 0, time.UTC)

	h := newHarness(t)
	h.subscribeTechnology()
	ctx := context.Background()
	h.serveObject("/u/deferred", person(authorIRI, "deferred", nil))
	h.serveObject(postPath, map[string]any{
		"id":           postIRI,
		"type":         "Page",
		"attributedTo": authorIRI,
		"audience":     groupID,
		"to":           []any{groupID, ap.PublicAudience},
		"name":         "a post whose reply is on a held host",
		"content":      "<p>with a held reply</p>",
		"published":    "2026-11-04T09:00:00.000000Z",
		"replies":      postIRI + "/replies",
	})
	reply := note(replyIRI, heldAuthor, postIRI, "a reply on a held host", "2026-11-04T10:00:00.000000Z")
	h.serveObject(postPath+"/replies", map[string]any{
		"type":         "OrderedCollection",
		"id":           postIRI + "/replies",
		"totalItems":   1,
		"orderedItems": []any{reply},
	})
	heldRequests := serveEdgeHost(t, h, heldHost, map[string]map[string]any{
		replyPath: reply,
		"/u/held": person(heldAuthor, "held", nil),
	})
	b, streaks := newFetchHeldBackfill(t, h, heldHost)

	seeded := store.DeferredItem{
		ObjectIRI: postIRI, CommunityAPID: groupID, CommunityDID: h.communityDID(groupID), Host: "y.example",
		ObjectType: "Page", Attempts: 2, CreatedAt: createdAt, NextRetryAt: dueAt,
	}
	require.NoError(t, store.NewDeferredBackfillItems(h.db).DeferItem(ctx, seeded))

	_ = b.RetryDeferred(ctx, 50)

	mapping, err := h.objects.GetByAPID(ctx, postIRI)
	require.NoError(t, err, "the post itself lands")
	assert.False(t, mapping.IsDeleted())
	assert.Equal(t, int64(0), heldRequests.Load(), "requests that reached the held host during the sweep")
	requireNotMaterialized(t, h, replyIRI)
	want := seeded
	want.Attempts = 3
	want.NextRetryAt = nextStep
	assert.Equal(t, []store.DeferredItem{want}, deferredRows(t, h),
		"the post's row stays, counts the attempt and moves to its 1-week retry")
	assert.Empty(t, streaks.recordedHosts(), "host-gone streaks recorded during the sweep")
	assert.False(t, hostGoneSince(t, h, heldHost).Valid, "the held host is not host-gone after the sweep")
}

// TestNodeInfoProbeRefusedByAHoldIsUnknown: a nodeinfo probe a fetch hold
// refuses before sending says nothing about the host, so it is probeUnknown
// (as the pacing refusal it replaces was), not a probe the host failed.
func TestNodeInfoProbeRefusedByAHoldIsUnknown(t *testing.T) {
	const heldHost = "held.example"
	h := newHarness(t)
	requests := serveEdgeHost(t, h, heldHost, nil)
	b, _ := newFetchHeldBackfill(t, h, heldHost)

	assert.Equal(t, probeUnknown, b.hostAnswersProbe(context.Background(), heldHost))
	assert.Zero(t, requests.Load(), "a held host is sent nothing")
}
