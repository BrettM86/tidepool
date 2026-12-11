package materialize

import (
	"context"
	"encoding/json"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/store"
)

// countingListObjects counts ListByActorDID calls, the scrub's listing.
// beforeList, once set, runs before the next listing only.
type countingListObjects struct {
	store.APObjects
	mu         sync.Mutex
	listings   int
	beforeList func()
}

func (o *countingListObjects) ListByActorDID(ctx context.Context, did string) ([]*store.APObjectMapping, error) {
	o.mu.Lock()
	o.listings++
	hook := o.beforeList
	o.beforeList = nil
	o.mu.Unlock()
	if hook != nil {
		hook()
	}
	return o.APObjects.ListByActorDID(ctx, did)
}

func (o *countingListObjects) count() int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.listings
}

// optedOutWorld is an actor with one materialized post whose document
// serves #nobridge once optOut is set.
type optedOutWorld struct {
	h         *harness
	objects   *countingListObjects
	personIRI string
	authorDID string
	summary   string
}

func newOptedOutWorld(t *testing.T, username string) *optedOutWorld {
	t.Helper()
	w := &optedOutWorld{objects: &countingListObjects{}, personIRI: "https://lemmy.world/u/" + username}
	w.h = newHarness(t, func(options *Options) {
		w.objects.APObjects = options.Objects
		options.Objects = w.objects
	})
	const groupIRI = "https://lemmy.world/c/general"
	w.h.mux.HandleFunc("GET /u/"+username, func(rw http.ResponseWriter, r *http.Request) {
		rw.Header().Set("Content-Type", ap.ContentTypeActivityJSON)
		body, _ := json.Marshal(person(w.personIRI, username, map[string]any{"summary": w.summary}))
		_, _ = rw.Write(body)
	})
	w.h.serveObject("/c/general", group(groupIRI, "general", nil))
	_, err := w.h.m.MaterializePost(context.Background(),
		mustObject(t, page("https://lemmy.world/post/"+username, w.personIRI, groupIRI, "hello", "2024-02-01T00:00:00.000000Z")), groupIRI)
	require.NoError(t, err)
	w.authorDID = testDIDFor(username, "lemmy.world")
	return w
}

// A fresh opted-out actor's activity is skipped without scrubbing again:
// the opt-out's scrub succeeded and was stamped, so the NoBridge branch
// neither lists the actor's records nor erases their votes until the
// profile is stale.
func TestNobridgeBranch_FreshOptedOutActorIsNotRescrubbed(t *testing.T) {
	w := newOptedOutWorld(t, "freshoptout")
	ctx := context.Background()
	w.summary = "#nobridge"
	_, err := w.h.m.RefreshActor(ctx, &ap.Object{ID: w.personIRI})
	require.True(t, IsSkip(err), "the opt-out is skipped, got %v", err)
	mappings, err := w.h.objects.ListByActorDID(ctx, w.authorDID)
	require.NoError(t, err)
	require.Empty(t, mappings, "setup: the opt-out scrubbed the post")

	before := w.objects.count()
	for range 3 {
		_, err = w.h.m.EnsureActor(ctx, &ap.Object{ID: w.personIRI})
		require.True(t, IsSkip(err), "the opted-out actor is skipped, got %v", err)
	}
	assert.Equal(t, before, w.objects.count(), "a fresh opted-out actor's activities scrub nothing again")
}

// A stale NoBridge row read before a concurrent restore (the actor removed
// the marker, bridging came back and a new post was written) re-reads
// consent before it scrubs: the restored actor's new post survives.
func TestNobridgeBranch_StaleRowDoesNotScrubARestoredActor(t *testing.T) {
	w := newOptedOutWorld(t, "racedrestore")
	ctx := context.Background()
	w.summary = "#nobridge"
	_, err := w.h.m.RefreshActor(ctx, &ap.Object{ID: w.personIRI})
	require.True(t, IsSkip(err), "the opt-out is skipped, got %v", err)
	require.NoError(t, w.h.actors.MarkProfileSynced(ctx, w.personIRI, time.Time{}, ""))
	staleRow, err := w.h.actors.GetByAPActorID(ctx, w.personIRI)
	require.NoError(t, err)
	require.Equal(t, store.ConsentStateNoBridge, staleRow.ConsentState)

	// The concurrent restore: the marker is gone, bridging is back and a
	// new post is written.
	w.summary = ""
	require.NoError(t, w.h.actors.SetConsentState(ctx, w.personIRI, store.ConsentStateOK))
	require.NoError(t, w.h.actors.MarkProfileSynced(ctx, w.personIRI, time.Now(), ""))
	const groupIRI = "https://lemmy.world/c/general"
	_, err = w.h.m.MaterializePost(ctx, mustObject(t, page("https://lemmy.world/post/racedrestore2", w.personIRI, groupIRI,
		"back again", "2024-02-02T00:00:00.000000Z")), groupIRI)
	require.NoError(t, err)

	_, _, err = w.h.m.ensureKnownActor(ctx, staleRow, &ap.Object{ID: w.personIRI}, false)
	require.NoError(t, err)
	mappings, err := w.h.objects.ListByActorDID(ctx, w.authorDID)
	require.NoError(t, err)
	assert.NotEmpty(t, mappings, "the restored actor's new post is not scrubbed by a stale NoBridge row")
}

// Final review r9 S2: the concurrent restore lands after the NoBridge
// branch re-read consent, before its scrub lists the actor's records. The
// scrub re-checks consent under the account lock after its listing, so the
// restored actor's new post survives.
func TestNobridgeBranch_RestoreAfterConsentReReadIsNotScrubbed(t *testing.T) {
	w := newOptedOutWorld(t, "lateRestore")
	ctx := context.Background()
	w.summary = "#nobridge"
	_, err := w.h.m.RefreshActor(ctx, &ap.Object{ID: w.personIRI})
	require.True(t, IsSkip(err), "the opt-out is skipped, got %v", err)
	require.NoError(t, w.h.actors.MarkProfileSynced(ctx, w.personIRI, time.Time{}, ""))
	staleRow, err := w.h.actors.GetByAPActorID(ctx, w.personIRI)
	require.NoError(t, err)
	require.Equal(t, store.ConsentStateNoBridge, staleRow.ConsentState)

	const groupIRI = "https://lemmy.world/c/general"
	const newPostIRI = "https://lemmy.world/post/lateRestore2"
	w.objects.mu.Lock()
	w.objects.beforeList = func() {
		// The concurrent restore: the marker is gone, bridging is back and
		// a new post is written.
		w.summary = ""
		require.NoError(t, w.h.actors.SetConsentState(ctx, w.personIRI, store.ConsentStateOK))
		require.NoError(t, w.h.actors.MarkProfileSynced(ctx, w.personIRI, time.Now(), ""))
		_, err := w.h.m.MaterializePost(ctx, mustObject(t, page(newPostIRI, w.personIRI, groupIRI,
			"back again", "2024-02-02T00:00:00.000000Z")), groupIRI)
		require.NoError(t, err)
	}
	w.objects.mu.Unlock()

	_, _, err = w.h.m.ensureKnownActor(ctx, staleRow, &ap.Object{ID: w.personIRI}, false)
	require.NoError(t, err)
	mapping, err := w.h.objects.GetByAPID(ctx, newPostIRI)
	require.NoError(t, err)
	assert.False(t, mapping.IsDeleted(), "the restored actor's new post is not scrubbed")
}
