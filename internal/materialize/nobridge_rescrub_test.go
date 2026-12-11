package materialize

import (
	"context"
	"encoding/json"
	stderrors "errors"
	"net/http"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/store"
)

// racedScrubObjects, once armed, hides the actor's records from the first
// ListByActorDID (the record of a direct Create that commits after the
// pre-flip scrub) and fails the second (the post-flip scrub). Later calls
// pass through.
type racedScrubObjects struct {
	store.APObjects
	mu    sync.Mutex
	armed bool
	calls int
}

var errPostFlipScrub = stderrors.New("post-flip scrub unavailable")

func (o *racedScrubObjects) ListByActorDID(ctx context.Context, did string) ([]*store.APObjectMapping, error) {
	o.mu.Lock()
	armed := o.armed
	if armed {
		o.calls++
	}
	call := o.calls
	o.mu.Unlock()
	if armed {
		switch call {
		case 1:
			return nil, nil
		case 2:
			return nil, errPostFlipScrub
		}
	}
	return o.APObjects.ListByActorDID(ctx, did)
}

// A post-flip scrub that fails after SetConsentState(NoBridge) committed is
// retried: the next touch of the opted-out actor takes the NoBridge branch,
// which scrubs again, so a racing direct Create's record does not survive.
func TestNobridgeBranch_RetriesAFailedPostFlipScrub(t *testing.T) {
	objects := &racedScrubObjects{}
	h := newHarness(t, func(options *Options) {
		objects.APObjects = options.Objects
		options.Objects = objects
	})
	ctx := context.Background()

	const personIRI = "https://lemmy.world/u/scrubretry"
	const groupIRI = "https://lemmy.world/c/general"
	const pageIRI = "https://lemmy.world/post/1002"
	summary := ""
	h.mux.HandleFunc("GET /u/scrubretry", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", ap.ContentTypeActivityJSON)
		body, _ := json.Marshal(person(personIRI, "scrubretry", map[string]any{"summary": summary}))
		_, _ = w.Write(body)
	})
	h.serveObject("/c/general", group(groupIRI, "general", nil))
	_, err := h.m.MaterializePost(ctx, mustObject(t, page(pageIRI, personIRI, groupIRI, "hello", "2024-02-01T00:00:00.000000Z")), groupIRI)
	require.NoError(t, err)
	authorDID := testDIDFor("scrubretry", "lemmy.world")

	objects.mu.Lock()
	objects.armed = true
	objects.mu.Unlock()
	summary = "hobbyist. #nobridge please"
	_, err = h.m.RefreshActor(ctx, &ap.Object{ID: personIRI})
	require.ErrorIs(t, err, errPostFlipScrub)
	actor, err := h.actors.GetByAPActorID(ctx, personIRI)
	require.NoError(t, err)
	require.Equal(t, store.ConsentStateNoBridge, actor.ConsentState, "the flip committed before the scrub failed")
	mappings, err := h.objects.ListByActorDID(ctx, authorDID)
	require.NoError(t, err)
	require.NotEmpty(t, mappings, "the racing Create's record is still live after the failed scrub")

	// The next touch, with the profile still fresh.
	_, err = h.m.EnsureActor(ctx, &ap.Object{ID: personIRI})
	require.True(t, IsSkip(err), "the opted-out actor is skipped, got %v", err)
	mappings, err = h.objects.ListByActorDID(ctx, authorDID)
	require.NoError(t, err)
	assert.Empty(t, mappings, "the NoBridge branch must scrub the record the failed scrub left")
}
