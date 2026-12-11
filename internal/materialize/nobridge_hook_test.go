package materialize

import (
	"context"
	stderrors "errors"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/store"
)

var errRetraction = stderrors.New("retraction unavailable")

// The opted-out hook runs once the opt-out's scrub is done. One that fails
// fails the opt-out, which is not stamped: the actor's next activity,
// with no forced refresh, takes the NoBridge branch, scrubs and runs the
// hook again. Once it succeeds the actor is stamped and later activities run
// neither.
func TestOptedOutHookFailureIsRetriedByTheNextActivity(t *testing.T) {
	w := newOptedOutWorld(t, "hookretry")
	ctx := context.Background()
	var mu sync.Mutex
	var calls []string
	fail := true
	w.h.m.SetOptedOutHook(func(_ context.Context, apActorID string) error {
		mu.Lock()
		defer mu.Unlock()
		calls = append(calls, apActorID)
		if fail {
			return errRetraction
		}
		return nil
	})
	hookCalls := func() int {
		mu.Lock()
		defer mu.Unlock()
		return len(calls)
	}

	w.summary = "#nobridge"
	_, err := w.h.m.RefreshActor(ctx, &ap.Object{ID: w.personIRI})
	require.ErrorIs(t, err, errRetraction, "a failed retraction fails the opt-out")
	actor, err := w.h.actors.GetByAPActorID(ctx, w.personIRI)
	require.NoError(t, err)
	require.Equal(t, store.ConsentStateNoBridge, actor.ConsentState, "the flip committed")
	require.Equal(t, 1, hookCalls(), "the hook ran after the scrub")

	mu.Lock()
	fail = false
	mu.Unlock()
	_, err = w.h.m.EnsureActor(ctx, &ap.Object{ID: w.personIRI})
	require.True(t, IsSkip(err), "the opted-out actor is skipped, got %v", err)
	assert.Equal(t, []string{w.personIRI, w.personIRI}, calls, "the next activity retries the retraction")

	_, err = w.h.m.EnsureActor(ctx, &ap.Object{ID: w.personIRI})
	require.True(t, IsSkip(err), "the opted-out actor is skipped, got %v", err)
	assert.Equal(t, 2, hookCalls(), "once it succeeded, a fresh opted-out actor runs no retraction")
}
