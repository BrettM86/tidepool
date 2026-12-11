package ingest

import (
	"context"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Final review r8 Suggestion 8: an Undo naming the parked Follow by bare id
// is keyed as the Undo embedding it is, follow:<follower>, so it waits
// behind the parked Follow and never applies before it.
func TestBareIDUndoOfAParkedFollowSharesItsKey(t *testing.T) {
	w := newGroupFollowWorld(t, true)
	h := w.h
	ctx := context.Background()
	wire := h.handlerExtras
	h.handlerExtras = func(options *HandlerOptions) {
		wire(options)
		options.HoldGroupFollows = true
	}
	h.rebuildDispatch(h.mat, h.client, QueueOptions{MaxAttempts: 1})
	w.rebuildGroupInbox(nil)

	follow := w.follow(groupFollowAliceID)
	followID := follow["id"].(string)
	undoID := "https://lemmy.test/activities/undo/7e1a0c2e-0000-4000-8000-0000000000f3"
	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(w.alice, follow))
	h.drain()
	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(w.alice, map[string]any{
		"id": undoID, "type": "Undo", "actor": groupFollowAliceID, "object": followID, "to": []any{w.groupID},
	}))
	h.drain()

	keyOf := func(activityID string) string {
		var key string
		require.NoError(t, h.db.QueryRowContext(ctx,
			`SELECT ordering_key FROM inbox_events WHERE activity_id = $1`, activityID).Scan(&key))
		return key
	}
	var undoProcessed bool
	require.NoError(t, h.db.QueryRowContext(ctx,
		`SELECT processed_at IS NOT NULL FROM inbox_events WHERE activity_id = $1`, undoID).Scan(&undoProcessed))
	assert.Equal(t, "follow:"+groupFollowAliceID, keyOf(followID), "setup: the Follow is keyed on its follower's follows")
	assert.Equal(t, keyOf(followID), keyOf(undoID), "the bare-id Undo shares the Follow's key")
	assert.False(t, undoProcessed, "the bare-id Undo waits behind the parked Follow")
}
