package personas

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/store"
)

// B12 (guard, chunk 18): dropping a follower host from fan-out does not change
// the Group's served followers count.
func TestServeGroupFollowers_DroppedHostKeepsTotalItems(t *testing.T) {
	database := personasTestDB(t)
	ctx := t.Context()
	svc, _ := newFederationService(t, database, true)
	group := insertFederatingTestGroup(t, database, "tech")
	require.NoError(t, store.NewHostedCommunities(database).SetSubscriberCount(ctx, group.DID, 3, time.Now()))
	require.NoError(t, store.NewGroupFollowers(database).Upsert(ctx, store.GroupFollower{
		GroupDID:        group.DID,
		FollowerActorID: "https://dead.example/u/p",
		FollowerInbox:   "https://dead.example/inbox",
		State:           store.GroupFollowerAccepted,
	}))
	t.Cleanup(func() {
		_, _ = database.ExecContext(context.Background(), `DELETE FROM group_followers WHERE group_did = $1`, group.DID)
	})

	totalItems := func() any {
		t.Helper()
		rec := serveOnUserOrigin(svc, http.MethodGet, actorPath(group.DID)+"/followers",
			http.Header{"Accept": {"application/activity+json"}})
		require.Equal(t, http.StatusOK, rec.Code, "body: %s", rec.Body.String())
		var collection map[string]any
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &collection))
		return collection["totalItems"]
	}
	require.Equal(t, float64(3), totalItems(), "totalItems before the drop")

	require.NoError(t, store.NewHostContacts(database).Drop(ctx, "dead.example", store.HostDropReasonGone, time.Now()))
	assert.Equal(t, float64(3), totalItems(), "totalItems after dead.example is dropped")
}
