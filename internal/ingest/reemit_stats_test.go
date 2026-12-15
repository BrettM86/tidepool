package ingest

import (
	"context"
	"database/sql"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/materialize"
	"tidepool/internal/repo"
	"tidepool/internal/store"
)

// Re-emitting a community repo re-creates its stats record after its profile
// and clears written_*, so the stats writer writes the current observation
// over whatever the re-emitted snapshot restored.
func TestReemitRepo_RecreatesTheStatsRecordAndClearsWritten(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	const groupID = "https://lemmy.world/c/reemitstats"
	h.serveObject("/c/reemitstats", communityGroupDocument(groupID, "reemitstats"))
	community, err := h.mat.EnsureCommunity(ctx, &ap.Object{ID: groupID})
	require.NoError(t, err)
	stats := store.NewCommunityOriginStats(h.db)
	require.NoError(t, stats.UpsertObservations(ctx, time.Date(2026, 12, 10, 8, 30, 0, 0, time.UTC),
		map[string]store.OriginCounts{groupID: {Subscribers: 40}}))
	put, err := h.manager.PutRecord(ctx, community.DID, materialize.CollectionCommunityBridgedStats, "self", map[string]any{
		"$type":       materialize.CollectionCommunityBridgedStats,
		"subscribers": int64(40),
		"asOf":        "2026-12-10T08:30:00Z",
	})
	require.NoError(t, err)
	_, err = h.db.Exec(`
		UPDATE community_origin_stats SET written_subscribers = 40, written_posts = 5,
			written_comments = 6, written_active_users_month = 7, written_at = '2026-12-10T09:00:00Z'
		WHERE community_did = $1`, community.DID)
	require.NoError(t, err)
	events, err := h.manager.ListEvents(ctx, 0, 1000)
	require.NoError(t, err)
	var cursor int64
	for _, event := range events {
		cursor = max(cursor, event.Seq)
	}

	res := reemitRepo(ctx, h.manager, noBans{}, h.objects, stats, community.DID, slog.Default())
	require.Empty(t, res.Error)

	_, recordCID, err := h.manager.GetRecord(ctx, community.DID, materialize.CollectionCommunityBridgedStats, "self")
	require.NoError(t, err, "the stats record is re-created")
	assert.Equal(t, put.RecordCID, recordCID)
	events, err = h.manager.ListEvents(ctx, cursor, 1000)
	require.NoError(t, err)
	profileCreate, statsCreate := -1, -1
	for i, event := range events {
		for _, op := range event.Ops {
			if op.Action != repo.OpActionCreate {
				continue
			}
			switch op.Path {
			case materialize.CollectionCommunityProfile + "/self":
				profileCreate = i
			case materialize.CollectionCommunityBridgedStats + "/self":
				statsCreate = i
			}
		}
	}
	require.NotEqual(t, -1, profileCreate, "the profile's create is on the firehose")
	require.NotEqual(t, -1, statsCreate, "the stats record's create is on the firehose")
	assert.Less(t, profileCreate, statsCreate, "the stats record is re-created after the profile")

	var written struct {
		subscribers, posts, comments, activeUsersMonth sql.NullInt64
		at                                             sql.NullTime
	}
	require.NoError(t, h.db.QueryRow(`
		SELECT written_subscribers, written_posts, written_comments, written_active_users_month, written_at
		FROM community_origin_stats WHERE community_did = $1`, community.DID).Scan(
		&written.subscribers, &written.posts, &written.comments, &written.activeUsersMonth, &written.at))
	assert.False(t, written.subscribers.Valid, "written_subscribers is NULL")
	assert.False(t, written.posts.Valid, "written_posts is NULL")
	assert.False(t, written.comments.Valid, "written_comments is NULL")
	assert.False(t, written.activeUsersMonth.Valid, "written_active_users_month is NULL")
	assert.False(t, written.at.Valid, "written_at is NULL")
}
