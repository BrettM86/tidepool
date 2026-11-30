package materialize

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
)

// TestEnsureCommunity_RecordsManuallyApprovesFollowers: a Group document's
// manuallyApprovesFollowers flag (Lemmy 1.0 sets it for a Private community,
// crates/apub/objects/src/objects/community.rs:147) is stored on the
// communities row, and a later Group fetch with the flag absent records false.
func TestEnsureCommunity_RecordsManuallyApprovesFollowers(t *testing.T) {
	const groupID = "https://lemmy10.test/c/tech"
	h := newHarness(t)
	ctx := context.Background()
	clock := time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC)
	h.m.now = func() time.Time { return clock }
	private := peerFixtureDocument(t, "lemmy-1.0.0-beta.3", "actor_group_discoverable_false.json")
	private["manuallyApprovesFollowers"] = true
	swap := h.serveSwappable(h.iriKey(groupID), private)

	community, err := h.m.EnsureCommunity(ctx, &ap.Object{ID: groupID})
	require.NoError(t, err)
	require.NotNil(t, community.ManuallyApprovesFollowers, "the returned community carries the flag")
	assert.True(t, *community.ManuallyApprovesFollowers, "the returned community carries the flag")
	stored, err := h.communities.GetByAPGroupID(ctx, groupID)
	require.NoError(t, err)
	require.NotNil(t, stored.ManuallyApprovesFollowers, "the Private community's flag is stored")
	assert.True(t, *stored.ManuallyApprovesFollowers, "the Private community's flag is stored")

	open := peerFixtureDocument(t, "lemmy-1.0.0-beta.3", "actor_group_discoverable_false.json")
	delete(open, "manuallyApprovesFollowers")
	swap(open)
	clock = clock.Add(defaultProfileRefreshTTL + time.Hour)
	community, err = h.m.EnsureCommunity(ctx, &ap.Object{ID: groupID})
	require.NoError(t, err)
	require.NotNil(t, community.ManuallyApprovesFollowers, "the returned community has the flag cleared")
	assert.False(t, *community.ManuallyApprovesFollowers, "the returned community has the flag cleared")
	stored, err = h.communities.GetByAPGroupID(ctx, groupID)
	require.NoError(t, err)
	require.NotNil(t, stored.ManuallyApprovesFollowers, "the refetched Group without the flag clears it")
	assert.False(t, *stored.ManuallyApprovesFollowers, "the refetched Group without the flag clears it")
}
