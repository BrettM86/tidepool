package materialize

import (
	"context"
	stderrors "errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/store"
)

// TestRefreshCommunityKeepsPreferredUsernameWhenUpdateCarriesNUL: a
// self-signed Update{Group} whose preferredUsername holds U+0000 must not
// fail the refresh, and the stored community keeps its prior username.
// The original name differs from its handle's first label, so the test
// tells "kept the stored value" apart from "fell back to the handle label".
func TestRefreshCommunityKeepsPreferredUsernameWhenUpdateCarriesNUL(t *testing.T) {
	tests := []struct {
		name        string
		path        string
		original    string
		poisoned    string
		handleLabel string
		want        string
	}{
		{
			name:        "mixed case name differs from handle label",
			path:        "/c/Technology",
			original:    "Technology",
			poisoned:    "Tech\x00nology",
			handleLabel: "technology",
			want:        "Technology",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := newHarness(t)
			ctx := context.Background()
			groupIRI := "https://lemmy.world" + tt.path
			original := group(groupIRI, tt.original, nil)
			serve := serveSwitchableGroup(h, tt.path, original)

			_, err := h.m.EnsureCommunity(ctx, mustObject(t, original))
			require.NoError(t, err)
			prior, err := h.communities.GetByAPGroupID(ctx, groupIRI)
			require.NoError(t, err)
			require.Equal(t, tt.want, prior.PreferredUsername, "setup: stored name before the poisoned Update")
			actor, err := h.actors.GetByAPActorID(ctx, groupIRI)
			require.NoError(t, err)
			require.Equal(t, tt.handleLabel, strings.SplitN(actor.Handle, ".", 2)[0],
				"setup: handle's first label")

			poisoned := group(groupIRI, tt.poisoned, nil)
			serve(poisoned)
			_, err = h.m.RefreshCommunity(ctx, mustObject(t, poisoned))
			require.NoError(t, err)

			stored, err := h.communities.GetByAPGroupID(ctx, groupIRI)
			require.NoError(t, err)
			assert.Equal(t, tt.want, stored.PreferredUsername)
			assert.False(t, strings.ContainsRune(stored.PreferredUsername, 0), "stored preferred_username contains NUL")
		})
	}
}

// TestRefreshCommunityUsesHandleLabelWhenAuthorOnlyGroupNameCarriesNUL: a
// Group bridged only as an author has no communities row, so a refresh whose
// preferredUsername holds U+0000 has no stored name to keep. The row is
// inserted under the handle's first label instead of failing the upsert.
func TestRefreshCommunityUsesHandleLabelWhenAuthorOnlyGroupNameCarriesNUL(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	const groupIRI = "https://lemmy.world/c/technology"
	serve := serveSwitchableGroup(h, "/c/technology", group(groupIRI, "technology", nil))

	_, err := h.m.EnsureActor(ctx, &ap.Object{ID: groupIRI})
	require.NoError(t, err)
	actor, err := h.actors.GetByAPActorID(ctx, groupIRI)
	require.NoError(t, err)
	handleLabel := strings.SplitN(actor.Handle, ".", 2)[0]
	require.NotEmpty(t, handleLabel, "setup: handle's first label")
	_, err = h.communities.GetByAPGroupID(ctx, groupIRI)
	require.Error(t, err, "setup: an author-only Group has no communities row")

	poisoned := group(groupIRI, "tech\x00nology", nil)
	serve(poisoned)
	_, err = h.m.RefreshCommunity(ctx, mustObject(t, poisoned))
	require.NoError(t, err)

	stored, err := h.communities.GetByAPGroupID(ctx, groupIRI)
	require.NoError(t, err)
	assert.Equal(t, handleLabel, stored.PreferredUsername)
	assert.False(t, strings.ContainsRune(stored.PreferredUsername, 0), "stored preferred_username contains NUL")
}

// lookupFailingCommunities fails one GetByAPGroupID call: with failOnCall
// set to n, the nth call after arming fails and every other passes through.
type lookupFailingCommunities struct {
	store.Communities
	failOnCall atomic.Int32
}

func (c *lookupFailingCommunities) GetByAPGroupID(ctx context.Context, apGroupID string) (*store.Community, error) {
	if c.failOnCall.Load() > 0 && c.failOnCall.Add(-1) == 0 {
		return nil, stderrors.New("injected community lookup failure")
	}
	return c.Communities.GetByAPGroupID(ctx, apGroupID)
}

// TestRefreshCommunityNULLookupFailureLeavesProfileStale: when the stored-name
// lookup on a NUL preferredUsername fails, the profile the refresh stamped
// fresh is made stale again, so a retry at the same clock refetches the
// Group and records the manuallyApprovesFollowers flag the refresh never
// stored. The refresh's first lookup is the sensitive-flag sync during the
// profile rematerialization; the second is the stored-name lookup.
func TestRefreshCommunityNULLookupFailureLeavesProfileStale(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	clock := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	h.m.now = func() time.Time { return clock }
	communities := &lookupFailingCommunities{Communities: h.m.communities}
	h.m.communities = communities
	const groupIRI = "https://lemmy.world/c/Technology"
	serve := serveSwitchableGroup(h, "/c/Technology",
		group(groupIRI, "Technology", map[string]any{"manuallyApprovesFollowers": false}))

	_, err := h.m.EnsureCommunity(ctx, &ap.Object{ID: groupIRI})
	require.NoError(t, err)

	poisoned := group(groupIRI, "Tech\x00nology", map[string]any{"manuallyApprovesFollowers": true})
	serve(poisoned)
	communities.failOnCall.Store(2)
	_, err = h.m.RefreshCommunity(ctx, mustObject(t, poisoned))
	require.ErrorContains(t, err, "look up community "+groupIRI+": injected community lookup failure",
		"the failed stored-name lookup fails the refresh")

	_, err = h.m.EnsureCommunity(ctx, &ap.Object{ID: groupIRI})
	require.NoError(t, err)

	stored, err := h.communities.GetByAPGroupID(ctx, groupIRI)
	require.NoError(t, err)
	require.NotNil(t, stored.ManuallyApprovesFollowers)
	assert.True(t, *stored.ManuallyApprovesFollowers,
		"the retry refetched the Group and recorded manuallyApprovesFollowers")
}
