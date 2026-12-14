package store

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Review 8, finding 2: RefundClaimedFollowAttempt restores the Follow
// outstanding before the claim only where the claim itself changed
// follow_activity_id and the row still carries what the claim wrote. An
// admin re-subscribe's SetPendingFollowActivity moves neither fence column
// (follow_attempts, follow_requested_at), so it can land between a claim and
// its refund; the refund must keep the admin's Follow id, or that Follow's
// Accept or Reject no longer matches. Each row still gets its attempt back.
func TestCommunities_RefundClaimedFollowAttemptKeepsLaterFollowID(t *testing.T) {
	const (
		originalFollow = "https://bridge.test/activities/follow/original"
		claimFollow    = "https://bridge.test/activities/follow/claim"
		adminFollow    = "https://bridge.test/activities/follow/admin"
	)
	for _, tc := range []struct {
		name string
		// claimWrite is the claim's own SetClaimedFollowActivity before the
		// refund: nil for a claim refunded at its Group fetch (it wrote
		// nothing), "" for an Undo claim (it cleared the id), an id for a
		// Follow claim.
		claimWrite *string
		// adminWrites makes an admin SetPendingFollowActivity(adminFollow)
		// land between the claim's write and its refund.
		adminWrites bool
		want        string
	}{
		{name: "group fetch refund after an admin write keeps the admin's id", adminWrites: true, want: adminFollow},
		{name: "undo claim refund after an admin write keeps the admin's id", claimWrite: ptr(""), adminWrites: true, want: adminFollow},
		{name: "follow claim refund after an admin write keeps the admin's id", claimWrite: ptr(claimFollow), adminWrites: true, want: adminFollow},
		{name: "group fetch refund with nothing between keeps the original id", want: originalFollow},
		{name: "undo claim refund with nothing between restores the original id", claimWrite: ptr(""), want: originalFollow},
		{name: "follow claim refund with nothing between restores the original id", claimWrite: ptr(claimFollow), want: originalFollow},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := testDB(t)
			repo := NewCommunities(database)
			ctx := context.Background()

			_, err := repo.UpsertCommunity(ctx, testCommunity())
			require.NoError(t, err)
			recorded, err := repo.SetFollowPendingIf(ctx, testAPGroupID, FollowStateNone, originalFollow, FollowProvenanceManual)
			require.NoError(t, err)
			require.True(t, recorded)
			claimed, err := repo.ClaimStalePendingFollows(ctx, time.Now().Add(time.Minute), 5)
			require.NoError(t, err)
			require.Len(t, claimed, 1)
			claim := claimed[0]
			require.Equal(t, originalFollow, claim.FollowActivityID, "setup: the claim carries the Follow outstanding before it")

			if tc.claimWrite != nil {
				recorded, err = repo.SetClaimedFollowActivity(ctx, claim, *tc.claimWrite)
				require.NoError(t, err)
				require.True(t, recorded, "setup: the current claim records its write")
			}
			if tc.adminWrites {
				recorded, err = repo.SetPendingFollowActivity(ctx, testAPGroupID, adminFollow)
				require.NoError(t, err)
				require.True(t, recorded, "setup: the admin records its fresh Follow")
			}

			refunded, err := repo.RefundClaimedFollowAttempt(ctx, claim)
			require.NoError(t, err)
			assert.True(t, refunded, "the claim's fence still holds: its attempt is given back")
			community, err := repo.GetByAPGroupID(ctx, testAPGroupID)
			require.NoError(t, err)
			assert.Equal(t, claim.FollowAttempts-1, community.FollowAttempts, "the attempt is given back")
			assert.Equal(t, tc.want, community.FollowActivityID, "the outstanding Follow id after the refund")
		})
	}
}

func ptr[T any](value T) *T { return &value }
