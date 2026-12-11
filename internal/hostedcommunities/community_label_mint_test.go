package hostedcommunities_test

import (
	"testing"
	"time"

	"github.com/bluesky-social/indigo/atproto/labeling"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/hostedcommunities"
	"tidepool/internal/labels"
	"tidepool/internal/labels/labelstest"
	"tidepool/internal/store"
)

// Chunk 16 review round 1 (I-1): a community `!takedown` consumed before its
// hosted community row existed (so no applier found a Group to remove) is
// read by the Group's mint, which sets label_removed: the Group never
// federates under a standing takedown. A label negated before the mint sets
// nothing.
func TestReconcile_MintReadsAStandingCommunityTakedown(t *testing.T) {
	for _, tc := range []struct {
		name    string
		negated bool
		removed bool
	}{
		{"standing", false, true},
		{"negated", true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := hostedTestDB(t)
			svc, _ := newPersonasService(t, database)
			appView := newFakeAppView(t, fourCommunities())
			reconciler := newReconciler(t, hostedcommunities.Options{
				DB:              database,
				AppViewURL:      appView.URL(),
				Personas:        svc,
				Resolver:        fourCommunityHandles(),
				RefreshInterval: 5 * time.Minute,
			})
			ctx := t.Context()

			// The label store has no applier: a consumer that stored the label
			// before the community was hosted here.
			labelStore := labels.NewPostgresStore(database)
			key := labelstest.NewKey(t)
			commit := func(seq int64, negate bool) {
				label := labeling.Label{SourceDID: "did:web:coves.social", URI: communityA, Val: "!takedown"}
				if negate {
					label.Negated = &negate
				}
				require.NoError(t, labelStore.Commit(ctx, labels.Cursor{Seq: seq}, labelstest.Sign(t, key, label)))
			}
			// The label cursor outlives the per-test tables: start past it.
			seq := time.Now().UnixNano()
			commit(seq, false)
			if tc.negated {
				commit(seq+1, true)
			}

			require.NoError(t, reconciler.Reconcile(ctx))

			state, err := store.NewHostedCommunities(database).GetFederationState(ctx, communityA)
			require.NoError(t, err)
			require.True(t, state.GroupMinted, "precondition: the Group is minted")
			assert.Equal(t, tc.removed, state.Community.LabelRemoved, "label_removed follows the stored label")
			assert.Equal(t, !tc.removed, state.Federates(true), "the Group federates only without a standing takedown")
		})
	}
}
