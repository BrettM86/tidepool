package store

import (
	"context"
	"database/sql"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/errors"
	"tidepool/internal/testutil"
)

// insertServedHostedCommunity writes a minted Group and the public
// hosted_communities row that makes it federate with the switch on, and
// removes both when the test ends.
func insertServedHostedCommunity(t *testing.T, database *sql.DB, did string) {
	t.Helper()
	actor := testAPActor()
	actor.DID = did
	actor.Kind = ActorTypeGroup
	actor.ActorID = apActorURL(apActorOrigin, did)
	actor.LocalPart = "predicate-tech"
	_, err := NewAPActors(database).Create(t.Context(), actor)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = database.ExecContext(context.Background(), `DELETE FROM hosted_communities WHERE did = $1`, did)
		_, _ = database.ExecContext(context.Background(), `DELETE FROM ap_actors WHERE did = $1`, did)
	})
	require.NoError(t, NewHostedCommunities(database).Upsert(t.Context(), HostedCommunity{
		DID:        did,
		ActorID:    actor.ActorID,
		Name:       "predicate-tech",
		Visibility: "public",
	}))
}

// TestHostedCommunities_FederatingAndServablePredicates starts from a
// federating row and breaks one input at a time. Every broken input stops
// GetFederating. GetServable ignores visibility, freezing and removal, and
// refuses only a deleted row or the switch off.
func TestHostedCommunities_FederatingAndServablePredicates(t *testing.T) {
	database := testutil.DB(t)
	communities := NewHostedCommunities(database)
	const did = "did:plc:hostedcommunitypredicate"

	for _, tc := range []struct {
		name         string
		update       string
		switchOff    bool
		wantServable bool
	}{
		{name: "not public", update: `UPDATE hosted_communities SET visibility = 'private' WHERE did = $1`, wantServable: true},
		{name: "frozen", update: `UPDATE hosted_communities SET frozen_at = now() WHERE did = $1`, wantServable: true},
		{name: "removed by status", update: `UPDATE hosted_communities SET status_removed = TRUE WHERE did = $1`, wantServable: true},
		{name: "removed by label", update: `UPDATE hosted_communities SET label_removed = TRUE WHERE did = $1`, wantServable: true},
		{name: "deleted", update: `UPDATE hosted_communities SET deleted_at = now() WHERE did = $1`},
		{name: "switch off", switchOff: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			insertServedHostedCommunity(t, database, did)
			federating, err := communities.GetFederating(t.Context(), did, true)
			require.NoError(t, err, "the unbroken row federates")
			require.Equal(t, did, federating.DID)

			if tc.update != "" {
				_, err := database.ExecContext(t.Context(), tc.update, did)
				require.NoError(t, err)
			}

			_, err = communities.GetFederating(t.Context(), did, !tc.switchOff)
			assert.True(t, errors.IsNotFound(err), "GetFederating must refuse the row: %v", err)

			servable, err := communities.GetServable(t.Context(), did, !tc.switchOff)
			if tc.wantServable {
				require.NoError(t, err)
				assert.Equal(t, did, servable.DID)
			} else {
				assert.True(t, errors.IsNotFound(err), "GetServable must refuse the row: %v", err)
			}
		})
	}
}

// TestHostedCommunities_ServableNeedsMintedGroup: a hosted_communities row
// whose DID has no Group actor is not served.
func TestHostedCommunities_ServableNeedsMintedGroup(t *testing.T) {
	database := testutil.DB(t)
	communities := NewHostedCommunities(database)
	const did = "did:plc:hostedcommunityunminted"
	require.NoError(t, communities.Upsert(t.Context(), HostedCommunity{
		DID:        did,
		ActorID:    apActorURL(apActorOrigin, did),
		Name:       "unminted",
		Visibility: "public",
	}))
	t.Cleanup(func() {
		_, _ = database.ExecContext(context.Background(), `DELETE FROM hosted_communities WHERE did = $1`, did)
	})

	_, err := communities.GetServable(t.Context(), did, true)
	assert.True(t, errors.IsNotFound(err), "GetServable must refuse an unminted Group: %v", err)
}

// A profile write that makes a private Group public (UpsertTx, then
// SetVisibilityAndFrozenTx on the same tx) runs the resume hook: UpsertTx
// leaves an existing row's visibility to the federation-state setter, so
// the setter sees the change.
func TestHostedCommunities_ProfileWriteMakingAGroupPublicRunsTheResumeHook(t *testing.T) {
	database := testutil.DB(t)
	ctx := context.Background()
	const did = "did:plc:hostedcommunitypublicagain"
	insertServedHostedCommunity(t, database, did)
	_, err := database.ExecContext(ctx, `UPDATE hosted_communities SET visibility = 'private' WHERE did = $1`, did)
	require.NoError(t, err)

	var resumed []string
	communities := NewHostedCommunitiesWithResume(database, func(_ context.Context, _ *sql.Tx, groupDID string) error {
		resumed = append(resumed, groupDID)
		return nil
	})
	tx, err := database.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	state, err := communities.GetFederationStateForUpdateTx(ctx, tx, did)
	require.NoError(t, err)
	profile := *state.Community
	profile.Visibility = "public"
	profile.DisplayName = "Public again"
	require.NoError(t, communities.UpsertTx(ctx, tx, profile))
	require.NoError(t, communities.SetVisibilityAndFrozenTx(ctx, tx, did, "public", nil))
	require.NoError(t, tx.Commit())

	assert.Equal(t, []string{did}, resumed, "the Group federates again: its owed transitions replay")
	after, err := communities.GetFederationState(ctx, did)
	require.NoError(t, err)
	assert.Equal(t, "public", after.Community.Visibility)
	assert.Equal(t, "Public again", after.Community.DisplayName)
}
