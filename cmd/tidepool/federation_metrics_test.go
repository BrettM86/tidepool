package main

import (
	"encoding/json"
	"expvar"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/federationmetrics"
	"tidepool/internal/testutil"
)

// Chunk 19 B13: once startFederationMetrics(db) has counted, the expvar
// tidepool_federation reports each Group's followers from group_followers,
// counting accepted followers that are not being removed.
func TestPublishFederationMetricsReportsFollowersPerGroup(t *testing.T) {
	database := testutil.DB(t)
	testutil.Truncate(t, database, "group_followers")
	const groupA = "did:plc:metricsgroupa000000001"
	const groupB = "did:plc:metricsgroupb000000001"
	_, err := database.ExecContext(t.Context(), `
		INSERT INTO group_followers
			(group_did, follower_actor_id, follower_inbox, state, subscription_state, follower_did, subscription_uri)
		VALUES
			($1, 'https://a.example/u/one',   'https://a.example/inbox', 'accepted', 'subscribed', 'did:plc:metricsfollowerone0001',
			 'at://did:plc:metricsfollowerone0001/social.coves.community.subscription/3kaaaaaaaaaa2'),
			($1, 'https://a.example/u/two',   'https://a.example/inbox', 'accepted', 'pending', NULL, NULL),
			($1, 'https://a.example/u/three', 'https://a.example/inbox', 'accepted', 'removing', 'did:plc:metricsfollowerthree001',
			 'at://did:plc:metricsfollowerthree001/social.coves.community.subscription/3kaaaaaaaaaa2'),
			($1, 'https://a.example/u/four',  'https://a.example/inbox', 'pending',  'pending', NULL, NULL),
			($2, 'https://b.example/u/one',   'https://b.example/inbox', 'accepted', 'consent_withheld', NULL, NULL)`,
		groupA, groupB)
	require.NoError(t, err)

	startFederationMetrics(t.Context(), database, nil)

	published := expvar.Get("tidepool_federation")
	require.NotNil(t, published, "tidepool_federation is a published expvar")
	// The expvar is process-wide, and an earlier test's refresh can leave it
	// holding another database's counts, so wait for this test's own Groups
	// rather than for any counted snapshot.
	ownCounts := func() map[string]int64 {
		var snapshot federationmetrics.Snapshot
		if json.Unmarshal([]byte(published.String()), &snapshot) != nil {
			return nil
		}
		return map[string]int64{groupA: snapshot.FollowersPerGroup[groupA], groupB: snapshot.FollowersPerGroup[groupB]}
	}
	want := map[string]int64{groupA: 2, groupB: 1}
	var got map[string]int64
	assert.Eventually(t, func() bool {
		got = ownCounts()
		return assert.ObjectsAreEqual(want, got)
	}, 5*time.Second, 10*time.Millisecond, "the followers are counted")
	assert.Equal(t, want, got)
}
