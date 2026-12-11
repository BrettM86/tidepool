package store

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/testutil"
)

// TestGroupFollowers_CountByGroup counts, per Group, the accepted followers
// that are not being removed.
func TestGroupFollowers_CountByGroup(t *testing.T) {
	db := testDB(t)
	testutil.Truncate(t, db, "group_followers")
	ctx := t.Context()

	const groupA = "did:plc:countgroupa00000000001"
	const groupB = "did:plc:countgroupb00000000001"
	_, err := db.ExecContext(ctx, `
		INSERT INTO group_followers
			(group_did, follower_actor_id, follower_inbox, state, subscription_state, follower_did, subscription_uri)
		VALUES
			($1, 'https://a.example/u/one',   'https://a.example/inbox', 'accepted', 'subscribed', 'did:plc:followerone00000000001',
			 'at://did:plc:followerone00000000001/social.coves.community.subscription/3kaaaaaaaaaa2'),
			($1, 'https://a.example/u/two',   'https://a.example/inbox', 'accepted', 'pending', NULL, NULL),
			($1, 'https://a.example/u/three', 'https://a.example/inbox', 'accepted', 'removing', 'did:plc:followerthree0000000001',
			 'at://did:plc:followerthree0000000001/social.coves.community.subscription/3kaaaaaaaaaa2'),
			($1, 'https://a.example/u/four',  'https://a.example/inbox', 'pending',  'pending', NULL, NULL),
			($2, 'https://b.example/u/one',   'https://b.example/inbox', 'accepted', 'consent_withheld', NULL, NULL)`,
		groupA, groupB)
	require.NoError(t, err)

	counts, err := NewGroupFollowers(db).CountByGroup(ctx)
	require.NoError(t, err)
	assert.Equal(t, map[string]int64{groupA: 2, groupB: 1}, counts)
}
