package moderationactor

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/testutil"
)

// A roster moderator acts a moderation activity only once the Group's peers
// were told of them: their role record keeps a moderator listing (an Add was
// announced, or the collection served them when a follower read it). A
// moderator on the roster whose Add never went out (added while the Group
// did not federate, or with the switch off) would be refused by PieFed,
// which accepts moderation only from an actor in its moderators
// collection, so the service Person, which every peer knows, acts instead.
func TestStoreLookup_UnlistedModeratorIsActedByTheServicePerson(t *testing.T) {
	db := testutil.DB(t)
	testutil.Truncate(t, db, "hosted_community_moderator_listings", "hosted_community_roles",
		"hosted_communities", "ap_actors", "federation_prefs")
	ctx := t.Context()
	_, err := db.ExecContext(ctx, `
		INSERT INTO hosted_communities (did, actor_id, name, visibility)
		VALUES ($1, 'https://coves.social/ap/actor/' || $1, 'g', 'public')`, testCommunityDID)
	require.NoError(t, err)
	_, err = db.ExecContext(ctx, `
		INSERT INTO ap_actors (did, kind, actor_id, normalized_origin, local_part,
		                       rsa_key_sealed, rsa_key_version, public_key_pem)
		VALUES ($1, 'person', $2, 'coves.social', 'rostermod', '\x00'::bytea, 1, 'pem')`,
		rosterModeratorDID, rosterModeratorActorID)
	require.NoError(t, err)
	const roleRecord = "at://did:plc:hostedcommunity000000001/social.coves.community.role/3mrole01"
	_, err = db.ExecContext(ctx, `
		INSERT INTO hosted_community_roles (community_did, member_did, role, record_uri, record_created_at)
		VALUES ($1, $2, 'moderator', $3, now())`, testCommunityDID, rosterModeratorDID, roleRecord)
	require.NoError(t, err)

	lookup := NewStoreLookup(db)
	actor, err := Resolve(ctx, lookup, testCommunityDID, "create", rosterModeratorDID, testServiceActorID, nil)
	require.NoError(t, err)
	assert.Equal(t, Actor{ActorID: testServiceActorID}, actor,
		"on the roster but never listed to peers: the service Person acts")

	_, err = db.ExecContext(ctx, `
		INSERT INTO hosted_community_moderator_listings (record_uri, community_did, member_did, object_id)
		VALUES ($1, $2, $3, $4)`, roleRecord, testCommunityDID, rosterModeratorDID, rosterModeratorActorID)
	require.NoError(t, err)
	actor, err = Resolve(ctx, lookup, testCommunityDID, "create", rosterModeratorDID, testServiceActorID, nil)
	require.NoError(t, err)
	assert.Equal(t, Actor{ActorID: rosterModeratorActorID, AuthorDID: rosterModeratorDID}, actor,
		"listed to peers: the moderator's persona acts")
}
