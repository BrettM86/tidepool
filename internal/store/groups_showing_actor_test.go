package store

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/testutil"
)

// TestAnnounceStates_GroupsShowingActor lists, once each and sorted, the
// Groups whose served documents show an actor: those whose roster holds it
// and those holding an announce state for a subject it authored.
func TestAnnounceStates_GroupsShowingActor(t *testing.T) {
	db := testDB(t)
	testutil.Truncate(t, db, "group_announce_states", "hosted_community_roles", "hosted_communities")
	ctx := t.Context()
	const (
		actor      = "did:plc:showingactor0000000001"
		other      = "did:plc:showingother0000000001"
		moderated  = "did:plc:showinggroupmod00000001"
		authoredIn = "did:plc:showinggroupauth0000001"
		both       = "did:plc:showinggroupboth0000001"
		unrelated  = "did:plc:showinggroupnone0000001"
	)
	for _, group := range []string{moderated, authoredIn, both, unrelated} {
		_, err := db.ExecContext(ctx, `INSERT INTO hosted_communities (did, actor_id, name, visibility)
			VALUES ($1, 'https://coves.test/ap/actor/' || $1, 'g', 'public')`, group)
		require.NoError(t, err)
	}
	_, err := db.ExecContext(ctx, `
		INSERT INTO hosted_community_roles (community_did, member_did, role, record_uri, record_created_at)
		VALUES ($1, $3, 'moderator', 'at://r/1', now()), ($2, $3, 'owner', 'at://r/2', now()), ($4, $5, 'owner', 'at://r/3', now())`,
		moderated, both, actor, unrelated, other)
	require.NoError(t, err)
	_, err = db.ExecContext(ctx, `
		INSERT INTO group_announce_states (group_did, subject_uri, subject_kind, author_did, acceptance_rkey)
		VALUES ($1, 'at://a/p/1', 'post', $3, 'k1'), ($1, 'at://a/p/2', 'post', $3, 'k2'),
		       ($2, 'at://a/p/3', 'post', $3, 'k3'), ($4, 'at://a/p/4', 'post', $5, 'k4')`,
		authoredIn, both, actor, unrelated, other)
	require.NoError(t, err)
	states := NewAnnounceStates(db)

	groups, err := states.GroupsShowingActor(ctx, actor)
	require.NoError(t, err)
	assert.Equal(t, []string{authoredIn, both, moderated}, groups)

	tx, err := db.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	groups, err = states.GroupsShowingActorTx(ctx, tx, actor)
	require.NoError(t, err)
	assert.Equal(t, []string{authoredIn, both, moderated}, groups)

	groups, err = states.GroupsShowingActor(ctx, "did:plc:showingnobody000000001")
	require.NoError(t, err)
	assert.Empty(t, groups)
}
