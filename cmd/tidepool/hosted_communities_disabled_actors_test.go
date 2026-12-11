package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/hostedcommunities"
	"tidepool/internal/testutil"
)

// TestStartHostedCommunities_DisabledActorsActNoModeration (chunk 20 B3b):
// the started reconciler carries OUTBOUND_DISABLED_ACTORS, so a ban record
// whose moderator (the community's owner, on its roster with a persona) is
// in that set is announced as the service Person's Block, with no inner
// author.
func TestStartHostedCommunities_DisabledActorsActNoModeration(t *testing.T) {
	const bannedDID = "did:plc:disabledactorsbob"
	database, opts := startPersonasFixture(t)
	tables := []string{"hosted_communities", "hosted_community_roles", "hosted_community_bans",
		"hosted_community_ban_blocks", "group_followers", "bridged_actors",
		"outbound_deliveries", "outbound_activities"}
	testutil.TruncateIfExists(t, database, tables...)
	t.Cleanup(func() {
		for _, table := range tables {
			_, _ = database.ExecContext(context.Background(), `DELETE FROM `+table)
		}
	})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	cfg := hostedConfig(newStartAppView(t), true)
	cfg.OutboundDisabledActors = map[string]struct{}{"did:plc:aliceowner": {}}
	svc, err := startPersonas(ctx, cfg, opts, testLogger())
	require.NoError(t, err)
	reconciler, err := startHostedCommunities(ctx, cfg, svc, database,
		startResolver{hostedOwnerDID: "alice.coves.social"}, testLogger())
	require.NoError(t, err)
	awaitGroupMinted(t, database)
	require.Eventually(t, func() bool { return actorKind(t, database, hostedOwnerDID) == "person" },
		10*time.Second, 20*time.Millisecond, "setup: the start mints the owner's persona")
	require.Eventually(t, func() bool {
		var onRoster bool
		err := database.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM hosted_community_roles
			WHERE community_did = $1 AND member_did = $2)`, hostedCommunityDID, hostedOwnerDID).Scan(&onRoster)
		return err == nil && onRoster
	}, 10*time.Second, 20*time.Millisecond, "setup: the owner is on the community's roster")

	_, err = database.ExecContext(ctx, `
		INSERT INTO group_followers (group_did, follower_actor_id, follower_inbox, state)
		VALUES ($1, 'https://lemmy.test/u/frank', 'https://lemmy.test/inbox', 'accepted')`, hostedCommunityDID)
	require.NoError(t, err)
	_, err = database.ExecContext(ctx, `
		INSERT INTO bridged_actors (ap_actor_id, actor_type, did, consent_state)
		VALUES ('https://lemmy.test/u/bob', 'person', $1, 'ok')`, bannedDID)
	require.NoError(t, err)

	require.NoError(t, reconciler.HandleBanRecord(ctx, hostedCommunityDID, hostedcommunities.BanRecordKey(bannedDID),
		"create", "bafyreic6ncjbkxgwtabwht7taohnm4h3htgdla3zyuai4dypch7hr55x3q", map[string]any{
			"$type":     "social.coves.moderation.ban",
			"subject":   bannedDID,
			"reason":    "spam",
			"moderator": hostedOwnerDID,
			"createdAt": "2026-12-01T12:00:00.000Z",
			"expiresAt": "2030-01-02T03:04:05Z",
		}))

	var payload []byte
	var innerAuthor sql.NullString
	require.NoError(t, database.QueryRowContext(ctx, `
		SELECT payload, inner_author_did FROM outbound_activities
		WHERE actor_did = $1 AND kind = 'Announce' AND payload -> 'object' ->> 'type' = 'Block'`,
		hostedCommunityDID).Scan(&payload, &innerAuthor), "the ban is announced as one Block")
	var announce map[string]any
	require.NoError(t, json.Unmarshal(payload, &announce))
	block, _ := announce["object"].(map[string]any)
	assert.Equal(t, "https://coves.social/ap/actor/did:tidepool:moderation", block["actor"],
		"the disabled owner's Block is the service Person's")
	assert.Equal(t, "https://lemmy.test/u/bob", block["object"])
	assert.False(t, innerAuthor.Valid, "the service Person's Block has no inner author, got %v", innerAuthor)
}
