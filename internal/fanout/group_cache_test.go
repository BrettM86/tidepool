package fanout

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/outbound"
)

// Chunk 19: a write that changes a Group's outbox drops the Group's cached
// entry, so the next outbox request through the personas service sharing the
// cache serves the new items.

// requireOutboxCached proves the outbox, served once as want, is cached:
// holding postURI by raw SQL (bypassing invalidation) still serves want. The
// raw change is then undone.
func requireOutboxCached(t *testing.T, w *fanoutWorld, postURI string, want []string) {
	t.Helper()
	require.Equal(t, want, outboxPageIDs(t, w))
	setAnnounceStateRaw(t, w, postURI, "held")
	require.Equal(t, want, outboxPageIDs(t, w),
		"precondition: the warm outbox is served, not the raw-SQL hold")
	setAnnounceStateRaw(t, w, postURI, "announced")
}

func setAnnounceStateRaw(t *testing.T, w *fanoutWorld, postURI, state string) {
	t.Helper()
	_, err := w.db.ExecContext(context.Background(),
		`UPDATE group_announce_states SET state = $3 WHERE group_did = $1 AND subject_uri = $2`,
		fanGroupDID, postURI, state)
	require.NoError(t, err)
}

// B3: a cached outbox includes a new native post once the fan-out announces
// it.
func TestGroupCache_AnnouncedPostJoinsCachedOutbox(t *testing.T) {
	w := newCachedFanoutWorld(t)
	svc := w.newService(t)
	authorPost(t, svc, "create", fanPostRKey, fanCIDA, "first title")
	accept(t, svc, "create", fanPostURI, fanCIDA)
	requireOutboxCached(t, w, fanPostURI, []string{fanPageID})

	authorPost(t, svc, "create", fanSecondPostRKey, fanCIDB, "second title")
	// The outbox is cached again before the acceptance, so only the
	// announce's own invalidation can show the new post.
	require.Equal(t, []string{fanPageID}, outboxPageIDs(t, w))
	accept(t, svc, "create", fanSecondPostURI, fanCIDB)

	assert.Equal(t, []string{fanSecondPageID, fanPageID}, outboxPageIDs(t, w))
}

// B12: a cached outbox holding author A's announced post leaves it out once
// A is purged (persona tombstoned) through Purger.DeleteRemoteContent.
func TestGroupCache_PurgedAuthorLeavesCachedOutbox(t *testing.T) {
	w := newCachedFanoutWorld(t)
	svc := w.newService(t)
	authorPost(t, svc, "create", fanPostRKey, fanCIDA, "first title")
	accept(t, svc, "create", fanPostURI, fanCIDA)
	requireOutboxCached(t, w, fanPostURI, []string{fanPageID})

	optOutWithSweep(t, w.db, fanAuthorDID)
	purger := outbound.NewPurger(w.db, fanUserOrigin, w.enqueuer).
		WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil))).
		WithGroupCache(w.groupCache)
	require.NoError(t, purger.DeleteRemoteContent(context.Background(), fanAuthorDID))

	assert.Equal(t, []string{}, outboxPageIDs(t, w), "the purged author's post is left out")
}

const (
	fanRosterModeratorDID    = "did:plc:fanoutrostermod000000001"
	fanRosterModeratorHandle = "rostermod.coves.social"
	moderatorsPath           = "/ap/actor/did:plc:fanoutgroup0000000000001/moderators"
)

// moderatorIDs fetches the Group's moderators collection through the
// personas handler and returns its items.
func moderatorIDs(t *testing.T, w *fanoutWorld) []any {
	t.Helper()
	code, doc := w.getUserOrigin(t, moderatorsPath)
	require.Equal(t, http.StatusOK, code)
	items, ok := doc["orderedItems"].([]any)
	require.True(t, ok, "orderedItems is a list: %v", doc)
	return items
}

// seedRosterModerator mints a persona for a moderator who never posts in the
// Group, puts it on the Group's roster and returns its actor id, with the
// moderators collection listing it served once (cached).
func seedRosterModerator(t *testing.T, w *fanoutWorld) string {
	t.Helper()
	ctx := context.Background()
	moderator, err := w.personas.CreateActorForDID(ctx, fanRosterModeratorDID, fanRosterModeratorHandle)
	require.NoError(t, err)
	_, err = w.db.ExecContext(ctx, `
		INSERT INTO hosted_community_roles (community_did, member_did, role, record_uri, record_created_at)
		VALUES ($1, $2, 'moderator', 'at://'||$1||'/social.coves.community.moderator/3kmod', now())`,
		fanGroupDID, fanRosterModeratorDID)
	require.NoError(t, err)
	require.Contains(t, moderatorIDs(t, w), moderator.ActorID)

	// The entry is warm: a raw-SQL disable is not served.
	_, err = w.db.ExecContext(ctx, `UPDATE ap_actors SET enabled = false WHERE did = $1`, fanRosterModeratorDID)
	require.NoError(t, err)
	require.Contains(t, moderatorIDs(t, w), moderator.ActorID, "precondition: the moderators collection is cached")
	_, err = w.db.ExecContext(ctx, `UPDATE ap_actors SET enabled = true WHERE did = $1`, fanRosterModeratorDID)
	require.NoError(t, err)
	return moderator.ActorID
}

// I1: a cached moderators collection leaves out a moderator who never posted
// in the Group once the moderator is purged (persona tombstoned).
func TestGroupCache_PurgedModeratorLeavesCachedModerators(t *testing.T) {
	w := newCachedFanoutWorld(t)
	moderatorID := seedRosterModerator(t, w)

	optOutWithSweep(t, w.db, fanRosterModeratorDID)
	purger := outbound.NewPurger(w.db, fanUserOrigin, w.enqueuer).
		WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil))).
		WithGroupCache(w.groupCache)
	require.NoError(t, purger.DeleteRemoteContent(context.Background(), fanRosterModeratorDID))

	assert.NotContains(t, moderatorIDs(t, w), moderatorID, "the purged moderator is left out")
}
