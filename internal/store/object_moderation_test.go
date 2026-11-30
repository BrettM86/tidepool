package store

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/testutil"
)

// TestObjectModeration_HoldsCommentLockInThread: the question a comment
// lock walk that could not reach the top narrows to — does the community
// hold a lock on a COMMENT in this thread. A bridged comment names its thread
// on its mapping, a native one in its outbound snapshot; a locked comment
// whose thread is recorded nowhere might be in this one and counts.
func TestObjectModeration_HoldsCommentLockInThread(t *testing.T) {
	const (
		community      = "did:plc:communityholdinglocks"
		otherCommunity = "did:plc:communityelsewhere00"
		comment        = "social.coves.community.comment"
		thread         = "at://" + testDID + "/social.coves.community.post/3jzthreadroot1"
		otherThread    = "at://" + testDID + "/social.coves.community.post/3jzthreadroot2"
	)
	type lockedObject struct {
		collection   string
		origin       Origin
		threadRoot   string // the mapping's thread_root_at_uri
		snapshotRoot string // when set, an outbound_objects row naming this root
		community    string
	}
	tests := []struct {
		name   string
		locked lockedObject
		want   bool
	}{
		{"bridged comment in the thread", lockedObject{collection: comment, threadRoot: thread, community: community}, true},
		{"bridged comment in another thread", lockedObject{collection: comment, threadRoot: otherThread, community: community}, false},
		{"bridged comment with no recorded thread", lockedObject{collection: comment, community: community}, true},
		{"native comment in the thread", lockedObject{collection: comment, origin: OriginBridge, snapshotRoot: thread, community: community}, true},
		{"native comment in another thread", lockedObject{collection: comment, origin: OriginBridge, snapshotRoot: otherThread, community: community}, false},
		{"a post", lockedObject{collection: "social.coves.community.post", community: community}, false},
		{"another community's comment in the thread", lockedObject{collection: comment, threadRoot: thread, community: otherCommunity}, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			database := testDB(t)
			testutil.Truncate(t, database, "object_moderation", "outbound_objects")
			ctx := context.Background()
			mapping := testMapping()
			mapping.APID = "https://lemmy.world/comment/777"
			mapping.Collection = tc.locked.collection
			mapping.RKey = "3jzlockedobj01"
			mapping.Origin = tc.locked.origin
			mapping.CommunityDID = tc.locked.community
			mapping.ThreadRootATURI = tc.locked.threadRoot
			stored, err := NewAPObjects(database).PutMapping(ctx, mapping)
			require.NoError(t, err)
			if tc.locked.snapshotRoot != "" {
				_, err := database.ExecContext(ctx, `
					INSERT INTO outbound_objects (at_uri, ap_object_id, community_did, community_ap_id, translated_snapshot, depth)
					VALUES ($1, $2, $3, 'https://tidepool.example/c/x', jsonb_build_object('rootAtUri', $4::text), 1)`,
					stored.ATURI, stored.APID, tc.locked.community, tc.locked.snapshotRoot)
				require.NoError(t, err)
			}
			moderation := NewObjectModeration(database)
			require.NoError(t, moderation.SetLock(ctx,
				ModeratedObject{ATURI: stored.ATURI, APID: stored.APID, CommunityDID: tc.locked.community}, true))

			held, err := moderation.HoldsCommentLockInThread(ctx, community, thread)
			require.NoError(t, err)
			assert.Equal(t, tc.want, held)

			require.NoError(t, moderation.SetLock(ctx,
				ModeratedObject{ATURI: stored.ATURI, APID: stored.APID, CommunityDID: tc.locked.community}, false))
			held, err = moderation.HoldsCommentLockInThread(ctx, community, thread)
			require.NoError(t, err)
			assert.False(t, held, "a lifted lock holds nothing")
		})
	}
}

// TestObjectModeration_CommentLockAmong: the latest lock decision in a chain
// stands. A lock row written before migration 077 carries no decision time
// and reads its locked_at; an Undo{Lock} from a community that does not hold
// the row decides nothing.
func TestObjectModeration_CommentLockAmong(t *testing.T) {
	const (
		community      = "did:plc:communityholdinglocks"
		otherCommunity = "did:plc:communityelsewhere00"
		ancestor       = "at://" + testDID + "/social.coves.community.comment/3jzancestor001"
		child          = "at://" + testDID + "/social.coves.community.comment/3jzchild000001"
	)
	database := testDB(t)
	testutil.Truncate(t, database, "object_moderation")
	ctx := context.Background()
	moderation := NewObjectModeration(database)

	locked, err := moderation.CommentLockAmong(ctx, child, ancestor)
	require.NoError(t, err)
	assert.Empty(t, locked, "nothing decided in the chain")

	_, err = database.ExecContext(ctx, `
		INSERT INTO object_moderation (at_uri, ap_id, community_did, locked_at)
		VALUES ($1, 'https://lemmy.world/comment/1', $2, now() - interval '1 hour')`, ancestor, community)
	require.NoError(t, err)
	locked, err = moderation.CommentLockAmong(ctx, child, ancestor)
	require.NoError(t, err)
	assert.Equal(t, ancestor, locked, "a lock recorded before the decision time column still locks")

	require.NoError(t, moderation.SetLock(ctx,
		ModeratedObject{ATURI: child, APID: "https://lemmy.world/comment/2", CommunityDID: community}, false))
	locked, err = moderation.CommentLockAmong(ctx, child, ancestor)
	require.NoError(t, err)
	assert.Empty(t, locked, "an Undo on the child opens it under the older ancestor lock")

	require.NoError(t, moderation.SetLock(ctx,
		ModeratedObject{ATURI: ancestor, APID: "https://lemmy.world/comment/1", CommunityDID: community}, true))
	locked, err = moderation.CommentLockAmong(ctx, child, ancestor)
	require.NoError(t, err)
	assert.Equal(t, ancestor, locked, "a later Lock on the ancestor closes the child again")

	require.NoError(t, moderation.SetLock(ctx,
		ModeratedObject{ATURI: ancestor, APID: "https://lemmy.world/comment/1", CommunityDID: otherCommunity}, false))
	locked, err = moderation.CommentLockAmong(ctx, child, ancestor)
	require.NoError(t, err)
	assert.Equal(t, ancestor, locked, "another community's Undo does not lift the lock")
}

// TestAPObjects_SetParentATURIIfUnset: the edge is written only where none
// is recorded, and a recorded one is never overwritten.
func TestAPObjects_SetParentATURIIfUnset(t *testing.T) {
	database := testDB(t)
	objects := NewAPObjects(database)
	ctx := context.Background()
	const first, second = "at://" + testDID + "/social.coves.community.post/3jzparent00001",
		"at://" + testDID + "/social.coves.community.post/3jzparent00002"

	_, err := objects.PutMapping(ctx, testMapping())
	require.NoError(t, err)
	require.NoError(t, objects.SetParentATURIIfUnset(ctx, testAPObjectID, first))
	stored, err := objects.GetByAPID(ctx, testAPObjectID)
	require.NoError(t, err)
	assert.Equal(t, first, stored.ParentATURI, "an unset edge is written")

	require.NoError(t, objects.SetParentATURIIfUnset(ctx, testAPObjectID, second))
	stored, err = objects.GetByAPID(ctx, testAPObjectID)
	require.NoError(t, err)
	assert.Equal(t, first, stored.ParentATURI, "a recorded edge is never overwritten")

	assert.NoError(t, objects.SetParentATURIIfUnset(ctx, "https://lemmy.world/post/missing", first),
		"a missing mapping is a no-op success")
}
