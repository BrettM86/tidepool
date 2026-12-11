package fanout

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Round 1 (chunk 11 review): a comment's thread rows are locked ancestors
// first. With the root post's state row held by another transaction, an
// edit of a top-level comment waits on the root before it locks its own row,
// so the comment's row stays free meanwhile: a direct remote reply that locks
// the root, then this comment as its parent, cannot form a cycle with it.
func TestFanout_CommentEditLocksItsThreadRootBeforeItself(t *testing.T) {
	w := newFanoutWorld(t)
	svc := w.newService(t, atClock(fanNow))
	ctx := context.Background()
	announcePost(t, svc, fanPostRKey, fanPostURI)
	comment(t, svc, fanCommenterDID, "create", fanCommentRKey, fanCIDA, commentRecord(fanPostURI, fanPostURI, "top level"))

	holder, err := w.db.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = holder.Rollback() }()
	_, err = holder.ExecContext(ctx, `SELECT 1 FROM group_announce_states
		WHERE group_did = $1 AND subject_uri = $2 FOR UPDATE`, fanGroupDID, fanPostURI)
	require.NoError(t, err, "hold the root post's state row")

	done := make(chan error, 1)
	go func() {
		done <- svc.HandleComment(ctx, fanCommenterDID, fanCommentRKey, "update", fanCIDB,
			commentRecord(fanPostURI, fanPostURI, "edited"))
	}()
	awaitLockWaiter(t, w.db)

	probe, err := w.db.BeginTx(ctx, nil)
	require.NoError(t, err)
	_, probeErr := probe.ExecContext(ctx, `SELECT 1 FROM group_announce_states
		WHERE group_did = $1 AND subject_uri = $2 FOR UPDATE NOWAIT`, fanGroupDID, fanCommentURI)
	_ = probe.Rollback()
	assert.NoError(t, probeErr, "the edit has not locked its comment's row while it waits on the root")

	require.NoError(t, holder.Rollback())
	select {
	case err := <-done:
		require.NoError(t, err, "the edit completes once the root is free")
	case <-time.After(30 * time.Second):
		t.Fatal("the edit never completed")
	}
}

// awaitLockWaiter waits until another session of db's database waits on a
// lock.
func awaitLockWaiter(t *testing.T, db *sql.DB) {
	t.Helper()
	require.Eventually(t, func() bool {
		var n int
		require.NoError(t, db.QueryRow(`SELECT count(*) FROM pg_stat_activity
			WHERE datname = current_database() AND wait_event_type = 'Lock' AND pid <> pg_backend_pid()`).Scan(&n))
		return n > 0
	}, 10*time.Second, 20*time.Millisecond, "a session waits on a lock")
}
