package fanout

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Round-2 Suggestion 3: a removed Group's replay of several owed removals
// locks their unsent Announce deliveries once, in seq order, as a host's
// Drop and Restore lock a host's rows. Locked per subject in subject order,
// the replay held a later subject's higher-seq row while it waited on an
// earlier one's lower-seq row, the cycle a Drop of the same host (locking
// seq order) closes.
func TestFanoutRetry_OwedRemovalReplayLocksDeliveriesInSeqOrder(t *testing.T) {
	ctx := context.Background()
	w := newFanoutWorld(t)
	svc := w.newService(t)
	inbox, client := w.serveFollowerInbox(t)
	worker := w.worker(t, client)
	announcePost(t, svc, fanPostRKey, fanPostURI)
	authorPost(t, svc, "create", fanSecondPostRKey, fanCIDB, "second post")
	accept(t, svc, "create", fanSecondPostURI, fanCIDB)
	runWorkerUntilIdle(t, worker)
	requireInboxesReceived(t, inbox, []string{"Create", "Create"}, "setup: both posts are delivered")

	_, err := w.db.ExecContext(ctx, `UPDATE hosted_communities SET status_removed = true WHERE did = $1`, fanGroupDID)
	require.NoError(t, err)
	removal(t, svc, "create", fanPostURI, "")
	removal(t, svc, "create", fanSecondPostURI, "")
	runWorkerUntilIdle(t, worker)
	w.mintServicePerson(t)

	// One unsent Announce{Update} delivery per subject to one host, the
	// later subject's written first so its seq is the lower.
	const lockInbox = "https://lockorder.example/inbox"
	seqOf := map[string]int64{}
	for _, subject := range []string{fanSecondPostURI, fanPostURI} {
		activityID := "https://coves.social/ap/activity/lock-order-update-" + subject[len(subject)-4:]
		_, err := w.db.ExecContext(ctx, `
			INSERT INTO outbound_activities (activity_id, actor_did, kind, inner_kind, object_at_uri, payload)
			VALUES ($1, $2, 'Announce', 'Update', $3, '{"type":"Announce"}'::jsonb)`,
			activityID, fanGroupDID, subject)
		require.NoError(t, err)
		var seq int64
		require.NoError(t, w.db.QueryRowContext(ctx, `
			INSERT INTO outbound_deliveries (activity_id, target_inbox, ordering_key, state, next_attempt_at)
			VALUES ($1, $2, $2, 'pending', now() + interval '1 hour')
			RETURNING seq`, activityID, lockInbox).Scan(&seq))
		seqOf[subject] = seq
	}
	require.Less(t, seqOf[fanSecondPostURI], seqOf[fanPostURI])

	blocker, err := w.db.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = blocker.Rollback() }()
	_, err = blocker.ExecContext(ctx, `SELECT 1 FROM outbound_deliveries WHERE seq = $1 FOR UPDATE`, seqOf[fanSecondPostURI])
	require.NoError(t, err)

	done := make(chan error, 1)
	go func() { done <- svc.RetryOwed(ctx, DefaultOwedRetryLimits) }()
	require.Eventually(t, func() bool {
		var waiting bool
		err := w.db.QueryRowContext(ctx, `
			SELECT EXISTS (SELECT 1 FROM pg_stat_activity
			WHERE datname = current_database() AND wait_event_type = 'Lock'
			  AND query LIKE '%outbound_deliveries%')`).Scan(&waiting)
		return err == nil && waiting
	}, 10*time.Second, 10*time.Millisecond, "the replay waits on the lower-seq row")

	probe, err := w.db.BeginTx(ctx, nil)
	require.NoError(t, err)
	_, probeErr := probe.ExecContext(ctx,
		`SELECT 1 FROM outbound_deliveries WHERE seq = $1 FOR UPDATE NOWAIT`, seqOf[fanPostURI])
	require.NoError(t, probe.Rollback())
	assert.NoError(t, probeErr, "while it waits on the lower seq, the replay holds no higher-seq row")

	require.NoError(t, blocker.Rollback())
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("the retry did not finish")
	}
}
