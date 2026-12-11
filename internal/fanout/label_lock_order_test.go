package fanout

import (
	"context"
	"testing"
	"time"

	"github.com/bluesky-social/indigo/atproto/labeling"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/labels"
	"tidepool/internal/labels/labelstest"
)

// S19 (final review r4): a community `!takedown` of a removed Group locks
// its subjects' unsent Announce deliveries once, in seq order, as a host's
// Drop and Restore lock a host's rows. Locked per subject in subject order,
// the label held a later subject's higher-seq row while it waited on an
// earlier one's lower-seq row, the cycle a Drop of the same host (locking
// in seq order) closes.
func TestFanoutLabels_CommunityTakedownLocksDeliveriesInSeqOrder(t *testing.T) {
	ctx := context.Background()
	w := newFanoutWorld(t)
	w.mintServicePerson(t)
	svc := w.newService(t)
	inbox, client := w.serveFollowerInbox(t)
	worker := w.worker(t, client)
	labeler := w.newLabeler(t, svc)
	announcePost(t, svc, fanPostRKey, fanPostURI)
	authorPost(t, svc, "create", fanSecondPostRKey, fanCIDB, "second post")
	accept(t, svc, "create", fanSecondPostURI, fanCIDB)
	runWorkerUntilIdle(t, worker)
	requireInboxesReceived(t, inbox, []string{"Create", "Create"}, "setup: both posts are delivered")
	_, err := w.db.ExecContext(ctx, `UPDATE hosted_communities SET status_removed = true WHERE did = $1`, fanGroupDID)
	require.NoError(t, err)

	// One unsent Announce{Update} delivery per subject to one host, the
	// later subject's written first so its seq is the lower.
	const lockInbox = "https://lockorder.example/inbox"
	seqOf := map[string]int64{}
	for _, subject := range []string{fanSecondPostURI, fanPostURI} {
		activityID := "https://coves.social/ap/activity/label-lock-order-update-" + subject[len(subject)-4:]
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
	require.Less(t, fanPostURI, fanSecondPostURI, "setup: the higher-seq subject is listed first")

	blocker, err := w.db.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = blocker.Rollback() }()
	_, err = blocker.ExecContext(ctx, `SELECT 1 FROM outbound_deliveries WHERE seq = $1 FOR UPDATE`, seqOf[fanSecondPostURI])
	require.NoError(t, err)

	label := labelstest.Sign(t, labeler.key, labeling.Label{SourceDID: fanLabelerDID, URI: fanGroupDID, Val: "!takedown"})
	done := make(chan error, 1)
	go func() { done <- labeler.store.Commit(ctx, labels.Cursor{Epoch: 0, Seq: 1}, label) }()
	require.Eventually(t, func() bool {
		var waiting bool
		err := w.db.QueryRowContext(ctx, `
			SELECT EXISTS (SELECT 1 FROM pg_stat_activity
			WHERE datname = current_database() AND wait_event_type = 'Lock'
			  AND query LIKE '%outbound_deliveries%')`).Scan(&waiting)
		return err == nil && waiting
	}, 10*time.Second, 10*time.Millisecond, "the label waits on the lower-seq row")

	probe, err := w.db.BeginTx(ctx, nil)
	require.NoError(t, err)
	_, probeErr := probe.ExecContext(ctx,
		`SELECT 1 FROM outbound_deliveries WHERE seq = $1 FOR UPDATE NOWAIT`, seqOf[fanPostURI])
	require.NoError(t, probe.Rollback())
	assert.NoError(t, probeErr, "while it waits on the lower seq, the label holds no higher-seq row")

	require.NoError(t, blocker.Rollback())
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("the label did not finish")
	}
	assert.True(t, labelRemoved(t, w), "the community !takedown is applied")
}

// S20 (final review r4): at start, Activate does not walk again the subjects
// that already carry a standing label's source: a subject whose state row
// another transaction holds does not stall it.
func TestFanoutLabels_ActivateSkipsSubjectsThatCarryTheSource(t *testing.T) {
	ctx := context.Background()
	w := newFanoutWorld(t)
	w.mintServicePerson(t)
	svc := w.newService(t)
	labeler := w.newLabeler(t, svc)
	announcePost(t, svc, fanPostRKey, fanPostURI)
	labeler.takedown(t, fanGroupDID, "", false)
	require.True(t, labelRemoved(t, w), "setup: the community !takedown is applied")
	var sources int
	require.NoError(t, w.db.QueryRowContext(ctx, `
		SELECT count(*) FROM group_removal_sources WHERE group_did = $1 AND subject_uri = $2`,
		fanGroupDID, fanPostURI).Scan(&sources))
	require.Equal(t, 1, sources, "setup: the post carries the community label source")

	blocker, err := w.db.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = blocker.Rollback() }()
	_, err = blocker.ExecContext(ctx, `
		SELECT 1 FROM group_announce_states WHERE group_did = $1 AND subject_uri = $2 FOR UPDATE`,
		fanGroupDID, fanPostURI)
	require.NoError(t, err)

	activateCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	assert.NoError(t, labeler.store.Activate(activateCtx), "Activate does not lock a subject that carries the source")
}
