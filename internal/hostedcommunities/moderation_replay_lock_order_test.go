package hostedcommunities_test

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/hostedcommunities"
	"tidepool/internal/store"
)

// Final review r8 suggestion 9: the owed ban and roster replay share-locks
// each roster member's persona row (ap_actors) before it revives any
// delivery row, the canonical lock order (store/outbound_takedowns.go). A
// transaction that holds the persona row and then updates the cancelled
// deliveries (as a consent change does) is not deadlocked by the replay,
// and the replay still sends the owed record.
func TestRetryOwedModeration_LocksPersonaRowsBeforeDeliveryRows(t *testing.T) {
	ctx := t.Context()
	f := newBanAnnounceFixture(t)
	_, _, client := serveGroupFollowerInboxes(t, f.db, banAnnounceCommunity)
	f.resolver[rosterNewMember] = "b15newmember.coves.social"
	f.role(t, rosterNewMember, "create", roleRecordBy(rosterNewMember, "moderator", banAnnounceOwner, "2026-12-01T00:00:00Z"))
	freezeBanCommunity(t, f)
	drainGroupDeliveries(t, f.db, f.svc, client)
	_, err := f.db.ExecContext(ctx,
		`UPDATE hosted_communities SET visibility = 'public', frozen_at = NULL WHERE did = $1`, banAnnounceCommunity)
	require.NoError(t, err)
	require.True(t, federating(t, f.db, banAnnounceCommunity), "setup: the Group federates again")
	const owedRoleRecords = `SELECT count(*) FROM hosted_community_moderation_owed
		WHERE community_did = $1 AND record_uri LIKE '%/social.coves.community.moderator/%'`
	var owed int
	require.NoError(t, f.db.QueryRowContext(ctx, owedRoleRecords, banAnnounceCommunity).Scan(&owed))
	require.Equal(t, 1, owed, "setup: the cancelled Add's role record is owed")

	// The consent change: the member's persona row first.
	consent, err := f.db.BeginTx(ctx, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = consent.Rollback() })
	_, err = consent.ExecContext(ctx, `SET LOCAL lock_timeout = '10s'`)
	require.NoError(t, err)
	_, err = consent.ExecContext(ctx, `SELECT 1 FROM ap_actors WHERE did = $1 FOR NO KEY UPDATE`, rosterNewMember)
	require.NoError(t, err)

	replayed := make(chan error, 1)
	go func() { replayed <- f.reconciler.RetryOwedModeration(ctx) }()
	require.Eventually(t, func() bool {
		var waiting int
		require.NoError(t, f.db.QueryRowContext(ctx, `
			SELECT count(*) FROM pg_stat_activity
			WHERE datname = current_database() AND wait_event_type = 'Lock' AND pid <> pg_backend_pid()`).Scan(&waiting))
		return waiting > 0
	}, 10*time.Second, 10*time.Millisecond, "the replay waits on the persona row")

	// Then the cancelled deliveries of the member's Add.
	result, err := consent.ExecContext(ctx, `
		UPDATE outbound_deliveries d SET updated_at = now()
		FROM outbound_activities a
		WHERE a.activity_id = d.activity_id AND a.actor_did = $1 AND a.inner_kind = $2`,
		banAnnounceCommunity, store.InnerKindModerationAdd)
	require.NoError(t, err, "the consent change must not deadlock against the replay")
	updated, err := result.RowsAffected()
	require.NoError(t, err)
	require.Equal(t, int64(2), updated, "setup: the consent change updates both cancelled Add deliveries")
	require.NoError(t, consent.Commit())

	select {
	case err := <-replayed:
		require.NoError(t, err)
	case <-time.After(30 * time.Second):
		t.Fatal("the replay never finished")
	}
	require.NoError(t, f.db.QueryRowContext(ctx, owedRoleRecords, banAnnounceCommunity).Scan(&owed))
	assert.Zero(t, owed, "the replay sent the owed role record rather than losing a deadlock")
}

// Final review r9 S9: the resume-hook path keeps the same order. The
// fanout resume (opts.Resume) runs first in the resume transaction and
// locks delivery rows; the owed ban and roster replay's persona share locks
// are taken before it. Here the fanout resume locks the member's cancelled
// Add deliveries, and a consent change holds the member's persona row and
// then updates those deliveries: it is not deadlocked by the resume, and
// the resume still sends the owed record.
func TestResumeHook_LocksPersonaRowsBeforeTheFanoutResumeLocksDeliveryRows(t *testing.T) {
	ctx := t.Context()
	f := newBanAnnounceFixture(t)
	_, _, client := serveGroupFollowerInboxes(t, f.db, banAnnounceCommunity)
	f.resolver[rosterNewMember] = "b15newmember.coves.social"
	f.role(t, rosterNewMember, "create", roleRecordBy(rosterNewMember, "moderator", banAnnounceOwner, "2026-12-01T00:00:00Z"))
	freezeBanCommunity(t, f)
	drainGroupDeliveries(t, f.db, f.svc, client)
	const owedRoleRecords = `SELECT count(*) FROM hosted_community_moderation_owed
		WHERE community_did = $1 AND record_uri LIKE '%/social.coves.community.moderator/%'`
	var owed int
	require.NoError(t, f.db.QueryRowContext(ctx, owedRoleRecords, banAnnounceCommunity).Scan(&owed))
	require.Equal(t, 1, owed, "setup: the cancelled Add's role record is owed")

	// The fanout resume stand-in: it locks the cancelled Add deliveries, as
	// the fanout resume locks the delivery rows it revives.
	f.reconciler = restartedAnnouncingReconciler(t, f.recordsFixture, func(opts *hostedcommunities.Options) {
		opts.Resume = func(ctx context.Context, tx *sql.Tx, groupDID string) error {
			_, err := tx.ExecContext(ctx, `
				SELECT 1 FROM outbound_deliveries d
				JOIN outbound_activities a ON a.activity_id = d.activity_id
				WHERE a.actor_did = $1 AND a.inner_kind = $2
				FOR UPDATE OF d`, groupDID, store.InnerKindModerationAdd)
			return err
		}
	})

	// The consent change: the member's persona row first.
	consent, err := f.db.BeginTx(ctx, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = consent.Rollback() })
	_, err = consent.ExecContext(ctx, `SET LOCAL lock_timeout = '10s'`)
	require.NoError(t, err)
	_, err = consent.ExecContext(ctx, `SELECT 1 FROM ap_actors WHERE did = $1 FOR NO KEY UPDATE`, rosterNewMember)
	require.NoError(t, err)

	record := profileRecord("b15bans", "", "", instanceDID, "public")
	f.pds.setProfile(record)
	resumed := make(chan error, 1)
	go func() {
		resumed <- f.reconciler.HandleCommunityRecord(ctx, banAnnounceCommunity, collectionProfile, "self", "update", record)
	}()
	require.Eventually(t, func() bool {
		var waiting int
		require.NoError(t, f.db.QueryRowContext(ctx, `
			SELECT count(*) FROM pg_stat_activity
			WHERE datname = current_database() AND wait_event_type = 'Lock' AND pid <> pg_backend_pid()`).Scan(&waiting))
		return waiting > 0
	}, 10*time.Second, 10*time.Millisecond, "the resume waits on the persona row")

	// Then the cancelled deliveries of the member's Add.
	result, err := consent.ExecContext(ctx, `
		UPDATE outbound_deliveries d SET updated_at = now()
		FROM outbound_activities a
		WHERE a.activity_id = d.activity_id AND a.actor_did = $1 AND a.inner_kind = $2`,
		banAnnounceCommunity, store.InnerKindModerationAdd)
	require.NoError(t, err, "the consent change must not deadlock against the resume")
	updated, err := result.RowsAffected()
	require.NoError(t, err)
	require.Equal(t, int64(2), updated, "setup: the consent change updates both cancelled Add deliveries")
	require.NoError(t, consent.Commit())

	select {
	case err := <-resumed:
		require.NoError(t, err)
	case <-time.After(30 * time.Second):
		t.Fatal("the resume never finished")
	}
	require.True(t, federating(t, f.db, banAnnounceCommunity), "the Group federates again")
	require.NoError(t, f.db.QueryRowContext(ctx, owedRoleRecords, banAnnounceCommunity).Scan(&owed))
	assert.Zero(t, owed, "the resume sent the owed role record rather than losing a deadlock")
}
