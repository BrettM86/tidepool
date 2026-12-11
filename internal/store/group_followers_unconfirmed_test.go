package store

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/testutil"
)

const (
	unconfirmedGroupDID = "did:plc:unconfirmedgroup000000001"
	unconfirmedFollower = "https://peer.example/u/unconfirmed"
	unconfirmedInbox    = "https://peer.example/inbox"
)

// seedGroupAccept stores one Accept of unconfirmedFollower's Follow by the
// Group, with one delivery to the follower's inbox in state, delivered (when
// state is delivered) or created at at.
func seedGroupAccept(t *testing.T, db *sql.DB, activityID string, state DeliveryState, heldReason string, at time.Time) {
	t.Helper()
	ctx := context.Background()
	_, err := db.ExecContext(ctx, `
		INSERT INTO outbound_activities (activity_id, actor_did, kind, payload)
		VALUES ($1, $2, 'Accept', $3::jsonb)`,
		activityID, unconfirmedGroupDID,
		fmt.Sprintf(`{"id":%q,"type":"Accept","object":{"type":"Follow","actor":%q}}`, activityID, unconfirmedFollower))
	require.NoError(t, err)
	var deliveredAt any
	if state == DeliveryStateDelivered {
		deliveredAt = at
	}
	_, err = db.ExecContext(ctx, `
		INSERT INTO outbound_deliveries (activity_id, target_inbox, ordering_key, state, held_reason, held_subject,
		                                 delivered_at, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $8)`,
		activityID, unconfirmedInbox, unconfirmedFollower, string(state), heldReason,
		map[bool]string{true: "peer.example", false: ""}[heldReason != ""], deliveredAt, at)
	require.NoError(t, err)
}

// deleteUnconfirmed runs DeleteUnconfirmedTx in a transaction of its own.
func deleteUnconfirmed(t *testing.T, db *sql.DB) bool {
	t.Helper()
	ctx := t.Context()
	tx, err := db.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	removed, err := NewGroupFollowers(db).DeleteUnconfirmedTx(ctx, tx, unconfirmedGroupDID, unconfirmedFollower)
	require.NoError(t, err)
	require.NoError(t, tx.Commit())
	return removed
}

func unconfirmedTestDB(t *testing.T) *sql.DB {
	t.Helper()
	db := testDB(t)
	testutil.Truncate(t, db, "group_followers", "outbound_deliveries", "outbound_activities")
	return db
}

// TestDeleteUnconfirmedTx_RevivedFollowIsNotConfirmedByAnOlderAccept (final
// review suggestion): a follow ended while its subscription record was being
// removed, then revived by a new Follow, is a new follow: the Accept
// delivered for the earlier follow does not confirm it, so the cancel of the
// new Follow's Accept removes it.
func TestDeleteUnconfirmedTx_RevivedFollowIsNotConfirmedByAnOlderAccept(t *testing.T) {
	db := unconfirmedTestDB(t)
	ctx := t.Context()
	followers := NewGroupFollowers(db)
	follower := GroupFollower{GroupDID: unconfirmedGroupDID, FollowerActorID: unconfirmedFollower,
		FollowerInbox: unconfirmedInbox, State: GroupFollowerAccepted}
	require.NoError(t, followers.Upsert(ctx, follower))
	_, err := db.ExecContext(ctx, `
		UPDATE group_followers SET created_at = now() - interval '1 hour',
		       subscription_state = $3, follower_did = 'did:plc:unconfirmedfollower0001',
		       subscription_uri = 'at://did:plc:unconfirmedfollower0001/social.coves.community.subscription/3kaaaaaaaaaa2'
		WHERE group_did = $1 AND follower_actor_id = $2`,
		unconfirmedGroupDID, unconfirmedFollower, SubscriptionSubscribed)
	require.NoError(t, err)
	seedGroupAccept(t, db, "https://coves.example/ap/activity/first-accept", DeliveryStateDelivered, "",
		time.Now().Add(-50*time.Minute))

	removed, err := followers.Delete(ctx, unconfirmedGroupDID, unconfirmedFollower)
	require.NoError(t, err)
	require.True(t, removed, "setup: the unfollow marks the row removing")
	require.NoError(t, followers.Upsert(ctx, follower), "the new Follow revives the row")
	seedGroupAccept(t, db, "https://coves.example/ap/activity/second-accept", DeliveryStateCancelled, "", time.Now())

	assert.True(t, deleteUnconfirmed(t, db), "the revived follow's Accept was never delivered")
}

// TestDeleteUnconfirmedTx_HostHeldAcceptKeepsTheFollower (final review
// suggestion): an Accept of the follower held while its host is dropped is
// still to be delivered, so the cancel of another Accept leaves the row.
func TestDeleteUnconfirmedTx_HostHeldAcceptKeepsTheFollower(t *testing.T) {
	db := unconfirmedTestDB(t)
	ctx := t.Context()
	require.NoError(t, NewGroupFollowers(db).Upsert(ctx, GroupFollower{GroupDID: unconfirmedGroupDID,
		FollowerActorID: unconfirmedFollower, FollowerInbox: unconfirmedInbox, State: GroupFollowerAccepted}))
	seedGroupAccept(t, db, "https://coves.example/ap/activity/held-accept", DeliveryStateHeld, HeldReasonHost, time.Now())
	seedGroupAccept(t, db, "https://coves.example/ap/activity/cancelled-accept", DeliveryStateCancelled, "", time.Now())

	assert.False(t, deleteUnconfirmed(t, db), "a held Accept settles the row once its host is restored")
}

// TestHostContacts_ExpiredHostHeldAcceptEndsTheFollow (round-2 Suggestion
// 1): a host-held Accept cancelled because its hold expired was never
// delivered, so the follow it accepted ends with it, as the worker's cancel
// of an Accept ends it (DeleteUnconfirmedTx). The sweep cancels it once a
// failed probe or a delivery failure after the 30-day point confirms its
// host still dead.
func TestHostContacts_ExpiredHostHeldAcceptEndsTheFollow(t *testing.T) {
	expired := time.Now().Add(HostDropHoldWindow + time.Hour)
	for _, tc := range []struct {
		name   string
		cancel func(ctx context.Context, db *sql.DB) error
	}{
		{name: "a failed probe confirms, then the sweep", cancel: func(ctx context.Context, db *sql.DB) error {
			if err := NewHostContacts(db).RecordProbe(ctx, "peer.example", expired.Add(-time.Minute), false); err != nil {
				return err
			}
			_, err := NewHostContacts(db).CancelExpiredHeld(ctx, expired)
			return err
		}},
		{name: "a delivery failure confirms, then the sweep", cancel: func(ctx context.Context, db *sql.DB) error {
			if _, err := db.ExecContext(ctx, `
				UPDATE instances SET delivery_failing_since = $2, delivery_last_failure_at = $2 WHERE host = $1`,
				"peer.example", expired.Add(-time.Minute)); err != nil {
				return err
			}
			_, err := NewHostContacts(db).CancelExpiredHeld(ctx, expired)
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := unconfirmedTestDB(t)
			testutil.Truncate(t, db, "instances")
			ctx := t.Context()
			_, err := db.ExecContext(ctx, `
				INSERT INTO instances (host, fanout_dropped_at, fanout_drop_reason)
				VALUES ('peer.example', now(), 'dead')`)
			require.NoError(t, err)
			require.NoError(t, NewGroupFollowers(db).Upsert(ctx, GroupFollower{GroupDID: unconfirmedGroupDID,
				FollowerActorID: unconfirmedFollower, FollowerInbox: unconfirmedInbox, State: GroupFollowerAccepted}))
			const activityID = "https://coves.example/ap/activity/expired-held-accept"
			seedGroupAccept(t, db, activityID, DeliveryStateHeld, HeldReasonHost, time.Now())
			_, err = db.ExecContext(ctx, `
				UPDATE outbound_deliveries SET host_held_at = created_at WHERE activity_id = $1`, activityID)
			require.NoError(t, err)

			require.NoError(t, tc.cancel(ctx, db))

			var state string
			require.NoError(t, db.QueryRowContext(ctx,
				`SELECT state FROM outbound_deliveries WHERE activity_id = $1`, activityID).Scan(&state))
			require.Equal(t, "cancelled", state, "setup: the expired hold is cancelled")
			var followers int
			require.NoError(t, db.QueryRowContext(ctx,
				`SELECT count(*) FROM group_followers WHERE group_did = $1`, unconfirmedGroupDID).Scan(&followers))
			assert.Zero(t, followers, "the follower never got its Accept, so it is no follower")
		})
	}
}
