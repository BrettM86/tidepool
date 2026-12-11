package store

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/testutil"
)

const (
	subscriptionTestGroupDID = "did:plc:subscriptiongroup000000001"
	subscriptionTestURI      = "at://" + testDID + "/social.coves.community.subscription/3kaaaaaaaaaa2"
)

// waitForLockWaiter blocks until a session on db's database waits on a lock,
// failing the test after a few seconds.
func waitForLockWaiter(t *testing.T, db *sql.DB) {
	t.Helper()
	require.Eventually(t, func() bool {
		var waiting int
		err := db.QueryRowContext(context.Background(), `
			SELECT count(*) FROM pg_stat_activity
			WHERE datname = current_database() AND wait_event_type = 'Lock'`).Scan(&waiting)
		return err == nil && waiting > 0
	}, 5*time.Second, 10*time.Millisecond, "the ending statement waits on the subscribe's row lock")
}

// Every way a follow ends must see a subscribe committing meanwhile: the
// subscribe holds the follower row's lock and has set its record URI when the
// follow is ended; once the subscribe commits, the ending marks the row
// removing (so the record is deleted) instead of missing the row.
func TestEndingAFollowSeesAnInFlightSubscribe(t *testing.T) {
	ends := []struct {
		name string
		end  func(ctx context.Context, db *sql.DB) (bool, error)
	}{
		{"Delete", func(ctx context.Context, db *sql.DB) (bool, error) {
			return NewGroupFollowers(db).Delete(ctx, subscriptionTestGroupDID, testAPActorID)
		}},
		{"DeleteFollowerEverywhere", func(ctx context.Context, db *sql.DB) (bool, error) {
			n, err := NewGroupFollowers(db).DeleteFollowerEverywhere(ctx, testAPActorID)
			return n > 0, err
		}},
		{"DeleteUnconfirmedTx", func(ctx context.Context, db *sql.DB) (bool, error) {
			tx, err := db.BeginTx(ctx, nil)
			if err != nil {
				return false, err
			}
			defer func() { _ = tx.Rollback() }()
			removed, err := NewGroupFollowers(db).DeleteUnconfirmedTx(ctx, tx, subscriptionTestGroupDID, testAPActorID)
			if err != nil {
				return false, err
			}
			return removed, tx.Commit()
		}},
		{"BlockedHosts.Add", func(ctx context.Context, db *sql.DB) (bool, error) {
			n, err := NewBlockedHosts(db).Add(ctx, BlockedHost{Host: testInstance, Reason: "test", CreatedBy: "test"})
			return n > 0, err
		}},
		{"SetConsentState nobridge", func(ctx context.Context, db *sql.DB) (bool, error) {
			return true, NewBridgedActors(db).SetConsentState(ctx, testAPActorID, ConsentStateNoBridge)
		}},
		{"SetConsentState deleted", func(ctx context.Context, db *sql.DB) (bool, error) {
			return true, NewBridgedActors(db).SetConsentState(ctx, testAPActorID, ConsentStateDeleted)
		}},
	}
	for _, end := range ends {
		t.Run(end.name, func(t *testing.T) {
			db := testDB(t)
			testutil.Truncate(t, db, "group_followers", "blocked_hosts", "outbound_deliveries", "outbound_activities")
			ctx := context.Background()
			_, err := NewBridgedActors(db).UpsertActor(ctx, testActor())
			require.NoError(t, err)
			require.NoError(t, NewGroupFollowers(db).Upsert(ctx, GroupFollower{
				GroupDID: subscriptionTestGroupDID, FollowerActorID: testAPActorID,
				FollowerInbox: "https://lemmy.world/inbox", State: GroupFollowerAccepted,
			}))

			subscribe, err := db.BeginTx(ctx, nil)
			require.NoError(t, err)
			defer func() { _ = subscribe.Rollback() }()
			require.NoError(t, NewGroupFollowerSubscriptions(db).MarkSubscribedTx(ctx, subscribe,
				subscriptionTestGroupDID, testAPActorID, testDID, subscriptionTestURI))

			type outcome struct {
				removed bool
				err     error
			}
			done := make(chan outcome, 1)
			go func() {
				removed, err := end.end(ctx, db)
				done <- outcome{removed, err}
			}()
			waitForLockWaiter(t, db)
			require.NoError(t, subscribe.Commit())

			var got outcome
			select {
			case got = <-done:
			case <-time.After(10 * time.Second):
				t.Fatal("the ending did not finish after the subscribe committed")
			}
			require.NoError(t, got.err)
			assert.True(t, got.removed, "the follow is reported ended")
			sub, err := NewGroupFollowerSubscriptions(db).Get(ctx, subscriptionTestGroupDID, testAPActorID)
			require.NoError(t, err, "the row stays until its record is deleted")
			assert.Equal(t, SubscriptionRemoving, sub.State, "the subscribed row is marked removing")
			assert.Equal(t, subscriptionTestURI, sub.URI, "the record URI is kept for its deletion")
		})
	}
}

// A host block locks the host's follower rows in (Group, follower) order, the
// order every other follow ending locks them in, so it cannot deadlock with
// one: while another transaction holds the first row, the block waits on it
// holding nothing, and that transaction can still take the second row.
func TestHostBlockLocksFollowerRowsInKeyOrder(t *testing.T) {
	db := testDB(t)
	testutil.Truncate(t, db, "group_followers", "blocked_hosts", "outbound_deliveries", "outbound_activities")
	ctx := context.Background()
	const firstGroup, secondGroup = "did:plc:subscriptiongroup000000001", "did:plc:subscriptiongroup000000002"
	// Inserted second-key first, so an unordered scan meets the second row first.
	for _, group := range []string{secondGroup, firstGroup} {
		require.NoError(t, NewGroupFollowers(db).Upsert(ctx, GroupFollower{
			GroupDID: group, FollowerActorID: testAPActorID,
			FollowerInbox: "https://lemmy.world/inbox", State: GroupFollowerAccepted,
		}))
	}

	other, err := db.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = other.Rollback() }()
	_, err = other.ExecContext(ctx, `SELECT 1 FROM group_followers WHERE group_did = $1 FOR UPDATE`, firstGroup)
	require.NoError(t, err)

	done := make(chan error, 1)
	go func() {
		_, err := NewBlockedHosts(db).Add(ctx, BlockedHost{Host: testInstance, Reason: "test", CreatedBy: "test"})
		done <- err
	}()
	waitForLockWaiter(t, db)

	_, err = other.ExecContext(ctx, `SET LOCAL lock_timeout = '2s'`)
	require.NoError(t, err)
	_, err = other.ExecContext(ctx, `SELECT 1 FROM group_followers WHERE group_did = $1 FOR UPDATE`, secondGroup)
	require.NoError(t, err, "the block holds no follower row while it waits for the first one")
	require.NoError(t, other.Commit())
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("the block did not finish")
	}
}
