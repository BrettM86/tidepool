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

// signalAt reads host's column from instances.
func signalAt(t *testing.T, db *sql.DB, column, host string) time.Time {
	t.Helper()
	var at sql.NullTime
	require.NoError(t, db.QueryRowContext(context.Background(),
		`SELECT `+column+` FROM instances WHERE host = $1`, host).Scan(&at))
	require.True(t, at.Valid, "%s is set", column)
	return at.Time
}

// Each recorded time keeps the newest it was given: a newer accepted
// delivery or nodeinfo answer replaces an older one, and an older one
// arriving late does not wind it back.
func TestHostContacts_SignalWritersKeepTheNewest(t *testing.T) {
	const host = "signals.example"
	for _, tc := range []struct {
		name, column string
		record       func(ctx context.Context, db *sql.DB, at time.Time) error
	}{
		{
			name: "delivery success", column: "last_delivery_success_at",
			record: func(ctx context.Context, db *sql.DB, at time.Time) error {
				return NewHostContacts(db).RecordDeliverySuccess(ctx, host, at)
			},
		},
		{
			name: "nodeinfo response", column: "last_nodeinfo_response_at",
			record: func(ctx context.Context, db *sql.DB, at time.Time) error {
				return NewInstances(db).RecordSoftware(ctx, host, "lemmy", "lemmy", "0.19.5", at)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := testutil.DB(t)
			testutil.Truncate(t, db, "instances")
			ctx := context.Background()
			now := time.Now().UTC().Truncate(time.Microsecond)

			require.NoError(t, tc.record(ctx, db, now.Add(-73*time.Hour)))
			require.NoError(t, tc.record(ctx, db, now.Add(-time.Hour)))
			assert.WithinDuration(t, now.Add(-time.Hour), signalAt(t, db, tc.column, host), time.Millisecond,
				"a newer signal replaces an older one")
			require.NoError(t, tc.record(ctx, db, now.Add(-80*time.Hour)))
			assert.WithinDuration(t, now.Add(-time.Hour), signalAt(t, db, tc.column, host), time.Millisecond,
				"an older signal arriving late does not wind it back")
		})
	}
}

// A delivery cancelled while a restore of its host is releasing it stays
// cancelled: the release only returns rows still held for the host. Here the
// cancel (as a vote withdrawal's CancelHeldVoteTx would write it) holds the
// row's lock when the release reaches it and commits once the release waits.
func TestHostContacts_RestoreLeavesAConcurrentlyCancelledRowCancelled(t *testing.T) {
	const (
		host       = "restoring.example"
		activityID = "https://coves.social/ap/activity/restore-race"
		inbox      = "https://restoring.example/inbox"
	)
	db := testutil.DB(t)
	testutil.Truncate(t, db, "instances", "outbound_deliveries", "outbound_activities")
	ctx := context.Background()
	_, err := db.ExecContext(ctx, `
		INSERT INTO instances (host, fanout_dropped_at, fanout_drop_reason)
		VALUES ($1, now(), 'dead')`, host)
	require.NoError(t, err)
	_, err = db.ExecContext(ctx, `
		INSERT INTO outbound_activities (activity_id, actor_did, kind, payload)
		VALUES ($1, 'did:plc:restorerace', 'Like', '{"type":"Like"}'::jsonb)`, activityID)
	require.NoError(t, err)
	_, err = db.ExecContext(ctx, `
		INSERT INTO outbound_deliveries (activity_id, target_inbox, ordering_key, state,
		                                 held_reason, held_subject, host_held_at, kill_switch_community)
		VALUES ($1, $2, 'https://coves.social/c/restoregroup ' || $2, 'held', $3, $4, now(),
		        'https://coves.social/c/restoregroup')`,
		activityID, inbox, HeldReasonHost, host)
	require.NoError(t, err)

	canceller, err := db.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = canceller.Rollback() }()
	_, err = canceller.ExecContext(ctx,
		`SELECT 1 FROM outbound_deliveries WHERE activity_id = $1 FOR UPDATE`, activityID)
	require.NoError(t, err)

	type restoreResult struct {
		restored bool
		err      error
	}
	done := make(chan restoreResult, 1)
	go func() {
		restored, err := NewHostContacts(db).Restore(ctx, host, time.Now())
		done <- restoreResult{restored, err}
	}()

	require.Eventually(t, func() bool {
		var waiting bool
		err := db.QueryRowContext(ctx, `
			SELECT EXISTS (SELECT 1 FROM pg_stat_activity
			WHERE datname = current_database() AND wait_event_type = 'Lock'
			  AND query LIKE '%outbound_deliveries%' AND query LIKE '%held_reason%')`).Scan(&waiting)
		return err == nil && waiting
	}, 10*time.Second, 10*time.Millisecond, "the release waits on the cancelling transaction's row lock")

	_, err = canceller.ExecContext(ctx, `
		UPDATE outbound_deliveries
		SET state = 'cancelled', held_reason = '', held_subject = '', last_error_class = 'vote_withdrawn'
		WHERE activity_id = $1`, activityID)
	require.NoError(t, err)
	require.NoError(t, canceller.Commit())

	select {
	case r := <-done:
		require.NoError(t, r.err)
		assert.True(t, r.restored, "the host was dropped")
	case <-time.After(10 * time.Second):
		t.Fatal("restore did not finish")
	}
	var state string
	require.NoError(t, db.QueryRowContext(ctx,
		`SELECT state FROM outbound_deliveries WHERE activity_id = $1`, activityID).Scan(&state))
	assert.Equal(t, "cancelled", state, "the withdrawn delivery is not released for sending")
}

// I4: a transaction that cancels a host-held delivery and then fans out to
// the same host never waits in a cycle with that host's Restore. The vote
// re-cast does exactly this (CancelHeldVoteTx, then EnqueueGroupAnnounce's
// ShedFanoutHostsTx): the Restore takes the host's contact lock and waits on
// the cancelled row, so the fan-out must not then wait on the contact lock.
// Before the fix Postgres aborted one side with 40P01.
func TestHostContacts_FanoutAfterACancelNeverDeadlocksWithRestore(t *testing.T) {
	const (
		host       = "cycle.example"
		activityID = "https://coves.social/ap/activity/cycle-vote"
		inbox      = "https://cycle.example/inbox"
	)
	db := testutil.DB(t)
	testutil.Truncate(t, db, "instances", "outbound_deliveries", "outbound_activities")
	ctx := context.Background()
	_, err := db.ExecContext(ctx, `
		INSERT INTO instances (host, fanout_dropped_at, fanout_drop_reason)
		VALUES ($1, now(), 'dead')`, host)
	require.NoError(t, err)
	_, err = db.ExecContext(ctx, `
		INSERT INTO outbound_activities (activity_id, actor_did, kind, payload)
		VALUES ($1, 'did:plc:cyclegroup', 'Announce', '{"type":"Announce"}'::jsonb)`, activityID)
	require.NoError(t, err)
	_, err = db.ExecContext(ctx, `
		INSERT INTO outbound_deliveries (activity_id, target_inbox, ordering_key, state,
		                                 held_reason, held_subject, host_held_at, kill_switch_community)
		VALUES ($1, $2, 'https://coves.social/c/cyclegroup ' || $2, 'held', $3, $4, now(),
		        'https://coves.social/c/cyclegroup')`,
		activityID, inbox, HeldReasonHost, host)
	require.NoError(t, err)

	fanout, err := db.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = fanout.Rollback() }()
	require.NoError(t, CancelHeldVoteTx(ctx, fanout, activityID))

	type restoreResult struct {
		restored bool
		err      error
	}
	done := make(chan restoreResult, 1)
	go func() {
		restored, err := NewHostContacts(db).Restore(ctx, host, time.Now())
		done <- restoreResult{restored, err}
	}()
	require.Eventually(t, func() bool {
		var waiting bool
		err := db.QueryRowContext(ctx, `
			SELECT EXISTS (SELECT 1 FROM pg_stat_activity
			WHERE datname = current_database() AND wait_event_type = 'Lock'
			  AND query LIKE '%outbound_deliveries%' AND query LIKE '%held_reason%')`).Scan(&waiting)
		return err == nil && waiting
	}, 10*time.Second, 10*time.Millisecond, "the restore holds the contact lock and waits on the cancelled row")

	_, err = ShedFanoutHostsTx(ctx, fanout, []string{host})
	require.NoError(t, err, "the fan-out does not wait on the restoring host's contact lock")
	require.NoError(t, fanout.Commit())

	select {
	case r := <-done:
		require.NoError(t, r.err, "the restore is not aborted")
		assert.True(t, r.restored)
	case <-time.After(10 * time.Second):
		t.Fatal("restore did not finish")
	}
	var state string
	require.NoError(t, db.QueryRowContext(ctx,
		`SELECT state FROM outbound_deliveries WHERE activity_id = $1`, activityID).Scan(&state))
	assert.Equal(t, "cancelled", state, "the replaced vote's delivery stays cancelled")
}

// HoldNewGroupDeliveriesTx holds only the rows an enqueue may still stop: a
// row a replayed enqueue finds claimed by a send in flight, or held for its
// settlement, is left to the worker, as Drop leaves it.
func TestHostContacts_HoldNewGroupDeliveriesLeavesClaimedAndSettlingRows(t *testing.T) {
	const (
		host       = "replayed.example"
		activityID = "https://coves.social/ap/activity/replayed"
		claimed    = "https://replayed.example/inbox/claimed"
		settling   = "https://replayed.example/inbox/settling"
		fresh      = "https://replayed.example/inbox/fresh"
	)
	db := testutil.DB(t)
	testutil.Truncate(t, db, "outbound_deliveries", "outbound_activities")
	ctx := context.Background()
	_, err := db.ExecContext(ctx, `
		INSERT INTO outbound_activities (activity_id, actor_did, kind, payload)
		VALUES ($1, 'did:plc:replayedgroup', 'Announce', '{"type":"Announce"}'::jsonb)`, activityID)
	require.NoError(t, err)
	for _, row := range []struct {
		inbox, claimedUntil, errorClass string
	}{
		{claimed, "now() + interval '1 minute'", "''"},
		{settling, "now() + interval '1 minute'", "'" + DeliveryHeldForSettlement + "'"},
		{fresh, "NULL", "''"},
	} {
		_, err = db.ExecContext(ctx, `
			INSERT INTO outbound_deliveries (activity_id, target_inbox, ordering_key, state, claimed_until,
			                                 last_error_class, kill_switch_community)
			VALUES ($1, $2, 'https://coves.social/c/replayedgroup ' || $2, 'pending', `+row.claimedUntil+`, `+
			row.errorClass+`, 'https://coves.social/c/replayedgroup')`, activityID, row.inbox)
		require.NoError(t, err)
	}

	tx, err := db.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	require.NoError(t, HoldNewGroupDeliveriesTx(ctx, tx, activityID,
		map[string]string{claimed: host, settling: host, fresh: host}, time.Now()))
	require.NoError(t, tx.Commit())

	for inbox, want := range map[string]string{claimed: "pending", settling: "pending", fresh: "held"} {
		var state string
		require.NoError(t, db.QueryRowContext(ctx,
			`SELECT state FROM outbound_deliveries WHERE activity_id = $1 AND target_inbox = $2`,
			activityID, inbox).Scan(&state))
		assert.Equal(t, want, state, inbox)
	}
}

// Design note D8: the enqueue never waits on a host's contact lock. A dead
// host whose lock another transaction holds (a restore or a failure being
// settled) is not decided by the enqueue: its new rows are written pending,
// and the claim holds them under the lock.
func TestHostContacts_EnqueueNeverWaitsOnALockedHost(t *testing.T) {
	const host = "locked-enqueue.example"
	db := testutil.DB(t)
	testutil.Truncate(t, db, "instances")
	ctx := context.Background()
	contacts := NewHostContacts(db)
	require.NoError(t, contacts.Drop(ctx, host, HostDropReasonDead, time.Now()))

	enqueue, err := db.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = enqueue.Rollback() }()
	stopped, err := ShedFanoutHostsTx(ctx, enqueue, []string{host})
	require.NoError(t, err)
	assert.True(t, stopped[host], "with the lock free, the enqueue finds the dead host dropped")
	require.NoError(t, enqueue.Rollback())

	other, err := db.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = other.Rollback() }()
	require.NoError(t, LockHostContactTx(ctx, other, host))

	enqueue, err = db.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = enqueue.Rollback() }()
	_, err = enqueue.ExecContext(ctx, `SET LOCAL lock_timeout = '500ms'`)
	require.NoError(t, err)
	stopped, err = ShedFanoutHostsTx(ctx, enqueue, []string{host})
	require.NoError(t, err, "the enqueue does not wait on the locked host's contact lock")
	assert.False(t, stopped[host], "the locked host's new rows are written pending, for the claim-time hold")
	require.NoError(t, enqueue.Commit())
}

// contactOf reads host's contact state.
func contactOf(t *testing.T, db *sql.DB, host string) HostContact {
	t.Helper()
	contact, found, err := NewHostContacts(db).Get(context.Background(), host)
	require.NoError(t, err)
	require.True(t, found, "host %s has an instances row", host)
	return contact
}

// failGroupDelivery claims activityID's Group delivery to host (writing
// the row on its first call) and settles one host-attributable failure of
// it at at, as the worker does.
func failGroupDelivery(t *testing.T, db *sql.DB, host, activityID string, at time.Time) GroupFailureResult {
	t.Helper()
	ctx := context.Background()
	inbox := "https://" + host + "/inbox"
	token := at.Add(time.Minute).UTC().Truncate(time.Microsecond)
	_, err := db.ExecContext(ctx, `
		INSERT INTO outbound_activities (activity_id, actor_did, kind, payload)
		VALUES ($1, 'did:plc:clockgroup', 'Announce', '{"type":"Announce"}'::jsonb)
		ON CONFLICT DO NOTHING`, activityID)
	require.NoError(t, err)
	_, err = db.ExecContext(ctx, `
		INSERT INTO outbound_deliveries (activity_id, target_inbox, ordering_key, state, claimed_until,
		                                 kill_switch_community)
		VALUES ($1, $2, 'https://coves.social/c/clockgroup ' || $2, 'pending', $3, 'https://coves.social/c/clockgroup')
		ON CONFLICT (activity_id, target_inbox) DO UPDATE SET claimed_until = EXCLUDED.claimed_until`,
		activityID, inbox, token)
	require.NoError(t, err)
	result, err := SettleGroupFailure(ctx, db, GroupFailureInput{
		ActivityID: activityID, TargetInbox: inbox, Host: host, ClaimToken: token,
		Failure: GroupFailureHost, ErrorClass: "http_5xx", StatusCode: 503,
		NextAttempt: at.Add(time.Hour), Now: at, MaxAttempts: 8,
	})
	require.NoError(t, err)
	require.True(t, result.Applied, "the claimed row is written")
	return result
}

// Design note D2: the host's delivery outage clock. The first failure after
// the last accepted delivery starts it; a later failure keeps its start and
// adds the time since the previous failure, at most HostOutageMaxGap; an
// accepted delivery ends it, even one within a minute of the previous
// accept; and the next failure starts a new one.
func TestHostContacts_DeliveryOutageClock(t *testing.T) {
	const (
		host       = "outage-clock.example"
		activityID = "https://coves.social/ap/activity/outage-clock"
	)
	db := testutil.DB(t)
	testutil.Truncate(t, db, "instances", "outbound_deliveries", "outbound_activities")
	ctx := context.Background()
	contacts := NewHostContacts(db)
	t0 := time.Now().UTC().Truncate(time.Microsecond).Add(-24 * time.Hour)
	at := func(d time.Duration) *time.Time { v := t0.Add(d); return &v }
	clock := func() HostContact {
		contact := contactOf(t, db, host)
		return HostContact{FirstFailureAt: contact.FirstFailureAt, LastFailureAt: contact.LastFailureAt,
			OutageElapsed: contact.OutageElapsed}
	}

	require.NoError(t, contacts.RecordDeliverySuccess(ctx, host, t0))
	failGroupDelivery(t, db, host, activityID, *at(10 * time.Second))
	assert.Equal(t, HostContact{FirstFailureAt: at(10 * time.Second), LastFailureAt: at(10 * time.Second)}, clock(),
		"the first failure after an accept starts an outage")
	require.NoError(t, contacts.RecordDeliverySuccess(ctx, host, *at(20 * time.Second)))
	assert.Equal(t, HostContact{}, clock(), "an accept within a minute of the last one still ends the outage")

	failGroupDelivery(t, db, host, activityID, *at(time.Hour))
	failGroupDelivery(t, db, host, activityID, *at(90 * time.Minute))
	assert.Equal(t, HostContact{FirstFailureAt: at(time.Hour), LastFailureAt: at(90 * time.Minute),
		OutageElapsed: 30 * time.Minute}, clock(), "a later failure keeps the start and adds the time since the last")
	failGroupDelivery(t, db, host, activityID, *at(10 * time.Hour))
	assert.Equal(t, HostContact{FirstFailureAt: at(time.Hour), LastFailureAt: at(10 * time.Hour),
		OutageElapsed: 30*time.Minute + HostOutageMaxGap}, clock(), "a long gap between failures adds at most 2h")

	require.NoError(t, contacts.RecordDeliverySuccess(ctx, host, *at(11 * time.Hour)))
	assert.Equal(t, HostContact{}, clock(), "an accepted delivery ends the outage")
	failGroupDelivery(t, db, host, activityID, *at(12 * time.Hour))
	assert.Equal(t, HostContact{FirstFailureAt: at(12 * time.Hour), LastFailureAt: at(12 * time.Hour)}, clock(),
		"the next failure starts a new outage at its own time")
}

// Design note D7: an accepted delivery to a host dropped dead restores it as
// Restore does: the drop is cleared and its held deliveries go back to the
// queue.
func TestHostContacts_AcceptedDeliveryRestoresADroppedHost(t *testing.T) {
	for _, reason := range []string{HostDropReasonDead} {
		t.Run(reason, func(t *testing.T) {
			host := reason + ".accepted-restore.example"
			activityID := "https://coves.social/ap/activity/accepted-restore-" + reason
			inbox := "https://" + host + "/inbox"
			db := testutil.DB(t)
			testutil.Truncate(t, db, "instances", "outbound_deliveries", "outbound_activities")
			ctx := context.Background()
			contacts := NewHostContacts(db)
			now := time.Now().UTC().Truncate(time.Microsecond)
			_, err := db.ExecContext(ctx, `
				INSERT INTO outbound_activities (activity_id, actor_did, kind, payload)
				VALUES ($1, 'did:plc:acceptedrestore', 'Like', '{"type":"Like"}'::jsonb)`, activityID)
			require.NoError(t, err)
			_, err = db.ExecContext(ctx, `
				INSERT INTO outbound_deliveries (activity_id, target_inbox, ordering_key, state, kill_switch_community)
				VALUES ($1, $2, 'https://coves.social/c/acceptedrestore ' || $2, 'pending',
				        'https://coves.social/c/acceptedrestore')`, activityID, inbox)
			require.NoError(t, err)
			require.NoError(t, contacts.Drop(ctx, host, reason, now.Add(-time.Hour)))
			var state string
			require.NoError(t, db.QueryRowContext(ctx,
				`SELECT state FROM outbound_deliveries WHERE activity_id = $1`, activityID).Scan(&state))
			require.Equal(t, "held", state, "setup: the drop holds the host's delivery")

			require.NoError(t, contacts.RecordDeliverySuccess(ctx, host, now))
			contact := contactOf(t, db, host)
			assert.Nil(t, contact.DroppedAt, "an accepted delivery restores the host")
			assert.Empty(t, contact.DropReason)
			var heldReason string
			require.NoError(t, db.QueryRowContext(ctx,
				`SELECT state, held_reason FROM outbound_deliveries WHERE activity_id = $1`, activityID).
				Scan(&state, &heldReason))
			assert.Equal(t, "pending", state, "the held delivery goes back to the queue")
			assert.Empty(t, heldReason)
		})
	}
}

// Design notes D5, D7: an accepted delivery restores only a host dropped
// dead. A host dropped `gone` (its shared inbox answered 410) stays
// dropped, and so does a dead host an operator blocked: its held delivery
// stays held, and a verified inbound delivery from it does not ask for a
// restore either.
func TestHostContacts_AcceptedDeliveryKeepsAGoneOrBlockedHostDropped(t *testing.T) {
	for _, tc := range []struct {
		name, reason string
		blocked      bool
	}{
		{name: "gone", reason: HostDropReasonGone},
		{name: "blocked", reason: HostDropReasonDead, blocked: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			host := tc.name + ".accepted-keeps-drop.example"
			activityID := "https://coves.social/ap/activity/accepted-keeps-drop-" + tc.name
			inbox := "https://" + host + "/inbox"
			db := testutil.DB(t)
			testutil.Truncate(t, db, "instances", "outbound_deliveries", "outbound_activities", "blocked_hosts")
			ctx := context.Background()
			contacts := NewHostContacts(db)
			now := time.Now().UTC().Truncate(time.Microsecond)
			_, err := db.ExecContext(ctx, `
				INSERT INTO outbound_activities (activity_id, actor_did, kind, payload)
				VALUES ($1, 'did:plc:acceptedkeepsdrop', 'Like', '{"type":"Like"}'::jsonb)`, activityID)
			require.NoError(t, err)
			_, err = db.ExecContext(ctx, `
				INSERT INTO outbound_deliveries (activity_id, target_inbox, ordering_key, state, kill_switch_community)
				VALUES ($1, $2, 'https://coves.social/c/acceptedkeepsdrop ' || $2, 'pending',
				        'https://coves.social/c/acceptedkeepsdrop')`, activityID, inbox)
			require.NoError(t, err)
			require.NoError(t, contacts.Drop(ctx, host, tc.reason, now.Add(-time.Hour)))
			if tc.blocked {
				_, err = db.ExecContext(ctx, `
					INSERT INTO blocked_hosts (host, reason, created_by) VALUES ($1, 'test', 'test')`, host)
				require.NoError(t, err)
			}

			dropped, err := contacts.RecordVerifiedInbound(ctx, host, now)
			require.NoError(t, err)
			assert.False(t, dropped, "a verified inbound delivery does not ask for a restore")
			require.NoError(t, contacts.RecordDeliverySuccess(ctx, host, now))
			restored, err := contacts.Restore(ctx, host, now)
			require.NoError(t, err)
			assert.False(t, restored, "Restore leaves the host dropped")
			contact := contactOf(t, db, host)
			assert.NotNil(t, contact.DroppedAt, "an accepted delivery does not restore the host")
			assert.Equal(t, tc.reason, contact.DropReason)
			var state string
			require.NoError(t, db.QueryRowContext(ctx,
				`SELECT state FROM outbound_deliveries WHERE activity_id = $1`, activityID).Scan(&state))
			assert.Equal(t, "held", state, "the held delivery stays held")
		})
	}
}

// Review r17 I1: an accepted delivery ends a dead host's outage, but its
// restore (the second transaction) does not run: here it waits on a held
// row's lock past the caller's deadline. A probe's Restore then releases the
// held rows after the outage has ended, so it clears their hold clock. When
// the host fails again weeks later, a released row is held from the new
// outage and is not cancelled before it has been held 30 days in it.
func TestHostContacts_RestoreAfterAnAcceptedOutageEndClearsTheHoldClock(t *testing.T) {
	const (
		host       = "accepted-then-probed.example"
		activityID = "https://coves.social/ap/activity/accept-then-probe"
		inbox      = "https://accepted-then-probed.example/inbox"
	)
	db := testutil.DB(t)
	testutil.Truncate(t, db, "instances", "outbound_deliveries", "outbound_activities")
	ctx := context.Background()
	contacts := NewHostContacts(db)
	heldAt := time.Now().UTC().Add(-60 * 24 * time.Hour).Truncate(time.Microsecond)

	// Outage 1: the host is dead and the row is held on it since heldAt.
	_, err := db.ExecContext(ctx, `
		INSERT INTO instances (host, delivery_failing_since, delivery_last_failure_at, delivery_outage_elapsed,
		                       fanout_dropped_at, fanout_drop_reason)
		VALUES ($1, $2, $3, make_interval(secs => $4), $3, 'dead')`,
		host, heldAt.Add(-HostDeadAfter), heldAt, HostDeadAfter.Seconds())
	require.NoError(t, err)
	_, err = db.ExecContext(ctx, `
		INSERT INTO outbound_activities (activity_id, actor_did, kind, payload)
		VALUES ($1, 'did:plc:acceptthenprobe', 'Like', '{"type":"Like"}'::jsonb)`, activityID)
	require.NoError(t, err)
	_, err = db.ExecContext(ctx, `
		INSERT INTO outbound_deliveries (activity_id, target_inbox, ordering_key, state,
		                                 held_reason, held_subject, host_held_at, kill_switch_community)
		VALUES ($1, $2, 'https://coves.social/c/acceptgroup ' || $2, 'held', $3, $4, $5,
		        'https://coves.social/c/acceptgroup')`,
		activityID, inbox, HeldReasonHost, host, heldAt)
	require.NoError(t, err)

	// An accept ends the outage. Its clocks commit; its restore waits on the
	// held row's lock past the deadline and fails.
	blocker, err := db.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = blocker.Rollback() }()
	_, err = blocker.ExecContext(ctx, `SELECT 1 FROM outbound_deliveries WHERE activity_id = $1 FOR UPDATE`, activityID)
	require.NoError(t, err)
	acceptedAt := heldAt.Add(5 * 24 * time.Hour)
	deadline, cancel := context.WithTimeout(ctx, 2*time.Second)
	err = contacts.RecordDeliverySuccess(deadline, host, acceptedAt)
	cancel()
	require.Error(t, err, "the restore after the accept does not finish")
	require.NoError(t, blocker.Rollback())
	contact, found, err := contacts.Get(ctx, host)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, HostDropReasonDead, contact.DropReason, "the restore did not run: the host is still dropped")
	var failingSince sql.NullTime
	require.NoError(t, db.QueryRowContext(ctx,
		`SELECT delivery_failing_since FROM instances WHERE host = $1`, host).Scan(&failingSince))
	require.False(t, failingSince.Valid, "the accept's clocks committed: the outage is over")

	// A probe restores the host after the accept.
	restored, err := contacts.Restore(ctx, host, acceptedAt.Add(time.Hour))
	require.NoError(t, err)
	require.True(t, restored)
	var rowHeldAt sql.NullTime
	require.NoError(t, db.QueryRowContext(ctx,
		`SELECT host_held_at FROM outbound_deliveries WHERE activity_id = $1`, activityID).Scan(&rowHeldAt))
	assert.False(t, rowHeldAt.Valid, "the restore after the outage ended clears the hold clock")

	// Outage 2, weeks later: the host fails and is dropped again.
	outage2 := acceptedAt.Add(40 * 24 * time.Hour)
	_, err = db.ExecContext(ctx, `
		UPDATE instances SET delivery_failing_since = $2, delivery_last_failure_at = $2 WHERE host = $1`,
		host, outage2)
	require.NoError(t, err)
	require.NoError(t, contacts.Drop(ctx, host, HostDropReasonDead, outage2))
	require.NoError(t, db.QueryRowContext(ctx,
		`SELECT host_held_at FROM outbound_deliveries WHERE activity_id = $1`, activityID).Scan(&rowHeldAt))
	require.True(t, rowHeldAt.Valid, "the row is held again")
	assert.WithinDuration(t, outage2, rowHeldAt.Time, time.Millisecond, "the row is held from outage 2")

	require.NoError(t, contacts.RecordProbe(ctx, host, outage2.Add(time.Hour), false))
	n, err := contacts.CancelExpiredHeld(ctx, outage2.Add(2*time.Hour))
	require.NoError(t, err)
	assert.Zero(t, n, "held hours ago in outage 2: nothing is cancelled")

	// Held 30 days in outage 2 and confirmed dead after that: cancelled.
	window := outage2.Add(HostDropHoldWindow)
	require.NoError(t, contacts.RecordProbe(ctx, host, window, false))
	n, err = contacts.CancelExpiredHeld(ctx, window)
	require.NoError(t, err)
	assert.Equal(t, int64(1), n, "held 30 days in outage 2 and a failed probe after that: cancelled")
}

// Review r18 I1: an accepted delivery ends a dead host's outage, but its
// restore does not run (it waits on a held row's lock past the deadline),
// so the held rows keep the ended outage's hold clock. A failure, or a
// failed probe, right after the accept does not cancel them: the window
// runs from the later of the row's hold and the host's last accept.
func TestHostContacts_HeldRowsSurviveAFailureAfterAnAcceptWhoseRestoreFailed(t *testing.T) {
	for _, failure := range []string{"delivery failure", "failed probe"} {
		t.Run(failure, func(t *testing.T) {
			const (
				host       = "accepted-then-failed.example"
				activityID = "https://coves.social/ap/activity/accept-then-fail"
				inbox      = "https://accepted-then-failed.example/inbox"
			)
			db := testutil.DB(t)
			testutil.Truncate(t, db, "instances", "outbound_deliveries", "outbound_activities")
			ctx := context.Background()
			contacts := NewHostContacts(db)
			heldAt := time.Now().UTC().Add(-60 * 24 * time.Hour).Truncate(time.Microsecond)

			// Outage 1: dead more than 30 days, the row held since heldAt.
			_, err := db.ExecContext(ctx, `
				INSERT INTO instances (host, delivery_failing_since, delivery_last_failure_at, delivery_outage_elapsed,
				                       fanout_dropped_at, fanout_drop_reason)
				VALUES ($1, $2, $3, make_interval(secs => $4), $3, 'dead')`,
				host, heldAt.Add(-HostDeadAfter), heldAt, HostDeadAfter.Seconds())
			require.NoError(t, err)
			_, err = db.ExecContext(ctx, `
				INSERT INTO outbound_activities (activity_id, actor_did, kind, payload)
				VALUES ($1, 'did:plc:acceptthenfail', 'Like', '{"type":"Like"}'::jsonb)`, activityID)
			require.NoError(t, err)
			_, err = db.ExecContext(ctx, `
				INSERT INTO outbound_deliveries (activity_id, target_inbox, ordering_key, state,
				                                 held_reason, held_subject, host_held_at, kill_switch_community)
				VALUES ($1, $2, 'https://coves.social/c/failgroup ' || $2, 'held', $3, $4, $5,
				        'https://coves.social/c/failgroup')`,
				activityID, inbox, HeldReasonHost, host, heldAt)
			require.NoError(t, err)

			// The accept's clocks commit; its restore fails.
			blocker, err := db.BeginTx(ctx, nil)
			require.NoError(t, err)
			defer func() { _ = blocker.Rollback() }()
			_, err = blocker.ExecContext(ctx,
				`SELECT 1 FROM outbound_deliveries WHERE activity_id = $1 FOR UPDATE`, activityID)
			require.NoError(t, err)
			acceptedAt := heldAt.Add(40 * 24 * time.Hour)
			deadline, cancel := context.WithTimeout(ctx, 2*time.Second)
			err = contacts.RecordDeliverySuccess(deadline, host, acceptedAt)
			cancel()
			require.Error(t, err, "the restore after the accept does not finish")
			require.NoError(t, blocker.Rollback())

			// One failure right after the accept.
			failedAt := acceptedAt.Add(time.Minute)
			if failure == "delivery failure" {
				_, err = db.ExecContext(ctx, `
					UPDATE instances SET delivery_failing_since = $2, delivery_last_failure_at = $2 WHERE host = $1`,
					host, failedAt)
				require.NoError(t, err)
			} else {
				require.NoError(t, contacts.RecordProbe(ctx, host, failedAt, false))
			}
			n, err := contacts.CancelExpiredHeld(ctx, acceptedAt.Add(time.Hour))
			require.NoError(t, err)
			assert.Zero(t, n, "an accept came after the hold: the row is not cancelled")

			// 30 days after the accept, a failure after that confirms the
			// host dead: the row is cancelled.
			window := acceptedAt.Add(HostDropHoldWindow)
			require.NoError(t, contacts.RecordProbe(ctx, host, window, false))
			n, err = contacts.CancelExpiredHeld(ctx, window)
			require.NoError(t, err)
			assert.Equal(t, int64(1), n, "held 30 days after the accept and confirmed dead after that: cancelled")
		})
	}
}

// Review r17 S2: an accepted delivery that ends the outage clears the hold
// clock of the host's pending rows whose inbox is on an IPv6 literal too.
// fanout_inbox_host does not parse a bracketed host, but the worker names
// the host as url.Hostname does, and a probe restore releases such a row
// with its clock, so the accept's clear must find it.
func TestHostContacts_AcceptClearsTheHoldClockOfAnIPv6LiteralInbox(t *testing.T) {
	const (
		host       = "2001:db8::1"
		activityID = "https://coves.social/ap/activity/ipv6-inbox"
		inbox      = "https://[2001:DB8::1]:8443/inbox"
	)
	db := testutil.DB(t)
	testutil.Truncate(t, db, "instances", "outbound_deliveries", "outbound_activities")
	ctx := context.Background()
	heldAt := time.Now().UTC().Add(-10 * 24 * time.Hour).Truncate(time.Microsecond)

	// In outage, already restored by a probe: the row is pending with its
	// hold clock.
	_, err := db.ExecContext(ctx, `
		INSERT INTO instances (host, delivery_failing_since, delivery_last_failure_at, delivery_outage_elapsed)
		VALUES ($1, $2, $3, make_interval(secs => $4))`,
		host, heldAt.Add(-HostDeadAfter), heldAt, HostDeadAfter.Seconds())
	require.NoError(t, err)
	_, err = db.ExecContext(ctx, `
		INSERT INTO outbound_activities (activity_id, actor_did, kind, payload)
		VALUES ($1, 'did:plc:ipv6inbox', 'Like', '{"type":"Like"}'::jsonb)`, activityID)
	require.NoError(t, err)
	_, err = db.ExecContext(ctx, `
		INSERT INTO outbound_deliveries (activity_id, target_inbox, ordering_key, state, host_held_at,
		                                 kill_switch_community)
		VALUES ($1, $2, 'https://coves.social/c/ipv6group ' || $2, 'pending', $3, 'https://coves.social/c/ipv6group')`,
		activityID, inbox, heldAt)
	require.NoError(t, err)

	require.NoError(t, NewHostContacts(db).RecordDeliverySuccess(ctx, host, heldAt.Add(24*time.Hour)))
	var rowHeldAt sql.NullTime
	require.NoError(t, db.QueryRowContext(ctx,
		`SELECT host_held_at FROM outbound_deliveries WHERE activity_id = $1`, activityID).Scan(&rowHeldAt))
	assert.False(t, rowHeldAt.Valid, "the accept that ended the outage cleared the IPv6-literal row's hold clock")
}
