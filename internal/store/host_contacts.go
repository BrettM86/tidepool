package store

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/lib/pq"

	"tidepool/internal/errors"
)

// Follower host delivery state and fan-out shedding ("Group delivery
// retry, outage and settle" and "Dead-follower shedding" in docs/PROTOCOL.md). The state lives
// on the host's instances row (migration 104); the transitions are
// NextGroupState and HostAfterAccept.
const (
	// CancelClassHostDroppedStale labels a Group delivery of a kind that is
	// not owed, held on its dropped host more than HostDropHoldWindow and
	// confirmed still dead after that, cancelled by the sweep
	// (CancelExpiredHeld).
	CancelClassHostDroppedStale = "host_dropped_stale"
	// HeldReasonHost holds a Group delivery to a dropped host until the host
	// is restored; the subject is the host.
	HeldReasonHost = "host"
	// HostDropReasonDead: the host's Group delivery outage accumulated
	// HostDeadAfter. A Restore (an accepted delivery, a verified inbound
	// activity, or a successful probe) ends the drop.
	HostDropReasonDead = "dead"
	// HostDropReasonGone: a Group delivery to the host's shared inbox was
	// answered 410. Nothing restores it.
	HostDropReasonGone = "gone"
	// HostDropHoldWindow is how long a delivery held on a dropped host is
	// kept, counted from when it first went into hold during the host's
	// outage (host_held_at). Past it, once a delivery failure or a failed
	// probe after that point confirms the host still dead, the delivery is
	// cancelled, unless it is of an owed kind (expiringHeld), which stays
	// held until the host's Restore.
	HostDropHoldWindow = 30 * 24 * time.Hour
	// HostProbeMonth is the probe interval a dead host settles at
	// (HostProbeOffset).
	HostProbeMonth = 30 * 24 * time.Hour
)

// hostProbeFirstOffsets are the first probes of a dead host, after its drop.
var hostProbeFirstOffsets = []time.Duration{72 * time.Hour, 7 * 24 * time.Hour, 14 * 24 * time.Hour}

// HostProbeOffset is when, after its drop, a dead host's probe number step
// (from 0) is due: 72 hours, 1 week, 2 weeks, then 1 month, 2 months and
// every month after (owner decision 2026-12-08: maintenance downtime is
// expected, and a dead host never needs a manual re-enable).
func HostProbeOffset(step int) time.Duration {
	if step < len(hostProbeFirstOffsets) {
		return hostProbeFirstOffsets[max(step, 0)]
	}
	return time.Duration(step-len(hostProbeFirstOffsets)+1) * HostProbeMonth
}

// nextHostProbeStep is the step after a failed probe at at of a host
// dropped at dropped: the first step after step whose time is still ahead,
// so a probe late by a stop is not followed by every step it missed.
func nextHostProbeStep(step int, dropped, at time.Time) int {
	step++
	for !dropped.Add(HostProbeOffset(step)).After(at) {
		step++
	}
	return step
}

// hostContactLockKey is the per-host advisory lock every transition of a
// host's delivery state takes first, so each reads the state the previous
// one wrote. See the lock order in outbound_takedowns.go.
const hostContactLockKey = `hashtext('tidepool:host_contact:' || $1)`

// HostContact is a follower host's delivery state as stored.
type HostContact struct {
	Host string
	// LastDeliveryAt is the host's last accepted delivery; LastNodeinfoAt
	// its last nodeinfo answer, which decides nothing; ProbeFailedAt its
	// last failed probe, which only confirms a dead host still dead for the
	// hold expiry.
	LastDeliveryAt, LastNodeinfoAt, ProbeFailedAt *time.Time
	// FirstFailureAt and LastFailureAt bound the host's current outage
	// (HostDeliveryState), OutageElapsed the failing time it accumulated.
	FirstFailureAt, LastFailureAt *time.Time
	OutageElapsed                 time.Duration
	DroppedAt                     *time.Time
	DropReason                    string
}

// HostContacts records Group delivery outcomes per follower host and runs
// the dead-host sweep, probe and restore.
type HostContacts interface {
	// Get returns host's delivery state; found is false when the host has
	// no instances row.
	Get(ctx context.Context, host string) (HostContact, bool, error)
	// RecordDeliverySuccess records a delivery to host accepted at at, a
	// Group's or any other (HostAfterAccept): it ends the host's outage and
	// clears the hold clock of the host's pending rows, committed on its
	// own, then restores the host when it is dropped dead and not blocked.
	// A restore that fails leaves the accept recorded; the probe, or the
	// next accept, restores the host. A host dropped gone stays dropped.
	RecordDeliverySuccess(ctx context.Context, host string, at time.Time) error
	// RecordVerifiedInbound reports whether host, from which a
	// signature-verified inbound activity arrived, is dropped dead and not
	// blocked: the caller restores it (Restore) off the inbound request. It
	// records nothing: inbound activity moves no delivery clock.
	RecordVerifiedInbound(ctx context.Context, host string, at time.Time) (dropped bool, err error)
	// Drop drops host for reason (HostDropReasonDead or HostDropReasonGone)
	// from at, as the state machine does: its pending unclaimed Group
	// deliveries are held. Its outage clocks are not touched.
	Drop(ctx context.Context, host, reason string, at time.Time) error
	// Restore makes host eligible again (a probe answer, a verified inbound
	// activity): a dead drop is cleared, and every delivery held on host
	// goes back to the queue at its own seq, due at at, however long it was
	// held. The host's outage clocks and each row's hold clock
	// (host_held_at) are kept, so a host that still fails is dead again at
	// its next failure and its rows are re-held from their first hold. When
	// an accept recorded since the drop has already ended the outage, the
	// released rows' hold clocks are cleared instead. A host dropped gone,
	// or blocked, is left as it is. It reports whether a drop was cleared.
	Restore(ctx context.Context, host string, at time.Time) (bool, error)
	// DueForProbe lists the dead, unblocked hosts with held deliveries whose
	// next probe (HostProbeOffset of its step, after the drop) is due at
	// now, at most hostProbeBatch, the longest due first.
	DueForProbe(ctx context.Context, now time.Time) ([]string, error)
	// RecordProbe records a nodeinfo probe of host at at, and, when it was
	// not answered, the probe failure that confirms a dead host still dead
	// (CancelExpiredHeld) and the step of the host's next probe.
	RecordProbe(ctx context.Context, host string, at time.Time, answered bool) error
	// HoldPendingOnDroppedHosts holds, from at, the pending unclaimed Group
	// deliveries to dropped hosts (an enqueue that could not take the
	// host's lock writes them pending), and returns how many it held.
	HoldPendingOnDroppedHosts(ctx context.Context, at time.Time) (int64, error)
	// CancelExpiredHeld cancels CancelClassHostDroppedStale every delivery
	// held on its host (HeldReasonHost) since more than HostDropHoldWindow
	// before at whose host is confirmed still dead after that point: a
	// delivery failure or a failed probe recorded at or after host_held_at
	// (or the host's last accepted delivery, when later) +
	// HostDropHoldWindow, or a drop nothing restores (gone, or blocked).
	// Time with no attempt, an emergency stop among it, never confirms. The
	// owed kinds (expiringHeld) stay held, the deliveries to skipHosts (the
	// hosts the calling pass restored) are left alone, and the follow of
	// each cancelled Accept's follower the peer never saw accepted ends
	// (DeleteUnconfirmedTx). It returns how many it cancelled.
	CancelExpiredHeld(ctx context.Context, at time.Time, skipHosts ...string) (int64, error)
	// DeliveryHealth counts hosts in an outage, dead and gone hosts, and
	// held deliveries by held reason.
	DeliveryHealth(ctx context.Context) (DeliveryHealth, error)
}

// DeliveryHealth is the gauges of the Group delivery state machine.
type DeliveryHealth struct {
	HostsInOutage, HostsDead, HostsGone int64
	HeldByReason                        map[string]int64
}

type hostContacts struct{ db *sql.DB }

// NewHostContacts returns the Postgres-backed HostContacts.
func NewHostContacts(db *sql.DB) HostContacts { return &hostContacts{db: db} }

func (s *hostContacts) Get(ctx context.Context, host string) (HostContact, bool, error) {
	contact := HostContact{Host: host}
	var accepted, nodeinfo, probeFailed, first, last, dropped sql.NullTime
	var elapsed float64
	err := s.db.QueryRowContext(ctx, `
		SELECT last_delivery_success_at, last_nodeinfo_response_at, fanout_probe_failed_at, delivery_failing_since,
		       delivery_last_failure_at, EXTRACT(EPOCH FROM delivery_outage_elapsed)::float8,
		       fanout_dropped_at, COALESCE(fanout_drop_reason, '')
		FROM instances WHERE host = $1`, host).
		Scan(&accepted, &nodeinfo, &probeFailed, &first, &last, &elapsed, &dropped, &contact.DropReason)
	if err == sql.ErrNoRows {
		return HostContact{}, false, nil
	}
	if err != nil {
		return HostContact{}, false, fmt.Errorf("get host contact %q: %w", host, err)
	}
	contact.LastDeliveryAt = timePtr(accepted)
	contact.LastNodeinfoAt = timePtr(nodeinfo)
	contact.ProbeFailedAt = timePtr(probeFailed)
	contact.FirstFailureAt = timePtr(first)
	contact.LastFailureAt = timePtr(last)
	contact.OutageElapsed = time.Duration(elapsed * float64(time.Second))
	contact.DroppedAt = timePtr(dropped)
	return contact, true, nil
}

func checkContactArgs(host string, at time.Time) error {
	switch {
	case host == "":
		return errors.NewValidationError("host", "must not be empty")
	case at.IsZero():
		return errors.NewValidationError("at", "must be set")
	}
	return nil
}

// LockHostContactTx takes host's contact lock for the rest of tx.
func LockHostContactTx(ctx context.Context, tx *sql.Tx, host string) error {
	if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(`+hostContactLockKey+`)`, host); err != nil {
		return fmt.Errorf("lock host contact %q: %w", host, err)
	}
	return nil
}

// inHostTx runs fn in a transaction holding host's contact lock, taken
// first. fn reports whether the transaction is to commit.
func inHostTx(ctx context.Context, db *sql.DB, host, what string, fn func(tx *sql.Tx) (bool, error)) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("%s %q: begin: %w", what, host, err)
	}
	defer func() { _ = tx.Rollback() }()
	if err := LockHostContactTx(ctx, tx, host); err != nil {
		return err
	}
	commit, err := fn(tx)
	if err != nil {
		return fmt.Errorf("%s %q: %w", what, host, err)
	}
	if !commit {
		return nil
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("%s %q: commit: %w", what, host, err)
	}
	return nil
}

// readHostStateTx reads host's delivery state and whether an operator
// blocked it. The caller holds host's contact lock.
func readHostStateTx(ctx context.Context, tx *sql.Tx, host string) (state HostDeliveryState, blocked bool, err error) {
	var accepted, first, last sql.NullTime
	var elapsed sql.NullFloat64
	var reason sql.NullString
	err = tx.QueryRowContext(ctx, `
		SELECT i.last_delivery_success_at, i.delivery_failing_since, i.delivery_last_failure_at,
		       EXTRACT(EPOCH FROM i.delivery_outage_elapsed)::float8, i.fanout_drop_reason,
		       EXISTS (SELECT 1 FROM blocked_hosts b WHERE b.host = $1)
		FROM (SELECT $1::text AS host) h LEFT JOIN instances i ON i.host = h.host`, host).
		Scan(&accepted, &first, &last, &elapsed, &reason, &blocked)
	if err != nil {
		return HostDeliveryState{}, false, fmt.Errorf("read delivery state: %w", err)
	}
	state.LastAcceptedAt = timePtr(accepted)
	state.FirstFailureAt = timePtr(first)
	state.LastFailureAt = timePtr(last)
	state.OutageElapsed = time.Duration(elapsed.Float64 * float64(time.Second))
	state.DropReason = reason.String
	return state, blocked, nil
}

func timePtr(t sql.NullTime) *time.Time {
	if !t.Valid {
		return nil
	}
	v := t.Time
	return &v
}

func nullTime(t *time.Time) sql.NullTime {
	if t == nil {
		return sql.NullTime{}
	}
	return sql.NullTime{Time: t.UTC(), Valid: true}
}

// writeHostClocksTx writes host's accepted and outage clocks. The caller
// holds host's contact lock.
func writeHostClocksTx(ctx context.Context, tx *sql.Tx, host string, state HostDeliveryState) error {
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO instances (host, last_delivery_success_at, delivery_failing_since, delivery_last_failure_at,
		                       delivery_outage_elapsed)
		VALUES ($1, $2, $3, $4, make_interval(secs => $5))
		ON CONFLICT (host) DO UPDATE
		SET last_delivery_success_at = EXCLUDED.last_delivery_success_at,
		    delivery_failing_since = EXCLUDED.delivery_failing_since,
		    delivery_last_failure_at = EXCLUDED.delivery_last_failure_at,
		    delivery_outage_elapsed = EXCLUDED.delivery_outage_elapsed`,
		host, nullTime(state.LastAcceptedAt), nullTime(state.FirstFailureAt), nullTime(state.LastFailureAt),
		state.OutageElapsed.Seconds()); err != nil {
		return fmt.Errorf("write delivery clocks: %w", err)
	}
	return nil
}

// ipv6InboxHostPattern is a SQL regular expression literal whose group is
// the host of an inbox URL on a bracketed IPv6 literal, without the
// brackets, as url.Hostname gives it.
const ipv6InboxHostPattern = `'^[A-Za-z][A-Za-z0-9+.-]*://(?:[^/?#@]*@)?\[([^]/?#]+)\]'`

// acceptWriteThrottle is how long after a host's last recorded accept a
// further accept is not written, while the host has no failure since and is
// not dropped: every accepted delivery lands in RecordDeliverySuccess.
const acceptWriteThrottle = time.Minute

func (s *hostContacts) RecordDeliverySuccess(ctx context.Context, host string, at time.Time) error {
	if err := checkContactArgs(host, at); err != nil {
		return err
	}
	// The accept's clocks commit on their own, before any restore: a restore
	// that fails (a large held backlog past the caller's deadline) must not
	// lose the accept and leave the outage clock running.
	var restore bool
	if err := inHostTx(ctx, s.db, host, "record delivery success to", func(tx *sql.Tx) (bool, error) {
		state, blocked, err := readHostStateTx(ctx, tx, host)
		if err != nil {
			return false, err
		}
		if state.FirstFailureAt == nil && state.DropReason == "" && state.LastAcceptedAt != nil &&
			!state.LastAcceptedAt.Before(at.Add(-acceptWriteThrottle)) {
			return false, nil
		}
		next := HostAfterAccept(state, at)
		if err := writeHostClocksTx(ctx, tx, host, next); err != nil {
			return false, err
		}
		if !next.InOutage() && (state.FirstFailureAt != nil || state.DropReason != "") {
			// The outage is over: the host's rows a probe or inbound
			// restore released keep no hold clock into a later outage.
			// fanout_inbox_host does not parse an IPv6 literal, which the
			// worker's claim-time holds still stamp under its bracketless
			// host, so those inboxes are matched on the bracketed host.
			if _, err := tx.ExecContext(ctx, `
				UPDATE outbound_deliveries SET host_held_at = NULL, updated_at = now()
				WHERE (fanout_inbox_host(target_inbox) = $1
				       OR (fanout_inbox_host(target_inbox) IS NULL
				           AND lower(substring(target_inbox FROM `+ipv6InboxHostPattern+`)) = $1))
				  AND state = 'pending' AND kill_switch_community IS NOT NULL
				  AND host_held_at IS NOT NULL`, host); err != nil {
				return false, fmt.Errorf("clear hold clocks: %w", err)
			}
		}
		restore = next.DropReason == HostDropReasonDead && !next.InOutage() && !blocked
		return true, nil
	}); err != nil || !restore {
		return err
	}
	return inHostTx(ctx, s.db, host, "restore after an accepted delivery to", func(tx *sql.Tx) (bool, error) {
		state, blocked, err := readHostStateTx(ctx, tx, host)
		if err != nil || state.DropReason != HostDropReasonDead || state.InOutage() || blocked {
			return false, err
		}
		_, err = restoreHostTx(ctx, tx, host, at, true)
		return err == nil, err
	})
}

func (s *hostContacts) RecordVerifiedInbound(ctx context.Context, host string, at time.Time) (bool, error) {
	if err := checkContactArgs(host, at); err != nil {
		return false, err
	}
	var dropped bool
	if err := s.db.QueryRowContext(ctx, `
		SELECT EXISTS (SELECT 1 FROM instances i
		               WHERE i.host = $1 AND i.fanout_drop_reason = $2
		                 AND NOT EXISTS (SELECT 1 FROM blocked_hosts b WHERE b.host = i.host))`,
		host, HostDropReasonDead).Scan(&dropped); err != nil {
		return false, fmt.Errorf("read drop of %q: %w", host, err)
	}
	return dropped, nil
}

func (s *hostContacts) Drop(ctx context.Context, host, reason string, at time.Time) error {
	if err := checkContactArgs(host, at); err != nil {
		return err
	}
	return inHostTx(ctx, s.db, host, "drop host", func(tx *sql.Tx) (bool, error) {
		if err := markDroppedTx(ctx, tx, host, reason, at); err != nil {
			return false, err
		}
		_, err := holdPendingOnHostTx(ctx, tx, host, at, "", "")
		return err == nil, err
	})
}

func (s *hostContacts) Restore(ctx context.Context, host string, at time.Time) (bool, error) {
	if err := checkContactArgs(host, at); err != nil {
		return false, err
	}
	var restored bool
	err := inHostTx(ctx, s.db, host, "restore host", func(tx *sql.Tx) (bool, error) {
		state, blocked, err := readHostStateTx(ctx, tx, host)
		if err != nil || state.DropReason == HostDropReasonGone || blocked {
			return false, err
		}
		// An accept recorded since the drop has ended the outage (its own
		// restore failed, or this one took the lock first): the released
		// rows keep no hold clock into a later outage.
		restored, err = restoreHostTx(ctx, tx, host, at, !state.InOutage())
		return err == nil, err
	})
	return restored, err
}

// restoreHostTx clears host's dead drop and releases every delivery held on
// it back to the queue at its own seq, due at at, locked in seq order,
// however long it was held: a host that answers again gets its rows. Nothing
// is re-sequenced: a held row keeps its place on its (Group, inbox) line
// ahead of every row written after it, and the claim refuses a row while a
// lower-seq row on its line is held on its host, so a Restore cannot put an
// older row behind a newer one. The outage clocks are kept. Each row keeps
// its hold clock (host_held_at) unless endsOutage, when an accepted delivery
// ended the outage (the caller reads that from the locked clocks): a restore
// that only makes the host eligible again does not restart the hold window
// of a host that still fails. It reports
// whether a drop was cleared. The caller holds host's contact lock and has
// checked that host is neither gone nor blocked.
func restoreHostTx(ctx context.Context, tx *sql.Tx, host string, at time.Time, endsOutage bool) (bool, error) {
	result, err := tx.ExecContext(ctx, `
		UPDATE instances SET fanout_dropped_at = NULL, fanout_drop_reason = NULL, fanout_probe_step = 0
		WHERE host = $1 AND fanout_drop_reason = $2`, host, HostDropReasonDead)
	if err != nil {
		return false, fmt.Errorf("clear drop: %w", err)
	}
	cleared, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("clear drop: rows affected: %w", err)
	}
	release := `
		WHERE state = 'held' AND held_reason = $1 AND held_subject = $2`
	args := []any{HeldReasonHost, host}
	if err := lockDeliveriesInSeqOrderTx(ctx, tx, release, args...); err != nil {
		return false, fmt.Errorf("lock held deliveries: %w", err)
	}
	// Due at at to the microsecond the column keeps, rounded down, so a
	// claim at at finds them due.
	if _, err := tx.ExecContext(ctx, `
		UPDATE outbound_deliveries
		SET state = 'pending', held_reason = '', held_subject = '',
		    host_held_at = CASE WHEN $4::boolean THEN NULL ELSE host_held_at END,
		    next_attempt_at = $3, updated_at = now()`+release,
		append(args, at.UTC().Truncate(time.Microsecond), endsOutage)...); err != nil {
		return false, fmt.Errorf("release held deliveries: %w", err)
	}
	return cleared > 0, nil
}

// markDroppedTx marks host dropped for reason from at: a gone drop wins
// over a dead one, and an earlier drop keeps its time. The caller holds
// host's contact lock.
func markDroppedTx(ctx context.Context, tx *sql.Tx, host, reason string, at time.Time) error {
	if reason != HostDropReasonDead && reason != HostDropReasonGone {
		return errors.NewValidationError("reason", "unknown host drop reason "+reason)
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO instances (host, fanout_dropped_at, fanout_drop_reason)
		VALUES ($1, $2, $3)
		ON CONFLICT (host) DO UPDATE
		SET fanout_drop_reason = CASE WHEN instances.fanout_drop_reason = $4 THEN $4
		                              ELSE EXCLUDED.fanout_drop_reason END,
		    fanout_probe_step = CASE WHEN instances.fanout_dropped_at IS NULL THEN 0
		                             ELSE instances.fanout_probe_step END,
		    fanout_dropped_at = COALESCE(instances.fanout_dropped_at, EXCLUDED.fanout_dropped_at)`,
		host, at.UTC(), reason, HostDropReasonGone); err != nil {
		return fmt.Errorf("mark dropped: %w", err)
	}
	return nil
}

// unclaimedGroupPending is the condition (parameters: host, at) of a host's
// pending Group deliveries no worker holds a claim on at at.
const unclaimedGroupPending = `fanout_inbox_host(target_inbox) = $1
		  AND state = 'pending' AND kill_switch_community IS NOT NULL
		  AND (claimed_until IS NULL OR claimed_until < $2)` + notHeldForSettlement

// holdPendingOnHostTx holds host's pending unclaimed Group deliveries,
// each from its first hold in this outage (host_held_at, kept by a restore
// that only made the host eligible) or else from at, locked in seq order, with the claimed delivery (activityID to
// targetInbox, when activityID is set) among them: its seq is locked in
// the same order, and its update is the caller's. The caller holds host's
// contact lock. It returns how many unclaimed rows it held.
func holdPendingOnHostTx(ctx context.Context, tx *sql.Tx, host string, at time.Time, activityID, targetInbox string) (int64, error) {
	lock := `WHERE ` + unclaimedGroupPending
	args := []any{host, at.UTC()}
	if activityID != "" {
		lock = `WHERE ((` + unclaimedGroupPending + `) OR (activity_id = $3 AND target_inbox = $4))`
		args = append(args, activityID, targetInbox)
	}
	if err := lockDeliveriesInSeqOrderTx(ctx, tx, lock, args...); err != nil {
		return 0, fmt.Errorf("lock deliveries to %q: %w", host, err)
	}
	result, err := tx.ExecContext(ctx, `
		UPDATE outbound_deliveries
		SET state = 'held', held_reason = $3, held_subject = $1, host_held_at = COALESCE(host_held_at, $2),
		    claimed_until = NULL, updated_at = now()
		WHERE `+unclaimedGroupPending,
		host, at.UTC(), HeldReasonHost)
	if err != nil {
		return 0, fmt.Errorf("hold deliveries to %q: %w", host, err)
	}
	held, err := result.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("hold deliveries to %q: rows affected: %w", host, err)
	}
	return held, nil
}

// GroupFailureInput is one failed POST of a claimed Group delivery.
type GroupFailureInput struct {
	ActivityID, TargetInbox, Host string
	ClaimToken                    time.Time
	Failure                       GroupFailure
	// Owed settles the row cancelled CancelClassHostRefused rather than
	// poisoned when its counted failures reach MaxAttempts.
	Owed bool
	// SettleAfterLocalWrite writes a settle as a refusal settlement hold
	// (pending under DeliveryHeldForRefusalSettlement, its claim kept), not
	// terminal: the caller completes a local write (a vote Undo's
	// retraction) before it poisons the row, and a later claim resumes at
	// that write without POSTing again. Ignored when Owed is set.
	SettleAfterLocalWrite bool
	// ErrorClass, Excerpt and StatusCode are the POST's outcome.
	ErrorClass, Excerpt string
	StatusCode          int
	// NextAttempt is when a released row is due again.
	NextAttempt time.Time
	// Now is when the POST failed, on the worker's clock.
	Now         time.Time
	MaxAttempts int
}

// GroupFailureResult is what SettleGroupFailure did.
type GroupFailureResult struct {
	Transition GroupTransition
	// Applied reports that the claimed row was written; false when the
	// claim was lost (the host's state was still written).
	Applied bool
	// HeldOthers counts the host's other rows a drop held.
	HeldOthers int64
}

// SettleGroupFailure applies one failed POST of a claimed Group delivery
// to its host and its row in one transaction: the host's contact lock
// first, then the host's state and the row's failure record, the
// transition (NextGroupState), the host's clocks, and the row released,
// settled or held, fenced on its claim. A drop holds the host's other
// pending unclaimed Group rows with it, locked in seq order.
func SettleGroupFailure(ctx context.Context, db *sql.DB, in GroupFailureInput) (GroupFailureResult, error) {
	if err := checkContactArgs(in.Host, in.Now); err != nil {
		return GroupFailureResult{}, err
	}
	if in.Failure != GroupFailureHost && in.Failure != GroupFailureGone {
		return GroupFailureResult{}, errors.NewValidationError("failure", "unknown Group failure")
	}
	var result GroupFailureResult
	err := inHostTx(ctx, db, in.Host, "settle Group failure at", func(tx *sql.Tx) (bool, error) {
		host, _, err := readHostStateTx(ctx, tx, in.Host)
		if err != nil {
			return false, err
		}
		var row GroupRowFailures
		var lastFailure sql.NullTime
		err = tx.QueryRowContext(ctx, `
			SELECT counted_failures, last_failure_at FROM outbound_deliveries
			WHERE activity_id = $1 AND target_inbox = $2 AND state = 'pending' AND claimed_until = $3`,
			in.ActivityID, in.TargetInbox, in.ClaimToken.UTC()).Scan(&row.CountedFailures, &lastFailure)
		claimed := err == nil
		if err != nil && err != sql.ErrNoRows {
			return false, fmt.Errorf("read failures of %s: %w", in.ActivityID, err)
		}
		row.LastFailureAt = timePtr(lastFailure)
		next := NextGroupState(host, row, in.Failure, in.Now, in.MaxAttempts)
		result.Transition = next
		if in.Failure == GroupFailureHost {
			if err := writeHostClocksTx(ctx, tx, in.Host, next.Host); err != nil {
				return false, err
			}
		}
		update := claimedRowUpdate{
			state: DeliveryStatePending, errorClass: in.ErrorClass, nextAttempt: nullTime(&in.NextAttempt),
		}
		switch next.Action {
		case GroupActionSettle:
			update = claimedRowUpdate{state: DeliveryStatePoisoned, errorClass: in.ErrorClass}
			switch {
			case in.Owed:
				update = claimedRowUpdate{state: DeliveryStateCancelled, errorClass: CancelClassHostRefused}
			case in.SettleAfterLocalWrite:
				update = claimedRowUpdate{state: DeliveryStatePending, errorClass: DeliveryHeldForRefusalSettlement,
					keepClaim: true}
			}
		case GroupActionHoldDead, GroupActionHoldGone:
			if err := markDroppedTx(ctx, tx, in.Host, next.Host.DropReason, in.Now); err != nil {
				return false, err
			}
			claimedID := ""
			if claimed {
				claimedID = in.ActivityID
			}
			if result.HeldOthers, err = holdPendingOnHostTx(ctx, tx, in.Host, in.Now, claimedID, in.TargetInbox); err != nil {
				return false, err
			}
			update = claimedRowUpdate{state: DeliveryStateHeld, errorClass: in.ErrorClass,
				heldSubject: in.Host, heldAt: nullTime(&in.Now)}
		}
		if !claimed {
			return true, nil
		}
		unanswered, rejected := postHistory(in.ErrorClass, in.StatusCode)
		heldReason := ""
		if update.state == DeliveryStateHeld {
			heldReason = HeldReasonHost
		}
		res, err := tx.ExecContext(ctx, `
			UPDATE outbound_deliveries
			SET state = $4, claimed_until = CASE WHEN $16::boolean THEN claimed_until END, next_attempt_at = COALESCE($5, next_attempt_at),
			    held_reason = $6, held_subject = $7,
			    host_held_at = CASE WHEN $4 = 'held' THEN COALESCE(host_held_at, $8)
			                        WHEN $4 = 'pending' THEN host_held_at END,
			    last_error_class = $9, response_excerpt = $10, last_status_code = $11,
			    unanswered_posts = unanswered_posts + $12, rejected_status_code = COALESCE(rejected_status_code, $13),
			    rate_limited_streak = 0, counted_failures = $14, last_failure_at = $15, updated_at = now()
			WHERE activity_id = $1 AND target_inbox = $2 AND state = 'pending' AND claimed_until = $3`,
			in.ActivityID, in.TargetInbox, in.ClaimToken.UTC(),
			string(update.state), update.nextAttempt, heldReason, update.heldSubject, update.heldAt,
			update.errorClass, in.Excerpt, in.StatusCode, unanswered, rejected,
			next.Row.CountedFailures, nullTime(next.Row.LastFailureAt), update.keepClaim)
		if err != nil {
			return false, fmt.Errorf("settle %s: %w", in.ActivityID, err)
		}
		n, err := res.RowsAffected()
		if err != nil {
			return false, fmt.Errorf("settle %s: rows affected: %w", in.ActivityID, err)
		}
		result.Applied = n > 0
		return true, nil
	})
	return result, err
}

// claimedRowUpdate is how SettleGroupFailure writes the claimed row.
type claimedRowUpdate struct {
	state       DeliveryState
	errorClass  string
	nextAttempt sql.NullTime
	heldSubject string
	heldAt      sql.NullTime
	// keepClaim leaves the row claimed (SettleAfterLocalWrite).
	keepClaim bool
}

// HostDropped reports, without a lock, whether host is dropped. The
// worker's claim-time check reads it first and holds under the lock
// (HoldClaimedOnDroppedHost) only when it is.
func HostDropped(ctx context.Context, db *sql.DB, host string) (bool, error) {
	var dropped bool
	if err := db.QueryRowContext(ctx,
		`SELECT EXISTS (SELECT 1 FROM instances WHERE host = $1 AND fanout_dropped_at IS NOT NULL)`,
		host).Scan(&dropped); err != nil {
		return false, fmt.Errorf("read drop of %q: %w", host, err)
	}
	return dropped, nil
}

// HoldClaimedOnDroppedHost is the worker's claim-time hold of a Group
// delivery: under host's contact lock it rechecks the recorded drop, and
// when host is still dropped holds the claimed row on it from its first
// hold in this outage, else from at, handing
// back the claim's attempt (nothing was sent). held is false when host was
// restored meanwhile (the delivery goes out) or the claim was lost.
func HoldClaimedOnDroppedHost(ctx context.Context, db *sql.DB, activityID, targetInbox, host string,
	at, claimToken time.Time) (held, lost bool, err error) {
	if err := checkContactArgs(host, at); err != nil {
		return false, false, err
	}
	err = inHostTx(ctx, db, host, "hold claimed delivery on", func(tx *sql.Tx) (bool, error) {
		state, _, err := readHostStateTx(ctx, tx, host)
		if err != nil || state.DropReason == "" {
			return false, err
		}
		result, err := tx.ExecContext(ctx, `
			UPDATE outbound_deliveries
			SET state = 'held', held_reason = $3, held_subject = $4, host_held_at = COALESCE(host_held_at, $5),
			    claimed_until = NULL, attempts = GREATEST(attempts - 1, 0), updated_at = now()
			WHERE activity_id = $1 AND target_inbox = $2 AND state = 'pending' AND claimed_until = $6`,
			activityID, targetInbox, HeldReasonHost, host, at.UTC(), claimToken.UTC())
		if err != nil {
			return false, fmt.Errorf("hold %s: %w", activityID, err)
		}
		n, err := result.RowsAffected()
		if err != nil {
			return false, fmt.Errorf("hold %s: rows affected: %w", activityID, err)
		}
		held, lost = n > 0, n == 0
		return held, nil
	})
	return held, lost, err
}

// heldUntilRestoreInnerKinds are the inner kinds of a Group's Announces whose
// delivery held on a dropped host never expires (expiringHeld): the
// moderation Announces (a removal and its restore, the service Person's
// Delete for a deleted account, a ban and its lift, a roster Add or Remove)
// and an author's Delete. Removals must not be lost (err on the side of
// removal), and none of these is re-sent by an owed replay once its
// delivery to a host is gone.
var heldUntilRestoreInnerKinds = []string{
	"Delete",
	InnerKindModerationDelete, InnerKindModerationUndoDelete,
	InnerKindModerationBlock, InnerKindModerationUndoBlock,
	InnerKindModerationAdd, InnerKindModerationRemove,
}

// IsHeldUntilRestoreInnerKind reports whether a Group Announce of innerKind
// is of an owed kind: held on a dropped host until its Restore and never
// expired, and cancelled CancelClassHostRefused, never poisoned, when its
// counted failures reach the cap. It is never recorded owed for a host's
// failure.
func IsHeldUntilRestoreInnerKind(innerKind string) bool {
	return slices.Contains(heldUntilRestoreInnerKinds, innerKind)
}

// expiringHeld narrows a WHERE clause over outbound_deliveries of host-held
// rows to those HostDropHoldWindow expires: not a Group Announce of a
// heldUntilRestoreInnerKinds kind, and not a deleted Group's Announce of
// its own lifecycle (no inner kind: its Delete{Group}). Those stay held
// until the host's Restore sends them in order; Creates, Updates, votes and
// vote Undos, and Accepts, expire. It classifies by stored columns only, so
// an unreadable payload never fails an expiry or a restore.
var expiringHeld = `
		  AND NOT EXISTS (
		      SELECT 1 FROM outbound_activities ha
		      WHERE ha.activity_id = outbound_deliveries.activity_id AND ha.kind = 'Announce'
		        AND (ha.inner_kind IN ('` + strings.Join(heldUntilRestoreInnerKinds, "', '") + `')
		             OR (ha.inner_kind IS NULL
		                 AND EXISTS (SELECT 1 FROM hosted_communities hhc
		                             WHERE hhc.did = ha.actor_did AND hhc.deleted_at IS NOT NULL))))`

// lockExpiredGroupsTx locks, FOR UPDATE in DID order, the
// hosted_communities rows of the Groups whose Accepts have a delivery where
// selects (a WHERE clause over outbound_deliveries, args its parameters). A
// cancel of expired host-held deliveries takes these locks before the
// delivery rows, as the worker's cancel of a Group's Accept does, so no
// Follow of those Groups lands under it and endUnconfirmedFollowsOfAcceptsTx
// sees every Accept committed.
func lockExpiredGroupsTx(ctx context.Context, tx *sql.Tx, where string, args ...any) error {
	rows, err := tx.QueryContext(ctx, `
		SELECT did FROM hosted_communities
		WHERE did IN (
			SELECT a.actor_did FROM outbound_activities a
			WHERE a.kind = 'Accept'
			  AND a.activity_id IN (SELECT activity_id FROM outbound_deliveries `+where+`))
		ORDER BY did
		FOR UPDATE`, args...)
	if err != nil {
		return fmt.Errorf("lock Groups of expired held deliveries: %w", err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var did string
		if err := rows.Scan(&did); err != nil {
			return fmt.Errorf("lock Groups of expired held deliveries: scan: %w", err)
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("lock Groups of expired held deliveries: %w", err)
	}
	return nil
}

// cancelExpiredHeldTx cancels CancelClassHostDroppedStale the deliveries
// where selects (a WHERE clause over outbound_deliveries of host-held rows
// past HostDropHoldWindow, args its parameters). The caller has locked them
// in seq order and, first, the Groups of their Accepts
// (lockExpiredGroupsTx). It returns the cancelled Accepts' activity ids
// and how many rows it cancelled.
func cancelExpiredHeldTx(ctx context.Context, tx *sql.Tx, where string, args ...any) ([]string, int64, error) {
	rows, err := tx.QueryContext(ctx, fmt.Sprintf(`
		WITH cancelled AS (
			UPDATE outbound_deliveries
			SET state = 'cancelled', held_reason = '', held_subject = '', host_held_at = NULL,
			    last_error_class = $%d, updated_at = now()
			%s
			RETURNING activity_id)
		SELECT c.activity_id, a.kind = 'Accept'
		FROM cancelled c JOIN outbound_activities a ON a.activity_id = c.activity_id`, len(args)+1, where),
		append(slices.Clone(args), CancelClassHostDroppedStale)...)
	if err != nil {
		return nil, 0, fmt.Errorf("cancel expired held deliveries: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var accepts []string
	var n int64
	for rows.Next() {
		var activityID string
		var accept bool
		if err := rows.Scan(&activityID, &accept); err != nil {
			return nil, 0, fmt.Errorf("cancel expired held deliveries: scan: %w", err)
		}
		n++
		if accept {
			accepts = append(accepts, activityID)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, 0, fmt.Errorf("cancel expired held deliveries: %w", err)
	}
	return accepts, n, nil
}

// endUnconfirmedFollowsOfAcceptsTx ends the follow each cancelled Group
// Accept in activityIDs accepted, unless the follower holds it as accepted
// otherwise (deleteUnconfirmedFollowTx), as the worker's cancel of an Accept
// does: a follower the peer never saw accepted does not stay one.
func endUnconfirmedFollowsOfAcceptsTx(ctx context.Context, tx *sql.Tx, activityIDs []string) error {
	if len(activityIDs) == 0 {
		return nil
	}
	rows, err := tx.QueryContext(ctx, `
		SELECT DISTINCT actor_did, payload->'object'->>'actor'
		FROM outbound_activities
		WHERE activity_id = ANY($1) AND payload->'object'->>'actor' IS NOT NULL
		ORDER BY 1, 2`, pq.Array(activityIDs))
	if err != nil {
		return fmt.Errorf("read followers of cancelled Accepts: %w", err)
	}
	type follow struct{ groupDID, follower string }
	var follows []follow
	for rows.Next() {
		var f follow
		if err := rows.Scan(&f.groupDID, &f.follower); err != nil {
			_ = rows.Close()
			return fmt.Errorf("read followers of cancelled Accepts: scan: %w", err)
		}
		follows = append(follows, f)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return fmt.Errorf("read followers of cancelled Accepts: %w", err)
	}
	_ = rows.Close()
	for _, f := range follows {
		if _, err := deleteUnconfirmedFollowTx(ctx, tx, f.groupDID, f.follower); err != nil {
			return fmt.Errorf("end follow of cancelled Accept: %w", err)
		}
	}
	return nil
}

// lockDeliveriesInSeqOrderTx locks, on tx, the outbound_deliveries rows
// where selects, in seq order. A host's drop and Restore, and
// CancelExpiredHeld, lock their rows this way before they update them, as
// every other transaction that locks several delivery rows does
// (CancelHeldVoteTx, LockSubjectAnnouncesTx, LockSubjectsAnnouncesTx), so
// two of them never wait on each other's rows in a cycle. where is a WHERE
// clause over outbound_deliveries and args its parameters.
func lockDeliveriesInSeqOrderTx(ctx context.Context, tx *sql.Tx, where string, args ...any) error {
	rows, err := tx.QueryContext(ctx, `SELECT seq FROM outbound_deliveries `+where+` ORDER BY seq FOR UPDATE`, args...)
	if err != nil {
		return err
	}
	for rows.Next() {
		var seq int64
		if err := rows.Scan(&seq); err != nil {
			_ = rows.Close()
			return fmt.Errorf("scan: %w", err)
		}
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return err
	}
	return rows.Close()
}

// hostProbeBatch bounds the hosts one probe pass lists, the longest
// unprobed first; the rest are due on the next pass.
const hostProbeBatch = 500

func (s *hostContacts) DueForProbe(ctx context.Context, now time.Time) ([]string, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT i.host FROM instances i
		CROSS JOIN LATERAL (SELECT i.fanout_dropped_at + make_interval(secs => CASE i.fanout_probe_step
		                       WHEN 0 THEN $5::float8 WHEN 1 THEN $6::float8 WHEN 2 THEN $7::float8
		                       ELSE (i.fanout_probe_step - 2) * $8::float8 END) AS due) d
		WHERE i.fanout_drop_reason = $3
		  AND d.due <= $1
		  AND NOT EXISTS (SELECT 1 FROM blocked_hosts b WHERE b.host = i.host)
		  AND EXISTS (SELECT 1 FROM outbound_deliveries
		              WHERE state = 'held' AND held_reason = $4 AND held_subject = i.host)
		ORDER BY d.due, i.host
		LIMIT $2`, now.UTC(), hostProbeBatch, HostDropReasonDead, HeldReasonHost,
		HostProbeOffset(0).Seconds(), HostProbeOffset(1).Seconds(), HostProbeOffset(2).Seconds(), HostProbeMonth.Seconds())
	if err != nil {
		return nil, fmt.Errorf("list hosts due for probe: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var hosts []string
	for rows.Next() {
		var host string
		if err := rows.Scan(&host); err != nil {
			return nil, fmt.Errorf("list hosts due for probe: scan: %w", err)
		}
		hosts = append(hosts, host)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list hosts due for probe: %w", err)
	}
	return hosts, nil
}

func (s *hostContacts) RecordProbe(ctx context.Context, host string, at time.Time, answered bool) error {
	if err := checkContactArgs(host, at); err != nil {
		return err
	}
	return inHostTx(ctx, s.db, host, "record probe of", func(tx *sql.Tx) (bool, error) {
		var dropped sql.NullTime
		var step int
		err := tx.QueryRowContext(ctx,
			`SELECT fanout_dropped_at, fanout_probe_step FROM instances WHERE host = $1`, host).Scan(&dropped, &step)
		if err == sql.ErrNoRows {
			return false, nil
		}
		if err != nil {
			return false, fmt.Errorf("read probe step: %w", err)
		}
		if !answered && dropped.Valid {
			step = nextHostProbeStep(step, dropped.Time, at)
		}
		if _, err := tx.ExecContext(ctx, `
			UPDATE instances
			SET fanout_last_probe_at = $2, fanout_probe_step = $4,
			    fanout_probe_failed_at = CASE WHEN $3::boolean THEN fanout_probe_failed_at ELSE $2 END
			WHERE host = $1`, host, at.UTC(), answered, step); err != nil {
			return false, err
		}
		return true, nil
	})
}

func (s *hostContacts) HoldPendingOnDroppedHosts(ctx context.Context, at time.Time) (int64, error) {
	if at.IsZero() {
		return 0, errors.NewValidationError("at", "must be set")
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT i.host FROM instances i
		WHERE i.fanout_dropped_at IS NOT NULL
		  AND EXISTS (SELECT 1 FROM outbound_deliveries
		              WHERE fanout_inbox_host(target_inbox) = i.host
		                AND state = 'pending' AND kill_switch_community IS NOT NULL
		                AND (claimed_until IS NULL OR claimed_until < $1)`+notHeldForSettlement+`)
		ORDER BY i.host`, at.UTC())
	if err != nil {
		return 0, fmt.Errorf("list dropped hosts with pending deliveries: %w", err)
	}
	var hosts []string
	for rows.Next() {
		var host string
		if err := rows.Scan(&host); err != nil {
			_ = rows.Close()
			return 0, fmt.Errorf("list dropped hosts with pending deliveries: scan: %w", err)
		}
		hosts = append(hosts, host)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return 0, fmt.Errorf("list dropped hosts with pending deliveries: %w", err)
	}
	_ = rows.Close()
	var total int64
	for _, host := range hosts {
		err := inHostTx(ctx, s.db, host, "hold pending deliveries on dropped host", func(tx *sql.Tx) (bool, error) {
			state, _, err := readHostStateTx(ctx, tx, host)
			if err != nil || state.DropReason == "" {
				return false, err
			}
			held, err := holdPendingOnHostTx(ctx, tx, host, at, "", "")
			total += held
			return err == nil, err
		})
		if err != nil {
			return total, err
		}
	}
	return total, nil
}

// confirmedDeadAfterWindow narrows a WHERE clause over host-held
// outbound_deliveries (parameters $2: the latest start of an expired window,
// at minus HostDropHoldWindow; $3: HostDropHoldWindow in seconds) to the rows
// whose window has ended and whose host is confirmed still dead after that:
// a Group delivery failure or a failed probe recorded at or after the
// window's end, or a drop nothing restores (gone, or an operator block). The
// window starts at the later of host_held_at and the host's last accepted
// delivery: a row still held when an accept ended the outage (its restore
// failed) is not cancelled on the ended outage's clock.
const confirmedDeadAfterWindow = `
		  AND EXISTS (
		      SELECT 1 FROM instances ci
		      WHERE ci.host = outbound_deliveries.held_subject
		        AND GREATEST(outbound_deliveries.host_held_at, ci.last_delivery_success_at) <= $2
		        AND (ci.fanout_drop_reason = 'gone'
		             OR EXISTS (SELECT 1 FROM blocked_hosts cb WHERE cb.host = ci.host)
		             OR ci.delivery_last_failure_at >= GREATEST(outbound_deliveries.host_held_at, ci.last_delivery_success_at)
		                                               + make_interval(secs => $3)
		             OR ci.fanout_probe_failed_at >= GREATEST(outbound_deliveries.host_held_at, ci.last_delivery_success_at)
		                                             + make_interval(secs => $3)))`

func (s *hostContacts) CancelExpiredHeld(ctx context.Context, at time.Time, skipHosts ...string) (int64, error) {
	if at.IsZero() {
		return 0, errors.NewValidationError("at", "must be set")
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, fmt.Errorf("cancel expired host-held deliveries: begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	expired := `WHERE state = 'held' AND held_reason = $1 AND host_held_at <= $2
		  AND NOT (held_subject = ANY($4))` + confirmedDeadAfterWindow + expiringHeld
	args := []any{HeldReasonHost, at.Add(-HostDropHoldWindow).UTC(), HostDropHoldWindow.Seconds(),
		pq.Array(append([]string{}, skipHosts...))}
	if err := lockExpiredGroupsTx(ctx, tx, expired, args...); err != nil {
		return 0, fmt.Errorf("cancel expired host-held deliveries: %w", err)
	}
	if err := lockDeliveriesInSeqOrderTx(ctx, tx, expired, args...); err != nil {
		return 0, fmt.Errorf("cancel expired host-held deliveries: lock: %w", err)
	}
	accepts, n, err := cancelExpiredHeldTx(ctx, tx, expired, args...)
	if err != nil {
		return 0, err
	}
	if err := endUnconfirmedFollowsOfAcceptsTx(ctx, tx, accepts); err != nil {
		return 0, fmt.Errorf("cancel expired host-held deliveries: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("cancel expired host-held deliveries: commit: %w", err)
	}
	return n, nil
}

func (s *hostContacts) DeliveryHealth(ctx context.Context) (DeliveryHealth, error) {
	health := DeliveryHealth{HeldByReason: map[string]int64{}}
	if err := s.db.QueryRowContext(ctx, `
		SELECT count(*) FILTER (WHERE delivery_failing_since IS NOT NULL
		                          AND (last_delivery_success_at IS NULL
		                               OR last_delivery_success_at <= delivery_failing_since)),
		       count(*) FILTER (WHERE fanout_drop_reason = $1),
		       count(*) FILTER (WHERE fanout_drop_reason = $2)
		FROM instances
		WHERE delivery_failing_since IS NOT NULL OR fanout_dropped_at IS NOT NULL`,
		HostDropReasonDead, HostDropReasonGone).Scan(&health.HostsInOutage, &health.HostsDead, &health.HostsGone); err != nil {
		return DeliveryHealth{}, fmt.Errorf("count host delivery states: %w", err)
	}
	rows, err := s.db.QueryContext(ctx,
		`SELECT held_reason, count(*) FROM outbound_deliveries WHERE state = 'held' GROUP BY held_reason`)
	if err != nil {
		return DeliveryHealth{}, fmt.Errorf("count held deliveries: %w", err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var reason string
		var n int64
		if err := rows.Scan(&reason, &n); err != nil {
			return DeliveryHealth{}, fmt.Errorf("count held deliveries: scan: %w", err)
		}
		health.HeldByReason[reason] = n
	}
	if err := rows.Err(); err != nil {
		return DeliveryHealth{}, fmt.Errorf("count held deliveries: %w", err)
	}
	return health, nil
}

// ShedFanoutHostsTx is the Group fan-out's enqueue-time host decision, on
// the enqueue tx: it returns the hosts among hosts that are dropped, under
// each one's contact lock. Fan-out still writes its deliveries to a dropped
// host, held on the host (HoldNewGroupDeliveriesTx), so no activity is lost
// while a restore is awaited.
//
// It never waits on a contact lock: the enqueue tx may already hold
// delivery rows (a vote re-cast's cancel, a removal's locked announces)
// that a transition of that host, holding the host's lock, waits on. A host
// whose lock another transaction holds is not decided here: its deliveries
// are written pending, and the claim (HoldClaimedOnDroppedHost) or the
// sweep (HoldPendingOnDroppedHosts) holds them under the lock. Holding the
// lock it took until the enqueue commits means a concurrent Restore either
// commits first (the host reads not dropped) or sees these held rows. See
// the lock order in outbound_takedowns.go.
func ShedFanoutHostsTx(ctx context.Context, tx *sql.Tx, hosts []string) (map[string]bool, error) {
	hosts = slices.Compact(slices.Sorted(slices.Values(slices.DeleteFunc(slices.Clone(hosts),
		func(host string) bool { return host == "" }))))
	if len(hosts) == 0 {
		return nil, nil
	}
	hosts, err := tryLockHostContactsTx(ctx, tx, hosts)
	if err != nil || len(hosts) == 0 {
		return nil, err
	}
	rows, err := tx.QueryContext(ctx,
		`SELECT host FROM instances WHERE host = ANY($1) AND fanout_dropped_at IS NOT NULL`, pq.Array(hosts))
	if err != nil {
		return nil, fmt.Errorf("read host drops: %w", err)
	}
	defer func() { _ = rows.Close() }()
	stopped := map[string]bool{}
	for rows.Next() {
		var host string
		if err := rows.Scan(&host); err != nil {
			return nil, fmt.Errorf("read host drops: scan: %w", err)
		}
		stopped[host] = true
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read host drops: %w", err)
	}
	return stopped, nil
}

// HoldNewGroupDeliveriesTx holds, on the enqueue tx, activityID's just
// written pending deliveries to the inboxes in held (inbox to its host),
// each on its host (HeldReasonHost) from at, so a restore releases them in
// order. A row a replayed enqueue found already there and claimed at at,
// or held for its settlement, is left to the worker.
func HoldNewGroupDeliveriesTx(ctx context.Context, tx *sql.Tx, activityID string, held map[string]string, at time.Time) error {
	if len(held) == 0 {
		return nil
	}
	inboxes := make([]string, 0, len(held))
	hosts := make([]string, 0, len(held))
	for inbox, host := range held {
		inboxes = append(inboxes, inbox)
		hosts = append(hosts, host)
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE outbound_deliveries d
		SET state = 'held', held_reason = $2, held_subject = t.host, host_held_at = COALESCE(d.host_held_at, $5),
		    updated_at = now()
		FROM unnest($3::text[], $4::text[]) AS t(inbox, host)
		WHERE d.activity_id = $1 AND d.target_inbox = t.inbox AND d.state = 'pending'
		  AND (d.claimed_until IS NULL OR d.claimed_until < $5)`+notHeldForSettlement,
		activityID, HeldReasonHost, pq.Array(inboxes), pq.Array(hosts), at.UTC()); err != nil {
		return fmt.Errorf("hold deliveries of %s on their hosts: %w", activityID, err)
	}
	return nil
}

// tryLockHostContactsTx takes, without waiting, the contact locks of hosts
// and returns the hosts it holds the lock of; a host whose lock another
// transaction holds is left out.
func tryLockHostContactsTx(ctx context.Context, tx *sql.Tx, hosts []string) ([]string, error) {
	locked := make([]string, 0, len(hosts))
	for _, host := range hosts {
		var got bool
		if err := tx.QueryRowContext(ctx,
			`SELECT pg_try_advisory_xact_lock(`+hostContactLockKey+`)`, host).Scan(&got); err != nil {
			return nil, fmt.Errorf("lock host contact %q: %w", host, err)
		}
		if got {
			locked = append(locked, host)
		}
	}
	return locked, nil
}
