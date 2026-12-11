package store

import "time"

// The Group delivery state machine (docs/PROTOCOL.md "Group delivery retry, outage and settle"): one host
// snapshot and one row snapshot in, one transition out. It is pure; the
// store applies it under the host's contact lock (SettleGroupFailure,
// RecordDeliverySuccess), so every decision reads the state the previous
// decision wrote. Legacy (bridged) deliveries never come here.

const (
	// HostDeadAfter is how much failing time a host's delivery outage
	// accumulates before the host is dead for delivery.
	HostDeadAfter = 72 * time.Hour
	// HostOutageMaxGap is the most one interval between two of a host's
	// failures adds to its outage: an idle gap, or time the workers were
	// stopped, adds at most this, since only an attempt moves the clock.
	HostOutageMaxGap = 2 * time.Hour
)

// HostDeliveryState is a follower host's Group delivery state (its
// instances row).
type HostDeliveryState struct {
	// LastAcceptedAt is the host's last accepted delivery, any kind.
	LastAcceptedAt *time.Time
	// FirstFailureAt is the first host-attributable Group failure after
	// LastAcceptedAt; LastFailureAt the latest one.
	FirstFailureAt, LastFailureAt *time.Time
	// OutageElapsed is the failing time the current outage accumulated.
	OutageElapsed time.Duration
	// DropReason is HostDropReasonDead, HostDropReasonGone, or "" when the
	// host is not dropped.
	DropReason string
}

// InOutage reports whether the host failed a Group delivery since its last
// accepted delivery.
func (h HostDeliveryState) InOutage() bool {
	return h.FirstFailureAt != nil && (h.LastAcceptedAt == nil || !h.LastAcceptedAt.After(*h.FirstFailureAt))
}

// Dead reports whether the host's outage has accumulated HostDeadAfter.
func (h HostDeliveryState) Dead() bool { return h.InOutage() && h.OutageElapsed >= HostDeadAfter }

// GroupRowFailures is a Group delivery row's failure record.
type GroupRowFailures struct {
	// CountedFailures counts the failures that came after the host accepted
	// some delivery since this row's previous failure: at most one count per
	// accept. Such a failure can count while the host is in an outage that
	// began after that accept.
	CountedFailures int
	// LastFailureAt is the row's previous host-attributable failure.
	LastFailureAt *time.Time
}

// GroupFailure is the class of a Group delivery's failed POST that reaches
// the state machine. 429s and local errors never do.
type GroupFailure int

const (
	// GroupFailureHost is a failure the host is to blame for: a transport
	// failure reaching it, a 5xx, or any 4xx but 429 and the dedupe answers.
	GroupFailureHost GroupFailure = iota + 1
	// GroupFailureGone is a 410 from the host's shared inbox.
	GroupFailureGone
)

// GroupAction is what a transition does with the claimed row.
type GroupAction int

const (
	// GroupActionRelease retries the row with its backoff.
	GroupActionRelease GroupAction = iota + 1
	// GroupActionSettle ends the row: its counted failures reached the cap.
	// An owed kind is cancelled CancelClassHostRefused, another poisoned.
	GroupActionSettle
	// GroupActionHoldDead drops the host dead and holds the row with the
	// host's other pending Group rows.
	GroupActionHoldDead
	// GroupActionHoldGone drops the host gone and holds the row with the
	// host's other pending Group rows.
	GroupActionHoldGone
)

// GroupTransition is the state a failure moves a host and its row to.
type GroupTransition struct {
	Host   HostDeliveryState
	Row    GroupRowFailures
	Action GroupAction
}

// NextGroupState is the transition of one failed Group delivery at now.
//
//   - The failure counts iff the row failed before and the host accepted
//     some delivery after that failure (read before this failure applies),
//     so at most one count per accept. The row's first failure never
//     counts, and neither does any failure with no accept since the row's
//     previous one; a failure may count inside an outage that began after
//     that accept.
//   - The host clocks: a failure outside an outage starts one (first
//     failure now, nothing accumulated); one inside adds the time since
//     the previous failure, at most HostOutageMaxGap.
//   - A host whose outage reaches HostDeadAfter is dead: the row is held
//     and the host dropped. Otherwise a row whose counted failures reach
//     maxAttempts settles, and any other is released.
//
// A 410 from the shared inbox drops the host gone; it moves no clock.
func NextGroupState(host HostDeliveryState, row GroupRowFailures, failure GroupFailure, now time.Time, maxAttempts int) GroupTransition {
	next := GroupTransition{Host: host, Row: row}
	if failure == GroupFailureGone {
		next.Host.DropReason = HostDropReasonGone
		next.Action = GroupActionHoldGone
		return next
	}
	counted := row.LastFailureAt != nil && host.LastAcceptedAt != nil &&
		host.LastAcceptedAt.After(*row.LastFailureAt)
	if host.InOutage() {
		if host.LastFailureAt != nil {
			next.Host.OutageElapsed += min(max(now.Sub(*host.LastFailureAt), 0), HostOutageMaxGap)
		}
	} else {
		next.Host.FirstFailureAt = &now
		next.Host.OutageElapsed = 0
	}
	if host.LastFailureAt == nil || now.After(*host.LastFailureAt) {
		next.Host.LastFailureAt = &now
	}
	next.Row.LastFailureAt = &now
	if counted {
		next.Row.CountedFailures++
	}
	switch {
	case next.Host.Dead():
		if next.Host.DropReason != HostDropReasonGone {
			next.Host.DropReason = HostDropReasonDead
		}
		next.Action = GroupActionHoldDead
	case next.Row.CountedFailures >= maxAttempts:
		next.Action = GroupActionSettle
	default:
		next.Action = GroupActionRelease
	}
	return next
}

// HostAfterAccept is host after a delivery to it was accepted at at: the
// accept is recorded, and it ends an outage that began before it.
func HostAfterAccept(host HostDeliveryState, at time.Time) HostDeliveryState {
	next := host
	if host.LastAcceptedAt == nil || at.After(*host.LastAcceptedAt) {
		next.LastAcceptedAt = &at
	}
	if !next.InOutage() {
		next.FirstFailureAt, next.LastFailureAt, next.OutageElapsed = nil, nil, 0
	}
	return next
}
