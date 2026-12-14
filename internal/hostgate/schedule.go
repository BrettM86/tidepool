package hostgate

import (
	"math"
	"time"
)

// schedule is one pacing schedule: a token bucket kept as a theoretical
// arrival time (GCRA) in whole nanoseconds, so slot times are exact.
type schedule struct {
	interval  time.Duration // one token per interval
	tolerance time.Duration // (burst-1) * interval
	tat       time.Time     // theoretical arrival time of the next token
	touched   time.Time     // Acquire clock of the last take: the anchor for a rate change
	// parkedUntil holds the stagger cursors, one per cap group (capGroup):
	// the latest RetryAt handed to a refused caller of that group.
	// Refusals spend no token.
	parkedUntil [capGroups]time.Time
}

// Cap groups: the in-flight caps a refused caller waits on, each with its
// own stagger cursor.
const (
	groupDelivery   = iota
	groupFetch      // InboundFetch and Verification
	groupBackground // Background
	capGroups
)

// capGroup is class's cap group.
func capGroup(class Class) int {
	switch class {
	case Delivery:
		return groupDelivery
	case Background:
		return groupBackground
	default:
		return groupFetch
	}
}

func newSchedule(interval time.Duration, burst int) *schedule {
	return &schedule{interval: interval, tolerance: time.Duration(burst-1) * interval}
}

// nextFree is the earliest time a token is available.
func (s *schedule) nextFree() time.Time {
	return s.tat.Add(-s.tolerance)
}

// take spends the token for time at (at or after nextFree), asked at now.
func (s *schedule) take(at, now time.Time) {
	s.tat = later(s.tat, at).Add(s.interval)
	s.touched = later(s.touched, now)
}

// park returns a cap-full caller of class's RetryAt asked at now (see
// nextPark) and moves its group's cursor there. It spends no token.
func (s *schedule) park(class Class, now time.Time) time.Time {
	at := s.nextPark(class, now)
	s.parkedUntil[capGroup(class)] = at
	return at
}

// nextPark is the RetryAt park would give a cap-full caller of class at now,
// without moving any cursor: one interval from now, or one interval after
// its group's cursor while that is still ahead, whatever the burst.
// Background parks one interval after the latest cursor of any group still
// ahead, so it is never booked ahead of a higher class.
func (s *schedule) nextPark(class Class, now time.Time) time.Time {
	group := capGroup(class)
	cursors := s.parkedUntil[group : group+1]
	if class == Background {
		cursors = s.parkedUntil[:]
	}
	at := now.Add(s.interval)
	for _, cursor := range cursors {
		if cursor.After(now) {
			at = later(at, cursor.Add(s.interval))
		}
	}
	return at
}

// parkedAt moves class's group cursor to at, a slot handed to a caller
// refused for a token.
func (s *schedule) parkedAt(class Class, at time.Time) {
	group := capGroup(class)
	s.parkedUntil[group] = later(s.parkedUntil[group], at)
}

// setInterval changes the pace in place: the tokens owed at the last take
// stay owed, now paid back at the new pace.
func (s *schedule) setInterval(interval time.Duration) {
	if s.tat.After(s.touched) {
		debt := float64(s.tat.Sub(s.touched)) * float64(interval) / float64(s.interval)
		s.tat = s.touched.Add(time.Duration(math.Round(debt)))
	}
	burst := s.tolerance / s.interval
	s.interval = interval
	s.tolerance = burst * interval
}

// ahead reports whether the schedule has a slot ahead of now (forgetting it
// would hand out tokens it owes).
func (s *schedule) ahead(now time.Time) bool {
	return s.tat.After(now)
}

// lapse is how long after its RetryAt a claim on s stays live.
func (s *schedule) lapse() time.Duration {
	return max(s.interval, reservationGrace)
}
