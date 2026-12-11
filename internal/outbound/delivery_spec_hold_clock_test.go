package outbound

import (
	"context"
	"database/sql"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/store"
)

// The hold clock of a row held on a dead host (docs/PROTOCOL.md "Group delivery retry, outage and settle"). host_held_at is
// when the row first went into hold during the host's outage. A restore that
// only makes the host eligible again (a probe, a verified inbound activity)
// keeps it, a re-hold keeps the earlier time, and only an accepted delivery
// that ends the outage, a hold for another reason, or the row's end clears
// it. A held row of a kind that is not owed is cancelled host_dropped_stale
// only once it has been held 30 days and the host is confirmed still dead at
// or after that point: a delivery failure or a failed probe recorded at or
// after host_held_at + 30 days.

// hostHeldAt is the row's host_held_at.
func (s *deliverySpecWorld) hostHeldAt(t *testing.T, activityID, inbox string) time.Time {
	t.Helper()
	var at time.Time
	require.NoError(t, s.h.conn.QueryRowContext(context.Background(), `
		SELECT host_held_at FROM outbound_deliveries WHERE activity_id = $1 AND target_inbox = $2`,
		activityID, inbox).Scan(&at), "host_held_at of %s", activityID)
	return at
}

var specStale = shedRow{state: string(store.DeliveryStateCancelled), errorClass: store.CancelClassHostDroppedStale}

// Spec test 10: a host whose nodeinfo answers every probe while its inbox
// answers 503. Each probe restores it and the next failure drops it again,
// a new drop whose schedule starts over, so it is probed every 72 hours. The
// held Create keeps its first hold time through every restore and re-hold,
// so it is cancelled host_dropped_stale once it has been held 30 days and a
// failure after that confirms the host is still dead. The owed ban is never
// cancelled.
func TestDeliverySpec_10_HoldClockSurvivesProbeRestores(t *testing.T) {
	const host = "probe-restored.example"
	s := newDeliverySpecWorld(t, host)
	s.peers.setNodeinfo(host, true)
	inboxes := followInboxes(t, s.h, host, 2)
	ban, create := specActivity("t10-ban"), specActivity("t10-create")
	specOwedBan.enqueue(t, s, ban, inboxes[0])
	specCreate.enqueue(t, s, create, inboxes[1])

	dropped := s.dieAt(t, host)
	require.Equal(t, specHeldHost, s.state(t, create, inboxes[1]), "the Create is held on the dead host")
	heldAt := s.hostHeldAt(t, create, inboxes[1])
	window := heldAt.Add(store.HostDropHoldWindow)

	probes := s.hourlyPasses(t, host, dropped, window.Add(80*time.Hour), func() {
		if s.clock.Now().Before(window) {
			require.Equal(t, specHeldHost, s.state(t, create, inboxes[1]), "held less than 30 days, the Create stays held")
			require.WithinDuration(t, heldAt, s.hostHeldAt(t, create, inboxes[1]), 0,
				"restores and re-holds keep the Create's first hold time")
		}
	})
	assert.GreaterOrEqual(t, len(probes), 10, "the probe restored the host every 72 hours")
	assert.Equal(t, "dead", s.dropReason(t, host), "the failure after each restore drops the host again")
	assert.Equal(t, specStale, s.h.shedRow(t, create, inboxes[1], specStale),
		"held 30 days and failing after that, the Create is cancelled host_dropped_stale")
	assert.Equal(t, specHeldHost, s.state(t, ban, inboxes[0]), "an owed row never expires")
}

// Spec test 11: a host whose only Tidepool traffic is one (Group, inbox)
// line refuses the line's head row, a Create, with a 400 forever, and its
// nodeinfo answers. With no accepted delivery between its failures no
// failure counts, so the counted rule cannot settle it; the host goes dead
// at 72h and the head row settles by the hold rule: cancelled
// host_dropped_stale once held 30 days with a failure after that. The owed
// ban behind it then goes out at the next probe and the line drains.
func TestDeliverySpec_11_SingleLineRefusedHeadRowDoesNotWedge(t *testing.T) {
	const host = "single-line.example"
	s := newDeliverySpecWorld(t, host)
	s.peers.setNodeinfo(host, true)
	inbox := followInboxes(t, s.h, host, 1)[0]
	head, behind := specActivity("t11-head"), specActivity("t11-behind")
	specCreate.enqueue(t, s, head, inbox)
	specOwedBan.enqueue(t, s, behind, inbox)
	s.peers.refuseOnly(head, http.StatusBadRequest)

	dropped := s.dieAt(t, host)
	s.assertCounted(t, head, inbox, 0, "no accept between the refusals: none counted")

	s.hourlyPasses(t, host, dropped, dropped.Add(store.HostDropHoldWindow+7*24*time.Hour), nil)
	assert.Equal(t, specStale, s.h.shedRow(t, head, inbox, specStale),
		"the refused head row is cancelled host_dropped_stale by the hold rule")
	assert.Equal(t, store.DeliveryStateDelivered, s.h.delivery(t, behind, inbox).State,
		"the owed row behind it is delivered: the line drains")
	line := s.peers.postsTo(host, "/inbox/1")
	if assert.NotEmpty(t, line) {
		assert.Equal(t, behind, line[len(line)-1], "the row behind is sent last")
	}
	assert.Equal(t, 1, specCount(line, behind), "the row behind is sent once")
	assert.Equal(t, "", s.dropReason(t, host), "the accepted delivery ends the outage")
}

// Spec test 12: an emergency stop of 3 and of 10 days across a dead host's
// 30-day point, while its rows are held. Stopped time never cancels a row:
// after the restart no row is cancelled until a failed probe after the
// 30-day point confirms the host still dead, and a host that recovered gets
// its rows delivered, however long they were held.
func TestDeliverySpec_12_EmergencyStopNeverExpiresHeldRows(t *testing.T) {
	const host = "stop-expiry.example"
	for _, stopDays := range []int{3, 10} {
		for _, recovers := range []bool{false, true} {
			name := fmt.Sprintf("stop %d days, host stays dead", stopDays)
			if recovers {
				name = fmt.Sprintf("stop %d days, host recovered", stopDays)
			}
			t.Run(name, func(t *testing.T) {
				ctx := context.Background()
				s := newDeliverySpecWorld(t, host)
				inboxes := followInboxes(t, s.h, host, 2)
				ban, create := specActivity("t12-ban"), specActivity("t12-create")
				specOwedBan.enqueue(t, s, ban, inboxes[0])
				specCreate.enqueue(t, s, create, inboxes[1])

				dropped := s.dieAt(t, host)
				heldAt := s.hostHeldAt(t, create, inboxes[1])
				window := heldAt.Add(store.HostDropHoldWindow)

				// 25 running days: the 72h, 1-week and 2-week probes fail.
				s.hourlyPasses(t, host, dropped, dropped.Add(25*24*time.Hour), nil)

				// The stop: OUTBOUND_DISABLED, the loop and probe still run.
				stopped := s.worker(t, func(o *WorkerOptions) { o.Switches = &ConfigSwitches{Disabled: true} })
				stoppedProbe := s.newProbe(t, true)
				for range stopDays {
					s.clock.advance(24 * time.Hour)
					require.NoError(t, stoppedProbe.RunOnce(ctx))
					drain(t, stopped)
				}
				require.Equal(t, specHeldHost, s.state(t, create, inboxes[1]), "nothing is cancelled during the stop")
				restart := s.clock.Now()

				// The restart: a sweep with no failure since the stop cancels
				// nothing, whatever the row's age.
				n, err := s.contacts.CancelExpiredHeld(ctx, s.clock.Now())
				require.NoError(t, err)
				assert.Zero(t, n, "no failure confirms the host dead after the 30-day point: nothing is cancelled")
				assert.Equal(t, specHeldHost, s.state(t, create, inboxes[1]), "the Create is still held after the restart")

				until := window
				if restart.After(until) {
					until = restart
				}
				if recovers {
					s.peers.setNodeinfo(host, true)
					s.peers.answerAll(http.StatusAccepted)
					s.hourlyPasses(t, host, dropped, until.Add(time.Hour), nil)
					assert.Equal(t, store.DeliveryStateDelivered, s.h.delivery(t, create, inboxes[1]).State,
						"the recovered host gets the Create, held %s", s.clock.Now().Sub(heldAt))
					assert.Equal(t, store.DeliveryStateDelivered, s.h.delivery(t, ban, inboxes[0]).State,
						"the recovered host gets the ban")
					assert.Equal(t, "", s.dropReason(t, host), "the host is restored")
					return
				}

				// Running again, the host still dead: the Create is cancelled
				// at the first failed probe at or after both the restart and
				// its 30 days, never before.
				var cancelledAt time.Duration
				probes := s.hourlyPasses(t, host, dropped, until.Add(2*time.Hour), func() {
					if cancelledAt == 0 && s.state(t, create, inboxes[1]).state == string(store.DeliveryStateCancelled) {
						cancelledAt = s.clock.Now().Sub(dropped).Round(time.Hour)
					}
				})
				var confirming time.Duration
				for _, p := range probes {
					if p >= until.Sub(dropped).Round(time.Hour) {
						confirming = p
						break
					}
				}
				require.NotZero(t, confirming, "a probe runs after the restart and the 30-day point")
				assert.Equal(t, confirming, cancelledAt, "the Create is cancelled at the confirming probe, no earlier")
				assert.Equal(t, specStale, s.h.shedRow(t, create, inboxes[1], specStale))
				assert.Equal(t, specHeldHost, s.state(t, ban, inboxes[0]), "an owed row never expires")
			})
		}
	}
}

// skipRecordingContacts records the hosts each CancelExpiredHeld is told to
// leave alone.
type skipRecordingContacts struct {
	store.HostContacts
	skipped [][]string
}

func (c *skipRecordingContacts) CancelExpiredHeld(ctx context.Context, at time.Time, skipHosts ...string) (int64, error) {
	c.skipped = append(c.skipped, append([]string{}, skipHosts...))
	return c.HostContacts.CancelExpiredHeld(ctx, at, skipHosts...)
}

// A probe that restores a host never coexists with a cancel of that host's
// rows in the same pass: the pass hands the hosts it restored to the sweep,
// and the sweep leaves their rows alone even when a failure after the
// window confirms the host dead again.
func TestHostProbe_RestoredHostIsNeverCancelledInTheSamePass(t *testing.T) {
	const host = "restored-this-pass.example"
	ctx := context.Background()
	s := newDeliverySpecWorld(t, host)
	inbox := followInboxes(t, s.h, host, 1)[0]
	create := specActivity("same-pass-create")
	specCreate.enqueue(t, s, create, inbox)
	heldAt := s.clock.Now()
	require.NoError(t, s.contacts.Drop(ctx, host, store.HostDropReasonDead, heldAt))
	require.Equal(t, specHeldHost, s.state(t, create, inbox))

	// The sweep skips a host it is told to, however confirmed its rows are.
	pastWindow := heldAt.Add(store.HostDropHoldWindow + time.Hour)
	require.NoError(t, s.contacts.RecordProbe(ctx, host, pastWindow.Add(-time.Minute), false))
	n, err := s.contacts.CancelExpiredHeld(ctx, pastWindow, host)
	require.NoError(t, err)
	assert.Zero(t, n, "the skipped host's rows are left alone")
	assert.Equal(t, specHeldHost, s.state(t, create, inbox))

	// The probe pass passes the host it restored to the sweep.
	s.peers.setNodeinfo(host, true)
	s.clock.advance(2*store.HostProbeMonth + time.Hour) // the failed probe's next, at 2 months, is due
	recorder := &skipRecordingContacts{HostContacts: s.contacts}
	fetcherProbe := s.newProbe(t, false)
	probe, err := NewHostProbe(HostProbeOptions{
		Contacts: recorder, Instances: store.NewInstances(s.h.conn), Discoverer: fetcherProbe.discoverer,
		Scheme: "https", Now: s.clock.Now,
	})
	require.NoError(t, err)
	require.NoError(t, probe.RunOnce(ctx))
	assert.Equal(t, [][]string{{host}}, recorder.skipped, "the sweep is told to leave the restored host alone")
	assert.Equal(t, specPending, s.state(t, create, inbox), "the restore released the row; it is not cancelled")
}

// Spec test 13: an accepted delivery that ends the outage clears the hold
// clock of the host's rows a probe restore released, so a later outage
// holds them from its own start. A failure after the accept starts a new
// outage and does not re-hold.
func TestDeliverySpec_13_AcceptEndingTheOutageClearsTheHoldClock(t *testing.T) {
	const host = "accepts-after-restore.example"
	ctx := context.Background()
	s := newDeliverySpecWorld(t, host)
	s.peers.setNodeinfo(host, true)
	inboxes := followInboxes(t, s.h, host, 2)
	accepted, refused := specActivity("t13-accepted"), specActivity("t13-refused")
	specCreate.enqueue(t, s, accepted, inboxes[0])
	specCreate.enqueue(t, s, refused, inboxes[1])

	s.step(t, time.Minute)
	s.retrySteps(t, specStepsToDead, true)
	require.Equal(t, "dead", s.dropReason(t, host))
	require.Equal(t, specHeldHost, s.state(t, refused, inboxes[1]))

	// The probe restores the host; the first row is accepted, the second
	// refused.
	s.peers.refuseOnly(refused, http.StatusServiceUnavailable)
	s.clock.advance(store.HostProbeOffset(0))
	require.NoError(t, s.probe.RunOnce(ctx))
	drain(t, s.w)
	assert.Equal(t, store.DeliveryStateDelivered, s.h.delivery(t, accepted, inboxes[0]).State)
	assert.Equal(t, "", s.dropReason(t, host), "the accept ended the outage: the refusal after it does not drop the host")
	assert.Equal(t, specPending, s.state(t, refused, inboxes[1]), "the refused row is released for a retry, not held")
	var heldAt sql.NullTime
	require.NoError(t, s.h.conn.QueryRowContext(ctx, `
		SELECT host_held_at FROM outbound_deliveries WHERE activity_id = $1`, refused).Scan(&heldAt))
	assert.False(t, heldAt.Valid, "the accept that ended the outage cleared the refused row's hold clock")
}

// Spec test 14 (review r16 I1): a row a probe restore released, carrying
// its first hold time, is parked on an author pause during outage 1. An
// accepted delivery ends outage 1. The pause lifts while outage 2 runs, and
// the host goes dead again: the row is held from outage 2's hold, so it is
// not cancelled until it has been held 30 days in outage 2 and a failure after
// that confirms the host dead.
func TestDeliverySpec_14_RowParkedOnAnotherHoldGetsANewHoldClockNextOutage(t *testing.T) {
	const host = "paused-across-outages.example"
	ctx := context.Background()
	s := newDeliverySpecWorld(t, host)
	s.peers.setNodeinfo(host, true)
	inboxes := followInboxes(t, s.h, host, 2)
	parked := specActivity("t14-parked")
	specCreate.enqueue(t, s, parked, inboxes[0])
	var author string
	require.NoError(t, s.h.conn.QueryRowContext(ctx,
		`SELECT COALESCE(inner_author_did, actor_did) FROM outbound_activities WHERE activity_id = $1`, parked).Scan(&author))

	// Outage 1: dead, held, then a probe restore releases the row with its
	// first hold time.
	s.step(t, time.Minute)
	s.retrySteps(t, specStepsToDead, true)
	require.Equal(t, "dead", s.dropReason(t, host))
	s.clock.advance(store.HostProbeOffset(0))
	require.NoError(t, s.probe.RunOnce(ctx))
	require.Equal(t, specPending, s.state(t, parked, inboxes[0]), "the probe restore released the row")

	// The row is parked on an author pause before it is claimed.
	tx, err := s.h.conn.BeginTx(ctx, nil)
	require.NoError(t, err)
	held, err := store.NewOutboundDeliveries(s.h.conn).HoldActivityTx(ctx, tx, parked, store.HeldReasonPause, author)
	require.NoError(t, err)
	require.Equal(t, int64(1), held)
	require.NoError(t, tx.Commit())

	// An accepted delivery on the other line ends outage 1.
	s.peers.answerAll(http.StatusAccepted)
	s.clock.advance(time.Minute)
	s.h.seedPending(t, specActivity("t14-accepted"), inboxes[1], 0)
	drain(t, s.w)
	require.Equal(t, "", s.dropReason(t, host))

	// Weeks later the host fails again, its nodeinfo too; the pause lifts.
	s.peers.answerAll(http.StatusServiceUnavailable)
	s.peers.setNodeinfo(host, false)
	s.clock.advance(40 * 24 * time.Hour)
	tx, err = s.h.conn.BeginTx(ctx, nil)
	require.NoError(t, err)
	released, err := store.ReleaseBridgedPauseHeldTx(ctx, tx, author)
	require.NoError(t, err)
	require.Equal(t, int64(1), released, "the pause lifts")
	require.NoError(t, tx.Commit())

	// Outage 2 makes the host dead again.
	dropped2 := s.dieAt(t, host)
	require.Equal(t, specHeldHost, s.state(t, parked, inboxes[0]))
	outage2Hold := s.clock.Now()
	assert.WithinDuration(t, outage2Hold, s.hostHeldAt(t, parked, inboxes[0]), 2*time.Hour,
		"the row is held from outage 2, not from outage 1")

	n, err := s.contacts.CancelExpiredHeld(ctx, s.clock.Now())
	require.NoError(t, err)
	assert.Zero(t, n, "held moments ago in outage 2: nothing is cancelled")
	s.hourlyPasses(t, host, dropped2, dropped2.Add(store.HostDropHoldWindow-time.Hour), nil)
	assert.Equal(t, specHeldHost, s.state(t, parked, inboxes[0]), "29 days into outage 2's hold: still held")
	s.hourlyPasses(t, host, dropped2, dropped2.Add(store.HostDropHoldWindow), nil)
	assert.Equal(t, specStale, s.h.shedRow(t, parked, inboxes[0], specStale),
		"held 30 days in outage 2 and a failed 1-month probe: cancelled host_dropped_stale")
}
