package outbound

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/store"
)

// The dead-host probe schedule and the 30-day hold (owner decision
// 2026-12-08: maintenance downtime is expected, a dead host never needs a
// manual re-enable, and deliveries may stop while it is down). A dead host
// is probed 72h after its drop, then 1 week, 2 weeks and 1 month after it,
// then every month. A verified inbound activity or an accepted delivery
// restores it at once. A non-owed held row is cancelled only once it has
// been held 30 days and a failure after that confirms the host dead.

const specMonth = 30 * 24 * time.Hour

// droppedAt is when host was dropped.
func (s *deliverySpecWorld) droppedAt(t *testing.T, host string) time.Time {
	t.Helper()
	var at time.Time
	require.NoError(t, s.h.conn.QueryRowContext(context.Background(),
		`SELECT fanout_dropped_at FROM instances WHERE host = $1`, host).Scan(&at))
	return at
}

// hourlyPasses runs the probe pass and the worker every hour until the
// fake clock reaches until, and returns the offsets from since of the
// passes in which host's nodeinfo was fetched. each, when set, runs after
// every pass.
func (s *deliverySpecWorld) hourlyPasses(t *testing.T, host string, since, until time.Time, each func()) []time.Duration {
	t.Helper()
	ctx := context.Background()
	var probes []time.Duration
	for s.clock.Now().Before(until) {
		s.clock.advance(time.Hour)
		gets := s.peers.getsTo(host)
		require.NoError(t, s.probe.RunOnce(ctx))
		if s.peers.getsTo(host) > gets {
			probes = append(probes, s.clock.Now().Sub(since).Round(time.Hour))
		}
		drain(t, s.w)
		if each != nil {
			each()
		}
	}
	return probes
}

// inboundRestore is what the inbox does for a verified inbound activity
// from host: it restores a dead host at once.
func (s *deliverySpecWorld) inboundRestore(t *testing.T, host string) {
	t.Helper()
	ctx := context.Background()
	dropped, err := s.contacts.RecordVerifiedInbound(ctx, host, s.clock.Now())
	require.NoError(t, err)
	require.True(t, dropped, "the inbound activity comes from a dead host")
	restored, err := s.contacts.Restore(ctx, host, s.clock.Now())
	require.NoError(t, err)
	require.True(t, restored)
}

// dieAt drives host dead through the worker: the first failure, then
// hourly retries until its failures span 72h.
func (s *deliverySpecWorld) dieAt(t *testing.T, host string) time.Time {
	t.Helper()
	s.step(t, time.Minute)
	s.retrySteps(t, specStepsToDead, false)
	require.Equal(t, "dead", s.dropReason(t, host), "the host is dead after 72h of failures")
	return s.droppedAt(t, host)
}

// Spec test 15: the probe schedule. No probe before 72h after the drop;
// probes at 72h, 1 week, 2 weeks, 1 month and 2 months; a verified inbound
// activity restores the host at once, and the next outage starts the
// schedule over.
func TestDeliverySpec_15_DeadHostProbeSchedule(t *testing.T) {
	const host = "probe-schedule.example"
	s := newDeliverySpecWorld(t, host)
	inbox := followInboxes(t, s.h, host, 1)[0]
	specOwedBan.enqueue(t, s, specActivity("t15-ban"), inbox)
	dropped := s.dieAt(t, host)

	probes := s.hourlyPasses(t, host, dropped, dropped.Add(2*specMonth+2*time.Hour), nil)
	assert.Equal(t, []time.Duration{72 * time.Hour, 7 * 24 * time.Hour, 14 * 24 * time.Hour, specMonth, 2 * specMonth},
		probes, "probes after the drop")

	s.inboundRestore(t, host)
	assert.Equal(t, "", s.dropReason(t, host), "a verified inbound activity restores the host at once")

	// The inbound restore restores eligibility only: the next failure
	// continues the outage and drops the host again at once. The schedule
	// starts over from that drop.
	s.step(t, time.Minute)
	require.Equal(t, "dead", s.dropReason(t, host), "the next failure drops the host again")
	dropped = s.droppedAt(t, host)
	probes = s.hourlyPasses(t, host, dropped, dropped.Add(8*24*time.Hour), nil)
	assert.Equal(t, []time.Duration{72 * time.Hour, 7 * 24 * time.Hour}, probes, "the schedule starts over at the next drop")
}

// enqueueComment enqueues Group one's Announce of a Create{Note} to inbox.
func (s *deliverySpecWorld) enqueueComment(t *testing.T, id, inbox string) {
	t.Helper()
	s.h.enqueueGroupActivity(t, groupActivity(id, ap.TypeAnnounce, gdGroupOneActorID,
		groupActivity(id+"/create", ap.TypeCreate, pacingAuthorActorID,
			&ap.Object{ID: id + "/note", Type: ap.TypeNote})), inbox)
}

// Spec test 16: a 2-week maintenance outage. The host comes back before
// its 2-week probe, which restores it (or a verified inbound activity
// restores it earlier), and every held post, comment and owed row is
// delivered, each line in order.
func TestDeliverySpec_16_TwoWeekMaintenanceDeliversEverything(t *testing.T) {
	const host = "maintenance.example"
	for _, viaInbound := range []bool{false, true} {
		name := "restored by the 2-week probe"
		if viaInbound {
			name = "restored by an inbound activity at day 10"
		}
		t.Run(name, func(t *testing.T) {
			s := newDeliverySpecWorld(t, host)
			inboxes := followInboxes(t, s.h, host, 2)
			post, comment, ban := specActivity("t16-post"), specActivity("t16-comment"), specActivity("t16-ban")
			other := specActivity("t16-other-post")
			specCreate.enqueue(t, s, post, inboxes[0])
			s.enqueueComment(t, comment, inboxes[0])
			specOwedBan.enqueue(t, s, ban, inboxes[0])
			specCreate.enqueue(t, s, other, inboxes[1])
			dropped := s.dieAt(t, host)
			sent := len(s.peers.postsTo(host, "/inbox/1"))

			back := dropped.Add(13 * 24 * time.Hour)
			if viaInbound {
				back = dropped.Add(10 * 24 * time.Hour)
			}
			s.hourlyPasses(t, host, dropped, back, nil)
			for _, id := range []string{post, comment, ban} {
				require.Equal(t, specHeldHost, s.state(t, id, inboxes[0]), "%s is held through the maintenance", id)
			}
			s.peers.setNodeinfo(host, true)
			s.peers.answerAll(http.StatusAccepted)
			if viaInbound {
				s.inboundRestore(t, host)
				drain(t, s.w)
			} else {
				probes := s.hourlyPasses(t, host, dropped, dropped.Add(14*24*time.Hour+time.Hour), nil)
				assert.Equal(t, []time.Duration{14 * 24 * time.Hour}, probes, "the 2-week probe finds the host back")
			}
			assert.Equal(t, "", s.dropReason(t, host), "the host is restored")
			for _, r := range []struct{ id, inbox string }{{post, inboxes[0]}, {comment, inboxes[0]}, {ban, inboxes[0]}, {other, inboxes[1]}} {
				assert.Equal(t, store.DeliveryStateDelivered, s.h.delivery(t, r.id, r.inbox).State, "%s is delivered", r.id)
			}
			assert.Equal(t, []string{post, comment, ban}, s.peers.postsTo(host, "/inbox/1")[sent:],
				"the line's held rows go out in order")
		})
	}
}

// Spec test 17: a 45-day outage. The held post and comment are cancelled
// host_dropped_stale only after the 1-month probe, past their 30 days,
// confirms the host dead. The owed ban is kept and delivered when the host
// returns.
func TestDeliverySpec_17_FortyFiveDayOutageExpiresOnlyAfterTheMonthProbe(t *testing.T) {
	const host = "long-outage.example"
	s := newDeliverySpecWorld(t, host)
	inboxes := followInboxes(t, s.h, host, 2)
	post, comment, ban := specActivity("t17-post"), specActivity("t17-comment"), specActivity("t17-ban")
	specCreate.enqueue(t, s, post, inboxes[0])
	s.enqueueComment(t, comment, inboxes[1])
	specOwedBan.enqueue(t, s, ban, inboxes[0])
	dropped := s.dieAt(t, host)
	heldAt := s.hostHeldAt(t, post, inboxes[0])

	var cancelledAt time.Duration
	s.hourlyPasses(t, host, dropped, dropped.Add(45*24*time.Hour), func() {
		if cancelledAt == 0 && s.state(t, post, inboxes[0]).state == string(store.DeliveryStateCancelled) {
			cancelledAt = s.clock.Now().Sub(dropped).Round(time.Hour)
		}
	})
	assert.Equal(t, specMonth, cancelledAt, "the post is cancelled at the 1-month probe, no earlier")
	assert.True(t, !heldAt.After(dropped), "the post was held at the drop")
	for _, r := range []struct{ id, inbox string }{{post, inboxes[0]}, {comment, inboxes[1]}} {
		assert.Equal(t, specStale, s.h.shedRow(t, r.id, r.inbox, specStale), "%s is cancelled host_dropped_stale", r.id)
	}
	assert.Equal(t, specHeldHost, s.state(t, ban, inboxes[0]), "the owed ban is kept")

	s.peers.answerAll(http.StatusAccepted)
	s.inboundRestore(t, host)
	drain(t, s.w)
	assert.Equal(t, store.DeliveryStateDelivered, s.h.delivery(t, ban, inboxes[0]).State, "the owed ban is delivered on return")
}
