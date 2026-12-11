package outbound

import (
	"context"
	"fmt"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/store"
	"tidepool/internal/testutil"
)

// An owed kind whose host answers the dedupe body after an earlier
// rejection is terminal, as every owed settle is: cancelled host_refused,
// with nothing recorded owed and the settle counted, never poisoned.
func TestGroupDedupeAfterRejection_OwedKindIsCancelledHostRefused(t *testing.T) {
	const host = "dedupe-owed.example"
	h := newGroupDeliveryHarness(t)
	testutil.TruncateIfExists(t, h.conn, "hosted_community_moderation_owed")
	clock := newSpecClock(time.Now())
	hosts := newPacingHosts(t, map[string]hostResponder{
		host: func(w http.ResponseWriter, _ *http.Request, n int) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			if n == 1 {
				_, _ = fmt.Fprint(w, `{"error":"invalid_community"}`)
				return
			}
			_, _ = fmt.Fprint(w, `{"error":"unknown","message":""}`)
		},
	})
	inbox := followInboxes(t, h, host, 1)[0]
	id := "https://coves.social/ap/activity/dedupe-owed-ban"
	enqueueOutageBan(t, h, id, inbox)
	w := h.worker(t, hosts.sender(), func(o *WorkerOptions) {
		o.HostContacts = store.NewHostContacts(h.conn)
		o.Now = clock.Now
		o.HostRate = 1000
	})
	settled := MetricGroupSettledHostRefused.Value()

	clock.advance(time.Minute)
	drain(t, w)
	clock.advance(specRetryStep)
	drain(t, w)

	require.Len(t, hosts.at(host), 2, "a 400, then the dedupe answer")
	want := shedRow{state: string(store.DeliveryStateCancelled), errorClass: store.CancelClassHostRefused}
	assert.Equal(t, want, h.shedRow(t, id, inbox, want), "the owed ban is cancelled host_refused, not poisoned")
	assert.Zero(t, owedBanMarkers(t, h), "a host_refused cancel records nothing owed")
	assert.Equal(t, settled+1, MetricGroupSettledHostRefused.Value(), "the settle is counted")
}

// A 429 holds the POSTs of a Run loop already waiting in place for the
// host's next slot: the waiter parks until the hold passes instead of
// POSTing inside the peer's Retry-After.
func TestHostPacing_TooManyRequestsHoldsAWaitingPost(t *testing.T) {
	const (
		host       = "waiter.example"
		announceID = "https://coves.social/ap/activity/pacing-429-waiter-announce"
	)
	h := newGroupDeliveryHarness(t)
	hosts := newPacingHosts(t, map[string]hostResponder{
		host: func(w http.ResponseWriter, _ *http.Request, n int) {
			if n == 1 {
				// Answered after the second Run loop started waiting for
				// the host's next slot, one second after the first POST.
				time.Sleep(300 * time.Millisecond)
				w.Header().Set("Retry-After", "5")
				w.WriteHeader(http.StatusTooManyRequests)
				return
			}
			w.WriteHeader(http.StatusAccepted)
		},
	})
	inboxes := followInboxes(t, h, host, 2)
	h.enqueueGroupActivity(t, pacingAnnounce(announceID, ap.TypeCreate,
		"https://coves.social/ap/activity/pacing-429-waiter-create", "https://coves.social/ap/object/pacing-429-waiter-page"),
		inboxes...)
	w := h.worker(t, hosts.sender(), func(o *WorkerOptions) {
		o.HostRate = 1
		o.HostContacts = store.NewHostContacts(h.conn)
	})
	runWorkers(t, w, 2)

	require.True(t, within(5*time.Second, func() bool { return len(hosts.at(host)) >= 1 }), "the first POST is sent")
	time.Sleep(2500 * time.Millisecond)
	assert.Len(t, hosts.at(host), 1, "no POST reaches the host inside the 429's Retry-After")
}

// flakyAcceptContacts fails the first fails RecordDeliverySuccess calls, as
// a database blip does.
type flakyAcceptContacts struct {
	store.HostContacts
	fails atomic.Int32
}

func (f *flakyAcceptContacts) RecordDeliverySuccess(ctx context.Context, host string, at time.Time) error {
	if f.fails.Add(-1) >= 0 {
		return fmt.Errorf("record delivery success: connection reset")
	}
	return f.HostContacts.RecordDeliverySuccess(ctx, host, at)
}

// An accepted delivery whose first write fails is written again: a lost
// accept would keep the host's outage clock running.
func TestRecordAccepted_RetriesAFailedWrite(t *testing.T) {
	const host = "accept-retry.example"
	s := newDeliverySpecWorld(t, host)
	flaky := &flakyAcceptContacts{HostContacts: s.contacts}
	flaky.fails.Store(1)
	s.w = s.worker(t, func(o *WorkerOptions) { o.HostContacts = flaky })
	inbox := followInboxes(t, s.h, host, 1)[0]
	row := specActivity("accept-retry")
	specCreate.enqueue(t, s, row, inbox)

	s.step(t, time.Minute) // a 503: the host is in an outage
	contact, found, err := s.contacts.Get(context.Background(), host)
	require.NoError(t, err)
	require.True(t, found)
	require.NotNil(t, contact.FirstFailureAt, "the 503 starts an outage")

	s.peers.answerAll(http.StatusAccepted)
	s.step(t, specRetryStep)
	require.Equal(t, store.DeliveryStateDelivered, s.h.delivery(t, row, inbox).State)
	contact, _, err = s.contacts.Get(context.Background(), host)
	require.NoError(t, err)
	assert.Nil(t, contact.FirstFailureAt, "the accept, written on its second try, ends the outage")
	assert.NotNil(t, contact.LastDeliveryAt, "the accept is recorded")
}

// An accepted delivery to a dead host commits its clocks before the restore:
// a restore that cannot finish (here it waits on a locked held row until its
// deadline) does not lose the accept, so the outage clock stops.
func TestRecordDeliverySuccess_ClocksCommitBeforeTheRestore(t *testing.T) {
	const host = "accept-restore.example"
	ctx := context.Background()
	s := newDeliverySpecWorld(t, host)
	inbox := followInboxes(t, s.h, host, 1)[0]
	row := specActivity("accept-restore")
	specCreate.enqueue(t, s, row, inbox)
	s.step(t, time.Minute)
	s.retrySteps(t, specStepsToDead, false)
	require.Equal(t, "dead", s.dropReason(t, host))
	require.Equal(t, specHeldHost, s.state(t, row, inbox))

	locker, err := s.h.conn.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = locker.Rollback() }()
	_, err = locker.ExecContext(ctx, `SELECT 1 FROM outbound_deliveries WHERE activity_id = $1 FOR UPDATE`, row)
	require.NoError(t, err)

	short, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()
	at := s.clock.Now()
	_ = s.contacts.RecordDeliverySuccess(short, host, at)
	require.NoError(t, locker.Rollback())

	contact, _, err := s.contacts.Get(ctx, host)
	require.NoError(t, err)
	assert.Nil(t, contact.FirstFailureAt, "the accept's clocks are committed although the restore did not finish")
	if assert.NotNil(t, contact.LastDeliveryAt) {
		assert.WithinDuration(t, at, *contact.LastDeliveryAt, time.Millisecond)
	}
}
