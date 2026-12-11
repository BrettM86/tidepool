package outbound

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/federationmetrics"
	"tidepool/internal/store"
)

// Chunk 19: the worker records each Group-signed delivery's outcome per
// target host on the default federation metrics, and the fan-out lag of a
// delivered Group row. The metrics are process-wide, so each row reads
// before/after deltas and delivers to a host no other test uses.

// deliveryDelta is host's per-outcome counts in after less those in before,
// zero differences left out.
func deliveryDelta(before, after federationmetrics.Snapshot, host string) map[string]int64 {
	delta := map[string]int64{}
	for outcome, n := range after.Deliveries[host] {
		if d := n - before.Deliveries[host][outcome]; d != 0 {
			delta[outcome] = d
		}
	}
	return delta
}

func defaultSnapshot(t *testing.T) federationmetrics.Snapshot {
	t.Helper()
	return federationmetrics.DefaultSnapshot()
}

// B8: a Group-signed delivery records +1 of its outcome for its target host:
// delivered (with one fan-out lag sample of the delivery's age, aged ten
// minutes), retried on a transient failure, poisoned when a live host's
// refusal settles at MaxAttempts counted failures, cancelled at claim when
// the Group is not federating.
func TestGroupDelivery_RecordsFederationMetrics(t *testing.T) {
	rows := []struct {
		name        string
		host        string
		answer      error
		maxAttempts int // 0: the harness's budget
		arrange     func(t *testing.T, h *groupDeliveryHarness, acceptID, inbox string)
		// prime runs worker claims before the measured one.
		prime     func(t *testing.T, h *groupDeliveryHarness, w *Worker, clock *specClock, inbox string)
		wantState store.DeliveryState
		outcome   string
		wantLag   bool
	}{
		{name: "delivered", host: "metrics-delivered.test",
			arrange: func(t *testing.T, h *groupDeliveryHarness, acceptID, inbox string) {
				_, err := h.conn.ExecContext(context.Background(),
					`UPDATE outbound_deliveries SET created_at = now() - interval '10 minutes'
					  WHERE activity_id = $1 AND target_inbox = $2`, acceptID, inbox)
				require.NoError(t, err)
			},
			wantState: store.DeliveryStateDelivered, outcome: "delivered", wantLag: true},
		{name: "transient failure", host: "metrics-retried.test",
			answer:    ap.HTTPError{StatusCode: http.StatusServiceUnavailable},
			wantState: store.DeliveryStatePending, outcome: "retried"},
		{name: "permanent failure: a live host's 4xx refusal settled at the cap", host: "metrics-poisoned.test",
			answer:      ap.HTTPError{StatusCode: http.StatusBadRequest, Body: `{"error":"couldnt_find_object"}`},
			maxAttempts: 1,
			// The first refusal never counts; the host then accepts a Group
			// two Accept on another inbox, so the next refusal is the row's
			// first counted failure, the cap of 1.
			prime: func(t *testing.T, h *groupDeliveryHarness, w *Worker, clock *specClock, inbox string) {
				ctx := context.Background()
				worked, err := w.DeliverNext(ctx)
				require.NoError(t, err)
				require.True(t, worked)
				otherInbox := inbox + "/other"
				h.follow(t, gdGroupTwoDID, "https://metrics-poisoned.test/u/bob", otherInbox)
				accepted := h.enqueueAccept(t, gdGroupTwoDID, gdGroupTwoActorID,
					"https://coves.social/ap/activity/metrics-poisoned-accepted", "https://metrics-poisoned.test/u/bob", otherInbox)
				clock.advance(time.Minute)
				worked, err = w.DeliverNext(ctx)
				require.NoError(t, err)
				require.True(t, worked)
				require.Equal(t, store.DeliveryStateDelivered, h.delivery(t, accepted, otherInbox).State)
				clock.advance(2 * time.Hour)
			},
			wantState: store.DeliveryStatePoisoned, outcome: "poisoned"},
		{name: "cancelled at claim: Group not federating", host: "metrics-cancelled.test",
			arrange: func(t *testing.T, h *groupDeliveryHarness, _, _ string) {
				frozenAt := time.Now()
				require.NoError(t, h.hosted.SetFrozen(context.Background(), gdGroupOneDID, &frozenAt))
			},
			wantState: store.DeliveryStateCancelled, outcome: "cancelled"},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			h := newGroupDeliveryHarness(t)
			followerID := "https://" + row.host + "/u/alice"
			inbox := "https://" + row.host + "/inbox"
			h.follow(t, gdGroupOneDID, followerID, inbox)
			acceptID := h.enqueueAccept(t, gdGroupOneDID, gdGroupOneActorID,
				"https://coves.social/ap/activity/metrics-"+row.outcome, followerID, inbox)
			if row.arrange != nil {
				row.arrange(t, h, acceptID, inbox)
			}
			answer := row.answer
			sender := &fakeSender{respond: func(_ int, to string) error {
				if to != inbox {
					return nil
				}
				return answer
			}}
			clock := newSpecClock(time.Now())
			worker := h.worker(t, sender, func(o *WorkerOptions) {
				o.HostContacts = store.NewHostContacts(h.conn)
				o.Now = clock.Now
				if row.maxAttempts != 0 {
					o.MaxAttempts = row.maxAttempts
				}
			})
			if row.prime != nil {
				row.prime(t, h, worker, clock, inbox)
			}

			before := defaultSnapshot(t)
			worked, err := worker.DeliverNext(context.Background())
			require.NoError(t, err)
			require.True(t, worked)
			after := defaultSnapshot(t)
			require.Equal(t, row.wantState, h.delivery(t, acceptID, inbox).State, "setup: the delivery's outcome")

			assert.Equal(t, map[string]int64{row.outcome: 1}, deliveryDelta(before, after, row.host),
				"one %s recorded for %s", row.outcome, row.host)
			lagSamples := after.FanoutLag.Count - before.FanoutLag.Count
			if !row.wantLag {
				assert.Zero(t, lagSamples, "no fan-out lag sample")
				return
			}
			assert.Equal(t, int64(1), lagSamples, "one fan-out lag sample")
			lag := after.FanoutLag.TotalMilliseconds - before.FanoutLag.TotalMilliseconds
			assert.GreaterOrEqual(t, lag, int64(600000), "the sample is the delivery's ten-minute age")
			assert.Less(t, lag, int64(3600000), "the sample is the delivery's ten-minute age")
		})
	}
}

// I3: a delivery is counted under its inbox's lowercased host, never under
// the raw inbox URL; an inbox with no parseable host counts as unparseable.
func TestDeliveryMetricHost(t *testing.T) {
	for inbox, want := range map[string]string{
		"https://Lemmy.Example/inbox?secret=1": "lemmy.example",
		"https://piefed.example:8443/inbox":    "piefed.example",
		"::not a url":                          deliveryHostUnparseable,
		"/inbox/only/a/path":                   deliveryHostUnparseable,
		"":                                     deliveryHostUnparseable,
	} {
		assert.Equal(t, want, deliveryMetricHost(inbox), "inbox %q", inbox)
	}
}
