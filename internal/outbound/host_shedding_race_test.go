package outbound

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/store"
)

// The claim-time hold rechecks the host's drop under the host's contact
// lock (store.HoldClaimedOnDroppedHost): a Restore that commits while a
// worker is between its unlocked read of the host as dropped and the hold
// never strands the row held on a host that is no longer dropped. The row
// is delivered once. Without the racing Restore the row is held on the host
// and nothing is POSTed.
func TestHostShedding_RestoreRacingClaimHold(t *testing.T) {
	const (
		host     = "race.example"
		activity = "https://coves.social/ap/activity/shed-restore-race"
	)
	wantDelivered := shedRow{state: string(store.DeliveryStateDelivered)}
	for _, tc := range []struct {
		name        string
		restore     bool // the hook commits a Restore of race.example
		wantRow     shedRow
		wantPosts   []string
		wantDropped bool
	}{
		{
			name:      "restore commits between the dropped read and the hold",
			restore:   true,
			wantRow:   wantDelivered,
			wantPosts: []string{activity},
		},
		{
			name:        "no restore: the row is held on the host",
			wantRow:     wantHeldHost,
			wantPosts:   []string{},
			wantDropped: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			h := newGroupDeliveryHarness(t)
			contacts := store.NewHostContacts(h.conn)
			hosts := newPacingHosts(t, map[string]hostResponder{host: answer(http.StatusAccepted)})
			inbox := followInboxes(t, h, host, 1)[0]

			require.NoError(t, contacts.Drop(ctx, host, store.HostDropReasonDead, time.Now()))
			h.seedPending(t, activity, inbox, 0)
			require.Equal(t, wantPendingRow, h.shedRow(t, activity, inbox, wantPendingRow),
				"the delivery, written pending (as an enqueue that missed the host's lock writes it), waits for the claim")

			hookRan := 0
			w := h.worker(t, hosts.sender(), func(o *WorkerOptions) { o.HostContacts = contacts })
			w.beforeHostHold = func() {
				hookRan++
				if tc.restore {
					restored, err := contacts.Restore(ctx, host, time.Now())
					require.NoError(t, err)
					require.True(t, restored, "Restore restores the dead race.example")
				}
			}

			worked, err := w.DeliverNext(ctx)
			require.NoError(t, err)
			require.True(t, worked, "the worker claimed the delivery")
			require.Equal(t, 1, hookRan, "the worker read race.example as dropped and reached the hold")
			if tc.restore {
				drain(t, w)
			}

			got := []string{}
			for _, a := range hosts.at(host) {
				got = append(got, a.activityID)
			}
			assert.Equal(t, tc.wantPosts, got, "POSTs at race.example")
			assert.Equal(t, tc.wantRow, h.shedRow(t, activity, inbox, tc.wantRow), "the delivery")
			contact, found := hostContact(t, contacts, host)
			require.True(t, found, "race.example has a contact row")
			if tc.wantDropped {
				assert.Equal(t, store.HostDropReasonDead, contact.DropReason, "race.example stays dropped")
				return
			}
			assert.Nil(t, contact.DroppedAt, "race.example is not dropped")
		})
	}
}
