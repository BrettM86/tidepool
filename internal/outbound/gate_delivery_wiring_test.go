package outbound

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/hostgate"
	"tidepool/internal/store"
)

// DoD 1 and 2: the worker and the ap.Client it sends through share one
// recording gate. One Group delivery and one legacy delivery, to two
// different hosts, each take exactly one Delivery turn keyed by the inbox
// URL's host, granted with the may-create option and Done once (Success).
// No other turn of any class is taken for those POSTs: a turn the client
// took inside SendActivityAs would make the count two.
func TestGateDelivery_OneDeliveryTurnPerPost(t *testing.T) {
	const groupHost, legacyHost = "group-turn.example", "legacy-turn.example"
	g := newGateDeliveryWorld(t, groupHost, legacyHost)
	g.w = g.gateWorker(t, g.gate, func(o *WorkerOptions) {
		o.Sender = ap.NewClient(ap.ClientOptions{
			HTTPClient: &http.Client{Transport: hostRewrite{routes: g.peers.routes}},
			Gate:       g.gate,
		})
	})

	groupInbox := followInboxes(t, g.h, groupHost, 1)[0]
	legacyInbox := "https://" + legacyHost + "/c/tech/inbox"
	group := g.seedGroup(t, "gate-a1-group", groupInbox)
	legacy := g.seedLegacy(t, "gate-a1", legacyInbox)

	drain(t, g.w)

	for _, tc := range []struct {
		name, host, id, inbox string
	}{
		{name: "Group", host: groupHost, id: group, inbox: groupInbox},
		{name: "legacy", host: legacyHost, id: legacy, inbox: legacyInbox},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, 1, g.postsOf(tc.id), "one POST to %s", tc.host)
			assert.Equal(t, store.DeliveryStateDelivered, g.h.delivery(t, tc.id, tc.inbox).State)

			var granted, done []hostgate.TurnEvent
			for _, ev := range g.turnEvents() {
				if ev.Host != tc.host {
					continue
				}
				if ev.Done {
					done = append(done, ev)
				} else {
					granted = append(granted, ev)
				}
			}
			require.Len(t, granted, 1, "exactly one turn of any class granted on %s for its one POST: %+v", tc.host, granted)
			assert.Equal(t, hostgate.Delivery, granted[0].Class, "the turn is a Delivery turn")
			assert.True(t, granted[0].MayCreateRow, "the Delivery turn is taken with the may-create option")
			require.Len(t, done, 1, "the turn is Done exactly once: %+v", done)
			assert.Equal(t, hostgate.Delivery, done[0].Class)
			assert.Equal(t, hostgate.Success, done[0].Outcome, "an accepted POST is reported Success")
		})
	}
}
