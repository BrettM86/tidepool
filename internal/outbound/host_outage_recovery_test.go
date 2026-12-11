package outbound

import (
	"context"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/store"
)

// A Group delivery's failure counts only when its host accepted a delivery
// after the row's previous failure (docs/PROTOCOL.md "Group delivery retry, outage and settle"; design
// note D3). Every POST here crosses real HTTP to a spec peer on the fake clock.

// Final review r11 Suggestion 7: a Lemmy dedupe answer that settles a Group
// delivery delivered (its earlier POST got no answer) is an accepted
// delivery for its host's contact clocks, not a failure.
func TestHostOutage_DedupeAnswerIsAnAcceptedDeliveryForTheHost(t *testing.T) {
	const (
		host       = "dedupes.example"
		activityID = "https://coves.social/ap/activity/dedupe-host"
	)
	ctx := context.Background()
	h := newGroupDeliveryHarness(t)
	contacts := store.NewHostContacts(h.conn)
	inbox := followInboxes(t, h, host, 1)[0]
	h.seedPending(t, activityID, inbox, 0)
	_, err := h.conn.ExecContext(ctx,
		`UPDATE outbound_deliveries SET unanswered_posts = 1 WHERE activity_id = $1`, activityID)
	require.NoError(t, err)

	w := h.worker(t, &fakeSender{respond: func(int, string) error {
		return httpErr(http.StatusBadRequest, lemmyDedupeBody10)
	}}, func(o *WorkerOptions) { o.HostContacts = contacts })
	worked, err := w.DeliverNext(ctx)
	require.NoError(t, err)
	require.True(t, worked)
	d := h.delivery(t, activityID, inbox)
	require.Equal(t, store.DeliveryStateDelivered, d.State)
	require.Equal(t, store.DeliveryClassDuplicate, d.LastErrorClass)

	contact, found := hostContact(t, contacts, host)
	require.True(t, found)
	assert.NotNil(t, contact.LastDeliveryAt, "the dedupe is recorded as an accepted delivery")
	assert.Nil(t, contact.FirstFailureAt, "the dedupe is not recorded as a failure")
	assert.Nil(t, contact.DroppedAt, "the dedupe drops nothing")
}

// Two rows a live host refuses, on two lines, both settle at the cap while
// the host accepts a third line's deliveries between their failures. One
// row's failure puts the host in an outage, yet the other row's failure in
// the same round still counts: each row counts against the host's accepts
// since its own previous failure. The owed ban is cancelled host_refused,
// the Create poisoned, both after MaxAttempts + 1 failures, and their lines
// drain.
func TestHostOutage_TwoRefusedRowsOnALiveHostBothSettleAtTheCap(t *testing.T) {
	const host = "two-refused.example"
	s := newDeliverySpecWorld(t, host)
	s.w = s.worker(t, func(o *WorkerOptions) { o.MaxAttempts = 3 })
	inboxes := followInboxes(t, s.h, host, 3)
	s.h.follow(t, gdGroupTwoDID, acceptFollower(inboxes[2]), inboxes[2])
	ban := enqueueOutageBan(t, s.h, specActivity("two-refused-ban"), inboxes[0])
	create := specActivity("two-refused-create")
	s.h.seedPending(t, create, inboxes[1], 0)
	s.peers.setRespond(func(_, _, id string) (int, string) {
		if id == ban || id == create {
			return http.StatusServiceUnavailable, ""
		}
		return http.StatusAccepted, ""
	})

	for round := 1; round <= 3; round++ {
		refuseRound(t, s, inboxes[2], "two-refused", round)
	}
	assert.Equal(t, specPending, s.state(t, ban, inboxes[0]), "2 counted failures do not settle the ban")
	assert.Equal(t, specPending, s.state(t, create, inboxes[1]), "2 counted failures do not settle the Create")
	refuseRound(t, s, inboxes[2], "two-refused", 4)

	wantBan := shedRow{state: string(store.DeliveryStateCancelled), errorClass: store.CancelClassHostRefused}
	assert.Equal(t, wantBan, s.h.shedRow(t, ban, inboxes[0], wantBan), "the refused owed ban is cancelled host_refused")
	wantCreate := shedRow{state: string(store.DeliveryStatePoisoned), errorClass: store.DeliveryClass5xx}
	assert.Equal(t, wantCreate, s.h.shedRow(t, create, inboxes[1], wantCreate), "the refused Create is poisoned")
	assert.Len(t, s.peers.statusesOf(ban), 4, "the ban settles after MaxAttempts + 1 failures")
	assert.Len(t, s.peers.statusesOf(create), 4, "the Create settles after MaxAttempts + 1 failures")
	assert.Zero(t, owedBanMarkers(t, s.h), "nothing is recorded owed")

	for i, inbox := range inboxes[:2] {
		next := specActivity(fmt.Sprintf("two-refused-next-%d", i))
		s.h.seedPending(t, next, inbox, 0)
		drain(t, s.w)
		assert.Equal(t, store.DeliveryStateDelivered, s.h.delivery(t, next, inbox).State,
			"the line behind the settled row drains")
	}
}

// A failure with no accept since the row's previous one does not count and
// does not reset the counted ones. A host that accepts another line's
// delivery only every third retry interval refuses one row: the failure
// right after each accepted delivery counts, the two after it do not, and
// the row settles at the cap (Create poisoned, owed ban cancelled
// host_refused) at its third counted failure.
func TestHostOutage_RefusalOnAHostThatAcceptsRarelySettlesAtTheCap(t *testing.T) {
	const host = "rarely-accepts.example"
	for _, tc := range []struct {
		kind specKind
		want shedRow
	}{
		{kind: specOwedBan, want: shedRow{state: string(store.DeliveryStateCancelled), errorClass: store.CancelClassHostRefused}},
		{kind: specCreate, want: shedRow{state: string(store.DeliveryStatePoisoned), errorClass: store.DeliveryClass5xx}},
	} {
		t.Run(tc.kind.name, func(t *testing.T) {
			s := newDeliverySpecWorld(t, host)
			s.w = s.worker(t, func(o *WorkerOptions) { o.MaxAttempts = 3 })
			inboxes := followInboxes(t, s.h, host, 2)
			s.h.follow(t, gdGroupTwoDID, acceptFollower(inboxes[1]), inboxes[1])
			row := specActivity("rarely-row")
			tc.kind.enqueue(t, s, row, inboxes[0])
			s.peers.refuseOnly(row, http.StatusServiceUnavailable)

			for round := 1; round <= 15 && s.state(t, row, inboxes[0]) == specPending; round++ {
				if round == 1 {
					s.step(t, time.Minute)
				} else {
					s.step(t, specRetryStep)
				}
				if round%3 == 1 {
					s.acceptOn(t, inboxes[1], specActivity(fmt.Sprintf("rarely-accepted-%d", round)))
				}
			}
			assert.Equal(t, tc.want, s.h.shedRow(t, row, inboxes[0], tc.want),
				"a refusal settles at the cap though the host accepts only every third interval")
			// Round 1 is the row's first failure; rounds 2, 5 and 8 follow an
			// accepted delivery and count, the third reaching the cap of 3.
			assert.Len(t, s.peers.statusesOf(row), 8, "the row settles at its third counted failure")
			s.assertCounted(t, row, inboxes[0], 3, "only the failures right after an accept counted")
			assert.Zero(t, owedBanMarkers(t, s.h), "nothing is recorded owed")
		})
	}
}
