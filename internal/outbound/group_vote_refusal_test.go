package outbound

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/store"
)

// Final review r4 S12: Lemmy verifies an announced activity's inner one and
// answers its refusal (vote_not_allowed for a vote its community's settings
// refuse) to the Announce. A Group's Announce of a vote that the peer refuses
// vote_not_allowed is settled at once like a direct one: Lemmy recorded the
// id before refusing, so a retry would only meet the dedupe answer. A vote
// Undo's refusal is an ordinary counted failure
// (TestGroupVoteUndoRefusalSettlesAtTheCapAndCompletesTheRetraction).
func TestGroupVoteAnnounceRefusalIsTerminalAtOnce(t *testing.T) {
	const (
		announceID = "https://coves.social/ap/activity/group-vote-refused"
		voteID     = "https://coves.social/ap/activity/vote-refused"
		pageID     = "https://lemmy.test/post/1"
		voterID    = "https://coves.social/ap/actor/did:plc:gdvoter00000000000000000"
	)
	like := groupActivity(voteID, ap.TypeLike, voterID, &ap.Object{ID: pageID})
	for _, tc := range []struct {
		name      string
		innerKind string
		inner     *ap.Object
		answer    error
		wantClass string
	}{
		{name: "Announce{Like} refused vote_not_allowed", innerKind: ap.TypeLike, inner: like,
			answer:    httpErr(http.StatusBadRequest, `{"error":"vote_not_allowed","cause":"VoteNotAllowed"}`),
			wantClass: store.DeliveryClassVoteNotAllowed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			h := newGroupDeliveryHarness(t)
			inbox := followInboxes(t, h, "lemmy.test", 1)[0]
			payload, err := json.Marshal(groupActivity(announceID, ap.TypeAnnounce, gdGroupOneActorID, tc.inner))
			require.NoError(t, err)
			tx, err := h.conn.BeginTx(ctx, nil)
			require.NoError(t, err)
			require.NoError(t, h.enqueuer.EnqueueGroupAnnounce(ctx, tx, gdGroupOneDID, gdGroupOneActorID, "",
				&TranslatedActivity{ActivityID: announceID, Kind: ap.TypeAnnounce, InnerKind: tc.innerKind, Payload: payload},
				[]string{inbox}))
			require.NoError(t, tx.Commit())

			w := h.worker(t, &fakeSender{respond: func(int, string) error { return tc.answer }}, nil)
			worked, err := w.DeliverNext(ctx)
			require.NoError(t, err)
			require.True(t, worked)

			d := h.delivery(t, announceID, inbox)
			assert.Equal(t, store.DeliveryStatePoisoned, d.State, "the refusal is terminal on its first answer")
			assert.Equal(t, tc.wantClass, d.LastErrorClass)
		})
	}
}

// Final review r4 S29: a dry run rewrites nothing. A Group that stopped
// federating has its queued Accept parked as a dry run, not cancelled with
// its unconfirmed follower deleted.
func TestGroupDelivery_DryRunParksANonFederatingGroupsWork(t *testing.T) {
	const acceptID = "https://coves.social/ap/activity/dry-run-accept"
	ctx := context.Background()
	h := newGroupDeliveryHarness(t)
	h.follow(t, gdGroupOneDID, gdAliceID, gdAliceInbox)
	h.enqueueAccept(t, gdGroupOneDID, gdGroupOneActorID, acceptID, gdAliceID, gdAliceInbox)

	w := h.worker(t, &fakeSender{}, func(o *WorkerOptions) {
		o.NativeCommunityFederation = false
		o.Switches = &fakeSwitches{allow: true, dryRun: true}
	})
	worked, err := w.DeliverNext(ctx)
	require.NoError(t, err)
	require.True(t, worked)

	d := h.delivery(t, acceptID, gdAliceInbox)
	assert.Equal(t, store.DeliveryStatePending, d.State, "parked, not cancelled")
	assert.Equal(t, "dry_run", d.LastErrorClass)
	assert.Equal(t, 1, h.followerRows(t, gdGroupOneDID, gdAliceID), "the follower is not deleted")
}
