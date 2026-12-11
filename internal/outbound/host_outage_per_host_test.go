package outbound

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/store"
)

// A host outage is the host's, not a row's (docs/PROTOCOL.md "Group delivery retry, outage and settle"): a
// Group delivery's failure counts only when its host accepted a delivery
// after the row's previous failure. A live host that keeps refusing one
// activity settles it at MaxAttempts counted failures, an owed kind
// cancelled host_refused with nothing recorded owed; a host that accepts
// nothing is dead at 72h and holds its owed rows until its Restore.

// outageBanRecord is the ban record of the owed bans these tests enqueue.
const outageBanRecord = "at://" + gdGroupOneDID + "/social.coves.community.ban/3koutage"

// enqueueOutageBan enqueues Group one's Announce of a ban's Block of the
// ban record outageBanRecord, id id, to inbox and returns id.
func enqueueOutageBan(t *testing.T, h *groupDeliveryHarness, id, inbox string) string {
	t.Helper()
	payload, err := json.Marshal(groupActivity(id, ap.TypeAnnounce, gdGroupOneActorID,
		groupActivity(id+"/block", ap.TypeBlock, "https://coves.social/ap/actor/did:tidepool:moderation",
			&ap.Object{ID: "https://remote.example/u/banned"})))
	require.NoError(t, err)
	return h.enqueueOwedAnnounce(t, &TranslatedActivity{ActivityID: id, Kind: ap.TypeAnnounce,
		InnerKind: store.InnerKindModerationBlock, Payload: payload, ObjectATURI: outageBanRecord}, inbox)
}

// owedBanMarkers counts the owed markers of outageBanRecord.
func owedBanMarkers(t *testing.T, h *groupDeliveryHarness) int {
	t.Helper()
	var n int
	require.NoError(t, h.conn.QueryRowContext(context.Background(), `
		SELECT count(*) FROM hosted_community_moderation_owed
		WHERE community_did = $1 AND record_uri = $2`, gdGroupOneDID, outageBanRecord).Scan(&n))
	return n
}

// groupDeleteMarked reports whether Group one's Delete{Group} still reads
// as enqueued (group_delete_enqueued_at set): the owed-Delete retry does
// not send it again.
func groupDeleteMarked(t *testing.T, h *groupDeliveryHarness) bool {
	t.Helper()
	var marked bool
	require.NoError(t, h.conn.QueryRowContext(context.Background(),
		`SELECT group_delete_enqueued_at IS NOT NULL FROM hosted_communities WHERE did = $1`, gdGroupOneDID).Scan(&marked))
	return marked
}

// refuseRound runs round n of a live host's refusal: the clock moves to the
// refused row's next retry (a minute in for round 1), the worker drains,
// and a minute later the host accepts a Group two Accept on acceptInbox. So
// every failure of the refused row after its first counts.
func refuseRound(t *testing.T, s *deliverySpecWorld, acceptInbox, tag string, n int) {
	t.Helper()
	if n == 1 {
		s.step(t, time.Minute)
	} else {
		s.step(t, specRetryStep)
	}
	s.acceptOn(t, acceptInbox, specActivity(fmt.Sprintf("%s-accepted-%d", tag, n)))
}

// acceptOn has the host of inbox, a Group two follower inbox, accept a
// delivery a minute on: a Group two Accept id is queued to inbox and the
// worker drains.
func (s *deliverySpecWorld) acceptOn(t *testing.T, inbox, id string) {
	t.Helper()
	s.clock.advance(time.Minute)
	s.h.enqueueAccept(t, gdGroupTwoDID, gdGroupTwoActorID, id, acceptFollower(inbox), inbox)
	drain(t, s.w)
	require.Equal(t, store.DeliveryStateDelivered, s.h.delivery(t, id, inbox).State,
		"the host accepts %s", id)
}

// acceptFollower is the Group two follower whose inbox is inbox, for
// refuseRound's accepted deliveries.
func acceptFollower(inbox string) string { return "https://" + hostOf(inbox) + "/u/accepts" }

// The refusal of an owed kind by a live host: cancelled host_refused at
// MaxAttempts counted failures with no owed marker (resending will not
// change the host's answer), logged at Warn once, never revived by the owed
// replay, and the line behind it drains.
func TestHostOutage_RefusedOwedKindIsCancelledHostRefused(t *testing.T) {
	const host = "refuses-one-ban.example"
	for _, tc := range []struct {
		name    string
		enqueue func(t *testing.T, h *groupDeliveryHarness, inbox string) string
		notOwed func(t *testing.T, h *groupDeliveryHarness)
		revive  func(t *testing.T, tx *sql.Tx, activityID, inbox string)
		// next queues a Create behind the owed row on its line (a deleted
		// Group's Create is cancelled at claim, so not for Delete{Group}).
		next bool
	}{
		{
			name: "ban",
			next: true,
			enqueue: func(t *testing.T, h *groupDeliveryHarness, inbox string) string {
				return enqueueOutageBan(t, h, "https://coves.social/ap/activity/refused-ban", inbox)
			},
			notOwed: func(t *testing.T, h *groupDeliveryHarness) {
				assert.Zero(t, owedBanMarkers(t, h), "no owed marker: the replay does not send it again")
			},
			revive: func(t *testing.T, tx *sql.Tx, _, inbox string) {
				revived, err := store.ReviveModerationAnnouncesTx(context.Background(), tx, gdGroupOneDID, outageBanRecord,
					[]string{inbox}, time.Now())
				require.NoError(t, err)
				assert.Zero(t, revived, "the owed replay does not revive a refused row")
			},
		},
		{
			name: "Delete{Group}",
			enqueue: func(t *testing.T, h *groupDeliveryHarness, inbox string) string {
				return h.enqueueGroupDelete(t, "https://coves.social/ap/activity/refused-group-delete", inbox)
			},
			notOwed: func(t *testing.T, h *groupDeliveryHarness) {
				assert.True(t, groupDeleteMarked(t, h), "the Delete{Group} stays marked enqueued: not re-sent")
			},
			revive: func(t *testing.T, tx *sql.Tx, activityID, inbox string) {
				require.NoError(t, store.ReviveGroupNotFederatingTx(context.Background(), tx, activityID, []string{inbox}))
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const nextID = "https://coves.social/ap/activity/refused-next"
			ctx := context.Background()
			s := newDeliverySpecWorld(t, host)
			var logs bytes.Buffer
			s.w = s.worker(t, func(o *WorkerOptions) {
				o.Logger = slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelWarn}))
			})
			inboxes := followInboxes(t, s.h, host, 2)
			s.h.follow(t, gdGroupTwoDID, acceptFollower(inboxes[1]), inboxes[1])
			activityID := tc.enqueue(t, s.h, inboxes[0])
			if tc.next {
				s.h.seedPending(t, nextID, inboxes[0], 0)
				require.Equal(t, s.h.delivery(t, activityID, inboxes[0]).OrderingKey, s.h.delivery(t, nextID, inboxes[0]).OrderingKey,
					"setup: both rows are on one (Group, inbox) line")
			}
			s.peers.refuseOnly(activityID, http.StatusBadRequest)

			for round := 1; round <= 8; round++ {
				refuseRound(t, s, inboxes[1], "refused-owed", round)
			}
			assert.Equal(t, specPending, s.state(t, activityID, inboxes[0]), "7 counted failures do not settle it")
			refuseRound(t, s, inboxes[1], "refused-owed", 9)

			want := shedRow{state: string(store.DeliveryStateCancelled), errorClass: store.CancelClassHostRefused}
			assert.Equal(t, want, s.h.shedRow(t, activityID, inboxes[0], want), "cancelled host_refused, not poisoned")
			tc.notOwed(t, s.h)
			assert.Equal(t, 1, strings.Count(logs.String(), "cancelled host_refused"), "logged once: %s", logs.String())
			assert.Contains(t, logs.String(), "level=WARN")

			if tc.next {
				assert.Equal(t, store.DeliveryStateDelivered, s.h.delivery(t, nextID, inboxes[0]).State,
					"the line behind a refused row drains")
			}
			posts := len(s.peers.postsTo(host, "/inbox/1"))

			tx, err := s.h.conn.BeginTx(ctx, nil)
			require.NoError(t, err)
			tc.revive(t, tx, activityID, inboxes[0])
			require.NoError(t, tx.Commit())
			assert.Equal(t, want, s.h.shedRow(t, activityID, inboxes[0], want), "still cancelled after the owed replay's revive")
			s.step(t, specRetryStep)
			assert.Equal(t, 1, strings.Count(logs.String(), "cancelled host_refused"), "still logged once")
			assert.Len(t, s.peers.postsTo(host, "/inbox/1"), posts, "nothing re-sent")
		})
	}
}

// An owed kind whose host accepts nothing is held on its host once the host
// is dead (72h of failures), with the rest of the host's line, never
// cancelled or recorded owed: the drop is logged at Warn naming the host,
// the owed replay does not revive the row, and nothing goes out until the
// host's Restore, which sends it first, then the line behind it.
func TestHostOutage_OwedKindOnADeadHostIsHeldUntilRestore(t *testing.T) {
	const host = "outage-owed.example"
	for _, tc := range []struct {
		name    string
		enqueue func(t *testing.T, h *groupDeliveryHarness, inbox string) string
		notOwed func(t *testing.T, h *groupDeliveryHarness)
		revive  func(t *testing.T, tx *sql.Tx, activityID, inbox string)
		// next queues a Create behind the owed row on its line (a deleted
		// Group's Create is cancelled at claim, so not for Delete{Group}).
		next bool
	}{
		{
			name: "ban",
			next: true,
			enqueue: func(t *testing.T, h *groupDeliveryHarness, inbox string) string {
				return enqueueOutageBan(t, h, "https://coves.social/ap/activity/outage-held-ban", inbox)
			},
			notOwed: func(t *testing.T, h *groupDeliveryHarness) {
				assert.Zero(t, owedBanMarkers(t, h), "held, not recorded owed")
			},
			revive: func(t *testing.T, tx *sql.Tx, _, inbox string) {
				revived, err := store.ReviveModerationAnnouncesTx(context.Background(), tx, gdGroupOneDID, outageBanRecord,
					[]string{inbox}, time.Now())
				require.NoError(t, err)
				assert.Zero(t, revived)
			},
		},
		{
			name: "Delete{Group}",
			enqueue: func(t *testing.T, h *groupDeliveryHarness, inbox string) string {
				return h.enqueueGroupDelete(t, "https://coves.social/ap/activity/outage-held-group-delete", inbox)
			},
			notOwed: func(t *testing.T, h *groupDeliveryHarness) {
				assert.True(t, groupDeleteMarked(t, h), "held, not recorded owed")
			},
			revive: func(t *testing.T, tx *sql.Tx, activityID, inbox string) {
				require.NoError(t, store.ReviveGroupNotFederatingTx(context.Background(), tx, activityID, []string{inbox}))
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const nextID = "https://coves.social/ap/activity/outage-held-next"
			ctx := context.Background()
			s := newDeliverySpecWorld(t, host)
			var logs bytes.Buffer
			s.w = s.worker(t, func(o *WorkerOptions) {
				o.Logger = slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelWarn}))
			})
			inbox := followInboxes(t, s.h, host, 1)[0]
			activityID := tc.enqueue(t, s.h, inbox)
			if tc.next {
				s.h.seedPending(t, nextID, inbox, 0)
			}

			s.step(t, time.Minute)
			s.retrySteps(t, specStepsToDead, false)
			assert.Equal(t, "dead", s.dropReason(t, host), "72h of failures: the host is dead")
			assert.Equal(t, specHeldHost, s.state(t, activityID, inbox), "held on its host")
			want := []string{activityID}
			if tc.next {
				assert.Equal(t, specHeldHost, s.state(t, nextID, inbox), "the line behind it is held with it")
				want = append(want, nextID)
			}
			tc.notOwed(t, s.h)
			assert.Contains(t, logs.String(), "level=WARN")
			assert.Contains(t, logs.String(), "host="+host)
			assert.Contains(t, logs.String(), "dropped")

			tx, err := s.h.conn.BeginTx(ctx, nil)
			require.NoError(t, err)
			tc.revive(t, tx, activityID, inbox)
			require.NoError(t, tx.Commit())
			assert.Equal(t, specHeldHost, s.state(t, activityID, inbox), "the owed replay does not revive it")
			tried := len(s.peers.postsTo(host, "/inbox/1"))
			s.step(t, specRetryStep)
			assert.Len(t, s.peers.postsTo(host, "/inbox/1"), tried, "nothing goes out before the Restore")

			s.peers.answerAll(http.StatusAccepted)
			restored, err := s.contacts.Restore(ctx, host, s.clock.Now())
			require.NoError(t, err)
			require.True(t, restored)
			drain(t, s.w)
			assert.Equal(t, want, s.peers.postsTo(host, "/inbox/1")[tried:],
				"the Restore sends the held owed row, then the line behind it")
		})
	}
}

// R8-1: a Restore never rewrites a delivery's seq. One that clears nothing
// (a probe of a live host) leaves a pending row's seq as it was.
func TestHostRestore_ThatClearsNothingResequencesNothing(t *testing.T) {
	const (
		host       = "restore-nothing.example"
		activityID = "https://coves.social/ap/activity/restore-nothing"
	)
	ctx := context.Background()
	h := newGroupDeliveryHarness(t)
	contacts := store.NewHostContacts(h.conn)
	inbox := followInboxes(t, h, host, 1)[0]
	h.seedPending(t, activityID, inbox, 0)
	before := h.delivery(t, activityID, inbox).Seq

	restored, err := contacts.Restore(ctx, host, time.Now())
	require.NoError(t, err)
	require.False(t, restored)
	assert.Equal(t, before, h.delivery(t, activityID, inbox).Seq, "a Restore that clears nothing keeps the seq")
}

// R8-1: an enqueue that could not take the host's contact lock writes its
// row pending without waiting. A Restore that runs while that row is not
// yet committed releases the held rows ahead of it: the row it cannot see
// still goes out after them.
func TestHostRestore_AnUncommittedEnqueueStaysBehindTheRowsTheRestoreReleases(t *testing.T) {
	const (
		host     = "restore-race.example"
		createID = "https://coves.social/ap/activity/restore-race-create"
		deleteID = "https://coves.social/ap/activity/restore-race-delete"
	)
	ctx := context.Background()
	h := newGroupDeliveryHarness(t)
	contacts := store.NewHostContacts(h.conn)
	inbox := followInboxes(t, h, host, 1)[0]
	h.seedPending(t, createID, inbox, 0)
	require.NoError(t, contacts.Drop(ctx, host, store.HostDropReasonDead, time.Now()))
	require.Equal(t, wantHeldHost, h.shedRow(t, createID, inbox, wantHeldHost))

	// The Delete's enqueue has written its row and not committed.
	payload, err := json.Marshal(pacingAnnounce(deleteID, ap.TypeDelete, deleteID+"/delete", createID+"/page"))
	require.NoError(t, err)
	enqueue, err := h.conn.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = enqueue.Rollback() }()
	require.NoError(t, h.enqueuer.EnqueueGroupAnnounce(ctx, enqueue, gdGroupOneDID, gdGroupOneActorID, "",
		&TranslatedActivity{ActivityID: deleteID, Kind: ap.TypeAnnounce, InnerKind: ap.TypeDelete, Payload: payload},
		[]string{inbox}))

	_, err = contacts.RecordVerifiedInbound(ctx, host, time.Now())
	require.NoError(t, err)
	restored, err := contacts.Restore(ctx, host, time.Now())
	require.NoError(t, err)
	require.True(t, restored)
	require.NoError(t, enqueue.Commit())

	sender := &fakeSender{}
	w := h.worker(t, sender, func(o *WorkerOptions) { o.HostContacts = contacts })
	for range 2 {
		worked, err := w.DeliverNext(ctx)
		require.NoError(t, err)
		require.True(t, worked)
	}
	assert.Equal(t, []string{createID, deleteID}, postedIDs(t, sender), "the Create goes out before its Delete")
}
