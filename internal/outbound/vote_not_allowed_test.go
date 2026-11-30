package outbound

import (
	"context"
	"database/sql"
	stderrors "errors"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/store"
)

// Lemmy 1.0's vote_not_allowed (G3): Vote::receive refuses a vote the
// community's vote settings do not allow (lemmy-1.0 crates/apub/activities/
// src/voting/vote.rs:72), and check_vote_settings first removes any previous
// vote of that person on the item (crates/api/api_utils/src/utils.rs:342-392).
// The body is internal/ap/testdata/lemmy-1.0.0-beta.3/err_vote_not_allowed.json.
const lemmyVoteNotAllowedBody = `{"error":"vote_not_allowed","cause":"VoteNotAllowed"}`

const vnaSubjectAPID = "https://lemmy.world/post/1"

var vnaSubjectATURI = "at://" + wCommunityDID + "/social.coves.community.postv2/3lzpost"

func vnaVotePayload(kind, activityID string) []byte {
	return []byte(fmt.Sprintf(`{"id":%q,"type":%q,"actor":%q,"object":%q}`,
		activityID, kind, wActorID, vnaSubjectAPID))
}

func vnaVoteState(t *testing.T, conn *sql.DB, voteATURI string) store.DeliveredState {
	t.Helper()
	vote, err := store.NewOutboundVotes(conn).GetByATURI(context.Background(), voteATURI)
	require.NoError(t, err)
	return vote.DeliveredState
}

// vnaSeedDeliveredVote writes an earlier vote activity on vnaSubjectATURI whose
// delivery reached the peer, created a minute before any vote seedDelivery
// writes, so the refused vote is the later one for the pair.
func vnaSeedDeliveredVote(t *testing.T, conn *sql.DB, kind, activityID string) {
	t.Helper()
	ctx := context.Background()
	_, err := conn.ExecContext(ctx, `
		INSERT INTO outbound_activities (activity_id, actor_did, kind, payload, parent_at_uri, created_at)
		VALUES ($1, $2, $3, $4::jsonb, $5, now() - interval '1 minute')`,
		activityID, wActorDID, kind, string(vnaVotePayload(kind, activityID)), vnaSubjectATURI)
	require.NoError(t, err)
	_, err = conn.ExecContext(ctx, `
		INSERT INTO outbound_deliveries (activity_id, target_inbox, ordering_key, state,
		                                 attempts, last_status_code, delivered_at)
		VALUES ($1, $2, $3, 'delivered', 1, 202, now() - interval '1 minute')`,
		activityID, wInbox, wCommunityAPID)
	require.NoError(t, err)
}

// vnaAssertNoRecastDivergence requires the recast report, list and count, to
// name nothing: Lemmy removed the earlier delivered vote when it refused the
// later one.
func vnaAssertNoRecastDivergence(t *testing.T, conn *sql.DB, when string) {
	t.Helper()
	ctx := context.Background()
	divergences := store.NewDivergences(conn)
	found, err := divergences.RecastDivergences(ctx)
	require.NoError(t, err)
	assert.Empty(t, found, "%s: the earlier delivered vote is not a divergence", when)
	total, err := divergences.RecastDivergenceCount(ctx)
	require.NoError(t, err)
	assert.Equal(t, 0, total, "%s: the count describes the same population as the list", when)
}

// B2: a vote Lemmy 1.0 refused reads refused, whatever the ledger said before:
// the peer holds no vote of ours on the subject afterwards. That stays true
// through an operator redrive of the refused vote, whose re-POST meets Lemmy's
// dedupe: the delivery keeps the vote_not_allowed class and body, so the
// earlier delivered vote Lemmy removed is never reported as a divergence.
func TestWorker_VoteNotAllowedMarksTheVoteRefused(t *testing.T) {
	for _, tc := range []struct {
		name string
		// seed writes the ledger, the earlier delivered vote and the refused
		// vote's delivery. It returns the vote rows to check with the state
		// each must read afterwards, and the refused vote's activity id.
		seed func(t *testing.T, conn *sql.DB) (map[string]store.DeliveredState, string)
	}{
		{
			// A delivered vote re-cast as a Dislike on the same row: Lemmy
			// refuses the Dislike and removes the earlier Like.
			name: "re-cast on the same row",
			seed: func(t *testing.T, conn *sql.DB) (map[string]store.DeliveredState, string) {
				voteATURI := "at://" + wActorDID + "/social.coves.feed.vote/3lzvnarecast"
				likeID := "https://coves.social/ap/activity/" + repeatHex64("vna-recast-like")
				dislikeID := "https://coves.social/ap/activity/" + repeatHex64("Dislike")
				vnaSeedDeliveredVote(t, conn, "Like", likeID)
				_, err := store.NewOutboundVotes(conn).Upsert(context.Background(), store.OutboundVote{
					VoteATURI: voteATURI, ActorDID: wActorDID,
					SubjectATURI: vnaSubjectATURI, SubjectAPID: vnaSubjectAPID, CommunityDID: wCommunityDID,
					Direction: "down", CurrentActivityID: dislikeID,
					DeliveredState: store.DeliveredStateDelivered,
				})
				require.NoError(t, err)
				seedDelivery(t, conn, "Dislike", vnaSubjectATURI, vnaVotePayload("Dislike", dislikeID))
				return map[string]store.DeliveredState{voteATURI: "refused"}, dislikeID
			},
		},
		{
			// Vote A is delivered and retracting, its Undo poisoned after
			// transport failures; replacement vote B (a new rkey) is refused.
			// Lemmy removed A too, so A stops counting.
			name: "replacement under a new record",
			seed: func(t *testing.T, conn *sql.DB) (map[string]store.DeliveredState, string) {
				ctx := context.Background()
				votes := store.NewOutboundVotes(conn)
				voteA := "at://" + wActorDID + "/social.coves.feed.vote/3lzvnaoldaa"
				voteB := "at://" + wActorDID + "/social.coves.feed.vote/3lzvnanewbb"
				likeA := "https://coves.social/ap/activity/" + repeatHex64("vna-like-a")
				undoA := "https://coves.social/ap/activity/" + repeatHex64("vna-undo-a")
				likeB := "https://coves.social/ap/activity/" + repeatHex64("Like")
				vnaSeedDeliveredVote(t, conn, "Like", likeA)
				_, err := votes.Upsert(ctx, store.OutboundVote{
					VoteATURI: voteA, ActorDID: wActorDID,
					SubjectATURI: vnaSubjectATURI, SubjectAPID: vnaSubjectAPID, CommunityDID: wCommunityDID,
					Direction: "up", CurrentActivityID: likeA,
					DeliveredState: store.DeliveredStateDelivered, RetractionActivityID: undoA,
				})
				require.NoError(t, err)
				_, err = store.NewOutboundActivities(conn).Insert(ctx, store.OutboundActivity{
					ActivityID: undoA, ActorDID: wActorDID, Kind: "Undo",
					Payload: []byte(fmt.Sprintf(
						`{"id":%q,"type":"Undo","actor":%q,"object":{"type":"Like","id":%q,"actor":%q,"object":%q}}`,
						undoA, wActorID, likeA, wActorID, vnaSubjectAPID)),
				})
				require.NoError(t, err)
				_, err = store.NewOutboundDeliveries(conn).Enqueue(ctx, store.OutboundDelivery{
					ActivityID: undoA, TargetInbox: wInbox, OrderingKey: wCommunityAPID,
				})
				require.NoError(t, err)
				_, err = conn.ExecContext(ctx, `
					UPDATE outbound_deliveries
					   SET state = 'poisoned', attempts = 3, last_error_class = 'transport', unanswered_posts = 3
					 WHERE activity_id = $1`, undoA)
				require.NoError(t, err)

				_, err = votes.Upsert(ctx, store.OutboundVote{
					VoteATURI: voteB, ActorDID: wActorDID,
					SubjectATURI: vnaSubjectATURI, SubjectAPID: vnaSubjectAPID, CommunityDID: wCommunityDID,
					Direction: "up", CurrentActivityID: likeB,
				})
				require.NoError(t, err)
				seedDelivery(t, conn, "Like", vnaSubjectATURI, vnaVotePayload("Like", likeB))
				return map[string]store.DeliveredState{voteB: "refused", voteA: "undone"}, likeB
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conn := workerTestDB(t)
			seedWorkerActor(t, conn, true, false)
			want, refusedID := tc.seed(t, conn)

			// Lemmy refuses the vote, then answers every re-POST of the
			// recorded id with the dedupe.
			peer := newScriptedPeer(map[string][]error{refusedID: {
				httpErr(http.StatusBadRequest, lemmyVoteNotAllowedBody),
				httpErr(http.StatusBadRequest, lemmyDedupeBody10),
			}})
			w := newWorker(t, conn, peer, nil)
			worked, err := w.DeliverNext(context.Background())
			require.NoError(t, err)
			require.True(t, worked)

			for voteATURI, state := range want {
				assert.Equal(t, state, vnaVoteState(t, conn, voteATURI), "vote %s", voteATURI)
			}
			vnaAssertNoRecastDivergence(t, conn, "after the refusal")

			redriven, _, err := store.NewOutboundDeliveries(conn).RedrivePoisoned(context.Background(), refusedID, "")
			require.NoError(t, err)
			require.Equal(t, int64(1), redriven)
			deliverDue(t, conn, w) // the re-POST meets the dedupe

			require.Equal(t, 2, len(peer.posts()), "the redrive re-POSTs once")
			d := getDelivery(t, conn, refusedID)
			assert.Equal(t, store.DeliveryStatePoisoned, d.State)
			assert.Equal(t, "vote_not_allowed", d.LastErrorClass,
				"the dedupe after the refusal keeps the refusal's class")
			assert.Equal(t, lemmyVoteNotAllowedBody, d.ResponseExcerpt, "and the refusal's body")
			for voteATURI, state := range want {
				assert.Equal(t, state, vnaVoteState(t, conn, voteATURI), "vote %s after the redrive", voteATURI)
			}
			vnaAssertNoRecastDivergence(t, conn, "after the redrive")
		})
	}
}

// B2c: a Like whose cached inbox answers 404 and whose freshly resolved inbox
// answers vote_not_allowed is refused there, with the peer's body kept, not
// poisoned as a gone inbox.
func TestInboxRotation_VoteNotAllowedAtTheFreshInboxIsRefused(t *testing.T) {
	conn := workerTestDB(t)
	seedWorkerActor(t, conn, true, false)
	voteATURI := "at://" + wActorDID + "/social.coves.feed.vote/3lzvnarotate"
	likeID := "https://coves.social/ap/activity/" + repeatHex64("Like")
	_, err := store.NewOutboundVotes(conn).Upsert(context.Background(), store.OutboundVote{
		VoteATURI: voteATURI, ActorDID: wActorDID,
		SubjectATURI: vnaSubjectATURI, SubjectAPID: vnaSubjectAPID, CommunityDID: wCommunityDID,
		Direction: "up", CurrentActivityID: likeID,
	})
	require.NoError(t, err)
	id := seedDelivery(t, conn, "Like", "", vnaVotePayload("Like", likeID))

	rotated := "https://lemmy.world/inbox"
	resolver := &rotatingResolver{normal: wInbox, fresh: rotated}
	sender := &fakeSender{respond: func(_ int, inbox string) error {
		if inbox == rotated {
			return ap.HTTPError{URL: rotated, StatusCode: http.StatusBadRequest, Body: lemmyVoteNotAllowedBody}
		}
		return httpErr(http.StatusNotFound, "")
	}}
	w := newWorker(t, conn, sender, func(o *WorkerOptions) { o.Inboxes = resolver })
	worked, err := w.DeliverNext(context.Background())
	require.NoError(t, err)
	require.True(t, worked)

	require.Equal(t, 2, sender.count(), "one POST to the cached inbox, one to the fresh one")
	d := getDelivery(t, conn, id)
	assert.Equal(t, store.DeliveryStatePoisoned, d.State)
	assert.Equal(t, "vote_not_allowed", d.LastErrorClass)
	assert.Equal(t, `{"error":"vote_not_allowed","cause":"VoteNotAllowed"}`, d.ResponseExcerpt)
	if assert.NotNil(t, d.LastStatusCode) {
		assert.Equal(t, http.StatusBadRequest, *d.LastStatusCode)
	}
	assert.Equal(t, store.DeliveredState("refused"), vnaVoteState(t, conn, voteATURI))
}

// B3: a refused Like whose local ledger write fails is held, not poisoned with
// the ledger unsettled, and resumes at the local write without a second POST.
// It never reads delivered.
func TestWorker_VoteNotAllowedHeldUntilSettledLocally(t *testing.T) {
	conn := workerTestDB(t)
	ctx := context.Background()
	seedWorkerActor(t, conn, true, false)
	voteATURI := "at://" + wActorDID + "/social.coves.feed.vote/3lzvnaheld01"
	likeID := "https://coves.social/ap/activity/" + repeatHex64("Like")
	votes := store.NewOutboundVotes(conn)
	_, err := votes.Upsert(ctx, store.OutboundVote{
		VoteATURI: voteATURI, ActorDID: wActorDID,
		SubjectATURI: vnaSubjectATURI, SubjectAPID: vnaSubjectAPID, CommunityDID: wCommunityDID,
		Direction: "up", CurrentActivityID: likeID,
	})
	require.NoError(t, err)
	id := seedDelivery(t, conn, "Like", "", vnaVotePayload("Like", likeID))

	sender := senderReturning(httpErr(http.StatusBadRequest, lemmyVoteNotAllowedBody))
	faulty := &failingDeleteVotes{OutboundVotes: votes, failSetDeliveredState: true}
	w := newWorker(t, conn, sender, func(o *WorkerOptions) { o.Votes = faulty })

	worked, err := w.DeliverNext(ctx)
	require.NoError(t, err)
	require.True(t, worked)

	held := getDelivery(t, conn, id)
	assert.Equal(t, store.DeliveryStatePending, held.State,
		"a refusal whose local write failed is not poisoned while the ledger is unsettled")
	assert.Equal(t, "refusal_unsettled", held.LastErrorClass)
	assert.Equal(t, `{"error":"vote_not_allowed","cause":"VoteNotAllowed"}`, held.ResponseExcerpt)
	if assert.NotNil(t, held.LastStatusCode) {
		assert.Equal(t, http.StatusBadRequest, *held.LastStatusCode)
	}
	assert.Equal(t, store.DeliveredStatePending, vnaVoteState(t, conn, voteATURI), "the vote is not delivered")
	require.Equal(t, 1, sender.count())

	faulty.failSetDeliveredState = false
	deliverDue(t, conn, w) // the held refusal is re-claimed

	assert.Equal(t, 1, sender.count(), "the resumed refusal does not POST the Like again")
	assert.Equal(t, store.DeliveredState("refused"), vnaVoteState(t, conn, voteATURI),
		"the vote reads refused, never delivered")
	d := getDelivery(t, conn, id)
	assert.Equal(t, store.DeliveryStatePoisoned, d.State)
	assert.Equal(t, "vote_not_allowed", d.LastErrorClass)
}

// B5: only Lemmy 1.0's exact vote_not_allowed 400 is the refusal.
func TestIsLemmyVoteNotAllowed(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		body   string
		want   bool
	}{
		{"the exact 400 body", http.StatusBadRequest, `{"error":"vote_not_allowed","cause":"VoteNotAllowed"}`, true},
		{"the same body at 403", http.StatusForbidden, `{"error":"vote_not_allowed","cause":"VoteNotAllowed"}`, false},
		{"the 0.19 dedupe body", http.StatusBadRequest, `{"error":"unknown","message":""}`, false},
		{"the 1.0 dedupe body", http.StatusBadRequest, `{"error":"couldnt_create","cause":"CouldntCreate"}`, false},
		{"a ban", http.StatusBadRequest, `{"error":"person_is_banned_from_community","message":"this person is already banned"}`, false},
		{"an extra key", http.StatusBadRequest, `{"error":"vote_not_allowed","cause":"VoteNotAllowed","message":"x"}`, false},
		{"text naming it", http.StatusBadRequest, `vote_not_allowed: VoteNotAllowed`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, isLemmyVoteNotAllowed(ap.HTTPError{URL: wInbox, StatusCode: tc.status, Body: tc.body}))
		})
	}
}

// faultyDeliveries fails the delivery writes a refusal makes after its answer:
// the hold that records it, the poison (an error, or a fence that did not
// apply) and the hold's release.
type faultyDeliveries struct {
	store.OutboundDeliveries
	holdErr          error
	poisonErr        error
	poisonNotApplied bool
	releaseErr       error
}

func (f *faultyDeliveries) HoldForRefusalSettlement(ctx context.Context, activityID, targetInbox, excerpt string, lastStatusCode int, claimToken time.Time) (bool, bool, error) {
	if f.holdErr != nil {
		return false, false, f.holdErr
	}
	return f.OutboundDeliveries.HoldForRefusalSettlement(ctx, activityID, targetInbox, excerpt, lastStatusCode, claimToken)
}

func (f *faultyDeliveries) MarkPoisoned(ctx context.Context, activityID, targetInbox, errorClass, excerpt string, lastStatusCode int, claimToken time.Time) (bool, bool, error) {
	if f.poisonErr != nil {
		return false, false, f.poisonErr
	}
	if f.poisonNotApplied {
		return true, false, nil
	}
	return f.OutboundDeliveries.MarkPoisoned(ctx, activityID, targetInbox, errorClass, excerpt, lastStatusCode, claimToken)
}

func (f *faultyDeliveries) Release(ctx context.Context, activityID, targetInbox, errorClass, excerpt string, lastStatusCode int, nextAttempt, claimToken time.Time) (bool, bool, error) {
	if f.releaseErr != nil {
		return false, false, f.releaseErr
	}
	return f.OutboundDeliveries.Release(ctx, activityID, targetInbox, errorClass, excerpt, lastStatusCode, nextAttempt, claimToken)
}

// B4: a refusal whose delivery write is lost after the peer answered never
// settles as delivered. Lemmy recorded the Like's id before refusing it, so a
// re-POST meets the dedupe; the refusal must already be on the delivery so the
// claim that follows resumes it (or reads the dedupe as after a rejection),
// and the vote row stays refused.
func TestWorker_VoteNotAllowedSurvivesALostDeliveryWrite(t *testing.T) {
	for _, tc := range []struct {
		name       string
		deliveries func(store.OutboundDeliveries) *faultyDeliveries
		failLedger bool
	}{
		{
			name: "the poison write fails",
			deliveries: func(inner store.OutboundDeliveries) *faultyDeliveries {
				return &faultyDeliveries{OutboundDeliveries: inner, poisonErr: stderrors.New("poison write failed")}
			},
		},
		{
			name: "the poison loses its claim",
			deliveries: func(inner store.OutboundDeliveries) *faultyDeliveries {
				return &faultyDeliveries{OutboundDeliveries: inner, poisonNotApplied: true}
			},
		},
		{
			name: "the ledger write and the hold both fail",
			deliveries: func(inner store.OutboundDeliveries) *faultyDeliveries {
				return &faultyDeliveries{OutboundDeliveries: inner, releaseErr: stderrors.New("hold write failed")}
			},
			failLedger: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conn := workerTestDB(t)
			ctx := context.Background()
			seedWorkerActor(t, conn, true, false)
			voteATURI := "at://" + wActorDID + "/social.coves.feed.vote/3lzvnalost01"
			likeID := "https://coves.social/ap/activity/" + repeatHex64("Like")
			votes := store.NewOutboundVotes(conn)
			_, err := votes.Upsert(ctx, store.OutboundVote{
				VoteATURI: voteATURI, ActorDID: wActorDID,
				SubjectATURI: vnaSubjectATURI, SubjectAPID: vnaSubjectAPID, CommunityDID: wCommunityDID,
				Direction: "up", CurrentActivityID: likeID,
			})
			require.NoError(t, err)
			id := seedDelivery(t, conn, "Like", "", vnaVotePayload("Like", likeID))

			// Lemmy refuses the Like, then answers every re-POST of the
			// recorded id with the dedupe.
			peer := newScriptedPeer(map[string][]error{likeID: {
				httpErr(http.StatusBadRequest, lemmyVoteNotAllowedBody),
				httpErr(http.StatusBadRequest, lemmyDedupeBody10),
			}})
			faulty := tc.deliveries(store.NewOutboundDeliveries(conn))
			ledger := &failingDeleteVotes{OutboundVotes: votes, failSetDeliveredState: tc.failLedger}
			broken := newWorker(t, conn, peer, func(o *WorkerOptions) {
				o.Deliveries = faulty
				o.Votes = ledger
			})
			// The broken worker's own error is the fault, not an outcome.
			_, _ = broken.DeliverNext(ctx)
			require.Equal(t, store.DeliveryStatePending, getDelivery(t, conn, id).State,
				"the lost write left the delivery pending")
			lapseClaim(t, conn, id)

			w := newWorker(t, conn, peer, nil)
			deliverDue(t, conn, w)

			assert.Equal(t, store.DeliveredState("refused"), vnaVoteState(t, conn, voteATURI),
				"the refused vote never reads delivered")
			d := getDelivery(t, conn, id)
			assert.Equal(t, store.DeliveryStatePoisoned, d.State)
			assert.Equal(t, "vote_not_allowed", d.LastErrorClass)
			if assert.NotNil(t, d.RejectedStatusCode, "the refusal is on the delivery's history") {
				assert.Equal(t, http.StatusBadRequest, *d.RejectedStatusCode)
			}
			assert.Equal(t, 1, len(peer.posts()), "the refused Like is not POSTed again")
		})
	}
}

// B4b: the hold is a refusal's first durable write. When it fails, DeliverNext
// returns that error, and nothing after it runs: the vote row is not marked
// refused and the delivery is not poisoned.
func TestWorker_VoteNotAllowedHoldFailureIsReturned(t *testing.T) {
	conn := workerTestDB(t)
	ctx := context.Background()
	seedWorkerActor(t, conn, true, false)
	voteATURI := "at://" + wActorDID + "/social.coves.feed.vote/3lzvnahold01"
	likeID := "https://coves.social/ap/activity/" + repeatHex64("Like")
	_, err := store.NewOutboundVotes(conn).Upsert(ctx, store.OutboundVote{
		VoteATURI: voteATURI, ActorDID: wActorDID,
		SubjectATURI: vnaSubjectATURI, SubjectAPID: vnaSubjectAPID, CommunityDID: wCommunityDID,
		Direction: "up", CurrentActivityID: likeID,
	})
	require.NoError(t, err)
	id := seedDelivery(t, conn, "Like", "", vnaVotePayload("Like", likeID))

	holdErr := stderrors.New("hold write failed")
	faulty := &faultyDeliveries{OutboundDeliveries: store.NewOutboundDeliveries(conn), holdErr: holdErr}
	w := newWorker(t, conn, senderReturning(httpErr(http.StatusBadRequest, lemmyVoteNotAllowedBody)),
		func(o *WorkerOptions) { o.Deliveries = faulty })

	_, err = w.DeliverNext(ctx)
	require.ErrorIs(t, err, holdErr)

	assert.Equal(t, store.DeliveredStatePending, vnaVoteState(t, conn, voteATURI),
		"the vote is not marked refused before the refusal is on the delivery")
	assert.Equal(t, store.DeliveryStatePending, getDelivery(t, conn, id).State, "the delivery is not poisoned")
}

// B6: a refused Like with no vote row to mark (the row was re-cast to a new
// activity, or deleted) has nothing to settle locally and is poisoned on the
// first answer, never held.
func TestWorker_VoteNotAllowedWithoutAVoteRowIsPoisoned(t *testing.T) {
	for _, tc := range []struct {
		name string
		seed func(t *testing.T, conn *sql.DB)
	}{
		{name: "no vote row", seed: func(*testing.T, *sql.DB) {}},
		{
			name: "the row was re-cast to a newer activity",
			seed: func(t *testing.T, conn *sql.DB) {
				_, err := store.NewOutboundVotes(conn).Upsert(context.Background(), store.OutboundVote{
					VoteATURI: "at://" + wActorDID + "/social.coves.feed.vote/3lzvnarecast2", ActorDID: wActorDID,
					SubjectATURI: vnaSubjectATURI, SubjectAPID: vnaSubjectAPID, CommunityDID: wCommunityDID,
					Direction:         "down",
					CurrentActivityID: "https://coves.social/ap/activity/" + repeatHex64("vna-newer-dislike"),
				})
				require.NoError(t, err)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conn := workerTestDB(t)
			seedWorkerActor(t, conn, true, false)
			tc.seed(t, conn)
			likeID := "https://coves.social/ap/activity/" + repeatHex64("Like")
			id := seedDelivery(t, conn, "Like", "", vnaVotePayload("Like", likeID))

			w := newWorker(t, conn, senderReturning(httpErr(http.StatusBadRequest, lemmyVoteNotAllowedBody)), nil)
			worked, err := w.DeliverNext(context.Background())
			require.NoError(t, err)
			require.True(t, worked)

			d := getDelivery(t, conn, id)
			assert.Equal(t, store.DeliveryStatePoisoned, d.State, "nothing to settle locally: poisoned on the first answer")
			assert.Equal(t, "vote_not_allowed", d.LastErrorClass)
		})
	}
}
