package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/testutil"
)

// Vote Undos in the delivery queue after a vote flip: the redrive of a
// superseded Undo, and which Undos a community ban spares.

// voteQueueTestDB is standingTestDB plus the vote rows.
func voteQueueTestDB(t *testing.T) *sql.DB {
	t.Helper()
	database := standingTestDB(t)
	testutil.Truncate(t, database, "outbound_votes")
	return database
}

// seedQueued inserts an activity with the given payload and one delivery for
// it, then forces the delivery into state (a fixture shortcut: the claim path
// is not what these tests are about).
func seedQueued(t *testing.T, database *sql.DB, kind, activityID string, payload map[string]any, state DeliveryState) {
	t.Helper()
	raw, err := json.Marshal(payload)
	require.NoError(t, err)
	seedActivity(t, NewOutboundActivities(database), OutboundActivity{
		ActivityID: activityID, ActorDID: testDID, Kind: kind, Payload: raw,
	})
	_, err = NewOutboundDeliveries(database).Enqueue(context.Background(), OutboundDelivery{
		ActivityID: activityID, TargetInbox: delTargetInbox, OrderingKey: delOrderingKey,
	})
	require.NoError(t, err)
	_, err = database.ExecContext(context.Background(),
		`UPDATE outbound_deliveries SET state = $2 WHERE activity_id = $1`, activityID, string(state))
	require.NoError(t, err)
}

func votePayload(voteType, activityID, subjectAPID string) map[string]any {
	return map[string]any{"type": voteType, "id": activityID, "object": subjectAPID}
}

func voteUndoPayload(undoID, voteType, innerID, subjectAPID string) map[string]any {
	return map[string]any{"type": "Undo", "id": undoID, "object": votePayload(voteType, innerID, subjectAPID)}
}

func deliveryStateOf(t *testing.T, repo OutboundDeliveries, activityID string) DeliveryState {
	t.Helper()
	got, err := repo.Get(context.Background(), activityID, delTargetInbox)
	require.NoError(t, err)
	return got.State
}

var (
	flipLikeA        = "https://coves.social/ap/activity/" + repeatHex('5')
	flipUndoA        = "https://coves.social/ap/activity/" + repeatHex('6')
	flipDislikeB     = "https://coves.social/ap/activity/" + repeatHex('7')
	otherSubjectAPID = "https://lemmy.world/post/67890"
	otherLike        = "https://coves.social/ap/activity/" + repeatHex('8')
	otherUndo        = "https://coves.social/ap/activity/" + repeatHex('9')
	poisonedCreate   = "https://coves.social/ap/activity/" + repeatHex('e')
)

// TestRedrivePoisoned_RefusesAVoteUndoSupersededByALiveVote: A's Undo poisons,
// the flip's Dislike B is delivered, then an operator redrives. Lemmy matches
// an Undo{vote} on (actor, object), so the redriven Undo would withdraw B on
// the peer while B's row still reads delivered. It must stay poisoned, while
// other poisoned rows are redriven as before.
func TestRedrivePoisoned_RefusesAVoteUndoSupersededByALiveVote(t *testing.T) {
	database := voteQueueTestDB(t)
	deliveries := NewOutboundDeliveries(database)
	votes := NewOutboundVotes(database)
	ctx := context.Background()

	voteA := testOutboundVote()
	voteA.CurrentActivityID = flipLikeA
	voteA.DeliveredState = DeliveredStateDelivered
	voteA.RetractionActivityID = flipUndoA
	_, err := votes.Upsert(ctx, voteA)
	require.NoError(t, err)
	voteB := testOutboundVote()
	voteB.VoteATURI = testOtherVoteATURI
	voteB.Direction = "down"
	voteB.CurrentActivityID = flipDislikeB
	voteB.DeliveredState = DeliveredStateDelivered
	_, err = votes.Upsert(ctx, voteB)
	require.NoError(t, err)

	seedQueued(t, database, "Like", flipLikeA, votePayload("Like", flipLikeA, testSubjectAPID), DeliveryStateDelivered)
	seedQueued(t, database, "Undo", flipUndoA, voteUndoPayload(flipUndoA, "Like", flipLikeA, testSubjectAPID), DeliveryStatePoisoned)
	seedQueued(t, database, "Dislike", flipDislikeB, votePayload("Dislike", flipDislikeB, testSubjectAPID), DeliveryStateDelivered)

	// A vote Undo nothing replaced (the purge's shape: the row is still live
	// under the very Like the Undo withdraws) is redriven.
	other := testOutboundVote()
	other.VoteATURI = "at://" + testDID + "/social.coves.feed.vote/3lzvoteothrrr"
	other.SubjectATURI = "at://" + testCommunityDID + "/social.coves.community.postv2/3lzpostothrrr"
	other.SubjectAPID = otherSubjectAPID
	other.CurrentActivityID = otherLike
	_, err = votes.Upsert(ctx, other)
	require.NoError(t, err)
	seedQueued(t, database, "Undo", otherUndo, voteUndoPayload(otherUndo, "Like", otherLike, otherSubjectAPID), DeliveryStatePoisoned)
	seedQueued(t, database, "Create", poisonedCreate, map[string]any{"type": "Create"}, DeliveryStatePoisoned)

	redriven, superseded, err := deliveries.RedrivePoisoned(ctx, flipUndoA, "")
	require.NoError(t, err)
	assert.Equal(t, [2]int64{0, 1}, [2]int64{redriven, superseded}, "a scoped redrive refuses it too")

	redriven, superseded, err = deliveries.RedrivePoisoned(ctx, "", "")
	require.NoError(t, err)

	assert.Equal(t, DeliveryStatePoisoned, deliveryStateOf(t, deliveries, flipUndoA),
		"the superseded Undo is not requeued")
	assert.Equal(t, DeliveryStatePending, deliveryStateOf(t, deliveries, otherUndo), "an unsuperseded Undo is redriven")
	assert.Equal(t, DeliveryStatePending, deliveryStateOf(t, deliveries, poisonedCreate), "a poisoned Create is redriven")
	assert.Equal(t, [2]int64{2, 1}, [2]int64{redriven, superseded}, "redriven, superseded")
}

// TestRedrivePoisoned_RedrivesAVoteUndoWhoseReplacementCannotDeliver: A is
// delivered, its Undo poisons, and the flip's Like B is queued behind it. While
// B's delivery is pending the peer can still receive B, so the Undo stays
// superseded. Once B's delivery is cancelled (a ban, an opt-out, an operator
// cancel) nothing will replace A on the peer: the Undo is owed again and the
// redrive must requeue it, or the peer keeps A for good.
func TestRedrivePoisoned_RedrivesAVoteUndoWhoseReplacementCannotDeliver(t *testing.T) {
	database := voteQueueTestDB(t)
	deliveries := NewOutboundDeliveries(database)
	votes := NewOutboundVotes(database)
	ctx := context.Background()

	voteA := testOutboundVote()
	voteA.CurrentActivityID = flipLikeA
	voteA.DeliveredState = DeliveredStateDelivered
	voteA.RetractionActivityID = flipUndoA
	_, err := votes.Upsert(ctx, voteA)
	require.NoError(t, err)
	voteB := testOutboundVote()
	voteB.VoteATURI = testOtherVoteATURI
	voteB.Direction = "down"
	voteB.CurrentActivityID = flipDislikeB
	voteB.DeliveredState = DeliveredStatePending
	_, err = votes.Upsert(ctx, voteB)
	require.NoError(t, err)

	seedQueued(t, database, "Like", flipLikeA, votePayload("Like", flipLikeA, testSubjectAPID), DeliveryStateDelivered)
	seedQueued(t, database, "Undo", flipUndoA, voteUndoPayload(flipUndoA, "Like", flipLikeA, testSubjectAPID), DeliveryStatePoisoned)
	seedQueued(t, database, "Dislike", flipDislikeB, votePayload("Dislike", flipDislikeB, testSubjectAPID), DeliveryStatePending)

	redriven, superseded, err := deliveries.RedrivePoisoned(ctx, "", "")
	require.NoError(t, err)
	assert.Equal(t, [2]int64{0, 1}, [2]int64{redriven, superseded},
		"a replacement still pending delivery supersedes the Undo")
	assert.Equal(t, DeliveryStatePoisoned, deliveryStateOf(t, deliveries, flipUndoA))

	_, err = database.ExecContext(ctx,
		`UPDATE outbound_deliveries SET state = $2 WHERE activity_id = $1`, flipDislikeB, string(DeliveryStateCancelled))
	require.NoError(t, err)

	redriven, superseded, err = deliveries.RedrivePoisoned(ctx, "", "")
	require.NoError(t, err)
	assert.Equal(t, [2]int64{1, 0}, [2]int64{redriven, superseded},
		"a replacement whose delivery was cancelled does not supersede the Undo")
	assert.Equal(t, DeliveryStatePending, deliveryStateOf(t, deliveries, flipUndoA), "the owed Undo is requeued")
}

// TestRedrivePoisoned_LeavesASupersededVotePoisoned: a poisoned Like/Dislike
// whose (actor, subject) has since got a newer vote is not owed any more.
// Lemmy holds one vote per (actor, post), so redriving the stale vote after
// the newer one would overwrite the newer vote on the peer. The stale vote
// stays poisoned and is counted superseded; the actor's current vote is
// redriven as before.
func TestRedrivePoisoned_LeavesASupersededVotePoisoned(t *testing.T) {
	likeA := "https://coves.social/ap/activity/" + repeatHex('b')
	undoA := "https://coves.social/ap/activity/" + repeatHex('c')
	voteB := "https://coves.social/ap/activity/" + repeatHex('d')

	cases := []struct {
		name string
		// arrange writes the vote rows and the deliveries other than Like A's
		// poisoned one.
		arrange func(t *testing.T, database *sql.DB, votes OutboundVotes)
		// staleKind is the kind of the poisoned vote A; empty means Like.
		staleKind      string
		wantRedriven   int64
		wantSuperseded int64
		wantLikeAState DeliveryState
	}{
		{
			name: "a flip to a new rkey delivered a newer Dislike",
			arrange: func(t *testing.T, database *sql.DB, votes OutboundVotes) {
				ctx := context.Background()
				rowA := testOutboundVote()
				rowA.CurrentActivityID = likeA
				rowA.RetractionActivityID = undoA
				_, err := votes.Upsert(ctx, rowA)
				require.NoError(t, err)
				rowB := testOutboundVote()
				rowB.VoteATURI = testOtherVoteATURI
				rowB.Direction = "down"
				rowB.CurrentActivityID = voteB
				rowB.DeliveredState = DeliveredStateDelivered
				_, err = votes.Upsert(ctx, rowB)
				require.NoError(t, err)
				seedQueued(t, database, "Undo", undoA, voteUndoPayload(undoA, "Like", likeA, testSubjectAPID), DeliveryStateDelivered)
				seedQueued(t, database, "Dislike", voteB, votePayload("Dislike", voteB, testSubjectAPID), DeliveryStateDelivered)
			},
			wantRedriven: 0, wantSuperseded: 1, wantLikeAState: DeliveryStatePoisoned,
		},
		{
			name: "the row is still live under Like A",
			arrange: func(t *testing.T, database *sql.DB, votes OutboundVotes) {
				rowA := testOutboundVote()
				rowA.CurrentActivityID = likeA
				_, err := votes.Upsert(context.Background(), rowA)
				require.NoError(t, err)
			},
			wantRedriven: 1, wantSuperseded: 0, wantLikeAState: DeliveryStatePending,
		},
		{
			name: "a same-rkey re-cast delivered a newer Dislike",
			arrange: func(t *testing.T, database *sql.DB, votes OutboundVotes) {
				rowA := testOutboundVote()
				rowA.Direction = "down"
				rowA.CurrentActivityID = voteB
				rowA.DeliveredState = DeliveredStateDelivered
				_, err := votes.Upsert(context.Background(), rowA)
				require.NoError(t, err)
				seedQueued(t, database, "Dislike", voteB, votePayload("Dislike", voteB, testSubjectAPID), DeliveryStateDelivered)
			},
			wantRedriven: 0, wantSuperseded: 1, wantLikeAState: DeliveryStatePoisoned,
		},
		{
			name: "the vote was deleted and its row removed",
			arrange: func(t *testing.T, database *sql.DB, votes OutboundVotes) {
				ctx := context.Background()
				rowA := testOutboundVote()
				rowA.CurrentActivityID = likeA
				_, err := votes.Upsert(ctx, rowA)
				require.NoError(t, err)
				_, err = database.ExecContext(ctx, `DELETE FROM outbound_votes WHERE vote_at_uri = $1`, testVoteATURI)
				require.NoError(t, err)
			},
			wantRedriven: 0, wantSuperseded: 1, wantLikeAState: DeliveryStatePoisoned,
		},
		{
			name: "the vote is being withdrawn with no replacement",
			arrange: func(t *testing.T, database *sql.DB, votes OutboundVotes) {
				rowA := testOutboundVote()
				rowA.CurrentActivityID = likeA
				rowA.RetractionActivityID = undoA
				_, err := votes.Upsert(context.Background(), rowA)
				require.NoError(t, err)
				seedQueued(t, database, "Undo", undoA, voteUndoPayload(undoA, "Like", likeA, testSubjectAPID), DeliveryStatePending)
			},
			wantRedriven: 0, wantSuperseded: 1, wantLikeAState: DeliveryStatePoisoned,
		},
		{
			name: "a purge undid the vote while its row stays under Like A",
			arrange: func(t *testing.T, database *sql.DB, votes OutboundVotes) {
				ctx := context.Background()
				rowA := testOutboundVote()
				rowA.CurrentActivityID = likeA
				_, err := votes.Upsert(ctx, rowA)
				require.NoError(t, err)
				require.NoError(t, votes.SetDeliveredState(ctx, testVoteATURI, DeliveredStateUndone))
			},
			wantRedriven: 0, wantSuperseded: 1, wantLikeAState: DeliveryStatePoisoned,
		},
		{
			name:      "a same-rkey re-cast delivered a newer Like over a poisoned Dislike",
			staleKind: "Dislike",
			arrange: func(t *testing.T, database *sql.DB, votes OutboundVotes) {
				rowA := testOutboundVote()
				rowA.CurrentActivityID = voteB
				rowA.DeliveredState = DeliveredStateDelivered
				_, err := votes.Upsert(context.Background(), rowA)
				require.NoError(t, err)
				seedQueued(t, database, "Like", voteB, votePayload("Like", voteB, testSubjectAPID), DeliveryStateDelivered)
			},
			wantRedriven: 0, wantSuperseded: 1, wantLikeAState: DeliveryStatePoisoned,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			database := voteQueueTestDB(t)
			deliveries := NewOutboundDeliveries(database)
			votes := NewOutboundVotes(database)

			staleKind := tc.staleKind
			if staleKind == "" {
				staleKind = "Like"
			}
			seedQueued(t, database, staleKind, likeA, votePayload(staleKind, likeA, testSubjectAPID), DeliveryStatePoisoned)
			tc.arrange(t, database, votes)

			redriven, superseded, err := deliveries.RedrivePoisoned(context.Background(), "", "")
			require.NoError(t, err)
			assert.Equal(t, [2]int64{tc.wantRedriven, tc.wantSuperseded}, [2]int64{redriven, superseded},
				"redriven, superseded")
			assert.Equal(t, tc.wantLikeAState, deliveryStateOf(t, deliveries, likeA), "Like A's delivery")
		})
	}
}

// TestRedrivePoisoned_UndoNotSupersededByAReCastThatNeverDelivered: vote A is
// delivered, deleted (its Undo poisons), then re-created under the same rkey
// as Like B, whose delivery is cancelled. The row reads live under B and
// still says delivered (Upsert keeps delivered over pending), but that
// delivery was A's: B never reached the peer, which still holds A. The Undo
// is owed and the redrive must requeue it.
func TestRedrivePoisoned_UndoNotSupersededByAReCastThatNeverDelivered(t *testing.T) {
	database := voteQueueTestDB(t)
	deliveries := NewOutboundDeliveries(database)
	votes := NewOutboundVotes(database)
	ctx := context.Background()

	likeA := "https://coves.social/ap/activity/" + repeatHex('b')
	undoA := "https://coves.social/ap/activity/" + repeatHex('c')
	likeB := "https://coves.social/ap/activity/" + repeatHex('d')

	row := testOutboundVote()
	row.CurrentActivityID = likeA
	row.DeliveredState = DeliveredStateDelivered
	_, err := votes.Upsert(ctx, row)
	require.NoError(t, err)
	row.RetractionActivityID = undoA
	_, err = votes.Upsert(ctx, row)
	require.NoError(t, err)
	row.CurrentActivityID = likeB
	row.RetractionActivityID = ""
	row.DeliveredState = DeliveredStatePending
	stored, err := votes.Upsert(ctx, row)
	require.NoError(t, err)
	require.Equal(t, DeliveredStateDelivered, stored.DeliveredState,
		"the re-create keeps the stale delivered state this test is about")
	require.Equal(t, likeB, stored.CurrentActivityID)
	require.Empty(t, stored.RetractionActivityID)

	seedQueued(t, database, "Like", likeA, votePayload("Like", likeA, testSubjectAPID), DeliveryStateDelivered)
	seedQueued(t, database, "Undo", undoA, voteUndoPayload(undoA, "Like", likeA, testSubjectAPID), DeliveryStatePoisoned)
	seedQueued(t, database, "Like", likeB, votePayload("Like", likeB, testSubjectAPID), DeliveryStateCancelled)

	redriven, superseded, err := deliveries.RedrivePoisoned(ctx, "", "")
	require.NoError(t, err)
	assert.Equal(t, [2]int64{1, 0}, [2]int64{redriven, superseded}, "redriven, superseded")
	assert.Equal(t, DeliveryStatePending, deliveryStateOf(t, deliveries, undoA), "the owed Undo is requeued")
}

// TestRedrivePoisoned_UndoSupersessionFollowsDeliveryEvidence: like A is
// delivered and its Undo poisons. Whether the Undo is still owed depends on
// whether a later vote by the actor on the post reached the peer or still
// can, not on what the vote row currently names.
func TestRedrivePoisoned_UndoSupersessionFollowsDeliveryEvidence(t *testing.T) {
	likeA := "https://coves.social/ap/activity/" + repeatHex('b')
	undoA := "https://coves.social/ap/activity/" + repeatHex('c')
	voteB := "https://coves.social/ap/activity/" + repeatHex('d')
	reCastB := "https://coves.social/ap/activity/" + repeatHex('f')

	cases := []struct {
		name string
		// arrange writes the vote rows and the deliveries after Undo A's
		// poisoned one.
		arrange        func(t *testing.T, database *sql.DB, votes OutboundVotes)
		wantRedriven   int64
		wantSuperseded int64
		wantUndoAState DeliveryState
	}{
		{
			// The peer holds B; B' never reached it. The row reads delivered
			// (from B) under B', and the Undo would withdraw B on the peer.
			name: "a flip delivered Dislike B, then a same-rkey re-cast was cancelled",
			arrange: func(t *testing.T, database *sql.DB, votes OutboundVotes) {
				ctx := context.Background()
				rowB := testOutboundVote()
				rowB.VoteATURI = testOtherVoteATURI
				rowB.Direction = "down"
				rowB.CurrentActivityID = voteB
				rowB.DeliveredState = DeliveredStateDelivered
				_, err := votes.Upsert(ctx, rowB)
				require.NoError(t, err)
				seedQueued(t, database, "Dislike", voteB, votePayload("Dislike", voteB, testSubjectAPID), DeliveryStateDelivered)
				rowB.CurrentActivityID = reCastB
				rowB.DeliveredState = DeliveredStatePending
				stored, err := votes.Upsert(ctx, rowB)
				require.NoError(t, err)
				require.Equal(t, DeliveredStateDelivered, stored.DeliveredState,
					"the re-cast keeps B's delivered state")
				seedQueued(t, database, "Dislike", reCastB, votePayload("Dislike", reCastB, testSubjectAPID), DeliveryStateCancelled)
			},
			wantRedriven: 0, wantSuperseded: 1, wantUndoAState: DeliveryStatePoisoned,
		},
		{
			// A row from before outbound_deliveries existed has no delivery
			// rows; its delivered_state is the only evidence.
			name: "a legacy replacement row reads delivered and has no delivery rows",
			arrange: func(t *testing.T, database *sql.DB, votes OutboundVotes) {
				rowB := testOutboundVote()
				rowB.VoteATURI = testOtherVoteATURI
				rowB.Direction = "down"
				rowB.CurrentActivityID = voteB
				rowB.DeliveredState = DeliveredStateDelivered
				_, err := votes.Upsert(context.Background(), rowB)
				require.NoError(t, err)
			},
			wantRedriven: 0, wantSuperseded: 1, wantUndoAState: DeliveryStatePoisoned,
		},
		{
			// The community rotated its inbox after Undo A poisoned at the old
			// URL. The worker resends to the inbox resolved from the ordering
			// key, so a redriven Undo A would reach the peer holding B.
			name: "the flip's Dislike B was delivered to the community's rotated inbox",
			arrange: func(t *testing.T, database *sql.DB, votes OutboundVotes) {
				ctx := context.Background()
				rowB := testOutboundVote()
				rowB.VoteATURI = testOtherVoteATURI
				rowB.Direction = "down"
				rowB.CurrentActivityID = voteB
				rowB.DeliveredState = DeliveredStateDelivered
				_, err := votes.Upsert(ctx, rowB)
				require.NoError(t, err)
				raw, err := json.Marshal(votePayload("Dislike", voteB, testSubjectAPID))
				require.NoError(t, err)
				seedActivity(t, NewOutboundActivities(database), OutboundActivity{
					ActivityID: voteB, ActorDID: testDID, Kind: "Dislike", Payload: raw,
				})
				_, err = NewOutboundDeliveries(database).Enqueue(ctx, OutboundDelivery{
					ActivityID: voteB, TargetInbox: "https://lemmy.world/c/technology/rotated-inbox", OrderingKey: delOrderingKey,
				})
				require.NoError(t, err)
				_, err = database.ExecContext(ctx,
					`UPDATE outbound_deliveries SET state = 'delivered' WHERE activity_id = $1`, voteB)
				require.NoError(t, err)
			},
			wantRedriven: 0, wantSuperseded: 1, wantUndoAState: DeliveryStatePoisoned,
		},
		{
			// A poisoned replacement never reaches the peer unless redriven,
			// so the Undo is owed. The redrive is scoped to Undo A.
			name: "the flip's Dislike B poisoned",
			arrange: func(t *testing.T, database *sql.DB, votes OutboundVotes) {
				rowB := testOutboundVote()
				rowB.VoteATURI = testOtherVoteATURI
				rowB.Direction = "down"
				rowB.CurrentActivityID = voteB
				rowB.DeliveredState = DeliveredStatePending
				_, err := votes.Upsert(context.Background(), rowB)
				require.NoError(t, err)
				seedQueued(t, database, "Dislike", voteB, votePayload("Dislike", voteB, testSubjectAPID), DeliveryStatePoisoned)
			},
			wantRedriven: 1, wantSuperseded: 0, wantUndoAState: DeliveryStatePending,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			database := voteQueueTestDB(t)
			deliveries := NewOutboundDeliveries(database)
			votes := NewOutboundVotes(database)
			ctx := context.Background()

			rowA := testOutboundVote()
			rowA.CurrentActivityID = likeA
			rowA.DeliveredState = DeliveredStateDelivered
			rowA.RetractionActivityID = undoA
			_, err := votes.Upsert(ctx, rowA)
			require.NoError(t, err)
			seedQueued(t, database, "Like", likeA, votePayload("Like", likeA, testSubjectAPID), DeliveryStateDelivered)
			seedQueued(t, database, "Undo", undoA, voteUndoPayload(undoA, "Like", likeA, testSubjectAPID), DeliveryStatePoisoned)
			tc.arrange(t, database, votes)

			redriven, superseded, err := deliveries.RedrivePoisoned(ctx, undoA, "")
			require.NoError(t, err)
			assert.Equal(t, [2]int64{tc.wantRedriven, tc.wantSuperseded}, [2]int64{redriven, superseded},
				"redriven, superseded")
			assert.Equal(t, tc.wantUndoAState, deliveryStateOf(t, deliveries, undoA), "Undo A's delivery")
		})
	}
}
