package fanout

import (
	"context"
	"io"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/consume"
	"tidepool/internal/outbound"
	"tidepool/internal/store"
)

// Chunk 07 fix round 1: a Group-announced vote's retraction while the Group
// does not federate, votes on subjects peers do not hold, opted-out voters,
// pause-held vote Announces, and the delivery ledger of Group-announced
// votes.

// voteRow reads voteURI's outbound_votes row, or nil when there is none.
func voteRow(t *testing.T, w *fanoutWorld, voteURI string) *store.OutboundVote {
	t.Helper()
	v, err := store.NewOutboundVotes(w.db).GetByATURI(context.Background(), voteURI)
	if err != nil {
		return nil
	}
	return v
}

// I1: a vote deleted while the Group is frozen sends nothing, records an
// owed Undo for the resume replay and frees the voter's live-vote slot, so a
// new vote on the same subject after the Group federates again is announced.
func TestFanout_VoteDeletedWhileTheGroupDoesNotFederateIsOwed(t *testing.T) {
	t.Run("a new vote under another key after the resume", func(t *testing.T) {
		w := newFanoutWorld(t)
		svc := w.newService(t, atClock(fanNow))
		announcePost(t, svc, fanPostRKey, fanPostURI)
		vote(t, svc, fanVoterDID, "create", fanVoteRKey, fanCIDA, fanPostURI, "up")
		freezeGroup(t, w)

		vote(t, svc, fanVoterDID, "delete", fanVoteRKey, "", fanPostURI, "")
		require.Equal(t, []string{"Like"}, innerKinds(announcesBy(groupAnnounces(t, w.db), fanVoterDID)),
			"nothing is announced while the Group is frozen")
		row := voteRow(t, w, fanVoteURI)
		require.NotNil(t, row, "the retraction is recorded on the vote row")
		assert.NotEmpty(t, row.RetractionActivityID, "the vote is retracting, so it no longer holds the live slot")
		assert.Equal(t, store.UnsentUndoOwed, row.UnsentTransition, "the Undo is owed to the resume replay")

		resumeGroup(t, w)
		vote(t, svc, fanVoterDID, "create", fanSecondVoteRKey, fanCIDB, fanPostURI, "up")
		assert.Equal(t, []string{"Like", "Like"}, innerKinds(announcesBy(groupAnnounces(t, w.db), fanVoterDID)),
			"the new vote is announced")
	})

	t.Run("the same key cast again after the resume replaces the owed Undo", func(t *testing.T) {
		w := newFanoutWorld(t)
		svc := w.newService(t, atClock(fanNow))
		announcePost(t, svc, fanPostRKey, fanPostURI)
		vote(t, svc, fanVoterDID, "create", fanVoteRKey, fanCIDA, fanPostURI, "up")
		freezeGroup(t, w)
		vote(t, svc, fanVoterDID, "delete", fanVoteRKey, "", fanPostURI, "")
		resumeGroup(t, w)

		vote(t, svc, fanVoterDID, "create", fanVoteRKey, fanCIDB, fanPostURI, "down")
		assert.Equal(t, []string{"Like", "Dislike"}, innerKinds(announcesBy(groupAnnounces(t, w.db), fanVoterDID)))
		row := voteRow(t, w, fanVoteURI)
		require.NotNil(t, row)
		assert.Empty(t, row.RetractionActivityID, "the vote is live again")
		assert.Empty(t, row.UnsentTransition, "the new vote replaces the one whose Undo was owed")
	})
}

// I11: a vote on a post peers were never sent (first accepted while the
// Group did not federate) or that its author deleted is not announced.
func TestFanout_VoteOnASubjectPeersDoNotHoldIsNotAnnounced(t *testing.T) {
	for _, tc := range []struct {
		name    string
		subject func(t *testing.T, w *fanoutWorld, svc *Service)
	}{
		{
			name: "a post whose create was withheld",
			subject: func(t *testing.T, w *fanoutWorld, svc *Service) {
				freezeGroup(t, w)
				announcePost(t, svc, fanPostRKey, fanPostURI)
				resumeGroup(t, w)
				state := announceState(t, w.db, fanPostURI)
				require.NotNil(t, state)
				require.Equal(t, store.UnsentCreateWithheld, state.UnsentTransition)
			},
		},
		{
			name: "a deleted post",
			subject: func(t *testing.T, w *fanoutWorld, svc *Service) {
				announcePost(t, svc, fanPostRKey, fanPostURI)
				authorPost(t, svc, "delete", fanPostRKey, "", "")
				state := announceState(t, w.db, fanPostURI)
				require.NotNil(t, state)
				require.Equal(t, "deleted", state.State)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newFanoutWorld(t)
			svc := w.newService(t, atClock(fanNow))
			tc.subject(t, w, svc)

			vote(t, svc, fanVoterDID, "create", fanVoteRKey, fanCIDA, fanPostURI, "up")
			assert.Empty(t, announcesBy(groupAnnounces(t, w.db), fanVoterDID), "no vote is announced")
			assert.Zero(t, outboundVoteRows(t, w, fanVoteURI), "no vote row is written")
		})
	}
}

// I10: an opted-out voter's vote and an opted-out commenter's comment are
// not announced, while another user's are.
func TestFanout_OptedOutCommenterAndVoterAreNotAnnounced(t *testing.T) {
	t.Run("voter", func(t *testing.T) {
		w := newFanoutWorld(t)
		svc := w.newService(t, atClock(fanNow))
		announcePost(t, svc, fanPostRKey, fanPostURI)
		optOutPreference(t, w.db, fanVoterDID)

		vote(t, svc, fanVoterDID, "create", fanVoteRKey, fanCIDA, fanPostURI, "up")
		comment(t, svc, fanCommenterDID, "create", fanCommentRKey, fanCIDA,
			commentRecord(fanPostURI, fanPostURI, "control"))
		rows := groupAnnounces(t, w.db)
		assert.Empty(t, announcesBy(rows, fanVoterDID), "the opted-out voter's vote is not announced")
		assert.Equal(t, []string{"Create"}, innerKinds(announcesBy(rows, fanCommenterDID)), "control")
	})
	t.Run("commenter", func(t *testing.T) {
		w := newFanoutWorld(t)
		svc := w.newService(t, atClock(fanNow))
		announcePost(t, svc, fanPostRKey, fanPostURI)
		optOutPreference(t, w.db, fanCommenterDID)

		comment(t, svc, fanCommenterDID, "create", fanCommentRKey, fanCIDA,
			commentRecord(fanPostURI, fanPostURI, "opted out"))
		vote(t, svc, fanVoterDID, "create", fanVoteRKey, fanCIDA, fanPostURI, "up")
		rows := groupAnnounces(t, w.db)
		assert.Empty(t, announcesBy(rows, fanCommenterDID), "the opted-out commenter's comment is not announced")
		assert.Equal(t, []string{"Like"}, innerKinds(announcesBy(rows, fanVoterDID)), "control")
	})
}

// I4: a Group Announce of a vote held on the voter's takedown pause is
// released when the pause lifts, and is cancelled, never released, once the
// vote it carries is withdrawn or replaced.
func TestFanoutQueue_PauseHeldVoteAnnounce(t *testing.T) {
	heldOnVoter := []deliveryOutcome{
		{Inbox: "https://a.test/inbox", State: "held", HeldReason: "pause", HeldSubject: fanVoterDID},
		{Inbox: "https://b.test/inbox", State: "held", HeldReason: "pause", HeldSubject: fanVoterDID},
	}
	cancelled := []deliveryOutcome{
		{Inbox: "https://a.test/inbox", State: "cancelled"},
		{Inbox: "https://b.test/inbox", State: "cancelled"},
	}
	delivered := []deliveryOutcome{
		{Inbox: "https://a.test/inbox", State: "delivered"},
		{Inbox: "https://b.test/inbox", State: "delivered"},
	}
	setup := func(t *testing.T) (*fanoutWorld, *Service, *outbound.Worker, string) {
		w := newFanoutWorld(t)
		svc := w.newService(t, atClock(fanNow))
		announcePost(t, svc, fanPostRKey, fanPostURI)
		_, client := w.serveFollowerInbox(t)
		worker := w.worker(t, client)
		runWorkerUntilIdle(t, worker)
		vote(t, svc, fanVoterDID, "create", fanVoteRKey, fanCIDA, fanPostURI, "up")
		rows := announcesBy(groupAnnounces(t, w.db), fanVoterDID)
		require.Equal(t, []string{"Like"}, innerKinds(rows))
		return w, svc, worker, rows[0].ActivityID
	}

	t.Run("released when the pause lifts", func(t *testing.T) {
		w, _, worker, like := setup(t)
		setAuthorTakedownStatus(t, w.db, fanVoterDID, true)
		runWorkerUntilIdle(t, worker)
		require.Equal(t, heldOnVoter, deliveriesOf(t, w.db, like))

		setAuthorTakedownStatus(t, w.db, fanVoterDID, false)
		runWorkerUntilIdle(t, worker)
		assert.Equal(t, delivered, deliveriesOf(t, w.db, like), "the held Like is released and delivered")
	})

	t.Run("cancelled by the vote's delete", func(t *testing.T) {
		w, svc, worker, like := setup(t)
		setAuthorTakedownStatus(t, w.db, fanVoterDID, true)
		runWorkerUntilIdle(t, worker)
		require.Equal(t, heldOnVoter, deliveriesOf(t, w.db, like))

		vote(t, svc, fanVoterDID, "delete", fanVoteRKey, "", fanPostURI, "")
		assert.Equal(t, cancelled, deliveriesOf(t, w.db, like), "the delete cancels the held Like")
		setAuthorTakedownStatus(t, w.db, fanVoterDID, false)
		runWorkerUntilIdle(t, worker)
		assert.Equal(t, cancelled, deliveriesOf(t, w.db, like), "the lift never releases the withdrawn Like")
	})

	t.Run("cancelled by a re-cast", func(t *testing.T) {
		w, svc, worker, like := setup(t)
		setAuthorTakedownStatus(t, w.db, fanVoterDID, true)
		runWorkerUntilIdle(t, worker)
		require.Equal(t, heldOnVoter, deliveriesOf(t, w.db, like))

		vote(t, svc, fanVoterDID, "update", fanVoteRKey, fanCIDB, fanPostURI, "down")
		assert.Equal(t, cancelled, deliveriesOf(t, w.db, like), "the re-cast cancels the held Like")
	})

	t.Run("held after its delete was queued, cancelled at the release", func(t *testing.T) {
		w, svc, worker, like := setup(t)
		setAuthorTakedownStatus(t, w.db, fanVoterDID, true)
		vote(t, svc, fanVoterDID, "delete", fanVoteRKey, "", fanPostURI, "")
		runWorkerUntilIdle(t, worker)
		require.Equal(t, heldOnVoter, deliveriesOf(t, w.db, like), "the Like is held at its claim")

		setAuthorTakedownStatus(t, w.db, fanVoterDID, false)
		assert.Equal(t, cancelled, deliveriesOf(t, w.db, like),
			"the release cancels a Like whose vote is retracting")
	})
}

// I3: the delivery of a Group Announce of a vote settles the vote row as the
// direct path's does: the Like's delivery marks it delivered and the Undo's
// clears it. A destructive opt-out withdraws a delivered Group-announced vote
// with the Group's Announce of the voter's Undo.
func TestFanoutQueue_GroupAnnouncedVoteSettlesItsLedger(t *testing.T) {
	t.Run("delivery callbacks", func(t *testing.T) {
		w := newFanoutWorld(t)
		svc := w.newService(t, atClock(fanNow))
		announcePost(t, svc, fanPostRKey, fanPostURI)
		_, client := w.serveFollowerInbox(t)
		worker := w.worker(t, client)

		vote(t, svc, fanVoterDID, "create", fanVoteRKey, fanCIDA, fanPostURI, "up")
		runWorkerUntilIdle(t, worker)
		row := voteRow(t, w, fanVoteURI)
		require.NotNil(t, row)
		assert.Equal(t, store.DeliveredStateDelivered, row.DeliveredState, "the delivered Like settles the row")

		vote(t, svc, fanVoterDID, "delete", fanVoteRKey, "", fanPostURI, "")
		runWorkerUntilIdle(t, worker)
		assert.Nil(t, voteRow(t, w, fanVoteURI), "the delivered Undo clears the row")
	})

	t.Run("destructive opt-out", func(t *testing.T) {
		ctx := context.Background()
		w := newFanoutWorld(t)
		svc := w.newService(t, atClock(fanNow))
		announcePost(t, svc, fanPostRKey, fanPostURI)
		_, client := w.serveFollowerInbox(t)
		worker := w.worker(t, client)
		vote(t, svc, fanVoterDID, "create", fanVoteRKey, fanCIDA, fanPostURI, "up")
		runWorkerUntilIdle(t, worker)
		likes := announcesBy(groupAnnounces(t, w.db), fanVoterDID)
		require.Len(t, likes, 1)

		optOutWithSweep(t, w.db, fanVoterDID)
		purger := outbound.NewPurger(w.db, fanUserOrigin, w.enqueuer).
			WithNativeCommunityFederation(true).
			WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil)))
		require.NoError(t, purger.DeleteRemoteContent(ctx, fanVoterDID))

		rows := announcesBy(groupAnnounces(t, w.db), fanVoterDID)
		require.Equal(t, []string{"Like", "Undo"}, innerKinds(rows), "the purge announces the voter's Undo")
		requireUndoOf(t, rows[1], "Like", innerID(t, likes[0]), fanPageID)
		row := voteRow(t, w, fanVoteURI)
		require.NotNil(t, row)
		assert.Equal(t, store.DeliveredStateUndone, row.DeliveredState, "the purge stops counting the vote")
		assert.Empty(t, row.UnsentTransition, "the Undo is sent, not owed")
	})

	// Round 2 N2: with the native community federation switch off (a
	// restart after the vote was cast), the purge announces nothing and owes
	// the Undo to the resume replay.
	t.Run("destructive opt-out with the switch off", func(t *testing.T) {
		ctx := context.Background()
		w := newFanoutWorld(t)
		svc := w.newService(t, atClock(fanNow))
		announcePost(t, svc, fanPostRKey, fanPostURI)
		_, client := w.serveFollowerInbox(t)
		worker := w.worker(t, client)
		vote(t, svc, fanVoterDID, "create", fanVoteRKey, fanCIDA, fanPostURI, "up")
		runWorkerUntilIdle(t, worker)
		require.Len(t, announcesBy(groupAnnounces(t, w.db), fanVoterDID), 1)

		optOutWithSweep(t, w.db, fanVoterDID)
		purger := outbound.NewPurger(w.db, fanUserOrigin, w.enqueuer).
			WithNativeCommunityFederation(false).
			WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil)))
		require.NoError(t, purger.DeleteRemoteContent(ctx, fanVoterDID))

		rows := announcesBy(groupAnnounces(t, w.db), fanVoterDID)
		assert.Equal(t, []string{"Like"}, innerKinds(rows), "the purge announces nothing while the switch is off")
		row := voteRow(t, w, fanVoteURI)
		require.NotNil(t, row)
		assert.Equal(t, store.DeliveredStateUndone, row.DeliveredState, "the purge stops counting the vote")
		assert.Equal(t, store.UnsentUndoOwed, row.UnsentTransition, "the Undo is owed to the resume replay")
	})
}

// poison marks every delivery of activityID poisoned.
func poison(t *testing.T, w *fanoutWorld, activityID string) {
	t.Helper()
	_, err := w.db.ExecContext(context.Background(),
		`UPDATE outbound_deliveries SET state = 'poisoned' WHERE activity_id = $1`, activityID)
	require.NoError(t, err)
}

// I4: a poisoned Group Announce of a vote is redriven only while it still
// carries the voter's live vote, as a direct vote's is: a withdrawn vote's
// Like, and the Undo of a vote the voter has since replaced on the subject
// with a later delivered vote, stay poisoned and are counted superseded.
func TestFanoutQueue_RedriveOfAGroupVoteAnnounce(t *testing.T) {
	ctx := context.Background()
	t.Run("a Like still live is redriven", func(t *testing.T) {
		w := newFanoutWorld(t)
		svc := w.newService(t, atClock(fanNow))
		announcePost(t, svc, fanPostRKey, fanPostURI)
		vote(t, svc, fanVoterDID, "create", fanVoteRKey, fanCIDA, fanPostURI, "up")
		like := announcesBy(groupAnnounces(t, w.db), fanVoterDID)[0].ActivityID
		poison(t, w, like)

		redriven, superseded, err := store.NewOutboundDeliveries(w.db).RedrivePoisoned(ctx, like, "")
		require.NoError(t, err)
		assert.Equal(t, int64(2), redriven)
		assert.Zero(t, superseded)
	})
	t.Run("a withdrawn vote's Like", func(t *testing.T) {
		w := newFanoutWorld(t)
		svc := w.newService(t, atClock(fanNow))
		announcePost(t, svc, fanPostRKey, fanPostURI)
		vote(t, svc, fanVoterDID, "create", fanVoteRKey, fanCIDA, fanPostURI, "up")
		like := announcesBy(groupAnnounces(t, w.db), fanVoterDID)[0].ActivityID
		poison(t, w, like)
		vote(t, svc, fanVoterDID, "delete", fanVoteRKey, "", fanPostURI, "")

		redriven, superseded, err := store.NewOutboundDeliveries(w.db).RedrivePoisoned(ctx, like, "")
		require.NoError(t, err)
		assert.Zero(t, redriven, "the withdrawn vote is not sent again")
		assert.Equal(t, int64(2), superseded)
	})
	t.Run("the Undo of a vote replaced by a later delivered vote", func(t *testing.T) {
		w := newFanoutWorld(t)
		svc := w.newService(t, atClock(fanNow))
		announcePost(t, svc, fanPostRKey, fanPostURI)
		_, client := w.serveFollowerInbox(t)
		worker := w.worker(t, client)
		vote(t, svc, fanVoterDID, "create", fanVoteRKey, fanCIDA, fanPostURI, "up")
		vote(t, svc, fanVoterDID, "delete", fanVoteRKey, "", fanPostURI, "")
		undo := announcesBy(groupAnnounces(t, w.db), fanVoterDID)[1].ActivityID
		poison(t, w, undo)
		vote(t, svc, fanVoterDID, "create", fanSecondVoteRKey, fanCIDB, fanPostURI, "down")
		runWorkerUntilIdle(t, worker)

		redriven, superseded, err := store.NewOutboundDeliveries(w.db).RedrivePoisoned(ctx, undo, "")
		require.NoError(t, err)
		assert.Zero(t, redriven, "the Undo would withdraw the later vote")
		assert.Equal(t, int64(2), superseded)
	})
}

// I3: a Group-announced vote whose delivery the peer accepted but whose
// settlement is still held is standing, so the destructive opt-out
// withdraws it.
func TestOutboundVotes_GroupVoteHeldForSettlementIsStanding(t *testing.T) {
	ctx := context.Background()
	w := newFanoutWorld(t)
	svc := w.newService(t, atClock(fanNow))
	announcePost(t, svc, fanPostRKey, fanPostURI)
	vote(t, svc, fanVoterDID, "create", fanVoteRKey, fanCIDA, fanPostURI, "up")
	like := announcesBy(groupAnnounces(t, w.db), fanVoterDID)[0].ActivityID
	_, err := w.db.ExecContext(ctx, `UPDATE outbound_deliveries SET last_error_class = $2 WHERE activity_id = $1`,
		like, store.DeliveryHeldForSettlement)
	require.NoError(t, err)

	standing, err := store.NewOutboundVotes(w.db).ListStandingForActor(ctx, fanVoterDID)
	require.NoError(t, err)
	require.Len(t, standing, 1, "the vote the peer accepted is standing")
	assert.Equal(t, fanVoteURI, standing[0].VoteATURI)
}

// A vote cast again at the same record key after its Undo settled (the
// delivered Undo cleared the vote row) is a new activity, announced to the
// followers: it does not reuse the first cast's activity ids, which the
// idempotent insert would drop.
func TestFanoutQueue_VoteRecastAfterItsUndoSettledIsAnnounced(t *testing.T) {
	w := newFanoutWorld(t)
	svc := w.newService(t, atClock(fanNow))
	announcePost(t, svc, fanPostRKey, fanPostURI)
	_, client := w.serveFollowerInbox(t)
	worker := w.worker(t, client)

	vote(t, svc, fanVoterDID, "create", fanVoteRKey, fanCIDA, fanPostURI, "up")
	vote(t, svc, fanVoterDID, "delete", fanVoteRKey, "", fanPostURI, "")
	runWorkerUntilIdle(t, worker)
	require.Nil(t, voteRow(t, w, fanVoteURI), "the delivered Undo clears the row")

	vote(t, svc, fanVoterDID, "create", fanVoteRKey, fanCIDB, fanPostURI, "up")
	rows := announcesBy(groupAnnounces(t, w.db), fanVoterDID)
	require.Equal(t, []string{"Like", "Undo", "Like"}, innerKinds(rows), "the second cast is announced")
	assert.NotEqual(t, innerID(t, rows[0]), innerID(t, rows[2]), "the second cast is a new activity")
	row := voteRow(t, w, fanVoteURI)
	require.NotNil(t, row)
	assert.Equal(t, innerID(t, rows[2]), row.CurrentActivityID, "the vote row names the new activity")
}

// S4: a native vote on a remote author's comment, held on the voter's
// takedown pause and the voter's only held work, names the remote Note (no
// at-uri subject): the lift still releases and delivers it.
func TestFanoutQueue_PauseHeldVoteOnARemoteSubjectIsReleasedAtTheLift(t *testing.T) {
	w := newFanoutWorld(t)
	svc := w.newService(t, atClock(fanNow))
	announcePost(t, svc, fanPostRKey, fanPostURI)
	seedRemoteComment(t, w)
	_, client := w.serveFollowerInbox(t)
	worker := w.worker(t, client)
	runWorkerUntilIdle(t, worker)
	vote(t, svc, fanVoterDID, "create", fanVoteRKey, fanCIDA, fanRemoteBobCommentURI, "up")
	rows := announcesBy(groupAnnounces(t, w.db), fanVoterDID)
	require.Equal(t, []string{"Like"}, innerKinds(rows))
	like := rows[0].ActivityID

	setAuthorTakedownStatus(t, w.db, fanVoterDID, true)
	runWorkerUntilIdle(t, worker)
	require.Equal(t, []deliveryOutcome{
		{Inbox: "https://a.test/inbox", State: "held", HeldReason: "pause", HeldSubject: fanVoterDID},
		{Inbox: "https://b.test/inbox", State: "held", HeldReason: "pause", HeldSubject: fanVoterDID},
	}, deliveriesOf(t, w.db, like), "setup: the Like is held on the voter's pause")

	setAuthorTakedownStatus(t, w.db, fanVoterDID, false)
	runWorkerUntilIdle(t, worker)
	assert.Equal(t, []deliveryOutcome{
		{Inbox: "https://a.test/inbox", State: "delivered"},
		{Inbox: "https://b.test/inbox", State: "delivered"},
	}, deliveriesOf(t, w.db, like), "the held Like is released and delivered")
}

// S37 (characterization): unusedVoteSeqTx returns the first seq neither of
// whose Announce ids (the cast's, the Undo's) is stored, past a run of used
// seqs longer than one read and with a seq used by its Undo alone.
func TestFanoutVotes_UnusedVoteSeqIsTheFirstFreeOne(t *testing.T) {
	ctx := context.Background()
	w := newFanoutWorld(t)
	svc := w.newService(t, atClock(fanNow))
	insert := func(t *testing.T, id string) {
		t.Helper()
		_, err := w.db.ExecContext(ctx, `
			INSERT INTO outbound_activities (activity_id, actor_did, kind, payload)
			VALUES ($1, $2, 'Announce', '{"type":"Announce"}'::jsonb)`, id, fanGroupDID)
		require.NoError(t, err)
	}
	seqOf := func(t *testing.T) int {
		t.Helper()
		tx, err := w.db.BeginTx(ctx, nil)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback() }()
		seq, err := svc.unusedVoteSeqTx(ctx, tx, fanVoteURI)
		require.NoError(t, err)
		return seq
	}
	assert.Equal(t, 0, seqOf(t), "no Announce of the vote is stored")

	for seq := 0; seq < 150; seq++ {
		if seq%2 == 0 {
			insert(t, outbound.GroupVoteAnnounceID(fanUserOrigin, fanVoteURI, operationCreate, seq))
		} else {
			insert(t, outbound.GroupVoteAnnounceID(fanUserOrigin, fanVoteURI, consume.OperationUndo, seq))
		}
	}
	insert(t, outbound.GroupVoteAnnounceID(fanUserOrigin, fanVoteURI, operationCreate, 151))
	assert.Equal(t, 150, seqOf(t), "the first seq neither Announce id of which is stored")
}
