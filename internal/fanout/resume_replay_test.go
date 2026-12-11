package fanout

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/outbound"
	"tidepool/internal/store"
)

// Chunk 14a: the transitions owed while a Group did not federate are
// replayed, once each, when it federates again (docs/PROTOCOL.md "Resume after a Group federates again").

// announcesSince returns the Group activities in after whose id is not in
// before.
func announcesSince(before, after []announceRow) []announceRow {
	seen := map[string]bool{}
	for _, r := range before {
		seen[r.ActivityID] = true
	}
	out := []announceRow{}
	for _, r := range after {
		if !seen[r.ActivityID] {
			out = append(out, r)
		}
	}
	return out
}

// B1 (acceptance): an announced native post edited and accepted again, and
// an announced native comment updated, while the Group is frozen are each
// announced once, with the new content, when the Group unfreezes.
func TestFanoutResume_ReplaysOwedUpdates(t *testing.T) {
	w := newFanoutWorld(t)
	svc := w.newService(t, atClock(fanNow))
	announcePost(t, svc, fanPostRKey, fanPostURI)
	comment(t, svc, fanCommenterDID, "create", fanCommentRKey, fanCIDA,
		commentRecord(fanPostURI, fanPostURI, "first words"))
	freezeGroup(t, w)

	authorPost(t, svc, "update", fanPostRKey, fanCIDB, "edited while frozen")
	accept(t, svc, "update", fanPostURI, fanCIDB)
	comment(t, svc, fanCommenterDID, "update", fanCommentRKey, fanCIDB,
		commentRecord(fanPostURI, fanPostURI, "comment edited while frozen"))
	require.Equal(t, store.UnsentUpdateOwed, announceState(t, w.db, fanPostURI).UnsentTransition)
	require.Equal(t, store.UnsentUpdateOwed, announceState(t, w.db, fanCommentURI).UnsentTransition)
	before := groupAnnounces(t, w.db)

	resumeGroupWith(t, w, svc)

	replayed := announcesSince(before, groupAnnounces(t, w.db))
	require.Equal(t, []string{"Update", "Update"}, innerKinds(replayed), "one Update per owed subject")
	page := announceOf(t, replayed, "Update", fanPageID)
	requireGroupAnnounce(t, page, "did:plc:fanoutauthor000000000001", "Update")
	assert.Equal(t, "Page", objectAt(t, page.Payload, "object", "object")["type"])
	assert.Equal(t, "edited while frozen", objectAt(t, page.Payload, "object", "object")["name"],
		"the Update carries the accepted edit")
	note := announceOf(t, replayed, "Update", fanNoteID)
	requireGroupAnnounce(t, note, "did:plc:fanoutcommenter000000001", "Update")
	assert.Equal(t, "Note", noteOf(t, note)["type"])
	assert.Contains(t, noteOf(t, note)["content"], "comment edited while frozen")

	for _, subject := range []string{fanPostURI, fanCommentURI} {
		state := announceState(t, w.db, subject)
		require.NotNil(t, state)
		assert.Empty(t, state.UnsentTransition, "%s: the owed Update is sent", subject)
		assert.Equal(t, "bafyreib2rxk3rybk3aobmv5cjuql3bm2twh4jo5uxgf5kpqrsqxi3jgxte", state.LastAnnouncedCID,
			"%s: peers now hold the edit", subject)
	}

	// Nothing is owed any more: another freeze and unfreeze sends nothing.
	settled := groupAnnounces(t, w.db)
	freezeGroup(t, w)
	resumeGroupWith(t, w, svc)
	assert.Empty(t, announcesSince(settled, groupAnnounces(t, w.db)), "a second resume replays nothing")
}

// B2: an author's delete of an announced native post or comment while the
// Group is frozen is announced once when the Group unfreezes.
func TestFanoutResume_ReplaysOwedAuthorDeletes(t *testing.T) {
	for _, tc := range []struct {
		name       string
		subjectURI string
		objectID   string
		authorDID  string
		del        func(t *testing.T, svc *Service)
	}{
		{
			name:       "post",
			subjectURI: fanPostURI,
			objectID:   "https://coves.social/ap/object/did:plc:fanoutauthor000000000001/social.coves.community.postv2/3mfanpost0001",
			authorDID:  "did:plc:fanoutauthor000000000001",
			del: func(t *testing.T, svc *Service) {
				authorPost(t, svc, "delete", fanPostRKey, "", "")
			},
		},
		{
			name:       "comment",
			subjectURI: fanCommentURI,
			objectID:   "https://coves.social/ap/object/did:plc:fanoutcommenter000000001/social.coves.community.comment/3mfancmnt0001",
			authorDID:  "did:plc:fanoutcommenter000000001",
			del: func(t *testing.T, svc *Service) {
				comment(t, svc, fanCommenterDID, "delete", fanCommentRKey, "", nil)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newFanoutWorld(t)
			svc := w.newService(t, atClock(fanNow))
			announcePost(t, svc, fanPostRKey, fanPostURI)
			comment(t, svc, fanCommenterDID, "create", fanCommentRKey, fanCIDA,
				commentRecord(fanPostURI, fanPostURI, "first words"))
			freezeGroup(t, w)
			tc.del(t, svc)
			require.Equal(t, store.UnsentDeleteOwed, announceState(t, w.db, tc.subjectURI).UnsentTransition)
			before := groupAnnounces(t, w.db)

			resumeGroupWith(t, w, svc)

			replayed := announcesSince(before, groupAnnounces(t, w.db))
			require.Equal(t, []string{"Delete"}, innerKinds(replayed), "one Delete for the owed subject")
			requireGroupAnnounce(t, replayed[0], tc.authorDID, "Delete")
			inner := innerActivity(t, replayed[0])
			assert.Equal(t, "Delete", inner["type"])
			assert.Equal(t, tc.objectID, innerObjectID(replayed[0].Payload))
			state := announceState(t, w.db, tc.subjectURI)
			require.NotNil(t, state)
			assert.Equal(t, "deleted", state.State)
			assert.Empty(t, state.UnsentTransition, "the owed Delete is sent")
		})
	}
}

// B3: of two votes undone while the Group is frozen, only the one whose
// Group Like peers received is withdrawn with the Group's Announce of the
// voter's Undo; both owed markers are cleared.
func TestFanoutResume_ReplaysOwedVoteUndoOfADeliveredLike(t *testing.T) {
	w := newFanoutWorld(t)
	svc := w.newService(t, atClock(fanNow))
	announcePost(t, svc, fanPostRKey, fanPostURI)
	announcePost(t, svc, fanSecondPostRKey, fanSecondPostURI)
	_, client := w.serveFollowerInbox(t)
	worker := w.worker(t, client)

	vote(t, svc, fanVoterDID, "create", fanVoteRKey, fanCIDA, fanPostURI, "up")
	runWorkerUntilIdle(t, worker)
	likes := announcesBy(groupAnnounces(t, w.db), fanVoterDID)
	require.Len(t, likes, 1)
	deliveredLike := likes[0]
	require.Equal(t, store.DeliveredStateDelivered, voteRow(t, w, fanVoteURI).DeliveredState)

	vote(t, svc, fanVoterDID, "create", fanSecondVoteRKey, fanCIDA, fanSecondPostURI, "up")
	freezeGroup(t, w)
	runWorkerUntilIdle(t, worker) // the second Like is cancelled at its claim, never delivered
	vote(t, svc, fanVoterDID, "delete", fanVoteRKey, "", fanPostURI, "")
	vote(t, svc, fanVoterDID, "delete", fanSecondVoteRKey, "", fanSecondPostURI, "")

	first := voteRow(t, w, fanVoteURI)
	require.NotNil(t, first)
	require.Equal(t, store.UnsentUndoOwed, first.UnsentTransition)
	second := voteRow(t, w, fanSecondVoteURI)
	require.NotNil(t, second)
	require.Equal(t, store.UnsentUndoOwed, second.UnsentTransition)
	before := groupAnnounces(t, w.db)

	resumeGroupWith(t, w, svc)

	replayed := announcesSince(before, groupAnnounces(t, w.db))
	require.Equal(t, []string{"Undo"}, innerKinds(replayed), "only the delivered Like is withdrawn")
	assert.Equal(t,
		outbound.GroupVoteAnnounceID("https://coves.social",
			"at://did:plc:fanoutvoter0000000000001/social.coves.feed.vote/3mfanvote0001", "undo", first.ActivitySeq),
		replayed[0].ActivityID)
	assert.Equal(t, first.RetractionActivityID, innerID(t, replayed[0]), "the owed Undo's own id")
	requireUndoOf(t, replayed[0], "Like", innerID(t, deliveredLike),
		"https://coves.social/ap/object/did:plc:fanoutauthor000000000001/social.coves.community.postv2/3mfanpost0001")

	for _, voteURI := range []string{fanVoteURI, fanSecondVoteURI} {
		if row := voteRow(t, w, voteURI); row != nil {
			assert.NotEqual(t, store.UnsentUndoOwed, row.UnsentTransition, "%s: nothing is owed any more", voteURI)
		}
	}
}

// B4 (guard): a post first accepted while the Group was frozen was private
// when posted, so the resume replay never announces it.
func TestFanoutResume_WithheldCreateIsNotReplayed(t *testing.T) {
	w := newFanoutWorld(t)
	svc := w.newService(t)
	freezeGroup(t, w)
	authorPost(t, svc, "create", fanPostRKey, fanCIDA, "first title")
	accept(t, svc, "create", fanPostURI, fanCIDA)

	resumeGroupWith(t, w, svc)

	assert.Empty(t, groupAnnounces(t, w.db), "nothing is announced")
	state := announceState(t, w.db, fanPostURI)
	require.NotNil(t, state)
	assert.Equal(t, "announced", state.State)
	assert.Equal(t, store.UnsentCreateWithheld, state.UnsentTransition)
	assert.Empty(t, state.LastAnnouncedCID)
}

// setup is the claim-time cancel harness: a fanout world with two follower
// inboxes and a worker delivering to them.
type setup struct {
	w      *fanoutWorld
	svc    *Service
	worker *outbound.Worker
}

func newClaimCancelSetup(t *testing.T) (setup, *followerInbox) {
	t.Helper()
	w := newFanoutWorld(t)
	svc := w.newService(t, atClock(fanNow))
	inbox, client := w.serveFollowerInbox(t)
	return setup{w: w, svc: svc, worker: w.worker(t, client)}, inbox
}

// B5: an Announce enqueued while the Group federates and cancelled at its
// claim because the Group froze in between is recorded owed (Create
// excepted) and reaches the followers once when the Group unfreezes.
func TestFanoutResume_ClaimTimeCancelIsOwedAndReplayed(t *testing.T) {
	const pageID = "https://coves.social/ap/object/did:plc:fanoutauthor000000000001/social.coves.community.postv2/3mfanpost0001"
	for _, tc := range []struct {
		name string
		// enqueue queues the Announce while the Group federates and returns
		// the receipts the resume must produce (path, inner kind, object).
		enqueue func(t *testing.T, s setup) []string
		// owed asserts the marker the claim-time cancel records.
		owed func(t *testing.T, s setup)
	}{
		{
			name: "an Update of an edited post",
			enqueue: func(t *testing.T, s setup) []string {
				announcePost(t, s.svc, fanPostRKey, fanPostURI)
				runWorkerUntilIdle(t, s.worker)
				authorPost(t, s.svc, "update", fanPostRKey, fanCIDB, "edited before the freeze")
				accept(t, s.svc, "update", fanPostURI, fanCIDB)
				return []string{"a.test/inbox Update " + pageID, "b.test/inbox Update " + pageID}
			},
			owed: func(t *testing.T, s setup) {
				assert.Equal(t, "update_owed", announceState(t, s.w.db, fanPostURI).UnsentTransition)
			},
		},
		{
			name: "an author Delete of a post",
			enqueue: func(t *testing.T, s setup) []string {
				announcePost(t, s.svc, fanPostRKey, fanPostURI)
				runWorkerUntilIdle(t, s.worker)
				authorPost(t, s.svc, "delete", fanPostRKey, "", "")
				return []string{"a.test/inbox Delete " + pageID, "b.test/inbox Delete " + pageID}
			},
			owed: func(t *testing.T, s setup) {
				assert.Equal(t, "delete_owed", announceState(t, s.w.db, fanPostURI).UnsentTransition)
			},
		},
		{
			name: "a Group vote Undo",
			enqueue: func(t *testing.T, s setup) []string {
				announcePost(t, s.svc, fanPostRKey, fanPostURI)
				vote(t, s.svc, fanVoterDID, "create", fanVoteRKey, fanCIDA, fanPostURI, "up")
				runWorkerUntilIdle(t, s.worker)
				likes := announcesBy(groupAnnounces(t, s.w.db), fanVoterDID)
				require.Len(t, likes, 1)
				likeID := innerID(t, likes[0])
				vote(t, s.svc, fanVoterDID, "delete", fanVoteRKey, "", fanPostURI, "")
				return []string{"a.test/inbox Undo " + likeID, "b.test/inbox Undo " + likeID}
			},
			owed: func(t *testing.T, s setup) {
				row := voteRow(t, s.w, fanVoteURI)
				require.NotNil(t, row, "the vote row keeps the owed Undo")
				assert.Equal(t, "undo_owed", row.UnsentTransition)
			},
		},
		{
			name: "a Create of a new post",
			enqueue: func(t *testing.T, s setup) []string {
				announcePost(t, s.svc, fanSecondPostRKey, fanSecondPostURI)
				return []string{}
			},
			owed: func(t *testing.T, s setup) {
				state := announceState(t, s.w.db, fanSecondPostURI)
				require.NotNil(t, state)
				assert.Empty(t, state.UnsentTransition, "a cancelled Create owes nothing")
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, inbox := newClaimCancelSetup(t)
			w, svc := s.w, s.svc
			want := tc.enqueue(t, s)

			freezeGroup(t, w)
			runWorkerUntilIdle(t, s.worker)
			tc.owed(t, s)

			received := len(inbox.received())
			resumeGroupWith(t, w, svc)
			runWorkerUntilIdle(t, s.worker)

			assert.ElementsMatch(t, want, receivedInner(inbox.received()[received:]),
				"each follower inbox receives the owed activity once")
		})
	}
}

// B5b: the same record event consumed again while the Group is still
// frozen, after the claim-time cancel recorded update_owed, keeps the Update
// owed, so it still reaches each follower once on unfreeze.
func TestFanoutResume_ReconsumedEventKeepsClaimTimeCancelOwed(t *testing.T) {
	const (
		pageID = "https://coves.social/ap/object/did:plc:fanoutauthor000000000001/social.coves.community.postv2/3mfanpost0001"
		noteID = "https://coves.social/ap/object/did:plc:fanoutcommenter000000001/social.coves.community.comment/3mfancmnt0001"
	)
	for _, tc := range []struct {
		name       string
		subjectURI string
		// enqueue queues the Update while the Group federates.
		enqueue func(t *testing.T, s setup)
		// reconsume replays the same record event at the same CID.
		reconsume func(t *testing.T, s setup)
		want      []string
	}{
		{
			name:       "a duplicate acceptance of an edited post",
			subjectURI: "at://did:plc:fanoutauthor000000000001/social.coves.community.postv2/3mfanpost0001",
			enqueue: func(t *testing.T, s setup) {
				announcePost(t, s.svc, fanPostRKey, fanPostURI)
				runWorkerUntilIdle(t, s.worker)
				authorPost(t, s.svc, "update", fanPostRKey, fanCIDB, "edited before the freeze")
				accept(t, s.svc, "update", fanPostURI, fanCIDB)
			},
			reconsume: func(t *testing.T, s setup) {
				accept(t, s.svc, "update", fanPostURI, fanCIDB)
			},
			want: []string{"a.test/inbox Update " + pageID, "b.test/inbox Update " + pageID},
		},
		{
			name:       "the same native comment update",
			subjectURI: "at://did:plc:fanoutcommenter000000001/social.coves.community.comment/3mfancmnt0001",
			enqueue: func(t *testing.T, s setup) {
				announcePost(t, s.svc, fanPostRKey, fanPostURI)
				comment(t, s.svc, fanCommenterDID, "create", fanCommentRKey, fanCIDA,
					commentRecord(fanPostURI, fanPostURI, "first words"))
				runWorkerUntilIdle(t, s.worker)
				comment(t, s.svc, fanCommenterDID, "update", fanCommentRKey, fanCIDB,
					commentRecord(fanPostURI, fanPostURI, "edited before the freeze"))
			},
			reconsume: func(t *testing.T, s setup) {
				comment(t, s.svc, fanCommenterDID, "update", fanCommentRKey, fanCIDB,
					commentRecord(fanPostURI, fanPostURI, "edited before the freeze"))
			},
			want: []string{"a.test/inbox Update " + noteID, "b.test/inbox Update " + noteID},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, inbox := newClaimCancelSetup(t)
			tc.enqueue(t, s)

			freezeGroup(t, s.w)
			runWorkerUntilIdle(t, s.worker)
			require.Equal(t, "update_owed", announceState(t, s.w.db, tc.subjectURI).UnsentTransition,
				"the claim-time cancel records the Update owed")

			tc.reconsume(t, s)
			state := announceState(t, s.w.db, tc.subjectURI)
			require.NotNil(t, state)
			assert.Equal(t, "update_owed", state.UnsentTransition,
				"the re-consumed event keeps the Update owed")

			received := len(inbox.received())
			resumeGroupWith(t, s.w, s.svc)
			runWorkerUntilIdle(t, s.worker)

			assert.ElementsMatch(t, tc.want, receivedInner(inbox.received()[received:]),
				"each follower inbox receives the owed Update once")
		})
	}
}

// B6: an owed Update of a post or comment whose author has since opted out
// of federation or been tombstoned is not sent on resume.
func TestFanoutResume_OwedUpdateOfAnAuthorWhoMayNotFederateIsNotSent(t *testing.T) {
	optOut := func(t *testing.T, w *fanoutWorld, did string) {
		optOutPreference(t, w.db, did)
	}
	tombstone := func(t *testing.T, w *fanoutWorld, did string) {
		_, err := w.db.ExecContext(context.Background(),
			`UPDATE ap_actors SET tombstoned_at = now() WHERE did = $1`, did)
		require.NoError(t, err)
		require.Equal(t, 1, actorRows(t, w.db, did), "the author persona is minted")
	}
	updatePost := func(t *testing.T, svc *Service) {
		authorPost(t, svc, "update", fanPostRKey, fanCIDB, "edited while frozen")
		accept(t, svc, "update", fanPostURI, fanCIDB)
	}
	updateComment := func(t *testing.T, svc *Service) {
		comment(t, svc, fanCommenterDID, "update", fanCommentRKey, fanCIDB,
			commentRecord(fanPostURI, fanPostURI, "comment edited while frozen"))
	}
	for _, tc := range []struct {
		name       string
		subjectURI string
		authorDID  string
		update     func(t *testing.T, svc *Service)
		disable    func(t *testing.T, w *fanoutWorld, did string)
	}{
		{name: "post author opted out", subjectURI: fanPostURI, authorDID: fanAuthorDID, update: updatePost, disable: optOut},
		{name: "post author tombstoned", subjectURI: fanPostURI, authorDID: fanAuthorDID, update: updatePost, disable: tombstone},
		{name: "commenter opted out", subjectURI: fanCommentURI, authorDID: fanCommenterDID, update: updateComment, disable: optOut},
		{name: "commenter tombstoned", subjectURI: fanCommentURI, authorDID: fanCommenterDID, update: updateComment, disable: tombstone},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newFanoutWorld(t)
			svc := w.newService(t, atClock(fanNow))
			announcePost(t, svc, fanPostRKey, fanPostURI)
			comment(t, svc, fanCommenterDID, "create", fanCommentRKey, fanCIDA,
				commentRecord(fanPostURI, fanPostURI, "first words"))
			freezeGroup(t, w)
			tc.update(t, svc)
			require.Equal(t, store.UnsentUpdateOwed, announceState(t, w.db, tc.subjectURI).UnsentTransition)
			tc.disable(t, w, tc.authorDID)
			before := groupAnnounces(t, w.db)

			resumeGroupWith(t, w, svc)

			assert.Empty(t, announcesSince(before, groupAnnounces(t, w.db)), "no Update is sent")
		})
	}
}
