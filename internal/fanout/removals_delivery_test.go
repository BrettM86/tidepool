package fanout

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/store"
)

// Chunk 14 batch 3: removal deliveries at claim, the frozen Group's replay
// of removals and restores, and serving removed subjects.

// receivedAt keeps the POSTs that reached path ("a.test/inbox" or
// "b.test/inbox"), in arrival order.
func receivedAt(posts []receivedPost, path string) []receivedPost {
	out := []receivedPost{}
	for _, p := range posts {
		if p.path == path {
			out = append(out, p)
		}
	}
	return out
}

// receivedInnerTypes lists each POST's inner activity type.
func receivedInnerTypes(posts []receivedPost) []string {
	types := []string{}
	for _, p := range posts {
		inner, _ := p.body["object"].(map[string]any)
		kind, _ := inner["type"].(string)
		types = append(types, kind)
	}
	return types
}

// receivedInnersOf returns the inner activities of kind among posts.
func receivedInnersOf(posts []receivedPost, kind string) []map[string]any {
	out := []map[string]any{}
	for _, p := range posts {
		inner, _ := p.body["object"].(map[string]any)
		if inner["type"] == kind {
			out = append(out, inner)
		}
	}
	return out
}

// deliveryStates is each delivery's inbox and state.
func deliveryStates(outcomes []deliveryOutcome) []string {
	out := []string{}
	for _, d := range outcomes {
		out = append(out, d.Inbox+" "+d.State)
	}
	return out
}

// B9: the roster moderator M's Announce{Delete} is enqueued and delivered
// to inbox A; then M stops (opts out of federation through the consumer,
// has the persona disabled, is delivery-paused or takedown-paused) before
// inbox B's delivery is claimed. B's delivery is neither cancelled nor held:
// B receives the Delete rebuilt for the service Person, same object and
// summary; A is not sent it again; the later restore's Undo reaches B after
// the Delete.
func TestFanoutDelivery_StoppedModeratorsDeleteGoesOutAsTheServicePerson(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name string
		stop func(t *testing.T, w *fanoutWorld, svc *Service)
	}{
		{
			name: "moderator opts out of federation",
			stop: func(t *testing.T, w *fanoutWorld, svc *Service) {
				w.consumeFederationRecord(t, svc, federationOptOutOf(fanRosterModeratorDID))
			},
		},
		{
			name: "moderator persona disabled",
			stop: func(t *testing.T, w *fanoutWorld, _ *Service) {
				require.NoError(t, store.NewAPActors(w.db).SetEnabled(ctx, fanRosterModeratorDID, false))
			},
		},
		{
			name: "moderator delivery-paused",
			stop: func(t *testing.T, w *fanoutWorld, _ *Service) {
				require.NoError(t, store.NewAPActors(w.db).SetPaused(ctx, fanRosterModeratorDID, true))
			},
		},
		{
			name: "moderator left the roster",
			stop: func(t *testing.T, w *fanoutWorld, _ *Service) {
				_, err := w.db.ExecContext(ctx, `DELETE FROM hosted_community_roles WHERE community_did = $1 AND member_did = $2`,
					fanGroupDID, fanRosterModeratorDID)
				require.NoError(t, err)
			},
		},
		{
			name: "moderator takedown-paused",
			stop: func(t *testing.T, w *fanoutWorld, _ *Service) {
				tx, err := w.db.BeginTx(ctx, nil)
				require.NoError(t, err)
				defer func() { _ = tx.Rollback() }()
				require.NoError(t, store.AddPauseSourceTx(ctx, tx, fanRosterModeratorDID, store.PauseSource{
					Kind: store.PauseSourceAccountStatus, Key: fanRosterModeratorDID, Status: "takendown",
				}))
				require.NoError(t, tx.Commit())
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newFanoutWorld(t)
			w.mintServicePerson(t)
			w.seedRemovalModerator(t)
			svc := w.newService(t)
			inbox, client := w.serveFollowerInbox(t)
			worker := w.worker(t, client)
			authorPost(t, svc, "create", fanPostRKey, fanCIDA, "first title")
			accept(t, svc, "create", fanPostURI, fanCIDA)
			runWorkerUntilIdle(t, worker)
			require.Equal(t, []string{"Create"}, receivedInnerTypes(receivedAt(inbox.received(), "b.test/inbox")),
				"setup: the post reached B")

			accept(t, svc, "delete", fanPostURI, "")
			removal(t, svc, "create", fanPostURI, fanRosterModeratorDID)
			rows := groupAnnounces(t, w.db)
			require.Equal(t, []string{"Create", "Delete"}, innerTypes(t, rows),
				"precondition: the moderator's removal Delete is enqueued")
			deleteRow := rows[1]

			worked, err := worker.DeliverNext(ctx)
			require.NoError(t, err)
			require.True(t, worked)
			atA := receivedAt(inbox.received(), "a.test/inbox")
			require.Equal(t, []string{"Create", "Delete"}, receivedInnerTypes(atA), "setup: A receives the Delete first")
			require.Equal(t, []string{"Create"}, receivedInnerTypes(receivedAt(inbox.received(), "b.test/inbox")),
				"setup: B has not received it yet")
			assert.Equal(t, "https://coves.social/ap/actor/did:plc:fanoutrostermod000000001",
				receivedInnersOf(atA, "Delete")[0]["actor"], "A receives the moderator's Delete")

			tc.stop(t, w, svc)
			runWorkerUntilIdle(t, worker)

			assert.Equal(t, []string{"https://a.test/inbox delivered", "https://b.test/inbox delivered"},
				deliveryStates(deliveriesOf(t, w.db, deleteRow.ActivityID)), "neither delivery is cancelled or held")
			atB := receivedAt(inbox.received(), "b.test/inbox")
			require.Equal(t, []string{"Create", "Delete"}, receivedInnerTypes(atB), "B receives the Delete")
			assert.Equal(t, "https://coves.social/ap/actor/did:plc:fanoutgroup0000000000001", atB[1].body["actor"])
			deleted := receivedInnersOf(atB, "Delete")[0]
			assert.Equal(t, "https://coves.social/ap/actor/did:tidepool:moderation", deleted["actor"],
				"B's Delete is the service Person's")
			assert.Equal(t, "https://coves.social/ap/object/did:plc:fanoutauthor000000000001/social.coves.community.postv2/3mfanpost0001",
				referenceID(deleted["object"]))
			assert.Equal(t, "spam", deleted["summary"])
			assert.Len(t, receivedInnersOf(receivedAt(inbox.received(), "a.test/inbox"), "Delete"), 1,
				"A is not sent the Delete again")

			removal(t, svc, "delete", fanPostURI, "")
			accept(t, svc, "create", fanPostURI, fanCIDA)
			runWorkerUntilIdle(t, worker)

			atB = receivedAt(inbox.received(), "b.test/inbox")
			require.Equal(t, []string{"Create", "Delete", "Undo"}, receivedInnerTypes(atB),
				"the restore's Undo reaches B after the Delete")
			undo := receivedInnersOf(atB, "Undo")[0]
			assert.Equal(t, "https://coves.social/ap/actor/did:tidepool:moderation", undo["actor"])
			undone, _ := undo["object"].(map[string]any)
			assert.Equal(t, "Delete", undone["type"])
			assert.Equal(t, "https://coves.social/ap/object/did:plc:fanoutauthor000000000001/social.coves.community.postv2/3mfanpost0001",
				referenceID(undone["object"]))
			assert.Len(t, receivedInnersOf(receivedAt(inbox.received(), "a.test/inbox"), "Delete"), 1,
				"A is still not sent the Delete again")
		})
	}
}

// replayWorld is one B10 row's world: the fan-out over a federating Group
// and drain, which runs the delivery worker until idle.
type replayWorld struct {
	w     *fanoutWorld
	svc   *Service
	drain func(t *testing.T)
	// deliverOne claims and delivers the next due delivery (inbox A's
	// before inbox B's of the same activity).
	deliverOne func(t *testing.T)
	// inbox is the followers' inbox server the worker delivers to.
	inbox *followerInbox
}

// B10: a Group frozen across removals and restores replays, on unfreeze
// through the resume hook, only the difference between what peers were
// sent and the subject's removal state: one service Person Delete with the
// summary, or one Undo of it, or nothing.
func TestFanoutReplay_RemovalsAndRestoresOfAFrozenGroup(t *testing.T) {
	announce := func(t *testing.T, r replayWorld) {
		authorPost(t, r.svc, "create", fanPostRKey, fanCIDA, "first title")
		accept(t, r.svc, "create", fanPostURI, fanCIDA)
	}
	remove := func(t *testing.T, r replayWorld) {
		accept(t, r.svc, "delete", fanPostURI, "")
		removal(t, r.svc, "create", fanPostURI, "")
	}
	restore := func(t *testing.T, r replayWorld) {
		removal(t, r.svc, "delete", fanPostURI, "")
		accept(t, r.svc, "create", fanPostURI, fanCIDA)
	}
	for _, tc := range []struct {
		name string
		// arrange runs with the Group federating; the row freezes it. The
		// harness then unfreezes it and drains the worker.
		arrange func(t *testing.T, r replayWorld)
		// wantReceived is the inner types each follower inbox received over
		// the whole run; wantReceivedB, when set, is inbox B's.
		wantReceived  []string
		wantReceivedB []string
		wantState     string
	}{
		{
			name: "(a) removal written while frozen",
			arrange: func(t *testing.T, r replayWorld) {
				announce(t, r)
				r.drain(t)
				freezeGroup(t, r.w)
				remove(t, r)
			},
			wantReceived: []string{"Create", "Delete"},
			wantState:    "removed",
		},
		{
			name: "(b) removal written while federating, its delivery cancelled at claim by a freeze",
			arrange: func(t *testing.T, r replayWorld) {
				announce(t, r)
				r.drain(t)
				remove(t, r)
				freezeGroup(t, r.w)
				r.drain(t)
			},
			wantReceived: []string{"Create", "Delete"},
			wantState:    "removed",
		},
		{
			name: "(c) removal and restore both while frozen",
			arrange: func(t *testing.T, r replayWorld) {
				announce(t, r)
				r.drain(t)
				freezeGroup(t, r.w)
				remove(t, r)
				restore(t, r)
			},
			wantReceived: []string{"Create"},
			wantState:    "announced",
		},
		{
			name: "(d) removal announced, restore while frozen",
			arrange: func(t *testing.T, r replayWorld) {
				announce(t, r)
				remove(t, r)
				r.drain(t)
				freezeGroup(t, r.w)
				restore(t, r)
			},
			wantReceived: []string{"Create", "Delete", "Undo"},
			wantState:    "announced",
		},
		{
			name: "(e) restore whose Undo delivery was cancelled at claim by a freeze",
			arrange: func(t *testing.T, r replayWorld) {
				announce(t, r)
				remove(t, r)
				r.drain(t)
				restore(t, r)
				freezeGroup(t, r.w)
				r.drain(t)
			},
			wantReceived: []string{"Create", "Delete", "Undo"},
			wantState:    "announced",
		},
		{
			name: "(f) removal announced, removal delete with no acceptance create while frozen",
			arrange: func(t *testing.T, r replayWorld) {
				announce(t, r)
				remove(t, r)
				r.drain(t)
				freezeGroup(t, r.w)
				removal(t, r.svc, "delete", fanPostURI, "")
			},
			wantReceived: []string{"Create", "Delete"},
			wantState:    "held",
		},
		{
			name: "(g) removal delivered to A only, its B delivery cancelled at claim, restore while frozen",
			arrange: func(t *testing.T, r replayWorld) {
				announce(t, r)
				r.drain(t)
				remove(t, r)
				r.deliverOne(t)
				freezeGroup(t, r.w)
				r.drain(t)
				restore(t, r)
			},
			wantReceived:  []string{"Create", "Delete", "Undo"},
			wantReceivedB: []string{"Create", "Undo"},
			wantState:     "announced",
		},
		{
			name: "(h) restore delivered to A only, its B delivery cancelled at claim, removed again while frozen",
			arrange: func(t *testing.T, r replayWorld) {
				announce(t, r)
				remove(t, r)
				r.drain(t)
				restore(t, r)
				r.deliverOne(t)
				freezeGroup(t, r.w)
				r.drain(t)
				remove(t, r)
			},
			wantReceived:  []string{"Create", "Delete", "Undo", "Delete"},
			wantReceivedB: []string{"Create", "Delete", "Delete"},
			wantState:     "removed",
		},
		{
			// Both moderation Announces cancelled at claim: the restore is
			// sent again, an Undo of a Delete no peer received, which peers
			// ignore (when in doubt, resend).
			name: "(i) removal and restore both cancelled at claim",
			arrange: func(t *testing.T, r replayWorld) {
				announce(t, r)
				r.drain(t)
				remove(t, r)
				restore(t, r)
				freezeGroup(t, r.w)
				r.drain(t)
			},
			wantReceived: []string{"Create", "Undo"},
			wantState:    "announced",
		},
		{
			// A removal and restore within one freeze put nothing on the
			// wire, and the edit owed from the freeze survives the removal:
			// the replay sends one Update at the edited version.
			name: "(j) edit owed from the freeze, then removal and restore while frozen",
			arrange: func(t *testing.T, r replayWorld) {
				announce(t, r)
				r.drain(t)
				freezeGroup(t, r.w)
				authorPost(t, r.svc, "update", fanPostRKey, fanCIDB, "edited while frozen")
				accept(t, r.svc, "update", fanPostURI, fanCIDB)
				require.Equal(t, store.UnsentUpdateOwed, announceState(t, r.w.db, fanPostURI).UnsentTransition,
					"setup: the edit is owed")
				remove(t, r)
				removal(t, r.svc, "delete", fanPostURI, "")
				accept(t, r.svc, "create", fanPostURI, fanCIDB)
			},
			wantReceived: []string{"Create", "Update"},
			wantState:    "announced",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newFanoutWorld(t)
			w.mintServicePerson(t)
			svc := w.newService(t)
			inbox, client := w.serveFollowerInbox(t)
			worker := w.worker(t, client)
			r := replayWorld{w: w, svc: svc, drain: func(t *testing.T) { runWorkerUntilIdle(t, worker) },
				deliverOne: func(t *testing.T) {
					worked, err := worker.DeliverNext(context.Background())
					require.NoError(t, err)
					require.True(t, worked)
				}}

			tc.arrange(t, r)
			resumeGroupWith(t, w, svc)
			runWorkerUntilIdle(t, worker)

			for _, path := range []string{"a.test/inbox", "b.test/inbox"} {
				posts := receivedAt(inbox.received(), path)
				want := tc.wantReceived
				if path == "b.test/inbox" && tc.wantReceivedB != nil {
					want = tc.wantReceivedB
				}
				assert.Equal(t, want, receivedInnerTypes(posts), "what %s received", path)
				for _, deleted := range receivedInnersOf(posts, "Delete") {
					assert.Equal(t, "https://coves.social/ap/actor/did:tidepool:moderation", deleted["actor"])
					assert.Equal(t, "https://coves.social/ap/object/did:plc:fanoutauthor000000000001/social.coves.community.postv2/3mfanpost0001",
						referenceID(deleted["object"]))
					assert.Equal(t, "spam", deleted["summary"])
				}
				for _, undo := range receivedInnersOf(posts, "Undo") {
					assert.Equal(t, "https://coves.social/ap/actor/did:tidepool:moderation", undo["actor"])
					undone, _ := undo["object"].(map[string]any)
					assert.Equal(t, "Delete", undone["type"])
					assert.Equal(t, "https://coves.social/ap/actor/did:tidepool:moderation", undone["actor"])
					assert.Equal(t, "https://coves.social/ap/object/did:plc:fanoutauthor000000000001/social.coves.community.postv2/3mfanpost0001",
						referenceID(undone["object"]))
					assert.Equal(t, "spam", undone["summary"])
				}
				// The only row with an Update, (j), owes the edit at CIDB.
				for _, update := range receivedInnersOf(posts, "Update") {
					page, _ := update["object"].(map[string]any)
					assert.Equal(t, "edited while frozen", page["name"], "the Update carries the owed edit")
				}
			}
			state := announceState(t, w.db, fanPostURI)
			require.NotNil(t, state)
			assert.Equal(t, tc.wantState, state.State)
		})
	}
}

// B11: with the object cache filled by a GET before the removal, a removed
// announced native post and native comment each answer 410 with a
// Tombstone, the post's Announce{Create} answers 410 and the Group outbox
// omits the post; once restored, both are served again and the post is
// back in the outbox.
func TestHostedObject_RemovedSubjectsAreGoneUntilRestored(t *testing.T) {
	w := newCachedFanoutWorld(t)
	w.mintServicePerson(t)
	svc := w.newService(t, atClock(fanNow))
	announcePost(t, svc, fanPostRKey, fanPostURI)
	announcePost(t, svc, fanSecondPostRKey, fanSecondPostURI)
	comment(t, svc, fanCommenterDID, "create", fanCommentRKey, fanCIDA,
		commentRecord(fanSecondPostURI, fanSecondPostURI, "a comment to remove"))
	createPath := strings.TrimPrefix(announceOf(t, groupAnnounces(t, w.db), "Create", fanPageID).ActivityID, fanUserOrigin)

	assert.Equal(t, "https://coves.social/ap/object/did:plc:fanoutauthor000000000001/social.coves.community.postv2/3mfanpost0001",
		requireServedObject(t, w, fanPageID)["id"], "the cache holds the Page")
	assert.Equal(t, "https://coves.social/ap/object/did:plc:fanoutcommenter000000001/social.coves.community.comment/3mfancmnt0001",
		requireServedObject(t, w, fanNoteID)["id"], "the cache holds the Note")
	code, _ := w.getUserOrigin(t, createPath)
	require.Equal(t, http.StatusOK, code, "setup: the post's Announce{Create} is served")
	require.ElementsMatch(t, []string{fanPageID, fanSecondPageID}, outboxPageIDs(t, w), "setup: both posts are in the outbox")

	accept(t, svc, "delete", fanPostURI, "")
	removal(t, svc, "create", fanPostURI, "")
	removal(t, svc, "create", fanCommentURI, "")

	assertTombstone(t, w, "https://coves.social/ap/object/did:plc:fanoutauthor000000000001/social.coves.community.postv2/3mfanpost0001", "Page")
	assertTombstone(t, w, "https://coves.social/ap/object/did:plc:fanoutcommenter000000001/social.coves.community.comment/3mfancmnt0001", "Note")
	code, _ = w.getUserOrigin(t, createPath)
	assert.Equal(t, http.StatusGone, code, "the removed post's Announce{Create} answers 410")
	assert.Equal(t, []string{"https://coves.social/ap/object/did:plc:fanoutauthor000000000001/social.coves.community.postv2/3mfanpost0002"},
		outboxPageIDs(t, w), "the outbox omits the removed post")

	// The post's restore, acceptance create first: until the removal is
	// deleted the post stays removed.
	accept(t, svc, "create", fanPostURI, fanCIDA)
	assertTombstone(t, w, "https://coves.social/ap/object/did:plc:fanoutauthor000000000001/social.coves.community.postv2/3mfanpost0001", "Page")
	removal(t, svc, "delete", fanPostURI, "")
	removal(t, svc, "delete", fanCommentURI, "")

	assert.Equal(t, "https://coves.social/ap/object/did:plc:fanoutauthor000000000001/social.coves.community.postv2/3mfanpost0001",
		requireServedObject(t, w, fanPageID)["id"], "the restored Page is served")
	assert.Equal(t, "https://coves.social/ap/object/did:plc:fanoutcommenter000000001/social.coves.community.comment/3mfancmnt0001",
		requireServedObject(t, w, fanNoteID)["id"], "the restored Note is served")
	code, _ = w.getUserOrigin(t, createPath)
	assert.Equal(t, http.StatusOK, code, "the restored post's Announce{Create} is served")
	assert.ElementsMatch(t, []string{
		"https://coves.social/ap/object/did:plc:fanoutauthor000000000001/social.coves.community.postv2/3mfanpost0001",
		"https://coves.social/ap/object/did:plc:fanoutauthor000000000001/social.coves.community.postv2/3mfanpost0002",
	}, outboxPageIDs(t, w), "the restored post is back in the outbox")
}
