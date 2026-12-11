package fanout

import (
	"context"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Chunk 20 batch 2: a restore brings peers to the version Coves shows.
// Coves keeps indexing a removed subject's edits and shows the current
// version once it is restored, so after the Undo{Delete} each follower inbox
// receives exactly one Update at the current version when it differs from
// the version peers last received; nothing is announced for the edits made
// while the subject was removed.

// requireInboxesReceived asserts each follower shared inbox received want
// (inner activity types), in order.
func requireInboxesReceived(t *testing.T, inbox *followerInbox, want []string, msg string) {
	t.Helper()
	for _, path := range []string{"a.test/inbox", "b.test/inbox"} {
		require.Equal(t, want, receivedInnerTypes(receivedAt(inbox.received(), path)), "%s: %s", msg, path)
	}
}

// B6, B7, B8.
func TestFanoutRestore_SendsTheCurrentVersionOnceAfterTheUndo(t *testing.T) {
	const pageID = "https://coves.social/ap/object/did:plc:fanoutauthor000000000001/social.coves.community.postv2/3mfanpost0001"
	const noteID = "https://coves.social/ap/object/did:plc:fanoutcommenter000000001/social.coves.community.comment/3mfancmnt0001"

	announce := func(t *testing.T, r replayWorld) {
		authorPost(t, r.svc, "create", fanPostRKey, fanCIDA, "first title")
		accept(t, r.svc, "create", fanPostURI, fanCIDA)
	}
	remove := func(t *testing.T, r replayWorld) {
		accept(t, r.svc, "delete", fanPostURI, "")
		removal(t, r.svc, "create", fanPostURI, "")
	}
	// announceAndRemove ends with the Create and the removal's Delete
	// delivered to every inbox.
	announceAndRemove := func(t *testing.T, r replayWorld) {
		announce(t, r)
		r.drain(t)
		remove(t, r)
		r.drain(t)
		requireInboxesReceived(t, r.inbox, []string{"Create", "Delete"}, "setup: the removal is delivered")
	}
	// editTwice edits the removed post twice; nothing reaches the inboxes.
	editTwice := func(t *testing.T, r replayWorld) {
		authorPost(t, r.svc, "update", fanPostRKey, fanCIDB, "first edit")
		authorPost(t, r.svc, "update", fanPostRKey, fanCIDC, "second edit")
		r.drain(t)
		requireInboxesReceived(t, r.inbox, []string{"Create", "Delete"}, "nothing is announced for edits while removed")
	}
	announceCommentAndRemove := func(t *testing.T, r replayWorld) {
		announcePost(t, r.svc, fanPostRKey, fanPostURI)
		comment(t, r.svc, fanCommenterDID, "create", fanCommentRKey, fanCIDA,
			commentRecord(fanPostURI, fanPostURI, "first words"))
		r.drain(t)
		removal(t, r.svc, "create", fanCommentURI, "")
		r.drain(t)
		requireInboxesReceived(t, r.inbox, []string{"Create", "Create", "Delete"}, "setup: the comment removal is delivered")
	}

	type wantUpdate struct {
		actor, objectType, objectID, name, content string
	}
	for _, tc := range []struct {
		name    string
		arrange func(t *testing.T, r replayWorld)
		// wantReceived is what each follower inbox received over the run.
		wantReceived []string
		// wantUpdate is the one Update's inner actor and object; nil when
		// no Update is expected.
		wantUpdate *wantUpdate
	}{
		{
			name: "B6 post edited twice, acceptance create and removal delete in one commit",
			arrange: func(t *testing.T, r replayWorld) {
				announceAndRemove(t, r)
				editTwice(t, r)
				accept(t, r.svc, "create", fanPostURI, fanCIDC)
				removal(t, r.svc, "delete", fanPostURI, "")
			},
			wantReceived: []string{"Create", "Delete", "Undo", "Update"},
			wantUpdate: &wantUpdate{"https://coves.social/ap/actor/did:plc:fanoutauthor000000000001",
				"Page", pageID, "second edit", "the body of second edit"},
		},
		{
			name: "B6 post edited twice, removal deleted first and the acceptance carries the restore later",
			arrange: func(t *testing.T, r replayWorld) {
				announceAndRemove(t, r)
				editTwice(t, r)
				removal(t, r.svc, "delete", fanPostURI, "")
				r.drain(t)
				requireInboxesReceived(t, r.inbox, []string{"Create", "Delete"}, "a held post announces nothing")
				accept(t, r.svc, "create", fanPostURI, fanCIDC)
			},
			wantReceived: []string{"Create", "Delete", "Undo", "Update"},
			wantUpdate: &wantUpdate{"https://coves.social/ap/actor/did:plc:fanoutauthor000000000001",
				"Page", pageID, "second edit", "the body of second edit"},
		},
		{
			name: "B6 post edited twice and restored while the Group is frozen, then the Group resumes",
			arrange: func(t *testing.T, r replayWorld) {
				announceAndRemove(t, r)
				freezeGroup(t, r.w)
				editTwice(t, r)
				removal(t, r.svc, "delete", fanPostURI, "")
				accept(t, r.svc, "create", fanPostURI, fanCIDC)
				r.drain(t)
				requireInboxesReceived(t, r.inbox, []string{"Create", "Delete"}, "a frozen Group sends nothing")
				resumeGroupWith(t, r.w, r.svc)
			},
			wantReceived: []string{"Create", "Delete", "Undo", "Update"},
			wantUpdate: &wantUpdate{"https://coves.social/ap/actor/did:plc:fanoutauthor000000000001",
				"Page", pageID, "second edit", "the body of second edit"},
		},
		{
			name: "B6 post restored with no edit",
			arrange: func(t *testing.T, r replayWorld) {
				announceAndRemove(t, r)
				removal(t, r.svc, "delete", fanPostURI, "")
				accept(t, r.svc, "create", fanPostURI, fanCIDA)
			},
			wantReceived: []string{"Create", "Delete", "Undo"},
		},
		{
			name: "B7 an edit owed from a freeze survives a removal made while frozen",
			arrange: func(t *testing.T, r replayWorld) {
				announce(t, r)
				r.drain(t)
				freezeGroup(t, r.w)
				authorPost(t, r.svc, "update", fanPostRKey, fanCIDB, "edited while frozen")
				accept(t, r.svc, "update", fanPostURI, fanCIDB)
				remove(t, r)
				resumeGroupWith(t, r.w, r.svc)
				r.drain(t)
				requireInboxesReceived(t, r.inbox, []string{"Create", "Delete"},
					"the resume sends the Delete and no Update of a removed post")
				removal(t, r.svc, "delete", fanPostURI, "")
				accept(t, r.svc, "create", fanPostURI, fanCIDB)
			},
			wantReceived: []string{"Create", "Delete", "Undo", "Update"},
			wantUpdate: &wantUpdate{"https://coves.social/ap/actor/did:plc:fanoutauthor000000000001",
				"Page", pageID, "edited while frozen", "the body of edited while frozen"},
		},
		{
			name: "B8 comment edited twice while removed, then restored",
			arrange: func(t *testing.T, r replayWorld) {
				announceCommentAndRemove(t, r)
				comment(t, r.svc, fanCommenterDID, "update", fanCommentRKey, fanCIDB,
					commentRecord(fanPostURI, fanPostURI, "first comment edit"))
				comment(t, r.svc, fanCommenterDID, "update", fanCommentRKey, fanCIDC,
					commentRecord(fanPostURI, fanPostURI, "second comment edit"))
				r.drain(t)
				requireInboxesReceived(t, r.inbox, []string{"Create", "Create", "Delete"},
					"nothing is announced for edits while removed")
				removal(t, r.svc, "delete", fanCommentURI, "")
			},
			wantReceived: []string{"Create", "Create", "Delete", "Undo", "Update"},
			wantUpdate: &wantUpdate{"https://coves.social/ap/actor/did:plc:fanoutcommenter000000001",
				"Note", noteID, "", "second comment edit"},
		},
		{
			name: "B8 comment restored with no edit",
			arrange: func(t *testing.T, r replayWorld) {
				announceCommentAndRemove(t, r)
				removal(t, r.svc, "delete", fanCommentURI, "")
			},
			wantReceived: []string{"Create", "Create", "Delete", "Undo"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newFanoutWorld(t)
			w.mintServicePerson(t)
			svc := w.newService(t, atClock(fanNow))
			inbox, client := w.serveFollowerInbox(t)
			worker := w.worker(t, client)
			r := replayWorld{w: w, svc: svc, inbox: inbox, drain: func(t *testing.T) { runWorkerUntilIdle(t, worker) }}

			tc.arrange(t, r)
			runWorkerUntilIdle(t, worker)

			for _, path := range []string{"a.test/inbox", "b.test/inbox"} {
				posts := receivedAt(inbox.received(), path)
				assert.Equal(t, tc.wantReceived, receivedInnerTypes(posts), "what %s received, in order", path)
				updates := receivedInnersOf(posts, "Update")
				if tc.wantUpdate == nil {
					assert.Empty(t, updates, "%s: no Update", path)
					continue
				}
				require.Len(t, updates, 1, "%s: exactly one Update", path)
				assert.Equal(t, tc.wantUpdate.actor, updates[0]["actor"], "%s: the author's Update", path)
				object, _ := updates[0]["object"].(map[string]any)
				require.NotNil(t, object, "%s: the Update embeds its object", path)
				assert.Equal(t, tc.wantUpdate.objectType, object["type"], path)
				assert.Equal(t, tc.wantUpdate.objectID, object["id"], path)
				if tc.wantUpdate.name != "" {
					assert.Equal(t, tc.wantUpdate.name, object["name"], "%s: the Update carries the latest version", path)
				}
				assert.Contains(t, object["content"], tc.wantUpdate.content, "%s: the Update carries the latest version", path)
			}
		})
	}
}

// I13: a restore whose Undo{Delete} cannot be sent (the service Person is
// absent) sends no catch-up Update either: peers ignore an Update of an
// object they still hold removed, and the version would then count as
// received. Once the service Person exists, the retry sends the Undo and
// then the one Update at the current version.
func TestFanoutRestore_NoCatchUpUpdateBeforeTheUndo(t *testing.T) {
	w := newFanoutWorld(t)
	w.seedRemovalModerator(t)
	svc := w.newService(t, atClock(fanNow))
	inbox, client := w.serveFollowerInbox(t)
	worker := w.worker(t, client)

	authorPost(t, svc, "create", fanPostRKey, fanCIDA, "first title")
	accept(t, svc, "create", fanPostURI, fanCIDA)
	accept(t, svc, "delete", fanPostURI, "")
	removal(t, svc, "create", fanPostURI, fanRosterModeratorDID)
	runWorkerUntilIdle(t, worker)
	requireInboxesReceived(t, inbox, []string{"Create", "Delete"}, "setup: the moderator's removal is delivered")

	authorPost(t, svc, "update", fanPostRKey, fanCIDB, "edited while removed")
	removal(t, svc, "delete", fanPostURI, "")
	accept(t, svc, "create", fanPostURI, fanCIDB)
	runWorkerUntilIdle(t, worker)
	requireInboxesReceived(t, inbox, []string{"Create", "Delete"},
		"with no service Person to send the Undo, no Update goes out before it")
	require.NoError(t, svc.RetryOwed(context.Background(), DefaultOwedRetryLimits))
	runWorkerUntilIdle(t, worker)
	requireInboxesReceived(t, inbox, []string{"Create", "Delete"},
		"a retry while the service Person is still absent sends no Update either")

	w.mintServicePerson(t)
	require.NoError(t, svc.RetryOwed(context.Background(), DefaultOwedRetryLimits))
	runWorkerUntilIdle(t, worker)
	requireInboxesReceived(t, inbox, []string{"Create", "Delete", "Undo", "Update"},
		"the retry sends the Undo, then the Update at the current version")
	for _, path := range []string{"a.test/inbox", "b.test/inbox"} {
		updates := receivedInnersOf(receivedAt(inbox.received(), path), "Update")
		require.Len(t, updates, 1, path)
		page, _ := updates[0]["object"].(map[string]any)
		assert.Equal(t, "edited while removed", page["name"], "%s: the Update carries the current version", path)
	}
}

// A live edit of a subject whose restore's Undo{Delete} is still owed (the
// service Person is absent) sends no Update before the Undo either: it is
// recorded owed, and once the service Person exists the retry sends the
// Undo, then one Update at the current version.
func TestFanoutRestore_NoLiveEditUpdateBeforeTheUndo(t *testing.T) {
	for _, tc := range []struct {
		name string
		// announceAndRemove announces the subject, has the roster moderator
		// remove it and delivers both.
		announceAndRemove func(t *testing.T, w *fanoutWorld, svc *Service)
		// restoreAndEdit lifts the removal and edits the subject live.
		restoreAndEdit func(t *testing.T, svc *Service)
		setup          []string
	}{
		{
			name: "post",
			announceAndRemove: func(t *testing.T, w *fanoutWorld, svc *Service) {
				authorPost(t, svc, "create", fanPostRKey, fanCIDA, "first title")
				accept(t, svc, "create", fanPostURI, fanCIDA)
				accept(t, svc, "delete", fanPostURI, "")
				removal(t, svc, "create", fanPostURI, fanRosterModeratorDID)
			},
			restoreAndEdit: func(t *testing.T, svc *Service) {
				removal(t, svc, "delete", fanPostURI, "")
				accept(t, svc, "create", fanPostURI, fanCIDA)
				authorPost(t, svc, "update", fanPostRKey, fanCIDB, "edited after the restore")
				accept(t, svc, "update", fanPostURI, fanCIDB)
			},
			setup: []string{"Create", "Delete"},
		},
		{
			name: "comment",
			announceAndRemove: func(t *testing.T, w *fanoutWorld, svc *Service) {
				announcePost(t, svc, fanPostRKey, fanPostURI)
				comment(t, svc, fanCommenterDID, "create", fanCommentRKey, fanCIDA,
					commentRecord(fanPostURI, fanPostURI, "first words"))
				removal(t, svc, "create", fanCommentURI, fanRosterModeratorDID)
			},
			restoreAndEdit: func(t *testing.T, svc *Service) {
				removal(t, svc, "delete", fanCommentURI, "")
				comment(t, svc, fanCommenterDID, "update", fanCommentRKey, fanCIDB,
					commentRecord(fanPostURI, fanPostURI, "edited after the restore"))
			},
			setup: []string{"Create", "Create", "Delete"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newFanoutWorld(t)
			w.seedRemovalModerator(t)
			svc := w.newService(t, atClock(fanNow))
			inbox, client := w.serveFollowerInbox(t)
			worker := w.worker(t, client)

			tc.announceAndRemove(t, w, svc)
			runWorkerUntilIdle(t, worker)
			requireInboxesReceived(t, inbox, tc.setup, "setup: the moderator's removal is delivered")

			tc.restoreAndEdit(t, svc)
			runWorkerUntilIdle(t, worker)
			requireInboxesReceived(t, inbox, tc.setup,
				"with no service Person to send the Undo, the live edit's Update does not go out before it")

			w.mintServicePerson(t)
			require.NoError(t, svc.RetryOwed(context.Background(), DefaultOwedRetryLimits))
			runWorkerUntilIdle(t, worker)
			requireInboxesReceived(t, inbox, append(slices.Clone(tc.setup), "Undo", "Update"),
				"the retry sends the Undo, then the Update at the current version")
		})
	}
}

// Suggestion 8 (final review r2): a restore's Undo{Delete} cancelled at its
// claim leaves the catch-up Update enqueued with it owed too. Here the Group
// stops federating before the Undo is claimed and federates again before
// the Update is: the Update reaches peers that still hold the subject
// removed, and the resume replay's Undo comes after it. The replay then
// sends the Update at the current version again, after the Undo.
func TestFanoutRestore_CatchUpUpdateWaitsForAnUndoCancelledAtClaim(t *testing.T) {
	w := newFanoutWorld(t)
	w.seedRemovalModerator(t)
	w.mintServicePerson(t)
	svc := w.newService(t, atClock(fanNow))
	inbox, client := w.serveFollowerInbox(t)
	worker := w.worker(t, client)

	authorPost(t, svc, "create", fanPostRKey, fanCIDA, "first title")
	accept(t, svc, "create", fanPostURI, fanCIDA)
	accept(t, svc, "delete", fanPostURI, "")
	removal(t, svc, "create", fanPostURI, fanRosterModeratorDID)
	runWorkerUntilIdle(t, worker)
	requireInboxesReceived(t, inbox, []string{"Create", "Delete"}, "setup: the moderator's removal is delivered")

	authorPost(t, svc, "update", fanPostRKey, fanCIDB, "edited while removed")
	removal(t, svc, "delete", fanPostURI, "")
	accept(t, svc, "create", fanPostURI, fanCIDB)
	freezeGroup(t, w)
	for range 2 { // each inbox's Undo is cancelled at its claim
		worked, err := worker.DeliverNext(context.Background())
		require.NoError(t, err)
		require.True(t, worked)
	}
	var cancelledUndos int
	require.NoError(t, w.db.QueryRow(`
		SELECT count(*) FROM outbound_deliveries d JOIN outbound_activities a USING (activity_id)
		WHERE a.inner_kind = 'moderation_undo_delete' AND d.state = 'cancelled'`).Scan(&cancelledUndos))
	require.Equal(t, 2, cancelledUndos, "setup: both inboxes' Undo is cancelled at its claim, and no Update yet")
	resumeGroupWith(t, w, svc)
	runWorkerUntilIdle(t, worker)
	require.NoError(t, svc.RetryOwed(context.Background(), DefaultOwedRetryLimits))
	runWorkerUntilIdle(t, worker)

	for _, path := range []string{"a.test/inbox", "b.test/inbox"} {
		received := receivedAt(inbox.received(), path)
		types := receivedInnerTypes(received)
		undo := slices.Index(types, "Undo")
		require.NotEqual(t, -1, undo, "%s: the replay sends the Undo; got %v", path, types)
		after := receivedInnersOf(received[undo:], "Update")
		require.Len(t, after, 1, "%s: one Update follows the Undo; got %v", path, types)
		page, _ := after[0]["object"].(map[string]any)
		assert.Equal(t, "edited while removed", page["name"], "%s: the Update carries the current version", path)
	}
}
