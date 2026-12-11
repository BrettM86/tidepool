package fanout

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/store"
)

// Chunk 20 batch 3: replies made while their thread's root post is removed.
// Coves indexes them and shows every one once the post is restored (and
// shows replies under a removed comment throughout), so the Group holds
// them while the root is removed and announces each held reply's Create, at
// its current version and in thread order, after the restore's Undo{Delete}
// (and Update).

const (
	// Held replies, all by fanCommenterDID. fanHeldNestedRKey sorts BEFORE
	// fanHeldReplyRKey, so a flush in subject-URI order would send the
	// nested reply before its parent.
	fanHeldReplyRKey   = "3mfanheld0002"
	fanHeldReplyURI    = "at://did:plc:fanoutcommenter000000001/social.coves.community.comment/3mfanheld0002"
	fanHeldReplyNoteID = "https://coves.social/ap/object/did:plc:fanoutcommenter000000001/social.coves.community.comment/3mfanheld0002"

	fanHeldNestedRKey   = "3mfanheld0001"
	fanHeldNestedNoteID = "https://coves.social/ap/object/did:plc:fanoutcommenter000000001/social.coves.community.comment/3mfanheld0001"

	fanHeldDeletedRKey   = "3mfanheld0003"
	fanHeldDeletedNoteID = "https://coves.social/ap/object/did:plc:fanoutcommenter000000001/social.coves.community.comment/3mfanheld0003"

	fanHeldEditedRKey   = "3mfanheld0004"
	fanHeldEditedNoteID = "https://coves.social/ap/object/did:plc:fanoutcommenter000000001/social.coves.community.comment/3mfanheld0004"

	// fanHeldVoterCommentRKey is a held reply by fanVoterDID.
	fanHeldVoterCommentRKey   = "3mfanheld0005"
	fanHeldVoterCommentNoteID = "https://coves.social/ap/object/did:plc:fanoutvoter0000000000001/social.coves.community.comment/3mfanheld0005"
)

// createdNotes lists, in arrival order, the Note objects of the Create
// activities among posts.
func createdNotes(posts []receivedPost) []map[string]any {
	out := []map[string]any{}
	for _, inner := range receivedInnersOf(posts, "Create") {
		object, _ := inner["object"].(map[string]any)
		if object["type"] == "Note" {
			out = append(out, object)
		}
	}
	return out
}

// noteIDs lists the ids of notes.
func noteIDs(notes []map[string]any) []string {
	ids := []string{}
	for _, note := range notes {
		id, _ := note["id"].(string)
		ids = append(ids, id)
	}
	return ids
}

// newReplyWorld is a federating Group with the service Person minted, the
// fan-out at fanNow and the delivery worker over the followers' inbox.
func newReplyWorld(t *testing.T) replayWorld {
	t.Helper()
	w := newFanoutWorld(t)
	w.mintServicePerson(t)
	svc := w.newService(t, atClock(fanNow))
	inbox, client := w.serveFollowerInbox(t)
	worker := w.worker(t, client)
	return replayWorld{w: w, svc: svc, inbox: inbox, drain: func(t *testing.T) { runWorkerUntilIdle(t, worker) }}
}

// removeRoot consumes the post's removal (acceptance delete and removal
// create in one commit) by no named moderator.
func removeRoot(t *testing.T, r replayWorld) {
	t.Helper()
	accept(t, r.svc, "delete", fanPostURI, "")
	removal(t, r.svc, "create", fanPostURI, "")
}

// restoreRoot consumes the post's restore pinning cid.
func restoreRoot(t *testing.T, r replayWorld, cid string) {
	t.Helper()
	removal(t, r.svc, "delete", fanPostURI, "")
	accept(t, r.svc, "create", fanPostURI, cid)
}

// announceAndRemoveRoot announces the post and removes it, both delivered.
func announceAndRemoveRoot(t *testing.T, r replayWorld) {
	t.Helper()
	announcePost(t, r.svc, fanPostRKey, fanPostURI)
	r.drain(t)
	removeRoot(t, r)
	r.drain(t)
	requireInboxesReceived(t, r.inbox, []string{"Create", "Delete"}, "setup: the removal is delivered")
}

// B9 (acceptance): replies made while the root post is removed are held and
// announced after the restore, in thread order, each once at its current
// version; a held reply its author deleted is never announced.
func TestFanoutRestore_HeldRepliesAreAnnouncedInThreadOrderAfterTheRestore(t *testing.T) {
	r := newReplyWorld(t)
	announceAndRemoveRoot(t, r)

	authorPost(t, r.svc, "update", fanPostRKey, fanCIDB, "edited while removed")
	comment(t, r.svc, fanCommenterDID, "create", fanHeldReplyRKey, fanCIDA,
		commentRecord(fanPostURI, fanPostURI, "R1 words"))
	comment(t, r.svc, fanCommenterDID, "create", fanHeldNestedRKey, fanCIDA,
		commentRecord(fanPostURI, fanHeldReplyURI, "R2 words under R1"))
	comment(t, r.svc, fanCommenterDID, "create", fanHeldDeletedRKey, fanCIDA,
		commentRecord(fanPostURI, fanPostURI, "R3 words, soon deleted"))
	comment(t, r.svc, fanCommenterDID, "create", fanHeldEditedRKey, fanCIDA,
		commentRecord(fanPostURI, fanPostURI, "R4 first words"))
	assert.NoError(t, r.svc.HandleComment(context.Background(), fanCommenterDID, fanHeldDeletedRKey, "delete", "", nil),
		"the delete of a held reply is the fan-out's to claim")
	comment(t, r.svc, fanCommenterDID, "update", fanHeldEditedRKey, fanCIDB,
		commentRecord(fanPostURI, fanPostURI, "R4, edited"))
	r.drain(t)
	requireInboxesReceived(t, r.inbox, []string{"Create", "Delete"}, "nothing is announced while the root is removed")

	restoreRoot(t, r, fanCIDB)
	r.drain(t)

	for _, path := range []string{"a.test/inbox", "b.test/inbox"} {
		posts := receivedAt(r.inbox.received(), path)
		assert.Equal(t, []string{"Create", "Delete", "Undo", "Update", "Create", "Create", "Create"},
			receivedInnerTypes(posts), "what %s received, in order", path)

		updates := receivedInnersOf(posts, "Update")
		if assert.Len(t, updates, 1, "%s: one Update of the root", path) {
			page, _ := updates[0]["object"].(map[string]any)
			assert.Equal(t, "Page", page["type"], path)
			assert.Equal(t, fanPageID, page["id"], path)
			assert.Equal(t, "edited while removed", page["name"], "%s: the root's current version", path)
		}

		notes := createdNotes(posts)
		ids := noteIDs(notes)
		assert.ElementsMatch(t, []string{fanHeldReplyNoteID, fanHeldNestedNoteID, fanHeldEditedNoteID}, ids,
			"%s: each held reply is created once; the deleted one never", path)
		assert.NotContains(t, ids, fanHeldDeletedNoteID, "%s: no Create of the deleted reply", path)
		parentAt, childAt := -1, -1
		for i, id := range ids {
			switch id {
			case fanHeldReplyNoteID:
				parentAt = i
			case fanHeldNestedNoteID:
				childAt = i
			}
		}
		assert.True(t, parentAt >= 0 && childAt > parentAt,
			"%s: R1's Create arrives before R2's (thread order), got %v", path, ids)
		for _, note := range notes {
			switch note["id"] {
			case fanHeldNestedNoteID:
				assert.Equal(t, fanHeldReplyNoteID, note["inReplyTo"], "%s: R2 is threaded under R1", path)
			case fanHeldEditedNoteID:
				assert.Contains(t, note["content"], "R4, edited", "%s: R4 at its edited version", path)
			}
		}
		for _, inner := range receivedInnersOf(posts, "Delete") {
			assert.NotEqual(t, fanHeldDeletedNoteID, referenceID(inner["object"]), "%s: no Delete of the deleted reply", path)
		}
	}
}

// B10: Coves shows a reply under a removed comment throughout, so a reply
// to a removed comment (its root post announced) is announced at once, and
// the comment's restore sends its Undo{Delete} and no second Create.
func TestFanoutRestore_ReplyUnderARemovedCommentIsAnnouncedAtOnce(t *testing.T) {
	r := newReplyWorld(t)
	announcePost(t, r.svc, fanPostRKey, fanPostURI)
	comment(t, r.svc, fanCommenterDID, "create", fanCommentRKey, fanCIDA,
		commentRecord(fanPostURI, fanPostURI, "the parent"))
	r.drain(t)
	removal(t, r.svc, "create", fanCommentURI, "")
	r.drain(t)
	requireInboxesReceived(t, r.inbox, []string{"Create", "Create", "Delete"}, "setup: the comment removal is delivered")

	comment(t, r.svc, fanCommenterDID, "create", fanSecondCommentRKey, fanCIDA,
		commentRecord(fanPostURI, fanCommentURI, "a reply under the removed comment"))
	r.drain(t)
	requireInboxesReceived(t, r.inbox, []string{"Create", "Create", "Delete", "Create"},
		"the reply is announced while its parent is removed")

	removal(t, r.svc, "delete", fanCommentURI, "")
	r.drain(t)

	for _, path := range []string{"a.test/inbox", "b.test/inbox"} {
		posts := receivedAt(r.inbox.received(), path)
		assert.Equal(t, []string{"Create", "Create", "Delete", "Create", "Undo"}, receivedInnerTypes(posts),
			"what %s received, in order", path)
		notes := createdNotes(posts)
		assert.Equal(t, []string{fanNoteID, fanSecondNoteID}, noteIDs(notes), "%s: the reply is created once", path)
		if len(notes) == 2 {
			assert.Equal(t, fanNoteID, notes[1]["inReplyTo"], "%s: the reply is threaded under the removed comment", path)
		}
	}
}

// B11: the checks a reply passes at create are made again when a held
// reply is announced at the root's restore.
func TestFanoutRestore_HeldRepliesAreCheckedAgainAtTheRestore(t *testing.T) {
	ctx := context.Background()
	// heldControl is a held reply by fanCommenterDID that every check passes.
	heldControl := func(t *testing.T, r replayWorld) {
		comment(t, r.svc, fanCommenterDID, "create", fanHeldReplyRKey, fanCIDA,
			commentRecord(fanPostURI, fanPostURI, "a reply every check passes"))
	}
	deepURI := func(depth int) string {
		return fmt.Sprintf("at://%s/social.coves.community.comment/3mfandeep%04d", fanCommenterDID, depth)
	}
	deepNoteID := func(depth int) string {
		return fmt.Sprintf("https://coves.social/ap/object/%s/social.coves.community.comment/3mfandeep%04d", fanCommenterDID, depth)
	}
	for _, tc := range []struct {
		name string
		// arrange leaves the root removed with its replies held; the
		// harness restores the root at fanCIDA and drains.
		arrange func(t *testing.T, r replayWorld)
		// wantCreatedAtRestore is the Notes each inbox receives a Create of
		// after the restore's Undo, in order.
		wantCreatedAtRestore []string
		// wantWithheld are the held replies the restore withholds for good
		// (create_withheld).
		wantWithheld []string
		// afterRestore, when set, runs after the restore is drained and
		// checks what follows.
		afterRestore func(t *testing.T, r replayWorld)
	}{
		{
			name: "author banned in the Group before the restore",
			arrange: func(t *testing.T, r replayWorld) {
				announceAndRemoveRoot(t, r)
				heldControl(t, r)
				comment(t, r.svc, fanBannedDID, "create", fanBannedCommentRKey, fanCIDA,
					commentRecord(fanPostURI, fanPostURI, "held, then banned"))
				require.NoError(t, banReconciler(t, r.w).HandleBanRecord(ctx, fanGroupDID, fanBannedBanRKey, "create",
					fanBanCIDA, banRecord(fanBannedDID, "")))
			},
			wantCreatedAtRestore: []string{fanHeldReplyNoteID},
			wantWithheld:         []string{"at://" + fanBannedDID + "/social.coves.community.comment/" + fanBannedCommentRKey},
		},
		{
			name: "author opted out of federation before the restore",
			arrange: func(t *testing.T, r replayWorld) {
				announceAndRemoveRoot(t, r)
				heldControl(t, r)
				comment(t, r.svc, fanVoterDID, "create", fanHeldVoterCommentRKey, fanCIDA,
					commentRecord(fanPostURI, fanPostURI, "held, then opted out"))
				optOutPreference(t, r.w.db, fanVoterDID)
			},
			wantCreatedAtRestore: []string{fanHeldReplyNoteID},
			wantWithheld:         []string{"at://" + fanVoterDID + "/social.coves.community.comment/" + fanHeldVoterCommentRKey},
		},
		{
			// Depths 1 to 49 are real replies announced before the removal;
			// depths 50 and 51 are held. The flush measures depth through
			// the same state rows a live create does.
			name: "a held reply at depth 50 is announced, one at depth 51 is not",
			arrange: func(t *testing.T, r replayWorld) {
				announcePost(t, r.svc, fanPostRKey, fanPostURI)
				parent := fanPostURI
				for depth := 1; depth <= 49; depth++ {
					comment(t, r.svc, fanCommenterDID, "create", fmt.Sprintf("3mfandeep%04d", depth), fanCIDA,
						commentRecord(fanPostURI, parent, fmt.Sprintf("depth %d", depth)))
					parent = deepURI(depth)
				}
				r.drain(t)
				removeRoot(t, r)
				comment(t, r.svc, fanCommenterDID, "create", "3mfandeep0050", fanCIDA,
					commentRecord(fanPostURI, deepURI(49), "depth 50, held"))
				comment(t, r.svc, fanCommenterDID, "create", "3mfandeep0051", fanCIDA,
					commentRecord(fanPostURI, deepURI(50), "depth 51, held"))
				r.drain(t)
				for _, path := range []string{"a.test/inbox", "b.test/inbox"} {
					types := receivedInnerTypes(receivedAt(r.inbox.received(), path))
					require.Len(t, types, 51, "setup: %s received the post, 49 replies and the removal", path)
					require.Equal(t, "Delete", types[50], "setup: %s received the removal last", path)
				}
			},
			wantCreatedAtRestore: []string{deepNoteID(50)},
		},
		{
			name: "a held reply removed while held waits for its own restore",
			arrange: func(t *testing.T, r replayWorld) {
				announceAndRemoveRoot(t, r)
				heldControl(t, r)
				comment(t, r.svc, fanCommenterDID, "create", fanHeldEditedRKey, fanCIDA,
					commentRecord(fanPostURI, fanPostURI, "held, then removed"))
				removal(t, r.svc, "create", "at://did:plc:fanoutcommenter000000001/social.coves.community.comment/3mfanheld0004", "")
				comment(t, r.svc, fanCommenterDID, "update", fanHeldEditedRKey, fanCIDB,
					commentRecord(fanPostURI, fanPostURI, "held, removed, then edited"))
				// A reply under the removed held reply waits for its parent.
				comment(t, r.svc, fanCommenterDID, "create", fanHeldChildRKey, fanCIDA,
					commentRecord(fanPostURI, fanHeldEditedURI, "a child of the removed held reply"))
			},
			wantCreatedAtRestore: []string{fanHeldReplyNoteID},
			afterRestore: func(t *testing.T, r replayWorld) {
				before := map[string]int{}
				for _, path := range []string{"a.test/inbox", "b.test/inbox"} {
					before[path] = len(receivedAt(r.inbox.received(), path))
				}
				removal(t, r.svc, "delete", "at://did:plc:fanoutcommenter000000001/social.coves.community.comment/3mfanheld0004", "")
				r.drain(t)
				for _, path := range []string{"a.test/inbox", "b.test/inbox"} {
					since := receivedAt(r.inbox.received(), path)[before[path]:]
					assert.Equal(t, []string{"Create", "Create"}, receivedInnerTypes(since),
						"%s: the reply's own restore is its first Create, with no Undo, then its child's", path)
					notes := createdNotes(since)
					assert.Equal(t, []string{fanHeldEditedNoteID, fanHeldChildNoteID}, noteIDs(notes),
						"%s: the parent's Create, then the child's", path)
					if assert.Len(t, notes, 2, path) {
						assert.Equal(t, fanHeldEditedNoteID, notes[0]["id"], path)
						assert.Contains(t, notes[0]["content"], "held, removed, then edited", "%s: at its current version", path)
					}
				}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newReplyWorld(t)
			tc.arrange(t, r)
			r.drain(t)
			before := map[string]int{}
			for _, path := range []string{"a.test/inbox", "b.test/inbox"} {
				before[path] = len(receivedAt(r.inbox.received(), path))
			}

			restoreRoot(t, r, fanCIDA)
			r.drain(t)

			for _, path := range []string{"a.test/inbox", "b.test/inbox"} {
				since := receivedAt(r.inbox.received(), path)[before[path]:]
				want := []string{"Undo"}
				for range tc.wantCreatedAtRestore {
					want = append(want, "Create")
				}
				assert.Equal(t, want, receivedInnerTypes(since), "what %s received at the restore, in order", path)
				assert.Equal(t, tc.wantCreatedAtRestore, noteIDs(createdNotes(since)),
					"the Notes %s received a Create of at the restore", path)
			}
			for _, subject := range tc.wantWithheld {
				assert.Equal(t, store.UnsentCreateWithheld, announceState(t, r.w.db, subject).UnsentTransition,
					"%s is withheld for good at the restore", subject)
			}
			if tc.afterRestore != nil {
				tc.afterRestore(t, r)
			}
		})
	}
}

// B12: a reply held while the Group federates, under a post restored while
// the Group is frozen, is announced once by the resume's replay after the
// Undo{Delete}; a reply made while frozen stays withheld.
func TestFanoutReplay_HeldReplyOfAPostRestoredWhileFrozen(t *testing.T) {
	for _, tc := range []struct {
		name string
		// arrange leaves the Group frozen with the post restored.
		arrange      func(t *testing.T, r replayWorld)
		wantReceived []string
		wantCreated  []string
	}{
		{
			name: "reply held while federating is created once after the Undo",
			arrange: func(t *testing.T, r replayWorld) {
				announceAndRemoveRoot(t, r)
				comment(t, r.svc, fanCommenterDID, "create", fanHeldReplyRKey, fanCIDA,
					commentRecord(fanPostURI, fanPostURI, "held while federating"))
				r.drain(t)
				requireInboxesReceived(t, r.inbox, []string{"Create", "Delete"}, "the reply is held")
				freezeGroup(t, r.w)
				restoreRoot(t, r, fanCIDA)
			},
			wantReceived: []string{"Create", "Delete", "Undo", "Create"},
			wantCreated:  []string{fanHeldReplyNoteID},
		},
		{
			// Passes before this run (the reply is dropped today); kept to
			// guard the held-reply flush against announcing a create
			// withheld by a freeze.
			name: "reply made while frozen under the removed post stays withheld",
			arrange: func(t *testing.T, r replayWorld) {
				announceAndRemoveRoot(t, r)
				freezeGroup(t, r.w)
				comment(t, r.svc, fanCommenterDID, "create", fanHeldReplyRKey, fanCIDA,
					commentRecord(fanPostURI, fanPostURI, "made while frozen"))
				restoreRoot(t, r, fanCIDA)
			},
			wantReceived: []string{"Create", "Delete", "Undo"},
			wantCreated:  []string{},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newReplyWorld(t)
			tc.arrange(t, r)
			r.drain(t)
			requireInboxesReceived(t, r.inbox, []string{"Create", "Delete"}, "a frozen Group sends nothing")

			resumeGroupWith(t, r.w, r.svc)
			r.drain(t)
			// A second replay pass sends nothing more.
			require.NoError(t, r.svc.RetryOwed(context.Background(), DefaultOwedRetryLimits))
			freezeGroup(t, r.w)
			resumeGroupWith(t, r.w, r.svc)
			r.drain(t)

			for _, path := range []string{"a.test/inbox", "b.test/inbox"} {
				posts := receivedAt(r.inbox.received(), path)
				assert.Equal(t, tc.wantReceived, receivedInnerTypes(posts), "what %s received, in order", path)
				assert.Equal(t, tc.wantCreated, noteIDs(createdNotes(posts)), "%s: the reply Creates", path)
			}
		})
	}
}
