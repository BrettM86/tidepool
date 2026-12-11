package fanout

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/store"
)

// Chunk 20 review round 1: edits in a removed post's thread, the held
// reply's consent check, a held reply that fails at the restore, and the
// window between a removal's clear and its acceptance.

const (
	fanHeldChildRKey   = "3mfanheld0006"
	fanHeldChildNoteID = "https://coves.social/ap/object/did:plc:fanoutcommenter000000001/social.coves.community.comment/3mfanheld0006"
	fanHeldEditedURI   = "at://did:plc:fanoutcommenter000000001/social.coves.community.comment/3mfanheld0004"
)

// inboxCounts records how many posts each follower inbox has received.
func inboxCounts(r replayWorld) map[string]int {
	counts := map[string]int{}
	for _, path := range []string{"a.test/inbox", "b.test/inbox"} {
		counts[path] = len(receivedAt(r.inbox.received(), path))
	}
	return counts
}

// receivedSince is what the inbox at path received after before[path].
func receivedSince(r replayWorld, before map[string]int, path string) []receivedPost {
	return receivedAt(r.inbox.received(), path)[before[path]:]
}

// updatedNotes lists the Note objects of the Update activities among posts.
func updatedNotes(posts []receivedPost) []map[string]any {
	out := []map[string]any{}
	for _, inner := range receivedInnersOf(posts, "Update") {
		object, _ := inner["object"].(map[string]any)
		if object["type"] == "Note" {
			out = append(out, object)
		}
	}
	return out
}

// requireCommentUpdate asserts posts hold exactly one Update, of noteID, at
// content.
func requireCommentUpdate(t *testing.T, posts []receivedPost, path, noteID, content string) {
	t.Helper()
	notes := updatedNotes(posts)
	require.Len(t, notes, 1, "%s: one Update of the comment", path)
	assert.Equal(t, noteID, notes[0]["id"], path)
	assert.Contains(t, notes[0]["content"], content, "%s: the comment's current version", path)
}

// I1: Coves keeps indexing the edits of comments in a removed post's thread
// and shows their current versions once the post is restored, so each
// changed comment gets one Update after the root's Undo, in thread order
// with the held replies' Creates.
func TestFanoutRestore_EditsInARemovedThreadAreSentAfterTheRestore(t *testing.T) {
	announceComment := func(t *testing.T, r replayWorld) {
		announcePost(t, r.svc, fanPostRKey, fanPostURI)
		comment(t, r.svc, fanCommenterDID, "create", fanCommentRKey, fanCIDA,
			commentRecord(fanPostURI, fanPostURI, "first words"))
		r.drain(t)
	}
	editTwice := func(t *testing.T, r replayWorld) {
		comment(t, r.svc, fanCommenterDID, "update", fanCommentRKey, fanCIDB,
			commentRecord(fanPostURI, fanPostURI, "edit one"))
		comment(t, r.svc, fanCommenterDID, "update", fanCommentRKey, fanCIDC,
			commentRecord(fanPostURI, fanPostURI, "edit two"))
	}

	t.Run("an announced comment edited while its root is removed", func(t *testing.T) {
		r := newReplyWorld(t)
		announceComment(t, r)
		removeRoot(t, r)
		r.drain(t)
		requireInboxesReceived(t, r.inbox, []string{"Create", "Create", "Delete"}, "setup: the removal is delivered")
		editTwice(t, r)
		comment(t, r.svc, fanCommenterDID, "create", fanHeldReplyRKey, fanCIDA,
			commentRecord(fanPostURI, fanCommentURI, "a held reply under the edited comment"))
		r.drain(t)
		requireInboxesReceived(t, r.inbox, []string{"Create", "Create", "Delete"}, "nothing is announced while removed")

		before := inboxCounts(r)
		restoreRoot(t, r, fanCIDA)
		r.drain(t)
		for _, path := range []string{"a.test/inbox", "b.test/inbox"} {
			since := receivedSince(r, before, path)
			assert.Equal(t, []string{"Undo", "Update", "Create"}, receivedInnerTypes(since),
				"%s: the root's Undo, the comment's Update, then the reply under it", path)
			requireCommentUpdate(t, since, path, fanNoteID, "edit two")
			assert.Equal(t, []string{fanHeldReplyNoteID}, noteIDs(createdNotes(since)), path)
		}
		assert.Equal(t, fanCIDC, announceState(t, r.w.db, fanCommentURI).LastAnnouncedCID)
	})

	for _, commentFirst := range []bool{false, true} {
		name := "a removed comment under a removed root, the root restored first"
		if commentFirst {
			name = "a removed comment under a removed root, the comment restored first"
		}
		t.Run(name, func(t *testing.T) {
			r := newReplyWorld(t)
			announceComment(t, r)
			removal(t, r.svc, "create", fanCommentURI, "")
			r.drain(t)
			removeRoot(t, r)
			r.drain(t)
			requireInboxesReceived(t, r.inbox, []string{"Create", "Create", "Delete", "Delete"},
				"setup: both removals are delivered")
			editTwice(t, r)
			r.drain(t)
			requireInboxesReceived(t, r.inbox, []string{"Create", "Create", "Delete", "Delete"},
				"nothing is announced while removed")

			restoreComment := func() { removal(t, r.svc, "delete", fanCommentURI, "") }
			restore := func() { restoreRoot(t, r, fanCIDA) }
			// While the root is removed the comment's restore sends its Undo
			// alone: a peer refuses an Update under a removed post.
			wantFirst, wantSecond := []string{"Undo"}, []string{"Undo", "Update"}
			if commentFirst {
				restore, restoreComment = restoreComment, restore
			}
			before := inboxCounts(r)
			restore()
			r.drain(t)
			for _, path := range []string{"a.test/inbox", "b.test/inbox"} {
				assert.Equal(t, wantFirst, receivedInnerTypes(receivedSince(r, before, path)), "%s: the first restore", path)
			}
			before = inboxCounts(r)
			restoreComment()
			r.drain(t)
			for _, path := range []string{"a.test/inbox", "b.test/inbox"} {
				since := receivedSince(r, before, path)
				assert.Equal(t, wantSecond, receivedInnerTypes(since), "%s: the second restore", path)
				requireCommentUpdate(t, since, path, fanNoteID, "edit two")
			}
		})
	}
}

// I2: a held reply's author who opted out is never minted a persona, as a
// live reply's is not.
func TestFanoutRestore_HeldReplyOfAnOptedOutAuthorMintsNoPersona(t *testing.T) {
	r := newReplyWorld(t)
	announceAndRemoveRoot(t, r)
	optOutPreference(t, r.w.db, fanVoterDID)
	require.Zero(t, actorRows(t, r.w.db, fanVoterDID), "setup: the voter has no persona")

	comment(t, r.svc, fanVoterDID, "create", fanHeldVoterCommentRKey, fanCIDA,
		commentRecord(fanPostURI, fanPostURI, "a reply by an author who opted out"))

	assert.Zero(t, actorRows(t, r.w.db, fanVoterDID), "no persona is minted for an author who opted out")
	assert.Nil(t, announceState(t, r.w.db,
		"at://"+fanVoterDID+"/social.coves.community.comment/"+fanHeldVoterCommentRKey),
		"nothing is held for an author who opted out")
}

// I3, I4: a held reply whose announce fails at the restore is rolled back
// alone: the restore's Undo and the thread's other replies go out, the
// failing reply stays held, and RetryOwed announces it once it can be.
func TestFanoutRestore_AFailingHeldReplyLeavesTheRestoreAndIsRetried(t *testing.T) {
	ctx := context.Background()
	r := newReplyWorld(t)
	announceAndRemoveRoot(t, r)
	comment(t, r.svc, fanCommenterDID, "create", fanHeldReplyRKey, fanCIDA,
		commentRecord(fanPostURI, fanPostURI, "R1 words"))
	comment(t, r.svc, fanCommenterDID, "create", fanHeldEditedRKey, fanCIDA,
		commentRecord(fanPostURI, fanPostURI, "R4 words"))
	// R1's stored record no longer renders (over the lexicon's length).
	_, err := r.w.db.ExecContext(ctx, `
		UPDATE group_announce_states SET record = jsonb_set(record, '{content}', to_jsonb(repeat('x', 200000)))
		WHERE subject_uri = $1`, fanHeldReplyURI)
	require.NoError(t, err)

	before := inboxCounts(r)
	restoreRoot(t, r, fanCIDA)
	r.drain(t)
	for _, path := range []string{"a.test/inbox", "b.test/inbox"} {
		since := receivedSince(r, before, path)
		assert.Equal(t, []string{"Undo", "Create"}, receivedInnerTypes(since), "%s: the restore goes out", path)
		assert.Equal(t, []string{fanHeldEditedNoteID}, noteIDs(createdNotes(since)), path)
	}
	assert.Equal(t, store.UnsentReplyHeld, announceState(t, r.w.db, fanHeldReplyURI).UnsentTransition,
		"the failing reply stays held")
	groups, err := store.FederatingGroupsWithOwedTransitions(ctx, r.w.db, "", 10)
	require.NoError(t, err)
	assert.Equal(t, []string{fanGroupDID}, groups, "RetryOwed revisits the Group of a stuck held reply")

	_, err = r.w.db.ExecContext(ctx, `
		UPDATE group_announce_states SET record = jsonb_set(record, '{content}', to_jsonb('R1 words'::text))
		WHERE subject_uri = $1`, fanHeldReplyURI)
	require.NoError(t, err)
	before = inboxCounts(r)
	require.NoError(t, r.svc.RetryOwed(ctx, DefaultOwedRetryLimits))
	r.drain(t)
	for _, path := range []string{"a.test/inbox", "b.test/inbox"} {
		since := receivedSince(r, before, path)
		assert.Equal(t, []string{"Create"}, receivedInnerTypes(since), "%s: RetryOwed announces it", path)
		assert.Equal(t, []string{fanHeldReplyNoteID}, noteIDs(createdNotes(since)), path)
	}
	groups, err = store.FederatingGroupsWithOwedTransitions(ctx, r.w.db, "", 10)
	require.NoError(t, err)
	assert.Empty(t, groups, "nothing is owed once it is announced")
}

// I3: the reply under a held reply the community removed waits for its
// parent's restore, so it does not make RetryOwed revisit its Group.
func TestFanoutRestore_ReplyUnderARemovedHeldReplyIsNotRetried(t *testing.T) {
	ctx := context.Background()
	r := newReplyWorld(t)
	announceAndRemoveRoot(t, r)
	comment(t, r.svc, fanCommenterDID, "create", fanHeldEditedRKey, fanCIDA,
		commentRecord(fanPostURI, fanPostURI, "held, then removed"))
	removal(t, r.svc, "create", fanHeldEditedURI, "")
	comment(t, r.svc, fanCommenterDID, "create", fanHeldChildRKey, fanCIDA,
		commentRecord(fanPostURI, fanHeldEditedURI, "a child of the removed held reply"))
	restoreRoot(t, r, fanCIDA)
	r.drain(t)
	requireInboxesReceived(t, r.inbox, []string{"Create", "Delete", "Undo"}, "the restore announces neither")

	groups, err := store.FederatingGroupsWithOwedTransitions(ctx, r.w.db, "", 10)
	require.NoError(t, err)
	assert.Empty(t, groups, "a reply waiting for its held parent's restore owes nothing yet")
}

// Window: a reply made after the removal clears but before the acceptance
// carries the restore is held and announced by that restore.
func TestFanoutRestore_ReplyMadeWhileTheRestoreAwaitsItsAcceptanceIsHeld(t *testing.T) {
	r := newReplyWorld(t)
	announceAndRemoveRoot(t, r)
	removal(t, r.svc, "delete", fanPostURI, "")
	comment(t, r.svc, fanCommenterDID, "create", fanHeldReplyRKey, fanCIDA,
		commentRecord(fanPostURI, fanPostURI, "made before the acceptance came back"))
	r.drain(t)
	requireInboxesReceived(t, r.inbox, []string{"Create", "Delete"}, "nothing goes out before the acceptance")

	accept(t, r.svc, "create", fanPostURI, fanCIDA)
	r.drain(t)
	for _, path := range []string{"a.test/inbox", "b.test/inbox"} {
		posts := receivedAt(r.inbox.received(), path)
		assert.Equal(t, []string{"Create", "Delete", "Undo", "Create"}, receivedInnerTypes(posts), path)
		assert.Equal(t, []string{fanHeldReplyNoteID}, noteIDs(createdNotes(posts)), path)
	}
}

// I6: a restore's Undo{Delete} and catch-up Update are enqueued in one
// transaction; readers that take a subject's latest Announce by created_at
// must see the Update as the later one. Both cancelled at claim (the Group
// froze first), the post owes its Update, and the resume sends the Undo
// then the Update.
func TestFanoutRestore_TheCatchUpUpdateIsTheLatestAnnounceOfItsTransaction(t *testing.T) {
	ctx := context.Background()
	r := newReplyWorld(t)
	announceAndRemoveRoot(t, r)
	authorPost(t, r.svc, "update", fanPostRKey, fanCIDB, "edited while removed")
	restoreRoot(t, r, fanCIDB)
	freezeGroup(t, r.w)
	r.drain(t)
	requireInboxesReceived(t, r.inbox, []string{"Create", "Delete"}, "a frozen Group sends nothing")

	tx, err := r.w.db.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	cancelled, err := store.LatestAnnounceCancelledTx(ctx, tx, fanGroupDID, fanPostURI)
	require.NoError(t, err)
	assert.True(t, cancelled, "the post's latest Announce is its cancelled Update")
	var latestKind string
	require.NoError(t, tx.QueryRowContext(ctx, `
		SELECT COALESCE(inner_kind, kind) FROM outbound_activities
		WHERE actor_did = $1 AND object_at_uri = $2 AND kind = 'Announce'
		ORDER BY created_at DESC, activity_id DESC LIMIT 1`, fanGroupDID, fanPostURI).Scan(&latestKind))
	assert.Equal(t, "Update", latestKind, "the Update sorts after the Undo of its transaction")
	require.NoError(t, tx.Rollback())
	assert.Equal(t, store.UnsentUpdateOwed, announceState(t, r.w.db, fanPostURI).UnsentTransition)

	resumeGroupWith(t, r.w, r.svc)
	r.drain(t)
	requireInboxesReceived(t, r.inbox, []string{"Create", "Delete", "Undo", "Update"}, "the resume sends both, in order")
}

// An update owed from a freeze, made stale by an edit back to the version
// peers hold while the post was removed, is cleared at the restore: no
// redundant Update follows.
func TestFanoutRestore_AStaleOwedUpdateIsClearedAtTheRestore(t *testing.T) {
	ctx := context.Background()
	r := newReplyWorld(t)
	authorPost(t, r.svc, "create", fanPostRKey, fanCIDA, "first title")
	accept(t, r.svc, "create", fanPostURI, fanCIDA)
	r.drain(t)
	freezeGroup(t, r.w)
	authorPost(t, r.svc, "update", fanPostRKey, fanCIDB, "edited while frozen")
	accept(t, r.svc, "update", fanPostURI, fanCIDB)
	accept(t, r.svc, "delete", fanPostURI, "")
	removal(t, r.svc, "create", fanPostURI, "")
	resumeGroupWith(t, r.w, r.svc)
	r.drain(t)
	requireInboxesReceived(t, r.inbox, []string{"Create", "Delete"}, "setup: the removal is delivered")
	groups, err := store.FederatingGroupsWithOwedTransitions(ctx, r.w.db, "", 10)
	require.NoError(t, err)
	assert.Empty(t, groups, "an Update owed of a removed post waits for its restore without a RetryOwed pass")

	authorPost(t, r.svc, "update", fanPostRKey, fanCIDA, "first title")
	removal(t, r.svc, "delete", fanPostURI, "")
	accept(t, r.svc, "create", fanPostURI, fanCIDA)
	r.drain(t)
	require.NoError(t, r.svc.RetryOwed(ctx, DefaultOwedRetryLimits))
	r.drain(t)
	requireInboxesReceived(t, r.inbox, []string{"Create", "Delete", "Undo"}, "the restore sends the Undo alone")
	assert.Empty(t, announceState(t, r.w.db, fanPostURI).UnsentTransition, "nothing is owed")
}

// A catch-up Update the restore could not send yet (the accepted version
// not stored) is owed; the thread's held replies wait for it, so peers get
// the Undo, the Update, then the replies.
func TestFanoutRestore_HeldRepliesWaitForADeferredCatchUpUpdate(t *testing.T) {
	ctx := context.Background()
	r := newReplyWorld(t)
	announceAndRemoveRoot(t, r)
	comment(t, r.svc, fanCommenterDID, "create", fanHeldReplyRKey, fanCIDA,
		commentRecord(fanPostURI, fanPostURI, "R1 words"))
	removal(t, r.svc, "delete", fanPostURI, "")
	// Coves pins a version Tidepool has not consumed yet.
	accept(t, r.svc, "create", fanPostURI, fanCIDC)
	r.drain(t)
	requireInboxesReceived(t, r.inbox, []string{"Create", "Delete", "Undo"},
		"the replies wait for the owed Update")

	authorPost(t, r.svc, "update", fanPostRKey, fanCIDC, "the pinned version")
	require.NoError(t, r.svc.RetryOwed(ctx, DefaultOwedRetryLimits))
	r.drain(t)
	requireInboxesReceived(t, r.inbox, []string{"Create", "Delete", "Undo", "Update", "Create"},
		"the Update, then the held reply")
}

// Chunk 20 review round 2.

// N1: an Update enqueued at version B (so B is recorded as last announced)
// and cancelled at its claim (the Group froze first) left peers at A. The
// post removed and restored at B while frozen still owes peers that Update:
// equal versions do not clear it when the Update of that version never
// reached peers, and the resume sends it.
func TestFanoutRestore_AClaimCancelledUpdateIsNotClearedAtTheRestore(t *testing.T) {
	ctx := context.Background()
	r := newReplyWorld(t)
	authorPost(t, r.svc, "create", fanPostRKey, fanCIDA, "first title")
	accept(t, r.svc, "create", fanPostURI, fanCIDA)
	r.drain(t)
	authorPost(t, r.svc, "update", fanPostRKey, fanCIDB, "the edited title")
	accept(t, r.svc, "update", fanPostURI, fanCIDB)
	require.Equal(t, fanCIDB, announceState(t, r.w.db, fanPostURI).LastAnnouncedCID,
		"setup: the Update at B is enqueued")
	freezeGroup(t, r.w)
	r.drain(t)
	requireInboxesReceived(t, r.inbox, []string{"Create"}, "setup: the Update is cancelled at its claim")
	require.Equal(t, store.UnsentUpdateOwed, announceState(t, r.w.db, fanPostURI).UnsentTransition,
		"setup: the cancelled Update is owed")

	removeRoot(t, r)
	restoreRoot(t, r, fanCIDB)
	assert.Equal(t, store.UnsentUpdateOwed, announceState(t, r.w.db, fanPostURI).UnsentTransition,
		"the restore keeps the Update owed: peers never received B")

	resumeGroupWith(t, r.w, r.svc)
	r.drain(t)
	require.NoError(t, r.svc.RetryOwed(ctx, DefaultOwedRetryLimits))
	r.drain(t)
	for _, path := range []string{"a.test/inbox", "b.test/inbox"} {
		posts := receivedAt(r.inbox.received(), path)
		require.Equal(t, []string{"Create", "Update"}, receivedInnerTypes(posts), "%s: the owed Update goes out", path)
		page, _ := receivedInnersOf(posts, "Update")[0]["object"].(map[string]any)
		assert.Equal(t, "the edited title", page["name"], "%s: peers get version B", path)
	}
	assert.Empty(t, announceState(t, r.w.db, fanPostURI).UnsentTransition, "nothing is owed")
}

// N2: a root post edited while removed and restored while its Group was
// frozen owes its catch-up Update; its author then opts out, so the resume
// refuses that Update for good. The rest of the thread does not wait on it:
// the held reply of a consenting author goes out after the Undo.
func TestFanoutRestore_ARefusedRootUpdateDoesNotHoldTheThread(t *testing.T) {
	ctx := context.Background()
	r := newReplyWorld(t)
	announceAndRemoveRoot(t, r)
	comment(t, r.svc, fanCommenterDID, "create", fanHeldReplyRKey, fanCIDA,
		commentRecord(fanPostURI, fanPostURI, "a held reply"))
	authorPost(t, r.svc, "update", fanPostRKey, fanCIDB, "edited while removed")
	freezeGroup(t, r.w)
	restoreRoot(t, r, fanCIDB)
	require.Equal(t, store.UnsentUpdateOwed, announceState(t, r.w.db, fanPostURI).UnsentTransition,
		"setup: the root's catch-up Update is owed")
	optOutPreference(t, r.w.db, fanAuthorDID)

	resumeGroupWith(t, r.w, r.svc)
	r.drain(t)
	require.NoError(t, r.svc.RetryOwed(ctx, DefaultOwedRetryLimits))
	r.drain(t)
	for _, path := range []string{"a.test/inbox", "b.test/inbox"} {
		posts := receivedAt(r.inbox.received(), path)
		assert.Equal(t, []string{"Create", "Delete", "Undo", "Create"}, receivedInnerTypes(posts),
			"%s: the Undo, then the held reply; the refused Update is not sent", path)
		assert.Equal(t, []string{fanHeldReplyNoteID}, noteIDs(createdNotes(posts)), path)
	}
	assert.Empty(t, announceState(t, r.w.db, fanHeldReplyURI).UnsentTransition, "the reply is announced")
}
