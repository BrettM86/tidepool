package fanout

import (
	"context"
	"database/sql"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/outbound"
	"tidepool/internal/store"
)

// Chunk 06 review round 1: the per-object gates that read outbound_objects for
// a bridged post read group_announce_states for a hosted-Group subject. A
// pause-held Announce{Create} is not released behind its author's delete, an
// announced activity stops serving once its subject is deleted or held, and
// the destructive opt-out reaches every current follower of a Group the
// author's content was announced in.

// A pause-held Announce{Create} whose author deletes the post during the
// pause is cancelled when the pause lifts: the Announce{Delete} already went
// out (a retraction is never held), and releasing the Create behind it would
// put the deleted post back on every follower instance.
func TestFanoutQueue_PauseHeldAnnounceCreateIsCancelledByTheAuthorDelete(t *testing.T) {
	w := newFanoutWorld(t)
	svc := w.newService(t)
	authorPost(t, svc, "create", fanPostRKey, fanCIDA, "first title")
	accept(t, svc, "create", fanPostURI, fanCIDA)
	createID := announceOf(t, groupAnnounces(t, w.db), "Create", fanPageID).ActivityID

	setAuthorTakedownStatus(t, w.db, fanAuthorDID, true)
	inbox, client := w.serveFollowerInbox(t)
	worker := w.worker(t, client)
	runWorkerUntilIdle(t, worker)
	require.Equal(t, []deliveryOutcome{
		{Inbox: "https://a.test/inbox", State: "held", HeldReason: "pause", HeldSubject: fanAuthorDID},
		{Inbox: "https://b.test/inbox", State: "held", HeldReason: "pause", HeldSubject: fanAuthorDID},
	}, deliveriesOf(t, w.db, createID), "the Announce{Create} is held on the author's pause")

	authorPost(t, svc, "delete", fanPostRKey, "", "")
	deleteID := announceOf(t, groupAnnounces(t, w.db), "Delete", fanPageID).ActivityID
	runWorkerUntilIdle(t, worker)
	require.Equal(t, []deliveryOutcome{
		{Inbox: "https://a.test/inbox", State: "delivered"},
		{Inbox: "https://b.test/inbox", State: "delivered"},
	}, deliveriesOf(t, w.db, deleteID), "the Announce{Delete} bypasses the pause")

	setAuthorTakedownStatus(t, w.db, fanAuthorDID, false)
	assert.Equal(t, []deliveryOutcome{
		{Inbox: "https://a.test/inbox", State: "cancelled"},
		{Inbox: "https://b.test/inbox", State: "cancelled"},
	}, deliveriesOf(t, w.db, createID), "the lift cancels the Create of a deleted subject")

	runWorkerUntilIdle(t, worker)
	assert.ElementsMatch(t, []string{
		"a.test/inbox Delete " + fanPageID,
		"b.test/inbox Delete " + fanPageID,
	}, receivedInner(inbox.received()), "the followers get the Delete and never the Create")
}

// The pause lifts while the author's delete is in flight: the delete's
// transaction has queued the Announce{Delete} and written the deleted state
// but not committed. The lift must wait for it and then cancel the Create;
// reading the committed announced state instead would release the Create
// behind the Delete and put the deleted post back on every follower.
func TestFanoutQueue_PauseLiftConcurrentWithTheAuthorDeleteCancelsTheCreate(t *testing.T) {
	w := newFanoutWorld(t)
	svc := w.newService(t)
	authorPost(t, svc, "create", fanPostRKey, fanCIDA, "first title")
	accept(t, svc, "create", fanPostURI, fanCIDA)
	createID := announceOf(t, groupAnnounces(t, w.db), "Create", fanPageID).ActivityID

	setAuthorTakedownStatus(t, w.db, fanAuthorDID, true)
	inbox, client := w.serveFollowerInbox(t)
	worker := w.worker(t, client)
	runWorkerUntilIdle(t, worker)
	require.Equal(t, "held", deliveriesOf(t, w.db, createID)[0].State)

	ctx := context.Background()
	lift := make(chan error, 1)
	beforeApplyCommitHook = func() {
		beforeApplyCommitHook = nil
		pid := make(chan int, 1)
		go func() { lift <- liftAuthorTakedownStatus(ctx, w.db, fanAuthorDID, pid) }()
		liftPID := <-pid
		// Give the lift time to read the state; with the subject serialized it
		// waits on a lock until this delete commits.
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			if len(lift) > 0 {
				return
			}
			var waiting bool
			require.NoError(t, w.db.QueryRowContext(ctx, `
				SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE pid = $1 AND wait_event_type = 'Lock')`,
				liftPID).Scan(&waiting))
			if waiting {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	t.Cleanup(func() { beforeApplyCommitHook = nil })

	authorPost(t, svc, "delete", fanPostRKey, "", "")
	require.NoError(t, <-lift, "the pause lift")

	assert.Equal(t, []deliveryOutcome{
		{Inbox: "https://a.test/inbox", State: "cancelled"},
		{Inbox: "https://b.test/inbox", State: "cancelled"},
	}, deliveriesOf(t, w.db, createID), "the lift cancels the Create of the subject deleted beside it")

	runWorkerUntilIdle(t, worker)
	assert.ElementsMatch(t, []string{
		"a.test/inbox Delete " + fanPageID,
		"b.test/inbox Delete " + fanPageID,
	}, receivedInner(inbox.received()), "the followers get the Delete and never the Create")
}

// liftAuthorTakedownStatus is setAuthorTakedownStatus(false) for a goroutine:
// it reports its backend pid on pid before it writes anything.
func liftAuthorTakedownStatus(ctx context.Context, db *sql.DB, did string, pid chan<- int) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		close(pid)
		return err
	}
	defer func() { _ = tx.Rollback() }()
	var backend int
	if err := tx.QueryRowContext(ctx, `SELECT pg_backend_pid()`).Scan(&backend); err != nil {
		close(pid)
		return err
	}
	pid <- backend
	src := store.PauseSource{Kind: store.PauseSourceAccountStatus, Key: did, Status: "takendown"}
	if err := store.RemovePauseSourceTx(ctx, tx, did, src); err != nil {
		return err
	}
	if _, err := store.NewOutboundDeliveries(db).ReleaseConsentHeldTx(ctx, tx, did); err != nil {
		return err
	}
	return tx.Commit()
}

// A pause-held Announce{Create} whose subject the community removed during
// the pause (an acceptance delete holds it) is not released when the pause
// lifts: it stays held on the subject, since the community does not want the
// post shown.
func TestFanoutQueue_PauseHeldAnnounceCreateStaysHeldWhileTheSubjectIsHeld(t *testing.T) {
	w := newFanoutWorld(t)
	svc := w.newService(t)
	authorPost(t, svc, "create", fanPostRKey, fanCIDA, "first title")
	accept(t, svc, "create", fanPostURI, fanCIDA)
	createID := announceOf(t, groupAnnounces(t, w.db), "Create", fanPageID).ActivityID

	setAuthorTakedownStatus(t, w.db, fanAuthorDID, true)
	inbox, client := w.serveFollowerInbox(t)
	worker := w.worker(t, client)
	runWorkerUntilIdle(t, worker)

	accept(t, svc, "delete", fanPostURI, "")
	require.Equal(t, "held", announceState(t, w.db, fanPostURI).State)

	setAuthorTakedownStatus(t, w.db, fanAuthorDID, false)
	assert.Equal(t, []deliveryOutcome{
		{Inbox: "https://a.test/inbox", State: "held", HeldReason: "object", HeldSubject: fanPostURI},
		{Inbox: "https://b.test/inbox", State: "held", HeldReason: "object", HeldSubject: fanPostURI},
	}, deliveriesOf(t, w.db, createID), "the lift re-keys the Create onto its held subject")

	runWorkerUntilIdle(t, worker)
	assert.Empty(t, inbox.received(), "nothing reaches the followers while the subject is held")
}

// GET /ap/activity/{hash} of a Group's Announce{Create} follows its subject's
// announce state: served while announced, a Tombstone while the community
// holds it (an acceptance delete), served again once restored, and a plain
// 410 once the author deletes it. The Announce{Delete} itself stays served.
func TestFanoutActivity_AnnounceFollowsTheSubjectState(t *testing.T) {
	w := newFanoutWorld(t)
	svc := w.newService(t)
	authorPost(t, svc, "create", fanPostRKey, fanCIDA, "first title")
	accept(t, svc, "create", fanPostURI, fanCIDA)
	createPath := strings.TrimPrefix(announceOf(t, groupAnnounces(t, w.db), "Create", fanPageID).ActivityID, fanUserOrigin)

	code, body := w.getUserOrigin(t, createPath)
	require.Equal(t, http.StatusOK, code, "the announced subject's Announce is served")
	require.Equal(t, "Announce", body["type"])

	accept(t, svc, "delete", fanPostURI, "")
	code, body = w.getUserOrigin(t, createPath)
	assert.Equal(t, http.StatusGone, code, "a held subject's Announce answers 410")
	assert.Equal(t, "Tombstone", body["type"])
	assert.Equal(t, fanPageID, body["id"], "the Tombstone names the Page")
	assert.Equal(t, "Page", body["formerType"])

	authorPost(t, svc, "update", fanPostRKey, fanCIDB, "edited while held")
	accept(t, svc, "create", fanPostURI, fanCIDB)
	code, _ = w.getUserOrigin(t, createPath)
	assert.Equal(t, http.StatusOK, code, "a restored subject's Announce is served again")

	authorPost(t, svc, "delete", fanPostRKey, "", "")
	code, _ = w.getUserOrigin(t, createPath)
	assert.Equal(t, http.StatusGone, code, "a deleted subject's Announce answers 410")

	deletePath := strings.TrimPrefix(announceOf(t, groupAnnounces(t, w.db), "Delete", fanPageID).ActivityID, fanUserOrigin)
	code, body = w.getUserOrigin(t, deletePath)
	assert.Equal(t, http.StatusOK, code, "the Announce{Delete} is served")
	assert.Equal(t, "Announce", body["type"])
}

// The second Group of the erasure tests: a follower on y.test, and a subject
// of the author's that was never announced there.
const (
	fanQuietGroupDID = "did:plc:fanoutquiet0000000000001"
	fanYID           = "https://y.test/u/yan"
	fanYInbox        = "https://y.test/inbox"
	fanLateID        = "https://lemmy.test/u/late"
	fanQuietPostURI  = "at://did:plc:fanoutauthor000000000001/social.coves.community.postv2/3mfanquiet01"
)

// The destructive opt-out's Delete{Person} reaches lemmy.test, which followed
// the Group after the author's Announce{Create} was delivered (it holds the
// post only from the Group outbox, so no delivery row of the author's names
// it). It does not reach y.test, which follows a Group where the author's only
// subject was never announced (announce_seq 0).
func TestFanoutErasure_DestructiveOptOutReachesFollowersWhoFollowedAfterTheAnnounce(t *testing.T) {
	ctx := context.Background()
	w := newFanoutWorld(t)
	svc := w.newService(t)
	authorPost(t, svc, "create", fanPostRKey, fanCIDA, "first title")
	accept(t, svc, "create", fanPostURI, fanCIDA)

	inbox, client := w.serveFollowerInbox(t)
	worker := w.worker(t, client)
	runWorkerUntilIdle(t, worker)

	require.NoError(t, w.followers.Upsert(ctx, store.GroupFollower{
		GroupDID:        fanGroupDID,
		FollowerActorID: fanLateID,
		FollowerInbox:   fanLemmyInbox,
		State:           store.GroupFollowerAccepted,
	}))
	require.NoError(t, w.followers.Upsert(ctx, store.GroupFollower{
		GroupDID:        fanQuietGroupDID,
		FollowerActorID: fanYID,
		FollowerInbox:   fanYInbox,
		State:           store.GroupFollowerAccepted,
	}))
	tx, err := w.db.BeginTx(ctx, nil)
	require.NoError(t, err)
	require.NoError(t, store.NewAnnounceStates(w.db).UpsertTx(ctx, tx, store.AnnounceState{
		GroupDID:       fanQuietGroupDID,
		SubjectURI:     fanQuietPostURI,
		SubjectKind:    store.AnnounceSubjectPost,
		AuthorDID:      fanAuthorDID,
		AcceptanceRKey: "quietrkey",
	}))
	require.NoError(t, tx.Commit())

	optOutWithSweep(t, w.db, fanAuthorDID)
	purger := outbound.NewPurger(w.db, fanUserOrigin, w.enqueuer).
		WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil)))
	require.NoError(t, purger.DeleteRemoteContent(ctx, fanAuthorDID))
	runWorkerUntilIdle(t, worker)

	var personDeleteID string
	require.NoError(t, w.db.QueryRowContext(ctx, `
		SELECT activity_id FROM outbound_activities
		 WHERE actor_did = $1 AND kind = 'Delete'`, fanAuthorDID).Scan(&personDeleteID),
		"the purge enqueued one Delete{Person} for the author")
	assert.Equal(t, []deliveryOutcome{
		{Inbox: "https://a.test/inbox", State: "delivered"},
		{Inbox: "https://b.test/inbox", State: "delivered"},
		{Inbox: "https://lemmy.test/inbox", State: "delivered"},
	}, deliveriesOf(t, w.db, personDeleteID),
		"Delete{Person} reaches the late follower's instance and skips the never-announced Group's")

	lemmyDeletes := 0
	for _, p := range inbox.received() {
		if p.path == "lemmy.test/inbox" && p.body["type"] == "Delete" {
			lemmyDeletes++
		}
	}
	assert.Equal(t, 1, lemmyDeletes, "lemmy.test receives the Delete{Person}")
}

// A pause-held Announce{Create} of a subject the community held and then
// restored (a re-created acceptance) is delivered once the pause has lifted,
// in either order: a lift while the subject is held re-keys the Create onto
// the subject, and the restore releases it from there.
func TestFanoutQueue_PauseHeldAnnounceCreateIsDeliveredAfterTheSubjectIsRestored(t *testing.T) {
	for _, order := range []string{"lift then restore", "restore then lift"} {
		t.Run(order, func(t *testing.T) {
			w := newFanoutWorld(t)
			svc := w.newService(t)
			authorPost(t, svc, "create", fanPostRKey, fanCIDA, "first title")
			accept(t, svc, "create", fanPostURI, fanCIDA)
			createID := announceOf(t, groupAnnounces(t, w.db), "Create", fanPageID).ActivityID

			setAuthorTakedownStatus(t, w.db, fanAuthorDID, true)
			inbox, client := w.serveFollowerInbox(t)
			worker := w.worker(t, client)
			runWorkerUntilIdle(t, worker)

			accept(t, svc, "delete", fanPostURI, "")
			require.Equal(t, "held", announceState(t, w.db, fanPostURI).State)

			if order == "lift then restore" {
				setAuthorTakedownStatus(t, w.db, fanAuthorDID, false)
				accept(t, svc, "create", fanPostURI, fanCIDA)
			} else {
				accept(t, svc, "create", fanPostURI, fanCIDA)
				setAuthorTakedownStatus(t, w.db, fanAuthorDID, false)
			}
			require.Equal(t, "announced", announceState(t, w.db, fanPostURI).State)

			runWorkerUntilIdle(t, worker)
			assert.Equal(t, []deliveryOutcome{
				{Inbox: "https://a.test/inbox", State: "delivered"},
				{Inbox: "https://b.test/inbox", State: "delivered"},
			}, deliveriesOf(t, w.db, createID), "the restored subject's Create is delivered")
			assert.ElementsMatch(t, []string{
				"a.test/inbox Create " + fanPageID,
				"b.test/inbox Create " + fanPageID,
			}, receivedInner(inbox.received()), "each follower gets the Create once")
		})
	}
}

// S25: a pause-held Announce{Create} the lift re-keyed onto its held or
// removed subject is cancelled once the author deletes the subject, instead
// of staying held for good.
func TestFanoutQueue_ObjectHeldAnnounceCreateIsCancelledByTheAuthorDelete(t *testing.T) {
	for _, tc := range []struct {
		name  string
		leave func(t *testing.T, svc *Service)
		state string
	}{
		{name: "held", leave: func(t *testing.T, svc *Service) { accept(t, svc, "delete", fanPostURI, "") }, state: "held"},
		{name: "removed", leave: func(t *testing.T, svc *Service) { removal(t, svc, "create", fanPostURI, "") }, state: "removed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newFanoutWorld(t)
			w.mintServicePerson(t)
			svc := w.newService(t)
			authorPost(t, svc, "create", fanPostRKey, fanCIDA, "first title")
			accept(t, svc, "create", fanPostURI, fanCIDA)
			createID := announceOf(t, groupAnnounces(t, w.db), "Create", fanPageID).ActivityID

			setAuthorTakedownStatus(t, w.db, fanAuthorDID, true)
			_, client := w.serveFollowerInbox(t)
			worker := w.worker(t, client)
			runWorkerUntilIdle(t, worker)
			tc.leave(t, svc)
			require.Equal(t, tc.state, announceState(t, w.db, fanPostURI).State)
			setAuthorTakedownStatus(t, w.db, fanAuthorDID, false)
			require.Equal(t, []deliveryOutcome{
				{Inbox: "https://a.test/inbox", State: "held", HeldReason: "object", HeldSubject: fanPostURI},
				{Inbox: "https://b.test/inbox", State: "held", HeldReason: "object", HeldSubject: fanPostURI},
			}, deliveriesOf(t, w.db, createID), "setup: the lift re-keys the Create onto its subject")

			authorPost(t, svc, "delete", fanPostRKey, "", "")
			require.Equal(t, "deleted", announceState(t, w.db, fanPostURI).State)
			assert.Equal(t, []deliveryOutcome{
				{Inbox: "https://a.test/inbox", State: "cancelled"},
				{Inbox: "https://b.test/inbox", State: "cancelled"},
			}, deliveriesOf(t, w.db, createID), "the author's delete cancels the Create held on the subject")
		})
	}
}

// S25 for a comment: a pause-held Announce{Create} of a native comment the
// lift re-keyed onto the removed comment is cancelled by the comment's
// delete.
func TestFanoutQueue_ObjectHeldCommentCreateIsCancelledByTheCommentDelete(t *testing.T) {
	w := newFanoutWorld(t)
	w.mintServicePerson(t)
	svc := w.newService(t)
	announcePost(t, svc, fanPostRKey, fanPostURI)
	_, client := w.serveFollowerInbox(t)
	worker := w.worker(t, client)
	runWorkerUntilIdle(t, worker)
	comment(t, svc, fanCommenterDID, "create", fanCommentRKey, fanCIDA,
		commentRecord(fanPostURI, fanPostURI, "first words"))
	createID := announceOf(t, groupAnnounces(t, w.db), "Create", fanNoteID).ActivityID

	setAuthorTakedownStatus(t, w.db, fanCommenterDID, true)
	runWorkerUntilIdle(t, worker)
	removal(t, svc, "create", fanCommentURI, "")
	require.Equal(t, "removed", announceState(t, w.db, fanCommentURI).State)
	setAuthorTakedownStatus(t, w.db, fanCommenterDID, false)
	require.Equal(t, []deliveryOutcome{
		{Inbox: "https://a.test/inbox", State: "held", HeldReason: "object", HeldSubject: fanCommentURI},
		{Inbox: "https://b.test/inbox", State: "held", HeldReason: "object", HeldSubject: fanCommentURI},
	}, deliveriesOf(t, w.db, createID), "setup: the lift re-keys the Create onto the removed comment")

	comment(t, svc, fanCommenterDID, "delete", fanCommentRKey, "", nil)
	require.Equal(t, "deleted", announceState(t, w.db, fanCommentURI).State)
	assert.Equal(t, []deliveryOutcome{
		{Inbox: "https://a.test/inbox", State: "cancelled"},
		{Inbox: "https://b.test/inbox", State: "cancelled"},
	}, deliveriesOf(t, w.db, createID), "the comment's delete cancels the Create held on it")
}

// Final review r5 Suggestion 9: the comment's delete settles the Create held
// on it even while the Group does not federate (its Delete is only recorded
// owed, no Announce is sent): the release keys on the deleted state, not on
// an announced Delete.
func TestFanoutQueue_ObjectHeldCommentCreateIsCancelledByADeleteWhileNotFederating(t *testing.T) {
	w := newFanoutWorld(t)
	w.mintServicePerson(t)
	svc := w.newService(t)
	announcePost(t, svc, fanPostRKey, fanPostURI)
	_, client := w.serveFollowerInbox(t)
	worker := w.worker(t, client)
	runWorkerUntilIdle(t, worker)
	comment(t, svc, fanCommenterDID, "create", fanCommentRKey, fanCIDA,
		commentRecord(fanPostURI, fanPostURI, "first words"))
	createID := announceOf(t, groupAnnounces(t, w.db), "Create", fanNoteID).ActivityID

	setAuthorTakedownStatus(t, w.db, fanCommenterDID, true)
	runWorkerUntilIdle(t, worker)
	removal(t, svc, "create", fanCommentURI, "")
	require.Equal(t, "removed", announceState(t, w.db, fanCommentURI).State)
	setAuthorTakedownStatus(t, w.db, fanCommenterDID, false)
	require.Equal(t, []deliveryOutcome{
		{Inbox: "https://a.test/inbox", State: "held", HeldReason: "object", HeldSubject: fanCommentURI},
		{Inbox: "https://b.test/inbox", State: "held", HeldReason: "object", HeldSubject: fanCommentURI},
	}, deliveriesOf(t, w.db, createID), "setup: the lift re-keys the Create onto the removed comment")

	freezeGroup(t, w)
	comment(t, svc, fanCommenterDID, "delete", fanCommentRKey, "", nil)
	require.Equal(t, "deleted", announceState(t, w.db, fanCommentURI).State)
	assert.Equal(t, []deliveryOutcome{
		{Inbox: "https://a.test/inbox", State: "cancelled"},
		{Inbox: "https://b.test/inbox", State: "cancelled"},
	}, deliveriesOf(t, w.db, createID), "the comment's delete cancels the Create held on it")
}
