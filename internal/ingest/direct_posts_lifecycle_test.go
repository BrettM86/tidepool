package ingest

import (
	"context"
	"database/sql"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/errors"
	"tidepool/internal/fanout"
	"tidepool/internal/materialize"
)

// Edits, deletes and refusals of bob's remote post (chunk 12, batch 2).
const (
	directBobPageUpdateBID = "https://lemmy.test/activities/update/0c0e0000-0000-4000-8000-0000000001b5"
	directBobPageUpdateCID = "https://lemmy.test/activities/update/0c0e0000-0000-4000-8000-0000000001b6"
	directBobPageDeleteID  = "https://lemmy.test/activities/delete/0c0e0000-0000-4000-8000-0000000001b7"
	directBobPageUndoID    = "https://lemmy.test/activities/undo/0c0e0000-0000-4000-8000-0000000001b8"
	directCarolPageUpdate  = "https://lemmy.test/activities/update/0c0e0000-0000-4000-8000-0000000001c5"
	directCarolPageDelete  = "https://lemmy.test/activities/delete/0c0e0000-0000-4000-8000-0000000001c6"
)

// lemmyUpdatePage is an Update{Page} as Lemmy 0.19 sends a post edit: the
// edited Page whole, shaped like lemmyCreatePage (extension property
// included), stamped updated.
func lemmyUpdatePage(updateID, actor, pageID, title, markdown string) map[string]any {
	update := lemmyCreatePage(updateID, actor, pageID, title, markdown)
	update["type"] = "Update"
	update["object"].(map[string]any)["updated"] = "2026-12-05T11:00:00Z"
	return update
}

// lemmyDeletePage is a Delete of pageID by actor as Lemmy 0.19 sends it to a
// community (lemmyDeleteNote's shape), carrying an extension property
// Tidepool does not read.
func lemmyDeletePage(deleteID, actor, pageID string) map[string]any {
	del := lemmyDeleteNote(deleteID, actor, pageID)
	del["tidepoolTestExtension"] = "kept"
	return del
}

// bobPageDelete is bob's Delete of his post.
func bobPageDelete() map[string]any {
	return lemmyDeletePage(directBobPageDeleteID, groupFollowBobID, directBobPageID)
}

// postRecordSnapshot maps each postv2 record in did's repo (none while did is
// "") to its CID.
func postRecordSnapshot(t *testing.T, h *harness, did string) map[string]string {
	t.Helper()
	out := map[string]string{}
	for _, entry := range postRecordsOf(t, h, did) {
		out[entry.Rkey] = entry.CID
	}
	return out
}

// newOutboundRows is the outbound_activities rows not in before.
func newOutboundRows(t *testing.T, db *sql.DB, before []outboundRow) []outboundRow {
	t.Helper()
	seen := map[string]bool{}
	for _, row := range before {
		seen[row.ActivityID] = true
	}
	var out []outboundRow
	for _, row := range outboundActivities(t, db) {
		if !seen[row.ActivityID] {
			out = append(out, row)
		}
	}
	return out
}

// announced is the announce state of a subject the Group announced.
var announced = sql.NullString{String: "announced", Valid: true}

// acceptedBobPost is bob's post (createBobPost) with Coves's acceptance
// create consumed: the Group has announced it (one outbound activity). It
// returns bob, his DID, the post's at-uri, its record and the fan-out.
func acceptedBobPost(t *testing.T, w *groupFollowWorld) (*remoteActor, string, string, string, *fanout.Service) {
	t.Helper()
	bobDID, record := createBobPost(t, w)
	bob := lemmyTestUser(w.h, groupFollowBobID, "bob")
	postURI := "at://" + bobDID + "/social.coves.community.postv2/" + record.Rkey
	svc := newPostFanout(t, w)
	acceptPost(t, svc, "create", postURI, record.CID)
	require.Len(t, outboundActivities(t, w.h.db), 1, "setup: the acceptance announces bob's Create")
	require.Equal(t, announced, postAnnounceStateOf(t, w.h.db, postURI).State, "setup: bob's post is announced")
	return bob, bobDID, postURI, record.CID, svc
}

// B6 (DoD 4): on bob's accepted post, carol's Update and Delete are refused
// not_stored_author and bob's Delete carrying a summary is refused
// moderator_delete. Each leaves bob's record as it was, stores nothing and
// enqueues nothing.
func TestDirectPostRefusalsOnAnAcceptedPost(t *testing.T) {
	rows := []struct {
		name     string
		signer   string
		activity map[string]any
		wantKey  string
	}{
		{name: "carol's Update of bob's post", signer: "carol",
			activity: lemmyUpdatePage(directCarolPageUpdate, directCarolID, directBobPageID, "A post from bob", "carol rewrites bob"),
			wantKey:  "not_stored_author"},
		{name: "carol's Delete of bob's post", signer: "carol",
			activity: lemmyDeletePage(directCarolPageDelete, directCarolID, directBobPageID),
			wantKey:  "not_stored_author"},
		{name: "bob's Delete carrying a summary", signer: "bob",
			activity: func() map[string]any {
				del := bobPageDelete()
				del["summary"] = "spam"
				return del
			}(),
			wantKey: "moderator_delete"},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			w := newDirectPostWorld(t)
			h := w.h
			bob, bobDID, _, _, _ := acceptedBobPost(t, w)
			signer := bob
			if row.signer == "carol" {
				signer = lemmyTestUser(h, directCarolID, "carol")
			}
			recordsBefore := postRecordSnapshot(t, h, bobDID)
			outboundBefore := outboundActivities(t, h.db)
			storedBefore := storedInboundCount(t, h)
			before := directRefusals(t, row.wantKey)

			h.deliverToUserInbox(signer, row.activity)
			h.drain()

			assert.Equal(t, int64(1), directRefusals(t, row.wantKey)-before, "one %s refusal", row.wantKey)
			assert.Equal(t, recordsBefore, postRecordSnapshot(t, h, bobDID), "bob's record is unchanged")
			assert.Equal(t, storedBefore, storedInboundCount(t, h), "no inbound activity stored")
			assert.Empty(t, newOutboundRows(t, h.db, outboundBefore), "nothing enqueued")
		})
	}
}

// B6 (DoD 4, review F2): bob's two edits B and C of his accepted post each
// rewrite his record and announce nothing; Coves's acceptance update of B's
// record CID announces Update B as bob sent it, and the later acceptance of
// C's CID announces Update C: the announced Update is the one for the
// accepted CID, never the latest.
func TestDirectPostEditsAreAnnouncedByAcceptedCID(t *testing.T) {
	w := newDirectPostWorld(t)
	h := w.h
	bob, bobDID, postURI, _, svc := acceptedBobPost(t, w)
	outboundBefore := outboundActivities(t, h.db)

	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob,
		lemmyUpdatePage(directBobPageUpdateBID, groupFollowBobID, directBobPageID, "A post from bob", "edit B from bob")))
	h.drain()
	records := postRecordsOf(t, h, bobDID)
	require.Len(t, records, 1, "one post record in bob's repo")
	require.Equal(t, "edit B from bob", records[0].Value["content"], "Update B is written")
	cidB := records[0].CID

	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob,
		lemmyUpdatePage(directBobPageUpdateCID, groupFollowBobID, directBobPageID, "A post from bob", "edit C from bob")))
	h.drain()
	records = postRecordsOf(t, h, bobDID)
	require.Len(t, records, 1, "still one post record in bob's repo")
	assert.Equal(t, "edit C from bob", records[0].Value["content"], "the record holds C's content")
	cidC := records[0].CID
	require.NotEqual(t, cidB, cidC, "C's edit produced a new record CID")
	assert.Empty(t, newOutboundRows(t, h.db, outboundBefore), "no edit is announced before Coves accepts it")
	assert.Equal(t, announced, postAnnounceStateOf(t, h.db, postURI).State, "the edits keep the post announced")

	acceptPost(t, svc, "update", postURI, cidB)
	added := newOutboundRows(t, h.db, outboundBefore)
	require.Len(t, added, 1, "the acceptance of B enqueues exactly one activity")
	assert.Equal(t, "Announce", added[0].Kind)
	assert.Equal(t,
		lemmyUpdatePage(directBobPageUpdateBID, groupFollowBobID, directBobPageID, "A post from bob", "edit B from bob"),
		added[0].Payload["object"], "the Announce embeds Update B as bob sent it")
	assert.Equal(t, sql.NullString{String: bobDID, Valid: true}, added[0].InnerAuthorDID)
	assert.Equal(t, sql.NullString{String: postURI, Valid: true}, added[0].ObjectATURI)

	afterB := outboundActivities(t, h.db)
	acceptPost(t, svc, "update", postURI, cidC)
	added = newOutboundRows(t, h.db, afterB)
	require.Len(t, added, 1, "the acceptance of C enqueues exactly one activity")
	assert.Equal(t, "Announce", added[0].Kind)
	assert.Equal(t,
		lemmyUpdatePage(directBobPageUpdateCID, groupFollowBobID, directBobPageID, "A post from bob", "edit C from bob"),
		added[0].Payload["object"], "the Announce embeds Update C as bob sent it")
}

// B6 (review F1): bob edits his accepted post and deletes it before Coves
// accepts the edit: the edit left the post announced, so the Delete is
// announced once.
func TestDirectPostDeleteAfterAnUnacceptedEditIsAnnounced(t *testing.T) {
	w := newDirectPostWorld(t)
	h := w.h
	bob, bobDID, postURI, _, _ := acceptedBobPost(t, w)
	outboundBefore := outboundActivities(t, h.db)

	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob,
		lemmyUpdatePage(directBobPageUpdateBID, groupFollowBobID, directBobPageID, "A post from bob", "edit B from bob")))
	h.drain()
	records := postRecordsOf(t, h, bobDID)
	require.Len(t, records, 1)
	require.Equal(t, "edit B from bob", records[0].Value["content"], "setup: bob's edit is written")

	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob, bobPageDelete()))
	h.drain()

	assert.Empty(t, postRecordsOf(t, h, bobDID), "bob's post is gone from his repo")
	added := newOutboundRows(t, h.db, outboundBefore)
	require.Len(t, added, 1, "exactly one activity is enqueued: the Announce of bob's Delete")
	assert.Equal(t, "Announce", added[0].Kind)
	assert.Equal(t, bobPageDelete(), added[0].Payload["object"], "the Announce embeds bob's Delete as he sent it")
	assert.Equal(t, []string{"https://lemmy2.test/inbox"}, deliveryInboxesOf(t, h.db, added[0].ActivityID),
		"queued to the follower host that is not bob's own")
	assert.Equal(t, sql.NullString{String: "deleted", Valid: true}, postAnnounceStateOf(t, h.db, postURI).State)
}

// B6 (review F4): bob's Update applies only while his post is accepted in
// the Group: with no acceptance yet it is refused post_not_accepted, while
// Coves's acceptance is withdrawn (held) post_held, and once he deleted it
// post_deleted. Nothing is written, stored or enqueued.
func TestDirectPostEditRefusedUnlessAccepted(t *testing.T) {
	rows := []struct {
		name    string
		arrange func(t *testing.T, w *groupFollowWorld) (bob *remoteActor, bobDID string)
		wantKey string
	}{
		{name: "no acceptance yet",
			arrange: func(t *testing.T, w *groupFollowWorld) (*remoteActor, string) {
				bobDID, _ := createBobPost(t, w)
				return lemmyTestUser(w.h, groupFollowBobID, "bob"), bobDID
			},
			wantKey: "post_not_accepted"},
		{name: "acceptance withdrawn (held)",
			arrange: func(t *testing.T, w *groupFollowWorld) (*remoteActor, string) {
				bob, bobDID, postURI, cid, svc := acceptedBobPost(t, w)
				acceptPost(t, svc, "delete", postURI, cid)
				require.Equal(t, sql.NullString{String: "held", Valid: true},
					postAnnounceStateOf(t, w.h.db, postURI).State, "setup: bob's post is held")
				return bob, bobDID
			},
			wantKey: "post_held"},
		{name: "removed by the community",
			arrange: func(t *testing.T, w *groupFollowWorld) (*remoteActor, string) {
				bob, bobDID, postURI, cid, svc := acceptedBobPost(t, w)
				_, err := w.personas.EnsureModerationPerson(context.Background())
				require.NoError(t, err)
				groupRemoval(t, svc, "create", postURI, cid)
				require.Equal(t, sql.NullString{String: "removed", Valid: true},
					postAnnounceStateOf(t, w.h.db, postURI).State, "setup: bob's post is removed")
				return bob, bobDID
			},
			wantKey: "post_removed"},
		{name: "deleted by bob",
			arrange: func(t *testing.T, w *groupFollowWorld) (*remoteActor, string) {
				bob, bobDID, _, _, _ := acceptedBobPost(t, w)
				require.Equal(t, http.StatusAccepted, w.h.deliverToUserInbox(bob, bobPageDelete()))
				w.h.drain()
				require.Empty(t, postRecordsOf(t, w.h, bobDID), "setup: bob's Delete is applied")
				return bob, bobDID
			},
			wantKey: "post_deleted"},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			w := newDirectPostWorld(t)
			h := w.h
			bob, bobDID := row.arrange(t, w)
			recordsBefore := postRecordSnapshot(t, h, bobDID)
			outboundBefore := outboundActivities(t, h.db)
			storedBefore := storedInboundCount(t, h)
			before := directRefusals(t, row.wantKey)

			h.deliverToUserInbox(bob,
				lemmyUpdatePage(directBobPageUpdateBID, groupFollowBobID, directBobPageID, "A post from bob", "edit B from bob"))
			h.drain()

			assert.Equal(t, int64(1), directRefusals(t, row.wantKey)-before, "one %s refusal", row.wantKey)
			assert.Equal(t, recordsBefore, postRecordSnapshot(t, h, bobDID), "bob's record is unchanged")
			assert.Equal(t, storedBefore, storedInboundCount(t, h), "no inbound activity stored")
			assert.Empty(t, newOutboundRows(t, h.db, outboundBefore), "nothing enqueued")
		})
	}
}

// B7 (DoD 5 + DoD 6): bob's accepted and announced post meets both bob's
// Delete and Coves's acceptance delete, in either order: his record is gone
// and the shared inbox of the follower instance that is not bob's own
// receives exactly one more activity after the Create's Announce, the
// Group's Announce of bob's Delete as he sent it; bob's own instance,
// lemmy.test, receives nothing. Bob's Undo of that Delete is then refused
// undo_delete_unsupported and changes nothing.
func TestDirectPostDeleteReachesEachFollowerOnce(t *testing.T) {
	authorDelete := func(t *testing.T, w *groupFollowWorld, bob *remoteActor, _ string, _ string) {
		require.Equal(t, http.StatusAccepted, w.h.deliverToUserInbox(bob, bobPageDelete()))
		w.h.drain()
	}
	acceptanceDelete := func(t *testing.T, w *groupFollowWorld, _ *remoteActor, postURI, cid string) {
		acceptPost(t, newPostFanout(t, w), "delete", postURI, cid)
	}
	type event func(t *testing.T, w *groupFollowWorld, bob *remoteActor, postURI, cid string)
	rows := []struct {
		name   string
		events []event
	}{
		{name: "author delete first", events: []event{authorDelete, acceptanceDelete}},
		{name: "acceptance delete first", events: []event{acceptanceDelete, authorDelete}},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			w := newDirectPostWorld(t)
			h := w.h
			ctx := context.Background()
			inboxes := map[string]*verifyingInbox{
				"lemmy.test":  w.serveVerifyingInboxAt(t, "lemmy.test"),
				"lemmy2.test": w.serveVerifyingInboxAt(t, "lemmy2.test"),
			}
			worker := newReannounceWorker(t, w, nil)
			bob, bobDID, postURI, cid, _ := acceptedBobPost(t, w)
			drainDeliveries(t, ctx, worker)
			assertOneAnnounceOf(t, inboxes["lemmy2.test"], "lemmy2.test", directBobPageCreateID)

			for _, apply := range row.events {
				apply(t, w, bob, postURI, cid)
			}
			drainDeliveries(t, ctx, worker)

			assert.Empty(t, postRecordsOf(t, h, bobDID), "bob's post is gone from his repo")
			assert.Equal(t, sql.NullString{String: "deleted", Valid: true}, postAnnounceStateOf(t, h.db, postURI).State)
			assertNothingReceived(t, inboxes["lemmy.test"], "lemmy.test, bob's own host")
			verifyErrs, bodies := inboxes["lemmy2.test"].received()
			if assert.Len(t, bodies, 2, "lemmy2.test receives exactly one more activity after the Create's Announce") {
				last := bodies[1]
				assert.NoError(t, verifyErrs[1], "the Announce verifies against the Group's key")
				assert.Equal(t, "Announce", last["type"])
				assert.Equal(t, "https://coves.test/ap/actor/did:plc:gfollowtech00000000000001", last["actor"])
				assert.Equal(t, bobPageDelete(), last["object"], "the Announce embeds bob's Delete as he sent it")
			}

			outboundBefore := outboundActivities(t, h.db)
			storedBefore := storedInboundCount(t, h)
			before := directRefusals(t, "undo_delete_unsupported")
			h.deliverToUserInbox(bob, directUndo(directBobPageUndoID, groupFollowBobID, bobPageDelete()))
			h.drain()

			assert.Equal(t, int64(1), directRefusals(t, "undo_delete_unsupported")-before, "one undo_delete_unsupported refusal")
			assert.Equal(t, storedBefore, storedInboundCount(t, h), "bob's Undo is not stored")
			assert.Empty(t, newOutboundRows(t, h.db, outboundBefore), "nothing enqueued for bob's Undo")
			assert.Empty(t, postRecordsOf(t, h, bobDID), "bob's post stays deleted")
		})
	}
}

// B8 (DoD 7): bob deletes his post before Coves accepts it: his record is
// gone, the post's state is deleted and nothing is enqueued; Coves's
// acceptance create consumed afterwards is ignored. Nothing is ever
// announced.
func TestDirectPostDeletedBeforeAcceptanceIsNeverAnnounced(t *testing.T) {
	w := newDirectPostWorld(t)
	h := w.h
	bobDID, record := createBobPost(t, w)
	bob := lemmyTestUser(h, groupFollowBobID, "bob")
	postURI := "at://" + bobDID + "/social.coves.community.postv2/" + record.Rkey

	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob, bobPageDelete()))
	h.drain()

	assert.Empty(t, postRecordsOf(t, h, bobDID), "bob's post is gone from his repo")
	assert.Len(t, storedInboundOf(t, h.db, directBobPageDeleteID), 1, "bob's Delete is stored once")
	assert.Equal(t, postAnnounceState{Found: true, SubjectKind: "post", AuthorDID: bobDID,
		State: sql.NullString{String: "deleted", Valid: true}}, postAnnounceStateOf(t, h.db, postURI))
	assert.Empty(t, outboundActivities(t, h.db), "nothing is enqueued for the Delete")

	acceptPost(t, newPostFanout(t, w), "create", postURI, record.CID)

	assert.Empty(t, outboundActivities(t, h.db), "the late acceptance announces nothing")
	assert.Equal(t, 0, outboundDeliveryCount(t, h.db), "no delivery is ever queued")
	assert.Equal(t, sql.NullString{String: "deleted", Valid: true}, postAnnounceStateOf(t, h.db, postURI).State)
}

// B9: a Create{Page} to the Group while it does not federate (frozen) is
// refused group_not_federating: no post written, nothing stored or enqueued.
func TestDirectPostToAGroupThatDoesNotFederateIsRefused(t *testing.T) {
	w := newDirectPostWorld(t)
	h := w.h
	frozenAt := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	require.NoError(t, w.hosted.SetFrozen(context.Background(), groupFollowDID, &frozenAt))
	bob := lemmyTestUser(h, groupFollowBobID, "bob")
	storedBefore := storedInboundCount(t, h)
	before := directRefusals(t, "group_not_federating")

	h.deliverToUserInbox(bob,
		lemmyCreatePage(directBobPageCreateID, groupFollowBobID, directBobPageID, "A post from bob", "hello from bob"))
	h.drain()

	assert.Equal(t, int64(1), directRefusals(t, "group_not_federating")-before, "one group_not_federating refusal")
	assert.Empty(t, postRecordsOf(t, h, bridgedDIDOf(t, h.db, groupFollowBobID)), "no post is written")
	assert.Equal(t, storedBefore, storedInboundCount(t, h), "bob's Create is not stored")
	assert.Empty(t, outboundActivities(t, h.db), "nothing is enqueued")
}

// B12 (review F3): bob's Delete of his announced post is one write with its
// Announce: when the Announce's delivery rows cannot be inserted, processing
// fails retryably and the record, the stored activities and the announce
// state are as before; once the failure is gone, the retry deletes the
// record and enqueues one Announce of the Delete to both follower inboxes.
func TestDirectPostDeleteIsOneTransactionWithItsAnnounce(t *testing.T) {
	w := newDirectPostWorld(t)
	h := w.h
	ctx := context.Background()
	bob, bobDID, postURI, _, _ := acceptedBobPost(t, w)
	recordsBefore := postRecordSnapshot(t, h, bobDID)
	outboundBefore := outboundActivities(t, h.db)
	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob, bobPageDelete()))
	event := inboxEventOf(t, h.db, directBobPageDeleteID)
	drop := installFaultTrigger(t, h, "direct_post_test_fail_delivery", "outbound_deliveries", "INSERT", "true",
		"RAISE EXCEPTION 'injected outbound_deliveries insert failure'")

	err := h.handler.Process(ctx, event)
	require.Error(t, err, "bob's Delete fails while its Announce cannot be enqueued")
	require.Falsef(t, materialize.IsSkip(err), "the failure is retried, not a refusal: %v", err)
	assert.Falsef(t, errors.IsValidation(err), "the failure is retried, not poisoned: %v", err)

	assert.Equal(t, recordsBefore, postRecordSnapshot(t, h, bobDID), "bob's post is still in his repo")
	assert.Empty(t, storedInboundOf(t, h.db, directBobPageDeleteID), "bob's Delete is not stored")
	assert.Equal(t, announced, postAnnounceStateOf(t, h.db, postURI).State, "bob's post is still announced")
	assert.Empty(t, newOutboundRows(t, h.db, outboundBefore), "no activity remains")

	drop()
	require.NoError(t, h.handler.Process(ctx, event), "the retry succeeds")

	assert.Empty(t, postRecordsOf(t, h, bobDID), "bob's post is gone from his repo")
	assert.Len(t, storedInboundOf(t, h.db, directBobPageDeleteID), 1, "bob's Delete is stored once")
	assert.Equal(t, sql.NullString{String: "deleted", Valid: true}, postAnnounceStateOf(t, h.db, postURI).State)
	added := newOutboundRows(t, h.db, outboundBefore)
	require.Len(t, added, 1, "exactly one activity: the Announce of bob's Delete")
	assert.Equal(t, "Announce", added[0].Kind)
	assert.Equal(t, bobPageDelete(), added[0].Payload["object"], "the Announce embeds bob's Delete as he sent it")
	assert.Equal(t, []string{"https://lemmy2.test/inbox"}, deliveryInboxesOf(t, h.db, added[0].ActivityID),
		"queued to the follower host that is not bob's own")
}
