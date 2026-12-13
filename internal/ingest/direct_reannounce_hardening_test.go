package ingest

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/lib/pq"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/materialize"
	"tidepool/internal/outbound"
	"tidepool/internal/store"
)

// R1: a body whose JSON could read differently to Tidepool's parser and a
// peer's (duplicate or case-variant keys, a single-valued field as an array,
// a vote object that is not an IRI), or that the outbound queue's jsonb
// column cannot hold (a NUL escape, a lone surrogate, invalid UTF-8), is
// refused as malformed_body before the vote is counted: nothing is counted,
// stored or announced.
func TestDirectVoteWithAmbiguousBodyIsRefused(t *testing.T) {
	const bobLike = "https://lemmy.test/activities/like/0d1e0000-0000-4000-8000-000000011001"
	rows := []struct {
		name, body string
	}{
		{name: "case-variant id and actor forging another instance's vote",
			body: `{"id":"https://victim.test/activities/like/1","actor":"https://victim.test/u/v","type":"Like",` +
				`"object":"` + directPostObjectID + `","audience":"` + groupFollowActorID + `",` +
				`"ID":"` + bobLike + `","Actor":"` + groupFollowBobID + `"}`},
		{name: "case-variant object",
			body: `{"id":"` + bobLike + `","type":"Like","actor":"` + groupFollowBobID + `",` +
				`"object":"https://elsewhere.test/post/1","Object":"` + directPostObjectID + `","audience":"` + groupFollowActorID + `"}`},
		{name: "case-variant type",
			body: `{"id":"` + bobLike + `","type":"Dislike","TYPE":"Like","actor":"` + groupFollowBobID + `",` +
				`"object":"` + directPostObjectID + `","audience":"` + groupFollowActorID + `"}`},
		{name: "duplicate object key",
			body: `{"id":"` + bobLike + `","type":"Like","actor":"` + groupFollowBobID + `",` +
				`"object":"https://elsewhere.test/post/1","object":"` + directPostObjectID + `","audience":"` + groupFollowActorID + `"}`},
		{name: "actor as an array",
			body: `{"id":"` + bobLike + `","type":"Like","actor":["` + groupFollowBobID + `","https://victim.test/u/v"],` +
				`"object":"` + directPostObjectID + `","audience":"` + groupFollowActorID + `"}`},
		{name: "object as an inline object",
			body: `{"id":"` + bobLike + `","type":"Like","actor":"` + groupFollowBobID + `",` +
				`"object":{"id":"` + directPostObjectID + `","type":"Page"},"audience":"` + groupFollowActorID + `"}`},
		{name: "NUL escape",
			body: `{"id":"` + bobLike + `","type":"Like","actor":"` + groupFollowBobID + `",` +
				`"object":"` + directPostObjectID + `","audience":"` + groupFollowActorID + `","note":"a\u0000b"}`},
		{name: "number outside jsonb's numeric range",
			body: `{"id":"` + bobLike + `","type":"Like","actor":"` + groupFollowBobID + `",` +
				`"object":"` + directPostObjectID + `","audience":"` + groupFollowActorID + `","x":1e-20000}`},
		{name: "many small-exponent numbers jsonb would print in full",
			body: `{"id":"` + bobLike + `","type":"Like","actor":"` + groupFollowBobID + `",` +
				`"object":"` + directPostObjectID + `","audience":"` + groupFollowActorID + `","x":[` +
				strings.TrimSuffix(strings.Repeat("1e-400,", 400), ",") + `]}`},
		{name: "fraction of 20,000 digits jsonb numeric cannot hold",
			body: `{"id":"` + bobLike + `","type":"Like","actor":"` + groupFollowBobID + `",` +
				`"object":"` + directPostObjectID + `","audience":"` + groupFollowActorID + `","x":0.` +
				strings.Repeat("0", 20000) + `1}`},
		{name: "body over 64 KiB",
			body: `{"id":"` + bobLike + `","type":"Like","actor":"` + groupFollowBobID + `",` +
				`"object":"` + directPostObjectID + `","audience":"` + groupFollowActorID + `","note":"` +
				strings.Repeat("a", 70000) + `"}`},
		{name: "lone surrogate escape",
			body: `{"id":"` + bobLike + `","type":"Like","actor":"` + groupFollowBobID + `",` +
				`"object":"` + directPostObjectID + `","audience":"` + groupFollowActorID + `","note":"\ud800x"}`},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			w, _ := newReannounceWorld(t)
			h := w.h
			bob := lemmyTestUser(h, groupFollowBobID, "bob")

			before := directRefusals(t, "malformed_body")
			require.Equal(t, http.StatusAccepted, h.deliverRawToUserInbox(bob, []byte(row.body)))
			h.drain()

			assert.Equal(t, int64(1), directRefusals(t, "malformed_body")-before, "one malformed_body refusal")
			view, _ := getVoteAggregates(t, h.db, directPostATURI)
			assert.Zero(t, view.Upvotes+view.Downvotes, "nothing is counted")
			assert.Empty(t, storedInboundOf(t, h.db, bobLike), "nothing is stored")
			assert.Zero(t, groupActivitiesMentioning(t, h.db, bobLike), "the Group announces nothing")
			assert.Zero(t, groupActivitiesMentioning(t, h.db, "victim.test"), "the Group announces nothing")
		})
	}
}

// R1: an Undo whose embedded vote reads ambiguously is refused the same way,
// and the vote it would undo stays counted.
func TestDirectUndoWithAmbiguousBodyIsRefused(t *testing.T) {
	const likeID = "https://lemmy.test/activities/like/0d1e0000-0000-4000-8000-000000011101"
	const undoID = "https://lemmy.test/activities/undo/0d1e0000-0000-4000-8000-000000011102"
	rows := []struct {
		name, body string
	}{
		{name: "case-variant object in the embedded vote",
			body: `{"id":"` + undoID + `","type":"Undo","actor":"` + groupFollowBobID + `","audience":"` + groupFollowActorID + `",` +
				`"object":{"id":"` + likeID + `","type":"Like","actor":"` + groupFollowBobID + `",` +
				`"object":"https://elsewhere.test/post/1","Object":"` + directPostObjectID + `"}}`},
		{name: "embedded vote's object inline",
			body: `{"id":"` + undoID + `","type":"Undo","actor":"` + groupFollowBobID + `","audience":"` + groupFollowActorID + `",` +
				`"object":{"id":"` + likeID + `","type":"Like","actor":"` + groupFollowBobID + `",` +
				`"object":{"id":"` + directPostObjectID + `"}}}`},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			w, _ := newReannounceWorld(t)
			h := w.h
			bob := lemmyTestUser(h, groupFollowBobID, "bob")
			require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob,
				lemmy019Vote(likeID, "Like", groupFollowBobID, directPostObjectID, groupFollowActorID)))
			h.drain()

			before := directRefusals(t, "malformed_body")
			require.Equal(t, http.StatusAccepted, h.deliverRawToUserInbox(bob, []byte(row.body)))
			h.drain()

			assert.Equal(t, int64(1), directRefusals(t, "malformed_body")-before, "one malformed_body refusal")
			view, _ := getVoteAggregates(t, h.db, directPostATURI)
			assert.Equal(t, 1, view.Upvotes, "bob's Like stays counted")
			assert.Empty(t, storedInboundOf(t, h.db, undoID), "nothing is stored")
			assert.Zero(t, groupActivitiesMentioning(t, h.db, undoID), "the Group announces nothing")
		})
	}
}

// directPersonaLikeID is a native persona's Like id, on the Coves user
// origin, as every peer saw it.
const directPersonaLikeID = "https://coves.test/ap/activity/persona-like-0d1e0001"

// seedPersonaOutboundVote writes a native persona's live, delivered vote on
// the Group's post under directPersonaLikeID and returns its at-uri.
func seedPersonaOutboundVote(t *testing.T, h *harness) string {
	t.Helper()
	voteATURI := "at://did:plc:gfollowpersona00000000001/social.coves.feed.vote/3mpersonavote1"
	_, err := h.db.ExecContext(context.Background(), `
		INSERT INTO outbound_votes (
			vote_at_uri, actor_did, subject_at_uri, subject_ap_id, community_did,
			direction, current_activity_id, delivered_state)
		VALUES ($1, 'did:plc:gfollowpersona00000000001', $2, $3, $4, 'up', $5, 'delivered')`,
		voteATURI, directPostATURI, directPostObjectID, groupFollowDID, directPersonaLikeID)
	require.NoError(t, err, "seed the persona's vote")
	return voteATURI
}

func outboundVoteExists(t *testing.T, h *harness, voteATURI string) bool {
	t.Helper()
	var exists bool
	require.NoError(t, h.db.QueryRow(`SELECT EXISTS (SELECT 1 FROM outbound_votes WHERE vote_at_uri = $1)`,
		voteATURI).Scan(&exists))
	return exists
}

// C2: an Undo whose undone vote id is not on its signer's authority (here a
// native persona's vote id) is refused as foreign_activity_id; the persona's
// vote row is untouched and nothing is announced.
func TestDirectUndoOfAForeignVoteIDIsRefused(t *testing.T) {
	rows := []struct {
		name   string
		undoID string
		object any
	}{
		{name: "embedded vote", undoID: "https://lemmy.test/activities/undo/0d1e0000-0000-4000-8000-000000012001",
			object: map[string]any{"id": directPersonaLikeID, "type": "Like", "actor": groupFollowBobID, "object": directPostObjectID}},
		{name: "bare vote id", undoID: "https://lemmy.test/activities/undo/0d1e0000-0000-4000-8000-000000012002",
			object: directPersonaLikeID},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			w, _ := newReannounceWorld(t)
			h := w.h
			truncateOutboundVotes(t, h)
			voteATURI := seedPersonaOutboundVote(t, h)
			bob := lemmyTestUser(h, groupFollowBobID, "bob")

			before := directRefusals(t, "foreign_activity_id")
			require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob, directUndo(row.undoID, groupFollowBobID, row.object)))
			h.drain()

			assert.Equal(t, int64(1), directRefusals(t, "foreign_activity_id")-before, "one foreign_activity_id refusal")
			assert.Empty(t, storedInboundOf(t, h.db, row.undoID), "nothing is stored")
			assert.Zero(t, groupActivitiesMentioning(t, h.db, row.undoID), "the Group announces nothing")
			assert.True(t, outboundVoteExists(t, h, voteATURI), "the persona's vote row stays")
		})
	}
}

func truncateOutboundVotes(t *testing.T, h *harness) {
	t.Helper()
	_, err := h.db.Exec(`TRUNCATE outbound_votes`)
	require.NoError(t, err)
}

// C2 (worker): delivering a Group Announce of a remote Undo whose inner vote
// id is a persona's never settles that persona's outbound_votes row: only an
// Announce whose inner author is the vote row's actor settles it.
func TestGroupAnnounceOfARemoteUndoLeavesPersonaVoteRow(t *testing.T) {
	w, _ := newReannounceWorld(t)
	h := w.h
	ctx := context.Background()
	truncateOutboundVotes(t, h)
	voteATURI := seedPersonaOutboundVote(t, h)
	lemmyInbox := w.serveVerifyingInbox(t)
	worker := newReannounceWorker(t, w, nil)

	undo := directUndo("https://lemmy.test/activities/undo/0d1e0000-0000-4000-8000-000000012101", groupFollowBobID,
		map[string]any{"id": directPersonaLikeID, "type": "Like", "actor": groupFollowBobID, "object": directPostObjectID})
	payload, err := json.Marshal(map[string]any{
		"@context": "https://www.w3.org/ns/activitystreams",
		"id":       "https://coves.test/ap/activity/reannounce-test-0d1e0001",
		"type":     "Announce",
		"actor":    groupFollowActorID,
		"to":       []string{groupFollowActorID, "https://www.w3.org/ns/activitystreams#Public"},
		"object":   undo,
	})
	require.NoError(t, err)
	tx, err := h.db.BeginTx(ctx, nil)
	require.NoError(t, err)
	require.NoError(t, h.handler.groupDeliveries.EnqueueGroupAnnounce(ctx, tx, groupFollowDID, groupFollowActorID, "",
		&outbound.TranslatedActivity{
			ActivityID: "https://coves.test/ap/activity/reannounce-test-0d1e0001",
			Kind:       "Announce",
			Payload:    payload,
			InnerKind:  "Undo",
		}, []string{"https://lemmy.test/inbox"}))
	require.NoError(t, tx.Commit())

	drainDeliveries(t, ctx, worker)

	assertOneAnnounceOf(t, lemmyInbox, "https://lemmy.test/inbox", undo["id"].(string))
	assert.True(t, outboundVoteExists(t, h, voteATURI), "the persona's vote row stays")
}

// I: an Undo naming a counted vote by its id must embed that vote as it was
// counted: another subject or the other direction is refused as
// undo_vote_mismatch, and the vote stays counted.
func TestDirectUndoMustMatchTheCountedVote(t *testing.T) {
	const likeID = "https://lemmy.test/activities/like/0d1e0000-0000-4000-8000-000000013001"
	rows := []struct {
		name, undoID, typ, object string
	}{
		{name: "other direction", undoID: "https://lemmy.test/activities/undo/0d1e0000-0000-4000-8000-000000013002",
			typ: "Dislike", object: directPostObjectID},
		{name: "other subject", undoID: "https://lemmy.test/activities/undo/0d1e0000-0000-4000-8000-000000013003",
			typ: "Like", object: directOtherPostObjectID},
		{name: "untyped, other subject", undoID: "https://lemmy.test/activities/undo/0d1e0000-0000-4000-8000-000000013004",
			object: directOtherPostObjectID},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			w, _ := newReannounceWorld(t)
			h := w.h
			bob := lemmyTestUser(h, groupFollowBobID, "bob")
			require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob,
				lemmy019Vote(likeID, "Like", groupFollowBobID, directPostObjectID, groupFollowActorID)))
			h.drain()

			before := directRefusals(t, "undo_vote_mismatch")
			embedded := map[string]any{"id": likeID, "actor": groupFollowBobID, "object": row.object}
			if row.typ != "" {
				embedded["type"] = row.typ
			}
			require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob, directUndo(row.undoID, groupFollowBobID, embedded)))
			h.drain()

			assert.Equal(t, int64(1), directRefusals(t, "undo_vote_mismatch")-before, "one undo_vote_mismatch refusal")
			view, _ := getVoteAggregates(t, h.db, directPostATURI)
			assert.Equal(t, 1, view.Upvotes, "bob's Like stays counted")
			assert.Empty(t, storedInboundOf(t, h.db, row.undoID), "nothing is stored")
			assert.Zero(t, groupActivitiesMentioning(t, h.db, row.undoID), "the Group announces nothing")
		})
	}
}

// I: a direct vote or Undo that changes no count is not announced: an Undo
// when the voter has no live vote, and a Like whose id was counted before
// the activity store existed (its vote_events row predates any stored row).
func TestDirectVoteThatChangesNothingIsNotReannounced(t *testing.T) {
	t.Run("Undo with no live vote", func(t *testing.T) {
		w, _ := newReannounceWorld(t)
		h := w.h
		bob := lemmyTestUser(h, groupFollowBobID, "bob")
		undoID := "https://lemmy.test/activities/undo/0d1e0000-0000-4000-8000-000000014001"
		require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob, directUndo(undoID, groupFollowBobID,
			lemmy019Vote("https://lemmy.test/activities/like/0d1e0000-0000-4000-8000-000000014002",
				"Like", groupFollowBobID, directPostObjectID, groupFollowActorID))))
		h.drain()

		assert.Empty(t, storedInboundOf(t, h.db, undoID), "nothing is stored")
		assert.Zero(t, groupActivitiesMentioning(t, h.db, undoID), "the Group announces nothing")
	})
	t.Run("Like counted before", func(t *testing.T) {
		w, _ := newReannounceWorld(t)
		h := w.h
		bob := lemmyTestUser(h, groupFollowBobID, "bob")
		likeID := "https://lemmy.test/activities/like/0d1e0000-0000-4000-8000-000000014003"
		_, err := h.db.Exec(`
			INSERT INTO vote_events (activity_id, voter_ap_id, subject_ap_id, direction, announced_by)
			VALUES ($1, $2, $3, 'up', $4)`, likeID, groupFollowBobID, directPostObjectID, groupFollowActorID)
		require.NoError(t, err)

		require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob,
			lemmy019Vote(likeID, "Like", groupFollowBobID, directPostObjectID, groupFollowActorID)))
		h.drain()

		assert.Empty(t, storedInboundOf(t, h.db, likeID), "nothing is stored")
		assert.Zero(t, groupActivitiesMentioning(t, h.db, likeID), "the Group announces nothing")
	})
}

// I: an Undo whose store fails after the retraction is announced once by the
// retry, and the Like stays retracted.
func TestDirectUndoReannouncedOnceAfterAFailedStore(t *testing.T) {
	w, _ := newReannounceWorld(t)
	h := w.h
	ctx := context.Background()
	bob := lemmyTestUser(h, groupFollowBobID, "bob")
	likeID := "https://lemmy.test/activities/like/0d1e0000-0000-4000-8000-000000015001"
	undoID := "https://lemmy.test/activities/undo/0d1e0000-0000-4000-8000-000000015002"
	like := lemmy019Vote(likeID, "Like", groupFollowBobID, directPostObjectID, groupFollowActorID)
	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob, like))
	h.drain()
	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob, directUndo(undoID, groupFollowBobID, like)))
	event := inboxEventOf(t, h.db, undoID)

	_, err := h.db.ExecContext(ctx, `
		CREATE FUNCTION reannounce_test_refuse_undo_store() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN RAISE EXCEPTION 'stored_inbound_activities insert refused by the test'; END $$`)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, err := h.db.ExecContext(context.Background(),
			`DROP FUNCTION IF EXISTS reannounce_test_refuse_undo_store() CASCADE`)
		assert.NoError(t, err, "drop the refusing trigger")
	})
	_, err = h.db.ExecContext(ctx, `
		CREATE TRIGGER reannounce_test_refuse_undo_store BEFORE INSERT ON stored_inbound_activities
		FOR EACH ROW EXECUTE FUNCTION reannounce_test_refuse_undo_store()`)
	require.NoError(t, err)

	require.Error(t, h.handler.Process(ctx, event), "the first attempt fails to store the Undo")
	_, err = h.db.ExecContext(ctx, `DROP TRIGGER reannounce_test_refuse_undo_store ON stored_inbound_activities`)
	require.NoError(t, err)
	require.NoError(t, h.handler.Process(ctx, event), "the retry succeeds")

	assert.Len(t, storedInboundOf(t, h.db, undoID), 1, "the Undo is stored once")
	assert.Len(t, reannouncesOf(t, h.db, undoID), 1, "one Announce of the Undo")
	view, _ := getVoteAggregates(t, h.db, directPostATURI)
	assert.Equal(t, 0, view.Upvotes, "the Like stays retracted")
}

// I (withdrawnVoteSQL, stored branch): a Group Announce of a remote Like held
// under the voter's account takedown is cancelled, never sent, when the
// label lifts after the vote is withdrawn: its Undo admitted meanwhile, or
// its vote_events row pruned (a missing row reads as withdrawn).
func TestHeldReannouncedLikeIsCancelledOnceWithdrawn(t *testing.T) {
	rows := []struct {
		name           string
		likeID, undoID string
		withdraw       func(t *testing.T, h *harness, erin *remoteActor, like map[string]any, undoID string)
	}{
		{name: "Undo admitted while held",
			likeID: "https://lemmy.test/activities/like/0d1e0000-0000-4000-8000-000000016001",
			undoID: "https://lemmy.test/activities/undo/0d1e0000-0000-4000-8000-000000016002",
			withdraw: func(t *testing.T, h *harness, erin *remoteActor, like map[string]any, undoID string) {
				require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(erin, directUndo(undoID, directErinID, like)))
				h.drain()
			}},
		{name: "vote_events row pruned while held",
			likeID: "https://lemmy.test/activities/like/0d1e0000-0000-4000-8000-000000016003",
			withdraw: func(t *testing.T, h *harness, _ *remoteActor, like map[string]any, _ string) {
				_, err := h.db.Exec(`DELETE FROM vote_events WHERE activity_id = $1`, like["id"])
				require.NoError(t, err)
			}},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			w, aggregator := newReannounceWorld(t)
			w.seedFollower(t, remoteDeleteGinaID)
			h := w.h
			ctx := context.Background()
			withVoteRecords(t, h, aggregator)
			labelsRig := newTakedownLabelCommitter(t, h)
			lemmyInbox := w.serveVerifyingInbox(t)
			lemmy2Inbox := w.serveVerifyingInboxAt(t, "lemmy2.test")
			lemmy3Inbox := w.serveVerifyingInboxAt(t, "lemmy3.test")
			worker := newReannounceWorker(t, w, nil)
			erin := lemmyTestUser(h, directErinID, "erin")
			erinDID := repoVoter(t, h, directErinID, "erin")
			like := lemmy019Vote(row.likeID, "Like", directErinID, directPostObjectID, groupFollowActorID)

			require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(erin, like))
			h.drain()
			announces := reannouncesOf(t, h.db, row.likeID)
			require.Len(t, announces, 1, "the Group announces erin's Like once")
			labelsRig.commit(t, erinDID, materialize.LabelTakedown, false)
			drainDeliveries(t, ctx, worker)
			require.Equal(t, map[string]string{
				"https://lemmy2.test/inbox": "held",
				"https://lemmy3.test/inbox": "held",
			}, deliveryStatesOnly(t, h.db, announces[0].ActivityID),
				"precondition: the Like's Announce, queued to both follower hosts that are not erin's own, is held")

			row.withdraw(t, h, erin, like, row.undoID)
			labelsRig.commit(t, erinDID, materialize.LabelTakedown, true)
			drainDeliveries(t, ctx, worker)

			assert.Equal(t, map[string]string{
				"https://lemmy2.test/inbox": "cancelled",
				"https://lemmy3.test/inbox": "cancelled",
			}, deliveryStatesOnly(t, h.db, announces[0].ActivityID),
				"the withdrawn Like's Announce is cancelled at both hosts, and has no delivery to erin's own")
			_, lemmyBodies := lemmyInbox.received()
			_, lemmy2Bodies := lemmy2Inbox.received()
			_, lemmy3Bodies := lemmy3Inbox.received()
			for _, body := range append(append(lemmyBodies, lemmy2Bodies...), lemmy3Bodies...) {
				object, _ := body["object"].(map[string]any)
				assert.NotEqual(t, row.likeID, object["id"], "no inbox receives the Like's Announce")
			}
		})
	}
}

// Round 6: a direct Undo cancels the held Announces of the voter's withdrawn
// votes on the subject by reading the held deliveries, not the voter's vote
// history, so its work is bounded by what is held: an Announce held for a
// vote whose vote_events row is already pruned is cancelled too, at the
// Undo, while the takedown still stands.
func TestDirectUndoCancelsHeldReannouncesFromTheHeldRows(t *testing.T) {
	likeA := "https://lemmy.test/activities/like/0d1e0000-0000-4000-8000-000000016101"
	likeB := "https://lemmy.test/activities/like/0d1e0000-0000-4000-8000-000000016102"
	undoB := "https://lemmy.test/activities/undo/0d1e0000-0000-4000-8000-000000016103"
	w, _ := newReannounceWorld(t)
	w.seedFollower(t, remoteDeleteGinaID)
	h := w.h
	ctx := context.Background()
	erin := lemmyTestUser(h, directErinID, "erin")
	erinDID := repoVoter(t, h, directErinID, "erin")
	// erin is on lemmy.test, so her votes are announced to lemmy2.test and
	// lemmy3.test, never to lemmy.test.
	cancelled := map[string]string{"https://lemmy2.test/inbox": "cancelled", "https://lemmy3.test/inbox": "cancelled"}
	// hold puts the Announce's deliveries on hold under erin's account
	// pause, as the worker does while a takedown stands.
	hold := func(innerID string) string {
		announces := reannouncesOf(t, h.db, innerID)
		require.Len(t, announces, 1)
		_, err := h.db.ExecContext(ctx, `
			UPDATE outbound_deliveries SET state = 'held', held_reason = $2, held_subject = $3
			WHERE activity_id = $1`, announces[0].ActivityID, store.HeldReasonPause, erinDID)
		require.NoError(t, err)
		return announces[0].ActivityID
	}

	voteA := lemmy019Vote(likeA, "Like", directErinID, directPostObjectID, groupFollowActorID)
	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(erin, voteA))
	h.drain()
	announceA := hold(likeA)
	_, err := h.db.ExecContext(ctx, `DELETE FROM vote_events WHERE activity_id = $1`, likeA)
	require.NoError(t, err, "prune A's vote_events row")

	voteB := lemmy019Vote(likeB, "Like", directErinID, directPostObjectID, groupFollowActorID)
	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(erin, voteB))
	h.drain()
	announceB := hold(likeB)

	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(erin, directUndo(undoB, directErinID, voteB)))
	h.drain()

	assert.Equal(t, cancelled, deliveryStatesOnly(t, h.db, announceB), "B's held Announce is cancelled at the Undo")
	assert.Equal(t, cancelled, deliveryStatesOnly(t, h.db, announceA),
		"A's held Announce is cancelled at the Undo though A's vote row is pruned")
	assert.Len(t, reannouncesOf(t, h.db, undoB), 1, "the Undo is announced")
}

// I (RedrivePoisoned): a poisoned Group Announce of a remote Undo is not
// redriven once the voter's later vote on the subject is live, and a
// poisoned Announce of a remote Like whose vote_events row is gone is not
// redriven either; with neither, the Undo's Announce is redriven.
func TestRedriveOfReannouncedRemoteVotes(t *testing.T) {
	likeA := "https://lemmy.test/activities/like/0d1e0000-0000-4000-8000-000000017001"
	undoA := "https://lemmy.test/activities/undo/0d1e0000-0000-4000-8000-000000017002"
	likeB := "https://lemmy.test/activities/like/0d1e0000-0000-4000-8000-000000017003"
	poison := func(t *testing.T, h *harness, activityID string) {
		t.Helper()
		_, err := h.db.Exec(`UPDATE outbound_deliveries SET state = 'poisoned' WHERE activity_id = $1`, activityID)
		require.NoError(t, err)
	}
	setup := func(t *testing.T, withLikeB, bareUndo bool) (*harness, map[string]string) {
		w, _ := newReannounceWorld(t)
		w.seedFollower(t, remoteDeleteGinaID)
		h := w.h
		bob := lemmyTestUser(h, groupFollowBobID, "bob")
		like := lemmy019Vote(likeA, "Like", groupFollowBobID, directPostObjectID, groupFollowActorID)
		require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob, like))
		h.drain()
		var undone any = like
		if bareUndo {
			undone = likeA
		}
		require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob, directUndo(undoA, groupFollowBobID, undone)))
		h.drain()
		ids := map[string]string{}
		if withLikeB {
			require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob,
				lemmy019Vote(likeB, "Like", groupFollowBobID, directPostObjectID, groupFollowActorID)))
			h.drain()
			announces := reannouncesOf(t, h.db, likeB)
			require.Len(t, announces, 1)
			ids[likeB] = announces[0].ActivityID
		}
		for _, inner := range []string{likeA, undoA} {
			announces := reannouncesOf(t, h.db, inner)
			require.Len(t, announces, 1)
			ids[inner] = announces[0].ActivityID
		}
		for inner, activityID := range ids {
			require.ElementsMatch(t, []string{"https://lemmy2.test/inbox", "https://lemmy3.test/inbox"},
				deliveryInboxesOf(t, h.db, activityID),
				"setup: the Announce of %s is queued to both follower hosts that are not bob's own, and not to lemmy.test", inner)
		}
		return h, ids
	}
	ctx := context.Background()

	t.Run("Undo superseded by a later live vote", func(t *testing.T) {
		h, ids := setup(t, true, false)
		poison(t, h, ids[undoA])
		redriven, superseded, err := store.NewOutboundDeliveries(h.db).RedrivePoisoned(ctx, ids[undoA], "")
		require.NoError(t, err)
		assert.Equal(t, int64(0), redriven, "the stale Undo is not redriven")
		assert.Equal(t, int64(2), superseded, "both deliveries, to the hosts that are not bob's own, count as superseded")
	})
	t.Run("Undo whose replacement vote never reaches the inbox", func(t *testing.T) {
		h, ids := setup(t, true, false)
		poison(t, h, ids[undoA])
		poison(t, h, ids[likeB])
		redriven, superseded, err := store.NewOutboundDeliveries(h.db).RedrivePoisoned(ctx, ids[undoA], "")
		require.NoError(t, err)
		assert.Equal(t, int64(2), redriven, "the Undo is owed: the later Like reaches neither inbox")
		assert.Equal(t, int64(0), superseded)
	})
	t.Run("Undo still owed", func(t *testing.T) {
		h, ids := setup(t, false, false)
		poison(t, h, ids[undoA])
		redriven, superseded, err := store.NewOutboundDeliveries(h.db).RedrivePoisoned(ctx, ids[undoA], "")
		require.NoError(t, err)
		assert.Equal(t, int64(2), redriven, "the Undo is redriven to both hosts")
		assert.Equal(t, int64(0), superseded)
	})
	t.Run("bare-id Undo superseded after its vote row is pruned", func(t *testing.T) {
		h, ids := setup(t, true, true)
		poison(t, h, ids[undoA])
		_, err := h.db.Exec(`DELETE FROM vote_events WHERE activity_id = $1`, likeA)
		require.NoError(t, err)
		redriven, superseded, err := store.NewOutboundDeliveries(h.db).RedrivePoisoned(ctx, ids[undoA], "")
		require.NoError(t, err)
		assert.Equal(t, int64(0), redriven, "the stale Undo is not redriven: its subject comes from the stored vote")
		assert.Equal(t, int64(2), superseded)
	})
	t.Run("Like whose vote_events row is gone", func(t *testing.T) {
		h, ids := setup(t, false, false)
		poison(t, h, ids[likeA])
		_, err := h.db.Exec(`DELETE FROM vote_events WHERE activity_id = $1`, likeA)
		require.NoError(t, err)
		redriven, superseded, err := store.NewOutboundDeliveries(h.db).RedrivePoisoned(ctx, ids[likeA], "")
		require.NoError(t, err)
		assert.Equal(t, int64(0), redriven, "the withdrawn Like is not redriven")
		assert.Equal(t, int64(2), superseded)
	})
}

// I: the worker's bridged-author read evaluates a label's exp at the
// statement's time, not the transaction's start: a label that lapses while
// the transaction is open no longer reads as standing.
func TestReadBridgedAuthorStateReadsTheLabelAtStatementTime(t *testing.T) {
	w, _ := newReannounceWorld(t)
	h := w.h
	ctx := context.Background()
	labelsRig := newTakedownLabelCommitter(t, h)
	erinDID := repoVoter(t, h, directErinID, "erin")
	var now time.Time
	require.NoError(t, h.db.QueryRow(`SELECT now()`).Scan(&now))
	exp := now.Add(1500 * time.Millisecond).UTC().Format("2006-01-02T15:04:05.000Z")
	labelsRig.commitExp(t, erinDID, materialize.LabelTakedown, exp)

	tx, err := h.db.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	var started bool
	require.NoError(t, tx.QueryRowContext(ctx, `SELECT now() < $1::timestamptz`, exp).Scan(&started))
	require.True(t, started, fmt.Sprintf("precondition: the transaction starts before exp %s", exp))
	require.Eventually(t, func() bool {
		var past bool
		require.NoError(t, h.db.QueryRow(`SELECT now() > $1::timestamptz`, exp).Scan(&past))
		return past
	}, 10*time.Second, 50*time.Millisecond, "the database clock passes exp %s", exp)

	state, err := store.ReadBridgedAuthorState(ctx, tx, erinDID)
	require.NoError(t, err)
	assert.False(t, state.TakenDown, "the lapsed label no longer stands")
}

// unreadableActivities fails Get for one activity id with err, the
// way Postgres fails to render a stored payload: on every call, or on the
// first failures calls when failures is positive.
type unreadableActivities struct {
	store.OutboundActivities
	activityID string
	err        *pq.Error
	failures   int
	calls      *int
}

func (u unreadableActivities) Get(ctx context.Context, activityID string) (*store.OutboundActivity, error) {
	if activityID == u.activityID {
		*u.calls++
		if u.failures <= 0 || *u.calls <= u.failures {
			return nil, fmt.Errorf("get outbound_activity %q: %w", activityID, u.err)
		}
	}
	return u.OutboundActivities.Get(ctx, activityID)
}

// unreadableWorld enqueues two Group Announces on one ordering key and a
// worker whose activity reads fail for the first one as unreadable says.
func unreadableWorld(t *testing.T, readErr *pq.Error, failures, maxAttempts int) (
	worker *outbound.Worker, db *sql.DB, unreadableID, readableID, readableInner string, inbox *verifyingInbox, calls *int) {
	t.Helper()
	w, _ := newReannounceWorld(t)
	h := w.h
	ctx := context.Background()
	inbox = w.serveVerifyingInbox(t)
	enqueue := func(seq int) (string, string) {
		innerID := fmt.Sprintf("https://lemmy.test/activities/like/0d1e0000-0000-4000-8000-0000000180%02d", seq)
		announceID := fmt.Sprintf("https://coves.test/ap/activity/unreadable-test-%02d", seq)
		payload, err := json.Marshal(map[string]any{
			"id": announceID, "type": "Announce", "actor": groupFollowActorID,
			"to":     []string{groupFollowActorID, "https://www.w3.org/ns/activitystreams#Public"},
			"object": lemmy019Vote(innerID, "Like", groupFollowBobID, directPostObjectID, groupFollowActorID),
		})
		require.NoError(t, err)
		tx, err := h.db.BeginTx(ctx, nil)
		require.NoError(t, err)
		require.NoError(t, h.handler.groupDeliveries.EnqueueGroupAnnounce(ctx, tx, groupFollowDID, groupFollowActorID, "",
			&outbound.TranslatedActivity{ActivityID: announceID, Kind: "Announce", Payload: payload, InnerKind: "Like"},
			[]string{"https://lemmy.test/inbox"}))
		require.NoError(t, tx.Commit())
		return announceID, innerID
	}
	unreadableID, _ = enqueue(1)
	readableID, readableInner = enqueue(2)

	calls = new(int)
	worker, err := outbound.NewWorker(outbound.WorkerOptions{
		DB: h.db,
		Activities: unreadableActivities{OutboundActivities: store.NewOutboundActivities(h.db), activityID: unreadableID,
			err: readErr, failures: failures, calls: calls},
		Actors:                    store.NewAPActors(h.db),
		Objects:                   store.NewOutboundObjects(h.db),
		Signers:                   w.personas,
		Inboxes:                   outbound.NewInboxResolver(h.client, time.Minute),
		Sender:                    h.client,
		Lease:                     time.Minute,
		MaxAttempts:               maxAttempts,
		BackoffBase:               time.Nanosecond,
		HostedCommunities:         w.hosted,
		GroupFollowers:            store.NewGroupFollowers(h.db),
		NativeCommunityFederation: true,
	})
	require.NoError(t, err)
	return worker, h.db, unreadableID, readableID, readableInner, inbox, calls
}

// R3 (worker): a delivery whose activity cannot be loaded because Postgres
// refuses to render its payload for good (a program limit, class 54, or a
// data exception, class 22) is poisoned on its first attempt, not retried,
// so the next delivery on its ordering key goes out.
func TestUnreadableGroupAnnounceIsPoisonedAndTheQueueMovesOn(t *testing.T) {
	for _, readErr := range []*pq.Error{{Code: "54000", Message: "program limit"}, {Code: "22003", Message: "out of range"}} {
		t.Run(string(readErr.Code), func(t *testing.T) {
			worker, db, unreadableID, readableID, readableInner, lemmyInbox, calls := unreadableWorld(t, readErr, 0, 0)
			before := outbound.UnreadablePayloads.Value()
			drainDeliveries(t, context.Background(), worker)

			assert.Equal(t, 1, *calls, "one attempt, no retry")
			assert.Equal(t, map[string][2]string{"https://lemmy.test/inbox": {"poisoned", "payload_unreadable"}},
				announceDeliveryStates(t, db, unreadableID), "the unreadable delivery is poisoned")
			assert.Equal(t, map[string]string{"https://lemmy.test/inbox": "delivered"},
				deliveryStatesOnly(t, db, readableID), "the next delivery on the ordering key goes out")
			assertOneAnnounceOf(t, lemmyInbox, "https://lemmy.test/inbox", readableInner)
			assert.Equal(t, int64(1), outbound.UnreadablePayloads.Value()-before, "one unreadable payload counted")
		})
	}
}

// Worker: SQLSTATE 53200 (out of memory) may be transient server memory
// pressure, a local error: a Group delivery whose activity read fails with
// it is released and retried with backoff, and never poisoned by attempts.
func TestOutOfMemoryActivityReadIsRetried(t *testing.T) {
	t.Run("a single 53200 is released and the retry delivers", func(t *testing.T) {
		worker, db, unreadableID, readableID, _, lemmyInbox, calls := unreadableWorld(t, &pq.Error{Code: "53200", Message: "out of memory"}, 1, 3)
		ctx := context.Background()
		before := outbound.UnreadablePayloads.Value()
		worked, err := worker.DeliverNext(ctx)
		require.NoError(t, err)
		require.True(t, worked)
		assert.Equal(t, map[string][2]string{"https://lemmy.test/inbox": {"pending", "payload_unreadable"}},
			announceDeliveryStates(t, db, unreadableID), "released for a retry, not poisoned")

		drainDeliveries(t, ctx, worker)
		assert.Equal(t, 2, *calls, "read again on the retry")
		assert.Equal(t, map[string]string{"https://lemmy.test/inbox": "delivered"}, deliveryStatesOnly(t, db, unreadableID))
		assert.Equal(t, map[string]string{"https://lemmy.test/inbox": "delivered"}, deliveryStatesOnly(t, db, readableID))
		_, bodies := lemmyInbox.received()
		assert.Len(t, bodies, 2, "both Announces delivered")
		assert.Zero(t, outbound.UnreadablePayloads.Value()-before, "nothing poisoned as unreadable")
	})
	t.Run("53200 on every attempt is released past the attempt cap, never poisoned", func(t *testing.T) {
		worker, db, unreadableID, readableID, _, lemmyInbox, calls := unreadableWorld(t, &pq.Error{Code: "53200", Message: "out of memory"}, 0, 2)
		ctx := context.Background()
		before := outbound.UnreadablePayloads.Value()
		for attempt := 1; attempt <= 5; attempt++ {
			worked, err := worker.DeliverNext(ctx)
			require.NoError(t, err)
			require.True(t, worked, "attempt %d: the released delivery is due again", attempt)
		}

		assert.Equal(t, 5, *calls, "one read per attempt, past the attempt cap of 2")
		assert.Equal(t, map[string][2]string{"https://lemmy.test/inbox": {"pending", "payload_unreadable"}},
			announceDeliveryStates(t, db, unreadableID), "a local error is released, never poisoned by attempts")
		assert.Equal(t, map[string]string{"https://lemmy.test/inbox": "pending"}, deliveryStatesOnly(t, db, readableID),
			"the next delivery on the ordering key waits behind it")
		_, bodies := lemmyInbox.received()
		assert.Empty(t, bodies, "nothing is sent while the first Announce cannot be read")
		assert.Zero(t, outbound.UnreadablePayloads.Value()-before, "nothing poisoned as unreadable")
	})
}

// R1 (structural): whatever the body still trips anywhere in the counting
// transaction (a data exception, class 22, or a program limit, class 54,
// from the vote_events insert, the stored row or the Announce), rolls the count back
// and refuses the delivery as malformed_body: the event completes and is not
// retried, so it cannot stall the Group's direct ordering key. A transient
// failure (a deadlock) still retries.
func TestDirectVoteTheStoreOrEnqueueRejectsIsRefused(t *testing.T) {
	rows := []struct {
		name, table, code string
		refused           bool
	}{
		{"data exception storing the vote", "stored_inbound_activities", "22003", true},
		{"program limit enqueueing the Announce", "outbound_activities", "54001", true},
		{"program limit inserting the vote event", "vote_events", "54000", true},
		{"data exception inserting the vote event", "vote_events", "22001", true},
		{"deadlock storing the vote", "stored_inbound_activities", "40P01", false},
		{"serialization failure inserting the vote event", "vote_events", "40001", false},
	}
	for i, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			w, _ := newReannounceWorld(t)
			h := w.h
			ctx := context.Background()
			bob := lemmyTestUser(h, groupFollowBobID, "bob")
			likeID := fmt.Sprintf("https://lemmy.test/activities/like/0d1e0000-0000-4000-8000-0000000190%02d", i)
			require.Equal(t, http.StatusAccepted,
				h.deliverToUserInbox(bob, lemmy019Vote(likeID, "Like", groupFollowBobID, directPostObjectID, groupFollowActorID)))
			event := inboxEventOf(t, h.db, likeID)

			_, err := h.db.ExecContext(ctx, `
				CREATE FUNCTION reannounce_test_refuse() RETURNS trigger LANGUAGE plpgsql AS $$
				BEGIN RAISE EXCEPTION 'refused by the test' USING ERRCODE = '`+row.code+`'; END $$`)
			require.NoError(t, err)
			t.Cleanup(func() {
				_, err := h.db.ExecContext(context.Background(), `DROP FUNCTION IF EXISTS reannounce_test_refuse() CASCADE`)
				assert.NoError(t, err, "drop the refusing trigger")
			})
			_, err = h.db.ExecContext(ctx, `CREATE TRIGGER reannounce_test_refuse BEFORE INSERT ON `+row.table+`
				FOR EACH ROW EXECUTE FUNCTION reannounce_test_refuse()`)
			require.NoError(t, err)

			before := directRefusals(t, "malformed_body")
			err = h.handler.Process(ctx, event)
			require.Error(t, err)
			view, _ := getVoteAggregates(t, h.db, directPostATURI)
			assert.Zero(t, view.Upvotes, "the count rolls back")
			assert.Empty(t, storedInboundOf(t, h.db, likeID), "nothing is stored")
			assert.Empty(t, reannouncesOf(t, h.db, likeID), "nothing is announced")
			if row.refused {
				assert.True(t, materialize.IsSkip(err), "a refusal completes the event, not a retry: %v", err)
				assert.Equal(t, int64(1), directRefusals(t, "malformed_body")-before, "one malformed_body refusal")
				return
			}
			assert.False(t, materialize.IsSkip(err), "a transient failure retries: %v", err)
			assert.Zero(t, directRefusals(t, "malformed_body")-before, "no refusal")
			_, err = h.db.ExecContext(ctx, `DROP FUNCTION reannounce_test_refuse() CASCADE`)
			require.NoError(t, err)
			require.NoError(t, h.handler.Process(ctx, event), "the retry succeeds")
			view, _ = getVoteAggregates(t, h.db, directPostATURI)
			assert.Equal(t, 1, view.Upvotes, "the retry counts the vote")
			assert.Len(t, storedInboundOf(t, h.db, likeID), 1, "the retry stores it")
		})
	}
}
