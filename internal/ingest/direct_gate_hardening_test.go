package ingest

import (
	"context"
	stderrors "errors"
	"fmt"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/store"
)

// directUndoID is a Lemmy Undo id on lemmy.test, distinct per seq.
func directUndoID(seq int) string {
	return fmt.Sprintf("https://lemmy.test/activities/undo/0d1e0000-0000-4000-8000-%012d", seq)
}

// inboxEventsFor counts queued inbox events for activityID.
func inboxEventsFor(t *testing.T, h *harness, activityID string) int {
	t.Helper()
	var n int
	require.NoError(t, h.db.QueryRow(
		`SELECT count(*) FROM inbox_events WHERE activity_id = $1`, activityID).Scan(&n))
	return n
}

// A signed delivery naming more Group-shaped addresses than the gate examines
// is refused at the door under its own reason, before any of them is looked
// up, and is never queued.
func TestDirectDeliveryWithTooManyGroupAddressesRefusedAtDoor(t *testing.T) {
	w, _ := newDirectVoteWorld(t, true)
	h := w.h
	bob := lemmyTestUser(h, groupFollowBobID, "bob")
	like := lemmy019Vote(directBobLikeID, "Like", groupFollowBobID, directPostObjectID, groupFollowActorID)
	var cc []any
	for i := 0; i < 200; i++ {
		cc = append(cc, fmt.Sprintf("%s/ap/actor/did:plc:flood%021d", groupFollowOrigin, i))
	}
	like["cc"] = cc

	before := directRefusals(t, "too_many_addresses")
	assert.Equal(t, http.StatusForbidden, h.deliverToUserInbox(bob, like))
	h.drain()

	assert.Equal(t, int64(1), directRefusals(t, "too_many_addresses")-before, "one too_many_addresses refusal")
	assert.Equal(t, 0, inboxEventsFor(t, h, directBobLikeID), "the delivery is not queued")
	assertUncounted(t, h, directPostATURI, "the flooded Like")
}

// A vote the door let through is refused by the worker when its host was
// blocked in between.
func TestDirectVoteFromHostBlockedAfterTheDoorRefused(t *testing.T) {
	w, _ := newDirectVoteWorld(t, true)
	h := w.h
	bob := lemmyTestUser(h, groupFollowBobID, "bob")

	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob,
		lemmy019Vote(directBobLikeID, "Like", groupFollowBobID, directPostObjectID, groupFollowActorID)))
	blockHost(t, h, "lemmy.test")
	before := directRefusals(t, "host_blocked")
	h.drain()

	assert.Equal(t, int64(1), directRefusals(t, "host_blocked")-before, "one host_blocked refusal from the worker")
	assertUncounted(t, h, directPostATURI, "a Like from a host blocked after the door")
}

// Lemmy 0.19 clears a vote with an Undo whose embedded vote has a fresh id
// (no vote_events row) and is typed Like even when it clears a Dislike: the
// signer's own live vote on the embedded subject is retracted, and nobody
// else's.
func TestDirectFreshIDUndoRetractsOnlyTheSignersVote(t *testing.T) {
	freshLike := func(seq int, actor string) map[string]any {
		like := lemmy019Vote(directLikeID("lemmy.test", seq), "Like", actor, directPostObjectID, groupFollowActorID)
		if actor == "" {
			delete(like, "actor")
		}
		return like
	}
	rows := []struct {
		name          string
		voterID       string
		voterName     string
		voteType      string
		undoerID      string
		undoerName    string
		embeddedActor string
		wantUp        int
		wantDown      int
	}{
		{name: "the voter clears their Like", voterID: groupFollowBobID, voterName: "bob", voteType: "Like",
			undoerID: groupFollowBobID, undoerName: "bob", embeddedActor: groupFollowBobID},
		{name: "the voter clears their Dislike with an Undo typed Like", voterID: directDaveID, voterName: "dave",
			voteType: "Dislike", undoerID: directDaveID, undoerName: "dave", embeddedActor: directDaveID},
		{name: "the voter clears their Like with an embedded vote naming no actor", voterID: groupFollowBobID,
			voterName: "bob", voteType: "Like", undoerID: groupFollowBobID, undoerName: "bob"},
		{name: "another user's fresh-id Undo leaves the vote", voterID: groupFollowBobID, voterName: "bob",
			voteType: "Like", undoerID: directCarolID, undoerName: "carol", embeddedActor: directCarolID, wantUp: 1},
		{name: "another user's fresh-id Undo naming no actor leaves the vote", voterID: groupFollowBobID,
			voterName: "bob", voteType: "Like", undoerID: directCarolID, undoerName: "carol", wantUp: 1},
	}
	for i, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			w, _ := newDirectVoteWorld(t, true)
			h := w.h
			voter := lemmyTestUser(h, row.voterID, row.voterName)
			undoer := voter
			if row.undoerID != row.voterID {
				undoer = lemmyTestUser(h, row.undoerID, row.undoerName)
			}
			require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(voter,
				lemmy019Vote(directLikeID("lemmy.test", 100+i), row.voteType, row.voterID, directPostObjectID, groupFollowActorID)))
			h.drain()

			require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(undoer,
				directUndo(directUndoID(200+i), row.undoerID, freshLike(300+i, row.embeddedActor))))
			h.drain()

			view, _ := getVoteAggregates(t, h.db, directPostATURI)
			assert.Equal(t, row.wantUp, view.Upvotes, "upvotes")
			assert.Equal(t, row.wantDown, view.Downvotes, "downvotes")
		})
	}
}

// An Undo addressed to one hosted Group of a vote on another Group's post is
// refused as subject_not_in_group and counted; the vote stays counted.
func TestDirectUndoOfAVoteInAnotherGroupRefused(t *testing.T) {
	rows := []struct {
		name   string
		object any
	}{
		{name: "bare id of the vote", object: directBobLikeID},
		{name: "fresh-id vote on the other Group's post", object: map[string]any{
			"id": directLikeID("lemmy.test", 401), "type": "Like", "actor": groupFollowBobID, "object": directPostObjectID,
		}},
	}
	for i, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			w, _ := newDirectVoteWorld(t, true)
			h := w.h
			require.Equal(t, directOtherGroupActorID, w.addGroup(t, directOtherGroupDID, "other"))
			bob := lemmyTestUser(h, groupFollowBobID, "bob")
			require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob,
				lemmy019Vote(directBobLikeID, "Like", groupFollowBobID, directPostObjectID, groupFollowActorID)))
			h.drain()

			undo := directUndo(directUndoID(410+i), groupFollowBobID, row.object)
			undo["audience"] = directOtherGroupActorID
			before := directRefusals(t, "subject_not_in_group")
			require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob, undo))
			h.drain()

			assert.Equal(t, int64(1), directRefusals(t, "subject_not_in_group")-before, "one subject_not_in_group refusal")
			view, _ := getVoteAggregates(t, h.db, directPostATURI)
			assert.Equal(t, 1, view.Upvotes, "bob's Like still counts")
		})
	}
}

// A direct vote whose activity id is not on its signer's authority is refused
// under its own reason, so it cannot squat another server's activity id.
func TestDirectVoteWithForeignActivityIDRefused(t *testing.T) {
	w, _ := newDirectVoteWorld(t, true)
	h := w.h
	bob := lemmyTestUser(h, groupFollowBobID, "bob")

	before := directRefusals(t, "foreign_activity_id")
	h.deliverToUserInbox(bob, lemmy019Vote(directLikeID("lemmy.world", 501), "Like", groupFollowBobID,
		directPostObjectID, groupFollowActorID))
	h.drain()

	assert.Equal(t, int64(1), directRefusals(t, "foreign_activity_id")-before, "one foreign_activity_id refusal")
	assertUncounted(t, h, directPostATURI, "a Like with another server's id")
}

// A bare-id Undo of a vote never counted is skipped and counted.
func TestDirectBareUndoOfUnknownVoteCounted(t *testing.T) {
	w, _ := newDirectVoteWorld(t, true)
	h := w.h
	bob := lemmyTestUser(h, groupFollowBobID, "bob")

	before := directRefusals(t, "undo_unknown_vote")
	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob,
		directUndo(directUndoID(601), groupFollowBobID, directLikeID("lemmy.test", 602))))
	h.drain()

	assert.Equal(t, int64(1), directRefusals(t, "undo_unknown_vote")-before, "one undo_unknown_vote")
}

// A direct vote and its Undo share an ordering key, the hosted Group's actor
// id, however each addresses the Group.
func TestDirectVoteAndUndoShareTheGroupOrderingKey(t *testing.T) {
	w, _ := newDirectVoteWorld(t, true)
	h := w.h
	bob := lemmyTestUser(h, groupFollowBobID, "bob")
	like := lemmy019Vote(directBobLikeID, "Like", groupFollowBobID, directPostObjectID, groupFollowActorID)
	undo := map[string]any{
		"id": directUndoID(701), "type": "Undo", "actor": groupFollowBobID,
		"object": directBobLikeID, "to": []any{groupFollowActorID},
	}
	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob, like))
	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob, undo))

	for _, id := range []string{directBobLikeID, directUndoID(701)} {
		var key string
		require.NoError(t, h.db.QueryRow(
			`SELECT ordering_key FROM inbox_events WHERE activity_id = $1`, id).Scan(&key))
		assert.Equal(t, groupFollowActorID, key, "ordering key of %s", id)
	}
}

// The announced-vote entry points never treat a hosted Group's native subject
// as a direct vote: only the explicit direct entry points do.
func TestAnnouncedVoteEntryPointsIgnoreHostedSubjects(t *testing.T) {
	w, aggregator := newDirectVoteWorld(t, true)
	h := w.h
	ctx := context.Background()
	like := &ap.Object{ID: directBobLikeID, Type: ap.TypeLike,
		Actor: &ap.Object{ID: groupFollowBobID}, Object: &ap.Object{ID: directPostObjectID}}

	require.NoError(t, aggregator.ApplyVote(ctx, like, groupFollowActorID))
	assertUncounted(t, h, directPostATURI, "ApplyVote with a hosted Group as the community")

	require.NoError(t, aggregator.ApplyDirectVote(ctx, like, groupFollowActorID, nil))
	view, _ := getVoteAggregates(t, h.db, directPostATURI)
	require.Equal(t, 1, view.Upvotes, "ApplyDirectVote counts")

	require.NoError(t, aggregator.RetractVote(ctx, like, groupFollowActorID))
	view, _ = getVoteAggregates(t, h.db, directPostATURI)
	assert.Equal(t, 1, view.Upvotes, "RetractVote does not retract a direct vote")

	require.NoError(t, aggregator.RetractDirectVote(ctx, like, groupFollowActorID, nil))
	view, _ = getVoteAggregates(t, h.db, directPostATURI)
	assert.Equal(t, 0, view.Upvotes, "RetractDirectVote retracts it")
}

// failingGroupLookup is the hosted-community store with every Group lookup
// failing.
type failingGroupLookup struct{ store.HostedCommunities }

func (failingGroupLookup) MintedGroupDIDs(context.Context, []string) (map[string]bool, error) {
	return nil, stderrors.New("store down")
}

func (failingGroupLookup) GetFederationState(context.Context, string) (store.FederationState, error) {
	return store.FederationState{}, stderrors.New("store down")
}

// The door fails closed: a store error looking up the addressed Groups is a
// 500 and nothing is queued.
func TestDirectDoorFailsClosedOnStoreError(t *testing.T) {
	w, _ := newDirectVoteWorld(t, true)
	h := w.h
	h.rebuildInbox(func(options *InboxOptions) {
		options.Queue = h.queue
		options.UserOrigin = groupFollowOrigin
		options.HostedCommunities = failingGroupLookup{w.hosted}
		options.NativeCommunityFederation = true
	})
	bob := lemmyTestUser(h, groupFollowBobID, "bob")

	assert.Equal(t, http.StatusInternalServerError, h.deliverToUserInbox(bob,
		lemmy019Vote(directBobLikeID, "Like", groupFollowBobID, directPostObjectID, groupFollowActorID)))
	assert.Equal(t, 0, inboxEventsFor(t, h, directBobLikeID), "nothing is queued")
}
