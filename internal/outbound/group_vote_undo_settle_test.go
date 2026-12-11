package outbound

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/errors"
	"tidepool/internal/store"
)

// Design note D4: a Group's Announce of a persona's vote Undo that a live
// host refuses with a 4xx is a host-attributable failure like any other:
// it is retried, counted while the host accepts other deliveries between
// its attempts, and settles poisoned at MaxAttempts counted failures, never
// before. At the settle the local retraction is completed: the withdrawn
// vote's outbound_votes row is cleared, as a delivered Undo clears it, so
// the vote is not left counted for a peer that will never take the Undo.
func TestGroupVoteUndoRefusalSettlesAtTheCapAndCompletesTheRetraction(t *testing.T) {
	const (
		host       = "refuses-undo.example"
		voterDID   = "did:plc:gdvoter00000000000000000"
		voterID    = "https://coves.social/ap/actor/did:plc:gdvoter00000000000000000"
		pageID     = "https://refuses-undo.example/post/1"
		voteATURI  = "at://did:plc:gdvoter00000000000000000/social.coves.feed.vote/3lzundosettle"
		likeID     = "https://coves.social/ap/activity/undo-settle-like"
		undoID     = "https://coves.social/ap/activity/undo-settle-undo"
		announceID = "https://coves.social/ap/activity/undo-settle-announce"
	)
	ctx := context.Background()
	s := newDeliverySpecWorld(t, host)
	inboxes := followInboxes(t, s.h, host, 2)
	s.h.follow(t, gdGroupTwoDID, acceptFollower(inboxes[1]), inboxes[1])
	votes := store.NewOutboundVotes(s.h.conn)
	_, err := votes.Upsert(ctx, store.OutboundVote{
		VoteATURI:            voteATURI,
		ActorDID:             voterDID,
		SubjectATURI:         "at://" + gdGroupOneDID + "/social.coves.community.postv2/3lzundosettle",
		SubjectAPID:          pageID,
		CommunityDID:         gdGroupOneDID,
		Direction:            "up",
		CurrentActivityID:    likeID,
		DeliveredState:       store.DeliveredStateDelivered,
		RetractionActivityID: undoID,
	})
	require.NoError(t, err)

	like := groupActivity(likeID, ap.TypeLike, voterID, &ap.Object{ID: pageID})
	payload, err := json.Marshal(groupActivity(announceID, ap.TypeAnnounce, gdGroupOneActorID,
		groupActivity(undoID, ap.TypeUndo, voterID, like)))
	require.NoError(t, err)
	tx, err := s.h.conn.BeginTx(ctx, nil)
	require.NoError(t, err)
	require.NoError(t, s.h.enqueuer.EnqueueGroupAnnounce(ctx, tx, gdGroupOneDID, gdGroupOneActorID, voterDID,
		&TranslatedActivity{ActivityID: announceID, Kind: ap.TypeAnnounce, InnerKind: ap.TypeUndo, Payload: payload},
		[]string{inboxes[0]}))
	require.NoError(t, tx.Commit())
	s.peers.refuseOnly(announceID, http.StatusBadRequest)

	for round := 1; round <= 8; round++ {
		refuseRound(t, s, inboxes[1], "undo-settle", round)
		assert.Equal(t, specPending, s.state(t, announceID, inboxes[0]),
			"round %d: below 8 counted failures the refused Undo is retried, not poisoned", round)
	}
	s.assertCounted(t, announceID, inboxes[0], 7, "every failure after the first counted")
	refuseRound(t, s, inboxes[1], "undo-settle", 9)

	assert.Len(t, s.peers.statusesOf(announceID), 9, "the refused Undo is tried until its 9th failure")
	want := shedRow{state: string(store.DeliveryStatePoisoned), errorClass: store.DeliveryClass4xx}
	assert.Equal(t, want, s.h.shedRow(t, announceID, inboxes[0], want), "the 9th failure (8 counted) poisons it")
	s.assertCounted(t, announceID, inboxes[0], 8, "settled at MaxAttempts counted failures")
	_, err = votes.GetByATURI(ctx, voteATURI)
	assert.Truef(t, errors.IsNotFound(err), "the settle completes the retraction: the vote row is cleared, got %v", err)
	s.step(t, specRetryStep)
	assert.Len(t, s.peers.statusesOf(announceID), 9, "the settled Undo is not sent again")
}
