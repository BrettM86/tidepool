package ingest

import (
	"context"
	"database/sql"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/store"
	"tidepool/internal/testutil"
	"tidepool/internal/votes"
)

// A native post in the hosted Group of newGroupFollowWorld, announced to
// peers: its at-uri, the object id peers know it by, and its record CID.
const (
	directPostAuthorDID = "did:plc:gfollowauthor0000000000001"
	directPostRKey      = "3mdirectvote1"
	directPostATURI     = "at://" + directPostAuthorDID + "/social.coves.community.postv2/" + directPostRKey
	directPostObjectID  = "https://coves.test/ap/object/" + directPostAuthorDID + "/social.coves.community.postv2/" + directPostRKey
	directPostCID       = "bafyreigh2akiscaildcqabsyg3dfr6chu3fgpregiymsck7e7aqa4s52zy"

	directDaveID        = "https://lemmy.test/u/dave"
	directBobLikeID     = "https://lemmy.test/activities/like/0d1e0000-0000-4000-8000-0000000000b1"
	directDaveDislikeID = "https://lemmy.test/activities/dislike/0d1e0000-0000-4000-8000-0000000000d1"
)

// seedAnnouncedPost records, through the production announce state store, a
// native post of the Group's that peers were sent (state announced).
func (w *groupFollowWorld) seedAnnouncedPost(t *testing.T, groupDID, atURI, rkey, cid string) {
	t.Helper()
	w.seedPostState(t, groupDID, atURI, rkey, cid, "announced")
}

// seedPostState records, through the production announce state store, a
// native post of the Group's that peers were sent, now in state.
func (w *groupFollowWorld) seedPostState(t *testing.T, groupDID, atURI, rkey, cid, state string) {
	t.Helper()
	ctx := context.Background()
	announcedAt := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	tx, err := w.h.db.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	require.NoError(t, store.NewAnnounceStates(w.h.db).UpsertTx(ctx, tx, store.AnnounceState{
		GroupDID:         groupDID,
		SubjectURI:       atURI,
		SubjectKind:      store.AnnounceSubjectPost,
		AuthorDID:        directPostAuthorDID,
		AcceptanceRKey:   rkey,
		State:            state,
		LastAnnouncedCID: cid,
		AcceptedCID:      cid,
		RecordCID:        cid,
		AnnounceSeq:      1,
		AnnouncedAt:      &announcedAt,
	}))
	require.NoError(t, tx.Commit())
}

// lemmy019Vote is a Like or Dislike as Lemmy 0.19 sends it: addressed to the
// community by audience alone.
func lemmy019Vote(id, typ, actor, object, community string) map[string]any {
	return map[string]any{
		"id":       id,
		"type":     typ,
		"actor":    actor,
		"object":   object,
		"audience": community,
	}
}

// voteAggregateView is one entry of getVoteAggregates' answer.
type voteAggregateView struct {
	URI       string `json:"uri"`
	Upvotes   int    `json:"upvotes"`
	Downvotes int    `json:"downvotes"`
}

// getVoteAggregates asks the production side channel for atURI's totals;
// found is false when the answer has no entry for it.
func getVoteAggregates(t *testing.T, db *sql.DB, atURI string) (view voteAggregateView, found bool) {
	t.Helper()
	xrpc, err := votes.NewXRPC(votes.XRPCOptions{DB: db, RatePerSecond: 1000, RateBurst: 1000})
	require.NoError(t, err)
	router := chi.NewRouter()
	xrpc.Routes(router)
	req := httptest.NewRequest(http.MethodGet,
		"https://bridge.test/xrpc/"+votes.NSIDGetVoteAggregates+"?uris="+url.QueryEscape(atURI), nil)
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var body struct {
		Aggregates []voteAggregateView `json:"aggregates"`
	}
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body))
	for _, entry := range body.Aggregates {
		if entry.URI == atURI {
			return entry, true
		}
	}
	return voteAggregateView{}, false
}

// bridgedActorRows counts bridged_actors rows for an AP actor id.
func bridgedActorRows(t *testing.T, db *sql.DB, actorID string) int {
	t.Helper()
	var n int
	require.NoError(t, db.QueryRow(
		`SELECT count(*) FROM bridged_actors WHERE ap_actor_id = $1`, actorID).Scan(&n))
	return n
}

// B3 (acceptance): a Lemmy user with no Tidepool repo likes a native post of
// a federating hosted Group by delivering the Like straight to the Coves
// inbox. The vote counts on the post's at-uri, verified by its signature:
// no mint, no bridged actor, no fetch of the vote.
func TestDirectVotesOnHostedGroupPostCount(t *testing.T) {
	w := newGroupFollowWorld(t, true)
	h := w.h
	testutil.TruncateIfExists(t, h.db, "group_announce_states")
	w.seedAnnouncedPost(t, groupFollowDID, directPostATURI, directPostRKey, directPostCID)
	withRealAggregator(t, h)
	bob := lemmyTestUser(h, groupFollowBobID, "bob")
	dave := lemmyTestUser(h, directDaveID, "dave")
	mintsBefore := h.minter.mintCount()
	bobLike := lemmy019Vote(directBobLikeID, "Like", groupFollowBobID, directPostObjectID, groupFollowActorID)
	daveDislike := lemmy019Vote(directDaveDislikeID, "Dislike", directDaveID, directPostObjectID, groupFollowActorID)
	// Served at their ids so any origin fetch would be counted.
	h.serveObjectIRI(directBobLikeID, bobLike)
	h.serveObjectIRI(directDaveDislikeID, daveDislike)

	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob, bobLike))
	h.drain()

	view, found := getVoteAggregates(t, h.db, directPostATURI)
	require.True(t, found, "getVoteAggregates answers the post's at-uri after bob's Like")
	assert.Equal(t, voteAggregateView{URI: directPostATURI, Upvotes: 1, Downvotes: 0}, view)

	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(dave, daveDislike))
	h.drain()

	view, found = getVoteAggregates(t, h.db, directPostATURI)
	require.True(t, found, "getVoteAggregates answers the post's at-uri after dave's Dislike")
	assert.Equal(t, voteAggregateView{URI: directPostATURI, Upvotes: 1, Downvotes: 1}, view)

	assert.Equal(t, mintsBefore, h.minter.mintCount(), "no identity is minted for a direct voter")
	assert.Equal(t, 0, bridgedActorRows(t, h.db, groupFollowBobID), "bob is not bridged")
	assert.Equal(t, 0, bridgedActorRows(t, h.db, directDaveID), "dave is not bridged")
	assert.Equal(t, 0, h.hitCountIRI(directBobLikeID), "bob's Like is not fetched")
	assert.Equal(t, 0, h.hitCountIRI(directDaveDislikeID), "dave's Dislike is not fetched")

	var originCheck sql.NullString
	var originCheckedAt sql.NullTime
	require.NoError(t, h.db.QueryRow(`
		SELECT origin_check, origin_checked_at FROM vote_events WHERE activity_id = $1`,
		directBobLikeID).Scan(&originCheck, &originCheckedAt), "bob's vote_events row")
	assert.Equal(t, sql.NullString{String: "verified", Valid: true}, originCheck)
	assert.True(t, originCheckedAt.Valid, "origin_checked_at is set")
}
