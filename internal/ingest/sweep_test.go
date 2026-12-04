package ingest

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/errors"
	"tidepool/internal/materialize"
	"tidepool/internal/store"
)

// sweepResponse mirrors handleSweepDeleted's JSON body.
type sweepResponse struct {
	Requested int                 `json:"requested"`
	Swept     int                 `json:"swept"`
	Deleted   int                 `json:"deleted"`
	Failed    int                 `json:"failed"`
	Truncated bool                `json:"truncated"`
	Result    []DeleteSweepResult `json:"result"`
}

func (h *harness) sweep(apIDs ...string) sweepResponse {
	h.t.Helper()
	rec := h.adminRequest(http.MethodPost, "/admin/objects/sweep-deleted",
		map[string]any{"ap_ids": apIDs})
	require.Equal(h.t, http.StatusOK, rec.Code)
	var out sweepResponse
	require.NoError(h.t, json.Unmarshal(rec.Body.Bytes(), &out))
	require.Len(h.t, out.Result, len(apIDs))
	// A completed pass must account for every id it was handed; only a
	// mid-batch client disconnect may report fewer.
	require.Equal(h.t, len(apIDs), out.Requested)
	require.Equal(h.t, len(apIDs), out.Swept)
	require.False(h.t, out.Truncated)
	return out
}

// assertUntouched: the mapping is still live and no create-after-delete
// marker was recorded — what every non-tombstone sweep outcome must leave.
func (h *harness) assertUntouched(apID string) {
	h.t.Helper()
	ctx := context.Background()
	mapping, err := h.objects.GetByAPID(ctx, apID)
	require.NoError(h.t, err)
	assert.False(h.t, mapping.IsDeleted(), "the mapping must still be live")
	tombstoned, err := h.tombstones.ExistsFor(ctx, apID, "")
	require.NoError(h.t, err)
	assert.False(h.t, tombstoned, "no tombstone marker may be recorded")
}

// TestSweepDeletedAppliesOriginTombstone: the missed-delete cleanup path. A
// live object is a no-op; once the origin serves a Tombstone the sweep
// applies the delete (record gone, mapping soft-deleted, marker recorded);
// re-running is idempotent.
func TestSweepDeletedAppliesOriginTombstone(t *testing.T) {
	h := newHarness(t)
	group := h.subscribeTechnology()
	h.serveLemmyWorldContent()
	ctx := context.Background()

	require.Equal(t, http.StatusAccepted,
		h.deliver(group, loadFixture(t, "announce_create_page_lemmy_world.json")))
	h.drain()
	mapping, err := h.objects.GetByAPID(ctx, pageID)
	require.NoError(t, err)
	require.False(t, mapping.IsDeleted())

	// Origin still serves the object: nothing may change.
	out := h.sweep(pageID)
	assert.Equal(t, OutcomeStillLive, out.Result[0].Outcome)
	assert.Zero(t, out.Deleted)
	mapping, err = h.objects.GetByAPID(ctx, pageID)
	require.NoError(t, err)
	assert.False(t, mapping.IsDeleted(), "a live object must never be swept")

	// The origin now serves Lemmy's deleted-object shape.
	h.serveObject(urlPath(t, pageID), map[string]any{"id": pageID, "type": "Tombstone"})
	out = h.sweep(pageID)
	assert.Equal(t, OutcomeDeleted, out.Result[0].Outcome)
	assert.Equal(t, 1, out.Deleted)

	mapping, err = h.objects.GetByAPID(ctx, pageID)
	require.NoError(t, err)
	assert.True(t, mapping.IsDeleted(), "the mapping must be soft-deleted")
	_, _, err = h.manager.GetRecord(ctx, mapping.DID, mapping.Collection, mapping.RKey)
	assert.Error(t, err, "the record must be deleted from the repo")
	tombstoned, err := h.tombstones.ExistsFor(ctx, pageID, "")
	require.NoError(t, err)
	assert.True(t, tombstoned, "the create-after-delete marker must be recorded")

	out = h.sweep(pageID)
	assert.Equal(t, OutcomeAlreadyDeleted, out.Result[0].Outcome)
	assert.Zero(t, out.Deleted)
}

// TestSweepDeletedLeavesUnavailableObjectAlone is THE safety rule: a 404 is
// not a delete. ap.Client maps 401/403 to the same not-found error, so a
// secure-mode instance hiding an object we may not fetch is indistinguishable
// from a missing one — neither may cost the user their bridged record.
func TestSweepDeletedLeavesUnavailableObjectAlone(t *testing.T) {
	h := newHarness(t)
	group := h.subscribeTechnology()
	h.serveLemmyWorldContent()

	// Nothing is registered for this post's path, so the fixture mux 404s it.
	postID := h.bridgePost(group, "unavailable-404")

	out := h.sweep(postID)
	assert.Equal(t, OutcomeUnavailable, out.Result[0].Outcome)
	assert.Zero(t, out.Deleted)
	assert.Zero(t, out.Failed)
	h.assertUntouched(postID)
}

// TestSweepDeletedReportsFetchError: an origin that answers 5xx has told us
// nothing, so the id is reported failed and left alone — an outage must
// never read as a delete.
func TestSweepDeletedReportsFetchError(t *testing.T) {
	h := newHarness(t)
	group := h.subscribeTechnology()
	h.serveLemmyWorldContent()

	const slug = "origin-outage"
	h.mux.HandleFunc("GET /post/"+slug, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	})
	postID := h.bridgePost(group, slug)

	out := h.sweep(postID)
	assert.Equal(t, OutcomeError, out.Result[0].Outcome)
	assert.NotEmpty(t, out.Result[0].Error, "a failed id must carry its reason")
	assert.Equal(t, 1, out.Failed)
	assert.Zero(t, out.Deleted)
	h.assertUntouched(postID)
}

// TestSweepDeletedRejectsCrossAuthorityRedirect: the sweep's fetch IS its
// authorization to delete, so a redirect off the object's own origin (an
// open-redirect bug, a compromised origin) to a host serving a tombstone
// must fail the fetch instead of deleting the record.
func TestSweepDeletedRejectsCrossAuthorityRedirect(t *testing.T) {
	h := newHarness(t)
	group := h.subscribeTechnology()
	h.serveLemmyWorldContent()

	const slug = "redirect-hijack"
	h.mux.HandleFunc("GET /post/"+slug, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Location", "https://evil.example/post/attacker-tombstone")
		w.WriteHeader(http.StatusFound)
	})
	// The attacker host happily serves the tombstone the sweep is looking for.
	h.mux.HandleFunc("GET /post/attacker-tombstone", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusGone)
	})
	postID := h.bridgePost(group, slug)

	out := h.sweep(postID)
	assert.Equal(t, OutcomeError, out.Result[0].Outcome)
	assert.Contains(t, out.Result[0].Error, "authority",
		"the refusal must name the authority hop, not some later failure")
	assert.Zero(t, out.Deleted)
	h.assertUntouched(postID)
}

// TestSweepDeletedRefusals: ids the sweep must never touch — actor profiles
// (the Delete(Actor) scrub is deliberate, never swept) and unmapped ids —
// plus the request-shape refusals (empty list, oversized batch).
func TestSweepDeletedRefusals(t *testing.T) {
	h := newHarness(t)
	group := h.subscribeTechnology()
	h.serveLemmyWorldContent()

	require.Equal(t, http.StatusAccepted,
		h.deliver(group, loadFixture(t, "announce_create_page_lemmy_world.json")))
	h.drain()

	out := h.sweep(personID, "https://lemmy.world/post/999999")
	assert.Equal(t, OutcomeActorSkipped, out.Result[0].Outcome)
	assert.Equal(t, OutcomeUnknown, out.Result[1].Outcome)
	assert.Zero(t, out.Deleted)
	assert.Equal(t, 2, out.Requested)
	assert.Equal(t, 2, out.Swept)
	assert.False(t, out.Truncated, "a batch that ran to completion is not truncated")

	rec := h.adminRequest(http.MethodPost, "/admin/objects/sweep-deleted", map[string]any{})
	assert.Equal(t, http.StatusBadRequest, rec.Code, "an empty id list is a request error")

	oversized := make([]string, maxSweepBatch+1)
	for i := range oversized {
		oversized[i] = fmt.Sprintf("https://lemmy.world/post/%d", i)
	}
	rec = h.adminRequest(http.MethodPost, "/admin/objects/sweep-deleted",
		map[string]any{"ap_ids": oversized})
	assert.Equal(t, http.StatusBadRequest, rec.Code, "the batch cap is a request error")
	assert.Contains(t, rec.Body.String(), "chunk", "the refusal must tell the operator what to do")
}

// TestSweepDeletedAppliesTombstoneToNativeMapping: a bridge-origin mapping
// (the outbound enqueuer's shape) names a native Coves author's DID, which
// has no bridged_actors row and so no signing key. An origin-confirmed
// tombstone must still soft-delete the mapping — there is no bridge-hosted
// record to delete — rather than fail on the missing actor on every retry.
func TestSweepDeletedAppliesTombstoneToNativeMapping(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()

	const nativeDID = "did:plc:sweepnativeauthor"
	const rkey = "3sweepnative"
	apID := "https://coves.test/ap/object/" + nativeDID + "/" + materialize.CollectionComment + "/" + rkey
	_, err := h.objects.PutMapping(ctx, store.APObjectMapping{
		APID:           apID,
		APType:         "Note",
		OriginInstance: "coves.test",
		Origin:         store.OriginBridge,
		DID:            nativeDID,
		AuthorDID:      nativeDID,
		CommunityDID:   "did:plc:sweepnativecommunity",
		Collection:     materialize.CollectionComment,
		RKey:           rkey,
		CID:            "bafyreievgu2ty7qbiaaom5zhmkznsnajuzideek3lo7e65dwqlrvrxnmo4",
	})
	require.NoError(t, err)
	_, err = h.actors.GetByDID(ctx, nativeDID)
	require.True(t, errors.IsNotFound(err), "precondition: the native author has no bridged actor")

	h.serveObject(urlPath(t, apID), map[string]any{"id": apID, "type": "Tombstone"})
	out := h.sweep(apID)
	assert.Equal(t, OutcomeDeleted, out.Result[0].Outcome, "error: %s", out.Result[0].Error)
	assert.Zero(t, out.Failed)

	mapping, err := h.objects.GetByAPID(ctx, apID)
	require.NoError(t, err)
	assert.True(t, mapping.IsDeleted(), "the mapping must be soft-deleted")
}

// TestSweepDeletedKeepsAModeratorRemovedBridgedComment: Lemmy serves a
// moderator-removed comment as 410, the same answer it gives for an author's
// delete. A standing community removal record means the 410 is the
// moderators' removal, not the origin's delete: the sweep must leave the
// comment, its mapping, and the removal record alone so a later moderator
// restore can bring the comment back. Without a standing removal, a 410 is
// still an origin delete and the sweep applies it.
func TestSweepDeletedKeepsAModeratorRemovedBridgedComment(t *testing.T) {
	cases := []struct {
		name             string
		moderatorRemoved bool
		wantOutcome      SweepOutcome
		wantDeleted      int
	}{
		{name: "removed by a moderator", moderatorRemoved: true,
			wantOutcome: "removed-by-moderator", wantDeleted: 0},
		{name: "no standing removal", moderatorRemoved: false,
			wantOutcome: "deleted", wantDeleted: 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			ctx := context.Background()
			c := seedBridgedComment(t, h)

			const deleteActivity = "https://lemmy.world/activities/announce/delete/bc-sweep"
			reason := ptr("rule 3: no personal attacks")
			if tc.moderatorRemoved {
				h.announceDeleteBy(c.group, deleteActivity, bcCommentID, modActorID, reason)
				assertBridgedCommentRemovalRecord(t, h, c, c.cid, reason)
			}

			// --- The origin answers 410 for the comment; the operator sweeps it.
			h.serveGone(bcCommentPath)
			out := h.sweep(bcCommentID)
			assert.Equal(t, tc.wantOutcome, out.Result[0].Outcome, "error: %s", out.Result[0].Error)
			assert.Equal(t, tc.wantDeleted, out.Deleted)
			assert.Zero(t, out.Failed)

			if !tc.moderatorRemoved {
				mapping, err := h.objects.GetByAPID(ctx, bcCommentID)
				require.NoError(t, err)
				assert.True(t, mapping.IsDeleted(), "an origin delete soft-deletes the mapping")
				_, _, err = h.manager.GetRecord(ctx, c.mapping.DID, c.mapping.Collection, c.mapping.RKey)
				assert.Error(t, err, "an origin delete removes the comment record")
				return
			}

			assertCommentStillLive(t, h, c, c.cid)
			h.assertUntouched(bcCommentID)
			assertBridgedCommentRemovalRecord(t, h, c, c.cid, reason)

			// --- The moderators restore it; the origin serves the comment again.
			h.serveObject(bcCommentPath, note(bcCommentID, bcCommenterID, pageID, bcCommentBody, bcPublished))
			h.announceUndoDelete(c.group, "https://lemmy.world/activities/announce/undo/bc-sweep",
				deleteActivity+"/delete", bcCommentID, reason)

			_, _, err := h.manager.GetRecord(ctx,
				c.communityDID, materialize.CollectionRemoval, testDigestRKey(c.atURI))
			assert.True(t, errors.IsNotFound(err),
				"the restore deletes the removal record (err=%v)", err)
			assertCommentStillLive(t, h, c, c.cid)
		})
	}
}

// TestSweepDeletedResolvesARemovedCommentUnderADeletedThreadRoot: a comment
// whose mapping records no community, under a postv2 thread root whose record
// is gone, binds to no community through CommunityDIDOf. The sweep must fall
// back to the deleted root mapping's community, as a community ban does, and
// find the standing removal there. When even that cannot determine the
// community, a 410 may still be the moderators' removal, so the sweep fails
// closed: an error outcome, nothing mutated.
func TestSweepDeletedResolvesARemovedCommentUnderADeletedThreadRoot(t *testing.T) {
	cases := []struct {
		name            string
		rootKeepsBinder bool
		wantOutcome     SweepOutcome
		wantFailed      int
	}{
		{name: "deleted root keeps its community", rootKeepsBinder: true,
			wantOutcome: "removed-by-moderator", wantFailed: 0},
		{name: "community undetermined", rootKeepsBinder: false,
			wantOutcome: "error", wantFailed: 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			ctx := context.Background()
			c := seedBridgedComment(t, h)

			reason := ptr("rule 3: no personal attacks")
			h.announceDeleteBy(c.group, "https://lemmy.world/activities/announce/delete/bc-sweep-root",
				bcCommentID, modActorID, reason)
			assertBridgedCommentRemovalRecord(t, h, c, c.cid, reason)

			// The thread root's record goes; its mapping keeps its community
			// binding. The comment's mapping records none (a pre-016 row).
			require.NoError(t, h.mat.HandleDeleteRecord(ctx, pageID))
			root, err := h.objects.GetByAPID(ctx, pageID)
			require.NoError(t, err)
			require.True(t, root.IsDeleted(), "precondition: the thread root is deleted")
			_, err = h.db.ExecContext(ctx,
				`UPDATE ap_objects SET community_did = NULL WHERE ap_id = $1`, bcCommentID)
			require.NoError(t, err)
			if !tc.rootKeepsBinder {
				_, err = h.db.ExecContext(ctx,
					`UPDATE ap_objects SET community_did = NULL WHERE ap_id = $1`, pageID)
				require.NoError(t, err)
			}
			mapping, err := h.objects.GetByAPID(ctx, bcCommentID)
			require.NoError(t, err)
			community, err := materialize.CommunityDIDOf(ctx, h.manager, mapping)
			require.NoError(t, err)
			require.Empty(t, community, "precondition: CommunityDIDOf cannot determine the community")

			h.serveGone(bcCommentPath)
			out := h.sweep(bcCommentID)
			assert.Equal(t, tc.wantOutcome, out.Result[0].Outcome, "error: %s", out.Result[0].Error)
			assert.Zero(t, out.Deleted)
			assert.Equal(t, tc.wantFailed, out.Failed)
			assertCommentStillLive(t, h, c, c.cid)
			h.assertUntouched(bcCommentID)
			assertBridgedCommentRemovalRecord(t, h, c, c.cid, reason)
		})
	}
}

// TestSweepDeletedKeepsACommentWhoseRemovalIsLiftedDuringTheFetch: the origin's
// 410 is fetched while a removal stands, and the moderators restore the comment
// before the sweep reads the removal again. The 410 answered for the removed
// comment, so it is still the removal and not an author delete: the comment is
// left alone rather than hard-deleted on a stale answer.
func TestSweepDeletedKeepsACommentWhoseRemovalIsLiftedDuringTheFetch(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	c := seedBridgedComment(t, h)

	reason := ptr("rule 3: no personal attacks")
	h.announceDeleteBy(c.group, "https://lemmy.world/activities/announce/delete/bc-sweep-race",
		bcCommentID, modActorID, reason)
	assertBridgedCommentRemovalRecord(t, h, c, c.cid, reason)

	h.serveGone(bcCommentPath)
	restored := false
	h.mu.Lock()
	h.onFetch[bcCommentPath] = func() {
		if restored {
			return
		}
		restored = true
		lifted, err := h.mat.RestoreBridgedComment(ctx, c.mapping)
		assert.NoError(t, err)
		assert.True(t, lifted, "the restore lifts the standing removal")
	}
	h.mu.Unlock()
	t.Cleanup(func() {
		h.mu.Lock()
		delete(h.onFetch, bcCommentPath)
		h.mu.Unlock()
	})

	out := h.sweep(bcCommentID)
	require.True(t, restored, "precondition: the restore ran during the fetch")
	assert.Equal(t, OutcomeRemovedByModerator, out.Result[0].Outcome, "error: %s", out.Result[0].Error)
	assert.Zero(t, out.Deleted)
	assertCommentStillLive(t, h, c, c.cid)
	h.assertUntouched(bcCommentID)
}

// TestSweepDeletedAppliesTombstoneToARemovedNativeComment: a Lemmy moderator's
// removal of a native comment also stands as a removal record, but the origin
// the sweep fetches for a native comment is Tidepool's own serving, which
// answers 410 only for an author delete, a purge or a takedown. Its tombstone
// is never the removal, so the delete is applied.
func TestSweepDeletedAppliesTombstoneToARemovedNativeComment(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	world := newModerationWorld(t, h)
	seedNativeComment(t, world)

	commentATURI, commentAPID := mtDirectReply.atURI(), mtDirectReply.apID()
	reason := "rule 3: no personal attacks"
	h.announceDeleteWithSummary(world.groupA,
		"https://lemmy.world/activities/announce/delete/sweep-native", commentAPID, &reason)
	_, _, err := h.manager.GetRecord(ctx,
		world.communityADID, materialize.CollectionRemoval, testDigestRKey(commentATURI))
	require.NoError(t, err, "precondition: the removal record stands")

	h.serveObject(urlPath(t, commentAPID), map[string]any{"id": commentAPID, "type": "Tombstone"})
	out := h.sweep(commentAPID)
	assert.Equal(t, OutcomeDeleted, out.Result[0].Outcome, "error: %s", out.Result[0].Error)
	assert.Zero(t, out.Failed)

	mapping, err := h.objects.GetByAPID(ctx, commentAPID)
	require.NoError(t, err)
	assert.True(t, mapping.IsDeleted(), "the native comment's mapping is soft-deleted")
}
