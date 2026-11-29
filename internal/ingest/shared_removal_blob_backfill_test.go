package ingest

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/blobstore"
	"tidepool/internal/blobwithhold"
	"tidepool/internal/materialize"
)

// BACK-FILLING BLOBS A SHARED COMMUNITY REMOVAL REFUSED.
//
// Before a community-removal withhold followed live references, a removal of
// one post refused the store of the same image CID for every other post of the
// author: the live post's record references the CID, but no bytes were stored
// under the author. POST /admin/media/backfill-shared-removal-blobs indexes
// every hosted repo's blob references (also in a dry run), selects the live
// posts that reference a CID with no stored bytes under the owner, covered only
// by community-removal rows of other subjects, and (not dry run) re-fetches
// each post's media so the bytes get stored. It never changes a record.
// scripts/count-shared-removal-blob-gaps.sql counts the same selection.
const sharedRemovalBlobBackfillPath = "/admin/media/backfill-shared-removal-blobs"

// sharedRemovalBlobGapsScript is the operator's count of the back-fill's
// candidates, run from internal/ingest.
var sharedRemovalBlobGapsScript = filepath.Join("..", "..", "scripts", "count-shared-removal-blob-gaps.sql")

// runSharedRemovalBlobBackfill posts body to the back-fill route; its first
// assertion is on the answer's status, then it decodes the report.
func runSharedRemovalBlobBackfill(t *testing.T, h *harness, body map[string]any) materialize.SharedRemovalBlobBackfillReport {
	t.Helper()
	response := h.adminRequest(http.MethodPost, sharedRemovalBlobBackfillPath, body)
	require.Equal(t, http.StatusOK, response.Code, "the back-fill answers its report: %s", response.Body.String())
	var report materialize.SharedRemovalBlobBackfillReport
	require.NoError(t, json.Unmarshal(response.Body.Bytes(), &report), response.Body.String())
	return report
}

// countSharedRemovalBlobGaps runs the operator's SQL script on the test
// database and returns its count.
func countSharedRemovalBlobGaps(t *testing.T, h *harness) int {
	t.Helper()
	script, err := os.ReadFile(sharedRemovalBlobGapsScript)
	require.NoError(t, err, "the operator's count script exists")
	var count int
	require.NoError(t, h.db.QueryRowContext(context.Background(), string(script)).Scan(&count),
		"the count script runs on the database and answers one count")
	return count
}

// recordCIDOf returns the CID of apID's current record.
func recordCIDOf(t *testing.T, h *harness, apID string) string {
	t.Helper()
	ctx := context.Background()
	mapping, err := h.objects.GetByAPID(ctx, apID)
	require.NoError(t, err)
	_, recordCID, err := h.manager.GetRecord(ctx, mapping.DID, mapping.Collection, mapping.RKey)
	require.NoError(t, err, "%s has its record", apID)
	return recordCID
}

// dropStoredBytes deletes the blobs row of (did, cidStr), as a store a removal
// withhold refused left it, and checks it is gone.
func dropStoredBytes(t *testing.T, h *harness, did, cidStr string) {
	t.Helper()
	_, err := h.db.ExecContext(context.Background(), `DELETE FROM blobs WHERE did = $1 AND cid = $2`, did, cidStr)
	require.NoError(t, err)
	assertBlobGone(t, h, did, cidStr, "fixture: no bytes were stored")
}

// dropBlobRefIndex deletes did's blob reference index, as for records
// committed before the index existed.
func dropBlobRefIndex(t *testing.T, h *harness, did string) {
	t.Helper()
	_, err := h.db.ExecContext(context.Background(), `DELETE FROM record_blob_refs WHERE did = $1`, did)
	require.NoError(t, err, "fixture: clear the blob reference index of %s", did)
}

// imagePostWithFailableOrigin is imagePost with one image (seed's bytes, as
// imagePost serves them) whose URL answers 503 once the returned switch is set.
func (w *upstreamBanWorld) imagePostWithFailableOrigin(community *remoteActor, slug, seed string) (postID string, originFails *atomic.Bool) {
	w.h.t.Helper()
	originFails = &atomic.Bool{}
	imagePath := "/rw-media/" + slug + "/" + seed + ".png"
	body := rwImageBytes(seed)
	w.h.mux.HandleFunc("GET "+imagePath, func(rw http.ResponseWriter, _ *http.Request) {
		if originFails.Load() {
			rw.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		rw.Header().Set("Content-Type", "image/png")
		_, _ = rw.Write(body)
	})
	page := w.rwPage(community, slug, "", []any{map[string]any{
		"type":      "Link",
		"href":      originOf(ubUserID) + imagePath,
		"mediaType": "image/png",
	}})
	w.h.serveObject("/post/"+slug, page)
	postID = page["id"].(string)
	w.announceBareID(community, "create/"+slug, postID)
	require.Len(w.h.t, recordBlobCIDs(w.h.t, w.h, postID), 1, "precondition: %s references its one image", postID)
	return postID, originFails
}

// TestTheSharedRemovalBlobBackfillStoresTheBytesOfLivePostsARemovalRefused.
//
// GIVEN U's removed postv2 A in C with images x, y, w and z, U's removed
// postv2 A2 in C with y (a removed post missing y's bytes, whose y another
// removal also withholds: not a candidate), and, with their bytes never stored
// and U's reference index not built:
//
//   - U's live post in D with x and y (two gaps, one post);
//   - U's live post in C with x (one gap);
//   - U's live post in D with w, which an operator also withholds;
//   - U's live post in D with z, whose bytes are stored;
//   - V's live post in D with x's bytes (V's own CID copy, which no removal
//     row of V covers);
//
// WHEN the back-fill runs as a dry run THEN it reports 2 affected posts and
// stores nothing, and the operator's SQL script counts 2; WHEN it runs for
// real THEN it reports 2 recovered, x and y are stored under U and served,
// neither record changed, and the counterexamples are untouched; a second dry
// run reports 0. A request without dry_run is refused.
func TestTheSharedRemovalBlobBackfillStoresTheBytesOfLivePostsARemovalRefused(t *testing.T) {
	world := newUpstreamBanWorld(t)
	h := world.h
	ctx := context.Background()
	otherUserDID := testDIDFor("OtherPoster", "lemmy.ml")

	removedID := world.imagePost(world.communityC, "srb-removed", "srb-x", "srb-y", "srb-w", "srb-z")
	removedTooID := world.imagePost(world.communityC, "srb-removed-too", "srb-y")
	twoGapsID := world.imagePost(world.communityD, "srb-two-gaps", "srb-x", "srb-y")
	oneGapID := world.imagePost(world.communityC, "srb-one-gap", "srb-x")
	operatorID := world.imagePost(world.communityD, "srb-operator", "srb-w")
	storedID := world.imagePost(world.communityD, "srb-stored", "srb-z")
	otherOwnerID := world.postWithImageSeed(ubOtherUserID, world.communityD, "srb-other-owner", ubBeforeBan, "removal-withhold:srb-x")

	cidX := recordBlobCIDs(t, h, oneGapID)[0]
	cidW := recordBlobCIDs(t, h, operatorID)[0]
	cidZ := recordBlobCIDs(t, h, storedID)[0]
	twoGapCIDs := recordBlobCIDs(t, h, twoGapsID)
	require.Len(t, twoGapCIDs, 2)
	require.Contains(t, twoGapCIDs, cidX, "precondition: the two-gap post references x")
	var cidY string
	for _, c := range twoGapCIDs {
		if c != cidX {
			cidY = c
		}
	}
	require.ElementsMatch(t, []string{cidX, cidY, cidW, cidZ}, recordBlobCIDs(t, h, removedID),
		"precondition: the removed post references x, y, w and z")
	require.Equal(t, []string{cidX}, recordBlobCIDs(t, h, otherOwnerID), "precondition: V's post carries x's bytes")

	require.Equal(t, []string{cidY}, recordBlobCIDs(t, h, removedTooID), "precondition: the second removed post references y")

	world.removeFromC("srb-removed", removedID)
	world.removeFromC("srb-removed-too", removedTooID)
	_, err := blobwithhold.NewStore(h.db, blobstore.NewPostgres(h.db)).Withhold(ctx, blobwithhold.OperatorRequest{
		CID:        cidW,
		ReasonCode: "operator-discretion",
		Actor:      "srb-operator",
	})
	require.NoError(t, err)

	dropStoredBytes(t, h, ubUserDID, cidX)
	dropStoredBytes(t, h, ubUserDID, cidY)
	dropStoredBytes(t, h, ubUserDID, cidW)
	dropStoredBytes(t, h, otherUserDID, cidX)
	assertBlobStored(t, h, ubUserDID, cidZ, "fixture: z's bytes are stored")
	dropBlobRefIndex(t, h, ubUserDID)

	twoGapsRecord := recordCIDOf(t, h, twoGapsID)
	oneGapRecord := recordCIDOf(t, h, oneGapID)

	dryRun := runSharedRemovalBlobBackfill(t, h, map[string]any{"dry_run": true})
	assert.True(t, dryRun.DryRun)
	assert.Equal(t, 2, dryRun.Affected, "the two live posts missing x or y, the two-gap post counted once")
	assert.Zero(t, dryRun.Recovered, "a dry run recovers nothing")
	for _, c := range []string{cidX, cidY} {
		assertBlobGone(t, h, ubUserDID, c, "a dry run stores no bytes")
	}
	assert.Equal(t, twoGapsRecord, recordCIDOf(t, h, twoGapsID), "a dry run changes no record")
	assert.Equal(t, oneGapRecord, recordCIDOf(t, h, oneGapID), "a dry run changes no record")

	assert.Equal(t, 2, countSharedRemovalBlobGaps(t, h), "the SQL script counts what the dry run reports")

	committed := runSharedRemovalBlobBackfill(t, h, map[string]any{"dry_run": false})
	assert.False(t, committed.DryRun)
	assert.Equal(t, 2, committed.Affected)
	assert.Equal(t, 2, committed.Recovered, "both affected posts got their bytes stored")
	assert.Zero(t, committed.Unrecovered)
	assert.Zero(t, committed.Gone)
	assert.Zero(t, committed.Failed)
	for _, c := range []string{cidX, cidY} {
		assertBlobStored(t, h, ubUserDID, c, "the back-fill stored the live posts' bytes")
		assertBlobServed(t, h, ubUserDID, c, "a live post references it")
	}
	assert.Equal(t, twoGapsRecord, recordCIDOf(t, h, twoGapsID), "the back-fill changes no record")
	assert.Equal(t, oneGapRecord, recordCIDOf(t, h, oneGapID), "the back-fill changes no record")

	assertBlobGone(t, h, ubUserDID, cidW, "an operator-withheld CID is not back-filled")
	assertBlobRefused(t, h, ubUserDID, cidW, "the operator withholds w")
	assertBlobGone(t, h, otherUserDID, cidX, "no removal of V covers V's copy of x")
	assertBlobStored(t, h, ubUserDID, cidZ, "z's bytes stay stored")
	assert.Equal(t, materialize.RemovalCodeModeratorDiscretion, removalCode(t, h, ubCommunityCDID, removedID),
		"the removal of A stands")
	assertOneRemovalWithhold(t, h, cidX, atURIOf(t, h, removedID), ubUserDID)

	second := runSharedRemovalBlobBackfill(t, h, map[string]any{"dry_run": true})
	assert.Zero(t, second.Affected, "nothing is left to back-fill")
	assert.Zero(t, countSharedRemovalBlobGaps(t, h), "the SQL script counts nothing left")

	for _, body := range []map[string]any{nil, {}} {
		response := h.adminRequest(http.MethodPost, sharedRemovalBlobBackfillPath, body)
		assert.Equal(t, http.StatusBadRequest, response.Code, "dry_run is required (body %v): %s", body, response.Body.String())
	}
}

// TestTheSharedRemovalBlobBackfillLeavesAPostWhoseImageOriginFailsACandidate.
//
// GIVEN U's removed postv2 A in C with image x and U's live post in D with x,
// x's bytes never stored and U's reference index not built; WHEN the back-fill
// runs for real while the live post's image URL answers 503 THEN it reports
// the post unrecovered (none recovered), the post's record still references x
// unchanged, no bytes are stored, and a later dry run still counts the post.
func TestTheSharedRemovalBlobBackfillLeavesAPostWhoseImageOriginFailsACandidate(t *testing.T) {
	world := newUpstreamBanWorld(t)
	h := world.h

	removedID := world.imagePost(world.communityC, "srb-503-removed", "srb-503-x")
	liveID, originFails := world.imagePostWithFailableOrigin(world.communityD, "srb-503-live", "srb-503-x")
	cidX := recordBlobCIDs(t, h, liveID)[0]
	require.Equal(t, []string{cidX}, recordBlobCIDs(t, h, removedID), "precondition: both posts reference x")

	world.removeFromC("srb-503-removed", removedID)
	dropStoredBytes(t, h, ubUserDID, cidX)
	dropBlobRefIndex(t, h, ubUserDID)
	liveRecordCID := recordCIDOf(t, h, liveID)

	dryRun := runSharedRemovalBlobBackfill(t, h, map[string]any{"dry_run": true})
	require.Equal(t, 1, dryRun.Affected, "precondition: the live post is a candidate")

	originFails.Store(true)
	committed := runSharedRemovalBlobBackfill(t, h, map[string]any{"dry_run": false})
	assert.Equal(t, 1, committed.Affected)
	assert.Equal(t, 1, committed.Unrecovered, "the image origin failed, so the bytes are still missing")
	assert.Zero(t, committed.Recovered)
	assert.Zero(t, committed.Failed)
	assert.Equal(t, []string{cidX}, recordBlobCIDs(t, h, liveID), "the live post still references x")
	assert.Equal(t, liveRecordCID, recordCIDOf(t, h, liveID), "the back-fill changes no record")
	assertBlobGone(t, h, ubUserDID, cidX, "the failed fetch stored nothing")

	later := runSharedRemovalBlobBackfill(t, h, map[string]any{"dry_run": true})
	assert.Equal(t, 1, later.Affected, "an unrecovered post stays a candidate")
}

// sharedRemovalGap bridges U's postv2 A in C and U's live postv2 B in D, each
// with seed's one image x; C removes A; x's bytes are then dropped under U and
// U's reference index cleared, so B is a back-fill candidate. It returns A's
// and B's ap ids and x's CID.
func (w *upstreamBanWorld) sharedRemovalGap(removedSlug, liveSlug, seed string) (removedID, liveID, cidX string) {
	w.h.t.Helper()
	removedID = w.imagePost(w.communityC, removedSlug, seed)
	liveID = w.imagePost(w.communityD, liveSlug, seed)
	cidX = recordBlobCIDs(w.h.t, w.h, liveID)[0]
	require.Equal(w.h.t, []string{cidX}, recordBlobCIDs(w.h.t, w.h, removedID), "precondition: both posts reference x")
	w.removeFromC(removedSlug, removedID)
	dropStoredBytes(w.h.t, w.h, ubUserDID, cidX)
	dropBlobRefIndex(w.h.t, w.h, ubUserDID)
	return removedID, liveID, cidX
}

// reserveImagePost makes U's origin answer slug's Page (in community) with
// one image per seed, served at paths unique to servedAs.
func (w *upstreamBanWorld) reserveImagePost(community *remoteActor, slug, servedAs string, seeds ...string) {
	w.h.t.Helper()
	w.h.serveObject("/post/"+slug, w.rwPage(community, slug, "", w.rwImageAttachments(servedAs, seeds...)))
}

// TestTheSharedRemovalBlobBackfillSkipsANonPostRecordWithTwoGaps.
//
// GIVEN U's removed postv2 A in C with images x and y, U's live post in D with
// x and y whose ap_objects mapping is soft-deleted while its record stays in
// U's repo (a record the back-fill skips, with two gaps), and U's live post in
// D with x, all bytes never stored and U's reference index not built; WHEN
// the back-fill runs as a dry run and then for real THEN each answers its
// report: 1 affected (the skipped record is not counted), and the real run
// recovers it.
func TestTheSharedRemovalBlobBackfillSkipsANonPostRecordWithTwoGaps(t *testing.T) {
	world := newUpstreamBanWorld(t)
	h := world.h
	ctx := context.Background()

	removedID := world.imagePost(world.communityC, "srb-skip-removed", "srb-skip-x", "srb-skip-y")
	skippedID := world.imagePost(world.communityD, "srb-skip-skipped", "srb-skip-x", "srb-skip-y")
	liveID := world.imagePost(world.communityD, "srb-skip-live", "srb-skip-x")
	cidX := recordBlobCIDs(t, h, liveID)[0]
	gapCIDs := recordBlobCIDs(t, h, skippedID)
	require.Equal(t, gapCIDs, recordBlobCIDs(t, h, removedID), "precondition: A and the skipped post reference x and y")

	world.removeFromC("srb-skip-removed", removedID)
	for _, c := range gapCIDs {
		dropStoredBytes(t, h, ubUserDID, c)
	}
	_, err := h.db.ExecContext(ctx, `UPDATE ap_objects SET deleted_at = now() WHERE ap_id = $1`, skippedID)
	require.NoError(t, err, "fixture: soft-delete the skipped post's mapping")
	recordCIDOf(t, h, skippedID) // its record is still in U's repo
	dropBlobRefIndex(t, h, ubUserDID)

	dryRun := runSharedRemovalBlobBackfill(t, h, map[string]any{"dry_run": true})
	assert.Equal(t, 1, dryRun.Affected, "only the live post is counted; the skipped record is not")
	assert.Equal(t, 1, countSharedRemovalBlobGaps(t, h), "the SQL script counts what the dry run reports")

	committed := runSharedRemovalBlobBackfill(t, h, map[string]any{"dry_run": false})
	assert.Equal(t, 1, committed.Affected)
	assert.Equal(t, 1, committed.Recovered)
	assert.Zero(t, committed.Failed)
	assertBlobStored(t, h, ubUserDID, cidX, "the live post's bytes are back-filled")
}

// TestTheSharedRemovalBlobBackfillStoresOnlyThePostsMissingBlobs.
//
// GIVEN U's removed postv2 A in C with x and U's live post B in D with x, x's
// bytes never stored and U's reference index not built, and B's Page now
// carrying an additional image e that B's record does not reference and no
// withhold names; WHEN the back-fill runs for real THEN x's bytes are stored
// under U (B recovered) and e's bytes are not.
func TestTheSharedRemovalBlobBackfillStoresOnlyThePostsMissingBlobs(t *testing.T) {
	world := newUpstreamBanWorld(t)
	h := world.h

	_, liveID, cidX := world.sharedRemovalGap("srb-extra-removed", "srb-extra-live", "srb-extra-x")
	liveRecordCID := recordCIDOf(t, h, liveID)
	world.reserveImagePost(world.communityD, "srb-extra-live", "srb-extra-live-refetch", "srb-extra-x", "srb-extra-e")

	committed := runSharedRemovalBlobBackfill(t, h, map[string]any{"dry_run": false})
	assert.Equal(t, 1, committed.Affected)
	assert.Equal(t, 1, committed.Recovered, "x is stored")
	assertBlobStored(t, h, ubUserDID, cidX, "the back-fill stores the missing x")
	assert.Empty(t, storedCIDsOfBytes(t, h, ubUserDID, rwImageBytes("srb-extra-e")),
		"the back-fill stores no image the post's record does not reference")
	assert.Equal(t, liveRecordCID, recordCIDOf(t, h, liveID), "the back-fill changes no record")
}

// TestTheSharedRemovalBlobBackfillDoesNotStoreAnImageOnlyARemovedPostReferences.
//
// GIVEN U's removed postv2 A in C with x, U's live post B in D with x, and U's
// removed postv2 A2 in C with y, the bytes of x and y never stored and U's
// reference index not built; and B's Page now carrying y in place of x (B's
// record still references x); WHEN the back-fill runs for real THEN y's bytes
// are not stored under U (only removed A2 references y; B's record does not)
// and getBlob refuses y, x stays missing, and B is reported unrecovered.
func TestTheSharedRemovalBlobBackfillDoesNotStoreAnImageOnlyARemovedPostReferences(t *testing.T) {
	world := newUpstreamBanWorld(t)
	h := world.h

	otherRemovedID := world.imagePost(world.communityC, "srb-swap-removed-too", "srb-swap-y")
	cidY := recordBlobCIDs(t, h, otherRemovedID)[0]
	world.removeFromC("srb-swap-removed-too", otherRemovedID)
	dropStoredBytes(t, h, ubUserDID, cidY)

	_, liveID, cidX := world.sharedRemovalGap("srb-swap-removed", "srb-swap-live", "srb-swap-x")
	world.reserveImagePost(world.communityD, "srb-swap-live", "srb-swap-live-refetch", "srb-swap-y")

	committed := runSharedRemovalBlobBackfill(t, h, map[string]any{"dry_run": false})
	assert.Equal(t, 1, committed.Affected)
	assert.Equal(t, 1, committed.Unrecovered, "x is still missing")
	assert.Zero(t, committed.Recovered)
	assertBlobGone(t, h, ubUserDID, cidY, "no live record references y")
	assertBlobRefused(t, h, ubUserDID, cidY, "only removed A2 references y")
	assertBlobGone(t, h, ubUserDID, cidX, "the Page no longer carries x")
	assert.Equal(t, []string{cidX}, recordBlobCIDs(t, h, liveID), "B's record still references x")
}

// TestTheSharedRemovalBlobBackfillGoesOnPastARepoItCannotIndex.
//
// GIVEN U's removed postv2 A in C with x and U's live post in D with x, x's
// bytes never stored and U's reference index not built, and V's repo missing
// one of its record blocks (so its records cannot be listed); WHEN the
// back-fill runs as a dry run THEN it answers its report: 1 affected, and
// index_failed 1.
func TestTheSharedRemovalBlobBackfillGoesOnPastARepoItCannotIndex(t *testing.T) {
	world := newUpstreamBanWorld(t)
	h := world.h
	otherUserDID := testDIDFor("OtherPoster", "lemmy.ml")

	otherPostID := world.postBy(ubOtherUserID, world.communityD, "srb-unindexable", ubBeforeBan, false)
	otherRecordCID := recordCIDOf(t, h, otherPostID)
	world.sharedRemovalGap("srb-unindexable-removed", "srb-unindexable-live", "srb-unindexable-x")
	_, err := h.db.ExecContext(context.Background(), `DELETE FROM blocks WHERE did = $1 AND cid = $2`, otherUserDID, otherRecordCID)
	require.NoError(t, err, "fixture: drop one record block of V's repo")

	response := h.adminRequest(http.MethodPost, sharedRemovalBlobBackfillPath, map[string]any{"dry_run": true})
	require.Equal(t, http.StatusOK, response.Code, "one unindexable repo does not stop the run: %s", response.Body.String())
	var report map[string]any
	require.NoError(t, json.Unmarshal(response.Body.Bytes(), &report), response.Body.String())
	assert.Equal(t, float64(1), report["affected"], "U's live post is still counted")
	assert.Equal(t, float64(1), report["index_failed"], "V's repo is reported as not indexed")
}

// TestTheSharedRemovalBlobBackfillReportsAPostWhoseObjectIsGone.
//
// GIVEN U's removed postv2 A in C with x and U's live post B in D with x, x's
// bytes never stored and U's reference index not built; WHEN the back-fill
// runs for real while B's Page answers 410 or 404 THEN it reports B gone (none
// recovered, unrecovered or failed) and B's record is unchanged.
func TestTheSharedRemovalBlobBackfillReportsAPostWhoseObjectIsGone(t *testing.T) {
	for _, status := range []int{http.StatusGone, http.StatusNotFound} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			world := newUpstreamBanWorld(t)
			h := world.h

			_, liveID, cidX := world.sharedRemovalGap("srb-gone-removed", "srb-gone-live", "srb-gone-x")
			liveRecordCID := recordCIDOf(t, h, liveID)
			h.serveStatus("/post/srb-gone-live", status)

			committed := runSharedRemovalBlobBackfill(t, h, map[string]any{"dry_run": false})
			assert.Equal(t, 1, committed.Affected)
			assert.Equal(t, 1, committed.Gone, "the origin answers %d", status)
			assert.Zero(t, committed.Recovered)
			assert.Zero(t, committed.Unrecovered)
			assert.Zero(t, committed.Failed)
			assert.Equal(t, liveRecordCID, recordCIDOf(t, h, liveID), "the back-fill changes no record")
			assertBlobGone(t, h, ubUserDID, cidX, "nothing was fetched")
		})
	}
}
