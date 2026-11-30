//go:build e2e

package e2e

import (
	"context"
	"database/sql"
	"encoding/json"
	"net/http"
	"net/url"
	"slices"
	"testing"
	"time"
)

// When the Coves instance admin removes a bridged community that Tidepool
// follows through a whole-instance entry of the follow list, the removal
// reaches Tidepool as a `!takedown` label on the community's bare DID:
// Tidepool unfollows the community, a later sweep of the same instance entry
// does not follow it again, and Tidepool's getBlob refuses the community's
// bridged image. The restore at the end is cleanup only. Every lane's direct
// lister reads its own listing API (Lemmy 0.19 /api/v3, Lemmy 1.0 /api/v4,
// PieFed and PyLova /api/alpha, Mbin /api/magazines). On piefed and pylova,
// whose bridge runs on http in front of an https peer, the scenario checks the
// direct listing and then pins gap http-bridge-instance-listing-https-peer
// (pinHTTPBridgeInstanceListing) instead of following. On mbin the image step
// is left out: an image entry by an Mbin user federates as a bare Create,
// which Tidepool drops (gap mbin-bare-create-page-dropped, PRD §7 Q1, G5,
// pinned by TestMbin_ServiceAuthorPostDropped), and Mbin has no standalone
// upload (peer_mbin.go UploadImage); the follower counts are Mbin's stored
// remote subscribers (awaitCommunityRemoteFollowers).
func TestCommunityRemoval_RemovedCommunityIsUnfollowedThroughAWholeInstanceSweep(t *testing.T) {
	if !peerRunsScenario(t) {
		return
	}
	h := newHarness(t)
	if !bridgeListsLaneScheme(t, h) {
		// The instance entry's follow, which every later step needs, is the
		// one an http bridge cannot make on an https peer: the scenario ends
		// at that pin, after the direct listing check.
		owner := h.peer.RegisterUser(t, h.uniqueName(t, "cr_own"))
		listed := requireDirectListingFinds(t, h, owner, "cr")
		pinHTTPBridgeInstanceListing(t, h, listed)
		return
	}
	withImage := h.peer.Name() != mbinLane.name
	db := openTidepoolDB(t)
	lemmyHost := h.peer.Host(t)
	owner := h.peer.RegisterUser(t, h.uniqueName(t, "cr_own"))
	list := h.installFollowList(t, time.Hour)

	// Registered after installFollowList, so it runs while this list is still
	// the running one: later scenarios must not inherit a follow of every
	// community of the peer.
	t.Cleanup(func() {
		list.instances = nil
		list.writeSwitches(nil, nil)
		if result := h.reconcileSweep(t); len(result.Failed) > 0 {
			t.Errorf("removing the instances entry failed on %v", result.Failed)
		}
	})

	name := h.uniqueName(t, "cr_comm")
	community := owner.CreateCommunity(t, name, "community removal "+name)
	list.instances = []followListInstance{{host: lemmyHost}}
	list.writeSwitches(nil, nil)
	sweepStart := time.Now()
	sweeps := &instanceSweeps{t: t, h: h, failed: map[string]bool{}}
	sweeps.until("the community followed through the instance entry", func(tracked map[string]bool) bool {
		return tracksAll(tracked, community)
	})
	// The suite's subscribe closes Lemmy's first-contact Accept race and waits
	// for accepted; the follow stays the instance entry's.
	sub := h.subscribeCommunity(t, "!"+name+"@"+lemmyHost)
	awaitCommunityRemoteFollowers(t, owner, community, 1, "after the instance entry's follow is accepted")
	assertNoSweepFailureLogged(t, sweepStart, lemmyHost)
	h.awaitAppViewCommunityIndexed(t, sub.DID)

	var authorDID, blobCID string
	if withImage {
		// Bytes unique to this run: a withhold left by a failed run must not
		// reach another run's image.
		imageURL := owner.UploadImage(t, "community-removal.png", makeUniqueTestPNG(t, h.suffix+"/"+t.Name()))
		l := h.newListener(t, cursorNow(), colPostV2)
		title := "Community removal image post " + h.suffix
		owner.CreateImagePost(t, community.ID, title, imageURL, "community removal e2e image", false)
		createEv := l.await("bridged image post create", func(e *jsEvent) bool {
			got, _ := fieldOf(e.Commit.Record, "title")
			return e.Commit.Collection == colPostV2 && e.Commit.Operation == opCreate && got == title
		})
		authorDID = createEv.Did
		blobCID = stringAt(t, decodeRecord(t, createEv.Commit.Record), "embed", "images", "0", "image", "ref", "$link")
		if blobCID == "" {
			t.Fatal("embed image blob ref.$link is empty")
		}
		h.awaitBlobServed(t, authorDID, blobCID, nil, "before the community removal")
	}

	pdsAddress, err := url.Parse(pdsURL())
	if err != nil {
		t.Fatalf("parse pdsURL %q: %v", pdsURL(), err)
	}
	signIn := covesSignIn{
		AppViewURL:    covesAppViewURL(),
		DialOverrides: map[string]string{"localhost:3001": "127.0.0.1:" + pdsAddress.Port()},
	}
	adminToken := covesSignInAs(t, signIn, covesAdminHandle, covesAdminPassword)
	communitySubject := "at://" + sub.DID

	// ── The instance admin removes the community ─────────────────────────
	indexed := h.awaitCovesSubjectState(t, communitySubject, adminToken, "the community indexed", func(s covesSubjectState) bool {
		return s.Version != ""
	})
	// Registered before the removal, so a failure after it still restores
	// the community before the instance entry's cleanup sweep runs.
	t.Cleanup(func() { h.restoreRemovedCommunity(t, db, sub.DID, adminToken, "b8-restore-"+h.suffix) })
	h.covesModerationMutation(t, "social.coves.moderation.removeCommunity", adminToken, map[string]any{
		"subject":         sub.DID,
		"expectedVersion": indexed.Version,
		"idempotencyKey":  "b8-remove-" + h.suffix,
		"reason":          covesReasonModeratorDiscretion,
	})
	// Appliers run in the label's commit transaction: once the label is
	// stored, Tidepool has applied the removal.
	awaitCovesTakedownLabel(t.Context(), t, db, sub.DID, false)

	// ── A sweep of the same instance entry does not follow it again ──────
	result := h.reconcileSweep(t)
	if !slices.Contains(result.Suppressed, community.APID) {
		t.Errorf("the sweep after the removal reported suppressed %v, want it to include %s", result.Suppressed, community.APID)
	}
	if slices.Contains(result.Subscribed, community.APID) {
		t.Errorf("the sweep after the removal subscribed the removed community %s", community.APID)
	}
	if h.trackedCommunities(t)[community.APID] {
		t.Errorf("the removed community %s is still tracked after the sweep", community.APID)
	}
	awaitCommunityRemoteFollowers(t, owner, community, 0, "after the removal and the sweep")
	if withImage {
		h.awaitBlobWithheld(t, authorDID, blobCID, "after the community removal")
	}
}

// awaitCommunityRemoteFollowers polls until owner's community has want
// followers from other instances: a Lemmy-family peer's own count, or on Mbin
// the magazine's stored remote subscribers (MagazineFollowerAPIDs), since
// Mbin publishes no list of them.
func awaitCommunityRemoteFollowers(t *testing.T, owner peer, community lemmyCommunity, want int, when string) {
	t.Helper()
	switch owner := owner.(type) {
	case lemmyPeer:
		owner.AwaitRemoteFollowers(t, community.ID, want, when)
	case *mbinClient:
		deadline := time.Now().Add(eventTimeout)
		for {
			got := owner.MagazineFollowerAPIDs(t, community.ID)
			if len(got) == want {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("Mbin magazine %s %s never had %d remote subscribers within %s (last: %q)",
					community.APID, when, want, eventTimeout, got)
			}
			time.Sleep(time.Second)
		}
	default:
		t.Fatalf("peer %s has no remote follower count", owner.Name())
	}
}

// restoreRemovedCommunity restores the community through restoreCommunity
// and waits until Tidepool has applied the negation, so a failed run does not
// leave the community removed for the rest of the suite. A community with no
// active removal answers StateConflict, which is left alone. It runs as a
// cleanup: errors are reported, and t.Context() is already cancelled.
func (h *harness) restoreRemovedCommunity(t *testing.T, db *sql.DB, did, token, idempotencyKey string) {
	t.Helper()
	status, body, err := h.covesXRPC(http.MethodGet, "social.coves.moderation.getSubjectState",
		url.Values{"subject": {"at://" + did}}, nil, token)
	if err != nil || status != http.StatusOK {
		t.Errorf("cleanup: getSubjectState of at://%s = HTTP %d (%s), err %v", did, status, truncate(body, 300), err)
		return
	}
	var out struct {
		State covesSubjectState `json:"state"`
	}
	if err := json.Unmarshal(body, &out); err != nil {
		t.Errorf("cleanup: decode getSubjectState of at://%s: %v", did, err)
		return
	}
	status, body, err = h.covesXRPC(http.MethodPost, "social.coves.moderation.restoreCommunity", nil, map[string]any{
		"subject":         did,
		"expectedVersion": out.State.Version,
		"idempotencyKey":  idempotencyKey,
		"reason":          covesReasonModeratorDiscretion,
	}, token)
	switch {
	case err != nil:
		t.Errorf("cleanup: restoreCommunity of %s: %v", did, err)
	case status == http.StatusOK:
		awaitCovesTakedownLabel(context.Background(), t, db, did, true)
	case covesErrorName(body) == "StateConflict":
		// No active removal: the removal never happened.
	default:
		t.Errorf("cleanup: restoreCommunity of %s = HTTP %d (%s)", did, status, truncate(body, 300))
	}
}
