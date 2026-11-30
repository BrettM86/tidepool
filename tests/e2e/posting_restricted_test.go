//go:build e2e

package e2e

import (
	"testing"
	"time"
)

// TestCommunity_PostIntoRestrictedRefused (post_into_restricted): a peer
// community created restricted to its moderators publishes
// postingRestrictedToMods on its Group, and Tidepool refuses a native post
// into it from an account that is not a moderator: the admission ledger
// reads rejected with posting-restricted (internal/accept/engine.go
// DecisionPostingRestricted), and the post never reaches the peer. A native
// post by the same account into an unrestricted community of the same peer
// reads back first, so the absence is the refusal and not a slow delivery.
// Gap piefed-posting-restricted-community-silent-drop (G10) on PieFed, where
// the peer would drop such a post silently (piefed app/utils.py:2114), and the
// restricted half of pylova-outbound-200-for-silent-rejections (G10) on PyLova
// (pylova app/utils.py:1862-1863, postingRestrictedToMods at
// app/activitypub/routes.py:499). On Mbin the magazine is created
// --restricted, its Group publishes postingRestrictedToMods (mbin
// src/Factory/ActivityPub/GroupFactory.php:76) and Mbin itself refuses a
// non-moderator's entry (mbin src/Service/ActivityPub/Page.php:85-87); gap
// mbin-posting-restricted-ignored (G10).
func TestCommunity_PostIntoRestrictedRefused(t *testing.T) {
	if !peerRunsScenario(t) {
		return
	}
	h := newHarness(t)

	name := h.uniqueName(t, "prs_comm")
	restricted := createRestrictedCommunity(t, h, name)
	restrictedSub := h.subscribeCommunity(t, "!"+name+"@"+h.peer.Host(t))
	if restrictedSub.DID == "" {
		t.Fatalf("subscribed %s but the bridge reported no community DID: %+v", name, restrictedSub)
	}
	open, openSub := setupSubscribedCommunity(t, h, "prs_open")

	pds, _ := newNativeAccount(t, h, "prs")
	refusedTitle := "restricted refused " + h.suffix
	refusedURI, _ := writeNativePost(t, pds, restrictedSub.DID, refusedTitle, "a non-moderator's post into a restricted community "+h.suffix)
	h.awaitAdmission(t, restrictedSub.DID, refusedURI, `status="rejected" decisionCode="posting-restricted"`)

	controlTitle := "unrestricted control " + h.suffix
	controlBody := "the same account's post into an unrestricted community " + h.suffix
	controlURI, _ := writeNativePost(t, pds, openSub.DID, controlTitle, controlBody)
	if got := h.awaitLemmyPostBody(t, open.ID, controlTitle, openSub.DID, controlURI); got != controlBody {
		t.Fatalf("the peer stored the control post body %q, want %q", got, controlBody)
	}

	deadline := time.Now().Add(negativeWindow)
	for time.Now().Before(deadline) {
		body, found, err := h.peer.ReadPost(restricted.ID, refusedTitle)
		if err != nil {
			t.Fatalf("read the posts of restricted community %d: %v", restricted.ID, err)
		}
		if found {
			t.Fatalf("the refused native post reached the restricted community on %s with body %q", h.peer.Name(), body)
		}
		time.Sleep(time.Second)
	}
	if got, want := h.admissionFor(restrictedSub.DID, refusedURI), `status="rejected" decisionCode="posting-restricted"`; got != want {
		t.Errorf("admission after the trailing window = %s, want %s", got, want)
	}
}

// createRestrictedCommunity creates a peer community named name with posting
// restricted to its moderators, through a fresh account of the lane's peer
// that becomes its only moderator: a magazine created --restricted on Mbin,
// Lemmy's posting_restricted_to_mods on the Lemmy-family peers.
func createRestrictedCommunity(t *testing.T, h *harness, name string) lemmyCommunity {
	t.Helper()
	title := "restricted " + name
	if mbin, ok := h.peer.(*mbinClient); ok {
		owner := mbin.RegisterMbinUser(t, h.uniqueName(t, "prs_own"))
		return owner.CreateMagazine(t, name, title, mbinMagazineOptions{Restricted: true})
	}
	owner := h.lemmy(t).RegisterLemmyUser(t, h.uniqueName(t, "prs_own"))
	return owner.CreateCommunityWith(t, name, title, lemmyCommunityOptions{PostingRestrictedToMods: true})
}
