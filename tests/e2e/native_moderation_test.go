//go:build e2e

package e2e

import (
	"fmt"
	"testing"
	"time"

	"github.com/bluesky-social/indigo/atproto/syntax"
)

// writeNativePost writes a postv2 into communityDID from the reference PDS's
// bootstrap account and returns its at-uri and CID.
func writeNativePost(t *testing.T, pds *pdsClient, communityDID, title, content string) (uri, cid string) {
	t.Helper()
	rkey := syntax.NewTIDNow(0).String()
	uri, cid, err := pds.createRecord(colPostV2, rkey, map[string]any{
		"$type":     colPostV2,
		"community": communityDID,
		"title":     title,
		"content":   content,
		"createdAt": time.Now().UTC().Format(time.RFC3339),
	})
	if err != nil {
		t.Fatalf("createRecord native post %q: %v", title, err)
	}
	t.Logf("wrote %s", uri)
	return uri, cid
}

// nativeSession logs in the reference PDS's bootstrap account.
func nativeSession(t *testing.T, h *harness) *pdsClient {
	t.Helper()
	pds := &pdsClient{http: h.http}
	if err := pds.createSession(nativeHandle, nativePassword); err != nil {
		t.Fatalf("createSession as the native bootstrap account %q at %s: %v", nativeHandle, pdsURL(), err)
	}
	return pds
}

// awaitAdmission polls the bridge's admission ledger row for postURI in
// communityDID until it reads want (admissionFor's description).
func (h *harness) awaitAdmission(t *testing.T, communityDID, postURI, want string) {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	for {
		got := h.admissionFor(communityDID, postURI)
		if got == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("admission of %s in %s = %s after %s, want %s", postURI, communityDID, got, eventTimeout, want)
		}
		time.Sleep(time.Second)
	}
}

// TestModeration_PeerModRemovesNativePost (mod_removes_native_post): a native
// Coves post accepted into a peer community is removed there by the
// community's moderator, with a reason. The community withdraws its
// acceptance: the acceptance record goes and a removal record with the
// moderator's reason takes its place at the same subject digest, and the
// admission ledger reads removed. On the mbin lane the moderator's trash
// arrives as a bare Delete Tidepool skips as cross-authority, and the
// acceptance stays (requireMbinModTrashOfNativePostIgnored, P pin of gap
// mbin-mod-removal-cross-host-ignored).
func TestModeration_PeerModRemovesNativePost(t *testing.T) {
	if !peerRunsScenario(t) {
		return
	}
	h := newHarness(t)

	// The community's creator is its moderator.
	moderator := h.peer.RegisterUser(t, h.uniqueName(t, "nmr_mod"))
	name := h.uniqueName(t, "nmr_comm")
	community := moderator.CreateCommunity(t, name, "native removal "+name)
	sub := h.subscribeCommunity(t, "!"+name+"@"+h.peer.Host(t))
	if sub.DID == "" {
		t.Fatalf("subscribed %s but the bridge reported no community DID: %+v", name, sub)
	}

	pds, _ := newNativeAccount(t, h, "pmod")
	title := fmt.Sprintf("native removal %s", h.suffix)
	body := "a native post the peer's moderator removes " + h.suffix
	postURI, _ := writeNativePost(t, pds, sub.DID, title, body)
	digest := subjectRKey(postURI)

	if got := h.awaitLemmyPostBody(t, community.ID, title, sub.DID, postURI); got != body {
		t.Fatalf("the peer stored post body %q, want %q", got, body)
	}
	h.awaitRecordPresent(t, sub.DID, colAcceptance, digest, "the native post's acceptance before the removal")
	if mbinModerator, ok := moderator.(*mbinClient); ok {
		requireMbinModTrashOfNativePostIgnored(t, h, mbinModerator, community, sub.DID, title, postURI)
		return
	}
	peerPostID := h.lemmy(t).AwaitPostID(t, community.ID, title)

	reason := "off topic " + h.suffix
	moderator.ModRemovePost(t, peerPostID, reason)

	h.awaitRecordGone(t, sub.DID, colAcceptance, digest, "the native post's acceptance after the moderator removal")
	removal := h.awaitRecordPresent(t, sub.DID, colRemoval, digest, "the native post's removal record")
	if got := stringAt(t, removal.Value, "subject", "uri"); got != postURI {
		t.Errorf("removal subject.uri = %q, want %q", got, postURI)
	}
	if got := stringAt(t, removal.Value, "code"); got != "moderator-discretion" {
		t.Errorf("removal code = %q, want %q", got, "moderator-discretion")
	}
	if got := stringAt(t, removal.Value, "reason"); got != reason {
		t.Errorf("removal reason = %q, want the moderator's %q", got, reason)
	}
	h.awaitAdmission(t, sub.DID, postURI, `status="removed" decisionCode="moderator-discretion"`)

	// The removal stays a community decision: nothing re-accepts the post in
	// the trailing window.
	deadline := time.Now().Add(negativeWindow)
	for time.Now().Before(deadline) {
		if _, found := h.bridgeGetRecord(t, sub.DID, colAcceptance, digest); found {
			t.Fatalf("the native post's acceptance came back after the moderator removal")
		}
		time.Sleep(time.Second)
	}
	if got, want := h.admissionFor(sub.DID, postURI), `status="removed" decisionCode="moderator-discretion"`; got != want {
		t.Errorf("admission after the trailing window = %s, want %s", got, want)
	}
}
