//go:build e2e

package e2e

import (
	"fmt"
	"testing"
	"time"

	"github.com/bluesky-social/indigo/atproto/syntax"
)

// colBan is the community-repo ban record Coves enforces community bans from.
const colBan = "social.coves.moderation.ban"

// permanentBanExpiryGap names, per PieFed-family lane, the gap a permanent
// ban's 2100-01-01 expiresAt pins. A lane missing here carries no expiresAt.
var permanentBanExpiryGap = map[string]string{
	"piefed": "piefed-permanent-ban-far-future-expiry",
	"pylova": "pylova-permanent-ban-as-2100-expiry",
}

// A Lemmy moderator's community ban is written as a
// social.coves.moderation.ban record in the community's repo, at the digest
// rkey of the banned account's DID, and the unban deletes it. Two accounts are
// banned without "remove content": a BRIDGED Lemmy person, minted by posting
// into the community, and a NATIVE Coves persona, known to Lemmy through the
// post the bridge federated for it.
//
// On piefed a permanent ban federates with endTime/expires 2100-01-01 (piefed
// app/shared/tasks/blocks.py:97-98, :125-126) and Tidepool copies it into
// expiresAt, so a permanent ban shows a 2100 expiry on Coves. P pin, gap
// piefed-permanent-ban-far-future-expiry. PyLova keeps the same sentinel
// (pylova app/shared/tasks/blocks.py:97-98, :126-127): on pylova the pin is gap
// pylova-permanent-ban-as-2100-expiry. Lemmy lanes carry no expiresAt.
func TestModeration_CommunityBanAndUnbanWriteBanRecords(t *testing.T) {
	if !peerRunsScenario(t) {
		return
	}
	parallel(t)
	h := newHarness(t)
	community, sub := setupSubscribedCommunity(t, h, "cban")

	cursor := cursorNow()
	l := h.newListener(t, cursor, colPostV2)

	// ── The bridged Lemmy person ──────────────────────────────────────────
	username := h.uniqueName(t, "banme")
	user := h.peer.RegisterUser(t, username)
	bridgedPerson := h.lemmy(t).Person(t, username)
	title := "Community-banned author's post " + h.suffix
	user.CreatePost(t, community.ID, title, "its author gets banned from this community")
	postEv := l.await("bridged postv2 create", func(e *jsEvent) bool {
		got, _ := fieldOf(e.Commit.Record, "title")
		return e.Commit.Collection == colPostV2 && e.Commit.Operation == opCreate && got == title
	})
	bridgedDID := postEv.Did

	// ── The native Coves persona ──────────────────────────────────────────
	pds, _ := newNativeAccount(t, h, "cban")
	nativeRKey := syntax.NewTIDNow(0).String()
	nativeTitle := fmt.Sprintf("native author to ban %s %s", h.suffix, nativeRKey)
	nativePostURI, _, err := pds.createRecord(colPostV2, nativeRKey, map[string]any{
		"$type":     colPostV2,
		"community": sub.DID,
		"title":     nativeTitle,
		"content":   "a native post whose author gets banned",
		"createdAt": time.Now().UTC().Format(time.RFC3339),
	})
	if err != nil {
		t.Fatalf("createRecord native post: %v", err)
	}
	parsed, err := syntax.ParseATURI(nativePostURI)
	if err != nil {
		t.Fatalf("parse native post uri %q: %v", nativePostURI, err)
	}
	nativeDID := parsed.Authority().String()
	h.awaitLemmyPostBody(t, community.ID, nativeTitle, sub.DID, nativePostURI)
	nativePersonID := h.lemmy(t).AwaitPostCreatorID(t, community.ID, nativeTitle)

	cases := []struct {
		name     string
		personID int
		did      string
	}{
		{name: "bridged person", personID: bridgedPerson.ID, did: bridgedDID},
		{name: "native persona", personID: nativePersonID, did: nativeDID},
	}

	// ── A moderator bans each from the community, keeping their content ───
	const reason = "rule 2: spam"
	for _, c := range cases {
		h.lemmy(t).BanFromCommunity(t, community.ID, c.personID, true, reason)
	}
	for _, c := range cases {
		rec := h.awaitRecordPresent(t, sub.DID, colBan, subjectRKey(c.did), c.name+" ban record after the ban")
		if got, _ := rec.Value["subject"].(string); got != c.did {
			t.Errorf("%s ban record subject = %q, want the banned account's DID %q", c.name, got, c.did)
		}
		if got, _ := rec.Value["reason"].(string); got != reason {
			t.Errorf("%s ban record reason = %q, want %q", c.name, got, reason)
		}
		if gap, pinned := permanentBanExpiryGap[h.peer.Name()]; pinned {
			if got, _ := rec.Value["expiresAt"].(string); got != "2100-01-01T00:00:00.000Z" {
				t.Errorf("%s ban record expiresAt = %v, want %s's permanent-ban sentinel 2100-01-01T00:00:00.000Z (gap %s)", c.name, rec.Value["expiresAt"], h.peer.Name(), gap)
			}
		} else if _, has := rec.Value["expiresAt"]; has {
			t.Errorf("%s ban record carries expiresAt %v; a permanent ban has none", c.name, rec.Value["expiresAt"])
		}
	}

	// ── The moderator unbans each ─────────────────────────────────────────
	for _, c := range cases {
		h.lemmy(t).BanFromCommunity(t, community.ID, c.personID, false, "")
	}
	for _, c := range cases {
		h.awaitRecordGone(t, sub.DID, colBan, subjectRKey(c.did), c.name+" ban record after the unban")
	}
}
