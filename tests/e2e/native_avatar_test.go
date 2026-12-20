//go:build e2e

package e2e

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestNativeAvatar_PersonIcon(t *testing.T) {
	if !peerRunsScenario(t) {
		return
	}
	parallel(t)
	h := newHarness(t)
	owner := h.peer.RegisterUser(t, h.uniqueName(t, "ava_own"))
	name := h.uniqueName(t, "ava_comm")
	community := owner.CreateCommunity(t, name, "avatars "+name)
	sub := h.subscribeCommunity(t, "!"+name+"@"+h.peer.Host(t))
	h.awaitAppViewCommunityIndexed(t, sub.DID)
	pds, _ := newNativeAccount(t, h, "avatar")
	actor := "http://" + apUserHost() + "/ap/actor/" + pds.did
	write := func(label string) string {
		t.Helper()
		record := map[string]any{"$type": colActorProfile, "displayName": "Avatar test"}
		var path string
		if label != "" {
			blob, cid := h.uploadUniqueImage(t, pds, label)
			record["avatar"] = blob
			path = "/img/avatar/plain/" + pds.did + "/" + cid
		}
		if _, _, err := pds.putRecord(colActorProfile, rkeySelf, record); err != nil {
			t.Fatal(err)
		}
		return path
	}
	check := func(path string) {
		t.Helper()
		deadline := time.Now().Add(eventTimeout)
		for {
			status, body := h.fetchTidepoolObject(t, actor)
			var person map[string]any
			if status != http.StatusOK || json.Unmarshal(body, &person) != nil || person["type"] != "Person" {
				t.Fatalf("GET %s: %d %s", actor, status, body)
			}
			icon, present := person["icon"]
			if path == "" && !present {
				return
			}
			image, _ := icon.(map[string]any)
			if path != "" && image["type"] == "Image" && image["url"] == covesMediaOrigin()+path {
				got, err := h.fetchImage(http.MethodGet, covesAppViewURL()+path)
				if err == nil && got.status == http.StatusOK && strings.HasPrefix(got.contentType, "image/") && got.bodyLength > 0 {
					return
				}
				if time.Now().After(deadline) {
					t.Fatalf("avatar %s unavailable: %+v %v", path, got, err)
				}
			}
			if time.Now().After(deadline) {
				t.Fatalf("Person icon = %v, want avatar path %q", icon, path)
			}
			time.Sleep(time.Second)
		}
	}

	// A profile alone doesn't mint a Person. Its avatar must survive that gap.
	first := write("before mint")
	title := "Avatar " + h.suffix
	uri, _ := writeNativePost(t, pds, sub.DID, title, "avatar test")
	if h.peer.Name() == "lemmy019" {
		// Lemmy retains the Person it fetched for the first delivery. A later
		// successful fetch by this test alone wouldn't catch a missing icon there.
		h.awaitLemmyPost(t, community.ID, title, sub.DID, uri, "the author's avatar", func(post lemmyPostFields) bool {
			return post.CreatorAvatar == covesMediaOrigin()+first
		})
	} else {
		h.awaitLemmyPostBody(t, community.ID, title, sub.DID, uri)
	}
	check(first)
	check(write("replacement"))
	check(write(""))
}
