//go:build e2e

package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/bluesky-social/indigo/atproto/syntax"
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
				if err == nil && got.status == http.StatusOK && got.contentType == "image/webp" && image["mediaType"] == got.contentType && got.bodyLength > 0 {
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
	uri, cid := writeNativePost(t, pds, sub.DID, title, "avatar test")
	if h.peer.Name() != "mbin" {
		// Check the peer before our own GET can trigger another backfill.
		h.awaitLemmyPost(t, community.ID, title, sub.DID, uri, "the author's avatar", func(post lemmyPostFields) bool {
			if lane, ok := piefedLaneConfig(h.peer.Name()); ok && strings.HasPrefix(post.CreatorAvatar, "https://"+lane.host+"/static/media/users/") {
				return true // PieFed can cache a resized copy locally.
			}
			return post.CreatorAvatar == covesMediaOrigin()+first
		})
	} else {
		h.awaitLemmyPostBody(t, community.ID, title, sub.DID, uri)
		entry, found, err := h.mbin(t).EntryByTitle(community.ID, title)
		if err != nil || !found || entry.AuthorAvatar != covesMediaOrigin()+first {
			t.Fatalf("Mbin author avatar = %q, want %q (found=%t, err=%v)", entry.AuthorAvatar, covesMediaOrigin()+first, found, err)
		}
	}
	check(first)
	replacement := write("replacement")
	check(replacement)
	if h.peer.Name() == "lemmy019" {
		// Age only this test's author. A new comment, not a manual resolve,
		// must cause Lemmy to refresh the Person on the original post.
		creatorID := h.lemmy(t).AwaitPostCreatorID(t, community.ID, title)
		ageLemmyPerson(t, creatorID)
		ref := map[string]any{"uri": uri, "cid": cid}
		content := "refresh avatar " + h.suffix
		commentURI, _, err := pds.createRecord(colComment, syntax.NewTIDNow(1).String(), map[string]any{
			"$type": colComment, "reply": map[string]any{"root": ref, "parent": ref},
			"content": content, "createdAt": time.Now().UTC().Format(time.RFC3339),
		})
		if err != nil {
			t.Fatal(err)
		}
		h.commentReader(t).AwaitCommentByContent(t, community.ID, content, commentURI)
		h.awaitLemmyPost(t, community.ID, title, sub.DID, uri, "the replacement avatar after a comment", func(post lemmyPostFields) bool {
			return post.CreatorAvatar == covesMediaOrigin()+replacement
		})

		third := write("before second post")
		check(third)
		ageLemmyPerson(t, creatorID)
		next := "Refresh " + h.suffix
		second, _ := writeNativePost(t, pds, sub.DID, next, "after another change")
		h.awaitLemmyPost(t, community.ID, next, sub.DID, second, "the new avatar after a post", func(post lemmyPostFields) bool {
			return post.CreatorAvatar == covesMediaOrigin()+third
		})
	}
	check(write(""))
}

func ageLemmyPerson(t *testing.T, id int) {
	t.Helper()
	file, err := composeFilePath()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	query := fmt.Sprintf(`UPDATE person SET last_refreshed_at = now() - interval '25 hours' WHERE id = %d AND NOT local`, id)
	cmd := exec.CommandContext(ctx, "docker", "compose", "-f", file, "exec", "-T", "lemmy-postgres",
		"psql", "-U", "lemmy", "-d", "lemmy", "-c", query)
	cmd.Env = composeEnv()
	if out, err := cmd.CombinedOutput(); err != nil || !strings.Contains(string(out), "UPDATE 1") {
		t.Fatalf("age Lemmy Person %d: %v: %s", id, err, out)
	}
}
