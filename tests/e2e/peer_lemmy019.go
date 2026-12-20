//go:build e2e

package e2e

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"
)

// ── Lemmy HTTP API client (v3, lemmy 0.19) ─────────────────────────────────

type lemmyClient struct {
	h *harness
	// baseURL is the Lemmy instance the client talks to; "" is the first
	// Lemmy (lemmyURL).
	baseURL string
	jwt     string
	// password is kept so account-lifecycle scenarios can call endpoints
	// that re-authenticate (POST /api/v3/user/delete_account requires it).
	password string
}

// do issues one JSON API call with the client's bearer token.
func (c *lemmyClient) do(method, path string, body, out any) error {
	var reqBody io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return err
		}
		reqBody = bytes.NewReader(raw)
	}
	req, err := http.NewRequest(method, c.base()+path, reqBody)
	if err != nil {
		return err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if c.jwt != "" {
		req.Header.Set("Authorization", "Bearer "+c.jwt)
	}
	resp, err := c.h.http.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	if resp.StatusCode/100 != 2 {
		return fmt.Errorf("lemmy %s %s: status %d: %s", method, path, resp.StatusCode, truncate(raw, 300))
	}
	if out != nil {
		if err := json.Unmarshal(raw, out); err != nil {
			return fmt.Errorf("lemmy %s %s: decode: %w (%s)", method, path, err, truncate(raw, 200))
		}
	}
	return nil
}

// base is the client's Lemmy origin.
func (c *lemmyClient) base() string {
	if c.baseURL != "" {
		return c.baseURL
	}
	return lemmyURL()
}

func truncate(b []byte, n int) string {
	if len(b) > n {
		return string(b[:n]) + "…"
	}
	return string(b)
}

func (c *lemmyClient) login(user, password string) error {
	var out struct {
		JWT string `json:"jwt"`
	}
	err := c.do(http.MethodPost, "/api/v3/user/login",
		map[string]any{"username_or_email": user, "password": password}, &out)
	if err != nil {
		return err
	}
	if out.JWT == "" {
		return fmt.Errorf("login %s: empty jwt", user)
	}
	c.jwt = out.JWT
	return nil
}

// registerUser creates a fresh user on the first Lemmy and returns a
// logged-in client.
func (h *harness) registerUser(t *testing.T, username string) *lemmyClient {
	t.Helper()
	return h.registerUserOn(t, lemmyURL(), username)
}

// registerUserOn creates a fresh user on the Lemmy instance at baseURL and
// returns a logged-in client for that instance.
func (h *harness) registerUserOn(t *testing.T, baseURL, username string) *lemmyClient {
	t.Helper()
	c := &lemmyClient{h: h, baseURL: baseURL}
	password := "password_" + username
	var out struct {
		JWT string `json:"jwt"`
	}
	err := c.do(http.MethodPost, "/api/v3/user/register", map[string]any{
		"username":        username,
		"password":        password,
		"password_verify": password,
		"show_nsfw":       true,
	}, &out)
	if err != nil {
		t.Fatalf("register lemmy user %s at %s: %v", username, baseURL, err)
	}
	if out.JWT == "" {
		t.Fatalf("register lemmy user %s: no jwt in response (site requires verification?)", username)
	}
	c.jwt = out.JWT
	c.password = password
	return c
}

type lemmyCommunity struct {
	ID   int
	Name string
	APID string
}

// lemmyCommunityOptions are the optional fields of Lemmy's CreateCommunity
// request. The zero value leaves them out.
type lemmyCommunityOptions struct {
	Description string
	NSFW        bool
	// Visibility ("unlisted", ...) and PostUpvotes/PostDownvotes ("all",
	// "local", "subscribed", "disable") are Lemmy 1.0 CreateCommunity fields
	// (lemmy-1.0 crates/db_views/community/src/api.rs:110-112,
	// crates/db_schema_file/src/enums.rs:120-143 and :167-176). Lemmy 0.19
	// has no Unlisted visibility and no vote settings, so its client refuses
	// them.
	Visibility    string
	PostUpvotes   string
	PostDownvotes string
	// PostingRestrictedToMods creates the community with posting restricted
	// to its moderators: Lemmy's posting_restricted_to_mods (lemmy
	// crates/api_common/src/community.rs:56, lemmy-1.0
	// crates/db_views/community/src/api.rs:108) and PieFed's
	// restricted_to_mods (piefed app/api/alpha/schema.py:738). Every client
	// checks the community it created stores it.
	PostingRestrictedToMods bool
}

func (c *lemmyClient) createCommunity(t *testing.T, name, title string) lemmyCommunity {
	t.Helper()
	return c.createCommunityWith(t, name, title, lemmyCommunityOptions{})
}

// createCommunityWith creates a community with options. A community Lemmy did
// not store as NSFW would make an NSFW scenario pass on an ordinary one, so the
// response is checked.
func (c *lemmyClient) createCommunityWith(t *testing.T, name, title string, options lemmyCommunityOptions) lemmyCommunity {
	t.Helper()
	if options.Visibility != "" || options.PostUpvotes != "" || options.PostDownvotes != "" {
		t.Fatalf("create community %s: lemmy019 has no visibility %q or post vote settings %q/%q "+
			"(lemmy crates/api_common/src/community.rs:42-59)",
			name, options.Visibility, options.PostUpvotes, options.PostDownvotes)
	}
	body := map[string]any{"name": name, "title": title}
	if options.Description != "" {
		body["description"] = options.Description
	}
	if options.NSFW {
		body["nsfw"] = true
	}
	if options.PostingRestrictedToMods {
		body["posting_restricted_to_mods"] = true
	}
	var out struct {
		CommunityView struct {
			Community struct {
				ID                      int    `json:"id"`
				Name                    string `json:"name"`
				ActorID                 string `json:"actor_id"`
				NSFW                    bool   `json:"nsfw"`
				PostingRestrictedToMods bool   `json:"posting_restricted_to_mods"`
			} `json:"community"`
		} `json:"community_view"`
	}
	if err := c.do(http.MethodPost, "/api/v3/community", body, &out); err != nil {
		t.Fatalf("create community %s: %v", name, err)
	}
	comm := out.CommunityView.Community
	if comm.NSFW != options.NSFW {
		t.Fatalf("create community %s: lemmy stored nsfw = %v, want %v", name, comm.NSFW, options.NSFW)
	}
	if comm.PostingRestrictedToMods != options.PostingRestrictedToMods {
		t.Fatalf("create community %s: lemmy stored posting_restricted_to_mods = %v, want %v",
			name, comm.PostingRestrictedToMods, options.PostingRestrictedToMods)
	}
	return lemmyCommunity{ID: comm.ID, Name: comm.Name, APID: comm.ActorID}
}

type lemmyPost struct {
	ID   int
	APID string
}

func (c *lemmyClient) createPost(t *testing.T, communityID int, title, body string) lemmyPost {
	t.Helper()
	return c.createLinkPost(t, communityID, title, body, "")
}

// createLinkPost creates a post with a shared link (url ""), which the
// bridge materializes as an embed.external. The url must stay on the
// compose network (LOCAL-ONLY) — Lemmy fetches it for opengraph metadata.
func (c *lemmyClient) createLinkPost(t *testing.T, communityID int, title, body, url string) lemmyPost {
	t.Helper()
	req := map[string]any{"name": title, "community_id": communityID, "body": body}
	if url != "" {
		req["url"] = url
	}
	var out struct {
		PostView struct {
			Post struct {
				ID   int    `json:"id"`
				APID string `json:"ap_id"`
			} `json:"post"`
		} `json:"post_view"`
	}
	if err := c.do(http.MethodPost, "/api/v3/post", req, &out); err != nil {
		t.Fatalf("create post %q: %v", title, err)
	}
	return lemmyPost{ID: out.PostView.Post.ID, APID: out.PostView.Post.APID}
}

func (c *lemmyClient) editPost(t *testing.T, postID int, newBody string) {
	t.Helper()
	if err := c.do(http.MethodPut, "/api/v3/post",
		map[string]any{"post_id": postID, "body": newBody}, nil); err != nil {
		t.Fatalf("edit post %d: %v", postID, err)
	}
}

type lemmyComment struct {
	ID   int
	APID string
}

// createComment creates a comment; parentID 0 means a top-level comment.
func (c *lemmyClient) createComment(t *testing.T, postID, parentID int, content string) lemmyComment {
	t.Helper()
	body := map[string]any{"post_id": postID, "content": content}
	if parentID != 0 {
		body["parent_id"] = parentID
	}
	var out struct {
		CommentView struct {
			Comment struct {
				ID   int    `json:"id"`
				APID string `json:"ap_id"`
			} `json:"comment"`
		} `json:"comment_view"`
	}
	if err := c.do(http.MethodPost, "/api/v3/comment", body, &out); err != nil {
		t.Fatalf("create comment on post %d: %v", postID, err)
	}
	return lemmyComment{ID: out.CommentView.Comment.ID, APID: out.CommentView.Comment.APID}
}

func (c *lemmyClient) deleteComment(t *testing.T, commentID int) {
	t.Helper()
	if err := c.do(http.MethodPost, "/api/v3/comment/delete",
		map[string]any{"comment_id": commentID, "deleted": true}, nil); err != nil {
		t.Fatalf("delete comment %d: %v", commentID, err)
	}
}

// removePost is a MODERATOR action: Lemmy federates it as
// Announce{Delete{post}} whose inner Delete carries a `summary` — present
// (and EMPTY when no reason is given) is exactly what distinguishes it from
// the author's own delete, which carries no summary key at all. Verified
// against Lemmy 0.19.20 on the wire.
func (c *lemmyClient) removePost(t *testing.T, postID int, removed bool, reason string) {
	t.Helper()
	body := map[string]any{"post_id": postID, "removed": removed}
	if reason != "" {
		body["reason"] = reason
	}
	if err := c.do(http.MethodPost, "/api/v3/post/remove", body, nil); err != nil {
		t.Fatalf("remove post %d (removed=%v): %v", postID, removed, err)
	}
}

// removeComment is removePost's comment twin: a MODERATOR action Lemmy
// federates as Announce{Delete{comment}} with a `summary`, and restores with
// Announce{Undo{Delete}} when removed is false.
func (c *lemmyClient) removeComment(t *testing.T, commentID int, removed bool, reason string) {
	t.Helper()
	body := map[string]any{"comment_id": commentID, "removed": removed}
	if reason != "" {
		body["reason"] = reason
	}
	if err := c.do(http.MethodPost, "/api/v3/comment/remove", body, nil); err != nil {
		t.Fatalf("remove comment %d (removed=%v): %v", commentID, removed, err)
	}
}

// deletePost is the AUTHOR's own delete — no summary on the wire, so the
// bridge must read it as a self-delete and write no moderation record.
func (c *lemmyClient) deletePost(t *testing.T, postID int) {
	t.Helper()
	if err := c.do(http.MethodPost, "/api/v3/post/delete",
		map[string]any{"post_id": postID, "deleted": true}, nil); err != nil {
		t.Fatalf("delete post %d: %v", postID, err)
	}
}

// lemmyPerson is a Lemmy user as the local instance knows it.
type lemmyPerson struct {
	ID      int
	ActorID string
}

// person looks a local Lemmy user up by name (GET /api/v3/user).
func (c *lemmyClient) person(t *testing.T, username string) lemmyPerson {
	t.Helper()
	var out struct {
		PersonView struct {
			Person struct {
				ID      int    `json:"id"`
				ActorID string `json:"actor_id"`
			} `json:"person"`
		} `json:"person_view"`
	}
	if err := c.do(http.MethodGet, "/api/v3/user?username="+url.QueryEscape(username), nil, &out); err != nil {
		t.Fatalf("look up lemmy user %s: %v", username, err)
	}
	if out.PersonView.Person.ID == 0 || out.PersonView.Person.ActorID == "" {
		t.Fatalf("look up lemmy user %s: no id or actor_id in response", username)
	}
	return lemmyPerson{ID: out.PersonView.Person.ID, ActorID: out.PersonView.Person.ActorID}
}

// siteActorID is the local Lemmy site's actor id (GET /api/v3/site) — the
// target of a site ban's Block.
func (c *lemmyClient) siteActorID(t *testing.T) string {
	t.Helper()
	var out struct {
		SiteView struct {
			Site struct {
				ActorID string `json:"actor_id"`
			} `json:"site"`
		} `json:"site_view"`
	}
	if err := c.do(http.MethodGet, "/api/v3/site", nil, &out); err != nil {
		t.Fatalf("read lemmy site: %v", err)
	}
	if out.SiteView.Site.ActorID == "" {
		t.Fatal("read lemmy site: no actor_id in response")
	}
	return out.SiteView.Site.ActorID
}

// banFromSite is a SITE ADMIN action: ban personID from the whole instance,
// removing their content (remove_data). Lemmy federates a home-instance site
// ban as a DIRECT Block{target: site actor, removeData: true}.
func (c *lemmyClient) banFromSite(t *testing.T, personID int, reason string) {
	t.Helper()
	if err := c.do(http.MethodPost, "/api/v3/user/ban", map[string]any{
		"person_id": personID, "ban": true, "remove_data": true, "reason": reason,
	}, nil); err != nil {
		t.Fatalf("site-ban person %d: %v", personID, err)
	}
}

// purgePost is a SITE ADMIN action: permanently delete postID from the Lemmy
// database (POST /api/v3/admin/purge/post).
func (c *lemmyClient) purgePost(t *testing.T, postID int, reason string) {
	t.Helper()
	if err := c.do(http.MethodPost, "/api/v3/admin/purge/post", map[string]any{
		"post_id": postID, "reason": reason,
	}, nil); err != nil {
		t.Fatalf("purge post %d: %v", postID, err)
	}
}

// likePost casts a vote: score 1 (up), -1 (down), 0 (retract).
func (c *lemmyClient) likePost(t *testing.T, postID, score int) {
	t.Helper()
	if err := c.do(http.MethodPost, "/api/v3/post/like",
		map[string]any{"post_id": postID, "score": score}, nil); err != nil {
		t.Fatalf("vote %+d on post %d: %v", score, postID, err)
	}
}

// reportPost reports postID to its community's moderators with reason
// (POST /api/v3/post/report); Lemmy federates it as a Flag to the community.
func (c *lemmyClient) reportPost(postID int, reason string) error {
	return c.do(http.MethodPost, "/api/v3/post/report",
		map[string]any{"post_id": postID, "reason": reason}, nil)
}

// likeComment casts a comment vote: score 1 (up), -1 (down), 0 (retract).
func (c *lemmyClient) likeComment(t *testing.T, commentID, score int) {
	t.Helper()
	if err := c.do(http.MethodPost, "/api/v3/comment/like",
		map[string]any{"comment_id": commentID, "score": score}, nil); err != nil {
		t.Fatalf("vote %+d on comment %d: %v", score, commentID, err)
	}
}

// likePostErr is likePost for goroutines: t.Fatalf must only be called from
// the test goroutine, so the vote-hammer's concurrent voters collect errors
// instead.
func (c *lemmyClient) likePostErr(postID, score int) error {
	return c.do(http.MethodPost, "/api/v3/post/like",
		map[string]any{"post_id": postID, "score": score}, nil)
}

// saveBio sets the user's bio (markdown) via save_user_settings. NOTE
// (verified against Lemmy 0.19.19 source): this does NOT federate an
// Update{Person} — SendActivityData has no Update-Person variant at that
// tag — so remote instances only see a bio change when they next re-fetch
// the actor (the e2e compose shortens PROFILE_REFRESH_TTL for exactly this).
func (c *lemmyClient) saveBio(t *testing.T, bio string) {
	t.Helper()
	if err := c.do(http.MethodPut, "/api/v3/user/save_user_settings",
		map[string]any{"bio": bio}, nil); err != nil {
		t.Fatalf("save bio: %v", err)
	}
}

// deleteAccount deletes the Lemmy account (POST in 0.19.x, password
// re-auth). delete_content=true purges the user's posts/comments on Lemmy;
// federation-wise both variants arrive at the bridge as ONE Delete{Person}
// (with a nonstandard removeData flag) sent to all known instances — there
// is no per-object Delete for the content.
func (c *lemmyClient) deleteAccount(t *testing.T) {
	t.Helper()
	if c.password == "" {
		t.Fatal("deleteAccount: client has no stored password (only registerUser clients can delete themselves)")
	}
	if err := c.do(http.MethodPost, "/api/v3/user/delete_account",
		map[string]any{"password": c.password, "delete_content": true}, nil); err != nil {
		t.Fatalf("delete account: %v", err)
	}
}

// lemmyCommunityEdit is the fields of Lemmy's EditCommunity request. An empty
// string or a nil NSFW leaves that field out.
type lemmyCommunityEdit struct {
	Title       string
	Description string
	NSFW        *bool
}

// editCommunity edits a community (caller must be a mod — the harness admin
// created every suite community, and a registered user mods its own). Federates
// as Announce{Update{Group}} to the community's followers. A set NSFW that Lemmy
// did not store would make the scenario pass on an unchanged community, so the
// response is checked.
func (c *lemmyClient) editCommunity(t *testing.T, communityID int, edit lemmyCommunityEdit) {
	t.Helper()
	body := map[string]any{"community_id": communityID}
	if edit.Title != "" {
		body["title"] = edit.Title
	}
	if edit.Description != "" {
		body["description"] = edit.Description
	}
	if edit.NSFW != nil {
		body["nsfw"] = *edit.NSFW
	}
	var out struct {
		CommunityView struct {
			Community struct {
				NSFW bool `json:"nsfw"`
			} `json:"community"`
		} `json:"community_view"`
	}
	if err := c.do(http.MethodPut, "/api/v3/community", body, &out); err != nil {
		t.Fatalf("edit community %d: %v", communityID, err)
	}
	if edit.NSFW != nil && out.CommunityView.Community.NSFW != *edit.NSFW {
		t.Fatalf("edit community %d: lemmy stored nsfw = %v, want %v",
			communityID, out.CommunityView.Community.NSFW, *edit.NSFW)
	}
}

// lemmyInternalOrigin is Lemmy's origin as seen INSIDE the compose network —
// the form that must appear in post URLs so both Lemmy (opengraph metadata
// fetch) and the bridge (blob fetch) can resolve it. LOCAL-ONLY by
// construction.
func lemmyInternalOrigin() string { return envOr("LEMMY_E2E_INTERNAL_ORIGIN", "http://lemmy") }

// lemmyHostname is the bare host of Lemmy's AP ids ("lemmy" in compose) —
// what the bridge writes into community.profile.origin, since the origin
// field is derived from the Group actor's id host and nothing else.
func lemmyHostname(t *testing.T) string {
	t.Helper()
	u, err := url.Parse(lemmyInternalOrigin())
	if err != nil || u.Hostname() == "" {
		t.Fatalf("LEMMY_E2E_INTERNAL_ORIGIN %q has no hostname (err=%v)", lemmyInternalOrigin(), err)
	}
	return u.Hostname()
}

// uploadImage pushes image bytes through Lemmy's authenticated pictrs proxy
// (POST /pictrs/image, multipart field "images[]" — Lemmy streams the body
// to pict-rs unchanged) and returns the compose-internal image URL in the
// exact shape Lemmy's own clients embed (…/pictrs/image/<alias>).
func (c *lemmyClient) uploadImage(t *testing.T, filename string, data []byte) string {
	t.Helper()
	return c.uploadDeletableImage(t, filename, data).URL
}

// lemmyUpload is one pictrs upload: the compose-internal image URL, the
// pictrs alias (file) and the delete token pictrs issued for it.
type lemmyUpload struct {
	URL, File, DeleteToken string
}

// uploadDeletableImage is uploadImage keeping pictrs's delete token, for a
// scenario that later deletes the image at the origin (deleteImage).
func (c *lemmyClient) uploadDeletableImage(t *testing.T, filename string, data []byte) lemmyUpload {
	t.Helper()
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	part, err := mw.CreateFormFile("images[]", filename)
	if err != nil {
		t.Fatalf("upload image: build multipart: %v", err)
	}
	if _, err := part.Write(data); err != nil {
		t.Fatalf("upload image: write multipart: %v", err)
	}
	if err := mw.Close(); err != nil {
		t.Fatalf("upload image: close multipart: %v", err)
	}
	req, err := http.NewRequest(http.MethodPost, c.base()+"/pictrs/image", &buf)
	if err != nil {
		t.Fatalf("upload image: build request: %v", err)
	}
	req.Header.Set("Content-Type", mw.FormDataContentType())
	req.Header.Set("Authorization", "Bearer "+c.jwt)
	resp, err := c.h.http.Do(req)
	if err != nil {
		t.Fatalf("upload image: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("upload image: read body: %v", err)
	}
	if resp.StatusCode/100 != 2 {
		t.Fatalf("upload image: status %d: %s", resp.StatusCode, truncate(raw, 300))
	}
	var out struct {
		Msg   string `json:"msg"`
		Files []struct {
			File        string `json:"file"`
			DeleteToken string `json:"delete_token"`
		} `json:"files"`
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("upload image: decode: %v (%s)", err, truncate(raw, 200))
	}
	if out.Msg != "ok" || len(out.Files) == 0 || out.Files[0].File == "" {
		t.Fatalf("upload image: pictrs refused: %s", truncate(raw, 300))
	}
	file := out.Files[0].File
	return lemmyUpload{
		URL:         lemmyInternalOrigin() + "/pictrs/image/" + file,
		File:        file,
		DeleteToken: out.Files[0].DeleteToken,
	}
}

// deleteImage deletes an upload from pictrs through Lemmy 0.19's proxy
// (GET /pictrs/image/delete/{token}/{file}, the uploader's auth) and polls
// until Lemmy answers the image with 404, since pict-rs may finish the
// delete after it answers.
func (c *lemmyClient) deleteImage(t *testing.T, upload lemmyUpload) {
	t.Helper()
	if upload.DeleteToken == "" {
		t.Fatalf("delete image %s: the upload carried no delete_token", upload.File)
	}
	if err := c.do(http.MethodGet, "/pictrs/image/delete/"+upload.DeleteToken+"/"+upload.File, nil, nil); err != nil {
		t.Fatalf("delete image %s: %v", upload.File, err)
	}
	deadline := time.Now().Add(eventTimeout)
	var last string
	for {
		resp, err := c.h.http.Get(c.base() + "/pictrs/image/" + upload.File)
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusNotFound {
				return
			}
			last = fmt.Sprintf("HTTP %d", resp.StatusCode)
		} else {
			last = "error: " + err.Error()
		}
		if time.Now().After(deadline) {
			t.Fatalf("lemmy still serves deleted image %s after %s (last: %s)", upload.File, eventTimeout, last)
		}
		time.Sleep(time.Second)
	}
}

// createImagePost creates a post whose url is an (already uploaded) image,
// optionally NSFW-flagged and alt-texted — the shape the materializer turns
// into an embed.images (+ nsfw self-label).
func (c *lemmyClient) createImagePost(t *testing.T, communityID int, title, imageURL, altText string, nsfw bool) lemmyPost {
	t.Helper()
	req := map[string]any{
		"name":         title,
		"community_id": communityID,
		"url":          imageURL,
		"nsfw":         nsfw,
	}
	if altText != "" {
		req["alt_text"] = altText
	}
	var out struct {
		PostView struct {
			Post struct {
				ID   int    `json:"id"`
				APID string `json:"ap_id"`
			} `json:"post"`
		} `json:"post_view"`
	}
	if err := c.do(http.MethodPost, "/api/v3/post", req, &out); err != nil {
		t.Fatalf("create image post %q: %v", title, err)
	}
	return lemmyPost{ID: out.PostView.Post.ID, APID: out.PostView.Post.APID}
}

// ── peer implementation: Lemmy 0.19 ────────────────────────────────────────

// lemmy019NameLimit is Lemmy 0.19's default actor_name_max_length.
const lemmy019NameLimit = 20

func (c *lemmyClient) Name() string             { return "lemmy019" }
func (c *lemmyClient) Host(t *testing.T) string { t.Helper(); return lemmyHostname(t) }
func (c *lemmyClient) NameLimit() int           { return lemmy019NameLimit }

// BridgedHandle predicts the bridge handle (label.lemmy.ap.BRIDGE_HOSTNAME)
// for a uniqueName-generated Lemmy username ONLY — [a-z0-9_], ≤20 chars. The
// label is derived as the minter derives it (internal/identity/minter.go
// availableHandle and normalizeLabel): lowercase, runs of other characters
// collapsed to one dash, dashes trimmed, and "u-" in front of a person label
// that starts with "c-". Longer or non-ASCII usernames need the minter's
// truncation and punycode handling and are outside this helper. The suite's
// uniqueName usernames make collision suffixes (-2, -3…) impossible within a
// run.
func (c *lemmyClient) BridgedHandle(username string) string {
	label := bridgedLabel(username)
	if strings.HasPrefix(label, "c-") {
		label = "u-" + label
	}
	return label + ".lemmy.ap." + bridgeHostname()
}

// BridgedCommunityHandle predicts a bridged Lemmy community's handle: the bare
// label, or "c-" in front of a label that starts with "c-" or "u-". Same input
// limits as BridgedHandle.
func (c *lemmyClient) BridgedCommunityHandle(name string) string {
	return bridgedCommunityLabel(name) + ".lemmy.ap." + bridgeHostname()
}

// bridgedCommunityLabel is a community's handle label: the bare label, or
// "c-" in front of a label that would start with "c-" or "u-".
func bridgedCommunityLabel(name string) string {
	label := bridgedLabel(name)
	if strings.HasPrefix(label, "c-") || strings.HasPrefix(label, "u-") {
		return "c-" + label
	}
	return label
}

// bridgedLabel maps a name into the DNS-label alphabet as the minter's
// normalizeLabel does.
func bridgedLabel(name string) string {
	var b strings.Builder
	dash := false
	for _, r := range strings.ToLower(name) {
		switch {
		case (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9'):
			b.WriteRune(r)
			dash = false
		default:
			if !dash {
				b.WriteByte('-')
				dash = true
			}
		}
	}
	return strings.Trim(b.String(), "-")
}

func (c *lemmyClient) RegisterUser(t *testing.T, username string) peer {
	t.Helper()
	return c.h.registerUser(t, username)
}

func (c *lemmyClient) CreateCommunity(t *testing.T, name, title string) lemmyCommunity {
	t.Helper()
	return c.createCommunity(t, name, title)
}

func (c *lemmyClient) EditCommunity(t *testing.T, communityID int, title, description string) {
	t.Helper()
	c.editCommunity(t, communityID, lemmyCommunityEdit{Title: title, Description: description})
}

func (c *lemmyClient) CreatePost(t *testing.T, communityID int, title, body string) lemmyPost {
	t.Helper()
	return c.createPost(t, communityID, title, body)
}

func (c *lemmyClient) CreateLinkPost(t *testing.T, communityID int, title, body, url string) lemmyPost {
	t.Helper()
	return c.createLinkPost(t, communityID, title, body, url)
}

func (c *lemmyClient) EditPost(t *testing.T, postID int, newBody string) {
	t.Helper()
	c.editPost(t, postID, newBody)
}

func (c *lemmyClient) DeletePost(t *testing.T, postID int) {
	t.Helper()
	c.deletePost(t, postID)
}

func (c *lemmyClient) CreateComment(t *testing.T, postID, parentID int, content string) lemmyComment {
	t.Helper()
	return c.createComment(t, postID, parentID, content)
}

func (c *lemmyClient) DeleteComment(t *testing.T, commentID int) {
	t.Helper()
	c.deleteComment(t, commentID)
}

func (c *lemmyClient) VotePost(t *testing.T, postID, score int) {
	t.Helper()
	c.likePost(t, postID, score)
}

func (c *lemmyClient) VoteComment(t *testing.T, commentID, score int) {
	t.Helper()
	c.likeComment(t, commentID, score)
}

func (c *lemmyClient) UploadImage(t *testing.T, filename string, data []byte) string {
	t.Helper()
	return c.uploadImage(t, filename, data)
}

func (c *lemmyClient) CreateImagePost(t *testing.T, communityID int, title, imageURL, altText string, nsfw bool) lemmyPost {
	t.Helper()
	return c.createImagePost(t, communityID, title, imageURL, altText, nsfw)
}

func (c *lemmyClient) ModRemovePost(t *testing.T, postID int, reason string) {
	t.Helper()
	c.removePost(t, postID, true, reason)
}

func (c *lemmyClient) ModRestorePost(t *testing.T, postID int) {
	t.Helper()
	c.removePost(t, postID, false, "")
}

func (c *lemmyClient) SetBio(t *testing.T, bio string) {
	t.Helper()
	c.saveBio(t, bio)
}

func (c *lemmyClient) DeleteAccount(t *testing.T) {
	t.Helper()
	c.deleteAccount(t)
}

// ReadPost reads the community's newest posts through GET /api/v3/post/list.
func (c *lemmyClient) ReadPost(communityID int, title string) (body string, found bool, err error) {
	query := url.Values{
		"community_id": {fmt.Sprint(communityID)},
		"sort":         {"New"},
		"limit":        {"50"},
	}
	var out struct {
		Posts []struct {
			Post struct {
				Name string `json:"name"`
				Body string `json:"body"`
			} `json:"post"`
		} `json:"posts"`
	}
	if err := c.do(http.MethodGet, "/api/v3/post/list?"+query.Encode(), nil, &out); err != nil {
		return "", false, err
	}
	for _, p := range out.Posts {
		if p.Post.Name == title {
			return p.Post.Body, true, nil
		}
	}
	return "", false, nil
}

// ── lemmyPeer implementation: Lemmy 0.19 ───────────────────────────────────

var _ lemmyPeer = (*lemmyClient)(nil)

func (c *lemmyClient) URL() string            { return c.base() }
func (c *lemmyClient) ComposeService() string { return "lemmy" }

func (c *lemmyClient) StopContainer(t *testing.T) {
	t.Helper()
	stopPeerContainer(t, c.ComposeService())
}

func (c *lemmyClient) StartContainer(t *testing.T) {
	t.Helper()
	startPeerContainer(t, c.ComposeService(), c.base())
}

func (c *lemmyClient) RegisterLemmyUser(t *testing.T, username string) lemmyPeer {
	t.Helper()
	return c.h.registerUser(t, username)
}

func (c *lemmyClient) CreateCommunityWith(t *testing.T, name, title string, options lemmyCommunityOptions) lemmyCommunity {
	t.Helper()
	return c.createCommunityWith(t, name, title, options)
}

func (c *lemmyClient) Person(t *testing.T, username string) lemmyPerson {
	t.Helper()
	return c.person(t, username)
}

func (c *lemmyClient) SiteActorID(t *testing.T) string {
	t.Helper()
	return c.siteActorID(t)
}

func (c *lemmyClient) BanFromSite(t *testing.T, personID int, reason string) {
	t.Helper()
	c.banFromSite(t, personID, reason)
}

func (c *lemmyClient) PurgePost(t *testing.T, postID int, reason string) {
	t.Helper()
	c.purgePost(t, postID, reason)
}

func (c *lemmyClient) RemoveComment(t *testing.T, commentID int, removed bool, reason string) {
	t.Helper()
	c.removeComment(t, commentID, removed, reason)
}

func (c *lemmyClient) AwaitContentFlag(t *testing.T, kind string, id int, flag string, want bool, when string) {
	t.Helper()
	c.awaitContentFlag(t, kind, id, flag, want, when)
}

func (c *lemmyClient) AwaitPostID(t *testing.T, communityID int, title string) int {
	t.Helper()
	return c.awaitPostID(t, communityID, title)
}

func (c *lemmyClient) AwaitCommentID(t *testing.T, postID int, body string) int {
	t.Helper()
	return c.awaitCommentID(t, postID, body)
}

// awaitPostID polls the community's post list on the client's Lemmy until the
// post titled title is there and returns its id on that instance.
func (c *lemmyClient) awaitPostID(t *testing.T, communityID int, title string) int {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	for {
		query := url.Values{"community_id": {fmt.Sprint(communityID)}, "sort": {"New"}, "limit": {"50"}}
		var out struct {
			Posts []struct {
				Post struct {
					ID   int    `json:"id"`
					Name string `json:"name"`
				} `json:"post"`
			} `json:"posts"`
		}
		err := c.do(http.MethodGet, "/api/v3/post/list?"+query.Encode(), nil, &out)
		if err == nil {
			for _, p := range out.Posts {
				if p.Post.Name == title {
					return p.Post.ID
				}
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("post %q never listed in community %d on Lemmy %s within %s (last error: %v)",
				title, communityID, c.base(), eventTimeout, err)
		}
		time.Sleep(time.Second)
	}
}

// awaitCommentID polls a post's comments on the client's Lemmy until one whose
// content contains body arrives and returns its id on that instance.
func (c *lemmyClient) awaitCommentID(t *testing.T, postID int, body string) int {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	for {
		// type_=All: without it Lemmy falls back to the user's default listing
		// type (Local), which hides comments from other instances.
		query := url.Values{"post_id": {fmt.Sprint(postID)}, "sort": {"New"}, "limit": {"50"}, "type_": {"All"}}
		var out struct {
			Comments []struct {
				Comment struct {
					ID      int    `json:"id"`
					Content string `json:"content"`
				} `json:"comment"`
			} `json:"comments"`
		}
		err := c.do(http.MethodGet, "/api/v3/comment/list?"+query.Encode(), nil, &out)
		if err == nil {
			for _, c := range out.Comments {
				if strings.Contains(c.Comment.Content, body) {
					return c.Comment.ID
				}
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("comment %q never reached post %d on Lemmy %s within %s (last error: %v)",
				body, postID, c.base(), eventTimeout, err)
		}
		time.Sleep(time.Second)
	}
}

// BanFromCommunity is a MODERATOR action: ban (or, with ban false, unban)
// personID from communityID without removing their content. Lemmy federates
// it to the community's followers as an Announce{Block} (Announce{Undo{Block}}
// for the unban).
func (c *lemmyClient) BanFromCommunity(t *testing.T, communityID, personID int, ban bool, reason string) {
	t.Helper()
	body := map[string]any{
		"community_id": communityID, "person_id": personID, "ban": ban, "remove_data": false,
	}
	if reason != "" {
		body["reason"] = reason
	}
	if err := c.do(http.MethodPost, "/api/v3/community/ban_user", body, nil); err != nil {
		t.Fatalf("community-ban (ban=%v) person %d from community %d: %v", ban, personID, communityID, err)
	}
}

// AwaitPostCreatorID polls the community's post list until the post
// titled title is there and returns its creator's Lemmy person id.
func (c *lemmyClient) AwaitPostCreatorID(t *testing.T, communityID int, title string) int {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	for {
		query := url.Values{"community_id": {fmt.Sprint(communityID)}, "sort": {"New"}, "limit": {"50"}}
		var out struct {
			Posts []struct {
				Post struct {
					Name string `json:"name"`
				} `json:"post"`
				Creator struct {
					ID int `json:"id"`
				} `json:"creator"`
			} `json:"posts"`
		}
		err := c.do(http.MethodGet, "/api/v3/post/list?"+query.Encode(), nil, &out)
		if err == nil {
			for _, p := range out.Posts {
				if p.Post.Name == title && p.Creator.ID != 0 {
					return p.Creator.ID
				}
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("post %q never listed with a creator in Lemmy community %d within %s (last error: %v)",
				title, communityID, eventTimeout, err)
		}
		time.Sleep(time.Second)
	}
}

// remoteFollowers is how many accounts of other instances follow the
// community on the client's Lemmy. Tidepool's service actor is the only one
// that follows a community the test created.
func (c *lemmyClient) remoteFollowers(communityID int) (int, error) {
	var out struct {
		CommunityView struct {
			Counts struct {
				Subscribers      *int `json:"subscribers"`
				SubscribersLocal *int `json:"subscribers_local"`
			} `json:"counts"`
		} `json:"community_view"`
	}
	if err := c.do(http.MethodGet, fmt.Sprintf("/api/v3/community?id=%d", communityID), nil, &out); err != nil {
		return 0, err
	}
	counts := out.CommunityView.Counts
	if counts.Subscribers == nil || counts.SubscribersLocal == nil {
		return 0, fmt.Errorf("community %d view carries no subscribers/subscribers_local counts", communityID)
	}
	return *counts.Subscribers - *counts.SubscribersLocal, nil
}

// AwaitRemoteFollowers polls Lemmy until the community has want remote
// followers.
func (c *lemmyClient) AwaitRemoteFollowers(t *testing.T, communityID, want int, when string) {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	var last string
	for {
		got, err := c.remoteFollowers(communityID)
		switch {
		case err != nil:
			last = "error: " + err.Error()
		case got == want:
			return
		default:
			last = fmt.Sprintf("%d remote followers", got)
		}
		if time.Now().After(deadline) {
			t.Fatalf("Lemmy community %d %s never had %d remote followers within %s (last: %s)",
				communityID, when, want, eventTimeout, last)
		}
		time.Sleep(time.Second)
	}
}

// RequireContentFlag reads the post or comment once and fails unless its flag
// ("deleted" or "removed") is want. Use it only after a barrier that proves
// the change it rules out would already have landed.
func (c *lemmyClient) RequireContentFlag(t *testing.T, kind string, id int, flag string, want bool, when string) {
	t.Helper()
	flags, err := c.contentFlags(kind, id)
	if err != nil {
		t.Fatalf("read %s %d on Lemmy %s %s: %v", kind, id, c.base(), when, err)
	}
	var got bool
	switch flag {
	case "deleted":
		got = flags.Deleted
	case "removed":
		got = flags.Removed
	default:
		t.Fatalf("unknown Lemmy content flag %q", flag)
	}
	if got != want {
		t.Errorf("%s %d on Lemmy %s has %s = %v %s, want %v", kind, id, c.base(), flag, got, when, want)
	}
}

// lemmyContentFlags are the deletion flags Lemmy keeps on a post or comment:
// deleted by its creator, removed by a moderator.
type lemmyContentFlags struct {
	Deleted bool `json:"deleted"`
	Removed bool `json:"removed"`
}

// contentFlags reads the flags of the post or comment (kind "post" or
// "comment") with the given id on the client's Lemmy.
func (c *lemmyClient) contentFlags(kind string, id int) (lemmyContentFlags, error) {
	var out struct {
		PostView struct {
			Post lemmyContentFlags `json:"post"`
		} `json:"post_view"`
		CommentView struct {
			Comment lemmyContentFlags `json:"comment"`
		} `json:"comment_view"`
	}
	switch kind {
	case "post", "comment":
	default:
		return lemmyContentFlags{}, fmt.Errorf("unknown Lemmy content kind %q", kind)
	}
	if err := c.do(http.MethodGet, fmt.Sprintf("/api/v3/%s?id=%d", kind, id), nil, &out); err != nil {
		return lemmyContentFlags{}, err
	}
	if kind == "post" {
		return out.PostView.Post, nil
	}
	return out.CommentView.Comment, nil
}

// awaitContentFlag polls the post or comment on the client's Lemmy until its
// flag ("deleted" or "removed") is want.
func (c *lemmyClient) awaitContentFlag(t *testing.T, kind string, id int, flag string, want bool, when string) {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	var last string
	for {
		flags, err := c.contentFlags(kind, id)
		if err != nil {
			last = "error: " + err.Error()
		} else {
			var got bool
			switch flag {
			case "deleted":
				got = flags.Deleted
			case "removed":
				got = flags.Removed
			default:
				t.Fatalf("unknown Lemmy content flag %q", flag)
			}
			if got == want {
				return
			}
			last = fmt.Sprintf("%+v", flags)
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s %d on Lemmy %s never had %s = %v %s within %s (last: %s)",
				kind, id, c.base(), flag, want, when, eventTimeout, last)
		}
		time.Sleep(time.Second)
	}
}

// postAPID reads the ActivityPub id Lemmy stored for a post: for a native
// post it is the Tidepool object id.
func (c *lemmyClient) postAPID(t *testing.T, postID int) string {
	t.Helper()
	var out struct {
		PostView struct {
			Post struct {
				APID string `json:"ap_id"`
			} `json:"post"`
		} `json:"post_view"`
	}
	if err := c.do(http.MethodGet, fmt.Sprintf("/api/v3/post?id=%d", postID), nil, &out); err != nil {
		t.Fatalf("read post %d on Lemmy %s: %v", postID, c.base(), err)
	}
	if out.PostView.Post.APID == "" {
		t.Fatalf("post %d on Lemmy %s has no ap_id", postID, c.base())
	}
	return out.PostView.Post.APID
}

// resolveCommunity resolves a community handle (!name@host) on the client's
// Lemmy, polling until the instance has fetched it, and returns its local id.
func (c *lemmyClient) resolveCommunity(t *testing.T, handle string) int {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	var last string
	for {
		var out struct {
			Community *struct {
				Community struct {
					ID int `json:"id"`
				} `json:"community"`
			} `json:"community"`
		}
		err := c.do(http.MethodGet, "/api/v3/resolve_object?q="+url.QueryEscape(handle), nil, &out)
		switch {
		case err != nil:
			last = "error: " + err.Error()
		case out.Community == nil || out.Community.Community.ID == 0:
			last = "resolved, but not to a community"
		default:
			return out.Community.Community.ID
		}
		if time.Now().After(deadline) {
			t.Fatalf("Lemmy %s never resolved %s within %s (last: %s)", c.base(), handle, eventTimeout, last)
		}
		time.Sleep(time.Second)
	}
}

// resolveCommunityByName looks a remote community up by name@host through
// Lemmy's typed community lookup (GET /api/v3/community?name=), polling until
// the instance has fetched it, and returns its local id and the actor_id
// Lemmy stored for it. Unlike resolve_object, the typed lookup WebFingers the
// name as a community only: Lemmy 0.19 dereferences each WebFinger link as a
// Group and skips a Person sharing the name (crates/apub/src/api/
// read_community.rs get_community -> crates/apub/src/fetcher/mod.rs
// resolve_actor_identifier::<ApubCommunity, Community>).
func (c *lemmyClient) resolveCommunityByName(t *testing.T, identifier string) lemmyCommunityActor {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	var last string
	for {
		var out struct {
			CommunityView struct {
				Community lemmyCommunityActor `json:"community"`
			} `json:"community_view"`
		}
		err := c.do(http.MethodGet, "/api/v3/community?name="+url.QueryEscape(identifier), nil, &out)
		switch {
		case err != nil:
			last = "error: " + err.Error()
		case out.CommunityView.Community.ID == 0:
			last = "answered without a community"
		default:
			return out.CommunityView.Community
		}
		if time.Now().After(deadline) {
			t.Fatalf("Lemmy %s never found community %s within %s (last: %s)", c.base(), identifier, eventTimeout, last)
		}
		time.Sleep(time.Second)
	}
}

// lemmyCommunityActor is a community as Lemmy stores it: its local id and
// its ActivityPub actor id.
type lemmyCommunityActor struct {
	ID      int    `json:"id"`
	ActorID string `json:"actor_id"`
}

// resolvePersonByName looks a remote person up by name@host through Lemmy's
// typed person lookup (GET /api/v3/user?username=), polling until the
// instance has fetched it, and returns its local id and the actor_id Lemmy
// stored for it. The typed lookup WebFingers the name as a person only
// (crates/apub/src/api/read_person.rs read_person ->
// resolve_actor_identifier::<ApubPerson, Person>).
func (c *lemmyClient) resolvePersonByName(t *testing.T, identifier string) lemmyPerson {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	var last string
	for {
		var out struct {
			PersonView struct {
				Person struct {
					ID      int    `json:"id"`
					ActorID string `json:"actor_id"`
				} `json:"person"`
			} `json:"person_view"`
		}
		err := c.do(http.MethodGet, "/api/v3/user?username="+url.QueryEscape(identifier), nil, &out)
		switch {
		case err != nil:
			last = "error: " + err.Error()
		case out.PersonView.Person.ID == 0:
			last = "answered without a person"
		default:
			return lemmyPerson{ID: out.PersonView.Person.ID, ActorID: out.PersonView.Person.ActorID}
		}
		if time.Now().After(deadline) {
			t.Fatalf("Lemmy %s never found person %s within %s (last: %s)", c.base(), identifier, eventTimeout, last)
		}
		time.Sleep(time.Second)
	}
}

// awaitCommunityModerators polls Lemmy's community view (GET
// /api/v3/community?id=) until its moderators' actor_ids are exactly want,
// in any order and with no other entry, and fails naming the last list
// seen. Lemmy fetches a remote community's moderators collection in a
// background task after storing the community itself, so the list fills in
// after the community lookup returns.
func (c *lemmyClient) awaitCommunityModerators(t *testing.T, communityID int, want []string) {
	t.Helper()
	wantSorted := slices.Sorted(slices.Values(want))
	deadline := time.Now().Add(eventTimeout)
	var last string
	for {
		var out struct {
			Moderators []struct {
				Moderator struct {
					ActorID string `json:"actor_id"`
				} `json:"moderator"`
			} `json:"moderators"`
		}
		err := c.do(http.MethodGet, fmt.Sprintf("/api/v3/community?id=%d", communityID), nil, &out)
		if err != nil {
			last = "error: " + err.Error()
		} else {
			got := make([]string, 0, len(out.Moderators))
			for _, moderator := range out.Moderators {
				got = append(got, moderator.Moderator.ActorID)
			}
			if slices.Equal(slices.Sorted(slices.Values(got)), wantSorted) {
				return
			}
			last = fmt.Sprintf("moderators %v", got)
		}
		if time.Now().After(deadline) {
			t.Fatalf("community %d on Lemmy %s never listed moderators %v within %s (last: %s)",
				communityID, c.base(), want, eventTimeout, last)
		}
		time.Sleep(time.Second)
	}
}

// followCommunity follows a community as the client's user and polls until
// the community's instance accepted the follow.
func (c *lemmyClient) followCommunity(t *testing.T, communityID int) {
	t.Helper()
	c.sendFollow(t, communityID)
	deadline := time.Now().Add(eventTimeout)
	for {
		subscribed, last := c.followState(communityID)
		if subscribed {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("follow of community %d on Lemmy %s was never accepted within %s (last: %s)",
				communityID, c.base(), eventTimeout, last)
		}
		time.Sleep(time.Second)
	}
}

// followHostedGroup is followCommunity for a Coves-hosted community whose
// Group actor id is groupActorID, so its Follow goes to Tidepool. Lemmy
// 0.19's federation queue skips every activity queued before its worker for
// an instance first starts, and a first follow of a community on an instance
// this Lemmy has never sent to is queued just before that worker spawns. So
// a follow still Pending after 10 seconds is checked against Tidepool's
// inbox: when Tidepool never recorded the Follow it is sent once more (a
// fresh Follow id); when Tidepool did record it, nothing is re-sent, and a
// follow that then stays Pending fails as a lost Accept, not as the race.
func (c *lemmyClient) followHostedGroup(t *testing.T, communityID int, groupActorID string) {
	t.Helper()
	actorID := c.myActorID(t)
	db := openTidepoolDB(t)
	c.sendFollow(t, communityID)
	deadline := time.Now().Add(eventTimeout)
	checkAt := time.Now().Add(10 * time.Second)
	checked, resent := false, false
	for {
		subscribed, last := c.followState(communityID)
		if subscribed {
			return
		}
		if !checked && last == "subscribed = Pending" && time.Now().After(checkAt) {
			checked = true
			if !tidepoolReceivedFollow(t, db, actorID, groupActorID) {
				t.Logf("Tidepool never received %s's Follow of %s; sending it once more (Lemmy first-contact race)",
					actorID, groupActorID)
				c.sendFollow(t, communityID)
				resent = true
			}
		}
		if time.Now().After(deadline) {
			if tidepoolReceivedFollow(t, db, actorID, groupActorID) {
				t.Fatalf("Tidepool received %s's Follow of %s, but Lemmy %s never showed it accepted within %s (last: %s): the Accept was lost, cancelled or never sent",
					actorID, groupActorID, c.base(), eventTimeout, last)
			}
			t.Fatalf("Tidepool never received a Follow of %s from %s within %s (re-sent: %t; Lemmy last: %s)",
				groupActorID, actorID, eventTimeout, resent, last)
		}
		time.Sleep(time.Second)
	}
}

// sendFollow asks Lemmy to follow communityID as the client's user.
func (c *lemmyClient) sendFollow(t *testing.T, communityID int) {
	t.Helper()
	if err := c.do(http.MethodPost, "/api/v3/community/follow",
		map[string]any{"community_id": communityID, "follow": true}, nil); err != nil {
		t.Fatalf("follow community %d on Lemmy %s: %v", communityID, c.base(), err)
	}
}

// followState reads whether the client's user is subscribed to communityID,
// with a description of the last state read.
func (c *lemmyClient) followState(communityID int) (bool, string) {
	var out struct {
		CommunityView struct {
			Subscribed string `json:"subscribed"`
		} `json:"community_view"`
	}
	if err := c.do(http.MethodGet, fmt.Sprintf("/api/v3/community?id=%d", communityID), nil, &out); err != nil {
		return false, "error: " + err.Error()
	}
	return out.CommunityView.Subscribed == "Subscribed", "subscribed = " + out.CommunityView.Subscribed
}

// myActorID is the AP actor id of the client's user.
func (c *lemmyClient) myActorID(t *testing.T) string {
	t.Helper()
	var out struct {
		MyUser struct {
			LocalUserView struct {
				Person struct {
					ActorID string `json:"actor_id"`
				} `json:"person"`
			} `json:"local_user_view"`
		} `json:"my_user"`
	}
	if err := c.do(http.MethodGet, "/api/v3/site", nil, &out); err != nil {
		t.Fatalf("read the signed-in user on Lemmy %s: %v", c.base(), err)
	}
	if out.MyUser.LocalUserView.Person.ActorID == "" {
		t.Fatalf("Lemmy %s reported no signed-in user", c.base())
	}
	return out.MyUser.LocalUserView.Person.ActorID
}

// tidepoolReceivedFollow reports whether Tidepool's inbox recorded a Follow of
// groupActorID by actorID.
func tidepoolReceivedFollow(t *testing.T, db *sql.DB, actorID, groupActorID string) bool {
	t.Helper()
	var received bool
	if err := db.QueryRowContext(t.Context(), `
		SELECT EXISTS (
			SELECT 1 FROM inbox_events
			WHERE type = 'Follow' AND actor_id = $1
			  AND convert_from(payload, 'UTF8')::jsonb->>'object' = $2)`,
		actorID, groupActorID).Scan(&received); err != nil {
		t.Fatalf("read Tidepool's inbox for %s's Follow: %v", actorID, err)
	}
	return received
}

// HideCommunity sets a community's hidden flag (admin only).
func (c *lemmyClient) HideCommunity(communityID int, hidden bool) error {
	return c.do(http.MethodPut, "/api/v3/community/hide",
		map[string]any{"community_id": communityID, "hidden": hidden}, nil)
}

// FeaturePostLocal pins or unpins a post to the top of the instance (admin
// only), which puts it first in the local post list whatever its age.
func (c *lemmyClient) FeaturePostLocal(postID int, featured bool) error {
	return c.do(http.MethodPost, "/api/v3/post/feature",
		map[string]any{"post_id": postID, "featured": featured, "feature_type": "Local"}, nil)
}

// lemmyPostFields is the subset of a Lemmy post this suite asserts on.
type lemmyPostFields struct {
	CreatorAvatar  string `json:"-"`
	ID             int    `json:"id"`
	Name           string `json:"name"`
	Body           string `json:"body"`
	URL            string `json:"url"`
	AltText        string `json:"alt_text"`
	URLContentType string `json:"url_content_type"`
	ThumbnailURL   string `json:"thumbnail_url"`
}

// PostByTitle reads the community's newest posts from Lemmy once and
// returns the post titled title. found is false with a nil err only when Lemmy
// answered and the post is not there.
func (c *lemmyClient) PostByTitle(communityID int, title string) (post lemmyPostFields, found bool, err error) {
	query := url.Values{
		"community_id": {fmt.Sprint(communityID)},
		"sort":         {"New"},
		"limit":        {"50"},
	}
	var out struct {
		Posts []struct {
			Post    lemmyPostFields `json:"post"`
			Creator struct {
				Avatar string `json:"avatar"`
			} `json:"creator"`
		} `json:"posts"`
	}
	if err := c.do(http.MethodGet, "/api/v3/post/list?"+query.Encode(), nil, &out); err != nil {
		return lemmyPostFields{}, false, err
	}
	for _, p := range out.Posts {
		if p.Post.Name == title {
			p.Post.CreatorAvatar = p.Creator.Avatar
			return p.Post, true, nil
		}
	}
	return lemmyPostFields{}, false, nil
}

// AwaitCommentContaining polls the community's comments on Lemmy until
// one whose content contains marker arrives, and returns its content.
func (c *lemmyClient) AwaitCommentContaining(t *testing.T, communityID int, marker, commentURI string) string {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	var lastErr error
	for {
		query := url.Values{
			"community_id": {fmt.Sprint(communityID)},
			"sort":         {"New"},
			"type_":        {"All"},
			"limit":        {"50"},
		}
		var out struct {
			Comments []struct {
				Comment struct {
					Content string `json:"content"`
				} `json:"comment"`
			} `json:"comments"`
		}
		lastErr = c.do(http.MethodGet, "/api/v3/comment/list?"+query.Encode(), nil, &out)
		if lastErr == nil {
			for _, c := range out.Comments {
				if strings.Contains(c.Comment.Content, marker) {
					return c.Comment.Content
				}
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("no comment containing %q (%s) reached Lemmy community %d within %s (last list error: %v)",
				marker, commentURI, communityID, eventTimeout, lastErr)
		}
		time.Sleep(time.Second)
	}
}

// AwaitCommentByContent polls the community's comments on Lemmy until one
// with exactly content arrives, and returns its Lemmy id.
func (c *lemmyClient) AwaitCommentByContent(t *testing.T, communityID int, content, commentURI string) int {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	var lastErr error
	for {
		query := url.Values{
			"community_id": {fmt.Sprint(communityID)},
			"sort":         {"New"},
			"type_":        {"All"},
			"limit":        {"50"},
		}
		var out struct {
			Comments []struct {
				Comment struct {
					ID      int    `json:"id"`
					Content string `json:"content"`
				} `json:"comment"`
			} `json:"comments"`
		}
		lastErr = c.do(http.MethodGet, "/api/v3/comment/list?"+query.Encode(), nil, &out)
		if lastErr == nil {
			for _, c := range out.Comments {
				if c.Comment.Content == content {
					return c.Comment.ID
				}
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("comment %s (%q) never reached Lemmy community %d within %s (last list error: %v)",
				commentURI, content, communityID, eventTimeout, lastErr)
		}
		time.Sleep(time.Second)
	}
}

// CommentContent reads one comment's stored content from Lemmy.
func (c *lemmyClient) CommentContent(commentID int) (string, error) {
	var out struct {
		CommentView struct {
			Comment struct {
				Content string `json:"content"`
			} `json:"comment"`
		} `json:"comment_view"`
	}
	if err := c.do(http.MethodGet, fmt.Sprintf("/api/v3/comment?id=%d", commentID), nil, &out); err != nil {
		return "", err
	}
	return out.CommentView.Comment.Content, nil
}

// CommentParentID reads a comment's parent comment id from its Lemmy path.
func (c *lemmyClient) CommentParentID(commentID int) (int, error) {
	var out struct {
		CommentView struct {
			Comment struct {
				Path string `json:"path"`
			} `json:"comment"`
		} `json:"comment_view"`
	}
	if err := c.do(http.MethodGet, fmt.Sprintf("/api/v3/comment?id=%d", commentID), nil, &out); err != nil {
		return 0, err
	}
	return commentParentFromPath(out.CommentView.Comment.Path)
}

// CommentIDByContent reads the community's newest comments on Lemmy once and
// returns the id of the one with exactly content.
func (c *lemmyClient) CommentIDByContent(communityID int, content string) (id int, found bool, err error) {
	query := url.Values{
		"community_id": {fmt.Sprint(communityID)},
		"sort":         {"New"},
		"type_":        {"All"},
		"limit":        {"50"},
	}
	var out struct {
		Comments []struct {
			Comment struct {
				ID      int    `json:"id"`
				Content string `json:"content"`
			} `json:"comment"`
		} `json:"comments"`
	}
	if err := c.do(http.MethodGet, "/api/v3/comment/list?"+query.Encode(), nil, &out); err != nil {
		return 0, false, err
	}
	for _, comment := range out.Comments {
		if comment.Comment.Content == content {
			return comment.Comment.ID, true, nil
		}
	}
	return 0, false, nil
}

// PostScore reads a post's score from Lemmy's post aggregates.
func (c *lemmyClient) PostScore(postID int) (int, error) {
	var out struct {
		PostView struct {
			Counts struct {
				Score int `json:"score"`
			} `json:"counts"`
		} `json:"post_view"`
	}
	if err := c.do(http.MethodGet, fmt.Sprintf("/api/v3/post?id=%d", postID), nil, &out); err != nil {
		return 0, err
	}
	return out.PostView.Counts.Score, nil
}

// PostRemovalLog reads the post's ModRemovePost modlog entries (GET
// /api/v3/modlog; lemmy crates/api/src/site/mod_log.rs). Lemmy logs a
// federated removal or restore under the activity's actor (lemmy
// crates/apub/src/activities/deletion/delete.rs:142-145, undo_delete.rs:123-126)
// and names the moderator only to an admin or moderator while
// hide_modlog_mod_names is on (mod_log.rs:50), so read it as the lane's admin.
func (c *lemmyClient) PostRemovalLog(postID int) ([]peerPostRemoval, error) {
	var out lemmyModlogRemovedPosts
	if err := c.do(http.MethodGet, fmt.Sprintf("/api/v3/modlog?type_=ModRemovePost&post_id=%d", postID), nil, &out); err != nil {
		return nil, err
	}
	return out.removals(), nil
}

// CommunityBanLog reads the person's ModBanFromCommunity modlog entries in
// the community (GET /api/v3/modlog with community_id and other_person_id;
// lemmy crates/api_common/src/site.rs:124-133,
// crates/db_views_moderator/src/mod_ban_from_community_view.rs:49-55). Lemmy
// logs a federated Block or Undo Block under the activity's actor (lemmy
// crates/apub/src/activities/block/block_user.rs:161, :214-222,
// undo_block_user.rs:102, :136-144) and names the moderator only to an admin
// or moderator while hide_modlog_mod_names is on (crates/api/src/site/mod_log.rs:50),
// so read it as the lane's admin.
func (c *lemmyClient) CommunityBanLog(communityID, personID int) ([]peerCommunityBan, error) {
	var out lemmyModlogBannedFromCommunity
	if err := c.do(http.MethodGet, fmt.Sprintf("/api/v3/modlog?type_=ModBanFromCommunity&community_id=%d&other_person_id=%d",
		communityID, personID), nil, &out); err != nil {
		return nil, err
	}
	return out.bans(), nil
}

// CommentCreatorBannedFromCommunity reads comment_view.creator_banned_from_community
// (GET /api/v3/comment; lemmy crates/db_views/src/structs.rs:61-67), which
// Lemmy computes from the community_person_ban rows a Block adds and an Undo
// Block deletes (crates/db_views/src/comment_view.rs:48-54).
func (c *lemmyClient) CommentCreatorBannedFromCommunity(commentID int) (bool, error) {
	var out struct {
		CommentView struct {
			CreatorBannedFromCommunity *bool `json:"creator_banned_from_community"`
		} `json:"comment_view"`
	}
	if err := c.do(http.MethodGet, fmt.Sprintf("/api/v3/comment?id=%d", commentID), nil, &out); err != nil {
		return false, err
	}
	if out.CommentView.CreatorBannedFromCommunity == nil {
		return false, fmt.Errorf("comment %d view carries no creator_banned_from_community", commentID)
	}
	return *out.CommentView.CreatorBannedFromCommunity, nil
}

// LockComment has no Lemmy 0.19 route: the /api/v3/comment scope has no
// /lock (lemmy src/api_routes_http.rs:235-251).
func (c *lemmyClient) LockComment(t *testing.T, commentID int, locked bool, reason string) {
	t.Helper()
	t.Fatalf("lock comment %d: not supported on lemmy019 (lemmy src/api_routes_http.rs:235-251 has no /comment/lock)", commentID)
}

// WarnPost has no Lemmy 0.19 route: the /api/v3/post scope has no /warn
// (lemmy src/api_routes_http.rs:207-224).
func (c *lemmyClient) WarnPost(t *testing.T, postID int, reason string) {
	t.Helper()
	t.Fatalf("warn post %d: not supported on lemmy019 (lemmy src/api_routes_http.rs:207-224 has no /post/warn)", postID)
}
