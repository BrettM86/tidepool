//go:build e2e

package e2e

import (
	"bytes"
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

// ── Lemmy HTTP API client (v4, lemmy 1.0) ──────────────────────────────────

type lemmy10Client struct {
	h   *harness
	jwt string
	// password is kept so DeleteAccount can re-authenticate (DELETE
	// /api/v4/account requires it).
	password string
}

var _ lemmyPeer = (*lemmy10Client)(nil)

// do issues one JSON API call against the Lemmy 1.0 peer with the client's
// bearer token.
func (c *lemmy10Client) do(method, path string, body, out any) error {
	var reqBody io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return err
		}
		reqBody = bytes.NewReader(raw)
	}
	req, err := http.NewRequest(method, lemmy10URL()+path, reqBody)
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
		return fmt.Errorf("lemmy10 %s %s: status %d: %s", method, path, resp.StatusCode, truncate(raw, 300))
	}
	if out != nil {
		if err := json.Unmarshal(raw, out); err != nil {
			return fmt.Errorf("lemmy10 %s %s: decode: %w (%s)", method, path, err, truncate(raw, 200))
		}
	}
	return nil
}

// login logs in through POST /api/v4/account/auth/login and keeps the jwt.
func (c *lemmy10Client) login(user, password string) error {
	var out struct {
		JWT string `json:"jwt"`
	}
	err := c.do(http.MethodPost, "/api/v4/account/auth/login",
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

// lemmy10AllowedInstances are the hosts the Lemmy 1.0 peer federates with:
// the bridge and coves-users, AP_USER_ORIGIN's host
// (docker-compose.e2e.yml), under which native Coves authors' Person actors
// are served. Lemmy then federates ONLY with them, which doubles as a guard
// against accidental external federation.
var lemmy10AllowedInstances = []string{"tidepool", "coves-users"}

// lemmy10RelaxedRateLimit is the max_requests (per 1-second interval) the
// lane sets for every Lemmy 1.0 rate limit bucket, so the suite's bursts of
// registrations, posts and comments are never throttled.
const lemmy10RelaxedRateLimit = 10000

// setupLemmy10Site logs in the Lemmy 1.0 setup admin (lemmy10.hjson) and
// applies the site settings the suite needs: open registration, federation
// on, relaxed rate limits, and the bridge's hosts allowlisted. Captcha needs
// no setting: Lemmy 1.0 offers one only through a captcha plugin
// (lemmy-1.0 crates/api/api_crud/src/site/read.rs:74), and the lane loads
// none. An allowlist entry is added only when missing, because adding an
// allowed instance twice fails (the allowlist's key is the instance id), and
// the suite reruns against a long-lived stack.
func (h *harness) setupLemmy10Site() error {
	admin := &lemmy10Client{h: h}
	if err := admin.login(lemmyAdminUsername, lemmyAdminPassword); err != nil {
		return fmt.Errorf("admin login: %w", err)
	}

	body := map[string]any{
		"registration_mode":  "open",
		"federation_enabled": true,
		// Lemmy 1.0 defaults image_mode to ProxyAllImages
		// (lemmy-1.0 migrations/2026-03-03-211442-0000_move_config_pictrs_to_db/up.sql:9),
		// which rewrites every markdown image and post url to its own
		// /api/v4/image/proxy. Lemmy 0.19's default is StoreLinkPreviews
		// (lemmy crates/utils/src/settings/structs.rs:121-122), the mode the
		// scenarios read stored bodies under, so the lane sets it.
		"image_mode": "store_link_previews",
	}
	for _, bucket := range []string{"message", "post", "register", "image", "comment", "search"} {
		body["rate_limit_"+bucket+"_max_requests"] = lemmy10RelaxedRateLimit
		body["rate_limit_"+bucket+"_interval_seconds"] = 1
	}
	if err := admin.do(http.MethodPut, "/api/v4/site", body, nil); err != nil {
		return fmt.Errorf("edit site: %w", err)
	}

	var allowed struct {
		Items []struct {
			Instance struct {
				Domain string `json:"domain"`
			} `json:"instance"`
		} `json:"items"`
	}
	if err := admin.do(http.MethodGet, "/api/v4/federated_instances?kind=allowed&limit=50", nil, &allowed); err != nil {
		return fmt.Errorf("list allowed instances: %w", err)
	}
	var allowedDomains []string
	for _, item := range allowed.Items {
		allowedDomains = append(allowedDomains, item.Instance.Domain)
	}
	for _, instance := range lemmy10AllowedInstances {
		if slices.Contains(allowedDomains, instance) {
			continue
		}
		request := map[string]any{"instance": instance, "allow": true, "reason": "tidepool e2e: federate with the bridge only"}
		if err := admin.do(http.MethodPost, "/api/v4/admin/instance/allow", request, nil); err != nil {
			return fmt.Errorf("allow instance %s: %w", instance, err)
		}
	}
	lemmy10AdminJWT = admin.jwt
	return nil
}

// lemmy10InternalOrigin is the Lemmy 1.0 peer's origin as seen inside the
// compose network, where its AP ids live. LOCAL-ONLY by construction.
func lemmy10InternalOrigin() string {
	return envOr("LEMMY10_E2E_INTERNAL_ORIGIN", "http://lemmy10")
}

// lemmy10Hostname is the bare host of the Lemmy 1.0 peer's AP ids ("lemmy10"
// in compose).
func lemmy10Hostname(t *testing.T) string {
	t.Helper()
	u, err := url.Parse(lemmy10InternalOrigin())
	if err != nil || u.Hostname() == "" {
		t.Fatalf("LEMMY10_E2E_INTERNAL_ORIGIN %q has no hostname (err=%v)", lemmy10InternalOrigin(), err)
	}
	return u.Hostname()
}

// ── peer implementation: Lemmy 1.0 ─────────────────────────────────────────

// lemmy10NameLimit is Lemmy 1.0's fixed actor name length limit
// (ACTOR_NAME_MAX_LENGTH, lemmy-1.0 crates/utils/src/utils/validation.rs:28);
// 1.0 dropped the per-site actor_name_max_length setting.
const lemmy10NameLimit = 20

func (c *lemmy10Client) Name() string             { return "lemmy10" }
func (c *lemmy10Client) Host(t *testing.T) string { t.Helper(); return lemmy10Hostname(t) }
func (c *lemmy10Client) NameLimit() int           { return lemmy10NameLimit }

// BridgedHandle predicts the bridge handle (label.lemmy10.ap.BRIDGE_HOSTNAME)
// of a uniqueName-generated Lemmy 1.0 username, with the same label rules and
// input limits as the Lemmy 0.19 client's BridgedHandle: the minter's
// instance segment is the lowercased AP id host (internal/identity/minter.go
// handleLabels).
func (c *lemmy10Client) BridgedHandle(username string) string {
	label := bridgedLabel(username)
	if strings.HasPrefix(label, "c-") {
		label = "u-" + label
	}
	return label + ".lemmy10.ap." + bridgeHostname()
}

// BridgedCommunityHandle predicts a bridged Lemmy 1.0 community's handle.
func (c *lemmy10Client) BridgedCommunityHandle(name string) string {
	return bridgedCommunityLabel(name) + ".lemmy10.ap." + bridgeHostname()
}

// RegisterUser creates a fresh account through POST
// /api/v4/account/auth/register and returns it logged in.
func (c *lemmy10Client) RegisterUser(t *testing.T, username string) peer {
	t.Helper()
	return c.registerUser(t, username)
}

// registerUser registers username with show_nsfw on, as the Lemmy 0.19
// client does. The password is kept for DeleteAccount, which re-authenticates.
func (c *lemmy10Client) registerUser(t *testing.T, username string) *lemmy10Client {
	t.Helper()
	user := &lemmy10Client{h: c.h}
	password := "password_" + username
	var out struct {
		JWT string `json:"jwt"`
	}
	err := user.do(http.MethodPost, "/api/v4/account/auth/register", map[string]any{
		"username":        username,
		"password":        password,
		"password_verify": password,
		"show_nsfw":       true,
	}, &out)
	if err != nil {
		t.Fatalf("register lemmy10 user %s: %v", username, err)
	}
	if out.JWT == "" {
		t.Fatalf("register lemmy10 user %s: no jwt in response (site requires verification?)", username)
	}
	user.jwt = out.JWT
	user.password = password
	return user
}

func (c *lemmy10Client) CreateCommunity(t *testing.T, name, title string) lemmyCommunity {
	t.Helper()
	return c.CreateCommunityWith(t, name, title, lemmyCommunityOptions{})
}

// EditCommunity renames and re-describes a community (the caller must be one
// of its moderators). Lemmy 1.0's sidebar is what 0.19 called description:
// both federate as the Group's summary and source (lemmy-1.0
// crates/apub/objects/src/objects/community.rs:127-128).
func (c *lemmy10Client) EditCommunity(t *testing.T, communityID int, title, description string) {
	t.Helper()
	if err := c.do(http.MethodPut, "/api/v4/community",
		map[string]any{"community_id": communityID, "title": title, "sidebar": description}, nil); err != nil {
		t.Fatalf("edit community %d: %v", communityID, err)
	}
}

func (c *lemmy10Client) CreatePost(t *testing.T, communityID int, title, body string) lemmyPost {
	t.Helper()
	return c.CreateLinkPost(t, communityID, title, body, "")
}

// CreateLinkPost creates a post with a shared link (url "" for none). The url
// must stay on the compose network (LOCAL-ONLY): Lemmy fetches it for
// opengraph metadata.
func (c *lemmy10Client) CreateLinkPost(t *testing.T, communityID int, title, body, url string) lemmyPost {
	t.Helper()
	request := map[string]any{"name": title, "community_id": communityID, "body": body}
	if url != "" {
		request["url"] = url
	}
	return c.createPost(t, request, "create post %q", title)
}

// createPost sends a CreatePost request and returns the stored post's ids.
func (c *lemmy10Client) createPost(t *testing.T, request map[string]any, failure string, args ...any) lemmyPost {
	t.Helper()
	var out struct {
		PostView struct {
			Post struct {
				ID   int    `json:"id"`
				APID string `json:"ap_id"`
			} `json:"post"`
		} `json:"post_view"`
	}
	if err := c.do(http.MethodPost, "/api/v4/post", request, &out); err != nil {
		t.Fatalf(failure+": %v", append(args, err)...)
	}
	if out.PostView.Post.ID == 0 || out.PostView.Post.APID == "" {
		t.Fatalf(failure+": no id or ap_id in response", args...)
	}
	return lemmyPost{ID: out.PostView.Post.ID, APID: out.PostView.Post.APID}
}

func (c *lemmy10Client) EditPost(t *testing.T, postID int, newBody string) {
	t.Helper()
	if err := c.do(http.MethodPut, "/api/v4/post",
		map[string]any{"post_id": postID, "body": newBody}, nil); err != nil {
		t.Fatalf("edit post %d: %v", postID, err)
	}
}

// DeletePost is the author's own delete (DELETE /api/v4/post): no summary on
// the wire, unlike a moderator's removal.
func (c *lemmy10Client) DeletePost(t *testing.T, postID int) {
	t.Helper()
	if err := c.do(http.MethodDelete, "/api/v4/post",
		map[string]any{"post_id": postID, "deleted": true}, nil); err != nil {
		t.Fatalf("delete post %d: %v", postID, err)
	}
}

// CreateComment creates a comment; parentID 0 means a top-level comment.
func (c *lemmy10Client) CreateComment(t *testing.T, postID, parentID int, content string) lemmyComment {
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
	if err := c.do(http.MethodPost, "/api/v4/comment", body, &out); err != nil {
		t.Fatalf("create comment on post %d: %v", postID, err)
	}
	if out.CommentView.Comment.ID == 0 || out.CommentView.Comment.APID == "" {
		t.Fatalf("create comment on post %d: no id or ap_id in response", postID)
	}
	return lemmyComment{ID: out.CommentView.Comment.ID, APID: out.CommentView.Comment.APID}
}

func (c *lemmy10Client) DeleteComment(t *testing.T, commentID int) {
	t.Helper()
	if err := c.do(http.MethodDelete, "/api/v4/comment",
		map[string]any{"comment_id": commentID, "deleted": true}, nil); err != nil {
		t.Fatalf("delete comment %d: %v", commentID, err)
	}
}

// lemmy10Vote maps the suite's vote score (1 up, -1 down, 0 retract) onto
// Lemmy 1.0's is_upvote (true, false, null; lemmy-1.0
// crates/db_views/post/src/api.rs:42-46).
func lemmy10Vote(t *testing.T, score int) any {
	t.Helper()
	switch score {
	case 1:
		return true
	case -1:
		return false
	case 0:
		return nil
	default:
		t.Fatalf("vote score %d: want 1, -1 or 0", score)
		return nil
	}
}

func (c *lemmy10Client) VotePost(t *testing.T, postID, score int) {
	t.Helper()
	if err := c.do(http.MethodPost, "/api/v4/post/like",
		map[string]any{"post_id": postID, "is_upvote": lemmy10Vote(t, score)}, nil); err != nil {
		t.Fatalf("vote %+d on post %d: %v", score, postID, err)
	}
}

func (c *lemmy10Client) VoteComment(t *testing.T, commentID, score int) {
	t.Helper()
	if err := c.do(http.MethodPost, "/api/v4/comment/like",
		map[string]any{"comment_id": commentID, "is_upvote": lemmy10Vote(t, score)}, nil); err != nil {
		t.Fatalf("vote %+d on comment %d: %v", score, commentID, err)
	}
}

// UploadImage pushes image bytes through POST /api/v4/image (multipart field
// "images[]", streamed to pict-rs unchanged; lemmy-1.0
// crates/routes/src/images/upload.rs:182-270) and returns the image URL Lemmy
// answers with: http://lemmy10/api/v4/image/<file> on the compose network
// (crates/api/api_utils/src/request.rs:355-360).
func (c *lemmy10Client) UploadImage(t *testing.T, filename string, data []byte) string {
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
	req, err := http.NewRequest(http.MethodPost, c.URL()+"/api/v4/image", &buf)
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
		ImageURL string `json:"image_url"`
		Filename string `json:"filename"`
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("upload image: decode: %v (%s)", err, truncate(raw, 200))
	}
	if out.ImageURL == "" || out.Filename == "" {
		t.Fatalf("upload image: no image_url or filename in response: %s", truncate(raw, 300))
	}
	return out.ImageURL
}

// CreateImagePost creates a post whose url is an already uploaded image,
// optionally NSFW-flagged and alt-texted.
func (c *lemmy10Client) CreateImagePost(t *testing.T, communityID int, title, imageURL, altText string, nsfw bool) lemmyPost {
	t.Helper()
	request := map[string]any{
		"name":         title,
		"community_id": communityID,
		"url":          imageURL,
		"nsfw":         nsfw,
	}
	if altText != "" {
		request["alt_text"] = altText
	}
	return c.createPost(t, request, "create image post %q", title)
}

func (c *lemmy10Client) ModRemovePost(t *testing.T, postID int, reason string) {
	t.Helper()
	c.removePost(t, postID, true, reason)
}

func (c *lemmy10Client) ModRestorePost(t *testing.T, postID int) {
	t.Helper()
	c.removePost(t, postID, false, "")
}

// removePost is a moderator action (POST /api/v4/post/remove). Lemmy 1.0's
// RemovePost.reason is a required string (lemmy-1.0
// crates/db_views/post/src/api.rs:256-263); an empty one federates as the
// empty summary that marks a removal (crates/apub/activities/src/deletion/
// delete.rs:46-53), as 0.19 does for a removal without a reason.
func (c *lemmy10Client) removePost(t *testing.T, postID int, removed bool, reason string) {
	t.Helper()
	if err := c.do(http.MethodPost, "/api/v4/post/remove",
		map[string]any{"post_id": postID, "removed": removed, "reason": reason}, nil); err != nil {
		t.Fatalf("remove post %d (removed=%v): %v", postID, removed, err)
	}
}

// SetBio sets the user's bio (markdown) through PUT
// /api/v4/account/settings/save.
func (c *lemmy10Client) SetBio(t *testing.T, bio string) {
	t.Helper()
	if err := c.do(http.MethodPut, "/api/v4/account/settings/save", map[string]any{"bio": bio}, nil); err != nil {
		t.Fatalf("save bio: %v", err)
	}
}

// DeleteAccount deletes the account and its content (DELETE /api/v4/account,
// password re-auth; lemmy-1.0 crates/db_views/site/src/api.rs:403-406).
func (c *lemmy10Client) DeleteAccount(t *testing.T) {
	t.Helper()
	if c.password == "" {
		t.Fatal("DeleteAccount: client has no stored password (only registered clients can delete themselves)")
	}
	if err := c.do(http.MethodDelete, "/api/v4/account",
		map[string]any{"password": c.password, "delete_content": true}, nil); err != nil {
		t.Fatalf("delete account: %v", err)
	}
}

// lemmy10ListedPost is one item of GET /api/v4/post/list.
type lemmy10ListedPost struct {
	Post    lemmyPostFields `json:"post"`
	Creator struct {
		ID     int    `json:"id"`
		Avatar string `json:"avatar"`
	} `json:"creator"`
}

// listPosts reads the community's 50 newest posts once (GET
// /api/v4/post/list; inside a community the listing type is always all,
// lemmy-1.0 crates/api/api/src/federation/mod.rs:21-38). show_nsfw lists NSFW
// posts whatever the reader's setting.
func (c *lemmy10Client) listPosts(communityID int) ([]lemmy10ListedPost, error) {
	query := url.Values{
		"community_id": {fmt.Sprint(communityID)},
		"sort":         {"new"},
		"limit":        {"50"},
		"show_nsfw":    {"true"},
	}
	var out struct {
		Items []lemmy10ListedPost `json:"items"`
	}
	if err := c.do(http.MethodGet, "/api/v4/post/list?"+query.Encode(), nil, &out); err != nil {
		return nil, err
	}
	return out.Items, nil
}

// ReadPost reads the community's newest posts once and returns the stored
// body of the post titled title.
func (c *lemmy10Client) ReadPost(communityID int, title string) (body string, found bool, err error) {
	post, found, err := c.PostByTitle(communityID, title)
	return post.Body, found, err
}

// ── lemmyPeer implementation: Lemmy 1.0 ────────────────────────────────────

func (c *lemmy10Client) URL() string            { return lemmy10URL() }
func (c *lemmy10Client) ComposeService() string { return "lemmy10" }

func (c *lemmy10Client) StopContainer(t *testing.T) {
	t.Helper()
	stopPeerContainer(t, c.ComposeService())
}

func (c *lemmy10Client) StartContainer(t *testing.T) {
	t.Helper()
	startPeerContainer(t, c.ComposeService(), c.URL())
}

func (c *lemmy10Client) RegisterLemmyUser(t *testing.T, username string) lemmyPeer {
	t.Helper()
	return c.registerUser(t, username)
}

// CreateCommunityWith creates a community (POST /api/v4/community; lemmy-1.0
// crates/db_views/community/src/api.rs:96-115). Options.Description is the
// sidebar (see EditCommunity). A community Lemmy did not store with the
// requested NSFW flag, visibility or post vote settings would let a scenario
// pass on an ordinary one, so the response is checked.
func (c *lemmy10Client) CreateCommunityWith(t *testing.T, name, title string, options lemmyCommunityOptions) lemmyCommunity {
	t.Helper()
	body := map[string]any{"name": name, "title": title}
	if options.Description != "" {
		body["sidebar"] = options.Description
	}
	if options.NSFW {
		body["nsfw"] = true
	}
	if options.Visibility != "" {
		body["visibility"] = options.Visibility
	}
	if options.PostUpvotes != "" {
		body["post_upvotes"] = options.PostUpvotes
	}
	if options.PostDownvotes != "" {
		body["post_downvotes"] = options.PostDownvotes
	}
	if options.PostingRestrictedToMods {
		body["posting_restricted_to_mods"] = true
	}
	var out struct {
		CommunityView struct {
			Community struct {
				ID                      int    `json:"id"`
				Name                    string `json:"name"`
				APID                    string `json:"ap_id"`
				NSFW                    bool   `json:"nsfw"`
				Visibility              string `json:"visibility"`
				PostUpvotes             string `json:"post_upvotes"`
				PostDownvotes           string `json:"post_downvotes"`
				PostingRestrictedToMods bool   `json:"posting_restricted_to_mods"`
			} `json:"community"`
		} `json:"community_view"`
	}
	if err := c.do(http.MethodPost, "/api/v4/community", body, &out); err != nil {
		t.Fatalf("create community %s: %v", name, err)
	}
	community := out.CommunityView.Community
	if community.NSFW != options.NSFW {
		t.Fatalf("create community %s: lemmy10 stored nsfw = %v, want %v", name, community.NSFW, options.NSFW)
	}
	if community.PostingRestrictedToMods != options.PostingRestrictedToMods {
		t.Fatalf("create community %s: lemmy10 stored posting_restricted_to_mods = %v, want %v",
			name, community.PostingRestrictedToMods, options.PostingRestrictedToMods)
	}
	for _, setting := range []struct{ field, got, want string }{
		{"visibility", community.Visibility, options.Visibility},
		{"post_upvotes", community.PostUpvotes, options.PostUpvotes},
		{"post_downvotes", community.PostDownvotes, options.PostDownvotes},
	} {
		if setting.want != "" && setting.got != setting.want {
			t.Fatalf("create community %s: lemmy10 stored %s = %q, want %q", name, setting.field, setting.got, setting.want)
		}
	}
	if community.ID == 0 || community.APID == "" {
		t.Fatalf("create community %s: no id or ap_id in response", name)
	}
	return lemmyCommunity{ID: community.ID, Name: community.Name, APID: community.APID}
}

// Person looks a user up by name (GET /api/v4/person).
func (c *lemmy10Client) Person(t *testing.T, username string) lemmyPerson {
	t.Helper()
	var out struct {
		PersonView struct {
			Person struct {
				ID   int    `json:"id"`
				APID string `json:"ap_id"`
			} `json:"person"`
		} `json:"person_view"`
	}
	if err := c.do(http.MethodGet, "/api/v4/person?username="+url.QueryEscape(username), nil, &out); err != nil {
		t.Fatalf("look up lemmy10 user %s: %v", username, err)
	}
	person := out.PersonView.Person
	if person.ID == 0 || person.APID == "" {
		t.Fatalf("look up lemmy10 user %s: no id or ap_id in response", username)
	}
	return lemmyPerson{ID: person.ID, ActorID: person.APID}
}

// SiteActorID is the local site's actor id (GET /api/v4/site,
// site_view.site.ap_id), the target of a site ban's Block.
func (c *lemmy10Client) SiteActorID(t *testing.T) string {
	t.Helper()
	var out struct {
		SiteView struct {
			Site struct {
				APID string `json:"ap_id"`
			} `json:"site"`
		} `json:"site_view"`
	}
	if err := c.do(http.MethodGet, "/api/v4/site", nil, &out); err != nil {
		t.Fatalf("read lemmy10 site: %v", err)
	}
	if out.SiteView.Site.APID == "" {
		t.Fatal("read lemmy10 site: no ap_id in response")
	}
	return out.SiteView.Site.APID
}

// BanFromSite is a site admin action: ban personID from the instance and
// remove their content (remove_or_restore_data, 0.19's remove_data; lemmy-1.0
// crates/db_views/person/src/api.rs:32-43).
func (c *lemmy10Client) BanFromSite(t *testing.T, personID int, reason string) {
	t.Helper()
	if err := c.do(http.MethodPost, "/api/v4/admin/ban", map[string]any{
		"person_id": personID, "ban": true, "remove_or_restore_data": true, "reason": reason,
	}, nil); err != nil {
		t.Fatalf("site-ban person %d: %v", personID, err)
	}
}

// PurgePost is a site admin action: permanently delete postID from Lemmy's
// database (POST /api/v4/admin/purge/post).
func (c *lemmy10Client) PurgePost(t *testing.T, postID int, reason string) {
	t.Helper()
	if err := c.do(http.MethodPost, "/api/v4/admin/purge/post", map[string]any{
		"post_id": postID, "reason": reason,
	}, nil); err != nil {
		t.Fatalf("purge post %d: %v", postID, err)
	}
}

// HideCommunity has no Lemmy 1.0.0-beta.3 route: the HideCommunity request
// type exists (lemmy-1.0 crates/db_views/community/src/api.rs:200-204), but
// neither the /api/v4/community scope (crates/api/routes/src/lib.rs:226-254)
// nor the v3 compatibility routes serve it, and no handler takes it.
func (c *lemmy10Client) HideCommunity(communityID int, hidden bool) error {
	return fmt.Errorf("hide community %d (hidden=%v): Lemmy 1.0.0-beta.3 has no hide-community route "+
		"(lemmy-1.0 crates/api/routes/src/lib.rs:226-254)", communityID, hidden)
}

// FeaturePostLocal pins or unpins a post to the top of the instance (admin
// only; feature_type is snake_case, lemmy-1.0 crates/db_schema/src/lib.rs:
// 272-282).
func (c *lemmy10Client) FeaturePostLocal(postID int, featured bool) error {
	return c.do(http.MethodPost, "/api/v4/post/feature",
		map[string]any{"post_id": postID, "featured": featured, "feature_type": "local"}, nil)
}

// RemoveComment is a moderator action (POST /api/v4/comment/remove; reason
// is required, as for removePost); removed false restores the comment.
func (c *lemmy10Client) RemoveComment(t *testing.T, commentID int, removed bool, reason string) {
	t.Helper()
	if err := c.do(http.MethodPost, "/api/v4/comment/remove",
		map[string]any{"comment_id": commentID, "removed": removed, "reason": reason}, nil); err != nil {
		t.Fatalf("remove comment %d (removed=%v): %v", commentID, removed, err)
	}
}

// BanFromCommunity is a moderator action: ban (ban false: unban) personID
// from communityID without removing their content.
func (c *lemmy10Client) BanFromCommunity(t *testing.T, communityID, personID int, ban bool, reason string) {
	t.Helper()
	if err := c.do(http.MethodPost, "/api/v4/community/ban_user", map[string]any{
		"community_id": communityID, "person_id": personID, "ban": ban,
		"remove_or_restore_data": false, "reason": reason,
	}, nil); err != nil {
		t.Fatalf("community-ban (ban=%v) person %d from community %d: %v", ban, personID, communityID, err)
	}
}

// remoteFollowers is how many accounts of other instances follow the
// community: subscribers minus subscribers_local, which Lemmy 1.0 keeps on
// the community itself (lemmy-1.0 crates/db_schema/src/source/community.rs).
func (c *lemmy10Client) remoteFollowers(communityID int) (int, error) {
	var out struct {
		CommunityView struct {
			Community struct {
				Subscribers      *int `json:"subscribers"`
				SubscribersLocal *int `json:"subscribers_local"`
			} `json:"community"`
		} `json:"community_view"`
	}
	if err := c.do(http.MethodGet, fmt.Sprintf("/api/v4/community?id=%d", communityID), nil, &out); err != nil {
		return 0, err
	}
	community := out.CommunityView.Community
	if community.Subscribers == nil || community.SubscribersLocal == nil {
		return 0, fmt.Errorf("community %d carries no subscribers/subscribers_local counts", communityID)
	}
	return *community.Subscribers - *community.SubscribersLocal, nil
}

func (c *lemmy10Client) AwaitRemoteFollowers(t *testing.T, communityID, want int, when string) {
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
			t.Fatalf("Lemmy 1.0 community %d %s never had %d remote followers within %s (last: %s)",
				communityID, when, want, eventTimeout, last)
		}
		time.Sleep(time.Second)
	}
}

// contentFlags reads the deleted and removed flags of the post or comment
// (kind "post" or "comment"), GET /api/v4/post or /api/v4/comment.
func (c *lemmy10Client) contentFlags(kind string, id int) (lemmyContentFlags, error) {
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
	if err := c.do(http.MethodGet, fmt.Sprintf("/api/v4/%s?id=%d", kind, id), nil, &out); err != nil {
		return lemmyContentFlags{}, err
	}
	if kind == "post" {
		return out.PostView.Post, nil
	}
	return out.CommentView.Comment, nil
}

// contentFlag picks flag ("deleted" or "removed") out of flags.
func contentFlag(t *testing.T, flags lemmyContentFlags, flag string) bool {
	t.Helper()
	switch flag {
	case "deleted":
		return flags.Deleted
	case "removed":
		return flags.Removed
	default:
		t.Fatalf("unknown Lemmy content flag %q", flag)
		return false
	}
}

func (c *lemmy10Client) AwaitContentFlag(t *testing.T, kind string, id int, flag string, want bool, when string) {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	var last string
	for {
		flags, err := c.contentFlags(kind, id)
		if err != nil {
			last = "error: " + err.Error()
		} else {
			if contentFlag(t, flags, flag) == want {
				return
			}
			last = fmt.Sprintf("%+v", flags)
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s %d on Lemmy %s never had %s = %v %s within %s (last: %s)",
				kind, id, c.URL(), flag, want, when, eventTimeout, last)
		}
		time.Sleep(time.Second)
	}
}

// RequireContentFlag reads the post or comment once and fails unless its
// flag is want. Use it only after a barrier that proves the change it rules
// out would already have landed.
func (c *lemmy10Client) RequireContentFlag(t *testing.T, kind string, id int, flag string, want bool, when string) {
	t.Helper()
	flags, err := c.contentFlags(kind, id)
	if err != nil {
		t.Fatalf("read %s %d on Lemmy %s %s: %v", kind, id, c.URL(), when, err)
	}
	if got := contentFlag(t, flags, flag); got != want {
		t.Errorf("%s %d on Lemmy %s has %s = %v %s, want %v", kind, id, c.URL(), flag, got, when, want)
	}
}

func (c *lemmy10Client) AwaitPostID(t *testing.T, communityID int, title string) int {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	for {
		posts, err := c.listPosts(communityID)
		for _, p := range posts {
			if p.Post.Name == title {
				return p.Post.ID
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("post %q never listed in community %d on Lemmy %s within %s (last error: %v)",
				title, communityID, c.URL(), eventTimeout, err)
		}
		time.Sleep(time.Second)
	}
}

func (c *lemmy10Client) AwaitPostCreatorID(t *testing.T, communityID int, title string) int {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	for {
		posts, err := c.listPosts(communityID)
		for _, p := range posts {
			if p.Post.Name == title && p.Creator.ID != 0 {
				return p.Creator.ID
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("post %q never listed with a creator in Lemmy 1.0 community %d within %s (last error: %v)",
				title, communityID, eventTimeout, err)
		}
		time.Sleep(time.Second)
	}
}

func (c *lemmy10Client) PostByTitle(communityID int, title string) (post lemmyPostFields, found bool, err error) {
	posts, err := c.listPosts(communityID)
	if err != nil {
		return lemmyPostFields{}, false, err
	}
	for _, p := range posts {
		if p.Post.Name == title {
			p.Post.CreatorAvatar = p.Creator.Avatar
			return p.Post, true, nil
		}
	}
	return lemmyPostFields{}, false, nil
}

// lemmy10ListedComment is the comment of one item of GET
// /api/v4/comment/list.
type lemmy10ListedComment struct {
	ID      int    `json:"id"`
	Content string `json:"content"`
}

// listComments reads the 50 newest comments matching filter (post_id or
// community_id) once. type_=all: outside a community Lemmy falls back to the
// reader's default listing type (local), which hides other instances'
// comments (lemmy-1.0 crates/api/api/src/federation/mod.rs:21-38).
func (c *lemmy10Client) listComments(filter string, id int) ([]lemmy10ListedComment, error) {
	query := url.Values{
		filter:  {fmt.Sprint(id)},
		"sort":  {"new"},
		"type_": {"all"},
		"limit": {"50"},
	}
	var out struct {
		Items []struct {
			Comment lemmy10ListedComment `json:"comment"`
		} `json:"items"`
	}
	if err := c.do(http.MethodGet, "/api/v4/comment/list?"+query.Encode(), nil, &out); err != nil {
		return nil, err
	}
	comments := make([]lemmy10ListedComment, 0, len(out.Items))
	for _, item := range out.Items {
		comments = append(comments, item.Comment)
	}
	return comments, nil
}

// awaitComment polls the comments matching filter until match accepts one.
func (c *lemmy10Client) awaitComment(filter string, id int, match func(lemmy10ListedComment) bool) (lemmy10ListedComment, error) {
	deadline := time.Now().Add(eventTimeout)
	for {
		comments, err := c.listComments(filter, id)
		for _, comment := range comments {
			if match(comment) {
				return comment, nil
			}
		}
		if time.Now().After(deadline) {
			return lemmy10ListedComment{}, fmt.Errorf("none within %s (last list error: %v)", eventTimeout, err)
		}
		time.Sleep(time.Second)
	}
}

func (c *lemmy10Client) AwaitCommentID(t *testing.T, postID int, body string) int {
	t.Helper()
	comment, err := c.awaitComment("post_id", postID, func(comment lemmy10ListedComment) bool {
		return strings.Contains(comment.Content, body)
	})
	if err != nil {
		t.Fatalf("comment %q never reached post %d on Lemmy %s: %v", body, postID, c.URL(), err)
	}
	return comment.ID
}

func (c *lemmy10Client) AwaitCommentContaining(t *testing.T, communityID int, marker, commentURI string) string {
	t.Helper()
	comment, err := c.awaitComment("community_id", communityID, func(comment lemmy10ListedComment) bool {
		return strings.Contains(comment.Content, marker)
	})
	if err != nil {
		t.Fatalf("no comment containing %q (%s) reached Lemmy 1.0 community %d: %v", marker, commentURI, communityID, err)
	}
	return comment.Content
}

func (c *lemmy10Client) AwaitCommentByContent(t *testing.T, communityID int, content, commentURI string) int {
	t.Helper()
	comment, err := c.awaitComment("community_id", communityID, func(comment lemmy10ListedComment) bool {
		return comment.Content == content
	})
	if err != nil {
		t.Fatalf("comment %s (%q) never reached Lemmy 1.0 community %d: %v", commentURI, content, communityID, err)
	}
	return comment.ID
}

// CommentContent reads one comment's stored content (GET /api/v4/comment).
func (c *lemmy10Client) CommentContent(commentID int) (string, error) {
	var out struct {
		CommentView struct {
			Comment struct {
				Content string `json:"content"`
			} `json:"comment"`
		} `json:"comment_view"`
	}
	if err := c.do(http.MethodGet, fmt.Sprintf("/api/v4/comment?id=%d", commentID), nil, &out); err != nil {
		return "", err
	}
	return out.CommentView.Comment.Content, nil
}

// CommentParentID reads a comment's parent comment id from its Lemmy path.
func (c *lemmy10Client) CommentParentID(commentID int) (int, error) {
	var out struct {
		CommentView struct {
			Comment struct {
				Path string `json:"path"`
			} `json:"comment"`
		} `json:"comment_view"`
	}
	if err := c.do(http.MethodGet, fmt.Sprintf("/api/v4/comment?id=%d", commentID), nil, &out); err != nil {
		return 0, err
	}
	return commentParentFromPath(out.CommentView.Comment.Path)
}

func (c *lemmy10Client) CommentIDByContent(communityID int, content string) (id int, found bool, err error) {
	comments, err := c.listComments("community_id", communityID)
	if err != nil {
		return 0, false, err
	}
	for _, comment := range comments {
		if comment.Content == content {
			return comment.ID, true, nil
		}
	}
	return 0, false, nil
}

// PostScore reads a post's score, which Lemmy 1.0 keeps on the post itself
// (post_view.post.score; lemmy-1.0 crates/db_schema/src/source/post.rs).
func (c *lemmy10Client) PostScore(postID int) (int, error) {
	var out struct {
		PostView struct {
			Post struct {
				Score *int `json:"score"`
			} `json:"post"`
		} `json:"post_view"`
	}
	if err := c.do(http.MethodGet, fmt.Sprintf("/api/v4/post?id=%d", postID), nil, &out); err != nil {
		return 0, err
	}
	if out.PostView.Post.Score == nil {
		return 0, fmt.Errorf("post %d carries no score", postID)
	}
	return *out.PostView.Post.Score, nil
}

// PostRemovalLog is not read on Lemmy 1.0: the only scenario that reads it,
// TestHostedCommunity_PeerShowsWhoRemovedAndRestoredNativePosts, is na on
// lemmy10 (Lemmy 1.0 is covered by fixture conformance,
// docs/PEER_SUPPORT.md), and Lemmy 1.0's modlog has a different, unified shape
// (lemmy-1.0 crates/db_views/modlog).
func (c *lemmy10Client) PostRemovalLog(postID int) ([]peerPostRemoval, error) {
	return nil, fmt.Errorf("post %d removal log: not implemented on lemmy10, which runs no scenario that reads it", postID)
}

// CommunityBanLog is not implemented on lemmy10, which runs no scenario that
// reads it.
func (c *lemmy10Client) CommunityBanLog(communityID, personID int) ([]peerCommunityBan, error) {
	return nil, fmt.Errorf("community %d ban log of person %d: not implemented on lemmy10, which runs no scenario that reads it",
		communityID, personID)
}

// CommentCreatorBannedFromCommunity is not implemented on lemmy10, which runs
// no scenario that reads it.
func (c *lemmy10Client) CommentCreatorBannedFromCommunity(commentID int) (bool, error) {
	return false, fmt.Errorf("comment %d creator ban: not implemented on lemmy10, which runs no scenario that reads it", commentID)
}

// LockComment locks a comment and its subtree (POST /api/v4/comment/lock;
// lemmy-1.0 crates/db_views/comment/src/api.rs:110-114); locked false lifts
// the lock. The caller must moderate the comment's community.
func (c *lemmy10Client) LockComment(t *testing.T, commentID int, locked bool, reason string) {
	t.Helper()
	if err := c.do(http.MethodPost, "/api/v4/comment/lock",
		map[string]any{"comment_id": commentID, "locked": locked, "reason": reason}, nil); err != nil {
		t.Fatalf("lock comment %d (locked=%v): %v", commentID, locked, err)
	}
}

// WarnPost warns the post's creator (POST /api/v4/post/warn; lemmy-1.0
// crates/api/api/src/post/warning.rs). The caller must moderate the post's
// community.
func (c *lemmy10Client) WarnPost(t *testing.T, postID int, reason string) {
	t.Helper()
	if err := c.do(http.MethodPost, "/api/v4/post/warn",
		map[string]any{"post_id": postID, "reason": reason}, nil); err != nil {
		t.Fatalf("warn post %d: %v", postID, err)
	}
}
