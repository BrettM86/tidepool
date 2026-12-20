//go:build e2e

package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/url"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// ── PieFed HTTP API client (/api/alpha, PieFed 1.8.8) ──────────────────────

// piefedConfig is one PieFed-family peer of a lane: where its API is, how
// its AP ids are named and how the suite seeds it. PyLova, a PieFed fork,
// reuses it with its own host, service and port.
type piefedConfig struct {
	// name is the peer's TIDEPOOL_E2E_PEER name and coverage-table column.
	name string
	// host is the bare host of the peer's ActivityPub ids and the TLS server
	// name handle-tls serves it under.
	host string
	// service is the compose service that runs the peer.
	service string
	// portVariable names the env var overriding defaultPort, the loopback
	// port handle-tls publishes the peer's https API on.
	portVariable string
	defaultPort  string
	// adminUsername and adminPassword are the admin the image's seeder
	// script creates (e2e/piefed/e2e_piefed.py).
	adminUsername string
	adminPassword string
	// script is the seeder script inside the peer's container: user creation
	// and the settings /api/alpha has no route for.
	script string
	// nameLimit is the peer's longest username and community name.
	nameLimit int
}

// piefedLane is the piefed lane's peer (docker-compose.e2e.yml, profile
// piefed). Its registration form's user_name and community form's url both
// cap at 50 (piefed app/auth/forms.py:26, app/community/forms.py:25).
var piefedLane = piefedConfig{
	name:          "piefed",
	host:          "piefed.test",
	service:       "piefed",
	portVariable:  "PIEFED_E2E_PORT",
	defaultPort:   "8544",
	adminUsername: "e2eadmin",
	adminPassword: "piefed-e2e-admin-pass",
	script:        "/app/e2e_piefed.py",
	nameLimit:     50,
}

// pylovaLane is the pylova lane's peer (docker-compose.e2e.yml, profile
// pylova). Its image copies the piefed lane's seeder script unchanged
// (e2e/pylova/Dockerfile), so the admin is the same; the name limits are
// PieFed's too (pylova app/auth/forms.py:26, app/community/forms.py:26).
var pylovaLane = piefedConfig{
	name:          "pylova",
	host:          "pylova.test",
	service:       "pylova",
	portVariable:  "PYLOVA_E2E_PORT",
	defaultPort:   "8545",
	adminUsername: "e2eadmin",
	adminPassword: "piefed-e2e-admin-pass",
	script:        "/app/e2e_piefed.py",
	nameLimit:     50,
}

// piefedLanes are the PieFed-family lanes, by peer name.
var piefedLanes = map[string]*piefedConfig{
	piefedLane.name: &piefedLane,
	pylovaLane.name: &pylovaLane,
}

// piefedLaneConfig returns the PieFed-family peer of the lane named peerName,
// or false for a lane whose peer is not PieFed-family.
func piefedLaneConfig(peerName string) (*piefedConfig, bool) {
	cfg, ok := piefedLanes[peerName]
	return cfg, ok
}

// loopbackAddress is where the host reaches the peer's API: handle-tls's
// published port.
func (cfg *piefedConfig) loopbackAddress() string {
	return "127.0.0.1:" + envOr(cfg.portVariable, cfg.defaultPort)
}

// tlsAddress is the address the host-side clients put in a request for the
// peer: the peer's host on the published port, so SNI and Host are the
// peer's host. The harness transport dials it at loopbackAddress.
func (cfg *piefedConfig) tlsAddress() string {
	return cfg.host + ":" + envOr(cfg.portVariable, cfg.defaultPort)
}

// piefedAdminJWT is the PieFed-family lane admin's token (setupPiefedSite).
var piefedAdminJWT string

// piefedClient is one logged-in account on a PieFed-family peer (the piefed
// and pylova lanes). It implements lemmyPeer as well as peer, so the
// Lemmy-family scenarios that run on those lanes reach it through h.lemmy(t).
type piefedClient struct {
	h   *harness
	jwt string
	// config is the peer the account lives on.
	config *piefedConfig
	// username and password are kept for the seeder calls that act on the
	// account (DeleteAccount).
	username string
	password string
	// client is the HTTP client of a peer that is not the lane's own
	// (piefed2Peer), whose loopback redirect the harness client lacks; nil
	// means the harness client.
	client *http.Client
}

// httpClient is the client the account's API calls go through.
func (c *piefedClient) httpClient() *http.Client {
	if c.client != nil {
		return c.client
	}
	return c.h.http
}

var _ lemmyPeer = (*piefedClient)(nil)

// do issues one JSON /api/alpha call with the client's bearer token.
func (c *piefedClient) do(method, path string, body, out any) error {
	var reqBody io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return err
		}
		reqBody = bytes.NewReader(raw)
	}
	req, err := http.NewRequest(method, c.URL()+"/api/alpha"+path, reqBody)
	if err != nil {
		return err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	return c.send(req, out)
}

// send authenticates req, sends it and decodes a 2xx answer into out.
func (c *piefedClient) send(req *http.Request, out any) error {
	if c.jwt != "" {
		req.Header.Set("Authorization", "Bearer "+c.jwt)
	}
	resp, err := c.httpClient().Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	if resp.StatusCode/100 != 2 {
		return fmt.Errorf("%s %s %s: status %d: %s", c.config.name, req.Method, req.URL.Path, resp.StatusCode, truncate(raw, 300))
	}
	if out != nil {
		if err := json.Unmarshal(raw, out); err != nil {
			return fmt.Errorf("%s %s %s: decode: %w (%s)", c.config.name, req.Method, req.URL.Path, err, truncate(raw, 200))
		}
	}
	return nil
}

// login logs in through POST /api/alpha/user/login and keeps the jwt.
func (c *piefedClient) login(username, password string) error {
	var out struct {
		JWT string `json:"jwt"`
	}
	if err := c.do(http.MethodPost, "/user/login", map[string]any{"username": username, "password": password}, &out); err != nil {
		return err
	}
	if out.JWT == "" {
		return fmt.Errorf("login %s: empty jwt", username)
	}
	c.jwt, c.username, c.password = out.JWT, username, password
	return nil
}

// runPiefedScript runs the seeder script in the peer's container with args and
// returns its stdout. The script imports the whole PieFed app, so a call
// takes a few seconds.
func runPiefedScript(cfg *piefedConfig, args ...string) (string, error) {
	file, err := composeFilePath()
	if err != nil {
		return "", err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	command := append([]string{"compose", "-f", file, "exec", "-T", cfg.service, "python", cfg.script}, args...)
	cmd := exec.CommandContext(ctx, "docker", command...)
	cmd.Env = composeEnv()
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Run(); err != nil {
		return "", fmt.Errorf("%s %s: %w\nstdout: %s\nstderr: %s", cfg.script, strings.Join(args, " "), err,
			truncate(stdout.Bytes(), 500), truncate(stderr.Bytes(), 2000))
	}
	return stdout.String(), nil
}

// script runs the seeder script and fails the test on an error.
func (c *piefedClient) script(t *testing.T, args ...string) string {
	t.Helper()
	out, err := runPiefedScript(c.config, args...)
	if err != nil {
		t.Fatalf("%s seeder: %v", c.config.name, err)
	}
	return out
}

// setupPiefedSite logs in the lane admin and applies the site settings the
// suite needs through the seeder script, because PUT /api/alpha/site is a
// stub (piefed app/api/alpha/routes.py:1721): NSFW enabled (off by default,
// piefed app/models.py:3886; PRD §3.2) and downvotes enabled (piefed
// app/models.py:3880; PRD §2(b)). Registration and the instance allowlist
// need nothing: the suite creates users through the script, and PieFed
// federates with every instance it is not told to block. PyLova shares all of
// it (pylova app/models.py, app/api/alpha/routes.py).
func (h *harness) setupPiefedSite(cfg *piefedConfig) error {
	admin := &piefedClient{h: h, config: cfg}
	if err := admin.setupSite(); err != nil {
		return err
	}
	piefedAdminJWT = admin.jwt
	return nil
}

// setupSite logs the admin account in with its peer's admin credentials and
// applies the site settings (setupPiefedSite).
func (c *piefedClient) setupSite() error {
	if err := c.login(c.config.adminUsername, c.config.adminPassword); err != nil {
		return fmt.Errorf("admin login: %w", err)
	}
	if _, err := runPiefedScript(c.config, "site"); err != nil {
		return fmt.Errorf("site settings: %w", err)
	}
	return nil
}

// piefed2Peer is the piefed lane's second PieFed instance
// (docker-compose.e2e.yml service piefed2, profile piefed), the PieFed
// counterpart of lemmy2. It runs the piefed lane's image, so its admin and
// seeder script are piefed's. It is not a lane: the harness client redirects
// only the lane's peer, so its accounts carry their own client
// (piefed2Admin).
var piefed2Peer = piefedConfig{
	name:          "piefed2",
	host:          "piefed2.test",
	service:       "piefed2",
	portVariable:  "PIEFED2_E2E_PORT",
	defaultPort:   "8547",
	adminUsername: piefedLane.adminUsername,
	adminPassword: piefedLane.adminPassword,
	script:        piefedLane.script,
	nameLimit:     piefedLane.nameLimit,
}

// The second PieFed's site setup runs once, on first use by a test, and
// keeps its own admin token and client apart from the lane's.
var (
	piefed2SetupOnce  sync.Once
	piefed2SetupErr   error
	piefed2AdminJWT   string
	piefed2HTTPClient *http.Client
)

// piefed2Admin returns the second PieFed instance's admin, applying its site
// settings once (setupSite). Its client trusts handle-tls's CA and sends
// requests for the instance's loopback port to handle-tls with SNI and Host
// piefed2.test. Fatal, naming the address, when the instance cannot be
// reached.
func (h *harness) piefed2Admin(t *testing.T) *piefedClient {
	t.Helper()
	piefed2SetupOnce.Do(func() {
		roots, err := loadHandleTLSRootCAs()
		if err != nil {
			piefed2SetupErr = fmt.Errorf("handle-tls root CA: %w", err)
			return
		}
		client := peerHTTPClient(roots, h.http.Timeout, &piefed2Peer)
		admin := &piefedClient{h: h, config: &piefed2Peer, client: client}
		if err := admin.setupSite(); err != nil {
			piefed2SetupErr = err
			return
		}
		piefed2AdminJWT, piefed2HTTPClient = admin.jwt, client
	})
	if piefed2SetupErr != nil {
		t.Fatalf("second PieFed instance at %s not ready: %v (it is compose service %s, profile piefed)",
			piefed2Peer.tlsAddress(), piefed2SetupErr, piefed2Peer.service)
	}
	return &piefedClient{h: h, jwt: piefed2AdminJWT, config: &piefed2Peer, client: piefed2HTTPClient,
		username: piefed2Peer.adminUsername, password: piefed2Peer.adminPassword}
}

// ── peer implementation: PieFed ────────────────────────────────────────────

func (c *piefedClient) Name() string             { return c.config.name }
func (c *piefedClient) Host(t *testing.T) string { t.Helper(); return c.config.host }
func (c *piefedClient) NameLimit() int           { return c.config.nameLimit }

// BridgedHandle predicts the bridge handle (label.piefed.test.ap.BRIDGE_HOSTNAME)
// of a uniqueName-generated PieFed username: the minter's instance segment is
// the lowercased AP id host, dots kept (internal/identity/minter.go
// handleLabels), with the same label rules as the Lemmy clients.
func (c *piefedClient) BridgedHandle(username string) string {
	label := bridgedLabel(username)
	if strings.HasPrefix(label, "c-") {
		label = "u-" + label
	}
	return label + "." + c.config.host + ".ap." + bridgeHostname()
}

// BridgedCommunityHandle predicts a bridged PieFed community's handle.
func (c *piefedClient) BridgedCommunityHandle(name string) string {
	return bridgedCommunityLabel(name) + "." + c.config.host + ".ap." + bridgeHostname()
}

func (c *piefedClient) RegisterUser(t *testing.T, username string) peer {
	t.Helper()
	return c.RegisterPiefedUser(t, username)
}

// RegisterPiefedUser creates a verified local user through the seeder script
// (the /api/alpha register route is a stub, piefed
// app/api/alpha/utils/user.py:1038-1039) and returns it logged in.
func (c *piefedClient) RegisterPiefedUser(t *testing.T, username string) *piefedClient {
	t.Helper()
	password := "password_" + username
	c.script(t, "user", username, password)
	user := &piefedClient{h: c.h, config: c.config, client: c.client}
	if err := user.login(username, password); err != nil {
		t.Fatalf("log in new %s user %s: %v", c.config.name, username, err)
	}
	return user
}

func (c *piefedClient) CreateCommunity(t *testing.T, name, title string) lemmyCommunity {
	t.Helper()
	return c.CreateCommunityWith(t, name, title, lemmyCommunityOptions{})
}

// EditCommunity renames and re-describes a community (PUT
// /api/alpha/community; the caller must moderate it).
func (c *piefedClient) EditCommunity(t *testing.T, communityID int, title, description string) {
	t.Helper()
	if err := c.do(http.MethodPut, "/community",
		map[string]any{"community_id": communityID, "title": title, "description": description}, nil); err != nil {
		t.Fatalf("edit community %d: %v", communityID, err)
	}
}

func (c *piefedClient) CreatePost(t *testing.T, communityID int, title, body string) lemmyPost {
	t.Helper()
	return c.CreateLinkPost(t, communityID, title, body, "")
}

// CreateLinkPost creates a post with a shared link (linkURL "" for none). PieFed
// fetches the url for a preview, so it must stay on the lane's fixture host.
func (c *piefedClient) CreateLinkPost(t *testing.T, communityID int, title, body, linkURL string) lemmyPost {
	t.Helper()
	request := map[string]any{"title": title, "community_id": communityID, "body": body}
	if linkURL != "" {
		request["url"] = linkURL
	}
	return c.createPost(t, request, "create post %q", title)
}

// piefedPostView is the post_view of a GetPostResponse (piefed
// app/api/alpha/schema.py:460-480, :1364).
type piefedPostView struct {
	Post struct {
		ID           int    `json:"id"`
		APID         string `json:"ap_id"`
		Title        string `json:"title"`
		Body         string `json:"body"`
		URL          string `json:"url"`
		AltText      string `json:"alt_text"`
		ThumbnailURL string `json:"thumbnail_url"`
		Deleted      bool   `json:"deleted"`
		Removed      bool   `json:"removed"`
	} `json:"post"`
	Creator struct {
		ID     int    `json:"id"`
		Avatar string `json:"avatar"`
	} `json:"creator"`
	Counts struct {
		Score *int `json:"score"`
	} `json:"counts"`
}

// fields maps the view onto the Lemmy post fields the scenarios read.
// PieFed has no url_content_type.
func (view piefedPostView) fields() lemmyPostFields {
	return lemmyPostFields{
		CreatorAvatar: view.Creator.Avatar,
		ID:            view.Post.ID,
		Name:          view.Post.Title,
		Body:          view.Post.Body,
		URL:           view.Post.URL,
		AltText:       view.Post.AltText,
		ThumbnailURL:  view.Post.ThumbnailURL,
	}
}

// createPost sends a CreatePostRequest and returns the stored post's ids.
func (c *piefedClient) createPost(t *testing.T, request map[string]any, failure string, args ...any) lemmyPost {
	t.Helper()
	var out struct {
		PostView piefedPostView `json:"post_view"`
	}
	if err := c.do(http.MethodPost, "/post", request, &out); err != nil {
		t.Fatalf(failure+": %v", append(args, err)...)
	}
	if out.PostView.Post.ID == 0 || out.PostView.Post.APID == "" {
		t.Fatalf(failure+": no id or ap_id in response", args...)
	}
	return lemmyPost{ID: out.PostView.Post.ID, APID: out.PostView.Post.APID}
}

// CreatePollPost creates a single-choice poll post (POST /api/alpha/post with
// poll, piefed app/api/alpha/schema.py:1423, :377-383), which PieFed federates
// as a Question (piefed app/activitypub/util.py:184-186). The returned APID is
// the poll's ActivityPub id. PieFed ends the poll in three days when no
// end_poll is given (piefed app/api/alpha/utils/post.py:1560-1563).
func (c *piefedClient) CreatePollPost(t *testing.T, communityID int, title, body string, choices []string) lemmyPost {
	t.Helper()
	pollChoices := make([]map[string]any, 0, len(choices))
	for i, choice := range choices {
		pollChoices = append(pollChoices, map[string]any{"id": i + 1, "choice_text": choice, "sort_order": i})
	}
	request := map[string]any{
		"title":        title,
		"community_id": communityID,
		"body":         body,
		"poll":         map[string]any{"mode": "single", "choices": pollChoices},
	}
	return c.createPost(t, request, "create poll post %q", title)
}

// EditPost replaces a post's body (PUT /api/alpha/post).
func (c *piefedClient) EditPost(t *testing.T, postID int, newBody string) {
	t.Helper()
	if err := c.do(http.MethodPut, "/post", map[string]any{"post_id": postID, "body": newBody}, nil); err != nil {
		t.Fatalf("edit post %d: %v", postID, err)
	}
}

// DeletePost is the author's own delete (POST /api/alpha/post/delete).
func (c *piefedClient) DeletePost(t *testing.T, postID int) {
	t.Helper()
	if err := c.do(http.MethodPost, "/post/delete", map[string]any{"post_id": postID, "deleted": true}, nil); err != nil {
		t.Fatalf("delete post %d: %v", postID, err)
	}
}

// CreateComment creates a comment; parentID 0 means a top-level comment.
func (c *piefedClient) CreateComment(t *testing.T, postID, parentID int, content string) lemmyComment {
	t.Helper()
	body := map[string]any{"post_id": postID, "body": content}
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
	if err := c.do(http.MethodPost, "/comment", body, &out); err != nil {
		t.Fatalf("create comment on post %d: %v", postID, err)
	}
	if out.CommentView.Comment.ID == 0 || out.CommentView.Comment.APID == "" {
		t.Fatalf("create comment on post %d: no id or ap_id in response", postID)
	}
	return lemmyComment{ID: out.CommentView.Comment.ID, APID: out.CommentView.Comment.APID}
}

func (c *piefedClient) DeleteComment(t *testing.T, commentID int) {
	t.Helper()
	if err := c.do(http.MethodPost, "/comment/delete", map[string]any{"comment_id": commentID, "deleted": true}, nil); err != nil {
		t.Fatalf("delete comment %d: %v", commentID, err)
	}
}

// piefedVoteScore checks the suite's vote score: PieFed takes 1, -1 and 0
// (retract) as they are (piefed app/api/alpha/schema.py:1233, :1395-1397).
func piefedVoteScore(t *testing.T, score int) int {
	t.Helper()
	if score != 1 && score != -1 && score != 0 {
		t.Fatalf("vote score %d: want 1, -1 or 0", score)
	}
	return score
}

func (c *piefedClient) VotePost(t *testing.T, postID, score int) {
	t.Helper()
	if err := c.do(http.MethodPost, "/post/like",
		map[string]any{"post_id": postID, "score": piefedVoteScore(t, score)}, nil); err != nil {
		t.Fatalf("vote %+d on post %d: %v", score, postID, err)
	}
}

func (c *piefedClient) VoteComment(t *testing.T, commentID, score int) {
	t.Helper()
	if err := c.do(http.MethodPost, "/comment/like",
		map[string]any{"comment_id": commentID, "score": piefedVoteScore(t, score)}, nil); err != nil {
		t.Fatalf("vote %+d on comment %d: %v", score, commentID, err)
	}
}

// UploadImage uploads image bytes through POST /api/alpha/upload/image
// (multipart field "file", piefed app/api/alpha/routes.py:1634-1641) and
// returns the image URL PieFed answers with (on https://piefed.test).
func (c *piefedClient) UploadImage(t *testing.T, filename string, data []byte) string {
	t.Helper()
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	part, err := mw.CreateFormFile("file", filename)
	if err != nil {
		t.Fatalf("upload image: build multipart: %v", err)
	}
	if _, err := part.Write(data); err != nil {
		t.Fatalf("upload image: write multipart: %v", err)
	}
	if err := mw.Close(); err != nil {
		t.Fatalf("upload image: close multipart: %v", err)
	}
	req, err := http.NewRequest(http.MethodPost, c.URL()+"/api/alpha/upload/image", &buf)
	if err != nil {
		t.Fatalf("upload image: build request: %v", err)
	}
	req.Header.Set("Content-Type", mw.FormDataContentType())
	var out struct {
		URL string `json:"url"`
	}
	if err := c.send(req, &out); err != nil {
		t.Fatalf("upload image: %v", err)
	}
	if out.URL == "" {
		t.Fatal("upload image: no url in response")
	}
	return out.URL
}

// CreateImagePost creates a post whose url is an already uploaded image,
// optionally NSFW-flagged and alt-texted.
func (c *piefedClient) CreateImagePost(t *testing.T, communityID int, title, imageURL, altText string, nsfw bool) lemmyPost {
	t.Helper()
	request := map[string]any{"title": title, "community_id": communityID, "url": imageURL, "nsfw": nsfw}
	if altText != "" {
		request["alt_text"] = altText
	}
	return c.createPost(t, request, "create image post %q", title)
}

func (c *piefedClient) ModRemovePost(t *testing.T, postID int, reason string) {
	t.Helper()
	c.removePost(t, postID, true, reason)
}

func (c *piefedClient) ModRestorePost(t *testing.T, postID int) {
	t.Helper()
	c.removePost(t, postID, false, "")
}

// removePost is a moderator action (POST /api/alpha/post/remove).
func (c *piefedClient) removePost(t *testing.T, postID int, removed bool, reason string) {
	t.Helper()
	body := map[string]any{"post_id": postID, "removed": removed}
	if reason != "" {
		body["reason"] = reason
	}
	if err := c.do(http.MethodPost, "/post/remove", body, nil); err != nil {
		t.Fatalf("remove post %d (removed=%v): %v", postID, removed, err)
	}
}

// SetBio sets the user's bio (markdown) through PUT
// /api/alpha/user/save_user_settings.
func (c *piefedClient) SetBio(t *testing.T, bio string) {
	t.Helper()
	if err := c.do(http.MethodPut, "/user/save_user_settings", map[string]any{"bio": bio}, nil); err != nil {
		t.Fatalf("save bio: %v", err)
	}
}

// DeleteAccount deletes the account the way its own web route does (piefed
// app/user/routes.py:1183-1200, which federates the actor's Delete with
// removeData through send_deletion_requests). The /api/alpha route is a stub
// (piefed app/api/alpha/routes.py:1738) and the web route needs a browser
// session and its CSRF form, so the seeder script runs the route's steps.
func (c *piefedClient) DeleteAccount(t *testing.T) {
	t.Helper()
	if c.username == "" || c.username == c.config.adminUsername {
		t.Fatal("DeleteAccount: only a registered user can delete itself")
	}
	c.script(t, "delete-user", c.username)
}

// listPosts reads the community's 50 newest posts once (GET
// /api/alpha/post/list; deleted posts are never listed, piefed
// app/api/alpha/utils/post.py:147).
func (c *piefedClient) listPosts(communityID int) ([]piefedPostView, error) {
	query := url.Values{
		"community_id": {fmt.Sprint(communityID)},
		"sort":         {"New"},
		"type_":        {"All"},
		"limit":        {"50"},
	}
	var out struct {
		Posts []piefedPostView `json:"posts"`
	}
	if err := c.do(http.MethodGet, "/post/list?"+query.Encode(), nil, &out); err != nil {
		return nil, err
	}
	return out.Posts, nil
}

// ReadPost reads the community's newest posts once and returns the stored
// body of the post titled title.
func (c *piefedClient) ReadPost(communityID int, title string) (body string, found bool, err error) {
	post, found, err := c.PostByTitle(communityID, title)
	return post.Body, found, err
}

// ── lemmyPeer implementation: PieFed ───────────────────────────────────────

// URL is the peer's API origin as the host reaches it: handle-tls's loopback
// port. The harness transport (peerAddressTransport) sends a request for it to the
// peer's host, so TLS and Host are piefed.test.
func (c *piefedClient) URL() string            { return "https://" + c.config.loopbackAddress() }
func (c *piefedClient) ComposeService() string { return c.config.service }

func (c *piefedClient) StopContainer(t *testing.T) {
	t.Helper()
	stopPeerContainer(t, c.ComposeService())
}

// StartContainer starts the peer's container and waits until /api/alpha/site
// answers through handle-tls.
func (c *piefedClient) StartContainer(t *testing.T) {
	t.Helper()
	peerCompose(t, c.ComposeService(), "start")
	deadline := time.Now().Add(stackTimeout)
	for {
		err := probeHTTP(c.httpClient(), c.URL()+"/api/alpha/site")
		if err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s did not come back within %s: %v", c.ComposeService(), stackTimeout, err)
		}
		time.Sleep(time.Second)
	}
}

func (c *piefedClient) RegisterLemmyUser(t *testing.T, username string) lemmyPeer {
	t.Helper()
	return c.RegisterPiefedUser(t, username)
}

// CreateCommunityWith creates a community (POST /api/alpha/community; piefed
// app/api/alpha/schema.py:728-741). Description is PieFed's description.
// PieFed has no visibility or post vote settings, so the client refuses them.
// A community PieFed did not store with the requested NSFW flag or posting
// restriction would let a scenario pass on an ordinary one, so the response
// is checked.
func (c *piefedClient) CreateCommunityWith(t *testing.T, name, title string, options lemmyCommunityOptions) lemmyCommunity {
	t.Helper()
	if options.Visibility != "" || options.PostUpvotes != "" || options.PostDownvotes != "" {
		t.Fatalf("create community %s: PieFed has no visibility %q or post vote settings %q/%q "+
			"(piefed app/api/alpha/schema.py:728-741)",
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
		body["restricted_to_mods"] = true
	}
	var out struct {
		CommunityView struct {
			Community struct {
				ID               int    `json:"id"`
				Name             string `json:"name"`
				ActorID          string `json:"actor_id"`
				NSFW             bool   `json:"nsfw"`
				RestrictedToMods bool   `json:"restricted_to_mods"`
			} `json:"community"`
		} `json:"community_view"`
	}
	if err := c.do(http.MethodPost, "/community", body, &out); err != nil {
		t.Fatalf("create community %s: %v", name, err)
	}
	community := out.CommunityView.Community
	if community.NSFW != options.NSFW {
		t.Fatalf("create community %s: %s stored nsfw = %v, want %v", name, c.config.name, community.NSFW, options.NSFW)
	}
	if community.RestrictedToMods != options.PostingRestrictedToMods {
		t.Fatalf("create community %s: %s stored restricted_to_mods = %v, want %v",
			name, c.config.name, community.RestrictedToMods, options.PostingRestrictedToMods)
	}
	if community.ID == 0 || community.ActorID == "" {
		t.Fatalf("create community %s: no id or actor_id in response", name)
	}
	return lemmyCommunity{ID: community.ID, Name: community.Name, APID: community.ActorID}
}

// Person looks a local user up by name (GET /api/alpha/user). Its id is the
// person_id /api/alpha/user/ban takes.
func (c *piefedClient) Person(t *testing.T, username string) lemmyPerson {
	t.Helper()
	var out struct {
		PersonView struct {
			Person struct {
				ID      int    `json:"id"`
				ActorID string `json:"actor_id"`
			} `json:"person"`
		} `json:"person_view"`
	}
	if err := c.do(http.MethodGet, "/user?username="+url.QueryEscape(username), nil, &out); err != nil {
		t.Fatalf("look up %s user %s: %v", c.config.name, username, err)
	}
	person := out.PersonView.Person
	if person.ID == 0 || person.ActorID == "" {
		t.Fatalf("look up %s user %s: no id or actor_id in response", c.config.name, username)
	}
	return lemmyPerson{ID: person.ID, ActorID: person.ActorID}
}

// SiteActorID is the local site's actor id (GET /api/alpha/site, site.actor_id).
func (c *piefedClient) SiteActorID(t *testing.T) string {
	t.Helper()
	var out struct {
		Site struct {
			ActorID string `json:"actor_id"`
		} `json:"site"`
	}
	if err := c.do(http.MethodGet, "/site", nil, &out); err != nil {
		t.Fatalf("read %s site: %v", c.config.name, err)
	}
	if out.Site.ActorID == "" {
		t.Fatalf("read %s site: no actor_id in response", c.config.name)
	}
	return out.Site.ActorID
}

// BanFromSite is a site admin action: ban personID from the instance and
// purge their content (POST /api/alpha/user/ban with purge_content, piefed
// app/api/alpha/schema.py:1077-1082, app/shared/user.py:160-170). PieFed caps
// the reason at 50 characters.
func (c *piefedClient) BanFromSite(t *testing.T, personID int, reason string) {
	t.Helper()
	if err := c.do(http.MethodPost, "/user/ban", map[string]any{
		"person_id": personID, "ban_ip_address": false, "purge_content": true, "reason": reason,
	}, nil); err != nil {
		t.Fatalf("site-ban person %d: %v", personID, err)
	}
}

// PurgePost permanently deletes postID from PieFed's database. The API purge
// is a stub (piefed app/api/alpha/routes.py:1765), so the seeder script runs
// the web purge's steps (piefed app/post/routes.py:1226-1240), marking the
// post deleted first because the web purge takes only a deleted post.
// Neither step federates anything.
func (c *piefedClient) PurgePost(t *testing.T, postID int, reason string) {
	t.Helper()
	t.Logf("purge %s post %d (%s)", c.config.name, postID, reason)
	c.script(t, "purge-post", fmt.Sprint(postID))
}

// HideCommunity has no PieFed 1.8.8 route: PUT /api/alpha/community/hide is a
// stub answering not_yet_implemented (piefed app/api/alpha/routes.py:1727).
func (c *piefedClient) HideCommunity(communityID int, hidden bool) error {
	return fmt.Errorf("hide community %d (hidden=%v): PieFed 1.8.8 has no hide-community route "+
		"(piefed app/api/alpha/routes.py:1727 is a stub)", communityID, hidden)
}

// FeaturePostLocal pins or unpins a post to the top of the instance (POST
// /api/alpha/post/feature, feature_type Local; piefed
// app/api/alpha/schema.py:25, :1516-1519).
func (c *piefedClient) FeaturePostLocal(postID int, featured bool) error {
	return c.do(http.MethodPost, "/post/feature",
		map[string]any{"post_id": postID, "featured": featured, "feature_type": "Local"}, nil)
}

// RemoveComment is a moderator action (POST /api/alpha/comment/remove);
// removed false restores the comment.
func (c *piefedClient) RemoveComment(t *testing.T, commentID int, removed bool, reason string) {
	t.Helper()
	body := map[string]any{"comment_id": commentID, "removed": removed}
	if reason != "" {
		body["reason"] = reason
	}
	if err := c.do(http.MethodPost, "/comment/remove", body, nil); err != nil {
		t.Fatalf("remove comment %d (removed=%v): %v", commentID, removed, err)
	}
}

// BanFromCommunity is a moderator action: ban personID from communityID
// permanently (POST /api/alpha/community/moderate/ban; piefed
// app/api/alpha/schema.py:866-872) or lift the ban as this account through
// the seeder script, because PUT /api/alpha/community/moderate/unban fails
// before it federates the Undo Block (e2e_piefed.py unban-community).
func (c *piefedClient) BanFromCommunity(t *testing.T, communityID, personID int, ban bool, reason string) {
	t.Helper()
	if !ban {
		c.script(t, "unban-community", fmt.Sprint(communityID), fmt.Sprint(personID), c.username)
		return
	}
	if err := c.do(http.MethodPost, "/community/moderate/ban", map[string]any{
		"community_id": communityID, "user_id": personID, "reason": reason, "permanent": true,
	}, nil); err != nil {
		t.Fatalf("community-ban person %d from community %d: %v", personID, communityID, err)
	}
}

// AwaitRemoteFollowers polls the seeder's count of the community's members
// from other instances: PieFed's API counts do not drop when a remote member
// leaves (piefed app/activitypub/routes.py:1664-1667).
func (c *piefedClient) AwaitRemoteFollowers(t *testing.T, communityID, want int, when string) {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	var last string
	for {
		out, err := runPiefedScript(c.config, "remote-followers", fmt.Sprint(communityID))
		var got int
		switch {
		case err != nil:
			last = "error: " + err.Error()
		default:
			if _, scanErr := fmt.Sscan(lastLine(out), &got); scanErr != nil {
				last = fmt.Sprintf("unparsable count %q", out)
			} else if got == want {
				return
			} else {
				last = fmt.Sprintf("%d remote followers", got)
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s community %d %s never had %d remote followers within %s (last: %s)",
				c.config.name, communityID, when, want, eventTimeout, last)
		}
		time.Sleep(time.Second)
	}
}

// resolveCommunityByName looks a remote community up by name@host (GET
// /api/alpha/community?name=) and returns its local id and the actor_id
// PieFed stored for it. PieFed answers an authenticated lookup of a community
// it does not have with an error, after it has WebFingered and fetched it
// (piefed app/api/alpha/utils/community.py:126-148, search_for_community), so
// the lookup is polled until the community is there.
func (c *piefedClient) resolveCommunityByName(t *testing.T, identifier string) lemmyCommunityActor {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	var last string
	for {
		var out struct {
			CommunityView struct {
				Community lemmyCommunityActor `json:"community"`
			} `json:"community_view"`
		}
		err := c.do(http.MethodGet, "/community?name="+url.QueryEscape(identifier), nil, &out)
		switch {
		case err != nil:
			last = "error: " + err.Error()
		case out.CommunityView.Community.ID == 0:
			last = "answered without a community"
		default:
			return out.CommunityView.Community
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s never found community %s within %s (last: %s)", c.config.name, identifier, eventTimeout, last)
		}
		time.Sleep(time.Second)
	}
}

// piefedFollowState is the seeder's view of a local user's Follow of a
// remote community (e2e_piefed.py follow-state): the Follow's id and
// "accepted", "pending" or "not-followed".
type piefedFollowState struct {
	FollowID string `json:"follow_id"`
	State    string `json:"state"`
}

// followHostedCommunity follows a remote community as this user (POST
// /api/alpha/community/follow) and polls until PieFed has processed the
// community's Accept of that Follow. The API cannot show it: PieFed adds
// the membership as it sends the Follow, so community_view.subscribed is
// "Subscribed" whether or not an Accept ever comes (piefed
// app/shared/community.py:32-48, app/api/alpha/views.py:657-668). The seeder
// reads PieFed's inbox log for a successful Accept embedding this Follow.
func (c *piefedClient) followHostedCommunity(t *testing.T, community lemmyCommunityActor) {
	t.Helper()
	if err := c.do(http.MethodPost, "/community/follow",
		map[string]any{"community_id": community.ID, "follow": true}, nil); err != nil {
		t.Fatalf("follow community %d (%s) on %s: %v", community.ID, community.ActorID, c.config.name, err)
	}
	deadline := time.Now().Add(eventTimeout)
	var last string
	for {
		out, err := runPiefedScript(c.config, "follow-state", c.username, strconv.Itoa(community.ID))
		var state piefedFollowState
		switch {
		case err != nil:
			last = "error: " + err.Error()
		case json.Unmarshal([]byte(lastLine(out)), &state) != nil:
			last = fmt.Sprintf("unparsable follow state %q", out)
		case state.State == "accepted":
			return
		default:
			last = fmt.Sprintf("follow %s state = %s", state.FollowID, state.State)
		}
		if time.Now().After(deadline) {
			t.Fatalf("follow of community %d (%s) by %s on %s was never accepted within %s (last: %s)",
				community.ID, community.ActorID, c.username, c.config.name, eventTimeout, last)
		}
		time.Sleep(time.Second)
	}
}

// lastLine is the last non-empty line of out.
func lastLine(out string) string {
	lines := strings.Split(strings.TrimSpace(out), "\n")
	return strings.TrimSpace(lines[len(lines)-1])
}

// contentFlags reads the deleted and removed flags of the post or comment
// (kind "post" or "comment"), GET /api/alpha/post or /api/alpha/comment.
func (c *piefedClient) contentFlags(kind string, id int) (lemmyContentFlags, error) {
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
		return lemmyContentFlags{}, fmt.Errorf("unknown content kind %q", kind)
	}
	if err := c.do(http.MethodGet, fmt.Sprintf("/%s?id=%d", kind, id), nil, &out); err != nil {
		return lemmyContentFlags{}, err
	}
	if kind == "post" {
		return out.PostView.Post, nil
	}
	return out.CommentView.Comment, nil
}

func (c *piefedClient) AwaitContentFlag(t *testing.T, kind string, id int, flag string, want bool, when string) {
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
			t.Fatalf("%s %d on %s never had %s = %v %s within %s (last: %s)",
				kind, id, c.config.name, flag, want, when, eventTimeout, last)
		}
		time.Sleep(time.Second)
	}
}

func (c *piefedClient) RequireContentFlag(t *testing.T, kind string, id int, flag string, want bool, when string) {
	t.Helper()
	flags, err := c.contentFlags(kind, id)
	if err != nil {
		t.Fatalf("read %s %d on %s %s: %v", kind, id, c.config.name, when, err)
	}
	if got := contentFlag(t, flags, flag); got != want {
		t.Errorf("%s %d on %s has %s = %v %s, want %v", kind, id, c.config.name, flag, got, when, want)
	}
}

// awaitPost polls the community's posts until the one titled title passes
// match.
func (c *piefedClient) awaitPost(t *testing.T, communityID int, title string, match func(piefedPostView) bool) piefedPostView {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	for {
		posts, err := c.listPosts(communityID)
		for _, p := range posts {
			if p.Post.Title == title && match(p) {
				return p
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("post %q never listed in %s community %d within %s (last error: %v)",
				title, c.config.name, communityID, eventTimeout, err)
		}
		time.Sleep(time.Second)
	}
}

func (c *piefedClient) AwaitPostID(t *testing.T, communityID int, title string) int {
	t.Helper()
	return c.awaitPost(t, communityID, title, func(piefedPostView) bool { return true }).Post.ID
}

func (c *piefedClient) AwaitPostCreatorID(t *testing.T, communityID int, title string) int {
	t.Helper()
	return c.awaitPost(t, communityID, title, func(p piefedPostView) bool { return p.Creator.ID != 0 }).Creator.ID
}

func (c *piefedClient) PostByTitle(communityID int, title string) (post lemmyPostFields, found bool, err error) {
	posts, err := c.listPosts(communityID)
	if err != nil {
		return lemmyPostFields{}, false, err
	}
	for _, p := range posts {
		if p.Post.Title == title {
			return p.fields(), true, nil
		}
	}
	return lemmyPostFields{}, false, nil
}

// piefedListedComment is the comment of one item of GET
// /api/alpha/comment/list.
type piefedListedComment struct {
	ID   int    `json:"id"`
	Body string `json:"body"`
}

// listComments reads the 50 newest comments matching filter (post_id or
// community_id) once.
func (c *piefedClient) listComments(filter string, id int) ([]piefedListedComment, error) {
	query := url.Values{
		filter:  {fmt.Sprint(id)},
		"sort":  {"New"},
		"type_": {"All"},
		"limit": {"50"},
	}
	var out struct {
		Comments []struct {
			Comment piefedListedComment `json:"comment"`
		} `json:"comments"`
	}
	if err := c.do(http.MethodGet, "/comment/list?"+query.Encode(), nil, &out); err != nil {
		return nil, err
	}
	comments := make([]piefedListedComment, 0, len(out.Comments))
	for _, item := range out.Comments {
		comments = append(comments, item.Comment)
	}
	return comments, nil
}

// awaitComment polls the comments matching filter until match accepts one.
func (c *piefedClient) awaitComment(filter string, id int, match func(piefedListedComment) bool) (piefedListedComment, error) {
	deadline := time.Now().Add(eventTimeout)
	for {
		comments, err := c.listComments(filter, id)
		for _, comment := range comments {
			if match(comment) {
				return comment, nil
			}
		}
		if time.Now().After(deadline) {
			return piefedListedComment{}, fmt.Errorf("none within %s (last list error: %v)", eventTimeout, err)
		}
		time.Sleep(time.Second)
	}
}

func (c *piefedClient) AwaitCommentID(t *testing.T, postID int, body string) int {
	t.Helper()
	comment, err := c.awaitComment("post_id", postID, func(comment piefedListedComment) bool {
		return strings.Contains(comment.Body, body)
	})
	if err != nil {
		t.Fatalf("comment %q never reached post %d on %s: %v", body, postID, c.config.name, err)
	}
	return comment.ID
}

func (c *piefedClient) AwaitCommentContaining(t *testing.T, communityID int, marker, commentURI string) string {
	t.Helper()
	comment, err := c.awaitComment("community_id", communityID, func(comment piefedListedComment) bool {
		return strings.Contains(comment.Body, marker)
	})
	if err != nil {
		t.Fatalf("no comment containing %q (%s) reached %s community %d: %v", marker, commentURI, c.config.name, communityID, err)
	}
	return comment.Body
}

func (c *piefedClient) AwaitCommentByContent(t *testing.T, communityID int, content, commentURI string) int {
	t.Helper()
	comment, err := c.awaitComment("community_id", communityID, func(comment piefedListedComment) bool {
		return comment.Body == content
	})
	if err != nil {
		t.Fatalf("comment %s (%q) never reached %s community %d: %v", commentURI, content, c.config.name, communityID, err)
	}
	return comment.ID
}

// CommentContent reads one comment's stored body (GET /api/alpha/comment).
func (c *piefedClient) CommentContent(commentID int) (string, error) {
	var out struct {
		CommentView struct {
			Comment struct {
				Body string `json:"body"`
			} `json:"comment"`
		} `json:"comment_view"`
	}
	if err := c.do(http.MethodGet, fmt.Sprintf("/comment?id=%d", commentID), nil, &out); err != nil {
		return "", err
	}
	return out.CommentView.Comment.Body, nil
}

// CommentParentID reads a comment's parent comment id from the path PieFed
// serves for it (GET /api/alpha/comment; piefed v1.8.8
// app/api/alpha/views.py:809 joins post_reply.path, [0, ancestors..., id]).
func (c *piefedClient) CommentParentID(commentID int) (int, error) {
	var out struct {
		CommentView struct {
			Comment struct {
				Path string `json:"path"`
			} `json:"comment"`
		} `json:"comment_view"`
	}
	if err := c.do(http.MethodGet, fmt.Sprintf("/comment?id=%d", commentID), nil, &out); err != nil {
		return 0, err
	}
	return commentParentFromPath(out.CommentView.Comment.Path)
}

func (c *piefedClient) CommentIDByContent(communityID int, content string) (id int, found bool, err error) {
	comments, err := c.listComments("community_id", communityID)
	if err != nil {
		return 0, false, err
	}
	for _, comment := range comments {
		if comment.Body == content {
			return comment.ID, true, nil
		}
	}
	return 0, false, nil
}

// PostScore reads a post's score (GET /api/alpha/post, post_view.counts.score).
func (c *piefedClient) PostScore(postID int) (int, error) {
	var out struct {
		PostView piefedPostView `json:"post_view"`
	}
	if err := c.do(http.MethodGet, fmt.Sprintf("/post?id=%d", postID), nil, &out); err != nil {
		return 0, err
	}
	if out.PostView.Counts.Score == nil {
		return 0, fmt.Errorf("post %d carries no score", postID)
	}
	return *out.PostView.Counts.Score, nil
}

// PostRemovalLog reads the post's ModRemovePost modlog entries (GET
// /api/alpha/modlog; piefed app/api/alpha/utils/misc.py:470-549). PieFed logs
// a federated removal or restore by another account under the acting user
// (piefed app/activitypub/util.py:2004-2007, :2063-2066) and shows a
// non-admin only public entries (misc.py:485-486, public_modlog off by
// default), so read it as the lane's admin.
func (c *piefedClient) PostRemovalLog(postID int) ([]peerPostRemoval, error) {
	var out lemmyModlogRemovedPosts
	if err := c.do(http.MethodGet, fmt.Sprintf("/modlog?type_=ModRemovePost&post_id=%d", postID), nil, &out); err != nil {
		return nil, err
	}
	return out.removals(), nil
}

// CommunityBanLog reads the person's ModBanFromCommunity modlog entries in
// the community (GET /api/alpha/modlog with community_id and other_person_id;
// piefed app/api/alpha/utils/misc.py:470-549, :623-640). PieFed logs a
// federated community Block or Undo Block under the blocker, the activity's
// actor (piefed app/activitypub/util.py:2273-2275, :2335-2337), and shows a
// non-admin only public entries (misc.py:485-486), so read it as the lane's
// admin.
func (c *piefedClient) CommunityBanLog(communityID, personID int) ([]peerCommunityBan, error) {
	var out lemmyModlogBannedFromCommunity
	if err := c.do(http.MethodGet, fmt.Sprintf("/modlog?type_=ModBanFromCommunity&community_id=%d&other_person_id=%d",
		communityID, personID), nil, &out); err != nil {
		return nil, err
	}
	return out.bans(), nil
}

// CommentCreatorBannedFromCommunity reads comment_view.creator_banned_from_community
// (GET /api/alpha/comment; piefed app/api/alpha/utils/reply.py:417-423,
// app/api/alpha/views.py:877-880, :907), which PieFed computes from the
// community_ban rows a Block adds and an Undo Block deletes
// (app/utils.py:1553-1559; app/activitypub/util.py:2212-2240, :2309-2310).
func (c *piefedClient) CommentCreatorBannedFromCommunity(commentID int) (bool, error) {
	var out struct {
		CommentView struct {
			CreatorBannedFromCommunity *bool `json:"creator_banned_from_community"`
		} `json:"comment_view"`
	}
	if err := c.do(http.MethodGet, fmt.Sprintf("/comment?id=%d", commentID), nil, &out); err != nil {
		return false, err
	}
	if out.CommentView.CreatorBannedFromCommunity == nil {
		return false, fmt.Errorf("comment %d view carries no creator_banned_from_community", commentID)
	}
	return *out.CommentView.CreatorBannedFromCommunity, nil
}

// LockComment locks a comment and its replies (POST /api/alpha/comment/lock;
// piefed app/api/alpha/schema.py:1321-1323, which takes no reason); locked
// false lifts it.
func (c *piefedClient) LockComment(t *testing.T, commentID int, locked bool, reason string) {
	t.Helper()
	if err := c.do(http.MethodPost, "/comment/lock", map[string]any{"comment_id": commentID, "locked": locked}, nil); err != nil {
		t.Fatalf("lock comment %d (locked=%v, reason %q): %v", commentID, locked, reason, err)
	}
}

// WarnPost has no PieFed route: /api/alpha has no post warning (piefed
// app/api/alpha/routes.py, the /post routes at :508-872), so only scenarios
// whose piefed cell is na call it.
func (c *piefedClient) WarnPost(t *testing.T, postID int, reason string) {
	t.Helper()
	t.Fatalf("warn post %d (%q): PieFed 1.8.8 has no post warning route (piefed app/api/alpha/routes.py:508-872)", postID, reason)
}

// piefed returns the lane's peer as its admin on the PieFed-family lanes
// (piefed, pylova); a lane whose peer is not PieFed-family fails the scenario.
func (h *harness) piefed(t *testing.T) *piefedClient {
	t.Helper()
	piefed, ok := h.peer.(*piefedClient)
	if !ok {
		t.Fatalf("peer %s is not a PieFed-family peer", h.peer.Name())
	}
	return piefed
}

// SetCommunityDownvoteMode sets the community's downvote_accept_mode
// (piefed app/models.py:616; app/constants.py:86-90) as the site admin. The
// /api/alpha community schema has no such field (piefed
// app/api/alpha/schema.py:728-741), so it goes through the seeder script.
func (c *piefedClient) SetCommunityDownvoteMode(t *testing.T, communityID, mode int) {
	t.Helper()
	out := c.script(t, "downvote-mode", fmt.Sprint(communityID), fmt.Sprint(mode))
	if got := lastLine(out); got != fmt.Sprint(mode) {
		t.Fatalf("set downvote_accept_mode of community %d to %d: stored %q", communityID, mode, got)
	}
}

// piefedActivityLogEntry is one row PieFed logged for an incoming activity
// (ActivityPubLog, piefed app/models.py:3613-3621): its type ("Create",
// "Dislike"...), result ("success", "failure", "ignored") and message.
type piefedActivityLogEntry struct {
	Type    string `json:"type"`
	Result  string `json:"result"`
	Message string `json:"message"`
}

// ActivityLog reads the rows PieFed logged for the incoming activity whose
// id is activityID, oldest first, through the seeder script (e2e_piefed.py
// activity-log): PieFed answers an inbox POST 200 whatever it then did with
// the activity, and records its outcome only there.
func (c *piefedClient) ActivityLog(t *testing.T, activityID string) []piefedActivityLogEntry {
	t.Helper()
	out := c.script(t, "activity-log", activityID)
	var entries []piefedActivityLogEntry
	for line := range strings.Lines(out) {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		var entry piefedActivityLogEntry
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			t.Fatalf("decode PieFed's log row of %s %q: %v", activityID, line, err)
		}
		entries = append(entries, entry)
	}
	return entries
}

// piefedRemoteUser is what the new-account post cap reads of a remote
// account (piefed app/utils.py:2105).
type piefedRemoteUser struct {
	PostCount           int  `json:"post_count"`
	CreatedVeryRecently bool `json:"created_very_recently"`
}

// RemoteUser reads the post_count and created_very_recently() of the remote
// account whose actor id is profileID, through the seeder script
// (e2e_piefed.py remote-user).
func (c *piefedClient) RemoteUser(t *testing.T, profileID string) piefedRemoteUser {
	t.Helper()
	out := c.script(t, "remote-user", profileID)
	var user piefedRemoteUser
	if err := json.Unmarshal([]byte(lastLine(out)), &user); err != nil {
		t.Fatalf("decode PieFed's account %s %q: %v", profileID, out, err)
	}
	return user
}

// ── PyLova seeder calls ────────────────────────────────────────────────────
// The calls below cite PyLova source and are used on the PyLova lane only.

// ModRemovePostWebForm removes postID as the client's moderator account the
// way PyLova's web form does: mod_remove_post with an empty reason (pylova
// app/post/routes.py:1160-1186), so the federated Delete carries no summary
// (pylova app/shared/tasks/deletes.py:157-158). The web route needs a
// browser session and its CSRF form, so the seeder script makes the route's
// call (e2e_piefed.py mod-remove-post).
func (c *piefedClient) ModRemovePostWebForm(t *testing.T, postID int) {
	t.Helper()
	c.script(t, "mod-remove-post", fmt.Sprint(postID), c.username)
}

// ModRestorePostWebForm restores postID as the client's moderator account the
// way PyLova's web form does: mod_restore_post with an empty reason (pylova
// app/post/routes.py:1192-1203), through the seeder script
// (e2e_piefed.py mod-restore-post).
func (c *piefedClient) ModRestorePostWebForm(t *testing.T, postID int) {
	t.Helper()
	c.script(t, "mod-restore-post", fmt.Sprint(postID), c.username)
}

// DeleteCommunity deletes a local community through POST
// /api/alpha/community/delete {community_id, deleted: true} (pylova
// app/api/alpha/routes.py:301, app/shared/community.py:438).
func (c *piefedClient) DeleteCommunity(t *testing.T, communityID int) {
	t.Helper()
	if err := c.do(http.MethodPost, "/community/delete",
		map[string]any{"community_id": communityID, "deleted": true}, nil); err != nil {
		t.Fatalf("delete community %d: %v", communityID, err)
	}
}

// piefedRemoteIdentity is what the peer stored as a remote account's names:
// user_name (its preferredUsername) and ap_id (pylova
// app/activitypub/util.py:1063-1072).
type piefedRemoteIdentity struct {
	UserName string `json:"user_name"`
	APID     string `json:"ap_id"`
}

// RemoteUserIdentity reads the user_name and ap_id of the remote account
// whose actor id is profileID, through the seeder script; ap_id is not in
// /api/alpha (pylova app/api/alpha/views.py:323-329).
func (c *piefedClient) RemoteUserIdentity(t *testing.T, profileID string) piefedRemoteIdentity {
	t.Helper()
	out := c.script(t, "remote-identity", profileID)
	var identity piefedRemoteIdentity
	if err := json.Unmarshal([]byte(lastLine(out)), &identity); err != nil {
		t.Fatalf("decode %s's account %s %q: %v", c.config.name, profileID, out, err)
	}
	return identity
}

// piefedPostVote is the peer's stored PostVote row of one account on one
// post: its effect (pylova app/models.py:3398).
type piefedPostVote struct {
	Effect float64 `json:"effect"`
}

// PostVote reads the PostVote row of the remote account whose actor id is
// profileID on postID, through the seeder script. found is false when the
// peer stored no row; a missing row never reads as effect 0.
func (c *piefedClient) PostVote(t *testing.T, postID int, profileID string) (vote piefedPostVote, found bool) {
	t.Helper()
	out := c.script(t, "post-vote", fmt.Sprint(postID), profileID)
	var row struct {
		Found  bool     `json:"found"`
		Effect *float64 `json:"effect"`
	}
	if err := json.Unmarshal([]byte(lastLine(out)), &row); err != nil {
		t.Fatalf("decode %s's PostVote of %s on post %d %q: %v", c.config.name, profileID, postID, out, err)
	}
	if !row.Found {
		return piefedPostVote{}, false
	}
	if row.Effect == nil {
		t.Fatalf("%s's PostVote of %s on post %d has no effect: %q", c.config.name, profileID, postID, out)
	}
	return piefedPostVote{Effect: *row.Effect}, true
}

// PostRankingScore reads post.score, the ranking score a vote's effect moves
// (pylova app/models.py:1628, :2604-2621), through the seeder script; the API's
// counts.score is up_votes - down_votes instead (pylova
// app/api/alpha/views.py:107).
func (c *piefedClient) PostRankingScore(t *testing.T, postID int) int {
	t.Helper()
	out := c.script(t, "post-score", fmt.Sprint(postID))
	score, err := strconv.Atoi(lastLine(out))
	if err != nil {
		t.Fatalf("decode %s's post.score of post %d %q: %v", c.config.name, postID, out, err)
	}
	return score
}
