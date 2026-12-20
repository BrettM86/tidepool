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

// ── Mbin peer (mbin lane, Mbin 1.11.0 behind handle-tls) ──────────────────
//
// The client drives Mbin's REST API (/api, OAuth2 bearer tokens) and, for
// what the API cannot do or Mbin rate-limits, its console (bin/console in
// the mbin container).

// mbinConfig is where the mbin lane's peer lives (docker-compose.e2e.yml,
// profile mbin).
type mbinConfig struct {
	// name is the peer's TIDEPOOL_E2E_PEER name and coverage-table column.
	name string
	// host is the bare host of Mbin's ActivityPub ids (KBIN_DOMAIN) and the
	// TLS server name handle-tls serves it under.
	host string
	// service is the compose service that runs Mbin's php app;
	// messengerService runs its messenger workers.
	service          string
	messengerService string
	// portVariable names the env var overriding defaultPort, the loopback
	// port handle-tls publishes Mbin's https site on.
	portVariable string
	defaultPort  string
	// nameLimit is the longest magazine name Mbin accepts
	// (src/Utils/RegPatterns.php MAGAZINE_NAME, 25), which is under its
	// username limit (30).
	nameLimit int
}

// mbinLane is the mbin lane's peer.
var mbinLane = mbinConfig{
	name:             "mbin",
	host:             "mbin.test",
	service:          "mbin",
	messengerService: "mbin-messenger",
	portVariable:     "MBIN_E2E_PORT",
	defaultPort:      "8546",
	nameLimit:        25,
}

// loopbackAddress is where the host reaches Mbin: handle-tls's published
// port.
func (cfg *mbinConfig) loopbackAddress() string {
	return "127.0.0.1:" + envOr(cfg.portVariable, cfg.defaultPort)
}

// tlsAddress is Mbin's host on the published port (SNI and Host mbin.test);
// the harness transport dials it at loopbackAddress.
func (cfg *mbinConfig) tlsAddress() string {
	return cfg.host + ":" + envOr(cfg.portVariable, cfg.defaultPort)
}

// mbinBotScopes are the OAuth scopes every lane bot's client holds: Mbin
// maps each to a role covering its sub-scopes (mbin
// config/packages/security.yaml role_hierarchy).
var mbinBotScopes = []string{"read", "write", "delete", "subscribe", "block", "vote", "report", "moderate", "user"}

// mbinAdminScopes adds the instance administration scope for the lane admin.
var mbinAdminScopes = append(append([]string(nil), mbinBotScopes...), "admin")

// mbinAdmin is the lane admin, made once by setupMbinSite.
var mbinAdmin *mbinClient

// mbinInstanceAdmin is the instance's human admin, created through the
// console (mbin:user:create --admin), so the instance has an admin of its
// own; it has no API token (Mbin's password grant is off), so the suite acts
// as the admin bot instead.
const (
	mbinInstanceAdmin         = "e2eadmin"
	mbinInstanceAdminPassword = "mbin-e2e-admin-pass"
)

// mbinClient is one Mbin account of the lane: the lane admin, or a bot (AP
// type Service) with its own OAuth client, created by RegisterMbinUser.
// Mbin's entry, comment and magazine ids are the ints of lemmyPost,
// lemmyComment and lemmyCommunity.
type mbinClient struct {
	h *harness
	// username is the account's Mbin username.
	username string
	// clientID and clientSecret are the account's OAuth client, which mints
	// its tokens (client_credentials).
	clientID     string
	clientSecret string
	scopes       []string

	// mu guards the token, which expires after an hour (mbin
	// config/packages/league_oauth2_server.yaml access_token_ttl).
	mu          sync.Mutex
	token       string
	tokenExpiry time.Time
}

var _ peer = (*mbinClient)(nil)

// setupMbinSite creates the instance admin (idempotent: an existing one is
// kept) and the lane's admin bot, which acts for the suite.
func (h *harness) setupMbinSite() error {
	out, err := runMbinConsole("mbin:user:create", mbinInstanceAdmin, mbinInstanceAdmin+"@mbin.test", mbinInstanceAdminPassword, "--admin")
	if err != nil && !strings.Contains(out, "User exists.") {
		return fmt.Errorf("create the instance admin: %w", err)
	}
	// Upstream's first setup (mbin docs/02-admin/04-running-mbin/01-first_setup.md):
	// the instance's own ActivityPub key pair, without which Mbin signs
	// nothing (ApHttpClient::getInstancePrivateKey), and the "random"
	// magazine unclassified remote content lands in.
	keyed, err := runMbinSQL("SELECT COUNT(*) FROM site WHERE private_key IS NOT NULL")
	if err != nil {
		return err
	}
	if keyed == "0" {
		if _, err := runMbinConsole("mbin:ap:keys:update"); err != nil {
			return fmt.Errorf("generate the instance keys: %w", err)
		}
		// Mbin caches the instance keys for a day, a missing one included
		// (mbin docs/02-admin/FAQ.md); drop the cached values.
		if _, err := runMbinConsole("cache:pool:clear", "cache.app"); err != nil {
			return fmt.Errorf("clear Mbin's app cache: %w", err)
		}
	}
	out, err = runMbinConsole("mbin:magazine:create", "random")
	if err != nil && !strings.Contains(out, "There already is a magazine") {
		return fmt.Errorf("create the random magazine: %w", err)
	}
	admin, err := registerMbinBot(h, "e2eadm"+h.suffix, mbinAdminScopes)
	if err != nil {
		return fmt.Errorf("create the admin bot: %w", err)
	}
	if _, err := runMbinConsole("mbin:user:admin", admin.username); err != nil {
		return fmt.Errorf("grant the admin bot administrator: %w", err)
	}
	mbinAdmin = admin
	return nil
}

// runMbinConsole runs Mbin's console in the mbin container as MBIN_USER (a
// root run would leave root-owned cache files the php app cannot write) and
// returns its combined output.
func runMbinConsole(args ...string) (string, error) {
	file, err := composeFilePath()
	if err != nil {
		return "", err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	command := append([]string{"compose", "-f", file, "exec", "-T", "-u", "1000:1000", mbinLane.service, "php", "bin/console", "--no-interaction"}, args...)
	cmd := exec.CommandContext(ctx, "docker", command...)
	cmd.Env = composeEnv()
	out, err := cmd.CombinedOutput()
	if err != nil {
		return string(out), fmt.Errorf("bin/console %s: %w\n%s", strings.Join(args, " "), err, truncate(out, 2000))
	}
	return string(out), nil
}

// runMbinSQL runs one query against Mbin's database (mbin-postgres) and
// returns its unaligned, tuples-only output, trimmed.
func runMbinSQL(query string) (string, error) {
	file, err := composeFilePath()
	if err != nil {
		return "", err
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, "docker", "compose", "-f", file, "exec", "-T", "mbin-postgres",
		"psql", "-U", "mbin", "-d", "mbin", "-tAc", query)
	cmd.Env = composeEnv()
	out, err := cmd.CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("mbin sql %q: %w\n%s", query, err, truncate(out, 1000))
	}
	return strings.TrimSpace(string(out)), nil
}

// console runs Mbin's console and fails the test on an error.
func (c *mbinClient) console(t *testing.T, args ...string) string {
	t.Helper()
	out, err := runMbinConsole(args...)
	if err != nil {
		t.Fatalf("mbin console: %v", err)
	}
	return out
}

// registerMbinBot creates an OAuth client with the client_credentials grant,
// whose bot user Mbin creates with it (mbin
// src/Controller/Api/OAuth2/CreateClientApi.php:122-139), verifies the bot
// (an unverified user is refused, mbin src/Security/UserChecker.php:57-60)
// and returns it holding a token.
func registerMbinBot(h *harness, username string, scopes []string) (*mbinClient, error) {
	request := map[string]any{
		"name":         "e2e " + username,
		"contactEmail": username + "@mbin.test",
		"description":  "Tidepool e2e bot " + username,
		"public":       false,
		"username":     username,
		"grants":       []string{"client_credentials"},
		"scopes":       scopes,
	}
	var created struct {
		Identifier string `json:"identifier"`
		Secret     string `json:"secret"`
	}
	anonymous := &mbinClient{h: h}
	if err := anonymous.send(http.MethodPost, "/api/client", request, &created, false); err != nil {
		return nil, fmt.Errorf("create the OAuth client of %s: %w", username, err)
	}
	if created.Identifier == "" || created.Secret == "" {
		return nil, fmt.Errorf("the OAuth client of %s came back without an identifier or secret", username)
	}
	if _, err := runMbinConsole("mbin:user:verify", username, "-a"); err != nil {
		return nil, fmt.Errorf("verify %s: %w", username, err)
	}
	bot := &mbinClient{h: h, username: username, clientID: created.Identifier, clientSecret: created.Secret, scopes: scopes}
	if _, err := bot.bearer(); err != nil {
		return nil, err
	}
	return bot, nil
}

// bearer returns a current access token, minting one (POST /token,
// client_credentials) when there is none or it is within five minutes of
// expiring.
func (c *mbinClient) bearer() (string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.token != "" && time.Until(c.tokenExpiry) > 5*time.Minute {
		return c.token, nil
	}
	form := url.Values{
		"grant_type":    {"client_credentials"},
		"client_id":     {c.clientID},
		"client_secret": {c.clientSecret},
		"scope":         {strings.Join(c.scopes, " ")},
	}
	request, err := http.NewRequest(http.MethodPost, c.URL()+"/token", strings.NewReader(form.Encode()))
	if err != nil {
		return "", err
	}
	request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	request.Header.Set("Accept", "application/json")
	var out struct {
		AccessToken string `json:"access_token"`
		ExpiresIn   int    `json:"expires_in"`
	}
	if err := c.roundTrip(request, &out); err != nil {
		return "", fmt.Errorf("token for %s: %w", c.username, err)
	}
	if out.AccessToken == "" {
		return "", fmt.Errorf("token for %s: no access_token in the answer", c.username)
	}
	c.token = out.AccessToken
	c.tokenExpiry = time.Now().Add(time.Duration(out.ExpiresIn) * time.Second)
	return c.token, nil
}

// do issues one JSON API call as c.
func (c *mbinClient) do(method, path string, body, out any) error {
	return c.send(method, path, body, out, true)
}

// send issues one JSON API call, with c's bearer token when authenticated.
func (c *mbinClient) send(method, path string, body, out any, authenticated bool) error {
	var reader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return err
		}
		reader = bytes.NewReader(raw)
	}
	request, err := http.NewRequest(method, c.URL()+path, reader)
	if err != nil {
		return err
	}
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	request.Header.Set("Accept", "application/json")
	if authenticated {
		token, err := c.bearer()
		if err != nil {
			return err
		}
		request.Header.Set("Authorization", "Bearer "+token)
	}
	return c.roundTrip(request, out)
}

// roundTrip sends request and decodes a 2xx JSON answer into out (when not
// nil); any other status is an error carrying the body.
func (c *mbinClient) roundTrip(request *http.Request, out any) error {
	response, err := c.h.http.Do(request)
	if err != nil {
		return err
	}
	defer func() { _ = response.Body.Close() }()
	raw, err := io.ReadAll(response.Body)
	if err != nil {
		return err
	}
	if response.StatusCode < 200 || response.StatusCode > 299 {
		return fmt.Errorf("%s %s: status %d: %s", request.Method, request.URL.Path, response.StatusCode, truncate(raw, 500))
	}
	if out == nil || len(raw) == 0 {
		return nil
	}
	if err := json.Unmarshal(raw, out); err != nil {
		return fmt.Errorf("%s %s: decode %s: %w", request.Method, request.URL.Path, truncate(raw, 300), err)
	}
	return nil
}

// mbinMagazineOptions are the optional settings of a magazine created with
// CreateMagazine. The zero value is a public, unrestricted magazine.
type mbinMagazineOptions struct {
	// Restricted creates the magazine with posting restricted to its
	// moderators (mbin:magazine:create --restricted), published as the
	// Group's postingRestrictedToMods (mbin
	// src/Factory/ActivityPub/GroupFactory.php:76).
	Restricted bool
	// Description is the magazine's description (mbin:magazine:create -d),
	// published as the Group's summary and source (mbin
	// src/Factory/ActivityPub/GroupFactory.php:64-68).
	Description string
	// Adult marks the magazine adult (isAdult, mbin
	// src/DTO/MagazineRequestDto.php:18), published as the Group's sensitive
	// (GroupFactory.php:69). The console command has no such option, so
	// CreateMagazine sets it through the owner's magazine update.
	Adult bool
}

// mbinEntry is one entry (thread) as Mbin's API returns it (GET
// /api/entry/{id}).
type mbinEntry struct {
	ID    int
	Title string
	// Body is the stored markdown body.
	Body string
	// APID is the entry's ActivityPub id.
	APID string
	// MagazineName is the name of the entry's magazine.
	MagazineName string
	// AuthorAPID is the ActivityPub id of the entry's author (user.apId,
	// or the local actor URL for a local author).
	AuthorAPID   string
	AuthorAvatar string
}

// mbinEntryCounts are an entry's vote counts as Mbin's API returns them: uv
// (boosts), dv (downvotes) and favourites (mbin
// src/DTO/EntryResponseDto.php:33-35).
type mbinEntryCounts struct {
	Upvotes    int
	Downvotes  int
	Favourites int
}

// mbin returns the lane's peer as its Mbin admin on the mbin lane; a lane
// whose peer is not Mbin fails the scenario.
func (h *harness) mbin(t *testing.T) *mbinClient {
	t.Helper()
	mbin, ok := h.peer.(*mbinClient)
	if !ok {
		t.Fatalf("peer %s is not Mbin", h.peer.Name())
	}
	return mbin
}

// ── peer ────────────────────────────────────────────────────────────────────

func (c *mbinClient) Name() string             { return mbinLane.name }
func (c *mbinClient) Host(t *testing.T) string { t.Helper(); return mbinLane.host }
func (c *mbinClient) NameLimit() int           { return mbinLane.nameLimit }

// BridgedHandle predicts the bridge handle (label.mbin.test.ap.BRIDGE_HOSTNAME)
// of a uniqueName-generated Mbin username, by the PieFed-family rule: the
// minter's instance segment is the lowercased AP id host, dots kept
// (internal/identity/minter.go handleLabels), and a person label that starts
// with c- gets u- in front.
func (c *mbinClient) BridgedHandle(username string) string {
	label := bridgedLabel(username)
	if strings.HasPrefix(label, "c-") {
		label = "u-" + label
	}
	return label + "." + mbinLane.host + ".ap." + bridgeHostname()
}

// BridgedCommunityHandle predicts a bridged magazine's handle.
func (c *mbinClient) BridgedCommunityHandle(name string) string {
	return bridgedCommunityLabel(name) + "." + mbinLane.host + ".ap." + bridgeHostname()
}

// RegisterUser creates a bot account (RegisterMbinUser) and returns it.
func (c *mbinClient) RegisterUser(t *testing.T, username string) peer {
	t.Helper()
	return c.RegisterMbinUser(t, username)
}

// CreateCommunity creates a magazine owned by c (CreateMagazine with no
// options).
func (c *mbinClient) CreateCommunity(t *testing.T, name, title string) lemmyCommunity {
	t.Helper()
	return c.CreateMagazine(t, name, title, mbinMagazineOptions{})
}

// EditCommunity edits the magazine's title and description as its owner (PUT
// /api/moderate/magazine/{id}; only the owner may, mbin
// src/Controller/Api/Magazine/Admin/MagazineUpdateApi.php), which Mbin
// federates as Announce{Update{Group}}.
func (c *mbinClient) EditCommunity(t *testing.T, communityID int, title, description string) {
	t.Helper()
	var magazine struct {
		Title       string `json:"title"`
		Description string `json:"description"`
	}
	request := map[string]any{"title": title, "description": description}
	if err := c.do(http.MethodPut, "/api/moderate/magazine/"+strconv.Itoa(communityID), request, &magazine); err != nil {
		t.Fatalf("edit Mbin magazine %d: %v", communityID, err)
	}
	if magazine.Title != title || magazine.Description != description {
		t.Fatalf("Mbin magazine %d reads back title %q, description %q after the edit, want %q, %q",
			communityID, magazine.Title, magazine.Description, title, description)
	}
}

// CreatePost creates an article entry (POST /api/magazine/{id}/article). The
// returned APID is the entry's federated Page id (a local entry's API apId
// is null; mbinEntryResponse.entry).
func (c *mbinClient) CreatePost(t *testing.T, communityID int, title, body string) lemmyPost {
	t.Helper()
	return c.createEntry(t, communityID, "article", map[string]any{"title": title, "body": body, "lang": "en"})
}

// CreateLinkPost creates a link entry (POST /api/magazine/{id}/link).
func (c *mbinClient) CreateLinkPost(t *testing.T, communityID int, title, body, url string) lemmyPost {
	t.Helper()
	return c.createEntry(t, communityID, "link", map[string]any{"title": title, "body": body, "url": url, "lang": "en"})
}

// createEntry posts request to the magazine's entry route of kind (article
// or link) and returns the new entry.
func (c *mbinClient) createEntry(t *testing.T, magazineID int, kind string, request map[string]any) lemmyPost {
	t.Helper()
	var created mbinEntryResponse
	if err := c.do(http.MethodPost, "/api/magazine/"+strconv.Itoa(magazineID)+"/"+kind, request, &created); err != nil {
		t.Fatalf("create an Mbin %s entry in magazine %d as %s: %v", kind, magazineID, c.username, err)
	}
	if created.EntryID == 0 {
		t.Fatalf("Mbin answered the new %s entry in magazine %d without an entryId", kind, magazineID)
	}
	entry := created.entry()
	return lemmyPost{ID: entry.ID, APID: entry.APID}
}

// EditPost replaces the entry's body, keeping its title (PUT /api/entry/{id};
// Mbin keeps every field the request leaves out, mbin
// src/DTO/EntryRequestDto.php mergeIntoDto).
func (c *mbinClient) EditPost(t *testing.T, postID int, newBody string) {
	t.Helper()
	c.updateEntry(t, postID, map[string]any{"body": newBody})
}

// updateEntry sends request as the entry's edit (PUT /api/entry/{id}).
func (c *mbinClient) updateEntry(t *testing.T, entryID int, request map[string]any) {
	t.Helper()
	if err := c.do(http.MethodPut, "/api/entry/"+strconv.Itoa(entryID), request, nil); err != nil {
		t.Fatalf("edit Mbin entry %d as %s: %v", entryID, c.username, err)
	}
}

// DeletePost deletes the entry as its author (DELETE /api/entry/{id}).
func (c *mbinClient) DeletePost(t *testing.T, postID int) {
	t.Helper()
	if err := c.do(http.MethodDelete, "/api/entry/"+strconv.Itoa(postID), nil, nil); err != nil {
		t.Fatalf("delete Mbin entry %d as %s: %v", postID, c.username, err)
	}
}

// CreateComment comments on the entry (POST /api/entry/{id}/comments), or
// replies to parentID when it is not 0. The returned APID is the comment's
// federated Note id (https://mbin.test/m/<magazine>/t/<entry>/-/comment/<id>
// for a local comment, whose API apId is null; mbin
// src/Factory/ActivityPub/EntryCommentNoteFactory.php:114-129), the object
// id of the Create Mbin sends.
func (c *mbinClient) CreateComment(t *testing.T, postID, parentID int, content string) lemmyComment {
	t.Helper()
	route := "/api/entry/" + strconv.Itoa(postID) + "/comments"
	if parentID != 0 {
		route += "/" + strconv.Itoa(parentID) + "/reply"
	}
	var created mbinCommentResponse
	if err := c.do(http.MethodPost, route, map[string]any{"body": content, "lang": "en"}, &created); err != nil {
		t.Fatalf("comment on Mbin entry %d as %s: %v", postID, c.username, err)
	}
	if created.CommentID == 0 {
		t.Fatalf("Mbin answered the new comment on entry %d without a commentId", postID)
	}
	return lemmyComment{ID: created.CommentID, APID: created.apID()}
}

// DeleteComment deletes the comment as its author (DELETE
// /api/comments/{id}).
func (c *mbinClient) DeleteComment(t *testing.T, commentID int) {
	t.Helper()
	if err := c.do(http.MethodDelete, "/api/comments/"+strconv.Itoa(commentID), nil, nil); err != nil {
		t.Fatalf("delete Mbin comment %d as %s: %v", commentID, c.username, err)
	}
}

// VotePost votes on the entry (PUT /api/entry/{id}/vote/{score}); 1 is
// Mbin's upvote (a boost), 0 retracts. A lane account is a bot, and Mbin
// refuses a bot's downvote (mbin src/Service/VoteManager.php:48-50), so -1
// fails the test.
func (c *mbinClient) VotePost(t *testing.T, postID, score int) {
	t.Helper()
	c.vote(t, "/api/entry/"+strconv.Itoa(postID), score)
}

// VoteComment votes on the comment (PUT /api/comments/{id}/vote/{score}), as
// VotePost.
func (c *mbinClient) VoteComment(t *testing.T, commentID, score int) {
	t.Helper()
	c.vote(t, "/api/comments/"+strconv.Itoa(commentID), score)
}

// vote sends score to the vote route under path.
func (c *mbinClient) vote(t *testing.T, subject string, score int) {
	t.Helper()
	if score < 0 {
		t.Fatalf("Mbin bot %s cannot downvote %s: Mbin refuses every downvote by a bot (mbin src/Service/VoteManager.php:48-50), and every lane account is a bot", c.username, subject)
	}
	if err := c.do(http.MethodPut, subject+"/vote/"+strconv.Itoa(score), nil, nil); err != nil {
		t.Fatalf("vote %d on Mbin %s as %s: %v", score, subject, c.username, err)
	}
}

// UploadImage fails the test: Mbin's API has no standalone image upload; an
// image is uploaded only as part of the entry, post or comment it belongs to
// (mbin config/mbin_routes/magazine_api.yaml api_magazine_entry_create_image,
// entry_api.yaml api_entry_comment_create_image), which CreateImagePost does.
func (c *mbinClient) UploadImage(t *testing.T, filename string, data []byte) string {
	t.Helper()
	t.Fatalf("Mbin has no standalone image upload (mbin config/mbin_routes/magazine_api.yaml: images upload only with their entry, POST /api/magazine/{id}/image); %s cannot be uploaded alone", filename)
	return ""
}

// CreateImagePost fetches imageURL and uploads it as an image entry (POST
// /api/magazine/{id}/image, multipart: uploadImage, title, alt, isAdult; mbin
// src/Controller/Api/Entry/MagazineEntryCreateApi.php uploadImage,
// src/Controller/Api/BaseApi.php:408-432).
func (c *mbinClient) CreateImagePost(t *testing.T, communityID int, title, imageURL, altText string, nsfw bool) lemmyPost {
	t.Helper()
	image, err := c.h.http.Get(imageURL)
	if err != nil {
		t.Fatalf("fetch %s for an Mbin image entry: %v", imageURL, err)
	}
	data, err := io.ReadAll(image.Body)
	_ = image.Body.Close()
	if err != nil || image.StatusCode != http.StatusOK {
		t.Fatalf("fetch %s for an Mbin image entry: status %d, err %v", imageURL, image.StatusCode, err)
	}
	var form bytes.Buffer
	writer := multipart.NewWriter(&form)
	fields := map[string]string{"title": title, "alt": altText, "isAdult": strconv.FormatBool(nsfw), "lang": "en"}
	for name, value := range fields {
		if err := writer.WriteField(name, value); err != nil {
			t.Fatalf("build the Mbin image entry form: %v", err)
		}
	}
	part, err := writer.CreateFormFile("uploadImage", imageURL[strings.LastIndex(imageURL, "/")+1:])
	if err == nil {
		_, err = part.Write(data)
	}
	if err == nil {
		err = writer.Close()
	}
	if err != nil {
		t.Fatalf("build the Mbin image entry form: %v", err)
	}
	request, err := http.NewRequest(http.MethodPost, c.URL()+"/api/magazine/"+strconv.Itoa(communityID)+"/image", &form)
	if err != nil {
		t.Fatalf("build the Mbin image entry request: %v", err)
	}
	request.Header.Set("Content-Type", writer.FormDataContentType())
	request.Header.Set("Accept", "application/json")
	token, err := c.bearer()
	if err != nil {
		t.Fatalf("token for %s: %v", c.username, err)
	}
	request.Header.Set("Authorization", "Bearer "+token)
	var created mbinEntryResponse
	if err := c.roundTrip(request, &created); err != nil {
		t.Fatalf("create an Mbin image entry in magazine %d: %v", communityID, err)
	}
	if created.EntryID == 0 {
		t.Fatalf("Mbin answered the new image entry in magazine %d without an entryId", communityID)
	}
	entry := created.entry()
	return lemmyPost{ID: entry.ID, APID: entry.APID}
}

// ModRemovePost trashes the entry as a moderator of its magazine (PUT
// /api/moderate/entry/{id}/trash); Mbin's trash takes no reason, so reason
// is not sent. ModRestorePost restores it (PUT
// /api/moderate/entry/{id}/restore).
func (c *mbinClient) ModRemovePost(t *testing.T, postID int, reason string) {
	t.Helper()
	c.TrashEntry(t, postID)
}

func (c *mbinClient) ModRestorePost(t *testing.T, postID int) {
	t.Helper()
	if err := c.do(http.MethodPut, "/api/moderate/entry/"+strconv.Itoa(postID)+"/restore", nil, nil); err != nil {
		t.Fatalf("restore Mbin entry %d as %s: %v", postID, c.username, err)
	}
}

// SetBio sets the account's about text (PUT /api/users/profile, scope
// user:profile:edit), which Mbin publishes as the actor's summary.
func (c *mbinClient) SetBio(t *testing.T, bio string) {
	t.Helper()
	var user struct {
		About string `json:"about"`
	}
	if err := c.do(http.MethodPut, "/api/users/profile", map[string]any{"about": bio}, &user); err != nil {
		t.Fatalf("set the about text of Mbin user %s: %v", c.username, err)
	}
	if user.About != bio {
		t.Fatalf("Mbin user %s reads back about %q, want %q", c.username, user.About, bio)
	}
}

// DeleteAccount requests the account's deletion through the API. Mbin has no
// self-delete route for an API client, so the lane admin requests it (DELETE
// /api/admin/users/{id}/delete_account, mbin
// src/Controller/Api/User/Admin/UserDeleteApi.php), which marks the account
// for deletion as a user's own request does (UserManager::deleteRequest).
func (c *mbinClient) DeleteAccount(t *testing.T) {
	t.Helper()
	userID := c.userID(t, c.username)
	if err := mbinAdmin.do(http.MethodDelete, "/api/admin/users/"+strconv.Itoa(userID)+"/delete_account", nil, nil); err != nil {
		t.Fatalf("request the deletion of Mbin user %s: %v", c.username, err)
	}
}

func (c *mbinClient) ReadPost(communityID int, title string) (body string, found bool, err error) {
	entry, found, err := c.EntryByTitle(communityID, title)
	return entry.Body, found, err
}

// ── lane operations the Mbin scenarios and the generalised shared
// scenarios make ───────────────────────────────────────────────────────────

// URL is the origin the suite reaches Mbin at from the host
// (https://127.0.0.1:${MBIN_E2E_PORT:-8546}, Host mbin.test).
func (c *mbinClient) URL() string { return "https://" + mbinLane.loopbackAddress() }

// ComposeService is the compose service that runs Mbin's php app.
func (c *mbinClient) ComposeService() string { return mbinLane.service }

// RegisterMbinUser creates an OAuth client with the client_credentials grant
// and its bot user named username (AP type Service), verifies the bot
// (mbin:user:verify -a) and returns it holding a token.
func (c *mbinClient) RegisterMbinUser(t *testing.T, username string) *mbinClient {
	t.Helper()
	bot, err := registerMbinBot(c.h, username, mbinBotScopes)
	if err != nil {
		t.Fatalf("register Mbin bot %s: %v", username, err)
	}
	return bot
}

// CreateMagazine creates a magazine owned by c through the CLI
// (mbin:magazine:create name -o c -t title).
func (c *mbinClient) CreateMagazine(t *testing.T, name, title string, options mbinMagazineOptions) lemmyCommunity {
	t.Helper()
	args := []string{"mbin:magazine:create", name, "-o", c.username, "-t", title}
	if options.Restricted {
		args = append(args, "--restricted")
	}
	if options.Description != "" {
		args = append(args, "-d", options.Description)
	}
	c.console(t, args...)
	var magazine struct {
		MagazineID  int    `json:"magazineId"`
		Name        string `json:"name"`
		Description string `json:"description"`
	}
	if err := c.do(http.MethodGet, "/api/magazine/name/"+url.PathEscape(name), nil, &magazine); err != nil {
		t.Fatalf("read the new magazine %s: %v", name, err)
	}
	if magazine.MagazineID == 0 || magazine.Name != name || magazine.Description != options.Description {
		t.Fatalf("the new magazine %s reads back as id %d, name %q, description %q, want description %q",
			name, magazine.MagazineID, magazine.Name, magazine.Description, options.Description)
	}
	if options.Adult {
		c.markMagazineAdult(t, magazine.MagazineID, options.Restricted)
	}
	// A local magazine's API apId is null; its Group id is the local actor
	// URL (mbin src/Factory/ActivityPub/GroupFactory.php).
	return lemmyCommunity{ID: magazine.MagazineID, Name: name, APID: "https://" + mbinLane.host + "/m/" + name}
}

// markMagazineAdult sets isAdult on the magazine as its owner (PUT
// /api/moderate/magazine/{id}, mbin
// src/Controller/Api/Magazine/Admin/MagazineUpdateApi.php). The update
// resets an omitted isPostingRestrictedToMods to false (mbin
// src/DTO/MagazineRequestDto.php:30), so restricted is sent with it. A
// magazine Mbin did not store as adult would let the scenario pass on an
// ordinary one, so the response is checked.
func (c *mbinClient) markMagazineAdult(t *testing.T, magazineID int, restricted bool) {
	t.Helper()
	var magazine struct {
		IsAdult                   bool `json:"isAdult"`
		IsPostingRestrictedToMods bool `json:"isPostingRestrictedToMods"`
	}
	request := map[string]any{"isAdult": true, "isPostingRestrictedToMods": restricted}
	if err := c.do(http.MethodPut, "/api/moderate/magazine/"+strconv.Itoa(magazineID), request, &magazine); err != nil {
		t.Fatalf("mark Mbin magazine %d adult: %v", magazineID, err)
	}
	if !magazine.IsAdult || magazine.IsPostingRestrictedToMods != restricted {
		t.Fatalf("Mbin magazine %d reads back isAdult %v, isPostingRestrictedToMods %v after the update, want true, %v",
			magazineID, magazine.IsAdult, magazine.IsPostingRestrictedToMods, restricted)
	}
}

// StopContainer stops Mbin's php app container and keeps it, so
// StartContainer brings back the same container. handle-tls then answers
// mbin.test with an error; the messenger workers keep running. Pair it with
// a t.Cleanup(StartContainer): the rest of the lane needs the peer.
func (c *mbinClient) StopContainer(t *testing.T) {
	t.Helper()
	stopPeerContainer(t, mbinLane.service)
}

// StartContainer starts Mbin's php app container and waits until its
// compose healthcheck reads healthy and its nodeinfo answers through
// handle-tls. It is a no-op on a running container.
func (c *mbinClient) StartContainer(t *testing.T) {
	t.Helper()
	peerCompose(t, mbinLane.service, "start")
	deadline := time.Now().Add(stackTimeout)
	for {
		health := mbinContainerState(t, mbinLane.service, "{{.State.Health.Status}}")
		err := c.send(http.MethodGet, "/nodeinfo/2.1", nil, nil, false)
		if health == "healthy" && err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s did not come back within %s (health %q): %v", mbinLane.service, stackTimeout, health, err)
		}
		time.Sleep(time.Second)
	}
}

// ActorAPID is the ActivityPub id of c's account
// (https://mbin.test/u/<username>).
func (c *mbinClient) ActorAPID(t *testing.T) string {
	t.Helper()
	return "https://" + mbinLane.host + "/u/" + c.username
}

// EditEntry replaces the entry's title and body as its author (PUT
// /api/entry/{id}).
func (c *mbinClient) EditEntry(t *testing.T, entryID int, title, body string) {
	t.Helper()
	c.updateEntry(t, entryID, map[string]any{"title": title, "body": body})
}

// PinEntry pins the entry in its magazine as a moderator (PUT
// /api/moderate/entry/{id}/pin; the route toggles, PinEntry leaves it
// pinned).
func (c *mbinClient) PinEntry(t *testing.T, entryID int) {
	t.Helper()
	c.toggleUntil(t, "/api/moderate/entry/"+strconv.Itoa(entryID)+"/pin", "pin", func(e mbinEntryResponse) bool { return e.IsPinned })
}

// LockEntry locks the entry as a moderator (PUT /api/moderate/entry/{id}/lock;
// LockEntry leaves it locked).
func (c *mbinClient) LockEntry(t *testing.T, entryID int) {
	t.Helper()
	c.toggleUntil(t, "/api/moderate/entry/"+strconv.Itoa(entryID)+"/lock", "lock", func(e mbinEntryResponse) bool { return e.IsLocked })
}

// toggleUntil PUTs the toggle route, and once more if the entry it
// answers with is not yet in the state done reads, so the entry ends in it
// whichever state it started in.
func (c *mbinClient) toggleUntil(t *testing.T, route, what string, done func(mbinEntryResponse) bool) {
	t.Helper()
	for range 2 {
		var entry mbinEntryResponse
		if err := c.do(http.MethodPut, route, nil, &entry); err != nil {
			t.Fatalf("%s via %s as %s: %v", what, route, c.username, err)
		}
		if done(entry) {
			return
		}
	}
	t.Fatalf("%s via %s as %s: the entry never reached the %s state", what, route, c.username, what)
}

// TrashEntry trashes the entry as a moderator (PUT
// /api/moderate/entry/{id}/trash).
func (c *mbinClient) TrashEntry(t *testing.T, entryID int) {
	t.Helper()
	if err := c.do(http.MethodPut, "/api/moderate/entry/"+strconv.Itoa(entryID)+"/trash", nil, nil); err != nil {
		t.Fatalf("trash Mbin entry %d as %s: %v", entryID, c.username, err)
	}
}

// FavouriteEntry favourites the entry (PUT /api/entry/{id}/favourite;
// FavouriteEntry leaves it favourited). The answer's isFavourited is c's own
// state (scope vote, mbin src/Factory/EntryFactory.php:121).
func (c *mbinClient) FavouriteEntry(t *testing.T, entryID int) {
	t.Helper()
	c.toggleUntil(t, "/api/entry/"+strconv.Itoa(entryID)+"/favourite", "favourite", func(e mbinEntryResponse) bool {
		return e.IsFavourited != nil && *e.IsFavourited
	})
}

// BanFromMagazine bans the user named username (local, or a remote
// user@host) from the magazine as its moderator (POST
// /api/moderate/magazine/{id}/ban/{userId}).
func (c *mbinClient) BanFromMagazine(t *testing.T, magazineID int, username, reason string) {
	t.Helper()
	userID := c.userID(t, username)
	route := "/api/moderate/magazine/" + strconv.Itoa(magazineID) + "/ban/" + strconv.Itoa(userID)
	if err := c.do(http.MethodPost, route, map[string]any{"reason": reason}, nil); err != nil {
		t.Fatalf("ban %s from Mbin magazine %d as %s: %v", username, magazineID, c.username, err)
	}
}

// BanFromSite bans the user named username from the instance as an admin
// (POST /api/admin/users/{id}/ban). Mbin's admin ban route takes no reason
// (mbin src/Controller/Api/User/Admin/UserBanApi.php bans with a null
// reason), so reason is not sent.
func (c *mbinClient) BanFromSite(t *testing.T, username, reason string) {
	t.Helper()
	userID := c.userID(t, username)
	var banned struct {
		IsBanned bool `json:"isBanned"`
	}
	if err := c.do(http.MethodPost, "/api/admin/users/"+strconv.Itoa(userID)+"/ban", nil, &banned); err != nil {
		t.Fatalf("site-ban Mbin user %s as %s: %v", username, c.username, err)
	}
	if !banned.IsBanned {
		t.Fatalf("Mbin user %s is not banned after the admin's ban", username)
	}
}

// userID looks the user named username up (GET /api/users/name/{username}).
func (c *mbinClient) userID(t *testing.T, username string) int {
	t.Helper()
	var user struct {
		UserID int `json:"userId"`
	}
	if err := c.do(http.MethodGet, "/api/users/name/"+url.PathEscape(username), nil, &user); err != nil {
		t.Fatalf("look up Mbin user %s: %v", username, err)
	}
	if user.UserID == 0 {
		t.Fatalf("Mbin user %s came back without a userId", username)
	}
	return user.UserID
}

// DeleteUserNow deletes c's account at once through the CLI
// (mbin:user:delete): Mbin then answers 410 Tombstone for the actor and
// sends Delete{Person} (mbin src/MessageHandler/DeleteUserHandler.php:100-113).
//
// Mbin cannot delete a user whose OAuth client has made an API call: every
// call logs an oauth2_client_access row (mbin src/Controller/Api/BaseApi.php:
// 190-198) whose foreign key to oauth2_client has no ON DELETE CASCADE (mbin
// migrations/Version20230719060447.php:60), so the cascade from the user to
// its client fails (SQLSTATE 23503 in DeleteUserHandler.php:94) and the
// deletion is retried and fails forever. No API removes those rows (DELETE
// /api/client only deactivates the client, mbin
// src/Controller/Api/OAuth2/DeleteClientApi.php), so they are deleted in
// mbin-postgres first; c makes no API call after this.
func (c *mbinClient) DeleteUserNow(t *testing.T) {
	t.Helper()
	if _, err := runMbinSQL(`DELETE FROM oauth2_client_access WHERE client_id = '` + c.clientID + `'`); err != nil {
		t.Fatalf("clear the API access log of Mbin user %s: %v", c.username, err)
	}
	c.console(t, "mbin:user:delete", c.username)
}

// SetDownvoteMode sets Mbin's downvote mode ("enabled", "hidden" or
// "disabled") where Mbin reads it (its settings row overrides
// MBIN_DOWNVOTES_MODE, mbin src/Service/SettingsManager.php:102, :222-225)
// and restarts the services that cache it. It returns only once the inbox
// consumer that read the old mode is gone (mbin-messenger, which handles
// inbound Dislikes, mbin
// src/MessageHandler/ActivityPub/Inbox/DislikeHandler.php:58) and the php
// app reads the new mode, so an activity delivered after it returns is
// handled under that mode.
//
// The mode is written through the admin settings API (PUT
// /api/instance/settings with the whole settings object read back from GET,
// mbin src/Controller/Api/Instance/Admin/InstanceUpdateSettingsApi.php).
// SettingsManager reads the settings rows once per process and keeps them in
// a static (mbin src/Service/SettingsManager.php:22, :55), so mbin and then
// mbin-messenger are restarted (in that order: each runs the migrations at
// start) and each is waited on until healthy; the new processes read the new
// row. mbin-messenger's healthcheck matches its start command, so it can read
// healthy while that container still runs the migrations; an inbound activity
// then waits in RabbitMQ until the new consumer takes it, and no consumer that
// read the old mode remains. The php app's reading is confirmed through the
// settings API.
func (c *mbinClient) SetDownvoteMode(t *testing.T, mode string) {
	t.Helper()
	var settings map[string]any
	if err := c.do(http.MethodGet, "/api/instance/settings", nil, &settings); err != nil {
		t.Fatalf("read Mbin's instance settings: %v", err)
	}
	settings["MBIN_DOWNVOTES_MODE"] = mode
	if err := c.do(http.MethodPut, "/api/instance/settings", settings, nil); err != nil {
		t.Fatalf("set Mbin's downvote mode to %s: %v", mode, err)
	}
	stored, err := runMbinSQL(`SELECT value FROM settings WHERE name = 'MBIN_DOWNVOTES_MODE'`)
	if err != nil {
		t.Fatalf("read Mbin's stored downvote mode: %v", err)
	}
	if stored != mode {
		t.Fatalf("Mbin's settings row holds downvote mode %q after the update, want %q", stored, mode)
	}
	for _, service := range []string{mbinLane.service, mbinLane.messengerService} {
		restartMbinService(t, service)
	}
	// A fresh map: decoding into settings would keep the PUT's value when
	// the restarted app's response leaves the key out.
	var after map[string]any
	if err := c.do(http.MethodGet, "/api/instance/settings", nil, &after); err != nil {
		t.Fatalf("read Mbin's instance settings after the restart: %v", err)
	}
	if got := after["MBIN_DOWNVOTES_MODE"]; got != mode {
		t.Fatalf("Mbin's php app reads downvote mode %v after the restart, want %q", got, mode)
	}
}

// restartMbinService restarts one of the lane's Mbin services and waits
// until its compose healthcheck (docker-compose.e2e.yml) reads healthy again
// for the new container start.
func restartMbinService(t *testing.T, service string) {
	t.Helper()
	before := mbinContainerStartedAt(t, service)
	peerCompose(t, service, "restart")
	deadline := time.Now().Add(stackTimeout)
	for {
		startedAt := mbinContainerStartedAt(t, service)
		health := mbinContainerState(t, service, "{{.State.Health.Status}}")
		if startedAt != before && health == "healthy" {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s is not healthy %s after its restart (health %q)", service, stackTimeout, health)
		}
		time.Sleep(time.Second)
	}
}

// mbinContainerStartedAt is the start time of the service's container.
func mbinContainerStartedAt(t *testing.T, service string) string {
	t.Helper()
	return mbinContainerState(t, service, "{{.State.StartedAt}}")
}

// mbinContainerState formats the service's container with docker inspect.
func mbinContainerState(t *testing.T, service, format string) string {
	t.Helper()
	file, err := composeFilePath()
	if err != nil {
		t.Fatalf("compose file: %v", err)
	}
	// Not t.Context(): SetDownvoteMode also runs from t.Cleanup, after the
	// test's context is cancelled.
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	ps := exec.CommandContext(ctx, "docker", "compose", "-f", file, "ps", "-q", service)
	ps.Env = composeEnv()
	id, err := ps.Output()
	if err != nil || strings.TrimSpace(string(id)) == "" {
		t.Fatalf("find the %s container: %v (%q)", service, err, id)
	}
	out, err := exec.CommandContext(ctx, "docker", "inspect", "-f", format, strings.TrimSpace(string(id))).CombinedOutput()
	if err != nil {
		t.Fatalf("inspect the %s container: %v\n%s", service, err, out)
	}
	return strings.TrimSpace(string(out))
}

// EntryCounts reads the entry's vote counts once (GET /api/entry/{id}).
func (c *mbinClient) EntryCounts(t *testing.T, entryID int) mbinEntryCounts {
	t.Helper()
	var entry mbinEntryResponse
	if err := c.do(http.MethodGet, "/api/entry/"+strconv.Itoa(entryID), nil, &entry); err != nil {
		t.Fatalf("read Mbin entry %d: %v", entryID, err)
	}
	return mbinEntryCounts{Upvotes: entry.Upvotes, Downvotes: entry.Downvotes, Favourites: entry.Favourites}
}

// EntryByTitle reads the magazine's newest entries once (GET
// /api/magazine/{id}/entries?sort=newest) and returns the one titled title.
// found is false with a nil err only when Mbin answered and the entry is not
// there.
func (c *mbinClient) EntryByTitle(magazineID int, title string) (entry mbinEntry, found bool, err error) {
	var page struct {
		Items []mbinEntryResponse `json:"items"`
	}
	path := "/api/magazine/" + strconv.Itoa(magazineID) + "/entries?sort=newest&perPage=100"
	if err := c.do(http.MethodGet, path, nil, &page); err != nil {
		return mbinEntry{}, false, err
	}
	for _, item := range page.Items {
		if item.Title == title {
			return item.entry(), true, nil
		}
	}
	return mbinEntry{}, false, nil
}

// mbinEntryResponse is the part of Mbin's EntryResponseDto the suite reads
// (mbin src/DTO/EntryResponseDto.php).
type mbinEntryResponse struct {
	EntryID  int    `json:"entryId"`
	Title    string `json:"title"`
	Body     string `json:"body"`
	APID     string `json:"apId"`
	Magazine struct {
		Name string `json:"name"`
	} `json:"magazine"`
	User struct {
		Username    string `json:"username"`
		APProfileID string `json:"apProfileId"`
		Avatar      struct {
			SourceURL string `json:"sourceUrl"`
		} `json:"avatar"`
	} `json:"user"`
	Upvotes      int   `json:"uv"`
	Downvotes    int   `json:"dv"`
	Favourites   int   `json:"favourites"`
	IsFavourited *bool `json:"isFavourited"`
	IsPinned     bool  `json:"isPinned"`
	IsLocked     bool  `json:"isLocked"`
}

// entry converts the API answer. A local entry's API apId is null and its
// federated Page id is https://mbin.test/m/<magazine>/t/<id> (mbin
// src/Factory/ActivityPub/EntryPageFactory.php:111-121, route ap_entry with
// its default slug and sort left out); a local author's apProfileId is
// null and its actor is https://mbin.test/u/<username>.
func (response mbinEntryResponse) entry() mbinEntry {
	entry := mbinEntry{
		ID:           response.EntryID,
		Title:        response.Title,
		Body:         response.Body,
		APID:         response.APID,
		MagazineName: response.Magazine.Name,
		AuthorAPID:   response.User.APProfileID,
		AuthorAvatar: response.User.Avatar.SourceURL,
	}
	if entry.APID == "" {
		entry.APID = "https://" + mbinLane.host + "/m/" + entry.MagazineName + "/t/" + strconv.Itoa(entry.ID)
	}
	if entry.AuthorAPID == "" {
		entry.AuthorAPID = "https://" + mbinLane.host + "/u/" + response.User.Username
	}
	return entry
}

// MagazineFollowerAPIDs reads the ActivityPub ids of the magazine's remote
// subscribers as Mbin stores them: each remote subscriber's ap_profile_id in
// Mbin's database. Mbin publishes no list of them: its followers collection
// pages hold local subscribers only (mbin
// src/Repository/MagazineSubscriptionRepository.php:70-78, u.apId IS NULL).
func (c *mbinClient) MagazineFollowerAPIDs(t *testing.T, magazineID int) []string {
	t.Helper()
	out, err := runMbinSQL(`SELECT u.ap_profile_id FROM magazine_subscription s JOIN "user" u ON u.id = s.user_id
		WHERE s.magazine_id = ` + strconv.Itoa(magazineID) + ` AND u.ap_id IS NOT NULL ORDER BY u.ap_profile_id`)
	if err != nil {
		t.Fatalf("read the remote subscribers of Mbin magazine %d: %v", magazineID, err)
	}
	if out == "" {
		return nil
	}
	return strings.Split(out, "\n")
}

// mbinCommentResponse is the part of Mbin's EntryCommentResponseDto the
// suite reads (mbin src/DTO/EntryCommentResponseDto.php).
type mbinCommentResponse struct {
	CommentID int    `json:"commentId"`
	EntryID   int    `json:"entryId"`
	Body      string `json:"body"`
	APID      string `json:"apId"`
	Magazine  struct {
		Name string `json:"name"`
	} `json:"magazine"`
	Children []mbinCommentResponse `json:"children"`
}

// apID is the comment's ActivityPub id: its apId, or for a local comment
// (apId null) the federated Note id
// https://mbin.test/m/<magazine>/t/<entry>/-/comment/<id> (mbin
// src/Factory/ActivityPub/EntryCommentNoteFactory.php:114-129, route
// ap_entry_comment with its default slug).
func (response mbinCommentResponse) apID() string {
	if response.APID != "" {
		return response.APID
	}
	return "https://" + mbinLane.host + "/m/" + response.Magazine.Name + "/t/" + strconv.Itoa(response.EntryID) +
		"/-/comment/" + strconv.Itoa(response.CommentID)
}

// AwaitCommentByContent polls the magazine's comments until one with exactly
// content arrives and returns its id; CommentContent reads one comment's
// stored body. They are lemmyPeer's, for the shared native edit scenario.
// Mbin lists comments per entry only (GET /api/entry/{id}/comments, mbin
// config/mbin_routes/entry_api.yaml api_entry_comments), so each poll walks
// the magazine's newest entries and their comment trees.
func (c *mbinClient) AwaitCommentByContent(t *testing.T, communityID int, content, commentURI string) int {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	for {
		id, found, err := c.commentIDByContent(communityID, content)
		if err == nil && found {
			return id
		}
		if time.Now().After(deadline) {
			t.Fatalf("comment %s (%q) never reached Mbin magazine %d within %s (last error: %v)", commentURI, content, communityID, eventTimeout, err)
		}
		time.Sleep(time.Second)
	}
}

// commentIDByContent reads the comments of the magazine's newest entries
// once and returns the id of the one with exactly content.
func (c *mbinClient) commentIDByContent(magazineID int, content string) (id int, found bool, err error) {
	var entries struct {
		Items []mbinEntryResponse `json:"items"`
	}
	if err := c.do(http.MethodGet, "/api/magazine/"+strconv.Itoa(magazineID)+"/entries?sort=newest&perPage=100", nil, &entries); err != nil {
		return 0, false, err
	}
	for _, entry := range entries.Items {
		var comments struct {
			Items []mbinCommentResponse `json:"items"`
		}
		if err := c.do(http.MethodGet, "/api/entry/"+strconv.Itoa(entry.EntryID)+"/comments?sort=newest&perPage=100&d=10", nil, &comments); err != nil {
			return 0, false, err
		}
		if id, found := findMbinComment(comments.Items, content); found {
			return id, true, nil
		}
	}
	return 0, false, nil
}

// findMbinComment searches comment trees for the comment with exactly
// content.
func findMbinComment(comments []mbinCommentResponse, content string) (int, bool) {
	for _, comment := range comments {
		if comment.Body == content {
			return comment.CommentID, true
		}
		if id, found := findMbinComment(comment.Children, content); found {
			return id, true
		}
	}
	return 0, false
}

// CommentContent reads one comment's stored body (GET /api/comments/{id}).
func (c *mbinClient) CommentContent(commentID int) (string, error) {
	var comment mbinCommentResponse
	if err := c.do(http.MethodGet, "/api/comments/"+strconv.Itoa(commentID), nil, &comment); err != nil {
		return "", err
	}
	return comment.Body, nil
}
