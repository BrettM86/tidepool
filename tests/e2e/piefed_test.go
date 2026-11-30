//go:build e2e

package e2e

// PieFed-only scenarios (PRD §3.6 PieFed-specific: post_cap_new_persona,
// downvote_members_mode, question_post_skip, site_ban_content_removal) and the
// PieFed link fetch. Each pins PieFed behaviour no Lemmy has: the new-account
// post cap, per-community downvote modes, polls, the per-item site-ban
// shape, and PieFed's OpenGraph fetch of a remote link post. Each has na cells
// on lemmy019 and lemmy10 citing the PieFed rule. In debug mode (the lane's
// FLASK_DEBUG=1) PieFed processes an inbox request before it answers it
// (piefed app/activitypub/routes.py:728-729), so a delivery Tidepool records
// as delivered has already had its full effect on PieFed.
//
// Every one but site_ban_content_removal also runs on PyLova, a PieFed fork
// that keeps each rule and each logged message: the post cap (pylova
// app/utils.py:1853) and its "User cannot create post in Community" log
// (pylova app/activitypub/routes.py:2208), downvote_accept_mode (pylova
// app/utils.py:1797-1806) and its "Cannot downvote this" log (pylova
// app/activitypub/routes.py:2300-2302), the poll Question (pylova
// app/activitypub/util.py:177-178) and the OpenGraph fetch (pylova
// app/models.py:1983-1986, query dropped at app/utils.py:2268-2270). The gap
// IDs those runs pin are named in each scenario.

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/bluesky-social/indigo/atproto/syntax"

	"tidepool/internal/store"
)

// isPiefedFamily reports whether peer is PieFed or its fork PyLova, the
// lanes served by piefedClient (the lanes in piefedLanes).
func isPiefedFamily(peer string) bool {
	_, ok := piefedLaneConfig(peer)
	return ok
}

// piefedDownvoteAcceptMembers is PieFed's DOWNVOTE_ACCEPT_MEMBERS: only
// members of the community may downvote in it (piefed app/constants.py:88,
// app/utils.py:2046-2048).
const piefedDownvoteAcceptMembers = 2

// postCreateDelivery is the terminal state of the delivery of a native post's
// Create, with the Create's wire id and actor as the peer received them.
type postCreateDelivery struct {
	state      string
	statusCode int
	activityID string
	actorID    string
}

// awaitPostCreateDelivery polls the delivery of postURI's Create (found
// through the activity's object id, as awaitPostDeliveryParked does) until it
// is terminal (delivered, poisoned or cancelled) and returns it.
func (h *harness) awaitPostCreateDelivery(t *testing.T, db *sql.DB, communityDID, postURI string) postCreateDelivery {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	last := "no delivery row"
	for {
		var state, activityID, actorID string
		var statusCode sql.NullInt64
		err := db.QueryRowContext(t.Context(), `
			SELECT d.state, d.last_status_code, a.payload->>'id', a.payload->>'actor'
			FROM outbound_deliveries d
			JOIN outbound_activities a ON a.activity_id = d.activity_id
			WHERE a.kind = 'Create'
			  AND a.payload->'object'->>'id' LIKE '%/ap/object/' || $1
			ORDER BY d.seq DESC LIMIT 1`, strings.TrimPrefix(postURI, "at://")).
			Scan(&state, &statusCode, &activityID, &actorID)
		switch {
		case err == nil:
			last = fmt.Sprintf("state=%q last_status_code=%v", state, statusCode)
			switch store.DeliveryState(state) {
			case store.DeliveryStateDelivered, store.DeliveryStatePoisoned, store.DeliveryStateCancelled:
				return postCreateDelivery{state: state, statusCode: int(statusCode.Int64), activityID: activityID, actorID: actorID}
			}
		case !errors.Is(err, sql.ErrNoRows):
			t.Fatalf("query the delivery of %s: %v", postURI, err)
		}
		if time.Now().After(deadline) {
			t.Fatalf("delivery of %s was not terminal within %s; last seen: %s; bridge admission: %s",
				postURI, eventTimeout, last, h.admissionFor(communityDID, postURI))
		}
		time.Sleep(time.Second)
	}
}

// outboundVoteActivityID is the wire id of the activity Tidepool sent for the
// native vote voteURI (its current outbound activity).
func outboundVoteActivityID(t *testing.T, db *sql.DB, voteURI string) string {
	t.Helper()
	var activityID string
	if err := db.QueryRowContext(t.Context(), `
		SELECT a.payload->>'id'
		FROM outbound_votes v
		JOIN outbound_activities a ON a.activity_id = v.current_activity_id
		WHERE v.vote_at_uri = $1`, voteURI).Scan(&activityID); err != nil {
		t.Fatalf("read the outbound activity of %s: %v", voteURI, err)
	}
	return activityID
}

// requireActivityLogged fails the test unless the PieFed-family peer logged
// want for the incoming activity activityID.
func requireActivityLogged(t *testing.T, piefed *piefedClient, activityID, what string, want piefedActivityLogEntry) {
	t.Helper()
	entries := piefed.ActivityLog(t, activityID)
	for _, entry := range entries {
		if entry == want {
			return
		}
	}
	t.Errorf("%s's log of %s %s = %+v, want a row %+v", piefed.Name(), what, activityID, entries, want)
}

// writeNativeVote writes a native vote on subject from pds and returns its
// at-uri.
func writeNativeVote(t *testing.T, pds *pdsClient, subject *jsEvent, direction string) string {
	t.Helper()
	voteURI, _, err := pds.createRecord(colVote, syntax.NewTIDNow(0).String(), map[string]any{
		"$type":     colVote,
		"subject":   map[string]any{"uri": subject.atURI(), "cid": subject.Commit.CID},
		"direction": direction,
		"createdAt": time.Now().UTC().Format(time.RFC3339),
	})
	if err != nil {
		t.Fatalf("createRecord native %s vote on %s: %v", direction, subject.atURI(), err)
	}
	t.Logf("wrote %s", voteURI)
	return voteURI
}

// awaitBridgedPost waits on l for the bridged create of the post titled title.
func awaitBridgedPost(l *jsListener, title string) *jsEvent {
	return l.await("bridged post "+title, func(e *jsEvent) bool {
		got, _ := fieldOf(e.Commit.Record, "title")
		return e.Commit.Collection == colPostV2 && e.Commit.Operation == opCreate && got == title
	})
}

// TestPiefed_PostCapNewPersona (post_cap_new_persona): PieFed refuses a post
// from a remote account younger than a day that already has more than 3
// posts (piefed app/utils.py:2105, models.py:1465-1466). One fresh native
// persona posts 4 times into a PieFed community and each post reads back
// through /api/alpha; only then does it write a 5th, so PieFed cannot receive
// the posts out of order. The 5th is absent on PieFed although Tidepool
// records its Create as delivered and its admission as accepted, and PieFed
// shows why: it logged the Create as failure "User cannot create post in
// Community" (piefed app/activitypub/routes.py:2283, :2307) while the persona
// has post_count 4 (each remote post adds 1, piefed app/models.py:2159) and
// created_very_recently() true, the cap's inputs. Every can_create_post
// refusal logs that message, so the account state is what ties it to the
// cap. P pin, gap piefed-new-persona-post-cap-silent-drop; on pylova gap
// pylova-new-persona-post-cap-silent-drop (pylova app/utils.py:1853,
// app/models.py:1425-1426, :2036).
func TestPiefed_PostCapNewPersona(t *testing.T) {
	if !peerRunsScenario(t) {
		return
	}
	h := newHarness(t)
	db := openTidepoolDB(t)
	community, sub := setupSubscribedCommunity(t, h, "pcap")

	// The one persona in the suite that posts a 5th time into PieFed.
	pds, _ := newNativeAccount(t, h, "pcap")
	const posts = 5
	titles := make([]string, posts)
	bodies := make([]string, posts)
	uris := make([]string, posts)
	for i := range posts {
		titles[i] = fmt.Sprintf("post cap %d %s", i+1, h.suffix)
		bodies[i] = fmt.Sprintf("post %d of a new persona %s", i+1, h.suffix)
	}
	for i := range posts - 1 {
		uris[i], _ = writeNativePost(t, pds, sub.DID, titles[i], bodies[i])
	}
	for i := range posts - 1 {
		if got := h.awaitLemmyPostBody(t, community.ID, titles[i], sub.DID, uris[i]); got != bodies[i] {
			t.Errorf("%s stored post %d body %q, want %q", h.peer.Name(), i+1, got, bodies[i])
		}
	}
	uris[4], _ = writeNativePost(t, pds, sub.DID, titles[4], bodies[4])

	fifth := h.awaitPostCreateDelivery(t, db, sub.DID, uris[4])
	// Tidepool records every successful delivery as 202, whatever 2xx the
	// peer answered (internal/outbound/worker.go:603, :804, :1355); PieFed
	// itself answers 200 (piefed app/activitypub/routes.py:728-732).
	if fifth.state != "delivered" || fifth.statusCode != 202 {
		t.Errorf("delivery of the 5th post %s = %s/%d, want delivered/202", uris[4], fifth.state, fifth.statusCode)
	}
	if got, want := h.admissionFor(sub.DID, uris[4]), `status="accepted" decisionCode=""`; got != want {
		t.Errorf("admission of the 5th post = %s, want %s", got, want)
	}
	body, found, err := h.peer.ReadPost(community.ID, titles[4])
	if err != nil {
		t.Fatalf("read the posts of %s community %d: %v", h.peer.Name(), community.ID, err)
	}
	if found {
		t.Errorf("%s stored the 5th post of a new persona with body %q; want it refused by the new-account cap", h.peer.Name(), body)
	}
	requireActivityLogged(t, h.piefed(t), fifth.activityID, "the 5th post's Create",
		piefedActivityLogEntry{Type: "Create", Result: "failure", Message: "User cannot create post in Community"})
	if got, want := h.piefed(t).RemoteUser(t, fifth.actorID), (piefedRemoteUser{PostCount: 4, CreatedVeryRecently: true}); got != want {
		t.Errorf("%s's account of the persona %s = %+v, want %+v (the new-account cap's inputs)", h.peer.Name(), fifth.actorID, got, want)
	}
}

// TestPiefed_DownvoteMembersMode (downvote_members_mode): in a PieFed
// community whose downvotes are limited to members (downvote_accept_mode 2,
// piefed app/utils.py:2046-2048), PieFed drops the downvote of a remote
// account that is not a member and still answers 200. Control, first: a
// native persona downvotes a bridged post in a community that accepts every
// downvote (mode 0, the default, piefed app/models.py:616); that post's score
// goes from 1 to 0 and PieFed logs the Dislike as success (piefed
// app/activitypub/routes.py:2400), so the persona's activities reach PieFed
// and verify there. Then the same persona, which never joined, downvotes a
// bridged post in the members-only community: PieFed's score stays 1 (the
// author's own upvote, piefed app/shared/post.py:216-218) and PieFed logs the
// Dislike as ignored, "Cannot downvote this" (piefed
// app/activitypub/routes.py:2396, :2406), while Tidepool's outbound vote and
// its delivery are delivered. P pin, gap
// piefed-downvotes-silently-dropped-by-policy; on pylova gap
// pylova-outbound-downvotes-gated-by-membership (pylova app/utils.py:1800-1802,
// app/activitypub/routes.py:2300-2302, the author's upvote at
// app/shared/post.py:220).
func TestPiefed_DownvoteMembersMode(t *testing.T) {
	if !peerRunsScenario(t) {
		return
	}
	h := newHarness(t)
	db := openTidepoolDB(t)

	owner := h.piefed(t).RegisterPiefedUser(t, h.uniqueName(t, "dvm_own"))
	name := h.uniqueName(t, "dvm_comm")
	membersOnly := owner.CreateCommunity(t, name, "members downvote "+name)
	h.piefed(t).SetCommunityDownvoteMode(t, membersOnly.ID, piefedDownvoteAcceptMembers)
	membersSub := h.subscribeCommunity(t, "!"+name+"@"+h.peer.Host(t))
	if membersSub.DID == "" {
		t.Fatalf("subscribed %s but the bridge reported no community DID: %+v", name, membersSub)
	}
	everyone, _ := setupSubscribedCommunity(t, h, "dvm_all")

	author := h.piefed(t).RegisterPiefedUser(t, h.uniqueName(t, "dvm_auth"))
	l := h.newListener(t, cursorNow(), colPostV2)
	membersTitle := "members-only downvotes " + h.suffix
	membersPost := author.CreatePost(t, membersOnly.ID, membersTitle, "a post only members may downvote")
	membersEv := awaitBridgedPost(l, membersTitle)
	everyoneTitle := "everyone downvotes " + h.suffix
	everyonePost := author.CreatePost(t, everyone.ID, everyoneTitle, "a post anyone may downvote")
	everyoneEv := awaitBridgedPost(l, everyoneTitle)

	for _, p := range []struct {
		what string
		id   int
	}{{"members-only", membersPost.ID}, {"everyone", everyonePost.ID}} {
		if score, err := h.piefed(t).PostScore(p.id); err != nil || score != 1 {
			t.Fatalf("%s post %d score before any vote = %d (err %v), want 1", p.what, p.id, score, err)
		}
	}

	voter, _ := newNativeAccount(t, h, "dvm")

	countedURI := writeNativeVote(t, voter, everyoneEv, "down")
	counted := awaitOutboundVoteDecided(t, db, countedURI)
	if counted.deliveredState != "delivered" {
		t.Fatalf("outbound_votes.delivered_state of the control vote %s = %q, want %q", countedURI, counted.deliveredState, "delivered")
	}
	if score, err := h.piefed(t).PostScore(everyonePost.ID); err != nil || score != 0 {
		t.Fatalf("everyone post %d score after the control downvote = %d (err %v), want 0", everyonePost.ID, score, err)
	}
	requireActivityLogged(t, h.piefed(t), outboundVoteActivityID(t, db, countedURI), "the control downvote",
		piefedActivityLogEntry{Type: "Dislike", Result: "success"})

	droppedURI := writeNativeVote(t, voter, membersEv, "down")
	dropped := awaitOutboundVoteDecided(t, db, droppedURI)
	if dropped.deliveredState != "delivered" {
		t.Errorf("outbound_votes.delivered_state of %s = %q, want %q", droppedURI, dropped.deliveredState, "delivered")
	}
	for _, delivery := range dropped.deliveries {
		if delivery != "delivered/" {
			t.Errorf("delivery of %s = %q, want %q", droppedURI, delivery, "delivered/")
		}
	}
	if score, err := h.piefed(t).PostScore(membersPost.ID); err != nil || score != 1 {
		t.Errorf("members-only post %d score after a non-member's delivered downvote = %d (err %v), want 1 (dropped)", membersPost.ID, score, err)
	}
	requireActivityLogged(t, h.piefed(t), outboundVoteActivityID(t, db, droppedURI), "the members-only downvote",
		piefedActivityLogEntry{Type: "Dislike", Result: "ignored", Message: "Cannot downvote this"})
}

// TestPiefed_QuestionPostSkip (question_post_skip): PieFed federates a poll
// post as a Question (piefed app/activitypub/util.py:184-186). Tidepool drops
// it as the named skip "unsupported content type Question"
// (internal/ingest/handler.go:665) and bridges nothing for it, while the
// plain post the same user writes next in the same community is bridged.
// P(Q4) pin, gap piefed-question-event-posts-and-their-threads-dropped; on
// pylova gap pylova-question-event-posts-dropped.
func TestPiefed_QuestionPostSkip(t *testing.T) {
	if !peerRunsScenario(t) {
		return
	}
	h := newHarness(t)
	db := openTidepoolDB(t)
	community, sub := setupSubscribedCommunity(t, h, "poll")
	poster := h.piefed(t).RegisterPiefedUser(t, h.uniqueName(t, "poll_auth"))

	l := h.newListener(t, cursorNow(), colPostV2)
	since := time.Now()
	pollTitle := "a poll " + h.suffix
	poll := poster.CreatePollPost(t, community.ID, pollTitle, "pick one", []string{"yes", "no"})
	if poll.APID == "" {
		t.Fatalf("PieFed returned no ActivityPub id for poll %q", pollTitle)
	}
	plainTitle := "after the poll " + h.suffix
	poster.CreatePost(t, community.ID, plainTitle, "a plain post after the poll")
	plainEv := awaitBridgedPost(l, plainTitle)
	if got := recordField(t, plainEv.Commit.Record, "community"); got != sub.DID {
		t.Errorf("bridged plain post community = %q, want %q", got, sub.DID)
	}

	awaitTidepoolLogLine(t, since, "poll skip",
		`msg="inbox event skipped"`, "skipped "+poll.APID+": unsupported content type Question")

	var mapped int
	if err := db.QueryRowContext(t.Context(), `SELECT count(*) FROM ap_objects WHERE ap_id = $1`, poll.APID).Scan(&mapped); err != nil {
		t.Fatalf("read the mapping of %s: %v", poll.APID, err)
	}
	if mapped != 0 {
		t.Errorf("ap_objects holds %d rows for the poll %s, want 0", mapped, poll.APID)
	}
	for _, ev := range l.drain(negativeWindow) {
		if ev.Commit == nil {
			continue
		}
		if got, _ := fieldOf(ev.Commit.Record, "title"); got == pollTitle {
			t.Errorf("the poll was bridged: %s", ev)
		}
	}
}

// TestPiefed_SiteBanContentRemoval (site_ban_content_removal): a PieFed admin
// site-bans a local user with purge_content (POST /api/alpha/user/ban, piefed
// app/shared/user.py:160-170). PieFed federates the removal as a Delete of
// each post and comment, announced by the community (piefed
// app/user/utils.py:37-40, app/shared/tasks/deletes.py:178-204), and sends
// the site Block only to instances it knows as piefed, pylova, lemmy or mbin
// (piefed app/shared/tasks/blocks.py:157-163). Each bridged item of the user
// is removed from the bridge and no ban is recorded: no
// social.coves.moderation.ban record and no community_bans row. P(no fix)
// pin, gap piefed-site-ban-never-delivered.
func TestPiefed_SiteBanContentRemoval(t *testing.T) {
	if !peerRunsScenario(t) {
		return
	}
	h := newHarness(t)
	db := openTidepoolDB(t)
	community, sub := setupSubscribedCommunity(t, h, "sban")

	username := h.uniqueName(t, "sban_user")
	user := h.piefed(t).RegisterPiefedUser(t, username)
	banned := h.piefed(t).Person(t, username)

	l := h.newListener(t, cursorNow(), colPostV2, colComment)
	title := "site-banned author's post " + h.suffix
	post := user.CreatePost(t, community.ID, title, "goes with the site ban")
	postEv := awaitBridgedPost(l, title)
	user.CreateComment(t, post.ID, 0, "site-banned author's comment "+h.suffix)
	commentEv := l.await("bridged comment", func(e *jsEvent) bool {
		got, _ := fieldOf(e.Commit.Record, "reply", "parent", "uri")
		return e.Commit.Collection == colComment && e.Commit.Operation == opCreate && got == postEv.atURI()
	})
	userDID := postEv.Did
	h.awaitRecordPresent(t, postEv.Did, colPostV2, postEv.Commit.RKey, "bridged post before the site ban")
	h.awaitRecordPresent(t, commentEv.Did, colComment, commentEv.Commit.RKey, "bridged comment before the site ban")

	h.piefed(t).BanFromSite(t, banned.ID, "spam")

	h.awaitRecordGone(t, postEv.Did, colPostV2, postEv.Commit.RKey, "bridged post after the site ban")
	h.awaitRecordGone(t, commentEv.Did, colComment, commentEv.Commit.RKey, "bridged comment after the site ban")

	banRKey := subjectRKey(userDID)
	deadline := time.Now().Add(negativeWindow)
	for time.Now().Before(deadline) {
		if rec, found := h.bridgeGetRecord(t, sub.DID, colBan, banRKey); found {
			t.Fatalf("the site ban wrote a ban record for %s: %v", userDID, rec.Value)
		}
		time.Sleep(time.Second)
	}
	var bans int
	if err := db.QueryRowContext(t.Context(), `SELECT count(*) FROM community_bans WHERE subject_did = $1`, userDID).Scan(&bans); err != nil {
		t.Fatalf("read the community bans of %s: %v", userDID, err)
	}
	if bans != 0 {
		t.Errorf("community_bans holds %d rows for the site-banned %s, want 0", bans, userDID)
	}
}

// caddyAccess is one handle-tls access-log line (Caddy's JSON access log).
type caddyAccess struct {
	Request struct {
		Method string `json:"method"`
		Host   string `json:"host"`
		URI    string `json:"uri"`
	} `json:"request"`
	Status int `json:"status"`
	// line is the raw log line, kept for the run log.
	line string
}

// handleTLSAccessSince reads handle-tls's log from since on and decodes every
// JSON line that is a request. A line that starts with '{' and does not
// decode fails the test.
func handleTLSAccessSince(t *testing.T, since time.Time) []caddyAccess {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "docker", "compose", "-f", composeFile(t),
		"logs", "--no-color", "--no-log-prefix", "--since", since.UTC().Format(time.RFC3339Nano), "handle-tls")
	cmd.Env = composeEnv()
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("read the handle-tls log: %v\n%s", err, out)
	}
	var entries []caddyAccess
	for line := range strings.Lines(string(out)) {
		line = strings.TrimSpace(line)
		if !strings.HasPrefix(line, "{") {
			continue
		}
		var entry caddyAccess
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			t.Fatalf("handle-tls line does not decode: %v\n%s", err, line)
		}
		if entry.Request.Host == "" {
			continue
		}
		entry.line = line
		entries = append(entries, entry)
	}
	return entries
}

// TestPiefed_LinkPostFetchesFixtureHost: PieFed fetches the OpenGraph page of
// a remote link post that carries no thumbnail (piefed app/models.py:2017,
// :2107-2109). A native persona's link post (social.coves.embed.external,
// federated as a Link attachment) whose URL is a unique path on fixtures.test
// reaches PieFed with that URL, and handle-tls's fixtures.test access log
// shows PieFed's GET of that path, answered 200. The path is unique, not a query, because
// PieFed drops the query before it fetches (piefed app/utils.py:2558-2560).
// This does not assert that no other host was fetched; that is TestEgress's.
func TestPiefed_LinkPostFetchesFixtureHost(t *testing.T) {
	if !peerRunsScenario(t) {
		return
	}
	h := newHarness(t)
	community, sub := setupSubscribedCommunity(t, h, "plnk")
	pds, _ := newNativeAccount(t, h, "plnk")

	path := "/page/" + h.uniqueName(t, "lnk")
	linkURL := fixtureURL(path)
	if !strings.HasPrefix(linkURL, "https://fixtures.test/") {
		t.Fatalf("fixtureURL(%q) = %q, want it on https://fixtures.test on the %s lane", path, linkURL, h.peer.Name())
	}
	since := time.Now()
	title := "native link " + h.suffix
	postURI, _, err := pds.createRecord(colPostV2, syntax.NewTIDNow(0).String(), map[string]any{
		"$type":     colPostV2,
		"community": sub.DID,
		"title":     title,
		"content":   "a native link post " + h.suffix,
		"embed": map[string]any{
			"$type":    "social.coves.embed.external",
			"external": map[string]any{"uri": linkURL},
		},
		"createdAt": time.Now().UTC().Format(time.RFC3339),
	})
	if err != nil {
		t.Fatalf("createRecord native link post: %v", err)
	}
	t.Logf("wrote %s", postURI)

	deadline := time.Now().Add(eventTimeout)
	var stored lemmyPostFields
	for {
		post, found, err := h.piefed(t).PostByTitle(community.ID, title)
		if found {
			stored = post
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("link post %q (%s) never reached PieFed community %d within %s (last error: %v); bridge admission: %s",
				title, postURI, community.ID, eventTimeout, err, h.admissionFor(sub.DID, postURI))
		}
		time.Sleep(time.Second)
	}
	if stored.URL != linkURL {
		t.Errorf("PieFed stored post url %q, want %q", stored.URL, linkURL)
	}

	deadline = time.Now().Add(eventTimeout)
	for {
		entries := handleTLSAccessSince(t, since)
		fetched := false
		for _, entry := range entries {
			if entry.Request.Method == "GET" && entry.Request.Host == "fixtures.test" && entry.Request.URI == path {
				t.Logf("PieFed's OpenGraph fetch: %s", entry.line)
				if entry.Status != 200 {
					t.Fatalf("handle-tls answered PieFed's GET of fixtures.test%s with %d, want 200", path, entry.Status)
				}
				fetched = true
				break
			}
		}
		if fetched {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("handle-tls logged no GET of fixtures.test%s within %s (%d requests logged since %s)",
				path, eventTimeout, len(entries), since.UTC().Format(time.RFC3339Nano))
		}
		time.Sleep(time.Second)
	}
}
