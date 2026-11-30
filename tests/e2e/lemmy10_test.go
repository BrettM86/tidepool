//go:build e2e

package e2e

// Lemmy 1.0-only scenarios: behaviour Lemmy 0.19 has no API or wire shape
// for (per-community vote settings, unlisted communities, comment locks,
// warnings, the activitypub_federation 0.7 deleted-actor answer and inbound
// signatures). Each has an na cell on lemmy019 citing the 0.19.20 source.

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/bluesky-social/indigo/atproto/syntax"

	"tidepool/internal/store"
)

// ── inbox-capture ──────────────────────────────────────────────────────────

// capturedRequest is one line inbox-capture prints: a request lemmy10 sent to
// Tidepool's hosts (tidepool, coves-users), byte-exact, with the status
// Tidepool answered.
type capturedRequest struct {
	Method  string              `json:"method"`
	Path    string              `json:"path"`
	Host    string              `json:"host"`
	Headers map[string][]string `json:"headers"`
	Body    []byte              `json:"body"` // base64 on the wire
	Status  int                 `json:"status"`
	// line is the raw log line, kept for the run log.
	line string
}

// header returns the request's first value of the header name, matched
// case-insensitively.
func (r capturedRequest) header(name string) (string, bool) {
	for key, values := range r.Headers {
		if strings.EqualFold(key, name) && len(values) > 0 {
			return values[0], true
		}
	}
	return "", false
}

// hostName is the request's Host without a port.
func (r capturedRequest) hostName() string {
	host, _, found := strings.Cut(r.Host, ":")
	if !found {
		return r.Host
	}
	return host
}

// activity decodes the body as a JSON object; ok is false for any other body.
func (r capturedRequest) activity() (map[string]any, bool) {
	var activity map[string]any
	if err := json.Unmarshal(r.Body, &activity); err != nil {
		return nil, false
	}
	return activity, true
}

// inboxCaptureSince reads inbox-capture's log from since on and decodes every
// JSON line. A line that starts with '{' and does not decode fails the test.
func inboxCaptureSince(t *testing.T, since time.Time) []capturedRequest {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "docker", "compose", "-f", composeFile(t),
		"logs", "--no-color", "--no-log-prefix", "--since", since.UTC().Format(time.RFC3339Nano), "inbox-capture")
	cmd.Env = composeEnv()
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("read the inbox-capture log: %v\n%s", err, out)
	}
	var requests []capturedRequest
	for line := range strings.Lines(string(out)) {
		line = strings.TrimSpace(line)
		if !strings.HasPrefix(line, "{") {
			continue
		}
		var request capturedRequest
		if err := json.Unmarshal([]byte(line), &request); err != nil {
			t.Fatalf("inbox-capture line does not decode: %v\n%s", err, line)
		}
		request.line = line
		requests = append(requests, request)
	}
	return requests
}

// awaitCapturedRequest polls inbox-capture's log from since on until a
// captured request matches pred, and returns it.
func awaitCapturedRequest(t *testing.T, since time.Time, desc string, pred func(capturedRequest) bool) capturedRequest {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	for {
		requests := inboxCaptureSince(t, since)
		for _, request := range requests {
			if pred(request) {
				return request
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("inbox-capture saw no %s within %s (%d requests captured since %s)",
				desc, eventTimeout, len(requests), since.UTC().Format(time.RFC3339Nano))
		}
		time.Sleep(time.Second)
	}
}

// isTidepoolHost reports whether a captured request was addressed to one of
// Tidepool's hosts.
func isTidepoolHost(r capturedRequest) bool {
	return r.hostName() == "tidepool" || r.hostName() == "coves-users"
}

// mapAt walks nested JSON objects; ok is false when a step is missing or is
// not an object.
func mapAt(root map[string]any, path ...string) (map[string]any, bool) {
	current := root
	for _, key := range path {
		next, ok := current[key].(map[string]any)
		if !ok {
			return nil, false
		}
		current = next
	}
	return current, true
}

// ── Tidepool state reads ───────────────────────────────────────────────────

// awaitTidepoolLogLine polls the bridge's log from since on until one line
// holds every one of parts, and returns it.
func awaitTidepoolLogLine(t *testing.T, since time.Time, desc string, parts ...string) string {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	for {
		log := tidepoolLogsSince(t, since)
		for line := range strings.Lines(log) {
			if !slices.ContainsFunc(parts, func(part string) bool { return !strings.Contains(line, part) }) {
				return line
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("the tidepool log since %s holds no %s line with %q:\n%s",
				since.UTC().Format(time.RFC3339Nano), desc, parts, log)
		}
		time.Sleep(time.Second)
	}
}

// awaitCommentLockRecorded polls Tidepool's moderation state until the
// comment at atURI holds a standing lock.
func awaitCommentLockRecorded(t *testing.T, db *sql.DB, atURI string) {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	for {
		var locked bool
		err := db.QueryRowContext(t.Context(),
			`SELECT locked_at IS NOT NULL FROM object_moderation WHERE at_uri = $1`, atURI).Scan(&locked)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			t.Fatalf("read the lock state of %s: %v", atURI, err)
		}
		if locked {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("Tidepool recorded no lock on %s within %s", atURI, eventTimeout)
		}
		time.Sleep(time.Second)
	}
}

// awaitDeadLetter polls the native consumer's dead letters until one names
// atURI in its error, and returns that error.
func awaitDeadLetter(t *testing.T, db *sql.DB, atURI string) string {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	for {
		var lastError string
		err := db.QueryRowContext(t.Context(),
			`SELECT last_error FROM jetstream_dead_letters WHERE strpos(last_error, $1) > 0 ORDER BY id DESC LIMIT 1`,
			atURI).Scan(&lastError)
		if err == nil {
			return lastError
		}
		if !errors.Is(err, sql.ErrNoRows) {
			t.Fatalf("read the dead letters for %s: %v", atURI, err)
		}
		if time.Now().After(deadline) {
			t.Fatalf("no dead letter names %s within %s", atURI, eventTimeout)
		}
		time.Sleep(time.Second)
	}
}

// outboundVoteOutcome is a native vote's ledger state and the state of each
// delivery of the activity it went out under.
type outboundVoteOutcome struct {
	deliveredState string
	deliveries     []string // "state/last_error_class", one per target inbox
}

// awaitOutboundVoteDecided polls the native vote's ledger row until it leaves
// pending and the activity it went out under has at least one delivery with
// every delivery terminal (delivered, poisoned or cancelled), and returns it
// with its deliveries. Waiting on the deliveries too matters because
// Worker.refuseVote commits the vote's refused state before it poisons the
// delivery in a separate write.
func awaitOutboundVoteDecided(t *testing.T, db *sql.DB, voteURI string) outboundVoteOutcome {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	last := "no outbound_votes row"
	for {
		var outcome outboundVoteOutcome
		var activityID string
		err := db.QueryRowContext(t.Context(),
			`SELECT delivered_state, current_activity_id FROM outbound_votes WHERE vote_at_uri = $1`, voteURI).
			Scan(&outcome.deliveredState, &activityID)
		switch {
		case err == nil:
			last = "delivered_state=" + outcome.deliveredState
			if outcome.deliveredState != "pending" {
				allTerminal := readOutboundVoteDeliveries(t, db, activityID, &outcome)
				last += fmt.Sprintf(" deliveries=%q", outcome.deliveries)
				if allTerminal && len(outcome.deliveries) > 0 {
					return outcome
				}
			}
		case !errors.Is(err, sql.ErrNoRows):
			t.Fatalf("read the outbound vote %s: %v", voteURI, err)
		}
		if time.Now().After(deadline) {
			t.Fatalf("native vote %s was not decided within %s (%s)", voteURI, eventTimeout, last)
		}
		time.Sleep(time.Second)
	}
}

// readOutboundVoteDeliveries appends each delivery of activityID to outcome
// and reports whether every one is terminal (delivered, poisoned or
// cancelled).
func readOutboundVoteDeliveries(t *testing.T, db *sql.DB, activityID string, outcome *outboundVoteOutcome) bool {
	t.Helper()
	rows, err := db.QueryContext(t.Context(),
		`SELECT state, last_error_class FROM outbound_deliveries WHERE activity_id = $1 ORDER BY target_inbox`, activityID)
	if err != nil {
		t.Fatalf("read the deliveries of %s: %v", activityID, err)
	}
	defer func() { _ = rows.Close() }()
	allTerminal := true
	for rows.Next() {
		var state, errorClass string
		if err := rows.Scan(&state, &errorClass); err != nil {
			t.Fatalf("scan a delivery of %s: %v", activityID, err)
		}
		switch store.DeliveryState(state) {
		case store.DeliveryStateDelivered, store.DeliveryStatePoisoned, store.DeliveryStateCancelled:
		default:
			allTerminal = false
		}
		outcome.deliveries = append(outcome.deliveries, state+"/"+errorClass)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read the deliveries of %s: %v", activityID, err)
	}
	return allTerminal
}

// ── Scenarios ──────────────────────────────────────────────────────────────

// TestLemmy10_VoteSettingsLocal: a community whose post upvotes are "local"
// (lemmy-1.0 crates/db_schema_file/src/enums.rs:167-176) refuses a native
// Coves upvote on a bridged post with vote_not_allowed
// (crates/api/api_utils/src/utils.rs:342-392). Lemmy's score stays where it
// was, Tidepool records the vote as refused and its delivery as
// vote_not_allowed, and no tally Tidepool serves counts it: the vote
// aggregates stay 0/0, and the post's bridgedStats after a Lemmy-local upvote
// counts that one vote only.
func TestLemmy10_VoteSettingsLocal(t *testing.T) {
	if !peerRunsScenario(t) {
		return
	}
	h := newHarness(t)
	db := openTidepoolDB(t)

	owner := h.lemmy(t).RegisterLemmyUser(t, h.uniqueName(t, "vsl_own"))
	name := h.uniqueName(t, "vsl_comm")
	community := owner.CreateCommunityWith(t, name, "local votes "+name, lemmyCommunityOptions{PostUpvotes: "local"})
	sub := h.subscribeCommunity(t, "!"+name+"@"+h.peer.Host(t))
	if sub.DID == "" {
		t.Fatalf("subscribed %s but the bridge reported no community DID: %+v", name, sub)
	}

	author := h.peer.RegisterUser(t, h.uniqueName(t, "vsl_auth"))
	localVoter := h.peer.RegisterUser(t, h.uniqueName(t, "vsl_vote"))

	l := h.newListener(t, cursorNow(), colPostV2)
	title := "Local votes only " + h.suffix
	post := author.CreatePost(t, community.ID, title, "only local users may upvote this")
	postEv := l.await("bridged post create", func(e *jsEvent) bool {
		got, _ := fieldOf(e.Commit.Record, "title")
		return e.Commit.Collection == colPostV2 && e.Commit.Operation == opCreate && got == title
	})
	postURI := postEv.atURI()

	// Lemmy counts its author's own upvote on a new post.
	if score, err := h.lemmy(t).PostScore(post.ID); err != nil || score != 1 {
		t.Fatalf("post %d score before any vote = %d (err %v), want 1", post.ID, score, err)
	}
	if got := h.getVoteAggregates(t, postURI)[postURI]; got.Upvotes != 0 || got.Downvotes != 0 {
		t.Fatalf("aggregates for %s before any vote = %d/%d, want 0/0", postURI, got.Upvotes, got.Downvotes)
	}

	pds := nativeSession(t, h)
	voteURI, _, err := pds.createRecord(colVote, syntax.NewTIDNow(0).String(), map[string]any{
		"$type":     colVote,
		"subject":   map[string]any{"uri": postURI, "cid": postEv.Commit.CID},
		"direction": "up",
		"createdAt": time.Now().UTC().Format(time.RFC3339),
	})
	if err != nil {
		t.Fatalf("createRecord native vote on %s: %v", postURI, err)
	}
	t.Logf("wrote %s", voteURI)

	outcome := awaitOutboundVoteDecided(t, db, voteURI)
	if outcome.deliveredState != "refused" {
		t.Errorf("outbound_votes.delivered_state of %s = %q, want %q", voteURI, outcome.deliveredState, "refused")
	}
	if len(outcome.deliveries) == 0 {
		t.Fatalf("native vote %s has no delivery row", voteURI)
	}
	for _, delivery := range outcome.deliveries {
		if delivery != "poisoned/vote_not_allowed" {
			t.Errorf("delivery of %s = %q, want %q", voteURI, delivery, "poisoned/vote_not_allowed")
		}
	}

	if score, err := h.lemmy(t).PostScore(post.ID); err != nil || score != 1 {
		t.Errorf("post %d score after the refused native vote = %d (err %v), want 1", post.ID, score, err)
	}
	if got := h.getVoteAggregates(t, postURI)[postURI]; got.Upvotes != 0 || got.Downvotes != 0 {
		t.Errorf("aggregates for %s after the refused native vote = %d/%d, want 0/0", postURI, got.Upvotes, got.Downvotes)
	}

	// A local upvote is allowed, federates, and makes the stats refresher
	// write bridgedStats: the count it writes holds that vote alone.
	localVoter.VotePost(t, post.ID, 1)
	awaitAggregates(t, h, postURI, 1, 0)
	statsEv := l.await("bridgedStats update after the local upvote", func(e *jsEvent) bool {
		if e.Commit.Collection != colPostV2 || e.Commit.Operation != opUpdate || e.atURI() != postURI {
			return false
		}
		up, ok := bridgedStatsUpvotes(e.Commit.Record)
		return ok && up >= 1
	})
	if up, _ := bridgedStatsUpvotes(statsEv.Commit.Record); up != 1 {
		t.Errorf("bridgedStats.upvotes of %s = %d, want 1 (the local upvote; the refused native vote is in no tally)", postURI, up)
	}
	if score, err := h.lemmy(t).PostScore(post.ID); err != nil || score != 2 {
		t.Errorf("post %d score after the local upvote = %d (err %v), want 2", post.ID, score, err)
	}
}

// TestLemmy10_UnlistedFollowAcceptedOnFirstAnnounce: Lemmy 1.0 records a
// follower of an unlisted community as accepted but sends no Accept
// (lemmy-1.0 crates/apub/activities/src/following/follow.rs:124-137). The
// bridge's follow stays pending until the community's first Announce, which
// accepts it, and the announced post is bridged.
func TestLemmy10_UnlistedFollowAcceptedOnFirstAnnounce(t *testing.T) {
	if !peerRunsScenario(t) {
		return
	}
	h := newHarness(t)

	owner := h.lemmy(t).RegisterLemmyUser(t, h.uniqueName(t, "unl_own"))
	name := h.uniqueName(t, "unl_comm")
	community := owner.CreateCommunityWith(t, name, "unlisted "+name, lemmyCommunityOptions{Visibility: "unlisted"})
	handle := "!" + name + "@" + h.peer.Host(t)

	var subscribed adminCommunity
	if err := h.adminDo(http.MethodPost, "/admin/communities", map[string]any{"community": handle}, &subscribed); err != nil {
		t.Fatalf("subscribe %s: %v", handle, err)
	}
	if subscribed.FollowState != "pending" {
		t.Fatalf("subscribe %s: follow state %q, want %q", handle, subscribed.FollowState, "pending")
	}
	// Lemmy holds the bridge as a follower, so the pending state below is
	// the missing Accept, not a lost Follow.
	owner.AwaitRemoteFollowers(t, community.ID, 1, "after the bridge's Follow of the unlisted community")

	deadline := time.Now().Add(negativeWindow)
	for time.Now().Before(deadline) {
		state, found := h.findCommunity(t, handle, subscribed.Community)
		if !found {
			t.Fatalf("community %s is not listed after the subscribe", handle)
		}
		if state.FollowState != "pending" {
			t.Fatalf("follow state of unlisted %s = %q before any Announce, want %q (Lemmy sends no Accept)",
				handle, state.FollowState, "pending")
		}
		time.Sleep(time.Second)
	}

	poster := h.peer.RegisterUser(t, h.uniqueName(t, "unl_post"))
	l := h.newListener(t, cursorNow(), colPostV2)
	title := "First announce " + h.suffix
	poster.CreatePost(t, community.ID, title, "the first post in an unlisted community")
	postEv := l.await("bridged post from the unlisted community", func(e *jsEvent) bool {
		got, _ := fieldOf(e.Commit.Record, "title")
		return e.Commit.Collection == colPostV2 && e.Commit.Operation == opCreate && got == title
	})

	deadline = time.Now().Add(eventTimeout)
	var last adminCommunity
	for {
		state, found := h.findCommunity(t, handle, subscribed.Community)
		last = state
		if found && state.FollowState == "accepted" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("follow state of unlisted %s = %q after its first Announce, want %q", handle, last.FollowState, "accepted")
		}
		time.Sleep(time.Second)
	}
	if got := recordField(t, postEv.Commit.Record, "community"); got != last.DID {
		t.Errorf("bridged post community = %q, want the unlisted community's DID %q", got, last.DID)
	}
}

// TestLemmy10_LockNote: a Lemmy moderator locks comment A, which locks A's
// subtree (lemmy-1.0 crates/apub/activities/src/community/lock.rs:80,
// update_locked_for_comment_and_children). Once Tidepool holds the lock, a
// native reply to a comment outside A's subtree is delivered to Lemmy, and a
// native reply to A's child B is refused with parent-locked
// (internal/consume/comments.go refuseInLockedThread) and never reaches Lemmy.
func TestLemmy10_LockNote(t *testing.T) {
	if !peerRunsScenario(t) {
		return
	}
	h := newHarness(t)
	db := openTidepoolDB(t)

	moderator := h.lemmy(t).RegisterLemmyUser(t, h.uniqueName(t, "lck_mod"))
	name := h.uniqueName(t, "lck_comm")
	community := moderator.CreateCommunity(t, name, "comment locks "+name)
	sub := h.subscribeCommunity(t, "!"+name+"@"+h.peer.Host(t))
	if sub.DID == "" {
		t.Fatalf("subscribed %s but the bridge reported no community DID: %+v", name, sub)
	}
	author := h.peer.RegisterUser(t, h.uniqueName(t, "lck_auth"))

	l := h.newListener(t, cursorNow(), colPostV2, colComment)
	title := "Lock thread " + h.suffix
	post := author.CreatePost(t, community.ID, title, "a thread with a locked comment")
	postEv := l.await("bridged post create", func(e *jsEvent) bool {
		got, _ := fieldOf(e.Commit.Record, "title")
		return e.Commit.Collection == colPostV2 && e.Commit.Operation == opCreate && got == title
	})

	awaitComment := func(content string) *jsEvent {
		return l.await("bridged comment "+content, func(e *jsEvent) bool {
			got, _ := fieldOf(e.Commit.Record, "content")
			return e.Commit.Collection == colComment && e.Commit.Operation == opCreate && got == content
		})
	}
	contentA := "comment A " + h.suffix
	commentA := author.CreateComment(t, post.ID, 0, contentA)
	commentAEv := awaitComment(contentA)
	contentB := "comment B under A " + h.suffix
	author.CreateComment(t, post.ID, commentA.ID, contentB)
	commentBEv := awaitComment(contentB)
	contentC := "comment C beside A " + h.suffix
	author.CreateComment(t, post.ID, 0, contentC)
	commentCEv := awaitComment(contentC)

	moderator.LockComment(t, commentA.ID, true, "cool down "+h.suffix)
	awaitCommentLockRecorded(t, db, commentAEv.atURI())

	pds := nativeSession(t, h)
	postRef := map[string]any{"uri": postEv.atURI(), "cid": postEv.Commit.CID}
	nativeReply := func(parent *jsEvent, content string) string {
		t.Helper()
		uri, _, err := pds.createRecord(colComment, syntax.NewTIDNow(0).String(), map[string]any{
			"$type": colComment,
			"reply": map[string]any{
				"root":   postRef,
				"parent": map[string]any{"uri": parent.atURI(), "cid": parent.Commit.CID},
			},
			"content":   content,
			"createdAt": time.Now().UTC().Format(time.RFC3339),
		})
		if err != nil {
			t.Fatalf("createRecord native reply %q: %v", content, err)
		}
		t.Logf("wrote %s", uri)
		return uri
	}

	// The refused reply is written first; the native consumer takes one
	// account's commits in order, so the control's arrival on Lemmy follows
	// the refusal's decision.
	refusedContent := "native reply under locked B " + h.suffix
	refusedURI := nativeReply(commentBEv, refusedContent)
	controlContent := "native reply under open C " + h.suffix
	controlURI := nativeReply(commentCEv, controlContent)

	h.lemmy(t).AwaitCommentByContent(t, community.ID, controlContent, controlURI)

	wantError := "parent-locked: comment " + refusedURI + " is under a comment its community locked (" + commentAEv.atURI() + ")"
	if got := awaitDeadLetter(t, db, refusedURI); !strings.Contains(got, wantError) {
		t.Errorf("dead letter for %s = %q, want it to contain %q", refusedURI, got, wantError)
	}

	deadline := time.Now().Add(negativeWindow)
	for time.Now().Before(deadline) {
		id, found, err := h.lemmy(t).CommentIDByContent(community.ID, refusedContent)
		if err != nil {
			t.Fatalf("list comments of community %d: %v", community.ID, err)
		}
		if found {
			t.Fatalf("the native reply under locked comment B reached Lemmy as comment %d", id)
		}
		time.Sleep(time.Second)
	}
}

// TestLemmy10_WarnArrives: a Lemmy moderator warns the creator of a native
// post (POST /api/v4/post/warn, lemmy-1.0 crates/api/routes/src/lib.rs:298).
// Lemmy sends the Warn bare to the persona (activities/src/community/warn.rs:
// 28-48); it reaches Tidepool, which accepts it and skips it as an
// unsupported type (internal/ingest/handler.go), and the post stays accepted.
func TestLemmy10_WarnArrives(t *testing.T) {
	if !peerRunsScenario(t) {
		return
	}
	h := newHarness(t)

	moderator := h.lemmy(t).RegisterLemmyUser(t, h.uniqueName(t, "wrn_mod"))
	name := h.uniqueName(t, "wrn_comm")
	community := moderator.CreateCommunity(t, name, "warnings "+name)
	sub := h.subscribeCommunity(t, "!"+name+"@"+h.peer.Host(t))
	if sub.DID == "" {
		t.Fatalf("subscribed %s but the bridge reported no community DID: %+v", name, sub)
	}

	pds := nativeSession(t, h)
	title := "native warned " + h.suffix
	body := "a native post a Lemmy moderator warns " + h.suffix
	postURI, _ := writeNativePost(t, pds, sub.DID, title, body)
	digest := subjectRKey(postURI)
	if got := h.awaitLemmyPostBody(t, community.ID, title, sub.DID, postURI); got != body {
		t.Fatalf("lemmy stored post body %q, want %q", got, body)
	}
	h.awaitRecordPresent(t, sub.DID, colAcceptance, digest, "the native post's acceptance before the warning")
	peerPostID := h.lemmy(t).AwaitPostID(t, community.ID, title)

	since := time.Now()
	reason := "Please keep it civil " + h.suffix
	moderator.WarnPost(t, peerPostID, reason)

	warn := awaitCapturedRequest(t, since, "Warn POST", func(r capturedRequest) bool {
		activity, ok := r.activity()
		return ok && r.Method == http.MethodPost && isTidepoolHost(r) &&
			activity["type"] == "Warn" && activity["summary"] == reason
	})
	t.Logf("captured Warn: %s", warn.line)
	if warn.Status != http.StatusAccepted {
		t.Errorf("Tidepool answered the Warn with %d, want %d", warn.Status, http.StatusAccepted)
	}
	activity, _ := warn.activity()
	warnID, _ := activity["id"].(string)
	if warnID == "" {
		t.Fatalf("captured Warn has no id: %s", warn.line)
	}

	awaitTidepoolLogLine(t, since, "Warn skip",
		`msg="inbox event skipped"`, "activity_id="+warnID, "type=Warn", "unsupported activity type Warn")

	if _, found := h.bridgeGetRecord(t, sub.DID, colAcceptance, digest); !found {
		t.Error("the native post's acceptance is gone after the warning, want it still accepted")
	}
	if _, found := h.bridgeGetRecord(t, sub.DID, colRemoval, digest); found {
		t.Error("the warning wrote a removal record for the native post")
	}
}

// TestLemmy10_AccountDeletion: after a Lemmy 1.0 user deletes the account,
// the actor URL answers 410, as application/activity+json, with the body of
// the committed deleted-actor fixture (internal/ap/testdata/lemmy-1.0.0-beta.3/
// actor_tombstone_deleted_person.json, this scenario's capture) once the
// fixture's normalized id is put back to the live actor's. The full answer is
// logged. Scrubbing the bridged actor is TestDeleteActor_ScrubsAndTombstones's.
func TestLemmy10_AccountDeletion(t *testing.T) {
	if !peerRunsScenario(t) {
		return
	}
	h := newHarness(t)
	lemmy := h.lemmy(t)

	username := h.uniqueName(t, "del10")
	user := lemmy.RegisterLemmyUser(t, username)
	actorURL := lemmy.URL() + "/u/" + username
	if status, _, body := fetchActivityJSON(t, h, actorURL); status != http.StatusOK {
		t.Fatalf("GET %s before the deletion: status %d, want 200\n%s", actorURL, status, body)
	}

	user.DeleteAccount(t)

	deadline := time.Now().Add(eventTimeout)
	var status int
	var contentType string
	var body []byte
	for {
		status, contentType, body = fetchActivityJSON(t, h, actorURL)
		if status != http.StatusOK {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("GET %s still answers 200 %s after the account deletion", actorURL, eventTimeout)
		}
		time.Sleep(time.Second)
	}
	t.Logf("deleted-actor capture: GET %s -> status %d, Content-Type %q, body %s", actorURL, status, contentType, body)

	if status != http.StatusGone {
		t.Errorf("GET %s after the deletion: status %d, want %d", actorURL, status, http.StatusGone)
	}
	if mediaType, _, err := mime.ParseMediaType(contentType); err != nil || mediaType != "application/activity+json" {
		t.Errorf("GET %s after the deletion: Content-Type %q, want application/activity+json", actorURL, contentType)
	}
	var got map[string]any
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatalf("GET %s after the deletion: body is not JSON: %v\n%s", actorURL, err, body)
	}
	// The fixture is normalized to https://lemmy10.test/u/alice (its MANIFEST);
	// every other field is kept as captured.
	fixture, err := os.ReadFile(filepath.Join("..", "..", "internal", "ap", "testdata", "lemmy-1.0.0-beta.3", "actor_tombstone_deleted_person.json"))
	if err != nil {
		t.Fatalf("read the deleted-actor fixture: %v", err)
	}
	var want map[string]any
	if err := json.Unmarshal(fixture, &want); err != nil {
		t.Fatalf("decode the deleted-actor fixture: %v", err)
	}
	want["id"] = "http://" + lemmy.Host(t) + "/u/" + username
	if !reflect.DeepEqual(got, want) {
		t.Errorf("GET %s after the deletion: body differs from the committed fixture with the live id\n got: %v\nwant: %v", actorURL, got, want)
	}
}

// fetchActivityJSON GETs url asking for ActivityPub JSON.
func fetchActivityJSON(t *testing.T, h *harness, url string) (status int, contentType string, body []byte) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Accept", "application/activity+json")
	resp, err := h.http.Do(req)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err = io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("GET %s: read body: %v", url, err)
	}
	return resp.StatusCode, resp.Header.Get("Content-Type"), body
}

// lemmy10SignedHeaders is the signed-header list of Lemmy 1.0's
// activitypub_federation 0.7 inbox POSTs, as the lane captured it 2026-11-16
// PST, 2026-11-17 UTC (internal/ap/testdata/lemmy-1.0.0-beta.3/
// capture_inbound_*.jsonl).
const lemmy10SignedHeaders = "(request-target) content-type date digest host"

var signatureHeadersParam = regexp.MustCompile(`headers="([^"]*)"`)

// TestLemmy10_InboundSignatureHeaders: every POST lemmy10 sends Tidepool's
// hosts while a post is bridged signs the same header list, carries a
// SHA-256 Digest of the exact body, and is answered 2xx; one captured
// Announce is the very activity that bridged the post.
func TestLemmy10_InboundSignatureHeaders(t *testing.T) {
	if !peerRunsScenario(t) {
		return
	}
	h := newHarness(t)
	db := openTidepoolDB(t)
	since := time.Now()
	community, _ := setupSubscribedCommunity(t, h, "sig")
	author := h.peer.RegisterUser(t, h.uniqueName(t, "sig_auth"))

	l := h.newListener(t, cursorNow(), colPostV2)
	title := "Signed announce " + h.suffix
	post := author.CreatePost(t, community.ID, title, "signed by activitypub_federation 0.7")
	postEv := l.await("bridged post create", func(e *jsEvent) bool {
		got, _ := fieldOf(e.Commit.Record, "title")
		return e.Commit.Collection == colPostV2 && e.Commit.Operation == opCreate && got == title
	})

	announce := awaitCapturedRequest(t, since, "Announce{Create{Page}} of "+post.APID, func(r capturedRequest) bool {
		activity, ok := r.activity()
		if !ok || r.Method != http.MethodPost || !isTidepoolHost(r) || activity["type"] != "Announce" {
			return false
		}
		page, ok := mapAt(activity, "object", "object")
		return ok && page["id"] == post.APID
	})
	t.Logf("captured inbound POST: %s", announce.line)

	requests := inboxCaptureSince(t, since)
	checked := 0
	for _, r := range requests {
		if r.Method != http.MethodPost || !isTidepoolHost(r) {
			continue
		}
		checked++
		desc := fmt.Sprintf("POST %s%s", r.Host, r.Path)
		if r.Status/100 != 2 {
			t.Errorf("%s: Tidepool answered %d, want 2xx\n%s", desc, r.Status, r.line)
		}
		signature, ok := r.header("Signature")
		if !ok {
			t.Errorf("%s carries no Signature header\n%s", desc, r.line)
			continue
		}
		match := signatureHeadersParam.FindStringSubmatch(signature)
		if match == nil {
			t.Errorf("%s: Signature has no headers= parameter: %s", desc, signature)
		} else if match[1] != lemmy10SignedHeaders {
			t.Errorf("%s: signed headers %q, want %q", desc, match[1], lemmy10SignedHeaders)
		}
		digest, ok := r.header("Digest")
		sum := sha256.Sum256(r.Body)
		if want := "SHA-256=" + base64.StdEncoding.EncodeToString(sum[:]); !ok || digest != want {
			t.Errorf("%s: Digest %q (present %v), want %q", desc, digest, ok, want)
		}
	}
	if checked == 0 {
		t.Fatalf("inbox-capture holds no POST to tidepool or coves-users since %s", since.UTC().Format(time.RFC3339Nano))
	}

	activity, _ := announce.activity()
	announceID, _ := activity["id"].(string)
	var atURI string
	if err := db.QueryRowContext(t.Context(), `SELECT at_uri FROM ap_objects WHERE ap_id = $1`, post.APID).Scan(&atURI); err != nil {
		t.Fatalf("read the mapping of %s: %v", post.APID, err)
	}
	if atURI != postEv.atURI() {
		t.Errorf("the captured Announce's page %s maps to %s, want the bridged post %s", post.APID, atURI, postEv.atURI())
	}
	// The post's record is written while the event is processed; the event is
	// marked processed just after, so the read polls.
	deadline := time.Now().Add(eventTimeout)
	for {
		var processed, failed bool
		if err := db.QueryRowContext(t.Context(),
			`SELECT processed_at IS NOT NULL, failed_at IS NOT NULL FROM inbox_events WHERE activity_id = $1`, announceID).
			Scan(&processed, &failed); err != nil {
			t.Fatalf("read the inbox event of the captured Announce %s: %v", announceID, err)
		}
		if failed {
			t.Fatalf("inbox event %s of the captured Announce failed", announceID)
		}
		if processed {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("inbox event %s of the captured Announce not processed within %s", announceID, eventTimeout)
		}
		time.Sleep(time.Second)
	}
}
