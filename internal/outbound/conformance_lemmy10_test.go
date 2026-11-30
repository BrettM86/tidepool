package outbound

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/consume"
	"tidepool/internal/store"
)

// Lemmy 1.0.0-beta.3 outbound rows (docs/PRD_PEER_INTEROP_TESTS.md §1.4).
// Upstream source: ~/Code/lemmy-1.0 at 1.0.0-beta.3 (dff7956); paths below are
// relative to its crates/apub/ unless they start with crates/.
//
// lemmy10/outbound/lemmy10_application_doc (the apex Application document has
// inbox and outbox) lives in the ingest runner, like piefed_application_doc:
// newPeerWorld's personas service has no ServiceActor, so its apex GET 404s
// (internal/personas/instance.go:35).

// The Lemmy 1.0 community, served from
// testdata/lemmy-1.0.0-beta.3/actor_group.json: inbox /c/tech/inbox and
// endpoints.sharedInbox /inbox.
const (
	l10Host         = "lemmy10.test"
	l10CommunityAPI = "https://lemmy10.test/c/tech"
	l10SharedInbox  = "https://lemmy10.test/inbox"
	l10CommunityDID = "did:plc:l10community000000000000"
	// The Lemmy post the persona votes on and replies to.
	l10RemotePost = "https://lemmy10.test/post/1"

	// The persona every row mints, at the https persona origin.
	l10PersonaActor = "https://coves.test/ap/actor/did:plc:pfpersonaalice00000000000"
	asPublic        = "https://www.w3.org/ns/activitystreams#Public"
)

var lemmy10Target = peerTarget{
	fixtureDir: "lemmy-1.0.0-beta.3", host: l10Host, groupPath: "/c/tech",
	communityAPI: l10CommunityAPI, sharedInbox: l10SharedInbox,
	communityDID: l10CommunityDID, remotePost: l10RemotePost,
	receiveInbox:       lemmy10Receive,
	productionResolver: true,
	productionSigner:   true,
}

// peerStatus is a rejection a receiving fake answers with a given status.
// body, when set, is the exact response body (served as application/json);
// otherwise msg is written as text.
type peerStatus struct {
	status int
	msg    string
	body   string
}

// errPeerConnectionLost ends a POST with no answer at all: the fake aborts the
// connection, which the sender sees as a transport error, the way a timeout
// or a dropped connection reaches it.
var errPeerConnectionLost = errors.New("connection lost before an answer")

func (e peerStatus) Error() string { return e.msg }

// errLemmy10NoRoute marks a POST Lemmy 1.0 never routes to an inbox: its only
// inbox route is POST /inbox behind InboxRequestGuard (routes.rs:66-90); there
// is no /c/{name}/inbox route any more, so actix answers 404.
var errLemmy10NoRoute = peerStatus{status: http.StatusNotFound, msg: "no route"}

// setGroup replaces the Group document the fake peer serves.
func (p *fakePiefed) setGroup(body []byte) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.group = body
}

// serveReceivingInbox answers like Lemmy 1.0's shared_inbox
// (apub/src/http/mod.rs:45-60): receive_activity_with_hook verifies the
// signature, then runs the activity's verify and receive and only then
// answers, so a rejection reaches the sender as the error's status
// (crates/utils/src/error.rs:230-236: NotFound 404, everything else 400).
// The signature half lives in activitypub_federation 0.7.0-beta.14
// (Cargo.toml:154), which is not vendored in the checkout; it is modelled by
// piefedCheckRequest (Digest, Date, and an RSA signature under the key of the
// body's actor), the same rule the 0.19 fakeLemmy applies through ap.Verifier.
func (p *fakePiefed) serveReceivingInbox(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	request := piefedRequest{
		method: r.Method, path: r.URL.Path, host: r.Host,
		header: r.Header.Clone(), body: body,
	}
	if r.URL.Path != "/inbox" || !strings.HasPrefix(r.Header.Get("Content-Type"), "application/") {
		request.verifyErr = errLemmy10NoRoute
		p.record(request)
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	var activity map[string]any
	if request.verifyErr = json.Unmarshal(body, &activity); request.verifyErr == nil {
		actor, _ := activity["actor"].(string)
		request.verifyErr = piefedCheckRequest(r.Context(), p.keys, request, actor)
	}
	if request.verifyErr == nil {
		request.verifyErr = p.receiveInbox(request, activity)
	}
	p.record(request)
	if errors.Is(request.verifyErr, errPeerConnectionLost) {
		panic(http.ErrAbortHandler) // the server drops the connection unanswered
	}
	if request.verifyErr != nil {
		status := http.StatusBadRequest
		var rejection peerStatus
		if errors.As(request.verifyErr, &rejection) {
			status = rejection.status
		}
		if rejection.body != "" {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(status)
			_, _ = io.WriteString(w, rejection.body)
			return
		}
		http.Error(w, request.verifyErr.Error(), status)
		return
	}
	w.WriteHeader(http.StatusOK)
}

// addressees reads an AP addressing field the way deserialize_one_or_many
// does: a string or an array of strings; absent is empty.
func addressees(v any) []string {
	switch typed := v.(type) {
	case string:
		return []string{typed}
	case []any:
		out := make([]string, 0, len(typed))
		for _, item := range typed {
			if s, ok := item.(string); ok {
				out = append(out, s)
			}
		}
		return out
	}
	return nil
}

func addressedTo(m map[string]any, iri string) bool {
	for _, field := range []string{"to", "cc"} {
		for _, a := range addressees(m[field]) {
			if a == iri {
				return true
			}
		}
	}
	return false
}

func iriHostOf(v any) string {
	s, _ := v.(string)
	if rest, ok := strings.CutPrefix(s, "https://"); ok {
		host, _, _ := strings.Cut(rest, "/")
		return host
	}
	return ""
}

// lemmy10Receive is the verify half of Lemmy 1.0's handlers for the
// activities a persona sends into a Public community, written from that source.
// The ban/membership checks (verify_person_in_community) are not modelled.
//
// Create{Page} (activities/src/create_or_update/post.rs:103-110):
//   - CreateOrUpdatePage needs to and cc (protocol/create_or_update/page.rs:
//     21-25, no serde default) and, when audience is present, it must be the
//     community (:33-38);
//   - the activity's to or cc holds Public (verify_visibility,
//     objects/src/utils/functions.rs:259-267, called at post.rs:105);
//   - the actor's host is the Page id's host (post.rs:107);
//   - the Page carries no inReplyTo (objects/src/protocol/page.rs:55-56), its
//     to or cc names the community, the only way a Lemmy-attributed Page
//     finds it (page.rs:219-237, NotFound otherwise), its audience, when
//     present, is the community (page.rs:249-251), its attributedTo host is
//     its id host and its to or cc holds Public (objects/src/objects/post.rs:
//     184-199).
//
// Create{Note} (activities/src/create_or_update/comment.rs:105-121):
//   - the activity's to or cc holds Public (:108); the actor is the Note's
//     attributedTo (:117) on the Note id's host (:111);
//   - the Note has to (objects/src/protocol/note.rs, no serde default),
//     content and inReplyTo, and its parent is a known post (get_parents,
//     NotFound otherwise); its to or cc holds Public and its attributedTo host
//     is its id host (objects/src/objects/comment.rs:149-157).
//
// Like/Dislike (activities/src/voting/vote.rs:54-58): the object is a known
// post or comment (protocol/voting/vote.rs ObjectId<PostOrComment>).
//
// The only post this stateless receive knows is l10RemotePost; lemmy10Instance
// also knows the Pages it accepted.
func lemmy10Receive(_ piefedRequest, activity map[string]any) error {
	return lemmy10ReceiveKnowing(activity, func(iri string) bool { return iri == l10RemotePost })
}

// lemmy10ReceiveKnowing is lemmy10Receive with knownPost deciding which post
// ids a Note may reply to and a vote may target.
func lemmy10ReceiveKnowing(activity map[string]any, knownPost func(string) bool) error {
	actor, _ := activity["actor"].(string)
	object, _ := activity["object"].(map[string]any)
	switch activity["type"] {
	case "Create", "Update":
		if activity["to"] == nil || activity["cc"] == nil {
			return peerStatus{status: http.StatusBadRequest, msg: "missing field to/cc"}
		}
		if !addressedTo(activity, asPublic) {
			return peerStatus{status: http.StatusBadRequest, msg: "ObjectIsNotPublic"}
		}
		if object == nil || iriHostOf(actor) != iriHostOf(object["id"]) {
			return peerStatus{status: http.StatusBadRequest, msg: "DomainsDoNotMatch"}
		}
		if object["attributedTo"] != actor || iriHostOf(object["attributedTo"]) != iriHostOf(object["id"]) {
			return peerStatus{status: http.StatusBadRequest, msg: "DomainsDoNotMatch"}
		}
		if !addressedTo(object, asPublic) {
			return peerStatus{status: http.StatusBadRequest, msg: "ObjectIsNotPublic"}
		}
		switch object["type"] {
		case "Page":
			if object["inReplyTo"] != nil {
				return peerStatus{status: http.StatusBadRequest, msg: "Page carries inReplyTo"}
			}
			if !addressedTo(object, l10CommunityAPI) {
				return peerStatus{status: http.StatusNotFound, msg: "NotFound"}
			}
			for _, m := range []map[string]any{activity, object} {
				if audience, ok := m["audience"]; ok && audience != l10CommunityAPI {
					return peerStatus{status: http.StatusBadRequest, msg: "audience is not the community"}
				}
			}
		case "Note":
			if object["to"] == nil || object["content"] == nil {
				return peerStatus{status: http.StatusBadRequest, msg: "missing field to/content"}
			}
			if parent, _ := object["inReplyTo"].(string); !knownPost(parent) {
				return peerStatus{status: http.StatusNotFound, msg: "NotFound"}
			}
		default:
			return peerStatus{status: http.StatusBadRequest, msg: fmt.Sprintf("unknown object type %v", object["type"])}
		}
	case "Like", "Dislike":
		if subject, _ := activity["object"].(string); !knownPost(subject) {
			return peerStatus{status: http.StatusNotFound, msg: "NotFound"}
		}
	}
	return nil
}

// lemmy10OutboundWire (O1, E). A native persona's Like, Create{Page} and
// Create{Note} into https://lemmy10.test/c/tech, delivered through the real
// enqueuer, the production resolver and signer and the worker to a fake that
// runs Lemmy 1.0's receive-side verification before answering
// (lemmy10Receive). Each captured request is checked against literals:
//   - every request goes to the Group's endpoints.sharedInbox /inbox, the
//     only inbox route Lemmy 1.0 has (routes.rs:66-70);
//   - every request is signed with keyId "<persona>#main-key" and its actor is
//     the persona, so the vote is the Person's and never the bridge Service
//     actor's (vote.rs:54-58 checks the actor is a person in the community);
//   - Create{Page}: activity and Page each address the community and Public
//     (page.rs:219-237, functions.rs:259-267), as Lemmy itself sends them
//     (to = generate_to = [community, Public], functions.rs:208-211,
//     create_or_update/post.rs:60);
//   - Create{Note}: activity and Note each address the community and Public
//     (comment.rs:108, objects comment.rs:157; Lemmy's own send,
//     create_or_update/comment.rs:72);
//   - Like: object is the subject id string.
//
// Each passes Lemmy's checks, is answered 200 after processing and ends
// delivered.
func lemmy10OutboundWire(t *testing.T) {
	w := newPeerWorld(t, lemmy10Target)
	w.mint(t, pfPersonaDID, pfPersonaHandle)

	voteATURI := "at://" + pfPersonaDID + "/social.coves.feed.vote/3lzl10vote01"
	likeID := consume.ActivityID(pfUserOrigin, voteATURI, "create", 0)
	w.recordVote(t, pfPersonaDID, voteATURI, "up", likeID)
	w.enqueue(t, pfPersonaDID, "", voteIntentFor(lemmy10Target, "create", voteATURI, "up", likeID, ""))

	postATURI := pfPostATURI(pfPersonaDID, "3lzl10post01")
	create := postIntentFrom(t, pfUserOrigin, l10CommunityAPI, l10CommunityDID,
		"create", postATURI, "A native post", "Body in **markdown**", 0)
	w.enqueue(t, pfPersonaDID, "", create)

	commentATURI := "at://" + pfPersonaDID + "/social.coves.community.comment/3lzl10cmnt01"
	comment := consume.CommentIntent{
		Op: "create", ATURI: commentATURI,
		ID:            consume.ActivityID(pfUserOrigin, commentATURI, "create", 0),
		CommunityAPID: l10CommunityAPI, CommunityDID: l10CommunityDID, ParentAPID: l10RemotePost,
		Snapshot: commentSnapshotAt(t, commentATURI,
			"at://"+l10CommunityDID+"/social.coves.community.post/3lzlemmy10p1", l10RemotePost,
			l10CommunityAPI, "a native reply"),
	}
	w.enqueue(t, pfPersonaDID, "", comment)

	drainWorker(t, context.Background(), w.worker)

	// Captures are collected without aborting: a Lemmy rejection makes the
	// worker retry (a duplicate) or hold back the rest, and the checks on
	// what Tidepool sent must still run on the first capture of each id.
	byID := map[string]piefedRequest{}
	for _, request := range w.piefed.requests() {
		id, _ := request.activity(t)["id"].(string)
		if _, seen := byID[id]; seen {
			assert.Fail(t, "duplicate delivery", "%s reached Lemmy exactly once", id)
			continue
		}
		byID[id] = request
	}
	assert.Len(t, byID, 3, "the Like, the Page and the Note each reached Lemmy once")

	for _, id := range []string{likeID, create.ID, comment.ID} {
		request, ok := byID[id]
		if !assert.True(t, ok, "Lemmy received %s", id) {
			continue
		}
		assert.Equal(t, "/inbox", request.path, "%s goes to Lemmy's only inbox route", id)
		assert.NoError(t, request.verifyErr, "%s passes Lemmy 1.0's signature and verify checks", id)
		activity := request.activity(t)
		assert.Equal(t, l10PersonaActor, activity["actor"], "%s is sent by the persona", id)
		params, err := piefedSignatureParams(request.header.Get("Signature"))
		require.NoError(t, err)
		assert.Equal(t, "https://coves.test/ap/actor/did:plc:pfpersonaalice00000000000#main-key", params["keyid"],
			"%s is signed with the persona key, not the Service actor's", id)
		assert.Equal(t, store.DeliveryStateDelivered, w.deliveryState(t, id), "%s is delivered", id)
	}

	if request, ok := byID[likeID]; ok {
		like := request.activity(t)
		assert.Equal(t, "Like", like["type"])
		assert.Equal(t, "https://lemmy10.test/post/1", like["object"])
	}

	if request, ok := byID[create.ID]; ok {
		createBody := request.activity(t)
		assert.Equal(t, "Create", createBody["type"])
		page := asMap(t, createBody["object"], "Create.object")
		assert.Equal(t, "Page", page["type"])
		for what, m := range map[string]map[string]any{"Create": createBody, "Page": page} {
			assert.True(t, addressedTo(m, "https://lemmy10.test/c/tech"), "%s to/cc names the community", what)
			assert.True(t, addressedTo(m, "https://www.w3.org/ns/activitystreams#Public"), "%s to/cc holds Public", what)
		}
		// Lemmy 1.0 sends the Page with the community in to
		// (objects/src/objects/post.rs:164, to = generate_to(community)).
		assert.Contains(t, addressees(page["to"]), "https://lemmy10.test/c/tech", "Page to names the community")
		_, hasInReplyTo := page["inReplyTo"]
		assert.False(t, hasInReplyTo, "a Page with inReplyTo is not parsed as a Page (page.rs:55-56)")
	}

	request, ok := byID[comment.ID]
	if !ok {
		return
	}
	noteBody := request.activity(t)
	assert.Equal(t, "Create", noteBody["type"])
	note := asMap(t, noteBody["object"], "Create.object")
	assert.Equal(t, "Note", note["type"])
	assert.Equal(t, "https://lemmy10.test/post/1", note["inReplyTo"])
	assert.Equal(t, l10PersonaActor, note["attributedTo"])
	for what, m := range map[string]map[string]any{"Create": noteBody, "Note": note} {
		assert.True(t, addressedTo(m, "https://lemmy10.test/c/tech"), "%s to/cc names the community", what)
		assert.True(t, addressedTo(m, "https://www.w3.org/ns/activitystreams#Public"), "%s to/cc holds Public", what)
	}
}

// lemmy10OutboundInboxReresolve (O2, E). Lemmy 1.0 dropped per-actor inboxes:
// migration 2025-08-01-000012_no-individual-inboxes (migrations/.../up.sql)
// replaces every community's inbox_url with its shared inbox, a new
// community's inbox is <origin>/inbox (crates/api/api_utils/src/utils.rs:
// 837-840, crates/api/api_crud/src/community/create.rs:112), the Group sends
// inbox = inbox_url and endpoints None (objects/src/objects/community.rs:
// 135-138), and /c/{name}/inbox is no longer routed (routes.rs:66-70), so a
// community upgraded from 0.19 rotates /c/tech/inbox to /inbox.
//
// The production resolver's cache is primed at enqueue with a Group whose
// inbox is /c/tech/inbox and which has no endpoints (actor_group.json without
// endpoints). The served Group is then rotated to the 1.0 shape (inbox
// https://lemmy10.test/inbox, no endpoints). The POST to the cached
// /c/tech/inbox answers 404; the worker re-resolves once bypassing the cache
// (worker.go rotateInbox, inbox_resolver.go ResolveInboxFresh), the retry
// lands at /inbox and the delivery ends delivered.
func lemmy10OutboundInboxReresolve(t *testing.T) {
	w := newPeerWorld(t, lemmy10Target)
	w.mint(t, pfPersonaDID, pfPersonaHandle)

	raw, err := os.ReadFile(filepath.Join("..", "ap", "testdata", "lemmy-1.0.0-beta.3", "actor_group.json"))
	require.NoError(t, err)
	groupWith := func(edit func(group map[string]any)) []byte {
		var group map[string]any
		require.NoError(t, json.Unmarshal(raw, &group))
		edit(group)
		body, err := json.Marshal(group)
		require.NoError(t, err)
		return body
	}
	w.piefed.setGroup(groupWith(func(group map[string]any) {
		require.Equal(t, "https://lemmy10.test/c/tech/inbox", group["inbox"])
		delete(group, "endpoints")
	}))

	voteATURI := "at://" + pfPersonaDID + "/social.coves.feed.vote/3lzl10rot001"
	likeID := consume.ActivityID(pfUserOrigin, voteATURI, "create", 0)
	w.recordVote(t, pfPersonaDID, voteATURI, "up", likeID)
	w.enqueue(t, pfPersonaDID, "", voteIntentFor(lemmy10Target, "create", voteATURI, "up", likeID, ""))

	w.piefed.setGroup(groupWith(func(group map[string]any) {
		group["inbox"] = "https://lemmy10.test/inbox"
		delete(group, "endpoints")
	}))

	drainWorker(t, context.Background(), w.worker)

	requests := w.piefed.requests()
	require.Len(t, requests, 2, "one POST to the cached inbox, one to the re-read inbox")
	assert.Equal(t, "/c/tech/inbox", requests[0].path, "the first POST goes to the cached inbox")
	assert.ErrorIs(t, requests[0].verifyErr, errLemmy10NoRoute, "Lemmy 1.0 answers 404: no /c/{name}/inbox route")
	assert.Equal(t, "/inbox", requests[1].path, "the retry goes to the Group's newly read inbox")
	assert.NoError(t, requests[1].verifyErr, "the retry passes Lemmy 1.0's checks")
	assert.Equal(t, likeID, requests[1].activity(t)["id"])

	groupGETs := 0
	for _, fetch := range w.piefed.fetches() {
		if fetch.path == "/c/tech" {
			groupGETs++
		}
	}
	assert.Equal(t, 2, groupGETs, "the Group is read at enqueue and once more on the 404")

	// The delivery row keeps the inbox it was enqueued for.
	delivery, err := store.NewOutboundDeliveries(w.conn).Get(context.Background(), likeID, "https://lemmy10.test/c/tech/inbox")
	require.NoError(t, err)
	require.NotNil(t, delivery)
	assert.Equal(t, store.DeliveryStateDelivered, delivery.State)
	vote, err := store.NewOutboundVotes(w.conn).GetByATURI(context.Background(), voteATURI)
	require.NoError(t, err)
	assert.Equal(t, store.DeliveredStateDelivered, vote.DeliveredState, "the vote ledger reads delivered")
}

// lemmy10Step scripts how a lemmy10Instance answers one POST.
type lemmy10Step int

const (
	// lemmy10Answer verifies, records, processes and answers (the default).
	lemmy10Answer lemmy10Step = iota
	// lemmy10LostBeforeHook loses the connection before Lemmy reads the
	// activity: nothing is recorded.
	lemmy10LostBeforeHook
	// lemmy10AnswerLost records and processes the activity, then loses the
	// connection before the answer: a timeout from the sender's side.
	lemmy10AnswerLost
	// lemmy10RefuseInReceive records the id, then the activity's handler
	// refuses it with lemmy10BannedBody.
	lemmy10RefuseInReceive
	// lemmy10RefuseVoteInReceive records the id, then Vote::receive refuses
	// the vote under the community's vote settings (activities/src/voting/
	// vote.rs:72, check_vote_settings in crates/api/api_utils/src/utils.rs:
	// 342-392, which first removes any previous vote of that person on the
	// item) with err_vote_not_allowed.json.
	lemmy10RefuseVoteInReceive
)

// lemmy10BannedBody is the 400 a Lemmy 1.0 handler answers a banned person's
// activity with: LemmyErrorType::PersonIsBannedFromCommunity (lemmy-1.0
// crates/utils/src/error.rs:67) through From<LemmyErrorType> (:245-250),
// serialized flattened beside its Display cause (:176-206).
const lemmy10BannedBody = `{"error":"person_is_banned_from_community","cause":"PersonIsBannedFromCommunity"}`

// lemmy10Instance is the receive side of one Lemmy 1.0 instance, with the
// state its dedupe keeps. ReceiveActivityHook::hook records every activity id
// in received_activity after the signature check and BEFORE the handler runs
// (crates/apub/apub/src/http/mod.rs:64-96), and ReceivedActivity::create
// answers an id already recorded with LemmyErrorType::CouldntCreate
// (crates/db_schema/src/impls/activity.rs:45-61), the 400 body in
// err_dedupe_couldnt_create.json. Pages it accepted become posts a comment may
// reply to. steps scripts POSTs by number, from 1; past the end, each POST is
// lemmy10Answer.
type lemmy10Instance struct {
	dedupeBody         string
	voteNotAllowedBody string
	steps              []lemmy10Step

	mu       sync.Mutex
	posts    int
	received map[string]bool
	known    map[string]bool
}

func newLemmy10Instance(t *testing.T, steps ...lemmy10Step) *lemmy10Instance {
	t.Helper()
	body, err := os.ReadFile(filepath.Join("..", "ap", "testdata", "lemmy-1.0.0-beta.3", "err_dedupe_couldnt_create.json"))
	require.NoError(t, err)
	voteNotAllowed, err := os.ReadFile(filepath.Join("..", "ap", "testdata", "lemmy-1.0.0-beta.3", "err_vote_not_allowed.json"))
	require.NoError(t, err)
	return &lemmy10Instance{
		dedupeBody: string(body), voteNotAllowedBody: string(voteNotAllowed), steps: steps,
		received: map[string]bool{}, known: map[string]bool{l10RemotePost: true},
	}
}

// target is lemmy10Target served by this instance's receive.
func (l *lemmy10Instance) target() peerTarget {
	target := lemmy10Target
	target.receiveInbox = l.receive
	return target
}

func (l *lemmy10Instance) receive(_ piefedRequest, activity map[string]any) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.posts++
	step := lemmy10Answer
	if l.posts <= len(l.steps) {
		step = l.steps[l.posts-1]
	}
	if step == lemmy10LostBeforeHook {
		return errPeerConnectionLost
	}
	id, _ := activity["id"].(string)
	if l.received[id] {
		return peerStatus{status: http.StatusBadRequest, msg: "CouldntCreate", body: l.dedupeBody}
	}
	l.received[id] = true
	if step == lemmy10RefuseInReceive {
		return peerStatus{status: http.StatusBadRequest, msg: "PersonIsBannedFromCommunity", body: lemmy10BannedBody}
	}
	if step == lemmy10RefuseVoteInReceive {
		return peerStatus{status: http.StatusBadRequest, msg: "VoteNotAllowed", body: l.voteNotAllowedBody}
	}
	if err := lemmy10ReceiveKnowing(activity, func(iri string) bool { return l.known[iri] }); err != nil {
		return err
	}
	if object, ok := activity["object"].(map[string]any); ok && activity["type"] == "Create" && object["type"] == "Page" {
		pageID, _ := object["id"].(string)
		l.known[pageID] = true
	}
	if step == lemmy10AnswerLost {
		return errPeerConnectionLost
	}
	return nil
}

// deliveryTo reads the delivery of activityID to the peer's shared inbox.
func (w *piefedWorld) deliveryTo(t *testing.T, activityID string) *store.OutboundDelivery {
	t.Helper()
	delivery, err := store.NewOutboundDeliveries(w.conn).Get(context.Background(), activityID, w.target.sharedInbox)
	require.NoError(t, err)
	require.NotNil(t, delivery)
	return delivery
}

// lemmy10OutboundDuplicate (B3, G2). A native persona's Create{Page} is a
// stored, unaccepted bridge object, and the persona's comment replying to it
// is queued behind it. Lemmy 1.0 records and processes the Create{Page}, and
// the answer is lost (the sender sees a transport error). The retry carries the
// same activity id, so Lemmy's hook answers 400
// {"error":"couldnt_create","cause":"CouldntCreate"}: the delivery ends
// delivered with that body kept, the Page is stamped accepted, and the comment
// is released and accepted by Lemmy as a reply to the Page it holds.
func lemmy10OutboundDuplicate(t *testing.T) {
	lemmy := newLemmy10Instance(t, lemmy10AnswerLost)
	w := newPeerWorld(t, lemmy.target())
	w.mint(t, pfPersonaDID, pfPersonaHandle)
	ctx := context.Background()

	postATURI := pfPostATURI(pfPersonaDID, "3lzl10dup001")
	pageID := pfUserOrigin + "/ap/object/" + strings.TrimPrefix(postATURI, "at://")
	// The consumer stores the bridge object before it enqueues the Create.
	_, err := store.NewOutboundObjects(w.conn).Upsert(ctx, store.OutboundObject{
		ATURI: postATURI, APObjectID: pageID,
		CommunityDID: l10CommunityDID, CommunityAPID: l10CommunityAPI,
		TranslatedSnapshot: []byte(`{"type":"Page"}`),
	})
	require.NoError(t, err)
	create := postIntentFrom(t, pfUserOrigin, l10CommunityAPI, l10CommunityDID,
		"create", postATURI, "A native post", "Body", 0)
	w.enqueue(t, pfPersonaDID, "", create)

	commentATURI := "at://" + pfPersonaDID + "/social.coves.community.comment/3lzl10dupc01"
	comment := consume.CommentIntent{
		Op: "create", ATURI: commentATURI,
		ID:            consume.ActivityID(pfUserOrigin, commentATURI, "create", 0),
		CommunityAPID: l10CommunityAPI, CommunityDID: l10CommunityDID, ParentAPID: pageID,
		Snapshot: commentSnapshotAt(t, commentATURI, postATURI, pageID, l10CommunityAPI, "a reply to the native post"),
	}
	w.enqueue(t, pfPersonaDID, postATURI, comment)

	deliverDue(t, w.conn, w.worker) // the Create{Page}: processed, answer lost
	require.Equal(t, store.DeliveryStatePending, w.deliveryState(t, create.ID))
	deliverDue(t, w.conn, w.worker) // its retry meets the dedupe
	deliverDue(t, w.conn, w.worker) // the comment

	requests := w.piefed.requests()
	ids := make([]any, 0, len(requests))
	for _, request := range requests {
		ids = append(ids, request.activity(t)["id"])
	}
	assert.Equal(t, []any{create.ID, create.ID, comment.ID}, ids,
		"the Page, its retry, then the comment")

	page := w.deliveryTo(t, create.ID)
	assert.Equal(t, store.DeliveryStateDelivered, page.State,
		"the dedupe after a lost answer is Lemmy holding the Page: delivered")
	assert.Equal(t, "duplicate", page.LastErrorClass)
	assert.Equal(t, `{"error":"couldnt_create","cause":"CouldntCreate"}`, page.ResponseExcerpt)
	if assert.NotNil(t, page.LastStatusCode) {
		assert.Equal(t, http.StatusBadRequest, *page.LastStatusCode)
	}
	parent, err := store.NewOutboundObjects(w.conn).GetByATURI(ctx, postATURI)
	require.NoError(t, err)
	assert.True(t, parent.IsAccepted(), "the Page is stamped accepted, opening the causal gate")

	assert.Equal(t, store.DeliveryStateDelivered, w.deliveryState(t, comment.ID),
		"the comment is released behind its parent and delivered")
	if len(requests) == 3 {
		assert.NoError(t, requests[2].verifyErr, "Lemmy accepts the comment as a reply to the Page it holds")
		note := asMap(t, requests[2].activity(t)["object"], "Create.object")
		assert.Equal(t, pageID, note["inReplyTo"])
	}
}

// lemmy10OutboundRetryAfter4xx (B5, G2). A refused delivery is not
// redelivered into a success. Lemmy 1.0 records the Like's id and its handler
// refuses it (400 person_is_banned_from_community); the retry's connection is
// lost before Lemmy reads it; the next retry meets the dedupe body. The id was
// recorded by the refused POST, so the dedupe proves nothing was accepted:
// the delivery is poisoned (terminal: the answer repeats forever) as a 4xx,
// with budget left, and the vote ledger never reads delivered.
func lemmy10OutboundRetryAfter4xx(t *testing.T) {
	lemmy := newLemmy10Instance(t, lemmy10RefuseInReceive, lemmy10LostBeforeHook)
	w := newPeerWorld(t, lemmy.target())
	w.mint(t, pfPersonaDID, pfPersonaHandle)

	voteATURI := "at://" + pfPersonaDID + "/social.coves.feed.vote/3lzl10ban001"
	likeID := consume.ActivityID(pfUserOrigin, voteATURI, "create", 0)
	w.recordVote(t, pfPersonaDID, voteATURI, "up", likeID)
	w.enqueue(t, pfPersonaDID, "", voteIntentFor(lemmy10Target, "create", voteATURI, "up", likeID, ""))

	deliverDue(t, w.conn, w.worker) // refused in receive, after the hook recorded the id
	refused := w.deliveryTo(t, likeID)
	require.Equal(t, store.DeliveryStatePending, refused.State, "an ordinary 4xx is retried on budget")
	require.Equal(t, lemmy10BannedBody, refused.ResponseExcerpt)
	deliverDue(t, w.conn, w.worker) // connection lost before the hook
	deliverDue(t, w.conn, w.worker) // the dedupe

	require.Equal(t, 3, len(w.piefed.requests()), "three POSTs")
	delivery := w.deliveryTo(t, likeID)
	assert.Equal(t, store.DeliveryStatePoisoned, delivery.State,
		"a dedupe after a refusal is terminal, never delivered and never retried")
	assert.Equal(t, "4xx", delivery.LastErrorClass)
	assert.Equal(t, `{"error":"couldnt_create","cause":"CouldntCreate"}`, delivery.ResponseExcerpt)
	if assert.NotNil(t, delivery.LastStatusCode) {
		assert.Equal(t, http.StatusBadRequest, *delivery.LastStatusCode)
	}
	assert.Equal(t, 3, delivery.Attempts, "poisoned at 3 of %d attempts, not by the cap", DefaultMaxDeliveryAttempts)
	assert.False(t, claimableAfterRewind(t, w.conn, w.worker), "nothing is claimable after the poison")
	assert.Equal(t, 3, len(w.piefed.requests()), "no fourth POST")

	vote, err := store.NewOutboundVotes(w.conn).GetByATURI(context.Background(), voteATURI)
	require.NoError(t, err)
	assert.Equal(t, store.DeliveredStatePending, vote.DeliveredState, "the refused vote never reads delivered")
}

// lemmy10OutboundVoteNotAllowed (G3). A Lemmy 1.0 community whose vote
// settings refuse the persona's vote answers the Like 400
// {"error":"vote_not_allowed","cause":"VoteNotAllowed"} from Vote::receive,
// after the hook recorded the id (activities/src/voting/vote.rs:72), and
// check_vote_settings has removed any earlier vote of that person on the post
// (crates/api/api_utils/src/utils.rs:342-392). The answer repeats forever, so
// the delivery is terminal on the first POST with the body kept for the
// operator, and the vote ledger reads refused: Lemmy holds no vote of ours
// there. An operator's redrive re-POSTs the same id, which meets the 1.0
// dedupe; the recorded refusal outranks it, so it is poisoned again, never
// delivered, keeping the vote_not_allowed class and body, and the vote stays
// refused.
func lemmy10OutboundVoteNotAllowed(t *testing.T) {
	lemmy := newLemmy10Instance(t, lemmy10RefuseVoteInReceive)
	w := newPeerWorld(t, lemmy.target())
	w.mint(t, pfPersonaDID, pfPersonaHandle)
	ctx := context.Background()

	voteATURI := "at://" + pfPersonaDID + "/social.coves.feed.vote/3lzl10vna001"
	likeID := consume.ActivityID(pfUserOrigin, voteATURI, "create", 0)
	w.recordVote(t, pfPersonaDID, voteATURI, "up", likeID)
	w.enqueue(t, pfPersonaDID, "", voteIntentFor(lemmy10Target, "create", voteATURI, "up", likeID, ""))

	deliverDue(t, w.conn, w.worker) // refused by the community's vote settings

	delivery := w.deliveryTo(t, likeID)
	require.Equal(t, store.DeliveryStatePoisoned, delivery.State,
		"vote_not_allowed is terminal on the first answer")
	assert.Equal(t, "vote_not_allowed", delivery.LastErrorClass)
	assert.Equal(t, `{"error":"vote_not_allowed","cause":"VoteNotAllowed"}`, delivery.ResponseExcerpt)
	if assert.NotNil(t, delivery.LastStatusCode) {
		assert.Equal(t, http.StatusBadRequest, *delivery.LastStatusCode)
	}
	assert.Equal(t, 1, delivery.Attempts, "poisoned on the first attempt, not by the cap")
	assert.False(t, claimableAfterRewind(t, w.conn, w.worker), "nothing is claimable after the poison")
	assert.Equal(t, 1, len(w.piefed.requests()), "one POST, no retry")

	votes := store.NewOutboundVotes(w.conn)
	vote, err := votes.GetByATURI(ctx, voteATURI)
	require.NoError(t, err)
	assert.Equal(t, store.DeliveredState("refused"), vote.DeliveredState,
		"Lemmy holds no vote of ours on the post: the ledger reads refused")

	redriven, _, err := store.NewOutboundDeliveries(w.conn).RedrivePoisoned(ctx, likeID, "")
	require.NoError(t, err)
	require.Equal(t, int64(1), redriven)
	deliverDue(t, w.conn, w.worker) // the re-POST meets the dedupe

	require.Equal(t, 2, len(w.piefed.requests()), "the redrive re-POSTs once")
	delivery = w.deliveryTo(t, likeID)
	assert.Equal(t, store.DeliveryStatePoisoned, delivery.State,
		"a dedupe after the recorded refusal is terminal, never delivered")
	assert.Equal(t, "vote_not_allowed", delivery.LastErrorClass)
	assert.Equal(t, `{"error":"vote_not_allowed","cause":"VoteNotAllowed"}`, delivery.ResponseExcerpt)
	vote, err = votes.GetByATURI(ctx, voteATURI)
	require.NoError(t, err)
	assert.Equal(t, store.DeliveredState("refused"), vote.DeliveredState, "the vote stays refused")
}
