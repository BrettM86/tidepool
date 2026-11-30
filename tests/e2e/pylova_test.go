//go:build e2e

package e2e

// PyLova-only scenarios (PRD §3.6 PyLova-specific: mod_restore_web_form,
// vote_8char_persona, persona_handle_on_peer, delete_community). Each pins
// PyLova behaviour no other pinned peer has and has na cells on lemmy019,
// lemmy10 and piefed citing the PyLova rule. PyLova runs in debug mode
// (FLASK_DEBUG=1), like the piefed lane, so it processes an inbox request
// before it answers it, and a delivery Tidepool records as delivered has
// already had its full effect on PyLova.

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"slices"
	"testing"
	"time"

	"tidepool/internal/store"
)

// inboxLayer is one level of an inbound activity as Tidepool stored it in
// inbox_events: its type and whether it carries a summary key.
type inboxLayer struct {
	Type       string
	HasSummary bool
}

// lastInboxEventID is the id of the newest inbox_events row, the lower bound
// of a later awaitInboxActivityOn.
func lastInboxEventID(t *testing.T, db *sql.DB) int64 {
	t.Helper()
	var id int64
	if err := db.QueryRowContext(t.Context(), `SELECT COALESCE(MAX(id), 0) FROM inbox_events`).Scan(&id); err != nil {
		t.Fatalf("read the newest inbox event: %v", err)
	}
	return id
}

// inboxActivityLayers walks an activity's nested objects, outermost first,
// down to the innermost object id.
func inboxActivityLayers(activity map[string]any) (layers []inboxLayer, innermostID string) {
	for current := activity; current != nil; {
		kind, _ := current["type"].(string)
		_, hasSummary := current["summary"]
		layers = append(layers, inboxLayer{Type: kind, HasSummary: hasSummary})
		switch object := current["object"].(type) {
		case map[string]any:
			current = object
		case string:
			return layers, object
		default:
			return layers, ""
		}
	}
	return layers, ""
}

// awaitInboxActivityOn polls Tidepool's inbox_events for the first event
// received after afterID whose innermost object is objectID and returns its
// activity id and its layers, outermost first. On timeout it fails listing
// every event received after afterID.
func awaitInboxActivityOn(t *testing.T, db *sql.DB, objectID string, afterID int64) (activityID string, layers []inboxLayer) {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	var seen []string
	for {
		rows, err := db.QueryContext(t.Context(), `
			SELECT activity_id, COALESCE(convert_from(payload, 'UTF8'), '') FROM inbox_events
			WHERE id > $1 ORDER BY id`, afterID)
		if err != nil {
			t.Fatalf("query inbox_events after %d: %v", afterID, err)
		}
		seen = seen[:0]
		for rows.Next() {
			var id, payload string
			if err := rows.Scan(&id, &payload); err != nil {
				_ = rows.Close()
				t.Fatalf("scan inbox_events: %v", err)
			}
			seen = append(seen, id+": "+truncate([]byte(payload), 400))
			var activity map[string]any
			if err := json.Unmarshal([]byte(payload), &activity); err != nil {
				continue
			}
			if got, innermost := inboxActivityLayers(activity); innermost == objectID {
				_ = rows.Close()
				return id, got
			}
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("iterate inbox_events: %v", err)
		}
		_ = rows.Close()
		if time.Now().After(deadline) {
			t.Fatalf("no inbox event on %s reached Tidepool within %s; events received since: %q", objectID, eventTimeout, seen)
		}
		time.Sleep(time.Second)
	}
}

// awaitInboxEventProcessed polls the inbox_events row of activityID until
// Tidepool has processed it; a failed (poisoned) event fails the test.
func awaitInboxEventProcessed(t *testing.T, db *sql.DB, activityID string) {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	for {
		var processed, failed bool
		var lastError sql.NullString
		if err := db.QueryRowContext(t.Context(),
			`SELECT processed_at IS NOT NULL, failed_at IS NOT NULL, error FROM inbox_events WHERE activity_id = $1`, activityID).
			Scan(&processed, &failed, &lastError); err != nil {
			t.Fatalf("read the inbox event %s: %v", activityID, err)
		}
		if failed {
			t.Fatalf("inbox event %s failed: %s", activityID, lastError.String)
		}
		if processed {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("inbox event %s not processed within %s (last error %q)", activityID, eventTimeout, lastError.String)
		}
		time.Sleep(time.Second)
	}
}

// outboundVoteActor is the actor id of the activity Tidepool sent for the
// native vote voteURI: the voter's persona as the peer knows it.
func outboundVoteActor(t *testing.T, db *sql.DB, voteURI string) string {
	t.Helper()
	var actor string
	if err := db.QueryRowContext(t.Context(), `
		SELECT a.payload->>'actor'
		FROM outbound_votes v
		JOIN outbound_activities a ON a.activity_id = v.current_activity_id
		WHERE v.vote_at_uri = $1`, voteURI).Scan(&actor); err != nil {
		t.Fatalf("read the outbound activity actor of %s: %v", voteURI, err)
	}
	if actor == "" {
		t.Fatalf("the outbound activity of %s names no actor", voteURI)
	}
	return actor
}

// awaitPylovaPostVote polls PyLova's PostVote row of the persona profileID on
// postID until it exists. A row that never appears fails the test; it is
// never read as effect 0.
func awaitPylovaPostVote(t *testing.T, pylova *piefedClient, postID int, profileID string) piefedPostVote {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	for {
		vote, found := pylova.PostVote(t, postID, profileID)
		if found {
			return vote
		}
		if time.Now().After(deadline) {
			t.Fatalf("PyLova stored no PostVote of %s on post %d within %s", profileID, postID, eventTimeout)
		}
		time.Sleep(time.Second)
	}
}

// TestPylova_ModRestoreWebForm (mod_restore_web_form): a PyLova community
// moderator removes a bridged PyLova post through the web form path and then
// restores it the same way. The web form sends an empty reason, so the Delete
// carries no summary (pylova app/post/routes.py:1160-1186,
// app/shared/tasks/deletes.py:157-158) and the restore's Undo{Delete} has none
// either (pylova app/post/routes.py:1192-1203, deletes.py:160-172). Tidepool's stored inbound
// activities show both summary-less shapes, so the reasonful path is not the
// one exercised. The summary-less moderator Delete records a removal and
// withdraws the acceptance while the author's post stays; the summary-less
// Undo lifts the removal and re-pins an acceptance on the post's current
// version (gap pylova-mod-restore-without-summary-leaves-removal, G8, fixed).
func TestPylova_ModRestoreWebForm(t *testing.T) {
	if !peerRunsScenario(t) {
		return
	}
	h := newHarness(t)
	db := openTidepoolDB(t)
	// The lane admin creates the community, so it is the moderator.
	community, sub := setupSubscribedCommunity(t, h, "mrw")
	author := h.piefed(t).RegisterPiefedUser(t, h.uniqueName(t, "mrw_auth"))

	l := h.newListener(t, cursorNow(), colPostV2, colAcceptance)
	title := "web form moderated " + h.suffix
	post := author.CreatePost(t, community.ID, title, "removed and restored through the web form")
	postEv := awaitBridgedPost(l, title)
	postURI := postEv.atURI()
	digest := subjectRKey(postURI)
	h.awaitRecordPresent(t, sub.DID, colAcceptance, digest, "acceptance before the removal")

	beforeRemoval := lastInboxEventID(t, db)
	h.piefed(t).ModRemovePostWebForm(t, post.ID)

	removalID, removalLayers := awaitInboxActivityOn(t, db, post.APID, beforeRemoval)
	if want := []inboxLayer{{Type: "Announce"}, {Type: "Delete"}}; !slices.Equal(removalLayers, want) {
		t.Errorf("the web form removal reached Tidepool as %+v, want %+v (an announced Delete with no summary)", removalLayers, want)
	}
	awaitInboxEventProcessed(t, db, removalID)
	removal := h.awaitRecordPresent(t, sub.DID, colRemoval, digest, "removal after the web form removal")
	if got, _ := removal.Value["code"].(string); got != "moderator-discretion" {
		t.Errorf("removal code = %q, want %q", got, "moderator-discretion")
	}
	if got, _ := removal.Value["reason"].(string); got != "" {
		t.Errorf("removal reason = %q, want none (the web form sends no reason)", got)
	}
	h.awaitRecordGone(t, sub.DID, colAcceptance, digest, "acceptance after the web form removal")
	if _, found := h.bridgeGetRecord(t, postEv.Did, colPostV2, postEv.Commit.RKey); !found {
		t.Error("the author's postv2 is gone after a community removal; want it kept in the author's repo")
	}

	beforeRestore := lastInboxEventID(t, db)
	h.piefed(t).ModRestorePostWebForm(t, post.ID)

	restoreID, restoreLayers := awaitInboxActivityOn(t, db, post.APID, beforeRestore)
	if want := []inboxLayer{{Type: "Announce"}, {Type: "Undo"}, {Type: "Delete"}}; !slices.Equal(restoreLayers, want) {
		t.Errorf("the web form restore reached Tidepool as %+v, want %+v (an announced Undo{Delete} with no summary)", restoreLayers, want)
	}
	awaitInboxEventProcessed(t, db, restoreID)
	h.awaitRecordGone(t, sub.DID, colRemoval, digest, "removal after the web form restore")
	restored := h.awaitRecordPresent(t, sub.DID, colAcceptance, digest, "acceptance after the web form restore")
	current, found := h.bridgeGetRecord(t, postEv.Did, colPostV2, postEv.Commit.RKey)
	if !found {
		t.Fatal("the author's postv2 vanished across the restore")
	}
	if got := stringAt(t, restored.Value, "subject", "uri"); got != postURI {
		t.Errorf("restored acceptance subject.uri = %q, want %q", got, postURI)
	}
	if got := stringAt(t, restored.Value, "subject", "cid"); got != current.CID {
		t.Errorf("restored acceptance pins cid %q, want the post's current cid %q", got, current.CID)
	}
}

// TestPylova_Vote8CharPersona (vote_8char_persona): PyLova gives no effect to
// the vote of a remote account whose user_name is exactly 8 characters and
// that has never posted or replied (cannot_vote, pylova app/models.py:1248-1252,
// checked in Post.vote at :2606). A native persona whose handle is
// <8 chars>.coves-users.test (local part exactly the label) and that never
// posts upvotes a bridged PyLova post: PyLova logs the Like as success, stores
// the persona's user_name as the label and its PostVote with effect 0, and
// leaves post.score at 1 (the author's own vote, pylova
// app/shared/post.py:206-208), while the API's counts.score, up_votes -
// down_votes (pylova app/api/alpha/views.py:107), reads 2. Tidepool records
// the outbound vote and its delivery delivered. P pin, gap
// pylova-outbound-votes-8char-personas-unscored. Control: a persona with a
// longer local part then upvotes the same post, and PyLova stores its PostVote
// with effect 1 and post.score 2 (SPICY_UNDER_10 defaults to 1.0, pylova
// config.py:67).
func TestPylova_Vote8CharPersona(t *testing.T) {
	if !peerRunsScenario(t) {
		return
	}
	h := newHarness(t)
	db := openTidepoolDB(t)
	community, _ := setupSubscribedCommunity(t, h, "v8c")
	author := h.piefed(t).RegisterPiefedUser(t, h.uniqueName(t, "v8c_auth"))

	l := h.newListener(t, cursorNow(), colPostV2)
	title := "eight-character voter " + h.suffix
	post := author.CreatePost(t, community.ID, title, "upvoted by an 8-character persona")
	postEv := awaitBridgedPost(l, title)

	if got := h.piefed(t).PostRankingScore(t, post.ID); got != 1 {
		t.Fatalf("PyLova post %d score before any remote vote = %d, want 1 (the author's own vote)", post.ID, got)
	}

	// The one persona in the suite whose local part is exactly 8 characters:
	// "v" and 7 hex digits of the clock, unique per run.
	label := fmt.Sprintf("v%07x", time.Now().UnixNano()&0xfffffff)
	if len(label) != 8 {
		t.Fatalf("8-character persona label %q has %d characters", label, len(label))
	}
	shortVoter, _ := newNativeSpaceAccount(t, h, label)
	if want := label + ".coves-users.test"; shortVoter.handle != want {
		t.Fatalf("8-character persona handle = %q, want %q", shortVoter.handle, want)
	}

	shortVoteURI := writeNativeVote(t, shortVoter, postEv, "up")
	shortVote := awaitOutboundVoteDecided(t, db, shortVoteURI)
	if shortVote.deliveredState != "delivered" {
		t.Errorf("outbound_votes.delivered_state of the 8-character persona's vote %s = %q, want %q", shortVoteURI, shortVote.deliveredState, "delivered")
	}
	for _, delivery := range shortVote.deliveries {
		if delivery != "delivered/" {
			t.Errorf("delivery of %s = %q, want %q", shortVoteURI, delivery, "delivered/")
		}
	}
	shortActor := outboundVoteActor(t, db, shortVoteURI)
	if got := h.piefed(t).RemoteUserIdentity(t, shortActor).UserName; got != label {
		t.Errorf("PyLova's user_name of the 8-character persona %s = %q, want %q", shortActor, got, label)
	}
	requireActivityLogged(t, h.piefed(t), outboundVoteActivityID(t, db, shortVoteURI), "the 8-character persona's upvote",
		piefedActivityLogEntry{Type: "Like", Result: "success"})
	if got := awaitPylovaPostVote(t, h.piefed(t), post.ID, shortActor); got.Effect != 0 {
		t.Errorf("PyLova's PostVote effect of the 8-character persona %s = %v, want 0", shortActor, got.Effect)
	}
	if got := h.piefed(t).PostRankingScore(t, post.ID); got != 1 {
		t.Errorf("PyLova post %d score after the 8-character persona's upvote = %d, want 1 (unchanged)", post.ID, got)
	}
	if got, err := h.piefed(t).PostScore(post.ID); err != nil || got != 2 {
		t.Errorf("PyLova post %d counts.score after the 8-character persona's upvote = %d (err %v), want 2 (up_votes counts it)", post.ID, got, err)
	}

	controlVoter, _ := newNativeAccount(t, h, "v8ctl")
	controlVoteURI := writeNativeVote(t, controlVoter, postEv, "up")
	controlVote := awaitOutboundVoteDecided(t, db, controlVoteURI)
	if controlVote.deliveredState != "delivered" {
		t.Fatalf("outbound_votes.delivered_state of the control vote %s = %q, want %q", controlVoteURI, controlVote.deliveredState, "delivered")
	}
	controlActor := outboundVoteActor(t, db, controlVoteURI)
	if got := awaitPylovaPostVote(t, h.piefed(t), post.ID, controlActor); got.Effect != 1 {
		t.Errorf("PyLova's PostVote effect of the control persona %s = %v, want 1", controlActor, got.Effect)
	}
	if got := h.piefed(t).PostRankingScore(t, post.ID); got != 2 {
		t.Errorf("PyLova post %d score after the control persona's upvote = %d, want 2", post.ID, got)
	}
}

// TestPylova_PersonaHandleOnPeer (persona_handle_on_peer): PyLova names a
// remote account by its actor id's last path segment at the actor's host
// (ap_id f"{address}@{server}", pylova app/activitypub/util.py:1063-1072,
// :560-572), not by its preferredUsername. A native persona's actor id ends in
// its DID, so after the persona's first post reaches PyLova, PyLova stores its
// ap_id as did:plc:...@coves-users.test while its user_name is the persona's
// local part, the full .pds.test handle for a handle outside the native space.
// P pin, gap pylova-persona-shown-as-did-handle.
func TestPylova_PersonaHandleOnPeer(t *testing.T) {
	if !peerRunsScenario(t) {
		return
	}
	h := newHarness(t)
	db := openTidepoolDB(t)
	community, sub := setupSubscribedCommunity(t, h, "phd")
	pds, _ := newNativeAccount(t, h, "phd")

	title := "persona handle " + h.suffix
	body := "a native persona's first post " + h.suffix
	postURI, _ := writeNativePost(t, pds, sub.DID, title, body)
	if got := h.awaitLemmyPostBody(t, community.ID, title, sub.DID, postURI); got != body {
		t.Fatalf("PyLova stored the persona's post body %q, want %q", got, body)
	}
	delivery := h.awaitPostCreateDelivery(t, db, sub.DID, postURI)
	if delivery.state != string(store.DeliveryStateDelivered) {
		t.Fatalf("delivery of %s = %s, want delivered", postURI, delivery.state)
	}

	identity := h.piefed(t).RemoteUserIdentity(t, delivery.actorID)
	if want := pds.did + "@coves-users.test"; identity.APID != want {
		t.Errorf("PyLova's ap_id of the persona %s = %q, want %q (P pin, gap pylova-persona-shown-as-did-handle)", delivery.actorID, identity.APID, want)
	}
	if identity.UserName != pds.handle {
		t.Errorf("PyLova's user_name of the persona %s = %q, want its local part %q", delivery.actorID, identity.UserName, pds.handle)
	}
}

// TestPylova_DeleteCommunity (delete_community): PyLova's admin deletes a local
// community that Tidepool follows, through POST /api/alpha/community/delete
// (pylova app/api/alpha/routes.py:301, app/shared/community.py:438), which
// marks the community banned, keeps its posts, and federates
// Announce{Delete{group}} with no summary to the instances following it
// (pylova app/shared/tasks/deletes.py:88-99, :144-192). Tidepool authorizes a
// community's Delete of its own group (internal/ingest/consent.go:996-998) and
// then refuses it as a content delete of a community profile
// (internal/materialize/updates.go:104-107), logging the Warn "content delete
// targets an actor profile; refused" for the group IRI. Once Tidepool has
// processed that exact activity, the community is still followed (accepted),
// its community.profile record and the bridged post and its acceptance are
// still there. P(no fix) pin, gap pylova-community-delete-not-honoured.
func TestPylova_DeleteCommunity(t *testing.T) {
	if !peerRunsScenario(t) {
		return
	}
	h := newHarness(t)
	db := openTidepoolDB(t)
	community, sub := setupSubscribedCommunity(t, h, "dcom")
	author := h.piefed(t).RegisterPiefedUser(t, h.uniqueName(t, "dcom_auth"))

	l := h.newListener(t, cursorNow(), colPostV2, colAcceptance)
	title := "post in a deleted community " + h.suffix
	author.CreatePost(t, community.ID, title, "stays bridged after the community delete")
	postEv := awaitBridgedPost(l, title)
	digest := subjectRKey(postEv.atURI())
	h.awaitRecordPresent(t, sub.DID, colAcceptance, digest, "acceptance before the community delete")
	h.awaitRecordPresent(t, sub.DID, colCommunityProfile, rkeySelf, "community.profile before the community delete")

	since := time.Now()
	beforeDelete := lastInboxEventID(t, db)
	h.piefed(t).DeleteCommunity(t, community.ID)

	activityID, layers := awaitInboxActivityOn(t, db, community.APID, beforeDelete)
	if want := []inboxLayer{{Type: "Announce"}, {Type: "Delete"}}; !slices.Equal(layers, want) {
		t.Errorf("the community delete reached Tidepool as %+v, want %+v", layers, want)
	}
	awaitInboxEventProcessed(t, db, activityID)

	awaitTidepoolLogLine(t, since, "community delete refused",
		"level=WARN", `msg="content delete targets an actor profile; refused"`, "ap_id="+community.APID)

	handle := "!" + community.Name + "@" + h.peer.Host(t)
	state, found := h.findCommunity(t, handle, sub.Community)
	if !found {
		t.Fatalf("community %s is no longer listed after PyLova deleted it (P pin, gap pylova-community-delete-not-honoured)", handle)
	}
	if state.FollowState != "accepted" {
		t.Errorf("follow state of %s after PyLova deleted it = %q, want %q (P pin, gap pylova-community-delete-not-honoured)", handle, state.FollowState, "accepted")
	}
	if _, found := h.bridgeGetRecord(t, sub.DID, colCommunityProfile, rkeySelf); !found {
		t.Error("the community.profile record is gone after PyLova deleted the community, want it kept (P pin, gap pylova-community-delete-not-honoured)")
	}
	if _, found := h.bridgeGetRecord(t, postEv.Did, colPostV2, postEv.Commit.RKey); !found {
		t.Error("the bridged post is gone after PyLova deleted its community, want it kept (P pin, gap pylova-community-delete-not-honoured)")
	}
	if _, found := h.bridgeGetRecord(t, sub.DID, colAcceptance, digest); !found {
		t.Error("the bridged post's acceptance is gone after PyLova deleted its community, want it kept (P pin, gap pylova-community-delete-not-honoured)")
	}
}
