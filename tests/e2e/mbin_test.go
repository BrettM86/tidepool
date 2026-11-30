//go:build e2e

package e2e

// Mbin-only scenarios (PRD §3.6 Mbin-specific; task 28 scenario map). Mbin
// runs behind handle-tls on https and the bridge runs on https behind
// tidepool-tls (compose profiles mbin,https). Every Mbin account the suite
// makes is a client_credentials bot, AP type Service (mbin
// src/Controller/Api/OAuth2/CreateClientApi.php:136), and its own entries,
// comments, votes and moderation reach Tidepool bare, not Announce-wrapped
// (mbin src/MessageHandler/ActivityPub/Outbox/CreateHandler.php:56-76), so
// the only path by which Mbin content bridges is the featured (pinned)
// collection the backfill reads when the magazine's outbox is empty
// (internal/ingest/backfill.go:496-511). Each scenario has na cells on the
// other lanes.

import (
	"database/sql"
	"encoding/json"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/bluesky-social/indigo/atproto/syntax"

	"tidepool/internal/store"
)

// mbinHost is the host of the mbin lane's ActivityPub ids.
const mbinHost = "mbin.test"

// mbinUserAPID is the ActivityPub id Mbin gives its local user username.
func mbinUserAPID(username string) string { return "https://" + mbinHost + "/u/" + username }

// mbinMagazineAPID is the ActivityPub id Mbin gives its local magazine name.
func mbinMagazineAPID(name string) string { return "https://" + mbinHost + "/m/" + name }

// bridgeServiceActorHTTPS is the bridge's service actor, the actor of its
// Follows, on the https bridge (BRIDGE_SCHEME=https, BRIDGE_HOSTNAME tidepool).
const bridgeServiceActorHTTPS = "https://tidepool/actor"

// inboxRejectionMessages are the log messages Tidepool's inbox writes when it
// refuses a delivery for its signature or for an actor the signature does not
// cover (internal/ingest/inbox.go:253, :325), logged before any inbox_events
// row exists. "signer tombstoned" is left out: TestMbin_AccountDeletionTombstone
// produces it legitimately once the deleted bot's key is gone.
var inboxRejectionMessages = []string{
	"inbox delivery rejected: signature",
	"inbox delivery rejected: actor/signer authority mismatch",
}

// inboxRejectionLines returns the lines of a bridge log that record an inbox
// signature or signer rejection.
func inboxRejectionLines(log string) []string {
	var lines []string
	for line := range strings.Lines(log) {
		for _, msg := range inboxRejectionMessages {
			if strings.Contains(line, `msg="`+msg+`"`) {
				lines = append(lines, strings.TrimSpace(line))
			}
		}
	}
	return lines
}

// setupMbinMagazine registers a fresh Mbin bot and creates a fresh public
// magazine it owns, so the bot is the magazine's moderator. The bridge is not
// subscribed.
func setupMbinMagazine(t *testing.T, h *harness, prefix string) (owner *mbinClient, magazine lemmyCommunity) {
	t.Helper()
	owner = h.mbin(t).RegisterMbinUser(t, h.uniqueName(t, prefix+"o"))
	name := h.uniqueName(t, prefix)
	magazine = owner.CreateMagazine(t, name, "E2E "+name, mbinMagazineOptions{})
	if magazine.Name != name || magazine.APID != mbinMagazineAPID(name) {
		t.Fatalf("created magazine %+v, want name %q and ap id %q", magazine, name, mbinMagazineAPID(name))
	}
	return owner, magazine
}

// subscribeMbinMagazine subscribes the bridge to the magazine and returns the
// bridge's view of it.
func subscribeMbinMagazine(t *testing.T, h *harness, magazine lemmyCommunity) adminCommunity {
	t.Helper()
	sub := h.subscribeCommunity(t, "!"+magazine.Name+"@"+mbinHost)
	if sub.DID == "" {
		t.Fatalf("subscribed %s but the bridge reported no community DID: %+v", magazine.Name, sub)
	}
	return sub
}

// inboxEventRow is one inbox_events row of an inbound activity.
type inboxEventRow struct {
	ActivityID string
	Type       string
	ActorID    string
}

// awaitInboxEventFrom polls Tidepool's inbox_events for the first event
// received after afterID whose activity actor is actorID and whose object
// (an id, or an embedded object's id) is objectID, and returns it. On timeout
// it fails listing every event received after afterID.
func awaitInboxEventFrom(t *testing.T, db *sql.DB, afterID int64, actorID, objectID string) inboxEventRow {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	for {
		rows, err := db.QueryContext(t.Context(), `
			SELECT activity_id, type, actor_id, COALESCE(convert_from(payload, 'UTF8'), '') FROM inbox_events
			WHERE id > $1 ORDER BY id`, afterID)
		if err != nil {
			t.Fatalf("query inbox_events after %d: %v", afterID, err)
		}
		var seen []string
		for rows.Next() {
			var row inboxEventRow
			var payload string
			if err := rows.Scan(&row.ActivityID, &row.Type, &row.ActorID, &payload); err != nil {
				_ = rows.Close()
				t.Fatalf("scan inbox_events: %v", err)
			}
			seen = append(seen, row.ActivityID+": "+truncate([]byte(payload), 300))
			var activity struct {
				Actor  json.RawMessage `json:"actor"`
				Object json.RawMessage `json:"object"`
			}
			if err := json.Unmarshal([]byte(payload), &activity); err != nil {
				continue
			}
			if jsonRefID(activity.Actor) == actorID && jsonRefID(activity.Object) == objectID {
				_ = rows.Close()
				return row
			}
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("iterate inbox_events: %v", err)
		}
		_ = rows.Close()
		if time.Now().After(deadline) {
			t.Fatalf("no inbox event by %s on %s reached Tidepool within %s; events received since: %q", actorID, objectID, eventTimeout, seen)
		}
		time.Sleep(time.Second)
	}
}

// jsonRefID is the id of an ActivityPub reference: the string itself, or an
// embedded object's id.
func jsonRefID(raw json.RawMessage) string {
	var id string
	if err := json.Unmarshal(raw, &id); err == nil {
		return id
	}
	var object struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(raw, &object); err == nil {
		return object.ID
	}
	return ""
}

// requireInboxEventsFromHostProcessed waits until every inbox_events row
// received after afterID from an actor on host is processed without error,
// and returns how many there were. A failed (poisoned) row fails the test.
func requireInboxEventsFromHostProcessed(t *testing.T, db *sql.DB, afterID int64, host string) int {
	t.Helper()
	rows, err := db.QueryContext(t.Context(), `
		SELECT activity_id FROM inbox_events WHERE id > $1 AND actor_id LIKE $2 ORDER BY id`,
		afterID, "https://"+host+"/%")
	if err != nil {
		t.Fatalf("query inbox_events from %s: %v", host, err)
	}
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			_ = rows.Close()
			t.Fatalf("scan inbox_events: %v", err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate inbox_events: %v", err)
	}
	_ = rows.Close()
	for _, id := range ids {
		awaitInboxEventProcessed(t, db, id)
		var lastError sql.NullString
		if err := db.QueryRowContext(t.Context(), `SELECT error FROM inbox_events WHERE activity_id = $1`, id).Scan(&lastError); err != nil {
			t.Fatalf("read the inbox event %s: %v", id, err)
		}
		if lastError.Valid {
			t.Errorf("inbox event %s from %s processed with error %q, want none", id, host, lastError.String)
		}
	}
	return len(ids)
}

// awaitBackfillStamped polls the community row of groupAPID until its
// backfill is stamped complete (communities.last_backfill_at).
func awaitBackfillStamped(t *testing.T, db *sql.DB, groupAPID string) {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	for {
		var stamped bool
		err := db.QueryRowContext(t.Context(),
			`SELECT last_backfill_at IS NOT NULL FROM communities WHERE ap_group_id = $1`, groupAPID).Scan(&stamped)
		if err != nil && err != sql.ErrNoRows {
			t.Fatalf("read the backfill stamp of %s: %v", groupAPID, err)
		}
		if stamped {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the backfill of %s was not stamped complete within %s", groupAPID, eventTimeout)
		}
		time.Sleep(time.Second)
	}
}

// contentBareDropped reads Tidepool's ContentBareDropped counter
// (tidepool_content_bare_dropped, internal/ingest/handler.go:375) from
// /admin/metrics.
func contentBareDropped(t *testing.T, h *harness) int64 {
	t.Helper()
	return adminMetricInt(t, h, "tidepool_content_bare_dropped")
}

// voteBareDropped reads Tidepool's VoteBareDropped counter
// (tidepool_vote_bare_dropped, internal/ingest/handler.go:357) from
// /admin/metrics.
func voteBareDropped(t *testing.T, h *harness) int64 {
	t.Helper()
	return adminMetricInt(t, h, "tidepool_vote_bare_dropped")
}

// adminMetricInt reads the integer expvar name from /admin/metrics.
func adminMetricInt(t *testing.T, h *harness, name string) int64 {
	t.Helper()
	var metrics map[string]json.RawMessage
	if err := h.adminDo(http.MethodGet, "/admin/metrics", nil, &metrics); err != nil {
		t.Fatalf("read /admin/metrics: %v", err)
	}
	raw, ok := metrics[name]
	if !ok {
		t.Fatalf("/admin/metrics has no %s", name)
	}
	var n int64
	if err := json.Unmarshal(raw, &n); err != nil {
		t.Fatalf("decode %s %s: %v", name, raw, err)
	}
	return n
}

// awaitRelayServesRepo polls the relay's getLatestCommit for did until it
// answers with a head.
func awaitRelayServesRepo(t *testing.T, h *harness, did string) {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	for {
		cid, rev, err := h.relayGetLatestCommit(did)
		if err == nil && cid != "" && rev != "" {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the relay does not serve repo %s within %s (cid %q, rev %q, last error: %v)", did, eventTimeout, cid, rev, err)
		}
		time.Sleep(time.Second)
	}
}

// awaitMbinEntry polls the magazine's entries until the one titled title is
// there and returns it.
func awaitMbinEntry(t *testing.T, mbin *mbinClient, magazineID int, title string) mbinEntry {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	for {
		entry, found, err := mbin.EntryByTitle(magazineID, title)
		if err == nil && found {
			return entry
		}
		if time.Now().After(deadline) {
			t.Fatalf("entry %q never listed in Mbin magazine %d within %s (found=%v, last error: %v)", title, magazineID, eventTimeout, found, err)
		}
		time.Sleep(time.Second)
	}
}

// TestMbin_SubscribeAcceptedThroughHTTPSFront (subscribe): the bridge, on
// https behind tidepool-tls, follows a fresh Mbin magazine, and Mbin answers
// at once with an Accept from the magazine (mbin
// src/MessageHandler/ActivityPub/Inbox/FollowHandler.php:51-64, :109-114),
// signed with an https keyId and delivered through tidepool-tls, whose Host
// Tidepool's signature check accepts. The follow reads accepted; Mbin stores
// the bridge's https service actor as the magazine's subscriber; every inbox
// event from an mbin.test actor in the window is processed without error and
// no delivery was refused at the door; and the relay serves the community's
// minted repo.
func TestMbin_SubscribeAcceptedThroughHTTPSFront(t *testing.T) {
	if !peerRunsScenario(t) {
		return
	}
	h := newHarness(t)
	db := openTidepoolDB(t)
	since := time.Now()
	before := lastInboxEventID(t, db)

	owner, magazine := setupMbinMagazine(t, h, "hsub")
	sub := subscribeMbinMagazine(t, h, magazine)
	if sub.FollowState != "accepted" {
		t.Errorf("follow state of %s = %q, want %q", magazine.APID, sub.FollowState, "accepted")
	}

	acceptID, layers := awaitInboxActivityOn(t, db, magazine.APID, before)
	if want := []inboxLayer{{Type: "Accept"}, {Type: "Follow"}}; !slices.Equal(layers, want) {
		t.Errorf("Mbin's answer to the Follow reached Tidepool as %+v, want %+v", layers, want)
	}
	awaitInboxEventProcessed(t, db, acceptID)
	var acceptActor, acceptPayload string
	if err := db.QueryRowContext(t.Context(),
		`SELECT actor_id, convert_from(payload, 'UTF8') FROM inbox_events WHERE activity_id = $1`, acceptID).
		Scan(&acceptActor, &acceptPayload); err != nil {
		t.Fatalf("read the Accept %s: %v", acceptID, err)
	}
	if acceptActor != magazine.APID {
		t.Errorf("the Accept %s was signed by %q, want the magazine %q", acceptID, acceptActor, magazine.APID)
	}
	if !strings.HasPrefix(acceptID, "https://"+mbinHost+"/") {
		t.Errorf("the Accept's id %q is not an https id on %s", acceptID, mbinHost)
	}
	var accept struct {
		Object struct {
			Actor json.RawMessage `json:"actor"`
		} `json:"object"`
	}
	if err := json.Unmarshal([]byte(acceptPayload), &accept); err != nil {
		t.Fatalf("decode the Accept %s: %v", acceptID, err)
	}
	if got := jsonRefID(accept.Object.Actor); got != bridgeServiceActorHTTPS {
		t.Errorf("the accepted Follow's actor = %q, want %q", got, bridgeServiceActorHTTPS)
	}
	if got := owner.MagazineFollowerAPIDs(t, magazine.ID); !slices.Contains(got, bridgeServiceActorHTTPS) {
		t.Errorf("Mbin's subscribers of %s = %q, want %q among them", magazine.APID, got, bridgeServiceActorHTTPS)
	}

	if n := requireInboxEventsFromHostProcessed(t, db, before, mbinHost); n == 0 {
		t.Errorf("no inbox event from %s since the subscribe, want at least the Accept", mbinHost)
	}
	if lines := inboxRejectionLines(tidepoolLogsSince(t, since)); len(lines) > 0 {
		t.Errorf("Tidepool refused inbox deliveries during the subscribe:\n%s", strings.Join(lines, "\n"))
	}

	awaitRelayServesRepo(t, h, sub.DID)
}

// TestMbin_BackfillOnAcceptPinnedEntries (backfill_on_accept): Mbin's
// magazine outbox is always empty (mbin
// src/Controller/ActivityPub/Magazine/MagazineOutboxController.php:15-17), so
// on accept Tidepool backfills the magazine's featured collection, its pinned
// entries (internal/ingest/backfill.go:496-511, gap mbin-backfill-empty-outbox
// fixed). A magazine holds a pinned bot entry and an unpinned one before the
// bridge subscribes: the pinned entry bridges as a postv2 with its literal
// title, federatedFrom {platform mbin, instance mbin.test} and its author's
// ap id; the author's actor.profile and the community.profile name
// originSoftware mbin; the community's backfill is stamped complete; the
// unpinned entry never bridges.
func TestMbin_BackfillOnAcceptPinnedEntries(t *testing.T) {
	if !peerRunsScenario(t) {
		return
	}
	h := newHarness(t)
	db := openTidepoolDB(t)
	owner, magazine := setupMbinMagazine(t, h, "bfp")
	authorName := h.uniqueName(t, "bfpa")
	author := h.mbin(t).RegisterMbinUser(t, authorName)

	pinnedTitle := "pinned before the subscribe " + h.suffix
	pinned := author.CreatePost(t, magazine.ID, pinnedTitle, "a pinned entry "+h.suffix)
	owner.PinEntry(t, pinned.ID)
	unpinnedTitle := "unpinned before the subscribe " + h.suffix
	author.CreatePost(t, magazine.ID, unpinnedTitle, "an unpinned entry "+h.suffix)

	l := h.newListener(t, cursorNow(), colCommunityProfile, colActorProfile, colPostV2)
	sub := subscribeMbinMagazine(t, h, magazine)

	communityEv := l.await("community.profile create", func(e *jsEvent) bool {
		return e.Did == sub.DID && e.Commit.Collection == colCommunityProfile && e.Commit.Operation == opCreate
	})
	if got := recordField(t, communityEv.Commit.Record, "originSoftware"); got != "mbin" {
		t.Errorf("community.profile originSoftware = %q, want %q", got, "mbin")
	}

	postEv := awaitBridgedPost(l, pinnedTitle)
	if got := recordField(t, postEv.Commit.Record, "community"); got != sub.DID {
		t.Errorf("pinned post community = %q, want %q", got, sub.DID)
	}
	if got := recordField(t, postEv.Commit.Record, "federatedFrom", "platform"); got != "mbin" {
		t.Errorf("federatedFrom.platform = %q, want %q", got, "mbin")
	}
	if got := recordField(t, postEv.Commit.Record, "federatedFrom", "instance"); got != mbinHost {
		t.Errorf("federatedFrom.instance = %q, want %q", got, mbinHost)
	}
	if got := recordField(t, postEv.Commit.Record, "originalAuthor", "apId"); got != mbinUserAPID(authorName) {
		t.Errorf("originalAuthor.apId = %q, want %q", got, mbinUserAPID(authorName))
	}
	profileEv := l.await("the pinned entry author's actor.profile", func(e *jsEvent) bool {
		return e.Did == postEv.Did && e.Commit.Collection == colActorProfile && e.Commit.Operation == opCreate
	})
	if got := recordField(t, profileEv.Commit.Record, "originSoftware"); got != "mbin" {
		t.Errorf("actor.profile originSoftware = %q, want %q", got, "mbin")
	}

	awaitBackfillStamped(t, db, magazine.APID)
	for _, ev := range l.drain(negativeWindow) {
		if ev.Commit == nil || ev.Commit.Collection != colPostV2 {
			continue
		}
		if got, _ := fieldOf(ev.Commit.Record, "title"); got == unpinnedTitle {
			t.Errorf("the unpinned entry bridged: %s", ev)
		}
	}
}

// TestMbin_AccountDeletionTombstone (deleted_410): the author of a bridged
// (pinned, backfilled) Mbin entry is deleted at once with mbin:user:delete.
// Mbin then answers its actor URL with 410 and a Tombstone and sends
// Delete{Person} to the inboxes it knows (mbin
// src/Controller/ActivityPub/User/UserController.php:33-37,
// src/MessageHandler/DeleteUserHandler.php:100-113). Tidepool accepts the
// unverifiable self-delete on that 410 (internal/ingest/inbox.go
// tombstonedSelfDelete) and scrubs as for any deleted actor
// (TestDeleteActor_ScrubsAndTombstones): delete commits of the post, its
// acceptance and the actor.profile, the #account frame active:false status
// deleted, the repo deactivated, and the handle no longer resolving.
func TestMbin_AccountDeletionTombstone(t *testing.T) {
	if !peerRunsScenario(t) {
		return
	}
	h := newHarness(t)
	owner, magazine := setupMbinMagazine(t, h, "del")
	authorName := h.uniqueName(t, "dela")
	author := h.mbin(t).RegisterMbinUser(t, authorName)

	title := "deleted author's pinned entry " + h.suffix
	pinned := author.CreatePost(t, magazine.ID, title, "its author is deleted "+h.suffix)
	owner.PinEntry(t, pinned.ID)

	l := h.newListener(t, cursorNow(), colActorProfile, colPostV2, colAcceptance)
	sub := subscribeMbinMagazine(t, h, magazine)
	postEv := awaitBridgedPost(l, title)
	authorDID := postEv.Did
	l.await("the author's actor.profile", func(e *jsEvent) bool {
		return e.Did == authorDID && e.Commit.Collection == colActorProfile && e.Commit.Operation == opCreate
	})
	l.await("the pinned post's acceptance", func(e *jsEvent) bool {
		return e.Did == sub.DID && e.Commit.Collection == colAcceptance && e.Commit.Operation == opCreate &&
			e.Commit.RKey == subjectRKey(postEv.atURI())
	})

	handle := h.peer.BridgedHandle(authorName)
	if did, res := h.bridgeResolveHandle(t, handle); res.status != http.StatusOK || did != authorDID {
		t.Fatalf("before the deletion: handle %s does not resolve to %s (status %d, did %q)", handle, authorDID, res.status, did)
	}
	actorURL := h.mbin(t).URL() + "/u/" + authorName
	if status, _, body := fetchActivityJSON(t, h, actorURL); status != http.StatusOK {
		t.Fatalf("GET %s before the deletion: status %d, want 200\n%s", actorURL, status, body)
	}

	fhConn := h.dialBridgeFirehose(t)
	author.DeleteUserNow(t)

	deadline := time.Now().Add(eventTimeout)
	for {
		status, _, body := fetchActivityJSON(t, h, actorURL)
		if status != http.StatusOK {
			if status != 410 {
				t.Errorf("GET %s after the deletion: status %d, want 410\n%s", actorURL, status, body)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("GET %s still answers 200 %s after mbin:user:delete", actorURL, eventTimeout)
		}
		time.Sleep(time.Second)
	}

	l.await("delete of the post (author repo)", func(e *jsEvent) bool {
		return e.Commit.Collection == colPostV2 && e.Commit.Operation == opDelete &&
			e.Did == authorDID && e.Commit.RKey == postEv.Commit.RKey
	})
	l.await("delete of the post's acceptance (community repo)", func(e *jsEvent) bool {
		return e.Commit.Collection == colAcceptance && e.Commit.Operation == opDelete &&
			e.Did == sub.DID && e.Commit.RKey == subjectRKey(postEv.atURI())
	})
	l.await("delete of the actor profile", func(e *jsEvent) bool {
		return e.Commit.Collection == colActorProfile && e.Commit.Operation == opDelete &&
			e.Did == authorDID && e.Commit.RKey == rkeySelf
	})

	account := readBridgeAccountFrame(t, fhConn, authorDID, eventTimeout)
	if account.Active {
		t.Errorf("#account frame for %s reports active:true, want false", authorDID)
	}
	if account.Status == nil || *account.Status != "deleted" {
		t.Errorf("#account frame status = %v, want \"deleted\"", account.Status)
	}

	statusDeadline := time.Now().Add(eventTimeout)
	for {
		status, res, err := h.bridgeGetRepoStatus(authorDID)
		if err == nil && res.status == http.StatusOK && !status.Active {
			if status.Status != "deleted" {
				t.Errorf("getRepoStatus(%s).status = %q, want deleted", authorDID, status.Status)
			}
			break
		}
		if time.Now().After(statusDeadline) {
			t.Fatalf("repo %s never deactivated after the Mbin deletion: last status %+v (http %d, err %v)", authorDID, status, res.status, err)
		}
		time.Sleep(time.Second)
	}
	if did, res := h.bridgeResolveHandle(t, handle); res.status != http.StatusBadRequest || res.errCode != "HandleNotFound" {
		t.Errorf("after the deletion: handle %s should refuse with 400 HandleNotFound (status %d, err %q, did %q)",
			handle, res.status, res.errCode, did)
	}
}

// TestMbin_NativePostReadBack: a fresh native Coves account posts into a
// subscribed Mbin magazine. Tidepool delivers the Create from the persona,
// https://coves-users.test/ap/actor/<did>, and Mbin stores the entry in that
// magazine with the post's literal title and markdown body (Mbin keeps a
// markdown source verbatim, mbin src/Service/ActivityPub/ApObjectExtractor.php:30-32),
// attributed to the persona.
func TestMbin_NativePostReadBack(t *testing.T) {
	if !peerRunsScenario(t) {
		return
	}
	h := newHarness(t)
	db := openTidepoolDB(t)
	owner, magazine := setupMbinMagazine(t, h, "nrb")
	sub := subscribeMbinMagazine(t, h, magazine)
	pds, _ := newNativeAccount(t, h, "mnrb")

	title := "native post read back " + h.suffix
	body := "a native post *read back* through Mbin " + h.suffix
	postURI, _ := writeNativePost(t, pds, sub.DID, title, body)
	// Tidepool sends native plaintext as Markdown with its syntax escaped
	// (internal/apobject/richtext.go), and Mbin stores the Markdown source
	// verbatim (mbin src/Service/ActivityPub/ApObjectExtractor.php:30-32).
	storedBody := `a native post \*read back\* through Mbin ` + h.suffix
	if got := h.awaitLemmyPostBody(t, magazine.ID, title, sub.DID, postURI); got != storedBody {
		t.Errorf("Mbin stored the native post body %q, want %q", got, storedBody)
	}

	persona := "https://coves-users.test/ap/actor/" + pds.did
	delivery := h.awaitPostCreateDelivery(t, db, sub.DID, postURI)
	if delivery.state != string(store.DeliveryStateDelivered) {
		t.Errorf("delivery of %s = %s (status %d), want delivered", postURI, delivery.state, delivery.statusCode)
	}
	if delivery.actorID != persona {
		t.Errorf("the Create of %s was sent as %q, want the persona %q", postURI, delivery.actorID, persona)
	}

	entry := awaitMbinEntry(t, owner, magazine.ID, title)
	if entry.Title != title {
		t.Errorf("Mbin entry title = %q, want %q", entry.Title, title)
	}
	if entry.Body != storedBody {
		t.Errorf("Mbin entry body = %q, want %q", entry.Body, storedBody)
	}
	if entry.MagazineName != magazine.Name {
		t.Errorf("Mbin entry magazine = %q, want %q", entry.MagazineName, magazine.Name)
	}
	if entry.AuthorAPID != persona {
		t.Errorf("Mbin entry author ap id = %q, want the persona %q", entry.AuthorAPID, persona)
	}
}

// TestMbin_ServiceAuthorPostDropped (service_author_bridged): a bot (AP type
// Service) entry in a subscribed magazine reaches Tidepool as a bare
// Create{Page} signed by the bot, with no Announce from the magazine (mbin
// src/MessageHandler/ActivityPub/Outbox/CreateHandler.php:56-76). Tidepool
// drops it as bare content (internal/ingest/handler.go:571-576): its
// inbox_events row is processed, the "dropping bare content" line names the
// activity, ContentBareDropped rises by at least 1, and no postv2 carries its
// title. The same bot's edit of its bridged (pinned, backfilled) entry
// reaches Tidepool as a bare Update (mbin
// src/MessageHandler/ActivityPub/Outbox/UpdateHandler.php:57-120), dropped
// the same way, and the bridged record keeps its title. P pins of gaps
// mbin-bare-create-page-dropped and mbin-bare-update-dropped (G5, PRD §7 Q1).
func TestMbin_ServiceAuthorPostDropped(t *testing.T) {
	if !peerRunsScenario(t) {
		return
	}
	h := newHarness(t)
	db := openTidepoolDB(t)
	owner, magazine := setupMbinMagazine(t, h, "sad")
	authorName := h.uniqueName(t, "sada")
	author := h.mbin(t).RegisterMbinUser(t, authorName)
	authorAPID := mbinUserAPID(authorName)

	pinnedTitle := "bot entry pinned " + h.suffix
	pinnedBody := "bridged through the featured collection " + h.suffix
	pinned := author.CreatePost(t, magazine.ID, pinnedTitle, pinnedBody)
	owner.PinEntry(t, pinned.ID)

	l := h.newListener(t, cursorNow(), colPostV2)
	subscribeMbinMagazine(t, h, magazine)
	pinnedEv := awaitBridgedPost(l, pinnedTitle)

	// The live entry: a bare Create.
	droppedBefore := contentBareDropped(t, h)
	since := time.Now()
	before := lastInboxEventID(t, db)
	liveTitle := "bot entry live " + h.suffix
	live := author.CreatePost(t, magazine.ID, liveTitle, "never bridged "+h.suffix)
	create := awaitInboxEventFrom(t, db, before, authorAPID, live.APID)
	if create.Type != "Create" {
		t.Errorf("the bot's entry reached Tidepool as %s, want a bare Create", create.Type)
	}
	if create.ActorID != authorAPID {
		t.Errorf("the bot's Create was signed by %q, want the bot %q", create.ActorID, authorAPID)
	}
	awaitInboxEventProcessed(t, db, create.ActivityID)
	awaitTidepoolLogLine(t, since, "bare content drop of the bot's Create",
		`msg="dropping bare content"`, "activity="+create.ActivityID)
	if got := contentBareDropped(t, h) - droppedBefore; got < 1 {
		t.Errorf("ContentBareDropped rose by %d over the bot's Create, want at least 1 (P pin, gap mbin-bare-create-page-dropped)", got)
	}
	for _, ev := range l.drain(negativeWindow) {
		if ev.Commit == nil || ev.Commit.Collection != colPostV2 {
			continue
		}
		if got, _ := fieldOf(ev.Commit.Record, "title"); got == liveTitle {
			t.Errorf("the bot's bare Create bridged (P pin, gap mbin-bare-create-page-dropped): %s", ev)
		}
	}

	// The edit of the bridged entry: a bare Update.
	droppedBefore = contentBareDropped(t, h)
	since = time.Now()
	before = lastInboxEventID(t, db)
	editedTitle := "bot entry edited " + h.suffix
	author.EditEntry(t, pinned.ID, editedTitle, pinnedBody)
	update := awaitInboxEventFrom(t, db, before, authorAPID, pinned.APID)
	if update.Type != "Update" {
		t.Errorf("the bot's edit reached Tidepool as %s, want a bare Update", update.Type)
	}
	awaitInboxEventProcessed(t, db, update.ActivityID)
	awaitTidepoolLogLine(t, since, "bare content drop of the bot's Update",
		`msg="dropping bare content"`, "activity="+update.ActivityID)
	if got := contentBareDropped(t, h) - droppedBefore; got < 1 {
		t.Errorf("ContentBareDropped rose by %d over the bot's Update, want at least 1 (P pin, gap mbin-bare-update-dropped)", got)
	}
	record, found := h.bridgeGetRecord(t, pinnedEv.Did, colPostV2, pinnedEv.Commit.RKey)
	if !found {
		t.Fatalf("the bridged pinned post %s is gone after the bot's edit", pinnedEv.atURI())
	}
	if got := stringAt(t, record.Value, "title"); got != pinnedTitle {
		t.Errorf("the bridged pinned post's title after the bot's bare Update = %q, want %q unchanged (P pin, gap mbin-bare-update-dropped)", got, pinnedTitle)
	}
}

// mbinLaneNativeObjectAPID is the ActivityPub id Tidepool gives the native
// record atURI on the mbin lane, under the user origin
// https://coves-users.test (AP_USER_E2E_HOST).
func mbinLaneNativeObjectAPID(atURI string) string {
	return "https://coves-users.test/ap/object/" + strings.TrimPrefix(atURI, "at://")
}

// writeNativeVoteOn writes a native vote in direction on the record
// subjectURI (CID subjectCID) from pds and returns the vote's at-uri.
func writeNativeVoteOn(t *testing.T, pds *pdsClient, subjectURI, subjectCID, direction string) string {
	t.Helper()
	voteURI, _, err := pds.createRecord(colVote, syntax.NewTIDNow(0).String(), map[string]any{
		"$type":     colVote,
		"subject":   map[string]any{"uri": subjectURI, "cid": subjectCID},
		"direction": direction,
		"createdAt": time.Now().UTC().Format(time.RFC3339),
	})
	if err != nil {
		t.Fatalf("createRecord native %s vote on %s: %v", direction, subjectURI, err)
	}
	t.Logf("wrote %s", voteURI)
	return voteURI
}

// requireNativeVoteDelivered waits until the native vote voteURI is decided
// and fails unless Tidepool's ledger reads delivered and every delivery of
// its activity is delivered with no error class.
func requireNativeVoteDelivered(t *testing.T, db *sql.DB, voteURI, gap string) {
	t.Helper()
	outcome := awaitOutboundVoteDecided(t, db, voteURI)
	if outcome.deliveredState != "delivered" {
		t.Errorf("outbound_votes.delivered_state of %s = %q, want %q (P pin, gap %s)", voteURI, outcome.deliveredState, "delivered", gap)
	}
	for _, delivery := range outcome.deliveries {
		if delivery != "delivered/" {
			t.Errorf("delivery of %s = %q, want %q (P pin, gap %s)", voteURI, delivery, "delivered/", gap)
		}
	}
}

// awaitMbinFavourites polls the entry's counts until its favourites reach
// want and returns them.
func awaitMbinFavourites(t *testing.T, mbin *mbinClient, entryID, want int) mbinEntryCounts {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	for {
		counts := mbin.EntryCounts(t, entryID)
		if counts.Favourites == want {
			return counts
		}
		if time.Now().After(deadline) {
			t.Fatalf("Mbin entry %d favourites = %d after %s, want %d (counts %+v)", entryID, counts.Favourites, eventTimeout, want, counts)
		}
		time.Sleep(time.Second)
	}
}

// setupMbinNativePost subscribes the bridge to a fresh magazine, writes a
// native post into it from a fresh native account and waits until Mbin lists
// the entry. It returns the magazine's owner, the magazine, the bridge's
// community, the post's at-uri and CID and Mbin's entry.
func setupMbinNativePost(t *testing.T, h *harness, prefix string) (owner *mbinClient, magazine lemmyCommunity, sub adminCommunity, postURI, postCID string, entry mbinEntry) {
	t.Helper()
	owner, magazine = setupMbinMagazine(t, h, prefix)
	sub = subscribeMbinMagazine(t, h, magazine)
	pds, _ := newNativeAccount(t, h, prefix+"a")
	title := "native post " + prefix + " " + h.suffix
	postURI, postCID = writeNativePost(t, pds, sub.DID, title, "a native post on Mbin "+h.suffix)
	entry = awaitMbinEntry(t, owner, magazine.ID, title)
	return owner, magazine, sub, postURI, postCID, entry
}

// awaitInboxSkipLogged waits for the queue's skip record of activityID
// (internal/ingest/queue.go:271-272, msg "inbox event skipped") whose reason
// holds reason.
func awaitInboxSkipLogged(t *testing.T, since time.Time, desc, activityID, reason string) {
	t.Helper()
	awaitTidepoolLogLine(t, since, desc, `msg="inbox event skipped"`, "activity_id="+activityID, reason)
}

// requireVoteAggregates fails unless Tidepool's vote aggregates of uri read
// up/down.
func requireVoteAggregates(t *testing.T, h *harness, uri string, up, down int64, context string) {
	t.Helper()
	if got := h.getVoteAggregates(t, uri)[uri]; got.Upvotes != up || got.Downvotes != down {
		t.Errorf("aggregates for %s %s = %d/%d, want %d/%d", uri, context, got.Upvotes, got.Downvotes, up, down)
	}
}

// refreshAllUserProfiles starts Tidepool's user refresh-profile walk (POST
// /admin/users/refresh-profile {"all":true}, internal/ingest/refresh_users.go:
// 15-35), which re-fetches every bridged person through RefreshActor and
// re-checks their consent, and returns how many users it walks. A walk
// already running answers 409; the call is retried until it is accepted.
func refreshAllUserProfiles(t *testing.T, h *harness) int {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	for {
		var out struct {
			Users int `json:"users"`
		}
		err := h.adminDo(http.MethodPost, "/admin/users/refresh-profile", map[string]any{"all": true}, &out)
		if err == nil {
			return out.Users
		}
		if !strings.Contains(err.Error(), "status 409") || time.Now().After(deadline) {
			t.Fatalf("POST /admin/users/refresh-profile: %v", err)
		}
		time.Sleep(time.Second)
	}
}

// TestMbin_NobridgeOnBackfill (nobridge_refresh): consent on the only path
// Mbin content bridges by, the backfill of a magazine's pinned entries.
// Phase 1: an Mbin user M whose bio carries #nobridge and a control user C
// each have a pinned entry before the bridge subscribes. After the accept and
// the stamped backfill, C's entry and actor.profile bridge; M's entry never
// does and no DID was minted for M, so M's predicted handle answers 400
// HandleNotFound. Phase 2: C adds #nobridge to its bio. Mbin sends a user's
// Update{Person} only to the user's followers (mbin
// src/MessageHandler/ActivityPub/Outbox/UpdateHandler.php:96-98) and the
// bridge follows no user, so Tidepool learns of it through its own refetch,
// the operator's user refresh-profile walk (RefreshActor re-checks consent,
// internal/ingest/refresh_users.go:15-35): delete commits of C's bridged
// postv2 and actor.profile, and C's repo stays active (nobridge is
// reversible, as TestConsent_NobridgeLifecycle asserts).
func TestMbin_NobridgeOnBackfill(t *testing.T) {
	if !peerRunsScenario(t) {
		return
	}
	h := newHarness(t)
	db := openTidepoolDB(t)
	owner, magazine := setupMbinMagazine(t, h, "nbf")

	markedName := h.uniqueName(t, "nbfm")
	marked := h.mbin(t).RegisterMbinUser(t, markedName)
	marked.SetBio(t, "opted out of bridging #nobridge")
	controlName := h.uniqueName(t, "nbfc")
	control := h.mbin(t).RegisterMbinUser(t, controlName)

	markedTitle := "opted-out pinned entry " + h.suffix
	markedEntry := marked.CreatePost(t, magazine.ID, markedTitle, "must never bridge "+h.suffix)
	owner.PinEntry(t, markedEntry.ID)
	controlTitle := "control pinned entry " + h.suffix
	controlEntry := control.CreatePost(t, magazine.ID, controlTitle, "bridged, then scrubbed "+h.suffix)
	owner.PinEntry(t, controlEntry.ID)

	l := h.newListener(t, cursorNow(), colPostV2, colActorProfile)
	subscribeMbinMagazine(t, h, magazine)

	// Phase 1: the backfill bridges the control and suppresses the marked user.
	controlEv := awaitBridgedPost(l, controlTitle)
	controlDID := controlEv.Did
	if got := recordField(t, controlEv.Commit.Record, "originalAuthor", "apId"); got != mbinUserAPID(controlName) {
		t.Errorf("control post originalAuthor.apId = %q, want %q", got, mbinUserAPID(controlName))
	}
	l.await("the control's actor.profile", func(e *jsEvent) bool {
		return e.Did == controlDID && e.Commit.Collection == colActorProfile && e.Commit.Operation == opCreate
	})
	awaitBackfillStamped(t, db, magazine.APID)
	for _, ev := range l.drain(negativeWindow) {
		if ev.Commit == nil || ev.Commit.Collection != colPostV2 {
			continue
		}
		if got, _ := fieldOf(ev.Commit.Record, "title"); got == markedTitle {
			t.Errorf("phase 1: the #nobridge user's pinned entry bridged: %s", ev)
		}
		if got, _ := fieldOf(ev.Commit.Record, "originalAuthor", "apId"); got == mbinUserAPID(markedName) {
			t.Errorf("phase 1: a record by the #nobridge user reached the firehose: %s", ev)
		}
	}
	handle := h.peer.BridgedHandle(markedName)
	if did, res := h.bridgeResolveHandle(t, handle); res.status != http.StatusBadRequest || res.errCode != "HandleNotFound" {
		t.Errorf("phase 1: handle %s resolves (status %d, err %q, did %q), want 400 HandleNotFound: a DID was minted for an opted-out actor",
			handle, res.status, res.errCode, did)
	}

	// Phase 2: the control opts out; the operator's refetch scrubs it.
	control.SetBio(t, "going dark #nobridge")
	if n := refreshAllUserProfiles(t, h); n < 1 {
		t.Errorf("the user refresh-profile walk lists %d users, want at least the control", n)
	}
	l.await("scrub delete of the control's post", func(e *jsEvent) bool {
		return e.Commit.Collection == colPostV2 && e.Commit.Operation == opDelete &&
			e.Did == controlDID && e.Commit.RKey == controlEv.Commit.RKey
	})
	l.await("scrub delete of the control's actor.profile", func(e *jsEvent) bool {
		return e.Commit.Collection == colActorProfile && e.Commit.Operation == opDelete &&
			e.Did == controlDID && e.Commit.RKey == rkeySelf
	})
	status, res, err := h.bridgeGetRepoStatus(controlDID)
	if err != nil || res.status != http.StatusOK {
		t.Fatalf("getRepoStatus(%s): status %d, err %v", controlDID, res.status, err)
	}
	if !status.Active {
		t.Errorf("nobridge repo %s reports active=false (status %q), want active: nobridge is reversible, not a tombstone", controlDID, status.Status)
	}
}

// TestMbin_LikeIsFavourite (like_is_favourite): a native Coves account's
// upvote on a native post Mbin accepted reaches Mbin as a Like, which Mbin
// counts as a favourite, not as an upvote (uv is Mbin's boost) (mbin
// src/MessageHandler/ActivityPub/Inbox/LikeHandler.php:71). Tidepool's
// ledger reads delivered; Mbin's entry has favourites 1 and upvotes 0. P pin,
// gap mbin-outbound-like-becomes-favourite.
func TestMbin_LikeIsFavourite(t *testing.T) {
	if !peerRunsScenario(t) {
		return
	}
	h := newHarness(t)
	db := openTidepoolDB(t)
	owner, _, _, postURI, postCID, entry := setupMbinNativePost(t, h, "mlf")
	if got, want := owner.EntryCounts(t, entry.ID), (mbinEntryCounts{}); got != want {
		t.Fatalf("Mbin entry %d counts before any vote = %+v, want %+v", entry.ID, got, want)
	}

	voter, _ := newNativeAccount(t, h, "mlfv")
	voteURI := writeNativeVoteOn(t, voter, postURI, postCID, "up")
	requireNativeVoteDelivered(t, db, voteURI, "mbin-outbound-like-becomes-favourite")

	counts := awaitMbinFavourites(t, owner, entry.ID, 1)
	if counts.Upvotes != 0 {
		t.Errorf("Mbin entry %d upvotes after a native upvote = %d, want 0: Mbin counts the Like as a favourite (P pin, gap mbin-outbound-like-becomes-favourite)", entry.ID, counts.Upvotes)
	}
	if counts.Downvotes != 0 {
		t.Errorf("Mbin entry %d downvotes after a native upvote = %d, want 0", entry.ID, counts.Downvotes)
	}
}

// TestMbin_DislikeWhenDisabled (dislike_when_disabled): with Mbin's downvote
// mode disabled (restored to enabled afterwards), a native downvote on a
// native post Mbin accepted reaches Mbin's inbox, which answers every
// delivery 200 and verifies later (mbin
// src/Controller/ActivityPub/SharedInboxController.php:36-47), and Mbin drops
// the Dislike (mbin src/MessageHandler/ActivityPub/Inbox/DislikeHandler.php:58).
// Tidepool's ledger reads delivered. Barrier: a third native account's upvote
// is sent after the downvote was delivered, and once Mbin counts it as a
// favourite the downvote has been handled (Mbin's inbox queue is FIFO); the
// entry's downvotes are then 0. P pins, gaps
// mbin-outbound-dislike-silently-dropped and mbin-inbox-always-200.
func TestMbin_DislikeWhenDisabled(t *testing.T) {
	if !peerRunsScenario(t) {
		return
	}
	h := newHarness(t)
	db := openTidepoolDB(t)
	owner, _, _, postURI, postCID, entry := setupMbinNativePost(t, h, "mdd")

	// Cleanup first: a failure inside SetDownvoteMode after its PUT must not
	// leave downvotes disabled for the rest of the suite.
	t.Cleanup(func() { h.mbin(t).SetDownvoteMode(t, "enabled") })
	h.mbin(t).SetDownvoteMode(t, "disabled")

	downvoter, _ := newNativeAccount(t, h, "mddd")
	downURI := writeNativeVoteOn(t, downvoter, postURI, postCID, "down")
	requireNativeVoteDelivered(t, db, downURI, "mbin-inbox-always-200")

	upvoter, _ := newNativeAccount(t, h, "mddu")
	upURI := writeNativeVoteOn(t, upvoter, postURI, postCID, "up")
	requireNativeVoteDelivered(t, db, upURI, "mbin-inbox-always-200")
	counts := awaitMbinFavourites(t, owner, entry.ID, 1)

	if counts.Downvotes != 0 {
		t.Errorf("Mbin entry %d downvotes after a delivered native downvote with downvotes disabled = %d, want 0 (P pin, gap mbin-outbound-dislike-silently-dropped)", entry.ID, counts.Downvotes)
	}
}

// TestMbin_CommentAndVotesOnNativePostDropped: Mbin bots' interactions with a
// native post Mbin accepted reach Tidepool bare, not through the magazine's
// Announce, and none is counted or bridged. Each is awaited as its own inbox
// event (actor the bot, object the comment or the post) and its drop is
// checked before the next.
//   - A bot comment is a bare Create{Note} signed by the bot (mbin
//     src/MessageHandler/ActivityPub/Outbox/CreateHandler.php:56-76): dropped
//     as bare content (internal/ingest/handler.go:571-576), ContentBareDropped
//     +>=1, no comment record. Gap mbin-bare-create-comment-dropped.
//   - A bot favourite is a bare Like (mbin
//     src/MessageHandler/ActivityPub/Outbox/LikeHandler.php:54-80): dropped as
//     a bare vote (internal/ingest/handler.go:346-347), VoteBareDropped +>=1,
//     the post's aggregates stay 0/0. Gap mbin-favourite-like-bare-dropped.
//   - A bot upvote (Mbin's boost) is an Announce signed by the bot (mbin
//     src/MessageHandler/ActivityPub/Outbox/AnnounceHandler.php:61-113):
//     skipped as an "announce from actor we do not follow"
//     (internal/ingest/handler.go:401), the aggregates still 0/0. Gap
//     mbin-boost-person-announce-skipped.
func TestMbin_CommentAndVotesOnNativePostDropped(t *testing.T) {
	if !peerRunsScenario(t) {
		return
	}
	h := newHarness(t)
	db := openTidepoolDB(t)
	_, _, _, postURI, _, entry := setupMbinNativePost(t, h, "cvd")
	nativeAPID := mbinLaneNativeObjectAPID(postURI)
	botName := h.uniqueName(t, "cvdb")
	bot := h.mbin(t).RegisterMbinUser(t, botName)
	botAPID := mbinUserAPID(botName)
	requireVoteAggregates(t, h, postURI, 0, 0, "before the bot's votes")

	// The comment: a bare Create{Note}.
	l := h.newListener(t, cursorNow(), colComment)
	droppedBefore := contentBareDropped(t, h)
	since := time.Now()
	before := lastInboxEventID(t, db)
	content := "a bot comment on a native post " + h.suffix
	comment := bot.CreateComment(t, entry.ID, 0, content)
	create := awaitInboxEventFrom(t, db, before, botAPID, comment.APID)
	if create.Type != "Create" {
		t.Errorf("the bot's comment reached Tidepool as %s, want a bare Create (gap mbin-bare-create-comment-dropped)", create.Type)
	}
	awaitInboxEventProcessed(t, db, create.ActivityID)
	awaitTidepoolLogLine(t, since, "bare content drop of the bot's comment",
		`msg="dropping bare content"`, "activity="+create.ActivityID)
	if got := contentBareDropped(t, h) - droppedBefore; got < 1 {
		t.Errorf("ContentBareDropped rose by %d over the bot's comment, want at least 1 (P pin, gap mbin-bare-create-comment-dropped)", got)
	}
	for _, ev := range l.drain(negativeWindow) {
		if ev.Commit == nil || ev.Commit.Collection != colComment {
			continue
		}
		if got, _ := fieldOf(ev.Commit.Record, "content"); got == content {
			t.Errorf("the bot's bare comment bridged (P pin, gap mbin-bare-create-comment-dropped): %s", ev)
		}
	}

	// The favourite: a bare Like.
	votesBefore := voteBareDropped(t, h)
	since = time.Now()
	before = lastInboxEventID(t, db)
	bot.FavouriteEntry(t, entry.ID)
	like := awaitInboxEventFrom(t, db, before, botAPID, nativeAPID)
	if like.Type != "Like" {
		t.Errorf("the bot's favourite reached Tidepool as %s, want a bare Like (gap mbin-favourite-like-bare-dropped)", like.Type)
	}
	awaitInboxEventProcessed(t, db, like.ActivityID)
	awaitTidepoolLogLine(t, since, "bare vote drop of the bot's favourite",
		`msg="dropping a bare vote"`, "activity="+like.ActivityID)
	if got := voteBareDropped(t, h) - votesBefore; got < 1 {
		t.Errorf("VoteBareDropped rose by %d over the bot's favourite, want at least 1 (P pin, gap mbin-favourite-like-bare-dropped)", got)
	}
	requireVoteAggregates(t, h, postURI, 0, 0, "after the bot's favourite (P pin, gap mbin-favourite-like-bare-dropped)")

	// The upvote: an Announce signed by the bot.
	since = time.Now()
	before = lastInboxEventID(t, db)
	bot.VotePost(t, entry.ID, 1)
	boost := awaitInboxEventFrom(t, db, before, botAPID, nativeAPID)
	if boost.Type != "Announce" {
		t.Errorf("the bot's upvote reached Tidepool as %s, want an Announce from the bot (gap mbin-boost-person-announce-skipped)", boost.Type)
	}
	awaitInboxEventProcessed(t, db, boost.ActivityID)
	awaitInboxSkipLogged(t, since, "skip of the bot's Announce", boost.ActivityID,
		"announce from actor we do not follow: "+botAPID)
	requireVoteAggregates(t, h, postURI, 0, 0, "after the bot's upvote (P pin, gap mbin-boost-person-announce-skipped)")
}

// requireMbinModTrashOfNativePostIgnored is TestModeration_PeerModRemovesNativePost
// on the mbin lane (mod_removes_native_post). The magazine's moderator trashes
// the native entry; Mbin sends a bare Delete{Tombstone} signed by the
// moderator, its object the native post's id (mbin
// src/Service/ActivityPub/Wrapper/DeleteWrapper.php:32-62, :98-106). A bare
// Delete may come only from the target's own authority, so Tidepool skips it
// as cross-authority (internal/ingest/consent.go:992): the native post's
// acceptance stays and no removal record is written. P pin, gap
// mbin-mod-removal-cross-host-ignored.
func requireMbinModTrashOfNativePostIgnored(t *testing.T, h *harness, moderator *mbinClient, magazine lemmyCommunity, communityDID, title, postURI string) {
	t.Helper()
	db := openTidepoolDB(t)
	digest := subjectRKey(postURI)
	nativeAPID := mbinLaneNativeObjectAPID(postURI)
	moderatorAPID := moderator.ActorAPID(t)
	entry := awaitMbinEntry(t, moderator, magazine.ID, title)

	since := time.Now()
	before := lastInboxEventID(t, db)
	moderator.TrashEntry(t, entry.ID)
	del := awaitInboxEventFrom(t, db, before, moderatorAPID, nativeAPID)
	if del.Type != "Delete" {
		t.Errorf("the moderator's trash reached Tidepool as %s, want a bare Delete (gap mbin-mod-removal-cross-host-ignored)", del.Type)
	}
	awaitInboxEventProcessed(t, db, del.ActivityID)
	awaitInboxSkipLogged(t, since, "cross-authority skip of the moderator's Delete", del.ActivityID,
		"delete of "+nativeAPID+" signed by cross-authority actor "+moderatorAPID)

	deadline := time.Now().Add(negativeWindow)
	for time.Now().Before(deadline) {
		if _, found := h.bridgeGetRecord(t, communityDID, colAcceptance, digest); !found {
			t.Fatalf("the native post's acceptance is gone after the Mbin moderator's trash, want it kept (P pin, gap mbin-mod-removal-cross-host-ignored)")
		}
		if _, found := h.bridgeGetRecord(t, communityDID, colRemoval, digest); found {
			t.Fatalf("a removal record of the native post was written after the Mbin moderator's trash, want none (P pin, gap mbin-mod-removal-cross-host-ignored)")
		}
		time.Sleep(time.Second)
	}
}

// TestMbin_BareModerationIgnored: an Mbin moderator's actions on a bridged
// (pinned, backfilled) bot entry reach Tidepool bare, signed by the
// moderator, and none is a community decision Tidepool records. Each is
// awaited as its own inbox event (actor, object) and checked before the next.
//   - Lock: a bare Lock (mbin src/MessageHandler/ActivityPub/Outbox/
//     LockHandler.php:80-89), skipped "unsupported activity type Lock"
//     (internal/ingest/handler.go:349); no lock is recorded. Gap
//     mbin-lock-bare-ignored.
//   - Magazine ban of the author: a bare Block, object the author, target the
//     magazine (mbin src/Service/ActivityPub/ActivityJsonBuilder.php:461-493,
//     Outbox/BlockHandler.php:77-97), skipped with directBlockIgnoredReason
//     (internal/ingest/moderation.go:129-130); no community_bans row. Gap
//     mbin-magazine-ban-bare-ignored.
//   - Site ban of the author by the admin: Mbin sends a Block with target the
//     instance (mbin src/EventSubscriber/Instance/InstanceBanSubscriber.php:
//     26-31, Outbox/BlockHandler.php:99-111) to the subscribers of the local
//     magazines the author posted threads to (mbin
//     src/Service/UserManager.php:545-549), the bridge among them; no
//     removeData, so it is not a home site ban and is skipped the same way;
//     the bridged entry stays. Gap mbin-instance-ban-ignored.
//   - Trash by the moderator: a bare Delete{Tombstone} signed by the
//     moderator, same host as the entry (mbin
//     src/Service/ActivityPub/Wrapper/DeleteWrapper.php:32-62, :98-106).
//     Today Tidepool treats it as the author's own delete (unit row
//     mbin/mod/same_host_delete): the post record is deleted and no removal
//     record is written. Gap mbin-mod-delete-same-host-treated-as-self-delete.
func TestMbin_BareModerationIgnored(t *testing.T) {
	if !peerRunsScenario(t) {
		return
	}
	h := newHarness(t)
	db := openTidepoolDB(t)
	owner, magazine := setupMbinMagazine(t, h, "bmi")
	ownerAPID := owner.ActorAPID(t)
	authorName := h.uniqueName(t, "bmia")
	author := h.mbin(t).RegisterMbinUser(t, authorName)
	authorAPID := mbinUserAPID(authorName)

	title := "moderated pinned entry " + h.suffix
	pinned := author.CreatePost(t, magazine.ID, title, "an Mbin moderator acts on it "+h.suffix)
	owner.PinEntry(t, pinned.ID)

	l := h.newListener(t, cursorNow(), colPostV2, colAcceptance, colRemoval)
	sub := subscribeMbinMagazine(t, h, magazine)
	postEv := awaitBridgedPost(l, title)
	authorDID := postEv.Did
	postURI := postEv.atURI()
	digest := subjectRKey(postURI)
	l.await("the pinned post's acceptance", func(e *jsEvent) bool {
		return e.Did == sub.DID && e.Commit.Collection == colAcceptance && e.Commit.Operation == opCreate &&
			e.Commit.RKey == digest
	})

	// The lock: a bare Lock.
	since := time.Now()
	before := lastInboxEventID(t, db)
	owner.LockEntry(t, pinned.ID)
	lock := awaitInboxEventFrom(t, db, before, ownerAPID, pinned.APID)
	if lock.Type != "Lock" {
		t.Errorf("the moderator's lock reached Tidepool as %s, want a bare Lock (gap mbin-lock-bare-ignored)", lock.Type)
	}
	awaitInboxEventProcessed(t, db, lock.ActivityID)
	awaitInboxSkipLogged(t, since, "skip of the moderator's Lock", lock.ActivityID, "unsupported activity type Lock")
	var locks int
	if err := db.QueryRowContext(t.Context(),
		`SELECT COUNT(*) FROM object_moderation WHERE at_uri = $1 AND locked_at IS NOT NULL`, postURI).Scan(&locks); err != nil {
		t.Fatalf("read the lock state of %s: %v", postURI, err)
	}
	if locks != 0 {
		t.Errorf("%s holds %d standing locks after the moderator's bare Lock, want 0 (P pin, gap mbin-lock-bare-ignored)", postURI, locks)
	}

	// The magazine ban: a bare Block from the moderator.
	since = time.Now()
	before = lastInboxEventID(t, db)
	owner.BanFromMagazine(t, magazine.ID, authorName, "magazine ban "+h.suffix)
	magazineBan := awaitInboxEventFrom(t, db, before, ownerAPID, authorAPID)
	if magazineBan.Type != "Block" {
		t.Errorf("the moderator's magazine ban reached Tidepool as %s, want a bare Block (gap mbin-magazine-ban-bare-ignored)", magazineBan.Type)
	}
	awaitInboxEventProcessed(t, db, magazineBan.ActivityID)
	awaitInboxSkipLogged(t, since, "skip of the magazine ban", magazineBan.ActivityID, mbinDirectBlockReason)
	requireNoCommunityBan(t, db, sub.DID, authorDID, "after the magazine ban (P pin, gap mbin-magazine-ban-bare-ignored)")

	// The site ban: a Block from the admin with target the instance.
	admin := h.mbin(t)
	adminAPID := admin.ActorAPID(t)
	since = time.Now()
	before = lastInboxEventID(t, db)
	admin.BanFromSite(t, authorName, "site ban "+h.suffix)
	siteBan := awaitInboxEventFrom(t, db, before, adminAPID, authorAPID)
	if siteBan.Type != "Block" {
		t.Errorf("the admin's site ban reached Tidepool as %s, want a Block (gap mbin-instance-ban-ignored)", siteBan.Type)
	}
	awaitInboxEventProcessed(t, db, siteBan.ActivityID)
	awaitInboxSkipLogged(t, since, "skip of the site ban", siteBan.ActivityID, mbinDirectBlockReason)
	requireNoCommunityBan(t, db, sub.DID, authorDID, "after the site ban (P pin, gap mbin-instance-ban-ignored)")
	record, found := h.bridgeGetRecord(t, authorDID, colPostV2, postEv.Commit.RKey)
	if !found {
		t.Fatalf("the bridged post %s is gone after the site ban of its author, want it kept (P pin, gap mbin-instance-ban-ignored)", postURI)
	}
	if got := stringAt(t, record.Value, "title"); got != title {
		t.Errorf("the bridged post's title after the site ban = %q, want %q", got, title)
	}
	if _, found := h.bridgeGetRecord(t, sub.DID, colAcceptance, digest); !found {
		t.Errorf("the bridged post's acceptance is gone after the site ban of its author, want it kept (P pin, gap mbin-instance-ban-ignored)")
	}

	// The trash: a bare Delete from the moderator, same host as the entry.
	before = lastInboxEventID(t, db)
	owner.TrashEntry(t, pinned.ID)
	trash := awaitInboxEventFrom(t, db, before, ownerAPID, pinned.APID)
	if trash.Type != "Delete" {
		t.Errorf("the moderator's trash reached Tidepool as %s, want a bare Delete (gap mbin-mod-delete-same-host-treated-as-self-delete)", trash.Type)
	}
	awaitInboxEventProcessed(t, db, trash.ActivityID)
	l.await("delete of the trashed post (P pin, gap mbin-mod-delete-same-host-treated-as-self-delete)", func(e *jsEvent) bool {
		return e.Commit.Collection == colPostV2 && e.Commit.Operation == opDelete &&
			e.Did == authorDID && e.Commit.RKey == postEv.Commit.RKey
	})
	h.awaitRecordGone(t, authorDID, colPostV2, postEv.Commit.RKey, "the trashed post (P pin, gap mbin-mod-delete-same-host-treated-as-self-delete)")
	for _, ev := range l.drain(negativeWindow) {
		if ev.Commit != nil && ev.Commit.Collection == colRemoval && ev.Commit.Operation == opCreate && ev.Commit.RKey == digest {
			t.Errorf("a removal record was written for the trashed post, want none: Tidepool treats the same-host moderator Delete as a self-delete (P pin, gap mbin-mod-delete-same-host-treated-as-self-delete): %s", ev)
		}
	}
	if _, found := h.bridgeGetRecord(t, sub.DID, colRemoval, digest); found {
		t.Errorf("the community holds a removal record for the trashed post, want none (P pin, gap mbin-mod-delete-same-host-treated-as-self-delete)")
	}
}

// requireNoCommunityBan fails if Tidepool holds a community_bans row for
// subjectDID in communityDID.
func requireNoCommunityBan(t *testing.T, db *sql.DB, communityDID, subjectDID, context string) {
	t.Helper()
	var n int
	if err := db.QueryRowContext(t.Context(),
		`SELECT COUNT(*) FROM community_bans WHERE community_did = $1 AND subject_did = $2`, communityDID, subjectDID).Scan(&n); err != nil {
		t.Fatalf("read the bans of %s in %s: %v", subjectDID, communityDID, err)
	}
	if n != 0 {
		t.Errorf("%d community_bans rows for %s in %s %s, want 0", n, subjectDID, communityDID, context)
	}
}

// mbinDirectBlockReason is directBlockIgnoredReason (internal/ingest/
// moderation.go:129-130), the skip for a directly delivered Block that is not
// a home site ban with removeData.
const mbinDirectBlockReason = "a directly delivered Block other than a home site ban with removeData authorizes nothing here"
