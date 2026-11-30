package ingest

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ipfs/go-cid"
	"github.com/lib/pq"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/errors"
	"tidepool/internal/materialize"
	"tidepool/internal/store"
)

// Lemmy 1.0.0-beta.3 ids used by the fixtures in testdata/lemmy-1.0.0-beta.3
// (see its MANIFEST.md; upstream ~/Code/lemmy-1.0 at dff7956). Actors are
// /c/<name>, /u/<name> and the Feed /m/<name>; posts are /post/<id>.
const (
	lemmy10GroupID  = "https://lemmy10.test/c/tech"
	lemmy10Outbox   = "https://lemmy10.test/c/tech/outbox"
	lemmy10AliceID  = "https://lemmy10.test/u/alice"
	lemmy10FeedID   = "https://lemmy10.test/m/tech"
	lemmy10Post     = "https://lemmy10.test/post/1"
	lemmy10Activity = "https://lemmy10.test/activities/"
)

// lemmy10Peer's announced post is the community's Announce{Create{Page}} of
// alice's /post/1 "test post" (PRD lemmy10_create_page_in_community). Its
// Group is sensitive:false and its Accept's inner Follow keeps Lemmy's own
// to = [the community] (lemmy-1.0 crates/apub/activities/src/following/
// accept.rs:23-33 nests the Follow it received). The outbox is
// group_outbox.json: two Announce{Create{Page}} with no replies collection
// (crates/apub/apub/src/collections/community_outbox.rs:36-82).
var lemmy10Peer = peerFixtures{
	dir:             "lemmy-1.0.0-beta.3",
	host:            "lemmy10.test",
	groupID:         lemmy10GroupID,
	groupName:       "tech",
	outbox:          lemmy10Outbox,
	aliceID:         lemmy10AliceID,
	mediaPaths:      []string{"lemmy10.test/pictrs/"},
	announceFixture: "in_announce_create_page.json",
	linkPost:        lemmy10Post,
	linkTitle:       "test post",
	linkAnnounceID:  lemmy10Activity + "announce/create/7e1a0c2e-0000-4000-8000-000000000101",
	outboxFixture:   "group_outbox.json",
	outboxPosts: map[string]string{
		"https://lemmy10.test/post/4": "outbox test",
		"https://lemmy10.test/post/5": "another outbox test",
	},
	acceptInnerTo:   []any{lemmy10GroupID},
	groupUnlabelled: true,
}

// lemmy10Group: Lemmy 1.0's community actor (lemmy-1.0 crates/apub/objects/
// src/protocol/group.rs:25-73) with sensitive:false and the 1.0-only keys
// description (:37, the short description), language and tag
// (CommunityPostTag, protocol/tags.rs:60-77) becomes the community profile,
// unlabelled. The profile description is the short `description`
// "A description of tech." (objects/community.rs:127-129), not the sidebar
// in summary/source (group.rs:36-43); lemmy10/materialize/short_description
// owns the sidebar's exclusion and fallback.
func lemmy10Group(t *testing.T) {
	doc := lemmy10Peer.fixture(t, "actor_group.json")
	for _, key := range []string{"description", "language", "tag", "postingRestrictedToMods", "featured"} {
		require.Contains(t, doc, key, "the fixture carries Lemmy 1.0's key %s", key)
	}
	require.Equal(t, "CommunityPostTag", doc["tag"].([]any)[0].(map[string]any)["type"])
	peerGroupActor(t, lemmy10Peer, "Tech", "A description of tech.")
}

// lemmy10ProfileUpdate: a moderator's community edit is Announce{Update{Group}}
// from the community, the Update by the moderator (lemmy-1.0 crates/apub/
// activities/src/community/update.rs:32-50). It reaches applyProfileUpdate
// (internal/ingest/handler.go:544-548) and the profile takes the new name and
// sidebar.
//
// The Announce is signed by the community, the updated actor itself, so
// applyProfileUpdate hands the EMBEDDED Group to the materializer and does
// not re-fetch it (internal/ingest/consent.go:90-95). The origin serves a
// different document here, so a switch to always re-fetching shows up as
// its name. The embedded copy's rendered summary is also replaced, so only
// its markdown source (internal/materialize/actors.go:805-813) yields
// "updated 2".
func lemmy10ProfileUpdate(t *testing.T) {
	h := newHarness(t)
	group := subscribePeer(t, h, lemmy10Peer)
	require.Equal(t, "Tech", h.communityProfileOf(t, lemmy10GroupID)["displayName"])

	announce := lemmy10Peer.fixture(t, "in_announce_update_group.json")
	edited := announce["object"].(map[string]any)["object"].(map[string]any)
	require.Equal(t, "updated 2", edited["source"].(map[string]any)["content"])
	edited["summary"] = "<p>Rendered summary only.</p>\n"
	origin := deepCopyJSON(t, edited)
	origin["name"] = "Origin copy"
	origin["summary"] = "<p>origin sidebar</p>\n"
	origin["source"] = map[string]any{"content": "origin sidebar", "mediaType": "text/markdown"}
	h.serveActorDoc(lemmy10GroupID, origin, &group.key.PublicKey)

	require.Equal(t, http.StatusAccepted, h.deliver(group, announce))
	h.drain()

	profile := h.communityProfileOf(t, lemmy10GroupID)
	assert.Equal(t, "The Updated Community", profile["displayName"],
		"the community-signed Update's embedded Group is used, not the origin's copy")
	assert.Contains(t, profile["description"], "updated 2", "the description comes from the embedded Group's markdown source")
	assert.NotContains(t, profile["description"], "Rendered summary only")
	assert.NotContains(t, profile["description"], "origin sidebar")
	lemmy10Peer.assertGroupLabels(t, profile)
	h.requireProcessed(t, announce["id"].(string))
}

// lemmy10RejectFollow: Lemmy 1.0's Reject of the bridge's Follow (lemmy-1.0
// crates/apub/activities/src/following/reject.rs:23-33, nesting the received
// Follow with to = [the community]) moves the pending community to `rejected`
// and logs a Warn naming it and its prior state. Chunk 30 added the state; this
// was a P pin (lemmy10-communities-reject-state-none) while a Reject read as
// none.
func lemmy10RejectFollow(t *testing.T) {
	h := newHarness(t)
	var followID string
	group := subscribePeer(t, h, lemmy10Peer, leaveFollowPending(&followID))

	reject := lemmy10Peer.fixture(t, "in_reject_follow.json")
	// Fixture preconditions, not Tidepool behaviour: the snapshot's Reject
	// shape checked against the test's constants before delivery.
	require.Equal(t, []any{h.service.ID}, reject["to"])
	inner := reject["object"].(map[string]any)
	require.Equal(t, []any{lemmy10GroupID}, inner["to"], "Lemmy's nested Follow keeps to = [the community]")
	require.Equal(t, h.service.ID, inner["actor"])
	require.Equal(t, lemmy10GroupID, inner["object"])
	inner["id"] = followID

	require.Equal(t, http.StatusAccepted, h.deliver(group, reject))
	h.drain()

	community, err := h.communities.GetByAPGroupID(context.Background(), lemmy10GroupID)
	require.NoError(t, err)
	assert.Equal(t, store.FollowStateRejected, community.FollowState,
		"a Reject of the outstanding Follow moves the community to rejected")
	assert.True(t, hasLogRecord(h.logs.String(), "WARN", "community follow rejected",
		map[string]string{"community": lemmy10GroupID, "prior_state": "pending"}),
		"the reject logs a Warn naming the community and its prior state; logs:\n%s", h.logs.String())
	h.requireProcessed(t, reject["id"].(string))
}

// lemmy10FeedIgnored: Lemmy 1.0's multi-community Feed (lemmy-1.0 crates/apub/
// objects/src/protocol/multi_community.rs:20-45) is not an actor Tidepool
// bridges (internal/ap IsActor rejects it). A user's Follow{Feed}
// (activities/src/following/follow.rs:31-44) and the owner's bare
// Update{Feed} (activities/src/protocol/community/update.rs:27 Either<Group,
// Feed>, sent bare to the Feed's followers by community/update.rs:61-78) are
// processed as named skips: no community, no actor, no mapping. A Follow
// from a remote user is not an activity the bridge handles ("unsupported
// activity type Follow", internal/ingest/handler.go:325); a bare Update of a
// non-actor object is dropBareContent's skip (handler.go:519-525).
func lemmy10FeedIgnored(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	alice := h.newRemoteActor(lemmy10AliceID, lemmy10Peer.fixture(t, "actor_person.json"))
	h.serveObjectIRI(lemmy10FeedID, lemmy10Peer.fixture(t, "actor_feed.json"))

	for _, c := range []struct{ fixture, reason string }{
		{"in_follow_feed.json", "unsupported activity type Follow"},
		{"in_update_feed.json", mbinBareContentReason},
	} {
		activity := h.deliverPeer(t, lemmy10Peer, alice, c.fixture)
		id := activity["id"].(string)
		h.requireProcessed(t, id)
		assert.Equal(t, strconv.Quote("materialize: skipped "+id+": "+c.reason), skipReasonFor(t, h, id, ""),
			"%s: the skip reason", c.fixture)
	}

	_, err := h.communities.GetByAPGroupID(ctx, lemmy10FeedID)
	assert.True(t, errors.IsNotFound(err), "the Feed is not a community, got %v", err)
	_, err = h.actors.GetByAPActorID(ctx, lemmy10FeedID)
	assert.True(t, errors.IsNotFound(err), "the Feed is not minted, got %v", err)
	_, err = h.objects.GetByAPID(ctx, lemmy10FeedID)
	assert.True(t, errors.IsNotFound(err), "the Feed is not mapped, got %v", err)
	assert.Empty(t, h.firehoseOps(), "nothing is written")
}

// lemmy10RebackfillStable: Lemmy 1.0's outbox ids are deterministic: each
// Announce id derives from its Create id (lemmy-1.0 crates/apub/apub/src/
// collections/community_outbox.rs:70, activities/src/lib.rs:114-136), the
// Create id from the post (create_or_update/post.rs:52-57). Walking the same
// outbox twice, the second walk forced past the freshness check
// (internal/ingest/backfill.go:291), writes nothing new and keeps every rkey.
//
// Two paths keep an rkey: the rkey is DeterministicTID(published, id)
// (internal/repo/tid.go:66-82, materialize/materializer.go:731-740), and an
// already-mapped post reuses its mapping's rkey (materialize/posts.go:104-105).
// The first walk's rkeys are checked against TIDs derived by hand: published
// has microseconds, so the TID is base32-sortable of
// (unix micros << 10) | (sha256(id)[0:2] & 0x3FF). The mapping_keeps_rkey
// half moves /post/4's published time before the second walk, which derives
// another TID (3mvsoicoc37qv), so only the mapping keeps the rkey.
func lemmy10RebackfillStable(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	subscribePeer(t, h, lemmy10Peer)
	servePeerOutbox(t, h, lemmy10Peer, "group_outbox.json")
	backfill := newBackfill(t, h, 50)

	community, err := h.communities.GetByAPGroupID(ctx, lemmy10GroupID)
	require.NoError(t, err)
	require.NoError(t, backfill.Run(ctx, community, true), "backfill log:\n%s", h.logs.String())
	rkeys := map[string]string{}
	for id, title := range lemmy10Peer.outboxPosts {
		mapping, record := h.postRecord(t, id)
		assert.Equal(t, materialize.CollectionPostV2, mapping.Collection)
		assert.Equal(t, title, record["title"])
		assert.Equal(t, lemmy10OutboxRKeys[id], mapping.RKey, "%s's rkey is the TID its published time and id derive", id)
		rkeys[id] = mapping.RKey
	}
	opsBefore := h.firehoseOps()

	community, err = h.communities.GetByAPGroupID(ctx, lemmy10GroupID)
	require.NoError(t, err)
	require.NotNil(t, community.LastBackfillAt, "the first walk completed")
	require.NoError(t, backfill.Run(ctx, community, true), "backfill log:\n%s", h.logs.String())
	require.GreaterOrEqual(t, h.hitCountIRI(lemmy10Outbox), 2, "the second walk fetched the outbox again")

	for id, rkey := range rkeys {
		mapping, _ := h.postRecord(t, id)
		assert.Equal(t, rkey, mapping.RKey, "%s keeps its rkey", id)
	}
	assert.Equal(t, opsBefore, h.firehoseOps(), "the second walk writes nothing")

	t.Run("mapping_keeps_rkey", func(t *testing.T) {
		const post4 = "https://lemmy10.test/post/4"
		h := newHarness(t)
		ctx := context.Background()
		subscribePeer(t, h, lemmy10Peer)
		servePeerOutbox(t, h, lemmy10Peer, "group_outbox.json")
		backfill := newBackfill(t, h, 50)
		community, err := h.communities.GetByAPGroupID(ctx, lemmy10GroupID)
		require.NoError(t, err)
		require.NoError(t, backfill.Run(ctx, community, true), "backfill log:\n%s", h.logs.String())
		mapping, _ := h.postRecord(t, post4)
		require.Equal(t, lemmy10OutboxRKeys[post4], mapping.RKey)

		outbox := lemmy10Peer.fixture(t, "group_outbox.json")
		page := outbox["orderedItems"].([]any)[1].(map[string]any)["object"].(map[string]any)["object"].(map[string]any)
		require.Equal(t, post4, page["id"])
		page["published"] = "2026-09-18T17:20:05.763109Z"
		h.serveObjectIRI(lemmy10Outbox, outbox)

		community, err = h.communities.GetByAPGroupID(ctx, lemmy10GroupID)
		require.NoError(t, err)
		require.NoError(t, backfill.Run(ctx, community, true), "backfill log:\n%s", h.logs.String())
		require.GreaterOrEqual(t, h.hitCountIRI(lemmy10Outbox), 2, "the second walk fetched the outbox again")
		mapping, _ = h.postRecord(t, post4)
		assert.Equal(t, lemmy10OutboxRKeys[post4], mapping.RKey, "%s keeps its rkey through its stored mapping", post4)
	})
}

// lemmy10OutboxRKeys are the rkeys DeterministicTID derives for
// group_outbox.json's posts, computed by hand (see lemmy10RebackfillStable):
// /post/4 published 2026-09-18T17:19:05.763109Z, clock id 731; /post/5
// published 2026-09-18T17:19:45.895163Z, clock id 517.
var lemmy10OutboxRKeys = map[string]string{
	"https://lemmy10.test/post/4": "3mvsogjhad7qv",
	"https://lemmy10.test/post/5": "3mvsohppxrvk7",
}

// lemmy10DiscoverableFalse pins that a Lemmy 1.0 Unlisted community, whose
// Group carries discoverable:false (lemmy-1.0 crates/apub/objects/src/objects/
// community.rs:148) and no endpoints (:138), is subscribed and its posts are
// bridged. PRD §7 Q2: discoverable:false is a search preference and only the
// operator subscribes (internal/ingest/follow.go:217-220), so this is intended.
// P pin (Q2); gap lemmy10-consent-unlisted-discoverable-ignored.
func lemmy10DiscoverableFalse(t *testing.T) {
	h := newHarness(t)
	// With no endpoints.sharedInbox, the Follow goes to the Group's inbox, which
	// in 1.0 is the instance-wide /inbox (lemmy-1.0 crates/api/api_utils/src/
	// utils.rs:837-840, migration 2025-08-01-000012_no-individual-inboxes).
	// The Group's own path is captured too, so a Follow sent there is
	// delivered and fails the inboxURLs assertion rather than the subscribe.
	h.captureInboxAt("lemmy10.test/inbox")
	h.captureInboxAt("lemmy10.test/c/tech/inbox")
	doc := lemmy10Peer.fixture(t, "actor_group_discoverable_false.json")
	require.Equal(t, false, doc["discoverable"])
	require.NotContains(t, doc, "endpoints")
	group := subscribePeer(t, h, lemmy10Peer, withGroupDocument(doc))
	h.mu.Lock()
	inboxURLs := append([]string(nil), h.inboxURLs...)
	h.mu.Unlock()
	assert.Equal(t, []string{"https://lemmy10.test/inbox"}, inboxURLs, "the Follow is POSTed to the Group's inbox, Lemmy 1.0's /inbox")
	h.newRemoteActor(lemmy10AliceID, lemmy10Peer.fixture(t, "actor_person.json"))

	announce := h.deliverPeer(t, lemmy10Peer, group, "in_announce_create_page.json")

	h.requireProcessed(t, announce["id"].(string))
	_, record := h.postRecord(t, lemmy10Post)
	assert.Equal(t, "test post", record["title"], "P pin (Q2): the discoverable:false community's post is bridged")
	community, err := h.communities.GetByAPGroupID(context.Background(), lemmy10GroupID)
	require.NoError(t, err)
	assert.Equal(t, store.FollowStateAccepted, community.FollowState)
}

// lemmy10UnlistedNoAccept: Lemmy 1.0 records a remote follower of an
// Unlisted community (Group discoverable:false) as Accepted but sends
// AcceptFollow only for a Public one (lemmy-1.0 crates/apub/activities/src/
// following/follow.rs:124-136), so our Follow is never answered. The first
// Announce the Group delivers is the acceptance: the community is accepted
// and backfilled once, the announced post is bridged, and a native post into
// the community is admitted. R row (G12, Q10); gap
// lemmy10-communities-unlisted-follow-never-accepted.
func lemmy10UnlistedNoAccept(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	doc := lemmy10Peer.fixture(t, "actor_group_discoverable_false.json")
	require.Equal(t, false, doc["discoverable"])
	var followID string
	group := subscribePeer(t, h, lemmy10Peer, withGroupDocument(doc), leaveFollowPending(&followID))
	h.newRemoteActor(lemmy10AliceID, lemmy10Peer.fixture(t, "actor_person.json"))
	backfillsBefore := h.backfills.count()

	announce := h.deliverPeer(t, lemmy10Peer, group, "in_announce_create_page.json")

	community, err := h.communities.GetByAPGroupID(ctx, lemmy10GroupID)
	require.NoError(t, err)
	assert.Equal(t, store.FollowStateAccepted, community.FollowState,
		"the Group's first Announce accepts the Follow it never answered")
	assert.Equal(t, 1, h.backfills.count()-backfillsBefore, "the acceptance backfills the community once")
	h.requireProcessed(t, announce["id"].(string))
	if mapping, err := h.objects.GetByAPID(ctx, lemmy10Post); assert.NoError(t, err, "the announced post is bridged") {
		record, _, err := h.manager.GetRecord(ctx, mapping.DID, mapping.Collection, mapping.RKey)
		require.NoError(t, err)
		assert.Equal(t, "test post", record["title"])
	}

	native := newNativeSide(t, h)
	require.NoError(t, native.dispatcher.HandleEvent(ctx,
		mtPostEventBy(t, mtAuthorDID, mtPostRKey, community.DID, "create", mtPostRev, mtPostCID, mtTimeUS)))
	status, code := admissionFor(t, h.db, community.DID, mtPostATURI)
	assert.Equal(t, "accepted", status, "a native post into the community is admitted (decision %q)", code)
	assert.Equal(t, "", code)
}

// lemmy10Person: (a) Lemmy 1.0's Person (lemmy-1.0 crates/apub/objects/src/
// protocol/person.rs:24-53) authoring an announced post is bridged under
// Lemmy's username. (b) Lemmy 1.0 rejects a remote Person whose inbox or
// outbox is on another domain than its id (objects/src/objects/person.rs:
// 137-139). A native author's persona document, as the user origin serves it
// (internal/personas/serving.go:318-340), keeps both on the persona's host.
func lemmy10Person(t *testing.T) {
	t.Run("bridged_author", func(t *testing.T) {
		h := newHarness(t)
		deliverPeerLinkPost(t, h, lemmy10Peer, "actor_person.json")

		_, record := h.postRecord(t, lemmy10Post)
		assert.Equal(t, "test post", record["title"])
		assert.Equal(t, map[string]any{
			"apId":        lemmy10AliceID,
			"instance":    "lemmy10.test",
			"handle":      "alice",
			"displayName": "Alice",
		}, record["originalAuthor"])
		actor, err := h.actors.GetByAPActorID(context.Background(), lemmy10AliceID)
		require.NoError(t, err)
		assert.Equal(t, store.ActorTypePerson, actor.ActorType)
		assert.Equal(t, store.ConsentStateOK, actor.ConsentState)
	})
	t.Run("persona_same_domain", func(t *testing.T) {
		h := newHarness(t)
		peerNativePost(t, h, lemmy10Peer)
		personaID := mtUserOrigin + "/ap/actor/" + mtAuthorDID

		req := httptest.NewRequest(http.MethodGet, personaID, nil)
		req.Header.Set("Accept", ap.ContentTypeActivityJSON)
		rec := httptest.NewRecorder()
		h.mux.ServeHTTP(rec, req)
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())

		var doc map[string]any
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &doc))
		assert.Equal(t, personaID, doc["id"])
		assert.Equal(t, "Person", doc["type"])
		for _, key := range []string{"inbox", "outbox"} {
			value, ok := doc[key].(string)
			require.True(t, ok, "Lemmy's Person requires %s", key)
			parsed, err := url.Parse(value)
			require.NoError(t, err)
			assert.Equal(t, "coves.social", parsed.Host, "%s is on the persona's own host", key)
		}
		assert.Equal(t, "https://coves.social/ap/inbox", doc["inbox"])
		assert.Equal(t, personaID+"/outbox", doc["outbox"])
	})
}

// lemmy10DeletePerson: Lemmy 1.0's account deletion is a bare
// Delete{object: the person} with removeData:true signed by the person
// (lemmy-1.0 crates/apub/activities/src/deletion/mod.rs:150-170). The deleted
// actor's URL then answers with a Tombstone: the fixture is the e2e lemmy10
// lane's account_deletion capture (410, application/activity+json; crates/
// apub/apub/src/http/person.rs:19-25), served here with that status. The inbox accepts
// the self-Delete on the origin's 410 (internal/ingest/inbox.go:353-457) and
// the author's bridged repo is scrubbed.
func lemmy10DeletePerson(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	group := subscribePeer(t, h, lemmy10Peer)

	key, err := ap.GenerateRSAKey()
	require.NoError(t, err)
	publicPEM, err := ap.EncodePublicKeyPEM(&key.PublicKey)
	require.NoError(t, err)
	aliceDoc := lemmy10Peer.fixture(t, "actor_person.json")
	aliceDoc["publicKey"] = map[string]any{
		"id": lemmy10AliceID + "#main-key", "owner": lemmy10AliceID, "publicKeyPem": string(publicPEM),
	}
	alive, err := json.Marshal(aliceDoc)
	require.NoError(t, err)
	tombstone := lemmy10Peer.fixtureBytes(t, "actor_tombstone_deleted_person.json")
	var gone atomic.Bool
	h.mux.HandleFunc("GET lemmy10.test/u/alice", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", ap.ContentTypeActivityJSON)
		if gone.Load() {
			w.WriteHeader(http.StatusGone)
			_, _ = w.Write(tombstone)
			return
		}
		_, _ = w.Write(alive)
	})
	alice := &remoteActor{id: lemmy10AliceID, key: key}

	h.deliverPeer(t, lemmy10Peer, group, "in_announce_create_page.json")
	mapping, _ := h.postRecord(t, lemmy10Post)

	gone.Store(true)
	del := lemmy10Peer.fixture(t, "in_delete_user.json")
	require.Equal(t, lemmy10AliceID, del["object"], "Lemmy's account delete names the person as object")
	require.Equal(t, lemmy10AliceID, del["actor"])
	require.Equal(t, true, del["removeData"])
	require.Equal(t, http.StatusAccepted, h.deliver(alice, del))
	h.drain()

	actor, err := h.actors.GetByAPActorID(ctx, lemmy10AliceID)
	require.NoError(t, err)
	assert.Equal(t, store.ConsentStateDeleted, actor.ConsentState)
	after, err := h.objects.GetByAPID(ctx, lemmy10Post)
	require.NoError(t, err)
	assert.True(t, after.IsDeleted(), "the deleted account's post mapping is tombstoned")
	_, _, err = h.manager.GetRecord(ctx, mapping.DID, mapping.Collection, mapping.RKey)
	assert.True(t, errors.IsNotFound(err), "the deleted account's post record is gone, got %v", err)
	h.requireProcessed(t, del["id"].(string))
}

// lemmy10PostsCreatePage: the community's Announce{Create{Page}} of alice's
// /post/1 (PRD lemmy10_create_page_in_community; lemmy-1.0 crates/apub/
// activities/src/community/announce.rs:82-112, create_or_update/post.rs:45-67)
// carries audience = the community (post.rs:64). The materializer takes the
// post's community from `audience` before `to`/`cc` (internal/materialize/
// posts.go:249-254), so the record names the community even when `to` names
// only Public. Lemmy also sends a compat Announce{Page} beside every
// Announce{Create{Page}} for Mastodon/Pleroma (announce.rs:123-139); it lands
// on the same record.
func lemmy10PostsCreatePage(t *testing.T) {
	t.Run("announce_create", func(t *testing.T) {
		h := newHarness(t)
		group := subscribePeer(t, h, lemmy10Peer)
		h.newRemoteActor(lemmy10AliceID, lemmy10Peer.fixture(t, "actor_person.json"))
		announce := lemmy10Peer.fixture(t, "in_announce_create_page.json")
		page := announce["object"].(map[string]any)["object"].(map[string]any)
		require.Equal(t, "test body", page["source"].(map[string]any)["content"])
		// The snapshot's HTML content is its source rendered, so either path
		// gives "test body" (internal/materialize/html.go:30-38). This copy
		// changes the HTML so only source.content does.
		page["content"] = "<p>rendered html only</p>\n"
		require.Equal(t, http.StatusAccepted, h.deliver(group, announce))
		h.drain()

		_, record := h.postRecord(t, lemmy10Post)
		assert.Equal(t, "test post", record["title"])
		assert.Equal(t, "test body", record["content"], "the body is source.content")
		lemmy10AssertCommunity(t, h, record)
		h.requireProcessed(t, lemmy10Peer.linkAnnounceID)
	})
	t.Run("audience_only", func(t *testing.T) {
		h := newHarness(t)
		group := subscribePeer(t, h, lemmy10Peer)
		h.newRemoteActor(lemmy10AliceID, lemmy10Peer.fixture(t, "actor_person.json"))
		announce := lemmy10Peer.fixture(t, "in_announce_create_page.json")
		create := announce["object"].(map[string]any)
		page := create["object"].(map[string]any)
		require.Equal(t, lemmy10GroupID, page["audience"])
		page["to"] = []any{ap.PublicAudience}
		delete(page, "cc")

		require.Equal(t, http.StatusAccepted, h.deliver(group, announce))
		h.drain()

		_, record := h.postRecord(t, lemmy10Post)
		assert.Equal(t, "test post", record["title"])
		lemmy10AssertCommunity(t, h, record)
		h.requireProcessed(t, announce["id"].(string))
	})
	t.Run("compat_announce_page", func(t *testing.T) {
		// Lemmy sends the compat copy beside the Create in no fixed order, so it
		// can arrive first: on its own it materializes the post
		// (internal/ingest/handler.go:424-426).
		first := newHarness(t)
		firstGroup := subscribePeer(t, first, lemmy10Peer)
		first.newRemoteActor(lemmy10AliceID, lemmy10Peer.fixture(t, "actor_person.json"))
		alone := first.deliverPeer(t, lemmy10Peer, firstGroup, "in_announce_page_compat.json")
		_, err := first.objects.GetByAPID(context.Background(), lemmy10Post)
		require.NoError(t, err, "the compat Announce{Page} alone materializes /post/1")
		_, record := first.postRecord(t, lemmy10Post)
		assert.Equal(t, "test post", record["title"])
		lemmy10AssertCommunity(t, first, record)
		first.requireProcessed(t, alone["id"].(string))

		h := newHarness(t)
		group, _ := deliverPeerLinkPost(t, h, lemmy10Peer, "actor_person.json")
		before, _ := h.postRecord(t, lemmy10Post)

		compat := h.deliverPeer(t, lemmy10Peer, group, "in_announce_page_compat.json")

		after, record := h.postRecord(t, lemmy10Post)
		assert.Equal(t, before.RKey, after.RKey, "the compat copy lands on the same record")
		assert.Equal(t, "test post", record["title"])
		assert.Equal(t, 1, h.firehoseOpCount(materialize.CollectionPostV2), "no second post")
		h.requireProcessed(t, compat["id"].(string))
	})
}

// lemmy10AssertCommunity checks record names the lemmy10 community's DID.
func lemmy10AssertCommunity(t *testing.T, h *harness, record map[string]any) {
	t.Helper()
	community, err := h.communities.GetByAPGroupID(context.Background(), lemmy10GroupID)
	require.NoError(t, err)
	assert.Equal(t, community.DID, record["community"], "the post is in the community its audience names")
}

// lemmy10PostsEdit: Lemmy 1.0's post edit is Announce{Update{Page}} of the
// same /post/1 with `updated` (lemmy-1.0 crates/apub/activities/src/
// create_or_update/post.rs:45-67), here renamed "test post 1". The same
// record takes the new title.
func lemmy10PostsEdit(t *testing.T) {
	peerPostsEditFrom(t, lemmy10Peer, "in_announce_update_page.json", "test post 1", "test body",
		lemmy10Activity+"announce/update/7e1a0c2e-0000-4000-8000-000000000103")
}

// lemmy10PostsRestore: alice deletes /post/1, then restores it.
//
// (nested) Lemmy 1.0's restore is Announce{Undo{Delete}} with the Delete
// nested (lemmy-1.0 crates/apub/activities/src/deletion/undo_delete.rs:91,
// IdOrNestedObject::NestedObject) under a fresh id: the post comes back with
// its acceptance.
//
// (bare_id) synthetic input, not a Lemmy 1.0 interop gap. The Undo{Delete}
// type deserializes a bare Delete id (activities/src/protocol/deletion/
// undo_delete.rs:26 IdOrNestedObject), but the shared inbox never routes a
// bare-id Undo there. Lemmy 1.0's own senders always nest
// (deletion/undo_delete.rs:91). SharedInboxActivities is #[serde(untagged)]
// (activities/src/activity_lists.rs:40) and lists UndoFollow (:46) before the
// RawAnnouncableActivities catch-all (:51), so any third-party bare-id Undo
// parses as UndoFollow, fails its Follow dereference
// (following/undo_follow.rs:64-70), and is never announced. No bare-id Undo
// reaches Tidepool from Lemmy 1.0. The row pins Tidepool's skip of the
// synthetic input as "undo carries no inline activity"
// (internal/ingest/consent.go:329-332); the post stays deleted.
func lemmy10PostsRestore(t *testing.T) {
	t.Run("nested", func(t *testing.T) {
		peerPostsRestoreAuthorFrom(t, lemmy10Peer, "in_announce_delete_page.json", "in_announce_undo_delete_page.json")
	})
	t.Run("bare_id", func(t *testing.T) {
		h := newHarness(t)
		ctx := context.Background()
		group, _ := deliverPeerLinkPost(t, h, lemmy10Peer, "actor_person.json")
		mapping, _ := h.postRecord(t, lemmy10Post)
		del := h.deliverPeer(t, lemmy10Peer, group, "in_announce_delete_page.json")
		deleted, err := h.objects.GetByAPID(ctx, lemmy10Post)
		require.NoError(t, err)
		require.True(t, deleted.IsDeleted(), "precondition: the post was deleted")
		servePeerLinkPage(t, h, lemmy10Peer)

		undo := h.deliverPeer(t, lemmy10Peer, group, "in_announce_undo_delete_bare_id.json")
		inner := undo["object"].(map[string]any)
		require.Equal(t, del["object"].(map[string]any)["id"], inner["object"], "the Undo names the Delete by bare id")

		undoID := undo["id"].(string)
		assert.Equal(t, strconv.Quote("materialize: skipped "+inner["id"].(string)+": undo carries no inline activity"),
			skipReasonFor(t, h, undoID, ""), "synthetic bare-id Undo: the bare-id Undo is skipped")
		h.mbinAssertSkipLogged(t, undoID, inner["id"].(string), "undo carries no inline activity")
		after, err := h.objects.GetByAPID(ctx, lemmy10Post)
		require.NoError(t, err)
		assert.True(t, after.IsDeleted(), "the post stays deleted")
		_, _, err = h.manager.GetRecord(ctx, mapping.DID, mapping.Collection, mapping.RKey)
		assert.True(t, errors.IsNotFound(err), "the post record is not restored, got %v", err)
		h.requireProcessed(t, undoID)
	})
}

// lemmy10PostsImageAlt (§2e): Lemmy 1.0 turns an image post's alt_text into
// the Image attachment's name (lemmy-1.0 crates/apub/objects/src/protocol/
// page.rs:176-193, :178-185). The record is an images embed with that alt.
// The snapshot page_image_and_link.json carries no name, so the row uses the
// hand-derived in_announce_create_page_image_alt.json.
func lemmy10PostsImageAlt(t *testing.T) {
	peerPostsImageAltFrom(t, lemmy10Peer, "in_announce_create_page_image_alt.json",
		"https://lemmy10.test/post/3", "Fog over the bay at dawn")
}

// lemmy10PostsVideoEvent pins Lemmy 1.0's Video post: a Page whose type is
// Video (lemmy-1.0 crates/apub/objects/src/protocol/page.rs:36-43 PageType),
// re-announced verbatim (activities/src/community/announce.rs:26-34).
// Tidepool's materializeContent handles Page, Article and Note only and skips
// it as "unsupported content type Video" (internal/ingest/handler.go:610-611),
// processed with no record. P pin (PRD §7 Q4: Video/events keep the named
// skip); gap lemmy10-fidelity-video-event-pages-skipped.
func lemmy10PostsVideoEvent(t *testing.T) {
	h := newHarness(t)
	group := subscribePeer(t, h, lemmy10Peer)
	h.newRemoteActor(lemmy10AliceID, lemmy10Peer.fixture(t, "actor_person.json"))

	announce := h.deliverPeer(t, lemmy10Peer, group, "in_announce_create_video.json")

	id := announce["id"].(string)
	assert.Equal(t, strconv.Quote("materialize: skipped https://lemmy10.test/post/6: unsupported content type Video"),
		skipReasonFor(t, h, id, ""), "P pin (lemmy10-fidelity-video-event-pages-skipped, Q4)")
	h.mbinAssertSkipLogged(t, id, "https://lemmy10.test/post/6", "unsupported content type Video")
	_, err := h.objects.GetByAPID(context.Background(), "https://lemmy10.test/post/6")
	assert.True(t, errors.IsNotFound(err), "the Video is not mapped, got %v", err)
	assert.Equal(t, 0, h.firehoseOpCount(materialize.CollectionPostV2))
	h.requireProcessed(t, id)
}

// lemmy10PostsMixedPlatform: a PieFed author's post in the Lemmy 1.0
// community. The community re-announces the remote author's Create verbatim
// (lemmy-1.0 crates/apub/activities/src/community/announce.rs:26-34,
// community/mod.rs:53-84). The Page is on piefed.test, another authority than
// the announcer, so Tidepool re-fetches it from there
// (internal/ingest/handler.go:635-639); the origin serves a copy with another
// title, so the record shows which body was used. Its federatedFrom platform
// is the post's origin's label, "piefed", not the announcing community's
// "lemmy" (Q5).
func lemmy10PostsMixedPlatform(t *testing.T) {
	const piefedPost = "https://piefed.test/post/77"
	h := newHarness(t)
	h.servePeerNodeInfo(t, piefedPeer)
	h.servePeerNodeInfo(t, lemmy10Peer)
	group := subscribePeer(t, h, lemmy10Peer)
	h.newRemoteActor(piefedAliceID, piefedFixture(t, "actor_person.json"))
	announce := lemmy10Peer.fixture(t, "in_announce_create_page_piefed_author.json")
	embedded := announce["object"].(map[string]any)["object"].(map[string]any)
	require.Equal(t, "A PieFed post in a Lemmy 1.0 community", embedded["name"])
	served := deepCopyJSON(t, embedded)
	served["name"] = "A PieFed post, as piefed.test serves it"
	h.serveObjectIRI(piefedPost, served)

	require.Equal(t, http.StatusAccepted, h.deliver(group, announce))
	h.drain()

	_, record := h.postRecord(t, piefedPost)
	assert.Equal(t, "A PieFed post, as piefed.test serves it", record["title"],
		"the cross-authority Page is re-fetched from piefed.test, not taken from the Announce")
	assert.GreaterOrEqual(t, h.hitCountIRI(piefedPost), 1, "the Page is fetched from piefed.test")
	assert.Equal(t, map[string]any{
		"platform": "piefed",
		"apId":     piefedPost,
		"instance": "piefed.test",
	}, record["federatedFrom"], "the label is the post's origin, not the announcing community's")
	lemmy10AssertCommunity(t, h, record)
	h.requireProcessed(t, announce["id"].(string))
}

// lemmy10CommentsNote: Lemmy 1.0's comment Create (PRD lemmy10_note_comment;
// lemmy-1.0 crates/apub/activities/src/create_or_update/comment.rs:46-89)
// goes to the community, which announces it (to [community, Public],
// generate_to), and BARE to every tagged user's inbox (tagged_user_inboxes,
// comment.rs:80). The announced copy materializes under /post/1. The bare
// copy, here with its Mention naming a Coves persona so it reaches the
// persona inbox, is dropped by dropBareContent (internal/ingest/
// handler.go:519-525): ContentBareDropped +1 and no second record.
func lemmy10CommentsNote(t *testing.T) {
	const comment = "https://lemmy10.test/comment/1"
	h := newHarness(t)
	ctx := context.Background()
	group, alice := deliverPeerLinkPost(t, h, lemmy10Peer, "actor_person.json")

	announce := h.deliverPeer(t, lemmy10Peer, group, "in_announce_create_note.json")
	require.Equal(t, []any{lemmy10GroupID, ap.PublicAudience}, announce["object"].(map[string]any)["to"])

	post, _ := h.postRecord(t, lemmy10Post)
	mapping, record := h.postRecord(t, comment)
	assert.Equal(t, materialize.CollectionComment, mapping.Collection)
	assert.Equal(t, "hello", record["content"])
	postURI := "at://" + post.DID + "/" + post.Collection + "/" + post.RKey
	assert.Equal(t, postURI, record["reply"].(map[string]any)["parent"].(map[string]any)["uri"])
	h.requireProcessed(t, announce["id"].(string))
	_, cidBefore, err := h.manager.GetRecord(ctx, mapping.DID, mapping.Collection, mapping.RKey)
	require.NoError(t, err)

	bare := lemmy10Peer.fixture(t, "in_create_note.json")
	mention := []any{map[string]any{"href": piefedNativeActorID, "type": "Mention", "name": "@author@coves.social"}}
	bare["tag"] = mention
	bare["object"].(map[string]any)["tag"] = mention
	h.mbinDeliverBare(t, h.deliverToUserInbox, alice, bare)

	after, _ := h.postRecord(t, comment)
	assert.Equal(t, mapping.RKey, after.RKey)
	_, cidAfter, err := h.manager.GetRecord(ctx, after.DID, after.Collection, after.RKey)
	require.NoError(t, err)
	assert.Equal(t, cidBefore, cidAfter, "the bare copy changes nothing")
	assert.Equal(t, 1, h.firehoseOpCount(materialize.CollectionComment), "no second comment record")
}

// lemmy10CommentsEdit (§2e): Lemmy 1.0's comment edit is Announce{Update{Note}}
// of the same /comment/1 with `updated` (lemmy-1.0 crates/apub/activities/src/
// create_or_update/comment.rs:46-89). The same record takes "hello (edited)".
func lemmy10CommentsEdit(t *testing.T) {
	peerCommentsEdit(t, lemmy10Peer, "https://lemmy10.test/comment/1", "hello", "hello (edited)")
}

// lemmy10ModID is the community moderator who signs Lemmy 1.0's moderation
// activities in the fixtures.
const lemmy10ModID = "https://lemmy10.test/u/mod"

// lemmy10ModNativePostRemoval: a Lemmy 1.0 moderator removing a post sends
// Announce{Delete} with the reason as summary and withReplies (lemmy-1.0
// crates/apub/activities/src/lib.rs:207-224, RemovePost always passes
// Some(reason) and Some(with_replies); protocol/deletion/delete.rs:42-52).
// Aimed at a post a Coves user published into the community (object rewritten
// to our id), it takes the native-removal path: the acceptance is withdrawn,
// the removal recorded with the reason, our mapping stays live. withReplies
// itself is chunk 13; nothing here asserts on replies.
func lemmy10ModNativePostRemoval(t *testing.T) {
	del := lemmy10Peer.fixture(t, "in_announce_remove_post_with_replies.json")
	inner := del["object"].(map[string]any)
	require.Equal(t, true, inner["withReplies"], "the fixture carries withReplies")
	require.Equal(t, "Off topic for this community", inner["summary"])
	peerModNativePostRemovalFrom(t, lemmy10Peer, "in_announce_remove_post_with_replies.json")
}

// lemmy10ModUnlockUnban: Lemmy 1.0's lock is Announce{Lock} and its unlock
// Announce{Undo{Lock}} with a freshly built Lock inline (lemmy-1.0
// activities/src/community/lock.rs:158-195); the unlock clears the lock.
// Its community ban is Announce{Block} with no endTime when permanent
// (protocol/block/block_user.rs:20-42, block/block_user.rs:46-70), and its
// unban Announce{Undo{Block}} nests a Block built with no expiry at all
// (block/undo_block_user.rs:53). Only a ban of one of our personas is stored
// (moderation.go:167), so both name the native author's persona: the
// permanent ban is stored with no expiry and the unban lifts it. (Unlike
// PieFed's unban, Lemmy's inner Block carries no unban moment, so Lift's
// clause 4, which peerModUnlockUnban exercises, is not what lifts it.)
func lemmy10ModUnlockUnban(t *testing.T) {
	h := newHarness(t)
	group, communityDID, _ := peerNativePost(t, h, lemmy10Peer)

	h.newRemoteActor(lemmy10AliceID, lemmy10Peer.fixture(t, "actor_person.json"))
	h.deliverPeer(t, lemmy10Peer, group, "in_announce_create_page.json")
	post, _ := h.postRecord(t, lemmy10Post)
	lock := h.deliverPeer(t, lemmy10Peer, group, "in_announce_lock_page.json")
	h.requireProcessed(t, lock["id"].(string))
	lockedBy, locked, found := lockStateFor(t, h.db, post.ATURI)
	require.True(t, found && locked, "the announced Lock locks /post/1")
	assert.Equal(t, communityDID, lockedBy)

	unlock := h.deliverPeer(t, lemmy10Peer, group, "in_announce_undo_lock_page.json")
	_, locked, found = lockStateFor(t, h.db, post.ATURI)
	assert.True(t, found)
	assert.False(t, locked, "Announce{Undo{Lock}} clears the lock")
	h.requireProcessed(t, unlock["id"].(string))

	block := lemmy10Peer.fixture(t, "in_announce_block_user.json")
	inner := block["object"].(map[string]any)
	require.NotContains(t, inner, "endTime", "a permanent Lemmy 1.0 ban has no endTime")
	inner["object"] = piefedNativeActorID
	require.Equal(t, http.StatusAccepted, h.deliver(group, block))
	h.drain()
	ban, banned := banFor(t, h.db, communityDID, mtAuthorDID)
	require.True(t, banned, "the announced Block records the ban")
	assert.False(t, ban.expires.Valid, "a ban with no endTime is stored permanent (no expiry)")
	assert.Equal(t, "spam post", ban.reason)
	h.requireProcessed(t, block["id"].(string))

	undo := lemmy10Peer.fixture(t, "in_announce_undo_block_user.json")
	undoneBlock := undo["object"].(map[string]any)["object"].(map[string]any)
	require.NotContains(t, undoneBlock, "endTime", "Lemmy's unban nests a Block with no expiry")
	undoneBlock["object"] = piefedNativeActorID
	require.Equal(t, http.StatusAccepted, h.deliver(group, undo))
	h.drain()
	_, banned = banFor(t, h.db, communityDID, mtAuthorDID)
	assert.False(t, banned, "Announce{Undo{Block}} lifts the ban")
	h.requireProcessed(t, undo["id"].(string))
}

// lemmy10ModNewTypesSkip: moderation verbs Lemmy 1.0 sends that Tidepool does
// not translate, each a named, processed skip that leaves /post/1, its
// acceptance and its lock state as they were:
//   - Warn: sent BARE by the moderator to the content's creator
//     (lemmy-1.0 activities/src/community/warn.rs:28-48,
//     protocol/community/warn.rs:19-36); "unsupported activity type Warn"
//     (internal/ingest/handler.go:325).
//   - Flag (report_page, re-announced by the community,
//     activities/src/community/report.rs:52-71, :180-186), Resolve
//     (resolve_report.rs:120-126), and Add/Remove to /c/tech/moderators
//     (community/collection_add.rs:41-57, collection_remove.rs:40-57; types
//     protocol/community/collection_add.rs:17-31): "unsupported announced
//     activity type <type>" (handler.go:446-452).
func lemmy10ModNewTypesSkip(t *testing.T) {
	t.Run("in_warn.json", func(t *testing.T) {
		peerBareModeration(t, lemmy10Peer, lemmy10ModID, func(t *testing.T) map[string]any {
			return lemmy10Peer.fixture(t, "actor_person_mod.json")
		}, "in_warn.json", "Warn")
	})
	for _, c := range []struct{ fixture, kind, target string }{
		{"in_announce_report_page.json", "Flag", ""},
		{"in_announce_resolve_report_page.json", "Resolve", ""},
		{"in_announce_add_mod.json", "Add", lemmy10GroupID + "/moderators"},
		{"in_announce_remove_mod.json", "Remove", lemmy10GroupID + "/moderators"},
	} {
		t.Run(c.fixture, func(t *testing.T) {
			peerModUnsupportedAnnounceWith(t, lemmy10Peer, c.fixture, c.kind, func(activity map[string]any) {
				inner := activity["object"].(map[string]any)
				require.Equal(t, c.kind, inner["type"], "%s announces a %s", c.fixture, c.kind)
				if c.target != "" {
					require.Equal(t, c.target, inner["target"], "%s targets the moderators collection", c.fixture)
				}
			})
		})
	}
}

// lemmy10ModFeaturedSkip is a P pin; no fix is planned. Gap
// lemmy10-moderation-featured-pins-not-bridged. Lemmy 1.0 pins and unpins a
// post with Announce{Add}/Announce{Remove} whose target is the community's
// /featured collection (lemmy-1.0 activities/src/community/collection_add.rs:
// 64-80, collection_remove.rs:63-80). Tidepool drops both as "unsupported
// announced activity type Add/Remove" (internal/ingest/handler.go:446-452).
// The fixtures pin /post/2; the row points them at the bridged /post/1 so
// "nothing changes" is checked on a post that exists: it is untouched, its
// acceptance stands, and no moderation state is written.
func lemmy10ModFeaturedSkip(t *testing.T) {
	for _, c := range []struct{ fixture, kind string }{
		{"in_announce_add_featured_post.json", "Add"},
		{"in_announce_remove_featured_post.json", "Remove"},
	} {
		t.Run(c.fixture, func(t *testing.T) {
			peerModUnsupportedAnnounceWith(t, lemmy10Peer, c.fixture, c.kind, func(activity map[string]any) {
				inner := activity["object"].(map[string]any)
				require.Equal(t, lemmy10GroupID+"/featured", inner["target"])
				inner["object"] = lemmy10Post
			})
		})
	}
}

// lemmy10ModBlockEndTimeOnly: a temporary Lemmy 1.0 ban sends its expiry
// only as endTime; 1.0 has no `expires` field (lemmy-1.0 activities/src/
// protocol/block/block_user.rs:40). Naming one of our personas, it is stored
// with that expiry (ap.Object.BanExpiry, internal/ap/vocab.go:339-347) and is
// in force.
func lemmy10ModBlockEndTimeOnly(t *testing.T) {
	block := lemmy10Peer.fixture(t, "in_announce_block_user_endtime_only.json")
	inner := block["object"].(map[string]any)
	require.Equal(t, "2100-01-01T00:00:00Z", inner["endTime"])
	require.NotContains(t, inner, "expires", "Lemmy 1.0 sends endTime only")

	h := newHarness(t)
	_, communityDID := peerModBanNativeAuthor(t, h, lemmy10Peer, "in_announce_block_user_endtime_only.json",
		time.Date(2100, 1, 1, 0, 0, 0, 0, time.UTC), "spam post")
	standing, err := store.NewCommunityBans(h.db).Standing(context.Background(), communityDID, mtAuthorDID)
	require.NoError(t, err)
	assert.True(t, standing, "the ban is in force")
}

// lemmy10UsersNobridgeSummary: Lemmy 1.0 renders the bio into summary and
// sends its markdown as source.content (lemmy-1.0 crates/apub/objects/src/
// objects/person.rs:113-114), so the fixture carries #nobridge in both. The
// row drops it from source.content, so only the summary scan
// (internal/materialize/actors.go:640) opts alice out.
func lemmy10UsersNobridgeSummary(t *testing.T) {
	doc := lemmy10Peer.fixture(t, "actor_person_nobridge_summary.json")
	require.Contains(t, doc["summary"], "#nobridge")
	doc["source"].(map[string]any)["content"] = "I post about hardware."
	lemmy10OptedOutAuthor(t, doc)
}

// lemmy10UsersNobotSource: the fixture carries #nobot in summary and
// source.content (see lemmy10UsersNobridgeSummary). The row drops it from
// summary, so only the source.content scan (internal/materialize/
// actors.go:641-643) opts alice out.
func lemmy10UsersNobotSource(t *testing.T) {
	doc := lemmy10Peer.fixture(t, "actor_person_nobot_source.json")
	require.Contains(t, doc["source"].(map[string]any)["content"], "#nobot")
	doc["summary"] = "<p>I post about hardware.</p>\n"
	lemmy10OptedOutAuthor(t, doc)
}

// lemmy10OptedOutAuthor is peerOptedOutAuthor with alice served from doc, plus
// the skip record's level and attributes.
func lemmy10OptedOutAuthor(t *testing.T, doc map[string]any) {
	h := peerOptedOutAuthorAs(t, lemmy10Peer, doc)
	h.mbinAssertSkipLogged(t, lemmy10Peer.linkAnnounceID, lemmy10AliceID, "actor opted out (#nobridge/#nobot)")
}

// The Lemmy 1.0 thread lemmy10ModWithReplies removes from: /post/1 ->
// /comment/1 (C) -> /comment/2 (R1) -> /comment/3 (R2), and /comment/4 (S)
// directly under /post/1. Every comment is alice's.
const (
	lemmy10ThreadComment = "https://lemmy10.test/comment/1"
	lemmy10ThreadReply   = "https://lemmy10.test/comment/2"
	lemmy10ThreadNested  = "https://lemmy10.test/comment/3"
	lemmy10ThreadSibling = "https://lemmy10.test/comment/4"
	// lemmy10ThreadSecondReply is A's other child, seeded by the rows that
	// need it.
	lemmy10ThreadSecondReply = "https://lemmy10.test/comment/5"
)

// seedLemmy10Thread delivers /post/1 and the four comments of the thread
// through seedPeerComments.
func seedLemmy10Thread(t *testing.T, h *harness) *remoteActor {
	t.Helper()
	group, _ := deliverPeerLinkPost(t, h, lemmy10Peer, "actor_person.json")
	seedPeerComments(t, h, lemmy10Peer, group, lemmy10Activity, "with-replies-", []peerThreadComment{
		{lemmy10ThreadComment, lemmy10Post, "hello"},
		{lemmy10ThreadReply, lemmy10ThreadComment, "first reply"},
		{lemmy10ThreadNested, lemmy10ThreadReply, "second reply"},
		{lemmy10ThreadSibling, lemmy10Post, "a sibling"},
	})
	return group
}

// lemmy10SelfDelete has apID's author delete it: a summary-less Delete
// (in_announce_delete_page.json aimed at apID), the v1 self-delete path. The
// record is deleted and the mapping soft-deleted; no removal is recorded.
func lemmy10SelfDelete(t *testing.T, h *harness, group *remoteActor, apID string) {
	t.Helper()
	del := lemmy10Peer.fixture(t, "in_announce_delete_page.json")
	del["id"] = lemmy10Activity + "announce/delete/with-replies-self"
	inner := del["object"].(map[string]any)
	require.NotContains(t, inner, "summary")
	require.Equal(t, lemmy10AliceID, inner["actor"])
	inner["id"] = lemmy10Activity + "delete/with-replies-self"
	inner["object"] = apID
	require.Equal(t, http.StatusAccepted, h.deliver(group, del))
	h.drain()

	mapping, err := h.objects.GetByAPID(context.Background(), apID)
	require.NoError(t, err)
	require.True(t, mapping.IsDeleted(), "precondition: %s's author deleted it", apID)
	_, _, err = h.manager.GetRecord(context.Background(), mapping.DID, mapping.Collection, mapping.RKey)
	require.True(t, errors.IsNotFound(err), "precondition: %s's record is gone, err=%v", apID, err)
	require.False(t, lemmy10RemovalStands(t, h, apID), "precondition: a self-delete is no removal")
}

// lemmy10RemovalStands reports whether the community repo holds a removal
// record for apID's comment, and checks the record names it with the
// moderator's reason.
func lemmy10RemovalStands(t *testing.T, h *harness, apID string) bool {
	t.Helper()
	community, err := h.communities.GetByAPGroupID(context.Background(), lemmy10GroupID)
	require.NoError(t, err)
	commentURI := atURIOf(t, h, apID)
	removal, _, err := h.manager.GetRecord(context.Background(),
		community.DID, materialize.CollectionRemoval, testDigestRKey(commentURI))
	if errors.IsNotFound(err) {
		return false
	}
	require.NoError(t, err)
	assert.Equal(t, commentURI, removal["subject"].(map[string]any)["uri"], "%s: the removal names the comment", apID)
	assert.Equal(t, "bad comment", removal["reason"], "%s: the moderator's reason", apID)
	return true
}

// assertLemmy10Removals checks, for each comment, whether a removal record
// stands.
func assertLemmy10Removals(t *testing.T, h *harness, want map[string]bool) {
	t.Helper()
	for _, id := range []string{lemmy10ThreadComment, lemmy10ThreadReply, lemmy10ThreadNested, lemmy10ThreadSibling} {
		wantRemoved, asked := want[id]
		if !asked {
			continue
		}
		assert.Equal(t, wantRemoved, lemmy10RemovalStands(t, h, id), "%s: removal record stands", id)
	}
}

// lemmy10CommunityDID is the DID of the lemmy10 peer's community.
func lemmy10CommunityDID(t *testing.T, h *harness) string {
	t.Helper()
	community, err := h.communities.GetByAPGroupID(context.Background(), lemmy10GroupID)
	require.NoError(t, err)
	return community.DID
}

// lemmy10RemovalCode is the code of the removal record standing for apID's
// comment in the lemmy10 community.
func lemmy10RemovalCode(t *testing.T, h *harness, apID string) string {
	t.Helper()
	removal, _, err := h.manager.GetRecord(context.Background(), lemmy10CommunityDID(t, h),
		materialize.CollectionRemoval, testDigestRKey(atURIOf(t, h, apID)))
	require.NoError(t, err)
	code, _ := removal["code"].(string)
	return code
}

// deliverLemmy10RemoveWithReplies delivers in_announce_remove_note_with_replies.json
// with its inner Delete passed through edit.
func deliverLemmy10RemoveWithReplies(t *testing.T, h *harness, group *remoteActor, edit func(inner map[string]any)) {
	t.Helper()
	del := lemmy10Peer.fixture(t, "in_announce_remove_note_with_replies.json")
	inner := del["object"].(map[string]any)
	require.Equal(t, lemmy10ThreadComment, inner["object"])
	require.Equal(t, "bad comment", inner["summary"])
	require.Equal(t, true, inner["withReplies"])
	edit(inner)
	require.Equal(t, http.StatusAccepted, h.deliver(group, del))
	h.drain()
}

// lemmy10ModWithReplies (G7): a Lemmy 1.0 moderator removing a comment sends
// Announce{Delete} with the reason as summary and withReplies (lemmy-1.0
// crates/apub/activities/src/lib.rs:250-270, protocol/deletion/delete.rs:
// 42-52); withReplies:true removes the comment and every comment under it
// (deletion/delete.rs:176-200), and the restore's Undo{Delete} carrying it
// restores them all (deletion/undo_delete.rs:170-190). Absent or false, only
// the comment itself.
func lemmy10ModWithReplies(t *testing.T) {
	keep := func(map[string]any) {}
	t.Run("remove", func(t *testing.T) {
		for _, c := range []struct {
			name  string
			setup func(t *testing.T, h *harness, group *remoteActor)
			edit  func(inner map[string]any)
			want  map[string]bool
			// check runs after the removal, for what want cannot say.
			check func(t *testing.T, h *harness)
		}{
			{
				name: "with_replies_true",
				edit: keep,
				want: map[string]bool{lemmy10ThreadComment: true, lemmy10ThreadReply: true,
					lemmy10ThreadNested: true, lemmy10ThreadSibling: false},
			},
			{
				name: "with_replies_absent",
				edit: func(inner map[string]any) { delete(inner, "withReplies") },
				want: map[string]bool{lemmy10ThreadComment: true, lemmy10ThreadReply: false,
					lemmy10ThreadNested: false, lemmy10ThreadSibling: false},
			},
			{
				name: "with_replies_false",
				edit: func(inner map[string]any) { inner["withReplies"] = false },
				want: map[string]bool{lemmy10ThreadComment: true, lemmy10ThreadReply: false,
					lemmy10ThreadNested: false, lemmy10ThreadSibling: false},
			},
			{
				// R1's author deletes it first: a summary-less Delete
				// (in_announce_delete_page.json aimed at /comment/2), the
				// self-delete path. R2 is still reached through R1.
				name: "deleted_intermediate",
				setup: func(t *testing.T, h *harness, group *remoteActor) {
					lemmy10SelfDelete(t, h, group, lemmy10ThreadReply)
				},
				edit: keep,
				want: map[string]bool{lemmy10ThreadComment: true, lemmy10ThreadNested: true,
					lemmy10ThreadSibling: false},
			},
			{
				// Mappings written before migration 076 carry no parent edge.
				name: "legacy_edges",
				setup: func(t *testing.T, h *harness, _ *remoteActor) {
					_, err := h.db.ExecContext(context.Background(),
						`UPDATE ap_objects SET parent_at_uri = NULL WHERE at_uri = ANY($1)`,
						pq.Array([]string{atURIOf(t, h, lemmy10ThreadComment),
							atURIOf(t, h, lemmy10ThreadReply), atURIOf(t, h, lemmy10ThreadNested)}))
					require.NoError(t, err)
				},
				edit: keep,
				want: map[string]bool{lemmy10ThreadComment: true, lemmy10ThreadReply: true,
					lemmy10ThreadNested: true, lemmy10ThreadSibling: false},
			},
			{
				// A comment of ANOTHER community's thread whose edge names C
				// is never removed by this community's cascade.
				name: "other_community",
				setup: func(t *testing.T, h *harness, _ *remoteActor) {
					piefedGroup, _ := deliverPeerLinkPost(t, h, piefedPeer, "actor_person.json")
					seedPeerComments(t, h, piefedPeer, piefedGroup, piefedActivities, "with-replies-other-", []peerThreadComment{
						{piefedLockComment, piefedLinkPost, "another community's comment"},
					})
					_, err := h.db.ExecContext(context.Background(),
						`UPDATE ap_objects SET parent_at_uri = $1 WHERE at_uri = $2`,
						atURIOf(t, h, lemmy10ThreadComment), atURIOf(t, h, piefedLockComment))
					require.NoError(t, err)
				},
				edit: keep,
				want: map[string]bool{lemmy10ThreadComment: true, lemmy10ThreadReply: true,
					lemmy10ThreadNested: true, lemmy10ThreadSibling: false},
				check: func(t *testing.T, h *harness) {
					mapping, _ := h.postRecord(t, piefedLockComment) // still live
					other, err := h.communities.GetByAPGroupID(context.Background(), piefedGroupID)
					require.NoError(t, err)
					for _, communityDID := range []string{other.DID, lemmy10CommunityDID(t, h)} {
						_, _, err := h.manager.GetRecord(context.Background(), communityDID,
							materialize.CollectionRemoval, testDigestRKey(mapping.ATURI))
						assert.True(t, errors.IsNotFound(err),
							"no removal of the other community's comment in %s, err=%v", communityDID, err)
					}
				},
			},
			{
				// C's edge points at its own descendant R2: C -> R1 -> R2 -> C.
				// The cascade ends and removes R1 and R2 once each.
				name: "parent_cycle",
				setup: func(t *testing.T, h *harness, _ *remoteActor) {
					_, err := h.db.ExecContext(context.Background(),
						`UPDATE ap_objects SET parent_at_uri = $1 WHERE at_uri = $2`,
						atURIOf(t, h, lemmy10ThreadNested), atURIOf(t, h, lemmy10ThreadComment))
					require.NoError(t, err)
				},
				edit: keep,
				want: map[string]bool{lemmy10ThreadComment: true, lemmy10ThreadReply: true,
					lemmy10ThreadNested: true, lemmy10ThreadSibling: false},
				check: func(t *testing.T, h *harness) {
					assert.True(t, hasLogRecord(h.logs.String(), "INFO",
						"community removed the replies under a bridged comment",
						map[string]string{"ap_id": lemmy10ThreadComment, "replies": "2"}),
						"each reply is removed once:\n%s", h.logs.String())
				},
			},
			{
				// R1 was mapped before migration 076 and its author deleted
				// it: no edge, no record. R2 cannot be linked to C, and the
				// cascade says so instead of passing in silence.
				name: "orphaned_legacy",
				setup: func(t *testing.T, h *harness, group *remoteActor) {
					lemmy10SelfDelete(t, h, group, lemmy10ThreadReply)
					_, err := h.db.ExecContext(context.Background(),
						`UPDATE ap_objects SET parent_at_uri = NULL WHERE at_uri = $1`, atURIOf(t, h, lemmy10ThreadReply))
					require.NoError(t, err)
				},
				edit: keep,
				want: map[string]bool{lemmy10ThreadComment: true, lemmy10ThreadNested: false,
					lemmy10ThreadSibling: false},
				check: func(t *testing.T, h *harness) {
					assert.True(t, hasLogRecord(h.logs.String(), "WARN",
						"withReplies cascade could not link legacy comments whose parent cannot be read",
						map[string]string{"ap_id": lemmy10ThreadComment,
							"at_uri":   atURIOf(t, h, lemmy10ThreadComment),
							"orphaned": atURIOf(t, h, lemmy10ThreadReply)}),
						"the unlinkable comment is named:\n%s", h.logs.String())
				},
			},
			{
				// C was mapped before migration 026: no thread is recorded,
				// so legacy comments cannot be searched for.
				name: "no_thread_root",
				setup: func(t *testing.T, h *harness, _ *remoteActor) {
					_, err := h.db.ExecContext(context.Background(),
						`UPDATE ap_objects SET thread_root_at_uri = NULL WHERE at_uri = $1`, atURIOf(t, h, lemmy10ThreadComment))
					require.NoError(t, err)
				},
				edit: keep,
				want: map[string]bool{lemmy10ThreadComment: true, lemmy10ThreadReply: true,
					lemmy10ThreadNested: true, lemmy10ThreadSibling: false},
				check: func(t *testing.T, h *harness) {
					assert.True(t, hasLogRecord(h.logs.String(), "WARN",
						"withReplies cascade cannot search legacy comments: the target records no thread",
						map[string]string{"ap_id": lemmy10ThreadComment, "at_uri": atURIOf(t, h, lemmy10ThreadComment)}),
						"the unsearchable cascade is named:\n%s", h.logs.String())
				},
			},
		} {
			t.Run(c.name, func(t *testing.T) {
				h := newHarness(t)
				group := seedLemmy10Thread(t, h)
				if c.setup != nil {
					c.setup(t, h, group)
				}

				deliverLemmy10RemoveWithReplies(t, h, group, c.edit)

				assertLemmy10Removals(t, h, c.want)
				if c.check != nil {
					c.check(t, h)
				}
				for _, id := range []string{lemmy10ThreadComment, lemmy10ThreadNested, lemmy10ThreadSibling} {
					h.postRecord(t, id) // a removal leaves every author's record live
				}
			})
		}
	})

	t.Run("restore", func(t *testing.T) {
		for _, c := range []struct {
			name string
			// before runs before the withReplies removal.
			before func(t *testing.T, h *harness)
			// setup runs after the removal stands and before the Undo.
			setup func(t *testing.T, h *harness)
			edit  func(inner map[string]any)
			want  map[string]bool
			// check runs after the Undo, for what want cannot say.
			check func(t *testing.T, h *harness)
		}{
			{
				name: "with_replies_true",
				edit: keep,
				want: map[string]bool{lemmy10ThreadComment: false, lemmy10ThreadReply: false,
					lemmy10ThreadNested: false},
			},
			{
				name: "with_replies_absent",
				edit: func(inner map[string]any) { delete(inner, "withReplies") },
				want: map[string]bool{lemmy10ThreadComment: false, lemmy10ThreadReply: true,
					lemmy10ThreadNested: true},
			},
			{
				// R2's author is banned from the community after the
				// removal: R2's removal now stands as author-banned, which
				// the withReplies Undo does not lift.
				name: "author_banned_descendant",
				setup: func(t *testing.T, h *harness) {
					mapping, err := h.objects.GetByAPID(context.Background(), lemmy10ThreadNested)
					require.NoError(t, err)
					require.NoError(t, h.mat.RemoveBridgedComment(context.Background(), mapping,
						materialize.RemovalCodeAuthorBanned, "bad comment"))
					require.Equal(t, materialize.RemovalCodeAuthorBanned, lemmy10RemovalCode(t, h, lemmy10ThreadNested),
						"precondition: R2's removal stands as author-banned")
				},
				edit: keep,
				want: map[string]bool{lemmy10ThreadComment: false, lemmy10ThreadReply: false,
					lemmy10ThreadNested: true},
			},
			{
				// R2 (carrying an image) is removed as author-banned BEFORE
				// the withReplies removal of C: the cascade leaves R2's
				// removal as it is, so the Undo does not lift it or its
				// image's withhold while the ban stands.
				name: "author_banned_before_removal",
				before: func(t *testing.T, h *harness) {
					imageCID := lemmy10SeedCommentImage(t, h, lemmy10ThreadNested, "author-banned-before-removal")
					mapping, err := h.objects.GetByAPID(context.Background(), lemmy10ThreadNested)
					require.NoError(t, err)
					require.NoError(t, h.mat.RemoveBridgedComment(context.Background(), mapping,
						materialize.RemovalCodeAuthorBanned, "bad comment"))
					assertBlobRefused(t, h, mapping.DID, imageCID, "precondition: the ban removal withholds R2's image")
				},
				setup: func(t *testing.T, h *harness) {
					assert.Equal(t, materialize.RemovalCodeAuthorBanned, lemmy10RemovalCode(t, h, lemmy10ThreadNested),
						"the withReplies removal leaves R2's author-banned removal as it is")
				},
				edit: keep,
				want: map[string]bool{lemmy10ThreadComment: false, lemmy10ThreadReply: false,
					lemmy10ThreadNested: true},
				check: func(t *testing.T, h *harness) {
					assert.Equal(t, materialize.RemovalCodeAuthorBanned, lemmy10RemovalCode(t, h, lemmy10ThreadNested),
						"R2's removal keeps the author-banned code after the Undo")
					mapping, err := h.objects.GetByAPID(context.Background(), lemmy10ThreadNested)
					require.NoError(t, err)
					cids := recordBlobCIDs(t, h, lemmy10ThreadNested)
					require.Len(t, cids, 1)
					withholds := activeRemovalWithholds(t, h, cids[0])
					if assert.Len(t, withholds, 1, "R2's image withhold stands") {
						assert.Equal(t, mapping.ATURI, withholds[0].SubjectURI)
						assert.Equal(t, materialize.RemovalCodeAuthorBanned, withholds[0].ReasonCode)
					}
					assertBlobRefused(t, h, mapping.DID, cids[0], "R2's removal stands while the ban does")
				},
			},
		} {
			t.Run(c.name, func(t *testing.T) {
				h := newHarness(t)
				group := seedLemmy10Thread(t, h)
				if c.before != nil {
					c.before(t, h)
				}
				deliverLemmy10RemoveWithReplies(t, h, group, keep)
				for _, id := range []string{lemmy10ThreadComment, lemmy10ThreadReply, lemmy10ThreadNested} {
					require.True(t, lemmy10RemovalStands(t, h, id),
						"precondition: the withReplies:true removal stands for %s", id)
				}

				if c.setup != nil {
					c.setup(t, h)
				}

				undo := lemmy10Peer.fixture(t, "in_announce_undo_remove_note_with_replies.json")
				inner := undo["object"].(map[string]any)["object"].(map[string]any)
				require.Equal(t, lemmy10ThreadComment, inner["object"])
				require.Equal(t, "bad comment", inner["summary"])
				require.Equal(t, true, inner["withReplies"])
				c.edit(inner)
				require.Equal(t, http.StatusAccepted, h.deliver(group, undo))
				h.drain()

				assertLemmy10Removals(t, h, c.want)
				if c.check != nil {
					c.check(t, h)
				}
			})
		}
	})
}

// lemmy10SeedCommentImage seeds an images embed holding one image of bytes
// unique to seed on the stored record of the bridged comment apID, as
// imageCommentBy does, and returns the image's CID.
func lemmy10SeedCommentImage(t *testing.T, h *harness, apID, seed string) string {
	t.Helper()
	ctx := context.Background()
	mapping, err := h.objects.GetByAPID(ctx, apID)
	require.NoError(t, err)
	record, _, err := h.manager.GetRecord(ctx, mapping.DID, mapping.Collection, mapping.RKey)
	require.NoError(t, err)
	blob, err := h.manager.PutBlob(ctx, mapping.DID, "image/png", rwImageBytes(seed))
	require.NoError(t, err)
	record["embed"] = map[string]any{
		"$type":  "social.coves.embed.images",
		"images": []any{map[string]any{"image": *blob}},
	}
	commit, err := h.manager.PutRecord(ctx, mapping.DID, mapping.Collection, mapping.RKey, record)
	require.NoError(t, err)
	mapping.CID = commit.RecordCID
	_, err = h.objects.PutMapping(ctx, *mapping)
	require.NoError(t, err)
	cids := recordBlobCIDs(t, h, apID)
	require.Equal(t, []string{cid.Cid(blob.Ref).String()}, cids,
		"precondition: the comment record references exactly the seeded image")
	assertBlobServed(t, h, mapping.DID, cids[0], "precondition: the seeded image is served before any removal")
	return cids[0]
}

// lemmy10ModCommentLockSubtree (G7): a Lemmy 1.0 moderator locking a comment
// sends the same Announce{Lock} as for a post, its object the comment
// (lemmy-1.0 crates/apub/activities/src/protocol/community/lock.rs:18-38,
// object ObjectId<PostOrComment>). Lemmy locks the comment and its children
// (activities/src/community/lock.rs:62-93,
// update_locked_for_comment_and_children at :80) and refuses a reply whose parent
// comment is locked (objects/src/objects/comment.rs:185). The thread is
// seedLemmy10Thread's: /comment/1 (A) -> /comment/2 (B) -> /comment/3 (B2),
// and /comment/4 (D) directly under /post/1. The Lock names A. Undo{Lock}
// (lock.rs:119-150, :140) unlocks the same subtree.
func lemmy10ModCommentLockSubtree(t *testing.T) {
	childReply := func(t *testing.T, w peerCommentLockWorld) nativeComment {
		return w.reply(t, 11, w.bridged(t, lemmy10ThreadReply))
	}
	commentLockCase{
		p:           lemmy10Peer,
		seed:        seedLemmy10Thread,
		target:      lemmy10ThreadComment,
		lockFixture: "in_announce_lock_page.json",
		undoFixture: "in_announce_undo_lock_page.json",
	}.run(t, []commentLockRow{
		{
			name:  "bridged_child",
			setup: childReply,
			// D is in the same post but outside A's subtree.
			outside: func(t *testing.T, w peerCommentLockWorld) nativeComment {
				return w.reply(t, 12, w.bridged(t, lemmy10ThreadSibling))
			},
		},
		{
			// B's author deletes it before the lock; the reply is to B2.
			name: "deleted_intermediate",
			setup: func(t *testing.T, w peerCommentLockWorld) nativeComment {
				lemmy10SelfDelete(t, w.h, w.group, lemmy10ThreadReply)
				return w.reply(t, 13, w.bridged(t, lemmy10ThreadNested))
			},
		},
		{name: "undo_lock", setup: childReply, undo: true},
		subtreeUnlockRow(lemmy10ThreadReply, lemmy10ThreadNested, lemmy10ThreadSecondReply, func(t *testing.T, w peerCommentLockWorld) {
			seedPeerComments(t, w.h, lemmy10Peer, w.group, lemmy10Activity, "comment-lock-sibling-", []peerThreadComment{
				{lemmy10ThreadSecondReply, lemmy10ThreadComment, "another reply"},
			})
		}, 14),
	})
}

// lemmy10MaterializeShortDescription: Lemmy 1.0 sends the community's short
// description as `description` and the sidebar as summary (HTML) and
// source (markdown) (lemmy-1.0 crates/apub/objects/src/objects/
// community.rs:127-129, protocol/group.rs:36-43). The profile description is
// the short description, with no part of the sidebar; a Group without a
// `description` (Lemmy 0.19, or 1.0 with none set: the field is optional,
// group.rs:37) keeps the sidebar from its markdown source.
func lemmy10MaterializeShortDescription(t *testing.T) {
	for _, tc := range []struct {
		name     string
		edit     func(doc map[string]any)
		contains string
		excludes []string
	}{
		{
			name:     "description_present",
			edit:     func(map[string]any) {},
			contains: "A description of tech.",
			excludes: []string{"Welcome to the Enterprise!", "Lounge and recreation facility"},
		},
		{
			name:     "description_absent",
			edit:     func(doc map[string]any) { delete(doc, "description") },
			contains: "Welcome to the Enterprise!",
			excludes: []string{"A description of tech."},
		},
		{
			name: "description_active_html_stripped",
			edit: func(doc map[string]any) {
				doc["description"] = "<script>alert(1)</script>Tech"
			},
			contains: "Tech",
			excludes: []string{"<script", "alert(1)", "Welcome to the Enterprise!"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			doc := lemmy10Peer.fixture(t, "actor_group.json")
			tc.edit(doc)
			subscribePeer(t, h, lemmy10Peer, withGroupDocument(doc))

			description := h.communityProfileOf(t, lemmy10GroupID)["description"]
			assert.Contains(t, description, tc.contains)
			for _, excluded := range tc.excludes {
				assert.NotContains(t, description, excluded)
			}
		})
	}
}

// lemmy10MaterializeShortDescriptionConsent guards the consent check while
// the profile starts reading `description`: the opt-out still reads exactly
// summary and source.content (internal/materialize/actors.go hasNobridgeMarker),
// so (a) "#nobridge" only in `description` is still bridged (reading it is
// G16, out of scope), and (b) "#nobridge" only in summary or (c) "#nobot"
// only in source.content, with a clean description, still refuses the
// subscribe (follow.go: a skip is 422, no community row).
func lemmy10MaterializeShortDescriptionConsent(t *testing.T) {
	const sidebarSource = "Lounge and recreation facility\n\n---\n\nWelcome to the Enterprise!"
	for _, tc := range []struct {
		name    string
		edit    func(doc map[string]any)
		bridged bool
	}{
		{
			name:    "nobridge_in_description_only",
			edit:    func(doc map[string]any) { doc["description"] = "A description of tech. #nobridge" },
			bridged: true,
		},
		{
			name: "nobridge_in_summary_only",
			edit: func(doc map[string]any) {
				doc["summary"] = "<p>Lounge and recreation facility #nobridge</p>\n"
				doc["source"] = map[string]any{"content": sidebarSource, "mediaType": "text/markdown"}
			},
		},
		{
			name: "nobridge_in_summary_no_source",
			edit: func(doc map[string]any) {
				doc["summary"] = "<p>Lounge and recreation facility #nobridge</p>\n"
				delete(doc, "source")
			},
		},
		{
			name: "nobot_in_source_only",
			edit: func(doc map[string]any) {
				doc["source"] = map[string]any{"content": sidebarSource + " #nobot", "mediaType": "text/markdown"}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			doc := lemmy10Peer.fixture(t, "actor_group.json")
			tc.edit(doc)
			if tc.bridged {
				subscribePeer(t, h, lemmy10Peer, withGroupDocument(doc))
				assert.Equal(t, "Tech", h.communityProfileOf(t, lemmy10GroupID)["displayName"],
					"#nobridge in description alone does not opt the community out")
				return
			}
			servePeerMedia(h, lemmy10Peer)
			h.newRemoteActor(lemmy10GroupID, doc)
			rec := h.adminRequest(http.MethodPost, "/admin/communities", map[string]any{"community": lemmy10GroupID})
			assert.Equal(t, http.StatusUnprocessableEntity, rec.Code, rec.Body.String())
			_, err := h.communities.GetByAPGroupID(context.Background(), lemmy10GroupID)
			assert.True(t, errors.IsNotFound(err), "an opted-out community is not bridged, got %v", err)
		})
	}
}
