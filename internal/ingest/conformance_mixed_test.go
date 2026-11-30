package ingest

import (
	"context"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/materialize"
	"tidepool/internal/store"
)

// Mixed-origin thread rows (docs/PRD_PEER_INTEROP_TESTS.md §2(c) cases 1-8):
// the comment or vote's author sits on another peer than the host community,
// whose Group announces it (the boost row's Announce is signed by the Mbin
// user instead). Each row materializes the host community's own post first,
// then delivers the host Group's Announce of a guest author's activity. The
// announced Note is on another authority than the announcing Group, so
// Tidepool re-fetches it from its own id (handleAnnounce calls
// resolveDelivered, internal/ingest/handler.go); the author's host serves a
// copy whose body differs from the embedded one, so only the re-fetch yields
// "origin copy". PieFed and PyLova serve a different document on GET than
// they push (comment_model_to_json), so their rows serve that fixture; Lemmy
// and Mbin serve the pushed shape, so their rows serve the embedded Note with
// the body swapped.
//
// Case 8 (the author's host): comment records carry no federatedFrom (only
// postv2 defines it), so each comment row asserts instead that the record
// lives in the repo of, and is attributed to, the actor minted from the
// author's AP id, and is mapped under the author-host Note id; each vote row asserts the vote_events row is
// keyed by the author-host voter IRI.

// Lemmy 0.19.20 ids used by the fixtures in testdata/lemmy-0.19.20 (see its
// MANIFEST.md; upstream ~/Code/lemmy at e9d49b7).
const (
	lemmy019GroupID = "https://lemmy019.test/c/tech"
	lemmy019AliceID = "https://lemmy019.test/u/alice"
	lemmy019BobID   = "https://lemmy019.test/u/bob"
	lemmy019Post    = "https://lemmy019.test/post/1"
)

// lemmy019Peer's announced post is the community's Announce{Create{Page}} of
// alice's /post/1 "A Lemmy 0.19 post". Its Group is sensitive:false.
var lemmy019Peer = peerFixtures{
	dir:             "lemmy-0.19.20",
	host:            "lemmy019.test",
	groupID:         lemmy019GroupID,
	groupName:       "tech",
	outbox:          "https://lemmy019.test/c/tech/outbox",
	aliceID:         lemmy019AliceID,
	announceFixture: "in_announce_create_page.json",
	linkPost:        lemmy019Post,
	linkTitle:       "A Lemmy 0.19 post",
	linkAnnounceID:  "https://lemmy019.test/activities/announce/create/5b0e1c2e-0000-4000-8000-000000000101",
	groupUnlabelled: true,
}

// mixedHostThread serves the nodeinfo of the host peer and of every guest
// peer (before subscribing: a discovery miss is cached), subscribes to the
// host's community, and materializes the host's own announced post, the root
// every row replies to or votes on.
func mixedHostThread(t *testing.T, h *harness, host peerFixtures, guests ...peerFixtures) (group *remoteActor, root *store.APObjectMapping) {
	t.Helper()
	h.servePeerNodeInfo(t, host)
	for _, guest := range guests {
		h.servePeerNodeInfo(t, guest)
	}
	group, _ = deliverPeerLinkPost(t, h, host, "actor_person.json")
	root, record := h.postRecord(t, host.linkPost)
	require.Equal(t, host.linkTitle, record["title"], "precondition: the host post is materialized")
	return group, root
}

// announcedNote is the Note embedded in announce's Create.
func announcedNote(announce map[string]any) map[string]any {
	return announce["object"].(map[string]any)["object"].(map[string]any)
}

// embeddedOriginCopy is the origin copy for a peer whose GET serves the same
// document it pushes (Lemmy, Mbin): the embedded Note with the body
// "origin copy".
func embeddedOriginCopy(t *testing.T, announce map[string]any) map[string]any {
	t.Helper()
	served := deepCopyJSON(t, announcedNote(announce))
	served["content"] = "<p>origin copy</p>\n"
	served["source"] = map[string]any{"content": "origin copy", "mediaType": "text/markdown"}
	if _, ok := served["contentMap"]; ok {
		served["contentMap"] = map[string]any{"en": "<p>origin copy</p>\n"}
	}
	return served
}

// deliverMixedComment serves origin (the author host's document, body
// "origin copy") at the announced Note's id, delivers the Announce signed by
// group and drains. embeddedBody is the embedded Note's markdown source,
// checked so the origin copy is known to differ.
func (h *harness) deliverMixedComment(t *testing.T, group *remoteActor, announce map[string]any, embeddedBody string, origin map[string]any) {
	t.Helper()
	note := announcedNote(announce)
	require.Equal(t, embeddedBody, note["source"].(map[string]any)["content"])
	require.Equal(t, note["id"], origin["id"], "precondition: the origin copy is the announced Note")
	require.Equal(t, "origin copy", origin["source"].(map[string]any)["content"])
	h.serveObjectIRI(note["id"].(string), origin)
	require.Equal(t, http.StatusAccepted, h.deliver(group, announce))
	h.drain()
}

// assertMixedComment checks the comment noteID landed from its origin copy,
// fetched once, as a top-level reply to root, in the repo of and attributed to
// authorID's bridged actor, and that the Announce was processed once.
// OriginInstance is the Note id's host (materializer.go:505); in these
// fixtures that is the author's host, authorHost. The DID checks carry the
// author guarantee.
func (h *harness) assertMixedComment(t *testing.T, announceID, noteID, authorID, authorHost string, root *store.APObjectMapping) {
	t.Helper()
	comment, record := h.postRecord(t, noteID)
	assert.Equal(t, materialize.CollectionComment, comment.Collection)
	assert.Equal(t, noteID, comment.APID, "mapped under the author-host Note id")
	assert.Equal(t, authorHost, comment.OriginInstance, "OriginInstance is the Note id's host")
	assert.Equal(t, "origin copy", record["content"], "the body is the origin's, not the embedded copy's")
	assert.Equal(t, 1, h.hitCountIRI(noteID), "the Note is re-fetched from its author's host once")
	rootURI := "at://" + root.DID + "/" + root.Collection + "/" + root.RKey
	reply := record["reply"].(map[string]any)
	assert.Equal(t, rootURI, reply["parent"].(map[string]any)["uri"])
	assert.Equal(t, rootURI, reply["root"].(map[string]any)["uri"])
	author, err := h.actors.GetByAPActorID(context.Background(), authorID)
	require.NoError(t, err)
	assert.Equal(t, author.DID, comment.DID, "the comment lives in the author's repo")
	assert.Equal(t, author.DID, comment.AuthorDID, "the comment is attributed to its author")
	h.requireProcessed(t, announceID)
}

// assertMixedVote checks subject's tally is one up and the vote_events row is
// keyed by the author-host voter.
func assertMixedVote(t *testing.T, h *harness, subject, voter string) {
	t.Helper()
	up, down, found := aggregateOf(t, h, subject)
	require.True(t, found, "the announced vote is counted")
	assert.Equal(t, 1, up)
	assert.Equal(t, 0, down)
	assert.Equal(t, 1, voteRows(t, h, voter), "one vote_events row for the author-host voter")
}

// mixedCommentsPiefedAuthorInLemmy019 (case 1): PieFed's alice comments in
// the Lemmy 0.19 community. PieFed sends the Create bare to the community
// (piefed app/shared/tasks/notes.py:150-196, :220-222) with its /comment/<id>
// (PieFed comments have no friendly id, app/models.py:3134-3140) and audience
// the Lemmy Group; Lemmy re-announces it verbatim (lemmy
// crates/apub/src/activities/community/announce.rs:52-74). The Note is
// refetched from piefed.test, which serves comment_model_to_json's shape
// (piefed-1.8.8/note_served_reply_in_lemmy019.json).
func mixedCommentsPiefedAuthorInLemmy019(t *testing.T) {
	const note = "https://piefed.test/comment/7"
	h := newHarness(t)
	group, root := mixedHostThread(t, h, lemmy019Peer, piefedPeer)
	h.newRemoteActor(piefedAliceID, piefedFixture(t, "actor_person.json"))
	announce := lemmy019Peer.fixture(t, "in_announce_create_note_piefed_author.json")

	h.deliverMixedComment(t, group, announce, "A PieFed reply, as announced.", piefedFixture(t, "note_served_reply_in_lemmy019.json"))

	h.assertMixedComment(t, announce["id"].(string), note, piefedAliceID, "piefed.test", root)
}

// mixedCommentsLemmy019AuthorInPiefed (case 2): Lemmy 0.19's bob comments in
// the PieFed community; PieFed re-announces the received Create
// (piefed app/activitypub/routes.py:2339, :1895-1924). The Note is refetched
// from lemmy019.test.
func mixedCommentsLemmy019AuthorInPiefed(t *testing.T) {
	const note = "https://lemmy019.test/comment/9"
	h := newHarness(t)
	group, root := mixedHostThread(t, h, piefedPeer, lemmy019Peer)
	h.newRemoteActor(lemmy019BobID, person(lemmy019BobID, "bob", nil))
	announce := piefedFixture(t, "in_announce_create_note_lemmy019_author.json")

	h.deliverMixedComment(t, group, announce, "A Lemmy 0.19 reply, as announced.", embeddedOriginCopy(t, announce))

	h.assertMixedComment(t, announce["id"].(string), note, lemmy019BobID, "lemmy019.test", root)
}

// mixedCommentsVotesPylovaAuthorInPiefed (case 3): PyLova's alice comments on
// and upvotes PieFed's post 42; the PieFed Group re-announces both
// (routes.py:2339 and :2381). The comment is refetched from pylova.test, which
// serves comment_model_to_json's shape (pylova-0.3.0/
// note_served_reply_in_piefed.json), and lands; the Like counts.
func mixedCommentsVotesPylovaAuthorInPiefed(t *testing.T) {
	const note = "https://pylova.test/comment/7"
	h := newHarness(t)
	group, root := mixedHostThread(t, h, piefedPeer, pylovaPeer)
	withRealAggregator(t, h)
	h.newRemoteActor(pylovaAliceID, pylovaPeer.fixture(t, "actor_person.json"))
	announce := piefedFixture(t, "in_announce_create_note_pylova_author.json")

	h.deliverMixedComment(t, group, announce, "A PyLova reply, as announced.", pylovaPeer.fixture(t, "note_served_reply_in_piefed.json"))
	like := h.deliverPiefed(t, group, "in_announce_like_page_pylova_voter.json")

	h.assertMixedComment(t, announce["id"].(string), note, pylovaAliceID, "pylova.test", root)
	assertMixedVote(t, h, piefedLinkPost, pylovaAliceID)
	h.requireProcessed(t, like["id"].(string))
}

// mixedCommentsMbinAuthorInLemmy019 (case 4, Lemmy host): Mbin's alice
// comments on a Lemmy 0.19 post. Mbin sends a bare Create to the Group
// (mbin src/Service/ActivityPub/ActivityJsonBuilder.php:84-107) whose Note id
// is the entry-comment route under the remote magazine's local name
// tech@lemmy019.test (src/Factory/ActivityPub/EntryCommentNoteFactory.php:
// 114-129) and whose audience is the Lemmy Group (:61); Lemmy announces it.
func mixedCommentsMbinAuthorInLemmy019(t *testing.T) {
	const note = "https://mbin.test/m/tech@lemmy019.test/t/5/-/comment/8"
	h := newHarness(t)
	group, root := mixedHostThread(t, h, lemmy019Peer, mbinPeer)
	h.newRemoteActor(mbinAliceID, mbinPeer.fixture(t, "actor_person.json"))
	announce := lemmy019Peer.fixture(t, "in_announce_create_note_mbin_author.json")

	h.deliverMixedComment(t, group, announce, "An Mbin reply, as announced.", embeddedOriginCopy(t, announce))

	h.assertMixedComment(t, announce["id"].(string), note, mbinAliceID, "mbin.test", root)
}

// mixedCommentsMbinAuthorInPiefed (case 4, PieFed host): the same Mbin Create
// shape in the PieFed community, re-announced by PieFed (routes.py:2339).
func mixedCommentsMbinAuthorInPiefed(t *testing.T) {
	const note = "https://mbin.test/m/tidetest@piefed.test/t/6/-/comment/9"
	h := newHarness(t)
	group, root := mixedHostThread(t, h, piefedPeer, mbinPeer)
	h.newRemoteActor(mbinAliceID, mbinPeer.fixture(t, "actor_person.json"))
	announce := piefedFixture(t, "in_announce_create_note_mbin_author.json")

	h.deliverMixedComment(t, group, announce, "An Mbin reply, as announced.", embeddedOriginCopy(t, announce))

	h.assertMixedComment(t, announce["id"].(string), note, mbinAliceID, "mbin.test", root)
}

// mixedVotesMbinFavouriteInLemmy019 (case 5, favourite): Mbin's alice
// favourites the Lemmy 0.19 post. Mbin's Like (ActivityJsonBuilder.php:
// 109-143) reaches the Group, which announces it; it counts.
func mixedVotesMbinFavouriteInLemmy019(t *testing.T) {
	h := newHarness(t)
	group, _ := mixedHostThread(t, h, lemmy019Peer, mbinPeer)
	withRealAggregator(t, h)
	h.newRemoteActor(mbinAliceID, mbinPeer.fixture(t, "actor_person.json"))

	like := h.deliverPeer(t, lemmy019Peer, group, "in_announce_like_page_mbin_voter.json")

	assertMixedVote(t, h, lemmy019Post, mbinAliceID)
	h.requireProcessed(t, like["id"].(string))
}

// mixedVotesMbinBoostInLemmy019 (case 5, boost): an Mbin boost is an Announce
// signed by the user (ActivityJsonBuilder.php:177-229, snapshot
// AnnounceTest__testUserBoostEntry; in_announce_user_boost_entry.json with
// its object retargeted to the Lemmy post, a routing field). Tidepool follows
// no Person, so handleAnnounce skips it (internal/ingest/handler.go:400-401):
// nothing is counted and neither bare-drop counter moves.
// P pin, gap mbin-boosts-lost-in-mixed-communities (Q1 deferred).
func mixedVotesMbinBoostInLemmy019(t *testing.T) {
	h := newHarness(t)
	mixedHostThread(t, h, lemmy019Peer, mbinPeer)
	withRealAggregator(t, h)
	bob := h.newRemoteActor(mbinBobID, mbinBobDoc(t))
	boost := mbinPeer.fixture(t, "in_announce_user_boost_entry.json")
	require.Equal(t, mbinBobID, boost["actor"])
	boost["object"] = lemmy019Post
	voteDroppedBefore := VoteBareDropped.Value()
	contentDroppedBefore := ContentBareDropped.Value()

	require.Equal(t, http.StatusAccepted, h.deliver(bob, boost))
	h.drain()

	id := boost["id"].(string)
	reason := skipReasonFor(t, h, id, "")
	assert.Contains(t, reason, "announce from actor we do not follow: https://mbin.test/u/bob",
		"P pin (mbin-boosts-lost-in-mixed-communities): the boost is skipped")
	h.requireProcessed(t, id)
	assert.Equal(t, int64(0), VoteBareDropped.Value()-voteDroppedBefore)
	assert.Equal(t, int64(0), ContentBareDropped.Value()-contentDroppedBefore)
	_, _, found := aggregateOf(t, h, lemmy019Post)
	assert.False(t, found, "the boost counts nothing")
	assert.Equal(t, 0, voteRows(t, h, mbinBobID))
}

// mixedCommentsLemmy019AuthorInMbin (case 6): Lemmy 0.19's bob comments on
// alice's entry /m/tech/t/42, already materialized from the magazine's
// Announce; the magazine relays the received Create (mbin
// src/Repository/ActivityRepository.php:193-204, ActivityJsonBuilder.php:
// 177-229). The Note is refetched from lemmy019.test. The unmapped-root
// ancestor walk is mbin/posts/third_party_announce's.
func mixedCommentsLemmy019AuthorInMbin(t *testing.T) {
	const note = "https://lemmy019.test/comment/10"
	h := newHarness(t)
	group, root := mixedHostThread(t, h, mbinPeer, lemmy019Peer)
	h.newRemoteActor(lemmy019BobID, person(lemmy019BobID, "bob", nil))
	announce := mbinPeer.fixture(t, "in_announce_create_entry_comment_lemmy019_author.json")

	h.deliverMixedComment(t, group, announce, "A Lemmy 0.19 reply, as relayed.", embeddedOriginCopy(t, announce))

	h.assertMixedComment(t, announce["id"].(string), note, lemmy019BobID, "lemmy019.test", root)
}

// mixedVotesPiefedAuthorInLemmy10 (case 7): PieFed's alice upvotes the Lemmy
// 1.0 post /post/1. PieFed's Like (piefed app/shared/tasks/likes.py:74-89)
// reaches the community, which announces it verbatim (lemmy-1.0
// crates/apub/activities/src/community/announce.rs:82-112); it counts.
func mixedVotesPiefedAuthorInLemmy10(t *testing.T) {
	h := newHarness(t)
	group, _ := mixedHostThread(t, h, lemmy10Peer, piefedPeer)
	withRealAggregator(t, h)
	h.newRemoteActor(piefedAliceID, piefedFixture(t, "actor_person.json"))

	like := h.deliverPeer(t, lemmy10Peer, group, "in_announce_like_page_piefed_voter.json")

	assertMixedVote(t, h, lemmy10Post, piefedAliceID)
	h.requireProcessed(t, like["id"].(string))
}
