package votes

import (
	"context"
	"database/sql"
	"encoding/json"
	stderrors "errors"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/ingest"
	"tidepool/internal/materialize"
	"tidepool/internal/nodeinfo"
	"tidepool/internal/store"
)

// Peer conformance rows for the votes path (docs/PRD_PEER_INTEROP_TESTS.md
// §1.4). Each row is named "<peer>/<cell>/<case>", builds its own harness and
// drives the real ingest handler into the real aggregator. Fixtures live in
// internal/ap/testdata/<peer>-<version>/ with their upstream derivation in that
// directory's MANIFEST.md. Later peers and cells add rows to
// peerConformanceRows.

// PieFed 1.8.8 ids used by the vote fixtures in testdata/piefed-1.8.8.
const (
	piefedGroupID   = "https://piefed.test/c/tidetest"
	piefedPost      = "https://piefed.test/post/42"
	piefedBobID     = "https://piefed.test/u/bob"
	piefedPostRKey  = "3lzpiefed42aa"
	piefedFixtureIn = "piefed-1.8.8"
)

// Mbin 1.11.0 ids used by the vote fixtures in testdata/mbin-1.11.0 (see its
// MANIFEST.md): the magazine /m/tech (mbin GroupFactory.php:113-124) and
// alice's entry /m/tech/t/42 (EntryPageFactory.php:111-122).
const (
	mbinGroupID     = "https://mbin.test/m/tech"
	mbinEntry       = "https://mbin.test/m/tech/t/42"
	mbinBobID       = "https://mbin.test/u/bob"
	mbinCarolID     = "https://lemmy3.test/u/carol"
	mbinEntryRKey   = "3lzmbinentry42"
	mbinFixtureDir  = "mbin-1.11.0"
	mbinActivityIRI = "https://mbin.test/f/object/6a1f0c2e-4b7d-4e19-9a3c-0000000000"
)

type peerConformanceRow struct {
	name string
	run  func(t *testing.T)
}

var peerConformanceRows = []peerConformanceRow{
	{"piefed/votes/announce_like", piefedVotesAnnounceLike},
	{"piefed/votes/pollvote_skip", piefedVotesPollVoteSkip},
	{"piefed/votes/seed_friendly_id", piefedVotesSeedFriendlyID},
	{"mbin/votes/group_relayed_dislike", mbinVotesGroupRelayedDislike},
	{"mbin/votes/bare_like", mbinVotesBareLike},
	{"mbin/votes/boost_announce", mbinVotesBoostAnnounce},
	{"mbin/votes/seed_mbin_id", mbinVotesSeedMbinID},
	{"lemmy10/votes/announce_like", lemmy10VotesAnnounceLike},
	{"lemmy10/votes/undo_dislike", lemmy10VotesUndoDislike},
	{"lemmy10/votes/undo_bare_id", lemmy10VotesUndoBareID},
	{"piefed/votes/seed_v3_absent", piefedVotesSeedV3Absent},
	{"pylova/votes/seed", pylovaVotesSeed},
	{"lemmy10/votes/lemmy10_resolve_failed", lemmy10VotesResolveFailed},
	{"lemmy019/votes/seed", lemmy019VotesSeed},
	{"lemmy019/votes/seed_discovered", lemmy019VotesSeedDiscovered},
	{"lemmy019/votes/seed_discovery_failed", lemmy019VotesSeedDiscoveryFailed},
	{"piefed/votes/local_vote_record", piefedVotesLocalVoteRecord},
	{"pylova/votes/local_vote_record", pylovaVotesLocalVoteRecord},
	{"piefed/votes/remote_voter_not_vouched", piefedVotesRemoteVoterNotVouched},
}

func TestPeerConformance(t *testing.T) {
	for _, row := range peerConformanceRows {
		t.Run(row.name, row.run)
	}
}

// piefedVoteFixture loads internal/ap/testdata/piefed-1.8.8/<file> as the
// activity map deliverVote takes.
func piefedVoteFixture(t *testing.T, file string) map[string]any {
	t.Helper()
	return peerVoteFixture(t, piefedFixtureIn, file)
}

// peerVoteFixture loads internal/ap/testdata/<dir>/<file> as the activity map
// deliverVote takes.
func peerVoteFixture(t *testing.T, dir, file string) map[string]any {
	t.Helper()
	body, err := os.ReadFile(filepath.Join("..", "ap", "testdata", dir, file))
	require.NoError(t, err)
	var activity map[string]any
	require.NoError(t, json.Unmarshal(body, &activity))
	return activity
}

// newPiefedVoteHandler builds the real ingest handler over the real aggregator
// with the PieFed community tidetest followed (accepted) and post 42 bridged
// into that community's repo, the binding an announced vote is checked
// against (aggregator.go subjectBelongsToCommunity).
func newPiefedVoteHandler(t *testing.T) (*ingest.Handler, *sql.DB) {
	t.Helper()
	return newPeerVoteHandler(t, piefedGroupID, "tidetest", "piefed.test", piefedPost, piefedPostRKey)
}

// newPeerVoteHandler builds the real ingest handler over the real aggregator
// with the community groupID (preferredUsername, instance) followed (accepted)
// and subject bridged into that community's repo under rkey.
func newPeerVoteHandler(t *testing.T, groupID, preferredUsername, instance, subject, rkey string) (*ingest.Handler, *sql.DB) {
	t.Helper()
	return newPeerVoteHandlerSeeded(t, groupID, preferredUsername, instance, func(objects store.APObjects, _ *fakeRecords) {
		bridgeSubject(t, objects, subject, rkey)
	})
}

// newPeerVoteHandlerSeeded is newPeerVoteHandler with the bridged subjects
// seeded by seed, over the aggregator's own record reader (the one
// materialize.CommunityDIDOf resolves a comment's thread root through).
func newPeerVoteHandlerSeeded(t *testing.T, groupID, preferredUsername, instance string, seed func(store.APObjects, *fakeRecords)) (*ingest.Handler, *sql.DB) {
	t.Helper()
	database := testDB(t)
	agg, objects, records := testAggregatorWithRecords(t, database)
	seed(objects, records)
	return newPeerVoteHandlerOver(t, database, agg, objects, groupID, preferredUsername, instance), database
}

// newPeerVoteHandlerOver builds the real ingest handler over agg with the
// community groupID (preferredUsername, instance) followed (accepted) and its
// repo at testDID.
func newPeerVoteHandlerOver(t *testing.T, database *sql.DB, agg *Aggregator, objects store.APObjects, groupID, preferredUsername, instance string) *ingest.Handler {
	t.Helper()
	ctx := context.Background()

	communities := store.NewCommunities(database)
	_, err := communities.UpsertCommunity(ctx, store.Community{
		APGroupID:         groupID,
		DID:               testDID,
		PreferredUsername: preferredUsername,
		Instance:          instance,
	})
	require.NoError(t, err)
	require.NoError(t, communities.SetFollowState(ctx, groupID, store.FollowStateAccepted))

	handler, err := ingest.NewHandler(ingest.HandlerOptions{
		Materializer:   &stubMaterializer{t: t},
		Fetcher:        &stubFetcher{t: t},
		Objects:        objects,
		Actors:         store.NewBridgedActors(database),
		Communities:    communities,
		Tombstones:     store.NewTombstones(database),
		Records:        &fakeRecords{records: map[string]map[string]any{}},
		Votes:          agg,
		Instances:      store.NewInstances(database),
		Echo:           e2eClassifier(t, database, objects),
		ServiceActorID: e2eServiceID,
	})
	require.NoError(t, err)
	return handler
}

// requireTally asserts the served aggregate for post 42.
func requireTally(t *testing.T, database *sql.DB, wantUp, wantDown int, when string) {
	t.Helper()
	requireSubjectTally(t, database, piefedPost, wantUp, wantDown, when)
}

// requireSubjectTally asserts the served aggregate for subject.
func requireSubjectTally(t *testing.T, database *sql.DB, subject string, wantUp, wantDown int, when string) {
	t.Helper()
	up, down, found := counts(t, database, subject)
	require.True(t, found, "%s: %s has an aggregate row", when, subject)
	assert.Equal(t, wantUp, up, "%s: upvotes", when)
	assert.Equal(t, wantDown, down, "%s: downvotes", when)
}

// piefedVotesAnnounceLike (V1, E). PieFed fans every vote in a local community
// out as Announce{Like|Dislike} from the Group with the inner @context removed
// (shared/tasks/likes.py:107-131). A Like may carry the voter's emoji in
// `content` (likes.py:88-89); PieFed itself reads it as an EmojiReact-style
// upvote (activitypub/routes.py:2364-2367), so Tidepool counting it +1 and
// ignoring the emoji is the expected result. An undo is a FRESH vote object:
// send_vote mints vote_id with gibberish(15) on every call, also for
// vote_to_undo (likes.py:71-74), and wraps that copy in Undo (likes.py:92-106),
// so the inner Dislike id is never the id of the Dislike being withdrawn.
// Tidepool retracts it through the (voter, subject) fallback
// (internal/votes/aggregator.go:384-435).
func piefedVotesAnnounceLike(t *testing.T) {
	handler, database := newPiefedVoteHandler(t)

	like := piefedVoteFixture(t, "in_announce_like_page_emoji.json")
	require.Equal(t, "❤️", like["object"].(map[string]any)["content"], "the fixture carries an emoji")
	deliverVote(t, handler, piefedGroupID, like)
	requireTally(t, database, 1, 0, "after alice's emoji Like")

	dislike := piefedVoteFixture(t, "in_announce_dislike_page.json")
	deliverVote(t, handler, piefedGroupID, dislike)
	requireTally(t, database, 1, 1, "after bob's Dislike")

	undo := piefedVoteFixture(t, "in_announce_undo_dislike_page.json")
	innerID := undo["object"].(map[string]any)["object"].(map[string]any)["id"]
	require.NotEqual(t, dislike["object"].(map[string]any)["id"], innerID,
		"the Undo's inner Dislike id is freshly minted, not the original's")
	deliverVote(t, handler, piefedGroupID, undo)
	requireTally(t, database, 1, 0, "after bob's Undo{Dislike} with a fresh inner id")

	var bobLive int
	require.NoError(t, database.QueryRow(`
		SELECT COUNT(*) FROM vote_events
		WHERE voter_ap_id = $1 AND subject_ap_id = $2 AND NOT undone`,
		piefedBobID, piefedPost).Scan(&bobLive))
	assert.Equal(t, 0, bobLive, "bob has no live vote on post 42 after the undo")
}

// piefedVotesPollVoteSkip (V2, E). PieFed federates a poll vote as PollVote
// {object: the post, choice_text} announced by the Group
// (shared/tasks/likes.py:176-222), and marking a reply as the accepted answer
// as ChooseAnswer {object: the reply} announced by the Group
// (shared/tasks/notes.py:242-300). Neither is a Like/Dislike, so each is a
// named, non-retryable skip out of handleAnnounce's default branch
// (internal/ingest/handler.go:446-452) and leaves the tally as it was.
// handler.Process is called directly because deliverVote requires a nil error.
func piefedVotesPollVoteSkip(t *testing.T) {
	handler, database := newPiefedVoteHandler(t)
	deliverVote(t, handler, piefedGroupID, piefedVoteFixture(t, "in_announce_like_page_emoji.json"))
	requireTally(t, database, 1, 0, "baseline")

	for _, tc := range []struct {
		fixture, announceID, reason string
	}{
		{
			"in_announce_pollvote_question.json",
			"https://piefed.test/activities/announce/Vp1aN2nO3uN4cE5",
			"unsupported announced activity type PollVote",
		},
		{
			"in_announce_chooseanswer_note.json",
			"https://piefed.test/activities/announce/Vc1aN2nO3uN4cE5",
			"unsupported announced activity type ChooseAnswer",
		},
	} {
		activity := piefedVoteFixture(t, tc.fixture)
		payload, err := json.Marshal(activity)
		require.NoError(t, err)
		err = handler.Process(context.Background(), &store.InboxEvent{
			ActivityID: tc.announceID,
			Payload:    payload,
			ActorID:    piefedGroupID,
		})
		var skipErr *materialize.SkipError
		require.True(t, stderrors.As(err, &skipErr), "%s: want a SkipError, got %v", tc.fixture, err)
		assert.Equal(t, tc.announceID, skipErr.APID, tc.fixture)
		assert.Equal(t, tc.reason, skipErr.Reason, tc.fixture)
		requireTally(t, database, 1, 0, "after "+tc.fixture)
	}
}

// recordingTransport records every request the seeder sends and answers none
// of them: the row asserts that no request is made at all.
type recordingTransport struct {
	mu   sync.Mutex
	urls []string
}

func (r *recordingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.urls = append(r.urls, req.URL.String())
	return nil, stderrors.New("recordingTransport: no request may leave this test")
}

func (r *recordingTransport) requested() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.urls...)
}

// piefedVotesSeedFriendlyID (V3, P). PieFed mints a local post's AP id in the
// friendly form /c/<community>@<host>/p/<id>/<slug> whenever the community's
// post_url_type is unset or "friendly" (app/models.py:2488-2496), so a bridged
// PieFed post can carry that id. Tidepool's seeder only parses
// Lemmy's /post/<n> scheme (internal/votes/seed.go:147-150), so a friendly id
// is a silent no-op: no HTTP call, nil error, no aggregate seeded. This pins
// today's behaviour; seeding through PieFed's own API (G9b) was decided out of
// scope (Q12: no), gap piefed-vote-seed-friendly-ids-never-seeded.
func piefedVotesSeedFriendlyID(t *testing.T) {
	const friendlyID = "https://piefed.test/c/tidetest@piefed.test/p/42/slug"
	database := testDB(t)
	agg, objects := testAggregator(t, database)
	bridgeSubject(t, objects, friendlyID, piefedPostRKey)

	transport := &recordingTransport{}
	seeder, err := NewLemmySeeder(agg, fixedSoftware("lemmy"), &http.Client{Transport: transport}, "tidepool-test/0", nil, permitAllHosts{})
	require.NoError(t, err)

	require.NoError(t, seeder.SeedPostCounts(context.Background(), friendlyID, piefedGroupID))
	assert.Empty(t, transport.requested(), "a friendly id makes no HTTP call")
	_, _, found := counts(t, database, friendlyID)
	assert.False(t, found, "and seeds no aggregate")
}

// newMbinVoteHandler is newPeerVoteHandler with the Mbin magazine /m/tech
// followed and alice's entry /m/tech/t/42 bridged into its repo.
func newMbinVoteHandler(t *testing.T) (*ingest.Handler, *sql.DB) {
	t.Helper()
	return newPeerVoteHandler(t, mbinGroupID, "tech", "mbin.test", mbinEntry, mbinEntryRKey)
}

func mbinVoteFixture(t *testing.T, file string) map[string]any {
	t.Helper()
	return peerVoteFixture(t, mbinFixtureDir, file)
}

// processSkip runs one activity through Handler.Process and returns the
// SkipError it must end in (deliverVote requires a nil error).
func processSkip(t *testing.T, handler *ingest.Handler, signer string, activity map[string]any) *materialize.SkipError {
	t.Helper()
	payload, err := json.Marshal(activity)
	require.NoError(t, err)
	err = handler.Process(context.Background(), &store.InboxEvent{
		ActivityID: activity["id"].(string),
		Payload:    payload,
		ActorID:    signer,
	})
	var skipErr *materialize.SkipError
	require.True(t, stderrors.As(err, &skipErr), "%s: want a SkipError, got %v", activity["id"], err)
	return skipErr
}

// mbinVotesGroupRelayedDislike (V1, E). A remote user's Dislike on content in
// a local magazine is re-announced by the magazine (mbin
// src/MessageHandler/ActivityPub/Inbox/DislikeHandler.php:70-87, :81-85), the
// stored payload resent verbatim minus @context (src/Repository/
// ActivityRepository.php:193-204) inside the magazine's Announce
// (src/Service/ActivityPub/ActivityJsonBuilder.php:177-229); the Undo{Dislike}
// likewise (DislikeHandler.php:88-105, :99-103). The third-host voter carol is
// counted down +1 under the magazine's vouching
// (internal/ingest/handler.go:427-428), and the announced undo retracts it
// (internal/ingest/consent.go:346).
func mbinVotesGroupRelayedDislike(t *testing.T) {
	handler, database := newMbinVoteHandler(t)

	dislike := mbinVoteFixture(t, "in_announce_dislike_entry_third_host.json")
	require.Equal(t, mbinCarolID, dislike["object"].(map[string]any)["actor"], "the voter is on a third host")
	deliverVote(t, handler, mbinGroupID, dislike)
	requireSubjectTally(t, database, mbinEntry, 0, 1, "after carol's relayed Dislike")

	deliverVote(t, handler, mbinGroupID, mbinVoteFixture(t, "in_announce_undo_dislike_entry_third_host.json"))
	requireSubjectTally(t, database, mbinEntry, 0, 0, "after carol's relayed Undo{Dislike}")
}

// mbinVotesBareLike (V2, P). Mbin builds a favourite as a bare Like
// (ActivityJsonBuilder.php:109-143, snapshot LikeTest__testLikeEntry) and its
// withdrawal as a bare Undo{Like} (:145-175, snapshot UndoTest__testUndoLikeEntry),
// signed by the voter. Tidepool counts a vote only inside a community
// Announce: the bare Like is dropped by dropBareVote (internal/ingest/
// handler.go:312-323) and the bare Undo{Like} by handleUndo
// (internal/ingest/consent.go:336-345), each a named skip that raises
// VoteBareDropped by one. carol's relayed Dislike is the baseline the tally
// keeps. Gap mbin-favourite-like-bare-dropped (G5, Q1 deferred).
func mbinVotesBareLike(t *testing.T) {
	handler, database := newMbinVoteHandler(t)
	deliverVote(t, handler, mbinGroupID, mbinVoteFixture(t, "in_announce_dislike_entry_third_host.json"))
	requireSubjectTally(t, database, mbinEntry, 0, 1, "baseline")

	for _, tc := range []struct {
		fixture, reason string
	}{
		{"in_like_entry.json", "bare Like is not counted: votes count only inside a community Announce"},
		{"in_undo_like_entry.json", "bare undo of a vote is not applied: votes count only inside a community Announce"},
	} {
		activity := mbinVoteFixture(t, tc.fixture)
		require.Equal(t, mbinBobID, activity["actor"], tc.fixture)
		droppedBefore := ingest.VoteBareDropped.Value()
		skipErr := processSkip(t, handler, mbinBobID, activity)
		assert.Equal(t, int64(1), ingest.VoteBareDropped.Value()-droppedBefore, "%s: VoteBareDropped +1", tc.fixture)
		assert.Equal(t, activity["id"], skipErr.APID, tc.fixture)
		assert.Equal(t, tc.reason, skipErr.Reason, tc.fixture)
		requireSubjectTally(t, database, mbinEntry, 0, 1, "P pin (mbin-favourite-like-bare-dropped): after "+tc.fixture)
	}
}

// mbinVotesBoostAnnounce (V3, P). An Mbin boost is an Announce by the
// boosting user, string object, cc the user's followers, no audience
// (ActivityJsonBuilder.php:177-229, snapshot AnnounceTest__testUserBoostEntry).
// handleAnnounce accepts content only from a followed community, so the
// Person-signed Announce is skipped before anything is fetched
// (internal/ingest/handler.go:374-375) and is counted as neither a bare vote
// nor bare content. Gap mbin-boost-person-announce-skipped (G5, Q1 deferred).
func mbinVotesBoostAnnounce(t *testing.T) {
	handler, database := newMbinVoteHandler(t)
	deliverVote(t, handler, mbinGroupID, mbinVoteFixture(t, "in_announce_dislike_entry_third_host.json"))
	requireSubjectTally(t, database, mbinEntry, 0, 1, "baseline")

	boost := mbinVoteFixture(t, "in_announce_user_boost_entry.json")
	require.Equal(t, mbinBobID, boost["actor"])
	votesBefore := ingest.VoteBareDropped.Value()
	contentBefore := ingest.ContentBareDropped.Value()
	skipErr := processSkip(t, handler, mbinBobID, boost)

	assert.Equal(t, mbinActivityIRI+"19", skipErr.APID)
	assert.Equal(t, "announce from actor we do not follow: https://mbin.test/u/bob", skipErr.Reason)
	assert.Equal(t, int64(0), ingest.VoteBareDropped.Value()-votesBefore, "VoteBareDropped does not move")
	assert.Equal(t, int64(0), ingest.ContentBareDropped.Value()-contentBefore, "ContentBareDropped does not move")
	requireSubjectTally(t, database, mbinEntry, 0, 1, "P pin (mbin-boost-person-announce-skipped): after bob's boost")
}

// mbinVotesSeedMbinID (V4, P). Mbin's entry ids are /m/<magazine>/t/<id>
// (EntryPageFactory.php:111-122, config/mbin_routes/activity_pub.yaml:120-125)
// and Mbin serves no Lemmy /api/v3 endpoint. Tidepool's seeder parses only
// Lemmy's /post/<n> scheme (internal/votes/seed.go:148-150, :235-250), so an
// Mbin entry is a silent no-op: no HTTP call, nil error, no aggregate seeded.
// Q12 decided no Mbin vote seeding; gap mbin-vote-seed-unsupported.
func mbinVotesSeedMbinID(t *testing.T) {
	database := testDB(t)
	agg, objects := testAggregator(t, database)
	bridgeSubject(t, objects, mbinEntry, mbinEntryRKey)

	transport := &recordingTransport{}
	seeder, err := NewLemmySeeder(agg, fixedSoftware("lemmy"), &http.Client{Transport: transport}, "tidepool-test/0", nil, permitAllHosts{})
	require.NoError(t, err)

	// Both checks run whatever the other says: recordingTransport fails every
	// request, so a request the seeder makes and then swallows must still
	// fail the no-HTTP check, and one it surfaces must fail the error check.
	seedErr := seeder.SeedPostCounts(context.Background(), mbinEntry, mbinGroupID)
	assert.Empty(t, transport.requested(), "an Mbin entry id makes no HTTP call")
	assert.NoError(t, seedErr, "an Mbin entry id is a silent no-op")
	_, _, found := counts(t, database, mbinEntry)
	assert.False(t, found, "and seeds no aggregate")
}

// Lemmy 1.0.0-beta.3 ids used by the vote fixtures in
// testdata/lemmy-1.0.0-beta.3 (see its MANIFEST.md): the community /c/tech,
// alice's post /post/1 and her comment /comment/1 on it, voted on by bob.
const (
	lemmy10GroupID     = "https://lemmy10.test/c/tech"
	lemmy10Post        = "https://lemmy10.test/post/1"
	lemmy10Comment     = "https://lemmy10.test/comment/1"
	lemmy10BobID       = "https://lemmy10.test/u/bob"
	lemmy10PostRKey    = "3lzlemmy10p1a"
	lemmy10CommentRKey = "3lzlemmy10c1a"
	lemmy10FixtureDir  = "lemmy-1.0.0-beta.3"
)

func lemmy10VoteFixture(t *testing.T, file string) map[string]any {
	t.Helper()
	return peerVoteFixture(t, lemmy10FixtureDir, file)
}

// newLemmy10VoteHandler follows /c/tech and bridges the vote subject as
// materialize stores a Lemmy comment: /post/1 a postv2 in its author's repo
// naming the community, /comment/1 a comment in its own author's repo whose
// reply.root is that post. The comment binds to /c/tech only through its
// thread root (materialize.CommunityDIDOf, community.go:67), so an announced
// vote on it counts only if that binding holds.
func newLemmy10VoteHandler(t *testing.T) (*ingest.Handler, *sql.DB) {
	t.Helper()
	return newPeerVoteHandlerSeeded(t, lemmy10GroupID, "tech", "lemmy10.test", func(objects store.APObjects, records *fakeRecords) {
		bridgePostV2(t, objects, records, lemmy10Post, lemmy10PostRKey, testDID)
		bridgeSubjectAs(t, objects, lemmy10Comment, lemmy10CommentRKey, commentAuthorDID, materialize.CollectionComment)
		records.put(commentAuthorDID, materialize.CollectionComment, lemmy10CommentRKey, map[string]any{
			"reply": map[string]any{
				"root": map[string]any{
					"uri": "at://" + postAuthorDID + "/" + materialize.CollectionPostV2 + "/" + lemmy10PostRKey,
					"cid": testCID,
				},
			},
		})
	})
}

// lemmy10VotesAnnounceLike (V1, E). Lemmy 1.0 sends a vote as Like|Dislike
// {actor, object: the voted object's id, audience} (lemmy-1.0
// crates/apub/activities/src/protocol/voting/vote.rs, asset voting/like_note.json)
// and the community re-sends it inside its Announce (send_activity_in_community,
// activities/src/community/announce.rs). bob's Like on alice's comment counts
// +1 on the COMMENT and puts nothing on the post it replies to.
func lemmy10VotesAnnounceLike(t *testing.T) {
	handler, database := newLemmy10VoteHandler(t)

	like := lemmy10VoteFixture(t, "in_announce_like_note.json")
	require.Equal(t, lemmy10Comment, like["object"].(map[string]any)["object"], "the Like targets the comment")
	deliverVote(t, handler, lemmy10GroupID, like)
	requireSubjectTally(t, database, lemmy10Comment, 1, 0, "after bob's announced Like")
	_, _, found := counts(t, database, lemmy10Post)
	assert.False(t, found, "the post the comment replies to gets no aggregate")
}

// lemmy10VotesUndoDislike (V2, E). Lemmy 1.0 withdraws a vote with
// Undo{object: the vote, nested} (lemmy-1.0 activities/src/voting/undo_vote.rs:32,
// protocol/voting/undo_vote.rs IdOrNestedObject), announced by the community.
// The fixture's inner Dislike carries a fresh id, not the original's, so the
// row's main case retracts bob's Dislike through the (voter, subject)
// fallback (internal/votes/aggregator.go:420-435). The by_id subcase nests the
// original Dislike's id, so the by-id step (aggregator.go:388-418) retracts
// it, and a replay of that undo after bob re-votes must retract nothing: the
// fallback alone would retract the re-vote, so it cannot mask the by-id step.
func lemmy10VotesUndoDislike(t *testing.T) {
	t.Run("by_id", lemmy10VotesUndoDislikeByID)
	handler, database := newLemmy10VoteHandler(t)

	dislike := lemmy10VoteFixture(t, "in_announce_dislike_comment.json")
	deliverVote(t, handler, lemmy10GroupID, dislike)
	requireSubjectTally(t, database, lemmy10Comment, 0, 1, "after bob's announced Dislike")

	undo := lemmy10VoteFixture(t, "in_announce_undo_dislike_comment.json")
	require.NotEqual(t, dislike["object"].(map[string]any)["id"],
		undo["object"].(map[string]any)["object"].(map[string]any)["id"],
		"the Undo nests a fresh inner Dislike id")
	deliverVote(t, handler, lemmy10GroupID, undo)
	requireSubjectTally(t, database, lemmy10Comment, 0, 0, "after bob's announced Undo{Dislike}")

	var bobLive int
	require.NoError(t, database.QueryRow(`
		SELECT COUNT(*) FROM vote_events
		WHERE voter_ap_id = $1 AND subject_ap_id = $2 AND NOT undone`,
		lemmy10BobID, lemmy10Comment).Scan(&bobLive))
	assert.Equal(t, 0, bobLive, "bob has no live vote on the comment after the undo")
}

// lemmy10VotesUndoDislikeByID is undo_dislike's by-id half: the announced
// Undo nests bob's original Dislike id (a copy of the fixture with the inner
// id set to the Dislike's and fresh Undo and Announce ids).
func lemmy10VotesUndoDislikeByID(t *testing.T) {
	handler, database := newLemmy10VoteHandler(t)

	dislike := lemmy10VoteFixture(t, "in_announce_dislike_comment.json")
	deliverVote(t, handler, lemmy10GroupID, dislike)
	requireSubjectTally(t, database, lemmy10Comment, 0, 1, "after bob's announced Dislike")

	undoByID := func(n string) map[string]any {
		undo := lemmy10VoteFixture(t, "in_announce_undo_dislike_comment.json")
		undo["id"] = "https://lemmy10.test/activities/announce/undo/7e1a0c2e-0000-4000-8000-0000000002" + n
		inner := undo["object"].(map[string]any)
		inner["id"] = "https://lemmy10.test/activities/undo/7e1a0c2e-0000-4000-8000-0000000001" + n
		inner["object"].(map[string]any)["id"] = "https://lemmy10.test/activities/dislike/7e1a0c2e-0000-4000-8000-000000000034"
		return undo
	}
	deliverVote(t, handler, lemmy10GroupID, undoByID("35"))
	requireSubjectTally(t, database, lemmy10Comment, 0, 0, "after the by-id Undo{Dislike}")

	deliverVote(t, handler, lemmy10GroupID, lemmy10VoteFixture(t, "in_announce_like_note.json"))
	requireSubjectTally(t, database, lemmy10Comment, 1, 0, "after bob's re-vote Like")

	deliverVote(t, handler, lemmy10GroupID, undoByID("36"))
	requireSubjectTally(t, database, lemmy10Comment, 1, 0, "after a replayed by-id Undo{Dislike}")
}

// lemmy10VotesUndoBareID (V3, synthetic input, not a Lemmy 1.0 interop gap).
// Lemmy 1.0's own sender always nests the vote (lemmy-1.0
// crates/apub/activities/src/voting/undo_vote.rs:32). Its shared inbox
// cannot relay another platform's bare-id Undo: SharedInboxActivities is
// #[serde(untagged)] (activities/src/activity_lists.rs:40) and lists
// UndoFollow (:46) before the RawAnnouncableActivities catch-all (:51), so a
// bare-id Undo parses as UndoFollow, fails its Follow dereference
// (following/undo_follow.rs:64-70), and is never announced. No bare-id Undo
// reaches Tidepool from Lemmy 1.0. The row pins Tidepool's skip of the
// synthetic input as "undo carries no inline activity"
// (internal/ingest/consent.go:329-332), so the vote stays counted. The bare
// id is the Like's activity id, so a by-id retraction like the one in
// internal/votes/aggregator.go:388-418 could resolve it.
func lemmy10VotesUndoBareID(t *testing.T) {
	handler, database := newLemmy10VoteHandler(t)
	deliverVote(t, handler, lemmy10GroupID, lemmy10VoteFixture(t, "in_announce_like_note.json"))
	requireSubjectTally(t, database, lemmy10Comment, 1, 0, "baseline")

	undo := lemmy10VoteFixture(t, "in_announce_undo_vote_bare_id.json")
	require.Equal(t, "https://lemmy10.test/activities/like/7e1a0c2e-0000-4000-8000-000000000030",
		undo["object"].(map[string]any)["object"], "the Undo's object is the Like's bare id")
	skipErr := processSkip(t, handler, lemmy10GroupID, undo)
	assert.Equal(t, "https://lemmy10.test/activities/undo/7e1a0c2e-0000-4000-8000-000000000036", skipErr.APID)
	assert.Equal(t, "undo carries no inline activity", skipErr.Reason)
	requireSubjectTally(t, database, lemmy10Comment, 1, 0, "synthetic bare-id Undo: after the bare-id Undo")
}

// seedGateRig is a LemmySeeder whose software lookup is the REAL
// nodeinfo.Cache over the instances table. newSeedGateRig stores every
// host's row fresh so the cache answers without discovery;
// newDiscoveringSeedGateRig stores none, so the cache runs discovery through
// the rig's transport. That transport records every URL and answers through
// answer; its logger keeps every record.
type seedGateRig struct {
	database  *sql.DB
	agg       *Aggregator
	objects   store.APObjects
	transport *answeringTransport
	logs      *capturingHandler
	seeder    *LemmySeeder
}

func newSeedGateRig(t *testing.T, software map[string]string, answer func(*http.Request) (int, string)) *seedGateRig {
	t.Helper()
	ctx := context.Background()
	database := testDB(t)
	agg, objects := testAggregator(t, database)
	instances := store.NewInstances(database)
	for host, name := range software {
		require.NoError(t, instances.RecordSoftware(ctx, host, name, name, "", time.Now()))
	}
	// Discovery would go through refusingTransport: a fresh row needs none.
	return buildSeedGateRig(t, database, agg, objects, refusingTransport{}, answer)
}

// newDiscoveringSeedGateRig is a seedGateRig with no instances row for host
// (testDB does not truncate instances, so an earlier row is deleted) whose
// nodeinfo discovery goes through the same recording transport as the
// seeder's API requests.
func newDiscoveringSeedGateRig(t *testing.T, host string, answer func(*http.Request) (int, string)) *seedGateRig {
	t.Helper()
	database := testDB(t)
	agg, objects := testAggregator(t, database)
	_, err := database.ExecContext(context.Background(), `DELETE FROM instances WHERE host = $1`, host)
	require.NoError(t, err)
	return buildSeedGateRig(t, database, agg, objects, nil, answer)
}

// buildSeedGateRig wires the rig; a nil discovery sends nodeinfo discovery
// through the rig's own transport.
func buildSeedGateRig(t *testing.T, database *sql.DB, agg *Aggregator, objects store.APObjects,
	discovery http.RoundTripper, answer func(*http.Request) (int, string)) *seedGateRig {
	t.Helper()
	rig := &seedGateRig{database: database, agg: agg, objects: objects,
		transport: &answeringTransport{answer: answer}, logs: &capturingHandler{}}
	if discovery == nil {
		discovery = rig.transport
	}
	fetcher, err := nodeinfo.NewFetcher(&http.Client{Transport: discovery}, "tidepool-test/0")
	require.NoError(t, err)
	cache, err := nodeinfo.NewCache(nodeinfo.CacheOptions{Fetcher: fetcher, Store: store.NewInstances(database)})
	require.NoError(t, err)
	rig.seeder, err = NewLemmySeeder(agg, cache, &http.Client{Transport: rig.transport}, "tidepool-test/0", slog.New(rig.logs), permitAllHosts{})
	require.NoError(t, err)
	return rig
}

// warnOrAbove counts the seeder's log records at Warn or Error.
func (r *seedGateRig) warnOrAbove() int {
	return r.logs.count(slog.LevelWarn) + r.logs.count(slog.LevelError)
}

// answeringTransport records every request URL and answers each with
// answer's status and JSON body.
type answeringTransport struct {
	recordingTransport
	answer func(*http.Request) (int, string)
}

func (a *answeringTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	a.mu.Lock()
	a.urls = append(a.urls, req.URL.String())
	a.mu.Unlock()
	status, body := a.answer(req)
	return &http.Response{
		StatusCode: status,
		Header:     http.Header{"Content-Type": {"application/json"}},
		Body:       io.NopCloser(strings.NewReader(body)),
		Request:    req,
	}, nil
}

// v3Absent is a host without Lemmy's API: every /api/v3/* answers 404.
func v3Absent(req *http.Request) (int, string) {
	if strings.HasPrefix(req.URL.Path, "/api/v3/") {
		return http.StatusNotFound, `{"error":"404 Not Found"}`
	}
	return http.StatusNotFound, ""
}

// requireSeedSkipped seeds postID in communityIRI on a host whose stored
// software is "piefed" and requires the quiet skip: nil error, no request,
// no aggregate, nothing logged at Warn or above.
func requireSeedSkipped(t *testing.T, host, postID, rkey, communityIRI string) {
	t.Helper()
	rig := newSeedGateRig(t, map[string]string{host: "piefed"}, v3Absent)
	bridgeSubject(t, rig.objects, postID, rkey)

	seedErr := rig.seeder.SeedPostCounts(context.Background(), postID, communityIRI)
	assert.NoError(t, seedErr, "a non-Lemmy community host is a quiet skip")
	assert.Empty(t, rig.transport.requested(), "no Lemmy API request goes to a non-Lemmy host")
	_, _, found := counts(t, rig.database, postID)
	assert.False(t, found, "and no aggregate is seeded")
	assert.Equal(t, 0, rig.warnOrAbove(), "and nothing is logged at Warn or above")
}

// piefedVotesSeedV3Absent (G9, acceptance). PieFed 1.8.8 serves no Lemmy
// /api/v3 (its API is /api/alpha), so a /post/<n> post in a PieFed community
// must not be seeded through /api/v3/post: the request 404s and every
// backfilled PieFed post logged a seeding failure in production. The seeder
// asks the community host's stored nodeinfo software ("piefed") first and
// skips quietly.
func piefedVotesSeedV3Absent(t *testing.T) {
	requireSeedSkipped(t, "piefed.test", piefedPost, piefedPostRKey, piefedGroupID)
}

// PyLova 0.3.0 ids (testdata/pylova-0.3.0/MANIFEST.md): community gardening.
// A PyLova post id is friendly unless its title cannot be slugified, when
// Post.generate_ap_id falls back to /post/<id> (pylova app/models.py:2369-2380);
// that fallback is the shape that reaches the software gate.
const (
	pylovaGroupID  = "https://pylova.test/c/gardening"
	pylovaPost     = "https://pylova.test/post/42"
	pylovaPostRKey = "3lzpylova42aa"
)

// pylovaVotesSeed (G9). PyLova reports nodeinfo software "piefed"
// (pylova app/activitypub/routes.py:181, :208) and serves no Lemmy /api/v3,
// so seeding is the same quiet skip as PieFed's.
func pylovaVotesSeed(t *testing.T) {
	requireSeedSkipped(t, "pylova.test", pylovaPost, pylovaPostRKey, pylovaGroupID)
}

// lemmy10VotesResolveFailed (G9). Lemmy 1.0 answers an anonymous
// resolve_object for a post it has no local copy of with 400
// {"error":"resolve_object_failed",...} (testdata/lemmy-1.0.0-beta.3/
// err_resolve_object_failed.json), where 0.19 said couldnt_find_object. That
// is the same miss: nil error, one request and no retry, no aggregate,
// nothing logged at Warn or above. Any other 400 error, and a 500 even with
// the miss body, stays a failure that leaves an earlier baseline as it was.
// The post's own host lemmy3.test is stored as "piefed": the gate reads the
// community's host, so gating on the post's host would skip the request.
func lemmy10VotesResolveFailed(t *testing.T) {
	const crossHostPost = "https://lemmy3.test/post/7"
	const resolveURL = "https://lemmy10.test/api/v3/resolve_object?q=https%3A%2F%2Flemmy3.test%2Fpost%2F7"
	resolveFailed, err := os.ReadFile(filepath.Join("..", "ap", "testdata", lemmy10FixtureDir, "err_resolve_object_failed.json"))
	require.NoError(t, err)

	for _, tc := range []struct {
		name     string
		status   int
		body     string
		baseline bool
		wantErr  bool
	}{
		{"resolve_object_failed is a miss", http.StatusBadRequest, string(resolveFailed), false, false},
		{"another 400 error is a failure", http.StatusBadRequest, `{"error":"unrelated_error"}`, true, true},
		{"a 500 with the miss body is a failure", http.StatusInternalServerError, string(resolveFailed), true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rig := newSeedGateRig(t, map[string]string{"lemmy10.test": "lemmy", "lemmy3.test": "piefed"},
				func(req *http.Request) (int, string) {
					if req.Method == http.MethodGet && req.URL.Path == "/api/v3/resolve_object" {
						return tc.status, tc.body
					}
					return http.StatusNotFound, ""
				})
			bridgeSubject(t, rig.objects, crossHostPost, "3lzlemmy3p7aa")
			if tc.baseline {
				require.NoError(t, rig.agg.SeedAggregates(context.Background(), crossHostPost, 5, 1))
			}

			seedErr := rig.seeder.SeedPostCounts(context.Background(), crossHostPost, lemmy10GroupID)
			assert.Equal(t, []string{resolveURL}, rig.transport.requested(), "one resolve_object request, no retry")
			up, down, found := counts(t, rig.database, crossHostPost)
			if !tc.wantErr {
				assert.NoError(t, seedErr)
				assert.False(t, found, "a miss seeds no aggregate")
				assert.Equal(t, 0, rig.warnOrAbove(), "a miss logs nothing at Warn or above")
				return
			}
			assert.Error(t, seedErr)
			require.True(t, found)
			assert.Equal(t, 5, up, "a failure leaves the baseline unchanged")
			assert.Equal(t, 1, down, "a failure leaves the baseline unchanged")
		})
	}
}

// lemmy019VotesSeed (G9 guard). A community host stored as "lemmy" (Lemmy
// 0.19 reports nodeinfo software "lemmy") is still seeded: a same-host
// /post/321 is GET /api/v3/post?id=321, and its counts become the aggregate.
func lemmy019VotesSeed(t *testing.T) {
	const post = "https://lemmy019.test/post/321"
	rig := newSeedGateRig(t, map[string]string{"lemmy019.test": "lemmy"}, func(req *http.Request) (int, string) {
		if req.URL.Path == "/api/v3/post" && req.URL.Query().Get("id") == "321" {
			return http.StatusOK, `{"post_view":{"counts":{"upvotes":128,"downvotes":9}}}`
		}
		return http.StatusNotFound, ""
	})
	bridgeSubject(t, rig.objects, post, "3lzlemmy019p321")

	require.NoError(t, rig.seeder.SeedPostCounts(context.Background(), post, "https://lemmy019.test/c/tech"))
	assert.Equal(t, []string{"https://lemmy019.test/api/v3/post?id=321"}, rig.transport.requested())
	up, down, found := counts(t, rig.database, post)
	require.True(t, found, "a Lemmy community host is seeded")
	assert.Equal(t, 128, up)
	assert.Equal(t, 9, down)
}

// The discovery rows' community host and same-host post. The host is not
// lemmy019.test, whose row lemmy019VotesSeed stores.
const (
	lemmy019DiscoveryHost      = "lemmy019-discovery.test"
	lemmy019DiscoveryPost      = "https://lemmy019-discovery.test/post/321"
	lemmy019DiscoveryCommunity = "https://lemmy019-discovery.test/c/tech"
	lemmy019WellKnownURL       = "https://lemmy019-discovery.test/.well-known/nodeinfo"
	lemmy019NodeinfoURL        = "https://lemmy019-discovery.test/nodeinfo/2.1"
	lemmy019PostAPIURL         = "https://lemmy019-discovery.test/api/v3/post?id=321"
)

// lemmy019SeedAnswer answers the seeder's GET /api/v3/post?id=321 with
// 128/9 and hands every nodeinfo path to nodeinfoAnswer.
func lemmy019SeedAnswer(nodeinfoAnswer func(*http.Request) (int, string)) func(*http.Request) (int, string) {
	return func(req *http.Request) (int, string) {
		if req.URL.Path == "/api/v3/post" && req.URL.Query().Get("id") == "321" {
			return http.StatusOK, `{"post_view":{"counts":{"upvotes":128,"downvotes":9}}}`
		}
		return nodeinfoAnswer(req)
	}
}

// requireLemmy019Seeded requires the post's aggregate to be 128/9.
func requireLemmy019Seeded(t *testing.T, database *sql.DB) {
	t.Helper()
	up, down, found := counts(t, database, lemmy019DiscoveryPost)
	require.True(t, found, "the Lemmy community host's post is seeded")
	assert.Equal(t, 128, up)
	assert.Equal(t, 9, down)
}

// lemmy019VotesSeedDiscovered (G9 guard, real discovery). A Lemmy community
// host with no instances row is discovered through the seeder's nodeinfo
// cache: /.well-known/nodeinfo links the 2.1 document, whose software.name
// is "lemmy" (testdata/lemmy-1.0.0-beta.3/nodeinfo_2_1.json; 0.19 reports
// the same name), the row is stored as "lemmy", and the post is seeded
// through GET /api/v3/post?id=321.
func lemmy019VotesSeedDiscovered(t *testing.T) {
	document, err := os.ReadFile(filepath.Join("..", "ap", "testdata", lemmy10FixtureDir, "nodeinfo_2_1.json"))
	require.NoError(t, err)
	rig := newDiscoveringSeedGateRig(t, lemmy019DiscoveryHost, lemmy019SeedAnswer(func(req *http.Request) (int, string) {
		switch req.URL.Path {
		case "/.well-known/nodeinfo":
			return http.StatusOK, `{"links":[{"rel":"http://nodeinfo.diaspora.software/ns/schema/2.1","href":"` +
				lemmy019NodeinfoURL + `"}]}`
		case "/nodeinfo/2.1":
			return http.StatusOK, string(document)
		}
		return http.StatusNotFound, ""
	}))
	bridgeSubject(t, rig.objects, lemmy019DiscoveryPost, "3lzlemmy019p321")

	require.NoError(t, rig.seeder.SeedPostCounts(context.Background(), lemmy019DiscoveryPost, lemmy019DiscoveryCommunity))
	assert.Equal(t, []string{lemmy019WellKnownURL, lemmy019NodeinfoURL, lemmy019PostAPIURL}, rig.transport.requested(),
		"nodeinfo is discovered, then the counts are asked for")
	requireLemmy019Seeded(t, rig.database)
	instance, err := store.NewInstances(rig.database).Get(context.Background(), lemmy019DiscoveryHost)
	require.NoError(t, err)
	assert.Equal(t, "lemmy", instance.SoftwareName, "the discovered software is stored")
}

// lemmy019VotesSeedDiscoveryFailed (G9 guard, failed discovery). A community
// host with no instances row whose nodeinfo discovery fails (here
// /.well-known/nodeinfo answers 500) has unknown software, which is not a
// confirmed non-Lemmy host: the seeder keeps the pre-gate behaviour and asks
// GET /api/v3/post?id=321, so a Lemmy host whose discovery blipped is still
// seeded, and nothing logs it as non-Lemmy.
func lemmy019VotesSeedDiscoveryFailed(t *testing.T) {
	rig := newDiscoveringSeedGateRig(t, lemmy019DiscoveryHost, lemmy019SeedAnswer(func(*http.Request) (int, string) {
		return http.StatusInternalServerError, `{"error":"internal"}`
	}))
	bridgeSubject(t, rig.objects, lemmy019DiscoveryPost, "3lzlemmy019p321")

	require.NoError(t, rig.seeder.SeedPostCounts(context.Background(), lemmy019DiscoveryPost, lemmy019DiscoveryCommunity))
	assert.Equal(t, []string{lemmy019WellKnownURL, lemmy019PostAPIURL}, rig.transport.requested(),
		"discovery fails, and the counts are still asked for")
	requireLemmy019Seeded(t, rig.database)
	for _, message := range rig.logs.messages() {
		assert.NotContains(t, message, "not Lemmy", "an unknown host is never logged as non-Lemmy")
		assert.NotContains(t, message, "does not run Lemmy", "an unknown host is never logged as non-Lemmy")
	}
}

// peerVoteOriginCase is one announced vote delivered through the real ingest
// handler into an aggregator whose record writer checks each vote at its
// origin with the real verifier: the fake origin answers 404 for every Like
// id and serves the voter's Person document (voterDocument in dir), and each
// host's nodeinfo software is software.
type peerVoteOriginCase struct {
	dir, fixture, voterDocument   string
	groupID, groupName, groupHost string
	subject, subjectRKey          string
	software                      map[string]string
	wantVerdict                   string
	wantRecord                    bool
}

// peerVoteOrigin delivers the case's Announce{Like} signed by the community
// for an eligible voter (bridged, consent ok, with a repo) and checks the
// stored origin verdict, the stored announcer and whether the vote became a
// feed.vote record in the voter's repo.
func peerVoteOrigin(t *testing.T, c peerVoteOriginCase) {
	t.Helper()
	w, origin, _ := originWorldOn(t, recordsBoth, c.software, 1, 5)
	subjectURI := bridgeSubject(t, w.objects, c.subject, c.subjectRKey)
	handler := newPeerVoteHandlerOver(t, w.db, w.agg, w.objects, c.groupID, c.groupName, c.groupHost)

	announce := peerVoteFixture(t, c.dir, c.fixture)
	require.Equal(t, c.groupID, announce["actor"], "the community announces the vote")
	inner := announce["object"].(map[string]any)
	likeID, voter := inner["id"].(string), inner["actor"].(string)
	require.Equal(t, c.subject, inner["object"])
	var person ap.Object
	body, err := os.ReadFile(filepath.Join("..", "ap", "testdata", c.dir, c.voterDocument))
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(body, &person))
	require.Equal(t, voter, person.ID, "the voter's Person document is the Like's actor")
	origin.answer(voter, originAnswer{object: &person})
	w.eligibleVoter(t, voter, aliceDID)

	deliverVote(t, handler, c.groupID, announce)

	assert.Equal(t, verdict(c.wantVerdict), readOriginCheck(t, w.db, likeID).verdict, "vote_events.origin_check")
	assert.Equal(t, sql.NullString{String: c.groupID, Valid: true}, readAnnouncedBy(t, w.db, likeID),
		"vote_events.announced_by is the community that signed the Announce")
	if !c.wantRecord {
		assert.Empty(t, w.voteRecords(t, aliceDID), "no feed.vote record")
		assert.Equal(t, sql.NullString{}, readVoteRow(t, w.db, likeID).recordState, "the vote stays aggregate")
		requireSubjectTally(t, w.db, c.subject, 1, 0, "the unvouched Like is counted")
		return
	}
	records := w.voteRecords(t, aliceDID)
	require.Len(t, records, 1, "the vouched Like is a feed.vote record in the voter's repo")
	assert.Equal(t, map[string]any{"uri": subjectURI, "cid": testCID}, records[0].Value["subject"])
	assert.Equal(t, "up", records[0].Value["direction"])
	assert.Equal(t, written(), readVoteRow(t, w.db, likeID).recordState)
	requireSubjectTally(t, w.db, c.subject, 0, 0, "the recorded Like is not counted twice")
}

// piefedVotesLocalVoteRecord (E). PieFed federates a vote in one of its
// own communities only inside the community's Announce (shared/tasks/
// likes.py:107-131) and answers 404 for the inner Like id (activitypub/
// routes.py:2212-2224). The community on the voter's own PieFed host signed
// the Announce, the voter resolves to its Person document, so the vote is
// community_vouched and becomes alice's feed.vote record.
func piefedVotesLocalVoteRecord(t *testing.T) {
	peerVoteOrigin(t, peerVoteOriginCase{
		dir: piefedFixtureIn, fixture: "in_announce_like_page_emoji.json", voterDocument: "actor_person.json",
		groupID: piefedGroupID, groupName: "tidetest", groupHost: "piefed.test",
		subject: piefedPost, subjectRKey: piefedPostRKey,
		software:    map[string]string{"piefed.test": "piefed"},
		wantVerdict: "community_vouched", wantRecord: true,
	})
}

// pylovaVotesLocalVoteRecord (E). PyLova sends a local community vote as
// PieFed does (pylova app/shared/tasks/likes.py:55-131) and answers its inner
// Like id 404 (app/activitypub/routes.py:2119-2133); its nodeinfo software is
// "piefed" (routes.py:181, :208). Same outcome as PieFed's.
func pylovaVotesLocalVoteRecord(t *testing.T) {
	peerVoteOrigin(t, peerVoteOriginCase{
		dir: "pylova-0.3.0", fixture: "in_announce_like_page.json", voterDocument: "actor_person.json",
		groupID: pylovaGroupID, groupName: "gardening", groupHost: "pylova.test",
		subject: "https://pylova.test/c/gardening/p/42/slug", subjectRKey: pylovaPostRKey,
		software:    map[string]string{"pylova.test": "piefed"},
		wantVerdict: "community_vouched", wantRecord: true,
	})
}

// piefedVotesRemoteVoterNotVouched (E). A PyLova user's Like re-announced
// by a PieFed community (in_announce_like_page_pylova_voter.json): the inner
// Like answers 404 at pylova.test, but the community that signed is on another
// host than the voter, so it vouches for nothing and the vote stays
// not_found and aggregate, though both hosts run PieFed software and the
// voter resolves.
func piefedVotesRemoteVoterNotVouched(t *testing.T) {
	peerVoteOrigin(t, peerVoteOriginCase{
		dir: piefedFixtureIn, fixture: "in_announce_like_page_pylova_voter.json", voterDocument: "../pylova-0.3.0/actor_person.json",
		groupID: piefedGroupID, groupName: "tidetest", groupHost: "piefed.test",
		subject: piefedPost, subjectRKey: piefedPostRKey,
		software:    map[string]string{"piefed.test": "piefed", "pylova.test": "piefed"},
		wantVerdict: "not_found", wantRecord: false,
	})
}
