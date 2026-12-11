package ingest

import (
	"context"
	"expvar"
	"fmt"
	"log/slog"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/identity"
	"tidepool/internal/repo"
	"tidepool/internal/store"
	"tidepool/internal/testutil"
	"tidepool/internal/votes"
)

const (
	directCarolID = "https://lemmy.test/u/carol"
	directEveID   = "https://evil.test/u/eve"
	directErinID  = "https://lemmy.test/u/erin"
	directBadID   = "https://bad.example/u/x"

	// A second hosted Group, and a post announced there.
	directOtherGroupDID     = "did:plc:gfollowother00000000000001"
	directOtherGroupActorID = "https://coves.test/ap/actor/did:plc:gfollowother00000000000001"
	directOtherPostRKey     = "3mdirectother1"
	directOtherPostATURI    = "at://" + directPostAuthorDID + "/social.coves.community.postv2/" + directOtherPostRKey
	directOtherPostObjectID = "https://coves.test/ap/object/" + directPostAuthorDID + "/social.coves.community.postv2/" + directOtherPostRKey

	// A post of the Group's that was announced and then deleted.
	directGonePostRKey     = "3mdirectgone01"
	directGonePostATURI    = "at://" + directPostAuthorDID + "/social.coves.community.postv2/" + directGonePostRKey
	directGonePostObjectID = "https://coves.test/ap/object/" + directPostAuthorDID + "/social.coves.community.postv2/" + directGonePostRKey

	directBanRecordURI = "at://" + groupFollowDID + "/social.coves.moderation.ban/3mdirectban001"
	directBanRecordCID = "bafyreihcc5v7vs3wwofsarbzevgdpc5ptqy5tlubukbx7fvddv5yt5qdue"
	directModeratorDID = "did:plc:gfollowmoderator000000001"

	directVoteCollection = "social.coves.feed.vote"
)

// directRefusalKeys are every key of tidepool_direct_delivery_refusals.
var directRefusalKeys = []string{
	"signer_mismatch", "several_groups", "group_not_federating", "host_blocked",
	"subject_not_in_group", "unsupported_type", "voter_banned", "undo_not_by_actor",
	"too_many_addresses", "foreign_activity_id", "undo_unknown_vote", "malformed_body", "undo_vote_mismatch",
	"reporter_consent_withheld", "report_rejected", "flag_rate_limited",
}

// directRefusals reads one key of tidepool_direct_delivery_refusals (0 when
// the key was never added).
func directRefusals(t *testing.T, key string) int64 {
	t.Helper()
	value := DirectDeliveryRefusals.Get(key)
	if value == nil {
		return 0
	}
	counter, ok := value.(*expvar.Int)
	require.True(t, ok, "tidepool_direct_delivery_refusals[%s] is an expvar.Int", key)
	return counter.Value()
}

// directRefusalSnapshot reads every key of tidepool_direct_delivery_refusals.
func directRefusalSnapshot(t *testing.T) map[string]int64 {
	t.Helper()
	snapshot := map[string]int64{}
	for _, key := range directRefusalKeys {
		snapshot[key] = directRefusals(t, key)
	}
	return snapshot
}

// directLikeID is a Lemmy Like id on host, distinct per seq.
func directLikeID(host string, seq int) string {
	return fmt.Sprintf("https://%s/activities/like/0d1e0000-0000-4000-8000-%012d", host, seq)
}

// directUndo is an Undo by actor of object, addressed to the hosted Group by
// audience as Lemmy sends it.
func directUndo(id, actor string, object any) map[string]any {
	return map[string]any{
		"id":       id,
		"type":     "Undo",
		"actor":    actor,
		"object":   object,
		"audience": groupFollowActorID,
	}
}

// newDirectVoteWorld is newGroupFollowWorld with the Group's native post
// announced (directPostATURI) and the real aggregator behind the dispatcher.
func newDirectVoteWorld(t *testing.T, switchOn bool) (*groupFollowWorld, *votes.Aggregator) {
	t.Helper()
	w := newGroupFollowWorld(t, switchOn)
	testutil.TruncateIfExists(t, w.h.db,
		"group_announce_states", "hosted_community_bans", "hosted_community_ban_deletes")
	w.seedAnnouncedPost(t, groupFollowDID, directPostATURI, directPostRKey, directPostCID)
	return w, withRealAggregator(t, w.h)
}

// lemmySoftware answers "lemmy" for every voter host.
type lemmySoftware struct{}

func (lemmySoftware) Software(context.Context, string, string) string { return "lemmy" }

// noSubjectRefresh repins nothing.
type noSubjectRefresh struct{}

func (noSubjectRefresh) RefreshSubject(context.Context, string) error { return nil }

// withVoteRecords enables per-voter vote records on aggregator as production
// wires them (cmd/tidepool/main.go): records for both directions, every vote
// checked at its origin through a signed client that refuses redirects, here
// routed to the fixture server.
func withVoteRecords(t *testing.T, h *harness, aggregator *votes.Aggregator) {
	t.Helper()
	originClient := ap.NewClient(ap.ClientOptions{
		HTTPClient:            &http.Client{Transport: rewriteTransport{target: h.fixtures.Listener.Addr().String()}},
		Signer:                h.service.Signer(),
		AllowPrivateAddresses: true,
		PerHostRPS:            100000,
		PerHostBurst:          100000,
		MaxAttempts:           1,
		NoRedirects:           true,
	})
	logger := slog.New(slog.NewTextHandler(h.logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	verifier, err := votes.NewOriginVerifier(originClient, lemmySoftware{}, votes.OriginVerifierOptions{}, logger)
	require.NoError(t, err)
	writer, err := votes.NewRecordWriter(h.db, h.manager, h.objects, noSubjectRefresh{},
		votes.RecordWriterOptions{Mode: votes.RecordsBoth, Verifier: verifier}, logger)
	require.NoError(t, err)
	aggregator.SetRecordWriter(writer)
}

// repoVoter bridges actorID as a person with a Tidepool repo (consent ok, a
// genesis profile commit), the voter a vote record is written for, and
// returns its DID.
func repoVoter(t *testing.T, h *harness, actorID, username string) string {
	t.Helper()
	ctx := context.Background()
	minted, err := h.minter.MintActor(ctx, identity.MintRequest{
		ActorType: store.ActorTypePerson, PreferredUsername: username, Instance: "lemmy.test",
	})
	require.NoError(t, err)
	_, err = h.actors.UpsertActor(ctx, store.BridgedActor{
		APActorID:           actorID,
		ActorType:           store.ActorTypePerson,
		DID:                 minted.DID,
		Handle:              minted.Handle,
		PreferredUsername:   username,
		SigningKeyEncrypted: minted.SigningKeyEncrypted,
		ConsentState:        store.ConsentStateOK,
	})
	require.NoError(t, err)
	_, err = h.manager.PutRecord(ctx, minted.DID, "social.coves.actor.profile", "self", map[string]any{
		"$type":       "social.coves.actor.profile",
		"displayName": username,
	})
	require.NoError(t, err, "give the voter a repo")
	return minted.DID
}

// voteRecordsOf lists the feed.vote records in did's repo.
func voteRecordsOf(t *testing.T, h *harness, did string) []repo.RecordEntry {
	t.Helper()
	entries, err := h.manager.ListRecords(context.Background(), did)
	require.NoError(t, err)
	var out []repo.RecordEntry
	for _, entry := range entries {
		if entry.Collection == directVoteCollection {
			out = append(out, entry)
		}
	}
	return out
}

// assertUncounted asserts getVoteAggregates counts no vote on atURI.
func assertUncounted(t *testing.T, h *harness, atURI, msg string) {
	t.Helper()
	view, _ := getVoteAggregates(t, h.db, atURI)
	assert.Equal(t, 0, view.Upvotes, "upvotes on %s: %s", atURI, msg)
	assert.Equal(t, 0, view.Downvotes, "downvotes on %s: %s", atURI, msg)
}

// B4: a voter with a Tidepool repo likes the Group's announced native post by
// direct delivery. The vote becomes a feed.vote record in their repo naming
// the post's at-uri and CID, leaves the served aggregate, and is verified by
// its signature: no fetch of the Like.
func TestDirectVoteFromRepoVoterBecomesRecord(t *testing.T) {
	w, aggregator := newDirectVoteWorld(t, true)
	h := w.h
	withVoteRecords(t, h, aggregator)
	erin := lemmyTestUser(h, directErinID, "erin")
	erinDID := repoVoter(t, h, directErinID, "erin")
	likeID := directLikeID("lemmy.test", 41)
	like := lemmy019Vote(likeID, "Like", directErinID, directPostObjectID, groupFollowActorID)
	// Served, so a fetch of the Like would be counted (and would verify it).
	h.serveObjectIRI(likeID, like)

	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(erin, like))
	h.drain()

	records := voteRecordsOf(t, h, erinDID)
	if assert.Len(t, records, 1, "erin's Like is a feed.vote record in her repo") {
		assert.Equal(t, directVoteCollection, records[0].Value["$type"])
		assert.Equal(t, "up", records[0].Value["direction"])
		assert.Equal(t, map[string]any{
			"uri": "at://did:plc:gfollowauthor0000000000001/social.coves.community.postv2/3mdirectvote1",
			"cid": "bafyreigh2akiscaildcqabsyg3dfr6chu3fgpregiymsck7e7aqa4s52zy",
		}, records[0].Value["subject"])
	}
	assertUncounted(t, h, directPostATURI, "a record vote leaves the aggregate")

	var originCheck string
	assert.NoError(t, h.db.QueryRow(
		`SELECT COALESCE(origin_check, '') FROM vote_events WHERE activity_id = $1`, likeID).Scan(&originCheck),
		"erin's vote_events row")
	assert.Equal(t, "verified", originCheck)
	assert.Equal(t, 0, h.hitCountIRI(likeID), "erin's Like is not fetched")
}

// B5: a Like whose actor is not the signer is refused, whether the signer is
// on the voter's host or another one.
func TestDirectVoteSignedByAnotherActorRefused(t *testing.T) {
	rows := []struct {
		name, signerID, signerName string
	}{
		{name: "signed by another user on the voter's host", signerID: directCarolID, signerName: "carol"},
		{name: "signed by a user on another host", signerID: directEveID, signerName: "eve"},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			w, _ := newDirectVoteWorld(t, true)
			h := w.h
			lemmyTestUser(h, groupFollowBobID, "bob")
			signer := lemmyTestUser(h, row.signerID, row.signerName)

			before := directRefusals(t, "signer_mismatch")
			status := h.deliverToUserInbox(signer,
				lemmy019Vote(directBobLikeID, "Like", groupFollowBobID, directPostObjectID, groupFollowActorID))
			h.drain()

			assert.Equal(t, http.StatusForbidden, status, "refused at the door")

			assert.Equal(t, int64(1), directRefusals(t, "signer_mismatch")-before, "one signer_mismatch refusal")
			assertUncounted(t, h, directPostATURI, "the mis-signed Like")
			assert.Equal(t, 0, voteRows(t, h, groupFollowBobID), "no vote stored for bob")
		})
	}
}

// B6: an Undo of Bob's counted Like by anyone but Bob is refused, however it
// names the Like; Bob's own Undo retracts it.
func TestDirectUndoByAnotherActorRefused(t *testing.T) {
	w, _ := newDirectVoteWorld(t, true)
	h := w.h
	bob := lemmyTestUser(h, groupFollowBobID, "bob")
	carol := lemmyTestUser(h, directCarolID, "carol")
	bobLike := lemmy019Vote(directBobLikeID, "Like", groupFollowBobID, directPostObjectID, groupFollowActorID)

	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob, bobLike))
	h.drain()
	view, _ := getVoteAggregates(t, h.db, directPostATURI)
	assert.Equal(t, 1, view.Upvotes, "bob's Like counts")

	rows := []struct {
		name   string
		object any
	}{
		{name: "embedded Like by bob", object: bobLike},
		{name: "embedded Like with bob's id and actor rewritten to carol",
			object: lemmy019Vote(directBobLikeID, "Like", directCarolID, directPostObjectID, groupFollowActorID)},
		{name: "bob's Like id as a bare string", object: directBobLikeID},
	}
	for i, row := range rows {
		undoID := fmt.Sprintf("https://lemmy.test/activities/undo/0d1e0000-0000-4000-8000-%012d", i+1)
		before := directRefusals(t, "undo_not_by_actor")
		h.deliverToUserInbox(carol, directUndo(undoID, directCarolID, row.object))
		h.drain()

		assert.Equal(t, int64(1), directRefusals(t, "undo_not_by_actor")-before,
			"%s: one undo_not_by_actor refusal", row.name)
		view, _ := getVoteAggregates(t, h.db, directPostATURI)
		assert.Equal(t, 1, view.Upvotes, "%s: bob's Like still counts", row.name)
	}

	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob,
		directUndo("https://lemmy.test/activities/undo/0d1e0000-0000-4000-8000-0000000000b1", groupFollowBobID, bobLike)))
	h.drain()
	view, _ = getVoteAggregates(t, h.db, directPostATURI)
	assert.Equal(t, 0, view.Upvotes, "bob's own Undo retracts his Like")
}

// B7: a repo voter banned from the Group's community, or under a standing
// account takedown label, has their Like refused; once the ban record is
// deleted or the label negated, their next Like counts.
func TestDirectVoteFromBannedVoterRefused(t *testing.T) {
	rows := []struct {
		name string
		// ban bans did in the world and returns what lifts it.
		ban func(t *testing.T, h *harness, did string) (lift func())
	}{
		{name: "community ban record", ban: func(t *testing.T, h *harness, did string) func() {
			bans := store.NewHostedCommunityBans(h.db)
			require.NoError(t, bans.Upsert(context.Background(), store.HostedCommunityBan{
				CommunityDID: groupFollowDID,
				SubjectDID:   did,
				RecordURI:    directBanRecordURI,
				RecordCID:    directBanRecordCID,
				ModeratorDID: directModeratorDID,
			}))
			return func() {
				require.NoError(t, bans.DeleteByRecordURI(context.Background(), groupFollowDID, directBanRecordURI))
			}
		}},
		{name: "standing account takedown label", ban: func(t *testing.T, h *harness, did string) func() {
			labelsRig := newLabelCommitterWith(t, h)
			labelsRig.commit(t, did, "!takedown", false)
			return func() { labelsRig.commit(t, did, "!takedown", true) }
		}},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			w, aggregator := newDirectVoteWorld(t, true)
			h := w.h
			withVoteRecords(t, h, aggregator)
			erin := lemmyTestUser(h, directErinID, "erin")
			erinDID := repoVoter(t, h, directErinID, "erin")
			lift := row.ban(t, h, erinDID)

			bannedLike := lemmy019Vote(directLikeID("lemmy.test", 71), "Like", directErinID, directPostObjectID, groupFollowActorID)
			before := directRefusals(t, "voter_banned")
			h.deliverToUserInbox(erin, bannedLike)
			h.drain()

			assert.Equal(t, int64(1), directRefusals(t, "voter_banned")-before, "one voter_banned refusal")
			assert.Empty(t, voteRecordsOf(t, h, erinDID), "no record for the banned voter's Like")
			assertUncounted(t, h, directPostATURI, "the banned voter's Like")

			lift()
			require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(erin,
				lemmy019Vote(directLikeID("lemmy.test", 72), "Like", directErinID, directPostObjectID, groupFollowActorID)))
			h.drain()

			records := voteRecordsOf(t, h, erinDID)
			if assert.Len(t, records, 1, "erin's Like after the ban is lifted is a record") {
				assert.Equal(t, map[string]any{
					"uri": "at://did:plc:gfollowauthor0000000000001/social.coves.community.postv2/3mdirectvote1",
					"cid": "bafyreigh2akiscaildcqabsyg3dfr6chu3fgpregiymsck7e7aqa4s52zy",
				}, records[0].Value["subject"])
			}
		})
	}
}

// B8: a direct delivery naming the hosted Group is refused, and nothing is
// counted, when its subject is not an announced post of that Group, it names
// two hosted Groups, it is not a vote, its host is blocked, or the Group is
// not federating.
func TestDirectVoteRefusals(t *testing.T) {
	rows := []struct {
		name string
		// arrange prepares the world and returns the signer, the activity and
		// the at-uri that must stay uncounted.
		arrange    func(t *testing.T, w *groupFollowWorld) (*remoteActor, map[string]any, string)
		wantStatus int // 0: the status is not asserted
		wantKey    string
	}{
		{name: "Like of a post announced in another hosted Group",
			arrange: func(t *testing.T, w *groupFollowWorld) (*remoteActor, map[string]any, string) {
				require.Equal(t, directOtherGroupActorID, w.addGroup(t, directOtherGroupDID, "other"))
				w.seedAnnouncedPost(t, directOtherGroupDID, directOtherPostATURI, directOtherPostRKey, directPostCID)
				return lemmyTestUser(w.h, groupFollowBobID, "bob"),
					lemmy019Vote(directBobLikeID, "Like", groupFollowBobID, directOtherPostObjectID, groupFollowActorID),
					directOtherPostATURI
			},
			wantKey: "subject_not_in_group"},
		{name: "Like of a post of this Group no longer announced",
			arrange: func(t *testing.T, w *groupFollowWorld) (*remoteActor, map[string]any, string) {
				w.seedPostState(t, groupFollowDID, directGonePostATURI, directGonePostRKey, directPostCID, "announced")
				w.seedPostState(t, groupFollowDID, directGonePostATURI, directGonePostRKey, "", "deleted")
				return lemmyTestUser(w.h, groupFollowBobID, "bob"),
					lemmy019Vote(directBobLikeID, "Like", groupFollowBobID, directGonePostObjectID, groupFollowActorID),
					directGonePostATURI
			},
			wantKey: "subject_not_in_group"},
		{name: "Like naming two hosted Groups",
			arrange: func(t *testing.T, w *groupFollowWorld) (*remoteActor, map[string]any, string) {
				require.Equal(t, directOtherGroupActorID, w.addGroup(t, directOtherGroupDID, "other"))
				like := lemmy019Vote(directBobLikeID, "Like", groupFollowBobID, directPostObjectID, groupFollowActorID)
				like["cc"] = []any{directOtherGroupActorID}
				return lemmyTestUser(w.h, groupFollowBobID, "bob"), like, directPostATURI
			},
			wantKey: "several_groups"},
		{name: "Question addressed to the Group",
			arrange: func(t *testing.T, w *groupFollowWorld) (*remoteActor, map[string]any, string) {
				return lemmyTestUser(w.h, groupFollowBobID, "bob"), map[string]any{
					"id":       "https://lemmy.test/activities/question/0d1e0000-0000-4000-8000-000000000081",
					"type":     "Question",
					"actor":    groupFollowBobID,
					"name":     "Which one?",
					"oneOf":    []any{map[string]any{"type": "Note", "name": "this"}},
					"to":       []any{groupFollowActorID},
					"audience": groupFollowActorID,
				}, directPostATURI
			},
			wantKey: "unsupported_type"},
		{name: "Like from a blocked host",
			arrange: func(t *testing.T, w *groupFollowWorld) (*remoteActor, map[string]any, string) {
				signer := lemmyTestUser(w.h, directBadID, "x")
				blockHost(t, w.h, "bad.example")
				return signer,
					lemmy019Vote(directLikeID("bad.example", 1), "Like", directBadID, directPostObjectID, groupFollowActorID),
					directPostATURI
			},
			wantStatus: http.StatusForbidden,
			wantKey:    "host_blocked"},
		{name: "Like to a frozen Group",
			arrange: func(t *testing.T, w *groupFollowWorld) (*remoteActor, map[string]any, string) {
				frozenAt := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
				require.NoError(t, w.hosted.SetFrozen(context.Background(), groupFollowDID, &frozenAt))
				return lemmyTestUser(w.h, groupFollowBobID, "bob"),
					lemmy019Vote(directBobLikeID, "Like", groupFollowBobID, directPostObjectID, groupFollowActorID),
					directPostATURI
			},
			wantKey: "group_not_federating"},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			w, _ := newDirectVoteWorld(t, true)
			h := w.h
			signer, activity, uncounted := row.arrange(t, w)

			before := directRefusals(t, row.wantKey)
			status := h.deliverToUserInbox(signer, activity)
			h.drain()

			if row.wantStatus != 0 {
				assert.Equal(t, row.wantStatus, status)
			}
			assert.Equal(t, int64(1), directRefusals(t, row.wantKey)-before, "one %s refusal", row.wantKey)
			assertUncounted(t, h, uncounted, row.name)
		})
	}
}

// B9: a direct Like that names no hosted Group, or arrives with the switch
// off, or arrives on the bridge inbox instead of the Coves inbox, keeps
// today's bare-vote drop: dropped, uncounted, and no direct-delivery refusal.
func TestDirectVoteOutsideTheGateKeepsBareDrop(t *testing.T) {
	rows := []struct {
		name     string
		switchOn bool
		audience string
		// deliver posts the Like signed by bob and returns the status.
		deliver func(h *harness, bob *remoteActor, like map[string]any) int
	}{
		{name: "Like naming no hosted Group", switchOn: true, audience: "https://lemmy.test/c/tech",
			deliver: func(h *harness, bob *remoteActor, like map[string]any) int { return h.deliverToUserInbox(bob, like) }},
		{name: "Like naming the hosted Group with the switch off", switchOn: false, audience: groupFollowActorID,
			deliver: func(h *harness, bob *remoteActor, like map[string]any) int { return h.deliverToUserInbox(bob, like) }},
		{name: "Like naming the hosted Group on the bridge inbox", switchOn: true, audience: groupFollowActorID,
			deliver: func(h *harness, bob *remoteActor, like map[string]any) int { return h.deliver(bob, like) }},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			w, _ := newDirectVoteWorld(t, row.switchOn)
			h := w.h
			bob := lemmyTestUser(h, groupFollowBobID, "bob")

			refusalsBefore := directRefusalSnapshot(t)
			droppedBefore := VoteBareDropped.Value()
			require.Equal(t, http.StatusAccepted, row.deliver(h, bob,
				lemmy019Vote(directBobLikeID, "Like", groupFollowBobID, directPostObjectID, row.audience)))
			h.drain()

			assert.Equal(t, int64(1), VoteBareDropped.Value()-droppedBefore, "the Like is a bare-vote drop")
			_, found := getVoteAggregates(t, h.db, directPostATURI)
			assert.False(t, found, "no aggregate entry for the post")
			assert.Equal(t, refusalsBefore, directRefusalSnapshot(t), "no direct-delivery refusal counted")
		})
	}
}
