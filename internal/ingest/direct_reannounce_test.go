package ingest

import (
	"context"
	"database/sql"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/materialize"
	"tidepool/internal/outbound"
	"tidepool/internal/store"
	"tidepool/internal/testutil"
	"tidepool/internal/votes"
)

// The Group's second follower instance: frank on lemmy2.test, whose shared
// inbox is https://lemmy2.test/inbox.
const reannounceFrankID = "https://lemmy2.test/u/frank"

// newReannounceWorld is newDirectVoteWorld with the Group followed (accepted)
// from lemmy.test (alice) and lemmy2.test (frank), and an empty
// stored_inbound_activities.
func newReannounceWorld(t *testing.T) (*groupFollowWorld, *votes.Aggregator) {
	t.Helper()
	w, aggregator := newDirectVoteWorld(t, true)
	testutil.TruncateIfExists(t, w.h.db, "stored_inbound_activities")
	w.seedFollower(t, groupFollowAliceID)
	w.seedFollower(t, reannounceFrankID)
	return w, aggregator
}

// newReannounceWorker is the outbound worker of
// TestFollowOfHostedGroupIsAcceptedAndDelivered, with switches (nil: none).
func newReannounceWorker(t *testing.T, w *groupFollowWorld, switches outbound.Switches) *outbound.Worker {
	t.Helper()
	h := w.h
	worker, err := outbound.NewWorker(outbound.WorkerOptions{
		DB:                        h.db,
		Actors:                    store.NewAPActors(h.db),
		Objects:                   store.NewOutboundObjects(h.db),
		Signers:                   w.personas,
		Inboxes:                   outbound.NewInboxResolver(h.client, time.Minute),
		Sender:                    h.client,
		Switches:                  switches,
		Lease:                     time.Minute,
		HostedCommunities:         w.hosted,
		GroupFollowers:            store.NewGroupFollowers(h.db),
		NativeCommunityFederation: true,
	})
	require.NoError(t, err)
	return worker
}

// received copies what the inbox recorded: each POST's signature check and
// decoded body.
func (inbox *verifyingInbox) received() ([]error, []map[string]any) {
	inbox.mu.Lock()
	defer inbox.mu.Unlock()
	return append([]error(nil), inbox.verifyErr...), append([]map[string]any(nil), inbox.bodies...)
}

// assertOneAnnounceOf asserts the inbox received exactly one Announce, signed
// by the Group, whose object is the activity innerID.
func assertOneAnnounceOf(t *testing.T, inbox *verifyingInbox, name, innerID string) {
	t.Helper()
	verifyErrs, bodies := inbox.received()
	if !assert.Len(t, bodies, 1, "%s receives one activity", name) {
		return
	}
	assert.NoError(t, verifyErrs[0], "%s: the Announce verifies against the Group's key", name)
	assert.Equal(t, "Announce", bodies[0]["type"], name)
	assert.Equal(t, "https://coves.test/ap/actor/did:plc:gfollowtech00000000000001", bodies[0]["actor"], name)
	object, _ := bodies[0]["object"].(map[string]any)
	assert.Equal(t, innerID, object["id"], "%s: the Announce carries the remote activity", name)
}

// assertNothingReceived asserts the inbox received no POST at all.
func assertNothingReceived(t *testing.T, inbox *verifyingInbox, name string) {
	t.Helper()
	_, bodies := inbox.received()
	assert.Empty(t, bodies, "%s receives nothing", name)
}

// reannounceRow is a Group Announce row with its delivery inboxes.
type reannounceRow struct {
	ActivityID     string
	InnerKind      sql.NullString
	InnerAuthorDID sql.NullString
	Payload        map[string]any
	Inboxes        []string
}

// reannouncesOf lists the Group's Announce rows whose embedded object is the
// activity innerID.
func reannouncesOf(t *testing.T, db *sql.DB, innerID string) []reannounceRow {
	t.Helper()
	rows, err := db.QueryContext(context.Background(), `
		SELECT activity_id, inner_kind, inner_author_did, payload
		  FROM outbound_activities
		 WHERE actor_did = $1 AND kind = 'Announce' AND payload->'object'->>'id' = $2
		 ORDER BY activity_id`, "did:plc:gfollowtech00000000000001", innerID)
	require.NoError(t, err)
	defer rows.Close()
	var out []reannounceRow
	for rows.Next() {
		var row reannounceRow
		var payload []byte
		require.NoError(t, rows.Scan(&row.ActivityID, &row.InnerKind, &row.InnerAuthorDID, &payload))
		require.NoError(t, json.Unmarshal(payload, &row.Payload))
		out = append(out, row)
	}
	require.NoError(t, rows.Err())
	for i := range out {
		out[i].Inboxes = deliveryInboxesOf(t, db, out[i].ActivityID)
	}
	return out
}

// deliveryInboxesOf lists the target inboxes of activityID's deliveries.
func deliveryInboxesOf(t *testing.T, db *sql.DB, activityID string) []string {
	t.Helper()
	rows, err := db.QueryContext(context.Background(),
		`SELECT target_inbox FROM outbound_deliveries WHERE activity_id = $1 ORDER BY target_inbox COLLATE "C"`, activityID)
	require.NoError(t, err)
	defer rows.Close()
	var out []string
	for rows.Next() {
		var inbox string
		require.NoError(t, rows.Scan(&inbox))
		out = append(out, inbox)
	}
	require.NoError(t, rows.Err())
	return out
}

// groupActivitiesMentioning counts the Group's outbound activities whose
// payload mentions id anywhere.
func groupActivitiesMentioning(t *testing.T, db *sql.DB, id string) int {
	t.Helper()
	var n int
	require.NoError(t, db.QueryRowContext(context.Background(), `
		SELECT count(*) FROM outbound_activities
		 WHERE actor_did = $1 AND position($2 in payload::text) > 0`,
		"did:plc:gfollowtech00000000000001", id).Scan(&n))
	return n
}

// storedInbound is one stored_inbound_activities row.
type storedInbound struct {
	GroupDID, ActorID, ActivityType, SubjectURI string
	Body                                        []byte
}

// storedInboundOf lists the stored_inbound_activities rows for activityID.
func storedInboundOf(t *testing.T, db *sql.DB, activityID string) []storedInbound {
	t.Helper()
	rows, err := db.QueryContext(context.Background(), `
		SELECT group_did, actor_id, activity_type, subject_uri, body
		  FROM stored_inbound_activities WHERE activity_id = $1`, activityID)
	require.NoError(t, err, "read stored_inbound_activities")
	defer rows.Close()
	var out []storedInbound
	for rows.Next() {
		var row storedInbound
		require.NoError(t, rows.Scan(&row.GroupDID, &row.ActorID, &row.ActivityType, &row.SubjectURI, &row.Body))
		out = append(out, row)
	}
	require.NoError(t, rows.Err())
	return out
}

// announceDeliveryStates maps each target inbox of activityID to its delivery state
// and last error class.
func announceDeliveryStates(t *testing.T, db *sql.DB, activityID string) map[string][2]string {
	t.Helper()
	rows, err := db.QueryContext(context.Background(), `
		SELECT target_inbox, state, COALESCE(last_error_class, '')
		  FROM outbound_deliveries WHERE activity_id = $1`, activityID)
	require.NoError(t, err)
	defer rows.Close()
	out := map[string][2]string{}
	for rows.Next() {
		var inbox, state, class string
		require.NoError(t, rows.Scan(&inbox, &state, &class))
		out[inbox] = [2]string{state, class}
	}
	require.NoError(t, rows.Err())
	return out
}

// inboxEventOf reads the queued inbox event for activityID as the queue
// hands it to Handler.Process.
func inboxEventOf(t *testing.T, db *sql.DB, activityID string) *store.InboxEvent {
	t.Helper()
	event := &store.InboxEvent{}
	require.NoError(t, db.QueryRowContext(context.Background(), `
		SELECT id, activity_id, type, payload, actor_id, ordering_key, coves_inbox, received_at
		  FROM inbox_events WHERE activity_id = $1`, activityID).Scan(
		&event.ID, &event.ActivityID, &event.Type, &event.Payload, &event.ActorID,
		&event.OrderingKey, &event.CovesInbox, &event.ReceivedAt), "the inbox queued %s", activityID)
	return event
}

// jsonRoundTrip is activity as a peer decodes it off the wire.
func jsonRoundTrip(t *testing.T, activity map[string]any) map[string]any {
	t.Helper()
	body, err := json.Marshal(activity)
	require.NoError(t, err)
	var out map[string]any
	require.NoError(t, json.Unmarshal(body, &out))
	return out
}

// B1 (acceptance): a repo-less Lemmy user's direct vote on the Group's
// announced post is stored verbatim and re-announced by the Group to every
// follower instance but the sender's own (lemmy.test), which receives
// nothing.
func TestDirectVoteFromRepolessVoterIsStoredAndReannounced(t *testing.T) {
	rows := []struct {
		name, voterID, voterName, activityID, wantType string
		body                                           string
	}{
		{
			name: "Like", voterID: "https://lemmy.test/u/bob", voterName: "bob",
			activityID: "https://lemmy.test/activities/like/0d1e0000-0000-4000-8000-000000001001",
			wantType:   "Like",
			body: `{
  "id":    "https://lemmy.test/activities/like/0d1e0000-0000-4000-8000-000000001001",
  "type":  "Like",
  "actor": "https://lemmy.test/u/bob",
  "object":   "https://coves.test/ap/object/did:plc:gfollowauthor0000000000001/social.coves.community.postv2/3mdirectvote1",
  "audience": "https://coves.test/ap/actor/did:plc:gfollowtech00000000000001",
  "lemmy:voteWeight":  {"value": 1,  "note": "kept verbatim"}
}
`,
		},
		{
			name: "Dislike", voterID: "https://lemmy.test/u/dave", voterName: "dave",
			activityID: "https://lemmy.test/activities/dislike/0d1e0000-0000-4000-8000-000000001002",
			wantType:   "Dislike",
			body: `{"type":"Dislike",   "id":"https://lemmy.test/activities/dislike/0d1e0000-0000-4000-8000-000000001002",
	"actor":"https://lemmy.test/u/dave","object":"https://coves.test/ap/object/did:plc:gfollowauthor0000000000001/social.coves.community.postv2/3mdirectvote1",
	"audience":"https://coves.test/ap/actor/did:plc:gfollowtech00000000000001",  "lemmy:voteWeight":{"note":"kept verbatim","value":-1}}`,
		},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			w, _ := newReannounceWorld(t)
			h := w.h
			ctx := context.Background()
			lemmyInbox := w.serveVerifyingInbox(t)
			lemmy2Inbox := w.serveVerifyingInboxAt(t, "lemmy2.test")
			worker := newReannounceWorker(t, w, nil)
			voter := lemmyTestUser(h, row.voterID, row.voterName)
			raw := []byte(row.body)
			var wantObject map[string]any
			require.NoError(t, json.Unmarshal(raw, &wantObject))

			require.Equal(t, http.StatusAccepted, h.deliverRawToUserInbox(voter, raw))
			h.drain()

			announces := reannouncesOf(t, h.db, row.activityID)
			require.Len(t, announces, 1, "the Group announces the %s once", row.wantType)
			assert.Equal(t, sql.NullString{String: row.wantType, Valid: true}, announces[0].InnerKind)
			assert.False(t, announces[0].InnerAuthorDID.Valid, "a repo-less voter has no inner author DID")
			assert.Equal(t, wantObject, announces[0].Payload["object"],
				"the Announce embeds the activity as received, extension property included")
			assert.Equal(t, []string{"https://lemmy2.test/inbox"}, announces[0].Inboxes,
				"one delivery per follower instance other than the sender's")

			drainDeliveries(t, ctx, worker)
			assertNothingReceived(t, lemmyInbox, "https://lemmy.test/inbox, the sender's own host")
			assertOneAnnounceOf(t, lemmy2Inbox, "https://lemmy2.test/inbox", row.activityID)

			stored := storedInboundOf(t, h.db, row.activityID)
			require.Len(t, stored, 1, "the %s is stored once", row.wantType)
			assert.Equal(t, "did:plc:gfollowtech00000000000001", stored[0].GroupDID)
			assert.Equal(t, row.voterID, stored[0].ActorID)
			assert.Equal(t, row.wantType, stored[0].ActivityType)
			assert.Equal(t, "at://did:plc:gfollowauthor0000000000001/social.coves.community.postv2/3mdirectvote1",
				stored[0].SubjectURI)
			assert.Equal(t, raw, stored[0].Body, "the stored body is the signed request body, byte for byte")
		})
	}
}

// B2: a voter with a Tidepool repo is the Announce's inner author, and the
// worker delivers it to the other follower instance (no persona is
// required); the voter's own instance, lemmy.test, has no delivery.
func TestDirectVoteFromRepoVoterIsReannounced(t *testing.T) {
	w, aggregator := newReannounceWorld(t)
	h := w.h
	ctx := context.Background()
	withVoteRecords(t, h, aggregator)
	lemmyInbox := w.serveVerifyingInbox(t)
	lemmy2Inbox := w.serveVerifyingInboxAt(t, "lemmy2.test")
	worker := newReannounceWorker(t, w, nil)
	erin := lemmyTestUser(h, directErinID, "erin")
	erinDID := repoVoter(t, h, directErinID, "erin")
	likeID := "https://lemmy.test/activities/like/0d1e0000-0000-4000-8000-000000002001"

	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(erin,
		lemmy019Vote(likeID, "Like", directErinID, directPostObjectID, groupFollowActorID)))
	h.drain()

	announces := reannouncesOf(t, h.db, likeID)
	require.Len(t, announces, 1, "the Group announces erin's Like once")
	assert.Equal(t, sql.NullString{String: "Like", Valid: true}, announces[0].InnerKind)
	assert.Equal(t, sql.NullString{String: erinDID, Valid: true}, announces[0].InnerAuthorDID,
		"the repo voter is the inner author")

	drainDeliveries(t, ctx, worker)
	assertNothingReceived(t, lemmyInbox, "https://lemmy.test/inbox, the voter's own host")
	assertOneAnnounceOf(t, lemmy2Inbox, "https://lemmy2.test/inbox", likeID)
	assert.Equal(t, map[string][2]string{
		"https://lemmy2.test/inbox": {"delivered", ""},
	}, announceDeliveryStates(t, h.db, announces[0].ActivityID))
}

// B3: the per-actor kill switch on the repo voter's DID parks the Announce of
// their vote: its delivery (to the follower instance that is not the
// voter's own) stays pending and nothing is sent.
func TestDirectVoteReannounceParkedByVoterKillSwitch(t *testing.T) {
	w, aggregator := newReannounceWorld(t)
	h := w.h
	ctx := context.Background()
	withVoteRecords(t, h, aggregator)
	lemmyInbox := w.serveVerifyingInbox(t)
	lemmy2Inbox := w.serveVerifyingInboxAt(t, "lemmy2.test")
	erin := lemmyTestUser(h, directErinID, "erin")
	erinDID := repoVoter(t, h, directErinID, "erin")
	worker := newReannounceWorker(t, w, &outbound.ConfigSwitches{
		DisabledActors: map[string]struct{}{erinDID: {}},
	})
	likeID := "https://lemmy.test/activities/like/0d1e0000-0000-4000-8000-000000003001"

	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(erin,
		lemmy019Vote(likeID, "Like", directErinID, directPostObjectID, groupFollowActorID)))
	h.drain()

	announces := reannouncesOf(t, h.db, likeID)
	require.Len(t, announces, 1, "the Group announces erin's Like once")

	drainDeliveries(t, ctx, worker)
	assert.Equal(t, map[string][2]string{
		"https://lemmy2.test/inbox": {"pending", "switch_parked"},
	}, announceDeliveryStates(t, h.db, announces[0].ActivityID))
	_, lemmyBodies := lemmyInbox.received()
	_, lemmy2Bodies := lemmy2Inbox.received()
	assert.Empty(t, lemmyBodies, "lemmy.test receives nothing")
	assert.Empty(t, lemmy2Bodies, "lemmy2.test receives nothing")
}

// B6: a vote and its Undo are stored and announced exactly once however often
// their inbox event is processed: (a) the same event processed twice, (b) a
// first attempt that fails to store after the vote was applied, then a retry.
func TestDirectVoteReannounceExactlyOnce(t *testing.T) {
	likeID := "https://lemmy.test/activities/like/0d1e0000-0000-4000-8000-000000006001"
	undoID := "https://lemmy.test/activities/undo/0d1e0000-0000-4000-8000-000000006002"

	t.Run("the same event processed twice", func(t *testing.T) {
		w, _ := newReannounceWorld(t)
		h := w.h
		ctx := context.Background()
		bob := lemmyTestUser(h, groupFollowBobID, "bob")
		like := lemmy019Vote(likeID, "Like", groupFollowBobID, directPostObjectID, groupFollowActorID)

		require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob, like))
		h.drain()
		require.NoError(t, h.handler.Process(ctx, inboxEventOf(t, h.db, likeID)), "the Like processed again")

		assert.Len(t, reannouncesOf(t, h.db, likeID), 1, "one Announce of the Like")
		view, _ := getVoteAggregates(t, h.db, directPostATURI)
		assert.Equal(t, 1, view.Upvotes, "the Like counts once")

		require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob, directUndo(undoID, groupFollowBobID, like)))
		h.drain()
		require.NoError(t, h.handler.Process(ctx, inboxEventOf(t, h.db, undoID)), "the Undo processed again")

		assert.Len(t, reannouncesOf(t, h.db, undoID), 1, "one Announce of the Undo")
		assert.Len(t, reannouncesOf(t, h.db, likeID), 1, "still one Announce of the Like")
		view, _ = getVoteAggregates(t, h.db, directPostATURI)
		assert.Equal(t, 0, view.Upvotes, "the Undo retracted the Like")
		assert.Len(t, storedInboundOf(t, h.db, likeID), 1, "the Like is stored once")
		assert.Len(t, storedInboundOf(t, h.db, undoID), 1, "the Undo is stored once")
	})

	t.Run("a failed store retried", func(t *testing.T) {
		w, _ := newReannounceWorld(t)
		h := w.h
		ctx := context.Background()
		bob := lemmyTestUser(h, groupFollowBobID, "bob")

		require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob,
			lemmy019Vote(likeID, "Like", groupFollowBobID, directPostObjectID, groupFollowActorID)))
		event := inboxEventOf(t, h.db, likeID)

		_, err := h.db.ExecContext(ctx, `
			CREATE FUNCTION reannounce_test_refuse_store() RETURNS trigger LANGUAGE plpgsql AS $$
			BEGIN RAISE EXCEPTION 'stored_inbound_activities insert refused by the test'; END $$`)
		require.NoError(t, err)
		t.Cleanup(func() {
			_, err := h.db.ExecContext(context.Background(),
				`DROP FUNCTION IF EXISTS reannounce_test_refuse_store() CASCADE`)
			assert.NoError(t, err, "drop the refusing trigger")
		})
		_, err = h.db.ExecContext(ctx, `
			CREATE TRIGGER reannounce_test_refuse_store BEFORE INSERT ON stored_inbound_activities
			FOR EACH ROW EXECUTE FUNCTION reannounce_test_refuse_store()`)
		require.NoError(t, err, "install the refusing trigger")

		require.Error(t, h.handler.Process(ctx, event), "the first attempt fails to store the Like")

		_, err = h.db.ExecContext(ctx, `DROP TRIGGER reannounce_test_refuse_store ON stored_inbound_activities`)
		require.NoError(t, err)
		require.NoError(t, h.handler.Process(ctx, event), "the retry succeeds")

		assert.Len(t, storedInboundOf(t, h.db, likeID), 1, "the Like is stored once")
		assert.Len(t, reannouncesOf(t, h.db, likeID), 1, "one Announce of the Like")
		view, _ := getVoteAggregates(t, h.db, directPostATURI)
		assert.Equal(t, 1, view.Upvotes, "the Like counts once")
	})
}

// B7: the Undo of a counted remote Like is stored and announced unchanged,
// whether it embeds the Like or names it by id.
func TestDirectVoteUndoIsStoredAndReannounced(t *testing.T) {
	likeID := "https://lemmy.test/activities/like/0d1e0000-0000-4000-8000-000000007001"
	like := lemmy019Vote(likeID, "Like", groupFollowBobID, directPostObjectID, groupFollowActorID)
	rows := []struct {
		name   string
		undoID string
		object any
	}{
		{name: "Undo embedding the Like",
			undoID: "https://lemmy.test/activities/undo/0d1e0000-0000-4000-8000-000000007002", object: like},
		{name: "Undo naming the Like by id",
			undoID: "https://lemmy.test/activities/undo/0d1e0000-0000-4000-8000-000000007003", object: likeID},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			w, _ := newReannounceWorld(t)
			h := w.h
			bob := lemmyTestUser(h, groupFollowBobID, "bob")
			require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob, like))
			h.drain()
			view, _ := getVoteAggregates(t, h.db, directPostATURI)
			require.Equal(t, 1, view.Upvotes, "bob's Like counts")

			undo := directUndo(row.undoID, groupFollowBobID, row.object)
			require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob, undo))
			h.drain()

			announces := reannouncesOf(t, h.db, row.undoID)
			require.Len(t, announces, 1, "the Group announces the Undo once")
			assert.Equal(t, sql.NullString{String: "Undo", Valid: true}, announces[0].InnerKind)
			assert.False(t, announces[0].InnerAuthorDID.Valid, "a repo-less voter has no inner author DID")
			assert.Equal(t, jsonRoundTrip(t, undo), announces[0].Payload["object"],
				"the Announce embeds the Undo unchanged")
			assert.Equal(t, []string{"https://lemmy2.test/inbox"}, announces[0].Inboxes,
				"queued to the follower instance that is not the voter's own")

			stored := storedInboundOf(t, h.db, row.undoID)
			require.Len(t, stored, 1, "the Undo is stored once")
			assert.Equal(t, "Undo", stored[0].ActivityType)
			assert.Equal(t, "https://lemmy.test/u/bob", stored[0].ActorID)
			assert.Equal(t, "at://did:plc:gfollowauthor0000000000001/social.coves.community.postv2/3mdirectvote1",
				stored[0].SubjectURI)
		})
	}
}

// B8: a refused direct vote is neither stored nor announced.
func TestRefusedDirectVoteIsNotReannounced(t *testing.T) {
	rows := []struct {
		name string
		// arrange prepares the world and returns the signer and the activity.
		arrange func(t *testing.T, w *groupFollowWorld) (*remoteActor, map[string]any)
		wantKey string
	}{
		{name: "Like of a post announced in another hosted Group",
			arrange: func(t *testing.T, w *groupFollowWorld) (*remoteActor, map[string]any) {
				require.Equal(t, directOtherGroupActorID, w.addGroup(t, directOtherGroupDID, "other"))
				w.seedAnnouncedPost(t, directOtherGroupDID, directOtherPostATURI, directOtherPostRKey, directPostCID)
				return lemmyTestUser(w.h, groupFollowBobID, "bob"), lemmy019Vote(
					"https://lemmy.test/activities/like/0d1e0000-0000-4000-8000-000000008001",
					"Like", groupFollowBobID, directOtherPostObjectID, groupFollowActorID)
			},
			wantKey: "subject_not_in_group"},
		{name: "Like from a banned repo voter",
			arrange: func(t *testing.T, w *groupFollowWorld) (*remoteActor, map[string]any) {
				erin := lemmyTestUser(w.h, directErinID, "erin")
				erinDID := repoVoter(t, w.h, directErinID, "erin")
				require.NoError(t, store.NewHostedCommunityBans(w.h.db).Upsert(context.Background(), store.HostedCommunityBan{
					CommunityDID: groupFollowDID,
					SubjectDID:   erinDID,
					RecordURI:    directBanRecordURI,
					RecordCID:    directBanRecordCID,
					ModeratorDID: directModeratorDID,
				}))
				return erin, lemmy019Vote(
					"https://lemmy.test/activities/like/0d1e0000-0000-4000-8000-000000008002",
					"Like", directErinID, directPostObjectID, groupFollowActorID)
			},
			wantKey: "voter_banned"},
		{name: "bare Undo of an unknown vote",
			arrange: func(t *testing.T, w *groupFollowWorld) (*remoteActor, map[string]any) {
				return lemmyTestUser(w.h, groupFollowBobID, "bob"), directUndo(
					"https://lemmy.test/activities/undo/0d1e0000-0000-4000-8000-000000008003",
					groupFollowBobID, "https://lemmy.test/activities/like/0d1e0000-0000-4000-8000-000000008004")
			},
			wantKey: "undo_unknown_vote"},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			w, _ := newReannounceWorld(t)
			h := w.h
			signer, activity := row.arrange(t, w)
			activityID := activity["id"].(string)

			before := directRefusals(t, row.wantKey)
			h.deliverToUserInbox(signer, activity)
			h.drain()

			require.Equal(t, int64(1), directRefusals(t, row.wantKey)-before, "one %s refusal", row.wantKey)
			assert.Zero(t, groupActivitiesMentioning(t, h.db, activityID), "the Group announces nothing")
			assert.Empty(t, storedInboundOf(t, h.db, activityID), "nothing is stored")
		})
	}
}

// deliveryStatesOnly is announceDeliveryStates without the error classes.
func deliveryStatesOnly(t *testing.T, db *sql.DB, activityID string) map[string]string {
	t.Helper()
	out := map[string]string{}
	for inbox, state := range announceDeliveryStates(t, db, activityID) {
		out[inbox] = state[0]
	}
	return out
}

// B4: a repo voter's Like and its Undo are both announced before the worker
// runs; the voter withdrawing consent (or vanishing) before the claim cancels
// the Like's Announce, and the Undo's Announce is still delivered.
func TestDirectVoteReannounceFollowsBridgedVoterConsent(t *testing.T) {
	rows := []struct {
		name string
		// withdraw changes the voter's consent before the worker claims.
		withdraw func(t *testing.T, h *harness, voterDID string)
		// undoDelivered asserts the Undo's Announce reached lemmy2.test.
		undoDelivered  bool
		likeID, undoID string
	}{
		{name: "consent nobridge", undoDelivered: true,
			likeID: "https://lemmy.test/activities/like/0d1e0000-0000-4000-8000-000000004001",
			undoID: "https://lemmy.test/activities/undo/0d1e0000-0000-4000-8000-000000004011",
			withdraw: func(t *testing.T, h *harness, _ string) {
				require.NoError(t, h.actors.SetConsentState(context.Background(), directErinID, store.ConsentStateNoBridge))
			}},
		{name: "consent deleted", undoDelivered: true,
			likeID: "https://lemmy.test/activities/like/0d1e0000-0000-4000-8000-000000004002",
			undoID: "https://lemmy.test/activities/undo/0d1e0000-0000-4000-8000-000000004012",
			withdraw: func(t *testing.T, h *harness, _ string) {
				require.NoError(t, h.actors.SetConsentState(context.Background(), directErinID, store.ConsentStateDeleted))
			}},
		{name: "bridged_actors row deleted",
			likeID: "https://lemmy.test/activities/like/0d1e0000-0000-4000-8000-000000004003",
			undoID: "https://lemmy.test/activities/undo/0d1e0000-0000-4000-8000-000000004013",
			withdraw: func(t *testing.T, h *harness, voterDID string) {
				require.NoError(t, h.actors.DeleteActorRow(context.Background(), directErinID, voterDID, nil, nil))
				var n int
				require.NoError(t, h.db.QueryRow(`
					SELECT (SELECT count(*) FROM bridged_actors WHERE did = $1)
					     + (SELECT count(*) FROM ap_actors WHERE did = $1)`, voterDID).Scan(&n))
				require.Zero(t, n, "precondition: the voter's DID is in neither table")
			}},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			w, aggregator := newReannounceWorld(t)
			h := w.h
			ctx := context.Background()
			withVoteRecords(t, h, aggregator)
			lemmyInbox := w.serveVerifyingInbox(t)
			lemmy2Inbox := w.serveVerifyingInboxAt(t, "lemmy2.test")
			worker := newReannounceWorker(t, w, nil)
			erin := lemmyTestUser(h, directErinID, "erin")
			erinDID := repoVoter(t, h, directErinID, "erin")
			likeID, undoID := row.likeID, row.undoID
			like := lemmy019Vote(likeID, "Like", directErinID, directPostObjectID, groupFollowActorID)

			require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(erin, like))
			h.drain()
			require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(erin, directUndo(undoID, directErinID, like)))
			h.drain()
			likeAnnounces := reannouncesOf(t, h.db, likeID)
			require.Len(t, likeAnnounces, 1, "the Group announces erin's Like once")
			undoAnnounces := reannouncesOf(t, h.db, undoID)
			require.Len(t, undoAnnounces, 1, "the Group announces erin's Undo once")

			row.withdraw(t, h, erinDID)
			drainDeliveries(t, ctx, worker)

			assert.Equal(t, map[string]string{
				"https://lemmy2.test/inbox": "cancelled",
			}, deliveryStatesOnly(t, h.db, likeAnnounces[0].ActivityID), "the Like's Announce is cancelled")
			_, lemmyBodies := lemmyInbox.received()
			_, lemmy2Bodies := lemmy2Inbox.received()
			for _, body := range append(lemmyBodies, lemmy2Bodies...) {
				object, _ := body["object"].(map[string]any)
				assert.NotEqual(t, likeID, object["id"], "no inbox receives the Like's Announce")
			}
			if !row.undoDelivered {
				return
			}
			assert.Equal(t, map[string]string{
				"https://lemmy2.test/inbox": "delivered",
			}, deliveryStatesOnly(t, h.db, undoAnnounces[0].ActivityID), "the Undo's Announce is delivered")
			assertNothingReceived(t, lemmyInbox, "https://lemmy.test/inbox, the voter's own host")
			assertOneAnnounceOf(t, lemmy2Inbox, "https://lemmy2.test/inbox", undoID)
		})
	}
}

// B5: a standing account `!takedown` on the repo voter's DID holds the
// Announce of their Like at claim; the label's negation, or its exp lapsing
// through the labels store's lapse check, releases it to the follower
// instance that is not the voter's own.
func TestDirectVoteReannounceHeldUnderVotersAccountTakedown(t *testing.T) {
	rows := []struct {
		name string
		// ban commits the standing label; it returns the exp ("" for none).
		ban func(t *testing.T, labelsRig *labelCommitter, h *harness, voterDID string) string
		// lift lifts it through the labels store.
		lift   func(t *testing.T, labelsRig *labelCommitter, h *harness, voterDID, exp string)
		likeID string
	}{
		{name: "negated", likeID: "https://lemmy.test/activities/like/0d1e0000-0000-4000-8000-000000005001",
			ban: func(t *testing.T, labelsRig *labelCommitter, _ *harness, voterDID string) string {
				labelsRig.commit(t, voterDID, materialize.LabelTakedown, false)
				return ""
			},
			lift: func(t *testing.T, labelsRig *labelCommitter, _ *harness, voterDID, _ string) {
				labelsRig.commit(t, voterDID, materialize.LabelTakedown, true)
			}},
		{name: "exp lapses", likeID: "https://lemmy.test/activities/like/0d1e0000-0000-4000-8000-000000005002",
			ban: func(t *testing.T, labelsRig *labelCommitter, h *harness, voterDID string) string {
				var now time.Time
				require.NoError(t, h.db.QueryRow(`SELECT now()`).Scan(&now))
				exp := now.Add(2 * time.Second).UTC().Format("2006-01-02T15:04:05.000Z")
				labelsRig.commitExp(t, voterDID, materialize.LabelTakedown, exp)
				return exp
			},
			lift: func(t *testing.T, labelsRig *labelCommitter, h *harness, _, exp string) {
				// The lapse check compares exp with the database clock
				// (labels.PostgresStore.ApplyLapsed); there is no clock to
				// advance, so wait for the database clock to pass exp.
				require.Eventually(t, func() bool {
					var past bool
					require.NoError(t, h.db.QueryRow(`SELECT now() > $1::timestamptz`, exp).Scan(&past))
					return past
				}, 10*time.Second, 50*time.Millisecond, "the database clock passes exp %s", exp)
				applied, err := labelsRig.store.ApplyLapsed(context.Background())
				require.NoError(t, err)
				require.Equal(t, 1, applied, "the lapse check applies the account label's lapse once")
			}},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			w, aggregator := newReannounceWorld(t)
			h := w.h
			ctx := context.Background()
			withVoteRecords(t, h, aggregator)
			labelsRig := newTakedownLabelCommitter(t, h)
			lemmyInbox := w.serveVerifyingInbox(t)
			lemmy2Inbox := w.serveVerifyingInboxAt(t, "lemmy2.test")
			worker := newReannounceWorker(t, w, nil)
			erin := lemmyTestUser(h, directErinID, "erin")
			erinDID := repoVoter(t, h, directErinID, "erin")
			likeID := row.likeID

			require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(erin,
				lemmy019Vote(likeID, "Like", directErinID, directPostObjectID, groupFollowActorID)))
			h.drain()
			announces := reannouncesOf(t, h.db, likeID)
			require.Len(t, announces, 1, "the Group announces erin's Like once")

			exp := row.ban(t, labelsRig, h, erinDID)
			drainDeliveries(t, ctx, worker)

			assert.Equal(t, map[string]string{
				"https://lemmy2.test/inbox": "held",
			}, deliveryStatesOnly(t, h.db, announces[0].ActivityID), "the Like's Announce is held under the takedown")
			_, lemmyBodies := lemmyInbox.received()
			_, lemmy2Bodies := lemmy2Inbox.received()
			assert.Empty(t, lemmyBodies, "lemmy.test receives nothing while the label stands")
			assert.Empty(t, lemmy2Bodies, "lemmy2.test receives nothing while the label stands")

			row.lift(t, labelsRig, h, erinDID, exp)
			drainDeliveries(t, ctx, worker)

			assert.Equal(t, map[string]string{
				"https://lemmy2.test/inbox": "delivered",
			}, deliveryStatesOnly(t, h.db, announces[0].ActivityID), "the lift releases the Like's Announce")
			assertNothingReceived(t, lemmyInbox, "https://lemmy.test/inbox, the voter's own host")
			assertOneAnnounceOf(t, lemmy2Inbox, "https://lemmy2.test/inbox", likeID)
		})
	}
}
