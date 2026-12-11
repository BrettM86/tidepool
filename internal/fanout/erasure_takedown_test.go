package fanout

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"testing"

	"github.com/bluesky-social/indigo/atproto/labeling"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/errors"
	"tidepool/internal/labels"
	"tidepool/internal/labels/labelstest"
	"tidepool/internal/outbound"
	"tidepool/internal/store"
	"tidepool/internal/testutil"
)

// Chunk 06 batch 3b: the guarantees keyed on actor_did stay whole for Group
// rows. An author's erasure reaches every instance their announced content
// went to; a takedown of a hosted-Group subject never goes down the
// bridged-community takedown path.

// The lemmy.test follower of the Group; its shared inbox is served by the
// harness's follower inbox server.
const (
	fanDaveID     = "https://lemmy.test/u/dave"
	fanLemmyInbox = "https://lemmy.test/inbox"
)

// B15: a native author's post announced into a Group followed from
// lemmy.test, its Announce{Create} delivered. The destructive opt-out
// (the consumer's opt-out, then Purger.DeleteRemoteContent) sends
// Delete{Person} with removeData:true, signed by the author persona, to
// every follower inbox the Announce reached, lemmy.test's included, and it is
// delivered, not poisoned as cross_authority. The Announce then answers 410
// and the outbox no longer lists the post (both served before the purge).
func TestFanoutErasure_DestructiveOptOutReachesGroupFollowers(t *testing.T) {
	ctx := context.Background()
	w := newFanoutWorld(t)
	require.NoError(t, w.followers.Upsert(ctx, store.GroupFollower{
		GroupDID:        fanGroupDID,
		FollowerActorID: fanDaveID,
		FollowerInbox:   fanLemmyInbox,
		State:           store.GroupFollowerAccepted,
	}))
	svc := w.newService(t)
	authorPost(t, svc, "create", fanPostRKey, fanCIDA, "first title")
	accept(t, svc, "create", fanPostURI, fanCIDA)

	rows := groupAnnounces(t, w.db)
	require.Len(t, rows, 1, "one Announce{Create} is queued")
	announce := rows[0]
	require.Equal(t, []string{"https://a.test/inbox", "https://b.test/inbox", "https://lemmy.test/inbox"}, announce.Inboxes)

	inbox, client := w.serveFollowerInbox(t)
	worker := w.worker(t, client)
	runWorkerUntilIdle(t, worker)
	require.Equal(t, []deliveryOutcome{
		{Inbox: "https://a.test/inbox", State: "delivered"},
		{Inbox: "https://b.test/inbox", State: "delivered"},
		{Inbox: "https://lemmy.test/inbox", State: "delivered"},
	}, deliveriesOf(t, w.db, announce.ActivityID), "the Announce{Create} reached every follower inbox")

	announcePath := strings.TrimPrefix(announce.ActivityID, fanUserOrigin)
	require.True(t, strings.HasPrefix(announcePath, "/ap/activity/"), announcePath)
	code, _ := w.getUserOrigin(t, announcePath)
	require.Equal(t, http.StatusOK, code, "the Announce is served before the purge")
	require.Equal(t, []string{fanPageID}, outboxPageIDs(t, w), "the outbox lists the post before the purge")

	optOutWithSweep(t, w.db, fanAuthorDID)
	purger := outbound.NewPurger(w.db, fanUserOrigin, w.enqueuer).
		WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil)))
	require.NoError(t, purger.DeleteRemoteContent(ctx, fanAuthorDID))
	runWorkerUntilIdle(t, worker)

	var personDeleteID string
	require.NoError(t, w.db.QueryRowContext(ctx, `
		SELECT activity_id FROM outbound_activities
		 WHERE actor_did = $1 AND kind = 'Delete'`, fanAuthorDID).Scan(&personDeleteID),
		"the purge enqueued one Delete{Person} for the author")
	assert.Equal(t, []deliveryOutcome{
		{Inbox: "https://a.test/inbox", State: "delivered"},
		{Inbox: "https://b.test/inbox", State: "delivered"},
		{Inbox: "https://lemmy.test/inbox", State: "delivered"},
	}, deliveriesOf(t, w.db, personDeleteID),
		"Delete{Person} is delivered to every inbox the Announce reached, none poisoned as cross_authority")

	var lemmyDeletes []receivedPost
	for _, p := range inbox.received() {
		if p.path == "lemmy.test/inbox" && p.body["type"] == "Delete" {
			lemmyDeletes = append(lemmyDeletes, p)
		}
	}
	require.Len(t, lemmyDeletes, 1, "lemmy.test receives one Delete")
	got := lemmyDeletes[0]
	assert.Equal(t, "https://coves.social/ap/actor/did:plc:fanoutauthor000000000001#main-key", got.keyID)
	assert.NoError(t, got.verifyErr, "the Delete verifies against the author persona's key")
	assert.Equal(t, "https://coves.social/ap/actor/did:plc:fanoutauthor000000000001", got.verifiedActor)
	assert.Equal(t, "https://coves.social/ap/actor/did:plc:fanoutauthor000000000001", actorIDOf(got.body["actor"]))
	assert.Equal(t, "https://coves.social/ap/actor/did:plc:fanoutauthor000000000001", actorIDOf(got.body["object"]),
		"the Delete's object is the author persona")
	assert.Equal(t, true, got.body["removeData"])

	code, _ = w.getUserOrigin(t, announcePath)
	assert.Equal(t, http.StatusGone, code, "the withdrawn author's Announce answers 410")
	assert.Equal(t, []string{}, outboxPageIDs(t, w), "the outbox no longer lists the withdrawn author's post")
}

// The bridged control of B16: a second native author's post in a bridged
// Lemmy community.
const (
	fanBridgedCommunityDID  = "did:plc:fanoutbridged0000000000001"
	fanBridgedCommunityAPID = "https://lemmy.test/c/bridged"
	fanBridgedPostURI       = "at://did:plc:fanoutother0000000000001/social.coves.community.postv2/3mfanbridge01"
	fanBridgedPageID        = "https://coves.social/ap/object/did:plc:fanoutother0000000000001/social.coves.community.postv2/3mfanbridge01"
)

// recordingInboxes resolves the bridged community's inbox, records every
// resolution and refuses (failing the test) to resolve the Group's own actor.
type recordingInboxes struct {
	t     *testing.T
	mu    sync.Mutex
	calls []string
}

func (r *recordingInboxes) ResolveInbox(_ context.Context, actorID string) (string, error) {
	r.mu.Lock()
	r.calls = append(r.calls, actorID)
	r.mu.Unlock()
	switch actorID {
	case fanGroupActorID:
		r.t.Errorf("the takedown path resolved the hosted Group's own inbox (%s)", actorID)
		return "", fmt.Errorf("no inbox resolution for the hosted Group %s", actorID)
	case fanBridgedCommunityAPID:
		return fanLemmyInbox, nil
	}
	return "", fmt.Errorf("no inbox for %s", actorID)
}

func (r *recordingInboxes) resolved() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.calls...)
}

// acceptedOutboundObject makes object's outbound state exist and be accepted
// by its community: written when absent, then accepted_at stamped.
func acceptedOutboundObject(t *testing.T, db *sql.DB, object store.OutboundObject) {
	t.Helper()
	ctx := context.Background()
	objects := store.NewOutboundObjects(db)
	if _, err := objects.GetByATURI(ctx, object.ATURI); errors.IsNotFound(err) {
		tx, err := db.BeginTx(ctx, nil)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback() }()
		_, err = objects.UpsertTx(ctx, tx, object)
		require.NoError(t, err, "write outbound state for %s", object.ATURI)
		require.NoError(t, tx.Commit())
	} else {
		require.NoError(t, err)
	}
	require.NoError(t, objects.SetAccepted(ctx, object.ATURI))
}

// postSnapshot is the durable snapshot of a native post in a community.
func postSnapshot(t *testing.T, atURI, communityDID, communityAPID string) []byte {
	t.Helper()
	snapshot, err := json.Marshal(map[string]any{
		"atUri":      atURI,
		"cid":        fanCIDA,
		"rev":        "3mfanrev00001",
		"collection": "social.coves.community.postv2",
		"record": map[string]any{
			"$type":     "social.coves.community.postv2",
			"community": communityDID,
			"title":     "a post a Coves admin takes down",
			"content":   "the body",
			"createdAt": "2026-12-01T10:00:00.000Z",
		},
		"communityApId": communityAPID,
	})
	require.NoError(t, err)
	return snapshot
}

// deleteActivities lists the object id of each Delete actorDID signs.
func deleteActivities(t *testing.T, db *sql.DB, actorDID string) []string {
	t.Helper()
	rows, err := db.QueryContext(context.Background(), `
		SELECT payload FROM outbound_activities
		 WHERE actor_did = $1 AND kind = 'Delete' ORDER BY created_at, activity_id`, actorDID)
	require.NoError(t, err)
	defer rows.Close()
	out := []string{}
	for rows.Next() {
		var payload []byte
		require.NoError(t, rows.Scan(&payload))
		var doc map[string]any
		require.NoError(t, json.Unmarshal(payload, &doc))
		out = append(out, actorIDOf(doc["object"]))
	}
	require.NoError(t, rows.Err())
	return out
}

// B16: a record !takedown on an announced native post in a hosted Group and
// an account !takedown on its author commit through Takedowns.LabelApplier
// without enqueueing a bare author Delete and without resolving the Group's
// own inbox. The hosted post's outbound state is made accepted, so the
// bridged-community path would act on it. Control: the same two labels on a
// second author's native post in a bridged Lemmy community do enqueue the
// bare Delete, through the bridged community's resolved inbox.
func TestFanoutTakedown_HostedGroupSubjectSkipsTheBridgedPath(t *testing.T) {
	ctx := context.Background()
	w := newFanoutWorld(t)
	testutil.TruncateIfExists(t, w.db, "coves_labels", "coves_label_cursor", "repo_state",
		"outbound_takedown_sources", "outbound_takedowns")
	svc := w.newService(t)
	authorPost(t, svc, "create", fanPostRKey, fanCIDA, "first title")
	accept(t, svc, "create", fanPostURI, fanCIDA)
	rows := groupAnnounces(t, w.db)
	require.Len(t, rows, 1, "one Announce{Create} is queued")
	_, client := w.serveFollowerInbox(t)
	runWorkerUntilIdle(t, w.worker(t, client))
	require.Equal(t, []deliveryOutcome{
		{Inbox: "https://a.test/inbox", State: "delivered"},
		{Inbox: "https://b.test/inbox", State: "delivered"},
	}, deliveriesOf(t, w.db, rows[0].ActivityID), "the post is announced")

	acceptedOutboundObject(t, w.db, store.OutboundObject{
		ATURI:              fanPostURI,
		APObjectID:         fanPageID,
		LastCID:            fanCIDA,
		LastRev:            "3mfanrev00001",
		CommunityDID:       fanGroupDID,
		CommunityAPID:      fanGroupActorID,
		TranslatedSnapshot: postSnapshot(t, fanPostURI, fanGroupDID, fanGroupActorID),
	})

	other, err := w.personas.CreateActorForDID(ctx, fanOtherAuthorDID, fanOtherAuthorHandle)
	require.NoError(t, err)
	require.Equal(t, "https://coves.social/ap/actor/did:plc:fanoutother0000000000001", other.ActorID)
	acceptedOutboundObject(t, w.db, store.OutboundObject{
		ATURI:              fanBridgedPostURI,
		APObjectID:         fanBridgedPageID,
		LastCID:            fanCIDA,
		LastRev:            "3mfanrev00001",
		CommunityDID:       fanBridgedCommunityDID,
		CommunityAPID:      fanBridgedCommunityAPID,
		TranslatedSnapshot: postSnapshot(t, fanBridgedPostURI, fanBridgedCommunityDID, fanBridgedCommunityAPID),
	})

	inboxes := &recordingInboxes{t: t}
	enqueuer, err := outbound.NewEnqueuer(outbound.EnqueuerOptions{
		DB:         w.db,
		Translator: outbound.NewTranslator(fanUserOrigin, ""),
		Inboxes:    inboxes,
		Actors:     store.NewAPActors(w.db),
		UserOrigin: fanUserOrigin,
	})
	require.NoError(t, err)
	takedowns, err := outbound.NewTakedowns(outbound.TakedownsOptions{
		DB:       w.db,
		Enqueuer: enqueuer,
		Logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	require.NoError(t, err)
	labelStore := labels.NewPostgresStore(w.db, takedowns.LabelApplier())
	labelKey := labelstest.NewKey(t)
	commitTakedown := func(seq int64, subject string) error {
		return labelStore.Commit(ctx, labels.Cursor{Epoch: 0, Seq: seq}, labelstest.Sign(t, labelKey, labeling.Label{
			SourceDID: "did:web:coves.social", URI: subject, Val: "!takedown",
		}))
	}

	require.NoError(t, commitTakedown(1, fanPostURI), "the record !takedown on the hosted post commits")
	require.NoError(t, commitTakedown(2, fanAuthorDID), "the account !takedown on its author commits")
	assert.Equal(t, []string{}, deleteActivities(t, w.db, fanAuthorDID),
		"no bare author Delete is enqueued for the hosted-Group post")
	assert.NotContains(t, inboxes.resolved(), fanGroupActorID, "the Group's own inbox is never resolved")

	// Control: the bridged-community path still acts.
	require.NoError(t, commitTakedown(3, fanBridgedPostURI))
	require.NoError(t, commitTakedown(4, fanOtherAuthorDID))
	assert.Equal(t, []string{fanBridgedPageID}, deleteActivities(t, w.db, fanOtherAuthorDID),
		"the bridged post's takedown enqueues the author's bare Delete")
	assert.Contains(t, inboxes.resolved(), fanBridgedCommunityAPID,
		"the bridged community's inbox is resolved for it")
	assert.Equal(t, []string{}, deleteActivities(t, w.db, fanAuthorDID),
		"still no bare Delete by the hosted post's author")
}
