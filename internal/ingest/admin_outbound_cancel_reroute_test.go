package ingest

import (
	"context"
	"encoding/json"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/lib/pq"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/outbound"
	"tidepool/internal/store"
)

// Chunk 20 review round 3 (N3a): the record that an operator cancelled a
// moderator while no service Person existed survives every release and
// park, and a worker that claimed the delivery before the cancel never
// sends it as the moderator.

const cancelRerouteInbox = "https://lemmy.test/inbox"

// rerouteInbox is the follower's shared inbox. onPost runs inside the
// first POST, before it is answered; status is the first POST's answer,
// and every later POST is answered 200.
type rerouteInbox struct {
	mu     sync.Mutex
	bodies []map[string]any
	onPost func()
	status int
}

func (inbox *rerouteInbox) innerActors() []any {
	inbox.mu.Lock()
	defer inbox.mu.Unlock()
	actors := []any{}
	for _, body := range inbox.bodies {
		inner, _ := body["object"].(map[string]any)
		actors = append(actors, inner["actor"])
	}
	return actors
}

func (w *groupFollowWorld) serveRerouteInbox(t *testing.T, inbox *rerouteInbox) {
	t.Helper()
	w.h.mux.HandleFunc("POST lemmy.test/inbox", func(rw http.ResponseWriter, r *http.Request) {
		body, _ := readAll(r)
		var doc map[string]any
		_ = json.Unmarshal(body, &doc)
		inbox.mu.Lock()
		inbox.bodies = append(inbox.bodies, doc)
		first := len(inbox.bodies) == 1
		hook, status := inbox.onPost, inbox.status
		inbox.mu.Unlock()
		if first && hook != nil {
			hook()
		}
		if first && status != 0 {
			rw.WriteHeader(status)
			return
		}
		rw.WriteHeader(http.StatusOK)
	})
}

// setUpRerouteRemoval seeds the follower and a moderator on the roster
// with a persona, and queues the moderator's removal Delete to the
// follower's inbox. No service moderation Person exists.
func (w *groupFollowWorld) setUpRerouteRemoval(t *testing.T) string {
	t.Helper()
	ctx := context.Background()
	w.seedFollower(t, groupFollowAliceID)
	_, err := w.personas.CreateActorForDID(ctx, cancelModeratorDID, "cancelmod.coves.test")
	require.NoError(t, err)
	require.NoError(t, w.hosted.UpsertRole(ctx, store.HostedCommunityRole{
		CommunityDID:    groupFollowDID,
		MemberDID:       cancelModeratorDID,
		Role:            "moderator",
		RecordURI:       "at://did:plc:gfollowtech00000000000001/social.coves.community.moderator/3kreroutemod",
		RecordCreatedAt: time.Date(2026, time.November, 1, 0, 0, 0, 0, time.UTC),
	}))
	// The Group's peers know the moderator: their Add went out.
	_, err = w.h.db.ExecContext(ctx, `
		INSERT INTO hosted_community_moderator_listings (record_uri, community_did, member_did, object_id)
		VALUES ($1, $2, $3, $4)`,
		"at://did:plc:gfollowtech00000000000001/social.coves.community.moderator/3kreroutemod",
		groupFollowDID, cancelModeratorDID, cancelModeratorActorID)
	require.NoError(t, err)
	const deleteID = "https://coves.test/ap/activity/rerou10000000000000000000000000000000000000000000000000000000002"
	removal, err := outbound.GroupAnnounceRemoval(outbound.GroupRemoval{
		GroupActorID: groupFollowActorID,
		ActorID:      cancelModeratorActorID,
		ObjectID:     cancelRemovedPageID,
		Summary:      "spam",
		DeleteID:     "https://coves.test/ap/activity/rerou1d000000000000000000000000000000000000000000000000000000001",
	}, deleteID)
	require.NoError(t, err)
	tx, err := w.h.db.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	require.NoError(t, w.enqueuer.EnqueueGroupAnnounce(ctx, tx, groupFollowDID, groupFollowActorID,
		cancelModeratorDID, removal, []string{cancelRerouteInbox}))
	require.NoError(t, tx.Commit())
	return deleteID
}

// cancelModerator is the operator's actor cancel of the moderator, with
// no service Person.
func (w *groupFollowWorld) cancelModerator() (int, map[string]any) {
	rec := w.h.adminRequest(http.MethodPost, "/admin/outbound/cancel", map[string]any{"actor": cancelModeratorDID})
	var body map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &body)
	return rec.Code, body
}

func (w *groupFollowWorld) rerouteWorker(t *testing.T, switches outbound.Switches, activities store.OutboundActivities) *outbound.Worker {
	t.Helper()
	worker, err := outbound.NewWorker(outbound.WorkerOptions{
		DB:                        w.h.db,
		Activities:                activities,
		Actors:                    store.NewAPActors(w.h.db),
		Objects:                   store.NewOutboundObjects(w.h.db),
		Signers:                   w.personas,
		Inboxes:                   outbound.NewInboxResolver(w.h.client, time.Minute),
		Sender:                    w.h.client,
		Switches:                  switches,
		Lease:                     time.Minute,
		HostedCommunities:         w.hosted,
		GroupFollowers:            store.NewGroupFollowers(w.h.db),
		NativeCommunityFederation: true,
	})
	require.NoError(t, err)
	return worker
}

// makeDue makes every pending delivery claimable now.
func (w *groupFollowWorld) makeDue(t *testing.T) {
	t.Helper()
	_, err := w.h.db.ExecContext(context.Background(), `UPDATE outbound_deliveries SET next_attempt_at = now() WHERE state = 'pending'`)
	require.NoError(t, err)
}

// assertGoesOutAsServicePersonOnceMinted mints the service Person, drains
// the queue, and asserts the removal's next POST is the service Person's.
func (w *groupFollowWorld) assertGoesOutAsServicePersonOnceMinted(t *testing.T, worker *outbound.Worker,
	inbox *rerouteInbox, before int) {
	t.Helper()
	ctx := context.Background()
	_, err := w.personas.EnsureModerationPerson(ctx)
	require.NoError(t, err)
	w.makeDue(t)
	drainDeliveries(t, ctx, worker)
	actors := inbox.innerActors()
	require.Len(t, actors, before+1, "the removal goes out once the service Person exists")
	assert.Equal(t, cancelServicePerson, actors[before], "as the service Person's")
}

// cancelOnFirstCheck is a Switches that runs onCheck at its first
// OutboundAllowed (a worker that has claimed a delivery and passed the
// awaiting gate), then answers allowed.
type cancelOnFirstCheck struct {
	mu      sync.Mutex
	onCheck func()
	allowed bool
	checked bool
}

func (s *cancelOnFirstCheck) OutboundAllowed(outbound.DeliveryScope) bool {
	s.mu.Lock()
	hook := s.onCheck
	if s.checked {
		hook = nil
	}
	s.checked = true
	allowed := s.allowed
	s.mu.Unlock()
	if hook != nil {
		hook()
	}
	return allowed
}

func (s *cancelOnFirstCheck) DryRun() bool { return false }

func (s *cancelOnFirstCheck) set(allowed bool) {
	s.mu.Lock()
	s.allowed = allowed
	s.mu.Unlock()
}

// A worker claims the removal, the operator cancels the moderator while
// the worker holds it, and the kill switch parks it. Once the switch
// clears, the removal waits for the service Person: the park did not
// erase the cancel.
func TestAdminOutboundCancel_ParkOfAClaimedRowKeepsTheCancel(t *testing.T) {
	w := newGroupFollowWorld(t, true)
	ctx := context.Background()
	inbox := &rerouteInbox{}
	w.serveRerouteInbox(t, inbox)
	deleteID := w.setUpRerouteRemoval(t)
	var cancelCode int
	switches := &cancelOnFirstCheck{allowed: false}
	switches.onCheck = func() { cancelCode, _ = w.cancelModerator() }
	worker := w.rerouteWorker(t, switches, nil)

	worked, err := worker.DeliverNext(ctx)
	require.NoError(t, err)
	require.True(t, worked)
	require.Equal(t, http.StatusOK, cancelCode)
	require.Equal(t, "pending", groupDeliveryState(t, w.h.db, deleteID, cancelRerouteInbox), "parked by the kill switch")

	switches.set(true)
	w.makeDue(t)
	drainDeliveries(t, ctx, worker)
	assert.Empty(t, inbox.innerActors(), "nothing goes out as the cancelled moderator")
	assert.Equal(t, "pending", groupDeliveryState(t, w.h.db, deleteID, cancelRerouteInbox), "parked for the service Person")

	w.assertGoesOutAsServicePersonOnceMinted(t, worker, inbox, 0)
}

// The operator cancels the moderator while the removal's POST is on the
// wire, and the peer answers 503. That POST was decided before the cancel;
// the retry never goes out as the moderator.
func TestAdminOutboundCancel_RetryReleaseKeepsTheCancel(t *testing.T) {
	w := newGroupFollowWorld(t, true)
	ctx := context.Background()
	var cancelCode int
	inbox := &rerouteInbox{status: http.StatusServiceUnavailable}
	inbox.onPost = func() { cancelCode, _ = w.cancelModerator() }
	w.serveRerouteInbox(t, inbox)
	deleteID := w.setUpRerouteRemoval(t)
	worker := w.rerouteWorker(t, nil, nil)

	worked, err := worker.DeliverNext(ctx)
	require.NoError(t, err)
	require.True(t, worked)
	require.Equal(t, http.StatusOK, cancelCode)
	require.Len(t, inbox.innerActors(), 1, "the POST under way when the cancel ran")
	require.Equal(t, "pending", groupDeliveryState(t, w.h.db, deleteID, cancelRerouteInbox), "released for retry")

	w.makeDue(t)
	drainDeliveries(t, ctx, worker)
	assert.Len(t, inbox.innerActors(), 1, "the retry does not go out as the cancelled moderator")
	assert.Equal(t, "pending", groupDeliveryState(t, w.h.db, deleteID, cancelRerouteInbox), "parked for the service Person")

	w.assertGoesOutAsServicePersonOnceMinted(t, worker, inbox, 1)
}

// failFirstGet is the activities store whose first Get runs out of memory
// (SQLSTATE 53200).
type failFirstGet struct {
	store.OutboundActivities
	mu     sync.Mutex
	failed bool
}

func (f *failFirstGet) Get(ctx context.Context, activityID string) (*store.OutboundActivity, error) {
	f.mu.Lock()
	fail := !f.failed
	f.failed = true
	f.mu.Unlock()
	if fail {
		return nil, &pq.Error{Code: "53200", Message: "out of memory"}
	}
	return f.OutboundActivities.Get(ctx, activityID)
}

// The operator cancels the moderator, and the worker's read of the
// removal runs out of memory and releases it for retry. The retry waits
// for the service Person.
func TestAdminOutboundCancel_OutOfMemoryReleaseKeepsTheCancel(t *testing.T) {
	w := newGroupFollowWorld(t, true)
	ctx := context.Background()
	inbox := &rerouteInbox{}
	w.serveRerouteInbox(t, inbox)
	deleteID := w.setUpRerouteRemoval(t)
	code, body := w.cancelModerator()
	require.Equal(t, http.StatusOK, code)
	require.EqualValues(t, 1, body["awaiting_service_person"])
	worker := w.rerouteWorker(t, nil, &failFirstGet{OutboundActivities: store.NewOutboundActivities(w.h.db)})

	worked, err := worker.DeliverNext(ctx)
	require.NoError(t, err)
	require.True(t, worked)
	require.Equal(t, "pending", groupDeliveryState(t, w.h.db, deleteID, cancelRerouteInbox), "released for retry")

	w.makeDue(t)
	drainDeliveries(t, ctx, worker)
	assert.Empty(t, inbox.innerActors(), "nothing goes out as the cancelled moderator")
	assert.Equal(t, "pending", groupDeliveryState(t, w.h.db, deleteID, cancelRerouteInbox), "parked for the service Person")

	w.assertGoesOutAsServicePersonOnceMinted(t, worker, inbox, 0)
}

// A worker claims the removal and passes the awaiting gate, then the
// operator cancels the moderator before the POST. The worker does not send
// it as the moderator.
func TestAdminOutboundCancel_InFlightWorkerDoesNotSendAsTheModerator(t *testing.T) {
	w := newGroupFollowWorld(t, true)
	ctx := context.Background()
	inbox := &rerouteInbox{}
	w.serveRerouteInbox(t, inbox)
	deleteID := w.setUpRerouteRemoval(t)
	var cancelCode int
	switches := &cancelOnFirstCheck{allowed: true}
	switches.onCheck = func() { cancelCode, _ = w.cancelModerator() }
	worker := w.rerouteWorker(t, switches, nil)

	worked, err := worker.DeliverNext(ctx)
	require.NoError(t, err)
	require.True(t, worked)
	require.Equal(t, http.StatusOK, cancelCode)
	assert.Empty(t, inbox.innerActors(), "the claimed removal is not sent as the cancelled moderator")
	assert.Equal(t, "pending", groupDeliveryState(t, w.h.db, deleteID, cancelRerouteInbox), "parked for the service Person")

	w.assertGoesOutAsServicePersonOnceMinted(t, worker, inbox, 0)
}
