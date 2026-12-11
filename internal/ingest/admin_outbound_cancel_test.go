package ingest

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/outbound"
	"tidepool/internal/store"
)

// Chunk 20 B4: the operator's per-actor cancel (POST /admin/outbound/cancel
// {"actor": X}) stops X's own outward work in the hosted Group but never X's
// moderation work: X's pending removal Delete and ban Block reach the
// Group's followers as the service Person's.
const (
	cancelModeratorDID     = "did:plc:gfollowcancelmod000000001"
	cancelModeratorActorID = "https://coves.test/ap/actor/did:plc:gfollowcancelmod000000001"
	cancelServicePerson    = "https://coves.test/ap/actor/did:tidepool:moderation"
	cancelRemovedPageID    = "https://coves.test/ap/object/did:plc:gfollowauthor0000000000001/social.coves.community.postv2/3mcancelpost1"
	cancelBannedActorID    = "https://lemmy.test/u/bob"
)

// listCancelModerator records that the Group's peers know the moderator
// (their Add went out), so the worker's claim lets them act as themselves:
// only the operator's cancel moves their moderation to the service Person.
func (w *groupFollowWorld) listCancelModerator(t *testing.T) {
	t.Helper()
	_, err := w.h.db.ExecContext(context.Background(), `
		INSERT INTO hosted_community_moderator_listings (record_uri, community_did, member_did, object_id)
		VALUES ($1, $2, $3, $4)`,
		"at://did:plc:gfollowtech00000000000001/social.coves.community.moderator/3kcancelmod",
		groupFollowDID, cancelModeratorDID, cancelModeratorActorID)
	require.NoError(t, err)
}

// enqueueCancelModeratorWork queues, through the production Group enqueuer,
// three Group Announces whose inner author is the moderator, in this order
// on the Group's queue to inboxes: the moderator's own Create{Page}, their
// removal Delete of another post, and their ban Block of bob. It returns
// the three activity ids in that order.
func (w *groupFollowWorld) enqueueCancelModeratorWork(t *testing.T, inboxes []string) (string, string, string) {
	t.Helper()
	ctx := context.Background()
	const (
		createID = "https://coves.test/ap/activity/cance10000000000000000000000000000000000000000000000000000000001"
		deleteID = "https://coves.test/ap/activity/cance10000000000000000000000000000000000000000000000000000000002"
		blockID  = "https://coves.test/ap/activity/cance10000000000000000000000000000000000000000000000000000000003"
	)
	createPayload, err := json.Marshal(map[string]any{
		"id":    createID,
		"type":  "Announce",
		"actor": groupFollowActorID,
		"to":    []any{"https://www.w3.org/ns/activitystreams#Public"},
		"cc":    []any{groupFollowActorID + "/followers"},
		"object": map[string]any{
			"id":    "https://coves.test/ap/activity/cance1c000000000000000000000000000000000000000000000000000000001",
			"type":  "Create",
			"actor": cancelModeratorActorID,
			"to":    []any{groupFollowActorID, "https://www.w3.org/ns/activitystreams#Public"},
			"object": map[string]any{
				"id":           "https://coves.test/ap/object/did:plc:gfollowcancelmod000000001/social.coves.community.postv2/3mcancelown01",
				"type":         "Page",
				"name":         "the moderator's own post",
				"attributedTo": cancelModeratorActorID,
				"audience":     groupFollowActorID,
				"to":           []any{groupFollowActorID, "https://www.w3.org/ns/activitystreams#Public"},
			},
		},
	})
	require.NoError(t, err)
	removal, err := outbound.GroupAnnounceRemoval(outbound.GroupRemoval{
		GroupActorID: groupFollowActorID,
		ActorID:      cancelModeratorActorID,
		ObjectID:     cancelRemovedPageID,
		Summary:      "spam",
		DeleteID:     "https://coves.test/ap/activity/cance1d000000000000000000000000000000000000000000000000000000001",
	}, deleteID)
	require.NoError(t, err)
	endTime := time.Date(2030, time.January, 2, 3, 4, 5, 0, time.UTC)
	block, err := outbound.GroupAnnounceBlock(outbound.GroupBan{
		GroupActorID: groupFollowActorID,
		ActorID:      cancelModeratorActorID,
		ObjectID:     cancelBannedActorID,
		BlockID:      "https://coves.test/ap/activity/cance1b000000000000000000000000000000000000000000000000000000001",
		EndTime:      &endTime,
	}, blockID)
	require.NoError(t, err)

	tx, err := w.h.db.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	for _, activity := range []*outbound.TranslatedActivity{
		{ActivityID: createID, Kind: "Announce", InnerKind: "Create", Payload: createPayload},
		removal,
		block,
	} {
		require.NoError(t, w.enqueuer.EnqueueGroupAnnounce(ctx, tx, groupFollowDID, groupFollowActorID,
			cancelModeratorDID, activity, inboxes), "enqueue %s", activity.ActivityID)
	}
	require.NoError(t, tx.Commit())
	return createID, deleteID, blockID
}

// B4: given the moderator's pending ordinary Group Announce and pending
// moderation Announces (a removal Delete and a ban Block), after the
// operator cancels the moderator and the worker drains, the follower inbox
// receives the Delete and the Block acted by the service Person, and never
// the ordinary Announce, which is cancelled.
func TestAdminOutboundCancel_ActorsModerationGoesOutAsTheServicePerson(t *testing.T) {
	w := newGroupFollowWorld(t, true)
	h := w.h
	ctx := context.Background()
	w.seedFollower(t, groupFollowAliceID)
	inbox := w.serveVerifyingInbox(t)
	service, err := w.personas.EnsureModerationPerson(ctx)
	require.NoError(t, err, "mint the service moderation Person, as the service does at start")
	require.Equal(t, cancelServicePerson, service.ActorID)
	moderator, err := w.personas.CreateActorForDID(ctx, cancelModeratorDID, "cancelmod.coves.test")
	require.NoError(t, err)
	require.Equal(t, cancelModeratorActorID, moderator.ActorID)
	require.NoError(t, w.hosted.UpsertRole(ctx, store.HostedCommunityRole{
		CommunityDID:    groupFollowDID,
		MemberDID:       cancelModeratorDID,
		Role:            "moderator",
		RecordURI:       "at://did:plc:gfollowtech00000000000001/social.coves.community.moderator/3kcancelmod",
		RecordCreatedAt: time.Date(2026, time.November, 1, 0, 0, 0, 0, time.UTC),
	}))
	w.listCancelModerator(t)
	createID, _, _ := w.enqueueCancelModeratorWork(t, []string{"https://lemmy.test/inbox"})

	rec := h.adminRequest(http.MethodPost, "/admin/outbound/cancel", map[string]any{"actor": cancelModeratorDID})
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())

	worker, err := outbound.NewWorker(outbound.WorkerOptions{
		DB:                        h.db,
		Actors:                    store.NewAPActors(h.db),
		Objects:                   store.NewOutboundObjects(h.db),
		Signers:                   w.personas,
		Inboxes:                   outbound.NewInboxResolver(h.client, time.Minute),
		Sender:                    h.client,
		Lease:                     time.Minute,
		HostedCommunities:         w.hosted,
		GroupFollowers:            store.NewGroupFollowers(h.db),
		NativeCommunityFederation: true,
	})
	require.NoError(t, err)
	drainDeliveries(t, ctx, worker)

	inbox.mu.Lock()
	bodies := append([]map[string]any(nil), inbox.bodies...)
	verifyErrs := append([]error(nil), inbox.verifyErr...)
	inbox.mu.Unlock()
	kinds := []string{}
	for _, body := range bodies {
		inner, _ := body["object"].(map[string]any)
		kind, _ := inner["type"].(string)
		kinds = append(kinds, kind)
	}
	require.Equal(t, []string{"Delete", "Block"}, kinds,
		"the follower receives the Delete and the Block, and never the moderator's own Create")
	for i, body := range bodies {
		assert.NoError(t, verifyErrs[i], "the Group signs the Announce{%s}", kinds[i])
		assert.Equal(t, groupFollowActorID, body["actor"])
		inner, _ := body["object"].(map[string]any)
		assert.Equal(t, cancelServicePerson, inner["actor"], "the %s is the service Person's", kinds[i])
	}
	deleted, _ := bodies[0]["object"].(map[string]any)
	assert.Equal(t, cancelRemovedPageID, objectIDOf(deleted["object"]))
	assert.Equal(t, "spam", deleted["summary"])
	blocked, _ := bodies[1]["object"].(map[string]any)
	assert.Equal(t, cancelBannedActorID, blocked["object"])

	assert.Equal(t, "cancelled", groupDeliveryState(t, h.db, createID, "https://lemmy.test/inbox"),
		"the moderator's own Create is cancelled")
}

// With no service moderation Person minted, the actor cancel still cancels
// the actor's own work, leaves their moderation Announces pending as they
// are, and says so; the response counts what was rebuilt.
func TestAdminOutboundCancel_WithoutTheServicePersonStillCancelsTheActorsOwnWork(t *testing.T) {
	w := newGroupFollowWorld(t, true)
	h := w.h
	ctx := context.Background()
	w.seedFollower(t, groupFollowAliceID)
	_, err := w.personas.CreateActorForDID(ctx, cancelModeratorDID, "cancelmod.coves.test")
	require.NoError(t, err)
	createID, deleteID, blockID := w.enqueueCancelModeratorWork(t, []string{"https://lemmy.test/inbox"})

	rec := h.adminRequest(http.MethodPost, "/admin/outbound/cancel", map[string]any{"actor": cancelModeratorDID})
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var body map[string]any
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body))
	assert.EqualValues(t, 1, body["cancelled"], "the moderator's own Create")
	assert.EqualValues(t, 0, body["rebuilt"])
	assert.Equal(t, true, body["service_person_absent"], "the response says the moderation Announces were not rebuilt")

	assert.Equal(t, "cancelled", groupDeliveryState(t, h.db, createID, "https://lemmy.test/inbox"))
	assert.Equal(t, "pending", groupDeliveryState(t, h.db, deleteID, "https://lemmy.test/inbox"))
	assert.Equal(t, "pending", groupDeliveryState(t, h.db, blockID, "https://lemmy.test/inbox"))
}

// With the service Person minted, the response counts the moderation
// Announces rebuilt for it.
func TestAdminOutboundCancel_ReportsTheRebuiltCount(t *testing.T) {
	w := newGroupFollowWorld(t, true)
	h := w.h
	ctx := context.Background()
	w.seedFollower(t, groupFollowAliceID)
	_, err := w.personas.EnsureModerationPerson(ctx)
	require.NoError(t, err)
	_, err = w.personas.CreateActorForDID(ctx, cancelModeratorDID, "cancelmod.coves.test")
	require.NoError(t, err)
	w.enqueueCancelModeratorWork(t, []string{"https://lemmy.test/inbox"})

	rec := h.adminRequest(http.MethodPost, "/admin/outbound/cancel", map[string]any{"actor": cancelModeratorDID})
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var body map[string]any
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body))
	assert.EqualValues(t, 1, body["cancelled"])
	assert.EqualValues(t, 2, body["rebuilt"], "the removal Delete and the ban Block")
	assert.NotContains(t, body, "service_person_absent")
}

// N3: with no service moderation Person minted, the moderation Announces of
// a cancelled moderator never go out as the moderator's: they stay parked
// (awaiting_service_person) until the service Person exists, then go out as
// its. The moderator's own Create is cancelled.
func TestAdminOutboundCancel_WithoutTheServicePersonModerationWaitsForIt(t *testing.T) {
	w := newGroupFollowWorld(t, true)
	h := w.h
	ctx := context.Background()
	w.seedFollower(t, groupFollowAliceID)
	inbox := w.serveVerifyingInbox(t)
	_, err := w.personas.CreateActorForDID(ctx, cancelModeratorDID, "cancelmod.coves.test")
	require.NoError(t, err)
	require.NoError(t, w.hosted.UpsertRole(ctx, store.HostedCommunityRole{
		CommunityDID:    groupFollowDID,
		MemberDID:       cancelModeratorDID,
		Role:            "moderator",
		RecordURI:       "at://did:plc:gfollowtech00000000000001/social.coves.community.moderator/3kcancelmod",
		RecordCreatedAt: time.Date(2026, time.November, 1, 0, 0, 0, 0, time.UTC),
	}), "the moderator stays on the roster: only the operator's cancel stops them")
	w.listCancelModerator(t)
	createID, deleteID, blockID := w.enqueueCancelModeratorWork(t, []string{"https://lemmy.test/inbox"})

	rec := h.adminRequest(http.MethodPost, "/admin/outbound/cancel", map[string]any{"actor": cancelModeratorDID})
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var body map[string]any
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body))
	assert.EqualValues(t, 2, body["awaiting_service_person"], "the removal Delete and the ban Block wait")

	worker, err := outbound.NewWorker(outbound.WorkerOptions{
		DB:                        h.db,
		Actors:                    store.NewAPActors(h.db),
		Objects:                   store.NewOutboundObjects(h.db),
		Signers:                   w.personas,
		Inboxes:                   outbound.NewInboxResolver(h.client, time.Minute),
		Sender:                    h.client,
		Lease:                     time.Minute,
		HostedCommunities:         w.hosted,
		GroupFollowers:            store.NewGroupFollowers(h.db),
		NativeCommunityFederation: true,
	})
	require.NoError(t, err)
	drainDeliveries(t, ctx, worker)

	inbox.mu.Lock()
	sent := len(inbox.bodies)
	inbox.mu.Unlock()
	assert.Zero(t, sent, "nothing goes out as the cancelled moderator")
	assert.Equal(t, "cancelled", groupDeliveryState(t, h.db, createID, "https://lemmy.test/inbox"))
	for _, id := range []string{deleteID, blockID} {
		assert.Equal(t, "pending", groupDeliveryState(t, h.db, id, "https://lemmy.test/inbox"), "parked, not dropped")
	}

	service, err := w.personas.EnsureModerationPerson(ctx)
	require.NoError(t, err)
	require.Equal(t, cancelServicePerson, service.ActorID)
	_, err = h.db.ExecContext(ctx, `UPDATE outbound_deliveries SET next_attempt_at = now() WHERE state = 'pending'`)
	require.NoError(t, err)
	drainDeliveries(t, ctx, worker)

	inbox.mu.Lock()
	bodies := append([]map[string]any(nil), inbox.bodies...)
	inbox.mu.Unlock()
	kinds := []string{}
	for _, body := range bodies {
		inner, _ := body["object"].(map[string]any)
		kind, _ := inner["type"].(string)
		kinds = append(kinds, kind)
		assert.Equal(t, cancelServicePerson, inner["actor"], "the %s is the service Person's", kind)
	}
	assert.Equal(t, []string{"Delete", "Block"}, kinds, "the moderation goes out once the service Person exists")
}

// A cancelled moderator's moderation Announces parked for the absent service
// Person are cancelled, not parked again, once their Group stops federating:
// the Group check runs before the service-Person park.
func TestAdminOutboundCancel_ParkedModerationOfAFrozenGroupIsCancelled(t *testing.T) {
	w := newGroupFollowWorld(t, true)
	h := w.h
	ctx := context.Background()
	w.seedFollower(t, groupFollowAliceID)
	_, err := w.personas.CreateActorForDID(ctx, cancelModeratorDID, "cancelmod.coves.test")
	require.NoError(t, err)
	require.NoError(t, w.hosted.UpsertRole(ctx, store.HostedCommunityRole{
		CommunityDID:    groupFollowDID,
		MemberDID:       cancelModeratorDID,
		Role:            "moderator",
		RecordURI:       "at://did:plc:gfollowtech00000000000001/social.coves.community.moderator/3kcancelmod",
		RecordCreatedAt: time.Date(2026, time.November, 1, 0, 0, 0, 0, time.UTC),
	}))
	w.listCancelModerator(t)
	_, deleteID, blockID := w.enqueueCancelModeratorWork(t, []string{"https://lemmy.test/inbox"})

	rec := h.adminRequest(http.MethodPost, "/admin/outbound/cancel", map[string]any{"actor": cancelModeratorDID})
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var reason string
	require.NoError(t, h.db.QueryRowContext(ctx, `
		SELECT COALESCE(reroute_reason, '') FROM outbound_deliveries WHERE activity_id = $1 AND target_inbox = $2`,
		deleteID, "https://lemmy.test/inbox").Scan(&reason))
	require.Equal(t, store.DeliveryAwaitingServicePerson, reason,
		"setup: the cancel parked the listed moderator's removal for the service Person")
	frozenAt := time.Now()
	require.NoError(t, w.hosted.SetFrozen(ctx, groupFollowDID, &frozenAt))
	// The fixture's Block names no ban record, which an owed ban needs; only
	// the removal Delete is under test here.
	_, err = h.db.ExecContext(ctx, `UPDATE outbound_deliveries SET state = 'cancelled' WHERE activity_id = $1`, blockID)
	require.NoError(t, err)

	worker, err := outbound.NewWorker(outbound.WorkerOptions{
		DB:                        h.db,
		Actors:                    store.NewAPActors(h.db),
		Objects:                   store.NewOutboundObjects(h.db),
		Signers:                   w.personas,
		Inboxes:                   outbound.NewInboxResolver(h.client, time.Minute),
		Sender:                    h.client,
		Lease:                     time.Minute,
		HostedCommunities:         w.hosted,
		GroupFollowers:            store.NewGroupFollowers(h.db),
		NativeCommunityFederation: true,
	})
	require.NoError(t, err)
	drainDeliveries(t, ctx, worker)

	var state, class string
	require.NoError(t, h.db.QueryRowContext(ctx, `
		SELECT state, last_error_class FROM outbound_deliveries WHERE activity_id = $1 AND target_inbox = $2`,
		deleteID, "https://lemmy.test/inbox").Scan(&state, &class))
	assert.Equal(t, "cancelled", state, "a frozen Group's parked moderation is cancelled")
	assert.Equal(t, store.CancelClassGroupNotFederating, class)
}
