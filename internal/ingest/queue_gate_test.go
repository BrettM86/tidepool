package ingest

import (
	"context"
	stderrors "errors"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/hostgate"
	"tidepool/internal/materialize"
	"tidepool/internal/store"
)

// queueGateNow is the hold clock and the queue's and deferrer's clock in the
// queue gate tests: the hold seeded on a host ends at queueGateHoldEnd.
var (
	queueGateNow     = time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	queueGateHoldEnd = time.Date(2026, 12, 1, 12, 10, 0, 0, time.UTC)
)

// newFetchHeldGate is an in-memory gate whose hold clock reads queueGateNow,
// with a fetch 429 hold on host until queueGateHoldEnd.
func newFetchHeldGate(t *testing.T, host string) *hostgate.Gate {
	t.Helper()
	gate, err := hostgate.New(context.Background(), hostgate.Options{
		HoldNow: func() time.Time { return queueGateNow },
		Store:   hostgate.NewMemoryStore(hostgate.HostState{Host: host, FetchHoldUntil: queueGateHoldEnd}),
	})
	require.NoError(t, err)
	return gate
}

// useGatedDispatch rebuilds the dispatcher, its materializer and the queue
// drain() pumps over a fixture client on gate, with deferrer as the queue's
// Deferrer and the queue's clock fixed at now. The Inbox keeps the harness
// client, so delivery and signature verification take no turn from gate.
func (h *harness) useGatedDispatch(gate *hostgate.Gate, deferrer EventDeferrer, now time.Time) {
	h.t.Helper()
	client := h.newClient(gate)
	options := h.materializerOptions
	options.Fetcher = client
	materializer, err := materialize.New(options)
	require.NoError(h.t, err)
	h.rebuildDispatch(materializer, client, QueueOptions{MaxAttempts: 3, Deferrer: deferrer})
	h.queue.now = func() time.Time { return now }
}

// bareAnnounce is the technology community's Announce of object under id.
func bareAnnounce(id string, object any) map[string]any {
	announce := announceOf(object)
	announce["id"] = id
	return announce
}

// setEventAttempts stores attempts as activityID's spent attempts, so its next
// claim is attempt attempts+1.
func (h *harness) setEventAttempts(activityID string, attempts int) {
	h.t.Helper()
	_, err := h.db.ExecContext(context.Background(),
		`UPDATE inbox_events SET attempts = $2 WHERE activity_id = $1`, activityID, attempts)
	require.NoError(h.t, err)
}

// TestQueuedAnnounceFetchesTakeInboundFetchTurns is DoD 03 item 2: processing
// a queued Announce of a bare Page IRI fetches the Page and then its image,
// and every turn those take is InboundFetch, the Page's on its host and the
// image's on the media host.
func TestQueuedAnnounceFetchesTakeInboundFetchTurns(t *testing.T) {
	const (
		postID   = "https://lemmy.world/post/7300201"
		imageURL = "https://media.example/pictrs/image/gate-turns.png"
	)
	h := newHarness(t)
	group := h.subscribeTechnology()
	h.newRemoteActor(personID, person(personID, "LeftLeaningFreedomFighters", nil))
	h.serveObject(urlPath(t, postID), outageImagePage(postID, personID, imageURL))
	recorder := &turnRecorder{}
	gate, err := hostgate.New(context.Background(), hostgate.Options{Observe: recorder.observe})
	require.NoError(t, err)
	h.useGatedDispatch(gate, nil, queueGateNow)

	require.Equal(t, http.StatusAccepted,
		h.deliver(group, bareAnnounce("https://lemmy.world/activities/announce/gate-turns-1", postID)))
	h.drain()

	_, err = h.objects.GetByAPID(context.Background(), postID)
	require.NoError(t, err, "the announced Page is materialized")
	turns := recorder.turns()
	assert.Contains(t, turns, grantedTurn{Host: "lemmy.world", Class: hostgate.InboundFetch},
		"the Page fetch takes an InboundFetch turn")
	assert.Contains(t, turns, grantedTurn{Host: "media.example", Class: hostgate.InboundFetch},
		"the image's FetchMedia takes an InboundFetch turn")
	for _, turn := range turns {
		assert.Equal(t, hostgate.InboundFetch, turn.Class, "every processing fetch is InboundFetch: %+v", turn)
	}
}

// TestQueueDefersContentRefusedByAFetchHold is DoD 03 item 21: an Announce of
// a Page on a host under a fetch hold ending at T+10m is processed with no
// request sent, its Page is deferred due T+10m, and the next event on the
// community's line is claimable at once. A deferred row of the Page due
// earlier keeps its earlier time.
func TestQueueDefersContentRefusedByAFetchHold(t *testing.T) {
	const (
		pageIRI  = "https://x.example/post/gate-21"
		heldID   = "https://lemmy.world/activities/announce/gate-21-held"
		behindID = "https://lemmy.world/activities/announce/gate-21-behind"
	)
	earlier := time.Date(2026, 12, 1, 12, 5, 0, 0, time.UTC)
	cases := []struct {
		name string
		// existing, when set, is a deferred row of the Page before the event.
		existing      *store.DeferredItem
		wantNextRetry time.Time
	}{
		{name: "no deferred row", wantNextRetry: queueGateHoldEnd},
		{
			name: "a deferred row due earlier",
			existing: &store.DeferredItem{
				ObjectIRI: pageIRI, CommunityAPID: groupID, Host: "x.example", ObjectType: "Page", Attempts: 7,
				CreatedAt:   time.Date(2026, 9, 1, 12, 0, 0, 0, time.UTC),
				NextRetryAt: earlier,
			},
			wantNextRetry: earlier,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			h := newHarness(t)
			group := h.subscribeTechnology()
			h.serveObjectIRI(pageIRI, goneHostPage(pageIRI, "a page on a held host"))
			b := newBackfill(t, h, 100)
			b.now = func() time.Time { return queueGateNow }
			h.useGatedDispatch(newFetchHeldGate(t, "x.example"), b, queueGateNow)
			wantType := ""
			if tc.existing != nil {
				existing := *tc.existing
				existing.CommunityDID = h.communityDID(groupID)
				require.NoError(t, store.NewDeferredBackfillItems(h.db).DeferItem(ctx, existing))
				wantType = existing.ObjectType
			}

			require.Equal(t, http.StatusAccepted, h.deliver(group, bareAnnounce(heldID, pageIRI)))
			require.Equal(t, http.StatusAccepted,
				h.deliver(group, bareAnnounce(behindID, "https://lemmy.world/post/gate-21-behind")))
			require.True(t, h.queue.processNext(ctx))

			assert.Zero(t, h.hitCountIRI(pageIRI), "a held host is sent nothing")
			event := h.storedEvent(heldID)
			assert.NotNil(t, event.ProcessedAt, "the deferred event is processed")
			assert.Nil(t, event.FailedAt, "the deferred event is not poisoned")
			assert.Equal(t, []store.DeferredItem{{
				ObjectIRI: pageIRI, CommunityAPID: groupID, CommunityDID: h.communityDID(groupID),
				Host: "x.example", ObjectType: wantType, Attempts: 0,
				CreatedAt: queueGateNow, NextRetryAt: tc.wantNextRetry,
			}}, deferredRows(t, h))

			next, err := h.events.ClaimNext(ctx, time.Minute, 3)
			require.NoError(t, err, "the next event on the community's line is claimable at once")
			assert.Equal(t, behindID, next.ActivityID)
		})
	}
}

// heldRefusal is a processing error carrying the gate's typed refusal on
// x.example until queueGateHoldEnd, as the handler wraps a fetch error.
func heldRefusal(iri string) error {
	return fmt.Errorf("ingest: fetch %s: %w", iri, &hostgate.RetryAtError{
		Host: "x.example", At: queueGateHoldEnd, Reason: hostgate.ReasonRateLimited,
	})
}

// enqueueAnnounce stores payload as a queued event of the technology
// community.
func (h *harness) enqueueAnnounce(payload map[string]any) string {
	h.t.Helper()
	activityID := payload["id"].(string)
	isNew, err := h.events.Enqueue(context.Background(), store.InboxEvent{
		ActivityID:  activityID,
		Type:        payload["type"].(string),
		Payload:     []byte(mustJSON(h.t, payload)),
		ActorID:     groupID,
		OrderingKey: groupID,
	})
	require.NoError(h.t, err)
	require.True(h.t, isNew)
	return activityID
}

// TestQueueParksNonContentEventsRefusedByAFetchHold is DoD 03 item 22: a
// non-content event whose processing fetch is refused until T+10m is released
// with ReleaseParked: next attempt T+10m, attempts as before the claim, and
// at the attempt cap it is not poisoned. The restore of an Undo{Delete} is the
// real path; a Like and a Delete are scripted refusals.
func TestQueueParksNonContentEventsRefusedByAFetchHold(t *testing.T) {
	cases := []struct {
		name          string
		spentAttempts int
		// arrange queues the event on h and returns its id, the queue to run
		// and the path whose fetch the hold refuses ("" for a scripted row).
		arrange func(t *testing.T, h *harness) (activityID string, q *Queue, heldPath string)
	}{
		{name: "announced Undo{Delete} restore", arrange: arrangeHeldRestore("gate-22a")},
		{name: "announced Undo{Delete} restore at the attempt cap", spentAttempts: 2, arrange: arrangeHeldRestore("gate-22b")},
		{name: "announced Like", arrange: arrangeScriptedRefusal("Like")},
		{name: "announced Delete at the attempt cap", spentAttempts: 2, arrange: arrangeScriptedRefusal("Delete")},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			activityID, q, heldPath := tc.arrange(t, h)
			h.setEventAttempts(activityID, tc.spentAttempts)

			require.True(t, q.processNext(context.Background()))

			if heldPath != "" {
				assert.Zero(t, h.hitCount(heldPath), "a held host is sent nothing")
			}
			event := h.storedEvent(activityID)
			assert.Nil(t, event.ProcessedAt, "a parked event is not processed")
			assert.Nil(t, event.FailedAt, "a parked event is not poisoned")
			assert.Equal(t, tc.spentAttempts, event.Attempts, "a park spends no attempt")
			assert.Truef(t, queueGateHoldEnd.Equal(event.NextAttemptAt),
				"the event is parked until the hold ends, got %s", event.NextAttemptAt.UTC())
		})
	}
}

// arrangeHeldRestore bridges a lemmy.world post, deletes it through the
// community, then queues the community's Announce{Undo{Delete}} of it with the
// dispatcher on a gate holding lemmy.world's fetches, so the restore fetch is
// refused.
func arrangeHeldRestore(slug string) func(t *testing.T, h *harness) (string, *Queue, string) {
	return func(t *testing.T, h *harness) (string, *Queue, string) {
		group := h.subscribeTechnology()
		h.serveLemmyWorldContent()
		h.newRemoteActor(personID, person(personID, "LeftLeaningFreedomFighters", nil))
		postID := h.bridgePost(group, slug)
		h.announceDelete(group, "https://lemmy.world/activities/announce/delete/"+slug, personID, postID)
		mapping, err := h.objects.GetByAPID(context.Background(), postID)
		require.NoError(t, err)
		require.True(t, mapping.IsDeleted())

		b := newBackfill(t, h, 100)
		b.now = func() time.Time { return queueGateNow }
		h.useGatedDispatch(newFetchHeldGate(t, "lemmy.world"), b, queueGateNow)
		activityID := "https://lemmy.world/activities/announce/undo/" + slug
		require.Equal(t, http.StatusAccepted, h.deliver(group, map[string]any{
			"id":       activityID,
			"type":     "Announce",
			"actor":    groupID,
			"audience": groupID,
			"object": map[string]any{
				"id":       "https://lemmy.world/activities/undo/" + slug,
				"type":     "Undo",
				"actor":    personID,
				"audience": groupID,
				"object": map[string]any{
					"id":     "https://lemmy.world/activities/announce/delete/" + slug + "/delete",
					"type":   "Delete",
					"actor":  personID,
					"object": postID,
				},
			},
		}))
		return activityID, h.queue, urlPath(t, postID)
	}
}

// arrangeScriptedRefusal queues the technology community's Announce of a
// kind (Like or Delete) of a post on x.example, with a queue over a processor
// that answers the refusal, and the real Backfill as its deferrer.
func arrangeScriptedRefusal(kind string) func(t *testing.T, h *harness) (string, *Queue, string) {
	return func(t *testing.T, h *harness) (string, *Queue, string) {
		h.subscribeTechnology()
		const target = "https://x.example/post/gate-22"
		activityID := h.enqueueAnnounce(bareAnnounce("https://lemmy.world/activities/announce/gate-22-"+kind,
			map[string]any{
				"id": "https://x.example/activities/" + kind + "/gate-22", "type": kind,
				"actor": "https://x.example/u/voter", "object": target,
			}))
		b := newBackfill(t, h, 100)
		b.now = func() time.Time { return queueGateNow }
		q, err := NewQueue(QueueOptions{
			Events:      h.events,
			Processor:   &claimScriptedProcessor{results: []error{heldRefusal(target)}},
			Deferrer:    b,
			MaxAttempts: 3,
			Lease:       time.Minute,
		})
		require.NoError(t, err)
		q.now = func() time.Time { return queueGateNow }
		return activityID, q, ""
	}
}

// TestQueueParksContentItCannotDeferOnAFetchHold is DoD 03 item 23: an
// Announce of a Page whose fetch a hold refuses until T+10m, when the
// deferrer refuses it, cannot write it, or the queue has none, is released as
// a non-content event is: parked until T+10m at no attempt cost.
func TestQueueParksContentItCannotDeferOnAFetchHold(t *testing.T) {
	const (
		pageIRI    = "https://x.example/post/gate-23"
		activityID = "https://lemmy.world/activities/announce/gate-23"
	)
	cases := []struct {
		name     string
		deferrer EventDeferrer
	}{
		{name: "the deferrer refuses it (community unknown)", deferrer: &fakeEventDeferrer{results: []deferResult{{deferred: false}}}},
		{name: "the deferral cannot be written", deferrer: &fakeEventDeferrer{results: []deferResult{{err: stderrors.New("deferred store unavailable")}}}},
		{name: "no deferrer"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			group := h.subscribeTechnology()
			h.serveObjectIRI(pageIRI, goneHostPage(pageIRI, "a page on a held host"))
			h.useGatedDispatch(newFetchHeldGate(t, "x.example"), tc.deferrer, queueGateNow)
			require.Equal(t, http.StatusAccepted, h.deliver(group, bareAnnounce(activityID, pageIRI)))

			require.True(t, h.queue.processNext(context.Background()))

			assert.Zero(t, h.hitCountIRI(pageIRI), "a held host is sent nothing")
			event := h.storedEvent(activityID)
			assert.Nil(t, event.ProcessedAt, "an event not deferred is not processed")
			assert.Nil(t, event.FailedAt, "a parked event is not poisoned")
			assert.Equal(t, 0, event.Attempts, "a park spends no attempt")
			assert.Truef(t, queueGateHoldEnd.Equal(event.NextAttemptAt),
				"the event is parked until the hold ends, got %s", event.NextAttemptAt.UTC())
			assert.Equal(t, []store.DeferredItem{}, deferredRows(t, h))
		})
	}
}

// TestQueueBareIRIAnnounceUnderAFetchHold pins the bare-IRI decision: an
// Announce whose object is a bare IRI (here a Delete's) cannot be known to be
// content before its fetch, so under a fetch hold ending within the queue's
// park delay it is parked at no attempt cost and lands once the hold ends;
// under a longer hold it is deferred as content is, and the community's next
// event is claimable at once.
func TestQueueBareIRIAnnounceUnderAFetchHold(t *testing.T) {
	cases := []struct {
		name string
		hold time.Duration
		park bool
	}{
		{name: "hold within the park delay parks", hold: time.Minute, park: true},
		{name: "hold past the park delay defers", hold: 30 * time.Minute, park: false},
	}
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			slug := fmt.Sprintf("gate-bare-delete-%d", i)
			h := newHarness(t)
			group := h.subscribeTechnology()
			h.serveLemmyWorldContent()
			h.newRemoteActor(personID, person(personID, "LeftLeaningFreedomFighters", nil))
			postID := h.bridgePost(group, slug)
			deleteID := "https://lemmy.world/activities/delete/" + slug
			h.serveObjectIRI(deleteID, map[string]any{
				"id": deleteID, "type": "Delete", "actor": personID, "object": postID,
			})

			now := queueGateNow
			holdEnd := queueGateNow.Add(tc.hold)
			gate, err := hostgate.New(ctx, hostgate.Options{
				HoldNow: func() time.Time { return now },
				Store:   hostgate.NewMemoryStore(hostgate.HostState{Host: "lemmy.world", FetchHoldUntil: holdEnd}),
			})
			require.NoError(t, err)
			b := newBackfill(t, h, 100)
			b.now = func() time.Time { return now }
			h.useGatedDispatch(gate, b, queueGateNow)
			h.queue.now = func() time.Time { return now }

			heldID := "https://lemmy.world/activities/announce/" + slug
			behindID := "https://lemmy.world/activities/announce/" + slug + "-behind"
			require.Equal(t, http.StatusAccepted, h.deliver(group, bareAnnounce(heldID, deleteID)))
			if !tc.park {
				require.Equal(t, http.StatusAccepted,
					h.deliver(group, bareAnnounce(behindID, "https://lemmy.world/post/"+slug+"-behind")))
			}
			require.True(t, h.queue.processNext(ctx))

			assert.Zero(t, h.hitCountIRI(deleteID), "a held host is sent nothing")
			event := h.storedEvent(heldID)
			assert.Nil(t, event.FailedAt, "a held event is not poisoned")
			if !tc.park {
				assert.NotNil(t, event.ProcessedAt, "a long hold defers the event")
				require.Len(t, deferredRows(t, h), 1, "the bare IRI is deferred")
				next, err := h.events.ClaimNext(ctx, time.Minute, 3)
				require.NoError(t, err, "the next event on the community's line is claimable at once")
				assert.Equal(t, behindID, next.ActivityID)
				return
			}
			require.Nil(t, event.ProcessedAt, "a short hold parks the event, it is not deferred")
			assert.Equal(t, 0, event.Attempts, "a park spends no attempt")
			assert.Truef(t, holdEnd.Equal(event.NextAttemptAt),
				"the event is parked until the hold ends, got %s", event.NextAttemptAt.UTC())
			assert.Equal(t, []store.DeferredItem{}, deferredRows(t, h), "nothing is deferred")

			now = holdEnd.Add(time.Second)
			h.drain()
			event = h.storedEvent(heldID)
			assert.NotNil(t, event.ProcessedAt, "the parked Delete lands once the hold ends")
			assert.Equal(t, 1, h.hitCountIRI(deleteID), "the Delete is fetched once the hold ends")
			mapping, err := h.objects.GetByAPID(ctx, postID)
			require.NoError(t, err)
			assert.True(t, mapping.IsDeleted(), "the bare-IRI Delete is applied")
		})
	}
}
