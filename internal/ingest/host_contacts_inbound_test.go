package ingest

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/store"
)

// A verified inbound delivery from a follower host dropped dead restores
// the host and releases its held Group deliveries; it moves no delivery
// clock. A POST whose signature does not verify restores nothing.

const (
	shedLemmyInbox = "https://lemmy.test/inbox"
	shedAnnounceID = "https://coves.test/ap/activity/shed-inbound-held"
)

// heldReasonOf reads the state and held_reason of activityID's delivery to
// targetInbox.
func heldReasonOf(t *testing.T, h *harness, activityID, targetInbox string) (state, heldReason string) {
	t.Helper()
	require.NoError(t, h.db.QueryRowContext(context.Background(), `
		SELECT state, held_reason FROM outbound_deliveries WHERE activity_id = $1 AND target_inbox = $2`,
		activityID, targetInbox).Scan(&state, &heldReason))
	return state, heldReason
}

// postToUserInbox POSTs activity as actor to the user origin's /ap/inbox: signed
// over the body sent, signed over a different body (tampered), or unsigned.
func postToUserInbox(t *testing.T, h *harness, actor *remoteActor, activity map[string]any, signing string) int {
	t.Helper()
	body, err := json.Marshal(activity)
	require.NoError(t, err)
	req := httptest.NewRequest(http.MethodPost, groupFollowOrigin+"/ap/inbox", bytes.NewReader(body))
	req.Header.Set("Content-Type", ap.ContentTypeActivityJSON)
	switch signing {
	case "tampered":
		require.NoError(t, actor.signer().SignRequest(req, body))
		activity["content"] = "changed after signing"
		sent, err := json.Marshal(activity)
		require.NoError(t, err)
		req.Body = io.NopCloser(bytes.NewReader(sent))
		req.ContentLength = int64(len(sent))
	case "unsigned":
	default:
		t.Fatalf("unknown signing %q", signing)
	}
	rec := httptest.NewRecorder()
	h.inbox.InboxHandler().ServeHTTP(rec, req)
	return rec.Code
}

// B9: lemmy.test, a follower host, is dropped with a Group delivery held. A
// validly signed delivery from an actor on it restores it and its held
// delivery is pending again; a POST from it whose signature does not verify
// leaves it dropped and the delivery held.
func TestHostContacts_VerifiedInboundRestoresDroppedHost(t *testing.T) {
	for _, tc := range []struct {
		name         string
		send         func(t *testing.T, w *groupFollowWorld) int
		wantRestored bool
	}{
		{
			name: "signed delivery restores",
			send: func(t *testing.T, w *groupFollowWorld) int {
				return w.h.deliverToUserInbox(w.alice, w.follow(w.alice.id))
			},
			wantRestored: true,
		},
		{
			name: "signature over another body does not",
			send: func(t *testing.T, w *groupFollowWorld) int {
				return postToUserInbox(t, w.h, w.alice, w.follow(w.alice.id), "tampered")
			},
		},
		{
			name: "unsigned POST does not",
			send: func(t *testing.T, w *groupFollowWorld) int {
				return postToUserInbox(t, w.h, w.alice, w.follow(w.alice.id), "unsigned")
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			w := newGroupFollowWorld(t, true)
			contacts := store.NewHostContacts(w.h.db)
			w.seedFollower(t, groupFollowAliceID)
			w.seedGroupAnnounce(t, shedAnnounceID, []string{shedLemmyInbox})
			require.NoError(t, contacts.Drop(ctx, "lemmy.test", store.HostDropReasonDead, time.Now()))
			state, reason := heldReasonOf(t, w.h, shedAnnounceID, shedLemmyInbox)
			assert.Equal(t, "held/host", state+"/"+reason, "dropping lemmy.test holds its Group delivery")

			code := tc.send(t, w)
			w.h.drain()
			if tc.wantRestored {
				// The restore runs off the request, after the response.
				require.Eventually(t, func() bool {
					state, _ := heldReasonOf(t, w.h, shedAnnounceID, shedLemmyInbox)
					return state == "pending"
				}, 5*time.Second, 10*time.Millisecond, "the held delivery is released")
			}

			contact, found, err := contacts.Get(ctx, "lemmy.test")
			require.NoError(t, err)
			assert.True(t, found, "lemmy.test has a contact row")
			state, reason = heldReasonOf(t, w.h, shedAnnounceID, shedLemmyInbox)
			if tc.wantRestored {
				require.Equal(t, http.StatusAccepted, code)
				assert.Nil(t, contact.DroppedAt, "a verified delivery restores lemmy.test")
				assert.Equal(t, "pending/", state+"/"+reason, "the held delivery is released")
				return
			}
			assert.Equal(t, http.StatusUnauthorized, code, "the POST does not verify")
			assert.NotNil(t, contact.DroppedAt, "an unverified POST leaves lemmy.test dropped")
			assert.Equal(t, "held/host", state+"/"+reason, "the delivery stays held")
		})
	}
}

// A verified delivery from a host that is not dropped moves none of its
// delivery clocks: inbound activity never keeps a host alive for delivery.
func TestHostContacts_VerifiedInboundMovesNoDeliveryClock(t *testing.T) {
	w := newGroupFollowWorld(t, true)
	clocks := func() string {
		contact, _, err := store.NewHostContacts(w.h.db).Get(context.Background(), "lemmy.test")
		require.NoError(t, err)
		return fmt.Sprintf("accepted=%v first=%v last=%v elapsed=%v dropped=%v/%q",
			contact.LastDeliveryAt, contact.FirstFailureAt, contact.LastFailureAt,
			contact.OutageElapsed, contact.DroppedAt, contact.DropReason)
	}
	before := clocks()
	require.Equal(t, http.StatusAccepted, w.h.deliverToUserInbox(w.alice, w.follow(w.alice.id)))
	w.h.drain()
	assert.Equal(t, before, clocks(), "a verified inbound delivery records nothing on the host's delivery state")
}

// B12 (guard): dropping a follower host leaves the Group's follower list as
// the admin API reports it.
func TestHostContacts_DroppedHostFollowersStillListed(t *testing.T) {
	w := newGroupFollowWorld(t, true)
	w.seedFollower(t, "https://dead.example/u/p")
	w.seedFollower(t, groupFollowAliceID)
	require.NoError(t, store.NewHostContacts(w.h.db).Drop(context.Background(), "dead.example",
		store.HostDropReasonGone, time.Now()))

	rec := w.h.adminRequest(http.MethodGet, "/admin/groups/"+groupFollowDID+"/followers", nil)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var listed []string
	followers, _ := decodeJSON(t, rec)["followers"].([]any)
	for _, f := range followers {
		entry, _ := f.(map[string]any)
		actorID, _ := entry["actor_id"].(string)
		listed = append(listed, actorID)
	}
	assert.ElementsMatch(t, []string{"https://dead.example/u/p", groupFollowAliceID}, listed)
}

// The restore a verified delivery triggers runs off the inbound request: a
// restore that cannot finish (here, another transaction holds the host's
// contact lock, as a long restore of a large backlog would) does not hold the
// peer's request open. Once the lock is free the held delivery is released.
func TestHostContacts_VerifiedInboundRestoresOffTheRequest(t *testing.T) {
	ctx := context.Background()
	w := newGroupFollowWorld(t, true)
	contacts := store.NewHostContacts(w.h.db)
	w.seedFollower(t, groupFollowAliceID)
	w.seedGroupAnnounce(t, shedAnnounceID, []string{shedLemmyInbox})
	require.NoError(t, contacts.Drop(ctx, "lemmy.test", store.HostDropReasonDead, time.Now()))

	lock, err := w.h.db.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = lock.Rollback() }()
	require.NoError(t, store.LockHostContactTx(ctx, lock, "lemmy.test"))

	answered := make(chan int, 1)
	go func() { answered <- w.h.deliverToUserInbox(w.alice, w.follow(w.alice.id)) }()
	select {
	case code := <-answered:
		assert.Equal(t, http.StatusAccepted, code)
	case <-time.After(5 * time.Second):
		require.NoError(t, lock.Rollback())
		<-answered
		t.Fatal("the inbound request waited on the host's restore")
	}
	state, _ := heldReasonOf(t, w.h, shedAnnounceID, shedLemmyInbox)
	assert.Equal(t, "held", state, "nothing is released while the lock is held")

	require.NoError(t, lock.Rollback())
	w.h.drain()
	require.Eventually(t, func() bool {
		state, _ := heldReasonOf(t, w.h, shedAnnounceID, shedLemmyInbox)
		return state == "pending"
	}, 5*time.Second, 10*time.Millisecond, "the held delivery is released once the lock is free")
}

// A follower row records whether its inbox is the follower's sharedInbox
// (only a 410 from a shared inbox drops the whole host).
func TestHostContacts_FollowRecordsWhetherTheInboxIsShared(t *testing.T) {
	const bobID = "https://lemmy.test/u/bob"
	w := newGroupFollowWorld(t, true)
	bob := w.h.newRemoteActor(bobID, person(bobID, "bob", nil))
	require.Equal(t, http.StatusAccepted, w.h.deliverToUserInbox(w.alice, w.follow(w.alice.id)))
	require.Equal(t, http.StatusAccepted, w.h.deliverToUserInbox(bob, w.follow(bobID)))
	w.h.drain()

	shared := func(actorID string) (inbox string, isShared bool) {
		require.NoError(t, w.h.db.QueryRowContext(context.Background(), `
			SELECT follower_inbox, follower_inbox_shared FROM group_followers
			WHERE group_did = $1 AND follower_actor_id = $2`, w.groupDID, actorID).Scan(&inbox, &isShared))
		return inbox, isShared
	}
	inbox, isShared := shared(groupFollowAliceID)
	assert.Equal(t, shedLemmyInbox, inbox)
	assert.True(t, isShared, "alice's stored inbox is lemmy.test's shared inbox")
	inbox, isShared = shared(bobID)
	assert.Equal(t, bobID+"/inbox", inbox)
	assert.False(t, isShared, "bob has no sharedInbox: his stored inbox is his own")
}
