package ingest

import (
	"context"
	"fmt"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/errors"
	"tidepool/internal/hostgate"
)

// grantedTurn is one turn a recording gate granted, by pacing key and class.
type grantedTurn struct {
	Host  string
	Class hostgate.Class
}

// turnRecorder collects the turns a gate grants through Options.Observe.
type turnRecorder struct {
	mu      sync.Mutex
	granted []grantedTurn
}

func (r *turnRecorder) observe(event hostgate.TurnEvent) {
	if event.Done {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.granted = append(r.granted, grantedTurn{Host: event.Host, Class: event.Class})
}

func (r *turnRecorder) turns() []grantedTurn {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]grantedTurn(nil), r.granted...)
}

// TestInboxVerificationFetchesTakeVerificationTurns is DoD 03 item 1: the
// signer-key fetch and the tombstoned self-delete confirmation fetch each take
// a Verification turn on the actor's host.
func TestInboxVerificationFetchesTakeVerificationTurns(t *testing.T) {
	cases := []struct {
		name string
		// deliver arranges the actor on the fixtures and delivers one signed
		// POST, returning the inbox's status.
		deliver    func(h *harness) int
		wantStatus int
		wantTurns  []grantedTurn
	}{
		{
			name: "signer key fetch",
			deliver: func(h *harness) int {
				const id = "https://lemmy.world/u/keyfetch"
				actor := h.newRemoteActor(id, person(id, "keyfetch", nil))
				return h.deliver(actor, likeActivity("https://lemmy.world/activities/like/keyfetch-1", id))
			},
			wantStatus: http.StatusAccepted,
			wantTurns:  []grantedTurn{{Host: "lemmy.world", Class: hostgate.Verification}},
		},
		{
			name: "tombstoned self-delete confirmation",
			deliver: func(h *harness) int {
				const ghost = "https://lemmy.world/u/ghost-turns"
				h.serveGone(urlPath(h.t, ghost))
				key, err := ap.GenerateRSAKey()
				require.NoError(h.t, err)
				deleted := &remoteActor{id: ghost, key: key}
				return h.deliver(deleted, selfDelete("https://lemmy.world/activities/delete/ghost-turns-1", ghost))
			},
			wantStatus: http.StatusAccepted,
			// The key fetch (answered 410) and then the confirmation fetch.
			wantTurns: []grantedTurn{
				{Host: "lemmy.world", Class: hostgate.Verification},
				{Host: "lemmy.world", Class: hostgate.Verification},
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			recorder := &turnRecorder{}
			gate, err := hostgate.New(context.Background(), hostgate.Options{Observe: recorder.observe})
			require.NoError(t, err)
			h.useGate(gate)

			status := tc.deliver(h)
			require.Equal(t, tc.wantStatus, status)
			assert.Equal(t, tc.wantTurns, recorder.turns())
		})
	}
}

// TestInboxKeyFetchUnderFetchHoldDefers is DoD 03 item 10: with a fetch 429
// hold on the signer's host, the key fetch sends nothing and the inbox answers
// 503, as for a transient key-resolution failure.
func TestInboxKeyFetchUnderFetchHoldDefers(t *testing.T) {
	h := newHarness(t)
	holdClock := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	gate, err := hostgate.New(context.Background(), hostgate.Options{
		HoldNow: func() time.Time { return holdClock },
		Store: hostgate.NewMemoryStore(hostgate.HostState{
			Host:           "lemmy.world",
			FetchHoldUntil: holdClock.Add(120 * time.Second),
		}),
	})
	require.NoError(t, err)
	h.useGate(gate)

	const id = "https://lemmy.world/u/heldkey"
	actor := h.newRemoteActor(id, person(id, "heldkey", nil))
	const activityID = "https://lemmy.world/activities/like/heldkey-1"
	status := h.deliver(actor, likeActivity(activityID, id))

	assert.Equal(t, http.StatusServiceUnavailable, status)
	assert.Equal(t, 0, h.hitCount(urlPath(t, id)), "a held host gets no key fetch")
	_, err = h.events.GetEvent(context.Background(), activityID)
	assert.True(t, errors.IsNotFound(err), "a deferred delivery is not enqueued")
}

// TestInboxRotatedKeyRefreshUnderFetchHoldDefers (review 7, finding 1): the
// signer's key is cached, the signer rotates it, and a fetch hold then covers
// its host. The stale cached key fails, the gate refuses the fresh key fetch,
// and the inbox answers 503 (retry later), not 401: the delivery is
// legitimate and must not be dropped.
func TestInboxRotatedKeyRefreshUnderFetchHoldDefers(t *testing.T) {
	h := newHarness(t)
	holdNow := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	gate, err := hostgate.New(context.Background(), hostgate.Options{
		HoldNow: func() time.Time { return holdNow },
	})
	require.NoError(t, err)
	h.useGate(gate)

	const id = "https://lemmy.world/u/rotator"
	rotator := h.newRemoteActor(id, person(id, "rotator", nil))
	status := h.deliver(rotator, likeActivity("https://lemmy.world/activities/like/held-rot-1", id))
	require.Equal(t, http.StatusAccepted, status, "setup: prime the key cache with the original key")

	newKey, err := ap.GenerateRSAKey()
	require.NoError(t, err)
	h.serveActorDoc(id, person(id, "rotator", nil), &newKey.PublicKey)
	fetchesBeforeHold := h.hitCount(urlPath(t, id))

	// A fetch to lemmy.world is answered 429: a fetch hold now covers it.
	turn, d := gate.Acquire("lemmy.world", hostgate.Background, "holder", time.Now())
	require.True(t, d.Go, "setup: holder turn %+v", d)
	require.NoError(t, turn.Done(context.Background(), hostgate.RateLimited(2*time.Minute)))
	require.NotNil(t, gate.Held("lemmy.world", hostgate.Verification), "setup: lemmy.world must be held")

	const activityID = "https://lemmy.world/activities/like/held-rot-2"
	status = h.deliver(&remoteActor{id: id, key: newKey}, likeActivity(activityID, id))
	assert.Equal(t, http.StatusServiceUnavailable, status,
		"a rotated key whose refresh the gate refused is a transient failure (503), not a bad signature (401)")
	assert.Equal(t, fetchesBeforeHold, h.hitCount(urlPath(t, id)), "a held host gets no key fetch")
	_, err = h.events.GetEvent(context.Background(), activityID)
	assert.True(t, errors.IsNotFound(err), "a deferred delivery is not enqueued")
}

// TestIsThrottledGateErrors is DoD 03 item 24 (guard): a gate refusal
// (*hostgate.RetryAtError) is not "throttled" — it carries its own retry
// time — while the pacing wait refusal ap.ErrRateLimitWait still is.
func TestIsThrottledGateErrors(t *testing.T) {
	retryAt := &hostgate.RetryAtError{
		Host:   "lemmy.world",
		At:     time.Date(2026, 12, 1, 12, 2, 0, 0, time.UTC),
		Reason: hostgate.ReasonRateLimited,
	}
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"retry-at error", retryAt, false},
		{"wrapped retry-at error", fmt.Errorf("fetch key: %w", retryAt), false},
		{"wrapped rate-limit wait", fmt.Errorf("fetch key: %w", ap.ErrRateLimitWait), true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, isThrottled(tc.err))
		})
	}
}
