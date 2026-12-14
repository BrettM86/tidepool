package ingest

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/hostgate"
	"tidepool/internal/materialize"
	"tidepool/internal/store"
)

// gatedFollowGroupID is the community the follow gate tests subscribe to. Its
// host is reached by nothing else in these tests, so its holds touch only it.
const (
	gatedFollowHost    = "follow.example"
	gatedFollowGroupID = "https://follow.example/c/gated"
)

// gatedFollowPeer is the Group's shared inbox: it records the type of every
// activity POSTed to it and answers each from a script (202 once the script
// runs out).
type gatedFollowPeer struct {
	mu      sync.Mutex
	types   []string
	answers []peerAnswer
}

// peerAnswer is one scripted inbox answer.
type peerAnswer struct {
	status     int
	retryAfter string
}

// newGatedFollowPeer serves the Group document and its shared inbox.
func newGatedFollowPeer(h *harness) *gatedFollowPeer {
	h.t.Helper()
	peer := &gatedFollowPeer{}
	h.serveCommunityGroup(gatedFollowGroupID, "gated")
	h.mux.HandleFunc("POST "+h.iriKey("https://"+gatedFollowHost+"/inbox"), peer.serve)
	return peer
}

func (p *gatedFollowPeer) serve(w http.ResponseWriter, r *http.Request) {
	body, _ := readAll(r)
	var activity struct {
		Type string `json:"type"`
	}
	_ = json.Unmarshal(body, &activity)
	p.mu.Lock()
	p.types = append(p.types, activity.Type)
	answer := peerAnswer{status: http.StatusAccepted}
	if len(p.answers) > 0 {
		answer, p.answers = p.answers[0], p.answers[1:]
	}
	p.mu.Unlock()
	if answer.retryAfter != "" {
		w.Header().Set("Retry-After", answer.retryAfter)
	}
	w.WriteHeader(answer.status)
}

// script queues answers for the next POSTs.
func (p *gatedFollowPeer) script(answers ...peerAnswer) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.answers = append(p.answers, answers...)
}

// postsSince is the activity types POSTed after mark POSTs.
func (p *gatedFollowPeer) postsSince(mark int) []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string{}, p.types[mark:]...)
}

func (p *gatedFollowPeer) postCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.types)
}

// subscribePending subscribes the gated Group through the admin endpoint with
// no Accept, then stores attempts as its follow_attempts: the row is pending
// and every claim of it is stale at once.
func (h *harness) subscribePending(attempts int) {
	h.t.Helper()
	rec := h.adminRequest(http.MethodPost, "/admin/communities", map[string]any{"community": gatedFollowGroupID})
	require.Equal(h.t, http.StatusAccepted, rec.Code, rec.Body.String())
	_, err := h.db.ExecContext(context.Background(),
		`UPDATE communities SET follow_attempts = $2 WHERE ap_group_id = $1`, gatedFollowGroupID, attempts)
	require.NoError(h.t, err)
	require.Equal(h.t, store.FollowStatePending, h.followStateOf(gatedFollowGroupID))
}

// gatedRow reads the gated community's row.
func (h *harness) gatedRow() *store.Community {
	h.t.Helper()
	community, err := h.communities.GetByAPGroupID(context.Background(), gatedFollowGroupID)
	require.NoError(h.t, err)
	return community
}

// shiftedClock is the wall clock moved forward by a settable offset: a hold
// clock that agrees with context deadlines (which are on the wall clock)
// until the test moves it past a hold.
type shiftedClock struct {
	mu     sync.Mutex
	offset time.Duration
}

func (c *shiftedClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return time.Now().Add(c.offset)
}

func (c *shiftedClock) shift(offset time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.offset = offset
}

// newHeldFollowGate is a gate on clock seeded with state for the gated
// Group's host.
func newHeldFollowGate(t *testing.T, clock *shiftedClock, state hostgate.HostState) *hostgate.Gate {
	t.Helper()
	state.Host = gatedFollowHost
	gate, err := hostgate.New(context.Background(), hostgate.Options{
		HoldNow: clock.Now,
		Store:   hostgate.NewMemoryStore(state),
	})
	require.NoError(t, err)
	return gate
}

// newGatedRetrier is a FollowRetrier over client with the default budget of
// 5 that claims every pending row on each sweep, as the existing retrier
// tests run it.
func newGatedRetrier(t *testing.T, h *harness, client FollowClient) *FollowRetrier {
	t.Helper()
	retrier, err := NewFollowRetrier(FollowRetrierOptions{
		Client:      client,
		Communities: h.communities,
		Service:     h.service,
		ResendAfter: time.Nanosecond,
		MaxAttempts: 5,
	})
	require.NoError(t, err)
	return retrier
}

// TestFollowRetrierFetchHoldSpendsNoAttempt is DoD 03 item 17: a final claim
// (attempts 4 of 5) on a host under a fetch 429 hold sends nothing and gives
// its attempt back, so the row is still pending at 4, also one resend
// threshold later inside the hold; after the hold the final Follow goes out.
func TestFollowRetrierFetchHoldSpendsNoAttempt(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t)
	peer := newGatedFollowPeer(h)
	h.subscribePending(4)
	clock := &shiftedClock{}
	gate := newHeldFollowGate(t, clock, hostgate.HostState{FetchHoldUntil: time.Now().Add(10 * time.Minute)})
	retrier := newGatedRetrier(t, h, h.newClient(gate))
	groupPath := urlPath(t, gatedFollowGroupID)
	mark, groupFetches := peer.postCount(), h.hitCount(groupPath)

	retrier.Sweep(ctx)
	assert.Empty(t, peer.postsSince(mark), "a held host is sent nothing")
	assert.Equal(t, groupFetches, h.hitCount(groupPath), "the Group fetch is refused before it is sent")
	row := h.gatedRow()
	assert.Equal(t, 4, row.FollowAttempts, "the refused claim gives its attempt back")
	assert.Equal(t, store.FollowStatePending, row.FollowState)

	clock.shift(defaultFollowResendAfter)
	retrier.Sweep(ctx)
	assert.Empty(t, peer.postsSince(mark), "still held one resend threshold later")
	row = h.gatedRow()
	assert.Equal(t, 4, row.FollowAttempts)
	assert.Equal(t, store.FollowStatePending, row.FollowState, "a refused final claim is not given up")

	clock.shift(10*time.Minute + time.Second)
	retrier.Sweep(ctx)
	assert.Equal(t, []string{"Follow"}, peer.postsSince(mark), "the final Follow goes out after the hold")
	assert.Equal(t, 5, h.gatedRow().FollowAttempts)
}

// TestFollowRetrierDeliveryHoldRefusalRepeatsTheStep is DoD 03 item 18: a
// claim whose send a delivery 429 hold refuses (the hold ends after the send
// deadline) sends no POST and leaves follow_attempts as before the claim, so
// the next claim after the hold is the same step.
func TestFollowRetrierDeliveryHoldRefusalRepeatsTheStep(t *testing.T) {
	cases := []struct {
		name     string
		attempts int
		wantStep string
	}{
		{name: "an Undo claim", attempts: 1, wantStep: "Undo"},
		{name: "a Follow claim", attempts: 2, wantStep: "Follow"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			h := newHarness(t)
			peer := newGatedFollowPeer(h)
			h.subscribePending(tc.attempts)
			clock := &shiftedClock{}
			gate := newHeldFollowGate(t, clock, hostgate.HostState{DeliveryHoldUntil: time.Now().Add(10 * time.Minute)})
			retrier := newGatedRetrier(t, h, h.newClient(gate))
			mark := peer.postCount()

			retrier.Sweep(ctx)
			assert.Empty(t, peer.postsSince(mark), "the held send POSTs nothing")
			row := h.gatedRow()
			assert.Equal(t, tc.attempts, row.FollowAttempts, "the refused claim gives its attempt back")
			assert.Equal(t, store.FollowStatePending, row.FollowState)

			clock.shift(10*time.Minute + time.Second)
			retrier.Sweep(ctx)
			assert.Equal(t, []string{tc.wantStep}, peer.postsSince(mark), "the next claim is the refused step")
			assert.Equal(t, tc.attempts+1, h.gatedRow().FollowAttempts)
		})
	}
}

// TestFollowRetrierAnswered429SpendsTheAttempt is DoD 03 item 19 (guard): a
// Follow the peer answers 429 Retry-After 300 was sent, so it spends its
// attempt.
func TestFollowRetrierAnswered429SpendsTheAttempt(t *testing.T) {
	h := newHarness(t)
	peer := newGatedFollowPeer(h)
	h.subscribePending(2)
	gate, err := hostgate.New(context.Background(), hostgate.Options{})
	require.NoError(t, err)
	retrier := newGatedRetrier(t, h, h.newClient(gate))
	peer.script(peerAnswer{status: http.StatusTooManyRequests, retryAfter: "300"})
	mark := peer.postCount()

	retrier.Sweep(context.Background())

	assert.Equal(t, []string{"Follow"}, peer.postsSince(mark), "one POST was sent")
	row := h.gatedRow()
	assert.Equal(t, 3, row.FollowAttempts, "a sent Follow spends its attempt")
	assert.Equal(t, store.FollowStatePending, row.FollowState)
}

// resubscribingFollowClient is the harness client with one call refused with
// the gate's typed error. Before refusing it reads the row the claim left
// (claimRow) and, when resubscribe is set, writes the operator re-subscribe's
// pending row (resubscribedRow) first.
type resubscribingFollowClient struct {
	FollowClient
	h           *harness
	refuse      string // "FetchActor" or "SendActivity"
	resubscribe bool

	claimRow        *store.Community
	resubscribedRow *store.Community
}

func (c *resubscribingFollowClient) FetchActor(ctx context.Context, iri string) (*ap.Object, error) {
	if c.refuse == "FetchActor" {
		return nil, fmt.Errorf("fetch group: %w", c.refusal(ctx))
	}
	return c.FollowClient.FetchActor(ctx, iri)
}

func (c *resubscribingFollowClient) SendActivity(ctx context.Context, inboxURL string, activity any) error {
	if c.refuse == "SendActivity" {
		return fmt.Errorf("deliver: %w", c.refusal(ctx))
	}
	return c.FollowClient.SendActivity(ctx, inboxURL, activity)
}

func (c *resubscribingFollowClient) refusal(ctx context.Context) error {
	c.claimRow = c.h.gatedRow()
	if c.resubscribe {
		recorded, err := c.h.communities.SetFollowPendingIf(ctx, gatedFollowGroupID, store.FollowStatePending,
			"https://"+bridgeHost+"/activities/follow/operator-resubscribe", store.FollowProvenanceManual)
		require.NoError(c.h.t, err)
		require.True(c.h.t, recorded)
		c.resubscribedRow = c.h.gatedRow()
	}
	return &hostgate.RetryAtError{Host: gatedFollowHost, At: time.Now().Add(10 * time.Minute), Reason: hostgate.ReasonRateLimited}
}

// TestFollowRetrierRefundIsFencedByTheClaim is DoD 03 item 20: a claim refused
// with the typed error gives its attempt back and keeps the claim's
// follow_requested_at; when an operator re-subscribe wrote the row after the
// claim, the refund writes nothing and the row is the re-subscribe's.
func TestFollowRetrierRefundIsFencedByTheClaim(t *testing.T) {
	cases := []struct {
		name        string
		refuse      string
		resubscribe bool
	}{
		{name: "FetchActor refused", refuse: "FetchActor"},
		{name: "SendActivity refused", refuse: "SendActivity"},
		{name: "FetchActor refused after a re-subscribe", refuse: "FetchActor", resubscribe: true},
		{name: "SendActivity refused after a re-subscribe", refuse: "SendActivity", resubscribe: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			newGatedFollowPeer(h)
			h.subscribePending(2)
			client := &resubscribingFollowClient{FollowClient: h.client, h: h, refuse: tc.refuse, resubscribe: tc.resubscribe}
			retrier := newGatedRetrier(t, h, client)

			retrier.Sweep(context.Background())

			require.NotNil(t, client.claimRow, "the refused call ran")
			require.Equal(t, 3, client.claimRow.FollowAttempts, "the claim took attempt 3")
			require.NotNil(t, client.claimRow.FollowRequestedAt)
			row := h.gatedRow()
			assert.Equal(t, store.FollowStatePending, row.FollowState)
			require.NotNil(t, row.FollowRequestedAt)
			if !tc.resubscribe {
				assert.Equal(t, 2, row.FollowAttempts, "the refused claim gives its attempt back")
				assert.Truef(t, client.claimRow.FollowRequestedAt.Equal(*row.FollowRequestedAt),
					"follow_requested_at stays the claim's %s, got %s", *client.claimRow.FollowRequestedAt, *row.FollowRequestedAt)
				return
			}
			require.NotNil(t, client.resubscribedRow.FollowRequestedAt)
			assert.Equal(t, client.resubscribedRow.FollowAttempts, row.FollowAttempts,
				"the refund does not touch the re-subscribe's count")
			assert.Truef(t, client.resubscribedRow.FollowRequestedAt.Equal(*row.FollowRequestedAt),
				"follow_requested_at stays the re-subscribe's %s, got %s",
				*client.resubscribedRow.FollowRequestedAt, *row.FollowRequestedAt)
		})
	}
}

// TestAdminResubscribeRefusedByAHoldStaysPending is DoD 03 item 16 (guard):
// a re-subscribe of a pending community whose FetchActor or SendActivity is
// refused with the typed error fails as any failed send does (502), the held
// request is not sent (no Group GET under a fetch hold, no inbox POST under a
// delivery hold), and the community stays pending. A refused FetchActor
// changes nothing, so follow_activity_id is the one before the re-subscribe;
// a refused Undo and Follow leave the row as any failed re-subscribe send
// does: pending at attempt 1, waiting on the unsent Follow's id.
func TestAdminResubscribeRefusedByAHoldStaysPending(t *testing.T) {
	cases := []struct {
		name string
		hold hostgate.HostState
	}{
		{name: "fetch hold", hold: hostgate.HostState{FetchHoldUntil: time.Now().Add(10 * time.Minute)}},
		{name: "delivery hold ending after the send deadline", hold: hostgate.HostState{DeliveryHoldUntil: time.Now().Add(10 * time.Minute)}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			peer := newGatedFollowPeer(h)
			h.subscribePending(1)
			gate := newHeldFollowGate(t, &shiftedClock{}, tc.hold)
			client := h.newClient(gate)
			materializerOptions := h.materializerOptions
			materializerOptions.Fetcher = client
			materializer, err := materialize.New(materializerOptions)
			require.NoError(t, err)
			adminOptions := h.adminOptions()
			adminOptions.Client = client
			adminOptions.Materializer = materializer
			h.admin, err = NewAdmin(adminOptions)
			require.NoError(t, err)
			h.rebuildRouter()

			before := h.gatedRow()
			require.NotEmpty(t, before.FollowActivityID, "the pending subscription waits on a Follow")
			groupGETs := h.hitCountIRI(gatedFollowGroupID)
			posts := peer.postCount()

			rec := h.adminRequest(http.MethodPost, "/admin/communities", map[string]any{"community": gatedFollowGroupID})

			assert.Equal(t, http.StatusBadGateway, rec.Code, "a refused re-subscribe fails as a failed send: %s", rec.Body.String())
			after := h.gatedRow()
			assert.Equal(t, store.FollowStatePending, after.FollowState)
			if tc.hold.FetchHoldUntil.IsZero() {
				assert.Zero(t, peer.postCount()-posts, "a delivery hold sends the peer no POST")
				assert.Equal(t, 1, after.FollowAttempts, "a failed re-subscribe send stays pending at attempt 1")
				assert.NotEmpty(t, after.FollowActivityID, "the row waits on the unsent Follow's id")
				return
			}
			assert.Equal(t, groupGETs, h.hitCountIRI(gatedFollowGroupID), "a fetch hold sends the peer no Group GET")
			assert.Equal(t, before.FollowActivityID, after.FollowActivityID,
				"follow_activity_id is the one before the re-subscribe")
		})
	}
}

// TestFollowRetrierRefusedUndoKeepsTheOutstandingFollow: an Undo claim clears
// follow_activity_id before sending, but when a delivery hold refuses the
// Undo nothing was sent, so the Follow before the claim is still outstanding
// at the peer. The refund restores its id with the attempt, so a delayed
// Accept naming it is accepted, and a delayed Reject naming it is honoured
// and the retrier does not follow the community again.
func TestFollowRetrierRefusedUndoKeepsTheOutstandingFollow(t *testing.T) {
	cases := []struct {
		name      string
		answer    func(ctx context.Context, h *harness, followID string) (bool, error)
		wantState store.FollowState
	}{
		{name: "a delayed Accept", wantState: store.FollowStateAccepted,
			answer: func(ctx context.Context, h *harness, followID string) (bool, error) {
				return h.communities.AcceptFollow(ctx, gatedFollowGroupID, followID)
			}},
		{name: "a delayed Reject", wantState: store.FollowStateRejected,
			answer: func(ctx context.Context, h *harness, followID string) (bool, error) {
				return h.communities.RejectFollow(ctx, gatedFollowGroupID, followID)
			}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			h := newHarness(t)
			peer := newGatedFollowPeer(h)
			h.subscribePending(1) // the next claim is an Undo
			outstanding := h.gatedRow().FollowActivityID
			require.NotEmpty(t, outstanding, "the pending subscription waits on a Follow")
			clock := &shiftedClock{}
			gate := newHeldFollowGate(t, clock, hostgate.HostState{DeliveryHoldUntil: time.Now().Add(10 * time.Minute)})
			retrier := newGatedRetrier(t, h, h.newClient(gate))
			mark := peer.postCount()

			retrier.Sweep(ctx)
			require.Empty(t, peer.postsSince(mark), "the held Undo POSTs nothing")
			row := h.gatedRow()
			require.Equal(t, 1, row.FollowAttempts, "the refused claim gives its attempt back")
			assert.Equal(t, outstanding, row.FollowActivityID,
				"the refund restores the Follow the unsent Undo would have withdrawn")

			matched, err := tc.answer(ctx, h, outstanding)
			require.NoError(t, err)
			assert.True(t, matched, "the answer names the Follow still outstanding at the peer")
			assert.Equal(t, tc.wantState, h.gatedRow().FollowState)

			clock.shift(10*time.Minute + time.Second)
			retrier.Sweep(ctx)
			assert.Empty(t, peer.postsSince(mark), "an answered subscription is not followed again")
			assert.Equal(t, tc.wantState, h.gatedRow().FollowState)
		})
	}
}

// TestFollowRetrierRefusedUndoRefundIsFencedByTheClaim (guard): an Undo claim
// refused with the typed error after an operator re-subscribe wrote the row
// gives nothing back: follow_activity_id stays the re-subscribe's Follow, not
// the one the Undo claim cleared.
func TestFollowRetrierRefusedUndoRefundIsFencedByTheClaim(t *testing.T) {
	h := newHarness(t)
	newGatedFollowPeer(h)
	h.subscribePending(1)
	before := h.gatedRow().FollowActivityID
	client := &resubscribingFollowClient{FollowClient: h.client, h: h, refuse: "SendActivity", resubscribe: true}
	retrier := newGatedRetrier(t, h, client)

	retrier.Sweep(context.Background())

	require.NotNil(t, client.claimRow, "the refused Undo ran")
	require.Equal(t, 2, client.claimRow.FollowAttempts, "the claim took attempt 2, an Undo")
	require.NotNil(t, client.resubscribedRow)
	row := h.gatedRow()
	assert.Equal(t, store.FollowStatePending, row.FollowState)
	assert.Equal(t, client.resubscribedRow.FollowActivityID, row.FollowActivityID,
		"follow_activity_id stays the re-subscribe's")
	assert.NotEqual(t, before, row.FollowActivityID, "the cleared Follow is not restored over a newer claim")
	assert.Equal(t, client.resubscribedRow.FollowAttempts, row.FollowAttempts,
		"the refund does not touch the re-subscribe's count")
}
