package ap

import (
	"context"
	stderrors "errors"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/hostgate"
)

const testInbox = "https://x.example/inbox"

var testFollow = map[string]any{"type": TypeFollow, "id": "https://bridge.example/activities/follow/1"}

// postTimes records when each request reached the transport.
type postTimes struct {
	mu    sync.Mutex
	times []time.Time
}

func (p *postTimes) add() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.times = append(p.times, time.Now())
	return len(p.times)
}

func (p *postTimes) all() []time.Time {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]time.Time(nil), p.times...)
}

// answers replies with responses in order, repeating the last one.
func answers(responses ...func() *http.Response) func(*http.Request) (*http.Response, error) {
	var mu sync.Mutex
	n := 0
	return func(*http.Request) (*http.Response, error) {
		mu.Lock()
		i := min(n, len(responses)-1)
		n++
		mu.Unlock()
		return responses[i](), nil
	}
}

func status(code int) func() *http.Response {
	return func() *http.Response { return scriptedResponse(code, "") }
}

func status429(retryAfter string) func() *http.Response {
	return func() *http.Response {
		resp := scriptedResponse(http.StatusTooManyRequests, "")
		if retryAfter != "" {
			resp.Header.Set("Retry-After", retryAfter)
		}
		return resp
	}
}

// newWallClockSendClient builds a client on a gate whose hold clock is the
// wall clock, with a real sleep and 1ms retry backoff. The Follow and Undo
// hold tests compare a hold's end with the context's deadline, which is on
// the wall clock, so HoldNow must be time.Now; and newTestClient's c.sleep
// returns at once, so it is put back to a real timer: however the client
// waits out a hold (c.sleep or the gate), the wait is real.
func newWallClockSendClient(t *testing.T, handler func(*http.Request) (*http.Response, error), rows ...hostgate.HostState) (*Client, *scriptedTransport) {
	t.Helper()
	gate, err := hostgate.New(context.Background(), hostgate.Options{
		FetchRate: 1000, FetchBurst: 100,
		HoldNow: time.Now,
		Store:   hostgate.NewMemoryStore(rows...),
	})
	require.NoError(t, err)
	transport := &scriptedTransport{handler: handler}
	client := newTestClient(t, ClientOptions{
		HTTPClient:     &http.Client{Transport: transport},
		Gate:           gate,
		MaxAttempts:    3,
		RetryBaseDelay: time.Millisecond,
	})
	client.sleep = func(ctx context.Context, d time.Duration) error {
		timer := time.NewTimer(d)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
			return nil
		}
	}
	return client, transport
}

// sendWithin runs SendActivity and fails the test when it has not returned
// within bound.
func sendWithin(t *testing.T, client *Client, ctx context.Context, bound time.Duration) error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- client.SendActivity(ctx, testInbox, testFollow) }()
	select {
	case err := <-done:
		return err
	case <-time.After(bound):
		t.Fatalf("SendActivity did not return within %v: it waited for the hold", bound)
		return nil
	}
}

// DoD 03 item 4: SendActivity's turn is Delivery whatever the context's
// class, may create the host's row, and is Done once per POST.
func TestSendActivity_TakesADeliveryTurnPerPost(t *testing.T) {
	classes := []struct {
		name string
		ctx  context.Context
	}{
		{"no class", context.Background()},
		{"background", hostgate.WithClass(context.Background(), hostgate.Background)},
		{"inbound fetch", hostgate.WithClass(context.Background(), hostgate.InboundFetch)},
		{"verification", hostgate.WithClass(context.Background(), hostgate.Verification)},
	}
	scripts := []struct {
		name         string
		responses    []func() *http.Response
		wantOutcomes []hostgate.Outcome
	}{
		{"202", []func() *http.Response{status(http.StatusAccepted)}, []hostgate.Outcome{hostgate.Success}},
		{"503 then 202", []func() *http.Response{status(http.StatusServiceUnavailable), status(http.StatusAccepted)},
			[]hostgate.Outcome{hostgate.Answered, hostgate.Success}},
	}
	for _, class := range classes {
		for _, script := range scripts {
			t.Run(class.name+"/"+script.name, func(t *testing.T) {
				gate, rec := newRecordingGate(t, fastGateOptions)
				client, transport := newGatedScriptClient(t, gate, 3, answers(script.responses...))

				require.NoError(t, client.SendActivity(class.ctx, testInbox, testFollow))
				require.Len(t, transport.seen(), len(script.wantOutcomes))

				var want []hostgate.TurnEvent
				for range script.wantOutcomes {
					want = append(want, hostgate.TurnEvent{Host: "x.example", Class: hostgate.Delivery, MayCreateRow: true})
				}
				assert.Equal(t, want, rec.granted(), "one Delivery turn per POST")
				assert.Equal(t, script.wantOutcomes, rec.outcomes(), "one Done per POST")
				for _, event := range rec.finished() {
					assert.Equal(t, hostgate.Delivery, event.Class)
				}
			})
		}
	}
}

// DoD 03 item 9 (guard): a fetch 429 hold does not hold deliveries.
func TestSendActivity_FetchHoldDoesNotHoldTheFollow(t *testing.T) {
	gate, _ := newRecordingGate(t, fastGateOptions, hostgate.HostState{
		Host: "x.example", FetchHoldUntil: gateTestNow.Add(10 * time.Minute),
	})
	client, transport := newGatedScriptClient(t, gate, 1, answers(status(http.StatusAccepted)))

	require.NoError(t, client.SendActivity(context.Background(), testInbox, testFollow))
	assert.Len(t, transport.seen(), 1, "the Follow is sent under a fetch hold")
}

// DoD 03 item 13: a Follow answered 429 Retry-After 2 waits out the
// delivery hold its 429 set (it ends inside the deadline) and POSTs again.
func TestSendActivity_WaitsOutAHoldEndingBeforeTheDeadline(t *testing.T) {
	var times postTimes
	respond := answers(status429("2"), status(http.StatusAccepted))
	client, _ := newWallClockSendClient(t, func(req *http.Request) (*http.Response, error) {
		times.add()
		return respond(req)
	})
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	require.NoError(t, sendWithin(t, client, ctx, 30*time.Second))
	sent := times.all()
	require.Len(t, sent, 2)
	assert.GreaterOrEqual(t, sent[1].Sub(sent[0]), 2*time.Second, "the second POST waits for the hold to end")
}

// DoD 03 item 14: a Follow answered 429 Retry-After 300 with 2 minutes left
// returns at once with the typed error that is also the 429's HTTPError.
func TestSendActivity_HoldPastTheDeadlineReturnsTheTypedError(t *testing.T) {
	client, transport := newWallClockSendClient(t, answers(status429("300"), status(http.StatusAccepted)))
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	err := sendWithin(t, client, ctx, 10*time.Second)
	assert.Len(t, transport.seen(), 1, "the 429 is not retried in the call")
	var retryAt *hostgate.RetryAtError
	require.ErrorAs(t, err, &retryAt)
	assert.Equal(t, hostgate.ReasonRateLimited, retryAt.Reason)
	var httpErr HTTPError
	require.ErrorAs(t, err, &httpErr)
	assert.Equal(t, http.StatusTooManyRequests, httpErr.StatusCode)
}

// DoD 03 item 15: a delivery hold already set refuses the Follow before
// anything is sent when it ends past the deadline or the context has none.
func TestSendActivity_StoredDeliveryHoldRefusesWithoutSending(t *testing.T) {
	cases := []struct {
		name     string
		holdFor  time.Duration
		deadline time.Duration // 0: no deadline
		bound    time.Duration
	}{
		{"hold ends after the deadline", 300 * time.Second, 2 * time.Minute, 10 * time.Second},
		{"context without a deadline", 2 * time.Second, 0, time.Second},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			client, transport := newWallClockSendClient(t, answers(status(http.StatusAccepted)), hostgate.HostState{
				Host: "x.example", DeliveryHoldUntil: time.Now().Add(tc.holdFor),
			})
			ctx := context.Background()
			if tc.deadline > 0 {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, tc.deadline)
				defer cancel()
			}

			err := sendWithin(t, client, ctx, tc.bound)
			assert.Empty(t, transport.seen(), "a held host is sent nothing")
			var retryAt *hostgate.RetryAtError
			require.ErrorAs(t, err, &retryAt)
			assert.Equal(t, hostgate.ReasonRateLimited, retryAt.Reason)
			var httpErr HTTPError
			assert.False(t, stderrors.As(err, &httpErr), "a refusal before sending is not an HTTPError: %v", err)
		})
	}
}

// Task 04 DoD 2: SendActivityAs makes no pacing wait and takes no turn
// (the worker holds the POST's Delivery turn). The host's only fetch token
// is spent by a fetch first; the POST is still sent at once, well inside a
// deadline far shorter than the bucket's refill, and the gate records no
// turn for it.
func TestSendActivityAs_NoPacingWaitAndNoTurn(t *testing.T) {
	gate, rec := newRecordingGate(t, hostgate.Options{FetchRate: 0.001, FetchBurst: 1})
	client, transport := newGatedScriptClient(t, gate, 1, func(r *http.Request) (*http.Response, error) {
		if r.Method == http.MethodPost {
			return scriptedResponse(http.StatusAccepted, ""), nil
		}
		return jsonResponder(`{"type":"Note","id":"https://x.example/post/1"}`)(r)
	})
	signer := NewSigner(testKeyID, testRSAKey(t))
	_, err := client.FetchObject(context.Background(), "https://x.example/post/1")
	require.NoError(t, err, "the fetch takes the host's only token")
	before := rec.all()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	err = client.SendActivityAs(ctx, signer, testInbox, testFollow)

	require.NoError(t, err, "the POST is sent without waiting for the fetch bucket's next token")
	require.Len(t, transport.seen(), 2, "the fetch and the POST reached the host")
	assert.Equal(t, testInbox, transport.seen()[1], "the second request is the POST to the inbox")
	assert.Equal(t, before, rec.all(), "SendActivityAs takes no turn and reports no outcome")
}

// holdSavingStore is a MemoryStore that counts hold saves.
type holdSavingStore struct {
	*hostgate.MemoryStore
	mu        sync.Mutex
	holdSaves int
}

func (s *holdSavingStore) SaveHold(ctx context.Context, host string, direction hostgate.Direction, until time.Time, mayCreate bool) (bool, error) {
	s.mu.Lock()
	s.holdSaves++
	s.mu.Unlock()
	return s.MemoryStore.SaveHold(ctx, host, direction, until, mayCreate)
}

func (s *holdSavingStore) saves() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.holdSaves
}

// DoD 03 item 31 (guard): until task 04 SendActivityAs is neither held nor
// holding: holds do not stop it, and its 429 is an HTTPError that sets none.
func TestSendActivityAs_IgnoresAndSetsNoHolds(t *testing.T) {
	signer := NewSigner(testKeyID, testRSAKey(t))

	t.Run("sent under fetch and delivery holds", func(t *testing.T) {
		gate, _ := newRecordingGate(t, fastGateOptions, hostgate.HostState{
			Host:              "x.example",
			FetchHoldUntil:    gateTestNow.Add(10 * time.Minute),
			DeliveryHoldUntil: gateTestNow.Add(10 * time.Minute),
		})
		client, transport := newGatedScriptClient(t, gate, 1, answers(status(http.StatusAccepted)))
		require.NoError(t, client.SendActivityAs(context.Background(), signer, testInbox, testFollow))
		assert.Len(t, transport.seen(), 1)
	})

	t.Run("its 429 is an HTTPError and sets no hold", func(t *testing.T) {
		store := &holdSavingStore{MemoryStore: hostgate.NewMemoryStore()}
		gate, err := hostgate.New(context.Background(), hostgate.Options{
			FetchRate: 1000, FetchBurst: 100,
			HoldNow: func() time.Time { return gateTestNow },
			Store:   store,
		})
		require.NoError(t, err)
		client, transport := newGatedScriptClient(t, gate, 1, answers(status429("120"), status(http.StatusAccepted)))

		err = client.SendActivityAs(context.Background(), signer, testInbox, testFollow)
		var httpErr HTTPError
		require.ErrorAs(t, err, &httpErr)
		assert.Equal(t, http.StatusTooManyRequests, httpErr.StatusCode)
		assert.Equal(t, 120*time.Second, httpErr.RetryAfter)
		var retryAt *hostgate.RetryAtError
		assert.False(t, stderrors.As(err, &retryAt), "SendActivityAs never returns a RetryAtError: %v", err)

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		require.NoError(t, client.SendActivity(ctx, testInbox, testFollow), "no delivery hold was set")
		assert.Len(t, transport.seen(), 2)
		assert.Zero(t, store.saves(), "the store saw no hold save")
	})
}

// DoD 03 item 36: WaitForHost is a pacing-only turn: one turn of the
// context's class, Done Local, leaving the fetch streak and the in-flight
// slots as they were, and refused under a fetch hold.
func TestWaitForHost_IsAPacingOnlyTurn(t *testing.T) {
	const listing = "https://x.example/api/v3/community?id=1"

	t.Run("one turn of the context's class, Done Local", func(t *testing.T) {
		for _, class := range []hostgate.Class{hostgate.Background, hostgate.Verification} {
			gate, rec := newRecordingGate(t, fastGateOptions)
			client, transport := newGatedScriptClient(t, gate, 1, answers(status(http.StatusOK)))

			require.NoError(t, client.WaitForHost(hostgate.WithClass(context.Background(), class), listing))
			granted := rec.granted()
			require.Len(t, granted, 1, "class %v", class)
			assert.Equal(t, "x.example", granted[0].Host)
			assert.Equal(t, class, granted[0].Class)
			assert.Equal(t, []hostgate.Outcome{hostgate.Local}, rec.outcomes(), "class %v", class)
			assert.Empty(t, transport.seen(), "WaitForHost sends nothing")
		}
	})

	t.Run("keeps the stored streak and frees its slot", func(t *testing.T) {
		store := hostgate.NewMemoryStore(hostgate.HostState{
			Host: "x.example", FetchHoldUntil: gateTestNow.Add(-time.Minute), FetchStreak: 3,
		})
		gate, err := hostgate.New(context.Background(), hostgate.Options{
			FetchRate: 1000, FetchBurst: 100,
			HoldNow: func() time.Time { return gateTestNow },
			Store:   store,
		})
		require.NoError(t, err)
		client, transport := newGatedScriptClient(t, gate, 1, tooManyRequests(""))
		// A Background slot left open by the shim would refuse the next
		// Background fetch as paced; bound that wait.
		client.requestBudget = 500 * time.Millisecond

		require.NoError(t, client.WaitForHost(context.Background(), listing))
		_, err = client.FetchObject(context.Background(), "https://x.example/post/1")
		assert.Len(t, transport.seen(), 1, "the Background slot is free: the fetch reaches the peer")
		var retryAt *hostgate.RetryAtError
		assert.ErrorAs(t, err, &retryAt)

		rows, err := store.LoadHolds(context.Background())
		require.NoError(t, err)
		require.Len(t, rows, 1)
		assert.Equal(t, 4, rows[0].FetchStreak, "the shim did not reset the streak")
	})

	t.Run("refused under a fetch hold", func(t *testing.T) {
		gate, _ := newRecordingGate(t, fastGateOptions, hostgate.HostState{
			Host: "x.example", FetchHoldUntil: gateTestNow.Add(10 * time.Minute),
		})
		client, _ := newGatedScriptClient(t, gate, 1, answers(status(http.StatusOK)))

		err := client.WaitForHost(context.Background(), listing)
		var retryAt *hostgate.RetryAtError
		require.ErrorAs(t, err, &retryAt)
		assert.Equal(t, hostgate.ReasonRateLimited, retryAt.Reason)
	})
}
