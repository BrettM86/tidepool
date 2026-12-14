package ap

import (
	"context"
	stderrors "errors"
	"fmt"
	"net"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/errors"
	"tidepool/internal/hostgate"
)

// newGatedScriptClient builds a test client on gate over a scripted
// transport answering with handler.
func newGatedScriptClient(t *testing.T, gate *hostgate.Gate, maxAttempts int, handler func(*http.Request) (*http.Response, error)) (*Client, *scriptedTransport) {
	t.Helper()
	transport := &scriptedTransport{handler: handler}
	client := newTestClient(t, ClientOptions{
		HTTPClient:  &http.Client{Transport: transport},
		Gate:        gate,
		MaxAttempts: maxAttempts,
	})
	return client, transport
}

// tooManyRequests answers 429, with Retry-After when retryAfter is set.
func tooManyRequests(retryAfter string) func(*http.Request) (*http.Response, error) {
	return func(*http.Request) (*http.Response, error) {
		resp := scriptedResponse(http.StatusTooManyRequests, "")
		if retryAfter != "" {
			resp.Header.Set("Retry-After", retryAfter)
		}
		return resp, nil
	}
}

// DoD 03 item 3: with no class in the context, every request and every
// redirect hop takes one Background turn on the hop's own host and reports
// one Done. Object, actor and collection turns may create the host's stored
// row; media turns may not (Decided default 5).
func TestFetch_NoClassTakesOneBackgroundTurnPerHop(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name             string
		body             string
		contentType      string
		fetch            func(c *Client, iri string) error
		wantMayCreateRow bool
	}{
		{
			name: "FetchObject", body: `{"type":"Note","id":"https://y.example/thing"}`, contentType: ContentTypeActivityJSON,
			fetch: func(c *Client, iri string) error {
				_, err := c.FetchObject(ctx, iri)
				return err
			},
			wantMayCreateRow: true,
		},
		{
			name: "FetchActor", body: `{"type":"Person","id":"https://y.example/thing"}`, contentType: ContentTypeActivityJSON,
			fetch: func(c *Client, iri string) error {
				_, err := c.FetchActor(ctx, iri)
				return err
			},
			wantMayCreateRow: true,
		},
		{
			name: "FetchCollection", body: `{"type":"OrderedCollection","id":"https://y.example/thing","orderedItems":[]}`, contentType: ContentTypeActivityJSON,
			fetch: func(c *Client, iri string) error {
				return c.FetchCollection(ctx, iri, func(*Object) error { return nil })
			},
			wantMayCreateRow: true,
		},
		{
			name: "FetchMedia", body: "png-bytes", contentType: "image/png",
			fetch: func(c *Client, iri string) error {
				_, _, err := c.FetchMedia(ctx, iri, 0)
				return err
			},
			wantMayCreateRow: false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gate, rec := newRecordingGate(t, fastGateOptions)
			script := &hostScript{responders: map[string]func(*http.Request) (*http.Response, error){}}
			script.set("x.example", func(*http.Request) (*http.Response, error) {
				return redirectResponse("https://y.example/thing"), nil
			})
			script.set("y.example", func(*http.Request) (*http.Response, error) {
				resp := scriptedResponse(http.StatusOK, tc.body)
				resp.Header.Set("Content-Type", tc.contentType)
				return resp, nil
			})
			client, transport := newGatedScriptClient(t, gate, 1, script.roundTrip)

			require.NoError(t, tc.fetch(client, "https://x.example/thing"))
			assert.Equal(t, 1, requestsTo(transport, "x.example"))
			assert.Equal(t, 1, requestsTo(transport, "y.example"))

			assert.ElementsMatch(t, []hostgate.TurnEvent{
				{Host: "x.example", Class: hostgate.Background, MayCreateRow: tc.wantMayCreateRow},
				{Host: "y.example", Class: hostgate.Background, MayCreateRow: tc.wantMayCreateRow},
			}, rec.granted(), "one Background turn per hop, on the hop's own host")

			finished := rec.finished()
			var doneHosts []string
			for _, event := range finished {
				doneHosts = append(doneHosts, event.Host)
				assert.Equal(t, hostgate.Background, event.Class, "done event %+v", event)
				if event.Host == "y.example" {
					assert.Equal(t, hostgate.Success, event.Outcome, "the final hop's 200 is Success")
				}
			}
			assert.ElementsMatch(t, []string{"x.example", "y.example"}, doneHosts, "one Done per hop")
		})
	}
}

// DoD 03 item 5: Verification passes a held Background slot; a fetch 429
// hold refuses both classes before anything is sent.
func TestFetchObject_VerificationPassesAHeldBackgroundSlot(t *testing.T) {
	note := jsonResponder(`{"type":"Note","id":"https://x.example/object"}`)

	t.Run("background slot held by a blocked fetch", func(t *testing.T) {
		gate, _ := newRecordingGate(t, hostgate.Options{})
		entered := make(chan struct{})
		release := make(chan struct{})
		var enteredOnce sync.Once
		client, transport := newGatedScriptClient(t, gate, 1, func(req *http.Request) (*http.Response, error) {
			if req.URL.Path == "/blocked" {
				enteredOnce.Do(func() { close(entered) })
				select {
				case <-release:
				case <-req.Context().Done():
					return nil, req.Context().Err()
				}
			}
			return note(req)
		})

		blockerDone := make(chan error, 1)
		go func() {
			_, err := client.FetchObject(context.Background(), "https://x.example/blocked")
			blockerDone <- err
		}()
		defer func() {
			close(release)
			if err := <-blockerDone; err != nil {
				t.Logf("the blocked fetch ended: %v", err)
			}
		}()
		select {
		case <-entered:
		case <-time.After(5 * time.Second):
			t.Fatal("the blocking fetch never reached the peer")
		}
		// The shared fetch runs detached from the caller; bound it so the
		// gate refuses the Background wait rather than the caller timing out.
		client.requestBudget = 50 * time.Millisecond

		type result struct {
			obj *Object
			err error
		}
		background := make(chan result, 1)
		verification := make(chan result, 1)
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
			defer cancel()
			obj, err := client.FetchObject(ctx, "https://x.example/object")
			background <- result{obj, err}
		}()
		go func() {
			ctx, cancel := context.WithTimeout(hostgate.WithClass(context.Background(), hostgate.Verification), 5*time.Second)
			defer cancel()
			obj, err := client.FetchObject(ctx, "https://x.example/object")
			verification <- result{obj, err}
		}()
		bg, ver := <-background, <-verification

		assert.ErrorIs(t, bg.err, ErrRateLimitWait, "the Background fetch is refused for its held slot")
		var retryAt *hostgate.RetryAtError
		assert.False(t, stderrors.As(bg.err, &retryAt), "a pacing refusal is not a RetryAtError: %v", bg.err)
		require.NoError(t, ver.err, "the Verification fetch takes the second fetch slot")
		assert.Equal(t, TypeNote, ver.obj.Type)
		objectRequests := 0
		for _, seen := range transport.seen() {
			if seen == "https://x.example/object" {
				objectRequests++
			}
		}
		assert.Equal(t, 1, objectRequests, "only the Verification fetch reached the peer")
	})

	t.Run("fetch 429 hold refuses both classes", func(t *testing.T) {
		gate, _ := newRecordingGate(t, fastGateOptions, hostgate.HostState{
			Host: "x.example", FetchHoldUntil: gateTestNow.Add(10 * time.Minute),
		})
		client, transport := newGatedScriptClient(t, gate, 1, note)

		for _, class := range []hostgate.Class{hostgate.Background, hostgate.Verification} {
			ctx, cancel := context.WithTimeout(hostgate.WithClass(context.Background(), class), 5*time.Second)
			_, err := client.FetchObject(ctx, "https://x.example/object")
			cancel()
			var retryAt *hostgate.RetryAtError
			require.ErrorAs(t, err, &retryAt, "class %v", class)
			assert.Equal(t, hostgate.ReasonRateLimited, retryAt.Reason, "class %v", class)
		}
		assert.Empty(t, transport.seen(), "a held host is sent nothing")
	})
}

// DoD 03 item 6: a GET 429 is not retried in the call, sets the fetch hold,
// and returns the typed error that is also the 429's HTTPError; a later
// fetch is refused before sending with a RetryAtError only.
func TestFetchObject_429SetsAHoldAndIsNotRetried(t *testing.T) {
	ctx := context.Background()
	gate, rec := newRecordingGate(t, fastGateOptions)
	client, transport := newGatedScriptClient(t, gate, 3, tooManyRequests("120"))

	_, err := client.FetchObject(ctx, "https://x.example/post/1")
	assert.Len(t, transport.seen(), 1, "a 429 is not retried in the call")
	assert.Equal(t, []hostgate.Outcome{hostgate.RateLimited(120 * time.Second)}, rec.outcomes())
	var retryAt *hostgate.RetryAtError
	require.ErrorAs(t, err, &retryAt)
	assert.Equal(t, hostgate.ReasonRateLimited, retryAt.Reason)
	assert.Equal(t, gateTestNow.Add(120*time.Second), retryAt.At)
	var httpErr HTTPError
	require.ErrorAs(t, err, &httpErr)
	assert.Equal(t, http.StatusTooManyRequests, httpErr.StatusCode)

	_, err = client.FetchObject(ctx, "https://x.example/post/1")
	assert.Len(t, transport.seen(), 1, "the held host is sent nothing")
	retryAt = nil
	require.ErrorAs(t, err, &retryAt)
	assert.Equal(t, hostgate.ReasonRateLimited, retryAt.Reason)
	assert.False(t, stderrors.As(err, &httpErr), "a refusal before sending is not an HTTPError: %v", err)
}

// DoD 03 item 7: a 429 without Retry-After is RateLimited(0); FetchMedia's
// 429 maps the same way as a GET's.
func TestFetch_429OutcomeAndTypedError(t *testing.T) {
	ctx := context.Background()
	fetchObject := func(c *Client) error {
		_, err := c.FetchObject(ctx, "https://x.example/post/1")
		return err
	}
	fetchMedia := func(c *Client) error {
		_, _, err := c.FetchMedia(ctx, "https://x.example/pictrs/image/1.png", 0)
		return err
	}
	cases := []struct {
		name       string
		retryAfter string
		fetch      func(c *Client) error
		want       hostgate.Outcome
	}{
		{"FetchObject without Retry-After", "", fetchObject, hostgate.RateLimited(0)},
		{"FetchMedia with Retry-After 120", "120", fetchMedia, hostgate.RateLimited(120 * time.Second)},
		{"FetchMedia without Retry-After", "", fetchMedia, hostgate.RateLimited(0)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gate, rec := newRecordingGate(t, fastGateOptions)
			client, transport := newGatedScriptClient(t, gate, 3, tooManyRequests(tc.retryAfter))

			err := tc.fetch(client)
			assert.Len(t, transport.seen(), 1, "a 429 is not retried in the call")
			assert.Equal(t, []hostgate.Outcome{tc.want}, rec.outcomes())
			var retryAt *hostgate.RetryAtError
			require.ErrorAs(t, err, &retryAt)
			assert.Equal(t, hostgate.ReasonRateLimited, retryAt.Reason)
			var httpErr HTTPError
			require.ErrorAs(t, err, &httpErr)
			assert.Equal(t, http.StatusTooManyRequests, httpErr.StatusCode)
		})
	}
}

// DoD 03 item 8: a 5xx is retried in the call, and each attempt takes its
// own turn.
func TestFetchObject_EachRetryTakesItsOwnTurn(t *testing.T) {
	gate, rec := newRecordingGate(t, fastGateOptions)
	var calls int
	client, transport := newGatedScriptClient(t, gate, 3, func(req *http.Request) (*http.Response, error) {
		calls++
		if calls < 3 {
			return scriptedResponse(http.StatusServiceUnavailable, ""), nil
		}
		return jsonResponder(`{"type":"Note","id":"https://x.example/post/1"}`)(req)
	})

	obj, err := client.FetchObject(context.Background(), "https://x.example/post/1")
	require.NoError(t, err)
	assert.Equal(t, TypeNote, obj.Type)
	assert.Len(t, transport.seen(), 3)
	assert.Len(t, rec.granted(), 3, "each attempt takes its own turn")
	assert.Equal(t, []hostgate.Outcome{hostgate.Answered, hostgate.Answered, hostgate.Success}, rec.outcomes())
}

// DoD 03 item 11: how a request ends maps to its turn's outcome.
func TestFetch_OutcomeMapping(t *testing.T) {
	statusRow := func(status int) func(t *testing.T, gate *hostgate.Gate) {
		return func(t *testing.T, gate *hostgate.Gate) {
			client, _ := newGatedScriptClient(t, gate, 1, func(*http.Request) (*http.Response, error) {
				return scriptedResponse(status, ""), nil
			})
			_, err := client.FetchObject(context.Background(), "https://x.example/post/1")
			require.Error(t, err)
		}
	}
	// redirectThenPage redirects https://x.example/post/1 to location, which
	// answers 200 with an HTML page.
	redirectThenPage := func(location string) func(t *testing.T, gate *hostgate.Gate) {
		return func(t *testing.T, gate *hostgate.Gate) {
			client, _ := newGatedScriptClient(t, gate, 1, func(req *http.Request) (*http.Response, error) {
				if req.URL.String() == "https://x.example/post/1" {
					resp := scriptedResponse(http.StatusFound, "")
					resp.Header.Set("Location", location)
					return resp, nil
				}
				resp := scriptedResponse(http.StatusOK, "<html></html>")
				resp.Header.Set("Content-Type", "text/html")
				return resp, nil
			})
			_, err := client.FetchObject(context.Background(), "https://x.example/post/1")
			require.True(t, errors.IsHostGone(err), "errors.IsHostGone(%v)", err)
		}
	}
	cases := []struct {
		name string
		run  func(t *testing.T, gate *hostgate.Gate)
		want hostgate.Outcome
		// wantAll, when set, is every turn's outcome in order (a request
		// with redirect hops), checked instead of want.
		wantAll []hostgate.Outcome
	}{
		{
			name: "connection refused is Unreachable",
			run: func(t *testing.T, gate *hostgate.Gate) {
				client, _ := newGatedScriptClient(t, gate, 1, refusedDial)
				_, err := client.FetchObject(context.Background(), "https://x.example/post/1")
				require.Error(t, err)
			},
			want: hostgate.Unreachable,
		},
		{
			name: "egress-guard refusal at dial time is Local",
			run: func(t *testing.T, gate *hostgate.Gate) {
				// Guard on (no AllowPrivateAddresses) over the real guarded
				// transport; x.example resolves to loopback, which the dial
				// guard refuses.
				client := NewClient(ClientOptions{
					Signer:      NewSigner(testKeyID, testRSAKey(t)),
					UserAgent:   "tidepool-test/0",
					Gate:        gate,
					MaxAttempts: 1,
				})
				client.guard.lookupIPAddr = func(context.Context, string) ([]net.IPAddr, error) {
					return []net.IPAddr{{IP: net.IPv4(127, 0, 0, 1)}}, nil
				}
				_, err := client.FetchObject(context.Background(), "https://x.example/post/1")
				require.True(t, errors.IsValidation(err), "the dial guard refuses loopback: %v", err)
			},
			want: hostgate.Local,
		},
		{
			name: "context cancelled after the turn is granted is Local",
			run: func(t *testing.T, gate *hostgate.Gate) {
				entered := make(chan struct{})
				client, _ := newGatedScriptClient(t, gate, 1, func(req *http.Request) (*http.Response, error) {
					close(entered)
					<-req.Context().Done()
					return nil, req.Context().Err()
				})
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				done := make(chan error, 1)
				go func() {
					_, _, err := client.FetchMedia(ctx, "https://x.example/pictrs/image/1.png", 0)
					done <- err
				}()
				select {
				case <-entered:
				case <-time.After(5 * time.Second):
					t.Fatal("the media fetch never reached the peer")
				}
				cancel()
				require.Error(t, <-done)
			},
			want: hostgate.Local,
		},
		{name: "404 is Answered", run: statusRow(http.StatusNotFound), want: hostgate.Answered},
		{name: "410 is Answered", run: statusRow(http.StatusGone), want: hostgate.Answered},
		{name: "503 is Answered", run: statusRow(http.StatusServiceUnavailable), want: hostgate.Answered},
		{name: "522 is Answered", run: statusRow(522), want: hostgate.Answered},
		{
			name:    "a parked redirect's non-JSON 200 is Answered",
			run:     redirectThenPage("https://join.example/"),
			wantAll: []hostgate.Outcome{hostgate.Answered, hostgate.Answered},
		},
		{
			name:    "a redirect to the host's root page answering 200 non-JSON is Answered",
			run:     redirectThenPage("/"),
			wantAll: []hostgate.Outcome{hostgate.Answered, hostgate.Answered},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gate, rec := newRecordingGate(t, fastGateOptions)
			tc.run(t, gate)
			want := tc.wantAll
			if want == nil {
				want = []hostgate.Outcome{tc.want}
			}
			assert.Equal(t, want, rec.outcomes(), fmt.Sprintf("events %+v", rec.all()))
		})
	}
}

// DoD 03 item 12 (guard): a pacing wait that would pass the deadline is
// ErrRateLimitWait, never a RetryAtError.
func TestFetchObject_PacingWaitPastDeadlineIsRateLimitWait(t *testing.T) {
	gate, _ := newRecordingGate(t, hostgate.Options{FetchRate: 0.001, FetchBurst: 1})
	transport := &scriptedTransport{handler: jsonResponder(`{"type":"Note","id":"https://x.example/post/1"}`)}
	client := newTestClient(t, ClientOptions{
		HTTPClient:   &http.Client{Transport: transport},
		Gate:         gate,
		MaxAttempts:  1,
		PerHostRPS:   0.001,
		PerHostBurst: 1,
	})

	_, err := client.FetchObject(context.Background(), "https://x.example/post/1")
	require.NoError(t, err, "the first fetch takes the host's only token")

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, err = client.FetchObject(ctx, "https://x.example/post/2")
	assert.ErrorIs(t, err, ErrRateLimitWait)
	var retryAt *hostgate.RetryAtError
	assert.False(t, stderrors.As(err, &retryAt), "a pacing refusal is not a RetryAtError: %v", err)
	assert.Len(t, transport.seen(), 1, "the paced fetch is not sent")
}

// gatedFetches are the two retrying GET paths: an object GET and a media GET.
var gatedFetches = []struct {
	name  string
	fetch func(c *Client) error
}{
	{"FetchObject", func(c *Client) error {
		_, err := c.FetchObject(context.Background(), "https://x.example/post/1")
		return err
	}},
	{"FetchMedia", func(c *Client) error {
		_, _, err := c.FetchMedia(context.Background(), "https://x.example/pictrs/image/1.png", 0)
		return err
	}},
}

// A retry that is sent and answered 429 returns that 429 (an HTTPError that
// also matches the hold's *hostgate.RetryAtError), not the earlier attempt's
// failure and not a host-gone verdict built from it.
func TestFetch_RetryAnswered429IsTheTypedError(t *testing.T) {
	for _, first := range []int{http.StatusServiceUnavailable, 522} {
		for _, fc := range gatedFetches {
			t.Run(fmt.Sprintf("%s %d then 429", fc.name, first), func(t *testing.T) {
				gate, _ := newRecordingGate(t, fastGateOptions)
				var calls int
				client, transport := newGatedScriptClient(t, gate, 3, func(req *http.Request) (*http.Response, error) {
					calls++
					if calls == 1 {
						return scriptedResponse(first, ""), nil
					}
					return tooManyRequests("120")(req)
				})

				err := fc.fetch(client)
				assert.Len(t, transport.seen(), 2, "the 503/522 is retried once, the 429 is not")
				var httpErr HTTPError
				require.ErrorAs(t, err, &httpErr)
				assert.Equal(t, http.StatusTooManyRequests, httpErr.StatusCode, "the caller gets the 429: %v", err)
				var retryAt *hostgate.RetryAtError
				require.ErrorAs(t, err, &retryAt)
				assert.Equal(t, gateTestNow.Add(120*time.Second), retryAt.At)
				assert.False(t, errors.IsHostGone(err), "an answered 429 is not host gone: %v", err)
			})
		}
	}
}

// A retry refused before sending by a hold set meanwhile returns the earlier
// sent attempt's failure, not the refusal.
func TestFetch_HoldRefusedRetryKeepsTheRemoteError(t *testing.T) {
	for _, fc := range gatedFetches {
		t.Run(fc.name, func(t *testing.T) {
			gate, _ := newRecordingGate(t, fastGateOptions)
			var calls int
			client, transport := newGatedScriptClient(t, gate, 3, func(*http.Request) (*http.Response, error) {
				calls++
				if calls == 1 {
					// Another caller's 429 on the host holds it meanwhile (an
					// InboundFetch turn, outside the Background cap group of
					// the turn this request holds).
					other, err := gate.Wait(context.Background(), "x.example", hostgate.InboundFetch)
					require.NoError(t, err)
					require.NoError(t, other.Done(context.Background(), hostgate.RateLimited(120*time.Second)))
				}
				return scriptedResponse(http.StatusServiceUnavailable, ""), nil
			})

			err := fc.fetch(client)
			assert.Len(t, transport.seen(), 1, "the held retry is not sent")
			var httpErr HTTPError
			require.ErrorAs(t, err, &httpErr, "the first attempt's 503 is the result: %v", err)
			assert.Equal(t, http.StatusServiceUnavailable, httpErr.StatusCode)
			var retryAt *hostgate.RetryAtError
			assert.False(t, stderrors.As(err, &retryAt), "the refusal does not replace the 503: %v", err)
		})
	}
}
