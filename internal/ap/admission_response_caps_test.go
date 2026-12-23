package ap

import (
	"context"
	stderrors "errors"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/errors"
)

// sized pads body with trailing spaces, which JSON ignores, to size bytes.
func sized(body string, size int) string {
	return body + strings.Repeat(" ", size-len(body))
}

func ignoreItem(*Object) error { return nil }

type responseCap struct {
	name       string
	configured int64 // ClientOptions.MaxResponseBytes
	limit      int
	body       string
	fetch      func(context.Context, *Client) error
}

func responseCaps() []responseCap {
	const (
		document   = "https://x.example/document"
		actor      = `{"type":"Person","id":"https://x.example/document"}`
		note       = `{"type":"Note","id":"https://x.example/document"}`
		collection = `{"type":"OrderedCollection","id":"https://x.example/document","orderedItems":[]}`
	)
	fetchObject := func(ctx context.Context, c *Client) error { _, err := c.FetchObject(ctx, document); return err }
	return []responseCap{
		{"actor", 0, 1048576, actor, func(ctx context.Context, c *Client) error {
			_, err := c.FetchActor(ctx, document)
			return err
		}},
		{"same-authority actor", 0, 1048576, actor, func(ctx context.Context, c *Client) error {
			_, err := c.FetchActorSameAuthority(ctx, document)
			return err
		}},
		{"same-authority actor reporting host gone", 0, 1048576, actor, func(ctx context.Context, c *Client) error {
			_, err := c.FetchActorSameAuthorityReportingHostGone(ctx, document)
			return err
		}},
		{"object", 0, 3145728, note, fetchObject},
		{"object, lower configured cap", 1024, 1024, note, fetchObject},
		{"same-authority object", 0, 3145728, note, func(ctx context.Context, c *Client) error {
			_, err := c.FetchObjectSameAuthority(ctx, document)
			return err
		}},
		{"collection", 0, 5242880, collection, func(ctx context.Context, c *Client) error {
			return c.FetchCollection(ctx, document, ignoreItem)
		}},
		{"same-authority collection", 0, 5242880, collection, func(ctx context.Context, c *Client) error {
			return c.FetchCollectionSameAuthority(ctx, document, ignoreItem)
		}},
		{"collection page", 0, 5242880, collection, func(ctx context.Context, c *Client) error {
			return c.FetchCollection(ctx, "https://x.example/first", ignoreItem)
		}},
		{
			"WebFinger", 0, 131072,
			`{"links":[{"rel":"self","type":"application/activity+json","href":"https://x.example/u/a"}]}`,
			func(ctx context.Context, c *Client) error { _, err := c.ResolveHandle(ctx, "a@x.example"); return err },
		},
		{"NodeInfo", 0, 131072, `{"links":[]}`, func(ctx context.Context, c *Client) error {
			return c.ProbeNodeInfo(ctx, "x.example")
		}},
	}
}

// fetchSized runs the fetch against a body of size bytes and returns how
// many times that body was requested and the fetch's error.
func (r responseCap) fetchSized(t *testing.T, size int) (requests int, err error) {
	t.Helper()
	body := sized(r.body, size)
	client, _ := newCapClient(t, ClientOptions{MaxResponseBytes: r.configured}, func(request *http.Request) (*http.Response, error) {
		if request.URL.Path == "/first" {
			return jsonResponder(`{"type":"OrderedCollection","first":"https://x.example/document"}`)(request)
		}
		requests++
		return jsonResponder(body)(request)
	})
	err = r.fetch(t.Context(), client)
	return requests, err
}

// TestResponseCap_OneByteOver checks each kind of fetch refuses a body over
// its own cap, terminally and after one request.
func TestResponseCap_OneByteOver(t *testing.T) {
	for _, tc := range responseCaps() {
		t.Run(tc.name, func(t *testing.T) {
			requests, err := tc.fetchSized(t, tc.limit+1)
			require.ErrorIs(t, err, ErrResponseTooLarge)
			assert.True(t, errors.IsValidation(err), "errors.IsValidation(%v)", err)
			assert.Equal(t, 1, requests)
		})
	}
}

// TestResponseCap_AtLimit is a guard: a body of exactly the cap is accepted.
func TestResponseCap_AtLimit(t *testing.T) {
	for _, tc := range responseCaps() {
		t.Run(tc.name, func(t *testing.T) {
			_, err := tc.fetchSized(t, tc.limit)
			require.NoError(t, err)
		})
	}
}

// TestResponseCap_OtherAnswersKeepClassification checks the cap applies only
// to 2xx JSON: every body here is over all the caps.
func TestResponseCap_OtherAnswersKeepClassification(t *testing.T) {
	const size = 5242881
	html := func(request *http.Request) (*http.Response, error) {
		response := scriptedResponse(http.StatusOK, sized("<html></html>", size))
		response.Header.Set("Content-Type", "text/html")
		return response, nil
	}
	status := func(code int, body string) func(*http.Request) (*http.Response, error) {
		return func(*http.Request) (*http.Response, error) { return scriptedResponse(code, sized(body, size)), nil }
	}
	cases := []struct {
		name         string
		responder    func(*http.Request) (*http.Response, error)
		matches      func(error) bool
		wantRequests int
	}{
		{"410", status(http.StatusGone, `{"type":"Tombstone"}`), errors.IsTombstoned, 1},
		{"404", status(http.StatusNotFound, "{}"), errors.IsNotFound, 1},
		{"400 keeps its excerpt", status(http.StatusBadRequest, `{"error":"couldnt_find_post"}`), func(err error) bool {
			return IsLemmyNotFound(err, "couldnt_find_post")
		}, 1},
		{"503 is retried", status(http.StatusServiceUnavailable, "{}"), func(err error) bool {
			var httpError HTTPError
			return stderrors.As(err, &httpError) && httpError.StatusCode == http.StatusServiceUnavailable
		}, 3},
		{"HTML page", html, func(err error) bool {
			var nonJSON NonJSONResponseError
			return stderrors.As(err, &nonJSON) && nonJSON.ContentType == "text/html"
		}, 1},
		{"HTML page parked on another host", func(request *http.Request) (*http.Response, error) {
			if request.URL.Hostname() == "x.example" {
				return redirectResponse("https://parked.example/"), nil
			}
			return html(request)
		}, errors.IsHostGone, 2},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			client, transport := newCapClient(t, ClientOptions{MaxAttempts: 3}, tc.responder)
			_, err := client.FetchObject(t.Context(), "https://x.example/post/1")
			require.Error(t, err)
			assert.True(t, tc.matches(err), "classification of %v", err)
			assert.Len(t, transport.seen(), tc.wantRequests)
		})
	}
}

// TestResponseCap_ConcurrentFetchKindsShareNoResult fetches one IRI as an
// object and as a collection at once, with a body between the two caps. The
// server answers when both requests have arrived, or after the bound when the
// client merged them into one.
func TestResponseCap_ConcurrentFetchKindsShareNoResult(t *testing.T) {
	const iri = "https://x.example/outbox"
	body := sized(`{"type":"OrderedCollection","id":"https://x.example/outbox","orderedItems":[]}`, 4194304)
	var arrivals atomic.Int32
	bothArrived := make(chan struct{})
	client, transport := newCapClient(t, ClientOptions{MaxAttempts: 1}, func(request *http.Request) (*http.Response, error) {
		if arrivals.Add(1) == 2 {
			close(bothArrived)
		}
		select {
		case <-bothArrived:
		case <-time.After(2 * time.Second):
		}
		return jsonResponder(body)(request)
	})

	var objectErr, collectionErr error
	var fetches sync.WaitGroup
	fetches.Go(func() { _, objectErr = client.FetchObject(t.Context(), iri) })
	fetches.Go(func() { collectionErr = client.FetchCollection(t.Context(), iri, ignoreItem) })
	fetches.Wait()

	require.ErrorIs(t, objectErr, ErrResponseTooLarge)
	require.NoError(t, collectionErr)
	assert.Len(t, transport.seen(), 2)
}

// TestFetchCollection_OversizedPagePointerTruncates checks a page pointer
// over the IRI cap ends the walk as truncated, not as complete.
func TestFetchCollection_OversizedPagePointerTruncates(t *testing.T) {
	pointer := padded("https://x.example/page/", 8193)
	cases := []struct {
		name, body string
		wantItems  int
	}{
		{"next", `{"type":"OrderedCollection","orderedItems":["https://x.example/1","https://x.example/2"],"next":"` + pointer + `"}`, 2},
		{"first", `{"type":"OrderedCollection","first":"` + pointer + `"}`, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			client, transport := newCapClient(t, ClientOptions{}, func(request *http.Request) (*http.Response, error) {
				if request.URL.Path == "/outbox" {
					return jsonResponder(tc.body)(request)
				}
				return jsonResponder(`{"type":"OrderedCollectionPage","orderedItems":[]}`)(request)
			})
			items := 0
			err := client.FetchCollection(t.Context(), "https://x.example/outbox", func(*Object) error {
				items++
				return nil
			})
			var truncated *CollectionTruncatedError
			require.ErrorAs(t, err, &truncated)
			assert.Equal(t, tc.wantItems, items)
			assert.Len(t, transport.seen(), 1)
		})
	}
}

// TestResolveHandle_OversizedJRDDoesNotFallBackToHTTP checks an https answer
// over the cap is not taken for a transport failure when private fetches are
// allowed.
func TestResolveHandle_OversizedJRDDoesNotFallBackToHTTP(t *testing.T) {
	const jrd = `{"links":[{"rel":"self","type":"application/activity+json","href":"https://x.example/u/a"}]}`
	httpRequests := 0
	client, _ := newCapClient(t, ClientOptions{}, func(request *http.Request) (*http.Response, error) {
		if request.URL.Scheme == "http" {
			httpRequests++
			return jsonResponder(jrd)(request)
		}
		return jsonResponder(sized(jrd, 5242881))(request)
	})
	_, err := client.ResolveHandle(t.Context(), "a@x.example")
	assert.Error(t, err)
	assert.Zero(t, httpRequests, "http requests")
}

// TestResolveHandle_IgnoresOversizedSelfLink checks a self link over the IRI
// cap does not hide the usable one after it.
func TestResolveHandle_IgnoresOversizedSelfLink(t *testing.T) {
	client, _ := newCapClient(t, ClientOptions{}, jsonResponder(
		`{"links":[{"rel":"self","type":"application/activity+json","href":"`+padded("https://x.example/u/", 8193)+`"},`+
			`{"rel":"self","type":"application/activity+json","href":"https://x.example/u/a"}]}`))
	actorURL, err := client.ResolveHandle(t.Context(), "a@x.example")
	require.NoError(t, err)
	requireText(t, "https://x.example/u/a", actorURL, "actor URL")
}
