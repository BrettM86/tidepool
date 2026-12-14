package ingest

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/hostgate"
)

// Review 8, finding 1, at the inbox: a delivery signed with a rotated key
// fails against the cached key, and the fresh key fetch is answered 429
// with Retry-After. The current key was never obtained, so the delivery is
// deferred (503, the sender redelivers), never refused 401 (Lemmy and PieFed
// drop a 4xx delivery for good). No DB: the real Inbox, the real Verifier
// and a real gated ap.Client against a loopback actor server.
func TestInbox_RotatedKeyRefreshAnswered429Defers(t *testing.T) {
	oldKey, err := ap.GenerateRSAKey()
	require.NoError(t, err)
	newKey, err := ap.GenerateRSAKey()
	require.NoError(t, err)
	oldPEM, err := ap.EncodePublicKeyPEM(&oldKey.PublicKey)
	require.NoError(t, err)

	var (
		mu          sync.Mutex
		rateLimited bool
		fetchCount  int
	)
	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	defer server.Close()
	actorID := server.URL + "/u/rotator"
	keyID := actorID + "#main-key"
	mux.HandleFunc("/u/rotator", func(w http.ResponseWriter, _ *http.Request) {
		mu.Lock()
		limited := rateLimited
		fetchCount++
		mu.Unlock()
		if limited {
			w.Header().Set("Retry-After", "120")
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"type": "Person", "id": actorID, "preferredUsername": "rotator",
			"publicKey": map[string]string{"id": keyID, "owner": actorID, "publicKeyPem": string(oldPEM)},
		})
	})

	gate, err := hostgate.New(context.Background(), hostgate.Options{FetchRate: 1000, FetchBurst: 100})
	require.NoError(t, err)
	serviceKey, err := ap.GenerateRSAKey()
	require.NoError(t, err)
	client := ap.NewClient(ap.ClientOptions{
		Signer:                ap.NewSigner("https://"+statusSetBridgeHost+"/actor#main-key", serviceKey),
		UserAgent:             "tidepool-test/0",
		AllowPrivateAddresses: true,
		Gate:                  gate,
		MaxAttempts:           1,
	})
	_, _, err = client.ResolveKey(context.Background(), keyID)
	require.NoError(t, err, "warm the key cache with the old key")

	events := &statusSetEvents{seen: map[string]bool{}}
	queue, err := NewQueue(QueueOptions{Events: events, Processor: statusSetProcessor{}})
	require.NoError(t, err)
	inbox, err := NewInbox(InboxOptions{
		Verifier: ap.NewVerifier(client),
		Events:   events,
		Queue:    queue,
		Service:  &ap.ServiceActor{ID: "https://" + statusSetBridgeHost + "/actor", Hostname: statusSetBridgeHost},
		Fetcher:  client,
		Logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	require.NoError(t, err)

	mu.Lock()
	rateLimited = true
	fetchesBeforeRefresh := fetchCount
	mu.Unlock()

	body := statusSetBody(t, statusSetLike("https://piefed.test/activities/like/rotated-429", actorID))
	req := statusSetRequest(body)
	require.NoError(t, ap.NewSigner(keyID, newKey).SignRequest(req, body))
	recorder := httptest.NewRecorder()
	inbox.InboxHandler().ServeHTTP(recorder, req)

	mu.Lock()
	assert.Equal(t, fetchesBeforeRefresh+1, fetchCount, "setup: the key refresh reached the host and was answered 429")
	mu.Unlock()
	assert.Equal(t, http.StatusServiceUnavailable, recorder.Code,
		"a key refresh answered 429 never obtained the current key: defer the delivery, do not reject it (body %q)", recorder.Body.String())
	assert.Empty(t, events.seen, "a deferred delivery is not enqueued")
}
