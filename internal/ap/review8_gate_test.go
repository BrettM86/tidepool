package ap

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/hostgate"
)

// Review 8, finding 1: a delivery signed with a rotated key fails against
// the cached key, and the fresh key fetch is itself answered 429. The
// answered 429 matches both HTTPError and the *hostgate.RetryAtError of the
// hold it set; the current key was never obtained, so the signature is
// untested and Verify must return the hold, not a SignatureError.
func TestVerify_RotatedKeyRefreshAnswered429IsRetryAt(t *testing.T) {
	oldKey := testRSAKey(t)
	newKey, err := GenerateRSAKey()
	require.NoError(t, err)
	oldPEM, err := EncodePublicKeyPEM(&oldKey.PublicKey)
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

	gate, err := hostgate.New(context.Background(), fastGateOptions)
	require.NoError(t, err)
	client := newTestClient(t, ClientOptions{Gate: gate, MaxAttempts: 1})
	_, _, err = client.ResolveKey(context.Background(), keyID)
	require.NoError(t, err, "warm the key cache with the old key")

	mu.Lock()
	rateLimited = true
	fetchesBeforeRefresh := fetchCount
	mu.Unlock()

	req := httptest.NewRequest(http.MethodGet, actorID, nil)
	require.NoError(t, NewSigner(keyID, newKey).SignRequest(req, nil))
	_, err = NewVerifier(client).Verify(hostgate.WithClass(context.Background(), hostgate.Verification), req, nil)
	require.Error(t, err)

	mu.Lock()
	assert.Equal(t, fetchesBeforeRefresh+1, fetchCount, "setup: the refresh reached the host and was answered 429")
	mu.Unlock()
	var retryAt *hostgate.RetryAtError
	assert.ErrorAs(t, err, &retryAt, "a key refresh answered 429 must surface its hold, got %T: %v", err, err)
	var signatureErr SignatureError
	assert.NotErrorAs(t, err, &signatureErr, "a key refresh answered 429 never tested the current key: not a bad signature")
}
