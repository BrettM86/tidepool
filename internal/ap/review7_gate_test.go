package ap

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/hostgate"
)

// Review 7, finding 1: a delivery signed with a rotated key fails against
// the cached key, and the gate refuses the fresh key fetch because a fetch
// hold covers the key's host. Verify must return the gate's refusal (a
// *hostgate.RetryAtError, a transient answer), not a SignatureError.
func TestVerify_RotatedKeyRefreshRefusedByHoldIsRetryAt(t *testing.T) {
	oldKey := testRSAKey(t)
	newKey, err := GenerateRSAKey()
	require.NoError(t, err)
	oldPEM, err := EncodePublicKeyPEM(&oldKey.PublicKey)
	require.NoError(t, err)
	newPEM, err := EncodePublicKeyPEM(&newKey.PublicKey)
	require.NoError(t, err)

	var (
		mu         sync.Mutex
		servedPEM  = string(oldPEM)
		fetchCount int
	)
	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	defer server.Close()
	actorID := server.URL + "/u/rotator"
	keyID := actorID + "#main-key"
	mux.HandleFunc("/u/rotator", func(w http.ResponseWriter, _ *http.Request) {
		mu.Lock()
		pem := servedPEM
		fetchCount++
		mu.Unlock()
		_ = json.NewEncoder(w).Encode(map[string]any{
			"type": "Person", "id": actorID, "preferredUsername": "rotator",
			"publicKey": map[string]string{"id": keyID, "owner": actorID, "publicKeyPem": pem},
		})
	})

	gate, err := hostgate.New(context.Background(), fastGateOptions)
	require.NoError(t, err)
	client := newTestClient(t, ClientOptions{Gate: gate})
	_, _, err = client.ResolveKey(context.Background(), keyID)
	require.NoError(t, err, "warm the key cache with the old key")

	mu.Lock()
	servedPEM = string(newPEM)
	fetchesBeforeHold := fetchCount
	mu.Unlock()

	// A fetch on the key's host is answered 429: a fetch hold now covers it.
	parsed, err := url.Parse(server.URL)
	require.NoError(t, err)
	turn, d := gate.Acquire(parsed.Host, hostgate.Background, "holder", time.Now())
	require.True(t, d.Go, "setup: holder turn %+v", d)
	require.NoError(t, turn.Done(context.Background(), hostgate.RateLimited(2*time.Minute)))
	require.NotNil(t, gate.Held(parsed.Host, hostgate.Verification), "setup: the key host must be held")

	req := httptest.NewRequest(http.MethodGet, actorID, nil)
	require.NoError(t, NewSigner(keyID, newKey).SignRequest(req, nil))
	_, err = NewVerifier(client).Verify(hostgate.WithClass(context.Background(), hostgate.Verification), req, nil)
	require.Error(t, err)

	var retryAt *hostgate.RetryAtError
	assert.ErrorAs(t, err, &retryAt, "a refused key refresh must surface the gate's refusal, got %T: %v", err, err)
	var signatureErr SignatureError
	assert.NotErrorAs(t, err, &signatureErr, "a refused key refresh is not a bad signature")
	mu.Lock()
	assert.Equal(t, fetchesBeforeHold, fetchCount, "the held host is sent nothing")
	mu.Unlock()
}

// advancingStore is a MemoryStore whose SaveHold advances the gate's hold
// clock by by before saving, as a slow store would let it.
type advancingStore struct {
	*hostgate.MemoryStore
	mu  *sync.Mutex
	now *time.Time
	by  time.Duration
}

func (s advancingStore) SaveHold(ctx context.Context, host string, direction hostgate.Direction, until time.Time, mayCreate bool) (bool, error) {
	s.mu.Lock()
	*s.now = s.now.Add(s.by)
	s.mu.Unlock()
	return s.MemoryStore.SaveHold(ctx, host, direction, until, mayCreate)
}

// Review 7, finding 4: an answered 429 carries the *hostgate.RetryAtError of
// the hold it set even when that hold has lapsed by the time its save
// finished. Retry-After 1; the save takes 2s on the hold clock.
func TestFetch_Answered429KeepsItsHoldAfterASlowSave(t *testing.T) {
	var (
		mu  sync.Mutex
		now = gateTestNow
	)
	gate, err := hostgate.New(context.Background(), hostgate.Options{
		FetchRate:  fastGateOptions.FetchRate,
		FetchBurst: fastGateOptions.FetchBurst,
		HoldNow: func() time.Time {
			mu.Lock()
			defer mu.Unlock()
			return now
		},
		Store: advancingStore{MemoryStore: hostgate.NewMemoryStore(), mu: &mu, now: &now, by: 2 * time.Second},
	})
	require.NoError(t, err)
	client, transport := newGatedScriptClient(t, gate, 3, tooManyRequests("1"))

	_, err = client.FetchObject(context.Background(), "https://x.example/post/1")
	require.Len(t, transport.seen(), 1)
	var httpErr HTTPError
	require.ErrorAs(t, err, &httpErr)
	assert.Equal(t, http.StatusTooManyRequests, httpErr.StatusCode)
	var retryAt *hostgate.RetryAtError
	require.ErrorAs(t, err, &retryAt, "an answered 429 must carry the hold it set, even after a slow save: %v", err)
	assert.Equal(t, hostgate.ReasonRateLimited, retryAt.Reason)
	assert.Equal(t, gateTestNow.Add(time.Second), retryAt.At, "the hold end Done applied")
}
