package ingest

import (
	"bytes"
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/errors"
	"tidepool/internal/store"
)

// TestInboxStatusSet drives every status handleInbox (inbox.go:209-350) can
// answer, through the real Inbox and the real ap.Verifier, with in-test fakes
// for the event store, the key resolver and the tombstone fetcher. No DB.
//
// PieFed marks a domain gone_forever and drops its whole send queue when a
// delivery answers 410 or 418 (piefed app/activitypub/signature.py:128-132,
// v1.8.8 c30e4e5), so every row also asserts the inbox never answers either.

const (
	statusSetBridgeHost = "bridge.test"
	statusSetActor      = "https://piefed.test/u/alice"
	statusSetKeyID      = statusSetActor + "#main-key"
	statusSetCommunity  = "https://piefed.test/c/tidetest"
)

// statusSetEvents is the dedupe store: Enqueue only. Every other method is the
// embedded nil interface, so a handler path that touched the queue store
// beyond Enqueue would panic the row.
type statusSetEvents struct {
	store.InboxEvents
	seen       map[string]bool
	enqueueErr error
}

func (e *statusSetEvents) Enqueue(_ context.Context, event store.InboxEvent) (bool, error) {
	if e.enqueueErr != nil {
		return false, e.enqueueErr
	}
	if e.seen[event.ActivityID] {
		return false, nil
	}
	e.seen[event.ActivityID] = true
	return true, nil
}

// statusSetFetcher answers the tombstone confirmation fetch with a fixed
// outcome.
type statusSetFetcher struct{ err error }

func (f statusSetFetcher) FetchActorSameAuthority(_ context.Context, iri string) (*ap.Object, error) {
	if f.err != nil {
		return nil, f.err
	}
	return &ap.Object{ID: iri, Type: ap.TypePerson}, nil
}

// statusSetProcessor is never called: the queue is built but never Run, and
// Nudge on an idle queue only fills its buffered channel (queue.go:136-141).
type statusSetProcessor struct{}

func (statusSetProcessor) Process(context.Context, *store.InboxEvent) error {
	return fmt.Errorf("statusSetProcessor: the queue is never run in this test")
}

type statusSetKeys struct {
	alice *rsa.PrivateKey
	other *rsa.PrivateKey
}

type statusSetConfig struct {
	resolveErr error // the key resolver's answer instead of alice's key
	fetchErr   error // the tombstone confirmation fetch's answer
	enqueueErr error
	options    InboxOptions // admission tuning only
}

func newStatusSetInbox(t *testing.T, keys statusSetKeys, cfg statusSetConfig) http.Handler {
	t.Helper()
	events := &statusSetEvents{seen: map[string]bool{}, enqueueErr: cfg.enqueueErr}
	queue, err := NewQueue(QueueOptions{Events: events, Processor: statusSetProcessor{}})
	require.NoError(t, err)
	resolver := ap.KeyResolverFunc(func(_ context.Context, keyID string) (*rsa.PublicKey, string, error) {
		if cfg.resolveErr != nil {
			return nil, "", cfg.resolveErr
		}
		if keyID != statusSetKeyID {
			return nil, "", errors.NewNotFoundError("key", keyID)
		}
		return &keys.alice.PublicKey, statusSetActor, nil
	})
	opts := cfg.options
	opts.Verifier = ap.NewVerifier(resolver)
	opts.Events = events
	opts.Queue = queue
	// handleInbox never reads the service actor; the zero document is enough.
	opts.Service = &ap.ServiceActor{ID: "https://" + statusSetBridgeHost + "/actor", Hostname: statusSetBridgeHost}
	opts.Fetcher = statusSetFetcher{err: cfg.fetchErr}
	opts.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	inbox, err := NewInbox(opts)
	require.NoError(t, err)
	return inbox.InboxHandler()
}

func statusSetBody(t *testing.T, activity map[string]any) []byte {
	t.Helper()
	body, err := json.Marshal(activity)
	require.NoError(t, err)
	return body
}

// statusSetLike is a PieFed-shaped vote (shared/tasks/likes.py) from alice.
func statusSetLike(id, actor string) map[string]any {
	return map[string]any{
		"id":       id,
		"type":     "Like",
		"actor":    actor,
		"object":   "https://piefed.test/post/42",
		"audience": statusSetCommunity,
	}
}

// statusSetSelfDelete is PieFed's account deletion: Delete{actor == object},
// removeData true, sent to every instance (piefed app/user/routes.py:1221-1234).
func statusSetSelfDelete(suffix string) map[string]any {
	return map[string]any{
		"id":         "https://piefed.test/activities/delete/statusset-" + suffix,
		"type":       "Delete",
		"actor":      statusSetActor,
		"object":     statusSetActor,
		"to":         []string{ap.PublicAudience},
		"removeData": true,
	}
}

func statusSetRequest(body []byte) *http.Request {
	req := httptest.NewRequest(http.MethodPost, "https://"+statusSetBridgeHost+"/inbox", bytes.NewReader(body))
	req.Header.Set("Content-Type", ap.ContentTypeActivityJSON)
	return req
}

func statusSetSigned(t *testing.T, key *rsa.PrivateKey, body []byte) *http.Request {
	t.Helper()
	req := statusSetRequest(body)
	require.NoError(t, ap.NewSigner(statusSetKeyID, key).SignRequest(req, body))
	return req
}

// statusSetRFC9421 signs the request the RFC 9421 way only: Signature-Input
// plus a structured-field Signature (sig1=:base64:) and Content-Digest, no
// draft-cavage Signature parameters. The signature bytes are a real RSA
// PKCS#1 v1.5 signature over an RFC 9421 signature base, so the request is
// well formed; the verifier speaks only draft-cavage and must fail closed.
func statusSetRFC9421(t *testing.T, key *rsa.PrivateKey, body []byte) *http.Request {
	t.Helper()
	req := statusSetRequest(body)
	digest := sha256.Sum256(body)
	contentDigest := "sha-256=:" + base64.StdEncoding.EncodeToString(digest[:]) + ":"
	date := time.Now().UTC().Format(http.TimeFormat)
	created := time.Now().Unix()
	params := fmt.Sprintf(`("@method" "@target-uri" "@authority" "content-digest" "date");created=%d;keyid="%s";alg="rsa-v1_5-sha256"`,
		created, statusSetKeyID)
	base := fmt.Sprintf("\"@method\": POST\n\"@target-uri\": https://%s/inbox\n\"@authority\": %s\n\"content-digest\": %s\n\"date\": %s\n\"@signature-params\": %s",
		statusSetBridgeHost, statusSetBridgeHost, contentDigest, date, params)
	hashed := sha256.Sum256([]byte(base))
	signature, err := rsa.SignPKCS1v15(rand.Reader, key, crypto.SHA256, hashed[:])
	require.NoError(t, err)
	req.Header.Set("Date", date)
	req.Header.Set("Content-Digest", contentDigest)
	req.Header.Set("Signature-Input", "sig1="+params)
	req.Header.Set("Signature", "sig1=:"+base64.StdEncoding.EncodeToString(signature)+":")
	return req
}

func TestInboxStatusSet(t *testing.T) {
	alice, err := ap.GenerateRSAKey()
	require.NoError(t, err)
	other, err := ap.GenerateRSAKey()
	require.NoError(t, err)
	keys := statusSetKeys{alice: alice, other: other}

	likeBody := func(t *testing.T, suffix string) []byte {
		return statusSetBody(t, statusSetLike("https://piefed.test/activities/like/statusset-"+suffix, statusSetActor))
	}
	// Admission limiters that allow exactly one request and refill too slowly
	// to grant a second within the test.
	const starvedRate = 1e-9

	type row struct {
		name string
		cfg  statusSetConfig
		// requests are delivered in order to one inbox; the last one's status
		// is the row's outcome and every earlier one must answer before, so a
		// limiter row proves the limiter, not some other refusal, answered.
		// Every response is checked against 410/418.
		requests func(t *testing.T) []*http.Request
		before   int
		want     int
	}
	const prefix = "piefed/protocol/inbox_never_410_418/"
	rows := []row{
		{
			name: prefix + "ip_rate_limited",
			cfg:  statusSetConfig{options: InboxOptions{IPRatePerSecond: starvedRate, IPRateBurst: 1}},
			requests: func(t *testing.T) []*http.Request {
				return []*http.Request{
					statusSetSigned(t, alice, likeBody(t, "ip-1")),
					statusSetSigned(t, alice, likeBody(t, "ip-2")),
				}
			},
			before: http.StatusAccepted,
			want:   http.StatusServiceUnavailable,
		},
		{
			name: prefix + "body_too_large",
			requests: func(t *testing.T) []*http.Request {
				return []*http.Request{statusSetRequest(bytes.Repeat([]byte("a"), maxInboxBodyBytes+1))}
			},
			want: http.StatusRequestEntityTooLarge,
		},
		{
			name: prefix + "tombstone_confirmation_unavailable",
			cfg: statusSetConfig{
				resolveErr: errors.NewTombstonedError("actor", statusSetActor),
				fetchErr:   fmt.Errorf("dial tcp: connection refused"),
			},
			requests: func(t *testing.T) []*http.Request {
				return []*http.Request{statusSetSigned(t, alice, statusSetBody(t, statusSetSelfDelete("self")))}
			},
			want: http.StatusServiceUnavailable,
		},
		{
			name: prefix + "tombstone_confirmation_rate_limited",
			cfg: statusSetConfig{
				resolveErr: errors.NewTombstonedError("actor", statusSetActor),
				fetchErr:   errors.NewTombstonedError("actor", statusSetActor),
				options:    InboxOptions{TombstoneConfirmRatePerSecond: starvedRate, TombstoneConfirmBurst: 1},
			},
			requests: func(t *testing.T) []*http.Request {
				return []*http.Request{
					statusSetSigned(t, alice, statusSetBody(t, statusSetSelfDelete("confirm-1"))),
					statusSetSigned(t, alice, statusSetBody(t, statusSetSelfDelete("confirm-2"))),
				}
			},
			before: http.StatusAccepted,
			want:   http.StatusServiceUnavailable,
		},
		{
			name: prefix + "tombstoned_self_delete_accepted",
			cfg: statusSetConfig{
				resolveErr: errors.NewTombstonedError("actor", statusSetActor),
				fetchErr:   errors.NewTombstonedError("actor", statusSetActor),
			},
			requests: func(t *testing.T) []*http.Request {
				return []*http.Request{statusSetSigned(t, alice, statusSetBody(t, statusSetSelfDelete("self")))}
			},
			want: http.StatusAccepted,
		},
		{
			name: prefix + "tombstoned_self_delete_origin_alive",
			cfg:  statusSetConfig{resolveErr: errors.NewTombstonedError("actor", statusSetActor)},
			requests: func(t *testing.T) []*http.Request {
				return []*http.Request{statusSetSigned(t, alice, statusSetBody(t, statusSetSelfDelete("self")))}
			},
			want: http.StatusUnauthorized,
		},
		{
			name: prefix + "unsigned",
			requests: func(t *testing.T) []*http.Request {
				return []*http.Request{statusSetRequest(likeBody(t, "unsigned"))}
			},
			want: http.StatusUnauthorized,
		},
		{
			name: prefix + "signature_does_not_verify",
			requests: func(t *testing.T) []*http.Request {
				return []*http.Request{statusSetSigned(t, other, likeBody(t, "wrong-key"))}
			},
			want: http.StatusUnauthorized,
		},
		{
			name: prefix + "signer_gone",
			cfg:  statusSetConfig{resolveErr: errors.NewTombstonedError("actor", statusSetActor)},
			requests: func(t *testing.T) []*http.Request {
				return []*http.Request{statusSetSigned(t, alice, likeBody(t, "gone"))}
			},
			want: http.StatusUnauthorized,
		},
		{
			name: prefix + "key_unavailable",
			cfg:  statusSetConfig{resolveErr: fmt.Errorf("fetch actor: connection reset")},
			requests: func(t *testing.T) []*http.Request {
				return []*http.Request{statusSetSigned(t, alice, likeBody(t, "key-unavailable"))}
			},
			want: http.StatusServiceUnavailable,
		},
		{
			name: prefix + "signer_rate_limited",
			cfg:  statusSetConfig{options: InboxOptions{SignerRatePerSecond: starvedRate, SignerRateBurst: 1}},
			requests: func(t *testing.T) []*http.Request {
				return []*http.Request{
					statusSetSigned(t, alice, likeBody(t, "signer-1")),
					statusSetSigned(t, alice, likeBody(t, "signer-2")),
				}
			},
			before: http.StatusAccepted,
			want:   http.StatusServiceUnavailable,
		},
		{
			name: prefix + "not_an_activity",
			requests: func(t *testing.T) []*http.Request {
				return []*http.Request{statusSetSigned(t, alice, []byte("this is not json"))}
			},
			want: http.StatusBadRequest,
		},
		{
			name: prefix + "missing_id",
			requests: func(t *testing.T) []*http.Request {
				return []*http.Request{statusSetSigned(t, alice, statusSetBody(t, statusSetLike("", statusSetActor)))}
			},
			want: http.StatusBadRequest,
		},
		{
			name: prefix + "actor_signer_mismatch",
			requests: func(t *testing.T) []*http.Request {
				body := statusSetBody(t, statusSetLike("https://piefed.test/activities/like/statusset-mismatch",
					"https://other.test/u/eve"))
				return []*http.Request{statusSetSigned(t, alice, body)}
			},
			want: http.StatusForbidden,
		},
		{
			name: prefix + "record_failure",
			cfg:  statusSetConfig{enqueueErr: fmt.Errorf("database is down")},
			requests: func(t *testing.T) []*http.Request {
				return []*http.Request{statusSetSigned(t, alice, likeBody(t, "record-failure"))}
			},
			want: http.StatusInternalServerError,
		},
		{
			name: prefix + "duplicate",
			requests: func(t *testing.T) []*http.Request {
				body := likeBody(t, "duplicate")
				return []*http.Request{statusSetSigned(t, alice, body), statusSetSigned(t, alice, body)}
			},
			before: http.StatusAccepted,
			want:   http.StatusOK,
		},
		{
			name: prefix + "new",
			requests: func(t *testing.T) []*http.Request {
				return []*http.Request{statusSetSigned(t, alice, likeBody(t, "new"))}
			},
			want: http.StatusAccepted,
		},
		{
			// PieFed v1.8.8 signs draft-cavage only (signature.py:443-483); this
			// row pins that an RFC 9421-only request is refused, not accepted
			// or deferred.
			name: "ap/httpsig_rfc9421_fails_closed",
			requests: func(t *testing.T) []*http.Request {
				return []*http.Request{statusSetRFC9421(t, alice, likeBody(t, "rfc9421"))}
			},
			want: http.StatusUnauthorized,
		},
	}

	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			handler := newStatusSetInbox(t, keys, r.cfg)
			requests := r.requests(t)
			require.NotEmpty(t, requests)
			var last *httptest.ResponseRecorder
			for i, req := range requests {
				rec := httptest.NewRecorder()
				handler.ServeHTTP(rec, req)
				assert.NotEqual(t, http.StatusGone, rec.Code, "request %d: 410 makes PieFed drop this domain forever", i)
				assert.NotEqual(t, http.StatusTeapot, rec.Code, "request %d: 418 makes PieFed drop this domain forever", i)
				if i < len(requests)-1 {
					assert.Equal(t, r.before, rec.Code, "request %d body=%s", i, rec.Body.String())
				}
				last = rec
			}
			assert.Equal(t, r.want, last.Code, "body=%s", last.Body.String())
		})
	}
}
