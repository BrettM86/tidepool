package ap

import (
	"bytes"
	"context"
	"crypto/rsa"
	"encoding/json"
	"fmt"
	"net/http"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/errors"
)

// lemmy10CapturedPost is one inbound POST the e2e lemmy10 lane's inbox-capture
// proxy recorded byte for byte (MANIFEST.md, capture_inbound_*.jsonl): what
// Lemmy 1.0.0-beta.3 sent Tidepool's shared inbox, and Tidepool's status.
type lemmy10CapturedPost struct {
	Method  string              `json:"method"`
	Path    string              `json:"path"`
	Host    string              `json:"host"`
	Headers map[string][]string `json:"headers"`
	Body    []byte              `json:"body"` // base64 in the capture
	Status  int                 `json:"status"`
}

func loadLemmy10CapturedPost(t *testing.T, name string) lemmy10CapturedPost {
	t.Helper()
	var captured lemmy10CapturedPost
	require.NoError(t, json.Unmarshal(bytes.TrimSpace(loadFixture(t, filepath.Join(lemmy10FixtureDir, name))), &captured))
	require.NotEmpty(t, captured.Body, "capture %s carries a body", name)
	return captured
}

// request rebuilds the captured POST exactly: method, path, Host, every
// header value, and the given body bytes.
func (c lemmy10CapturedPost) request(t *testing.T, body []byte) *http.Request {
	t.Helper()
	req, err := http.NewRequest(c.Method, "http://"+c.Host+c.Path, bytes.NewReader(body))
	require.NoError(t, err)
	req.Host = c.Host
	for name, values := range c.Headers {
		req.Header[name] = append([]string(nil), values...)
	}
	return req
}

// lemmy10CapturedSignerResolver serves the key published in the captured
// signing Group's actor document (capture_actor_group_signer.json), and only
// for that document's own key id.
func lemmy10CapturedSignerResolver(t *testing.T) KeyResolver {
	t.Helper()
	signer := parseLemmy10Fixture(t, "capture_actor_group_signer.json")
	require.NotNil(t, signer.PublicKey)
	key, err := ParsePublicKeyPEM([]byte(signer.PublicKey.PublicKeyPem))
	require.NoError(t, err)
	return KeyResolverFunc(func(_ context.Context, keyID string) (*rsa.PublicKey, string, error) {
		if keyID != signer.PublicKey.ID {
			return nil, "", fmt.Errorf("no captured key for %q", keyID)
		}
		return key, signer.PublicKey.Owner, nil
	})
}

// TestLemmy10CapturedInboundPOSTsVerify (PRD peer interop B12): the POSTs
// Lemmy 1.0.0-beta.3 sent Tidepool's shared inbox on the e2e lemmy10 lane
// (activitypub_federation 0.7 signatures, hs2019, signed headers
// "(request-target) content-type date digest host") verify with the original
// signature and body, never re-signed, against the key in the signing Group's
// captured actor document, with the clock at the captured Date. Changing one
// body byte breaks the Digest, and changing the signed Host breaks the RSA
// signature, so a row cannot pass without checking both.
func TestLemmy10CapturedInboundPOSTsVerify(t *testing.T) {
	const signer = "http://lemmy10/c/fct_comm_2460e22"
	tests := []struct {
		name       string
		capture    string
		date       string
		tamperBody bool
		tamperHost bool
	}{
		{name: "Accept{Follow}", capture: "capture_inbound_accept_follow.jsonl", date: "Tue, 17 Nov 2026 05:22:16 GMT"},
		{name: "Announce{Create{Page}}", capture: "capture_inbound_announce_create_page.jsonl", date: "Tue, 17 Nov 2026 05:22:18 GMT"},
		{name: "Announce{Create{Page}} with one body byte changed", capture: "capture_inbound_announce_create_page.jsonl", date: "Tue, 17 Nov 2026 05:22:18 GMT", tamperBody: true},
		{name: "Announce{Create{Page}} with the signed Host changed", capture: "capture_inbound_announce_create_page.jsonl", date: "Tue, 17 Nov 2026 05:22:18 GMT", tamperHost: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			captured := loadLemmy10CapturedPost(t, tt.capture)
			require.Equal(t, http.StatusAccepted, captured.Status, "Tidepool answered the captured POST 202")
			require.Equal(t, []string{tt.date}, captured.Headers["Date"])

			body := append([]byte(nil), captured.Body...)
			if tt.tamperBody {
				i := bytes.Index(body, []byte(`"type":"Announce"`))
				require.GreaterOrEqual(t, i, 0)
				body[i+len(`"type":"`)] = 'a'
			}

			verifier := NewVerifier(lemmy10CapturedSignerResolver(t))
			capturedAt, err := time.Parse(time.RFC1123, tt.date)
			require.NoError(t, err)
			verifier.now = func() time.Time { return capturedAt }

			req := captured.request(t, body)
			if tt.tamperHost {
				require.NotEqual(t, "coves-users", req.Host)
				req.Host = "coves-users"
			}
			actorID, err := verifier.Verify(context.Background(), req, body)
			if tt.tamperHost {
				assert.ErrorIs(t, err, errors.ErrInvalidInput)
				assert.Equal(t, SignatureError{Reason: "signature does not verify"}, err)
				assert.Empty(t, actorID)
				return
			}
			if tt.tamperBody {
				assert.ErrorIs(t, err, errors.ErrInvalidInput)
				assert.Equal(t, SignatureError{Reason: "digest mismatch"}, err)
				assert.Empty(t, actorID)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, signer, actorID)
		})
	}
}
