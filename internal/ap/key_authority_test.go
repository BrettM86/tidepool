package ap

import (
	"context"
	"encoding/json"
	stderrors "errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/errors"
)

// keyCached reports whether c holds a cached key for keyID.
func keyCached(c *Client, keyID string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	_, ok := c.keyCache[keyID]
	return ok
}

// serveActor writes a Person document with the given id and publicKey fields.
func serveActor(w http.ResponseWriter, actorID string, publicKey map[string]string) {
	_ = json.NewEncoder(w).Encode(map[string]any{
		"type": "Person", "id": actorID, "preferredUsername": "x",
		"publicKey": publicKey,
	})
}

// TestResolveKey_RejectsCrossAuthorityRedirect: the keyId's host redirects the
// actor fetch to another host, which serves a fully self-consistent actor
// document claiming the original host's id and publishing its own key. The
// only thing wrong is the cross-authority redirect, and it must fail key
// resolution and signature verification without caching anything.
func TestResolveKey_RejectsCrossAuthorityRedirect(t *testing.T) {
	attackerKey, err := GenerateRSAKey()
	require.NoError(t, err)
	attackerPEM, err := EncodePublicKeyPEM(&attackerKey.PublicKey)
	require.NoError(t, err)

	originMux := http.NewServeMux()
	origin := httptest.NewServer(originMux)
	defer origin.Close()
	attackerMux := http.NewServeMux()
	attacker := httptest.NewServer(attackerMux)
	defer attacker.Close()

	actorID := origin.URL + "/u/x"
	keyID := actorID + "#main-key"
	originMux.HandleFunc("/u/x", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, attacker.URL+"/u/x", http.StatusFound)
	})
	var attackerHits atomic.Int32
	attackerMux.HandleFunc("/u/x", func(w http.ResponseWriter, _ *http.Request) {
		attackerHits.Add(1)
		serveActor(w, actorID, map[string]string{
			"id": keyID, "owner": actorID, "publicKeyPem": string(attackerPEM),
		})
	})

	client := newTestClient(t, ClientOptions{})
	_, _, err = client.ResolveKey(context.Background(), keyID)
	require.Error(t, err, "a key reached through a cross-authority redirect must not resolve")
	var validation errors.ValidationError
	require.True(t, stderrors.As(err, &validation), "want an errors.ValidationError, got %T: %v", err, err)
	assert.Equal(t, "redirect", validation.Field)
	assert.False(t, keyCached(client, keyID), "a failed resolution must not be cached")

	request := httptest.NewRequest(http.MethodPost, origin.URL+"/inbox", nil)
	require.NoError(t, NewSigner(keyID, attackerKey).SignRequest(request, nil))
	_, err = NewVerifier(client).Verify(context.Background(), request, nil)
	require.Error(t, err, "a request signed with the redirect target's key must not verify")
	assert.False(t, keyCached(client, keyID), "a failed verification must not cache the key")
	assert.Equal(t, int32(0), attackerHits.Load(), "the cross-authority redirect target must never be requested")
}

// TestResolveKey_FollowsSameAuthorityRedirect: a redirect that stays on the
// keyId's authority (a path move) still resolves.
func TestResolveKey_FollowsSameAuthorityRedirect(t *testing.T) {
	key := testRSAKey(t)
	publicPEM, err := EncodePublicKeyPEM(&key.PublicKey)
	require.NoError(t, err)

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	defer server.Close()
	keyID := server.URL + "/u/x#main-key"
	movedActorID := server.URL + "/users/x"
	mux.HandleFunc("/u/x", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/users/x", http.StatusFound)
	})
	mux.HandleFunc("/users/x", func(w http.ResponseWriter, _ *http.Request) {
		serveActor(w, movedActorID, map[string]string{
			"id": keyID, "owner": movedActorID, "publicKeyPem": string(publicPEM),
		})
	})

	client := newTestClient(t, ClientOptions{})
	resolved, ownerID, err := client.ResolveKey(context.Background(), keyID)
	require.NoError(t, err)
	assert.True(t, key.PublicKey.Equal(resolved))
	assert.Equal(t, movedActorID, ownerID)
	assert.True(t, keyCached(client, keyID), "a successful resolution is cached")
}

// TestResolveKey_RequiresKeyOwnership: publicKey.id must be present and equal
// the requested keyId, and publicKey.owner must be present and equal the
// actor id. A missing field is a SignatureError, the same as a mismatch, and
// nothing is cached.
func TestResolveKey_RequiresKeyOwnership(t *testing.T) {
	key := testRSAKey(t)
	publicPEM, err := EncodePublicKeyPEM(&key.PublicKey)
	require.NoError(t, err)

	tests := []struct {
		name      string
		publicKey func(actorID, keyID, otherActorID string) map[string]string
	}{
		{
			name: "missing publicKey.id",
			publicKey: func(actorID, _, _ string) map[string]string {
				return map[string]string{"owner": actorID, "publicKeyPem": string(publicPEM)}
			},
		},
		{
			name: "missing publicKey.owner",
			publicKey: func(_, keyID, _ string) map[string]string {
				return map[string]string{"id": keyID, "publicKeyPem": string(publicPEM)}
			},
		},
		{
			name: "mismatched publicKey.id",
			publicKey: func(actorID, _, _ string) map[string]string {
				return map[string]string{"id": actorID + "#other-key", "owner": actorID, "publicKeyPem": string(publicPEM)}
			},
		},
		{
			name: "mismatched publicKey.owner",
			publicKey: func(_, keyID, otherActorID string) map[string]string {
				return map[string]string{"id": keyID, "owner": otherActorID, "publicKeyPem": string(publicPEM)}
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mux := http.NewServeMux()
			server := httptest.NewServer(mux)
			defer server.Close()
			actorID := server.URL + "/u/x"
			keyID := actorID + "#main-key"
			mux.HandleFunc("/u/x", func(w http.ResponseWriter, _ *http.Request) {
				serveActor(w, actorID, tt.publicKey(actorID, keyID, server.URL+"/u/eve"))
			})

			client := newTestClient(t, ClientOptions{})
			_, _, err := client.ResolveKey(context.Background(), keyID)
			require.Error(t, err)
			var signatureError SignatureError
			assert.True(t, stderrors.As(err, &signatureError), "want a SignatureError, got %T: %v", err, err)
			assert.False(t, keyCached(client, keyID), "a rejected resolution must not be cached")
		})
	}
}

// TestResolveKey_AcceptsPathStyleKeyID: a standalone path-style keyId
// (/users/x/main-key) is fetched as-is and resolves to the actor that owns it;
// the actor id need not equal the fetch URL, only share its authority.
func TestResolveKey_AcceptsPathStyleKeyID(t *testing.T) {
	key := testRSAKey(t)
	publicPEM, err := EncodePublicKeyPEM(&key.PublicKey)
	require.NoError(t, err)

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	defer server.Close()
	actorID := server.URL + "/users/x"
	keyID := actorID + "/main-key"
	require.Equal(t, keyID, ActorIDFromKeyID(keyID), "a path-style keyId is fetched at its own URL")
	mux.HandleFunc("/users/x/main-key", func(w http.ResponseWriter, _ *http.Request) {
		serveActor(w, actorID, map[string]string{
			"id": keyID, "owner": actorID, "publicKeyPem": string(publicPEM),
		})
	})

	client := newTestClient(t, ClientOptions{})
	resolved, ownerID, err := client.ResolveKey(context.Background(), keyID)
	require.NoError(t, err)
	assert.True(t, key.PublicKey.Equal(resolved))
	assert.Equal(t, actorID, ownerID)
}
