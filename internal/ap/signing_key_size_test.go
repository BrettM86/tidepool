package ap

import (
	"context"
	"crypto/rsa"
	"crypto/x509"
	"encoding/pem"
	"math/big"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
)

type rotatingSizeResolver struct {
	KeyResolverFunc
	refreshed bool
}

// ResolveKeyFresh simulates a peer rotating to a key just over the limit.
func (r *rotatingSizeResolver) ResolveKeyFresh(context.Context, string) (*rsa.PublicKey, string, error) {
	r.refreshed = true
	return sizedPublicKey(4097), "https://example.org/actor", nil
}

// Only the encoded modulus length matters here; no private key is needed.
func sizedPublicKey(bits int) *rsa.PublicKey {
	return &rsa.PublicKey{N: new(big.Int).SetBit(big.NewInt(1), bits-1, 1), E: 65537}
}

// TestResolveKeySigningSize checks cache admission for both PEM formats.
func TestResolveKeySigningSize(t *testing.T) {
	for _, tc := range []struct {
		name  string
		bits  int
		pkcs1 bool
	}{
		{"SPKI at limit", 4096, false}, {"SPKI over limit", 4097, false},
		{"PKCS1 at limit", 4096, true}, {"PKCS1 over limit", 4097, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			key := sizedPublicKey(tc.bits)
			encoded, err := EncodePublicKeyPEM(key)
			require.NoError(t, err)
			if tc.pkcs1 {
				encoded = pem.EncodeToMemory(&pem.Block{Type: "RSA PUBLIC KEY", Bytes: x509.MarshalPKCS1PublicKey(key)})
			}
			mux := http.NewServeMux()
			server := httptest.NewServer(mux)
			defer server.Close()
			actor := server.URL + "/u/x"
			id := actor + "#main-key"
			mux.HandleFunc("/u/x", func(w http.ResponseWriter, _ *http.Request) {
				serveActor(w, actor, map[string]string{"id": id, "owner": actor, "publicKeyPem": string(encoded)})
			})
			client := newTestClient(t, ClientOptions{})
			got, _, err := client.ResolveKey(t.Context(), id)
			if tc.bits == 4096 {
				require.NoError(t, err)
				require.Equal(t, key, got)
				require.True(t, keyCached(client, id))
				return
			}
			require.ErrorAs(t, err, &SignatureError{})
			require.False(t, keyCached(client, id))
		})
	}
}

// TestVerifierOversizedRotation keeps the client's rejection reason on refresh.
func TestVerifierOversizedRotation(t *testing.T) {
	initial, err := EncodePublicKeyPEM(sizedPublicKey(4096))
	require.NoError(t, err)
	rotated, err := EncodePublicKeyPEM(sizedPublicKey(4097))
	require.NoError(t, err)
	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	defer server.Close()
	actor := server.URL + "/u/x"
	id := actor + "#main-key"
	var fetches atomic.Int32
	mux.HandleFunc("/u/x", func(w http.ResponseWriter, _ *http.Request) {
		key := rotated
		if fetches.Add(1) == 1 {
			key = initial
		}
		serveActor(w, actor, map[string]string{"id": id, "owner": actor, "publicKeyPem": string(key)})
	})
	client := newTestClient(t, ClientOptions{})
	_, _, err = client.ResolveKey(t.Context(), id)
	require.NoError(t, err)
	req := httptest.NewRequest(http.MethodPost, server.URL+"/inbox", nil)
	require.NoError(t, NewSigner(id, testRSAKey(t)).SignRequest(req, nil))
	_, err = NewVerifier(client).Verify(t.Context(), req, nil)
	require.ErrorAs(t, err, &SignatureError{})
	require.ErrorContains(t, err, "4096")
	require.Equal(t, int32(2), fetches.Load())
	require.False(t, keyCached(client, id))
}

// TestVerifierRejectsMissingModulus covers incomplete keys from custom resolvers.
func TestVerifierRejectsMissingModulus(t *testing.T) {
	req := httptest.NewRequest(http.MethodPost, "https://example.org/inbox", nil)
	require.NoError(t, NewSigner("https://example.org/actor#main-key", testRSAKey(t)).SignRequest(req, nil))
	for _, key := range []*rsa.PublicKey{{}, nil} {
		resolver := KeyResolverFunc(func(context.Context, string) (*rsa.PublicKey, string, error) {
			return key, "https://example.org/actor", nil
		})
		_, err := NewVerifier(resolver).Verify(t.Context(), req, nil)
		require.ErrorAs(t, err, &SignatureError{})
	}
}

// TestVerifierRejectsOversizedSigningKey covers resolvers that bypass Client.
func TestVerifierRejectsOversizedSigningKey(t *testing.T) {
	req := httptest.NewRequest(http.MethodPost, "https://example.org/inbox", nil)
	require.NoError(t, NewSigner("https://example.org/actor#main-key", testRSAKey(t)).SignRequest(req, nil))
	for _, bits := range []int{4097, 4096} {
		resolver := &rotatingSizeResolver{KeyResolverFunc: func(context.Context, string) (*rsa.PublicKey, string, error) {
			return sizedPublicKey(bits), "https://example.org/actor", nil
		}}
		_, err := NewVerifier(resolver).Verify(t.Context(), req, nil)
		require.ErrorAs(t, err, &SignatureError{})
		require.ErrorContains(t, err, "4096")
		require.Equal(t, bits == 4096, resolver.refreshed, "only an allowed cached key can trigger rotation")
	}
}
