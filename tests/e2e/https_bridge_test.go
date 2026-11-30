//go:build e2e

package e2e

import (
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

// TestHTTPSBridge_TLSFrontChainsToHandleTLSRootAndIDsAreHTTPS proves the
// https compose profile end to end without a peer: tidepool-tls serves the
// bridge's names with leaf certificates that chain to handle-tls's root (the
// one root every consumer trusts, /handle-tls-ca/root.crt), and the bridge
// advertises https ids. A tidepool-tls minting its own CA, or a bridge still
// on BRIDGE_SCHEME=http, fails here instead of as an opaque x509 or keyId
// error on the first https peer.
func TestHTTPSBridge_TLSFrontChainsToHandleTLSRootAndIDsAreHTTPS(t *testing.T) {
	if !peerRunsScenario(t) {
		return
	}
	if !bridgeSchemeRunsScenario(t) {
		return
	}
	h := newStackHarness(t)

	roots, err := loadHandleTLSRootCAs()
	if err != nil {
		t.Fatalf("handle-tls root CA: %v", err)
	}
	// The bridge's AP host and its native user-origin host, the two names
	// its ids use. Caddy keeps one certificate file per name.
	for _, name := range []string{bridgeHostname(), "coves-users"} {
		leaf, intermediates := readTidepoolTLSChain(t, name)
		if _, err := leaf.Verify(x509.VerifyOptions{Roots: roots, Intermediates: intermediates, DNSName: name}); err != nil {
			t.Fatalf("tidepool-tls leaf for %s does not chain to handle-tls root: %v; is handle-tls-pki mounted on tidepool-tls at /data/caddy/pki?", name, err)
		}
	}

	response, err := h.http.Get(tidepoolURL() + "/actor")
	if err != nil {
		t.Fatalf("GET bridge service actor: %v", err)
	}
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("read bridge service actor: %v", err)
	}
	if response.StatusCode != http.StatusOK {
		t.Fatalf("GET bridge service actor: status %d: %s", response.StatusCode, body)
	}
	var actor struct {
		ID        string `json:"id"`
		PublicKey struct {
			ID string `json:"id"`
		} `json:"publicKey"`
	}
	if err := json.Unmarshal(body, &actor); err != nil {
		t.Fatalf("decode bridge service actor: %v: %s", err, body)
	}
	wantID := "https://" + bridgeHostname() + "/actor"
	if actor.ID != wantID {
		t.Fatalf("bridge service actor id = %q, want %q; does tidepool's BRIDGE_SCHEME follow BRIDGE_E2E_SCHEME?", actor.ID, wantID)
	}
	if !strings.HasPrefix(actor.PublicKey.ID, wantID+"#") {
		t.Fatalf("bridge service actor publicKey.id = %q, want prefix %q", actor.PublicKey.ID, wantID+"#")
	}
}

// readTidepoolTLSChain reads the certificate chain tidepool-tls's Caddy
// issued for name from its local CA (leaf first, then the intermediate) and
// returns the leaf and a pool of the rest. Caddy issues `tls internal`
// certificates at startup, so a missing file is polled for briefly.
func readTidepoolTLSChain(t *testing.T, name string) (*x509.Certificate, *x509.CertPool) {
	t.Helper()
	path := "/data/caddy/certificates/local/" + name + "/" + name + ".crt"
	deadline := time.Now().Add(30 * time.Second)
	var chain string
	for {
		output, code := peerExec(t, "tidepool-tls", "cat", path)
		if code == 0 {
			chain = output
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("read %s in tidepool-tls: exit %d\n%s", path, code, output)
		}
		time.Sleep(time.Second)
	}

	var certificates []*x509.Certificate
	rest := []byte(chain)
	for {
		var block *pem.Block
		block, rest = pem.Decode(rest)
		if block == nil {
			break
		}
		if block.Type != "CERTIFICATE" {
			continue
		}
		certificate, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			t.Fatalf("parse certificate in tidepool-tls %s: %v", path, err)
		}
		certificates = append(certificates, certificate)
	}
	if len(certificates) == 0 {
		t.Fatalf("tidepool-tls %s holds no PEM certificate:\n%s", path, chain)
	}
	intermediates := x509.NewCertPool()
	for _, certificate := range certificates[1:] {
		intermediates.AddCert(certificate)
	}
	return certificates[0], intermediates
}
