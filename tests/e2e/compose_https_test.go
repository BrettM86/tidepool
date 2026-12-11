package e2e_test

// No build tag, like compose_oneshots_test.go: a static check of
// docker-compose.e2e.yml that needs no Docker.

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// TestComposeHTTPSBridge_TLSFrontAndTrustWiring pins the https profile's
// wiring that no running test on the default http stack reaches: the
// tidepool-tls front shares handle-tls's CA, the consumers of the bridge's
// https names trust handle-tls's root, and BRIDGE_E2E_SCHEME drives both the
// bridge's scheme and its user origin.
func TestComposeHTTPSBridge_TLSFrontAndTrustWiring(t *testing.T) {
	composePath := filepath.Join("..", "..", "docker-compose.e2e.yml")
	raw, err := os.ReadFile(composePath)
	if err != nil {
		t.Fatalf("read %s: %v", composePath, err)
	}
	var compose composeFile
	if err := yaml.Unmarshal(raw, &compose); err != nil {
		t.Fatalf("parse %s: %v", composePath, err)
	}
	service := func(t *testing.T, name string) composeService {
		t.Helper()
		found, ok := compose.Services[name]
		if !ok {
			t.Fatalf("%s has no service %q", composePath, name)
		}
		return found
	}
	const pkiMount = "handle-tls-pki:/data/caddy/pki"
	const caMount = "handle-tls-ca:/handle-tls-ca:ro"

	t.Run("tidepool-tls shares handle-tls's CA", func(t *testing.T) {
		front := service(t, "tidepool-tls")
		if !slices.Equal(front.Profiles, []string{"https", "piefed"}) {
			t.Errorf("tidepool-tls profiles = %v, want [https piefed] (the piefed lane needs the TLS front: PieFed resolves WebFinger over https only)", front.Profiles)
		}
		if front.NetworkMode != "service:tidepool" {
			t.Errorf("tidepool-tls network_mode = %q, want service:tidepool (it must listen on :443 in the bridge's namespace)", front.NetworkMode)
		}
		if !slices.Contains(front.Volumes, pkiMount) {
			t.Errorf("tidepool-tls volumes %v lack %q; without it Caddy mints its own CA and no consumer trusts its leaves", front.Volumes, pkiMount)
		}
		if handleTLS := service(t, "handle-tls"); !slices.Contains(handleTLS.Volumes, pkiMount) {
			t.Errorf("handle-tls volumes %v lack %q; tidepool-tls would not share its CA", handleTLS.Volumes, pkiMount)
		}
		if _, ok := compose.Volumes["handle-tls-pki"]; !ok {
			t.Errorf("%s declares no top-level volume handle-tls-pki", composePath)
		}
		dependency, ok := composeDependencies(t, "tidepool-tls", front.DependsOn)["handle-tls"]
		if !ok || dependency.Condition != "service_healthy" {
			t.Errorf("tidepool-tls depends_on handle-tls = %+v (present %v), want condition service_healthy so the CA exists before tidepool-tls starts", dependency, ok)
		}
	})

	t.Run("consumers trust handle-tls's root", func(t *testing.T) {
		consumers := []struct {
			name        string
			environment map[string]string
		}{
			{"relay", map[string]string{"SSL_CERT_FILE": "/handle-tls-ca/root.crt", "SSL_CERT_DIR": "/handle-tls-ca"}},
			{"coves-appview", map[string]string{"SSL_CERT_FILE": "/handle-tls-ca/root.crt", "SSL_CERT_DIR": "/handle-tls-ca"}},
			{"pds", map[string]string{"NODE_EXTRA_CA_CERTS": "/handle-tls-ca/root.crt"}},
			// Mbin's wrapper entrypoint installs /handle-tls-ca/root.crt into
			// the system store, so it needs only the mount.
			{"mbin", nil},
			{"mbin-messenger", nil},
		}
		for _, consumer := range consumers {
			found := service(t, consumer.name)
			for key, want := range consumer.environment {
				if got := found.Environment[key]; got != want {
					t.Errorf("%s environment %s = %q, want %q", consumer.name, key, got, want)
				}
			}
			if !slices.Contains(found.Volumes, caMount) {
				t.Errorf("%s volumes %v lack %q", consumer.name, found.Volumes, caMount)
			}
		}
	})

	t.Run("tidepool's scheme follows BRIDGE_E2E_SCHEME", func(t *testing.T) {
		bridge := service(t, "tidepool")
		if got, want := bridge.Environment["BRIDGE_SCHEME"], "${BRIDGE_E2E_SCHEME:-http}"; got != want {
			t.Errorf("tidepool BRIDGE_SCHEME = %q, want %q", got, want)
		}
		if got, want := bridge.Environment["AP_USER_ORIGIN"], "${BRIDGE_E2E_SCHEME:-http}://"; !strings.HasPrefix(got, want) {
			t.Errorf("tidepool AP_USER_ORIGIN = %q, want prefix %q", got, want)
		}
	})
}
