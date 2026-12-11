package e2e_test

// No build tag, like compose_oneshots_test.go: a static check of
// docker-compose.e2e.yml that needs no Docker.

import (
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// TestComposeCovesAppView_LongRunningServicesInDefaultStack checks that the
// Coves AppView and its Postgres are part of the default e2e stack, are
// long-running (healthchecked, so `up --wait` waits for them rather than
// treating them as one-shots), and that the AppView starts after the stack's
// PLC, Jetstream, PDS and its own database.
func TestComposeCovesAppView_LongRunningServicesInDefaultStack(t *testing.T) {
	composePath := filepath.Join("..", "..", "docker-compose.e2e.yml")
	raw, err := os.ReadFile(composePath)
	if err != nil {
		t.Fatalf("read %s: %v", composePath, err)
	}
	var compose composeFile
	if err := yaml.Unmarshal(raw, &compose); err != nil {
		t.Fatalf("parse %s: %v", composePath, err)
	}
	oneShots := oneShotServices(compose)

	services := []struct {
		name      string
		dependsOn []string
	}{
		{name: "coves-appview-postgres"},
		{name: "coves-appview", dependsOn: []string{"plc", "jetstream", "pds", "coves-appview-postgres"}},
	}
	for _, want := range services {
		t.Run(want.name, func(t *testing.T) {
			service, ok := compose.Services[want.name]
			if !ok {
				t.Fatalf("%s has no service %q", composePath, want.name)
			}
			if len(service.Profiles) > 0 {
				t.Errorf("service %q has profiles %v; it must be default-enabled (no profiles)", want.name, service.Profiles)
			}
			if service.Healthcheck.Kind == 0 {
				t.Errorf("service %q has no healthcheck", want.name)
			}
			if slices.Contains(oneShots, want.name) {
				t.Errorf("service %q is derived as a one-shot (%v); it must be long-running", want.name, oneShots)
			}
			dependencies := composeDependencies(t, want.name, service.DependsOn)
			var got []string
			for name := range dependencies {
				got = append(got, name)
			}
			sort.Strings(got)
			for _, dependency := range want.dependsOn {
				if _, ok := dependencies[dependency]; !ok {
					t.Errorf("service %q depends_on %v lacks %q", want.name, got, dependency)
				}
			}
		})
	}
}

// TestComposeCovesAppView_HandleWellKnownHostsCoverStackHandles checks that
// every handle suffix the e2e stack puts on an atproto identity has a
// HANDLE_WELL_KNOWN_HOSTS entry on coves-appview. Coves skips DNS only for the
// suffixes listed there; any other handle is looked up through DNS TXT and the
// public HTTPS well-known, and coves-appview shares the relay's namespace,
// whose upstream resolvers are the host's.
func TestComposeCovesAppView_HandleWellKnownHostsCoverStackHandles(t *testing.T) {
	// The bridge serves /.well-known/atproto-did keyed on Host for every name
	// under BRIDGE_HOSTNAME (tidepool); the reference PDS answers for its own
	// handles on localhost:3001 in the relay's namespace.
	want := map[string]string{
		// New-format bridged handles: HANDLE_ZONE_ROOT defaults to
		// "ap." + BRIDGE_HOSTNAME (internal/config/config.go), giving
		// {name}.lemmy.ap.tidepool.
		".ap.tidepool": "tidepool:80",
		// Old-format bridged handles {name}.lemmy.tidepool, which the rename
		// tests put on identity events (prepareOldFormatActor in
		// tests/e2e/helpers.go, asserted in tests/e2e/rename_test.go).
		".lemmy.tidepool": "tidepool:80",
		// Native PDS handles: PDS_SERVICE_HANDLE_DOMAINS is .pds.test
		// (native-alice.pds.test, created by pds-bootstrap).
		".pds.test": "localhost:3001",
		// Native-space PDS handles <label>.coves-users.test (the pylova
		// lane's 8-character persona): PDS_SERVICE_HANDLE_DOMAINS gains
		// .coves-users.test, and the reference PDS answers for them too.
		".coves-users.test": "localhost:3001",
		// Hosted community accounts c-<name>.coves-appview.test: Coves's
		// community.create provisions them under its instance domain, which
		// PDS_SERVICE_HANDLE_DOMAINS gains too.
		".coves-appview.test": "localhost:3001",
	}

	composePath := filepath.Join("..", "..", "docker-compose.e2e.yml")
	raw, err := os.ReadFile(composePath)
	if err != nil {
		t.Fatalf("read %s: %v", composePath, err)
	}
	var compose composeFile
	if err := yaml.Unmarshal(raw, &compose); err != nil {
		t.Fatalf("parse %s: %v", composePath, err)
	}
	service, ok := compose.Services["coves-appview"]
	if !ok {
		t.Fatalf("%s has no service %q", composePath, "coves-appview")
	}
	value, ok := service.Environment["HANDLE_WELL_KNOWN_HOSTS"]
	if !ok {
		t.Fatalf("coves-appview sets no HANDLE_WELL_KNOWN_HOSTS")
	}

	got := make(map[string]string)
	for _, entry := range strings.Split(value, ",") {
		suffix, host, found := strings.Cut(strings.TrimSpace(entry), "=")
		if !found {
			t.Fatalf("HANDLE_WELL_KNOWN_HOSTS entry %q is not <suffix>=<host:port>", entry)
		}
		got[suffix] = host
	}
	for suffix, host := range want {
		if got[suffix] != host {
			t.Errorf("HANDLE_WELL_KNOWN_HOSTS %q maps %q to %q, want %q", value, suffix, got[suffix], host)
		}
	}
	for suffix, host := range got {
		if _, ok := want[suffix]; !ok {
			t.Errorf("HANDLE_WELL_KNOWN_HOSTS %q has unexpected entry %q=%q", value, suffix, host)
		}
	}
}

// TestComposeCovesAppView_ModerationAdminFromBootstrappedAccount checks how
// the instance admin's DID reaches the AppView. The reference PDS mints a
// fresh did:plc for the admin account on every stack, so the DID cannot be
// written into the compose file: pds-bootstrap creates the account and writes
// its DID to /coves-admin/admin.did on the shared coves-admin volume, and
// coves-appview, started only once pds-bootstrap has exited successfully,
// reads that file into MODERATION_ADMINS before it execs the server.
func TestComposeCovesAppView_ModerationAdminFromBootstrappedAccount(t *testing.T) {
	composePath := filepath.Join("..", "..", "docker-compose.e2e.yml")
	raw, err := os.ReadFile(composePath)
	if err != nil {
		t.Fatalf("read %s: %v", composePath, err)
	}
	var compose composeFile
	if err := yaml.Unmarshal(raw, &compose); err != nil {
		t.Fatalf("parse %s: %v", composePath, err)
	}
	bootstrap, ok := compose.Services["pds-bootstrap"]
	if !ok {
		t.Fatalf("%s has no service %q", composePath, "pds-bootstrap")
	}
	appView, ok := compose.Services["coves-appview"]
	if !ok {
		t.Fatalf("%s has no service %q", composePath, "coves-appview")
	}

	dependency, ok := composeDependencies(t, "coves-appview", appView.DependsOn)["pds-bootstrap"]
	if !ok {
		t.Errorf("coves-appview does not depend on pds-bootstrap")
	} else if dependency.Condition != "service_completed_successfully" {
		t.Errorf("coves-appview depends on pds-bootstrap with condition %q, want %q",
			dependency.Condition, "service_completed_successfully")
	}

	if _, ok := compose.Volumes["coves-admin"]; !ok {
		t.Errorf("%s declares no top-level volume %q", composePath, "coves-admin")
	}
	if !slices.Contains(bootstrap.Volumes, "coves-admin:/coves-admin") {
		t.Errorf("pds-bootstrap volumes %q lack the writable mount %q", bootstrap.Volumes, "coves-admin:/coves-admin")
	}
	if !slices.Contains(appView.Volumes, "coves-admin:/coves-admin:ro") {
		t.Errorf("coves-appview volumes %q lack the read-only mount %q", appView.Volumes, "coves-admin:/coves-admin:ro")
	}

	bootstrapScript := composeCommandText(t, "pds-bootstrap", bootstrap.Command)
	if !strings.Contains(bootstrapScript, "/coves-admin/admin.did") {
		t.Errorf("pds-bootstrap's command never writes /coves-admin/admin.did:\n%s", bootstrapScript)
	}

	if got := composeCommandText(t, "coves-appview", appView.Entrypoint); got != "/bin/sh\n-ec" {
		t.Errorf("coves-appview entrypoint = %q, want [\"/bin/sh\", \"-ec\"]", got)
	}
	appViewScript := composeCommandText(t, "coves-appview", appView.Command)
	for _, want := range []string{
		`admin_did="$(cat /coves-admin/admin.did)"`,
		`[ -n "$admin_did" ] ||`,
		"unreadable or blank",
		`export MODERATION_ADMINS="$admin_did"`,
		"exec /app/coves-server",
	} {
		if !strings.Contains(appViewScript, want) {
			t.Errorf("coves-appview's command lacks %q:\n%s", want, appViewScript)
		}
	}
	if value, set := appView.Environment["MODERATION_ADMINS"]; set {
		t.Errorf("coves-appview's environment sets MODERATION_ADMINS to %q; it must come only from admin.did", value)
	}
}

// composeCommandText returns an entrypoint or command as the container
// receives it: list items joined by newlines, after Compose's interpolation
// has turned each `$$` into `$`. A `$` that starts neither `$$` nor `${` is
// one Compose itself would reject or expand, so it fails the test.
func composeCommandText(t *testing.T, serviceName string, node yaml.Node) string {
	t.Helper()
	var parts []string
	switch node.Kind {
	case 0:
		return ""
	case yaml.ScalarNode:
		parts = []string{node.Value}
	case yaml.SequenceNode:
		if err := node.Decode(&parts); err != nil {
			t.Fatalf("service %q: decode list at line %d: %v", serviceName, node.Line, err)
		}
	default:
		t.Fatalf("service %q: entrypoint/command at line %d is neither a string nor a list", serviceName, node.Line)
	}
	text := strings.Join(parts, "\n")
	var out strings.Builder
	for i := 0; i < len(text); i++ {
		if text[i] != '$' {
			out.WriteByte(text[i])
			continue
		}
		if i+1 < len(text) && text[i+1] == '$' {
			out.WriteByte('$')
			i++
			continue
		}
		if i+1 < len(text) && text[i+1] == '{' {
			out.WriteByte('$')
			continue
		}
		t.Fatalf("service %q: entrypoint/command has a bare $ that Compose interpolates (write $$ for the shell):\n%s", serviceName, text)
	}
	return out.String()
}

// TestComposeCovesAppView_ServerAccountUnderInstanceDID checks the server
// account wiring. coves-server-account creates the account on the reference
// PDS under the AppView's INSTANCE_DID and writes its did:web document to the
// server-did-document volume, which handle-tls serves; coves-appview starts
// after it and logs in with the same handle and password, unless no document
// was written (a Coves without cmd/provision-server-account).
func TestComposeCovesAppView_ServerAccountUnderInstanceDID(t *testing.T) {
	compose := loadE2ECompose(t)
	service := func(name string) composeService {
		t.Helper()
		s, ok := compose.Services[name]
		if !ok {
			t.Fatalf("docker-compose.e2e.yml has no service %q", name)
		}
		return s
	}
	provisioner := service("coves-server-account")
	appView := service("coves-appview")
	pds := service("pds")
	handleTLS := service("handle-tls")

	if got, want := provisioner.Environment["SERVER_DID"], appView.Environment["INSTANCE_DID"]; got == "" || got != want {
		t.Errorf("coves-server-account SERVER_DID = %q, coves-appview INSTANCE_DID = %q; want the same non-empty DID", got, want)
	}
	for _, name := range []string{"SERVER_HANDLE", "SERVER_REPO_PASSWORD", "LABEL_SIGNING_KEY", "APPVIEW_PUBLIC_URL"} {
		if got, want := provisioner.Environment[name], appView.Environment[name]; got == "" || got != want {
			t.Errorf("%s: coves-server-account has %q, coves-appview has %q; want the same non-empty value", name, got, want)
		}
	}
	if got, want := provisioner.Environment["PDS_ADMIN_PASSWORD"], pds.Environment["PDS_ADMIN_PASSWORD"]; got == "" || got != want {
		t.Errorf("coves-server-account PDS_ADMIN_PASSWORD does not match the pds service's")
	}

	// PDS_URL is also the document's #atproto_pds, which the relay accepts
	// only as http://localhost:3001 in its own namespace.
	if got := provisioner.Environment["PDS_URL"]; got != "http://localhost:3001" {
		t.Errorf("coves-server-account PDS_URL = %q, want http://localhost:3001", got)
	}
	if provisioner.NetworkMode != "service:relay" {
		t.Errorf("coves-server-account network_mode = %q, want service:relay", provisioner.NetworkMode)
	}

	handle := provisioner.Environment["SERVER_HANDLE"]
	underServiceDomain := false
	for _, domain := range strings.Split(pds.Environment["PDS_SERVICE_HANDLE_DOMAINS"], ",") {
		if domain != "" && strings.HasSuffix(handle, domain) {
			underServiceDomain = true
		}
	}
	if !underServiceDomain {
		t.Errorf("SERVER_HANDLE %q is under none of the PDS_SERVICE_HANDLE_DOMAINS %q", handle, pds.Environment["PDS_SERVICE_HANDLE_DOMAINS"])
	}

	dependency, ok := composeDependencies(t, "coves-appview", appView.DependsOn)["coves-server-account"]
	if !ok || dependency.Condition != "service_completed_successfully" {
		t.Errorf("coves-appview must depend on coves-server-account with condition service_completed_successfully")
	}

	if _, ok := compose.Volumes["server-did-document"]; !ok {
		t.Errorf("docker-compose.e2e.yml declares no top-level volume %q", "server-did-document")
	}
	for _, mount := range []struct {
		name    string
		volumes []string
		want    string
	}{
		{"coves-server-account", provisioner.Volumes, "server-did-document:/server-did"},
		{"coves-appview", appView.Volumes, "server-did-document:/server-did:ro"},
		{"handle-tls", handleTLS.Volumes, "server-did-document:/srv/server-did:ro"},
	} {
		if !slices.Contains(mount.volumes, mount.want) {
			t.Errorf("%s volumes %q lack %q", mount.name, mount.volumes, mount.want)
		}
	}
	if got := provisioner.Environment["SERVER_DID_DOCUMENT_PATH"]; got != "/server-did/did.json" {
		t.Errorf("coves-server-account SERVER_DID_DOCUMENT_PATH = %q, want /server-did/did.json", got)
	}

	appViewScript := composeCommandText(t, "coves-appview", appView.Command)
	if want := "[ -s /server-did/did.json ] || unset SERVER_HANDLE SERVER_REPO_PASSWORD"; !strings.Contains(appViewScript, want) {
		t.Errorf("coves-appview's command lacks %q:\n%s", want, appViewScript)
	}
}
