package e2e

// No build tag: these tests run the real `make` against the repo Makefile with
// shim `go` and `docker` binaries on a prepended PATH, so no stack, Docker or
// network is involved. They check that PEER selects the e2e peer for every
// e2e target that starts or tests the stack.

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// shimLogLine is one recorded shim invocation.
type shimLogLine struct {
	program         string
	composeProfiles string
	tidepoolE2EPeer string
	apUserE2EHost   string
	bridgeE2EScheme string
	arguments       string
}

// makeChildEnvironmentStripped are removed from the inherited environment so
// that neither the caller's shell nor an outer make decides the result.
var makeChildEnvironmentStripped = []string{
	"PEER",
	"COMPOSE_PROFILES",
	"TIDEPOOL_E2E_PEER",
	"AP_USER_E2E_HOST",
	"BRIDGE_E2E_SCHEME",
	// E2E_JSON is set below.
	"E2E_JSON",
	"MAKEFLAGS",
	"MAKEOVERRIDES",
	"GNUMAKEFLAGS",
	"MAKEFILES",
	"MAKELEVEL",
	"MFLAGS",
}

// writeShims writes shim `go` and `docker` scripts into a new directory. Each
// appends one tab-separated line (program, COMPOSE_PROFILES, TIDEPOOL_E2E_PEER,
// AP_USER_E2E_HOST, BRIDGE_E2E_SCHEME, argv) to logPath and exits 0.
func writeShims(t *testing.T, logPath string) string {
	t.Helper()
	shimDirectory := t.TempDir()
	for _, program := range []string{"go", "docker"} {
		script := "#!/bin/sh\n" +
			"printf '%s\\t%s\\t%s\\t%s\\t%s\\t%s\\n' '" + program + "' " +
			"\"COMPOSE_PROFILES=${COMPOSE_PROFILES-<unset>}\" " +
			"\"TIDEPOOL_E2E_PEER=${TIDEPOOL_E2E_PEER-<unset>}\" " +
			"\"AP_USER_E2E_HOST=${AP_USER_E2E_HOST-<unset>}\" " +
			"\"BRIDGE_E2E_SCHEME=${BRIDGE_E2E_SCHEME-<unset>}\" " +
			"\"$*\" >> '" + logPath + "'\n" +
			"exit 0\n"
		if err := os.WriteFile(filepath.Join(shimDirectory, program), []byte(script), 0o755); err != nil {
			t.Fatalf("write %s shim: %v", program, err)
		}
	}
	return shimDirectory
}

// readShimLog returns the recorded invocations; a missing log means none.
func readShimLog(t *testing.T, logPath string) []shimLogLine {
	t.Helper()
	contents, err := os.ReadFile(logPath)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		t.Fatalf("read shim log: %v", err)
	}
	var lines []shimLogLine
	for _, raw := range strings.Split(strings.TrimRight(string(contents), "\n"), "\n") {
		if raw == "" {
			continue
		}
		fields := strings.SplitN(raw, "\t", 6)
		if len(fields) != 6 {
			t.Fatalf("malformed shim log line %q", raw)
		}
		lines = append(lines, shimLogLine{
			program:         fields[0],
			composeProfiles: fields[1],
			tidepoolE2EPeer: fields[2],
			apUserE2EHost:   fields[3],
			bridgeE2EScheme: fields[4],
			arguments:       fields[5],
		})
	}
	return lines
}

// runMakeWithShims runs `make -C <repo root> [makeArguments...] target` with
// the shims first on PATH, the stripped inherited environment plus
// extraEnvironment, and returns the combined output, shim log and exit error.
func runMakeWithShims(t *testing.T, target string, makeArguments, extraEnvironment []string) (string, []shimLogLine, error) {
	t.Helper()
	makePath, err := exec.LookPath("make")
	if err != nil {
		t.Fatalf("make is not on PATH: %v", err)
	}
	repositoryRoot, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatalf("resolve repo root: %v", err)
	}
	if _, err := os.Stat(filepath.Join(repositoryRoot, "Makefile")); err != nil {
		t.Fatalf("no Makefile at repo root %s: %v", repositoryRoot, err)
	}
	logPath := filepath.Join(t.TempDir(), "shim.log")
	shimDirectory := writeShims(t, logPath)

	var environment []string
	for _, entry := range os.Environ() {
		name, _, _ := strings.Cut(entry, "=")
		stripped := name == "PATH"
		for _, strippedName := range makeChildEnvironmentStripped {
			if name == strippedName {
				stripped = true
			}
		}
		if !stripped {
			environment = append(environment, entry)
		}
	}
	environment = append(environment, "PATH="+shimDirectory+string(os.PathListSeparator)+os.Getenv("PATH"))
	// The shimmed `make e2e` still redirects go test into E2E_JSON, by default
	// the .e2e-last-run.json a real `make e2e` running this suite is writing;
	// a temp file keeps it from truncating that stream.
	environment = append(environment, "E2E_JSON="+filepath.Join(t.TempDir(), "e2e.json"))
	environment = append(environment, extraEnvironment...)

	arguments := append([]string{"-C", repositoryRoot}, makeArguments...)
	arguments = append(arguments, target)
	command := exec.Command(makePath, arguments...)
	command.Env = environment
	output, runErr := command.CombinedOutput()
	return string(output), readShimLog(t, logPath), runErr
}

// TestMakefilePeer_SelectsPeer checks that each stack target, with PEER
// unset (lemmy019), PEER=lemmy019, PEER=lemmy10, PEER=piefed, PEER=pylova or
// PEER=mbin on the command line, hands COMPOSE_PROFILES=<peer> (mbin,https for
// mbin) to every docker and go invocation and TIDEPOOL_E2E_PEER=<peer> to the
// suite, whatever the inherited environment says. PEER=lemmy019 (and no PEER),
// PEER=piefed, PEER=pylova and PEER=mbin export AP_USER_E2E_HOST=coves-users.test,
// PEER=lemmy10 leaves it unset; only PEER=mbin exports
// BRIDGE_E2E_SCHEME=https, every other lane http.
func TestMakefilePeer_SelectsPeer(t *testing.T) {
	type targetExpectation struct {
		target      string
		wantsDocker bool
		wantsGo     bool
	}
	targets := []targetExpectation{
		{target: "e2e", wantsDocker: true, wantsGo: true},
		{target: "e2e-up", wantsDocker: true, wantsGo: false},
		{target: "e2e-test", wantsDocker: false, wantsGo: true},
	}
	selections := []struct {
		name                string
		makeArguments       []string
		extraEnvironment    []string
		wantComposeProfiles string
		wantTidepoolE2EPeer string
		wantApUserE2EHost   string
		wantBridgeE2EScheme string
	}{
		{
			name:                "no PEER",
			makeArguments:       nil,
			extraEnvironment:    nil,
			wantComposeProfiles: "COMPOSE_PROFILES=lemmy019",
			wantTidepoolE2EPeer: "TIDEPOOL_E2E_PEER=lemmy019",
			wantApUserE2EHost:   "AP_USER_E2E_HOST=coves-users.test",
			wantBridgeE2EScheme: "BRIDGE_E2E_SCHEME=http",
		},
		{
			name:                "PEER=lemmy019 over conflicting env",
			makeArguments:       []string{"PEER=lemmy019"},
			extraEnvironment:    []string{"COMPOSE_PROFILES=bogus", "TIDEPOOL_E2E_PEER=bogus", "BRIDGE_E2E_SCHEME=https"},
			wantComposeProfiles: "COMPOSE_PROFILES=lemmy019",
			wantTidepoolE2EPeer: "TIDEPOOL_E2E_PEER=lemmy019",
			wantApUserE2EHost:   "AP_USER_E2E_HOST=coves-users.test",
			wantBridgeE2EScheme: "BRIDGE_E2E_SCHEME=http",
		},
		{
			name:                "PEER=lemmy10",
			makeArguments:       []string{"PEER=lemmy10"},
			extraEnvironment:    nil,
			wantComposeProfiles: "COMPOSE_PROFILES=lemmy10",
			wantTidepoolE2EPeer: "TIDEPOOL_E2E_PEER=lemmy10",
			wantApUserE2EHost:   "AP_USER_E2E_HOST=<unset>",
			wantBridgeE2EScheme: "BRIDGE_E2E_SCHEME=http",
		},
		{
			name:                "PEER=lemmy10 over conflicting env",
			makeArguments:       []string{"PEER=lemmy10"},
			extraEnvironment:    []string{"COMPOSE_PROFILES=lemmy019", "TIDEPOOL_E2E_PEER=lemmy019"},
			wantComposeProfiles: "COMPOSE_PROFILES=lemmy10",
			wantTidepoolE2EPeer: "TIDEPOOL_E2E_PEER=lemmy10",
			wantApUserE2EHost:   "AP_USER_E2E_HOST=<unset>",
			wantBridgeE2EScheme: "BRIDGE_E2E_SCHEME=http",
		},
		{
			name:                "PEER=piefed",
			makeArguments:       []string{"PEER=piefed"},
			extraEnvironment:    nil,
			wantComposeProfiles: "COMPOSE_PROFILES=piefed",
			wantTidepoolE2EPeer: "TIDEPOOL_E2E_PEER=piefed",
			wantApUserE2EHost:   "AP_USER_E2E_HOST=coves-users.test",
			wantBridgeE2EScheme: "BRIDGE_E2E_SCHEME=http",
		},
		{
			name:                "PEER=piefed over conflicting env",
			makeArguments:       []string{"PEER=piefed"},
			extraEnvironment:    []string{"COMPOSE_PROFILES=lemmy10", "TIDEPOOL_E2E_PEER=lemmy10"},
			wantComposeProfiles: "COMPOSE_PROFILES=piefed",
			wantTidepoolE2EPeer: "TIDEPOOL_E2E_PEER=piefed",
			wantApUserE2EHost:   "AP_USER_E2E_HOST=coves-users.test",
			wantBridgeE2EScheme: "BRIDGE_E2E_SCHEME=http",
		},
		{
			name:                "PEER=pylova",
			makeArguments:       []string{"PEER=pylova"},
			extraEnvironment:    nil,
			wantComposeProfiles: "COMPOSE_PROFILES=pylova",
			wantTidepoolE2EPeer: "TIDEPOOL_E2E_PEER=pylova",
			wantApUserE2EHost:   "AP_USER_E2E_HOST=coves-users.test",
			wantBridgeE2EScheme: "BRIDGE_E2E_SCHEME=http",
		},
		{
			name:                "PEER=pylova over conflicting env",
			makeArguments:       []string{"PEER=pylova"},
			extraEnvironment:    []string{"COMPOSE_PROFILES=piefed", "TIDEPOOL_E2E_PEER=piefed"},
			wantComposeProfiles: "COMPOSE_PROFILES=pylova",
			wantTidepoolE2EPeer: "TIDEPOOL_E2E_PEER=pylova",
			wantApUserE2EHost:   "AP_USER_E2E_HOST=coves-users.test",
			wantBridgeE2EScheme: "BRIDGE_E2E_SCHEME=http",
		},
		{
			name:                "PEER=mbin",
			makeArguments:       []string{"PEER=mbin"},
			extraEnvironment:    nil,
			wantComposeProfiles: "COMPOSE_PROFILES=mbin,https",
			wantTidepoolE2EPeer: "TIDEPOOL_E2E_PEER=mbin",
			wantApUserE2EHost:   "AP_USER_E2E_HOST=coves-users.test",
			wantBridgeE2EScheme: "BRIDGE_E2E_SCHEME=https",
		},
		{
			name:                "PEER=mbin over conflicting env",
			makeArguments:       []string{"PEER=mbin"},
			extraEnvironment:    []string{"COMPOSE_PROFILES=pylova", "TIDEPOOL_E2E_PEER=pylova", "BRIDGE_E2E_SCHEME=http", "AP_USER_E2E_HOST=bogus.test"},
			wantComposeProfiles: "COMPOSE_PROFILES=mbin,https",
			wantTidepoolE2EPeer: "TIDEPOOL_E2E_PEER=mbin",
			wantApUserE2EHost:   "AP_USER_E2E_HOST=coves-users.test",
			wantBridgeE2EScheme: "BRIDGE_E2E_SCHEME=https",
		},
	}
	for _, selection := range selections {
		for _, expectation := range targets {
			t.Run(selection.name+"/"+expectation.target, func(t *testing.T) {
				output, invocations, runErr := runMakeWithShims(t, expectation.target, selection.makeArguments, selection.extraEnvironment)
				if runErr != nil {
					t.Fatalf("make %s exited with %v; output:\n%s", expectation.target, runErr, output)
				}
				sawDocker, sawGo := false, false
				for _, invocation := range invocations {
					if invocation.composeProfiles != selection.wantComposeProfiles {
						t.Errorf("%s %s saw %s, want %s", invocation.program, invocation.arguments, invocation.composeProfiles, selection.wantComposeProfiles)
					}
					if invocation.apUserE2EHost != selection.wantApUserE2EHost {
						t.Errorf("%s %s saw %s, want %s", invocation.program, invocation.arguments, invocation.apUserE2EHost, selection.wantApUserE2EHost)
					}
					if invocation.bridgeE2EScheme != selection.wantBridgeE2EScheme {
						t.Errorf("%s %s saw %s, want %s", invocation.program, invocation.arguments, invocation.bridgeE2EScheme, selection.wantBridgeE2EScheme)
					}
					switch invocation.program {
					case "docker":
						sawDocker = true
					case "go":
						sawGo = true
						if invocation.tidepoolE2EPeer != selection.wantTidepoolE2EPeer {
							t.Errorf("go %s saw %s, want %s", invocation.arguments, invocation.tidepoolE2EPeer, selection.wantTidepoolE2EPeer)
						}
					}
				}
				if sawDocker != expectation.wantsDocker {
					t.Errorf("docker invoked = %v, want %v; shim log: %+v", sawDocker, expectation.wantsDocker, invocations)
				}
				if sawGo != expectation.wantsGo {
					t.Errorf("go invoked = %v, want %v; shim log: %+v", sawGo, expectation.wantsGo, invocations)
				}
			})
		}
	}
}

// TestMakefilePeer_UnknownPeerFailsBeforeAnyRecipe checks that an unknown
// PEER stops each stack target before docker or go runs, with an error that
// names the bad value and every known peer.
func TestMakefilePeer_UnknownPeerFailsBeforeAnyRecipe(t *testing.T) {
	for _, target := range []string{"e2e", "e2e-up", "e2e-test"} {
		t.Run(target, func(t *testing.T) {
			output, invocations, runErr := runMakeWithShims(t, target, []string{"PEER=nosuchpeer"}, nil)
			if runErr == nil {
				t.Errorf("make PEER=nosuchpeer %s exited 0, want non-zero; output:\n%s", target, output)
			}
			if len(invocations) != 0 {
				t.Errorf("shim log has %d invocations, want none: %+v", len(invocations), invocations)
			}
			if !strings.Contains(output, "nosuchpeer") {
				t.Errorf("output does not name nosuchpeer:\n%s", output)
			}
			// Only the error line counts: make's "Entering directory" line
			// carries the checkout path, which may contain a peer name.
			var errorLine string
			for _, line := range strings.Split(output, "\n") {
				if strings.Contains(line, "nosuchpeer") {
					errorLine = line
				}
			}
			words := strings.FieldsFunc(errorLine, func(r rune) bool {
				return (r < 'a' || r > 'z') && (r < '0' || r > '9')
			})
			for _, peer := range []string{"lemmy019", "lemmy10", "piefed", "pylova", "mbin"} {
				if !slices.Contains(words, peer) {
					t.Errorf("error line %q does not name known peer %q; output:\n%s", errorLine, peer, output)
				}
			}
		})
	}
}
