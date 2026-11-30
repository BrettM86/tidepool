package e2e

// No build tag: these tests check the peer selection surface without the
// stack. TestPeerSelection_SuiteValidatesTIDEPOOL_E2E_PEER compiles the
// e2e-tagged suite and runs no test in it, so it touches neither Docker nor
// the network.

import (
	"context"
	"go/build/constraint"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

// TestKnownPeers_AreLemmy019Lemmy10PiefedPylovaAndMbin pins the known-peer list.
func TestKnownPeers_AreLemmy019Lemmy10PiefedPylovaAndMbin(t *testing.T) {
	want := []string{"lemmy019", "lemmy10", "piefed", "pylova", "mbin"}
	if got := knownPeers(); !slices.Equal(got, want) {
		t.Errorf("knownPeers() = %q, want %q", got, want)
	}
}

// TestPeerFiles_VisibleToE2EVet checks that the peer interface and the Lemmy
// 0.19 and Lemmy 1.0 implementations exist, and that every peer*.go non-test file builds
// under `go vet -tags e2e`: no build constraint, or exactly `e2e`.
func TestPeerFiles_VisibleToE2EVet(t *testing.T) {
	for _, name := range []string{"peer.go", "peer_lemmy019.go", "peer_lemmy10.go"} {
		t.Run(name+" exists", func(t *testing.T) {
			if _, err := os.Stat(name); err != nil {
				t.Errorf("tests/e2e/%s: %v", name, err)
			}
		})
	}
	t.Run("build constraints", func(t *testing.T) {
		paths, err := filepath.Glob("peer*.go")
		if err != nil {
			t.Fatalf("glob peer*.go: %v", err)
		}
		for _, path := range paths {
			if strings.HasSuffix(path, "_test.go") {
				continue
			}
			contents, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("read %s: %v", path, err)
			}
			for _, line := range strings.Split(string(contents), "\n") {
				trimmed := strings.TrimSpace(line)
				if strings.HasPrefix(trimmed, "package ") {
					break
				}
				if !constraint.IsGoBuild(trimmed) && !constraint.IsPlusBuild(trimmed) {
					continue
				}
				expression, err := constraint.Parse(trimmed)
				if err != nil {
					t.Errorf("%s: unparseable build constraint %q: %v", path, trimmed, err)
					continue
				}
				if expression.String() != "e2e" {
					t.Errorf("%s: build constraint %q, want none or exactly e2e", path, trimmed)
				}
			}
		}
	})
}

// TestPeerSelection_SuiteValidatesTIDEPOOL_E2E_PEER runs the e2e-tagged
// suite with no tests selected, so only its TestMain runs, and checks that an
// unknown TIDEPOOL_E2E_PEER fails it while unset, lemmy019, lemmy10, piefed,
// pylova or mbin passes.
func TestPeerSelection_SuiteValidatesTIDEPOOL_E2E_PEER(t *testing.T) {
	goPath, err := exec.LookPath("go")
	if err != nil {
		t.Fatalf("go is not on PATH: %v", err)
	}
	repositoryRoot, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatalf("resolve repo root: %v", err)
	}
	rows := []struct {
		name        string
		peer        string
		set         bool
		wantSuccess bool
		wantOutput  []string
	}{
		{name: "nosuchpeer", peer: "nosuchpeer", set: true, wantSuccess: false, wantOutput: []string{"nosuchpeer", "lemmy019", "lemmy10", "piefed", "pylova", "mbin"}},
		{name: "unset", set: false, wantSuccess: true},
		{name: "lemmy019", peer: "lemmy019", set: true, wantSuccess: true},
		{name: "lemmy10", peer: "lemmy10", set: true, wantSuccess: true},
		{name: "piefed", peer: "piefed", set: true, wantSuccess: true},
		{name: "pylova", peer: "pylova", set: true, wantSuccess: true},
		{name: "mbin", peer: "mbin", set: true, wantSuccess: true},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
			defer cancel()
			command := exec.CommandContext(ctx, goPath, "test", "-tags", "e2e,nodynamic", "-count=1", "-run", "^$", "./tests/e2e/")
			command.Dir = repositoryRoot
			var environment []string
			for _, entry := range os.Environ() {
				if !strings.HasPrefix(entry, "TIDEPOOL_E2E_PEER=") {
					environment = append(environment, entry)
				}
			}
			if row.set {
				environment = append(environment, "TIDEPOOL_E2E_PEER="+row.peer)
			}
			command.Env = environment
			output, runErr := command.CombinedOutput()
			if ctx.Err() != nil {
				t.Fatalf("go test timed out; output:\n%s", output)
			}
			if row.wantSuccess && runErr != nil {
				t.Errorf("go test with TIDEPOOL_E2E_PEER %s exited with %v, want 0; output:\n%s", row.name, runErr, output)
			}
			if !row.wantSuccess && runErr == nil {
				t.Errorf("go test with TIDEPOOL_E2E_PEER=%s exited 0, want non-zero; output:\n%s", row.peer, output)
			}
			for _, want := range row.wantOutput {
				if !strings.Contains(string(output), want) {
					t.Errorf("output does not name %q:\n%s", want, output)
				}
			}
		})
	}
}
