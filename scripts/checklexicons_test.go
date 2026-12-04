package scripts

import (
	"bufio"
	"errors"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
)

// alternateToolPaths lists where a tool lives on hosts that keep it off
// PATH. Arch ships shasum in /usr/bin/core_perl, which is not on PATH.
var alternateToolPaths = map[string][]string{
	"shasum": {"/usr/bin/core_perl/shasum"},
}

// repoRoot returns the repository root, located relative to this test file.
func repoRoot(t *testing.T) string {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatalf("cannot locate test file")
	}
	return filepath.Dir(filepath.Dir(file))
}

// findTool resolves a host tool from PATH, then from its known alternate
// paths. A missing tool fails the test: a skipped row counts as a failure.
// The test tables run rows for both sha256sum and shasum, so the host needs
// both tools (home-pc and ubuntu-latest CI have both). By project policy a
// host missing either fails rather than skips or drops those rows.
func findTool(t *testing.T, tool string) string {
	t.Helper()
	if resolved, err := exec.LookPath(tool); err == nil {
		return resolved
	}
	for _, candidate := range alternateToolPaths[tool] {
		info, err := os.Stat(candidate)
		if err == nil && !info.IsDir() && info.Mode().Perm()&0o111 != 0 {
			return candidate
		}
	}
	t.Fatalf("required tool %q not found on host PATH or at %v", tool, alternateToolPaths[tool])
	return ""
}

// shaToolsWithDependencies adds the interpreter shasum needs: it is a perl
// script, and an `env perl` shebang resolves perl from the restricted PATH.
func shaToolsWithDependencies(shaTools []string) []string {
	tools := append([]string{}, shaTools...)
	for _, tool := range shaTools {
		if tool == "shasum" {
			tools = append(tools, "perl")
		}
	}
	return tools
}

func copyTree(t *testing.T, src, dst string) {
	t.Helper()
	err := filepath.WalkDir(src, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		target := filepath.Join(dst, rel)
		if d.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		return os.WriteFile(target, data, info.Mode().Perm())
	})
	if err != nil {
		t.Fatalf("copy %s -> %s: %v", src, dst, err)
	}
}

// snapshotTree returns every file under root keyed by relative path, with
// directories recorded as empty entries so a removed directory shows up.
func snapshotTree(t *testing.T, root string) map[string]string {
	t.Helper()
	snapshot := map[string]string{}
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		if d.IsDir() {
			snapshot[rel+"/"] = ""
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		snapshot[rel] = string(data)
		return nil
	})
	if err != nil {
		t.Fatalf("snapshot %s: %v", root, err)
	}
	return snapshot
}

// firstManifestEntry returns the relative path of the first file listed in
// the manifest.
func firstManifestEntry(t *testing.T, manifest string) string {
	t.Helper()
	f, err := os.Open(manifest)
	if err != nil {
		t.Fatalf("open manifest: %v", err)
	}
	defer func() { _ = f.Close() }()
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) == 2 {
			return fields[1]
		}
	}
	t.Fatalf("manifest %s has no entries", manifest)
	return ""
}

// sortedLines splits text into lines and sorts them bytewise.
func sortedLines(text string) []string {
	lines := strings.Split(strings.TrimRight(text, "\n"), "\n")
	slices.Sort(lines)
	return lines
}

// scriptHarness is a temp copy of one script and the vendored lexicons,
// run with PATH restricted to a bin dir of linked host tools.
type scriptHarness struct {
	work        string
	scriptPath  string
	lexiconsDir string
	binDir      string
}

// newScriptHarness copies scripts/<scriptName> and lexicons/ into a temp
// dir and links each named tool into its bin dir under that name.
func newScriptHarness(t *testing.T, scriptName string, tools []string) scriptHarness {
	t.Helper()
	root := repoRoot(t)
	work := t.TempDir()
	harness := scriptHarness{
		work:        work,
		scriptPath:  filepath.Join(work, "scripts", scriptName),
		lexiconsDir: filepath.Join(work, "lexicons"),
		binDir:      filepath.Join(work, "bin"),
	}
	for _, dir := range []string{filepath.Dir(harness.scriptPath), harness.binDir} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", dir, err)
		}
	}
	script, err := os.ReadFile(filepath.Join(root, "scripts", scriptName))
	if err != nil {
		t.Fatalf("read script: %v", err)
	}
	if err := os.WriteFile(harness.scriptPath, script, 0o755); err != nil {
		t.Fatalf("write script: %v", err)
	}
	copyTree(t, filepath.Join(root, "lexicons"), harness.lexiconsDir)
	for _, tool := range tools {
		if err := os.Symlink(findTool(t, tool), filepath.Join(harness.binDir, tool)); err != nil {
			t.Fatalf("symlink %s: %v", tool, err)
		}
	}
	return harness
}

// run executes the script with bash from the bin dir and reports its
// combined output and whether it exited zero.
func (h scriptHarness) run(t *testing.T, args ...string) (string, bool) {
	t.Helper()
	cmd := exec.Command(filepath.Join(h.binDir, "bash"), append([]string{h.scriptPath}, args...)...)
	cmd.Env = []string{"PATH=" + h.binDir, "HOME=" + h.work, "LC_ALL=C"}
	out, runErr := cmd.CombinedOutput()
	var exitErr *exec.ExitError
	if runErr != nil && !errors.As(runErr, &exitErr) {
		t.Fatalf("run script: %v\noutput:\n%s", runErr, out)
	}
	return string(out), runErr == nil
}

func TestCheckLexiconsManifestShaTool(t *testing.T) {
	baseTools := []string{"bash", "env", "dirname", "awk", "sort", "find", "diff", "wc", "tr", "cat", "cmp"}

	tests := []struct {
		name            string
		shaTools        []string
		modifyLexicon   bool
		wantExitZero    bool
		wantContains    []string
		wantNotContains []string
	}{
		{
			name:         "sha256sum only, clean tree passes",
			shaTools:     []string{"sha256sum"},
			wantExitZero: true,
			wantContains: []string{"ok: vendored lexicons match MANIFEST.sha256"},
		},
		{
			name:          "sha256sum only, modified lexicon reports drift",
			shaTools:      []string{"sha256sum"},
			modifyLexicon: true,
			wantExitZero:  false,
			wantContains:  []string{"do not match MANIFEST.sha256"},
		},
		{
			name:         "shasum only, clean tree passes",
			shaTools:     []string{"shasum"},
			wantExitZero: true,
			wantContains: []string{"ok: vendored lexicons match MANIFEST.sha256"},
		},
		{
			name:          "shasum only, modified lexicon reports drift",
			shaTools:      []string{"shasum"},
			modifyLexicon: true,
			wantExitZero:  false,
			wantContains:  []string{"do not match MANIFEST.sha256"},
		},
		{
			name:            "no sha256 tool names the missing tool instead of reporting drift",
			shaTools:        nil,
			wantExitZero:    false,
			wantContains:    []string{"no sha256 tool found"},
			wantNotContains: []string{"do not match MANIFEST.sha256"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			harness := newScriptHarness(t, "check-lexicons.sh",
				append(append([]string{}, baseTools...), shaToolsWithDependencies(tt.shaTools)...))

			if tt.modifyLexicon {
				rel := firstManifestEntry(t, filepath.Join(harness.lexiconsDir, "MANIFEST.sha256"))
				f, err := os.OpenFile(filepath.Join(harness.lexiconsDir, rel), os.O_APPEND|os.O_WRONLY, 0)
				if err != nil {
					t.Fatalf("open %s: %v", rel, err)
				}
				if _, err := f.WriteString(" "); err != nil {
					t.Fatalf("append to %s: %v", rel, err)
				}
				if err := f.Close(); err != nil {
					t.Fatalf("close %s: %v", rel, err)
				}
			}

			output, exitedZero := harness.run(t, filepath.Join(harness.work, "nonexistent"))
			if tt.wantExitZero != exitedZero {
				t.Errorf("exited zero: got %v, want %v\noutput:\n%s", exitedZero, tt.wantExitZero, output)
			}
			for _, want := range tt.wantContains {
				if !strings.Contains(output, want) {
					t.Errorf("output missing %q\noutput:\n%s", want, output)
				}
			}
			for _, notWant := range tt.wantNotContains {
				if strings.Contains(output, notWant) {
					t.Errorf("output unexpectedly contains %q\noutput:\n%s", notWant, output)
				}
			}
		})
	}
}

func TestSyncLexiconsManifestShaTool(t *testing.T) {
	baseTools := []string{"bash", "env", "dirname", "mktemp", "cp", "rm", "mkdir", "rsync", "find", "sort", "xargs"}

	tests := []struct {
		name         string
		shaTools     []string
		wantExitZero bool
		wantContains string
	}{
		{
			name:         "sha256sum only regenerates the committed manifest",
			shaTools:     []string{"sha256sum"},
			wantExitZero: true,
			wantContains: "synced lexicons from",
		},
		{
			name:         "shasum only regenerates the committed manifest",
			shaTools:     []string{"shasum"},
			wantExitZero: true,
			wantContains: "synced lexicons from",
		},
		{
			name:         "no sha256 tool fails before touching lexicons",
			shaTools:     nil,
			wantExitZero: false,
			wantContains: "no sha256 tool found",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			harness := newScriptHarness(t, "sync-lexicons.sh",
				append(append([]string{}, baseTools...), shaToolsWithDependencies(tt.shaTools)...))

			// A fake Coves checkout holding the vendored upstream trees:
			// social/coves without the Tidepool-owned bridge/, and com/.
			fakeCoves := filepath.Join(harness.work, "coves")
			upstream := filepath.Join(fakeCoves, "internal", "atproto", "lexicon")
			copyTree(t, filepath.Join(harness.lexiconsDir, "social", "coves"), filepath.Join(upstream, "social", "coves"))
			if err := os.RemoveAll(filepath.Join(upstream, "social", "coves", "bridge")); err != nil {
				t.Fatalf("remove fake upstream bridge: %v", err)
			}
			copyTree(t, filepath.Join(harness.lexiconsDir, "com"), filepath.Join(upstream, "com"))

			before := snapshotTree(t, harness.lexiconsDir)
			committedManifest := before["MANIFEST.sha256"]
			if tt.wantExitZero {
				// Remove the committed manifest so the read-back below proves the
				// script wrote a new one. The failing row keeps it to assert the
				// tree is unchanged.
				if err := os.Remove(filepath.Join(harness.lexiconsDir, "MANIFEST.sha256")); err != nil {
					t.Fatalf("remove harness manifest: %v", err)
				}
			}

			output, exitedZero := harness.run(t, fakeCoves)
			if tt.wantExitZero != exitedZero {
				t.Fatalf("exited zero: got %v, want %v\noutput:\n%s", exitedZero, tt.wantExitZero, output)
			}
			if !strings.Contains(output, tt.wantContains) {
				t.Errorf("output missing %q\noutput:\n%s", tt.wantContains, output)
			}

			if !tt.wantExitZero {
				after := snapshotTree(t, harness.lexiconsDir)
				if len(after) != len(before) {
					t.Errorf("lexicons tree entries: got %d, want %d unchanged", len(after), len(before))
				}
				for rel, content := range before {
					if got, ok := after[rel]; !ok || got != content {
						t.Errorf("lexicons/%s changed or removed by a failed sync", rel)
					}
				}
				return
			}

			regenerated, err := os.ReadFile(filepath.Join(harness.lexiconsDir, "MANIFEST.sha256"))
			if err != nil {
				t.Fatalf("read regenerated manifest: %v", err)
			}
			// Compare line sets: sync's `sort` follows the host locale, and the
			// committed manifest was written under a different one than LC_ALL=C.
			if got, want := sortedLines(string(regenerated)), sortedLines(committedManifest); !slices.Equal(got, want) {
				t.Errorf("regenerated MANIFEST.sha256 entries differ from the committed ones\ngot:\n%s\nwant:\n%s", regenerated, committedManifest)
			}
		})
	}
}
