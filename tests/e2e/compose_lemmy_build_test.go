package e2e_test

// Untagged like compose_oneshots_test.go: a static check of the peer Lemmy
// Dockerfiles that needs neither Docker nor the network.

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestComposeLemmyBuild_DevBuildWithOptimizedDependencies checks that each
// peer Lemmy image is a dev-profile build (Lemmy's crates keep
// debug_assertions so it federates over plain HTTP) whose dependencies are
// compiled at opt-level 3, so one registration's bcrypt does not hold an
// actix worker past its 5 s request timeout.
func TestComposeLemmyBuild_DevBuildWithOptimizedDependencies(t *testing.T) {
	for _, dockerfile := range []string{
		"e2e/lemmy/Dockerfile",
		"e2e/lemmy10/Dockerfile",
	} {
		t.Run(dockerfile, func(t *testing.T) {
			path := filepath.Join("..", "..", dockerfile)
			raw, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("read %s: %v", path, err)
			}
			args, found := cargoBuildArgs(string(raw))
			if !found {
				t.Fatalf("%s: no `cargo build` invocation found", dockerfile)
			}

			devProfile := true
			dependencyOptLevel3 := false
			for i, arg := range args {
				next := ""
				if i+1 < len(args) {
					next = args[i+1]
				}
				switch {
				case arg == "--release", arg == "-r":
					devProfile = false
				case arg == "--profile" && next != "dev",
					strings.HasPrefix(arg, "--profile=") && arg != "--profile=dev":
					devProfile = false
				case arg == "--config" && unquoteShellWord(next) == `profile.dev.package."*".opt-level=3`,
					arg == `--config='profile.dev.package."*".opt-level=3'`:
					dependencyOptLevel3 = true
				}
			}
			if !devProfile {
				t.Errorf("%s: cargo build %v is not a dev-profile build", dockerfile, args)
			}
			if !dependencyOptLevel3 {
				t.Errorf(`%s: cargo build %v does not pass --config 'profile.dev.package."*".opt-level=3'`, dockerfile, args)
			}
		})
	}
}

// cargoBuildArgs returns the whitespace-separated arguments after the first
// `cargo build` in a Dockerfile, up to the end of that shell command (&&, ;,
// || or the end of the instruction). Comment lines are ignored and lines
// ending in a backslash are joined with the next.
func cargoBuildArgs(dockerfile string) ([]string, bool) {
	var logical []string
	var current strings.Builder
	for _, line := range strings.Split(dockerfile, "\n") {
		if strings.HasPrefix(strings.TrimSpace(line), "#") {
			continue
		}
		trimmed := strings.TrimRight(line, " \t\r")
		if strings.HasSuffix(trimmed, `\`) {
			current.WriteString(strings.TrimSuffix(trimmed, `\`))
			current.WriteString(" ")
			continue
		}
		current.WriteString(trimmed)
		logical = append(logical, current.String())
		current.Reset()
	}
	if current.Len() > 0 {
		logical = append(logical, current.String())
	}

	for _, line := range logical {
		fields := strings.Fields(line)
		for i := 0; i+1 < len(fields); i++ {
			if fields[i] != "cargo" || fields[i+1] != "build" {
				continue
			}
			var args []string
			for _, field := range fields[i+2:] {
				if field == "&&" || field == ";" || field == "||" {
					break
				}
				args = append(args, field)
			}
			return args, true
		}
	}
	return nil, false
}

// unquoteShellWord strips one pair of enclosing single quotes.
func unquoteShellWord(word string) string {
	if len(word) >= 2 && strings.HasPrefix(word, "'") && strings.HasSuffix(word, "'") {
		return word[1 : len(word)-1]
	}
	return word
}
