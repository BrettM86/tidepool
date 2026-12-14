package main

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// removedPacerNames are the identifiers task 04 removes with the old pacer
// (host_pacer.go, internal/ap/host_limits.go, the gate's interim Pace*).
var removedPacerNames = map[string]bool{
	"HostLimits":            true,
	"WithReservedHostToken": true,
	"hostPacer":             true,
	"newHostPacer":          true,
	"PaceWait":              true,
	"PaceDelay":             true,
	"PaceReserve":           true,
}

// TestNoRemovedPacerNames is task 04 DoD 21: no Go file under cmd/ or
// internal/, test files included, names an identifier of the removed pacer.
// This file is the one exception, since it names them to scan for them.
func TestNoRemovedPacerNames(t *testing.T) {
	self, err := filepath.Abs("removed_pacer_names_test.go")
	require.NoError(t, err)
	fset := token.NewFileSet()
	scanned := 0
	for _, root := range []string{filepath.Join("..", "..", "cmd"), filepath.Join("..", "..", "internal")} {
		err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if entry.IsDir() {
				if entry.Name() == "testdata" {
					return filepath.SkipDir
				}
				return nil
			}
			if !strings.HasSuffix(path, ".go") {
				return nil
			}
			if abs, err := filepath.Abs(path); err != nil {
				return err
			} else if abs == self {
				return nil
			}
			source, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			file, err := parser.ParseFile(fset, path, source, parser.SkipObjectResolution)
			if err != nil {
				return err
			}
			scanned++
			ast.Inspect(file, func(node ast.Node) bool {
				if ident, ok := node.(*ast.Ident); ok && removedPacerNames[ident.Name] {
					t.Errorf("%s: names removed identifier %s", fset.Position(ident.Pos()), ident.Name)
				}
				return true
			})
			return nil
		})
		require.NoError(t, err)
	}
	require.Positive(t, scanned, "the scan found Go files under cmd/ and internal/")
}
