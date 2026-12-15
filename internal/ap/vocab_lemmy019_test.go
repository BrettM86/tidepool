package ap

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// Fixture provenance: every file under testdata/lemmy-0.19.20/ is hand-derived
// from upstream source cited file:line in that directory's MANIFEST.md: Lemmy
// 0.19.20 (e9d49b7) serializers, plus the PieFed and Mbin builders for the
// guest activities Lemmy re-announces.

const lemmy019FixtureDir = "lemmy-0.19.20"

// Every Lemmy 0.19 ActivityPub fixture must parse. The nodeinfo document, the
// err_* response bodies and the api_* API captures are not ActivityPub
// objects and are left out.
func TestLemmy019FixturesParse(t *testing.T) {
	paths, err := filepath.Glob(filepath.Join("testdata", lemmy019FixtureDir, "*.json"))
	require.NoError(t, err)
	require.NotEmpty(t, paths)
	for _, path := range paths {
		name := filepath.Base(path)
		if strings.HasPrefix(name, "nodeinfo_") || strings.HasPrefix(name, "err_") || strings.HasPrefix(name, "api_") {
			continue
		}
		t.Run(name, func(t *testing.T) {
			parseFixture(t, filepath.Join(lemmy019FixtureDir, name))
		})
	}
}
