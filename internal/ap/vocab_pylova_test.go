package ap

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Fixture provenance: every file under testdata/pylova-0.3.0/ is hand-derived
// from PyLova v0.3.0 (e8a7b77) serializers; MANIFEST.md in that directory
// cites the upstream file:line for each. These tests pin parse tolerance and
// only the fields the PyLova conformance rows rely on (PRD §1.4).

const pylovaFixtureDir = "pylova-0.3.0"

func parsePylovaFixture(t *testing.T, name string) *Object {
	t.Helper()
	return parseFixture(t, filepath.Join(pylovaFixtureDir, name))
}

// isPylovaNodeInfoDocument names the nodeinfo documents (routes.py:153-240).
// They are not ActivityPub objects, so TestPylovaFixturesParse leaves them to
// TestPylovaNodeInfoFixturesDecode.
func isPylovaNodeInfoDocument(name string) bool {
	return strings.HasPrefix(name, "nodeinfo_")
}

// Every PyLova ActivityPub fixture must parse; the tests below check the
// fields each one is relied on for.
func TestPylovaFixturesParse(t *testing.T) {
	paths, err := filepath.Glob(filepath.Join("testdata", pylovaFixtureDir, "*.json"))
	require.NoError(t, err)
	require.NotEmpty(t, paths)
	for _, path := range paths {
		name := filepath.Base(path)
		if strings.HasSuffix(name, ".expected.json") || isPylovaNodeInfoDocument(name) || isPeerAPIResponse(name) {
			continue
		}
		t.Run(name, func(t *testing.T) {
			parsePylovaFixture(t, name)
		})
	}
}

// The nodeinfo documents are plain JSON read by internal/nodeinfo; the
// materialize runner owns their software name. Here they only have to decode.
func TestPylovaNodeInfoFixturesDecode(t *testing.T) {
	for _, name := range []string{"nodeinfo_wellknown.json", "nodeinfo_2_0.json", "nodeinfo_2_1.json"} {
		t.Run(name, func(t *testing.T) {
			data, err := os.ReadFile(filepath.Join("testdata", pylovaFixtureDir, name))
			require.NoError(t, err)
			var document map[string]any
			require.NoError(t, json.Unmarshal(data, &document))
		})
	}
}

// routes.py:491 sends sensitive for an nsfw/nsfl community and :499 sends
// postingRestrictedToMods = restricted_to_mods or local_only.
func TestPylovaGroupActor(t *testing.T) {
	group := parsePylovaFixture(t, "actor_group.json")

	assert.Equal(t, TypeGroup, group.Type)
	assert.Equal(t, "https://pylova.test/c/gardening", group.ID)
	require.NotNil(t, group.Sensitive, "PyLova always sends sensitive on a Group")
	assert.True(t, *group.Sensitive)
	require.NotNil(t, group.PostingRestrictedToMods, "PyLova always sends postingRestrictedToMods on a Group")
	assert.False(t, *group.PostingRestrictedToMods)
}

// models.py:2376 mints a friendly post id /c/<name>/p/<id>/<slug> with no
// @domain, and pages.py:192 sends audience on every Page.
func TestPylovaAnnouncedPageFriendlyID(t *testing.T) {
	create := announcedActivity(t, parsePylovaFixture(t, "in_announce_create_page_link.json"))
	require.Equal(t, TypeCreate, create.Type)
	page := create.Object
	require.NotNil(t, page)

	assert.Equal(t, TypePage, page.Type)
	assert.Equal(t, "https://pylova.test/c/gardening/p/42/slug", page.ID)
	assert.Equal(t, Audience{"https://pylova.test/c/gardening"}, page.Audience)
}

// pages.py:182-183 sends an image post's attachment as {type: Image, url,
// name} with the alt text in name.
func TestPylovaAnnouncedImagePageAttachmentName(t *testing.T) {
	create := announcedActivity(t, parsePylovaFixture(t, "in_announce_create_page_image.json"))
	require.Equal(t, TypeCreate, create.Type)
	page := create.Object
	require.NotNil(t, page)

	assert.Equal(t, TypePage, page.Type)
	require.Len(t, page.Attach, 1)
	assert.Equal(t, "Image", page.Attach[0].Type)
	assert.Equal(t, "https://fixtures.test/kale-frost.png", page.Attach[0].URL)
	assert.Equal(t, "Kale leaves edged with frost at dawn", page.Attach[0].Name)
}

// blocks.py:97-98 turns a ban with no expiry into 2100-01-01 and :125-126
// send it under both endTime and expires; ban_from_community always passes
// removeData false (blocks.py:74).
func TestPylovaAnnouncedBlock2100Expiry(t *testing.T) {
	block := announcedActivity(t, parsePylovaFixture(t, "in_announce_block_person_2100.json"))
	require.Equal(t, TypeBlock, block.Type)

	want := time.Date(2100, time.January, 1, 0, 0, 0, 0, time.UTC)
	require.NotNil(t, block.EndTime, "endTime must be read")
	assert.True(t, block.EndTime.Valid)
	assert.True(t, want.Equal(block.EndTime.Time), "endTime = %s", block.EndTime.Time)
	require.NotNil(t, block.Expires, "expires must be read")
	assert.True(t, block.Expires.Valid)
	assert.True(t, want.Equal(block.Expires.Time), "expires = %s", block.Expires.Time)

	expiry := block.BanExpiry()
	require.NotNil(t, expiry)
	assert.True(t, expiry.OK())
	assert.True(t, want.Equal(expiry.Time), "BanExpiry = %s", expiry.Time)

	require.NotNil(t, block.RemoveData)
	assert.False(t, *block.RemoveData)
}
