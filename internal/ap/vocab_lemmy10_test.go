package ap

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Fixture provenance: every file under testdata/lemmy-1.0.0-beta.3/ is copied
// from Lemmy 1.0.0-beta.3 (dff7956) crates/apub/apub/assets/lemmy/** with
// hosts and identities rewritten, or hand-derived from its serializers;
// MANIFEST.md in that directory cites the upstream file:line for each. These
// tests pin parse tolerance and only the fields the Lemmy 1.0 conformance rows
// rely on (PRD §1.4).

const lemmy10FixtureDir = "lemmy-1.0.0-beta.3"

func parseLemmy10Fixture(t *testing.T, name string) *Object {
	t.Helper()
	return parseFixture(t, filepath.Join(lemmy10FixtureDir, name))
}

// isLemmy10NodeInfoDocument names the nodeinfo document (lemmy-1.0
// crates/routes/src/nodeinfo.rs:45-78). It is not an ActivityPub object, so
// TestLemmy10FixturesParse leaves it out.
func isLemmy10NodeInfoDocument(name string) bool {
	return strings.HasPrefix(name, "nodeinfo_")
}

// isLemmy10ErrorBody names an error response body (err_*.json, the bodies
// Lemmy answers a rejected POST with; MANIFEST.md cites each). It is not an
// ActivityPub object, so TestLemmy10FixturesParse leaves it out.
func isLemmy10ErrorBody(name string) bool {
	return strings.HasPrefix(name, "err_")
}

// isLemmy10APIResponse names an API v4 response body (api_*.json, the list
// pages the instance lister reads; MANIFEST.md cites each). It is not an
// ActivityPub object, so TestLemmy10FixturesParse leaves it out.
func isLemmy10APIResponse(name string) bool {
	return strings.HasPrefix(name, "api_")
}

// isPeerAPIResponse names a client API response body (api_*.json: the PieFed
// and PyLova /api/alpha and Mbin /api list pages the instance lister reads;
// each MANIFEST.md cites them). It is not an ActivityPub object, so the PieFed,
// PyLova and Mbin fixture parse tests leave it out.
func isPeerAPIResponse(name string) bool {
	return strings.HasPrefix(name, "api_")
}

// Every Lemmy 1.0 ActivityPub fixture must parse.
func TestLemmy10FixturesParse(t *testing.T) {
	paths, err := filepath.Glob(filepath.Join("testdata", lemmy10FixtureDir, "*.json"))
	require.NoError(t, err)
	require.NotEmpty(t, paths)
	for _, path := range paths {
		name := filepath.Base(path)
		if strings.HasSuffix(name, ".expected.json") || isLemmy10NodeInfoDocument(name) || isLemmy10ErrorBody(name) ||
			isLemmy10APIResponse(name) {
			continue
		}
		t.Run(name, func(t *testing.T) {
			parseLemmy10Fixture(t, name)
		})
	}
}

// Lemmy 1.0's Group (objects/src/protocol/group.rs:25-73) carries the short
// `description` (:37), the sidebar as `summary` (:43) with its markdown
// `source` (:40), and CommunityPostTag entries under `tag` (:67,
// protocol/tags.rs:60-77). The Group parses as an actor and the sidebar is
// what Summary reads. A Feed (protocol/multi_community.rs:20-45) is not an
// actor (vocab.go IsActor), so it never becomes a community.
func TestLemmy10GroupParsesAndFeedIsNotActor(t *testing.T) {
	group := parseLemmy10Fixture(t, "actor_group.json")

	assert.Equal(t, TypeGroup, group.Type)
	assert.True(t, group.IsActor())
	assert.Equal(t, "https://lemmy10.test/c/tech", group.ID)
	assert.Equal(t, "tech", group.PreferredUsername)
	assert.Equal(t, "<p>Lounge and recreation facility</p>\n<hr />\n<p>Welcome to the Enterprise!.</p>\n",
		group.Summary, "summary is the sidebar, not the short description")
	require.NotNil(t, group.Source)
	assert.Equal(t, "text/markdown", group.Source.MediaType)
	require.Len(t, group.Tag, 1, "the CommunityPostTag entry is tolerated")
	assert.Equal(t, "CommunityPostTag", group.Tag[0].Type)
	// /c/tech/inbox is the fixture's pre-1.0 per-community inbox, which 1.0
	// neither routes nor serves (MANIFEST.md, "Stale per-actor inboxes").
	assert.Equal(t, "https://lemmy10.test/c/tech/inbox", group.Inbox)
	require.NotNil(t, group.Endpoints)
	assert.Equal(t, "https://lemmy10.test/inbox", group.Endpoints.SharedInbox)

	feed := parseLemmy10Fixture(t, "actor_feed.json")
	assert.Equal(t, "Feed", feed.Type)
	assert.Equal(t, "https://lemmy10.test/m/tech", feed.ID)
	assert.False(t, feed.IsActor(), "a Lemmy 1.0 Feed is not an actor")
}
