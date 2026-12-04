package materialize

import (
	"context"
	"net/http"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/store"
)

// Peer conformance rows for the materialize path (docs/PRD_PEER_INTEROP_TESTS.md
// §1.4). Each row is named "<peer>/<cell>/<case>" and builds its own harness.
// Fixtures live in internal/ap/testdata/<peer>-<version>/ with their upstream
// derivation in that directory's MANIFEST.md. Later peers and cells add rows to
// peerConformanceRows.

type peerConformanceRow struct {
	name string
	run  func(t *testing.T)
}

var peerConformanceRows = []peerConformanceRow{
	// PieFed serves its community at /c/<name> (activitypub/routes.py:498-564)
	// with preferredUsername tidetest. The real minter's handle is
	// <label>.<instance host>.<zone root>, the label prefixed "c-" for a Group
	// (identity/minter.go labelPrefix), under the harness zone ap.tidepool.test.
	{"piefed/users/handle_c_group", func(t *testing.T) {
		piefedMintedHandle(t, "https://piefed.test/c/tidetest", "actor_group.json",
			store.ActorTypeGroup, "c-tidetest.piefed.test.ap.tidepool.test")
	}},
	// PieFed's Person alice (routes.py:361-413): no prefix for a person whose
	// label does not start with "c-".
	{"piefed/users/person", func(t *testing.T) {
		piefedMintedHandle(t, "https://piefed.test/u/alice", "actor_person.json",
			store.ActorTypePerson, "alice.piefed.test.ap.tidepool.test")
	}},
	// PieFed keeps the case of a username in the actor id and
	// preferredUsername (models.py:1459-1460, routes.py:392-393), so a user
	// registered as Alice is /u/Alice. The real minter lowercases the label
	// (identity/minter.go normalizeLabel).
	{"piefed/users/person_mixed_case", func(t *testing.T) {
		piefedMintedHandle(t, "https://piefed.test/u/Alice", "actor_person_mixed_case.json",
			store.ActorTypePerson, "alice.piefed.test.ap.tidepool.test")
	}},
	// PyLova 0.3.0 reports itself as PieFed in nodeinfo: the well-known
	// listing links schema 2.0 first (pylova app/activitypub/routes.py:155-161)
	// and both documents say software.name "piefed" (routes.py:181, :208).
	// Tidepool prefers the 2.1 link (nodeinfo Fetcher.Discover) and relabels
	// software.name "piefed" as "pylova" when software.repository names
	// PyLova, so the community profile's originSoftware is "pylova" and only
	// the 2.1 document is read.
	{"pylova/users/origin_software", pylovaOriginSoftware},
	// Mbin serves a magazine at /m/<name> with preferredUsername the
	// magazine name (mbin src/Factory/ActivityPub/GroupFactory.php:41-44,
	// :113-124) and a user at /u/<name> (PersonFactory.php:98-109). Through
	// the real minter the Group's label takes the "c-" prefix
	// (identity/minter.go labelPrefix) and the Person's does not, under the
	// harness zone ap.tidepool.test.
	{"mbin/users/handle_m_group", func(t *testing.T) {
		t.Run("group", func(t *testing.T) {
			peerMintedHandle(t, "mbin-1.11.0", "", "https://mbin.test/m/tech", "actor_group.json",
				store.ActorTypeGroup, "c-tech.mbin.test.ap.tidepool.test")
		})
		t.Run("person", func(t *testing.T) {
			peerMintedHandle(t, "mbin-1.11.0", "", "https://mbin.test/u/alice", "actor_person.json",
				store.ActorTypePerson, "alice.mbin.test.ap.tidepool.test")
		})
	}},
	{"mbin/communities/subscribe_preferred_username", mbinSubscribePreferredUsername},
	// Posting policy (PRD G10): conformance_posting_restricted_test.go.
	{"piefed/communities/posting_restricted_stored", piefedPostingRestrictedStored},
	{"mbin/communities/posting_restricted_stored", mbinPostingRestrictedStored},
	{"pylova/communities/posting_restricted_stored", pylovaPostingRestrictedStored},
	{"pylova/communities/posting_unrestricted", pylovaPostingUnrestricted},
	// PyLova writes an inline spoiler as Reddit's `>!text!<` (app/utils.py:778-792)
	// in the markdown source; Tidepool reads source.content, so the stored
	// post carries a reasonless spoiler facet and no delimiters.
	{"pylova/posts/spoiler", pylovaPostSpoiler},
	// PyLova also writes Telegram/Discord's `|| text ||` (markdown2 tg-spoiler
	// extra); it must land as the same reasonless spoiler facet, no pipes.
	{"pylova/posts/telegram_spoiler", pylovaPostTelegramSpoiler},
	{"piefed/communities/posting_policy_refresh", piefedPostingPolicyRefresh},
	{"piefed/communities/posting_moderators_unreadable", piefedPostingModeratorsUnreadable},
	{"piefed/communities/posting_policy_actor_path", piefedPostingPolicyActorPath},
	{"piefed/communities/posting_policy_recording_failure", piefedPostingPolicyRecordingFailure},
	{"piefed/communities/posting_policy_upsert_failure", piefedPostingPolicyUpsertFailure},
}

func TestPeerConformance(t *testing.T) {
	for _, row := range peerConformanceRows {
		t.Run(row.name, row.run)
	}
}

// piefedMintedHandle serves the PieFed actor fixture at its id, bridges it
// through the real identity minter (newRealMinterHarness, never fakeMinter)
// and asserts the handle it was minted with.
func piefedMintedHandle(t *testing.T, actorID, fixture string, actorType store.ActorType, wantHandle string) {
	// The Group's icon lives under piefed.test/static/.
	peerMintedHandle(t, "piefed-1.8.8", "piefed.test/static/", actorID, fixture, actorType, wantHandle)
}

// peerMintedHandle serves testdata/<dir>/<fixture> at actorID, bridges it
// through the real identity minter and asserts the handle it was minted
// with. mediaPattern, when set, is a mux pattern answered with a PNG so the
// row does not depend on a failed blob fetch.
func peerMintedHandle(t *testing.T, dir, mediaPattern, actorID, fixture string, actorType store.ActorType, wantHandle string) {
	h := newRealMinterHarness(t)
	ctx := context.Background()
	body, err := os.ReadFile(filepath.Join("..", "ap", "testdata", dir, fixture))
	require.NoError(t, err)
	h.serveJSONIRI(actorID, body)
	if mediaPattern != "" {
		h.mux.HandleFunc("GET "+mediaPattern, func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "image/png")
			_, _ = w.Write(pngBytes)
		})
	}

	if actorType == store.ActorTypeGroup {
		community, err := h.m.EnsureCommunity(ctx, &ap.Object{ID: actorID})
		require.NoError(t, err)
		require.NotNil(t, community)
	} else {
		_, err := h.m.EnsureActor(ctx, &ap.Object{ID: actorID})
		require.NoError(t, err)
	}

	stored, err := h.actors.GetByAPActorID(ctx, actorID)
	require.NoError(t, err)
	assert.Equal(t, actorType, stored.ActorType)
	assert.Equal(t, wantHandle, stored.Handle)
}

// mbinSubscribePreferredUsername is a characterization pin: it pins what
// EnsureCommunity stores from the bare {ID} ref subscribe passes today
// (internal/ingest/follow.go:443) for an Mbin magazine. Mbin's Group says
// preferredUsername "tech" (mbin src/Factory/ActivityPub/GroupFactory.php:42).
// preferredUsernameFor (internal/materialize/actors.go:569-576) reads the
// ref, which carries no preferredUsername, so it takes the local part of the
// minted handle; the real minter gives a Group label the "c-" prefix
// (internal/identity/minter.go:387-390). The stored value is "c-tech", not
// Mbin's "tech". This is accepted cross-peer behaviour, not an Mbin gap
// (internal/ingest/reconcile.go:350-352): an ID-only reference stores the
// handle label, and entryMatchesCommunity reads the stored value only for an
// id with no path segment; Mbin ids are always /m/<name>. This row calls
// EnsureCommunity directly; the subscribe path itself is covered by the
// ingest row mbin/communities/group_actor.
func mbinSubscribePreferredUsername(t *testing.T) {
	const groupID = "https://mbin.test/m/tech"
	h := newRealMinterHarness(t)
	ctx := context.Background()
	body, err := os.ReadFile(filepath.Join("..", "ap", "testdata", "mbin-1.11.0", "actor_group.json"))
	require.NoError(t, err)
	h.serveJSONIRI(groupID, body)

	_, err = h.m.EnsureCommunity(ctx, &ap.Object{ID: groupID})
	require.NoError(t, err)

	community, err := h.communities.GetByAPGroupID(ctx, groupID)
	require.NoError(t, err)
	assert.Equal(t, "c-tech", community.PreferredUsername,
		"P pin: the minted handle's local part, not Mbin's preferredUsername")
}

// pylovaOriginSoftware serves PyLova's real nodeinfo listing and both
// schema documents from the pylova-0.3.0 fixtures and materializes the PyLova
// Group. Its community profile's originSoftware is "pylova" (Q5): the 2.1
// document names "piefed" but its software.repository (.../PyLova) marks
// PyLova. The listing names both schemas and 2.1 is preferred, so only the 2.1
// document is read.
func pylovaOriginSoftware(t *testing.T) {
	const host = "pylova.test"
	const communityID = "https://pylova.test/c/gardening"
	h := newHarness(t)
	ctx := context.Background()
	servePylovaNodeInfo(t, h, host)
	h.serveJSONIRI(communityID, peerFixture(t, "pylova-0.3.0", "actor_group.json"))
	// The Group's icon (static/media/community/...), so the row does not
	// depend on a failed blob fetch.
	h.mux.HandleFunc("GET pylova.test/static/", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "image/png")
		_, _ = w.Write(pngBytes)
	})

	community, err := h.m.EnsureCommunity(ctx, &ap.Object{ID: communityID})
	require.NoError(t, err)
	require.NotNil(t, community)

	profile := storedProfile(t, h, community.DID, CollectionCommunityProfile)
	assert.Equal(t, "pylova", profile["originSoftware"])
	assert.Equal(t, 1, h.requestCount(host, "/nodeinfo/2.1"))
	assert.Equal(t, 0, h.requestCount(host, "/nodeinfo/2.0"))
}

// servePylovaNodeInfo makes host answer nodeinfo discovery with PyLova's
// real nodeinfo listing and both schema documents (pylova-0.3.0 fixtures).
func servePylovaNodeInfo(t *testing.T, h *harness, host string) {
	t.Helper()
	nodeInfoDocuments := map[string][]byte{
		"/.well-known/nodeinfo": peerFixture(t, "pylova-0.3.0", "nodeinfo_wellknown.json"),
		"/nodeinfo/2.0":         peerFixture(t, "pylova-0.3.0", "nodeinfo_2_0.json"),
		"/nodeinfo/2.1":         peerFixture(t, "pylova-0.3.0", "nodeinfo_2_1.json"),
	}
	h.serveNodeInfoHandler(host, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, ok := nodeInfoDocuments[r.URL.Path]
		if !ok {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(body)
	}))
}

// pylovaPostSpoiler materializes the Page inside PyLova's
// in_announce_create_page_spoiler.json, whose markdown source is
// "Plot twist:\n>!the gardener did it!< really", and asserts the stored text
// and spoiler range. The single newline is a soft break that survives as "\n".
func pylovaPostSpoiler(t *testing.T) {
	assertPylovaInlineSpoilerPost(t, "in_announce_create_page_spoiler.json",
		"https://pylova.test/c/gardening/p/48/plot-twist",
		"Plot twist:\nthe gardener did it really", 12, 31)
}

// pylovaPostTelegramSpoiler materializes the Page inside PyLova's
// in_announce_create_page_telegram_spoiler.json, whose markdown source is
// "Big reveal: || the butler did it || at last". markdown2's tg-spoiler
// regex `\|\|\s?(.+?)\s?\|\|` trims one space inside each delimiter.
func pylovaPostTelegramSpoiler(t *testing.T) {
	assertPylovaInlineSpoilerPost(t, "in_announce_create_page_telegram_spoiler.json",
		"https://pylova.test/c/gardening/p/49/big-reveal",
		"Big reveal: the butler did it at last", 12, 29)
}

// assertPylovaInlineSpoilerPost materializes the PyLova gardening Page in
// fixture and asserts the stored content and its single reasonless spoiler
// facet over [wantStart, wantEnd). The host serves PyLova's nodeinfo, so the
// post's origin platform is "pylova" and `||text||` parses as a spoiler.
func assertPylovaInlineSpoilerPost(t *testing.T, fixture, postID, wantContent string, wantStart, wantEnd int64) {
	t.Helper()
	const communityID = "https://pylova.test/c/gardening"
	const authorID = "https://pylova.test/u/alice"
	h := newHarness(t)
	ctx := context.Background()
	servePeerIcons(h, "pylova.test")
	servePylovaNodeInfo(t, h, "pylova.test")
	h.serveJSONIRI(communityID, peerFixture(t, "pylova-0.3.0", "actor_group.json"))
	h.serveJSONIRI(authorID, peerFixture(t, "pylova-0.3.0", "actor_person.json"))

	announce, err := ap.ParseObject(peerFixture(t, "pylova-0.3.0", fixture))
	require.NoError(t, err)
	require.NotNil(t, announce.Object, "the Announce carries its Create inline")
	page := announce.Object.Object
	require.NotNil(t, page, "the Create carries its Page inline")
	require.Equal(t, postID, page.ID)

	_, err = h.m.MaterializePost(ctx, page, communityID)
	require.NoError(t, err)

	record := h.recordFor(t, postID)
	content, ok := record["content"].(string)
	require.True(t, ok, "record must carry content")
	assert.Equal(t, wantContent, content)

	facets, ok := record["facets"].([]any)
	require.True(t, ok, "record must carry facets")
	spoiler := requireOneFacet(t, facets, "spoiler")
	_, hasReason := facetFeatures(t, spoiler)[0]["reason"]
	assert.False(t, hasReason, "an inline spoiler must omit reason")

	// Read back from the repo the indices decode as int64, which facetIndex
	// does not accept.
	index, ok := spoiler.(map[string]any)["index"].(map[string]any)
	require.True(t, ok, "facet must carry an index")
	assert.Equal(t, wantStart, index["byteStart"])
	assert.Equal(t, wantEnd, index["byteEnd"])
}
