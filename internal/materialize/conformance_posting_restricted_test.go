package materialize

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/store"
)

// Posting-policy rows (PRD G10, chunk 15): a Group document saying
// postingRestrictedToMods:true is stored with its moderators collection, so
// accept can refuse a native post from a persona that is not a moderator.
// PieFed and PyLova name the collection in `moderators` and `attributedTo`
// (piefed app/activitypub/routes.py:508-511, pylova routes.py:496-499); Mbin
// names it in `attributedTo` only (mbin src/Factory/ActivityPub/
// GroupFactory.php:70-76). Every collection lists actor IRIs.

const (
	piefedPolicyGroupID      = "https://piefed.test/c/tidetest"
	piefedPolicyModeratorsID = "https://piefed.test/c/tidetest/moderators"
	pylovaPolicyGroupID      = "https://pylova.test/c/gardening"
	pylovaPolicyModeratorsID = "https://pylova.test/c/gardening/moderators"
	mbinPolicyGroupID        = "https://mbin.test/m/tech"
	mbinPolicyModeratorsID   = "https://mbin.test/m/tech/moderators"
)

// piefedPolicyModerators is the orderedItems of
// piefed-1.8.8/collection_moderators.json.
var piefedPolicyModerators = []string{"https://piefed.test/u/bob", "https://piefed.test/u/alice"}

// peerFixture reads testdata/<dir>/<name> from internal/ap.
func peerFixture(t *testing.T, dir, name string) []byte {
	t.Helper()
	body, err := os.ReadFile(filepath.Join("..", "ap", "testdata", dir, name))
	require.NoError(t, err)
	return body
}

// peerFixtureDocument decodes testdata/<dir>/<name> for a row that edits a
// field before serving it.
func peerFixtureDocument(t *testing.T, dir, name string) map[string]any {
	t.Helper()
	var document map[string]any
	require.NoError(t, json.Unmarshal(peerFixture(t, dir, name), &document))
	return document
}

// servePeerIcons answers every image under host's /static/ with a PNG, so a
// row does not depend on a failed icon fetch (PieFed and PyLova serve Group
// icons there).
func servePeerIcons(h *harness, host string) {
	h.mux.HandleFunc("GET "+host+"/static/", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "image/png")
		_, _ = w.Write(pngBytes)
	})
}

// assertPostingPolicy reads the communities row back and asserts its stored
// posting policy. An empty want list matches a nil or empty stored list.
func assertPostingPolicy(t *testing.T, h *harness, groupID string, wantRestricted bool, wantModerators []string, message string) {
	t.Helper()
	community, err := h.communities.GetByAPGroupID(context.Background(), groupID)
	require.NoError(t, err, "the community row exists")
	assert.Equal(t, wantRestricted, community.PostingRestrictedToMods, "%s: PostingRestrictedToMods", message)
	if len(wantModerators) == 0 {
		assert.Empty(t, community.PostingModerators, "%s: PostingModerators", message)
		return
	}
	assert.Equal(t, wantModerators, community.PostingModerators, "%s: PostingModerators", message)
}

// piefedPostingRestrictedStored: PieFed's Group says
// postingRestrictedToMods:true and names /c/tidetest/moderators, whose
// orderedItems (routes.py:2029-2038) are stored as the moderator list.
func piefedPostingRestrictedStored(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	servePeerIcons(h, "piefed.test")
	h.serveJSONIRI(piefedPolicyGroupID, peerFixture(t, "piefed-1.8.8", "actor_group.json"))
	h.serveJSONIRI(piefedPolicyModeratorsID, peerFixture(t, "piefed-1.8.8", "collection_moderators.json"))

	_, err := h.m.EnsureCommunity(ctx, &ap.Object{ID: piefedPolicyGroupID})
	require.NoError(t, err)

	assertPostingPolicy(t, h, piefedPolicyGroupID, true,
		[]string{"https://piefed.test/u/bob", "https://piefed.test/u/alice"},
		"PieFed Group restricted to its moderators collection")
}

// mbinPostingRestrictedStored: Mbin has no `moderators` property, so the
// collection comes from `attributedTo` (GroupFactory.php:71-75). Its items
// are getActorProfileId of each moderator (CollectionFactory.php:100-112),
// a remote user's own IRI, so a Coves persona moderator is off the magazine's
// host and must be kept: only the collection IRI is bound to the Group's host.
func mbinPostingRestrictedStored(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	h.serveJSONIRI(mbinPolicyGroupID, peerFixture(t, "mbin-1.11.0", "actor_group_posting_restricted.json"))
	h.serveJSONIRI(mbinPolicyModeratorsID, peerFixture(t, "mbin-1.11.0", "collection_moderators.json"))

	_, err := h.m.EnsureCommunity(ctx, &ap.Object{ID: mbinPolicyGroupID})
	require.NoError(t, err)

	assertPostingPolicy(t, h, mbinPolicyGroupID, true,
		[]string{
			"https://mbin.test/u/owner",
			"https://coves.test/ap/actor/did:plc:mq3vt5wbx6ysk2ne4rdhf7ja",
		},
		"Mbin magazine restricted to its attributedTo collection, off-host persona kept")
}

// pylovaPostingRestrictedStored: PyLova's Group (routes.py:486-499) with
// restricted_to_mods set, and its moderators collection (routes.py:1942-1951).
func pylovaPostingRestrictedStored(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	servePeerIcons(h, "pylova.test")
	h.serveJSONIRI(pylovaPolicyGroupID, peerFixture(t, "pylova-0.3.0", "actor_group_posting_restricted.json"))
	h.serveJSONIRI(pylovaPolicyModeratorsID, peerFixture(t, "pylova-0.3.0", "collection_moderators.json"))

	_, err := h.m.EnsureCommunity(ctx, &ap.Object{ID: pylovaPolicyGroupID})
	require.NoError(t, err)

	assertPostingPolicy(t, h, pylovaPolicyGroupID, true,
		[]string{"https://pylova.test/u/bob"},
		"PyLova Group restricted to its moderators collection")
}

// pylovaPostingUnrestricted: PyLova's Group with postingRestrictedToMods
// false stores an unrestricted policy with no moderator list.
func pylovaPostingUnrestricted(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	servePeerIcons(h, "pylova.test")
	h.serveJSONIRI(pylovaPolicyGroupID, peerFixture(t, "pylova-0.3.0", "actor_group.json"))

	_, err := h.m.EnsureCommunity(ctx, &ap.Object{ID: pylovaPolicyGroupID})
	require.NoError(t, err)

	assertPostingPolicy(t, h, pylovaPolicyGroupID, false, nil, "PyLova Group open to all posters")
}

// piefedPostingGroupDocument is PieFed's actor_group.json with
// postingRestrictedToMods set to restricted.
func piefedPostingGroupDocument(t *testing.T, restricted bool) map[string]any {
	t.Helper()
	document := peerFixtureDocument(t, "piefed-1.8.8", "actor_group.json")
	document["postingRestrictedToMods"] = restricted
	return document
}

// piefedPostingPolicyRefresh: the policy is recorded whenever a Group
// document is in hand (an expired-TTL refetch, the embedded Update{Group})
// and left alone by a TTL-fresh hit, which fetches nothing.
func piefedPostingPolicyRefresh(t *testing.T) {
	// setup serves the swappable Group and the moderators collection, and
	// pins the materializer's clock to *clock.
	setup := func(t *testing.T, initiallyRestricted bool) (*harness, func(map[string]any), *time.Time) {
		h := newHarness(t)
		clock := time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC)
		h.m.now = func() time.Time { return clock }
		servePeerIcons(h, "piefed.test")
		swap := h.serveSwappable(h.iriKey(piefedPolicyGroupID), piefedPostingGroupDocument(t, initiallyRestricted))
		h.serveJSONIRI(piefedPolicyModeratorsID, peerFixture(t, "piefed-1.8.8", "collection_moderators.json"))
		return h, swap, &clock
	}

	t.Run("expired_ttl_refetch_records_restriction", func(t *testing.T) {
		h, swap, clock := setup(t, false)
		ctx := context.Background()
		_, err := h.m.EnsureCommunity(ctx, &ap.Object{ID: piefedPolicyGroupID})
		require.NoError(t, err)
		assertPostingPolicy(t, h, piefedPolicyGroupID, false, nil, "first materialized open to all")

		swap(piefedPostingGroupDocument(t, true))
		*clock = clock.Add(defaultProfileRefreshTTL + time.Hour)
		_, err = h.m.EnsureCommunity(ctx, &ap.Object{ID: piefedPolicyGroupID})
		require.NoError(t, err)

		assertPostingPolicy(t, h, piefedPolicyGroupID, true, piefedPolicyModerators,
			"the expired-TTL refetch saw the Group now restricted")
	})

	t.Run("embedded_update_group_lifts_restriction", func(t *testing.T) {
		h, _, _ := setup(t, true)
		ctx := context.Background()
		_, err := h.m.EnsureCommunity(ctx, &ap.Object{ID: piefedPolicyGroupID})
		require.NoError(t, err)
		assertPostingPolicy(t, h, piefedPolicyGroupID, true, piefedPolicyModerators,
			"precondition: first materialized restricted")

		// Update{Group} hands RefreshCommunity the signature-verified Group
		// it carried (PieFed app/shared/tasks/groups.py:67-126).
		embedded, err := ap.ParseObject(peerFixture(t, "piefed-1.8.8", "actor_group.json"))
		require.NoError(t, err)
		unrestricted := false
		embedded.PostingRestrictedToMods = &unrestricted
		_, err = h.m.RefreshCommunity(ctx, embedded)
		require.NoError(t, err)

		assertPostingPolicy(t, h, piefedPolicyGroupID, false, nil,
			"the embedded Group lifted the restriction")
	})

	t.Run("ttl_fresh_hit_keeps_policy", func(t *testing.T) {
		h, swap, _ := setup(t, true)
		ctx := context.Background()
		_, err := h.m.EnsureCommunity(ctx, &ap.Object{ID: piefedPolicyGroupID})
		require.NoError(t, err)
		assertPostingPolicy(t, h, piefedPolicyGroupID, true, piefedPolicyModerators,
			"precondition: first materialized restricted")

		// Within the TTL nothing is fetched, so the served change is not seen.
		swap(piefedPostingGroupDocument(t, false))
		_, err = h.m.EnsureCommunity(ctx, &ap.Object{ID: piefedPolicyGroupID})
		require.NoError(t, err)

		assertPostingPolicy(t, h, piefedPolicyGroupID, true, piefedPolicyModerators,
			"a TTL-fresh hit leaves the stored policy unchanged")
	})
}

// piefedPostingModeratorsUnreadable: a restricted Group whose moderator list
// cannot be read stores (true, empty), so every new post is refused until
// the next Group fetch, and the community still materializes.
func piefedPostingModeratorsUnreadable(t *testing.T) {
	t.Run("collection_404", func(t *testing.T) {
		h := newHarness(t)
		ctx := context.Background()
		servePeerIcons(h, "piefed.test")
		h.serveJSONIRI(piefedPolicyGroupID, peerFixture(t, "piefed-1.8.8", "actor_group.json"))
		// /c/tidetest/moderators is not served: the mux answers 404.

		_, err := h.m.EnsureCommunity(ctx, &ap.Object{ID: piefedPolicyGroupID})
		require.NoError(t, err)

		assertPostingPolicy(t, h, piefedPolicyGroupID, true, nil,
			"an unreadable moderators collection fails closed")
	})

	t.Run("collection_on_another_host", func(t *testing.T) {
		const offHostModeratorsID = "https://other.piefed.test/c/tidetest/moderators"
		h := newHarness(t)
		ctx := context.Background()
		servePeerIcons(h, "piefed.test")
		group := peerFixtureDocument(t, "piefed-1.8.8", "actor_group.json")
		group["moderators"] = offHostModeratorsID
		group["attributedTo"] = offHostModeratorsID
		h.serveObjectIRI(piefedPolicyGroupID, group)
		// The other host answers with a list, so only the host rule keeps it
		// out of the stored policy.
		collection := peerFixtureDocument(t, "piefed-1.8.8", "collection_moderators.json")
		collection["id"] = offHostModeratorsID
		h.serveObjectIRI(offHostModeratorsID, collection)

		_, err := h.m.EnsureCommunity(ctx, &ap.Object{ID: piefedPolicyGroupID})
		require.NoError(t, err)

		assertPostingPolicy(t, h, piefedPolicyGroupID, true, nil,
			"a moderators collection off the Group's host is not read")
	})

	t.Run("second_page_fails", func(t *testing.T) {
		const (
			pageOneID = piefedPolicyModeratorsID + "/page1"
			pageTwoID = piefedPolicyModeratorsID + "/page2"
		)
		h := newHarness(t)
		ctx := context.Background()
		servePeerIcons(h, "piefed.test")
		h.serveJSONIRI(piefedPolicyGroupID, peerFixture(t, "piefed-1.8.8", "actor_group.json"))
		h.serveObjectIRI(piefedPolicyModeratorsID, map[string]any{
			"@context":   "https://www.w3.org/ns/activitystreams",
			"type":       "OrderedCollection",
			"id":         piefedPolicyModeratorsID,
			"totalItems": 2,
			"first":      pageOneID,
		})
		h.serveObjectIRI(pageOneID, map[string]any{
			"@context":     "https://www.w3.org/ns/activitystreams",
			"type":         "OrderedCollectionPage",
			"id":           pageOneID,
			"partOf":       piefedPolicyModeratorsID,
			"orderedItems": []any{"https://piefed.test/u/bob"},
			"next":         pageTwoID,
		})
		h.mux.HandleFunc("GET "+h.iriKey(pageTwoID), func(w http.ResponseWriter, _ *http.Request) {
			http.Error(w, "server error", http.StatusInternalServerError)
		})

		_, err := h.m.EnsureCommunity(ctx, &ap.Object{ID: piefedPolicyGroupID})
		require.NoError(t, err)

		assertPostingPolicy(t, h, piefedPolicyGroupID, true, nil,
			"a collection whose second page fails is discarded, not stored partially")
	})

	t.Run("item_id_with_nul_byte", func(t *testing.T) {
		h := newHarness(t)
		ctx := context.Background()
		servePeerIcons(h, "piefed.test")
		h.serveJSONIRI(piefedPolicyGroupID, peerFixture(t, "piefed-1.8.8", "actor_group.json"))
		collection := peerFixtureDocument(t, "piefed-1.8.8", "collection_moderators.json")
		collection["orderedItems"] = []any{"https://piefed.test/u/\x00bob"}
		h.serveObjectIRI(piefedPolicyModeratorsID, collection)

		_, err := h.m.EnsureCommunity(ctx, &ap.Object{ID: piefedPolicyGroupID})
		require.NoError(t, err)

		assertPostingPolicy(t, h, piefedPolicyGroupID, true, nil,
			"a moderator id holding a NUL byte makes the list unreadable")
	})

	t.Run("server_error_keeps_stored_moderators", func(t *testing.T) {
		h := newHarness(t)
		ctx := context.Background()
		clock := time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC)
		h.m.now = func() time.Time { return clock }
		servePeerIcons(h, "piefed.test")
		h.serveJSONIRI(piefedPolicyGroupID, peerFixture(t, "piefed-1.8.8", "actor_group.json"))
		collection := peerFixture(t, "piefed-1.8.8", "collection_moderators.json")
		var failing atomic.Bool
		h.mux.HandleFunc("GET "+h.iriKey(piefedPolicyModeratorsID), func(w http.ResponseWriter, _ *http.Request) {
			if failing.Load() {
				http.Error(w, "server error", http.StatusInternalServerError)
				return
			}
			w.Header().Set("Content-Type", ap.ContentTypeActivityJSON)
			_, _ = w.Write(collection)
		})

		_, err := h.m.EnsureCommunity(ctx, &ap.Object{ID: piefedPolicyGroupID})
		require.NoError(t, err)
		assertPostingPolicy(t, h, piefedPolicyGroupID, true, piefedPolicyModerators,
			"precondition: first materialized with its moderators")

		failing.Store(true)
		clock = clock.Add(defaultProfileRefreshTTL + time.Hour)
		_, err = h.m.EnsureCommunity(ctx, &ap.Object{ID: piefedPolicyGroupID})
		require.NoError(t, err)

		assertPostingPolicy(t, h, piefedPolicyGroupID, true, piefedPolicyModerators,
			"a failed re-read keeps the moderator list stored last time")
	})
}

// piefedPostingPolicyActorPath: a Group reached as an attributedTo
// reference is bridged by EnsureActor, which reads its document too, so the
// policy is recorded on that path as well.
func piefedPostingPolicyActorPath(t *testing.T) {
	setup := func(t *testing.T, initiallyRestricted bool) (*harness, func(map[string]any), *time.Time) {
		h := newHarness(t)
		clock := time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC)
		h.m.now = func() time.Time { return clock }
		servePeerIcons(h, "piefed.test")
		swap := h.serveSwappable(h.iriKey(piefedPolicyGroupID), piefedPostingGroupDocument(t, initiallyRestricted))
		h.serveJSONIRI(piefedPolicyModeratorsID, peerFixture(t, "piefed-1.8.8", "collection_moderators.json"))
		return h, swap, &clock
	}

	t.Run("ensure_actor_then_subscribe_records_restriction", func(t *testing.T) {
		h, _, _ := setup(t, true)
		ctx := context.Background()
		_, err := h.m.EnsureActor(ctx, &ap.Object{ID: piefedPolicyGroupID})
		require.NoError(t, err)

		// Same clock: the Group's profile is TTL-fresh, but no communities
		// row exists yet.
		_, err = h.m.EnsureCommunity(ctx, &ap.Object{ID: piefedPolicyGroupID})
		require.NoError(t, err)

		assertPostingPolicy(t, h, piefedPolicyGroupID, true, piefedPolicyModerators,
			"a community first bridged through EnsureActor records its restriction")
	})

	t.Run("refresh_actor_lifts_restriction", func(t *testing.T) {
		h, swap, _ := setup(t, true)
		ctx := context.Background()
		_, err := h.m.EnsureCommunity(ctx, &ap.Object{ID: piefedPolicyGroupID})
		require.NoError(t, err)
		assertPostingPolicy(t, h, piefedPolicyGroupID, true, piefedPolicyModerators,
			"precondition: first materialized restricted")

		swap(piefedPostingGroupDocument(t, false))
		_, err = h.m.RefreshActor(ctx, &ap.Object{ID: piefedPolicyGroupID})
		require.NoError(t, err)

		assertPostingPolicy(t, h, piefedPolicyGroupID, false, nil,
			"an actor-path refresh of the Group records its lifted restriction")
	})
}

// piefedPostingPolicyRecordingFailure: a moderators fetch cancelled with
// the delivery fails EnsureCommunity, and an ordinary retry at the same
// clock fetches the Group again and records the policy, so the failure does
// not leave the default open policy for the profile TTL.
func piefedPostingPolicyRecordingFailure(t *testing.T) {
	h := newHarness(t)
	clock := time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC)
	h.m.now = func() time.Time { return clock }
	servePeerIcons(h, "piefed.test")
	h.serveJSONIRI(piefedPolicyGroupID, peerFixture(t, "piefed-1.8.8", "actor_group.json"))
	collection := peerFixture(t, "piefed-1.8.8", "collection_moderators.json")
	deliveryCtx, cancelDelivery := context.WithCancel(context.Background())
	defer cancelDelivery()
	var cancelled atomic.Bool
	h.mux.HandleFunc("GET "+h.iriKey(piefedPolicyModeratorsID), func(w http.ResponseWriter, _ *http.Request) {
		if cancelled.CompareAndSwap(false, true) {
			// The delivery is cancelled while this fetch is in flight.
			cancelDelivery()
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", ap.ContentTypeActivityJSON)
		_, _ = w.Write(collection)
	})

	_, err := h.m.EnsureCommunity(deliveryCtx, &ap.Object{ID: piefedPolicyGroupID})
	require.Error(t, err, "a delivery cancelled during the moderators fetch fails")

	_, err = h.m.EnsureCommunity(context.Background(), &ap.Object{ID: piefedPolicyGroupID})
	require.NoError(t, err)

	assertPostingPolicy(t, h, piefedPolicyGroupID, true, piefedPolicyModerators,
		"the retry refetched the Group and recorded its policy")
}

// upsertFailingCommunities fails the next UpsertCommunity once failNext is
// set, and passes every other call through.
type upsertFailingCommunities struct {
	store.Communities
	failNext atomic.Bool
}

func (c *upsertFailingCommunities) UpsertCommunity(ctx context.Context, community store.Community) (*store.Community, error) {
	if c.failNext.CompareAndSwap(true, false) {
		return nil, errors.New("injected upsert failure")
	}
	return c.Communities.UpsertCommunity(ctx, community)
}

// piefedPostingPolicyUpsertFailure: an existing community whose Group turned
// restricted is refetched after the TTL, and the communities upsert fails.
// An ordinary retry at the same clock fetches the Group again and records
// the policy, so the failure does not leave the old open policy for the
// profile TTL.
func piefedPostingPolicyUpsertFailure(t *testing.T) {
	h := newHarness(t)
	clock := time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC)
	h.m.now = func() time.Time { return clock }
	communities := &upsertFailingCommunities{Communities: h.m.communities}
	h.m.communities = communities
	servePeerIcons(h, "piefed.test")
	swap := h.serveSwappable(h.iriKey(piefedPolicyGroupID), piefedPostingGroupDocument(t, false))
	h.serveJSONIRI(piefedPolicyModeratorsID, peerFixture(t, "piefed-1.8.8", "collection_moderators.json"))
	ctx := context.Background()

	_, err := h.m.EnsureCommunity(ctx, &ap.Object{ID: piefedPolicyGroupID})
	require.NoError(t, err)
	assertPostingPolicy(t, h, piefedPolicyGroupID, false, nil, "precondition: first materialized open to all")

	swap(piefedPostingGroupDocument(t, true))
	clock = clock.Add(defaultProfileRefreshTTL + time.Hour)
	communities.failNext.Store(true)
	_, err = h.m.EnsureCommunity(ctx, &ap.Object{ID: piefedPolicyGroupID})
	require.Error(t, err, "the failed communities upsert fails EnsureCommunity")

	_, err = h.m.EnsureCommunity(ctx, &ap.Object{ID: piefedPolicyGroupID})
	require.NoError(t, err)

	assertPostingPolicy(t, h, piefedPolicyGroupID, true, piefedPolicyModerators,
		"the retry refetched the Group and recorded its policy")
}
