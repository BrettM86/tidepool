package ingest

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/store"
)

// TestCanonicalGroupIRIKeepsGivenIRI: a subscribe with a mixed-case Group IRI
// adopts the lowercase IRI only when it serves the same actor (same id, same
// key). When the lowercase IRI is missing or serves a different actor the
// bridge stores and follows the IRI as given, and logs why. A transient
// failure fetching the lowercase IRI fails the subscribe instead, so a later
// sweep retries rather than minting the community under the wrong IRI.
func TestCanonicalGroupIRIKeepsGivenIRI(t *testing.T) {
	cases := []struct {
		name string
		// serveLowered serves (or leaves unserved) /c/tidetest; givenKey is
		// the key /c/TideTest is served with.
		serveLowered func(t *testing.T, h *harness, givenKey *remoteActor)
		level, msg   string
		fields       map[string]string
	}{
		{
			name:         "lowercase not found",
			serveLowered: func(*testing.T, *harness, *remoteActor) {},
			level:        "INFO",
			msg:          "canonical group IRI: lowercase IRI not found; keeping as given",
		},
		{
			name: "lowercase Group has a different key",
			serveLowered: func(t *testing.T, h *harness, _ *remoteActor) {
				other, err := ap.GenerateRSAKey()
				require.NoError(t, err)
				h.serveActorDoc(piefedGroupID, piefedFixture(t, "actor_group.json"), &other.PublicKey)
			},
			level: "WARN",
			msg:   "canonical group IRI: lowercase actor has a different key; keeping as given",
		},
		{
			name: "lowercase Group has a different id",
			serveLowered: func(t *testing.T, h *harness, given *remoteActor) {
				doc := piefedFixture(t, "actor_group.json")
				h.serveActorDoc(piefedGroupID, doc, &given.key.PublicKey)
				doc["id"] = "https://piefed.test/c/tidetest-other"
				h.serveObject(urlPath(t, piefedGroupID), doc)
			},
			level:  "WARN",
			msg:    "canonical group IRI: lowercase actor has a different id; keeping as given",
			fields: map[string]string{"lowered_id": "https://piefed.test/c/tidetest-other"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			servePeerMedia(h, piefedPeer)
			given := h.newRemoteActor(piefedMixedCaseGroupID, piefedMixedCaseGroup(t))
			tc.serveLowered(t, h, given)

			subscribePeerAdmin(t, h, piefedMixedCaseGroupID)

			community, err := h.communities.GetByAPGroupID(context.Background(), piefedMixedCaseGroupID)
			require.NoError(t, err, "the community is stored under the IRI as given")
			assert.Equal(t, piefedMixedCaseGroupID, community.APGroupID)
			assert.Equal(t, store.FollowStatePending, community.FollowState)

			h.mu.Lock()
			require.NotEmpty(t, h.inboxLog, "subscribe must deliver a Follow")
			followRaw := h.inboxLog[len(h.inboxLog)-1]
			h.mu.Unlock()
			follow, err := ap.ParseObject(followRaw)
			require.NoError(t, err)
			assert.Equal(t, ap.TypeFollow, follow.Type)
			require.NotNil(t, follow.Object)
			assert.Equal(t, piefedMixedCaseGroupID, follow.Object.ID, "the Follow names the IRI as given")

			fields := map[string]string{"community": piefedMixedCaseGroupID}
			for key, value := range tc.fields {
				fields[key] = value
			}
			assert.True(t, hasLogRecord(h.logs.String(), tc.level, tc.msg, fields),
				"the fall-back is logged with its reason; logs:\n%s", h.logs.String())
		})
	}

	t.Run("lowercase fetch fails transiently", func(t *testing.T) {
		h := newHarness(t)
		servePeerMedia(h, piefedPeer)
		h.newRemoteActor(piefedMixedCaseGroupID, piefedMixedCaseGroup(t))
		h.mux.HandleFunc("GET "+h.iriKey(piefedGroupID), func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusServiceUnavailable)
		})

		rec := h.adminRequest(http.MethodPost, "/admin/communities",
			map[string]any{"community": piefedMixedCaseGroupID})
		assert.Equal(t, http.StatusBadGateway, rec.Code, rec.Body.String())

		var count int
		require.NoError(t, h.db.QueryRowContext(context.Background(),
			`SELECT count(*) FROM communities WHERE instance = $1`, "piefed.test").Scan(&count))
		assert.Zero(t, count, "no community is minted under either spelling")
		h.mu.Lock()
		assert.Empty(t, h.inboxLog, "no Follow is sent")
		h.mu.Unlock()
		assert.True(t, hasLogRecord(h.logs.String(), "ERROR", "subscribe: canonicalize group IRI",
			map[string]string{"community": piefedMixedCaseGroupID}),
			"the failure is logged; logs:\n%s", h.logs.String())
	})
}

// TestCanonicalGroupIRINeedsAPublicKey: a given Group whose PEM is empty, or
// was cleared for being over the 8192-byte cap, matches no lowercase Group.
func TestCanonicalGroupIRINeedsAPublicKey(t *testing.T) {
	for _, tc := range []struct {
		name, givenPEM, loweredPEM string
	}{
		{name: "different keys, both over the cap", givenPEM: strings.Repeat("a", 8193), loweredPEM: strings.Repeat("b", 8193)},
		{name: "given over the cap, lowercase empty", givenPEM: strings.Repeat("a", 8193)},
		{name: "both empty"},
		{name: "given only whitespace, lowercase empty", givenPEM: " \n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			for iri, pem := range map[string]string{piefedMixedCaseGroupID: tc.givenPEM, piefedGroupID: tc.loweredPEM} {
				doc := piefedMixedCaseGroup(t)
				doc["id"] = iri
				doc["publicKey"] = map[string]any{"id": iri + "#main-key", "owner": iri, "publicKeyPem": pem}
				h.serveObjectIRI(iri, doc)
			}

			got, err := h.admin.canonicalGroupIRI(context.Background(), piefedMixedCaseGroupID)

			require.NoError(t, err)
			assert.Equal(t, piefedMixedCaseGroupID, got, "the IRI is kept as given")
			assert.True(t, hasLogRecord(h.logs.String(), "WARN",
				"canonical group IRI: given actor has no usable public key; keeping as given",
				map[string]string{"community": piefedMixedCaseGroupID}), "logs:\n%s", h.logs.String())
		})
	}
}

// subscribeMixedCaseAccepted subscribes with /c/TideTest to a PieFed fake
// that serves both spellings with one key and Accepts the Follow, so the
// community is stored and accepted under the lowercase /c/tidetest.
func subscribeMixedCaseAccepted(t *testing.T, h *harness) *peerFollowFake {
	t.Helper()
	fake := newPeerFollowFake(t, h, piefedPeer)
	h.serveActorDoc(piefedMixedCaseGroupID, piefedMixedCaseGroup(t), &fake.group.key.PublicKey)
	subscribePeerAdmin(t, h, piefedMixedCaseGroupID)
	fake.assertNoErrors(t)
	requireFollowState(t, h, piefedGroupID, store.FollowStateAccepted, "the community is accepted under the lowercase IRI")
	return fake
}

// TestMixedCaseIRIAdminLookups: the admin endpoints that act on a bridged
// community find it when the operator names it with the same mixed-case IRI
// that subscribed it, although the row is stored under the lowercase IRI.
func TestMixedCaseIRIAdminLookups(t *testing.T) {
	t.Run("unsubscribe", func(t *testing.T) {
		h := newHarness(t)
		fake := subscribeMixedCaseAccepted(t, h)

		rec := h.adminRequest(http.MethodDelete, "/admin/communities",
			map[string]any{"community": piefedMixedCaseGroupID})
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		requireFollowState(t, h, piefedGroupID, store.FollowStateNone, "unsubscribe clears the stored row")

		fake.mu.Lock()
		last := fake.received[len(fake.received)-1]
		fake.mu.Unlock()
		assert.Equal(t, "Undo", last["type"])
		inner, ok := last["object"].(map[string]any)
		require.True(t, ok, "the Undo embeds the Follow")
		assert.Equal(t, piefedGroupID, inner["object"], "the Undo names the stored IRI")
	})

	t.Run("backfill", func(t *testing.T) {
		h := newHarness(t)
		subscribeMixedCaseAccepted(t, h)
		before := h.backfills.count()

		rec := h.adminRequest(http.MethodPost, "/admin/communities/backfill",
			map[string]any{"community": piefedMixedCaseGroupID})
		require.Equal(t, http.StatusAccepted, rec.Code, rec.Body.String())
		h.backfills.mu.Lock()
		triggers := append([]string(nil), h.backfills.triggers...)
		h.backfills.mu.Unlock()
		require.Len(t, triggers, before+1, "the backfill is triggered")
		assert.Equal(t, piefedGroupID, triggers[len(triggers)-1], "for the stored community")
	})

	t.Run("refresh-profile", func(t *testing.T) {
		h := newHarness(t)
		subscribeMixedCaseAccepted(t, h)

		rec := h.adminRequest(http.MethodPost, "/admin/communities/refresh-profile",
			map[string]any{"community": piefedMixedCaseGroupID})
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		var count int
		require.NoError(t, h.db.QueryRowContext(context.Background(),
			`SELECT count(*) FROM communities WHERE instance = $1`, "piefed.test").Scan(&count))
		assert.Equal(t, 1, count, "the refresh does not mint a second community")
	})
}
