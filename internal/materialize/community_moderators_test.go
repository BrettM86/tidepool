package materialize

import (
	"context"
	"encoding/json"
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/errors"
)

// TestCommunityModeratorsReadsTheGroupFresh: CommunityModerators is the
// moderator-authority read ingest makes for a PieFed-family community's
// announced Delete and Undo{Delete}. It fetches the Group document at that
// moment, whatever its posting policy, and reads the collection the Group
// names in `moderators`, else in `attributedTo`. Nothing is cached: a second
// call reads the Group and the collection again.
func TestCommunityModeratorsReadsTheGroupFresh(t *testing.T) {
	const (
		otherModeratorsID = "https://pylova.test/c/gardening/mods"
		bobID             = "https://pylova.test/u/bob"
		carolID           = "https://pylova.test/u/carol"
	)
	moderatorsCollection := func(id string, items ...string) map[string]any {
		orderedItems := make([]any, 0, len(items))
		for _, item := range items {
			orderedItems = append(orderedItems, item)
		}
		return map[string]any{
			"@context":     "https://www.w3.org/ns/activitystreams",
			"type":         "OrderedCollection",
			"id":           id,
			"totalItems":   len(items),
			"orderedItems": orderedItems,
		}
	}

	t.Run("unrestricted_group_moderators", func(t *testing.T) {
		h := newHarness(t)
		group := peerFixtureDocument(t, "pylova-0.3.0", "actor_group.json")
		require.Equal(t, false, group["postingRestrictedToMods"], "precondition: the Group is unrestricted")
		delete(group, "attributedTo")
		h.serveObjectIRI(pylovaPolicyGroupID, group)
		h.serveJSONIRI(pylovaPolicyModeratorsID, peerFixture(t, "pylova-0.3.0", "collection_moderators.json"))

		moderators, err := h.m.CommunityModerators(context.Background(), pylovaPolicyGroupID)

		require.NoError(t, err)
		assert.Equal(t, []string{"https://pylova.test/u/bob"}, moderators)
	})

	t.Run("attributed_to_only", func(t *testing.T) {
		h := newHarness(t)
		group := peerFixtureDocument(t, "pylova-0.3.0", "actor_group.json")
		delete(group, "moderators")
		require.Equal(t, pylovaPolicyModeratorsID, group["attributedTo"])
		h.serveObjectIRI(pylovaPolicyGroupID, group)
		h.serveJSONIRI(pylovaPolicyModeratorsID, peerFixture(t, "pylova-0.3.0", "collection_moderators.json"))

		moderators, err := h.m.CommunityModerators(context.Background(), pylovaPolicyGroupID)

		require.NoError(t, err)
		assert.Equal(t, []string{"https://pylova.test/u/bob"}, moderators)
	})

	t.Run("moderators_wins_over_attributed_to", func(t *testing.T) {
		h := newHarness(t)
		group := peerFixtureDocument(t, "pylova-0.3.0", "actor_group.json")
		group["moderators"] = otherModeratorsID
		require.Equal(t, pylovaPolicyModeratorsID, group["attributedTo"])
		h.serveObjectIRI(pylovaPolicyGroupID, group)
		h.serveJSONIRI(pylovaPolicyModeratorsID, peerFixture(t, "pylova-0.3.0", "collection_moderators.json"))
		h.serveObjectIRI(otherModeratorsID, moderatorsCollection(otherModeratorsID, carolID))

		moderators, err := h.m.CommunityModerators(context.Background(), pylovaPolicyGroupID)

		require.NoError(t, err)
		assert.Equal(t, []string{"https://pylova.test/u/carol"}, moderators)
	})

	t.Run("each_call_reads_again", func(t *testing.T) {
		h := newHarness(t)
		ctx := context.Background()
		var groupBody, collectionBody, otherBody atomic.Pointer[map[string]any]
		serve := func(iri string, body *atomic.Pointer[map[string]any]) {
			h.mux.HandleFunc("GET "+h.iriKey(iri), func(w http.ResponseWriter, _ *http.Request) {
				doc := body.Load()
				if doc == nil {
					http.NotFound(w, nil)
					return
				}
				raw, err := json.Marshal(*doc)
				if err != nil {
					http.Error(w, err.Error(), http.StatusInternalServerError)
					return
				}
				w.Header().Set("Content-Type", ap.ContentTypeActivityJSON)
				_, _ = w.Write(raw)
			})
		}
		serve(pylovaPolicyGroupID, &groupBody)
		serve(pylovaPolicyModeratorsID, &collectionBody)
		serve(otherModeratorsID, &otherBody)
		group := peerFixtureDocument(t, "pylova-0.3.0", "actor_group.json")
		groupBody.Store(&group)
		first := moderatorsCollection(pylovaPolicyModeratorsID, bobID)
		collectionBody.Store(&first)

		moderators, err := h.m.CommunityModerators(ctx, pylovaPolicyGroupID)
		require.NoError(t, err)
		require.Equal(t, []string{"https://pylova.test/u/bob"}, moderators)

		// The collection changes: bob is dropped, carol added.
		second := moderatorsCollection(pylovaPolicyModeratorsID, carolID)
		collectionBody.Store(&second)
		moderators, err = h.m.CommunityModerators(ctx, pylovaPolicyGroupID)
		require.NoError(t, err)
		assert.Equal(t, []string{"https://pylova.test/u/carol"}, moderators,
			"a second call reads the collection again")

		// The Group changes: it now names another collection.
		moved := peerFixtureDocument(t, "pylova-0.3.0", "actor_group.json")
		moved["moderators"] = otherModeratorsID
		moved["attributedTo"] = otherModeratorsID
		groupBody.Store(&moved)
		other := moderatorsCollection(otherModeratorsID, bobID, carolID)
		otherBody.Store(&other)
		moderators, err = h.m.CommunityModerators(ctx, pylovaPolicyGroupID)
		require.NoError(t, err)
		assert.Equal(t, []string{"https://pylova.test/u/bob", "https://pylova.test/u/carol"}, moderators,
			"a third call reads the Group again and follows the collection it now names")
	})
}

// TestCommunityModeratorsBindsTheGroupToItsIRI: the moderators list decides
// moderator authority for the community at groupIRI, so the Group document
// read must be that community's. A document served at groupIRI that names
// another IRI as its id, or a redirect from groupIRI to another host's Group,
// is not the requested community: CommunityModerators returns an error, never
// the moderators the other document names.
func TestCommunityModeratorsBindsTheGroupToItsIRI(t *testing.T) {
	const (
		foreignGroupID      = "https://elsewhere.test/c/gardening"
		foreignModeratorsID = "https://elsewhere.test/c/gardening/moderators"
		malloryID           = "https://elsewhere.test/u/mallory"
	)
	foreignGroup := func(t *testing.T) map[string]any {
		group := peerFixtureDocument(t, "pylova-0.3.0", "actor_group.json")
		group["id"] = foreignGroupID
		group["moderators"] = foreignModeratorsID
		group["attributedTo"] = foreignModeratorsID
		return group
	}
	foreignModerators := map[string]any{
		"@context":     "https://www.w3.org/ns/activitystreams",
		"type":         "OrderedCollection",
		"id":           foreignModeratorsID,
		"totalItems":   1,
		"orderedItems": []any{malloryID},
	}

	t.Run("served_group_names_another_id", func(t *testing.T) {
		h := newHarness(t)
		h.serveObjectIRI(pylovaPolicyGroupID, foreignGroup(t))
		h.serveObjectIRI(foreignModeratorsID, foreignModerators)

		moderators, err := h.m.CommunityModerators(context.Background(), pylovaPolicyGroupID)

		assert.Error(t, err, "a Group document whose id is %s is not the community at %s", foreignGroupID, pylovaPolicyGroupID)
		assert.Nil(t, moderators, "no moderators list is returned for another Group")
	})

	t.Run("redirect_to_another_hosts_group", func(t *testing.T) {
		h := newHarness(t)
		h.mux.HandleFunc("GET "+h.iriKey(pylovaPolicyGroupID), func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, foreignGroupID, http.StatusFound)
		})
		h.serveObjectIRI(foreignGroupID, foreignGroup(t))
		h.serveObjectIRI(foreignModeratorsID, foreignModerators)

		moderators, err := h.m.CommunityModerators(context.Background(), pylovaPolicyGroupID)

		assert.Error(t, err, "a redirect from %s to %s does not read the requested community", pylovaPolicyGroupID, foreignGroupID)
		assert.Nil(t, moderators, "no moderators list is returned for another Group")
	})

	// The redirect target names the requested Group's id and its own-host
	// moderators collection, so the id check passes: only the authority pin
	// on the Group fetch refuses it.
	t.Run("redirect_to_another_host_naming_the_requested_id", func(t *testing.T) {
		h := newHarness(t)
		h.mux.HandleFunc("GET "+h.iriKey(pylovaPolicyGroupID), func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, foreignGroupID, http.StatusFound)
		})
		impostor := peerFixtureDocument(t, "pylova-0.3.0", "actor_group.json")
		require.Equal(t, pylovaPolicyGroupID, impostor["id"])
		require.Equal(t, pylovaPolicyModeratorsID, impostor["moderators"])
		h.serveObjectIRI(foreignGroupID, impostor)
		h.serveObjectIRI(pylovaPolicyModeratorsID, map[string]any{
			"@context":     "https://www.w3.org/ns/activitystreams",
			"type":         "OrderedCollection",
			"id":           pylovaPolicyModeratorsID,
			"totalItems":   1,
			"orderedItems": []any{malloryID},
		})

		moderators, err := h.m.CommunityModerators(context.Background(), pylovaPolicyGroupID)

		assert.Error(t, err, "a redirect from %s to %s is refused even when the document there names %s", pylovaPolicyGroupID, foreignGroupID, pylovaPolicyGroupID)
		assert.Nil(t, moderators, "no moderators list is returned through an off-host redirect")
	})
}

// TestCommunityModeratorsGroupHostGone: when the Group IRI itself answers a
// host-gone status (a CDN edge 521: origin down), CommunityModerators returns
// an error that errors.IsHostGone reports, so the caller can record the
// failure against the host.
func TestCommunityModeratorsGroupHostGone(t *testing.T) {
	h := newHarness(t)
	h.mux.HandleFunc("GET "+h.iriKey(pylovaPolicyGroupID), func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(521)
	})
	h.serveJSONIRI(pylovaPolicyModeratorsID, peerFixture(t, "pylova-0.3.0", "collection_moderators.json"))

	moderators, err := h.m.CommunityModerators(context.Background(), pylovaPolicyGroupID)

	require.Error(t, err)
	assert.True(t, errors.IsHostGone(err), "a 521 on the Group IRI is host-gone, got %v", err)
	assert.Nil(t, moderators)
}

// TestCommunityModeratorsBindsTheCollectionToTheGroup: every read of the
// moderators collection (the collection IRI, its first page and each next
// page) stays on the Group's host, and the collection document served must
// name the requested collection IRI as its id. Otherwise CommunityModerators
// returns an error and no list: another host, or another collection on the
// same host, never supplies the moderators.
func TestCommunityModeratorsBindsTheCollectionToTheGroup(t *testing.T) {
	const (
		bobID               = "https://pylova.test/u/bob"
		malloryID           = "https://elsewhere.test/u/mallory"
		foreignModeratorsID = "https://elsewhere.test/c/gardening/moderators"
		foreignPageID       = "https://elsewhere.test/c/gardening/moderators/page1"
		firstPageID         = "https://pylova.test/c/gardening/moderators/page1"
		otherModeratorsID   = "https://pylova.test/c/other/moderators"
	)
	collection := func(id string, items ...string) map[string]any {
		orderedItems := make([]any, 0, len(items))
		for _, item := range items {
			orderedItems = append(orderedItems, item)
		}
		return map[string]any{
			"@context":     "https://www.w3.org/ns/activitystreams",
			"type":         "OrderedCollection",
			"id":           id,
			"totalItems":   len(items),
			"orderedItems": orderedItems,
		}
	}
	page := func(id, partOf, next string, items ...string) map[string]any {
		orderedItems := make([]any, 0, len(items))
		for _, item := range items {
			orderedItems = append(orderedItems, item)
		}
		doc := map[string]any{
			"@context":     "https://www.w3.org/ns/activitystreams",
			"type":         "OrderedCollectionPage",
			"id":           id,
			"partOf":       partOf,
			"orderedItems": orderedItems,
		}
		if next != "" {
			doc["next"] = next
		}
		return doc
	}
	header := func(id, first string) map[string]any {
		return map[string]any{
			"@context":   "https://www.w3.org/ns/activitystreams",
			"type":       "OrderedCollection",
			"id":         id,
			"totalItems": 1,
			"first":      first,
		}
	}

	tests := []struct {
		name  string
		serve func(h *harness)
	}{
		{
			name: "collection_redirects_to_another_host",
			serve: func(h *harness) {
				h.mux.HandleFunc("GET "+h.iriKey(pylovaPolicyModeratorsID), func(w http.ResponseWriter, r *http.Request) {
					http.Redirect(w, r, foreignModeratorsID, http.StatusFound)
				})
				h.serveObjectIRI(foreignModeratorsID, collection(foreignModeratorsID, malloryID))
			},
		},
		{
			name: "first_page_on_another_host",
			serve: func(h *harness) {
				h.serveObjectIRI(pylovaPolicyModeratorsID, header(pylovaPolicyModeratorsID, foreignPageID))
				h.serveObjectIRI(foreignPageID, page(foreignPageID, pylovaPolicyModeratorsID, "", malloryID))
			},
		},
		{
			name: "next_page_on_another_host",
			serve: func(h *harness) {
				h.serveObjectIRI(pylovaPolicyModeratorsID, header(pylovaPolicyModeratorsID, firstPageID))
				h.serveObjectIRI(firstPageID, page(firstPageID, pylovaPolicyModeratorsID, foreignPageID, bobID))
				h.serveObjectIRI(foreignPageID, page(foreignPageID, pylovaPolicyModeratorsID, "", malloryID))
			},
		},
		{
			name: "served_collection_names_another_id",
			serve: func(h *harness) {
				h.serveObjectIRI(pylovaPolicyModeratorsID, collection(otherModeratorsID, malloryID))
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := newHarness(t)
			group := peerFixtureDocument(t, "pylova-0.3.0", "actor_group.json")
			require.Equal(t, pylovaPolicyModeratorsID, group["moderators"], "precondition: the Group names its own-host collection")
			h.serveObjectIRI(pylovaPolicyGroupID, group)
			tt.serve(h)

			moderators, err := h.m.CommunityModerators(context.Background(), pylovaPolicyGroupID)

			assert.Error(t, err, "the moderators list is read only from %s on the Group's host", pylovaPolicyModeratorsID)
			assert.Nil(t, moderators, "no moderators list is returned")
		})
	}
}
