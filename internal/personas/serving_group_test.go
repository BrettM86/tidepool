package personas

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/errors"
	"tidepool/internal/store"
)

// TestServeGroupActor_RedirectDocumentAndCollections: with the switch on, a
// hosted community's Group actor URL redirects a browser to the community's
// Coves page, serves the Group to an ActivityPub client, and every collection
// the document names answers with its own URL as id.
func TestServeGroupActor_RedirectDocumentAndCollections(t *testing.T) {
	database := personasTestDB(t)
	cleanupModerationPerson(t, database)
	ctx := t.Context()

	svc, _ := newFederationService(t, database, true)
	_, err := svc.EnsureModerationPerson(ctx)
	require.NoError(t, err)

	group := insertTestGroup(t, database, "tech")
	require.NoError(t, store.NewHostedCommunities(database).Upsert(ctx, store.HostedCommunity{
		DID:        group.DID,
		ActorID:    group.ActorID,
		Name:       "tech",
		Handle:     "c-tech.coves.social",
		Visibility: "public",
	}))
	t.Cleanup(func() {
		_, _ = database.ExecContext(context.Background(), `DELETE FROM hosted_communities WHERE did = $1`, group.DID)
	})

	t.Run("html redirects to the Coves community page", func(t *testing.T) {
		rec := serveOnUserOrigin(svc, http.MethodGet, actorPath(group.DID),
			http.Header{"Accept": {"text/html"}})
		require.Equal(t, http.StatusFound, rec.Code, "body: %s", rec.Body.String())
		assert.Equal(t, "https://coves.social/c/c-tech.coves.social", rec.Header().Get("Location"))
	})

	rec := serveOnUserOrigin(svc, http.MethodGet, actorPath(group.DID),
		http.Header{"Accept": {"application/activity+json"}})
	require.Equal(t, http.StatusOK, rec.Code, "body: %s", rec.Body.String())
	var doc map[string]any
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &doc))
	require.Equal(t, "Group", doc["type"])

	for _, tc := range []struct {
		field      string
		wantURL    string
		wantType   string
		wantTotal  any
		wantMember string
		// wantEmptyItems: the collection carries items as an empty JSON
		// array. Lemmy's GroupFollowers declares items with no serde default,
		// so a followers collection without it is never read.
		wantEmptyItems bool
	}{
		{field: "outbox", wantURL: group.ActorID + "/outbox", wantType: "OrderedCollection", wantTotal: float64(0)},
		{field: "featured", wantURL: group.ActorID + "/featured", wantType: "OrderedCollection", wantTotal: float64(0)},
		{field: "followers", wantURL: group.ActorID + "/followers", wantType: "Collection", wantEmptyItems: true},
		{
			field: "attributedTo", wantURL: group.ActorID + "/moderators", wantType: "OrderedCollection",
			wantMember: "https://coves.social/ap/actor/did:tidepool:moderation",
		},
	} {
		t.Run(tc.field, func(t *testing.T) {
			collectionURL, _ := doc[tc.field].(string)
			require.Equal(t, tc.wantURL, collectionURL, "the Group names its %s collection", tc.field)

			rec := serveOnUserOrigin(svc, http.MethodGet, mustPath(t, collectionURL),
				http.Header{"Accept": {"application/activity+json"}})
			require.Equal(t, http.StatusOK, rec.Code, "body: %s", rec.Body.String())
			var collection map[string]any
			require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &collection))
			assert.Equal(t, tc.wantURL, collection["id"])
			assert.Equal(t, tc.wantType, collection["type"])
			if tc.wantTotal != nil {
				assert.Equal(t, tc.wantTotal, collection["totalItems"])
			}
			if tc.wantMember != "" {
				assert.Contains(t, collection["orderedItems"], tc.wantMember)
			}
			if tc.wantEmptyItems {
				assert.Equal(t, []any{}, collection["items"], "body: %s", rec.Body.String())
			}
		})
	}
}

// TestServeGroupActor_FederatingPredicateStates starts from a federating
// Group and breaks one input of the federating predicate at a time. Each
// breaks WebFinger discovery. A frozen, non-public or removed Group keeps its
// actor document and collections, so peers can still verify what it signed;
// a deleted Group answers 410 everywhere (its Tombstone body is owned by
// TestServeGroupActor_DeletedGroupAnswersTombstone) and the switch off 404.
func TestServeGroupActor_FederatingPredicateStates(t *testing.T) {
	database := personasTestDB(t)
	on, _ := newFederationService(t, database, true)
	off, _ := newFederationService(t, database, false)

	for _, tc := range []struct {
		name       string
		update     string
		switchOff  bool
		wantServed bool
		wantGone   bool
	}{
		{name: "not public", update: `UPDATE hosted_communities SET visibility = 'private' WHERE did = $1`, wantServed: true},
		{name: "frozen", update: `UPDATE hosted_communities SET frozen_at = now() WHERE did = $1`, wantServed: true},
		{name: "removed by status", update: `UPDATE hosted_communities SET status_removed = TRUE WHERE did = $1`, wantServed: true},
		{name: "removed by label", update: `UPDATE hosted_communities SET label_removed = TRUE WHERE did = $1`, wantServed: true},
		{name: "deleted", update: `UPDATE hosted_communities SET deleted_at = now() WHERE did = $1`, wantGone: true},
		{name: "switch off", switchOff: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			group := insertFederatingTestGroup(t, database, "tech")
			svc := on
			if tc.switchOff {
				svc = off
			}

			// The unbroken row federates on the switched-on service, so
			// every 404 below is the broken input's doing.
			jrd := webfingerJRD(t, on, "acct:tech@coves.social")
			require.Len(t, selfLinks(jrd), 2, "the Group federates before the input is broken")

			if tc.update != "" {
				_, err := database.ExecContext(t.Context(), tc.update, group.DID)
				require.NoError(t, err)
			}

			_, err := store.NewHostedCommunities(database).GetFederating(t.Context(), group.DID, !tc.switchOff)
			assert.True(t, errors.IsNotFound(err), "GetFederating must refuse the row: %v", err)

			rec := serveOnUserOrigin(svc, http.MethodGet, webfingerTarget("acct:tech@coves.social"), nil)
			assert.Equal(t, http.StatusNotFound, rec.Code, "WebFinger must leave the Group out; body: %s", rec.Body.String())

			wantCode := http.StatusNotFound
			if tc.wantServed {
				wantCode = http.StatusOK
			}
			if tc.wantGone {
				wantCode = http.StatusGone
			}
			accept := http.Header{"Accept": {"application/activity+json"}}
			rec = serveOnUserOrigin(svc, http.MethodGet, actorPath(group.DID), accept)
			require.Equal(t, wantCode, rec.Code, "actor document; body: %s", rec.Body.String())
			if tc.wantServed {
				var doc map[string]any
				require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &doc))
				assert.Equal(t, "Group", doc["type"])
				key, _ := doc["publicKey"].(map[string]any)
				assert.Equal(t, group.PublicKeyPEM, key["publicKeyPem"], "the Group keeps serving its key")
			}
			for _, collection := range []string{"/followers", "/moderators", "/outbox", "/featured"} {
				rec := serveOnUserOrigin(svc, http.MethodGet, actorPath(group.DID)+collection, accept)
				assert.Equal(t, wantCode, rec.Code, "%s; body: %s", collection, rec.Body.String())
			}
		})
	}
}

// TestServeGroupActor_DeletedGroupAnswersTombstone: a deleted Group's actor
// URL and every collection answer 410 with a Tombstone, whose formerType is
// Group for the actor and the collection's type for a collection. The
// actor's Tombstone keeps the Group's public key, so peers can still verify
// the Announce of its Delete{Group} that the Group signed.
func TestServeGroupActor_DeletedGroupAnswersTombstone(t *testing.T) {
	database := personasTestDB(t)
	svc, _ := newFederationService(t, database, true)

	group := insertFederatingTestGroup(t, database, "tech")
	_, err := database.ExecContext(t.Context(),
		`UPDATE hosted_communities SET deleted_at = now() WHERE did = $1`, group.DID)
	require.NoError(t, err)

	wantActorURL := "https://coves.social/ap/actor/" + group.DID
	accept := http.Header{"Accept": {"application/activity+json"}}

	t.Run("actor", func(t *testing.T) {
		rec := serveOnUserOrigin(svc, http.MethodGet, actorPath(group.DID), accept)
		require.Equal(t, http.StatusGone, rec.Code, "body: %s", rec.Body.String())
		doc := decodeJSON(t, rec)
		assert.Equal(t, "Tombstone", doc["type"])
		assert.Equal(t, "Group", doc["formerType"])
		assert.Equal(t, wantActorURL, doc["id"])
		key, ok := doc["publicKey"].(map[string]any)
		require.True(t, ok, "the Tombstone carries a publicKey object; body: %s", rec.Body.String())
		assert.Equal(t, wantActorURL+"#main-key", key["id"])
		assert.Equal(t, "-----BEGIN PUBLIC KEY-----\nGROUP\n-----END PUBLIC KEY-----\n", key["publicKeyPem"])
	})

	for _, collection := range []string{"/outbox", "/followers", "/moderators", "/featured"} {
		t.Run(collection, func(t *testing.T) {
			rec := serveOnUserOrigin(svc, http.MethodGet, actorPath(group.DID)+collection, accept)
			require.Equal(t, http.StatusGone, rec.Code, "body: %s", rec.Body.String())
			doc := decodeJSON(t, rec)
			assert.Equal(t, "Tombstone", doc["type"])
		})
	}
}
