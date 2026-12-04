package outbound

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/consume"
	"tidepool/internal/identity"
	"tidepool/internal/personas"
	"tidepool/internal/store"
	"tidepool/internal/testutil"
)

// noHandleLookups satisfies the dispatcher's required resolver. The commenter
// is minted up front, so a lookup here means the test world is wrong.
type noHandleLookups struct{}

func (noHandleLookups) ResolveDIDHandle(context.Context, string) (string, error) {
	return "", errors.New("no handle lookups in this test: the commenter is already minted")
}

// Task 04, comment wiring: an edit federated from a Jetstream frame carries
// `updated`, taken from the frame's time_us when the rev is not a TID, and the
// served object carries the same value. Driven through the REAL dispatcher and
// the REAL enqueuer, because the dispatcher is what copies time_us onto the
// commit and the comment snapshot is written there.
func TestCommentEditFromJetstreamFederatesAndServesUpdated(t *testing.T) {
	ctx := context.Background()
	dispatcher, commentEvent, served, storedObject := commentEditWorld(t)

	// 3mzakfuhe222b = 2026-11-01T10:00:00Z; time_us 1793527200000000 is the same instant.
	require.NoError(t, dispatcher.HandleEvent(ctx,
		commentEvent("create", "3mzakfuhe222b", outCommentCID, "first reply", 1_793_527_200_000_000)))
	assert.NotContains(t, storedObject("Create"), "updated", "a Create{Note} carries no updated")
	assert.NotContains(t, served(), "updated", "before any edit the served Note carries no updated")

	// The edit's rev is not a TID (and sorts after the create's), so updated is
	// the frame's time_us: 1793527560500000 = 2026-11-01T10:06:00.5Z.
	require.NoError(t, dispatcher.HandleEvent(ctx,
		commentEvent("update", "zz-not-a-tid", outRootCID, "edited reply", 1_793_527_560_500_000)))
	update := storedObject("Update")
	assert.Equal(t, "2026-11-01T10:06:00.5Z", update["updated"],
		"the Update{Note} carries the frame's time_us as updated")
	assert.Equal(t, "2026-11-01T10:00:00Z", update["published"], "published stays the record's createdAt")
	assert.Equal(t, "2026-11-01T10:06:00.5Z", served()["updated"],
		"the served Note carries the same updated as the delivered Update{Note}")
}

// Lemmy 0.19.20 applies an Update only when its `updated` is strictly later
// than the copy it holds. A client whose clock runs behind the record's
// createdAt (2026-11-01T10:00:00Z) produces edit revs that all precede it, so
// each successive Update{Note} must still carry a strictly later updated, and
// the served Note must match the last one delivered.
func TestCommentEditsWithRevsBeforeCreatedAtFederateStrictlyLaterUpdated(t *testing.T) {
	ctx := context.Background()
	dispatcher, commentEvent, served, storedObject := commentEditWorld(t)

	// 3mzakcbzak22b = 2026-11-01T09:58:00Z
	require.NoError(t, dispatcher.HandleEvent(ctx,
		commentEvent("create", "3mzakcbzak22b", outCommentCID, "first reply", 1_793_527_200_000_000)))
	assert.NotContains(t, storedObject("Create"), "updated", "a Create{Note} carries no updated")

	// 3mzake3acc22b = 2026-11-01T09:59:00Z, before createdAt.
	require.NoError(t, dispatcher.HandleEvent(ctx,
		commentEvent("update", "3mzake3acc22b", outRootCID, "edited reply", 1_793_527_560_500_000)))
	assert.Equal(t, "2026-11-01T10:00:00.001Z", storedObject("Update")["updated"],
		"edit 1: the Update{Note} carries createdAt + 1ms")
	assert.Equal(t, "2026-11-01T10:00:00.001Z", served()["updated"],
		"edit 1: the served Note carries the same updated as the delivered Update{Note}")

	// 3mzakextt622b = 2026-11-01T09:59:30Z, after edit 1's rev but still before createdAt.
	require.NoError(t, dispatcher.HandleEvent(ctx,
		commentEvent("update", "3mzakextt622b", outCommentCID, "edited again", 1_793_527_560_500_001)))
	assert.Equal(t, "2026-11-01T10:00:00.002Z", storedObject("Update")["updated"],
		"edit 2: the Update{Note} carries an updated strictly later than edit 1's")
	assert.Equal(t, "2026-11-01T10:00:00.002Z", served()["updated"],
		"edit 2: the served Note carries the same updated as the delivered Update{Note}")
}

// commentEditWorld wires the REAL dispatcher and enqueuer for one comment on
// an accepted parent. storedObject returns the inner object of the single
// activity of that kind enqueued since its last call for that kind.
func commentEditWorld(t *testing.T) (
	*consume.Dispatcher,
	func(op, rev, cid, content string, timeUS int64) *consume.JetstreamEvent,
	func() map[string]any,
	func(kind string) map[string]any,
) {
	t.Helper()
	conn := outboundAcceptanceDB(t)
	testutil.Truncate(t, conn,
		"ap_objects", "federation_prefs", "jetstream_record_revs", "jetstream_dead_letters",
		"object_moderation", "community_bans", "outbound_votes")
	ctx := context.Background()

	custodian, err := identity.NewCustodian(outKEK)
	require.NoError(t, err)
	svc, err := personas.New(personas.Options{DB: conn, Custodian: custodian, UserOrigin: outUserOrigin})
	require.NoError(t, err)
	_, err = svc.CreateActorForDID(ctx, outCommenterDID, outCommenterHandle)
	require.NoError(t, err)
	seedAcceptedParent(t, conn)

	enqueuer, err := NewEnqueuer(EnqueuerOptions{
		DB: conn, Translator: NewTranslator(outUserOrigin, ""), Inboxes: staticInbox{inbox: outSharedInbox},
		Actors: store.NewAPActors(conn), UserOrigin: outUserOrigin,
	})
	require.NoError(t, err)
	dispatcher, err := consume.NewDispatcher(consume.Options{
		DB: conn, Actors: svc, Enqueuer: enqueuer, Resolver: noHandleLookups{}, UserOrigin: outUserOrigin,
	})
	require.NoError(t, err)

	commentEvent := func(op, rev, cid, content string, timeUS int64) *consume.JetstreamEvent {
		return &consume.JetstreamEvent{
			DID: outCommenterDID, TimeUS: timeUS, Kind: "commit",
			Commit: &consume.CommitEvent{
				Rev: rev, Operation: op, Collection: "social.coves.community.comment",
				RKey: outCommentRKey, CID: cid,
				Record: map[string]any{
					"$type": "social.coves.community.comment",
					"reply": map[string]any{
						"root":   map[string]any{"uri": outRootATURI, "cid": outRootCID},
						"parent": map[string]any{"uri": outRootATURI, "cid": outRootCID},
					},
					"content":   content,
					"createdAt": "2026-11-01T10:00:00Z",
				},
			},
		}
	}
	served := func() map[string]any {
		t.Helper()
		path := "/ap/object/" + outCommenterDID + "/social.coves.community.comment/" + outCommentRKey
		req := httptest.NewRequest(http.MethodGet, outUserOrigin+path, nil)
		req.Host = outCovesHost
		rec := httptest.NewRecorder()
		svc.ServeHTTP(rec, req)
		require.Equal(t, http.StatusOK, rec.Code, "GET %s: %s", path, rec.Body.String())
		var doc map[string]any
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &doc))
		return doc
	}
	seen := map[string]bool{}
	storedObject := func(kind string) map[string]any {
		t.Helper()
		rows, err := conn.QueryContext(ctx,
			`SELECT activity_id, payload FROM outbound_activities WHERE kind = $1`, kind)
		require.NoError(t, err)
		defer rows.Close()
		var fresh [][]byte
		for rows.Next() {
			var id string
			var payload []byte
			require.NoError(t, rows.Scan(&id, &payload))
			if !seen[id] {
				seen[id] = true
				fresh = append(fresh, payload)
			}
		}
		require.NoError(t, rows.Err())
		require.Len(t, fresh, 1, "exactly one new %s{Note} must be enqueued", kind)
		var activity map[string]any
		require.NoError(t, json.Unmarshal(fresh[0], &activity))
		return asMap(t, activity["object"], kind+".object")
	}
	return dispatcher, commentEvent, served, storedObject
}
