package personas

import (
	"context"
	"database/sql"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/store"
)

// Task 03 (TP-03): GET /ap/activity/{hash} must stop serving a Create/Update
// whose native object was author-deleted (410 "gone", as handleObject) or taken
// down (the same AS2 Tombstone handleObject serves). The object identity comes
// from the stored outbound_activities.object_at_uri link, never from parsing
// the payload at request time. Activities without a linked object keep serving
// their stored payload verbatim.

const (
	activityHashPostCreate    = "a000000000000000000000000000000000000000000000000000000000000001"
	activityHashCommentCreate = "a000000000000000000000000000000000000000000000000000000000000002"
	activityHashPostUpdate    = "a000000000000000000000000000000000000000000000000000000000000003"
	activityHashNoObjectRow   = "a000000000000000000000000000000000000000000000000000000000000004"
	activityHashFollow        = "a000000000000000000000000000000000000000000000000000000000000005"
	activityHashAccept        = "a000000000000000000000000000000000000000000000000000000000000006"
	activityHashUndoFollow    = "a000000000000000000000000000000000000000000000000000000000000007"
	activityHashLike          = "a000000000000000000000000000000000000000000000000000000000000008"
	activityHashDislike       = "a000000000000000000000000000000000000000000000000000000000000009"
	activityHashActorUpdate   = "a00000000000000000000000000000000000000000000000000000000000000a"
	activityHashAuthorDelete  = "a00000000000000000000000000000000000000000000000000000000000000b"
	activityHashTakedownDel   = "a00000000000000000000000000000000000000000000000000000000000000c"
	activityHashMismatched    = "a00000000000000000000000000000000000000000000000000000000000000d"

	// An at-URI with no outbound_objects row behind it.
	activityMissingObjectATURI = "at://" + serveObjectDID + "/" + serveObjectCollection + "/3lznoobjectrow1"
)

func commentObjectPath() string {
	return "/ap/object/" + serveObjectDID + "/" + serveObjectCollection + "/" + serveObjectRKey
}

func postObjectPath() string {
	return "/ap/object/" + serveObjectDID + "/" + servePostCollection + "/" + servePostRKey
}

func postObjectAPID() string { return userOrigin + postObjectPath() }

// seedServedPostObject inserts the outbound_objects row for the served post.
func seedServedPostObject(t *testing.T, conn *sql.DB) {
	t.Helper()
	_, err := store.NewOutboundObjects(conn).Upsert(context.Background(), store.OutboundObject{
		ATURI:              servePostATURI,
		APObjectID:         postObjectAPID(),
		CommunityDID:       serveCommunityDID,
		CommunityAPID:      serveCommunityAPID,
		TranslatedSnapshot: servedImagePostSnapshot(t),
	})
	require.NoError(t, err, "seed the post's outbound_objects snapshot")
}

// seedLinkedActivity stores one activity with the given kind, payload and
// object link, and returns its request path plus the stored payload bytes as
// read back from the store (the payload column is JSONB, so the read-back
// bytes are what a verbatim serve writes).
func seedLinkedActivity(t *testing.T, conn *sql.DB, hash, kind, objectATURI, payloadJSON string) (string, []byte) {
	t.Helper()
	activities := store.NewOutboundActivities(conn)
	activityID := userOrigin + activityPathPrefix + hash
	inserted, err := activities.Insert(context.Background(), store.OutboundActivity{
		ActivityID:  activityID,
		ActorDID:    serveObjectDID,
		Kind:        kind,
		Payload:     []byte(payloadJSON),
		ObjectATURI: objectATURI,
	})
	require.NoError(t, err)
	require.True(t, inserted)
	stored, err := activities.Get(context.Background(), activityID)
	require.NoError(t, err)
	return activityPathPrefix + hash, stored.Payload
}

func activityPayload(hash, kind, object string) string {
	return `{"@context":"https://www.w3.org/ns/activitystreams",` +
		`"id":"` + userOrigin + activityPathPrefix + hash + `","type":"` + kind + `",` +
		`"actor":"` + userOrigin + "/ap/actor/" + serveObjectDID + `",` +
		`"object":` + object + `}`
}

func embeddedObject(apID, objectType, content string) string {
	return `{"id":"` + apID + `","type":"` + objectType + `","content":"` + content + `"}`
}

func takedownObject(t *testing.T, conn *sql.DB, atURI string) {
	t.Helper()
	// A standing takedown would leak into later tests that serve the object.
	t.Cleanup(func() { truncatePlannedTakedownTables(t, conn) })
	ctx := context.Background()
	tx, err := conn.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	_, err = store.NewOutboundTakedowns(conn).AddSourceTx(ctx, tx, atURI,
		store.TakedownSource{Kind: store.TakedownSourceRecordLabel, Key: atURI})
	require.NoError(t, err)
	require.NoError(t, tx.Commit())
}

func restoreObject(t *testing.T, conn *sql.DB, atURI string) {
	t.Helper()
	ctx := context.Background()
	tx, err := conn.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	_, err = store.NewOutboundTakedowns(conn).RemoveSourceTx(ctx, tx, atURI,
		store.TakedownSource{Kind: store.TakedownSourceRecordLabel, Key: atURI})
	require.NoError(t, err)
	require.NoError(t, tx.Commit())
}

func tombstoneObject(t *testing.T, conn *sql.DB, atURI string) {
	t.Helper()
	_, err := store.NewOutboundObjects(conn).Tombstone(context.Background(), atURI)
	require.NoError(t, err)
}

// assertServesStoredPayload asserts a 200 with the stored payload byte for byte.
func assertServesStoredPayload(t *testing.T, svc *Service, path string, stored []byte, why string) {
	t.Helper()
	rec := serveOnHost(svc, userHost, http.MethodGet, path, nil)
	require.Equal(t, http.StatusOK, rec.Code, "%s; body=%s", why, rec.Body.String())
	assert.Equal(t, ap.ContentTypeActivityJSON, rec.Header().Get("Content-Type"), why)
	assert.Equal(t, string(stored), rec.Body.String(), "%s: the stored payload byte for byte", why)
}

// B1: a linked activity whose object is author-deleted answers the plain 410
// handleObject gives for that object.
func TestServing_ActivityOfTombstonedObjectIs410(t *testing.T) {
	tests := []struct {
		name        string
		hash        string
		kind        string
		objectATURI string
		objectPath  string
		embedded    string
		takeDown    bool
	}{
		{
			name: "post Create", hash: activityHashPostCreate, kind: "Create",
			objectATURI: servePostATURI, objectPath: postObjectPath(),
			embedded: embeddedObject(postObjectAPID(), "Page", "post the author deleted"),
		},
		{
			name: "comment Create", hash: activityHashCommentCreate, kind: "Create",
			objectATURI: serveObjectATURI, objectPath: commentObjectPath(),
			embedded: embeddedObject(serveObjectAPID(), "Note", "comment the author deleted"),
		},
		{
			name: "post Update", hash: activityHashPostUpdate, kind: "Update",
			objectATURI: servePostATURI, objectPath: postObjectPath(),
			embedded: embeddedObject(postObjectAPID(), "Page", "edited post the author deleted"),
		},
		{
			name: "comment Create, object tombstoned and taken down", hash: activityHashCommentCreate, kind: "Create",
			objectATURI: serveObjectATURI, objectPath: commentObjectPath(),
			embedded: embeddedObject(serveObjectAPID(), "Note", "comment deleted and removed"),
			takeDown: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			conn := servingObjectTestDB(t)
			truncatePlannedTakedownTables(t, conn)
			svc := newServingService(t, conn)
			seedServedObject(t, conn)
			seedServedPostObject(t, conn)
			path, _ := seedLinkedActivity(t, conn, tt.hash, tt.kind, tt.objectATURI,
				activityPayload(tt.hash, tt.kind, tt.embedded))

			tombstoneObject(t, conn, tt.objectATURI)
			if tt.takeDown {
				takedownObject(t, conn, tt.objectATURI)
			}

			objectRec := serveOnHost(svc, userHost, http.MethodGet, tt.objectPath, nil)
			require.Equal(t, http.StatusGone, objectRec.Code, "precondition: the object URL answers 410")

			rec := serveOnHost(svc, userHost, http.MethodGet, path, nil)
			assert.Equal(t, http.StatusGone, rec.Code,
				"an activity whose linked object was author-deleted must answer 410; body=%s", rec.Body.String())
			assert.Equal(t, "gone\n", rec.Body.String(), "the plain 410 body, not a Tombstone document")
			assert.Equal(t, objectRec.Body.String(), rec.Body.String(),
				"the same body GET /ap/object/... gives for that object")
		})
	}
}

// B1 (guard): a link naming an at-URI with no outbound_objects row is not a
// deletion.
func TestServing_ActivityLinkedToMissingObjectServesPayload(t *testing.T) {
	conn := servingObjectTestDB(t)
	truncatePlannedTakedownTables(t, conn)
	svc := newServingService(t, conn)
	path, stored := seedLinkedActivity(t, conn, activityHashNoObjectRow, "Create", activityMissingObjectATURI,
		activityPayload(activityHashNoObjectRow, "Create",
			embeddedObject(userOrigin+"/ap/object/"+serveObjectDID+"/"+serveObjectCollection+"/3lznoobjectrow1",
				"Note", "object row never written")))

	assertServesStoredPayload(t, svc, path, stored, "a missing outbound object row is not a deletion")
}

// B2: a linked activity whose object is taken down answers exactly what the
// object URL answers; a restore brings the stored payload back.
func TestServing_ActivityOfTakenDownObjectMatchesObjectTombstone(t *testing.T) {
	tests := []struct {
		name        string
		hash        string
		kind        string
		objectATURI string
		objectPath  string
		embedded    string
	}{
		{
			name: "post Create", hash: activityHashPostCreate, kind: "Create",
			objectATURI: servePostATURI, objectPath: postObjectPath(),
			embedded: embeddedObject(postObjectAPID(), "Page", "post under takedown"),
		},
		{
			name: "comment Create", hash: activityHashCommentCreate, kind: "Create",
			objectATURI: serveObjectATURI, objectPath: commentObjectPath(),
			embedded: embeddedObject(serveObjectAPID(), "Note", "comment under takedown"),
		},
		{
			name: "post Update", hash: activityHashPostUpdate, kind: "Update",
			objectATURI: servePostATURI, objectPath: postObjectPath(),
			embedded: embeddedObject(postObjectAPID(), "Page", "edited post under takedown"),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			conn := servingObjectTestDB(t)
			truncatePlannedTakedownTables(t, conn)
			svc := newServingService(t, conn)
			seedServedObject(t, conn)
			seedServedPostObject(t, conn)
			path, stored := seedLinkedActivity(t, conn, tt.hash, tt.kind, tt.objectATURI,
				activityPayload(tt.hash, tt.kind, tt.embedded))

			takedownObject(t, conn, tt.objectATURI)

			objectRec := serveOnHost(svc, userHost, http.MethodGet, tt.objectPath, nil)
			require.Equal(t, http.StatusGone, objectRec.Code, "precondition: the object URL answers its Tombstone")

			rec := serveOnHost(svc, userHost, http.MethodGet, path, nil)
			assert.Equal(t, objectRec.Code, rec.Code,
				"a taken-down object's activity answers the object URL's status; body=%s", rec.Body.String())
			assert.Equal(t, objectRec.Header().Get("Content-Type"), rec.Header().Get("Content-Type"),
				"and its Content-Type")
			assert.Equal(t, objectRec.Body.String(), rec.Body.String(),
				"and the identical AS2 Tombstone body")

			restoreObject(t, conn, tt.objectATURI)
			assertServesStoredPayload(t, svc, path, stored, "a restored object's activity serves again")
		})
	}
}

// B3: the withdrawn-author check runs before the takedown check.
func TestServing_ActivityOfWithdrawnAuthorAndTakenDownObjectIsPlain410(t *testing.T) {
	conn := servingObjectTestDB(t)
	truncatePlannedTakedownTables(t, conn)
	svc := newServingService(t, conn)
	seedServingAuthor(t, svc)
	seedServedObject(t, conn)
	path, _ := seedLinkedActivity(t, conn, activityHashCommentCreate, "Create", serveObjectATURI,
		activityPayload(activityHashCommentCreate, "Create",
			embeddedObject(serveObjectAPID(), "Note", "withdrawn and removed")))

	takedownObject(t, conn, serveObjectATURI)
	require.NoError(t, store.NewAPActors(conn).Tombstone(context.Background(), serveObjectDID),
		"withdraw the author identity, as the destructive tier does")

	rec := serveOnHost(svc, userHost, http.MethodGet, path, nil)
	assert.Equal(t, http.StatusGone, rec.Code, "body=%s", rec.Body.String())
	assert.Equal(t, "gone\n", rec.Body.String(),
		"a withdrawn author's activity answers the plain 410, not the takedown Tombstone")
}

// B4 (guard): activities with no linked object serve their payload unchanged,
// even when the object they name is taken down.
func TestServing_UnlinkedActivityKindsServePayload(t *testing.T) {
	remoteActor := `"https://lemmy.world/u/alice"`
	tests := []struct {
		name   string
		hash   string
		kind   string
		object string
	}{
		{name: "Follow", hash: activityHashFollow, kind: "Follow", object: `"` + serveCommunityAPID + `"`},
		{name: "Accept", hash: activityHashAccept, kind: "Accept",
			object: `{"id":"https://lemmy.world/activities/follow/1","type":"Follow","actor":` + remoteActor + `}`},
		{name: "Undo Follow", hash: activityHashUndoFollow, kind: "Undo",
			object: `{"id":"` + userOrigin + activityPathPrefix + activityHashFollow + `","type":"Follow","object":"` + serveCommunityAPID + `"}`},
		{name: "Like", hash: activityHashLike, kind: "Like", object: `"` + postObjectAPID() + `"`},
		{name: "Dislike", hash: activityHashDislike, kind: "Dislike", object: `"` + serveObjectAPID() + `"`},
		{name: "actor Update", hash: activityHashActorUpdate, kind: "Update",
			object: `{"id":"` + userOrigin + "/ap/actor/" + serveObjectDID + `","type":"Person","name":"Served Author"}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			conn := servingObjectTestDB(t)
			truncatePlannedTakedownTables(t, conn)
			svc := newServingService(t, conn)
			seedServedObject(t, conn)
			seedServedPostObject(t, conn)
			takedownObject(t, conn, servePostATURI)
			takedownObject(t, conn, serveObjectATURI)
			path, stored := seedLinkedActivity(t, conn, tt.hash, tt.kind, "",
				activityPayload(tt.hash, tt.kind, tt.object))

			assertServesStoredPayload(t, svc, path, stored, tt.name+" has no linked object and serves unchanged")
		})
	}
}

// B5 (guard): the Delete activities that announce a deletion or takedown keep
// serving their stored payload.
func TestServing_DeleteActivitiesOfGoneObjectsServePayload(t *testing.T) {
	tests := []struct {
		name       string
		hash       string
		objectAPID string
		makeGone   func(t *testing.T, conn *sql.DB)
	}{
		{
			name: "author Delete of a tombstoned comment", hash: activityHashAuthorDelete,
			objectAPID: serveObjectAPID(),
			makeGone:   func(t *testing.T, conn *sql.DB) { tombstoneObject(t, conn, serveObjectATURI) },
		},
		{
			name: "takedown Delete of a removed post", hash: activityHashTakedownDel,
			objectAPID: postObjectAPID(),
			makeGone:   func(t *testing.T, conn *sql.DB) { takedownObject(t, conn, servePostATURI) },
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			conn := servingObjectTestDB(t)
			truncatePlannedTakedownTables(t, conn)
			svc := newServingService(t, conn)
			seedServedObject(t, conn)
			seedServedPostObject(t, conn)
			path, stored := seedLinkedActivity(t, conn, tt.hash, "Delete", "",
				activityPayload(tt.hash, "Delete", `{"id":"`+tt.objectAPID+`","type":"Tombstone"}`))

			tt.makeGone(t, conn)

			assertServesStoredPayload(t, svc, path, stored, tt.name+" keeps serving")
		})
	}
}

// B6 (guard): the object identity is the stored link, not the payload. A Create
// linked to a live comment whose payload embeds a taken-down post's id serves.
func TestServing_ActivityUsesStoredLinkNotPayloadObjectID(t *testing.T) {
	conn := servingObjectTestDB(t)
	truncatePlannedTakedownTables(t, conn)
	svc := newServingService(t, conn)
	seedServedObject(t, conn)
	seedServedPostObject(t, conn)
	takedownObject(t, conn, servePostATURI)
	path, stored := seedLinkedActivity(t, conn, activityHashMismatched, "Create", serveObjectATURI,
		activityPayload(activityHashMismatched, "Create",
			embeddedObject(postObjectAPID(), "Page", "payload names the removed post")))

	assertServesStoredPayload(t, svc, path, stored,
		"the linked object is live, so the activity serves; the payload's object.id is not read")
}
