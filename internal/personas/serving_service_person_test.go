package personas

import (
	"context"
	"database/sql"
	"encoding/json"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/store"
	"tidepool/internal/testutil"
)

// Chunk 14b: with the native community federation switch off, nothing that
// names the service moderation Person is served at /ap/activity or
// /ap/object, as its actor document is not; with the switch on it is. A
// hosted subject whose author is a bridged remote actor is never served at
// its local alias, whatever its announce state.

const (
	servicePersonActorID = "https://coves.social/ap/actor/did:tidepool:moderation"

	servicePersonGroupDID     = "did:plc:servicepersongroup000001"
	servicePersonGroupActorID = "https://coves.social/ap/actor/did:plc:servicepersongroup000001"

	servicePersonGroupUpdateHash = "b000000000000000000000000000000000000000000000000000000000000001"
	servicePersonDeleteHash      = "b000000000000000000000000000000000000000000000000000000000000002"

	servicePersonObjectRKey  = "3lzservicepn01"
	servicePersonObjectATURI = "at://did:tidepool:moderation/social.coves.community.comment/3lzservicepn01"
	servicePersonObjectPath  = "/ap/object/did:tidepool:moderation/social.coves.community.comment/3lzservicepn01"
	servicePersonObjectAPID  = "https://coves.social/ap/object/did:tidepool:moderation/social.coves.community.comment/3lzservicepn01"
)

// seedServicePerson creates the service moderation Person, as a start with
// the switch on does, and checks its actor id.
func seedServicePerson(t *testing.T, conn *sql.DB) {
	t.Helper()
	cleanupModerationPerson(t, conn)
	on := newServingServiceWith(t, conn, func(o *Options) { o.NativeCommunityFederation = true })
	actor, err := on.EnsureModerationPerson(context.Background())
	require.NoError(t, err)
	require.NotNil(t, actor)
	require.Equal(t, servicePersonActorID, actor.ActorID)
}

// seedActivityRow stores activity and returns its request path and the
// stored payload as read back (JSONB re-encodes it).
func seedActivityRow(t *testing.T, conn *sql.DB, hash string, activity store.OutboundActivity) (string, []byte) {
	t.Helper()
	activities := store.NewOutboundActivities(conn)
	activity.ActivityID = userOrigin + activityPathPrefix + hash
	inserted, err := activities.Insert(context.Background(), activity)
	require.NoError(t, err)
	require.True(t, inserted)
	stored, err := activities.Get(context.Background(), activity.ActivityID)
	require.NoError(t, err)
	return activityPathPrefix + hash, stored.Payload
}

// TestServing_ServicePersonFollowsTheSwitch: each row answers 404 with the
// switch off and is served with it on.
func TestServing_ServicePersonFollowsTheSwitch(t *testing.T) {
	for _, tc := range []struct {
		name string
		// seed stores the row and returns its path and, for an activity,
		// the stored payload the 200 serves byte for byte.
		seed func(t *testing.T, conn *sql.DB) (string, []byte)
	}{
		{
			name: "Group Announce of the service Person's Update of the Group",
			seed: func(t *testing.T, conn *sql.DB) (string, []byte) {
				return seedActivityRow(t, conn, servicePersonGroupUpdateHash, store.OutboundActivity{
					ActorDID: servicePersonGroupDID,
					Kind:     "Announce",
					Payload: []byte(`{"@context":"https://www.w3.org/ns/activitystreams",` +
						`"id":"https://coves.social/ap/activity/` + servicePersonGroupUpdateHash + `",` +
						`"type":"Announce","actor":"` + servicePersonGroupActorID + `",` +
						`"to":["https://www.w3.org/ns/activitystreams#Public"],` +
						`"cc":["` + servicePersonGroupActorID + `/followers"],` +
						`"object":{"id":"https://coves.social/ap/activity/c000000000000000000000000000000000000000000000000000000000000001",` +
						`"type":"Update","actor":"` + servicePersonActorID + `",` +
						`"to":["https://www.w3.org/ns/activitystreams#Public"],` +
						`"cc":["` + servicePersonGroupActorID + `"],"audience":"` + servicePersonGroupActorID + `",` +
						`"object":{"id":"` + servicePersonGroupActorID + `","type":"Group","name":"group"}}}`),
				})
			},
		},
		{
			name: "activity whose actor is the service Person",
			seed: func(t *testing.T, conn *sql.DB) (string, []byte) {
				return seedActivityRow(t, conn, servicePersonDeleteHash, store.OutboundActivity{
					ActorDID: ModerationPersonDID,
					Kind:     "Delete",
					Payload: []byte(`{"@context":"https://www.w3.org/ns/activitystreams",` +
						`"id":"https://coves.social/ap/activity/` + servicePersonDeleteHash + `",` +
						`"type":"Delete","actor":"` + servicePersonActorID + `",` +
						`"to":["https://www.w3.org/ns/activitystreams#Public"],` +
						`"object":"https://lemmy.test/comment/1"}`),
				})
			},
		},
		{
			name: "object under the service Person",
			seed: func(t *testing.T, conn *sql.DB) (string, []byte) {
				_, err := store.NewOutboundObjects(conn).Upsert(context.Background(), store.OutboundObject{
					ATURI:         servicePersonObjectATURI,
					APObjectID:    servicePersonObjectAPID,
					CommunityDID:  serveCommunityDID,
					CommunityAPID: serveCommunityAPID,
					TranslatedSnapshot: []byte(`{
						"atUri": "` + servicePersonObjectATURI + `",
						"collection": "social.coves.community.comment",
						"record": {"$type":"social.coves.community.comment","content":"from the service Person",
							"reply":{"root":{"uri":"at://x/y/z"},"parent":{"uri":"at://x/y/z"}}},
						"parentApId": "https://lemmy.world/post/1",
						"communityApId": "` + serveCommunityAPID + `"
					}`),
				})
				require.NoError(t, err)
				return servicePersonObjectPath, nil
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conn := servingObjectTestDB(t)
			seedServicePerson(t, conn)
			path, stored := tc.seed(t, conn)

			off := newServingServiceWith(t, conn, nil)
			rec := serveOnHost(off, userHost, http.MethodGet, path, nil)
			assert.Equal(t, http.StatusNotFound, rec.Code, "switch off: GET %s; body=%s", path, rec.Body.String())

			on := newServingServiceWith(t, conn, func(o *Options) { o.NativeCommunityFederation = true })
			if stored != nil {
				assertServesStoredPayload(t, on, path, stored, "switch on")
				return
			}
			rec = serveOnHost(on, userHost, http.MethodGet, path, nil)
			require.Equal(t, http.StatusOK, rec.Code, "switch on: GET %s; body=%s", path, rec.Body.String())
			var doc map[string]any
			require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &doc))
			assert.Equal(t, servicePersonObjectAPID, doc["id"])
		})
	}
}

const (
	remoteSubjectAuthorDID = "did:plc:remotesubjectauthor00001"
	remoteSubjectRKey      = "3lzremotesub01"
	remoteSubjectATURI     = "at://did:plc:remotesubjectauthor00001/social.coves.community.postv2/3lzremotesub01"
	remoteSubjectPath      = "/ap/object/did:plc:remotesubjectauthor00001/social.coves.community.postv2/3lzremotesub01"
)

// TestServing_RemoteAuthorHostedSubjectIsNotServedLocally: a hosted Group's
// subject written by a remote actor (a bridged actor's DID, or a subject the
// Group stored an inbound activity for) is not served at its local
// /ap/object alias, neither while announced nor once held or deleted (no
// Tombstone either: the remote origin owns the object). The row carries an
// announced object, so the native control is served 200 from the same seed.
func TestServing_RemoteAuthorHostedSubjectIsNotServedLocally(t *testing.T) {
	for _, authorship := range []struct {
		name string
		// seed marks the subject's author remote; nil leaves it native.
		seed     func(t *testing.T, conn *sql.DB)
		wantCode int
	}{
		{
			name: "bridged actor",
			seed: func(t *testing.T, conn *sql.DB) {
				_, err := conn.ExecContext(context.Background(), `
					INSERT INTO bridged_actors (ap_actor_id, actor_type, did, handle, consent_state)
					VALUES ('https://lemmy.test/u/remote', 'person', $1, 'remote.lemmy-test.tidepool.test', 'ok')`,
					remoteSubjectAuthorDID)
				require.NoError(t, err)
			},
			wantCode: http.StatusNotFound,
		},
		{
			name: "stored inbound activity",
			seed: func(t *testing.T, conn *sql.DB) {
				_, err := conn.ExecContext(context.Background(), `
					INSERT INTO stored_inbound_activities
						(activity_id, group_did, actor_id, activity_type, body, subject_uri, received_at)
					VALUES ('https://lemmy.test/activities/create/1', $1, 'https://lemmy.test/u/remote', 'Create',
						convert_to('{}', 'UTF8'), $2, now())`,
					servicePersonGroupDID, remoteSubjectATURI)
				require.NoError(t, err)
			},
			wantCode: http.StatusNotFound,
		},
		{name: "native control", wantCode: http.StatusOK},
	} {
		for _, state := range []string{"announced", "held", "deleted"} {
			if authorship.seed == nil && state != "announced" {
				continue
			}
			t.Run(authorship.name+"/"+state, func(t *testing.T) {
				conn := servingObjectTestDB(t)
				testutil.Truncate(t, conn, "bridged_actors", "hosted_communities")
				testutil.TruncateIfExists(t, conn, "group_announce_states", "stored_inbound_activities")
				ctx := context.Background()
				if authorship.seed != nil {
					authorship.seed(t, conn)
				}
				_, err := conn.ExecContext(ctx, `
					INSERT INTO hosted_communities (did, actor_id, name, visibility)
					VALUES ($1, $2, 'group', 'public')`, servicePersonGroupDID, servicePersonGroupActorID)
				require.NoError(t, err)
				announced, err := json.Marshal(map[string]any{
					"id": userOrigin + remoteSubjectPath, "type": "Page", "name": "remote subject",
					"attributedTo": "https://lemmy.test/u/remote", "audience": servicePersonGroupActorID,
				})
				require.NoError(t, err)
				_, err = conn.ExecContext(ctx, `
					INSERT INTO group_announce_states
						(group_did, subject_uri, subject_kind, author_did, acceptance_rkey, state, last_announced_cid,
						 announced_at, announced_object)
					VALUES ($1, $2, 'post', $3, $4, $5, 'bafyremotesubjectcid', now(), $6)`,
					servicePersonGroupDID, remoteSubjectATURI, remoteSubjectAuthorDID, remoteSubjectRKey, state, announced)
				require.NoError(t, err)

				on := newServingServiceWith(t, conn, func(o *Options) { o.NativeCommunityFederation = true })
				rec := serveOnHost(on, userHost, http.MethodGet, remoteSubjectPath, nil)
				assert.Equal(t, authorship.wantCode, rec.Code, "GET %s; body=%s", remoteSubjectPath, rec.Body.String())
			})
		}
	}
}

// TestServing_ServicePersonActsFailsClosed: an activity whose actor, or whose
// embedded object's actor, does not decode counts as the service Person's, so
// it is withheld with the switch off; a readable other actor is not.
func TestServing_ServicePersonActsFailsClosed(t *testing.T) {
	service := newServingServiceWith(t, servingObjectTestDB(t), nil)
	for _, tc := range []struct {
		name    string
		payload string
		want    bool
	}{
		{name: "actor not a string", payload: `{"actor":{"id":"https://lemmy.test/u/x"}}`, want: true},
		{name: "embedded actor not a string", payload: `{"actor":"https://lemmy.test/u/x","object":{"actor":5}}`, want: true},
		{name: "another actor, object by id", payload: `{"actor":"https://lemmy.test/u/x","object":"https://lemmy.test/p/1"}`},
		{name: "another actor, embedded other actor", payload: `{"actor":"https://lemmy.test/u/x","object":{"actor":"https://lemmy.test/u/y"}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := service.servicePersonActs(&store.OutboundActivity{
				ActivityID: "https://coves.social/ap/activity/x", ActorDID: "did:plc:someone", Payload: []byte(tc.payload),
			})
			assert.Equal(t, tc.want, got)
		})
	}
}
