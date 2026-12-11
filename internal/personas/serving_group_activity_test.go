package personas

import (
	"database/sql"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/store"
	"tidepool/internal/testutil"
)

// A hosted Group's activities at /ap/activity follow the Group actor: with
// the switch off every activity the Group signed answers 404, as its actor
// document does; with the switch on, once the Group is deleted, an Announce
// publishing an object answers 410, as /ap/actor and /ap/object do, while an
// activity that publishes nothing is still served.

const (
	groupActivityAnnounceHash = "d000000000000000000000000000000000000000000000000000000000000001"
	groupActivityAcceptHash   = "d000000000000000000000000000000000000000000000000000000000000002"
	groupActivityAuthorDID    = "did:plc:groupactivityauthor0001"
	groupActivitySubjectATURI = "at://did:plc:groupactivityauthor0001/social.coves.community.postv2/3lzgroupact01"
)

// seedGroupActivities stores a hosted Group's Announce{Create{Page}} and its
// Accept, and returns their paths and stored payloads.
func seedGroupActivities(t *testing.T, conn *sql.DB, group *store.APActor) (announcePath string, announce []byte, acceptPath string, accept []byte) {
	t.Helper()
	// The inner author's standing starts clean: another test may have
	// withheld them.
	testutil.Truncate(t, conn, "federation_prefs", "bridged_actors")
	announcePath, announce = seedActivityRow(t, conn, groupActivityAnnounceHash, store.OutboundActivity{
		ActorDID:       group.DID,
		Kind:           "Announce",
		ObjectATURI:    groupActivitySubjectATURI,
		InnerAuthorDID: sql.NullString{String: groupActivityAuthorDID, Valid: true},
		InnerKind:      sql.NullString{String: "Create", Valid: true},
		Payload: []byte(`{"@context":"https://www.w3.org/ns/activitystreams",` +
			`"id":"https://coves.social/ap/activity/` + groupActivityAnnounceHash + `",` +
			`"type":"Announce","actor":"` + group.ActorID + `",` +
			`"object":{"type":"Create","actor":"https://coves.social/ap/actor/` + groupActivityAuthorDID + `",` +
			`"object":{"id":"https://coves.social/ap/object/did:plc:groupactivityauthor0001/social.coves.community.postv2/3lzgroupact01",` +
			`"type":"Page","name":"a post"}}}`),
	})
	acceptPath, accept = seedActivityRow(t, conn, groupActivityAcceptHash, store.OutboundActivity{
		ActorDID: group.DID,
		Kind:     "Accept",
		Payload: []byte(`{"@context":"https://www.w3.org/ns/activitystreams",` +
			`"id":"https://coves.social/ap/activity/` + groupActivityAcceptHash + `",` +
			`"type":"Accept","actor":"` + group.ActorID + `",` +
			`"object":"https://lemmy.test/activities/follow/1"}`),
	})
	return announcePath, announce, acceptPath, accept
}

// TestServing_HostedGroupActivitiesFollowTheSwitch: with the switch off a
// hosted Group's Announce and Accept answer 404; with it on both are served.
func TestServing_HostedGroupActivitiesFollowTheSwitch(t *testing.T) {
	conn := servingObjectTestDB(t)
	group := insertFederatingTestGroup(t, conn, "groupactivityswitch")
	announcePath, announce, acceptPath, accept := seedGroupActivities(t, conn, group)

	off := newServingServiceWith(t, conn, nil)
	for _, path := range []string{announcePath, acceptPath} {
		rec := serveOnHost(off, userHost, http.MethodGet, path, nil)
		assert.Equal(t, http.StatusNotFound, rec.Code, "switch off: GET %s; body=%s", path, rec.Body.String())
	}

	on := newServingServiceWith(t, conn, func(o *Options) { o.NativeCommunityFederation = true })
	assertServesStoredPayload(t, on, announcePath, announce, "switch on: the Announce")
	assertServesStoredPayload(t, on, acceptPath, accept, "switch on: the Accept")
}

// TestServing_DeletedGroupAnnounceIs410: with the switch on, a deleted
// Group's Announce of a Create answers 410; its Accept, which publishes no
// object, is still served.
func TestServing_DeletedGroupAnnounceIs410(t *testing.T) {
	conn := servingObjectTestDB(t)
	group := insertFederatingTestGroup(t, conn, "groupactivitydeleted")
	announcePath, _, acceptPath, accept := seedGroupActivities(t, conn, group)
	_, err := conn.ExecContext(t.Context(),
		`UPDATE hosted_communities SET deleted_at = now() WHERE did = $1`, group.DID)
	require.NoError(t, err)

	on := newServingServiceWith(t, conn, func(o *Options) { o.NativeCommunityFederation = true })
	rec := serveOnHost(on, userHost, http.MethodGet, announcePath, nil)
	assert.Equal(t, http.StatusGone, rec.Code, "deleted Group: GET %s; body=%s", announcePath, rec.Body.String())
	assertServesStoredPayload(t, on, acceptPath, accept, "deleted Group: the Accept")
}

// TestServing_GroupAnnounceOfWithheldAuthorIs410: with the switch on, a
// hosted Group's Announce of a Create answers 410 once its inner author may
// not federate, as /ap/object and the outbox withhold it: a native author's
// soft opt-out, and a remote author whose bridged actor withdrew consent
// (#nobridge). The Accept, which embeds no author content, is still served.
func TestServing_GroupAnnounceOfWithheldAuthorIs410(t *testing.T) {
	cases := []struct {
		name string
		seed string
	}{
		{
			name: "native author soft opt-out",
			seed: `INSERT INTO federation_prefs (did, enabled, source) VALUES ($1, false, 'record')`,
		},
		{
			name: "remote author #nobridge",
			seed: `INSERT INTO bridged_actors (ap_actor_id, actor_type, did, handle, consent_state)
				VALUES ('https://lemmy.test/u/withheld', 'person', $1, 'withheld.lemmy-test.tidepool.test', 'nobridge')`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			conn := servingObjectTestDB(t)
			group := insertFederatingTestGroup(t, conn, "groupactivitywithheld")
			announcePath, announce, acceptPath, accept := seedGroupActivities(t, conn, group)
			on := newServingServiceWith(t, conn, func(o *Options) { o.NativeCommunityFederation = true })
			assertServesStoredPayload(t, on, announcePath, announce, "before the withdrawal: the Announce")

			_, err := conn.ExecContext(t.Context(), tc.seed, groupActivityAuthorDID)
			require.NoError(t, err)

			rec := serveOnHost(on, userHost, http.MethodGet, announcePath, nil)
			assert.Equal(t, http.StatusGone, rec.Code, "withheld author: GET %s; body=%s", announcePath, rec.Body.String())
			assertServesStoredPayload(t, on, acceptPath, accept, "withheld author: the Accept")
		})
	}
}
