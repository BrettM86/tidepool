package ingest

import (
	"context"
	"crypto/rsa"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/outbound"
	"tidepool/internal/personas"
	"tidepool/internal/store"
	"tidepool/internal/testutil"
)

// The hosted-Group world these tests build: a Coves-hosted community whose
// Group is served under the coves.test user origin, and Lemmy users on
// lemmy.test who follow it.
const (
	groupFollowOrigin  = "https://coves.test"
	groupFollowDID     = "did:plc:gfollowtech00000000000001"
	groupFollowActorID = "https://coves.test/ap/actor/did:plc:gfollowtech00000000000001"
	groupFollowName    = "tech"

	groupFollowAliceID = "https://lemmy.test/u/alice"
	groupFollowBobID   = "https://lemmy.test/u/bob"
	groupFollowInbox   = "https://lemmy.test/inbox"
)

// groupFollowActivity rewrites a peer Follow to target the Tidepool Group IRI
// (object and to) and returns it parsed.
func groupFollowActivity(t *testing.T, follow map[string]any, groupIRI string) *ap.Object {
	t.Helper()
	follow["object"] = groupIRI
	follow["to"] = []any{groupIRI}
	body, err := json.Marshal(follow)
	require.NoError(t, err)
	parsed, err := ap.ParseObject(body)
	require.NoError(t, err)
	return parsed
}

// lemmy10GroupFollow is Lemmy 1.0's in_follow.json (carol follows /c/tech).
func lemmy10GroupFollow(t *testing.T) map[string]any {
	t.Helper()
	return lemmy10Peer.fixture(t, "in_follow.json")
}

// mbinGroupFollow is the Follow Mbin embeds in in_accept_follow_magazine.json
// (Mbin has no standalone Follow fixture). The fixture's follower is the
// bridge actor with a placeholder id; the Follow is rewritten to an Mbin
// user's Follow with an Mbin-shaped activity id.
func mbinGroupFollow(t *testing.T) map[string]any {
	t.Helper()
	accept := mbinPeer.fixture(t, "in_accept_follow_magazine.json")
	follow, ok := accept["object"].(map[string]any)
	require.True(t, ok, "Mbin's Accept embeds the Follow")
	require.Equal(t, "Follow", follow["type"])
	follow["actor"] = "https://mbin.test/u/alice"
	follow["id"] = "https://mbin.test/f/object/6a1f0c2e-4b7d-4e19-9a3c-000000000099"
	return follow
}

// B1: a Follow whose object is a Tidepool Group IRI parses to the Group DID,
// the follower and the Follow id; any other object is rejected.
func TestParseGroupFollow(t *testing.T) {
	cases := []struct {
		name    string
		follow  func(t *testing.T) *ap.Object
		want    groupFollow
		wantErr bool
	}{
		{
			name: "lemmy 1.0 Follow of a Tidepool Group",
			follow: func(t *testing.T) *ap.Object {
				return groupFollowActivity(t, lemmy10GroupFollow(t), groupFollowActorID)
			},
			want: groupFollow{
				GroupDID:   "did:plc:gfollowtech00000000000001",
				FollowerID: "https://lemmy10b.test/u/carol",
				FollowID:   "https://lemmy10b.test/activities/follow/7e1a0c2e-0000-4000-8000-000000000001",
			},
		},
		{
			name: "mbin Follow of a Tidepool Group",
			follow: func(t *testing.T) *ap.Object {
				return groupFollowActivity(t, mbinGroupFollow(t), groupFollowActorID)
			},
			want: groupFollow{
				GroupDID:   "did:plc:gfollowtech00000000000001",
				FollowerID: "https://mbin.test/u/alice",
				FollowID:   "https://mbin.test/f/object/6a1f0c2e-4b7d-4e19-9a3c-000000000099",
			},
		},
		{
			name: "lemmy 1.0 Follow of a Lemmy community is not a Group follow",
			follow: func(t *testing.T) *ap.Object {
				return groupFollowActivity(t, lemmy10GroupFollow(t), "https://lemmy10.test/c/tech")
			},
			wantErr: true,
		},
		{
			name: "Follow of a Tidepool path that is not an actor",
			follow: func(t *testing.T) *ap.Object {
				return groupFollowActivity(t, lemmy10GroupFollow(t),
					"https://coves.test/ap/object/did:plc:gfollowtech00000000000001/social.coves.community.postv2/3lzabc")
			},
			wantErr: true,
		},
		{
			name: "Follow of an actor path on another origin",
			follow: func(t *testing.T) *ap.Object {
				return groupFollowActivity(t, mbinGroupFollow(t),
					"https://elsewhere.test/ap/actor/did:plc:gfollowtech00000000000001")
			},
			wantErr: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := parseGroupFollow(tc.follow(t), groupFollowOrigin)
			if tc.wantErr {
				require.Error(t, err, "the Follow's object is not a Tidepool Group")
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}

// B2: the Group's Accept carries what Lemmy 1.0, Mbin and PieFed read: the
// ActivityStreams context, an id on the Group's authority, the Group as actor,
// the follower in to, and the received Follow embedded with its own id, actor
// and object.
func TestBuildGroupAcceptFollow(t *testing.T) {
	cases := []struct {
		name         string
		follow       func(t *testing.T) map[string]any
		wantFollowID string
		wantFollower string
	}{
		{
			name:         "lemmy 1.0",
			follow:       lemmy10GroupFollow,
			wantFollowID: "https://lemmy10b.test/activities/follow/7e1a0c2e-0000-4000-8000-000000000001",
			wantFollower: "https://lemmy10b.test/u/carol",
		},
		{
			name:         "mbin",
			follow:       mbinGroupFollow,
			wantFollowID: "https://mbin.test/f/object/6a1f0c2e-4b7d-4e19-9a3c-000000000099",
			wantFollower: "https://mbin.test/u/alice",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			follow := groupFollowActivity(t, tc.follow(t), groupFollowActorID)
			accept, err := buildGroupAcceptFollow(groupFollowActorID, follow)
			require.NoError(t, err)
			require.NotNil(t, accept, "an Accept is built")

			body, err := json.Marshal(accept)
			require.NoError(t, err)
			var wire map[string]any
			require.NoError(t, json.Unmarshal(body, &wire))

			assert.True(t, contextIncludes(wire["@context"], "https://www.w3.org/ns/activitystreams"),
				"the Accept carries the ActivityStreams context, got %v", wire["@context"])
			id, _ := wire["id"].(string)
			assert.Regexp(t, `^https://coves\.test/.+`, id, "the Accept id lives on the Group's authority")
			assert.Equal(t, "Accept", wire["type"])
			assert.Equal(t, "https://coves.test/ap/actor/did:plc:gfollowtech00000000000001", wire["actor"])
			assert.Contains(t, wire["to"], tc.wantFollower, "the Accept is addressed to the follower")

			inner, ok := wire["object"].(map[string]any)
			require.True(t, ok, "the Accept embeds the Follow, got %v", wire["object"])
			assert.Equal(t, "Follow", inner["type"])
			assert.Equal(t, tc.wantFollowID, inner["id"])
			assert.Equal(t, tc.wantFollower, inner["actor"])
			assert.Equal(t, "https://coves.test/ap/actor/did:plc:gfollowtech00000000000001", inner["object"])
		})
	}
}

// contextIncludes reports whether an @context (a string or an array) names iri.
func contextIncludes(context any, iri string) bool {
	switch value := context.(type) {
	case string:
		return value == iri
	case []any:
		for _, entry := range value {
			if entry == iri {
				return true
			}
		}
	}
	return false
}

// groupFollowWorld is a harness whose dispatcher handles Follows of a real
// hosted Group: a Group minted with a real sealed key, a hosted_communities
// row, and the real outbound Enqueuer behind GroupDeliveries.
type groupFollowWorld struct {
	h         *harness
	personas  *personas.Service
	hosted    store.HostedCommunities
	enqueuer  *outbound.Enqueuer
	groupDID  string
	groupID   string
	alice     *remoteActor
	followSeq int
}

// newGroupFollowWorld builds the world with the native-federation switch at
// switchOn. alice (and any other lemmy.test user a test adds) advertises the
// shared inbox https://lemmy.test/inbox.
func newGroupFollowWorld(t *testing.T, switchOn bool) *groupFollowWorld {
	t.Helper()
	h := newHarness(t)
	testutil.TruncateIfExists(t, h.db, "hosted_communities", "hosted_community_roles", "group_followers", "blocked_hosts")
	ctx := context.Background()

	service, err := personas.New(personas.Options{
		DB:                        h.db,
		Custodian:                 h.custodian,
		UserOrigin:                groupFollowOrigin,
		NativeCommunityFederation: true,
	})
	require.NoError(t, err)
	group, err := service.CreateGroupForCommunity(ctx, groupFollowDID, groupFollowName)
	require.NoError(t, err, "mint the hosted Group")
	require.Equal(t, groupFollowActorID, group.ActorID)
	hosted := store.NewHostedCommunities(h.db)
	require.NoError(t, hosted.Upsert(ctx, store.HostedCommunity{
		DID:        groupFollowDID,
		ActorID:    groupFollowActorID,
		Name:       groupFollowName,
		Handle:     "c-tech.coves.test",
		Visibility: "public",
	}))

	enqueuer, err := outbound.NewEnqueuer(outbound.EnqueuerOptions{
		DB:         h.db,
		Translator: outbound.NewTranslator(groupFollowOrigin, ""),
		Inboxes:    outbound.NewInboxResolver(h.client, time.Minute),
		Actors:     store.NewAPActors(h.db),
		UserOrigin: groupFollowOrigin,
	})
	require.NoError(t, err)

	h.handlerExtras = func(options *HandlerOptions) {
		options.DB = h.db
		options.UserOrigin = groupFollowOrigin
		options.HostedCommunities = hosted
		options.GroupFollowers = store.NewGroupFollowers(h.db)
		options.BlockedHosts = store.NewBlockedHosts(h.db)
		options.GroupDeliveries = enqueuer
		options.NativeCommunityFederation = switchOn
	}
	h.rebuildDispatch(h.mat, h.client, QueueOptions{MaxAttempts: 3})
	h.rebuildInbox(func(options *InboxOptions) {
		options.Queue = h.queue
		options.UserOrigin = groupFollowOrigin
		options.HostedCommunities = hosted
		options.NativeCommunityFederation = switchOn
	})

	return &groupFollowWorld{
		h:        h,
		personas: service,
		hosted:   hosted,
		enqueuer: enqueuer,
		groupDID: groupFollowDID,
		groupID:  groupFollowActorID,
		alice:    lemmyTestUser(h, groupFollowAliceID, "alice"),
	}
}

// rebuildGroupInbox rebuilds the world's user inbox with the federating
// hosted-Group wiring and adjust applied on top.
func (w *groupFollowWorld) rebuildGroupInbox(adjust func(*InboxOptions)) {
	h := w.h
	h.rebuildInbox(func(options *InboxOptions) {
		options.Queue = h.queue
		options.UserOrigin = groupFollowOrigin
		options.HostedCommunities = w.hosted
		options.NativeCommunityFederation = true
		if adjust != nil {
			adjust(options)
		}
	})
}

// lemmyTestUser serves a remote Person advertising the shared inbox /inbox
// on its own host (https://lemmy.test/inbox for a lemmy.test user).
func lemmyTestUser(h *harness, id, username string) *remoteActor {
	parsed, err := url.Parse(id)
	require.NoError(h.t, err)
	return h.newRemoteActor(id, person(id, username, map[string]any{
		"endpoints": map[string]any{"sharedInbox": parsed.Scheme + "://" + parsed.Host + "/inbox"},
	}))
}

// follow builds a Follow of the Group by actor with a fresh activity id on
// the actor's own host.
func (w *groupFollowWorld) follow(actorID string) map[string]any {
	w.followSeq++
	parsed, err := url.Parse(actorID)
	require.NoError(w.h.t, err)
	return map[string]any{
		"id": fmt.Sprintf("%s://%s/activities/follow/7e1a0c2e-0000-4000-8000-%012d",
			parsed.Scheme, parsed.Host, w.followSeq),
		"type":   "Follow",
		"actor":  actorID,
		"object": w.groupID,
		"to":     []any{w.groupID},
	}
}

// undoFollow wraps a Follow of the Group by innerActor in an Undo by
// outerActor, with the Undo id on the outer actor's host.
func (w *groupFollowWorld) undoFollow(outerActor, innerActor string) map[string]any {
	inner := w.follow(innerActor)
	w.followSeq++
	parsed, err := url.Parse(outerActor)
	require.NoError(w.h.t, err)
	return map[string]any{
		"id": fmt.Sprintf("%s://%s/activities/undo/7e1a0c2e-0000-4000-8000-%012d",
			parsed.Scheme, parsed.Host, w.followSeq),
		"type":   "Undo",
		"actor":  outerActor,
		"object": inner,
		"to":     []any{w.groupID},
	}
}

// seedFollower records followerID as an accepted follower of the Group.
func (w *groupFollowWorld) seedFollower(t *testing.T, followerID string) {
	t.Helper()
	w.seedFollowerOf(t, w.groupDID, followerID)
}

// seedFollowerOf records followerID as an accepted follower of groupDID, with
// the shared inbox /inbox on the follower's own host.
func (w *groupFollowWorld) seedFollowerOf(t *testing.T, groupDID, followerID string) {
	t.Helper()
	parsed, err := url.Parse(followerID)
	require.NoError(t, err)
	followers := store.NewGroupFollowers(w.h.db)
	require.NotNil(t, followers, "store.NewGroupFollowers returns a store")
	require.NoError(t, followers.Upsert(context.Background(), store.GroupFollower{
		GroupDID:        groupDID,
		FollowerActorID: followerID,
		FollowerInbox:   parsed.Scheme + "://" + parsed.Host + "/inbox",
		State:           store.GroupFollowerAccepted,
	}))
	require.Equal(t, 1, groupFollowerRows(t, w.h.db, groupDID, followerID), "seeded follower row")
}

// addGroup mints a second federating hosted Group (did, name) in the world
// and returns its actor id.
func (w *groupFollowWorld) addGroup(t *testing.T, did, name string) string {
	t.Helper()
	ctx := context.Background()
	group, err := w.personas.CreateGroupForCommunity(ctx, did, name)
	require.NoError(t, err, "mint the second hosted Group")
	require.NoError(t, w.hosted.Upsert(ctx, store.HostedCommunity{
		DID:        did,
		ActorID:    group.ActorID,
		Name:       name,
		Handle:     "c-" + name + ".coves.test",
		Visibility: "public",
	}))
	return group.ActorID
}

// groupFollowerRows counts group_followers rows for (group, follower); an
// empty follower counts every row of the group.
func groupFollowerRows(t *testing.T, db *sql.DB, groupDID, followerID string) int {
	t.Helper()
	var count int
	err := db.QueryRowContext(context.Background(), `
		SELECT count(*) FROM group_followers
		WHERE group_did = $1 AND ($2 = '' OR follower_actor_id = $2)`, groupDID, followerID).Scan(&count)
	require.NoError(t, err, "count group_followers")
	return count
}

// outboundActivityRows counts outbound_activities rows signed by actorDID.
func outboundActivityRows(t *testing.T, db *sql.DB, actorDID string) int {
	t.Helper()
	var count int
	require.NoError(t, db.QueryRowContext(context.Background(),
		`SELECT count(*) FROM outbound_activities WHERE actor_did = $1`, actorDID).Scan(&count))
	return count
}

// verifyingInbox stands in for a shared inbox such as
// https://lemmy.test/inbox: it verifies each POST's HTTP signature against
// the Group's published key and records what arrived. It runs on the server goroutine, so it records rather than asserts.
type verifyingInbox struct {
	mu        sync.Mutex
	keyIDs    []string
	verifyErr []error
	bodies    []map[string]any
}

func (w *groupFollowWorld) serveVerifyingInbox(t *testing.T) *verifyingInbox {
	t.Helper()
	return w.serveVerifyingInboxAt(t, "lemmy.test")
}

// serveVerifyingInboxAt is serveVerifyingInbox for the shared inbox
// https://<host>/inbox.
func (w *groupFollowWorld) serveVerifyingInboxAt(t *testing.T, host string) *verifyingInbox {
	t.Helper()
	return w.serveVerifyingInboxOf(t, host, w.groupDID)
}

// serveVerifyingInboxOf is serveVerifyingInboxAt for a follower of the
// hosted Group groupDID: each POST is verified against that Group's key.
func (w *groupFollowWorld) serveVerifyingInboxOf(t *testing.T, host, groupDID string) *verifyingInbox {
	t.Helper()
	group, err := store.NewAPActors(w.h.db).GetByDID(context.Background(), groupDID)
	require.NoError(t, err)
	groupKey, err := ap.ParsePublicKeyPEM([]byte(group.PublicKeyPEM))
	require.NoError(t, err, "the Group publishes an RSA key")
	groupActorID := "https://coves.test/ap/actor/" + groupDID
	verifier := ap.NewVerifier(ap.KeyResolverFunc(func(_ context.Context, keyID string) (*rsa.PublicKey, string, error) {
		if keyID != groupActorID+"#main-key" {
			return nil, "", fmt.Errorf("unexpected keyId %q", keyID)
		}
		return groupKey, groupActorID, nil
	}))
	inbox := &verifyingInbox{}
	w.h.mux.HandleFunc("POST "+host+"/inbox", func(rw http.ResponseWriter, r *http.Request) {
		body, _ := readAll(r)
		_, verifyErr := verifier.Verify(r.Context(), r, body)
		var doc map[string]any
		_ = json.Unmarshal(body, &doc)
		inbox.mu.Lock()
		inbox.keyIDs = append(inbox.keyIDs, ap.SignatureKeyID(r))
		inbox.verifyErr = append(inbox.verifyErr, verifyErr)
		inbox.bodies = append(inbox.bodies, doc)
		inbox.mu.Unlock()
		rw.WriteHeader(http.StatusOK)
	})
	return inbox
}

// I1 (acceptance): a signed Follow of a federating Group records the follower
// and the Group delivers one Accept, signed with its own key, to the
// follower's shared inbox. A second Follow from the same follower keeps one row.
func TestFollowOfHostedGroupIsAcceptedAndDelivered(t *testing.T) {
	w := newGroupFollowWorld(t, true)
	h := w.h
	ctx := context.Background()
	inbox := w.serveVerifyingInbox(t)

	worker, err := outbound.NewWorker(outbound.WorkerOptions{
		DB:                        h.db,
		Actors:                    store.NewAPActors(h.db),
		Objects:                   store.NewOutboundObjects(h.db),
		Signers:                   w.personas,
		Inboxes:                   outbound.NewInboxResolver(h.client, time.Minute),
		Sender:                    h.client,
		Lease:                     time.Minute,
		HostedCommunities:         w.hosted,
		GroupFollowers:            store.NewGroupFollowers(h.db),
		NativeCommunityFederation: true,
	})
	require.NoError(t, err)

	follow := w.follow(groupFollowAliceID)
	followID := follow["id"].(string)
	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(w.alice, follow))
	h.drain()

	var followerInbox, state string
	err = h.db.QueryRowContext(ctx, `
		SELECT follower_inbox, state FROM group_followers
		WHERE group_did = $1 AND follower_actor_id = $2`,
		"did:plc:gfollowtech00000000000001", "https://lemmy.test/u/alice").Scan(&followerInbox, &state)
	require.NoError(t, err, "alice's follow is recorded")
	assert.Equal(t, "https://lemmy.test/inbox", followerInbox, "the follower's shared inbox")
	assert.Equal(t, "accepted", state)

	drainDeliveries(t, ctx, worker)

	inbox.mu.Lock()
	keyIDs := append([]string(nil), inbox.keyIDs...)
	verifyErrs := append([]error(nil), inbox.verifyErr...)
	bodies := append([]map[string]any(nil), inbox.bodies...)
	inbox.mu.Unlock()
	require.Len(t, bodies, 1, "exactly one Accept reaches the follower's inbox")
	assert.Equal(t, "https://coves.test/ap/actor/did:plc:gfollowtech00000000000001#main-key", keyIDs[0])
	assert.NoError(t, verifyErrs[0], "the Accept's HTTP signature verifies against the Group's key")
	assert.Equal(t, "Accept", bodies[0]["type"])
	assert.Equal(t, "https://coves.test/ap/actor/did:plc:gfollowtech00000000000001", bodies[0]["actor"])
	inner, _ := bodies[0]["object"].(map[string]any)
	assert.Equal(t, followID, inner["id"], "the Accept names alice's Follow")

	var deliveryState, errorClass string
	require.NoError(t, h.db.QueryRowContext(ctx, `
		SELECT d.state, d.last_error_class
		FROM outbound_deliveries d JOIN outbound_activities a ON a.activity_id = d.activity_id
		WHERE a.actor_did = $1 AND d.target_inbox = $2`,
		"did:plc:gfollowtech00000000000001", "https://lemmy.test/inbox").Scan(&deliveryState, &errorClass))
	assert.Equal(t, "delivered", deliveryState)
	assert.NotEqual(t, "cross_authority", errorClass)

	// A second Follow from alice (Lemmy re-sends with a new id) keeps one row.
	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(w.alice, w.follow(groupFollowAliceID)))
	h.drain()
	assert.Equal(t, 1, groupFollowerRows(t, h.db, "did:plc:gfollowtech00000000000001", "https://lemmy.test/u/alice"))
	assert.Equal(t, 1, groupFollowerRows(t, h.db, "did:plc:gfollowtech00000000000001", ""),
		"the Group has one follower")
}

// I2: Undo{Follow} of a Group removes the follower only when alice herself
// signs it as the outer and inner actor. A frozen Group still takes it:
// deleting the row sends nothing (docs/PROTOCOL.md "Follows of hosted Groups"). So does a Group while the native
// federation switch is off (final review I1): a follower left in place would
// be sent the Group's work once the switch is back on.
func TestUndoFollowOfHostedGroup(t *testing.T) {
	cases := []struct {
		name string
		// signer is "alice" or "bob" (both on lemmy.test).
		signer     string
		outerActor string
		innerActor string
		freeze     bool
		switchOff  bool
		wantRows   int
	}{
		{name: "alice undoes her own follow", signer: "alice",
			outerActor: groupFollowAliceID, innerActor: groupFollowAliceID, wantRows: 0},
		{name: "bob signs an Undo as bob of alice's follow", signer: "bob",
			outerActor: groupFollowBobID, innerActor: groupFollowAliceID, wantRows: 1},
		{name: "bob signs an Undo claiming alice", signer: "bob",
			outerActor: groupFollowAliceID, innerActor: groupFollowAliceID, wantRows: 1},
		{name: "alice signs an Undo whose outer actor is bob", signer: "alice",
			outerActor: groupFollowBobID, innerActor: groupFollowAliceID, wantRows: 1},
		{name: "frozen Group still takes the follower's Undo", signer: "alice",
			outerActor: groupFollowAliceID, innerActor: groupFollowAliceID, freeze: true, wantRows: 0},
		{name: "switch off still takes the follower's Undo", signer: "alice",
			outerActor: groupFollowAliceID, innerActor: groupFollowAliceID, switchOff: true, wantRows: 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			w := newGroupFollowWorld(t, !tc.switchOff)
			h := w.h
			bob := lemmyTestUser(h, groupFollowBobID, "bob")
			w.seedFollower(t, groupFollowAliceID)
			if tc.freeze {
				frozenAt := time.Now()
				require.NoError(t, w.hosted.SetFrozen(context.Background(), w.groupDID, &frozenAt))
			}
			signer := w.alice
			if tc.signer == "bob" {
				signer = bob
			}

			require.Equal(t, http.StatusAccepted,
				h.deliverToUserInbox(signer, w.undoFollow(tc.outerActor, tc.innerActor)))
			h.drain()

			assert.Equal(t, tc.wantRows,
				groupFollowerRows(t, h.db, "did:plc:gfollowtech00000000000001", "https://lemmy.test/u/alice"))
		})
	}
}

// I3: a Follow that must not be accepted writes neither a follower row nor an
// outbound activity.
func TestFollowOfHostedGroupRefused(t *testing.T) {
	const personDID = "did:plc:gfollowperson000000000001"
	cases := []struct {
		name     string
		switchOn bool
		freeze   bool
		// object overrides the Follow's object (a Tidepool Person).
		object string
		// signedByBob signs alice's Follow with bob's key.
		signedByBob bool
		// follower, when set, builds the following actor (served on
		// lemmy.test) in place of alice.
		follower func(t *testing.T, w *groupFollowWorld) *remoteActor
		// beforeDrain runs after the Follow is received and before the inbox
		// queue processes it.
		beforeDrain func(t *testing.T, w *groupFollowWorld, follower *remoteActor)
	}{
		{name: "frozen Group", switchOn: true, freeze: true},
		{name: "native federation switch off", switchOn: false},
		{name: "Follow of a Tidepool Person", switchOn: true,
			object: "https://coves.test/ap/actor/did:plc:gfollowperson000000000001"},
		{name: "alice's Follow signed by bob", switchOn: true, signedByBob: true},
		{name: "follower's shared inbox is on another host", switchOn: true,
			follower: func(t *testing.T, w *groupFollowWorld) *remoteActor {
				const malloryID = "https://lemmy.test/u/mallory"
				return w.h.newRemoteActor(malloryID, person(malloryID, "mallory", map[string]any{
					"endpoints": map[string]any{"sharedInbox": "https://victim.test/inbox"},
				}))
			}},
		{name: "follower document id differs from the Follow's actor", switchOn: true,
			follower: func(t *testing.T, w *groupFollowWorld) *remoteActor {
				return lemmyTestUser(w.h, "https://lemmy.test/u/dave", "dave")
			},
			// The signature was verified against dave's document; the
			// document the handler fetches now names erin.
			beforeDrain: func(t *testing.T, w *groupFollowWorld, follower *remoteActor) {
				const erinID = "https://lemmy.test/u/erin"
				w.h.serveActorDoc(follower.id, person(erinID, "erin", map[string]any{
					"endpoints": map[string]any{"sharedInbox": groupFollowInbox},
				}), &follower.key.PublicKey)
			}},
		{name: "Group frozen during the follower fetch", switchOn: true,
			beforeDrain: func(t *testing.T, w *groupFollowWorld, follower *remoteActor) {
				w.h.mu.Lock()
				defer w.h.mu.Unlock()
				w.h.onFetch[urlPath(t, follower.id)] = func() {
					frozenAt := time.Now()
					if err := w.hosted.SetFrozen(context.Background(), w.groupDID, &frozenAt); err != nil {
						t.Errorf("freeze the Group during the fetch: %v", err)
					}
				}
			}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			w := newGroupFollowWorld(t, tc.switchOn)
			h := w.h
			ctx := context.Background()
			bob := lemmyTestUser(h, groupFollowBobID, "bob")
			if tc.freeze {
				frozenAt := time.Now()
				require.NoError(t, w.hosted.SetFrozen(ctx, w.groupDID, &frozenAt))
			}
			follower := w.alice
			if tc.follower != nil {
				follower = tc.follower(t, w)
			}
			follow := w.follow(follower.id)
			if tc.object != "" {
				native, err := w.personas.CreateActorForDID(ctx, personDID, "carol.coves.test")
				require.NoError(t, err)
				require.Equal(t, tc.object, native.ActorID)
				follow["object"] = tc.object
				follow["to"] = []any{tc.object}
			}
			signer := follower
			if tc.signedByBob {
				signer = bob
			}

			require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(signer, follow))
			if tc.beforeDrain != nil {
				tc.beforeDrain(t, w, follower)
			}
			h.drain()

			assert.Equal(t, 0, groupFollowerRows(t, h.db, "did:plc:gfollowtech00000000000001", ""),
				"no follower row")
			assert.Equal(t, 0, groupFollowerRows(t, h.db, personDID, ""), "no follower row for the Person")
			assert.Equal(t, 0, outboundActivityRows(t, h.db, "did:plc:gfollowtech00000000000001"),
				"no Accept is enqueued")
			assert.Equal(t, 0, outboundActivityRows(t, h.db, personDID), "nothing is enqueued for the Person")
		})
	}
}

// I4: a Group frozen after alice's Follow was accepted and before its Accept
// is claimed sends nothing, and alice is not left a follower: the peer never
// saw an Accept, so a follower row would pass later Group deliveries to an
// inbox whose user's subscription is still pending.
func TestFollowOfHostedGroup_FrozenBeforeAcceptClaim(t *testing.T) {
	w := newGroupFollowWorld(t, true)
	h := w.h
	ctx := context.Background()
	inbox := w.serveVerifyingInbox(t)
	followers := store.NewGroupFollowers(h.db)

	worker, err := outbound.NewWorker(outbound.WorkerOptions{
		DB:                        h.db,
		Actors:                    store.NewAPActors(h.db),
		Objects:                   store.NewOutboundObjects(h.db),
		Signers:                   w.personas,
		Inboxes:                   outbound.NewInboxResolver(h.client, time.Minute),
		Sender:                    h.client,
		Lease:                     time.Minute,
		HostedCommunities:         w.hosted,
		GroupFollowers:            followers,
		NativeCommunityFederation: true,
	})
	require.NoError(t, err)

	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(w.alice, w.follow(groupFollowAliceID)))
	h.drain()
	require.Equal(t, 1, groupFollowerRows(t, h.db, w.groupDID, groupFollowAliceID), "the Follow is accepted")

	frozenAt := time.Now()
	require.NoError(t, w.hosted.SetFrozen(ctx, w.groupDID, &frozenAt))
	drainDeliveries(t, ctx, worker)

	inbox.mu.Lock()
	sent := len(inbox.bodies)
	inbox.mu.Unlock()
	assert.Zero(t, sent, "a frozen Group sends no Accept")
	var deliveryState, errorClass string
	require.NoError(t, h.db.QueryRowContext(ctx, `
		SELECT d.state, d.last_error_class
		FROM outbound_deliveries d JOIN outbound_activities a ON a.activity_id = d.activity_id
		WHERE a.actor_did = $1`, w.groupDID).Scan(&deliveryState, &errorClass))
	assert.Equal(t, "cancelled", deliveryState)
	assert.Equal(t, "group_not_federating", errorClass)
	assert.Equal(t, 0, groupFollowerRows(t, h.db, w.groupDID, groupFollowAliceID),
		"the follower whose Accept was cancelled is not kept")
	follows, err := followers.IsFollowerInbox(ctx, w.groupDID, groupFollowInbox)
	require.NoError(t, err)
	assert.False(t, follows, "the inbox no longer passes the Group's follower check")
}

// Final review r4 I1: with the switch on and the consumer off no delivery
// worker runs in this process, so a Follow admitted now would leave a follower
// whose Accept goes nowhere until the consumer is back. The inbox parks the
// Follow instead, at no attempt cost: no follower and no Accept are written.
// Once the consumer is back (HoldGroupFollows off) the same event is accepted.
func TestFollowOfHostedGroupParkedWhileConsumerIsOff(t *testing.T) {
	w := newGroupFollowWorld(t, true)
	h := w.h
	ctx := context.Background()
	wire := h.handlerExtras
	h.handlerExtras = func(options *HandlerOptions) {
		wire(options)
		options.HoldGroupFollows = true
	}
	h.rebuildDispatch(h.mat, h.client, QueueOptions{MaxAttempts: 1})
	w.rebuildGroupInbox(nil)

	follow := w.follow(groupFollowAliceID)
	followID := follow["id"].(string)
	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(w.alice, follow))
	for range 3 {
		h.drain()
		_, err := h.db.ExecContext(ctx, `UPDATE inbox_events SET next_attempt_at = now() WHERE activity_id = $1`, followID)
		require.NoError(t, err)
	}

	assert.Zero(t, groupFollowerRows(t, h.db, w.groupDID, ""), "no follower is admitted while no Accept can go out")
	assert.Zero(t, outboundActivityRows(t, h.db, w.groupDID), "no Accept is enqueued")
	var processed, failed bool
	require.NoError(t, h.db.QueryRowContext(ctx, `
		SELECT processed_at IS NOT NULL, failed_at IS NOT NULL FROM inbox_events WHERE activity_id = $1`,
		followID).Scan(&processed, &failed))
	assert.False(t, processed, "the Follow waits in the inbox queue")
	assert.False(t, failed, "a parked Follow is never poisoned, however long the consumer is off")

	h.handlerExtras = wire
	h.rebuildDispatch(h.mat, h.client, QueueOptions{MaxAttempts: 1})
	w.rebuildGroupInbox(nil)
	h.drain()
	assert.Equal(t, 1, groupFollowerRows(t, h.db, w.groupDID, groupFollowAliceID), "the consumer is back: the Follow is accepted")
	assert.Equal(t, 1, outboundActivityRows(t, h.db, w.groupDID), "and its Accept is enqueued")
}

// Final review r5 Suggestion 8: a Follow of a hosted Group parked while the
// consumer is off holds no line but its follower's follows: it is keyed
// follow:<follower>, so the follower's own Delete{Person}, keyed on the
// follower, is processed meanwhile. An Undo of that Follow shares its key
// and waits behind it, so the Undo never applies before the Follow.
func TestParkedFollowOfHostedGroupHoldsNoLineOfItsFollower(t *testing.T) {
	w := newGroupFollowWorld(t, true)
	h := w.h
	ctx := context.Background()
	wire := h.handlerExtras
	h.handlerExtras = func(options *HandlerOptions) {
		wire(options)
		options.HoldGroupFollows = true
	}
	h.rebuildDispatch(h.mat, h.client, QueueOptions{MaxAttempts: 1})
	w.rebuildGroupInbox(nil)

	follow := w.follow(groupFollowAliceID)
	followID := follow["id"].(string)
	undoID := "https://lemmy.test/activities/undo/7e1a0c2e-0000-4000-8000-0000000000f1"
	deleteID := "https://lemmy.test/activities/delete/7e1a0c2e-0000-4000-8000-0000000000f2"
	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(w.alice, follow))
	h.drain()
	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(w.alice, map[string]any{
		"id": undoID, "type": "Undo", "actor": groupFollowAliceID, "object": follow, "to": []any{w.groupID},
	}))
	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(w.alice, map[string]any{
		"id": deleteID, "type": "Delete", "actor": groupFollowAliceID, "object": groupFollowAliceID,
		"to": []any{"https://www.w3.org/ns/activitystreams#Public"},
	}))
	h.drain()

	keyOf := func(activityID string) string {
		var key string
		require.NoError(t, h.db.QueryRowContext(ctx,
			`SELECT ordering_key FROM inbox_events WHERE activity_id = $1`, activityID).Scan(&key))
		return key
	}
	processedOf := func(activityID string) bool {
		var processed bool
		require.NoError(t, h.db.QueryRowContext(ctx,
			`SELECT processed_at IS NOT NULL FROM inbox_events WHERE activity_id = $1`, activityID).Scan(&processed))
		return processed
	}
	assert.Equal(t, "follow:"+groupFollowAliceID, keyOf(followID), "the Follow is keyed on its follower's follows")
	assert.Equal(t, keyOf(followID), keyOf(undoID), "its Undo shares the Follow's key")
	assert.False(t, processedOf(followID), "the Follow stays parked")
	assert.False(t, processedOf(undoID), "its Undo waits behind it")
	assert.True(t, processedOf(deleteID), "the follower's own Delete is processed while the Follow parks")
}

// Final review r4 S23 (part 3): a follower's account deletion (its self
// Delete: the tombstone marker, then its follows ended) that commits while
// its Follow is being handled is never undone by the Follow: no follower
// row is recreated and no Accept goes out.
func TestFollowOfHostedGroup_AccountDeletedDuringTheFollowerFetch(t *testing.T) {
	w := newGroupFollowWorld(t, true)
	h := w.h
	h.mu.Lock()
	h.onFetch[urlPath(t, w.alice.id)] = func() {
		ctx := context.Background()
		if err := store.NewTombstones(h.db).Record(ctx, w.alice.id, ""); err != nil {
			t.Errorf("record the account tombstone: %v", err)
		}
		if _, err := store.NewGroupFollowers(h.db).DeleteFollowerEverywhere(ctx, w.alice.id); err != nil {
			t.Errorf("end the deleted account's follows: %v", err)
		}
	}
	h.mu.Unlock()

	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(w.alice, w.follow(groupFollowAliceID)))
	h.drain()

	assert.Zero(t, groupFollowerRows(t, h.db, w.groupDID, groupFollowAliceID), "the deleted account is not a follower")
	assert.Zero(t, outboundActivityRows(t, h.db, w.groupDID), "no Accept is enqueued")
}
