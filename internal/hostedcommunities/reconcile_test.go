package hostedcommunities_test

import (
	"database/sql"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/hostedcommunities"
)

const (
	communityA = "did:plc:communitytech"
	communityB = "did:plc:communityunlisted"
	communityC = "did:plc:communityelsewhere"
	communityD = "did:plc:communityremoved"

	alice = "did:plc:aliceowner"
	bob   = "did:plc:bobmoderator"
	carol = "did:plc:caroloptedout"
	dave  = "did:plc:daveunlistedowner"
	erin  = "did:plc:erinelsewhereowner"
	frank = "did:plc:frankremovedowner"
)

// fourCommunities is the AppView of I1: only A is public, hosted here and
// live. A is on the second list page.
func fourCommunities() [][]*fakeCommunity {
	a := &fakeCommunity{
		DID: communityA, Handle: "c-tech.coves.social", Name: "tech", DisplayName: "Tech",
		HostedBy: instanceDID, ListVisibility: "public", GetVisibility: "public", SubscriberCount: 3,
		Roster: []fakeRole{
			{Subject: alice, Role: "owner", CreatedAt: "2026-11-01T00:00:00Z"},
			{Subject: bob, Role: "moderator", CreatedAt: "2026-11-02T00:00:00Z"},
			{Subject: carol, Role: "moderator", CreatedAt: "2026-11-03T00:00:00Z"},
		},
	}
	b := &fakeCommunity{
		DID: communityB, Handle: "c-quiet.coves.social", Name: "quiet",
		HostedBy: instanceDID, ListVisibility: "public", GetVisibility: "unlisted", SubscriberCount: 1,
		Roster: []fakeRole{{Subject: dave, Role: "owner", CreatedAt: "2026-11-01T00:00:00Z"}},
	}
	c := &fakeCommunity{
		DID: communityC, Handle: "c-away.other.example", Name: "away",
		HostedBy: "did:web:other.example", ListVisibility: "public", GetVisibility: "public", SubscriberCount: 1,
		Roster: []fakeRole{{Subject: erin, Role: "owner", CreatedAt: "2026-11-01T00:00:00Z"}},
	}
	d := &fakeCommunity{
		DID: communityD, Handle: "c-gone.coves.social", Name: "gone",
		HostedBy: instanceDID, ListVisibility: "public", GetVisibility: "public", Status: "removed", SubscriberCount: 1,
		Roster: []fakeRole{{Subject: frank, Role: "owner", CreatedAt: "2026-11-01T00:00:00Z"}},
	}
	return [][]*fakeCommunity{{b, c}, {d, a}}
}

func fourCommunityHandles() fakeResolver {
	return fakeResolver{
		alice: "alice.coves.social",
		bob:   "bob.coves.social",
		carol: "carol.coves.social",
		dave:  "dave.coves.social",
		erin:  "erin.coves.social",
		frank: "frank.coves.social",
	}
}

type actorRow struct {
	DID       string
	Kind      string
	LocalPart string
	ActorID   string
}

func actorRows(t *testing.T, database *sql.DB) []actorRow {
	t.Helper()
	rows, err := database.QueryContext(t.Context(),
		`SELECT did, kind, local_part, actor_id FROM ap_actors ORDER BY did COLLATE "C"`)
	require.NoError(t, err)
	defer func() { _ = rows.Close() }()
	var out []actorRow
	for rows.Next() {
		var row actorRow
		require.NoError(t, rows.Scan(&row.DID, &row.Kind, &row.LocalPart, &row.ActorID))
		out = append(out, row)
	}
	require.NoError(t, rows.Err())
	return out
}

// snapshot renders every row of the actor and hosted tables as JSON text.
func snapshot(t *testing.T, database *sql.DB) string {
	t.Helper()
	var out strings.Builder
	for _, query := range []string{
		`SELECT row_to_json(t)::text FROM ap_actors t ORDER BY did COLLATE "C"`,
		`SELECT row_to_json(t)::text FROM hosted_communities t ORDER BY did COLLATE "C"`,
		`SELECT row_to_json(t)::text FROM hosted_community_roles t ORDER BY community_did COLLATE "C", member_did COLLATE "C"`,
	} {
		rows, err := database.QueryContext(t.Context(), query)
		require.NoError(t, err, query)
		for rows.Next() {
			var line string
			require.NoError(t, rows.Scan(&line))
			out.WriteString(line + "\n")
		}
		require.NoError(t, rows.Err())
		_ = rows.Close()
	}
	return out.String()
}

// TestReconcile_MintsHostedPublicCommunityAndRoster (I1): of four listed
// communities only the public, hosted-here, live one becomes a Group, its
// roster members who have not opted out become Persons, a second run changes
// nothing, and a moderator dropped by Coves leaves the served moderators
// collection while keeping its persona.
func TestReconcile_MintsHostedPublicCommunityAndRoster(t *testing.T) {
	database := hostedTestDB(t)
	svc, custodian := newPersonasService(t, database)
	optOut(t, database, carol)
	appView := newFakeAppView(t, fourCommunities())
	fixed := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	reconciler := newReconciler(t, hostedcommunities.Options{
		DB:              database,
		AppViewURL:      appView.URL(),
		Personas:        svc,
		Resolver:        fourCommunityHandles(),
		RefreshInterval: 5 * time.Minute,
		Now:             func() time.Time { return fixed },
	})
	ctx := t.Context()

	require.NoError(t, reconciler.Reconcile(ctx))
	require.Equal(t, []actorRow{
		{DID: alice, Kind: "person", LocalPart: "alice", ActorID: "https://coves.social/ap/actor/did:plc:aliceowner"},
		{DID: bob, Kind: "person", LocalPart: "bob", ActorID: "https://coves.social/ap/actor/did:plc:bobmoderator"},
		{DID: communityA, Kind: "group", LocalPart: "tech", ActorID: "https://coves.social/ap/actor/did:plc:communitytech"},
		{DID: "did:tidepool:moderation", Kind: "person", LocalPart: "moderation", ActorID: servicePersonID},
	}, actorRows(t, database), "only A's Group and its opted-in roster Persons are minted")

	var sealed []byte
	var publicPEM string
	require.NoError(t, database.QueryRowContext(ctx,
		`SELECT rsa_key_sealed, public_key_pem FROM ap_actors WHERE did = $1`, communityA).Scan(&sealed, &publicPEM))
	opened, err := custodian.DecryptActorRSAKey(communityA, sealed)
	require.NoError(t, err, "the Group's key must unseal under its DID")
	published, err := ap.ParsePublicKeyPEM([]byte(publicPEM))
	require.NoError(t, err)
	assert.True(t, opened.PublicKey.Equal(published), "the stored public key is the sealed key's public half")

	var frozenAt, deletedAt sql.NullTime
	var statusRemoved, labelRemoved bool
	require.NoError(t, database.QueryRowContext(ctx,
		`SELECT frozen_at, status_removed, label_removed, deleted_at FROM hosted_communities WHERE did = $1`,
		communityA).Scan(&frozenAt, &statusRemoved, &labelRemoved, &deletedAt))
	assert.False(t, frozenAt.Valid, "frozen_at unset at mint")
	assert.False(t, statusRemoved, "status_removed false at mint")
	assert.False(t, labelRemoved, "label_removed false at mint")
	assert.False(t, deletedAt.Valid, "deleted_at unset at mint")

	first := snapshot(t, database)
	require.NoError(t, reconciler.Reconcile(ctx))
	assert.Equal(t, first, snapshot(t, database), "a second reconcile changes nothing")

	const (
		alicePersona = "https://coves.social/ap/actor/did:plc:aliceowner"
		bobPersona   = "https://coves.social/ap/actor/did:plc:bobmoderator"
	)
	assert.Equal(t, []string{alicePersona, bobPersona, servicePersonID}, moderatorsOf(t, svc, communityA),
		"owner, then moderator, then the service Person; the opted-out moderator is left out")

	appView.setRoster(communityA, []fakeRole{
		{Subject: alice, Role: "owner", CreatedAt: "2026-11-01T00:00:00Z"},
		{Subject: carol, Role: "moderator", CreatedAt: "2026-11-03T00:00:00Z"},
	})
	require.NoError(t, reconciler.Reconcile(ctx))
	assert.Equal(t, []string{alicePersona, servicePersonID}, moderatorsOf(t, svc, communityA),
		"a moderator Coves dropped leaves the moderators collection")
	assert.Equal(t, bobPersona, personaID(t, database, bob), "the dropped moderator keeps its persona")
}

// TestReconcile_RosterReadFailurePublishesNothing: a new community whose
// getModerators read fails gets no Group and no hosted row, so it is not
// served with a moderators collection holding only the service Person; the
// next reconcile, with the roster readable, publishes it.
func TestReconcile_RosterReadFailurePublishesNothing(t *testing.T) {
	database := hostedTestDB(t)
	svc, _ := newPersonasService(t, database)
	appView := newFakeAppView(t, [][]*fakeCommunity{{{
		DID: communityA, Handle: "c-tech.coves.social", Name: "tech",
		HostedBy: instanceDID, ListVisibility: "public", GetVisibility: "public", SubscriberCount: 3,
		FailModerators: true,
		Roster:         []fakeRole{{Subject: alice, Role: "owner", CreatedAt: "2026-11-01T00:00:00Z"}},
	}}})
	reconciler := newReconciler(t, hostedcommunities.Options{
		DB:         database,
		AppViewURL: appView.URL(),
		Personas:   svc,
		Resolver:   fakeResolver{alice: "alice.coves.social"},
	})
	ctx := t.Context()

	require.Error(t, reconciler.Reconcile(ctx))
	var hostedRows, groupRows int
	require.NoError(t, database.QueryRowContext(ctx,
		`SELECT count(*) FROM hosted_communities WHERE did = $1`, communityA).Scan(&hostedRows))
	require.NoError(t, database.QueryRowContext(ctx,
		`SELECT count(*) FROM ap_actors WHERE did = $1`, communityA).Scan(&groupRows))
	assert.Zero(t, hostedRows, "no hosted row while the roster is unread")
	assert.Zero(t, groupRows, "no Group minted while the roster is unread")
	rec := serveOnUserOrigin(svc, http.MethodGet, "/ap/actor/"+communityA+"/moderators")
	assert.Equal(t, http.StatusNotFound, rec.Code, "no moderators collection is served")

	appView.setFailModerators(communityA, false)
	require.NoError(t, reconciler.Reconcile(ctx))
	assert.Equal(t, []string{"https://coves.social/ap/actor/did:plc:aliceowner", servicePersonID},
		moderatorsOf(t, svc, communityA))
}

// TestReconcile_ServesTheCommunityProfileAndItsChanges: the profile Coves
// answers is served on the Group after a reconcile, and a later change to it
// is served after the next one.
func TestReconcile_ServesTheCommunityProfileAndItsChanges(t *testing.T) {
	database := hostedTestDB(t)
	svc, _ := newPersonasService(t, database)
	appView := newFakeAppView(t, [][]*fakeCommunity{{{
		DID: communityA, Handle: "c-tech.coves.social", Name: "tech", DisplayName: "Tech",
		Description:     "Talk about technology.",
		Avatar:          "https://coves.social/img/avatar/plain/did:plc:communitytech/bafyavatar",
		Banner:          "https://coves.social/img/banner/plain/did:plc:communitytech/bafybanner",
		ContentWarnings: []string{"nsfw"},
		HostedBy:        instanceDID, ListVisibility: "public", GetVisibility: "public", SubscriberCount: 3,
		Roster: []fakeRole{{Subject: alice, Role: "owner", CreatedAt: "2026-11-01T00:00:00Z"}},
	}}})
	reconciler := newReconciler(t, hostedcommunities.Options{
		DB:         database,
		AppViewURL: appView.URL(),
		Personas:   svc,
		Resolver:   fakeResolver{alice: "alice.coves.social"},
	})
	ctx := t.Context()

	require.NoError(t, reconciler.Reconcile(ctx))
	doc := groupDocument(t, svc, communityA)
	assert.Equal(t, "Tech", doc["name"])
	assert.Equal(t, "<p>Talk about technology.</p>", doc["summary"])
	assert.Equal(t, map[string]any{"type": "Image", "url": "https://coves.social/img/avatar/plain/did:plc:communitytech/bafyavatar"}, doc["icon"])
	assert.Equal(t, map[string]any{"type": "Image", "url": "https://coves.social/img/banner/plain/did:plc:communitytech/bafybanner"}, doc["image"])
	assert.Equal(t, true, doc["sensitive"])

	appView.setDisplayName(communityA, "Technology")
	require.NoError(t, reconciler.Reconcile(ctx))
	assert.Equal(t, "Technology", groupDocument(t, svc, communityA)["name"], "the renamed community is served under its new name")
}
