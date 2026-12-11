package personas

import (
	"context"
	"database/sql"
	"encoding/json"
	stderrors "errors"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/identity"
	"tidepool/internal/store"
)

// newFederationService builds a Service with the native-community federation
// switch set as given. Two calls on one database simulate two process starts.
func newFederationService(t *testing.T, database *sql.DB, enabled bool) (*Service, *identity.Custodian) {
	t.Helper()
	custodian, err := identity.NewCustodian(testKEK)
	require.NoError(t, err)
	svc, err := New(Options{
		DB:                        database,
		Custodian:                 custodian,
		UserOrigin:                userOrigin,
		NativeCommunityFederation: enabled,
	})
	require.NoError(t, err)
	return svc, custodian
}

// moderationRows lists the ap_actors rows named moderation on the user origin.
func moderationRows(t *testing.T, database *sql.DB) []store.APActor {
	t.Helper()
	rows, err := database.QueryContext(context.Background(), `
		SELECT did, kind, rsa_key_sealed, public_key_pem
		FROM ap_actors
		WHERE normalized_origin = 'coves.social' AND local_part = 'moderation'
		ORDER BY did`)
	require.NoError(t, err)
	defer func() { _ = rows.Close() }()
	var out []store.APActor
	for rows.Next() {
		var actor store.APActor
		var kind string
		require.NoError(t, rows.Scan(&actor.DID, &kind, &actor.RSAKeySealed, &actor.PublicKeyPEM))
		actor.Kind = store.ActorType(kind)
		out = append(out, actor)
	}
	require.NoError(t, rows.Err())
	return out
}

func cleanupModerationPerson(t *testing.T, database *sql.DB) {
	t.Helper()
	t.Cleanup(func() {
		_, _ = database.ExecContext(context.Background(),
			`DELETE FROM ap_actors WHERE did = 'did:tidepool:moderation'`)
	})
}

// TestEnsureModerationPerson_SwitchOn: with the switch on, two starts each
// ensure the service moderation Person and end with exactly one row whose key
// unseals and stays the same, served as a Person and resolvable by WebFinger.
func TestEnsureModerationPerson_SwitchOn(t *testing.T) {
	database := personasTestDB(t)
	cleanupModerationPerson(t, database)
	ctx := t.Context()

	first, custodian := newFederationService(t, database, true)
	firstActor, firstErr := first.EnsureModerationPerson(ctx)
	second, _ := newFederationService(t, database, true)
	secondActor, secondErr := second.EnsureModerationPerson(ctx)

	rows := moderationRows(t, database)
	require.Len(t, rows, 1, "two starts must leave exactly one moderation row")
	require.NoError(t, firstErr)
	require.NoError(t, secondErr)
	require.NotNil(t, firstActor)
	require.NotNil(t, secondActor)

	row := rows[0]
	assert.Equal(t, "did:tidepool:moderation", row.DID)
	assert.Equal(t, store.ActorTypePerson, row.Kind)
	assert.Equal(t, firstActor.RSAKeySealed, secondActor.RSAKeySealed, "the second start must not re-mint the key")
	assert.Equal(t, firstActor.PublicKeyPEM, secondActor.PublicKeyPEM)
	assert.Equal(t, firstActor.RSAKeySealed, row.RSAKeySealed)
	assert.Equal(t, "https://coves.social/ap/actor/did:tidepool:moderation", secondActor.ActorID)

	_, err := second.SignerFor(ctx, "did:tidepool:moderation")
	require.NoError(t, err, "the moderation key must unseal")
	opened, err := custodian.DecryptActorRSAKey("did:tidepool:moderation", row.RSAKeySealed)
	require.NoError(t, err)

	doc := serveOnUserOrigin(second, http.MethodGet, "/ap/actor/did:tidepool:moderation", nil)
	require.Equal(t, http.StatusOK, doc.Code, "body=%s", doc.Body.String())
	var person struct {
		Type              string `json:"type"`
		PreferredUsername string `json:"preferredUsername"`
		PublicKey         struct {
			PublicKeyPEM string `json:"publicKeyPem"`
		} `json:"publicKey"`
	}
	require.NoError(t, json.Unmarshal(doc.Body.Bytes(), &person))
	assert.Equal(t, "Person", person.Type)
	assert.Equal(t, "moderation", person.PreferredUsername)
	published, err := ap.ParsePublicKeyPEM([]byte(person.PublicKey.PublicKeyPEM))
	require.NoError(t, err)
	assert.True(t, opened.PublicKey.Equal(published),
		"the served public key must be the public half of the sealed key")

	jrd := webfingerJRD(t, second, "acct:moderation@coves.social")
	links := selfLinks(jrd)
	require.NotEmpty(t, links)
	assert.Equal(t, "https://coves.social/ap/actor/did:tidepool:moderation", links[0].Href)
}

// TestEnsureModerationPerson_SwitchOff: with the switch off nothing is
// minted and the name does not resolve.
func TestEnsureModerationPerson_SwitchOff(t *testing.T) {
	database := personasTestDB(t)
	cleanupModerationPerson(t, database)
	svc, _ := newFederationService(t, database, false)

	actor, err := svc.EnsureModerationPerson(t.Context())
	require.NoError(t, err)
	assert.Nil(t, actor)
	assert.Empty(t, moderationRows(t, database), "switch off must write no row")

	rec := serveOnUserOrigin(svc, http.MethodGet, webfingerTarget("acct:moderation@coves.social"), nil)
	assert.Equal(t, http.StatusNotFound, rec.Code)
}

// TestEnsureModerationPerson_NameTaken: a native persona already holds
// moderation, so the service Person is refused and the persona is untouched.
func TestEnsureModerationPerson_NameTaken(t *testing.T) {
	database := personasTestDB(t)
	cleanupModerationPerson(t, database)
	svc, _ := newFederationService(t, database, true)
	native := mintTestActor(t, svc, "moderation.coves.social")
	require.Equal(t, "moderation", native.LocalPart)

	_, err := svc.EnsureModerationPerson(t.Context())
	assert.True(t, stderrors.Is(err, ErrModerationNameTaken),
		"want ErrModerationNameTaken, got %v", err)

	rows := moderationRows(t, database)
	require.Len(t, rows, 1, "only the native persona may hold moderation")
	assert.Equal(t, native.DID, rows[0].DID)
	assert.Equal(t, native.RSAKeySealed, rows[0].RSAKeySealed)
	assert.Equal(t, native.PublicKeyPEM, rows[0].PublicKeyPEM)

	jrd := webfingerJRD(t, svc, "acct:moderation@coves.social")
	links := selfLinks(jrd)
	require.NotEmpty(t, links)
	assert.Equal(t, native.ActorID, links[0].Href)
}

// TestEnsureModerationPerson_SwitchOffThenOn: turning the switch off after it
// was on stops serving the service Person (WebFinger in both resource forms,
// the actor document and its outbox answer as for an unknown actor) while the
// row and sealed key stay; turning it on again serves the same actor and key.
func TestEnsureModerationPerson_SwitchOffThenOn(t *testing.T) {
	database := personasTestDB(t)
	cleanupModerationPerson(t, database)
	ctx := t.Context()
	const actorPath = "/ap/actor/did:tidepool:moderation"
	const actorURL = "https://coves.social" + actorPath

	on, _ := newFederationService(t, database, true)
	first, err := on.EnsureModerationPerson(ctx)
	require.NoError(t, err)
	require.NotNil(t, first)
	firstDoc := serveOnUserOrigin(on, http.MethodGet, actorPath, nil)
	require.Equal(t, http.StatusOK, firstDoc.Code, "body=%s", firstDoc.Body.String())
	require.NotEmpty(t, selfLinks(webfingerJRD(t, on, "acct:moderation@coves.social")))

	off, _ := newFederationService(t, database, false)
	offActor, err := off.EnsureModerationPerson(ctx)
	require.NoError(t, err)
	assert.Nil(t, offActor)
	assert.Equal(t, http.StatusNotFound,
		serveOnUserOrigin(off, http.MethodGet, webfingerTarget("acct:moderation@coves.social"), nil).Code,
		"switch off: acct:moderation must answer as with no service Person")
	assert.Equal(t, http.StatusNotFound,
		serveOnUserOrigin(off, http.MethodGet, webfingerTarget(actorURL), nil).Code,
		"switch off: the actor URL must not resolve by WebFinger")
	assert.Equal(t, http.StatusNotFound,
		serveOnUserOrigin(off, http.MethodGet, actorPath, nil).Code,
		"switch off: the actor document must answer as for an unknown actor")
	assert.Equal(t, http.StatusNotFound,
		serveOnUserOrigin(off, http.MethodGet, actorPath+"/outbox", nil).Code,
		"switch off: the outbox must answer as for an unknown actor")
	rows := moderationRows(t, database)
	require.Len(t, rows, 1, "switch off must keep the row")
	assert.Equal(t, first.RSAKeySealed, rows[0].RSAKeySealed, "switch off must keep the sealed key")

	again, _ := newFederationService(t, database, true)
	reenabled, err := again.EnsureModerationPerson(ctx)
	require.NoError(t, err)
	require.NotNil(t, reenabled)
	assert.Equal(t, first.RSAKeySealed, reenabled.RSAKeySealed, "re-enable must not re-mint the key")
	assert.Equal(t, first.PublicKeyPEM, reenabled.PublicKeyPEM)
	againDoc := serveOnUserOrigin(again, http.MethodGet, actorPath, nil)
	require.Equal(t, http.StatusOK, againDoc.Code, "body=%s", againDoc.Body.String())
	var firstPerson, againPerson struct {
		PublicKey struct {
			PublicKeyPEM string `json:"publicKeyPem"`
		} `json:"publicKey"`
	}
	require.NoError(t, json.Unmarshal(firstDoc.Body.Bytes(), &firstPerson))
	require.NoError(t, json.Unmarshal(againDoc.Body.Bytes(), &againPerson))
	assert.Equal(t, firstPerson.PublicKey.PublicKeyPEM, againPerson.PublicKey.PublicKeyPEM,
		"re-enable must serve the same public key")
	links := selfLinks(webfingerJRD(t, again, "acct:moderation@coves.social"))
	require.NotEmpty(t, links)
	assert.Equal(t, actorURL, links[0].Href)
}
