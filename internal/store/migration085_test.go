package store

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/db"
)

// TestMigration085_DownRefusesWhilePersonAndGroupShareAName: 085 lets a
// Person and a Group share a local part on one origin. Its Down restores the
// one-name-per-origin key, which such a pair breaks; rolling back would have
// to drop one of the two actors, so Down refuses and leaves both rows.
func TestMigration085_DownRefusesWhilePersonAndGroupShareAName(t *testing.T) {
	database := apActorsTestDB(t)
	t.Cleanup(func() {
		_, _ = database.ExecContext(context.Background(), `TRUNCATE ap_actors RESTART IDENTITY`)
		if err := db.MigrateUp(context.Background(), database); err != nil {
			t.Errorf("restore migrations after the 085 Down: %v", err)
		}
	})
	repo := NewAPActors(database)
	ctx := t.Context()
	const groupDID = "did:plc:gr0upgr0upgr0upgr0upgr0u"

	person := testAPActor()
	person.LocalPart = "tech"
	_, err := repo.Create(ctx, person)
	require.NoError(t, err, "seed the Person tech")
	_, err = repo.Create(ctx, APActor{
		DID:              groupDID,
		Kind:             ActorTypeGroup,
		ActorID:          apActorURL(apActorOrigin, groupDID),
		NormalizedOrigin: apActorOrigin,
		LocalPart:        "tech",
		RSAKeySealed:     []byte{0x02},
		RSAKeyVersion:    1,
		PublicKeyPEM:     apActorPublicKeyPEM,
	})
	require.NoError(t, err, "seed the Group tech")

	err = db.MigrateDownTo(ctx, database, 84)
	require.Error(t, err, "085 Down must refuse while a Person and a Group share a name")
	assert.Contains(t, err.Error(), "version:85)", "the refusal is 085's own")
	assert.Contains(t, err.Error(), "ap_actors_origin_local_part_key", "on the restored name key")

	var kinds []string
	rows, err := database.QueryContext(ctx,
		`SELECT kind FROM ap_actors WHERE local_part = 'tech' ORDER BY kind`)
	require.NoError(t, err)
	defer rows.Close()
	for rows.Next() {
		var kind string
		require.NoError(t, rows.Scan(&kind))
		kinds = append(kinds, kind)
	}
	require.NoError(t, rows.Err())
	assert.Equal(t, []string{string(ActorTypeGroup), string(ActorTypePerson)}, kinds, "both actors survive")
}
