package store

import (
	"context"
	"database/sql"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/db"
	"tidepool/internal/testutil"
)

// instanceColumn is one instances column as information_schema reports it.
type instanceColumn struct {
	dataType   string
	nullable   string
	defaultSQL sql.NullString
}

func instanceColumns(t *testing.T, database *sql.DB) map[string]instanceColumn {
	t.Helper()
	rows, err := database.QueryContext(context.Background(), `
		SELECT column_name, data_type, is_nullable, column_default
		FROM information_schema.columns
		WHERE table_schema = current_schema() AND table_name = 'instances'`)
	require.NoError(t, err)
	defer rows.Close()
	out := map[string]instanceColumn{}
	for rows.Next() {
		var name string
		var col instanceColumn
		require.NoError(t, rows.Scan(&name, &col.dataType, &col.nullable, &col.defaultSQL))
		out[name] = col
	}
	require.NoError(t, rows.Err())
	return out
}

// TestMigration116_RateLimitHoldColumns: 116 adds the two stored holds and
// the fetch 429 streak to instances; a row that existed before it reads no
// holds and a zero streak; Down removes exactly those three columns.
func TestMigration116_RateLimitHoldColumns(t *testing.T) {
	database := testutil.DB(t)
	ctx := t.Context()
	t.Cleanup(func() {
		if _, err := database.ExecContext(context.Background(), `TRUNCATE instances`); err != nil {
			t.Errorf("truncate instances after the 116 Down: %v", err)
		}
		if err := db.MigrateUp(context.Background(), database); err != nil {
			t.Errorf("restore migrations after the 116 Down: %v", err)
		}
	})
	testutil.Truncate(t, database, "instances")
	// Compare against version 116 itself, so columns later migrations add to
	// instances are not counted as removed by 116's Down.
	require.NoError(t, db.MigrateDownTo(ctx, database, 116))

	migrated := instanceColumns(t, database)
	assert.Equal(t, instanceColumn{dataType: "timestamp with time zone", nullable: "YES"},
		migrated["fetch_rate_limited_until"], "fetch_rate_limited_until: timestamptz NULL, no default")
	assert.Equal(t, instanceColumn{dataType: "integer", nullable: "NO", defaultSQL: sql.NullString{String: "0", Valid: true}},
		migrated["fetch_rate_limited_streak"], "fetch_rate_limited_streak: integer NOT NULL DEFAULT 0")
	assert.Equal(t, instanceColumn{dataType: "timestamp with time zone", nullable: "YES"},
		migrated["delivery_rate_limited_until"], "delivery_rate_limited_until: timestamptz NULL, no default")

	require.NoError(t, db.MigrateDownTo(ctx, database, 115))
	rolledBack := instanceColumns(t, database)
	var removed, added []string
	for name := range migrated {
		if _, ok := rolledBack[name]; !ok {
			removed = append(removed, name)
		}
	}
	for name := range rolledBack {
		if _, ok := migrated[name]; !ok {
			added = append(added, name)
		}
	}
	assert.ElementsMatch(t,
		[]string{"fetch_rate_limited_until", "fetch_rate_limited_streak", "delivery_rate_limited_until"},
		removed, "Down removes exactly the three 116 columns")
	assert.Empty(t, added, "Down adds no column")

	_, err := database.ExecContext(ctx,
		`INSERT INTO instances (host, software_name, fetched_at) VALUES ('peer.example', 'lemmy', '2026-12-12T10:00:00Z')`)
	require.NoError(t, err, "seed a row at version 115")
	require.NoError(t, db.MigrateUp(ctx, database))

	var fetchUntil, deliveryUntil sql.NullTime
	var streak int
	require.NoError(t, database.QueryRowContext(ctx, `
		SELECT fetch_rate_limited_until, fetch_rate_limited_streak, delivery_rate_limited_until
		FROM instances WHERE host = 'peer.example'`).Scan(&fetchUntil, &streak, &deliveryUntil))
	assert.False(t, fetchUntil.Valid, "pre-116 row has no fetch hold")
	assert.Equal(t, 0, streak, "pre-116 row has a zero streak")
	assert.False(t, deliveryUntil.Valid, "pre-116 row has no delivery hold")
}
