package repo

import (
	"context"
	"database/sql"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/db"
)

// TestMigration115_AddsRecordImageSourcesWithoutTouchingRecords: 115 is
// additive. A post record committed at schema 114 (its inline image a link
// facet, as every record before it was) keeps its CID and content through
// the migration, and the new record_image_sources table exists with no rows
// for it: nothing is backfilled. Its key is (did, path, cid,
// source_url_sha256), so a long source URL fits the btree entry limit.
func TestMigration115_AddsRecordImageSourcesWithoutTouchingRecords(t *testing.T) {
	manager, database, _ := testManager(t)
	ctx := context.Background()
	t.Cleanup(func() {
		assert.NoError(t, db.MigrateUp(context.Background(), database), "restore migrations after the 115 test")
	})
	require.NoError(t, db.MigrateDownTo(ctx, database, 114), "roll back to before 115")

	const (
		collection = "social.coves.community.postv2"
		imageURL   = "https://lemmy.world/media/i0.png"
	)
	rkey := testRKey(115)
	// Content "Look x": "x" [5,6) is a link to the inline image.
	record := map[string]any{
		"$type":     collection,
		"community": "did:plc:hostedcommunity00000000001",
		"title":     "a gallery post",
		"content":   "Look x",
		"facets": []any{map[string]any{
			"index":    map[string]any{"byteStart": 5, "byteEnd": 6},
			"features": []any{map[string]any{"$type": "social.coves.richtext.facet#link", "uri": imageURL}},
		}},
		"createdAt": "2026-12-01T10:00:00.000Z",
	}
	committed, err := manager.PutRecord(ctx, testDID, collection, rkey, record)
	require.NoError(t, err)
	before, beforeCID, err := manager.GetRecord(ctx, testDID, collection, rkey)
	require.NoError(t, err)
	require.Equal(t, committed.RecordCID, beforeCID)

	require.NoError(t, db.MigrateUp(ctx, database), "115 must apply over committed records")

	after, afterCID, err := manager.GetRecord(ctx, testDID, collection, rkey)
	require.NoError(t, err)
	assert.Equal(t, beforeCID, afterCID, "the record's CID is unchanged")
	assert.Equal(t, before, after, "the record's content is unchanged")

	var table sql.NullString
	require.NoError(t, database.QueryRowContext(ctx, `SELECT to_regclass('public.record_image_sources')::text`).Scan(&table))
	require.True(t, table.Valid, "migration 115 must create table record_image_sources")
	var rows int
	require.NoError(t, database.QueryRowContext(ctx,
		`SELECT count(*) FROM record_image_sources WHERE did = $1 AND path = $2`,
		testDID, collection+"/"+rkey).Scan(&rows))
	assert.Zero(t, rows, "115 writes no source rows")

	var keyColumns string
	require.NoError(t, database.QueryRowContext(ctx, `
		SELECT string_agg(a.attname, ',' ORDER BY k.ord)
		FROM pg_index i
		CROSS JOIN LATERAL unnest(i.indkey) WITH ORDINALITY AS k(attnum, ord)
		JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum
		WHERE i.indrelid = 'public.record_image_sources'::regclass AND i.indisprimary`).Scan(&keyColumns))
	assert.Equal(t, "did,path,cid,source_url_sha256", keyColumns)
}
