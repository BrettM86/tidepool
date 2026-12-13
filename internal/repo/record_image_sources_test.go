package repo

import (
	"context"
	"database/sql"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/testutil"
)

func insertImageSource(t *testing.T, database *sql.DB, did, path, cid, sourceURL string) {
	t.Helper()
	_, err := database.Exec(`
		INSERT INTO record_image_sources (did, path, cid, source_url, source_url_sha256)
		VALUES ($1, $2, $3, $4, sha256(convert_to($4, 'UTF8')))`, did, path, cid, sourceURL)
	require.NoError(t, err)
}

func imageSourceURLs(t *testing.T, database *sql.DB, did, path string) []string {
	t.Helper()
	rows, err := database.Query(`
		SELECT source_url FROM record_image_sources
		WHERE did = $1 AND path = $2 ORDER BY source_url`, did, path)
	require.NoError(t, err)
	defer func() { _ = rows.Close() }()
	var urls []string
	for rows.Next() {
		var url string
		require.NoError(t, rows.Scan(&url))
		urls = append(urls, url)
	}
	require.NoError(t, rows.Err())
	return urls
}

// TestDeleteRecordClearsItsImageSources: a delete commit removes the deleted
// record's record_image_sources rows, as it clears its record_blob_refs, and
// leaves another record's rows alone. The scrub deletes records by the same
// commits.
func TestDeleteRecordClearsItsImageSources(t *testing.T) {
	manager, database, _ := testManager(t)
	testutil.Truncate(t, database, "record_image_sources")
	ctx := context.Background()

	deletedRKey, keptRKey := testRKey(1), testRKey(2)
	_, err := manager.PutRecord(ctx, testDID, testCollection, deletedRKey, testRecord("deleted"))
	require.NoError(t, err)
	_, err = manager.PutRecord(ctx, testDID, testCollection, keptRKey, testRecord("kept"))
	require.NoError(t, err)
	deletedPath := testCollection + "/" + deletedRKey
	keptPath := testCollection + "/" + keptRKey
	insertImageSource(t, database, testDID, deletedPath, "bafkreideleted", "https://lemmy.world/pictrs/image/deleted.png")
	insertImageSource(t, database, testDID, keptPath, "bafkreikept", "https://lemmy.world/pictrs/image/kept.png")

	_, err = manager.DeleteRecord(ctx, testDID, testCollection, deletedRKey)
	require.NoError(t, err)

	assert.Empty(t, imageSourceURLs(t, database, testDID, deletedPath), "the deleted record's source rows are gone")
	assert.Equal(t, []string{"https://lemmy.world/pictrs/image/kept.png"},
		imageSourceURLs(t, database, testDID, keptPath), "another record's source rows stay")
}

// TestIndexBlobRefsClearsImageSourcesOfRecordsNoLongerInTheRepo: the per-DID
// rebuild drops record_image_sources rows whose record is gone from did's
// repo and keeps the rows of its current records, which cannot be rebuilt
// (the record does not carry its source URLs). Another DID's rows stay.
func TestIndexBlobRefsClearsImageSourcesOfRecordsNoLongerInTheRepo(t *testing.T) {
	manager, database, _ := testManager(t)
	testutil.Truncate(t, database, "record_image_sources")
	ctx := context.Background()
	const otherDID = "did:plc:yk4dd2qkboz2yv6tpubpc6co"

	liveRKey := testRKey(1)
	_, err := manager.PutRecord(ctx, testDID, testCollection, liveRKey, testRecord("live"))
	require.NoError(t, err)
	livePath := testCollection + "/" + liveRKey
	gonePath := testCollection + "/" + testRKey(2)
	insertImageSource(t, database, testDID, livePath, "bafkreilive", "https://lemmy.world/pictrs/image/live.png")
	insertImageSource(t, database, testDID, gonePath, "bafkreigone", "https://lemmy.world/pictrs/image/gone.png")
	insertImageSource(t, database, otherDID, gonePath, "bafkreiother", "https://lemmy.world/pictrs/image/other.png")

	require.NoError(t, manager.IndexBlobRefs(ctx, testDID))

	assert.Equal(t, []string{"https://lemmy.world/pictrs/image/live.png"},
		imageSourceURLs(t, database, testDID, livePath), "a current record's source rows stay")
	assert.Empty(t, imageSourceURLs(t, database, testDID, gonePath), "a gone record's source rows are cleared")
	assert.Equal(t, []string{"https://lemmy.world/pictrs/image/other.png"},
		imageSourceURLs(t, database, otherDID, gonePath), "another DID's rows stay")
}
