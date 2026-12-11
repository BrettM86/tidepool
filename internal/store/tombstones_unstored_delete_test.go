package store

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/testutil"
)

// A Delete that found its object unstored lays the origin-wide marker,
// unless a Create mapped the object since: then it lays nothing and reports
// the mapping, so the Delete is retried against the stored object.
func TestRecordUnstoredDeleteMarker(t *testing.T) {
	database := testDB(t)
	testutil.Truncate(t, database, "ap_tombstones", "ap_objects")
	ctx := context.Background()
	tombstones := NewTombstones(database)

	const unstoredID = "https://lemmy.test/post/unstored"
	mapped, err := RecordUnstoredDeleteMarker(ctx, database, unstoredID)
	require.NoError(t, err)
	assert.False(t, mapped)
	marked, err := tombstones.ExistsFor(ctx, unstoredID, "")
	require.NoError(t, err)
	assert.True(t, marked, "an unstored object gets the origin-wide marker")

	mapping := testMapping()
	mapping.APID = "https://lemmy.test/post/storedmeanwhile"
	_, err = NewAPObjects(database).PutMapping(ctx, mapping)
	require.NoError(t, err)
	mapped, err = RecordUnstoredDeleteMarker(ctx, database, mapping.APID)
	require.NoError(t, err)
	assert.True(t, mapped, "an object mapped since the Delete looked is reported")
	marked, err = tombstones.ExistsFor(ctx, mapping.APID, "")
	require.NoError(t, err)
	assert.False(t, marked, "no marker is laid for a mapped object")
}
