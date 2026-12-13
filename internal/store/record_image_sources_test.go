package store

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/testutil"
)

// ReplaceTx stores a row for a 4000-byte source URL, which is over the
// btree entry limit (about 2704 bytes) and fits because the key holds the
// URL's sha256; a repeated (cid, url) stores one row.
func TestRecordImageSourcesReplaceStoresLongURL(t *testing.T) {
	const (
		did  = "did:plc:imagesourcelimit0000001"
		path = "social.coves.community.postv2/3kimagesource"
	)
	db := testutil.DB(t)
	testutil.Truncate(t, db, "record_image_sources")
	ctx := context.Background()
	prefix := "https://lemmy.world/media/a.png?sig="
	long := prefix + strings.Repeat("k", 4000-len(prefix))
	require.Len(t, long, 4000)

	tx, err := db.BeginTx(ctx, nil)
	require.NoError(t, err)
	err = NewRecordImageSources(db).ReplaceTx(ctx, tx, did, path, []RecordImageSource{
		{CID: "bafkreilong", URL: long},
		{CID: "bafkreilong", URL: long},
		{CID: "bafkreishort", URL: prefix},
	})
	require.NoError(t, err)
	require.NoError(t, tx.Commit())

	sources, err := NewRecordImageSources(db).List(ctx, did, path)
	require.NoError(t, err)
	assert.Equal(t, []RecordImageSource{
		{CID: "bafkreilong", URL: long},
		{CID: "bafkreishort", URL: prefix},
	}, sources)
}
