-- +goose Up
-- The source URL of each gallery image a bridged post or comment record
-- holds (docs/PROTOCOL.md "Post images"), which the record itself does not
-- carry: path is the record's "collection/rkey" in did's repo, cid the
-- image's blob CID and source_url the URL it was fetched from. One row per
-- (cid, source URL), so two URLs that served the same bytes each keep one.
-- The key holds source_url_sha256 (sha256 of the URL's bytes), not the URL,
-- so a URL of any length fits under the btree entry limit (about 2704
-- bytes) and every image the bridge stores gets its row.
-- The bridge replaces a record's rows in the transaction of each commit that
-- writes it; a commit that deletes the record (the actor scrub's included)
-- clears them, and IndexBlobRefs clears those of records gone from the repo.
-- An edit reads them to carry forward an inline image whose
-- URL fails to fetch for now. Additive: records written before this table
-- have no rows (not backfilled), and their inline images are not carried.
CREATE TABLE record_image_sources (
    did        TEXT NOT NULL,
    path       TEXT NOT NULL,
    cid        TEXT NOT NULL,
    source_url TEXT NOT NULL,
    source_url_sha256 BYTEA NOT NULL,
    PRIMARY KEY (did, path, cid, source_url_sha256)
);

-- +goose Down
DROP TABLE IF EXISTS record_image_sources;
