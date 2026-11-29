-- +goose Up
-- The blob CIDs each record of a hosted repo references, kept by every
-- commit in its own transaction: path is the record's "collection/rkey". The
-- withhold check reads it to find another live record of an owner that
-- references a CID.
CREATE TABLE record_blob_refs (
    did  TEXT NOT NULL,
    path TEXT NOT NULL,
    cid  TEXT NOT NULL,
    PRIMARY KEY (did, cid, path)
);

-- A commit replaces the references of each record it writes or deletes.
CREATE INDEX record_blob_refs_did_path ON record_blob_refs (did, path);

-- +goose Down
DROP TABLE IF EXISTS record_blob_refs;
