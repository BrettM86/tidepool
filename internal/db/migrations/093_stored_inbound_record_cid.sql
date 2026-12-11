-- +goose Up
-- A remote author's Create or Update of a post in a hosted Group is stored
-- when Tidepool writes the post record, and announced only once Coves's
-- acceptance of that record version appears (native community federation,
-- docs/PROTOCOL.md "Direct deliveries to hosted Groups"). record_cid is the CID of the record version the stored activity
-- produced, so an acceptance finds the activity for the CID it accepted; it
-- is NULL for every other stored activity (votes, comments, deletes).
ALTER TABLE stored_inbound_activities ADD COLUMN record_cid TEXT;

CREATE INDEX idx_stored_inbound_activities_subject_record
    ON stored_inbound_activities (group_did, subject_uri, record_cid)
    WHERE record_cid IS NOT NULL;

-- +goose Down
DROP INDEX IF EXISTS idx_stored_inbound_activities_subject_record;
ALTER TABLE stored_inbound_activities DROP COLUMN IF EXISTS record_cid;
