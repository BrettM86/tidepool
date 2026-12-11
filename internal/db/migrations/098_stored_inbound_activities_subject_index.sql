-- +goose Up
-- GET /ap/object of a hosted Group's subject checks whether the Group
-- stored an inbound activity for it (a remote author's subject, served by
-- its origin) on every uncached request, and the resume replay looks up a
-- subject's stored activities by kind. Migration 093's index on the same
-- columns is partial (record_cid IS NOT NULL), so neither lookup can use it.
CREATE INDEX idx_stored_inbound_activities_subject
    ON stored_inbound_activities (group_did, subject_uri);

-- +goose Down
DROP INDEX IF EXISTS idx_stored_inbound_activities_subject;
