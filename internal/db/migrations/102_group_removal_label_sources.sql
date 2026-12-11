-- +goose Up
-- Instance takedowns join a hosted Group subject's removal sources (docs/PROTOCOL.md "Coves instance takedowns"):
--   record_label     a `!takedown` label on the subject's at-uri;
--   account_label    a `!takedown` label on its author's DID;
--   account_status   its author's PDS account status takendown;
--   community_label  a `!takedown` label on the Group's community DID.
-- A label source is keyed by the labeled uri and an account-status source by
-- the author's DID, so one author's or one community's source sits on every
-- subject it covers: the subject joins the key.
ALTER TABLE group_removal_sources DROP CONSTRAINT group_removal_sources_source_kind_check;
ALTER TABLE group_removal_sources ADD CONSTRAINT group_removal_sources_source_kind_check
    CHECK (source_kind IN ('community_removal', 'record_label', 'account_label', 'account_status', 'community_label'));
ALTER TABLE group_removal_sources DROP CONSTRAINT group_removal_sources_pkey;
ALTER TABLE group_removal_sources ADD PRIMARY KEY (group_did, source_kind, source_key, subject_uri);

-- An account label's negation and an account status change find the
-- sources of one author across every Group.
CREATE INDEX group_removal_sources_kind_key_idx
    ON group_removal_sources (source_kind, source_key);

-- +goose Down
-- Lossy: the instance takedown sources are deleted, and a subject they alone
-- removed stays `removed` with an empty source set (nothing announces its
-- restore). Accepted for a rollback.
DROP INDEX IF EXISTS group_removal_sources_kind_key_idx;
DELETE FROM group_removal_sources WHERE source_kind <> 'community_removal';
ALTER TABLE group_removal_sources DROP CONSTRAINT group_removal_sources_pkey;
ALTER TABLE group_removal_sources ADD PRIMARY KEY (group_did, source_kind, source_key);
ALTER TABLE group_removal_sources DROP CONSTRAINT group_removal_sources_source_kind_check;
ALTER TABLE group_removal_sources ADD CONSTRAINT group_removal_sources_source_kind_check
    CHECK (source_kind IN ('community_removal'));
