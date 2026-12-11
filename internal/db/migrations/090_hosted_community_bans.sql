-- +goose Up
-- Fails fast rather than queue every writer behind this file's locks while
-- the previous server still serves (see docs/DEPLOY.md "Migrations 085–114").
SET LOCAL lock_timeout = '5s';
-- The hosted community ban mirror (native community federation, docs/PROTOCOL.md "Direct deliveries to hosted Groups"):
-- each Coves-hosted community's social.coves.moderation.ban records, loaded
-- at reconcile with com.atproto.repo.listRecords and kept current from the
-- firehose. Coves rewrites a ban in place at its deterministic key
-- (BanRecordKey(subject)), so a community holds one row per subject.
-- expires_at NULL is a permanent ban. moderator_did is the record's optional
-- moderator, stored when present.
CREATE TABLE hosted_community_bans (
    community_did TEXT NOT NULL,
    subject_did   TEXT NOT NULL,
    expires_at    TIMESTAMPTZ NULL,
    record_uri    TEXT NOT NULL,
    record_cid    TEXT NOT NULL DEFAULT '',
    moderator_did TEXT NULL,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT hosted_community_bans_community_subject_key UNIQUE (community_did, subject_did)
);

-- A ban record delete names the record only by its at-uri.
CREATE INDEX hosted_community_bans_record_uri_idx ON hosted_community_bans (record_uri);

-- A ban record delete consumed from the firehose, kept so that a
-- listRecords listing that read the record before the delete (it started
-- before deleted_at) cannot put the ban back. A listing of the community
-- prunes the tombstones older than its start.
CREATE TABLE hosted_community_ban_deletes (
    record_uri    TEXT PRIMARY KEY,
    community_did TEXT NOT NULL,
    deleted_at    TIMESTAMPTZ NOT NULL
);

-- Native comments have no acceptance record, so a comment row carries no
-- acceptance_rkey; a post row still always does.
ALTER TABLE group_announce_states ALTER COLUMN acceptance_rkey DROP NOT NULL;
ALTER TABLE group_announce_states ADD CONSTRAINT group_announce_states_post_acceptance_rkey_check
    CHECK (subject_kind <> 'post' OR acceptance_rkey IS NOT NULL);

-- The vote record CID a Group-announced vote went out under, so a replayed
-- vote commit at the same CID announces nothing. NULL on direct-path rows.
ALTER TABLE outbound_votes ADD COLUMN record_cid TEXT NULL;

-- A hosted Group's vote retraction recorded while the Group did not
-- federate: its Undo is owed to the resume replay (fanout ReplayOwedTx and
-- RetryOwed), which sends it
-- once and clears this. NULL on every other row.
-- The CHECK is added NOT VALID (no scan under this file's lock); 108
-- validates it.
ALTER TABLE outbound_votes ADD COLUMN unsent_transition TEXT NULL;
ALTER TABLE outbound_votes ADD CONSTRAINT outbound_votes_unsent_transition_check
    CHECK (unsent_transition IN ('undo_owed')) NOT VALID;

-- +goose Down
ALTER TABLE outbound_votes DROP COLUMN IF EXISTS unsent_transition;
ALTER TABLE outbound_votes DROP COLUMN IF EXISTS record_cid;
ALTER TABLE group_announce_states DROP CONSTRAINT IF EXISTS group_announce_states_post_acceptance_rkey_check;
DELETE FROM group_announce_states WHERE acceptance_rkey IS NULL;
ALTER TABLE group_announce_states ALTER COLUMN acceptance_rkey SET NOT NULL;
DROP TABLE IF EXISTS hosted_community_ban_deletes;
DROP TABLE IF EXISTS hosted_community_bans;
