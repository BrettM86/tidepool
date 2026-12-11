-- +goose Up
-- The removal sources of a subject (a post or comment) in a hosted Group
-- (docs/PROTOCOL.md "Community removals in hosted Groups"): while any source stands, the subject is removed from followers.
-- One row per source, keyed by its kind and its own key. The only kind is
-- community_removal: a social.coves.community.removal record in the Group's
-- repo, keyed by the record's at-uri (a record delete names only that), with
-- the record's code, the moderator DID it names (NULL when it names none)
-- and its CID. A source belongs to its hosted Group's row.
CREATE TABLE group_removal_sources (
    group_did     TEXT NOT NULL REFERENCES hosted_communities (did) ON DELETE CASCADE,
    source_kind   TEXT NOT NULL CHECK (source_kind IN ('community_removal')),
    source_key    TEXT NOT NULL,
    subject_uri   TEXT NOT NULL,
    code          TEXT NOT NULL DEFAULT '',
    moderator_did TEXT NULL,
    record_cid    TEXT NOT NULL DEFAULT '',
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (group_did, source_kind, source_key)
);

-- Whether a subject's source set is empty is read on every removal event.
CREATE INDEX group_removal_sources_subject_idx
    ON group_removal_sources (group_did, subject_uri);

-- state removed: the subject's source set is non-empty, and followers were
-- (or, while the Group does not federate, are owed) its removal.
ALTER TABLE group_announce_states DROP CONSTRAINT group_announce_states_state_check;
ALTER TABLE group_announce_states ADD CONSTRAINT group_announce_states_state_check
    CHECK (state IN ('announced', 'held', 'deleted', 'removed'));

-- removal_hold is what a post's restore waits on, a post having an
-- acceptance record and a comment none:
--   acceptance_missing  a removed post whose acceptance is deleted: clearing
--                       its sources holds it until the acceptance returns;
--   restore_owed        a held post whose sources cleared before its
--                       acceptance returned: the acceptance create announces
--                       the restore (Undo{Delete}) and nothing else.
-- removal_code, removal_actor_id and removal_author_did are the code and the
-- resolved inner actor (its DID, NULL for the service Person) of the latest
-- removal decided for the subject; removal_delete_id is the id of the Delete
-- last announced for it, which a restore's Undo embeds. announced_removal is
-- the removal state last announced to followers: removed (a Delete), restored
-- (its Undo), partial (a delivery of the latest of them was cancelled at
-- claim, so followers may hold either state and the replay sends the
-- current one again), NULL when neither was.
ALTER TABLE group_announce_states
    ADD COLUMN removal_hold TEXT NULL
        CHECK (removal_hold IN ('acceptance_missing', 'restore_owed')),
    ADD COLUMN removal_code TEXT NOT NULL DEFAULT '',
    ADD COLUMN removal_actor_id TEXT NOT NULL DEFAULT '',
    ADD COLUMN removal_author_did TEXT NULL,
    ADD COLUMN removal_delete_id TEXT NOT NULL DEFAULT '',
    ADD COLUMN announced_removal TEXT NULL
        CHECK (announced_removal IN ('removed', 'restored', 'partial'));

-- +goose Down
ALTER TABLE group_announce_states
    DROP COLUMN IF EXISTS announced_removal,
    DROP COLUMN IF EXISTS removal_delete_id,
    DROP COLUMN IF EXISTS removal_author_did,
    DROP COLUMN IF EXISTS removal_actor_id,
    DROP COLUMN IF EXISTS removal_code,
    DROP COLUMN IF EXISTS removal_hold;
UPDATE group_announce_states SET state = 'held' WHERE state = 'removed';
ALTER TABLE group_announce_states DROP CONSTRAINT group_announce_states_state_check;
ALTER TABLE group_announce_states ADD CONSTRAINT group_announce_states_state_check
    CHECK (state IN ('announced', 'held', 'deleted'));
DROP TABLE IF EXISTS group_removal_sources;
