-- +goose Up
-- The Block a hosted Group last announced for one of its community's ban
-- records (docs/PROTOCOL.md "Community removals in hosted Groups"), keyed by the ban record's at-uri: a ban record delete
-- names only that, and it announces the Undo of this Block. It is kept apart
-- from the ban mirror (hosted_community_bans), which a ban listing replaces
-- wholesale, so a listing that no longer has the ban cannot lose the Block a
-- later delete must undo. object_id is the banned actor's AP id, block_id
-- the Block's id, record_cid the ban record CID it was announced for (a
-- replay of the commit that announced it announces nothing) and end_time
-- its endTime (NULL: a permanent ban). The row is removed by the ban
-- record's delete: with the Undo announced, or without one when the Group
-- has no accepted follower. With the service moderation Person absent, no
-- Undo is announced and the row stays.
CREATE TABLE hosted_community_ban_blocks (
    record_uri    TEXT PRIMARY KEY,
    community_did TEXT NOT NULL REFERENCES hosted_communities (did) ON DELETE CASCADE,
    subject_did   TEXT NOT NULL,
    object_id     TEXT NOT NULL,
    block_id      TEXT NOT NULL,
    record_cid    TEXT NOT NULL,
    end_time      TIMESTAMPTZ NULL,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- The roster members a hosted Group's followers know as listed in its
-- moderators collection (docs/PROTOCOL.md "Community removals in hosted Groups"), keyed by the member's role record at-uri:
-- a role record delete names only that, and it announces the Remove of
-- object_id (the member's persona actor id) from the collection. A member
-- enters this table when a live role record announces their Add, or when a
-- mint or reconcile refresh writes the roster while they are in the served
-- collection while the Group has no accepted follower (no Add is announced
-- for them: a follower reads them from the collection). It is kept apart
-- from the roster mirror (hosted_community_roles), which every refresh
-- replaces wholesale, so a refresh that no longer lists a member cannot
-- lose the Remove a later delete must announce; a refresh never deletes a
-- row here. The row is removed by the role record's delete: with the Remove
-- announced, or without one when the Group has no accepted follower.
-- created_at is the clock time the member was listed, part of the
-- preimage of their Add's and Remove's ids.
CREATE TABLE hosted_community_moderator_listings (
    record_uri    TEXT PRIMARY KEY,
    community_did TEXT NOT NULL REFERENCES hosted_communities (did) ON DELETE CASCADE,
    member_did    TEXT NOT NULL,
    object_id     TEXT NOT NULL,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- The ban and role records of a hosted Group whose Block, Undo{Block}, Add
-- or Remove Announce had a delivery cancelled at claim (the Group did not
-- federate, or nobody could act it): the resume replay and the
-- reconciler's retry pass revive the record's cancelled deliveries and
-- send its current state once the Group federates, then drop the row.
CREATE TABLE hosted_community_moderation_owed (
    record_uri    TEXT PRIMARY KEY,
    community_did TEXT NOT NULL REFERENCES hosted_communities (did) ON DELETE CASCADE,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX hosted_community_moderation_owed_community_idx
    ON hosted_community_moderation_owed (community_did);

-- A Group's ban and roster Announces are found by the record they announce
-- (object_at_uri), for the owed replay's revive, through
-- outbound_activities_group_subject_idx, which 108 builds concurrently.

-- Every minted Group's served moderators are listed already: their
-- followers read them from the collection, so none is announced.
INSERT INTO hosted_community_moderator_listings (record_uri, community_did, member_did, object_id)
SELECT roles.record_uri, roles.community_did, roles.member_did, actors.actor_id
FROM hosted_community_roles roles
JOIN ap_actors actors ON actors.did = roles.member_did AND actors.kind = 'person'
    AND actors.enabled AND actors.tombstoned_at IS NULL
WHERE roles.role IN ('owner', 'moderator')
ON CONFLICT (record_uri) DO NOTHING;

-- +goose Down
DROP TABLE IF EXISTS hosted_community_moderation_owed;
DROP TABLE IF EXISTS hosted_community_moderator_listings;
DROP TABLE IF EXISTS hosted_community_ban_blocks;
