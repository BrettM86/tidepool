-- +goose Up
-- The Group cache invalidates every Group whose served documents show an
-- actor when the actor's persona is opted out, disabled or tombstoned
-- (store.AnnounceStates.GroupsShowingActor): the Groups holding a subject it
-- authored and the Groups whose roster holds it. The purge reads them under
-- its locks, so neither read scans its table.
CREATE INDEX group_announce_states_author_did_idx
    ON group_announce_states (author_did);
CREATE INDEX hosted_community_roles_member_did_idx
    ON hosted_community_roles (member_did);

-- +goose Down
DROP INDEX IF EXISTS hosted_community_roles_member_did_idx;
DROP INDEX IF EXISTS group_announce_states_author_did_idx;
