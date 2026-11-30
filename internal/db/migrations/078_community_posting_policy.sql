-- +goose Up
-- A Group document's postingRestrictedToMods flag and its moderators
-- collection, so accept can refuse a native post the peer would drop: PieFed
-- refuses a non-moderator's post into a restricted community
-- (app/utils.py:2111-2118), Mbin a non-moderator's into a restricted magazine
-- (src/Entity/Magazine.php:517-532). posting_moderators holds the collection's
-- actor IRIs. Rows from before this migration read unrestricted until a Group
-- fetch records the policy. Nothing schedules that fetch: accept reads the
-- stored row, and an expired TTL alone triggers no refetch, so a community with
-- no inbound activity and no Update{Group} stays unrestricted. The one-time
-- POST /admin/communities/refresh-profile {"all":true} walk after this
-- migration records the policy for existing rows.
ALTER TABLE communities
    ADD COLUMN posting_restricted_to_mods BOOLEAN NOT NULL DEFAULT false,
    ADD COLUMN posting_moderators TEXT[] NOT NULL DEFAULT '{}';

-- +goose Down
ALTER TABLE communities
    DROP COLUMN posting_moderators,
    DROP COLUMN posting_restricted_to_mods;
