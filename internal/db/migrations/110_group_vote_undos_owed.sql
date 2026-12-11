-- +goose NO TRANSACTION
-- +goose Up
-- vote_undos_owed_at: when a delivery of one of the Group's Announces of a
-- vote Undo was cancelled at its claim with no outbound_votes row to mark
-- undo_owed (a native voter's row a delivery to another inbox settled, or a
-- remote voter's re-announced Undo, which has none). The owed-transition
-- retry reads the Group while it is set, and the resume replay clears it
-- once it has revived those deliveries (store.ReviveGroupVoteUndosTx).
--
-- The indexes serve the Group-wide scans of the owed replay and of a
-- cancelled Accept: the revive starts from the deliveries cancelled because
-- their Group did not federate, the owed vote Undo check looks the Group's
-- Announce of one vote up by its inner id, and an unconfirmed follower's
-- Accepts are looked up by the follower they name. They follow 108: built
-- CONCURRENTLY, each statement on its own (safe to rerun), and the last
-- statement refuses to finish while any is INVALID (DROP INDEX CONCURRENTLY
-- it and rerun). The column add takes a short ACCESS EXCLUSIVE lock, bounded
-- by lock_timeout, which is reset before the index builds.
SET lock_timeout = '5s';
ALTER TABLE hosted_communities ADD COLUMN IF NOT EXISTS vote_undos_owed_at TIMESTAMPTZ NULL;
RESET lock_timeout;
CREATE INDEX CONCURRENTLY IF NOT EXISTS outbound_deliveries_group_not_federating_idx
    ON outbound_deliveries (activity_id)
    WHERE state = 'cancelled' AND last_error_class = 'group_not_federating';
CREATE INDEX CONCURRENTLY IF NOT EXISTS outbound_activities_group_vote_undo_idx
    ON outbound_activities (actor_did)
    WHERE kind = 'Announce' AND inner_kind = 'Undo';
CREATE INDEX CONCURRENTLY IF NOT EXISTS outbound_activities_group_vote_inner_idx
    ON outbound_activities (actor_did, (payload -> 'object' ->> 'id'))
    WHERE kind = 'Announce' AND inner_kind IN ('Like', 'Dislike');
CREATE INDEX CONCURRENTLY IF NOT EXISTS outbound_activities_group_accept_follower_idx
    ON outbound_activities (actor_did, (payload -> 'object' ->> 'actor'))
    WHERE kind = 'Accept';
-- +goose StatementBegin
DO $$
DECLARE
    invalid text;
BEGIN
    SELECT string_agg(c.relname, ', ' ORDER BY c.relname) INTO invalid
    FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid
    WHERE NOT i.indisvalid
      AND c.relname IN ('outbound_deliveries_group_not_federating_idx', 'outbound_activities_group_vote_undo_idx',
                        'outbound_activities_group_vote_inner_idx', 'outbound_activities_group_accept_follower_idx');
    IF invalid IS NOT NULL THEN
        RAISE EXCEPTION 'migration 110: INVALID index % left by a failed CONCURRENTLY build: DROP INDEX CONCURRENTLY it and rerun', invalid;
    END IF;
END
$$;
-- +goose StatementEnd

-- +goose Down
DROP INDEX CONCURRENTLY IF EXISTS outbound_activities_group_accept_follower_idx;
DROP INDEX CONCURRENTLY IF EXISTS outbound_activities_group_vote_inner_idx;
DROP INDEX CONCURRENTLY IF EXISTS outbound_activities_group_vote_undo_idx;
DROP INDEX CONCURRENTLY IF EXISTS outbound_deliveries_group_not_federating_idx;
ALTER TABLE hosted_communities DROP COLUMN IF EXISTS vote_undos_owed_at;
