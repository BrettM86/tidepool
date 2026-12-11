-- +goose Up
-- The resume replay's retry pass (fanout.Service.RetryOwed) finds the
-- federating Groups that still hold owed transitions on every reconciler
-- tick. Owed rows are few among all announce states and votes, so each
-- lookup reads only them. outbound_votes_undo_owed_idx, on the existing
-- outbound_votes table, is built concurrently by 108.
CREATE INDEX group_announce_states_owed_idx
    ON group_announce_states (group_did)
    WHERE unsent_transition IN ('update_owed', 'delete_owed');

-- +goose Down
DROP INDEX IF EXISTS outbound_votes_undo_owed_idx;
DROP INDEX IF EXISTS group_announce_states_owed_idx;
