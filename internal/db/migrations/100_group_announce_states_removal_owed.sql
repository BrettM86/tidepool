-- +goose Up
-- The resume replay and its retry pass (fanout.Service.RetryOwed) find the
-- subjects whose removal state differs from the one last announced to
-- followers (store removalOwedSQL); a claim-time cancel of a moderation
-- Announce finds its subject by the Delete it announced or undid. Both are
-- few among all announce states, so each lookup reads only them.
CREATE INDEX group_announce_states_removal_owed_idx
    ON group_announce_states (group_did)
    WHERE (state = 'removed' AND announced_removal IS DISTINCT FROM 'removed'
           AND unsent_transition IS DISTINCT FROM 'create_withheld')
       OR (state = 'announced' AND announced_removal IN ('removed', 'partial'));
CREATE INDEX group_announce_states_removal_delete_idx
    ON group_announce_states (group_did, removal_delete_id)
    WHERE removal_delete_id <> '';

-- +goose Down
DROP INDEX IF EXISTS group_announce_states_removal_delete_idx;
DROP INDEX IF EXISTS group_announce_states_removal_owed_idx;
