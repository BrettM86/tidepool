-- +goose Up
-- Fails fast rather than queue every writer behind this file's locks while
-- the previous server still serves (see docs/DEPLOY.md "Migrations 085–114").
SET LOCAL lock_timeout = '5s';
-- A fourth unsent transition (see 089):
--   reply_held  a reply made while its thread's root post is removed; Coves
--               shows it once the post is restored, so it is announced then,
--               in thread order, and never before.
ALTER TABLE group_announce_states DROP CONSTRAINT group_announce_states_unsent_transition_check;
ALTER TABLE group_announce_states ADD CONSTRAINT group_announce_states_unsent_transition_check
    CHECK (unsent_transition IN ('create_withheld', 'update_owed', 'delete_owed', 'reply_held'));

-- The held replies RetryOwed looks for (store.heldReplyOwedSQL).
CREATE INDEX group_announce_states_reply_held_idx
    ON group_announce_states (group_did)
    WHERE unsent_transition = 'reply_held';

-- A thread's comments by its root post: what a root's restore or a Group's
-- replay announces (store.ThreadCatchUpForUpdateTx,
-- ThreadCatchUpRootsForUpdateTx).
CREATE INDEX group_announce_states_thread_root_idx
    ON group_announce_states (group_did, (record -> 'reply' -> 'root' ->> 'uri'))
    WHERE subject_kind = 'comment';

-- A held reply was never announced, so, like a create withheld, it owes no
-- removal transition (store removalOwedSQL, spelled the same).
DROP INDEX IF EXISTS group_announce_states_removal_owed_idx;
CREATE INDEX group_announce_states_removal_owed_idx
    ON group_announce_states (group_did)
    WHERE (state = 'removed' AND announced_removal IS DISTINCT FROM 'removed'
           AND unsent_transition IS DISTINCT FROM 'create_withheld' AND unsent_transition IS DISTINCT FROM 'reply_held')
       OR (state = 'announced' AND announced_removal IN ('removed', 'partial'));

-- Why a pending delivery must not go out as the actor its payload names
-- (store.DeliveryAwaitingServicePerson): set only by an operator's actor
-- cancel of a moderator while no service moderation Person exists, cleared
-- only when the Announce is rebuilt for that Person
-- (store.ReassignModerationActivityTx). Its own column, so no release,
-- park or retry, which all rewrite last_error_class, can erase it.
-- The constant default adds the column without a rewrite; its CHECK is
-- added NOT VALID (no scan under this file's lock) and validated by 108.
ALTER TABLE outbound_deliveries ADD COLUMN reroute_reason text NOT NULL DEFAULT '';
ALTER TABLE outbound_deliveries ADD CONSTRAINT outbound_deliveries_reroute_reason_check
    CHECK (reroute_reason IN ('', 'awaiting_service_person')) NOT VALID;

-- +goose Down
-- A held reply becomes withheld: it was never sent, and the older code has
-- no restore that would send it, so it stays unannounced rather than going
-- out at an edit.
UPDATE group_announce_states SET unsent_transition = 'create_withheld' WHERE unsent_transition = 'reply_held';
DROP INDEX IF EXISTS group_announce_states_thread_root_idx;
DROP INDEX IF EXISTS group_announce_states_reply_held_idx;
DROP INDEX IF EXISTS group_announce_states_removal_owed_idx;
CREATE INDEX group_announce_states_removal_owed_idx
    ON group_announce_states (group_did)
    WHERE (state = 'removed' AND announced_removal IS DISTINCT FROM 'removed'
           AND unsent_transition IS DISTINCT FROM 'create_withheld')
       OR (state = 'announced' AND announced_removal IN ('removed', 'partial'));
ALTER TABLE group_announce_states DROP CONSTRAINT group_announce_states_unsent_transition_check;
ALTER TABLE group_announce_states ADD CONSTRAINT group_announce_states_unsent_transition_check
    CHECK (unsent_transition IN ('create_withheld', 'update_owed', 'delete_owed'));
ALTER TABLE outbound_deliveries DROP COLUMN reroute_reason;
