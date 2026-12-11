-- +goose Up
-- Fails fast rather than queue every writer behind this file's locks while
-- the previous server still serves (see docs/DEPLOY.md "Migrations 085–114").
SET LOCAL lock_timeout = '5s';
-- Remote actors whose Follow of a hosted Group was accepted (native community
-- federation, docs/PROTOCOL.md "Follows of hosted Groups"). One row per (Group, follower), refreshed by a repeated
-- Follow; the inbox is the follower's sharedInbox, or its inbox when it has
-- none. A Group-signed delivery goes only to an inbox listed here for that
-- Group (store.GroupFollowers.IsFollowerInbox).
CREATE TABLE group_followers (
    group_did         TEXT NOT NULL,
    follower_actor_id TEXT NOT NULL,
    follower_inbox    TEXT NOT NULL,
    state             TEXT NOT NULL,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (group_did, follower_actor_id)
);

-- The worker's follower-inbox check reads by (Group, inbox).
CREATE INDEX group_followers_group_inbox_idx
    ON group_followers (group_did, follower_inbox);

-- A Group-signed delivery carries the Group's actor id here, and no other
-- delivery sets it: the column is the Group-row discriminator. A row with it
-- set takes the worker's Group gates (kill switch scoped on the Group,
-- claim-time federating check, follower-inbox check in place of the
-- same-authority check, no inbox re-resolve), and it is the row's community
-- for the kill switches and the admin cancel and redrive by community. Its
-- ordering key is "<Group actor id> <inbox>", so the key is not the
-- community. NULL on every other delivery.
ALTER TABLE outbound_deliveries ADD COLUMN kill_switch_community TEXT NULL;
COMMENT ON COLUMN outbound_deliveries.kill_switch_community IS
    'Group-signed row discriminator: the Group actor id; ordering_key is "<this> <inbox>". NULL on every other row.';

-- The ordering key of a Group-signed row starts with its Group's actor id
-- and a space. NOT VALID skips the scan of existing rows, every one NULL
-- here, under this file's lock; new and updated rows are checked, and 108
-- validates the existing ones without blocking writes.
ALTER TABLE outbound_deliveries ADD CONSTRAINT outbound_deliveries_group_ordering_key_check
    CHECK (kill_switch_community IS NULL
           OR (kill_switch_community <> ''
               AND starts_with(ordering_key, kill_switch_community || ' ')))
    NOT VALID;

-- +goose Down
ALTER TABLE outbound_deliveries DROP CONSTRAINT IF EXISTS outbound_deliveries_group_ordering_key_check;
ALTER TABLE outbound_deliveries DROP COLUMN IF EXISTS kill_switch_community;
DROP TABLE IF EXISTS group_followers;
