-- +goose Up
-- Every accepted remote follower of a hosted Group gets a Tidepool identity
-- and a social.coves.community.subscription record in that identity's repo,
-- which Coves counts (native community federation, docs/PROTOCOL.md "Follows of hosted Groups").
--
--   follower_did        the follower's Tidepool DID, once the record is written
--   subscription_uri    the at-uri of that record (set together with
--                       follower_did, exactly while subscribed or removing)
--   subscription_state  pending           no record yet (mint or write not done;
--                                         the sweep retries)
--                       subscribed        the record exists at subscription_uri
--                       consent_withheld  the follower withholds bridging
--                                         consent (#nobridge or #nobot in its
--                                         profile, or its identity is nobridge
--                                         or deleted): never minted, no
--                                         record, still fanned out to, not
--                                         retried
--                       removing          the follow ended while a record
--                                         exists: no follower read returns the
--                                         row; the record is deleted, then the
--                                         row (at once where the ending path
--                                         can, otherwise by the sweep)
-- Existing rows start pending: the sweep subscribes them, or moves them to
-- consent_withheld when the follower withholds consent.
ALTER TABLE group_followers
    ADD COLUMN follower_did TEXT NULL,
    ADD COLUMN subscription_uri TEXT NULL,
    ADD COLUMN subscription_state TEXT NOT NULL DEFAULT 'pending',
    ADD CONSTRAINT group_followers_subscription_state_check
        CHECK (subscription_state IN ('pending', 'subscribed', 'consent_withheld', 'removing')),
    ADD CONSTRAINT group_followers_subscription_record_check
        CHECK ((subscription_state IN ('subscribed', 'removing'))
               = (subscription_uri IS NOT NULL AND follower_did IS NOT NULL)),
    ADD CONSTRAINT group_followers_subscription_did_check
        CHECK ((subscription_uri IS NULL) = (follower_did IS NULL));

-- The sweep reads pending and removing rows.
CREATE INDEX group_followers_subscription_work_idx
    ON group_followers (subscription_state, group_did, follower_actor_id)
    WHERE subscription_state IN ('pending', 'removing');

-- Self-Delete and consent withdrawal end a follower's follows of every Group.
CREATE INDEX group_followers_follower_idx ON group_followers (follower_actor_id);

-- +goose Down
DROP INDEX IF EXISTS group_followers_follower_idx;
DROP INDEX IF EXISTS group_followers_subscription_work_idx;
ALTER TABLE group_followers
    DROP CONSTRAINT IF EXISTS group_followers_subscription_did_check,
    DROP CONSTRAINT IF EXISTS group_followers_subscription_record_check,
    DROP CONSTRAINT IF EXISTS group_followers_subscription_state_check,
    DROP COLUMN IF EXISTS subscription_state,
    DROP COLUMN IF EXISTS subscription_uri,
    DROP COLUMN IF EXISTS follower_did;
