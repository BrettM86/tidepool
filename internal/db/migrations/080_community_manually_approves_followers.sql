-- +goose Up
-- A Group document's manuallyApprovesFollowers flag. Lemmy 1.0 sets it for a
-- Private community (crates/apub/objects/src/objects/community.rs:147), and a
-- Private community announces to followers still awaiting approval or denied,
-- so its Announce is no acceptance of our Follow: AcceptFollowByAnnounce
-- skips a row with the flag set and an explicit Accept stays required.
-- NULL means unknown: no Group document has recorded the flag. Rows from
-- before this migration, and any row written without a Group document, stay
-- NULL and AcceptFollowByAnnounce skips them too (fail closed), so an
-- explicit Accept or a later Group fetch is needed. Running
-- POST /admin/communities/refresh-profile {"all":true} after deploy lets
-- existing Unlisted communities be accepted by Announce sooner; it is a
-- recommendation, not a safety step.
ALTER TABLE communities
    ADD COLUMN manually_approves_followers BOOLEAN;

-- +goose Down
ALTER TABLE communities
    DROP COLUMN manually_approves_followers;
