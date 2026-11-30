-- +goose Up
-- announced_by is the AP id of the community whose signature-verified
-- Announce delivered the vote. NULL when unknown, which includes every row
-- written before 083. The origin verifier reads it to decide
-- 'community_vouched': PieFed (and PyLova) federate a vote in their own
-- local community only inside that community's Announce and serve no Like at
-- its id, so a vote whose Like answers 404/410 at a PieFed host that also
-- signed the Announce is vouched for by the community. 'community_vouched' is
-- final and becomes a record like 'verified'.
ALTER TABLE vote_events ADD COLUMN announced_by TEXT NULL;

ALTER TABLE vote_events
    DROP CONSTRAINT vote_events_origin_check_check,
    ADD CONSTRAINT vote_events_origin_check_check
        CHECK (origin_check IN ('verified', 'community_vouched', 'mismatch', 'not_found', 'expired', 'unavailable'));

-- +goose Down
-- Vouched votes fall back to the verdict they had before 083. A record already
-- written for one stays in the voter's repo.
UPDATE vote_events SET origin_check = 'not_found' WHERE origin_check = 'community_vouched';
ALTER TABLE vote_events
    DROP CONSTRAINT IF EXISTS vote_events_origin_check_check,
    ADD CONSTRAINT vote_events_origin_check_check
        CHECK (origin_check IN ('verified', 'mismatch', 'not_found', 'expired', 'unavailable'));
ALTER TABLE vote_events DROP COLUMN IF EXISTS announced_by;
