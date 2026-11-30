-- +goose Up
-- The POST history a delivery's retries are judged against. Lemmy records an
-- activity id before it processes the activity, so its dedupe answer on a
-- retry means "delivered" only after a POST that got no definitive answer, and
-- "refused forever" after one the peer refused. last_error_class cannot carry
-- that: every release and park overwrites it.
--
-- unanswered_posts counts POSTs answered by a transport failure, a timeout or
-- a 5xx, plus claims that lapsed between POST and settlement (a crash).
-- rejected_status_code is the first definitive 4xx (other than 401/408/429) a
-- POST was refused with.
ALTER TABLE outbound_deliveries
    ADD COLUMN unanswered_posts INTEGER NOT NULL DEFAULT 0,
    ADD COLUMN rejected_status_code INTEGER NULL;

-- A delivery already pending at deploy gets the history its last outcome
-- implies, as the worker would have recorded it. Terminal rows are left
-- without history.
--
-- A pending 4xx whose excerpt is exactly a Lemmy dedupe body (0.19.20 or
-- 1.0.0-beta.3) is a pre-fix redelivery the old classifier released as a
-- plain 4xx, but its columns do not say why the earlier POST failed: a refusal
-- (terminal is right) and a timeout or crash (delivered is right) leave the
-- same row. It is seeded like any other 4xx, with the 400 as its rejection, so
-- a refused activity is never marked delivered. The cost: a row in flight at
-- deploy whose earlier POST timed out is poisoned on its next dedupe answer.
-- That matches production before this migration, where the old classifier
-- retried those rows to poison. A redrive does not recover such a row:
-- RedrivePoisoned keeps the seeded rejected_status_code, so the next dedupe
-- answer poisons it again. Recovery is a manual repair after confirming the
-- peer holds the activity:
--   UPDATE outbound_deliveries
--   SET rejected_status_code = NULL, unanswered_posts = 1
--   WHERE activity_id = '…' AND target_inbox = '…';
-- then a redrive, so the next dedupe answer reads as delivered.
--
-- A row already poisoned at deploy gets no history either. If it is redriven
-- after deploy and the peer already holds the activity, the peer's dedupe 400
-- is recorded as the rejection and the row is poisoned again. Before
-- redriving such a row, confirm the peer holds the activity and set
-- unanswered_posts = 1 with the same UPDATE.
UPDATE outbound_deliveries
SET unanswered_posts = 1
WHERE state = 'pending'
  AND last_error_class IN ('transport', 'timeout', '5xx');

-- A definitive 4xx is the rejection. inbox_gone and inbox_resolve carry
-- the peer's 404/410 for the inbox, which the worker records as a rejection
-- too, so a later dedupe answer stays a refusal. 401 and 429 are refused before
-- Lemmy records the id and 408 is a timeout, so none of them is a rejection.
UPDATE outbound_deliveries
SET rejected_status_code = last_status_code
WHERE state = 'pending'
  AND last_error_class IN ('4xx', 'inbox_gone', 'inbox_resolve')
  AND last_status_code BETWEEN 400 AND 499
  AND last_status_code NOT IN (401, 408, 429);

-- +goose Down
ALTER TABLE outbound_deliveries
    DROP COLUMN IF EXISTS rejected_status_code,
    DROP COLUMN IF EXISTS unanswered_posts;
