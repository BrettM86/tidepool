-- +goose Up
-- Consecutive 429 answers to a Group delivery. A 429 releases the delivery
-- attempt-neutral, so attempts cannot drive its backoff; this count does. A
-- tried failure (Release) resets it. The constant default makes this a
-- catalog-only change: no table rewrite or scan.
SET LOCAL lock_timeout = '5s';
ALTER TABLE outbound_deliveries ADD COLUMN rate_limited_streak INT NOT NULL DEFAULT 0;

-- +goose Down
ALTER TABLE outbound_deliveries DROP COLUMN IF EXISTS rate_limited_streak;
