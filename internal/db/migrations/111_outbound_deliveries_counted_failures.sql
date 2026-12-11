-- +goose Up
-- A Group delivery's failure record (docs/PROTOCOL.md "Group delivery retry, outage and settle"). last_failure_at is the
-- row's previous host-attributable failure. counted_failures counts the
-- failures that came after the host accepted some delivery since the row's
-- previous failure, so at most one count per accept; the row's first
-- failure never counts. A row settles when counted_failures reaches the
-- worker's MaxAttempts; lifetime attempts never settle a Group row. A
-- nullable column with no default, and a NOT NULL column with a constant
-- default, are catalog-only changes on this large, unpruned table: no
-- rewrite, no scan, no backfill.
SET LOCAL lock_timeout = '5s';
ALTER TABLE outbound_deliveries ADD COLUMN last_failure_at TIMESTAMPTZ NULL;
ALTER TABLE outbound_deliveries ADD COLUMN counted_failures INT NOT NULL DEFAULT 0;

-- +goose Down
SET LOCAL lock_timeout = '5s';
ALTER TABLE outbound_deliveries DROP COLUMN IF EXISTS counted_failures;
ALTER TABLE outbound_deliveries DROP COLUMN IF EXISTS last_failure_at;
