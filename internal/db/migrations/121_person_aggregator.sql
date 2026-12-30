-- +goose Up
-- Last confirmed declaration, independent of avatar and profile updates.
SET LOCAL lock_timeout = '5s';
ALTER TABLE ap_actors ADD COLUMN aggregator boolean NOT NULL DEFAULT false;

-- +goose Down
ALTER TABLE ap_actors DROP COLUMN aggregator;
