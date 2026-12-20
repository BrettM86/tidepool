-- +goose Up
-- An empty URL used to mean either no avatar or a discarded blob reference.
SET LOCAL lock_timeout = '5s';
ALTER TABLE ap_actors ADD COLUMN avatar_checked boolean NOT NULL DEFAULT false;

-- +goose Down
ALTER TABLE ap_actors DROP COLUMN avatar_checked;
