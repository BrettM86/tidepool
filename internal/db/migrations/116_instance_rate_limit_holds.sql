-- +goose Up
-- Adds the host gate's stored 429 state to instances, so a restart resumes a
-- hold instead of forgetting it: fetch_rate_limited_until and
-- delivery_rate_limited_until are the ends of the host's fetch and delivery
-- 429 holds (NULL when no hold was ever stored), and
-- fetch_rate_limited_streak counts the host's consecutive fetch 429s (0 when
-- none). The nullable columns have no default and the streak's default is a
-- constant, so each add is a catalog change; it takes a short ACCESS
-- EXCLUSIVE lock, bounded here.
SET LOCAL lock_timeout = '5s';
ALTER TABLE instances
	ADD COLUMN fetch_rate_limited_until TIMESTAMPTZ NULL,
	ADD COLUMN fetch_rate_limited_streak INTEGER NOT NULL DEFAULT 0,
	ADD COLUMN delivery_rate_limited_until TIMESTAMPTZ NULL;

-- +goose Down
ALTER TABLE instances
	DROP COLUMN IF EXISTS fetch_rate_limited_until,
	DROP COLUMN IF EXISTS fetch_rate_limited_streak,
	DROP COLUMN IF EXISTS delivery_rate_limited_until;
