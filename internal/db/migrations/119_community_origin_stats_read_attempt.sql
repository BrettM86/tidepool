-- +goose Up
-- Records when the daily single-community read last reached a community's
-- host and got no usable answer (an error status, a malformed body, another
-- community's identity, unsupported software). The read skips a community
-- for 24 hours after an attempt, across restarts; a successful read clears
-- it. A community with no observation yet holds a row with only the attempt,
-- so subscribers and observed_at become nullable, set together.
SET LOCAL lock_timeout = '5s';
ALTER TABLE community_origin_stats
	ADD COLUMN read_attempted_at TIMESTAMPTZ NULL,
	ALTER COLUMN subscribers DROP NOT NULL,
	ALTER COLUMN observed_at DROP NOT NULL,
	ADD CONSTRAINT community_origin_stats_observation_whole
		CHECK ((subscribers IS NULL) = (observed_at IS NULL)),
	ADD CONSTRAINT community_origin_stats_observed_or_attempted
		CHECK (observed_at IS NOT NULL OR read_attempted_at IS NOT NULL);

-- +goose Down
DELETE FROM community_origin_stats WHERE observed_at IS NULL;
ALTER TABLE community_origin_stats
	DROP CONSTRAINT IF EXISTS community_origin_stats_observed_or_attempted,
	DROP CONSTRAINT IF EXISTS community_origin_stats_observation_whole,
	ALTER COLUMN subscribers SET NOT NULL,
	ALTER COLUMN observed_at SET NOT NULL,
	DROP COLUMN IF EXISTS read_attempted_at;
