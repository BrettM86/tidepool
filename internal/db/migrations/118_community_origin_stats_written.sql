-- +goose Up
-- Records what each community's bridgedStats/self record last committed:
-- the written counts and when they were written. All NULL until the first
-- commit and again after the record is deleted or a reemit resets it, which
-- makes the stats writer write the current observation. The index serves the
-- writer's batch order, never-written rows first, then the oldest write.
SET LOCAL lock_timeout = '5s';
ALTER TABLE community_origin_stats
	ADD COLUMN written_subscribers INTEGER NULL,
	ADD COLUMN written_posts INTEGER NULL,
	ADD COLUMN written_comments INTEGER NULL,
	ADD COLUMN written_active_users_month INTEGER NULL,
	ADD COLUMN written_at TIMESTAMPTZ NULL;
CREATE INDEX community_origin_stats_written_at_idx
	ON community_origin_stats (written_at NULLS FIRST, community_did);

-- +goose Down
DROP INDEX IF EXISTS community_origin_stats_written_at_idx;
ALTER TABLE community_origin_stats
	DROP COLUMN IF EXISTS written_subscribers,
	DROP COLUMN IF EXISTS written_posts,
	DROP COLUMN IF EXISTS written_comments,
	DROP COLUMN IF EXISTS written_active_users_month,
	DROP COLUMN IF EXISTS written_at;
