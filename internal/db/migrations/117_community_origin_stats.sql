-- +goose Up
-- Stores the latest origin-count observation of each bridged Group, keyed by
-- its DID: subscribers, posts, comments and monthly active users as the
-- Group's home instance lists them, and when the follow reconciler read them.
-- A NULL optional count is one the listing did not report. Each count is
-- bounded to 0..100,000,000, the range the listing readers accept.
CREATE TABLE community_origin_stats (
	community_did TEXT PRIMARY KEY CHECK (community_did <> ''),
	subscribers INTEGER NOT NULL CHECK (subscribers BETWEEN 0 AND 100000000),
	posts INTEGER NULL CHECK (posts BETWEEN 0 AND 100000000),
	comments INTEGER NULL CHECK (comments BETWEEN 0 AND 100000000),
	active_users_month INTEGER NULL CHECK (active_users_month BETWEEN 0 AND 100000000),
	observed_at TIMESTAMPTZ NOT NULL
);

-- +goose Down
DROP TABLE IF EXISTS community_origin_stats;
