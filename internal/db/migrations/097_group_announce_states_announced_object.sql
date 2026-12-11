-- +goose Up
-- The inner object (Page or Note) of the Group's announce of a native
-- subject, as the peers were last sent it: set by the announce of a Create
-- or Update, put back to the previous version when that Update is cancelled
-- at its claim, cleared when the subject is deleted. GET /ap/object serves it
-- (with its own @context added) for a hosted Group's announced subject. NULL
-- for subjects never announced, deleted subjects, and remote-author subjects,
-- which their origin serves.
ALTER TABLE group_announce_states ADD COLUMN announced_object jsonb;

-- +goose Down
ALTER TABLE group_announce_states DROP COLUMN IF EXISTS announced_object;
