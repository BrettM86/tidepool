-- +goose Up
-- Adds group_announce_states.author_retraction_summary: the summary of the
-- service Person's Delete retracting a remote author's subject (account
-- deleted, banned by their instance, or withdrew consent to bridging),
-- chosen when the retraction was applied, so an owed Delete replayed later
-- says why it was owed even if the author's consent changed since. NULL on
-- rows recorded before this column existed: the replay then reads the
-- author's consent as before. Nullable with no default, so the add is a
-- catalog change; it takes a short ACCESS EXCLUSIVE lock, bounded here.
SET LOCAL lock_timeout = '5s';
ALTER TABLE group_announce_states ADD COLUMN author_retraction_summary TEXT NULL;

-- +goose Down
ALTER TABLE group_announce_states DROP COLUMN IF EXISTS author_retraction_summary;
