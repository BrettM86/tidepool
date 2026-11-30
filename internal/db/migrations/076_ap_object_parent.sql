-- +goose Up
-- Which comment (or post) a mapped COMMENT replies to: its record's
-- reply.parent, recorded at materialization time beside thread_root_at_uri
-- (migration 026), and by the outbound enqueuer for a native comment from the
-- parent it already resolved.
--
-- A Lemmy 1.0 moderator removing a comment with withReplies removes the whole
-- subtree, and its Undo restores it. Finding a comment's descendants means
-- asking BY parent, so unlike thread_root_at_uri this column is indexed.
--
-- Nullable, and NOT backfilled: the parent lives in each record's reply.parent,
-- where no UPDATE can reach. Readers fall back to that record for rows written
-- before this migration. putMapping COALESCEs it, so a write path that does
-- not know the parent never blanks one that does. The edge survives a soft
-- delete (the row stays), so a subtree walk can pass through a deleted
-- intermediate.
ALTER TABLE ap_objects ADD COLUMN parent_at_uri TEXT;
CREATE INDEX ap_objects_parent_at_uri_idx ON ap_objects (parent_at_uri)
    WHERE parent_at_uri IS NOT NULL;

-- +goose Down
DROP INDEX IF EXISTS ap_objects_parent_at_uri_idx;
ALTER TABLE ap_objects DROP COLUMN IF EXISTS parent_at_uri;
