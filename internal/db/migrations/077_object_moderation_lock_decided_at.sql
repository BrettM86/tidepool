-- +goose Up
-- A comment lock covers the comment's whole subtree, and both peers apply it,
-- and its Undo, by OVERWRITING the flag on every comment of that subtree
-- (PieFed app/activitypub/routes.py:1355-1361 and :1772-1775; Lemmy 1.0
-- community/lock.rs:80 and :140, update_locked_for_comment_and_children). So
-- Lock A then Undo{Lock B}, for B under A, leaves B's subtree open while the
-- rest of A's stays locked, and a later Lock A closes B's again.
--
-- lock_decided_at is when this object's lock state was last decided, by a
-- Lock or by an Undo{Lock}; NULL means no lock decision was ever recorded on
-- it (a removal-only row). A comment's effective lock is the most recently
-- decided state among the comment and its ancestors, which is exactly what the
-- peers' overwrite leaves. locked_at keeps the original lock time, so a row
-- written before this column reads its decision time from locked_at.
ALTER TABLE object_moderation ADD COLUMN lock_decided_at TIMESTAMPTZ;

-- +goose Down
ALTER TABLE object_moderation DROP COLUMN lock_decided_at;
