-- +goose Up
-- When a deleted Group's Announce{Delete{Group}} was enqueued to its
-- followers. NULL on a deleted Group with an accepted follower means the
-- Delete is owed: it was never enqueued (the service moderation Person was
-- absent), or its deliveries were cancelled at claim because the Group did
-- not federate by then (store.RecordOwedFromCancelledAnnounceTx clears it).
-- The owed-Delete retry reads only those Groups, so a sent Delete is
-- terminal and is not rescanned.
SET LOCAL lock_timeout = '5s';
ALTER TABLE hosted_communities ADD COLUMN group_delete_enqueued_at TIMESTAMPTZ NULL;

-- +goose Down
ALTER TABLE hosted_communities DROP COLUMN IF EXISTS group_delete_enqueued_at;
