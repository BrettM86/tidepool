-- +goose NO TRANSACTION
-- +goose Up
-- The indexes and CHECK validations native community federation (085-114)
-- needs on the existing outbound tables, which can be large and have no
-- prune job. The migrate one-shot runs while the previous server still
-- serves, so none of this may block its writes: each index is built
-- CONCURRENTLY and each NOT VALID CHECK is validated in its own transaction
-- (SHARE UPDATE EXCLUSIVE, which reads and writes do not wait on). Every
-- statement runs on its own, so this file is safe to rerun after a failure.
-- A CONCURRENTLY build that fails (cancelled, deadlock, a duplicate) leaves
-- an INVALID index that IF NOT EXISTS would then skip: the last statement
-- refuses to finish while any of these indexes is INVALID, so 108 is never
-- recorded applied over one. Drop it with DROP INDEX CONCURRENTLY and rerun
-- (see docs/DEPLOY.md "Migrations 085–114"). No lock_timeout is set here, since a build
-- stopped by one leaves such an index.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_outbound_activities_inner_author
    ON outbound_activities (inner_author_did) WHERE inner_author_did IS NOT NULL;
CREATE INDEX CONCURRENTLY IF NOT EXISTS outbound_votes_undo_owed_idx
    ON outbound_votes (community_did)
    WHERE unsent_transition = 'undo_owed';
-- A hosted Group's Announces (inner_kind set) by the subject or record they
-- announce: a removal's locked announces, the owed Update's checks and the
-- owed ban and roster revive look one subject up, not every activity the
-- Group sent.
CREATE INDEX CONCURRENTLY IF NOT EXISTS outbound_activities_group_subject_idx
    ON outbound_activities (actor_did, object_at_uri)
    WHERE inner_kind IS NOT NULL;
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_outbound_deliveries_group_pending_host
    ON outbound_deliveries (fanout_inbox_host(target_inbox), seq)
    WHERE state = 'pending' AND kill_switch_community IS NOT NULL;
-- The claim refuses a row while a lower-seq row on its line is held on its
-- dropped host: this finds such a row by line.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_outbound_deliveries_host_held_line
    ON outbound_deliveries (ordering_key, seq)
    WHERE state = 'held' AND held_reason = 'host';
ALTER TABLE outbound_deliveries VALIDATE CONSTRAINT outbound_deliveries_group_ordering_key_check;
ALTER TABLE outbound_votes VALIDATE CONSTRAINT outbound_votes_unsent_transition_check;
ALTER TABLE outbound_deliveries VALIDATE CONSTRAINT outbound_deliveries_held_reason_check;
ALTER TABLE outbound_deliveries VALIDATE CONSTRAINT outbound_deliveries_reroute_reason_check;
-- +goose StatementBegin
DO $$
DECLARE
    invalid text;
BEGIN
    SELECT string_agg(c.relname, ', ' ORDER BY c.relname) INTO invalid
    FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid
    WHERE NOT i.indisvalid
      AND c.relname IN ('idx_outbound_activities_inner_author', 'outbound_votes_undo_owed_idx',
                        'outbound_activities_group_subject_idx', 'idx_outbound_deliveries_group_pending_host',
                        'idx_outbound_deliveries_host_held_line');
    IF invalid IS NOT NULL THEN
        RAISE EXCEPTION 'migration 108: INVALID index % left by a failed CONCURRENTLY build: DROP INDEX CONCURRENTLY it and rerun', invalid;
    END IF;
END
$$;
-- +goose StatementEnd

-- +goose Down
-- A validated constraint stays validated: the earlier files' Downs drop
-- them.
DROP INDEX CONCURRENTLY IF EXISTS idx_outbound_deliveries_host_held_line;
DROP INDEX CONCURRENTLY IF EXISTS idx_outbound_deliveries_group_pending_host;
DROP INDEX CONCURRENTLY IF EXISTS outbound_activities_group_subject_idx;
DROP INDEX CONCURRENTLY IF EXISTS outbound_votes_undo_owed_idx;
DROP INDEX CONCURRENTLY IF EXISTS idx_outbound_activities_inner_author;
