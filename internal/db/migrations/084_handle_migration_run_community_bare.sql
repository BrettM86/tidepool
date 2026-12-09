-- +goose Up
ALTER TABLE handle_migration_runs
    DROP CONSTRAINT handle_migration_runs_mode_check,
    ADD CONSTRAINT handle_migration_runs_mode_check
        CHECK (mode IN ('forward', 'rollback', 'community-bare', 'community-bare-rollback'));

-- +goose Down
-- +goose StatementBegin
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM handle_migration_runs WHERE mode IN ('community-bare', 'community-bare-rollback')) THEN
        RAISE EXCEPTION 'handle_migration_runs holds community-bare runs; remove them before rolling back migration 084';
    END IF;
END $$;
-- +goose StatementEnd

ALTER TABLE handle_migration_runs
    DROP CONSTRAINT handle_migration_runs_mode_check,
    ADD CONSTRAINT handle_migration_runs_mode_check CHECK (mode IN ('forward', 'rollback'));
