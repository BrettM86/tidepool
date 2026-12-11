-- +goose Up
-- Fails fast rather than queue every writer behind this file's locks while
-- the previous server still serves (see docs/DEPLOY.md "Migrations 085–114").
SET LOCAL lock_timeout = '5s';
-- The direct-delivery gate (native community federation, docs/PROTOCOL.md "Direct deliveries to hosted Groups") applies
-- only to activities delivered to the Coves user origin's /ap/inbox. The
-- bridge /inbox shares the same handler and queue, so each event records
-- which inbox received it.
ALTER TABLE inbox_events ADD COLUMN coves_inbox BOOLEAN NOT NULL DEFAULT FALSE;

-- +goose Down
ALTER TABLE inbox_events DROP COLUMN IF EXISTS coves_inbox;
