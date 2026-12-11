-- +goose Up
-- Fails fast rather than queue every writer behind this file's locks while
-- the previous server still serves (see docs/DEPLOY.md "Migrations 085–114").
SET LOCAL lock_timeout = '5s';
-- Actor names are unique per kind: a native community's Group may share
-- a name with a Person on the same origin, as Lemmy allows, so a Group named
-- tech does not push a Person minted from tech.<origin> to tech-2. Two actors
-- of the same kind still collide. No rows are rewritten: every existing row
-- already satisfies the looser key. kind comes last so the index still serves
-- lookups by (normalized_origin, local_part) across kinds.
ALTER TABLE ap_actors
    DROP CONSTRAINT ap_actors_origin_local_part_key,
    ADD CONSTRAINT ap_actors_origin_kind_local_part_key UNIQUE (normalized_origin, local_part, kind);

-- +goose Down
-- Fails if a Person and a Group share a name on one origin: rolling back
-- would have to drop one of them, and that is an operator's call.
ALTER TABLE ap_actors
    DROP CONSTRAINT IF EXISTS ap_actors_origin_kind_local_part_key,
    ADD CONSTRAINT ap_actors_origin_local_part_key UNIQUE (normalized_origin, local_part);
