-- +goose Up
-- One by-id walk per host across the ids its community listing cannot reach.
-- next_id is the first id not yet read and end_id the last id of the range;
-- completed_at is set once the walk passed end_id, and a completed walk never
-- restarts.
CREATE TABLE instance_id_walks (
    host         TEXT PRIMARY KEY,
    next_id      BIGINT NOT NULL,
    end_id       BIGINT NOT NULL,
    completed_at TIMESTAMPTZ,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- The communities a walk found, held until an operator releases the host.
-- name and title are kept so the NSFW rescan before a release is one query.
CREATE TABLE instance_id_walk_communities (
    actor_id TEXT PRIMARY KEY,
    host     TEXT NOT NULL REFERENCES instance_id_walks (host) ON DELETE CASCADE,
    name     TEXT NOT NULL,
    title    TEXT NOT NULL,
    nsfw     BOOLEAN NOT NULL,
    found_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX instance_id_walk_communities_host ON instance_id_walk_communities (host);

-- +goose Down
DROP TABLE IF EXISTS instance_id_walk_communities;
DROP TABLE IF EXISTS instance_id_walks;
