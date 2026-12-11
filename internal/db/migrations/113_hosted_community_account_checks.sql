-- +goose Up
-- A hosted community's queued account check (final review r9 R9-1): the
-- consumer saw an #account frame for the community's repo, and no reconcile
-- that asked the community's PDS first has yet succeeded. The row is written
-- before the frame is acknowledged and deleted only once such a reconcile
-- succeeds, so a restart never loses the check (the PDS is the source of
-- truth for a Group's deletion, and the frame is never re-delivered).
-- generation counts the frames: a check that answered an older generation
-- leaves a newer frame's row in place.
CREATE TABLE hosted_community_account_checks (
    community_did TEXT PRIMARY KEY,
    generation BIGINT NOT NULL DEFAULT 1,
    queued_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- +goose Down
DROP TABLE IF EXISTS hosted_community_account_checks;
