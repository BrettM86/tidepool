-- +goose Up
-- Remote hosts an operator blocked from following hosted Groups (native
-- community federation, docs/PROTOCOL.md "Follows of hosted Groups"). The host is the canonical bare hostname
-- store.NormalizeBlockedHost produces: lowercase, no port, no trailing dot,
-- IDNA ASCII for an internationalized name, canonical text for an IPv6
-- literal. The inbox door refuses a Follow or Undo{Follow} of a hosted Group
-- signed from a listed host; a Follow still queued when the block commits
-- records no follower. An Accept enqueued before the block is not cancelled,
-- but blocking removes the host's follower rows.
CREATE TABLE blocked_hosts (
    host       TEXT PRIMARY KEY,
    reason     TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    created_by TEXT NOT NULL
);

-- +goose Down
DROP TABLE IF EXISTS blocked_hosts;
