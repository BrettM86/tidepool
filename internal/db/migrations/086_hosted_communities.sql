-- +goose Up
-- Coves communities hosted by the configured Coves instance that federate as
-- Groups on the user origin (native community federation, docs/PROTOCOL.md "Hosted community Groups"). The
-- row carries what the Group document serves, Coves's subscriber count with
-- its fetch time (the followers collection's totalItems), and the freeze,
-- removal and deletion state (later migrations add more of it). Whether a
-- community federates is decided in one place,
-- store.HostedCommunities.GetFederating, from these columns, the Group's
-- ap_actors row and the switch.
CREATE TABLE hosted_communities (
    did                         TEXT PRIMARY KEY,
    actor_id                    TEXT NOT NULL,
    name                        TEXT NOT NULL,
    handle                      TEXT NOT NULL DEFAULT '',
    display_name                TEXT NOT NULL DEFAULT '',
    description                 TEXT NOT NULL DEFAULT '',
    avatar_url                  TEXT NOT NULL DEFAULT '',
    banner_url                  TEXT NOT NULL DEFAULT '',
    visibility                  TEXT NOT NULL,
    sensitive                   BOOLEAN NOT NULL DEFAULT FALSE,
    subscriber_count            BIGINT NOT NULL DEFAULT 0 CHECK (subscriber_count >= 0),
    subscriber_count_fetched_at TIMESTAMPTZ NULL,
    frozen_at                   TIMESTAMPTZ NULL,
    status_removed              BOOLEAN NOT NULL DEFAULT FALSE,
    label_removed               BOOLEAN NOT NULL DEFAULT FALSE,
    deleted_at                  TIMESTAMPTZ NULL,
    created_at                  TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at                  TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- The subscriber-count refresh reads the stalest counts first.
CREATE INDEX hosted_communities_subscriber_count_fetched_at_idx
    ON hosted_communities (subscriber_count_fetched_at);

-- A hosted community's moderator roster as Coves indexes it: one row per
-- social.coves.community.moderator record. The moderators collection applies
-- Coves's owner rule over these rows when it is served.
CREATE TABLE hosted_community_roles (
    community_did     TEXT NOT NULL REFERENCES hosted_communities (did) ON DELETE CASCADE,
    member_did        TEXT NOT NULL,
    role              TEXT NOT NULL CHECK (role IN ('owner', 'moderator')),
    record_uri        TEXT NOT NULL,
    record_created_at TIMESTAMPTZ NOT NULL,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (community_did, member_did)
);

-- +goose Down
DROP TABLE IF EXISTS hosted_community_roles;
DROP TABLE IF EXISTS hosted_communities;
