-- +goose Up
-- Direct activities a hosted Group admitted from a remote actor (native
-- community federation, docs/PROTOCOL.md "Direct deliveries to hosted Groups"), kept so the Group can re-announce
-- them to its followers: body is the verbatim signed request body, embedded
-- unchanged as the object of the Group's Announce. One row per activity id:
-- the insert that creates the row is the one that enqueues the Announce, so
-- a replayed or retried delivery is announced once. subject_uri is the
-- at-uri of the hosted subject the activity is about.
CREATE TABLE stored_inbound_activities (
    activity_id   TEXT PRIMARY KEY,
    group_did     TEXT NOT NULL,
    actor_id      TEXT NOT NULL,
    activity_type TEXT NOT NULL,
    body          BYTEA NOT NULL,
    subject_uri   TEXT NOT NULL,
    received_at   TIMESTAMPTZ NOT NULL
);

-- +goose Down
DROP TABLE IF EXISTS stored_inbound_activities;
