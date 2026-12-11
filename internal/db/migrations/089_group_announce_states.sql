-- +goose Up
-- Fails fast rather than queue every writer behind this file's locks while
-- the previous server still serves (see docs/DEPLOY.md "Migrations 085–114").
SET LOCAL lock_timeout = '5s';
-- A hosted Group's Announce wraps another actor's activity (native community
-- federation, docs/PROTOCOL.md "Native posts in hosted Groups"). The wrapped activity's actor DID and type are stored
-- on the row so the per-author rules (consent, pause, kill switch,
-- retraction) read the inner activity, not the Group envelope. Both are set
-- only on Group-signed Announce rows; inner_author_did stays NULL for an
-- inner actor with no DID.
ALTER TABLE outbound_activities ADD COLUMN inner_author_did TEXT NULL;
ALTER TABLE outbound_activities ADD COLUMN inner_kind TEXT NULL;

-- The destructive opt-out finds the follower inboxes an author's announced
-- content reached by the inner author (DistinctInboxesForActor), through
-- idx_outbound_activities_inner_author, which 108 builds concurrently.

-- The announce state of one subject (a post or comment) in one hosted Group,
-- decided from stored state after every acceptance or author record event, so
-- the outcome does not depend on how the community repo's and the author
-- repo's events interleave (fanout.Decide).
--
-- state NULL: the author's post is stored (record, record_cid) but no
-- acceptance event has been applied yet; a later acceptance translates it
-- without a fetch. announced_at is when the subject was first announced, the
-- Group outbox's order. outbox_item is the subject's Announce{Create} as the
-- Group outbox serves it: the delivered Create, rebuilt with the accepted
-- content on each announced Update; NULL while nothing was announced.
--
-- last_announced_cid, announce_seq and outbox_item only ever record what was
-- sent. unsent_transition names a decided transition peers were not sent
-- because the Group did not federate when it was decided:
--   create_withheld  first accepted while the Group did not federate; it was
--                    private when posted, so it is never announced, nor are
--                    its later edits and deletes;
--   update_owed      an accepted edit of an announced subject, owed to peers
--                    (accepted_cid holds it) while the subject stays announced;
--   delete_owed      the author's delete of an announced subject, owed to peers.
-- The resume replay of a Group that federates again sends an owed transition
-- once and clears it.
--
-- deferred_accepted_cid is an accepted CID whose record the author's PDS no
-- longer holds (it holds a newer one): the acceptance is applied when that
-- record arrives, and a later acceptance supersedes it.
CREATE TABLE group_announce_states (
    group_did          TEXT NOT NULL,
    subject_uri        TEXT NOT NULL,
    subject_kind       TEXT NOT NULL CHECK (subject_kind IN ('post', 'comment')),
    author_did         TEXT NOT NULL,
    acceptance_rkey    TEXT NOT NULL,
    state              TEXT NULL CHECK (state IN ('announced', 'held', 'deleted')),
    last_announced_cid TEXT NOT NULL DEFAULT '',
    accepted_cid       TEXT NOT NULL DEFAULT '',
    record_cid         TEXT NOT NULL DEFAULT '',
    record             JSONB NULL,
    announce_seq       INTEGER NOT NULL DEFAULT 0,
    announced_at       TIMESTAMPTZ NULL,
    outbox_item        JSONB NULL,
    unsent_transition  TEXT NULL CHECK (unsent_transition IN ('create_withheld', 'update_owed', 'delete_owed')),
    deferred_accepted_cid TEXT NOT NULL DEFAULT '',
    created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (group_did, subject_uri)
);

-- An acceptance delete names its subject only by the acceptance record key.
CREATE UNIQUE INDEX group_announce_states_acceptance_rkey_idx
    ON group_announce_states (group_did, acceptance_rkey);

-- A subject belongs to one community (postv2's community is immutable), so
-- it has one row. The author's post delete and the takedown partition
-- (outbound.Takedowns) look it up by subject alone.
CREATE UNIQUE INDEX group_announce_states_subject_idx
    ON group_announce_states (subject_uri);

-- The Group outbox: announced subjects, newest first.
CREATE INDEX group_announce_states_outbox_idx
    ON group_announce_states (group_did, state, announced_at DESC);

-- +goose Down
DROP TABLE IF EXISTS group_announce_states;
DROP INDEX IF EXISTS idx_outbound_activities_inner_author;
ALTER TABLE outbound_activities DROP COLUMN IF EXISTS inner_kind;
ALTER TABLE outbound_activities DROP COLUMN IF EXISTS inner_author_did;
