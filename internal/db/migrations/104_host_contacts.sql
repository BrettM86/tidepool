-- +goose Up
-- Fails fast rather than queue every writer behind this file's locks while
-- the previous server still serves (see docs/DEPLOY.md "Migrations 085–114").
SET LOCAL lock_timeout = '5s';
-- Group delivery state per follower host (docs/PROTOCOL.md "Group
-- delivery retry, outage and settle").
-- Only deliveries decide it; nodeinfo answers and inbound activity
-- never move these clocks.
--
-- last_delivery_success_at: the host's last accepted delivery (any 2xx or
-- dedupe answer, of any delivery, a Group's or not).
-- delivery_failing_since: the first host-attributable Group delivery
-- failure after the last accepted delivery. The host is in an outage while
-- it is set and not before last_delivery_success_at.
-- delivery_last_failure_at: the latest host-attributable Group failure.
-- delivery_outage_elapsed: the failing time the current outage has
-- accumulated: each failure adds the time since the previous one, at most
-- two hours, so an idle gap or an emergency stop adds at most two hours. A host
-- whose outage reaches 72 hours is dead: it is dropped ('dead') and its
-- Group deliveries are held until its Restore. An accepted delivery ends the
-- outage and clears all three.
-- fanout_dropped_at / fanout_drop_reason: 'dead' as above, or 'gone' when
-- the host's shared inbox answered a Group delivery 410 (never restored).
-- fanout_last_probe_at: the dead host's last nodeinfo probe.
-- fanout_probe_step: how many probes of the current drop failed. Probe n
-- is due 72 hours, 1 week, 2 weeks, then 1, 2, 3... months after
-- fanout_dropped_at; a new drop starts again at 0.
-- fanout_probe_failed_at: its last probe that got no answer. With
-- delivery_last_failure_at it confirms a dead host still dead after a held
-- row's 30 days, which the row's expiry needs.
ALTER TABLE instances
    ADD COLUMN last_delivery_success_at TIMESTAMPTZ NULL,
    ADD COLUMN last_nodeinfo_response_at TIMESTAMPTZ NULL,
    ADD COLUMN delivery_failing_since TIMESTAMPTZ NULL,
    ADD COLUMN delivery_last_failure_at TIMESTAMPTZ NULL,
    ADD COLUMN delivery_outage_elapsed INTERVAL NOT NULL DEFAULT interval '0',
    ADD COLUMN fanout_dropped_at TIMESTAMPTZ NULL,
    ADD COLUMN fanout_drop_reason TEXT NULL
        CHECK (fanout_drop_reason IN ('dead', 'gone')),
    ADD COLUMN fanout_last_probe_at TIMESTAMPTZ NULL,
    ADD COLUMN fanout_probe_failed_at TIMESTAMPTZ NULL,
    ADD COLUMN fanout_probe_step INT NOT NULL DEFAULT 0,
    ADD CONSTRAINT instances_fanout_drop_check
        CHECK ((fanout_dropped_at IS NULL) = (fanout_drop_reason IS NULL));

-- Nothing is backfilled: a host's clocks start at its first Group delivery
-- attempt after this migration.

-- 'host': a Group delivery to a dropped host waits for the host's restore;
-- the subject is the host. Added NOT VALID (no scan under this file's lock);
-- 108 validates it.
ALTER TABLE outbound_deliveries DROP CONSTRAINT outbound_deliveries_held_reason_check;
ALTER TABLE outbound_deliveries ADD CONSTRAINT outbound_deliveries_held_reason_check
    CHECK (held_reason IN ('', 'object', 'parent', 'consent', 'pause', 'community', 'host')) NOT VALID;
-- When a delivery first went into hold on its host during the host's
-- current outage (not created_at, so a delivery parked by a kill switch or a
-- freeze is never cancelled for its age). A restore that only makes the host
-- eligible again (a probe answer, inbound activity) keeps it, and a re-hold
-- keeps the earlier time; an accepted delivery that ends the outage, a hold
-- for another reason (pause, consent, object, parent, community), or the
-- row's end, clears it. One of a kind that is not owed is cancelled
-- host_dropped_stale once held 30 days and a delivery failure or failed probe
-- after that confirms the host still dead. Read only while held_reason is
-- 'host'.
ALTER TABLE outbound_deliveries ADD COLUMN host_held_at TIMESTAMPTZ NULL;

-- Whether a follower's stored inbox is its sharedInbox (true) or its own
-- inbox. Only a 410 from a shared inbox drops the whole host; a 410 from a
-- personal inbox is an ordinary host-attributable failure.
ALTER TABLE group_followers ADD COLUMN follower_inbox_shared BOOLEAN NOT NULL DEFAULT false;

-- The host a Group delivery's target inbox names: the URL authority's host,
-- lowercased, without userinfo or port (NULL for a bracketed IPv6 literal,
-- which the worker's claim-time host check covers instead). Indexed over
-- pending Group rows (idx_outbound_deliveries_group_pending_host, which 108
-- builds concurrently), so a host drop reads only that host's rows.
-- +goose StatementBegin
CREATE FUNCTION fanout_inbox_host(inbox TEXT) RETURNS TEXT
LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE
AS $$ SELECT lower(substring(inbox FROM '^[A-Za-z][A-Za-z0-9+.-]*://(?:[^/?#@]*@)?([^/?#:@\[\]]+)')) $$;
-- +goose StatementEnd

-- +goose Down
SET LOCAL lock_timeout = '5s';
DROP INDEX IF EXISTS idx_outbound_deliveries_group_pending_host;
DROP FUNCTION IF EXISTS fanout_inbox_host(TEXT);
ALTER TABLE group_followers DROP COLUMN IF EXISTS follower_inbox_shared;
UPDATE outbound_deliveries
SET state = 'pending', held_reason = '', held_subject = ''
WHERE state = 'held' AND held_reason = 'host';
ALTER TABLE outbound_deliveries DROP COLUMN IF EXISTS host_held_at;
ALTER TABLE outbound_deliveries DROP CONSTRAINT outbound_deliveries_held_reason_check;
ALTER TABLE outbound_deliveries ADD CONSTRAINT outbound_deliveries_held_reason_check
    CHECK (held_reason IN ('', 'object', 'parent', 'consent', 'pause', 'community'));
ALTER TABLE instances
    DROP CONSTRAINT IF EXISTS instances_fanout_drop_check,
    DROP COLUMN IF EXISTS fanout_probe_step,
    DROP COLUMN IF EXISTS fanout_probe_failed_at,
    DROP COLUMN IF EXISTS fanout_last_probe_at,
    DROP COLUMN IF EXISTS fanout_drop_reason,
    DROP COLUMN IF EXISTS fanout_dropped_at,
    DROP COLUMN IF EXISTS delivery_outage_elapsed,
    DROP COLUMN IF EXISTS delivery_last_failure_at,
    DROP COLUMN IF EXISTS delivery_failing_since,
    DROP COLUMN IF EXISTS last_nodeinfo_response_at,
    DROP COLUMN IF EXISTS last_delivery_success_at;
