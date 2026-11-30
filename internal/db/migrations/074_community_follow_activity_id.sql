-- +goose Up
-- The id of the Follow a pending subscription is waiting on. An Accept counts
-- only when its inner Follow id matches it, so the Accept of a Follow an
-- Undo{Follow} withdrew (the peer no longer holds that membership) leaves the
-- row pending. The id stays on accepted, rejected and gave_up rows. It is NULL
-- after an Undo withdraws the Follow and on none.
--
-- Rows from before this migration never recorded the id of the Follow they
-- sent. Each one that did send a Follow (accepted, or pending with
-- follow_requested_at set) gets the reserved value 'tidepool:unrecorded-follow'
-- (store.UnrecordedFollowActivityID), which is not an http(s) IRI and so can
-- never be a real ActivityPub id: a Follow was sent, its id is unknown. A
-- Reject naming any Follow matches an accepted row carrying it, and an Accept
-- naming any Follow, or none, a pending or gave_up row carrying it. A NULL id
-- (withdrawn, or none sent) never takes that lenient match.
ALTER TABLE communities ADD COLUMN follow_activity_id TEXT;
UPDATE communities SET follow_activity_id = 'tidepool:unrecorded-follow'
WHERE follow_state = 'accepted'
   OR (follow_state = 'pending' AND follow_requested_at IS NOT NULL);

-- +goose Down
ALTER TABLE communities DROP COLUMN IF EXISTS follow_activity_id;
