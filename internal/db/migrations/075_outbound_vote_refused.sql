-- +goose Up
-- 'refused': the peer answered that it holds no vote of ours on the subject
-- (Lemmy 1.0 vote_not_allowed, whose check also removes any earlier vote of
-- that person on the item). No existing row changes state.
ALTER TABLE outbound_votes DROP CONSTRAINT outbound_votes_delivered_state_check;
ALTER TABLE outbound_votes ADD CONSTRAINT outbound_votes_delivered_state_check
    CHECK (delivered_state IN ('pending', 'delivered', 'undone', 'refused'));

-- +goose Down
-- Restoring the old CHECK fails while a refused row exists; no row is
-- rewritten, so resolving those rows is left to an operator.
ALTER TABLE outbound_votes DROP CONSTRAINT outbound_votes_delivered_state_check;
ALTER TABLE outbound_votes ADD CONSTRAINT outbound_votes_delivered_state_check
    CHECK (delivered_state IN ('pending', 'delivered', 'undone'));
