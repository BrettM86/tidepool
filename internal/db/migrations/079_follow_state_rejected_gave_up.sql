-- +goose Up
-- Two follow states beside none, pending and accepted: rejected, a community
-- that answered our Follow with Reject{Follow}, and gave_up, a pending
-- community whose final retried Follow went unanswered. Both keep the follow
-- bookkeeping (follow_requested_at, follow_attempts, follow_activity_id) for
-- the post-mortem. A removal records either one as the follow state at
-- removal, so community_removal_suppressions allows them too.
ALTER TABLE communities
    DROP CONSTRAINT communities_follow_state_check,
    ADD CONSTRAINT communities_follow_state_check
        CHECK (follow_state IN ('none', 'pending', 'accepted', 'rejected', 'gave_up'));
ALTER TABLE community_removal_suppressions
    DROP CONSTRAINT community_removal_suppressions_follow_state_at_removal_check,
    ADD CONSTRAINT community_removal_suppressions_follow_state_at_removal_check
        CHECK (follow_state_at_removal IN ('none', 'pending', 'accepted', 'rejected', 'gave_up'));

-- +goose Down
-- Rollback only: a rejected or gave_up community reads none (not followed),
-- which loses the distinction but keeps the rows within the three-state CHECKs.
-- The follow bookkeeping clears as for every other none row
-- (setFollowStateQuery): a kept follow_attempts would carry into the old
-- binary's next SetFollowPendingIf (attempts + 1), past the retry budget, so
-- ClaimStalePendingFollows would never retry that Follow.
UPDATE communities
SET follow_state = 'none', followed_at = NULL, follow_requested_at = NULL,
    follow_attempts = 0, follow_activity_id = NULL
WHERE follow_state IN ('rejected', 'gave_up');
UPDATE community_removal_suppressions SET follow_state_at_removal = 'none'
    WHERE follow_state_at_removal IN ('rejected', 'gave_up');
ALTER TABLE communities
    DROP CONSTRAINT communities_follow_state_check,
    ADD CONSTRAINT communities_follow_state_check
        CHECK (follow_state IN ('none', 'pending', 'accepted'));
ALTER TABLE community_removal_suppressions
    DROP CONSTRAINT community_removal_suppressions_follow_state_at_removal_check,
    ADD CONSTRAINT community_removal_suppressions_follow_state_at_removal_check
        CHECK (follow_state_at_removal IN ('none', 'pending', 'accepted'));
