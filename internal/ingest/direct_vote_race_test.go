package ingest

import (
	"context"
	"database/sql"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/store"
)

// racingVotes runs before ahead of each direct vote it hands to the
// aggregator: what commits between the gate's checks and the vote's count.
type racingVotes struct {
	VoteAggregator
	before func()
}

func (v racingVotes) ApplyDirectVote(ctx context.Context, vote *ap.Object, groupActorID string,
	counted func(context.Context, *sql.Tx) error) error {
	v.before()
	return v.VoteAggregator.ApplyDirectVote(ctx, vote, groupActorID, counted)
}

// S23 (final review r4): a ban that commits after the gate checked the vote
// and before the vote is counted refuses it in the counting transaction:
// nothing is counted or announced. (A subject removed meanwhile is dropped
// by the aggregator's own subject read, which runs after this hook; the
// in-transaction recheck closes the window after that read.)
func TestDirectVoteRechecksBanAndSubjectInTheCountingTransaction(t *testing.T) {
	for _, tc := range []struct {
		name    string
		race    func(t *testing.T, w *groupFollowWorld, erinDID string)
		wantKey string
	}{
		{name: "banned meanwhile", wantKey: "voter_banned",
			race: func(t *testing.T, w *groupFollowWorld, erinDID string) {
				require.NoError(t, store.NewHostedCommunityBans(w.h.db).Upsert(context.Background(), store.HostedCommunityBan{
					CommunityDID: groupFollowDID,
					SubjectDID:   erinDID,
					RecordURI:    directBanRecordURI,
					RecordCID:    directBanRecordCID,
					ModeratorDID: directModeratorDID,
				}))
			}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w, aggregator := newReannounceWorld(t)
			h := w.h
			erin := lemmyTestUser(h, directErinID, "erin")
			erinDID := repoVoter(t, h, directErinID, "erin")
			h.votes.mu.Lock()
			h.votes.delegate = racingVotes{VoteAggregator: aggregator, before: func() { tc.race(t, w, erinDID) }}
			h.votes.mu.Unlock()
			likeID := "https://lemmy.test/activities/like/0d1e0000-0000-4000-8000-00000000d001"

			before := directRefusals(t, tc.wantKey)
			h.deliverToUserInbox(erin, lemmy019Vote(likeID, "Like", directErinID, directPostObjectID, groupFollowActorID))
			h.drain()

			assert.Equal(t, int64(1), directRefusals(t, tc.wantKey)-before, "one %s refusal", tc.wantKey)
			var counted int
			require.NoError(t, h.db.QueryRowContext(context.Background(),
				`SELECT count(*) FROM vote_events WHERE activity_id = $1 AND NOT undone`, likeID).Scan(&counted))
			assert.Zero(t, counted, "the vote is not counted")
			assert.Zero(t, groupActivitiesMentioning(t, h.db, likeID), "the Group announces nothing")
		})
	}
}
