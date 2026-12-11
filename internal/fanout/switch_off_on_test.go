package fanout

import (
	"context"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/consume"
	"tidepool/internal/store"
)

// I1 (final review): turning NATIVE_COMMUNITY_FEDERATION_ENABLED off after
// it was on loses no removal, delete or label lift. With the switch off the
// fan-out records each one and sends nothing; once the switch is back on
// the removed or deleted subject is not served and not in the outbox, and
// the owed-transition retry sends what peers are owed.
func TestFanoutSwitchOffOn_RetractionsAreRecordedAndSentOnSwitchOn(t *testing.T) {
	const fanPostTwoPageID = fanSecondPageID
	switchOff := func(o *Options) { o.NativeCommunityFederation = false }
	for _, tc := range []struct {
		name string
		// before runs with the switch on, after the setup is delivered.
		before func(t *testing.T, w *fanoutWorld, on *Service)
		// whileOff runs on a service built with the switch off.
		whileOff func(t *testing.T, w *fanoutWorld, off *Service)
		// wantSent is what each follower receives once the switch is back
		// on, after what it received before the switch went off.
		wantSent []string
		// check asserts what the user origin serves once the switch is on.
		check func(t *testing.T, w *fanoutWorld)
	}{
		{
			name: "removal record",
			whileOff: func(t *testing.T, w *fanoutWorld, off *Service) {
				if err := acceptCommit(off, "delete", fanPostURI, ""); err != nil {
					require.ErrorIs(t, err, consume.ErrSkipUnclaimed)
				}
				removal(t, off, "create", fanPostURI, "")
			},
			wantSent: []string{"Delete"},
			check: func(t *testing.T, w *fanoutWorld) {
				assertTombstone(t, w, fanPageID, "Page")
				assert.Equal(t, []string{fanPostTwoPageID}, outboxPageIDs(t, w), "the outbox omits the removed post")
			},
		},
		{
			name: "author deletes a post",
			whileOff: func(t *testing.T, w *fanoutWorld, off *Service) {
				authorPost(t, off, "delete", fanPostRKey, "", "")
			},
			wantSent: []string{"Delete"},
			check: func(t *testing.T, w *fanoutWorld) {
				code, _, _ := getObject(t, w, fanPageID)
				assert.Equal(t, http.StatusGone, code, "the deleted post answers 410")
				assert.Equal(t, []string{fanPostTwoPageID}, outboxPageIDs(t, w), "the outbox omits the deleted post")
			},
		},
		{
			name: "author deletes a comment",
			whileOff: func(t *testing.T, w *fanoutWorld, off *Service) {
				comment(t, off, fanCommenterDID, "delete", fanCommentRKey, "", nil)
			},
			wantSent: []string{"Delete"},
			check: func(t *testing.T, w *fanoutWorld) {
				code, _, _ := getObject(t, w, fanNoteID)
				assert.Equal(t, http.StatusGone, code, "the deleted comment answers 410")
			},
		},
		{
			name: "label takedown",
			whileOff: func(t *testing.T, w *fanoutWorld, off *Service) {
				w.newLabeler(t, off).takedown(t, fanPostURI, "", false)
			},
			wantSent: []string{"Delete"},
			check: func(t *testing.T, w *fanoutWorld) {
				assertTombstone(t, w, fanPageID, "Page")
				assert.Equal(t, []string{fanPostTwoPageID}, outboxPageIDs(t, w), "the outbox omits the removed post")
			},
		},
		{
			name: "label negation",
			before: func(t *testing.T, w *fanoutWorld, on *Service) {
				w.newLabeler(t, on).takedown(t, fanPostURI, "", false)
			},
			whileOff: func(t *testing.T, w *fanoutWorld, off *Service) {
				labeler := w.newLabeler(t, off)
				labeler.seq = 1
				labeler.takedown(t, fanPostURI, "", true)
			},
			wantSent: []string{"Undo"},
			check: func(t *testing.T, w *fanoutWorld) {
				requireServedObject(t, w, fanPageID)
				assert.ElementsMatch(t, []string{fanPageID, fanPostTwoPageID}, outboxPageIDs(t, w),
					"the restored post is back in the outbox")
			},
		},
		{
			// N2 (final review r2): a native vote withdrawal on a hosted
			// subject is the fan-out's with the switch off too. It records
			// the Group's Undo as owed instead of falling through to the
			// bridged path, which would send a bare persona Undo.
			name: "voter withdraws a vote",
			before: func(t *testing.T, w *fanoutWorld, on *Service) {
				vote(t, on, fanVoterDID, "create", fanVoteRKey, fanCIDA, fanPostURI, "up")
			},
			whileOff: func(t *testing.T, w *fanoutWorld, off *Service) {
				require.NoError(t, off.HandleVote(context.Background(), fanVoterDID, fanVoteRKey, "delete", "", nil),
					"the hosted vote's withdrawal is claimed with the switch off")
				row := voteRow(t, w, fanVoteURI)
				require.NotNil(t, row)
				assert.Equal(t, store.UnsentUndoOwed, row.UnsentTransition, "the Group's Undo is owed")
			},
			wantSent: []string{"Undo"},
			check:    func(t *testing.T, w *fanoutWorld) {},
		},
		{
			name: "account takedown lift",
			before: func(t *testing.T, w *fanoutWorld, on *Service) {
				w.newAccountDispatcher(t, on).confirmed(t, fanAuthorDID, "takendown")
			},
			whileOff: func(t *testing.T, w *fanoutWorld, off *Service) {
				accounts := w.newAccountDispatcher(t, off)
				accounts.seq = 1
				accounts.confirmed(t, fanAuthorDID, "")
			},
			wantSent: []string{"Undo", "Undo"},
			check: func(t *testing.T, w *fanoutWorld) {
				requireServedObject(t, w, fanPageID)
				assert.ElementsMatch(t, []string{fanPageID, fanPostTwoPageID}, outboxPageIDs(t, w),
					"the restored posts are back in the outbox")
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			w := newFanoutWorld(t)
			w.mintServicePerson(t)
			on := w.newService(t, atClock(fanNow))
			inbox, client := w.serveFollowerInbox(t)
			worker := w.worker(t, client)
			announcePost(t, on, fanPostRKey, fanPostURI)
			announcePost(t, on, fanSecondPostRKey, fanSecondPostURI)
			comment(t, on, fanCommenterDID, "create", fanCommentRKey, fanCIDA,
				commentRecord(fanSecondPostURI, fanSecondPostURI, "a comment"))
			runWorkerUntilIdle(t, worker)
			if tc.before != nil {
				tc.before(t, w, on)
			}
			runWorkerUntilIdle(t, worker)
			sentBefore := receivedInnerTypes(receivedAt(inbox.received(), "a.test/inbox"))

			off := w.newService(t, atClock(fanNow), switchOff)
			tc.whileOff(t, w, off)
			require.NoError(t, off.RetryOwed(ctx, DefaultOwedRetryLimits))
			runWorkerUntilIdle(t, worker)
			requireInboxesReceived(t, inbox, sentBefore, "nothing is sent while the switch is off")

			backOn := w.newService(t, atClock(fanNow))
			tc.check(t, w)
			require.NoError(t, backOn.RetryOwed(ctx, DefaultOwedRetryLimits))
			runWorkerUntilIdle(t, worker)
			requireInboxesReceived(t, inbox, append(sentBefore, tc.wantSent...),
				"once the switch is back on, peers are sent what they are owed")
			require.NoError(t, backOn.RetryOwed(ctx, DefaultOwedRetryLimits))
			runWorkerUntilIdle(t, worker)
			requireInboxesReceived(t, inbox, append(sentBefore, tc.wantSent...), "and only once")
		})
	}
}
