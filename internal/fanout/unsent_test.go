package fanout

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/store"
)

func freezeGroup(t *testing.T, w *fanoutWorld) {
	t.Helper()
	frozenAt := time.Now()
	require.NoError(t, w.hosted.SetFrozen(context.Background(), fanGroupDID, &frozenAt))
}

func resumeGroup(t *testing.T, w *fanoutWorld) {
	t.Helper()
	require.NoError(t, w.hosted.SetFrozen(context.Background(), fanGroupDID, nil))
}

// resumeGroupWith unfreezes the Group through a hosted-communities store
// whose resume hook is svc's replay of the owed transitions (the wiring the
// reconciler gets).
func resumeGroupWith(t *testing.T, w *fanoutWorld, svc *Service) {
	t.Helper()
	hosted := store.NewHostedCommunitiesWithResume(w.db, svc.ReplayOwedTx)
	require.NoError(t, hosted.SetFrozen(context.Background(), fanGroupDID, nil))
}

func outboxOf(t *testing.T, w *fanoutWorld) int {
	t.Helper()
	items, err := store.NewAnnounceStates(w.db).ListOutbox(context.Background(), fanGroupDID, 50)
	require.NoError(t, err)
	return len(items)
}

// A Group that does not federate sends nothing, and its announce state
// records only what was sent: last_announced_cid, announce_seq and
// outbox_item keep their last-sent values, and the unsent transition is
// named (docs/PROTOCOL.md "Resume after a Group federates again"; chunk 14 replays the owed ones).
func TestFanout_NonFederatingGroupRecordsOnlyWhatWasSent(t *testing.T) {
	t.Run("a post first accepted while the Group does not federate is never announced", func(t *testing.T) {
		w := newFanoutWorld(t)
		svc := w.newService(t)
		freezeGroup(t, w)

		authorPost(t, svc, "create", fanPostRKey, fanCIDA, "first title")
		accept(t, svc, "create", fanPostURI, fanCIDA)

		assert.Empty(t, groupAnnounces(t, w.db))
		state := announceState(t, w.db, fanPostURI)
		require.NotNil(t, state)
		assert.Equal(t, "announced", state.State, "the community accepted it")
		assert.Equal(t, store.UnsentCreateWithheld, state.UnsentTransition)
		assert.Empty(t, state.LastAnnouncedCID, "nothing was announced")
		assert.Zero(t, state.AnnounceSeq)
		assert.Nil(t, state.AnnouncedAt)
		assert.Nil(t, state.OutboxItem)

		// It was private when posted: once the Group federates again,
		// neither its edit nor its delete is announced.
		resumeGroup(t, w)
		assert.Zero(t, outboxOf(t, w), "the outbox does not serve it")
		authorPost(t, svc, "update", fanPostRKey, fanCIDB, "edited title")
		accept(t, svc, "update", fanPostURI, fanCIDB)
		assert.Empty(t, groupAnnounces(t, w.db), "its edit is not announced")
		authorPost(t, svc, "delete", fanPostRKey, "", "")
		assert.Empty(t, groupAnnounces(t, w.db), "its delete is not announced")

		state = announceState(t, w.db, fanPostURI)
		require.NotNil(t, state)
		assert.Equal(t, "deleted", state.State)
		assert.Equal(t, store.UnsentCreateWithheld, state.UnsentTransition)
		assert.Zero(t, state.AnnounceSeq)
	})

	t.Run("an edit of an announced post while the Group does not federate is owed", func(t *testing.T) {
		w := newFanoutWorld(t)
		svc := w.newService(t)
		authorPost(t, svc, "create", fanPostRKey, fanCIDA, "first title")
		accept(t, svc, "create", fanPostURI, fanCIDA)
		sent := announceState(t, w.db, fanPostURI)
		require.NotNil(t, sent)
		require.Len(t, groupAnnounces(t, w.db), 1)
		freezeGroup(t, w)

		authorPost(t, svc, "update", fanPostRKey, fanCIDB, "edited title")
		accept(t, svc, "update", fanPostURI, fanCIDB)

		assert.Len(t, groupAnnounces(t, w.db), 1, "nothing is sent")
		state := announceState(t, w.db, fanPostURI)
		require.NotNil(t, state)
		assert.Equal(t, "announced", state.State)
		assert.Equal(t, store.UnsentUpdateOwed, state.UnsentTransition)
		assert.Equal(t, fanCIDA, state.LastAnnouncedCID, "peers hold the first version")
		assert.Equal(t, fanCIDB, state.AcceptedCID, "the owed edit")
		assert.Equal(t, sent.AnnounceSeq, state.AnnounceSeq)
		assert.JSONEq(t, string(sent.OutboxItem), string(state.OutboxItem))

		// Accepted back to the version peers hold: nothing is owed.
		accept(t, svc, "update", fanPostURI, fanCIDA)
		state = announceState(t, w.db, fanPostURI)
		require.NotNil(t, state)
		assert.Empty(t, state.UnsentTransition)
		assert.Equal(t, fanCIDA, state.AcceptedCID)
	})

	t.Run("an author delete of an announced post while the Group does not federate is owed", func(t *testing.T) {
		w := newFanoutWorld(t)
		svc := w.newService(t)
		authorPost(t, svc, "create", fanPostRKey, fanCIDA, "first title")
		accept(t, svc, "create", fanPostURI, fanCIDA)
		sent := announceState(t, w.db, fanPostURI)
		require.NotNil(t, sent)
		freezeGroup(t, w)

		authorPost(t, svc, "delete", fanPostRKey, "", "")

		assert.Equal(t, []string{"Create"}, innerKinds(groupAnnounces(t, w.db)), "no Delete is sent")
		state := announceState(t, w.db, fanPostURI)
		require.NotNil(t, state)
		assert.Equal(t, "deleted", state.State)
		assert.Equal(t, store.UnsentDeleteOwed, state.UnsentTransition)
		assert.Equal(t, fanCIDA, state.LastAnnouncedCID)
		assert.Equal(t, sent.AnnounceSeq, state.AnnounceSeq)
		assert.JSONEq(t, string(sent.OutboxItem), string(state.OutboxItem), "the delivered Create is kept for the replay")
		assert.Nil(t, state.Record, "the deleted post's content is not kept")
		resumeGroup(t, w)
		assert.Zero(t, outboxOf(t, w), "a deleted post is not served")
	})
}
