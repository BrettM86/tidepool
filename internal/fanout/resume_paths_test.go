package fanout

import (
	"context"
	"database/sql"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/store"
)

// failDeliveryInserts makes every insert into outbound_deliveries fail until
// the returned func removes the trigger (it is also removed when the test
// ends), so an enqueue fails after its outbound_activities row was written.
func failDeliveryInserts(t *testing.T, db *sql.DB, sqlstate ...string) func() {
	t.Helper()
	const name = "fanout_resume_test_fail_delivery"
	errcode := "P0001"
	if len(sqlstate) > 0 {
		errcode = sqlstate[0]
	}
	_, err := db.ExecContext(context.Background(), fmt.Sprintf(`
		CREATE FUNCTION %[1]s() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN RAISE EXCEPTION 'injected write failure (%[1]s)' USING ERRCODE = '%[2]s'; END $$;
		CREATE TRIGGER %[1]s BEFORE INSERT ON outbound_deliveries
			FOR EACH ROW EXECUTE FUNCTION %[1]s();`, name, errcode))
	require.NoError(t, err)
	var once sync.Once
	drop := func() {
		once.Do(func() {
			_, err := db.ExecContext(context.Background(), fmt.Sprintf(
				`DROP TRIGGER IF EXISTS %[1]s ON outbound_deliveries; DROP FUNCTION IF EXISTS %[1]s();`, name))
			require.NoError(t, err)
		})
	}
	t.Cleanup(drop)
	return drop
}

// outboundActivityCount counts every outbound_activities row.
func outboundActivityCount(t *testing.T, db *sql.DB) int {
	t.Helper()
	var n int
	require.NoError(t, db.QueryRowContext(context.Background(),
		`SELECT count(*) FROM outbound_activities`).Scan(&n))
	return n
}

// groupFrozenAt reads the Group's frozen_at.
func groupFrozenAt(t *testing.T, db *sql.DB) sql.NullTime {
	t.Helper()
	var frozenAt sql.NullTime
	require.NoError(t, db.QueryRowContext(context.Background(),
		`SELECT frozen_at FROM hosted_communities WHERE did = $1`, fanGroupDID).Scan(&frozenAt))
	return frozenAt
}

// owedPostUpdate announces the post, makes the Group stop federating with
// stop, then edits and accepts the post again: its Update is owed.
func owedPostUpdate(t *testing.T, w *fanoutWorld, svc *Service, stop func(t *testing.T, w *fanoutWorld)) {
	t.Helper()
	announcePost(t, svc, fanPostRKey, fanPostURI)
	stop(t, w)
	authorPost(t, svc, "update", fanPostRKey, fanCIDB, "edited while not federating")
	accept(t, svc, "update", fanPostURI, fanCIDB)
	require.Equal(t, store.UnsentUpdateOwed, announceState(t, w.db, fanPostURI).UnsentTransition)
}

// requireReplayedPostUpdate asserts that replayed is exactly the owed
// Announce{Update{Page}} of the edit, and that the marker is cleared.
func requireReplayedPostUpdate(t *testing.T, w *fanoutWorld, replayed []announceRow) {
	t.Helper()
	require.Equal(t, []string{"Update"}, innerKinds(replayed), "exactly one Update is replayed")
	page := announceOf(t, replayed, "Update", "https://coves.social/ap/object/did:plc:fanoutauthor000000000001/social.coves.community.postv2/3mfanpost0001")
	requireGroupAnnounce(t, page, "did:plc:fanoutauthor000000000001", "Update")
	assert.Equal(t, "Page", objectAt(t, page.Payload, "object", "object")["type"])
	assert.Equal(t, "edited while not federating", objectAt(t, page.Payload, "object", "object")["name"])
	state := announceState(t, w.db, fanPostURI)
	require.NotNil(t, state)
	assert.Empty(t, state.UnsentTransition, "the owed Update is sent")
	assert.Equal(t, "bafyreib2rxk3rybk3aobmv5cjuql3bm2twh4jo5uxgf5kpqrsqxi3jgxte", state.LastAnnouncedCID)
}

// B7: every hosted-community setter that can make the Group federate again
// replays the owed Update in its own transaction when, and only when, the
// Group federates after the change.
func TestFanoutResume_EveryResumePathReplaysOnlyWhenTheGroupFederates(t *testing.T) {
	ctx := context.Background()
	frozenAt := time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)
	freeze := func(t *testing.T, w *fanoutWorld) {
		require.NoError(t, w.hosted.SetFrozen(ctx, fanGroupDID, &frozenAt))
	}
	switchOff := func(o *Options) { o.NativeCommunityFederation = false }

	for _, tc := range []struct {
		name string
		// stop makes the Group not federate before the edit.
		stop func(t *testing.T, w *fanoutWorld)
		// beforeResume runs after the edit, before the resume.
		beforeResume func(t *testing.T, w *fanoutWorld)
		// replaySwitchOff builds the replaying service with the switch off.
		replaySwitchOff bool
		resume          func(hosted store.HostedCommunities) error
		wantReplay      bool
	}{
		{
			name:       "SetFrozen(nil) from frozen",
			stop:       freeze,
			resume:     func(h store.HostedCommunities) error { return h.SetFrozen(ctx, fanGroupDID, nil) },
			wantReplay: true,
		},
		{
			name: "SetVisibilityAndFrozen(public, nil) from frozen",
			stop: freeze,
			resume: func(h store.HostedCommunities) error {
				return h.SetVisibilityAndFrozen(ctx, fanGroupDID, "public", nil)
			},
			wantReplay: true,
		},
		{
			name: "SetVisibilityAndFrozen(public, nil) from private",
			stop: func(t *testing.T, w *fanoutWorld) {
				require.NoError(t, w.hosted.SetVisibilityAndFrozen(ctx, fanGroupDID, "private", nil))
			},
			resume: func(h store.HostedCommunities) error {
				return h.SetVisibilityAndFrozen(ctx, fanGroupDID, "public", nil)
			},
			wantReplay: true,
		},
		{
			name: "SetVisibilityFrozenAndStatusRemoved(public, nil, false) from status removed",
			stop: func(t *testing.T, w *fanoutWorld) {
				require.NoError(t, w.hosted.SetVisibilityFrozenAndStatusRemoved(ctx, fanGroupDID, "public", nil, true))
			},
			resume: func(h store.HostedCommunities) error {
				return h.SetVisibilityFrozenAndStatusRemoved(ctx, fanGroupDID, "public", nil, false)
			},
			wantReplay: true,
		},
		{
			name: "SetVisibilityFrozenAndStatusRemoved(public, nil, false) from frozen and status removed",
			stop: func(t *testing.T, w *fanoutWorld) {
				require.NoError(t, w.hosted.SetVisibilityFrozenAndStatusRemoved(ctx, fanGroupDID, "public", &frozenAt, true))
			},
			resume: func(h store.HostedCommunities) error {
				return h.SetVisibilityFrozenAndStatusRemoved(ctx, fanGroupDID, "public", nil, false)
			},
			wantReplay: true,
		},
		{
			name: "SetFrozen(nil) while still status removed",
			stop: func(t *testing.T, w *fanoutWorld) {
				require.NoError(t, w.hosted.SetVisibilityFrozenAndStatusRemoved(ctx, fanGroupDID, "public", &frozenAt, true))
			},
			resume: func(h store.HostedCommunities) error { return h.SetFrozen(ctx, fanGroupDID, nil) },
		},
		{
			name:            "SetFrozen(nil) with the switch off",
			stop:            freeze,
			replaySwitchOff: true,
			resume:          func(h store.HostedCommunities) error { return h.SetFrozen(ctx, fanGroupDID, nil) },
		},
		{
			name: "SetFrozen(nil) of a deleted Group",
			stop: freeze,
			beforeResume: func(t *testing.T, w *fanoutWorld) {
				_, err := w.db.ExecContext(ctx,
					`UPDATE hosted_communities SET deleted_at = '2026-12-01T09:30:00Z' WHERE did = $1`, fanGroupDID)
				require.NoError(t, err)
			},
			resume: func(h store.HostedCommunities) error { return h.SetFrozen(ctx, fanGroupDID, nil) },
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newFanoutWorld(t)
			svc := w.newService(t, atClock(fanNow))
			owedPostUpdate(t, w, svc, tc.stop)
			if tc.beforeResume != nil {
				tc.beforeResume(t, w)
			}
			replaySvc := svc
			if tc.replaySwitchOff {
				replaySvc = w.newService(t, atClock(fanNow), switchOff)
			}
			before := groupAnnounces(t, w.db)

			require.NoError(t, tc.resume(store.NewHostedCommunitiesWithResume(w.db, replaySvc.ReplayOwedTx)))

			replayed := announcesSince(before, groupAnnounces(t, w.db))
			if tc.wantReplay {
				requireReplayedPostUpdate(t, w, replayed)
				return
			}
			assert.Empty(t, replayed, "nothing is sent while the Group does not federate")
			assert.Equal(t, store.UnsentUpdateOwed, announceState(t, w.db, fanPostURI).UnsentTransition,
				"the Update stays owed")
		})
	}

	t.Run("a subject whose replay fails stays owed, the Group federates, and the next resume replays it once", func(t *testing.T) {
		w := newFanoutWorld(t)
		svc := w.newService(t, atClock(fanNow))
		owedPostUpdate(t, w, svc, freeze)
		hosted := store.NewHostedCommunitiesWithResume(w.db, svc.ReplayOwedTx)
		activities := outboundActivityCount(t, w.db)
		before := groupAnnounces(t, w.db)
		drop := failDeliveryInserts(t, w.db)

		require.NoError(t, hosted.SetFrozen(ctx, fanGroupDID, nil), "one subject's failure does not fail the resume")

		assert.False(t, groupFrozenAt(t, w.db).Valid, "the Group federates again")
		assert.Equal(t, store.UnsentUpdateOwed, announceState(t, w.db, fanPostURI).UnsentTransition,
			"the Update stays owed")
		assert.Equal(t, activities, outboundActivityCount(t, w.db), "no activity row of the failed replay is kept")

		drop()
		freezeGroup(t, w)
		require.NoError(t, hosted.SetFrozen(ctx, fanGroupDID, nil))
		requireReplayedPostUpdate(t, w, announcesSince(before, groupAnnounces(t, w.db)))
	})

	t.Run("a transient database error rolls the resume back, and a retry replays once", func(t *testing.T) {
		w := newFanoutWorld(t)
		svc := w.newService(t, atClock(fanNow))
		owedPostUpdate(t, w, svc, freeze)
		hosted := store.NewHostedCommunitiesWithResume(w.db, svc.ReplayOwedTx)
		activities := outboundActivityCount(t, w.db)
		before := groupAnnounces(t, w.db)
		drop := failDeliveryInserts(t, w.db, "40001")

		require.Error(t, hosted.SetFrozen(ctx, fanGroupDID, nil), "a serialization failure fails the resume")

		assert.True(t, groupFrozenAt(t, w.db).Valid, "the Group is still frozen")
		assert.Equal(t, store.UnsentUpdateOwed, announceState(t, w.db, fanPostURI).UnsentTransition,
			"the Update stays owed")
		assert.Equal(t, activities, outboundActivityCount(t, w.db), "no activity row is kept")

		drop()
		require.NoError(t, hosted.SetFrozen(ctx, fanGroupDID, nil))
		requireReplayedPostUpdate(t, w, announcesSince(before, groupAnnounces(t, w.db)))
	})

	t.Run("a caller transaction rolled back after SetVisibilityAndFrozenTx keeps nothing", func(t *testing.T) {
		w := newFanoutWorld(t)
		svc := w.newService(t, atClock(fanNow))
		owedPostUpdate(t, w, svc, freeze)
		hosted := store.NewHostedCommunitiesWithResume(w.db, svc.ReplayOwedTx)
		activities := outboundActivityCount(t, w.db)

		tx, err := w.db.BeginTx(ctx, nil)
		require.NoError(t, err)
		require.NoError(t, hosted.SetVisibilityAndFrozenTx(ctx, tx, fanGroupDID, "public", nil))
		var inTx int
		require.NoError(t, tx.QueryRowContext(ctx, `SELECT count(*) FROM outbound_activities`).Scan(&inTx))
		assert.Equal(t, activities+1, inTx, "the replay wrote its Update in the caller's transaction")
		require.NoError(t, tx.Rollback())

		assert.True(t, groupFrozenAt(t, w.db).Valid, "the Group is still frozen")
		assert.Equal(t, store.UnsentUpdateOwed, announceState(t, w.db, fanPostURI).UnsentTransition,
			"the Update stays owed")
		assert.Equal(t, activities, outboundActivityCount(t, w.db), "no activity row is kept")
	})
}
