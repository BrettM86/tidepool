package ingest

import (
	"context"
	stderrors "errors"
	"log/slog"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/store"
)

// originStatsUpsertFailed is the Warn a sweep logs when the observation store
// refuses a batch.
const originStatsUpsertFailed = "follow reconciler: community origin stats upsert failed"

// seedBridgedTrackedGroup is a Group the bridge already follows (an accepted
// communities row) with its bridged_actors row under did.
func seedBridgedTrackedGroup(t *testing.T, rig *instanceRig, id, did string) {
	t.Helper()
	_, err := rig.h.actors.UpsertActor(context.Background(), store.BridgedActor{
		APActorID: id, ActorType: store.ActorTypeGroup, DID: did,
		ConsentState: store.ConsentStateOK, SigningKeyEncrypted: []byte("fixture-key"),
	})
	require.NoError(t, err)
	rig.track(store.FollowStateAccepted, true, id)
	_, err = rig.h.db.ExecContext(context.Background(),
		`UPDATE communities SET did = $2 WHERE ap_group_id = $1`, id, did)
	require.NoError(t, err)
}

// failingOriginStats is an observation store that refuses every batch.
type failingOriginStats struct{ store.CommunityOriginStats }

func (failingOriginStats) UpsertObservations(context.Context, time.Time, map[string]store.OriginCounts) error {
	return stderrors.New("observation store down")
}

func int64Pointer(value int64) *int64 { return &value }

// TestSweep_StoresTheCountsOfEveryListingAtItsNow: the counts of a successful
// listing and of a failed one (for what it kept) are both stored, at the
// reconciler's Now.
func TestSweep_StoresTheCountsOfEveryListingAtItsNow(t *testing.T) {
	const (
		worldGroupID  = "https://lemmy.world/c/counted"
		worldGroupDID = "did:plc:000000000000000000000021"
		mlGroupID     = "https://lemmy.ml/c/kept-before-failing"
		mlGroupDID    = "did:plc:000000000000000000000022"
	)
	h := newHarness(t)
	lister := scriptedLister{map[string]CommunityListing{
		lemmyFixtureHost: {
			ActorIDs: []string{worldGroupID},
			Counts:   map[string]store.OriginCounts{worldGroupID: {Subscribers: 1234, Posts: int64Pointer(56)}},
			Next:     firstListingPosition,
		},
		lemmyMLHost: {
			ActorIDs: []string{mlGroupID},
			Counts:   map[string]store.OriginCounts{mlGroupID: {Subscribers: 42}},
			Next:     firstListingPosition,
			Err:      stderrors.New("page 2 answered 500"),
		},
	}}
	rig := newInstanceRig(t, h, instanceFollowList(lemmyFixtureHost, lemmyMLHost), instanceRigOptions{
		lister: lister, originStats: store.NewCommunityOriginStats(h.db),
	})
	seedBridgedTrackedGroup(t, rig, worldGroupID, worldGroupDID)
	seedBridgedTrackedGroup(t, rig, mlGroupID, mlGroupDID)

	rig.sweep()

	rows, err := h.db.QueryContext(context.Background(),
		`SELECT community_did, subscribers, observed_at FROM community_origin_stats`)
	require.NoError(t, err)
	defer rows.Close()
	subscribers := map[string]int64{}
	for rows.Next() {
		var did string
		var count int64
		var observedAt time.Time
		require.NoError(t, rows.Scan(&did, &count, &observedAt))
		subscribers[did] = count
		assert.True(t, observedAt.Equal(clockStart), "%s observed_at %v, want %v", did, observedAt, clockStart)
	}
	require.NoError(t, rows.Err())
	assert.Equal(t, map[string]int64{worldGroupDID: 1234, mlGroupDID: 42}, subscribers)
}

// TestSweep_ObservationStoreFailureIsLoggedAndTheSweepCompletes: a store
// failure never fails the sweep nor its adds; it is logged at Warn.
func TestSweep_ObservationStoreFailureIsLoggedAndTheSweepCompletes(t *testing.T) {
	const listedID = "https://lemmy.world/c/listed-newcomer"
	h := newHarness(t)
	lister := scriptedLister{map[string]CommunityListing{
		lemmyFixtureHost: {
			ActorIDs: []string{listedID},
			Counts:   map[string]store.OriginCounts{listedID: {Subscribers: 9}},
			Next:     firstListingPosition,
		},
	}}
	rig := newInstanceRig(t, h, instanceFollowList(lemmyFixtureHost), instanceRigOptions{
		lister: lister, originStats: failingOriginStats{},
		logger: slog.New(slog.NewTextHandler(h.logs, nil)),
	})
	rig.serveGroup(listedID, nil)

	result, err := rig.reconciler.Sweep(context.Background())

	require.NoError(t, err)
	assert.Equal(t, []string{listedID}, result.Subscribed)
	assert.Empty(t, result.Failed)
	follows, _ := rig.deliveredSince(0)
	assert.Equal(t, []string{listedID}, follows)
	var warned []string
	for _, line := range strings.Split(h.logs.String(), "\n") {
		if strings.Contains(line, " level=WARN ") &&
			strings.Contains(line+" ", " msg="+strconv.Quote(originStatsUpsertFailed)+" ") {
			warned = append(warned, line)
		}
	}
	require.Len(t, warned, 1, "one Warn for the refused batch in:\n%s", h.logs.String())
	assert.Contains(t, warned[0], "observation store down", "the Warn carries the store's error")
}
