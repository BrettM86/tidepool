package materialize

import (
	"context"
	"database/sql"
	stderrors "errors"
	"strings"
	"testing"
	"time"

	"github.com/bluesky-social/indigo/atproto/lexicon"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/errors"
	"tidepool/internal/repo"
	"tidepool/internal/store"
	"tidepool/internal/testutil"
)

const (
	communityStatsGroupIRI = "https://lemmy.world/c/statsfixture"
	// communityStatsWaitBound bounds every wait on another goroutine.
	communityStatsWaitBound = 10 * time.Second
)

var communityStatsObservedAt = time.Date(2026, 12, 10, 8, 30, 0, 0, time.UTC)

func communityStatsInt64(value int64) *int64 { return &value }

// statsFixtureCommunity materializes the fixture Group's community and
// stores one observation of it. It returns the due row the writer would be
// handed.
func statsFixtureCommunity(t *testing.T, h *harness, counts store.OriginCounts) store.DueOriginStats {
	t.Helper()
	ctx := context.Background()
	database := testutil.DB(t)
	testutil.TruncateIfExists(t, database, "community_origin_stats")
	h.serveObject("/c/statsfixture", group(communityStatsGroupIRI, "statsfixture", nil))
	community, err := h.m.EnsureCommunity(ctx, &ap.Object{ID: communityStatsGroupIRI})
	require.NoError(t, err)
	require.NoError(t, store.NewCommunityOriginStats(database).UpsertObservations(ctx, communityStatsObservedAt,
		map[string]store.OriginCounts{communityStatsGroupIRI: counts}))
	return store.DueOriginStats{CommunityDID: community.DID, Counts: counts, ObservedAt: communityStatsObservedAt}
}

// writtenStats is a community_origin_stats row's written_* columns
// (migration 118).
type writtenStats struct {
	subscribers, posts, comments, activeUsersMonth sql.NullInt64
	at                                             sql.NullTime
}

func readWrittenStats(t *testing.T, did string) writtenStats {
	t.Helper()
	var written writtenStats
	require.NoError(t, testutil.DB(t).QueryRow(`
		SELECT written_subscribers, written_posts, written_comments, written_active_users_month, written_at
		FROM community_origin_stats WHERE community_did = $1`, did).Scan(
		&written.subscribers, &written.posts, &written.comments, &written.activeUsersMonth, &written.at))
	return written
}

// statsEventCount counts the firehose commit ops on did's bridgedStats record.
func statsEventCount(h *harness, did string) int {
	count := 0
	for _, event := range h.firehoseEvents() {
		if event.DID != did {
			continue
		}
		for _, op := range event.Ops {
			if strings.HasPrefix(op.Path, CollectionCommunityBridgedStats+"/") {
				count++
			}
		}
	}
	return count
}

func TestWriteCommunityStats_WritesTheObservationAndRecordsIt(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	due := statsFixtureCommunity(t, h, store.OriginCounts{
		Subscribers: 1234, Posts: communityStatsInt64(56), ActiveUsersMonth: communityStatsInt64(321),
	})

	result, err := h.m.WriteCommunityStats(ctx, due)
	require.NoError(t, err)
	require.NotNil(t, result, "the first write returns its commit")
	assert.False(t, result.NoOp, "the first write commits")

	record, recordCID, err := h.manager.GetRecord(ctx, due.CommunityDID, CollectionCommunityBridgedStats, "self")
	require.NoError(t, err, "bridgedStats/self is in the community repo")
	assert.Equal(t, result.RecordCID, recordCID)
	asOf, ok := record["asOf"].(string)
	require.True(t, ok, "asOf is a string, got %#v", record["asOf"])
	parsedAsOf, err := time.Parse(time.RFC3339Nano, asOf)
	require.NoError(t, err)
	assert.True(t, parsedAsOf.Equal(communityStatsObservedAt), "asOf %s, want the observation time %s", asOf, communityStatsObservedAt)
	data, err := jsonRoundTrip(record)
	require.NoError(t, err)
	require.NoError(t, lexicon.ValidateRecord(h.m.catalog, data, CollectionCommunityBridgedStats, lexicon.ValidateFlags(0)))
	delete(record, "asOf")
	assert.Equal(t, map[string]any{
		"$type":            CollectionCommunityBridgedStats,
		"subscribers":      int64(1234),
		"posts":            int64(56),
		"activeUsersMonth": int64(321),
	}, record, "the observed counts, with the absent comments omitted")

	written := readWrittenStats(t, due.CommunityDID)
	assert.Equal(t, sql.NullInt64{Int64: 1234, Valid: true}, written.subscribers)
	assert.Equal(t, sql.NullInt64{Int64: 56, Valid: true}, written.posts)
	assert.False(t, written.comments.Valid, "absent comments is written as NULL")
	assert.Equal(t, sql.NullInt64{Int64: 321, Valid: true}, written.activeUsersMonth)
	assert.True(t, written.at.Valid, "written_at is set")
	eventsAfterFirst := statsEventCount(h, due.CommunityDID)
	assert.Equal(t, 1, eventsAfterFirst, "one bridgedStats op on the firehose")

	// Nothing changed: the repo already holds this record.
	again, err := h.m.WriteCommunityStats(ctx, due)
	require.NoError(t, err)
	require.NotNil(t, again)
	assert.True(t, again.NoOp, "an identical write makes no commit")
	assert.Equal(t, eventsAfterFirst, statsEventCount(h, due.CommunityDID), "no new firehose op")

	// written_* lost while the repo still holds the record: the put is a
	// repo no-op and written_* are recorded again.
	_, err = testutil.DB(t).Exec(`
		UPDATE community_origin_stats SET written_subscribers = NULL, written_posts = NULL,
			written_comments = NULL, written_active_users_month = NULL, written_at = NULL
		WHERE community_did = $1`, due.CommunityDID)
	require.NoError(t, err)
	restored, err := h.m.WriteCommunityStats(ctx, due)
	require.NoError(t, err)
	require.NotNil(t, restored)
	assert.True(t, restored.NoOp, "the repo already holds exactly this record")
	assert.Equal(t, eventsAfterFirst, statsEventCount(h, due.CommunityDID), "no new firehose op")
	written = readWrittenStats(t, due.CommunityDID)
	assert.Equal(t, sql.NullInt64{Int64: 1234, Valid: true}, written.subscribers)
	assert.Equal(t, sql.NullInt64{Int64: 56, Valid: true}, written.posts)
	assert.False(t, written.comments.Valid)
	assert.Equal(t, sql.NullInt64{Int64: 321, Valid: true}, written.activeUsersMonth)
	assert.True(t, written.at.Valid, "written_at is set again")
}

// accountLockWaiters counts sessions in this database waiting for did's
// account advisory lock (store.LockAccountTx).
func accountLockWaiters(t *testing.T, did string) int {
	t.Helper()
	var waiting int
	require.NoError(t, testutil.DB(t).QueryRow(`
		SELECT count(*) FROM pg_locks l
		JOIN pg_database d ON d.oid = l.database
		WHERE l.locktype = 'advisory' AND NOT l.granted AND d.datname = current_database()
			AND l.classid::bigint = $1 AND l.objid::bigint = $2 AND l.objsubid = 2`,
		int64(store.AccountLockNamespace), int64(uint32(store.AccountLockKey(did)))).Scan(&waiting))
	return waiting
}

// A write already past its eligibility read when consent flips or the
// profile mapping is soft-deleted is rolled back: the side effect re-reads
// both under the account lock the flip held.
func TestWriteCommunityStats_RollsBackWhenIneligibleAtCommit(t *testing.T) {
	for _, tc := range []struct {
		name string
		flip string
	}{
		{name: "consent flips to nobridge",
			flip: `UPDATE bridged_actors SET consent_state = 'nobridge' WHERE did = $1`},
		{name: "profile mapping soft-deleted",
			flip: `UPDATE ap_objects SET deleted_at = now()
				WHERE did = $1 AND collection = 'social.coves.community.profile' AND rkey = 'self'`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			ctx := context.Background()
			due := statsFixtureCommunity(t, h, store.OriginCounts{Subscribers: 40})
			eventsBefore := statsEventCount(h, due.CommunityDID)

			held, err := testutil.DB(t).BeginTx(ctx, nil)
			require.NoError(t, err)
			defer func() { _ = held.Rollback() }()
			require.NoError(t, store.LockAccountTx(ctx, held, due.CommunityDID))

			type outcome struct {
				result *repo.CommitResult
				err    error
			}
			done := make(chan outcome, 1)
			go func() {
				result, err := h.m.WriteCommunityStats(ctx, due)
				done <- outcome{result, err}
			}()

			// Wait until the write is blocked on the held account lock, or
			// has returned without taking it.
			var finished *outcome
			deadline := time.Now().Add(communityStatsWaitBound)
			for finished == nil && accountLockWaiters(t, due.CommunityDID) == 0 {
				select {
				case got := <-done:
					finished = &got
				case <-time.After(5 * time.Millisecond):
				}
				if finished == nil && time.Now().After(deadline) {
					t.Fatalf("the write neither returned nor waited on the account lock within %s", communityStatsWaitBound)
				}
			}

			flipped, err := held.ExecContext(ctx, tc.flip, due.CommunityDID)
			require.NoError(t, err)
			affected, err := flipped.RowsAffected()
			require.NoError(t, err)
			require.Equal(t, int64(1), affected, "the flip changes the community's row")
			require.NoError(t, held.Commit())

			if finished == nil {
				select {
				case got := <-done:
					finished = &got
				case <-time.After(communityStatsWaitBound):
					t.Fatalf("the write did not return within %s after the lock was released", communityStatsWaitBound)
				}
			}
			assert.True(t, stderrors.Is(finished.err, ErrCommunityStatsIneligible),
				"the write is refused as ineligible, got result %+v err %v", finished.result, finished.err)
			_, _, err = h.manager.GetRecord(ctx, due.CommunityDID, CollectionCommunityBridgedStats, "self")
			assert.True(t, errors.IsNotFound(err), "no bridgedStats record, got %v", err)
			assert.Equal(t, eventsBefore, statsEventCount(h, due.CommunityDID), "no bridgedStats firehose op")
			written := readWrittenStats(t, due.CommunityDID)
			assert.Equal(t, writtenStats{}, written, "written_* stay NULL")
		})
	}
}
