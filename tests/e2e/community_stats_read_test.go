//go:build e2e

package e2e

import (
	"database/sql"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestCommunityStats_SingleCommunityReadObservesAnUnlistedCommunity: a
// community subscribed one by one through /admin, with no `instances` entry
// for its host (the base stack runs no follow list, so no listing reads it),
// gets its observation from the daily single-community read
// (docs/PRD_COMMUNITY_STATS.md, "A bridged community is not always in a
// listing"), and the stats writer then writes its bridgedStats record from
// that observation.
//
// The reader may observe the community before the peer has counted the
// bridge's follow, so once the peer's count is settled the row is deleted;
// the next pass reads the community again, as one with no observation.
func TestCommunityStats_SingleCommunityReadObservesAnUnlistedCommunity(t *testing.T) {
	if !peerRunsScenario(t) {
		return
	}
	h := newHarness(t)
	host := h.peer.Host(t)
	db := openTidepoolDB(t)
	owner := h.peer.RegisterUser(t, h.uniqueName(t, "sr_own"))
	name := h.uniqueName(t, "sr_comm")
	community := owner.CreateCommunity(t, name, "single read "+name)

	h.subscribeCommunity(t, "!"+name+"@"+host)
	if lemmy, ok := h.peer.(lemmyPeer); ok {
		lemmy.AwaitRemoteFollowers(t, community.ID, 1, "after the bridge's follow")
	}
	did := bridgedGroupDID(t, db, community.APID)
	want := requirePeerSubscriberCount(t, h.peer, community.ID)
	_, err := db.ExecContext(t.Context(), `DELETE FROM community_origin_stats WHERE community_did = $1`, did)
	require.NoError(t, err, "delete the observation of %s taken before the follow settled", did)

	observedAt := awaitSingleReadObservation(t, db, did, want)
	// A record written before the delete may already carry want, with an
	// older asOf; the writer rewrites it from the new observation.
	awaitStatsRecordWith(t, h, did, want, asOfEqual(observedAt))
	require.Equal(t, want, requirePeerSubscriberCount(t, h.peer, community.ID),
		"the peer's count of %s moved while the observation was taken", community.APID)
}

// awaitSingleReadObservation polls until the community did has an
// observation whose subscribers is want, and returns its observed_at.
func awaitSingleReadObservation(t *testing.T, db *sql.DB, did string, want int64) time.Time {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	for {
		// A row may hold only a failed read's attempt, with NULL counts.
		var subscribers sql.NullInt64
		var observedAt sql.NullTime
		err := db.QueryRowContext(t.Context(),
			`SELECT subscribers, observed_at FROM community_origin_stats WHERE community_did = $1`, did).
			Scan(&subscribers, &observedAt)
		if !errors.Is(err, sql.ErrNoRows) {
			require.NoError(t, err, "read the observation of %s", did)
		}
		if subscribers.Valid && subscribers.Int64 == want && observedAt.Valid {
			return observedAt.Time
		}
		if time.Now().After(deadline) {
			t.Fatalf("no community_origin_stats row for %s with subscribers %d within %s (last subscribers %v): "+
				"the single-community read never observed it", did, want, eventTimeout, subscribers)
		}
		time.Sleep(250 * time.Millisecond)
	}
}

// asOfCheck is a condition on a bridgedStats record's asOf, with its
// description for a failure.
type asOfCheck struct {
	matches     func(asOf time.Time) bool
	description string
}

// asOfEqual matches an asOf equal to at.
func asOfEqual(at time.Time) asOfCheck {
	return asOfCheck{matches: at.Equal, description: "asOf " + at.Format(time.RFC3339Nano)}
}

// asOfAtOrAfter matches an asOf no earlier than at.
func asOfAtOrAfter(at time.Time) asOfCheck {
	return asOfCheck{
		matches:     func(asOf time.Time) bool { return !asOf.Before(at) },
		description: "asOf at or after " + at.Format(time.RFC3339Nano),
	}
}

// awaitStatsRecordWith polls the bridge's repo surface until did holds a
// bridgedStats/self record whose subscribers is want and whose asOf matches
// asOf, and returns it.
func awaitStatsRecordWith(t *testing.T, h *harness, did string, want int64, asOf asOfCheck) bridgeRecord {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	for {
		record, found := h.bridgeGetRecord(t, did, colCommunityBridgedStats, rkeySelf)
		if found {
			subscribers, ok := statsCount(t, record, "subscribers")
			if ok && subscribers == want && recordAsOfMatches(t, record, asOf) {
				return record
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("no %s/%s in %s with subscribers %d and %s within %s (last found %v: %v)",
				colCommunityBridgedStats, rkeySelf, did, want, asOf.description, eventTimeout, found, record.Value)
		}
		time.Sleep(250 * time.Millisecond)
	}
}

// recordAsOfMatches parses a bridgedStats record's asOf, which it must
// carry, and checks it against asOf.
func recordAsOfMatches(t *testing.T, record bridgeRecord, asOf asOfCheck) bool {
	t.Helper()
	text, ok := record.Value["asOf"].(string)
	require.True(t, ok, "the bridgedStats record %s has no asOf string: %v", record.URI, record.Value)
	parsed, err := time.Parse(time.RFC3339Nano, text)
	require.NoError(t, err, "parse asOf %q of the bridgedStats record %s", text, record.URI)
	return asOf.matches(parsed)
}
