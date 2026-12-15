//go:build e2e

package e2e

import (
	"database/sql"
	"errors"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"tidepool/internal/ingest"
	"tidepool/internal/store"
)

// TestCommunityOriginStats_ListingObservationMatchesThePeer: a bridged
// community on the lane's peer gets a community_origin_stats row whose
// subscribers is the count the peer's own API reports for it at the PRD's
// field (Lemmy 0.19 counts.subscribers, Lemmy 1.0 community.subscribers,
// PieFed and PyLova counts.total_subscriptions_count, Mbin
// subscriptionsCount). The bridge's own follow is settled first, so the count
// read is the one the observation sees.
//   - lemmy019, lemmy10, mbin: the running bridge's follow-list sweep takes the
//     observation through an `instances` entry for the peer.
//   - piefed, pylova: the bridge runs on http and its lister drops the peer's
//     https actor ids (gap http-bridge-instance-listing-https-peer,
//     pinHTTPBridgeInstanceListing), so the scenario reads the listing with
//     the direct lister on the peer's scheme and upserts its counts through
//     the production store.
//   - piefed: a piefed2 user follows the community first, and the peer's count
//     must grow by exactly that remote follower before the observation.
func TestCommunityOriginStats_ListingObservationMatchesThePeer(t *testing.T) {
	if !peerRunsScenario(t) {
		return
	}
	h := newHarness(t)
	host := h.peer.Host(t)
	db := openTidepoolDB(t)
	owner := h.peer.RegisterUser(t, h.uniqueName(t, "os_own"))
	name := h.uniqueName(t, "os_comm")
	community := owner.CreateCommunity(t, name, "origin stats "+name)

	// The bridge follows it, and the peer has recorded that follow.
	h.subscribeCommunity(t, "!"+name+"@"+host)
	if lemmy, ok := h.peer.(lemmyPeer); ok {
		lemmy.AwaitRemoteFollowers(t, community.ID, 1, "after the bridge's follow")
	}
	// On Mbin the subscription is stored before the Accept goes out, so the
	// accepted follow above is the settle point.
	did := bridgedGroupDID(t, db, community.APID)

	if h.peer.Name() == piefedLane.name {
		baseline := requirePeerSubscriberCount(t, h.peer, community.ID)
		follower := h.piefed2Admin(t).RegisterPiefedUser(t, h.uniqueName(t, "os_fol"))
		remote := follower.resolveCommunityByName(t, name+"@"+host)
		require.Equal(t, community.APID, remote.ActorID, "piefed2 resolved another community for %s@%s", name, host)
		follower.followHostedCommunity(t, remote)
		h.piefed(t).AwaitRemoteFollowers(t, community.ID, 2, "after the piefed2 user's follow")
		h.awaitLemmyValue(t, "community "+community.APID+" total_subscriptions_count with the piefed2 follower",
			strconv.FormatInt(baseline+1, 10), func() (string, error) {
				return peerStoredSubscriberCount(h.peer, community.ID)
			})
	}

	want := requirePeerSubscriberCount(t, h.peer, community.ID)
	// The single-community read (every 2s in this stack) may have observed
	// the community before the count settled. With the count settled the
	// row is replaced by one holding only a fresh read attempt: the reader
	// skips the community for a day, so any observation the wait accepts is
	// the listing's, of the settled count.
	replaceWithReadAttempt(t, db, did)
	observedAfter := time.Now()
	if bridgeListsLaneScheme(t, h) {
		observeThroughFollowListSweep(t, h, db, host, did, observedAfter)
	} else {
		observeThroughDirectListing(t, h, db, host, community.APID)
	}

	subscribers, observedAt, found, err := originStatsRow(db, did)
	require.NoError(t, err, "read the observation of %s", did)
	require.True(t, found, "no community_origin_stats row for %s (%s)", did, community.APID)
	require.False(t, observedAt.Before(observedAfter.Add(-time.Second)),
		"the row of %s was observed at %s, before the settled count was read at %s", did, observedAt, observedAfter)
	require.Equal(t, want, subscribers, "subscribers of %s, against the peer's own count", community.APID)
	require.Equal(t, want, requirePeerSubscriberCount(t, h.peer, community.ID),
		"the peer's count of %s moved while the observation was taken", community.APID)
}

// replaceWithReadAttempt replaces the community's community_origin_stats
// row, in one transaction, with a row holding only a read attempt taken now
// and no observation, so the single-community read does not observe it for
// a day.
func replaceWithReadAttempt(t *testing.T, db *sql.DB, did string) {
	t.Helper()
	tx, err := db.BeginTx(t.Context(), nil)
	require.NoError(t, err, "begin replacing the community_origin_stats row of %s", did)
	defer func() { _ = tx.Rollback() }()
	_, err = tx.ExecContext(t.Context(), `DELETE FROM community_origin_stats WHERE community_did = $1`, did)
	require.NoError(t, err, "delete the community_origin_stats row of %s", did)
	_, err = tx.ExecContext(t.Context(),
		`INSERT INTO community_origin_stats (community_did, read_attempted_at) VALUES ($1, now())`, did)
	require.NoError(t, err, "store a read attempt of %s", did)
	require.NoError(t, tx.Commit(), "commit the read attempt of %s", did)
}

// observeThroughFollowListSweep installs a follow list with an `instances`
// entry for host and sweeps until the community did has an observation taken
// after after.
func observeThroughFollowListSweep(t *testing.T, h *harness, db *sql.DB, host, did string, after time.Time) {
	t.Helper()
	awaitSweptObservation(installInstanceFollowList(t, h, host), db, did, after)
}

// installInstanceFollowList installs a follow list holding the communities
// tracked now and an `instances` entry for host, and returns the sweeps over
// it. Installing it recreates the bridge's container.
func installInstanceFollowList(t *testing.T, h *harness, host string) *instanceSweeps {
	t.Helper()
	list := h.installFollowList(t, time.Hour)
	// Registered after installFollowList, so it runs while this list is still
	// the running one: later scenarios must not inherit a follow of every
	// community on the peer.
	t.Cleanup(func() {
		list.instances = nil
		list.writeSwitches(nil, nil)
		if result := h.reconcileSweep(t); len(result.Failed) > 0 {
			t.Errorf("removing the instances entry failed on %v", result.Failed)
		}
		for community := range h.trackedCommunities(t) {
			if !slices.Contains(list.communities, community) {
				t.Errorf("%s is still tracked after the instances entry was removed", community)
			}
		}
	})
	list.instances = []followListInstance{{host: host}}
	list.writeSwitches(nil, nil)
	return &instanceSweeps{t: t, h: h, failed: map[string]bool{}}
}

// awaitSweptObservation sweeps until the community did has an observation
// taken after after.
func awaitSweptObservation(sweeps *instanceSweeps, db *sql.DB, did string, after time.Time) {
	t := sweeps.t
	t.Helper()
	sweeps.until("an observation of "+did+" from the follow-list sweep", func(map[string]bool) bool {
		_, observedAt, found, err := originStatsRow(db, did)
		require.NoError(t, err, "read the observation of %s", did)
		return found && !observedAt.Before(after.Add(-time.Second))
	})
}

// observeThroughDirectListing reads host's listing with the direct lister on
// the peer's own scheme and upserts the community's counts into Tidepool's
// database through the production store.
func observeThroughDirectListing(t *testing.T, h *harness, db *sql.DB, host, actorID string) {
	t.Helper()
	transport := newRecordingLemmyTransport(t, laneOrigin(t, h))
	lister, err := ingest.NewLemmyLister(laneListerOptions(t, h, transport, "tidepool-e2e origin stats"))
	require.NoError(t, err, "build the lister")
	listing := lister.ListCommunities(t.Context(), host, ingest.ListingPosition{Sort: "Old", Page: 1})
	require.NoError(t, listing.Err, "list the communities of %s", host)
	require.Contains(t, listing.ActorIDs, actorID, "the community listing of %s", host)
	counts, ok := listing.Counts[actorID]
	require.True(t, ok, "the listing of %s kept no counts for %s", host, actorID)
	require.NoError(t, store.NewCommunityOriginStats(db).UpsertObservations(t.Context(), time.Now(),
		map[string]store.OriginCounts{actorID: counts}), "store the observation of %s", actorID)
}

// requirePeerSubscriberCount reads the peer's own subscriber count of its
// community communityID.
func requirePeerSubscriberCount(t *testing.T, reader peer, communityID int) int64 {
	t.Helper()
	text, err := peerStoredSubscriberCount(reader, communityID)
	require.NoError(t, err, "read the subscriber count of community %d on %s", communityID, reader.Name())
	count, err := strconv.ParseInt(text, 10, 64)
	require.NoError(t, err, "parse the subscriber count of community %d on %s", communityID, reader.Name())
	return count
}

// bridgedGroupDID is the DID the bridge minted for the Group apID.
func bridgedGroupDID(t *testing.T, db *sql.DB, apID string) string {
	t.Helper()
	var did string
	err := db.QueryRowContext(t.Context(),
		`SELECT did FROM bridged_actors WHERE ap_actor_id = $1 AND actor_type = 'group'`, apID).Scan(&did)
	require.NoError(t, err, "look up the bridged Group %s", apID)
	return did
}

// originStatsRow reads the community's observation; found is false when it
// has none.
func originStatsRow(db *sql.DB, did string) (subscribers int64, observedAt time.Time, found bool, err error) {
	// A row holding only a failed single-community read's attempt has no
	// observation yet: not found.
	var storedSubscribers sql.NullInt64
	var storedObservedAt sql.NullTime
	err = db.QueryRow(`SELECT subscribers, observed_at FROM community_origin_stats WHERE community_did = $1`, did).
		Scan(&storedSubscribers, &storedObservedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, time.Time{}, false, nil
	}
	if err != nil {
		return 0, time.Time{}, false, err
	}
	if !storedSubscribers.Valid || !storedObservedAt.Valid {
		return 0, time.Time{}, false, nil
	}
	return storedSubscribers.Int64, storedObservedAt.Time, true, nil
}
