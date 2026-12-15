//go:build e2e

package e2e

import (
	"database/sql"
	"fmt"
	"net/http"
	"strconv"
	"testing"
	"time"

	"github.com/lib/pq"
	"github.com/stretchr/testify/require"

	"tidepool/internal/store"
)

// TestCommunityStats_WriterLifecycle: the running bridge's stats writer keeps
// social.coves.community.bridgedStats/self in a bridged community's repo from
// its origin observation, across the write rule, #nobridge and reemit.
//
// Two communities on the lane's peer, A and B, are subscribed and observed
// through chunk 01's per-lane path (the follow-list sweep on lemmy019, lemmy10
// and mbin; the direct lister plus the production store on piefed and pylova,
// whose http bridge drops the peer's https actor ids).
//  1. The writer writes each a record whose subscribers is the peer's count.
//  2. A's peer count grows by one, under the write rule (delta 5, or 2%, after
//     24h), and A is observed again. Two writer passes are proven to have
//     run since: B's written_* are cleared by SQL and the writer sets them
//     again, twice (passes are sequential, so the second write follows a pass
//     that began after the re-observation). A's record keeps its CID and no
//     A bridgedStats commit appears between its first write and step 3's
//     delete.
//     The follower is a local user of the peer on lemmy019, lemmy10 and mbin,
//     and a piefed2 user on piefed (chunk 01's remote follower). PyLova counts
//     neither: its API join adds the membership without touching
//     subscriptions_count (pylova app/shared/community.py:31-52,
//     app/shared/tasks/follows.py:39-100), the daily maintenance task alone
//     recounts it (app/shared/tasks/maintenance.py:289-304), and the lane has
//     no second instance for a remote follower. On pylova the below-threshold
//     change is one new post in A instead (post_count, pylova
//     app/shared/post.py:213), which the rule leaves unwritten for 7 days.
//  3. A's Group adds #nobridge to its description: the record is deleted with
//     the scrub and A's written_* are cleared.
//     Withdrawing #nobridge is not exercised: it never re-commits the profile
//     (branch wip/nobridge-restore-profile, backlog 2026-12-14-nobridge-withdrawal-never-recommits-profile).
//     Mbin runs this step too: its EditCommunity sets the magazine
//     description, which Mbin federates as the Group's summary and
//     source.content (mbin src/Factory/ActivityPub/GroupFactory.php:26-66),
//     the fields the bridge's #nobridge reading scans
//     (internal/materialize/actors.go hasNobridgeMarker), in an
//     Announce{Update{Group}} the bridge refreshes from
//     (TestCommunityUpdate_ProfileUpdateEvent runs on mbin).
//  4. POST /admin/reemit for B: the firehose carries a bridgedStats delete and
//     then a create for B, and the record is in B's repo afterwards.
func TestCommunityStats_WriterLifecycle(t *testing.T) {
	if !peerRunsScenario(t) {
		return
	}
	h := newHarness(t)
	host := h.peer.Host(t)
	db := openTidepoolDB(t)
	owner := h.peer.RegisterUser(t, h.uniqueName(t, "sw_own"))
	nameA := h.uniqueName(t, "sw_a")
	titleA := "stats writer " + nameA
	communityA := owner.CreateCommunity(t, nameA, titleA)
	nameB := h.uniqueName(t, "sw_b")
	communityB := owner.CreateCommunity(t, nameB, "stats writer "+nameB)

	// The cursor is taken before the subscriptions, and so before the follow
	// list's container recreate, so the listener replays every bridgedStats
	// commit of A and B, including one the writer makes from the
	// single-community read before the subscriptions settle.
	cursor := cursorNow()
	for _, community := range []lemmyCommunity{communityA, communityB} {
		h.subscribeCommunity(t, "!"+community.Name+"@"+host)
		if lemmy, ok := h.peer.(lemmyPeer); ok {
			lemmy.AwaitRemoteFollowers(t, community.ID, 1, "after the bridge's follow of "+community.Name)
		}
	}
	didA := bridgedGroupDID(t, db, communityA.APID)
	didB := bridgedGroupDID(t, db, communityB.APID)
	stats := h.newListener(t, cursor, colCommunityBridgedStats)

	// Step 1: the first writes. The single-community read (every 2s in this
	// stack) may have observed A or B before the peer counted the bridge's
	// follow, and the writer may have written that count; a later observation
	// one higher would then sit under the write rule. With the peer's counts
	// settled, the observations are deleted (with their written_*), so every
	// later observation, the read's or the listing's, is of the settled count
	// and the writer writes it, asOf after clearedAt.
	wantA := requirePeerSubscriberCount(t, h.peer, communityA.ID)
	wantB := requirePeerSubscriberCount(t, h.peer, communityB.ID)
	clearedAt := deleteOriginStats(t, db, didA, didB)
	observe := statsObserver(t, h, db, host)
	observedAfter := time.Now()
	observe(observedAfter, communityA, didA)
	observe(observedAfter, communityB, didB)

	recordA := awaitStatsRecordWith(t, h, didA, wantA, asOfAtOrAfter(clearedAt))
	writtenA := stats.await("the bridgedStats write of "+didA+" after its observation was deleted", func(ev *jsEvent) bool {
		return ev.Did == didA && ev.Commit.Collection == colCommunityBridgedStats && ev.Commit.RKey == rkeySelf &&
			(ev.Commit.Operation == opCreate || ev.Commit.Operation == opUpdate) && ev.Commit.CID == recordA.CID
	})
	awaitStatsRecordWith(t, h, didB, wantB, asOfAtOrAfter(clearedAt))

	// Step 2: a change under the write rule makes no new commit.
	growBelowTheWriteRule(t, h, owner, communityA, host)
	reobservedAfter := time.Now()
	observe(reobservedAfter, communityA, didA)
	reobserved := requireOriginCounts(t, db, didA)
	require.Equal(t, requirePeerSubscriberCount(t, h.peer, communityA.ID), reobserved.Subscribers,
		"subscribers of the re-observation of %s, against the peer's own count", communityA.APID)
	if h.peer.Name() == pylovaLane.name {
		posts := requirePylovaPostCount(t, h, communityA.ID)
		require.NotNil(t, reobserved.Posts, "the re-observation of %s has no posts", communityA.APID)
		require.Equal(t, posts, *reobserved.Posts, "posts of the re-observation of %s, against PyLova's own count", communityA.APID)
	}
	for round := 1; round <= 2; round++ {
		clearWrittenStats(t, db, didB)
		awaitStatsWrittenAt(t, db, didB, fmt.Sprintf("probe round %d", round))
	}
	afterRule, found := h.bridgeGetRecord(t, didA, colCommunityBridgedStats, rkeySelf)
	require.True(t, found, "the bridgedStats record of %s is gone after a change under the write rule", didA)
	require.Equal(t, recordA.CID, afterRule.CID,
		"the bridgedStats record of %s was rewritten for a change under the write rule", didA)

	// Step 3: #nobridge deletes the record and clears written_*.
	owner.EditCommunity(t, communityA.ID, titleA, "stats writer, opted out #nobridge")
	stats.await("the bridgedStats delete of "+didA+" after #nobridge", func(ev *jsEvent) bool {
		if ev.Did != didA || ev.Commit.Collection != colCommunityBridgedStats {
			return false
		}
		if ev.Commit.Operation == opDelete {
			return true
		}
		if ev.TimeUs > writtenA.TimeUs {
			t.Errorf("bridgedStats commit of %s after its first write and before the #nobridge delete "+
				"(the change under the write rule must not be written): %s", didA, ev)
		}
		return false
	})
	h.awaitRecordGone(t, didA, colCommunityBridgedStats, rkeySelf, "#nobridge on "+communityA.APID)
	h.awaitRecordGone(t, didA, colCommunityProfile, rkeySelf, "#nobridge on "+communityA.APID)

	var writtenAt sql.NullTime
	require.NoError(t, db.QueryRow(
		`SELECT written_at FROM community_origin_stats WHERE community_did = $1`, didA).Scan(&writtenAt),
		"read written_at of %s", didA)
	require.False(t, writtenAt.Valid, "written_at of %s after #nobridge deleted its record", didA)

	// Step 4: reemit re-creates B's record.
	reemitted := h.newListener(t, cursorNow(), colCommunityBridgedStats)
	var reemit struct {
		Failed int              `json:"failed"`
		Result []map[string]any `json:"result"`
	}
	require.NoError(t, h.adminDo(http.MethodPost, "/admin/reemit", map[string]any{"did": didB}, &reemit), "reemit %s", didB)
	require.Zero(t, reemit.Failed, "reemit of %s failed: %v", didB, reemit.Result)
	deletedB := reemitted.await("the bridgedStats delete of "+didB+" by reemit", func(ev *jsEvent) bool {
		return ev.Did == didB && ev.Commit.Collection == colCommunityBridgedStats &&
			ev.Commit.Operation == opDelete && ev.Commit.RKey == rkeySelf
	})
	reemitted.await("the bridgedStats create of "+didB+" by reemit", func(ev *jsEvent) bool {
		return ev.Did == didB && ev.Commit.Collection == colCommunityBridgedStats &&
			ev.Commit.Operation == opCreate && ev.Commit.RKey == rkeySelf && ev.TimeUs >= deletedB.TimeUs
	})
	reemittedB, found := h.bridgeGetRecord(t, didB, colCommunityBridgedStats, rkeySelf)
	require.True(t, found, "no bridgedStats record of %s after reemit", didB)
	require.Equal(t, requirePeerSubscriberCount(t, h.peer, communityB.ID), requireStatsCount(t, reemittedB, "subscribers"),
		"subscribers in the reemitted bridgedStats record of %s, against the peer's own count", didB)
}

// statsObserver returns the lane's way of taking an observation of a
// community: on a lane whose bridge reads the peer's listing it installs a
// follow list with an `instances` entry for host now (recreating the bridge's
// container) and each call sweeps until the community has an observation
// taken after after; on piefed and pylova each call reads the listing with
// the direct lister and upserts the counts through the production store.
func statsObserver(t *testing.T, h *harness, db *sql.DB, host string) func(after time.Time, community lemmyCommunity, did string) {
	t.Helper()
	if !bridgeListsLaneScheme(t, h) {
		return func(_ time.Time, community lemmyCommunity, _ string) {
			t.Helper()
			observeThroughDirectListing(t, h, db, host, community.APID)
		}
	}
	sweeps := installInstanceFollowList(t, h, host)
	return func(after time.Time, _ lemmyCommunity, did string) {
		t.Helper()
		awaitSweptObservation(sweeps, db, did, after)
	}
}

// growBelowTheWriteRule moves the peer's counts of community by one: a new
// follower (a local user, or a piefed2 user on piefed), or on pylova, where
// no follower moves the count within a scenario, a new post. It returns once
// the peer's own count shows the change.
func growBelowTheWriteRule(t *testing.T, h *harness, owner peer, community lemmyCommunity, host string) {
	t.Helper()
	switch h.peer.Name() {
	case pylovaLane.name:
		before := requirePylovaPostCount(t, h, community.ID)
		owner.CreatePost(t, community.ID, "stats writer post "+h.suffix, "one post under the write rule")
		h.awaitLemmyValue(t, "community "+community.APID+" post_count with the new post",
			strconv.FormatInt(before+1, 10), func() (string, error) {
				return pylovaPostCount(h.peer.(*piefedClient), community.ID)
			})
		return
	case piefedLane.name:
		baseline := requirePeerSubscriberCount(t, h.peer, community.ID)
		follower := h.piefed2Admin(t).RegisterPiefedUser(t, h.uniqueName(t, "sw_fol"))
		remote := follower.resolveCommunityByName(t, community.Name+"@"+host)
		require.Equal(t, community.APID, remote.ActorID, "piefed2 resolved another community for %s@%s", community.Name, host)
		follower.followHostedCommunity(t, remote)
		h.piefed(t).AwaitRemoteFollowers(t, community.ID, 2, "after the piefed2 user's follow")
		awaitPeerSubscriberCount(t, h, community, baseline+1)
		return
	}
	baseline := requirePeerSubscriberCount(t, h.peer, community.ID)
	switch follower := h.peer.RegisterUser(t, h.uniqueName(t, "sw_fol")).(type) {
	case *lemmyClient:
		follower.followCommunity(t, community.ID)
	case *lemmy10Client:
		require.NoError(t, follower.do(http.MethodPost, "/api/v4/community/follow",
			map[string]any{"community_id": community.ID, "follow": true}, nil), "follow community %d on Lemmy 1.0", community.ID)
	case *mbinClient:
		// mbin config/mbin_routes/magazine_api.yaml api_magazine_subscribe;
		// a local magazine's subscriptionsCount is its subscriptions
		// (mbin src/Entity/Magazine.php:338-368).
		require.NoError(t, follower.do(http.MethodPut, "/api/magazine/"+strconv.Itoa(community.ID)+"/subscribe", nil, nil),
			"subscribe to magazine %d on Mbin", community.ID)
	default:
		t.Fatalf("no local follow driver for peer %s", h.peer.Name())
	}
	awaitPeerSubscriberCount(t, h, community, baseline+1)
}

// awaitPeerSubscriberCount polls the peer's own subscriber count of
// community until it reads want.
func awaitPeerSubscriberCount(t *testing.T, h *harness, community lemmyCommunity, want int64) {
	t.Helper()
	h.awaitLemmyValue(t, "community "+community.APID+" subscriber count with the new follower",
		strconv.FormatInt(want, 10), func() (string, error) {
			return peerStoredSubscriberCount(h.peer, community.ID)
		})
}

// pylovaPostCount reads PyLova's own post_count of its community communityID
// (GET /api/alpha/community).
func pylovaPostCount(client *piefedClient, communityID int) (string, error) {
	var out struct {
		CommunityView struct {
			Counts struct {
				PostCount *int64 `json:"post_count"`
			} `json:"counts"`
		} `json:"community_view"`
	}
	if err := client.do(http.MethodGet, fmt.Sprintf("/community?id=%d", communityID), nil, &out); err != nil {
		return "", err
	}
	if out.CommunityView.Counts.PostCount == nil {
		return "", fmt.Errorf("community %d view carries no post_count", communityID)
	}
	return strconv.FormatInt(*out.CommunityView.Counts.PostCount, 10), nil
}

// requirePylovaPostCount is pylovaPostCount on the lane's peer, parsed.
func requirePylovaPostCount(t *testing.T, h *harness, communityID int) int64 {
	t.Helper()
	text, err := pylovaPostCount(h.peer.(*piefedClient), communityID)
	require.NoError(t, err, "read the post count of community %d on PyLova", communityID)
	count, err := strconv.ParseInt(text, 10, 64)
	require.NoError(t, err, "parse the post count of community %d on PyLova", communityID)
	return count
}

// deleteOriginStats deletes the communities' community_origin_stats rows,
// their observations, attempts and written_*, and returns the time just
// before the delete. Each community's next observation is then taken after
// that time, and the writer writes it as one with no written counts.
func deleteOriginStats(t *testing.T, db *sql.DB, dids ...string) time.Time {
	t.Helper()
	before := time.Now()
	_, err := db.ExecContext(t.Context(), `DELETE FROM community_origin_stats WHERE community_did = ANY($1)`, pq.Array(dids))
	require.NoError(t, err, "delete the community_origin_stats rows of %v", dids)
	return before
}

// statsCount reads one integer field of a bridgedStats record; found is
// false when the record leaves it out.
func statsCount(t *testing.T, record bridgeRecord, field string) (count int64, found bool) {
	t.Helper()
	value, found := record.Value[field]
	if !found {
		return 0, false
	}
	number, ok := value.(float64)
	if !ok || number != float64(int64(number)) {
		t.Fatalf("%s of the bridgedStats record %s is %v, want an integer", field, record.URI, value)
	}
	return int64(number), true
}

// requireStatsCount is statsCount for a field the record must carry.
func requireStatsCount(t *testing.T, record bridgeRecord, field string) int64 {
	t.Helper()
	count, found := statsCount(t, record, field)
	if !found {
		t.Fatalf("the bridgedStats record %s has no %s: %v", record.URI, field, record.Value)
	}
	return count
}

// requireOriginCounts reads the community's observation (chunk 01's reading
// of the peer's listing), which must exist.
func requireOriginCounts(t *testing.T, db *sql.DB, did string) store.OriginCounts {
	t.Helper()
	var counts store.OriginCounts
	var posts, comments, active sql.NullInt64
	err := db.QueryRowContext(t.Context(),
		`SELECT subscribers, posts, comments, active_users_month FROM community_origin_stats WHERE community_did = $1`, did).
		Scan(&counts.Subscribers, &posts, &comments, &active)
	require.NoError(t, err, "read the observation of %s", did)
	for _, column := range []struct {
		value sql.NullInt64
		into  **int64
	}{{posts, &counts.Posts}, {comments, &counts.Comments}, {active, &counts.ActiveUsersMonth}} {
		if column.value.Valid {
			value := column.value.Int64
			*column.into = &value
		}
	}
	return counts
}

// clearWrittenStats sets the community's written_* to NULL, as an operator's
// repair does, so the writer's next pass writes it.
func clearWrittenStats(t *testing.T, db *sql.DB, did string) {
	t.Helper()
	result, err := db.ExecContext(t.Context(), `UPDATE community_origin_stats
		SET written_subscribers = NULL, written_posts = NULL, written_comments = NULL,
			written_active_users_month = NULL, written_at = NULL
		WHERE community_did = $1`, did)
	require.NoError(t, err, "clear written_* of %s", did)
	rows, err := result.RowsAffected()
	require.NoError(t, err, "rows cleared for %s", did)
	require.Equal(t, int64(1), rows, "rows cleared for %s", did)
}

// awaitStatsWrittenAt polls until the community's written_at is set.
func awaitStatsWrittenAt(t *testing.T, db *sql.DB, did, when string) {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	for {
		var writtenAt sql.NullTime
		err := db.QueryRowContext(t.Context(),
			`SELECT written_at FROM community_origin_stats WHERE community_did = $1`, did).Scan(&writtenAt)
		require.NoError(t, err, "read written_at of %s", did)
		if writtenAt.Valid {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s: the writer never set written_at of %s within %s", when, did, eventTimeout)
		}
		time.Sleep(250 * time.Millisecond)
	}
}
