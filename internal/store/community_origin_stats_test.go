package store

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/testutil"
)

const (
	originStatsFirstGroupID  = "https://lemmy.example/c/first"
	originStatsFirstGroupDID = "did:plc:000000000000000000000011"
	originStatsOtherGroupID  = "https://lemmy.example/c/other"
	originStatsOtherGroupDID = "did:plc:000000000000000000000012"
	originStatsPersonID      = "https://lemmy.example/u/someone"
	originStatsPersonDID     = "did:plc:000000000000000000000013"
	originStatsUnbridgedID   = "https://lemmy.example/c/unbridged"
)

// originStatsRow is one community_origin_stats row read back with plain SQL.
type originStatsRow struct {
	subscribers      int64
	posts            sql.NullInt64
	comments         sql.NullInt64
	activeUsersMonth sql.NullInt64
	observedAt       time.Time
}

func readOriginStatsRows(t *testing.T, database *sql.DB) map[string]originStatsRow {
	t.Helper()
	rows, err := database.QueryContext(context.Background(), `
		SELECT community_did, subscribers, posts, comments, active_users_month, observed_at
		FROM community_origin_stats`)
	require.NoError(t, err)
	defer rows.Close()
	got := map[string]originStatsRow{}
	for rows.Next() {
		var did string
		var row originStatsRow
		require.NoError(t, rows.Scan(&did, &row.subscribers, &row.posts, &row.comments, &row.activeUsersMonth, &row.observedAt))
		got[did] = row
	}
	require.NoError(t, rows.Err())
	return got
}

func seedOriginStatsActor(t *testing.T, actors BridgedActors, apID, did string, actorType ActorType) {
	t.Helper()
	_, err := actors.UpsertActor(context.Background(), BridgedActor{
		APActorID: apID, ActorType: actorType, DID: did,
		ConsentState: ConsentStateOK, SigningKeyEncrypted: []byte("fixture-key"),
	})
	require.NoError(t, err)
}

func int64Pointer(value int64) *int64 { return &value }

func TestCommunityOriginStats_UpsertObservationsStoresBridgedGroupsOnly(t *testing.T) {
	ctx := context.Background()
	database := testDB(t)
	testutil.TruncateIfExists(t, database, "community_origin_stats")
	actors := NewBridgedActors(database)
	seedOriginStatsActor(t, actors, originStatsFirstGroupID, originStatsFirstGroupDID, ActorTypeGroup)
	seedOriginStatsActor(t, actors, originStatsOtherGroupID, originStatsOtherGroupDID, ActorTypeGroup)
	seedOriginStatsActor(t, actors, originStatsPersonID, originStatsPersonDID, ActorTypePerson)
	repo := NewCommunityOriginStats(database)

	firstObserved := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	require.NoError(t, repo.UpsertObservations(ctx, firstObserved, map[string]OriginCounts{
		originStatsFirstGroupID: {Subscribers: 120, Posts: int64Pointer(45), Comments: int64Pointer(300), ActiveUsersMonth: int64Pointer(17)},
		originStatsOtherGroupID: {Subscribers: 8},
		originStatsPersonID:     {Subscribers: 99, Posts: int64Pointer(1)},
		originStatsUnbridgedID:  {Subscribers: 77},
	}))

	got := readOriginStatsRows(t, database)
	require.Len(t, got, 2, "only the two bridged Groups get an observation row")
	first, ok := got[originStatsFirstGroupDID]
	require.True(t, ok, "first Group has a row")
	assert.Equal(t, int64(120), first.subscribers)
	assert.Equal(t, sql.NullInt64{Int64: 45, Valid: true}, first.posts)
	assert.Equal(t, sql.NullInt64{Int64: 300, Valid: true}, first.comments)
	assert.Equal(t, sql.NullInt64{Int64: 17, Valid: true}, first.activeUsersMonth)
	assert.True(t, first.observedAt.Equal(firstObserved), "observed_at %v, want %v", first.observedAt, firstObserved)
	other, ok := got[originStatsOtherGroupDID]
	require.True(t, ok, "other Group has a row")
	assert.Equal(t, int64(8), other.subscribers)
	assert.False(t, other.posts.Valid, "absent posts is NULL")
	assert.False(t, other.comments.Valid, "absent comments is NULL")
	assert.False(t, other.activeUsersMonth.Valid, "absent active users is NULL")
	assert.True(t, other.observedAt.Equal(firstObserved), "observed_at %v, want %v", other.observedAt, firstObserved)

	secondObserved := time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC)
	require.NoError(t, repo.UpsertObservations(ctx, secondObserved, map[string]OriginCounts{
		originStatsFirstGroupID: {Subscribers: 125, Comments: int64Pointer(310), ActiveUsersMonth: int64Pointer(18)},
	}))

	got = readOriginStatsRows(t, database)
	require.Len(t, got, 2)
	first = got[originStatsFirstGroupDID]
	assert.Equal(t, int64(125), first.subscribers)
	assert.False(t, first.posts.Valid, "a count that disappears becomes NULL")
	assert.Equal(t, sql.NullInt64{Int64: 310, Valid: true}, first.comments)
	assert.Equal(t, sql.NullInt64{Int64: 18, Valid: true}, first.activeUsersMonth)
	assert.True(t, first.observedAt.Equal(secondObserved), "observed_at %v, want %v", first.observedAt, secondObserved)
	other = got[originStatsOtherGroupDID]
	assert.Equal(t, int64(8), other.subscribers, "a Group missing from the batch keeps its row")
	assert.True(t, other.observedAt.Equal(firstObserved), "observed_at %v, want %v", other.observedAt, firstObserved)
}

// dueStatsRow is one community seeded for SelectDue: an observation, an
// optional last write (writtenAgo before now; nil written means never
// written), and its eligibility.
type dueStatsRow struct {
	name           string
	observed       OriginCounts
	written        *OriginCounts
	writtenAgo     time.Duration
	consent        ConsentState
	profileDeleted bool
	// wantDefault is the outcome under the default rule, wantMinDelta6
	// under the same rule with MinDelta 6.
	wantDefault   bool
	wantMinDelta6 bool
}

var (
	originStatsDueNow        = time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	originStatsDueObservedAt = time.Date(2026, 12, 14, 11, 0, 0, 0, time.UTC)
	originStatsDefaultRule   = OriginStatsWriteRule{MinDelta: 5, MinPercent: 2, MinAge: 24 * time.Hour, MaxAge: 168 * time.Hour}
)

func dueStatsGroupID(name string) string { return "https://lemmy.example/c/" + name }

func dueStatsDID(index int) string { return fmt.Sprintf("did:plc:due%021d", index) }

// seedDueStatsRow makes row an eligible bridged Group (unless its consent or
// profile say otherwise) with an observation and, when written is set, the
// written_* columns of migration 118.
func seedDueStatsRow(t *testing.T, database *sql.DB, actors BridgedActors, stats CommunityOriginStats, did string, row dueStatsRow) {
	t.Helper()
	ctx := context.Background()
	groupID := dueStatsGroupID(row.name)
	seedOriginStatsActor(t, actors, groupID, did, ActorTypeGroup)
	if row.consent != "" && row.consent != ConsentStateOK {
		_, err := database.ExecContext(ctx, `UPDATE bridged_actors SET consent_state = $2 WHERE did = $1`, did, string(row.consent))
		require.NoError(t, err)
	}
	var deletedAt sql.NullTime
	if row.profileDeleted {
		deletedAt = sql.NullTime{Time: originStatsDueNow.Add(-time.Hour), Valid: true}
	}
	_, err := database.ExecContext(ctx, `
		INSERT INTO ap_objects (ap_id, ap_type, origin_instance, did, collection, rkey, at_uri, cid, deleted_at)
		VALUES ($1, 'Group', 'lemmy.example', $2, 'social.coves.community.profile', 'self', $3, $4, $5)`,
		groupID, did, "at://"+did+"/social.coves.community.profile/self", testCID, deletedAt)
	require.NoError(t, err)
	require.NoError(t, stats.UpsertObservations(ctx, originStatsDueObservedAt, map[string]OriginCounts{groupID: row.observed}))
	if row.written == nil {
		return
	}
	_, err = database.ExecContext(ctx, `
		UPDATE community_origin_stats SET
			written_subscribers = $2, written_posts = $3, written_comments = $4,
			written_active_users_month = $5, written_at = $6
		WHERE community_did = $1`,
		did, row.written.Subscribers, nullInt64(row.written.Posts), nullInt64(row.written.Comments),
		nullInt64(row.written.ActiveUsersMonth), originStatsDueNow.Add(-row.writtenAgo))
	require.NoError(t, err, "seed written_* (columns of migration 118)")
}

func dueDIDs(due []DueOriginStats) []string {
	dids := make([]string, 0, len(due))
	for _, row := range due {
		dids = append(dids, row.CommunityDID)
	}
	return dids
}

func TestCommunityOriginStats_SelectDueAppliesTheWriteRule(t *testing.T) {
	ctx := context.Background()
	database := testDB(t)
	testutil.TruncateIfExists(t, database, "community_origin_stats")
	actors := NewBridgedActors(database)
	stats := NewCommunityOriginStats(database)

	counts := func(subscribers int64) *OriginCounts { return &OriginCounts{Subscribers: subscribers} }
	const day = 24 * time.Hour
	rows := []dueStatsRow{
		{name: "a-never-written", observed: OriginCounts{Subscribers: 10},
			wantDefault: true, wantMinDelta6: true},
		{name: "b-delta-4", observed: OriginCounts{Subscribers: 104}, written: counts(100), writtenAgo: day},
		{name: "b-delta-5", observed: OriginCounts{Subscribers: 105}, written: counts(100), writtenAgo: day,
			wantDefault: true},
		{name: "c-250-to-245", observed: OriginCounts{Subscribers: 245}, written: counts(250), writtenAgo: day,
			wantDefault: true},
		{name: "c-251-to-246", observed: OriginCounts{Subscribers: 246}, written: counts(251), writtenAgo: day},
		{name: "c-251-to-245", observed: OriginCounts{Subscribers: 245}, written: counts(251), writtenAgo: day,
			wantDefault: true, wantMinDelta6: true},
		{name: "d-delta-5-too-recent", observed: OriginCounts{Subscribers: 105}, written: counts(100), writtenAgo: day - time.Minute},
		{name: "e-posts-7d", observed: OriginCounts{Subscribers: 100, Posts: int64Pointer(11)},
			written: &OriginCounts{Subscribers: 100, Posts: int64Pointer(10)}, writtenAgo: 7 * day,
			wantDefault: true, wantMinDelta6: true},
		{name: "e-posts-6d23h", observed: OriginCounts{Subscribers: 100, Posts: int64Pointer(11)},
			written: &OriginCounts{Subscribers: 100, Posts: int64Pointer(10)}, writtenAgo: 7*day - time.Hour},
		{name: "f-posts-null-to-value", observed: OriginCounts{Subscribers: 100, Posts: int64Pointer(3)},
			written: counts(100), writtenAgo: 7 * day,
			wantDefault: true, wantMinDelta6: true},
		{name: "f-comments-value-to-null", observed: OriginCounts{Subscribers: 100},
			written: &OriginCounts{Subscribers: 100, Comments: int64Pointer(4)}, writtenAgo: 7 * day,
			wantDefault: true, wantMinDelta6: true},
		{name: "f-subscribers-delta-1-7d", observed: OriginCounts{Subscribers: 101}, written: counts(100), writtenAgo: 7 * day,
			wantDefault: true, wantMinDelta6: true},
		{name: "f-active-users-month-7d", observed: OriginCounts{Subscribers: 100, ActiveUsersMonth: int64Pointer(4)},
			written: &OriginCounts{Subscribers: 100, ActiveUsersMonth: int64Pointer(3)}, writtenAgo: 7 * day,
			wantDefault: true, wantMinDelta6: true},
		{name: "g-unchanged-30d", observed: OriginCounts{Subscribers: 100, Posts: int64Pointer(10), Comments: int64Pointer(20), ActiveUsersMonth: int64Pointer(3)},
			written: &OriginCounts{Subscribers: 100, Posts: int64Pointer(10), Comments: int64Pointer(20), ActiveUsersMonth: int64Pointer(3)}, writtenAgo: 30 * day},
		{name: "h-one-to-hundred-million", observed: OriginCounts{Subscribers: 100_000_000}, written: counts(1), writtenAgo: day,
			wantDefault: true, wantMinDelta6: true},
		{name: "i-nobridge", observed: OriginCounts{Subscribers: 10}, consent: ConsentStateNoBridge},
		{name: "i-profile-deleted", observed: OriginCounts{Subscribers: 10}, profileDeleted: true},
	}
	wantDue := map[string]DueOriginStats{}
	var wantDefault, wantMinDelta6 []string
	for index, row := range rows {
		did := dueStatsDID(index)
		seedDueStatsRow(t, database, actors, stats, did, row)
		wantDue[did] = DueOriginStats{CommunityDID: did, Counts: row.observed, ObservedAt: originStatsDueObservedAt}
		if row.wantDefault {
			wantDefault = append(wantDefault, did)
		}
		if row.wantMinDelta6 {
			wantMinDelta6 = append(wantMinDelta6, did)
		}
	}
	names := map[string]string{}
	for index, row := range rows {
		names[dueStatsDID(index)] = row.name
	}
	namesOf := func(dids []string) []string {
		out := make([]string, 0, len(dids))
		for _, did := range dids {
			out = append(out, names[did])
		}
		return out
	}

	due, err := stats.SelectDue(ctx, originStatsDefaultRule, originStatsDueNow, 1000)
	require.NoError(t, err)
	assert.ElementsMatch(t, namesOf(wantDefault), namesOf(dueDIDs(due)), "communities due under the default rule")
	for _, row := range due {
		want := wantDue[row.CommunityDID]
		assert.Equal(t, want.Counts, row.Counts, "%s carries its observed counts", names[row.CommunityDID])
		assert.True(t, row.ObservedAt.Equal(originStatsDueObservedAt), "%s observed_at %v, want %v",
			names[row.CommunityDID], row.ObservedAt, originStatsDueObservedAt)
	}

	// k: the rule's thresholds come from the caller, not the defaults.
	minDelta6 := originStatsDefaultRule
	minDelta6.MinDelta = 6
	due, err = stats.SelectDue(ctx, minDelta6, originStatsDueNow, 1000)
	require.NoError(t, err)
	assert.ElementsMatch(t, namesOf(wantMinDelta6), namesOf(dueDIDs(due)), "communities due with MinDelta 6")

	// j: a batch smaller than the due set takes never-written rows first,
	// then the oldest writes.
	testutil.Truncate(t, database, "community_origin_stats", "ap_objects", "bridged_actors")
	batchRows := []dueStatsRow{
		{name: "j-written-2d", observed: OriginCounts{Subscribers: 120}, written: counts(100), writtenAgo: 2 * day},
		{name: "j-never-first", observed: OriginCounts{Subscribers: 10}},
		{name: "j-written-5d", observed: OriginCounts{Subscribers: 120}, written: counts(100), writtenAgo: 5 * day},
		{name: "j-written-3d", observed: OriginCounts{Subscribers: 120}, written: counts(100), writtenAgo: 3 * day},
		{name: "j-never-second", observed: OriginCounts{Subscribers: 10}},
		{name: "j-written-4d", observed: OriginCounts{Subscribers: 120}, written: counts(100), writtenAgo: 4 * day},
	}
	for index, row := range batchRows {
		did := dueStatsDID(100 + index)
		names[did] = row.name
		seedDueStatsRow(t, database, actors, stats, did, row)
	}
	due, err = stats.SelectDue(ctx, originStatsDefaultRule, originStatsDueNow, 3)
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"j-never-first", "j-never-second", "j-written-5d"}, namesOf(dueDIDs(due)),
		"a batch of 3 takes the never-written rows, then the oldest write")
}

// readEligibleRow is one bridged Group seeded for SelectReadEligible.
type readEligibleRow struct {
	actorID string
	consent ConsentState
	// observedAgo, when set, gives the Group an observation that long
	// before originStatsReadNow.
	observedAgo    time.Duration
	profileDeleted bool
	// followed gives the Group an accepted communities row; unset leaves it
	// with none, as for a community the bridge does not follow.
	followed bool
}

var originStatsReadNow = time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)

// seedReadEligibleRow makes row a bridged Group under did with a profile
// mapping and, as row says, a consent other than ok, a soft-deleted profile,
// an observation and a follow.
func seedReadEligibleRow(t *testing.T, database *sql.DB, actors BridgedActors, stats CommunityOriginStats, did string, row readEligibleRow) {
	t.Helper()
	ctx := context.Background()
	seedOriginStatsActor(t, actors, row.actorID, did, ActorTypeGroup)
	if row.consent != "" && row.consent != ConsentStateOK {
		_, err := database.ExecContext(ctx, `UPDATE bridged_actors SET consent_state = $2 WHERE did = $1`, did, string(row.consent))
		require.NoError(t, err)
	}
	var deletedAt sql.NullTime
	if row.profileDeleted {
		deletedAt = sql.NullTime{Time: originStatsReadNow.Add(-time.Hour), Valid: true}
	}
	_, err := database.ExecContext(ctx, `
		INSERT INTO ap_objects (ap_id, ap_type, origin_instance, did, collection, rkey, at_uri, cid, deleted_at)
		VALUES ($1, 'Group', 'lemmy.test', $2, 'social.coves.community.profile', 'self', $3, $4, $5)`,
		row.actorID, did, "at://"+did+"/social.coves.community.profile/self", testCID, deletedAt)
	require.NoError(t, err)
	if row.observedAgo > 0 {
		require.NoError(t, stats.UpsertObservations(ctx, originStatsReadNow.Add(-row.observedAgo),
			map[string]OriginCounts{row.actorID: {Subscribers: 10}}))
	}
	if row.followed {
		_, err := NewCommunities(database).UpsertCommunity(ctx, Community{
			APGroupID: row.actorID, DID: did, PreferredUsername: "followed", Instance: "lemmy.test",
			FollowState: FollowStateAccepted,
		})
		require.NoError(t, err)
	}
}

// The eligibility query returns every bridged Group with consent ok, a live
// profile and no observation in the last 24 hours, whether or not the bridge
// follows it, with the actor id, host and name its read needs.
func TestCommunityOriginStats_SelectReadEligible(t *testing.T) {
	ctx := context.Background()
	database := testDB(t)
	testutil.Truncate(t, database, "community_origin_stats", "communities", "ap_objects", "bridged_actors")
	actors := NewBridgedActors(database)
	stats := NewCommunityOriginStats(database)

	const (
		didA = "did:plc:read00000000000000000000a"
		didB = "did:plc:read00000000000000000000b"
		didC = "did:plc:read00000000000000000000c"
		didD = "did:plc:read00000000000000000000d"
		didE = "did:plc:read00000000000000000000e"
		didF = "did:plc:read00000000000000000000f"
	)
	rows := map[string]readEligibleRow{
		didA: {actorID: "https://lemmy.test/c/tech", followed: true},
		didB: {actorID: "https://lemmy.test/c/stale", observedAgo: 25 * time.Hour, followed: true},
		didC: {actorID: "https://lemmy.test/c/fresh", observedAgo: time.Hour, followed: true},
		didD: {actorID: "https://lemmy.test/c/nobridge", consent: ConsentStateNoBridge, followed: true},
		didE: {actorID: "https://lemmy.test/c/deleted", profileDeleted: true, followed: true},
		didF: {actorID: "https://mbin.test/m/books"},
	}
	for did, row := range rows {
		seedReadEligibleRow(t, database, actors, stats, did, row)
	}

	eligible, err := stats.SelectReadEligible(ctx, originStatsReadNow)

	require.NoError(t, err)
	assert.ElementsMatch(t, []StatsReadCommunity{
		{CommunityDID: didA, ActorID: "https://lemmy.test/c/tech", Host: "lemmy.test", Name: "tech"},
		{CommunityDID: didB, ActorID: "https://lemmy.test/c/stale", Host: "lemmy.test", Name: "stale"},
		{CommunityDID: didF, ActorID: "https://mbin.test/m/books", Host: "mbin.test", Name: "books"},
	}, eligible, "(a) no observation, (b) observation 25h old and (f) unfollowed are eligible")
}

// readAttemptRow is one community_origin_stats row with its attempt column,
// read back with plain SQL; a row holding only an attempt has NULL counts.
type readAttemptRow struct {
	subscribers   sql.NullInt64
	posts         sql.NullInt64
	observedAt    sql.NullTime
	readAttempted sql.NullTime
}

func readAttemptRowOf(t *testing.T, database *sql.DB, did string) readAttemptRow {
	t.Helper()
	var row readAttemptRow
	require.NoError(t, database.QueryRowContext(context.Background(), `
		SELECT subscribers, posts, observed_at, read_attempted_at
		FROM community_origin_stats WHERE community_did = $1`, did).
		Scan(&row.subscribers, &row.posts, &row.observedAt, &row.readAttempted), "the row of %s", did)
	return row
}

// A failed read stores only its attempt: the stats writer does not see a row
// with no observation, and the other due communities are still selected.
func TestCommunityOriginStats_AttemptOnlyRowIsNotDue(t *testing.T) {
	ctx := context.Background()
	database := testDB(t)
	testutil.Truncate(t, database, "community_origin_stats", "communities", "ap_objects", "bridged_actors")
	actors := NewBridgedActors(database)
	stats := NewCommunityOriginStats(database)
	const attemptOnlyDID = "did:plc:read0000000000000000attempt"
	attempted := originStatsReadNow.Add(-time.Hour)
	seedReadEligibleRow(t, database, actors, stats, attemptOnlyDID, readEligibleRow{actorID: "https://lemmy.test/c/unreadable"})
	seedDueStatsRow(t, database, actors, stats, dueStatsDID(1), dueStatsRow{name: "never-written", observed: OriginCounts{Subscribers: 10}})

	require.NoError(t, stats.RecordReadAttempt(ctx, attemptOnlyDID, attempted))

	row := readAttemptRowOf(t, database, attemptOnlyDID)
	assert.True(t, row.readAttempted.Valid && row.readAttempted.Time.Equal(attempted),
		"read_attempted_at %v, want %v", row.readAttempted, attempted)
	assert.False(t, row.subscribers.Valid, "an attempt stores no subscribers")
	assert.False(t, row.observedAt.Valid, "an attempt stores no observed_at")
	due, err := stats.SelectDue(ctx, originStatsDefaultRule, originStatsReadNow, 1000)
	require.NoError(t, err)
	assert.Equal(t, []string{dueStatsDID(1)}, dueDIDs(due), "only the observed community is due")
}

// An attempt on an observed community keeps its observation; the next
// successful read clears the attempt.
func TestCommunityOriginStats_AttemptKeepsTheObservationAndAReadClearsIt(t *testing.T) {
	ctx := context.Background()
	database := testDB(t)
	testutil.Truncate(t, database, "community_origin_stats", "communities", "ap_objects", "bridged_actors")
	actors := NewBridgedActors(database)
	stats := NewCommunityOriginStats(database)
	const (
		did     = "did:plc:read00000000000000observed"
		actorID = "https://lemmy.test/c/observed"
	)
	observed := originStatsReadNow.Add(-25 * time.Hour)
	seedReadEligibleRow(t, database, actors, stats, did, readEligibleRow{actorID: actorID})
	require.NoError(t, stats.UpsertObservations(ctx, observed, map[string]OriginCounts{
		actorID: {Subscribers: 40, Posts: int64Pointer(7)},
	}))

	require.NoError(t, stats.RecordReadAttempt(ctx, did, originStatsReadNow))

	row := readAttemptRowOf(t, database, did)
	assert.Equal(t, sql.NullInt64{Int64: 40, Valid: true}, row.subscribers, "the attempt keeps the observed subscribers")
	assert.Equal(t, sql.NullInt64{Int64: 7, Valid: true}, row.posts, "the attempt keeps the observed posts")
	assert.True(t, row.observedAt.Valid && row.observedAt.Time.Equal(observed), "observed_at %v, want %v", row.observedAt, observed)
	assert.True(t, row.readAttempted.Valid && row.readAttempted.Time.Equal(originStatsReadNow),
		"read_attempted_at %v, want %v", row.readAttempted, originStatsReadNow)

	read := originStatsReadNow.Add(time.Hour)
	require.NoError(t, stats.UpsertObservations(ctx, read, map[string]OriginCounts{actorID: {Subscribers: 41}}))

	row = readAttemptRowOf(t, database, did)
	assert.False(t, row.readAttempted.Valid, "a successful read clears read_attempted_at, got %v", row.readAttempted)
	assert.Equal(t, sql.NullInt64{Int64: 41, Valid: true}, row.subscribers)
	assert.True(t, row.observedAt.Valid && row.observedAt.Time.Equal(read), "observed_at %v, want %v", row.observedAt, read)
}

// ReadOwed rechecks one community just before its read: it is owed while
// its observation and its read attempt are each absent or at least 24 hours
// old, and not owed once either is newer.
func TestCommunityOriginStats_ReadOwed(t *testing.T) {
	ctx := context.Background()
	database := testDB(t)
	testutil.Truncate(t, database, "community_origin_stats", "communities", "ap_objects", "bridged_actors")
	actors := NewBridgedActors(database)
	stats := NewCommunityOriginStats(database)
	for _, tc := range []struct {
		name        string
		observedAgo time.Duration
		attemptAgo  time.Duration
		want        bool
	}{
		{name: "no row", want: true},
		{name: "observed 25h ago", observedAgo: 25 * time.Hour, want: true},
		{name: "observed 1h ago", observedAgo: time.Hour, want: false},
		{name: "attempted 25h ago", attemptAgo: 25 * time.Hour, want: true},
		{name: "attempted 1h ago", attemptAgo: time.Hour, want: false},
		{name: "observed 25h ago, attempted 1h ago", observedAgo: 25 * time.Hour, attemptAgo: time.Hour, want: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			did := "did:plc:readowed" + strings.NewReplacer(" ", "", ",", "").Replace(tc.name)
			seedReadEligibleRow(t, database, actors, stats, did, readEligibleRow{
				actorID: "https://lemmy.test/c/" + strings.NewReplacer(" ", "-", ",", "").Replace(tc.name), observedAgo: tc.observedAgo,
			})
			if tc.attemptAgo > 0 {
				require.NoError(t, stats.RecordReadAttempt(ctx, did, originStatsReadNow.Add(-tc.attemptAgo)))
			}

			owed, err := stats.ReadOwed(ctx, did, originStatsReadNow)

			require.NoError(t, err)
			assert.Equal(t, tc.want, owed)
		})
	}
}
