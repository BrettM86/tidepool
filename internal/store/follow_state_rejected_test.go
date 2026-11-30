package store

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/db"
	"tidepool/internal/testutil"
)

// The `rejected` and `gave_up` follow states (chunk 30, migration 079): a
// community that answered our Follow with Reject{Follow}, and a pending one
// whose final retried Follow went unanswered.

// seedFollowStateRow inserts a community in state with the given attempt
// count and a follow_requested_at an hour old, by raw SQL so the row's state
// is exactly what the test names.
func seedFollowStateRow(t *testing.T, ctx context.Context, database execer, slug, did, state string, attempts int) string {
	t.Helper()
	iri := "https://lemmy.test/c/" + slug
	_, err := database.ExecContext(ctx, `
		INSERT INTO communities (ap_group_id, did, preferred_username, instance, follow_state,
		                         follow_attempts, follow_requested_at)
		VALUES ($1, $2, $3, 'lemmy.test', $4, $5, NOW() - INTERVAL '1 hour')`,
		iri, did, slug, state, attempts)
	require.NoError(t, err, "insert a %s community", state)
	return iri
}

// seedPre074Communities rolls the schema back to 073, the last version without
// follow_activity_id, runs seed to insert rows as they stood then, and migrates
// up again, so migration 074 (and every later one) treats the rows as it does
// in a real upgrade. The tables a Down could refuse on, or rewrite, are
// truncated first; the schema is migrated up again on failure too.
func seedPre074Communities(t *testing.T, ctx context.Context, database *sql.DB, seed func()) {
	t.Helper()
	testutil.Truncate(t, database, "communities", "community_removal_suppressions", "outbound_votes")
	t.Cleanup(func() {
		assert.NoError(t, db.MigrateUp(ctx, database))
	})
	require.NoError(t, db.MigrateDownTo(ctx, database, 73), "roll back to before migration 074")
	seed()
	require.NoError(t, db.MigrateUp(ctx, database), "migrate up through 074")
}

// TestFollowStateCheckAcceptsRejectedAndGaveUp: both follow-state columns
// accept the two new states and still refuse an unknown one.
func TestFollowStateCheckAcceptsRejectedAndGaveUp(t *testing.T) {
	database := testutil.DB(t)
	testutil.Truncate(t, database, "communities", "community_removal_suppressions")
	ctx := context.Background()
	for _, tc := range []struct {
		state   string
		wantErr bool
	}{
		{state: "rejected"},
		{state: "gave_up"},
		{state: "bogus", wantErr: true},
	} {
		t.Run("communities.follow_state "+tc.state, func(t *testing.T) {
			_, err := database.ExecContext(ctx, `
				INSERT INTO communities (ap_group_id, did, preferred_username, instance, follow_state)
				VALUES ($1, $2, $3, 'lemmy.test', $4)`,
				"https://lemmy.test/c/check-"+tc.state, "did:plc:check"+tc.state, "check-"+tc.state, tc.state)
			if tc.wantErr {
				assert.Error(t, err, "an unknown follow state is refused")
			} else {
				assert.NoError(t, err, "migration 079 allows follow_state %q", tc.state)
			}
		})
		t.Run("community_removal_suppressions.follow_state_at_removal "+tc.state, func(t *testing.T) {
			_, err := database.ExecContext(ctx, `
				INSERT INTO community_removal_suppressions (community_did, labeler_did, follow_state_at_removal)
				VALUES ($1, 'did:web:coves.test', $2)`,
				"did:plc:removal"+tc.state, tc.state)
			if tc.wantErr {
				assert.Error(t, err, "an unknown follow state at removal is refused")
			} else {
				assert.NoError(t, err, "migration 079 allows follow_state_at_removal %q", tc.state)
			}
		})
	}
}

// TestSetFollowStateRejectedKeepsTheFollowBookkeeping: a rejected membership
// clears followed_at (we are not followed) but keeps the attempt count and
// the last request time for the post-mortem.
func TestSetFollowStateRejectedKeepsTheFollowBookkeeping(t *testing.T) {
	database := testutil.DB(t)
	testutil.Truncate(t, database, "communities")
	communities := NewCommunities(database)
	ctx := context.Background()
	const groupIRI = "https://lemmy.test/c/rejected-bookkeeping"
	requestedAt := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	_, err := database.ExecContext(ctx, `
		INSERT INTO communities (ap_group_id, did, preferred_username, instance, follow_state,
		                         followed_at, follow_requested_at, follow_attempts)
		VALUES ($1, 'did:plc:rejectedbookkeeping00000', 'rejected-bookkeeping', 'lemmy.test', 'accepted',
		        '2026-01-02T03:04:05Z', $2, 3)`, groupIRI, requestedAt)
	require.NoError(t, err)

	require.NoError(t, communities.SetFollowState(ctx, groupIRI, FollowStateRejected))

	stored, err := communities.GetByAPGroupID(ctx, groupIRI)
	require.NoError(t, err)
	assert.Equal(t, FollowStateRejected, stored.FollowState)
	assert.Nil(t, stored.FollowedAt, "rejected clears followed_at")
	assert.Equal(t, 3, stored.FollowAttempts, "rejected keeps follow_attempts")
	require.NotNil(t, stored.FollowRequestedAt, "rejected keeps follow_requested_at")
	assert.True(t, requestedAt.Equal(*stored.FollowRequestedAt),
		"follow_requested_at is kept: got %v", *stored.FollowRequestedAt)
}

// TestClaimStalePendingFollowsSkipsRejectedAndGaveUp: the retrier claims only
// pending rows; a stale rejected or gave_up row with budget left is not one.
func TestClaimStalePendingFollowsSkipsRejectedAndGaveUp(t *testing.T) {
	database := testutil.DB(t)
	testutil.Truncate(t, database, "communities", "community_removal_suppressions")
	communities := NewCommunities(database)
	ctx := context.Background()
	pending := seedFollowStateRow(t, ctx, database, "claim-pending", "did:plc:claimpending0000000000000", "pending", 1)
	seedFollowStateRow(t, ctx, database, "claim-rejected", "did:plc:claimrejected000000000000", "rejected", 1)
	seedFollowStateRow(t, ctx, database, "claim-gave-up", "did:plc:claimgaveup00000000000000", "gave_up", 1)

	claimed, err := communities.ClaimStalePendingFollows(ctx, time.Now().Add(-time.Minute), 5)
	require.NoError(t, err)

	var claimedIDs []string
	for _, community := range claimed {
		claimedIDs = append(claimedIDs, community.APGroupID)
	}
	assert.Equal(t, []string{pending}, claimedIDs, "only the stale pending row is claimed")
}

// TestGiveUpStalePendingFollowsTouchesOnlyExhaustedStalePending: only a stale
// pending row whose budget is spent moves to gave_up; a pending row with budget
// left, and accepted or rejected rows at or past the budget, stay as they are.
func TestGiveUpStalePendingFollowsTouchesOnlyExhaustedStalePending(t *testing.T) {
	database := testutil.DB(t)
	communities := NewCommunities(database)
	ctx := context.Background()
	// exhaustedPre074 is a pending row from before migration 074, which never
	// recorded the id of the Follow it sent. The sweep must give it up too.
	var exhaustedPre074 string
	seedPre074Communities(t, ctx, database, func() {
		exhaustedPre074 = seedFollowStateRow(t, ctx, database, "giveup-pending-pre071", "did:plc:giveuppendingpre0700000000", "pending", 3)
	})
	exhausted := seedFollowStateRow(t, ctx, database, "giveup-pending", "did:plc:giveuppending00000000000000", "pending", 3)
	withBudget := seedFollowStateRow(t, ctx, database, "giveup-budget", "did:plc:giveupbudget000000000000000", "pending", 2)
	accepted := seedFollowStateRow(t, ctx, database, "giveup-accepted", "did:plc:giveupaccepted0000000000000", "accepted", 3)
	acceptedPast := seedFollowStateRow(t, ctx, database, "giveup-accepted-past", "did:plc:giveupacceptedpast000000000", "accepted", 4)
	rejected := seedFollowStateRow(t, ctx, database, "giveup-rejected", "did:plc:giveuprejected0000000000000", "rejected", 3)
	// exhausted records its final Follow.
	_, err := database.ExecContext(ctx,
		`UPDATE communities SET follow_activity_id = 'https://tidepool.test/activities/follow/final' WHERE ap_group_id = $1`, exhausted)
	require.NoError(t, err)

	gaveUp, err := communities.GiveUpStalePendingFollows(ctx, time.Now().Add(-time.Minute), 3)
	require.NoError(t, err)

	var gaveUpIDs []string
	for _, community := range gaveUp {
		gaveUpIDs = append(gaveUpIDs, community.APGroupID)
	}
	assert.ElementsMatch(t, []string{exhausted, exhaustedPre074}, gaveUpIDs, "only the exhausted stale pending rows are given up")
	for iri, want := range map[string]FollowState{
		exhausted:       FollowStateGaveUp,
		exhaustedPre074: FollowStateGaveUp,
		withBudget:      FollowStatePending,
		accepted:        FollowStateAccepted,
		acceptedPast:    FollowStateAccepted,
		rejected:        FollowStateRejected,
	} {
		stored, err := communities.GetByAPGroupID(ctx, iri)
		require.NoError(t, err)
		assert.Equal(t, want, stored.FollowState, "%s after the give-up sweep", iri)
	}
}

// TestMigration079_DownMapsRejectedAndGaveUpToNone: rolling 079 back restores
// the three-state CHECKs, so a rejected or gave_up row reads none (in both
// columns) with the follow bookkeeping cleared like any other none row, and
// the Up applies again.
func TestMigration079_DownMapsRejectedAndGaveUpToNone(t *testing.T) {
	database := testutil.DB(t)
	testutil.Truncate(t, database, "communities", "community_removal_suppressions")
	ctx := context.Background()
	t.Cleanup(func() {
		assert.NoError(t, db.MigrateUp(ctx, database))
		testutil.Truncate(t, database, "communities", "community_removal_suppressions")
	})
	rejected := seedFollowStateRow(t, ctx, database, "down-rejected", "did:plc:downrejected0000000000000", "rejected", 3)
	gaveUp := seedFollowStateRow(t, ctx, database, "down-gave-up", "did:plc:downgaveup000000000000000", "gave_up", 5)
	// Both rows carry follow bookkeeping, so the Down must clear it the way
	// setFollowStateQuery clears a none row.
	_, err := database.ExecContext(ctx, `
		UPDATE communities
		SET followed_at = NOW(), follow_activity_id = 'https://tidepool.test/activities/follow/' || preferred_username
		WHERE ap_group_id IN ($1, $2)`, rejected, gaveUp)
	require.NoError(t, err)
	_, err = database.ExecContext(ctx, `
		INSERT INTO community_removal_suppressions (community_did, labeler_did, follow_state_at_removal)
		VALUES ('did:plc:downrejected0000000000000', 'did:web:coves.test', 'rejected'),
		       ('did:plc:downgaveup000000000000000', 'did:web:coves.test', 'gave_up')`)
	require.NoError(t, err)

	require.NoError(t, db.MigrateDownTo(ctx, database, 78), "079 Down applies")

	for _, iri := range []string{rejected, gaveUp} {
		var (
			state            string
			followedAt       sql.NullTime
			requestedAt      sql.NullTime
			attempts         int
			followActivityID sql.NullString
		)
		require.NoError(t, database.QueryRowContext(ctx, `
			SELECT follow_state, followed_at, follow_requested_at, follow_attempts, follow_activity_id
			FROM communities WHERE ap_group_id = $1`, iri).
			Scan(&state, &followedAt, &requestedAt, &attempts, &followActivityID))
		assert.Equal(t, "none", state, "%s reads none after the Down", iri)
		assert.False(t, followedAt.Valid, "%s: the Down clears followed_at", iri)
		assert.False(t, requestedAt.Valid, "%s: the Down clears follow_requested_at", iri)
		assert.Equal(t, 0, attempts, "%s: the Down resets follow_attempts so a re-follow gets the full retry budget", iri)
		assert.False(t, followActivityID.Valid, "%s: the Down clears follow_activity_id", iri)
	}
	var atRemoval []string
	rows, err := database.QueryContext(ctx,
		`SELECT follow_state_at_removal FROM community_removal_suppressions ORDER BY community_did`)
	require.NoError(t, err)
	for rows.Next() {
		var state string
		require.NoError(t, rows.Scan(&state))
		atRemoval = append(atRemoval, state)
	}
	require.NoError(t, rows.Err())
	require.NoError(t, rows.Close())
	assert.Equal(t, []string{"none", "none"}, atRemoval, "follow_state_at_removal reads none after the Down")

	require.NoError(t, db.MigrateUp(ctx, database), "079 Up applies again")
}

// TestRejectFollowMatchesPre074RowWithNoRecordedFollow: a community accepted
// before migration 074 never recorded the id of its Follow, so a Reject
// naming any Follow id is the only answer it will ever get and must reject
// it. A pending row whose Follow id is recorded keeps the strict match: a
// Reject naming another Follow does not answer the Follow now outstanding.
func TestRejectFollowMatchesPre074RowWithNoRecordedFollow(t *testing.T) {
	database := testutil.DB(t)
	communities := NewCommunities(database)
	ctx := context.Background()
	var acceptedPre074 string
	seedPre074Communities(t, ctx, database, func() {
		acceptedPre074 = seedFollowStateRow(t, ctx, database, "reject-pre074-accepted",
			"did:plc:rejectpre070accepted0000000", "accepted", 1)
	})
	pendingRecorded := seedFollowStateRow(t, ctx, database, "reject-pending-recorded",
		"did:plc:rejectpendingrecorded0000000", "pending", 1)
	_, err := database.ExecContext(ctx,
		`UPDATE communities SET follow_activity_id = 'https://tidepool.test/activities/follow/A' WHERE ap_group_id = $1`,
		pendingRecorded)
	require.NoError(t, err)

	for _, tc := range []struct {
		name         string
		iri          string
		wantRejected bool
		wantState    FollowState
	}{
		{
			name: "accepted before migration 074 is rejected", iri: acceptedPre074,
			wantRejected: true, wantState: FollowStateRejected,
		},
		{
			name: "pending with recorded Follow A keeps the strict match", iri: pendingRecorded,
			wantRejected: false, wantState: FollowStatePending,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rejected, err := communities.RejectFollow(ctx, tc.iri, "https://tidepool.test/activities/follow/X")
			require.NoError(t, err)
			assert.Equal(t, tc.wantRejected, rejected, "RejectFollow result")

			stored, err := communities.GetByAPGroupID(ctx, tc.iri)
			require.NoError(t, err)
			assert.Equal(t, tc.wantState, stored.FollowState, "follow_state after RejectFollow")
		})
	}
}

// TestAcceptFollowMatchesPre074GaveUpRowWithNoRecordedFollow: a pending row
// from before migration 074, which never recorded the id of its Follow, that
// the give-up sweep moved to gave_up has no recorded Follow to match, so a
// late Accept (naming any inner Follow, or none) accepts it. A gave_up row
// with a recorded Follow still needs the Accept to name that Follow, and a
// pre-074 row with no follow_requested_at (no Follow sent) still refuses.
func TestAcceptFollowMatchesPre074GaveUpRowWithNoRecordedFollow(t *testing.T) {
	database := testutil.DB(t)
	communities := NewCommunities(database)
	ctx := context.Background()
	var named, unnamed, unsent string
	seedPre074Communities(t, ctx, database, func() {
		named = seedFollowStateRow(t, ctx, database, "accept-pre074-named",
			"did:plc:acceptpre070named000000000", "pending", 3)
		unnamed = seedFollowStateRow(t, ctx, database, "accept-pre074-unnamed",
			"did:plc:acceptpre070unnamed0000000", "pending", 3)
		unsent = seedFollowStateRow(t, ctx, database, "accept-pre074-unsent",
			"did:plc:acceptpre070unsent00000000", "pending", 3)
		_, err := database.ExecContext(ctx,
			`UPDATE communities SET follow_requested_at = NULL WHERE ap_group_id = $1`, unsent)
		require.NoError(t, err)
	})
	gaveUp, err := communities.GiveUpStalePendingFollows(ctx, time.Now().Add(-time.Minute), 3)
	require.NoError(t, err)
	var gaveUpIDs []string
	for _, community := range gaveUp {
		gaveUpIDs = append(gaveUpIDs, community.APGroupID)
	}
	require.ElementsMatch(t, []string{named, unnamed, unsent}, gaveUpIDs, "the sweep gives up every exhausted pre-074 pending row")
	recordedOther := seedFollowStateRow(t, ctx, database, "accept-gaveup-other",
		"did:plc:acceptgaveupother000000000", "gave_up", 3)
	_, err = database.ExecContext(ctx,
		`UPDATE communities SET follow_activity_id = 'https://tidepool.test/activities/follow/A' WHERE ap_group_id = $1`,
		recordedOther)
	require.NoError(t, err)

	for _, tc := range []struct {
		name           string
		iri            string
		acceptFollowID string
		wantAccepted   bool
		wantState      FollowState
	}{
		{
			name: "pre-074 row given up, Accept names a Follow", iri: named,
			acceptFollowID: "https://tidepool.test/activities/follow/X",
			wantAccepted:   true, wantState: FollowStateAccepted,
		},
		{
			name: "pre-074 row given up, Accept names none", iri: unnamed,
			acceptFollowID: "",
			wantAccepted:   true, wantState: FollowStateAccepted,
		},
		{
			name: "recorded Follow A, Accept names B", iri: recordedOther,
			acceptFollowID: "https://tidepool.test/activities/follow/B",
			wantAccepted:   false, wantState: FollowStateGaveUp,
		},
		{
			name: "pre-074 row given up with no follow_requested_at", iri: unsent,
			acceptFollowID: "https://tidepool.test/activities/follow/X",
			wantAccepted:   false, wantState: FollowStateGaveUp,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			accepted, err := communities.AcceptFollow(ctx, tc.iri, tc.acceptFollowID)
			require.NoError(t, err)
			assert.Equal(t, tc.wantAccepted, accepted, "AcceptFollow result")

			stored, err := communities.GetByAPGroupID(ctx, tc.iri)
			require.NoError(t, err)
			assert.Equal(t, tc.wantState, stored.FollowState, "follow_state after AcceptFollow")
		})
	}
}

// TestAcceptFollowRefusesGaveUpRowWhoseFollowTheRetrierWithdrew: a
// subscription recorded after migration 074 whose Follow A the retrier
// withdrew (the next claim sends Undo{Follow A} and records no Follow), and
// whose final claim then recorded nothing, is given up with no recorded id.
// That NULL id is not the pre-074 "never recorded" shape: Lemmy has seen
// Follow A undone, so a late Accept of A, or an Accept naming none, does not
// make the community followed.
func TestAcceptFollowRefusesGaveUpRowWhoseFollowTheRetrierWithdrew(t *testing.T) {
	database := testutil.DB(t)
	communities := NewCommunities(database)
	ctx := context.Background()
	const maxAttempts = 3
	const followA = "https://tidepool.test/activities/follow/A"
	for _, tc := range []struct {
		name           string
		acceptFollowID string
	}{
		{name: "Accept names the withdrawn Follow A", acceptFollowID: followA},
		{name: "Accept names none", acceptFollowID: ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testutil.Truncate(t, database, "communities", "community_removal_suppressions")
			iri := seedFollowStateRow(t, ctx, database, "withdrawn-follow", "did:plc:withdrawnfollow0000000000000", "pending", 0)

			// Each claim re-stamps follow_requested_at to now, so the next
			// claim and the sweep use a cutoff in the future to select the
			// row again.
			claim := func(record *string) {
				t.Helper()
				claimed, err := communities.ClaimStalePendingFollows(ctx, time.Now().Add(time.Hour), maxAttempts)
				require.NoError(t, err)
				require.Len(t, claimed, 1, "the retrier claims the pending row")
				require.Equal(t, iri, claimed[0].APGroupID)
				if record != nil {
					set, err := communities.SetClaimedFollowActivity(ctx, claimed[0], *record)
					require.NoError(t, err)
					require.True(t, set, "the claim records its activity")
				}
			}
			recordA, undo := followA, ""
			claim(&recordA) // attempt 1 sends Follow A
			claim(&undo)    // attempt 2 sends Undo{Follow A}
			claim(nil)      // attempt 3, the final one, records nothing

			gaveUp, err := communities.GiveUpStalePendingFollows(ctx, time.Now().Add(time.Hour), maxAttempts)
			require.NoError(t, err)
			require.Len(t, gaveUp, 1, "the sweep gives up the exhausted row")
			require.Equal(t, iri, gaveUp[0].APGroupID)

			accepted, err := communities.AcceptFollow(ctx, iri, tc.acceptFollowID)
			require.NoError(t, err)
			assert.False(t, accepted, "AcceptFollow of a withdrawn Follow")

			stored, err := communities.GetByAPGroupID(ctx, iri)
			require.NoError(t, err)
			assert.Equal(t, FollowStateGaveUp, stored.FollowState, "follow_state after AcceptFollow")
		})
	}
}
