package store

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/errors"
	"tidepool/internal/testutil"
)

func TestCommunities_UpsertIsIdempotent(t *testing.T) {
	database := testDB(t)
	repo := NewCommunities(database)
	ctx := context.Background()

	first, err := repo.UpsertCommunity(ctx, testCommunity())
	require.NoError(t, err)
	assert.Equal(t, FollowStateNone, first.FollowState, "follow state defaults to none")

	renamed := testCommunity()
	renamed.PreferredUsername = "tech"
	second, err := repo.UpsertCommunity(ctx, renamed)
	require.NoError(t, err)

	assert.Equal(t, first.ID, second.ID, "upsert must reuse the existing row")
	assert.Equal(t, "tech", second.PreferredUsername)
	assert.Equal(t, first.DID, second.DID)

	var total int
	require.NoError(t, database.QueryRow(`SELECT COUNT(*) FROM communities`).Scan(&total))
	assert.Equal(t, 1, total)
}

func TestCommunities_UpsertRejectsIdentityDrift(t *testing.T) {
	repo := NewCommunities(testDB(t))
	ctx := context.Background()

	original, err := repo.UpsertCommunity(ctx, testCommunity())
	require.NoError(t, err)

	// Same AP group id arriving with a different DID must be a conflict,
	// not a silent success that keeps the old DID.
	drifted := testCommunity()
	drifted.DID = testSecondDID
	_, err = repo.UpsertCommunity(ctx, drifted)
	assert.True(t, errors.IsAlreadyExists(err), "changed DID must conflict, got %v", err)

	// Same for a changed instance.
	moved := testCommunity()
	moved.Instance = "lemmy.ml"
	_, err = repo.UpsertCommunity(ctx, moved)
	assert.True(t, errors.IsAlreadyExists(err), "changed instance must conflict, got %v", err)

	// The stored row is untouched by the rejected upserts.
	stored, err := repo.GetByAPGroupID(ctx, testAPGroupID)
	require.NoError(t, err)
	assert.Equal(t, original.DID, stored.DID)
	assert.Equal(t, original.Instance, stored.Instance)
}

func TestCommunities_UpsertPreservesFollowState(t *testing.T) {
	repo := NewCommunities(testDB(t))
	ctx := context.Background()

	_, err := repo.UpsertCommunity(ctx, testCommunity())
	require.NoError(t, err)
	require.NoError(t, repo.SetFollowState(ctx, testAPGroupID, FollowStateAccepted))

	refreshed, err := repo.UpsertCommunity(ctx, testCommunity())
	require.NoError(t, err)
	assert.Equal(t, FollowStateAccepted, refreshed.FollowState)
	assert.NotNil(t, refreshed.FollowedAt)
}

func TestCommunities_Get(t *testing.T) {
	repo := NewCommunities(testDB(t))
	ctx := context.Background()

	stored, err := repo.UpsertCommunity(ctx, testCommunity())
	require.NoError(t, err)

	byGroupID, err := repo.GetByAPGroupID(ctx, testAPGroupID)
	require.NoError(t, err)
	assert.Equal(t, stored.ID, byGroupID.ID)

	byDID, err := repo.GetByDID(ctx, testDID)
	require.NoError(t, err)
	assert.Equal(t, stored.ID, byDID.ID)

	_, err = repo.GetByAPGroupID(ctx, "https://lemmy.world/c/missing")
	assert.True(t, errors.IsNotFound(err), "expected IsNotFound, got %v", err)
	_, err = repo.GetByDID(ctx, testSecondDID)
	assert.True(t, errors.IsNotFound(err), "expected IsNotFound, got %v", err)
}

func TestCommunities_FollowStateLifecycle(t *testing.T) {
	repo := NewCommunities(testDB(t))
	ctx := context.Background()

	_, err := repo.UpsertCommunity(ctx, testCommunity())
	require.NoError(t, err)

	// none -> pending: Follow sent, awaiting Accept. No followed_at yet.
	require.NoError(t, repo.SetFollowState(ctx, testAPGroupID, FollowStatePending))
	community, err := repo.GetByAPGroupID(ctx, testAPGroupID)
	require.NoError(t, err)
	assert.Equal(t, FollowStatePending, community.FollowState)
	assert.Nil(t, community.FollowedAt)

	// pending -> accepted stamps followed_at.
	require.NoError(t, repo.SetFollowState(ctx, testAPGroupID, FollowStateAccepted))
	community, err = repo.GetByAPGroupID(ctx, testAPGroupID)
	require.NoError(t, err)
	assert.Equal(t, FollowStateAccepted, community.FollowState)
	assert.NotNil(t, community.FollowedAt)

	// AP redelivers Accept: re-setting accepted must NOT re-stamp the
	// original followed_at.
	firstFollowedAt := community.FollowedAt
	require.NoError(t, repo.SetFollowState(ctx, testAPGroupID, FollowStateAccepted))
	community, err = repo.GetByAPGroupID(ctx, testAPGroupID)
	require.NoError(t, err)
	require.NotNil(t, community.FollowedAt)
	assert.True(t, community.FollowedAt.Equal(*firstFollowedAt),
		"double-accept must preserve the original followed_at")

	// accepted -> none (unfollow) clears followed_at.
	require.NoError(t, repo.SetFollowState(ctx, testAPGroupID, FollowStateNone))
	community, err = repo.GetByAPGroupID(ctx, testAPGroupID)
	require.NoError(t, err)
	assert.Equal(t, FollowStateNone, community.FollowState)
	assert.Nil(t, community.FollowedAt)

	// Unknown states and unknown groups are rejected.
	err = repo.SetFollowState(ctx, testAPGroupID, FollowState("blocked"))
	assert.True(t, errors.IsValidation(err), "expected validation error, got %v", err)
	err = repo.SetFollowState(ctx, "https://lemmy.world/c/missing", FollowStatePending)
	assert.True(t, errors.IsNotFound(err), "expected IsNotFound, got %v", err)
}

// TestCommunities_AcceptFollowMatchesOutstandingFollow: an Accept counts only
// for the Follow a pending row waits on (an empty id matches any pending row),
// recording or clearing that Follow consumes no attempt, and none clears it.
func TestCommunities_AcceptFollowMatchesOutstandingFollow(t *testing.T) {
	repo := NewCommunities(testDB(t))
	ctx := context.Background()
	const firstFollow = "https://bridge.test/activities/follow/first"
	const secondFollow = "https://bridge.test/activities/follow/second"

	_, err := repo.UpsertCommunity(ctx, testCommunity())
	require.NoError(t, err)

	recorded, err := repo.SetFollowPendingIf(ctx, testAPGroupID, FollowStateAccepted, firstFollow, FollowProvenanceManual)
	require.NoError(t, err)
	assert.False(t, recorded, "the pending write applies only from the given state")
	recorded, err = repo.SetFollowPendingIf(ctx, testAPGroupID, FollowStateNone, firstFollow, FollowProvenanceManual)
	require.NoError(t, err)
	require.True(t, recorded)
	community, err := repo.GetByAPGroupID(ctx, testAPGroupID)
	require.NoError(t, err)
	assert.Equal(t, FollowStatePending, community.FollowState)
	assert.Equal(t, firstFollow, community.FollowActivityID)
	assert.Equal(t, 1, community.FollowAttempts)
	requestedAt := community.FollowRequestedAt
	require.NotNil(t, requestedAt)

	recorded, err = repo.SetPendingFollowActivity(ctx, testAPGroupID, "")
	require.NoError(t, err)
	require.True(t, recorded)
	accepted, err := repo.AcceptFollow(ctx, testAPGroupID, firstFollow)
	require.NoError(t, err)
	assert.False(t, accepted, "an Accept of a withdrawn Follow does not match")

	recorded, err = repo.SetPendingFollowActivity(ctx, testAPGroupID, secondFollow)
	require.NoError(t, err)
	require.True(t, recorded)
	community, err = repo.GetByAPGroupID(ctx, testAPGroupID)
	require.NoError(t, err)
	assert.Equal(t, secondFollow, community.FollowActivityID)
	assert.Equal(t, 1, community.FollowAttempts, "recording the outstanding Follow consumes no attempt")
	assert.True(t, community.FollowRequestedAt.Equal(*requestedAt), "nor re-stamps follow_requested_at")

	accepted, err = repo.AcceptFollow(ctx, testAPGroupID, firstFollow)
	require.NoError(t, err)
	assert.False(t, accepted, "an Accept of another Follow does not match")
	accepted, err = repo.AcceptFollow(ctx, testAPGroupID, secondFollow)
	require.NoError(t, err)
	require.True(t, accepted)
	community, err = repo.GetByAPGroupID(ctx, testAPGroupID)
	require.NoError(t, err)
	assert.Equal(t, FollowStateAccepted, community.FollowState)
	assert.NotNil(t, community.FollowedAt)

	accepted, err = repo.AcceptFollow(ctx, testAPGroupID, "")
	require.NoError(t, err)
	assert.False(t, accepted, "only a pending row is accepted")
	recorded, err = repo.SetPendingFollowActivity(ctx, testAPGroupID, firstFollow)
	require.NoError(t, err)
	assert.False(t, recorded, "the outstanding Follow is recorded only on a pending row")

	require.NoError(t, repo.SetFollowState(ctx, testAPGroupID, FollowStateNone))
	community, err = repo.GetByAPGroupID(ctx, testAPGroupID)
	require.NoError(t, err)
	assert.Empty(t, community.FollowActivityID, "none clears the outstanding Follow")

	require.NoError(t, repo.SetFollowState(ctx, testAPGroupID, FollowStatePending))
	accepted, err = repo.AcceptFollow(ctx, testAPGroupID, "")
	require.NoError(t, err)
	assert.True(t, accepted, "an Accept naming no Follow id accepts any pending row")
}

func TestCommunities_SetLastBackfill(t *testing.T) {
	repo := NewCommunities(testDB(t))
	ctx := context.Background()

	_, err := repo.UpsertCommunity(ctx, testCommunity())
	require.NoError(t, err)

	backfilledAt := time.Date(2026, 6, 15, 3, 0, 0, 0, time.UTC)
	require.NoError(t, repo.SetLastBackfill(ctx, testAPGroupID, backfilledAt))

	community, err := repo.GetByAPGroupID(ctx, testAPGroupID)
	require.NoError(t, err)
	require.NotNil(t, community.LastBackfillAt)
	assert.True(t, community.LastBackfillAt.Equal(backfilledAt))

	err = repo.SetLastBackfill(ctx, "https://lemmy.world/c/missing", backfilledAt)
	assert.True(t, errors.IsNotFound(err), "expected IsNotFound, got %v", err)
}

func TestCommunities_ListByFollowState(t *testing.T) {
	repo := NewCommunities(testDB(t))
	ctx := context.Background()

	first := testCommunity()
	_, err := repo.UpsertCommunity(ctx, first)
	require.NoError(t, err)

	second := Community{
		APGroupID:         "https://lemmy.world/c/golang",
		DID:               testSecondDID,
		PreferredUsername: "golang",
		Instance:          testInstance,
	}
	_, err = repo.UpsertCommunity(ctx, second)
	require.NoError(t, err)
	require.NoError(t, repo.SetFollowState(ctx, second.APGroupID, FollowStateAccepted))

	pending, err := repo.ListByFollowState(ctx, FollowStatePending)
	require.NoError(t, err)
	assert.Empty(t, pending)

	none, err := repo.ListByFollowState(ctx, FollowStateNone)
	require.NoError(t, err)
	require.Len(t, none, 1)
	assert.Equal(t, first.APGroupID, none[0].APGroupID)

	accepted, err := repo.ListByFollowState(ctx, FollowStateAccepted)
	require.NoError(t, err)
	require.Len(t, accepted, 1)
	assert.Equal(t, second.APGroupID, accepted[0].APGroupID)

	_, err = repo.ListByFollowState(ctx, FollowState("blocked"))
	assert.True(t, errors.IsValidation(err), "expected validation error, got %v", err)
}

// TestCommunities_UpsertValidation is pure input validation: it never
// touches postgres, so it runs without TIDEPOOL_TEST_DATABASE_URL.
func TestCommunities_UpsertValidation(t *testing.T) {
	repo := NewCommunities(nil)
	ctx := context.Background()

	cases := []struct {
		name   string
		mutate func(*Community)
	}{
		{"empty ap_group_id", func(c *Community) { c.APGroupID = "" }},
		{"invalid did", func(c *Community) { c.DID = "not-a-did" }},
		{"empty preferred_username", func(c *Community) { c.PreferredUsername = "" }},
		{"empty instance", func(c *Community) { c.Instance = "" }},
		{"invalid follow_state", func(c *Community) { c.FollowState = "blocked" }},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			community := testCommunity()
			testCase.mutate(&community)
			_, err := repo.UpsertCommunity(ctx, community)
			assert.True(t, errors.IsValidation(err), "expected validation error, got %v", err)
		})
	}
}

func TestCommunities_DIDCollisionIsConflict(t *testing.T) {
	repo := NewCommunities(testDB(t))
	ctx := context.Background()

	_, err := repo.UpsertCommunity(ctx, testCommunity())
	require.NoError(t, err)

	collision := testCommunity()
	collision.APGroupID = "https://lemmy.world/c/imposter"
	_, err = repo.UpsertCommunity(ctx, collision)
	assert.True(t, errors.IsAlreadyExists(err), "expected IsAlreadyExists, got %v", err)
}

func TestCommunities_LockSubscriptionSerializesACommunity(t *testing.T) {
	repo := NewCommunities(testDB(t))
	ctx := context.Background()

	releaseFirst, err := repo.LockSubscription(ctx, testAPGroupID)
	require.NoError(t, err)

	// Another community's lock is independent.
	releaseOther, err := repo.LockSubscription(ctx, testAPGroupID+"-other")
	require.NoError(t, err)
	require.NoError(t, releaseOther())

	acquired := make(chan error, 1)
	var releaseSecond func() error
	go func() {
		var lockErr error
		releaseSecond, lockErr = repo.LockSubscription(ctx, testAPGroupID)
		acquired <- lockErr
	}()
	select {
	case err := <-acquired:
		t.Fatalf("the second lock was granted while the first was held (err %v)", err)
	case <-time.After(200 * time.Millisecond):
	}

	require.NoError(t, releaseFirst())
	select {
	case err := <-acquired:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("the second lock was not granted after the first was released")
	}

	// A waiter whose context is cancelled stops waiting with an error.
	waitCtx, cancel := context.WithCancel(ctx)
	waited := make(chan error, 1)
	go func() {
		_, lockErr := repo.LockSubscription(waitCtx, testAPGroupID)
		waited <- lockErr
	}()
	select {
	case err := <-waited:
		t.Fatalf("the waiter was granted the held lock (err %v)", err)
	case <-time.After(200 * time.Millisecond):
	}
	cancel()
	select {
	case err := <-waited:
		require.Error(t, err, "a cancelled wait fails")
	case <-time.After(10 * time.Second):
		t.Fatal("a cancelled wait did not stop")
	}

	require.NoError(t, releaseSecond())
	releaseAgain, err := repo.LockSubscription(ctx, testAPGroupID)
	require.NoError(t, err, "the lock is free once every holder released it")
	require.NoError(t, releaseAgain())
}

// TestCommunities_SetClaimedFollowActivityRequiresCurrentClaim: the retrier's
// record applies only while the row still carries the claim's follow_attempts
// and follow_requested_at, so a claim superseded by a later pending write,
// even one that lands on the same attempt count, records nothing.
func TestCommunities_SetClaimedFollowActivityRequiresCurrentClaim(t *testing.T) {
	database := testDB(t)
	repo := NewCommunities(database)
	ctx := context.Background()
	const claimFollow = "https://bridge.test/activities/follow/claim"
	const staleFollow = "https://bridge.test/activities/follow/stale"

	_, err := repo.UpsertCommunity(ctx, testCommunity())
	require.NoError(t, err)
	recorded, err := repo.SetFollowPendingIf(ctx, testAPGroupID, FollowStateNone, "", FollowProvenanceManual)
	require.NoError(t, err)
	require.True(t, recorded)
	claimed, err := repo.ClaimStalePendingFollows(ctx, time.Now().Add(time.Minute), 5)
	require.NoError(t, err)
	require.Len(t, claimed, 1)
	claim := claimed[0]
	require.Equal(t, 2, claim.FollowAttempts)

	recorded, err = repo.SetClaimedFollowActivity(ctx, claim, claimFollow)
	require.NoError(t, err)
	require.True(t, recorded, "the current claim records its Follow")

	// A re-subscribe's pending write consumes the next attempt and re-stamps.
	require.NoError(t, repo.SetFollowState(ctx, testAPGroupID, FollowStatePending))
	recorded, err = repo.SetClaimedFollowActivity(ctx, claim, staleFollow)
	require.NoError(t, err)
	assert.False(t, recorded, "a superseded claim records nothing")
	recorded, err = repo.SetClaimedFollowActivity(ctx, claim, "")
	require.NoError(t, err)
	assert.False(t, recorded, "nor clears the outstanding Follow")

	// Back on the claim's attempt count, as after unsubscribe then subscribe
	// and later claims, the re-stamped follow_requested_at still tells them apart.
	_, err = database.ExecContext(ctx, `UPDATE communities SET follow_attempts = $2 WHERE ap_group_id = $1`,
		testAPGroupID, claim.FollowAttempts)
	require.NoError(t, err)
	recorded, err = repo.SetClaimedFollowActivity(ctx, claim, staleFollow)
	require.NoError(t, err)
	assert.False(t, recorded, "a later write on the same attempt count still supersedes the claim")
	community, err := repo.GetByAPGroupID(ctx, testAPGroupID)
	require.NoError(t, err)
	assert.Equal(t, claimFollow, community.FollowActivityID, "the superseded claim left the recorded Follow alone")

	accepted, err := repo.AcceptFollow(ctx, testAPGroupID, claimFollow)
	require.NoError(t, err)
	require.True(t, accepted)
	current, err := repo.GetByAPGroupID(ctx, testAPGroupID)
	require.NoError(t, err)
	recorded, err = repo.SetClaimedFollowActivity(ctx, current, staleFollow)
	require.NoError(t, err)
	assert.False(t, recorded, "only a pending row is recorded")
}

// TestCommunities_RefundClaimedFollowAttemptRequiresCurrentClaim: a refund
// gives the claim's attempt back only while the row still carries the claim's
// follow_requested_at, so a later write that moved only follow_requested_at
// (on the same attempt count) gets nothing taken back.
func TestCommunities_RefundClaimedFollowAttemptRequiresCurrentClaim(t *testing.T) {
	database := testDB(t)
	repo := NewCommunities(database)
	ctx := context.Background()

	_, err := repo.UpsertCommunity(ctx, testCommunity())
	require.NoError(t, err)
	recorded, err := repo.SetFollowPendingIf(ctx, testAPGroupID, FollowStateNone, "", FollowProvenanceManual)
	require.NoError(t, err)
	require.True(t, recorded)
	claimed, err := repo.ClaimStalePendingFollows(ctx, time.Now().Add(time.Minute), 5)
	require.NoError(t, err)
	require.Len(t, claimed, 1)
	claim := claimed[0]
	require.Equal(t, 2, claim.FollowAttempts)

	_, err = database.ExecContext(ctx,
		`UPDATE communities SET follow_requested_at = follow_requested_at + interval '1 second' WHERE ap_group_id = $1`,
		testAPGroupID)
	require.NoError(t, err)
	refunded, err := repo.RefundClaimedFollowAttempt(ctx, claim)
	require.NoError(t, err)
	assert.False(t, refunded, "a claim whose follow_requested_at was re-stamped gives nothing back")
	community, err := repo.GetByAPGroupID(ctx, testAPGroupID)
	require.NoError(t, err)
	assert.Equal(t, claim.FollowAttempts, community.FollowAttempts, "the attempt count is untouched")

	current, err := repo.GetByAPGroupID(ctx, testAPGroupID)
	require.NoError(t, err)
	refunded, err = repo.RefundClaimedFollowAttempt(ctx, current)
	require.NoError(t, err)
	assert.True(t, refunded, "the row's own stamp and count refund")
	community, err = repo.GetByAPGroupID(ctx, testAPGroupID)
	require.NoError(t, err)
	assert.Equal(t, claim.FollowAttempts-1, community.FollowAttempts)
}

// TestCommunities_AcceptFollowByAnnounceRefusesPre074Row: a pending row from
// before migration 074 whose Follow was sent carries
// UnrecordedFollowActivityID, not the id of a Follow, so a Group's Announce is
// no evidence it accepted that Follow: the row waits for an explicit Accept or
// the retrier's next Follow. The recorded-id pending row the Announce does
// accept is TestCommunities_AcceptFollowByAnnounce's "pending with its Follow
// sent".
func TestCommunities_AcceptFollowByAnnounceRefusesPre074Row(t *testing.T) {
	database := testutil.DB(t)
	repo := NewCommunities(database)
	ctx := context.Background()
	var iri string
	seedPre074Communities(t, ctx, database, func() {
		iri = seedFollowStateRow(t, ctx, database, "announce-pre074-pending",
			"did:plc:announcepre070pending0000000", "pending", 1)
	})
	_, err := database.ExecContext(ctx,
		`UPDATE communities SET manually_approves_followers = FALSE WHERE ap_group_id = $1`, iri)
	require.NoError(t, err)
	before, err := repo.GetByAPGroupID(ctx, iri)
	require.NoError(t, err)
	require.NotNil(t, before.FollowRequestedAt, "precondition: the pre-074 Follow was sent")
	require.Equal(t, UnrecordedFollowActivityID, before.FollowActivityID, "precondition: migration 074 marked the row")

	ok, err := repo.AcceptFollowByAnnounce(ctx, iri, before.FollowRequestedAt.Add(time.Minute))
	require.NoError(t, err)
	assert.False(t, ok, "an Announce does not accept a pre-074 row")

	after, err := repo.GetByAPGroupID(ctx, iri)
	require.NoError(t, err)
	assert.Equal(t, FollowStatePending, after.FollowState)
	assert.Nil(t, after.FollowedAt, "followed_at stays unset")
}

// TestCommunities_AcceptFollowByAnnounce: a Group's own Announce accepts our
// Follow only while it is outstanding: pending or gave_up, its Follow id
// recorded and its Follow sent (follow_requested_at) before the Announce was
// received, the Group not manually approving followers, the community not
// removed. Each row fails exactly one predicate and changes nothing; an
// accepted row keeps its original followed_at.
func TestCommunities_AcceptFollowByAnnounce(t *testing.T) {
	ctx := context.Background()
	const followID = "https://tidepool.example/activities/follow/outstanding"
	originalFollowedAt := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	requestedAt := time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name string
		// state, activityID, requested and manuallyApproves are written
		// with direct SQL; activityID "" stores NULL, and requested stores
		// requestedAt as follow_requested_at.
		state            FollowState
		activityID       string
		requested        bool
		manuallyApproves bool
		// flagUnknown stores NULL as manually_approves_followers: no Group
		// document has recorded the flag yet.
		flagUnknown bool
		// receivedBefore passes a receivedAt a minute before requestedAt;
		// otherwise it is a minute after.
		receivedBefore bool
		removed        bool
		// followedAt, when set, is the row's followed_at before the call.
		followedAt *time.Time
		wantOK     bool
		wantState  FollowState
	}{
		{name: "pending with its Follow sent", state: FollowStatePending, activityID: followID, requested: true,
			wantOK: true, wantState: FollowStateAccepted},
		{name: "gave_up with its final Follow recorded", state: FollowStateGaveUp, activityID: followID, requested: true,
			wantOK: true, wantState: FollowStateAccepted},
		{name: "pending with no Follow id", state: FollowStatePending, requested: true,
			wantOK: false, wantState: FollowStatePending},
		{name: "gave_up with no Follow id", state: FollowStateGaveUp, requested: true,
			wantOK: false, wantState: FollowStateGaveUp},
		{name: "pending whose Group manually approves followers", state: FollowStatePending, activityID: followID,
			requested: true, manuallyApproves: true, wantOK: false, wantState: FollowStatePending},
		{name: "pending whose Group's flag is unknown", state: FollowStatePending, activityID: followID,
			requested: true, flagUnknown: true, wantOK: false, wantState: FollowStatePending},
		{name: "Announce received before the Follow was sent", state: FollowStatePending, activityID: followID,
			requested: true, receivedBefore: true, wantOK: false, wantState: FollowStatePending},
		{name: "pending with its Follow owed, not sent", state: FollowStatePending, activityID: followID,
			wantOK: false, wantState: FollowStatePending},
		{name: "pending but removed", state: FollowStatePending, activityID: followID, requested: true, removed: true,
			wantOK: false, wantState: FollowStatePending},
		{name: "rejected", state: FollowStateRejected, activityID: followID, requested: true,
			wantOK: false, wantState: FollowStateRejected},
		{name: "none", state: FollowStateNone, activityID: followID, requested: true,
			wantOK: false, wantState: FollowStateNone},
		{name: "accepted", state: FollowStateAccepted, activityID: followID, requested: true,
			followedAt: &originalFollowedAt, wantOK: false, wantState: FollowStateAccepted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := testDB(t)
			testutil.Truncate(t, database, "community_removal_suppressions")
			repo := NewCommunities(database)
			_, err := repo.UpsertCommunity(ctx, testCommunity())
			require.NoError(t, err)
			_, err = database.ExecContext(ctx, `
				UPDATE communities
				SET follow_state = $2, follow_activity_id = NULLIF($3, ''),
				    follow_requested_at = CASE WHEN $4 THEN $6::timestamptz END,
				    followed_at = $5,
				    manually_approves_followers = CASE WHEN $8 THEN NULL ELSE $7::boolean END
				WHERE ap_group_id = $1`,
				testAPGroupID, string(tc.state), tc.activityID, tc.requested, tc.followedAt,
				requestedAt, tc.manuallyApproves, tc.flagUnknown)
			require.NoError(t, err)
			if tc.removed {
				tx, err := database.BeginTx(ctx, nil)
				require.NoError(t, err)
				_, err = AddCommunityRemovalTx(ctx, tx, CommunityRemoval{
					CommunityDID: testDID, LabelerDID: "did:web:coves.test", FollowStateAtRemoval: FollowStatePending,
				})
				require.NoError(t, err)
				require.NoError(t, tx.Commit())
				removed, err := repo.(CommunityRemovals).CommunityRemoved(ctx, testDID)
				require.NoError(t, err)
				require.True(t, removed, "precondition: the community reads as removed")
			}
			before, err := repo.GetByAPGroupID(ctx, testAPGroupID)
			require.NoError(t, err)

			receivedAt := requestedAt.Add(time.Minute)
			if tc.receivedBefore {
				receivedAt = requestedAt.Add(-time.Minute)
			}
			ok, err := repo.AcceptFollowByAnnounce(ctx, testAPGroupID, receivedAt)
			require.NoError(t, err)

			assert.Equal(t, tc.wantOK, ok)
			after, err := repo.GetByAPGroupID(ctx, testAPGroupID)
			require.NoError(t, err)
			assert.Equal(t, tc.wantState, after.FollowState)
			if tc.wantOK {
				assert.NotNil(t, after.FollowedAt, "the acceptance stamps followed_at")
			} else {
				assert.Equal(t, before.FollowedAt, after.FollowedAt, "followed_at is unchanged")
			}
			assert.Equal(t, before.FollowActivityID, after.FollowActivityID, "the Follow id is kept")
			assert.Equal(t, before.FollowRequestedAt, after.FollowRequestedAt, "follow_requested_at is kept")
		})
	}
}

// TestCommunities_SetManuallyApprovesFollowers: the Group document's
// manuallyApprovesFollowers flag round-trips through the communities row,
// both ways; a row no Group document has classified reads nil (unknown), and
// an unknown Group is NotFound.
func TestCommunities_SetManuallyApprovesFollowers(t *testing.T) {
	ctx := context.Background()
	database := testDB(t)
	repo := NewCommunities(database)
	created, err := repo.UpsertCommunity(ctx, testCommunity())
	require.NoError(t, err)
	assert.Nil(t, created.ManuallyApprovesFollowers, "a row no Group document has classified reads unknown")

	require.NoError(t, repo.SetManuallyApprovesFollowers(ctx, testAPGroupID, true))
	community, err := repo.GetByAPGroupID(ctx, testAPGroupID)
	require.NoError(t, err)
	require.NotNil(t, community.ManuallyApprovesFollowers, "true is stored")
	assert.True(t, *community.ManuallyApprovesFollowers, "true is stored")

	require.NoError(t, repo.SetManuallyApprovesFollowers(ctx, testAPGroupID, false))
	community, err = repo.GetByAPGroupID(ctx, testAPGroupID)
	require.NoError(t, err)
	require.NotNil(t, community.ManuallyApprovesFollowers, "false is stored")
	assert.False(t, *community.ManuallyApprovesFollowers, "false clears it")

	err = repo.SetManuallyApprovesFollowers(ctx, "https://unknown.example/c/none", true)
	assert.True(t, errors.IsNotFound(err), "expected IsNotFound, got %v", err)
}
