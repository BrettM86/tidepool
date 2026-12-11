package ingest

import (
	"context"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/identity"
	"tidepool/internal/store"
)

const followerTestGroupDID = "did:plc:gfollowtech00000000000001"

// insertPendingFollower writes an accepted, pending follower row for
// actorID directly, as a Follow accepted earlier would have left it.
func insertPendingFollower(t *testing.T, h *harness, actorID, inbox string) {
	t.Helper()
	_, err := h.db.ExecContext(context.Background(), `
		INSERT INTO group_followers (group_did, follower_actor_id, follower_inbox, state)
		VALUES ($1, $2, $3, 'accepted')`, followerTestGroupDID, actorID, inbox)
	require.NoError(t, err, "insert %s's follower row", actorID)
}

// subscribeAlice gives alice a Tidepool identity and has her follow the
// Group, which subscribes her at once; it returns her DID and record URI.
func subscribeAlice(t *testing.T, w *groupFollowWorld) (string, string) {
	t.Helper()
	h := w.h
	_, err := h.mat.EnsureActor(context.Background(), &ap.Object{ID: groupFollowAliceID})
	require.NoError(t, err, "setup: alice already has a Tidepool identity")
	aliceDID := bridgedDIDOf(t, h.db, groupFollowAliceID)
	require.NotEmpty(t, aliceDID)
	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(w.alice, w.follow(groupFollowAliceID)))
	h.drain()
	sub := followerSubscriptionOf(t, h.db, followerTestGroupDID, groupFollowAliceID)
	require.Equal(t, "subscribed", sub.State, "setup: alice is subscribed")
	require.Len(t, subscriptionRecordsOf(t, h, aliceDID), 1, "setup: alice's subscription record")
	return aliceDID, sub.URI
}

// A subscribed follower withdraws consent and her removal has not finished
// (the row is removing, the record still there) when she follows again with
// #nobridge. The re-Follow keeps her a follower for fan-out but does not
// keep her counted: the record goes and the row is consent_withheld.
func TestReFollowDuringConsentRemovalWithholdsTheSubscription(t *testing.T) {
	w := newGroupFollowWorld(t, true)
	h := w.h
	ctx := context.Background()
	subscriptions := w.wireFollowerSubscriptions(t, h.mat, nil, QueueOptions{MaxAttempts: 3})
	aliceDID, _ := subscribeAlice(t, w)

	// The store's consent transition alone: the record deletion that
	// normally follows it at once has not happened.
	require.NoError(t, store.NewBridgedActors(h.db).SetConsentState(ctx, groupFollowAliceID, store.ConsentStateNoBridge))
	require.Equal(t, "removing", followerSubscriptionOf(t, h.db, followerTestGroupDID, groupFollowAliceID).State,
		"setup: alice's removal is under way")
	require.Len(t, subscriptionRecordsOf(t, h, aliceDID), 1, "setup: her record is still there")

	h.serveActorDoc(groupFollowAliceID, noBridgePerson(t, groupFollowAliceID, "alice"), &w.alice.key.PublicKey)
	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(w.alice, w.follow(groupFollowAliceID)))
	h.drain()

	assert.Equal(t, followerSubscription{State: "consent_withheld"},
		followerSubscriptionOf(t, h.db, followerTestGroupDID, groupFollowAliceID),
		"the re-Follow leaves alice withheld, not subscribed")
	assert.Empty(t, subscriptionRecordsOf(t, h, aliceDID), "her record is gone")
	isFollower, err := store.NewGroupFollowers(h.db).IsFollowerInbox(ctx, followerTestGroupDID, groupFollowInbox)
	require.NoError(t, err)
	assert.True(t, isFollower, "alice is still a follower for fan-out")

	require.NoError(t, subscriptions.Sweep(ctx))
	assert.Equal(t, "consent_withheld", followerSubscriptionOf(t, h.db, followerTestGroupDID, groupFollowAliceID).State)
	assert.Empty(t, subscriptionRecordsOf(t, h, aliceDID), "no record comes back")
}

// A subscribed row whose follower's identity no longer consents (the row's
// removal was missed) is repaired by the sweep: record deleted, row
// consent_withheld, follow kept.
func TestSweepWithholdsASubscribedFollowerWithoutConsent(t *testing.T) {
	w := newGroupFollowWorld(t, true)
	h := w.h
	ctx := context.Background()
	subscriptions := w.wireFollowerSubscriptions(t, h.mat, nil, QueueOptions{MaxAttempts: 3})
	aliceDID, _ := subscribeAlice(t, w)
	_, err := h.db.ExecContext(ctx,
		`UPDATE bridged_actors SET consent_state = 'nobridge' WHERE ap_actor_id = $1`, groupFollowAliceID)
	require.NoError(t, err, "setup: alice's consent flips without ending her follows")

	require.NoError(t, subscriptions.Sweep(ctx))

	assert.Equal(t, followerSubscription{State: "consent_withheld"},
		followerSubscriptionOf(t, h.db, followerTestGroupDID, groupFollowAliceID))
	assert.Empty(t, subscriptionRecordsOf(t, h, aliceDID), "her record is gone")
	assert.Contains(t, h.logs.String(), "follower subscription sweep pass", "the pass logs a summary")
}

// A full page of subscribed rows without consent whose withholding keeps
// failing does not stall the sweep: the rows after them are withheld in the
// same pass.
func TestSweepWithholdsPastAPageOfFailingRows(t *testing.T) {
	w := newGroupFollowWorld(t, true)
	h := w.h
	ctx := context.Background()
	subscriptions := w.wireFollowerSubscriptions(t, h.mat, nil, QueueOptions{MaxAttempts: 3})
	aliceDID, _ := subscribeAlice(t, w)
	_, err := h.db.ExecContext(ctx,
		`UPDATE bridged_actors SET consent_state = 'nobridge' WHERE ap_actor_id = $1`, groupFollowAliceID)
	require.NoError(t, err, "setup: alice's consent flips without ending her follows")
	// Alice's subscriptions of Groups ordered before hers, whose record URIs
	// do not parse, so withholding them fails on every pass.
	for i := 0; i < followerSubscriptionPage; i++ {
		_, err := h.db.ExecContext(ctx, `
			INSERT INTO group_followers (group_did, follower_actor_id, follower_inbox, state,
			                             follower_did, subscription_uri, subscription_state)
			VALUES ($1, $2, $3, 'accepted', $4, 'not an at-uri', 'subscribed')`,
			fmt.Sprintf("did:plc:aaaabroken%015d", i), groupFollowAliceID, groupFollowInbox, aliceDID)
		require.NoError(t, err)
	}

	require.NoError(t, subscriptions.Sweep(ctx))

	assert.Equal(t, followerSubscription{State: "consent_withheld"},
		followerSubscriptionOf(t, h.db, followerTestGroupDID, groupFollowAliceID),
		"alice's subscription after the failing page is withheld")
	assert.Empty(t, subscriptionRecordsOf(t, h, aliceDID), "her record is gone")
}

// A pending follower who withholds consent by the time the sweep retries is
// moved to consent_withheld and not retried: one who added #nobridge to an
// unminted profile (never minted), and one whose stored identity is deleted.
func TestPendingFollowerWithoutConsentBecomesConsentWithheld(t *testing.T) {
	t.Run("unminted follower adds #nobridge", func(t *testing.T) {
		const danaID = "https://lemmy4.test/u/dana"
		w := newGroupFollowWorld(t, true)
		h := w.h
		ctx := context.Background()
		materializer, fixture := newBudgetedMaterializer(t, h)
		subscriptions := w.wireFollowerSubscriptions(t, materializer, fixture.clock.Now,
			QueueOptions{MaxAttempts: 3, ParkDelay: time.Hour})
		require.NoError(t, fixture.budget.Wait(ctx), "spend the budget's one free write")
		dana := lemmyTestUser(h, danaID, "dana")
		require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(dana, w.follow(danaID)))
		h.drain()
		require.Equal(t, "pending", followerSubscriptionOf(t, h.db, followerTestGroupDID, danaID).State,
			"setup: dana waits pending on the spent budget")

		h.serveActorDoc(danaID, noBridgePerson(t, danaID, "dana"), &dana.key.PublicKey)
		fixture.clock.Advance(time.Minute)
		require.NoError(t, subscriptions.Sweep(ctx))
		assert.Equal(t, followerSubscription{State: "consent_withheld"},
			followerSubscriptionOf(t, h.db, followerTestGroupDID, danaID))
		assert.Empty(t, fixture.plc.recordedPosts(), "dana is not minted")

		h.serveActorDoc(danaID, person(danaID, "dana", nil), &dana.key.PublicKey)
		fixture.clock.Advance(time.Minute)
		require.NoError(t, subscriptions.Sweep(ctx))
		assert.Equal(t, "consent_withheld", followerSubscriptionOf(t, h.db, followerTestGroupDID, danaID).State,
			"a consent_withheld follower is not retried")
		assert.Empty(t, fixture.plc.recordedPosts(), "dana is still not minted")
	})
	t.Run("stored identity deleted", func(t *testing.T) {
		w := newGroupFollowWorld(t, true)
		h := w.h
		ctx := context.Background()
		subscriptions := w.wireFollowerSubscriptions(t, h.mat, nil, QueueOptions{MaxAttempts: 3})
		_, err := h.mat.EnsureActor(ctx, &ap.Object{ID: groupFollowAliceID})
		require.NoError(t, err)
		_, err = h.db.ExecContext(ctx,
			`UPDATE bridged_actors SET consent_state = 'deleted' WHERE ap_actor_id = $1`, groupFollowAliceID)
		require.NoError(t, err)
		insertPendingFollower(t, h, groupFollowAliceID, groupFollowInbox)

		require.NoError(t, subscriptions.Sweep(ctx))
		assert.Equal(t, followerSubscription{State: "consent_withheld"},
			followerSubscriptionOf(t, h.db, followerTestGroupDID, groupFollowAliceID))
	})
}

// A subscribed follower whose Accept is cancelled at claim (the Group froze
// before it was sent) is not kept: after the sweep neither row nor record is
// left.
func TestCancelledAcceptOfASubscribedFollowerRemovesTheRecord(t *testing.T) {
	w := newGroupFollowWorld(t, true)
	h := w.h
	ctx := context.Background()
	subscriptions := w.wireFollowerSubscriptions(t, h.mat, nil, QueueOptions{MaxAttempts: 3})
	worker := newGroupAcceptWorker(t, w)
	aliceDID, _ := subscribeAlice(t, w)

	frozenAt := time.Now()
	require.NoError(t, w.hosted.SetFrozen(ctx, w.groupDID, &frozenAt))
	drainDeliveries(t, ctx, worker)
	var deliveryState string
	require.NoError(t, h.db.QueryRowContext(ctx, `
		SELECT d.state FROM outbound_deliveries d JOIN outbound_activities a ON a.activity_id = d.activity_id
		WHERE a.actor_did = $1 AND a.kind = 'Accept'`, w.groupDID).Scan(&deliveryState))
	require.Equal(t, "cancelled", deliveryState, "setup: alice's Accept is cancelled at claim")

	require.NoError(t, subscriptions.Sweep(ctx))
	assert.Equal(t, 0, groupFollowerRows(t, h.db, followerTestGroupDID, groupFollowAliceID), "alice's row is gone")
	assert.Empty(t, subscriptionRecordsOf(t, h, aliceDID), "alice's record is gone")
}

// The follower mint cap counts per sending host: with a cap of one, each of
// two hosts gets one follower minted, not one between them.
func TestFollowerMintCapIsPerHost(t *testing.T) {
	w := newGroupFollowWorld(t, true)
	h := w.h
	ctx := context.Background()
	materializer, fixture := newBudgetedMaterializer(t, h)
	subscriptions := w.wireFollowerSubscriptionsCapped(t, materializer, fixture.clock.Now, 1,
		QueueOptions{MaxAttempts: 3, ParkDelay: time.Hour})
	require.NoError(t, fixture.budget.Wait(ctx), "spend the budget's one free write")
	var ids []string
	// Distinct usernames: the harness serves actor documents by path.
	for _, host := range []string{"hosta", "hostb"} {
		for i := 1; i <= 2; i++ {
			username := fmt.Sprintf("%s%d", host, i)
			id := fmt.Sprintf("https://%s.test/u/%s", host, username)
			follower := lemmyTestUser(h, id, username)
			require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(follower, w.follow(id)))
			ids = append(ids, id)
		}
	}
	h.drain()

	for range 6 {
		fixture.clock.Advance(time.Minute)
		require.NoError(t, subscriptions.Sweep(ctx))
	}

	minted := map[string]int{}
	for _, id := range ids {
		if bridgedDIDOf(t, h.db, id) != "" {
			minted[id[len("https://"):len("https://")+len("hosta.test")]]++
		}
	}
	assert.Equal(t, map[string]int{"hosta.test": 1, "hostb.test": 1}, minted,
		"one follower minted per host within the hour")
}

// A host whose follower documents fail costs one fetch a pass: its other
// pending followers are passed over, and a follower on another host is still
// reached within the pass's mint attempts.
func TestSweepPassesOverAHostWhoseDocumentsFail(t *testing.T) {
	const zedID = "https://zz.test/u/zed"
	w := newGroupFollowWorld(t, true)
	h := w.h
	ctx := context.Background()
	subscriptions := w.wireFollowerSubscriptionsWith(t, h.mat, nil, QueueOptions{MaxAttempts: 3},
		func(options *FollowerSubscriptionOptions) { options.SweepMintAttemptsPerPass = 2 })
	for i := 1; i <= 3; i++ {
		insertPendingFollower(t, h, fmt.Sprintf("https://junk.test/u/junk%d", i), "https://junk.test/inbox")
	}
	lemmyTestUser(h, zedID, "zed")
	insertPendingFollower(t, h, zedID, "https://zz.test/inbox")

	require.NoError(t, subscriptions.Sweep(ctx))

	assert.Equal(t, "subscribed", followerSubscriptionOf(t, h.db, followerTestGroupDID, zedID).State,
		"zed is subscribed in the first pass")
	for i := 1; i <= 3; i++ {
		assert.Equal(t, "pending",
			followerSubscriptionOf(t, h.db, followerTestGroupDID, fmt.Sprintf("https://junk.test/u/junk%d", i)).State)
	}
}

// Passes resume where the last one stopped: followers past the first pass's
// mint attempts are reached by the next pass, not starved by the same rows
// failing at the head of every pass.
func TestSweepPassesResumeAfterTheLastFollowerTried(t *testing.T) {
	const zedID = "https://zz.test/u/zed"
	w := newGroupFollowWorld(t, true)
	h := w.h
	ctx := context.Background()
	subscriptions := w.wireFollowerSubscriptionsWith(t, h.mat, nil, QueueOptions{MaxAttempts: 3},
		func(options *FollowerSubscriptionOptions) { options.SweepMintAttemptsPerPass = 2 })
	for i := 1; i <= 3; i++ {
		insertPendingFollower(t, h, fmt.Sprintf("https://junk%d.test/u/junk", i), fmt.Sprintf("https://junk%d.test/inbox", i))
	}
	lemmyTestUser(h, zedID, "zed")
	insertPendingFollower(t, h, zedID, "https://zz.test/inbox")

	require.NoError(t, subscriptions.Sweep(ctx))
	require.Equal(t, "pending", followerSubscriptionOf(t, h.db, followerTestGroupDID, zedID).State,
		"setup: the first pass spends its attempts on junk1 and junk2")
	require.NoError(t, subscriptions.Sweep(ctx))
	assert.Equal(t, "subscribed", followerSubscriptionOf(t, h.db, followerTestGroupDID, zedID).State,
		"the second pass starts after junk2 and reaches zed")
}

// authorParked reads the error text the queue stores for a parked author:
// a mint refused by the gate and a PLC 429, as those errors read today.
func TestAuthorParkedMatchesTheParkedErrorsAsStored(t *testing.T) {
	w := newGroupFollowWorld(t, true)
	h := w.h
	ctx := context.Background()
	subscriptions := w.wireFollowerSubscriptions(t, h.mat, nil, QueueOptions{MaxAttempts: 3})
	parkedErrors := map[string]error{
		"mint refused by the gate": fmt.Errorf("materialize: author: mint identity for bob@lemmy.test: %w", ErrMintRateExceeded),
		"PLC 429": fmt.Errorf("materialize: author: %w",
			&identity.PLCRateLimitedError{Headers: map[string]string{"Retry-After": "60"}}),
	}
	for name, parkedErr := range parkedErrors {
		t.Run(name, func(t *testing.T) {
			_, err := h.db.ExecContext(ctx, `DELETE FROM inbox_events`)
			require.NoError(t, err)
			parked, err := subscriptions.authorParked(ctx)
			require.NoError(t, err)
			require.False(t, parked, "setup: nothing parked")
			_, err = h.db.ExecContext(ctx, `INSERT INTO inbox_events (activity_id, type, error) VALUES ($1, 'Create', $2)`,
				"https://lemmy.test/activities/create/parked", parkedErr.Error())
			require.NoError(t, err)
			parked, err = subscriptions.authorParked(ctx)
			require.NoError(t, err)
			assert.True(t, parked, "an event failed with %q is parked on the mint budget", parkedErr.Error())
		})
	}
}

// With the switch off the sweep only finishes removals left from when it was
// on: a removing row loses its record and row, and a pending follower is not
// minted or subscribed.
func TestSweepWithTheSwitchOffOnlyFinishesRemovals(t *testing.T) {
	const danaID = "https://lemmy4.test/u/dana"
	w := newGroupFollowWorld(t, true)
	h := w.h
	ctx := context.Background()
	w.wireFollowerSubscriptions(t, h.mat, nil, QueueOptions{MaxAttempts: 3})
	aliceDID, _ := subscribeAlice(t, w)
	removed, err := store.NewGroupFollowers(h.db).Delete(ctx, followerTestGroupDID, groupFollowAliceID)
	require.NoError(t, err)
	require.True(t, removed, "setup: alice's follow ends, left removing")
	lemmyTestUser(h, danaID, "dana")
	insertPendingFollower(t, h, danaID, "https://lemmy4.test/inbox")

	switchedOff, err := NewFollowerSubscriptions(FollowerSubscriptionOptions{
		DB: h.db, Materializer: h.mat, Repo: h.manager, RemovalsOnly: true,
	})
	require.NoError(t, err)
	require.NoError(t, switchedOff.Sweep(ctx))

	assert.Equal(t, 0, groupFollowerRows(t, h.db, followerTestGroupDID, groupFollowAliceID), "alice's row is gone")
	assert.Empty(t, subscriptionRecordsOf(t, h, aliceDID), "alice's record is gone")
	assert.Equal(t, followerSubscription{State: "pending"}, followerSubscriptionOf(t, h.db, followerTestGroupDID, danaID),
		"dana is left pending")
	assert.Equal(t, "", bridgedDIDOf(t, h.db, danaID), "dana is not minted")
}

// A deleted Group's pending follower is neither minted nor subscribed: no
// record is written for a Group that is gone.
func TestSweepSubscribesNoFollowerOfADeletedGroup(t *testing.T) {
	const danaID = "https://lemmy4.test/u/dana"
	w := newGroupFollowWorld(t, true)
	h := w.h
	ctx := context.Background()
	subscriptions := w.wireFollowerSubscriptions(t, h.mat, nil, QueueOptions{MaxAttempts: 3})
	lemmyTestUser(h, danaID, "dana")
	insertPendingFollower(t, h, danaID, "https://lemmy4.test/inbox")
	_, err := h.db.ExecContext(ctx, `UPDATE hosted_communities SET deleted_at = now() WHERE did = $1`, followerTestGroupDID)
	require.NoError(t, err)

	require.NoError(t, subscriptions.Sweep(ctx))

	assert.Equal(t, followerSubscription{State: "pending"}, followerSubscriptionOf(t, h.db, followerTestGroupDID, danaID),
		"dana is left pending")
	assert.Equal(t, "", bridgedDIDOf(t, h.db, danaID), "dana is not minted")
}

// A self-Delete whose subscription record cannot be deleted still deletes
// the account: the event is processed, the identity is tombstoned, and the
// row is left removing for the sweep.
func TestSelfDeleteGoesAheadWhenTheRecordRemovalFails(t *testing.T) {
	w := newGroupFollowWorld(t, true)
	h := w.h
	ctx := context.Background()
	w.wireFollowerSubscriptions(t, h.mat, nil, QueueOptions{MaxAttempts: 3})
	subscribeAlice(t, w)
	_, err := h.db.ExecContext(ctx, `UPDATE group_followers SET subscription_uri = 'not an at-uri'
		WHERE group_did = $1 AND follower_actor_id = $2`, followerTestGroupDID, groupFollowAliceID)
	require.NoError(t, err, "setup: alice's record removal will fail")

	deleteID := "https://lemmy.test/activities/delete/self-1"
	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(w.alice, selfDeleteNamingGroup(deleteID, groupFollowAliceID)))
	h.drain()

	event, err := h.events.GetEvent(ctx, deleteID)
	require.NoError(t, err)
	assert.NotNil(t, event.ProcessedAt, "the self-Delete is processed (error %q)", event.Error)
	actor, err := store.NewBridgedActors(h.db).GetByAPActorID(ctx, groupFollowAliceID)
	require.NoError(t, err)
	assert.Equal(t, store.ConsentStateDeleted, actor.ConsentState, "alice's account is deleted")
	assert.Equal(t, "removing", followerSubscriptionOf(t, h.db, followerTestGroupDID, groupFollowAliceID).State,
		"the record removal is left to the sweep")
}

// An actor deletion that reaches the materializer with a subscribed row
// (a re-Follow restored it after the self-Delete's own removal) deletes the
// record and the row before the account is tombstoned, not in a later sweep.
func TestActorDeletionRemovesASubscriptionRestoredMeanwhile(t *testing.T) {
	w := newGroupFollowWorld(t, true)
	h := w.h
	ctx := context.Background()
	w.wireFollowerSubscriptions(t, h.mat, nil, QueueOptions{MaxAttempts: 3})
	aliceDID, _ := subscribeAlice(t, w)

	require.NoError(t, h.mat.HandleDelete(ctx, groupFollowAliceID))

	assert.Equal(t, 0, groupFollowerRows(t, h.db, followerTestGroupDID, groupFollowAliceID), "alice's row is gone")
	assert.Empty(t, subscriptionRecordsOf(t, h, aliceDID), "alice's record is gone")
}
