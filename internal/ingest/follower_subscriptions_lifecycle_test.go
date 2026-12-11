package ingest

import (
	"context"
	"database/sql"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/store"
)

// Follower subscription limits and removal (chunk 13, batch 2). The crowd
// is many repo-less users on one host, crowd.test, each with its own inbox
// https://crowd.test/u/crowdNNN/inbox.

// serveCrowdFollowers serves count crowd.test Person documents
// (https://crowd.test/u/crowd001 ...), each advertising only its own inbox,
// all signing with one key (RSA keygen per actor would dominate the run).
func serveCrowdFollowers(t *testing.T, h *harness, count int) []*remoteActor {
	t.Helper()
	key, err := ap.GenerateRSAKey()
	require.NoError(t, err)
	crowd := make([]*remoteActor, 0, count)
	for i := 1; i <= count; i++ {
		username := fmt.Sprintf("crowd%03d", i)
		id := "https://crowd.test/u/" + username
		h.serveActorDoc(id, person(id, username, nil), &key.PublicKey)
		crowd = append(crowd, &remoteActor{id: id, key: key})
	}
	return crowd
}

// admitInboxBursts rebuilds the world's user inbox with the per-IP and
// per-signer admission limits raised, so one test can deliver hundreds of
// Follows from the harness's single client address.
func (w *groupFollowWorld) admitInboxBursts() {
	w.rebuildGroupInbox(func(options *InboxOptions) {
		options.IPRatePerSecond = 100000
		options.IPRateBurst = 100000
		options.SignerRatePerSecond = 100000
		options.SignerRateBurst = 100000
	})
}

// crowdMinted counts the crowd.test actors with a Tidepool identity.
func crowdMinted(t *testing.T, db *sql.DB) int {
	t.Helper()
	var count int
	require.NoError(t, db.QueryRowContext(context.Background(),
		`SELECT count(*) FROM bridged_actors WHERE ap_actor_id LIKE 'https://crowd.test/%'`).Scan(&count))
	return count
}

// crowdAcceptInboxes counts the distinct crowd.test inboxes the Group
// enqueued an Accept to.
func crowdAcceptInboxes(t *testing.T, db *sql.DB) int {
	t.Helper()
	var count int
	require.NoError(t, db.QueryRowContext(context.Background(), `
		SELECT count(DISTINCT d.target_inbox) FROM outbound_deliveries d
		JOIN outbound_activities a ON a.activity_id = d.activity_id
		WHERE a.actor_did = $1 AND a.kind = 'Accept' AND d.target_inbox LIKE 'https://crowd.test/%'`,
		"did:plc:gfollowtech00000000000001").Scan(&count))
	return count
}

// crowdSubscriptionStates counts the Group's crowd.test follower rows by
// subscription state.
func crowdSubscriptionStates(t *testing.T, db *sql.DB) map[string]int {
	t.Helper()
	rows, err := db.QueryContext(context.Background(), `
		SELECT subscription_state, count(*) FROM group_followers
		WHERE group_did = $1 AND follower_actor_id LIKE 'https://crowd.test/%'
		GROUP BY subscription_state`, "did:plc:gfollowtech00000000000001")
	require.NoError(t, err, "count crowd.test subscription states")
	defer rows.Close()
	out := map[string]int{}
	for rows.Next() {
		var state string
		var count int
		require.NoError(t, rows.Scan(&state, &count))
		out[state] = count
	}
	require.NoError(t, rows.Err())
	return out
}

// makeInboxEventDue makes activityID's parked retry due now, without
// claiming it.
func makeInboxEventDue(t *testing.T, db *sql.DB, activityID string) {
	t.Helper()
	_, err := db.ExecContext(context.Background(),
		`UPDATE inbox_events SET next_attempt_at = CURRENT_TIMESTAMP - interval '1 second' WHERE activity_id = $1`,
		activityID)
	require.NoError(t, err, "make %s due", activityID)
}

// requireParked requires activityID's inbox event to be waiting (neither
// processed nor failed) with an error containing parkedError.
func requireParked(t *testing.T, h *harness, activityID, parkedError string) {
	t.Helper()
	event, err := h.events.GetEvent(context.Background(), activityID)
	require.NoError(t, err)
	require.Nilf(t, event.ProcessedAt, "setup: %s waits (error %q)", activityID, event.Error)
	require.Nil(t, event.FailedAt, "setup: %s is not failed", activityID)
	require.Contains(t, event.Error, parkedError, "setup: %s is parked on the mint budget", activityID)
}

// B7 (with R1, R3, R6): with a per-host cap of 20 follower mints an hour and
// a PLC budget of 5 writes a minute on one manual clock (clockStart, 21:58),
// 200 repo-less crowd.test users follow the Group and then bob, an unminted
// author, parks on the spent budget. Every follow is accepted; no follower
// mint takes a token while bob is parked; bob takes the next one and his
// comment's announce reaches every follower inbox, pending ones included;
// within the hour exactly 20 crowd.test followers are minted and the rest
// stay pending; the next hour admits more.
func TestFollowerMintsWaitForAParkedAuthorAndAreCappedPerHost(t *testing.T) {
	w := newDirectCommentWorld(t)
	h := w.h
	ctx := context.Background()
	materializer, fixture := newBudgetedMaterializer(t, h)
	subscriptions := w.wireFollowerSubscriptionsCapped(t, materializer, fixture.clock.Now, 20,
		QueueOptions{MaxAttempts: 3, ParkDelay: time.Hour})
	w.admitInboxBursts()
	require.NoError(t, fixture.budget.Wait(ctx), "spend the budget's one free write")

	for _, follower := range serveCrowdFollowers(t, h, 200) {
		require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(follower, w.follow(follower.id)),
			"%s's Follow", follower.id)
	}
	h.drain()
	assert.Equal(t, 200, crowdAcceptInboxes(t, h.db), "every crowd.test Follow is accepted")
	assert.Equal(t, 0, crowdMinted(t, h.db), "no crowd.test follower is minted on the spent budget")

	bob := lemmyTestUser(h, groupFollowBobID, "bob")
	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob,
		lemmyCreateNote(directBobCreateID, groupFollowBobID, directBobNoteID, directPostObjectID, "hello from bob")))
	h.drain()
	requireParked(t, h, directBobCreateID, "DID mint rate exceeded")

	// 22:00: the budget has tokens again, and bob's retry is not yet due.
	fixture.clock.Advance(2 * time.Minute)
	require.NoError(t, subscriptions.Sweep(ctx))
	assert.Empty(t, fixture.plc.recordedPosts(), "no follower mint takes a token while bob is parked")
	assert.Equal(t, 0, crowdMinted(t, h.db), "no crowd.test follower is minted while bob is parked")

	makeInboxEventDue(t, h.db, directBobCreateID)
	h.drain()
	require.Len(t, fixture.plc.recordedPosts(), 1, "bob is minted on the next free token")
	require.NotEmpty(t, bridgedDIDOf(t, h.db, groupFollowBobID), "bob has a Tidepool identity")
	announces := reannouncesOf(t, h.db, directBobCreateID)
	require.Len(t, announces, 1, "the Group announces bob's Create once")
	assert.Len(t, announces[0].Inboxes, 201, "the announce reaches the 200 crowd.test inboxes and frank's")
	assert.Contains(t, announces[0].Inboxes, "https://crowd.test/u/crowd001/inbox")
	assert.Contains(t, announces[0].Inboxes, "https://crowd.test/u/crowd200/inbox")
	assert.Contains(t, announces[0].Inboxes, "https://lemmy2.test/inbox")

	// 22:01 ... 22:25, one sweep a minute: a token is free at every sweep.
	for range 25 {
		fixture.clock.Advance(time.Minute)
		require.NoError(t, subscriptions.Sweep(ctx))
	}
	assert.Equal(t, 20, crowdMinted(t, h.db), "crowd.test gets 20 follower mints in the hour")
	assert.Equal(t, map[string]int{"subscribed": 20, "pending": 180}, crowdSubscriptionStates(t, h.db))

	// 23:25: a new hour.
	fixture.clock.Advance(time.Hour)
	require.NoError(t, subscriptions.Sweep(ctx))
	assert.Greater(t, crowdMinted(t, h.db), 20, "the next hour admits more crowd.test follower mints")
}

// B7 (R1 rows): an author parked on the mint budget holds follower mints
// back however it parked: with its retry due but not yet claimed, and with
// the parked error a PLC 429. Once the author is re-driven and minted, a
// sweep mints the follower.
func TestParkedAuthorHoldsFollowerMintsBack(t *testing.T) {
	const crowdID = "https://crowd.test/u/crowd001"
	rows := []struct {
		name        string
		park        func(t *testing.T, fixture *mintFixture)
		parkedError string
		retryDue    bool
	}{
		{name: "parked on the budget, retry due but unclaimed", retryDue: true,
			parkedError: "DID mint rate exceeded",
			park:        func(*testing.T, *mintFixture) {}},
		{name: "parked on a PLC 429",
			parkedError: "rate limited",
			park: func(t *testing.T, fixture *mintFixture) {
				fixture.clock.Advance(time.Minute)
				fixture.plc.mintRateLimited = true
			}},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			w := newDirectCommentWorld(t)
			h := w.h
			ctx := context.Background()
			materializer, fixture := newBudgetedMaterializer(t, h)
			subscriptions := w.wireFollowerSubscriptionsCapped(t, materializer, fixture.clock.Now, 20,
				QueueOptions{MaxAttempts: 3, ParkDelay: time.Hour})
			require.NoError(t, fixture.budget.Wait(ctx), "spend the budget's one free write")

			crowd := lemmyTestUser(h, crowdID, "crowd001")
			require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(crowd, w.follow(crowdID)))
			h.drain()
			require.Equal(t, "", bridgedDIDOf(t, h.db, crowdID), "setup: crowd001 waits on the spent budget")

			row.park(t, fixture)
			bob := lemmyTestUser(h, groupFollowBobID, "bob")
			require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob,
				lemmyCreateNote(directBobCreateID, groupFollowBobID, directBobNoteID, directPostObjectID, "hello from bob")))
			h.drain()
			requireParked(t, h, directBobCreateID, row.parkedError)
			require.Equal(t, "", bridgedDIDOf(t, h.db, groupFollowBobID), "setup: bob is not minted")
			postsWhileParked := len(fixture.plc.recordedPosts())

			fixture.clock.Advance(2 * time.Minute)
			if row.retryDue {
				makeInboxEventDue(t, h.db, directBobCreateID)
			}
			require.NoError(t, subscriptions.Sweep(ctx))
			assert.Len(t, fixture.plc.recordedPosts(), postsWhileParked, "no follower mint reaches PLC while bob is parked")
			assert.Equal(t, "", bridgedDIDOf(t, h.db, crowdID), "crowd001 is not minted while bob is parked")

			makeInboxEventDue(t, h.db, directBobCreateID)
			h.drain()
			require.NotEmpty(t, bridgedDIDOf(t, h.db, groupFollowBobID), "bob is minted on the next free token")

			fixture.clock.Advance(time.Minute)
			require.NoError(t, subscriptions.Sweep(ctx))
			crowdDID := bridgedDIDOf(t, h.db, crowdID)
			require.NotEmpty(t, crowdDID, "with bob minted, a sweep mints crowd001")
			records := subscriptionRecordsOf(t, h, crowdDID)
			require.Len(t, records, 1, "one subscription record in crowd001's repo")
			assert.Equal(t, followerSubscription{State: "subscribed", FollowerDID: crowdDID, URI: records[0].URI},
				followerSubscriptionOf(t, h.db, "did:plc:gfollowtech00000000000001", crowdID))
		})
	}
}

// selfDeleteNamingGroup is Lemmy's account deletion (a bare Delete whose
// actor and object are the same Person) addressed to the Group.
func selfDeleteNamingGroup(id, actor string) map[string]any {
	return map[string]any{
		"id":     id,
		"type":   "Delete",
		"actor":  actor,
		"object": actor,
		"to":     []any{ap.PublicAudience},
		"cc":     []any{groupFollowActorID},
	}
}

// noBridgePerson is the Person document of a user whose profile withholds
// bridging consent, with the shared inbox /inbox on its own host.
func noBridgePerson(t *testing.T, id, username string) map[string]any {
	t.Helper()
	parsed, err := url.Parse(id)
	require.NoError(t, err)
	return person(id, username, map[string]any{
		"summary":   "<p>#nobridge</p>",
		"endpoints": map[string]any{"sharedInbox": parsed.Scheme + "://" + parsed.Host + "/inbox"},
	})
}

// B8 (with R4, R5): a follower leaves the Group by every exit path: its own
// Delete (whatever its subscription state), consent withdrawn by
// Update{Person} or discovered by a stale profile's re-read during another
// activity, admin removal, and a block of its host. At once its inbox is no
// longer a follower inbox; after one sweep neither its row nor its
// subscription record exists, and a minted identity is kept.
func TestFollowerRemovalDeletesRowAndSubscriptionRecord(t *testing.T) {
	const (
		subscribed = "subscribed"
		pending    = "pending"
		withheld   = "consent_withheld"
	)
	rows := []struct {
		name, actorID, username, inbox, state string
		// synchronous: the act itself removes row and record, before any
		// sweep (only a host block leaves them to the sweep).
		synchronous bool
		act         func(t *testing.T, w *groupFollowWorld, follower *remoteActor, subscriptions *FollowerSubscriptions)
	}{
		{name: "subscribed follower deletes itself", state: subscribed, synchronous: true,
			actorID: "https://lemmy-a.test/u/anna", username: "anna", inbox: "https://lemmy-a.test/inbox",
			act: func(t *testing.T, w *groupFollowWorld, follower *remoteActor, subscriptions *FollowerSubscriptions) {
				require.Equal(t, http.StatusAccepted, w.h.deliverToUserInbox(follower,
					selfDeleteNamingGroup("https://lemmy-a.test/activities/delete/1", follower.id)))
				w.h.drain()
			}},
		{name: "subscribed follower withdraws consent by Update{Person}", state: subscribed, synchronous: true,
			actorID: "https://lemmy-b.test/u/bert", username: "bert", inbox: "https://lemmy-b.test/inbox",
			act: func(t *testing.T, w *groupFollowWorld, follower *remoteActor, subscriptions *FollowerSubscriptions) {
				doc := noBridgePerson(t, follower.id, "bert")
				w.h.serveActorDoc(follower.id, doc, &follower.key.PublicKey)
				require.Equal(t, http.StatusAccepted, w.h.deliverToUserInbox(follower, map[string]any{
					"id":       "https://lemmy-b.test/activities/update/1",
					"type":     "Update",
					"actor":    follower.id,
					"object":   doc,
					"to":       []any{ap.PublicAudience},
					"audience": groupFollowActorID,
				}))
				w.h.drain()
			}},
		{name: "subscribed follower's stale profile is re-read with #nobridge", state: subscribed, synchronous: true,
			actorID: "https://lemmy-c.test/u/cleo", username: "cleo", inbox: "https://lemmy-c.test/inbox",
			act: func(t *testing.T, w *groupFollowWorld, follower *remoteActor, subscriptions *FollowerSubscriptions) {
				w.h.serveActorDoc(follower.id, noBridgePerson(t, follower.id, "cleo"), &follower.key.PublicKey)
				_, err := w.h.db.ExecContext(context.Background(),
					`UPDATE bridged_actors SET profile_synced_at = NULL WHERE ap_actor_id = $1`, follower.id)
				require.NoError(t, err, "make cleo's profile stale")
				require.Equal(t, http.StatusAccepted, w.h.deliverToUserInbox(follower, lemmyCreateNote(
					"https://lemmy-c.test/activities/create/1", follower.id, "https://lemmy-c.test/comment/1",
					directPostObjectID, "hello from cleo")))
				w.h.drain()
			}},
		{name: "subscribed follower removed by the admin", state: subscribed, synchronous: true,
			actorID: "https://lemmy-d.test/u/dora", username: "dora", inbox: "https://lemmy-d.test/inbox",
			act: func(t *testing.T, w *groupFollowWorld, follower *remoteActor, subscriptions *FollowerSubscriptions) {
				options := w.h.adminOptions()
				options.FollowerSubscriptions = subscriptions
				admin, err := NewAdmin(options)
				require.NoError(t, err)
				router := chi.NewRouter()
				admin.Routes(router)
				req := httptest.NewRequest(http.MethodDelete, "https://"+bridgeHost+
					"/admin/groups/did:plc:gfollowtech00000000000001/followers?actor="+
					url.QueryEscape("https://lemmy-d.test/u/dora"), nil)
				req.Header.Set("Authorization", "Bearer "+testAdminToken)
				rec := httptest.NewRecorder()
				router.ServeHTTP(rec, req)
				require.Equal(t, http.StatusNoContent, rec.Code, rec.Body.String())
			}},
		{name: "subscribed follower's host blocked", state: subscribed,
			actorID: "https://lemmy-e.test/u/emil", username: "emil", inbox: "https://lemmy-e.test/inbox",
			act: func(t *testing.T, w *groupFollowWorld, follower *remoteActor, subscriptions *FollowerSubscriptions) {
				blockHost(t, w.h, "lemmy-e.test")
			}},
		{name: "pending unminted follower deletes itself", state: pending, synchronous: true,
			actorID: "https://lemmy-f.test/u/fynn", username: "fynn", inbox: "https://lemmy-f.test/inbox",
			act: func(t *testing.T, w *groupFollowWorld, follower *remoteActor, subscriptions *FollowerSubscriptions) {
				require.Equal(t, http.StatusAccepted, w.h.deliverToUserInbox(follower,
					selfDeleteNamingGroup("https://lemmy-f.test/activities/delete/1", follower.id)))
				w.h.drain()
			}},
		{name: "consent_withheld follower deletes itself", state: withheld, synchronous: true,
			actorID: "https://lemmy-g.test/u/gwen", username: "gwen", inbox: "https://lemmy-g.test/inbox",
			act: func(t *testing.T, w *groupFollowWorld, follower *remoteActor, subscriptions *FollowerSubscriptions) {
				require.Equal(t, http.StatusAccepted, w.h.deliverToUserInbox(follower,
					selfDeleteNamingGroup("https://lemmy-g.test/activities/delete/1", follower.id)))
				w.h.drain()
			}},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			w := newDirectCommentWorld(t)
			h := w.h
			ctx := context.Background()
			var subscriptions *FollowerSubscriptions
			var follower *remoteActor
			switch row.state {
			case pending:
				materializer, fixture := newBudgetedMaterializer(t, h)
				subscriptions = w.wireFollowerSubscriptions(t, materializer, fixture.clock.Now,
					QueueOptions{MaxAttempts: 3, ParkDelay: time.Hour})
				require.NoError(t, fixture.budget.Wait(ctx), "spend the budget's one free write")
				follower = lemmyTestUser(h, row.actorID, row.username)
			case withheld:
				subscriptions = w.wireFollowerSubscriptions(t, h.mat, nil, QueueOptions{MaxAttempts: 3})
				follower = h.newRemoteActor(row.actorID, noBridgePerson(t, row.actorID, row.username))
			default:
				subscriptions = w.wireFollowerSubscriptions(t, h.mat, nil, QueueOptions{MaxAttempts: 3})
				follower = lemmyTestUser(h, row.actorID, row.username)
			}
			require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(follower, w.follow(row.actorID)))
			h.drain()

			followerDID := bridgedDIDOf(t, h.db, row.actorID)
			before := followerSubscriptionOf(t, h.db, "did:plc:gfollowtech00000000000001", row.actorID)
			require.Equal(t, row.state, before.State, "setup: the follower is %s", row.state)
			if row.state == subscribed {
				require.NotEmpty(t, followerDID, "setup: the follower is minted")
				require.Len(t, subscriptionRecordsOf(t, h, followerDID), 1, "setup: the follower's subscription record")
			} else {
				require.Equal(t, "", followerDID, "setup: the follower is not minted")
			}
			followers := store.NewGroupFollowers(h.db)
			isFollower, err := followers.IsFollowerInbox(ctx, "did:plc:gfollowtech00000000000001", row.inbox)
			require.NoError(t, err)
			require.True(t, isFollower, "setup: %s is a follower inbox", row.inbox)

			row.act(t, w, follower, subscriptions)

			isFollower, err = followers.IsFollowerInbox(ctx, "did:plc:gfollowtech00000000000001", row.inbox)
			require.NoError(t, err)
			assert.False(t, isFollower, "%s is no longer a follower inbox", row.inbox)
			if row.synchronous {
				assert.Equal(t, 0, groupFollowerRows(t, h.db, "did:plc:gfollowtech00000000000001", row.actorID),
					"the follower row is gone before any sweep")
				if followerDID != "" {
					assert.Empty(t, subscriptionRecordsOf(t, h, followerDID),
						"the subscription record is gone before any sweep")
				}
			}

			require.NoError(t, subscriptions.Sweep(ctx))
			assert.Equal(t, 0, groupFollowerRows(t, h.db, "did:plc:gfollowtech00000000000001", row.actorID),
				"the follower row is gone")
			if followerDID != "" {
				assert.Empty(t, subscriptionRecordsOf(t, h, followerDID), "the subscription record is gone")
				assert.Equal(t, followerDID, bridgedDIDOf(t, h.db, row.actorID), "the minted identity is kept")
			}
		})
	}
}

// B9: the admin follower listing shows each follower's subscription state:
// alice (who already had a Tidepool repo) subscribed, dana (waiting on the
// spent PLC budget) pending, carol (#nobridge) consent_withheld.
func TestAdminFollowerListingShowsSubscriptionState(t *testing.T) {
	const (
		carolID = "https://lemmy3.test/u/carol"
		danaID  = "https://lemmy4.test/u/dana"
	)
	w := newGroupFollowWorld(t, true)
	h := w.h
	ctx := context.Background()
	_, err := h.mat.EnsureActor(ctx, &ap.Object{ID: groupFollowAliceID})
	require.NoError(t, err, "setup: alice already has a Tidepool identity")
	materializer, fixture := newBudgetedMaterializer(t, h)
	w.wireFollowerSubscriptions(t, materializer, fixture.clock.Now, QueueOptions{MaxAttempts: 3, ParkDelay: time.Hour})
	require.NoError(t, fixture.budget.Wait(ctx), "spend the budget's one free write")

	dana := lemmyTestUser(h, danaID, "dana")
	carol := h.newRemoteActor(carolID, noBridgePerson(t, carolID, "carol"))
	for _, follower := range []*remoteActor{w.alice, dana, carol} {
		require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(follower, w.follow(follower.id)))
	}
	h.drain()

	rec := h.adminRequest(http.MethodGet, "/admin/groups/did:plc:gfollowtech00000000000001/followers", nil)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	entries, ok := decodeJSON(t, rec)["followers"].([]any)
	require.True(t, ok, "the listing carries a followers array: %s", rec.Body.String())
	states := map[string]any{}
	for _, entry := range entries {
		follower, ok := entry.(map[string]any)
		require.True(t, ok)
		actorID, _ := follower["actor_id"].(string)
		states[actorID] = follower["subscription_state"]
	}
	assert.Equal(t, map[string]any{
		"https://lemmy.test/u/alice":  "subscribed",
		"https://lemmy4.test/u/dana":  "pending",
		"https://lemmy3.test/u/carol": "consent_withheld",
	}, states)
}

// B11: alice, with no repo, follows while the PLC budget is spent and waits
// pending. A sweep then mints her, and while her mint's PLC POST is in flight
// (before her subscription record is written) her Undo{Follow} is processed
// and commits. (The Follow's own handling cannot interleave with its Undo:
// both share one inbox ordering key, so the sweep is where the race lives.)
// After that sweep and one more, her repo holds no subscription record and
// no follower row remains; her minted identity may stay.
func TestUndoDuringInFlightSubscribeLeavesNoRecordOrRow(t *testing.T) {
	w := newGroupFollowWorld(t, true)
	h := w.h
	ctx := context.Background()
	materializer, fixture := newBudgetedMaterializer(t, h)
	subscriptions := w.wireFollowerSubscriptions(t, materializer, fixture.clock.Now,
		QueueOptions{MaxAttempts: 3, ParkDelay: time.Hour})
	require.NoError(t, fixture.budget.Wait(ctx), "spend the budget's one free write")

	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(w.alice, w.follow(groupFollowAliceID)))
	h.drain()
	require.Equal(t, followerSubscription{State: "pending"},
		followerSubscriptionOf(t, h.db, "did:plc:gfollowtech00000000000001", "https://lemmy.test/u/alice"),
		"setup: alice waits pending on the spent budget")

	undo := w.undoFollow(groupFollowAliceID, groupFollowAliceID)
	var mu sync.Mutex
	var undoCodes []int
	var hookErrs []error
	fixture.plc.setOnPost(func(string) {
		mu.Lock()
		defer mu.Unlock()
		if len(undoCodes) > 0 {
			return
		}
		code, err := deliverSignedAt(h.inbox.InboxHandler(), groupFollowOrigin, "/ap/inbox", w.alice, undo)
		undoCodes = append(undoCodes, code)
		if err != nil {
			hookErrs = append(hookErrs, err)
		}
		h.drain()
	})

	fixture.clock.Advance(time.Minute)
	require.NoError(t, subscriptions.Sweep(ctx))
	require.NoError(t, subscriptions.Sweep(ctx))

	mu.Lock()
	codes := append([]int(nil), undoCodes...)
	errs := append([]error(nil), hookErrs...)
	mu.Unlock()
	require.Empty(t, errs, "the in-flight Undo delivery")
	require.Equal(t, []int{http.StatusAccepted}, codes, "alice's Undo is delivered once, during her mint")
	undoEvent, err := h.events.GetEvent(ctx, undo["id"].(string))
	require.NoError(t, err)
	require.NotNil(t, undoEvent.ProcessedAt, "alice's Undo is processed (error %q)", undoEvent.Error)
	require.Len(t, fixture.plc.recordedPosts(), 1, "the sweep's mint reached PLC once")

	aliceDID := bridgedDIDOf(t, h.db, groupFollowAliceID)
	require.NotEmpty(t, aliceDID, "alice's identity was minted")
	assert.Empty(t, subscriptionRecordsOf(t, h, aliceDID), "alice's repo holds no subscription record")
	assert.Equal(t, 0, groupFollowerRows(t, h.db, "did:plc:gfollowtech00000000000001", "https://lemmy.test/u/alice"),
		"alice's follower row is gone")
}

// handlesWithHook is a minter handle lookup that runs a one-shot hook at the
// first lookup after it is armed: a point inside a mint after the actor
// document is fetched and before PLC token admission.
type handlesWithHook struct {
	handleChecker
	mu   sync.Mutex
	hook func(handle string)
}

func (a *handlesWithHook) arm(hook func(handle string)) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.hook = hook
}

func (a *handlesWithHook) HandleHolder(ctx context.Context, handle string) (*store.HandleHolder, error) {
	a.mu.Lock()
	hook := a.hook
	a.hook = nil
	a.mu.Unlock()
	if hook != nil {
		hook(handle)
	}
	return a.handleChecker.HandleHolder(ctx, handle)
}

// B12: a sweep starts crowd001's follower mint with a token free and no
// author parked (so it passes the sweep's early checks and fetches the
// document). Between that preparation and token admission, the token is
// spent, bob's Create parks on the mint budget, and the token comes back.
// crowd001 does not take it: no PLC POST, row still pending. Re-driven, bob
// takes the token and is minted.
func TestAuthorParkedDuringFollowerMintPreparationKeepsTheToken(t *testing.T) {
	const crowdID = "https://crowd.test/u/crowd001"
	w := newDirectCommentWorld(t)
	h := w.h
	ctx := context.Background()
	handles := &handlesWithHook{handleChecker: h.actors}
	materializer, fixture := newBudgetedMaterializerOver(t, h, handles)
	subscriptions := w.wireFollowerSubscriptions(t, materializer, fixture.clock.Now,
		QueueOptions{MaxAttempts: 3, ParkDelay: time.Hour})
	require.NoError(t, fixture.budget.Wait(ctx), "spend the budget's one free write")

	crowd := lemmyTestUser(h, crowdID, "crowd001")
	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(crowd, w.follow(crowdID)))
	h.drain()
	require.Equal(t, "pending",
		followerSubscriptionOf(t, h.db, "did:plc:gfollowtech00000000000001", crowdID).State,
		"setup: crowd001 waits pending on the spent budget")
	bob := lemmyTestUser(h, groupFollowBobID, "bob")

	var hookedHandles []string
	handles.arm(func(handle string) {
		hookedHandles = append(hookedHandles, handle)
		require.NoError(t, fixture.budget.Wait(ctx), "spend the free token")
		require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob,
			lemmyCreateNote(directBobCreateID, groupFollowBobID, directBobNoteID, directPostObjectID, "hello from bob")))
		h.drain()
		requireParked(t, h, directBobCreateID, "DID mint rate exceeded")
		fixture.clock.Advance(time.Minute)
	})

	fixture.clock.Advance(time.Minute)
	require.NoError(t, subscriptions.Sweep(ctx))

	require.Len(t, hookedHandles, 1, "setup: the sweep's crowd001 mint reached handle preparation")
	assert.Contains(t, hookedHandles[0], "crowd001", "setup: the hooked mint is crowd001's")
	assert.Empty(t, fixture.plc.recordedPosts(), "crowd001 takes no token while bob is parked")
	assert.Equal(t, "", bridgedDIDOf(t, h.db, crowdID), "crowd001 is not minted")
	assert.Equal(t, followerSubscription{State: "pending"},
		followerSubscriptionOf(t, h.db, "did:plc:gfollowtech00000000000001", crowdID))

	makeInboxEventDue(t, h.db, directBobCreateID)
	h.drain()
	bobDID := bridgedDIDOf(t, h.db, groupFollowBobID)
	require.NotEmpty(t, bobDID, "bob is minted on the free token")
	posts := fixture.plc.recordedPosts()
	require.Len(t, posts, 1, "one PLC POST: bob's mint")
	assert.Equal(t, "/"+bobDID, posts[0].path)
	assert.Equal(t, "", bridgedDIDOf(t, h.db, crowdID), "crowd001 is still not minted")
}
