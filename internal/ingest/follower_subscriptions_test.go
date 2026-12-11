package ingest

import (
	"context"
	"database/sql"
	"log/slog"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/materialize"
	"tidepool/internal/outbound"
	"tidepool/internal/store"
)

// subscriptionCollection is the Coves lexicon a follower's subscription
// record lives under.
const subscriptionCollection = "social.coves.community.subscription"

// wireFollowerSubscriptions builds FollowerSubscriptions over materializer
// (now its per-host window clock, nil for time.Now) and installs it on the
// dispatcher, rebuilt over materializer with queueOptions. Any handler
// wiring already set (the hosted-Group follow wiring) is kept.
func (w *groupFollowWorld) wireFollowerSubscriptions(t *testing.T, materializer *materialize.Materializer,
	now func() time.Time, queueOptions QueueOptions) *FollowerSubscriptions {
	t.Helper()
	return w.wireFollowerSubscriptionsCapped(t, materializer, now, 0, queueOptions)
}

// wireFollowerSubscriptionsCapped is wireFollowerSubscriptions with the
// per-host follower mint cap set to mintsPerHostPerHour (0 for the default).
func (w *groupFollowWorld) wireFollowerSubscriptionsCapped(t *testing.T, materializer *materialize.Materializer,
	now func() time.Time, mintsPerHostPerHour int, queueOptions QueueOptions) *FollowerSubscriptions {
	t.Helper()
	return w.wireFollowerSubscriptionsWith(t, materializer, now, queueOptions, func(options *FollowerSubscriptionOptions) {
		options.MintsPerHostPerHour = mintsPerHostPerHour
	})
}

// wireFollowerSubscriptionsWith is wireFollowerSubscriptions with adjust
// applied to the options. Like production it installs the component as
// materializer's follows-ended hook.
func (w *groupFollowWorld) wireFollowerSubscriptionsWith(t *testing.T, materializer *materialize.Materializer,
	now func() time.Time, queueOptions QueueOptions, adjust func(*FollowerSubscriptionOptions)) *FollowerSubscriptions {
	t.Helper()
	h := w.h
	options := FollowerSubscriptionOptions{
		DB:           h.db,
		Materializer: materializer,
		Repo:         h.manager,
		Now:          now,
		Logger:       slog.New(slog.NewTextHandler(h.logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
	}
	if adjust != nil {
		adjust(&options)
	}
	subscriptions, err := NewFollowerSubscriptions(options)
	require.NoError(t, err)
	require.NotNil(t, subscriptions, "NewFollowerSubscriptions returns the component")
	materializer.SetFollowsEndedHook(subscriptions.AfterFollowsEnded)
	previous := h.handlerExtras
	h.handlerExtras = func(options *HandlerOptions) {
		if previous != nil {
			previous(options)
		}
		options.FollowerSubscriptions = subscriptions
	}
	h.rebuildDispatch(materializer, h.client, queueOptions)
	return subscriptions
}

// followerSubscription is a follower row's subscription columns ("" for NULL).
type followerSubscription struct {
	State, FollowerDID, URI string
}

// followerSubscriptionOf reads (group, follower)'s subscription columns.
func followerSubscriptionOf(t *testing.T, db *sql.DB, groupDID, followerID string) followerSubscription {
	t.Helper()
	var state string
	var did, uri sql.NullString
	require.NoError(t, db.QueryRowContext(context.Background(), `
		SELECT subscription_state, follower_did, subscription_uri FROM group_followers
		WHERE group_did = $1 AND follower_actor_id = $2`, groupDID, followerID).Scan(&state, &did, &uri),
		"read %s's subscription columns", followerID)
	return followerSubscription{State: state, FollowerDID: did.String, URI: uri.String}
}

// subscriptionRecordsOf lists the subscription records in did's Tidepool repo.
func subscriptionRecordsOf(t *testing.T, h *harness, did string) []subscriptionRecord {
	t.Helper()
	var out []subscriptionRecord
	for _, entry := range collectionRecordsOf(t, h, did, subscriptionCollection) {
		subject, _ := entry.Value["subject"].(string)
		createdAt, _ := entry.Value["createdAt"].(string)
		out = append(out, subscriptionRecord{
			URI:       "at://" + did + "/" + subscriptionCollection + "/" + entry.Rkey,
			Subject:   subject,
			CreatedAt: createdAt,
		})
	}
	return out
}

type subscriptionRecord struct {
	URI, Subject, CreatedAt string
}

// groupAcceptDeliveries counts the Group's Accept deliveries to inbox.
func groupAcceptDeliveries(t *testing.T, db *sql.DB, inbox string) (int, error) {
	t.Helper()
	var count int
	err := db.QueryRowContext(context.Background(), `
		SELECT count(*) FROM outbound_deliveries d
		JOIN outbound_activities a ON a.activity_id = d.activity_id
		WHERE a.actor_did = $1 AND a.kind = 'Accept' AND d.target_inbox = $2`,
		"did:plc:gfollowtech00000000000001", inbox).Scan(&count)
	return count, err
}

// newGroupAcceptWorker is the outbound worker production runs, over the
// world's Group signer and follower store.
func newGroupAcceptWorker(t *testing.T, w *groupFollowWorld) *outbound.Worker {
	t.Helper()
	h := w.h
	worker, err := outbound.NewWorker(outbound.WorkerOptions{
		DB:                        h.db,
		Actors:                    store.NewAPActors(h.db),
		Objects:                   store.NewOutboundObjects(h.db),
		Signers:                   w.personas,
		Inboxes:                   outbound.NewInboxResolver(h.client, time.Minute),
		Sender:                    h.client,
		Lease:                     time.Minute,
		HostedCommunities:         w.hosted,
		GroupFollowers:            store.NewGroupFollowers(h.db),
		NativeCommunityFederation: true,
	})
	require.NoError(t, err)
	return worker
}

// B1 (acceptance): a signed Follow from a remote actor with no Tidepool repo
// is accepted, and its Accept is committed before the follower is minted; the
// follower then has a Tidepool identity and exactly one subscription record
// naming the community DID, and the row is subscribed with that record's URI.
func TestFollowOfHostedGroupMintsAndSubscribesTheFollower(t *testing.T) {
	w := newGroupFollowWorld(t, true)
	h := w.h
	materializer, fixture := newBudgetedMaterializer(t, h)
	w.wireFollowerSubscriptions(t, materializer, fixture.clock.Now, QueueOptions{MaxAttempts: 3, ParkDelay: time.Hour})

	// At each PLC submission (a mint), read through the database whether the
	// Group's Accept to alice's inbox is already committed.
	var mu sync.Mutex
	var acceptsAtMint []int
	var hookErrs []error
	fixture.plc.setOnPost(func(string) {
		count, err := groupAcceptDeliveries(t, h.db, "https://lemmy.test/inbox")
		mu.Lock()
		defer mu.Unlock()
		acceptsAtMint = append(acceptsAtMint, count)
		if err != nil {
			hookErrs = append(hookErrs, err)
		}
	})

	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(w.alice, w.follow(groupFollowAliceID)))
	h.drain()

	mu.Lock()
	observed := append([]int(nil), acceptsAtMint...)
	errs := append([]error(nil), hookErrs...)
	mu.Unlock()
	require.Empty(t, errs, "the mint-time Accept read")
	require.Len(t, fixture.plc.recordedPosts(), 1, "alice is minted: one PLC submission")
	assert.Equal(t, []int{1}, observed, "the Accept is committed before alice's mint reaches PLC")

	aliceDID := bridgedDIDOf(t, h.db, groupFollowAliceID)
	require.NotEmpty(t, aliceDID, "alice has a Tidepool identity")
	records := subscriptionRecordsOf(t, h, aliceDID)
	require.Len(t, records, 1, "one subscription record in alice's repo")
	assert.Equal(t, "did:plc:gfollowtech00000000000001", records[0].Subject, "the record names the community DID")
	assert.NotEmpty(t, records[0].CreatedAt, "the record carries createdAt")
	assert.Equal(t, followerSubscription{State: "subscribed", FollowerDID: aliceDID, URI: records[0].URI},
		followerSubscriptionOf(t, h.db, "did:plc:gfollowtech00000000000001", "https://lemmy.test/u/alice"))
}

// B2 (with R7): a follower who already has a Tidepool repo subscribes in that
// repo without a mint, even while the PLC budget is spent and an author's
// event is parked on it; their Undo{Follow} then removes the record and the
// row (after one sweep).
func TestFollowerWithARepoSubscribesWithoutAMintAndUndoRemovesTheRecord(t *testing.T) {
	w := newDirectCommentWorld(t)
	h := w.h
	ctx := context.Background()
	_, err := h.mat.EnsureActor(ctx, &ap.Object{ID: groupFollowAliceID})
	require.NoError(t, err, "setup: alice already has a Tidepool identity")
	aliceDID := bridgedDIDOf(t, h.db, groupFollowAliceID)
	require.NotEmpty(t, aliceDID)

	materializer, fixture := newBudgetedMaterializer(t, h)
	subscriptions := w.wireFollowerSubscriptions(t, materializer, fixture.clock.Now,
		QueueOptions{MaxAttempts: 3, ParkDelay: time.Hour})
	require.NoError(t, fixture.budget.Wait(ctx), "spend the budget's one free write")

	// bob, an unminted author, parks on the spent budget.
	bob := lemmyTestUser(h, groupFollowBobID, "bob")
	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob,
		lemmyCreateNote(directBobCreateID, groupFollowBobID, directBobNoteID, directPostObjectID, "hello from bob")))
	h.drain()
	parked, err := h.events.GetEvent(ctx, directBobCreateID)
	require.NoError(t, err)
	require.Nil(t, parked.ProcessedAt, "setup: bob's Create is parked on the budget")
	require.Contains(t, parked.Error, "DID mint rate exceeded", "setup: bob's Create is parked on the budget")

	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(w.alice, w.follow(groupFollowAliceID)))
	h.drain()

	assert.Empty(t, fixture.plc.recordedPosts(), "no PLC submission: alice is not minted again")
	assert.Equal(t, aliceDID, bridgedDIDOf(t, h.db, groupFollowAliceID), "alice keeps her identity")
	records := subscriptionRecordsOf(t, h, aliceDID)
	require.Len(t, records, 1, "one subscription record in alice's existing repo")
	assert.Equal(t, "did:plc:gfollowtech00000000000001", records[0].Subject)
	assert.Equal(t, followerSubscription{State: "subscribed", FollowerDID: aliceDID, URI: records[0].URI},
		followerSubscriptionOf(t, h.db, "did:plc:gfollowtech00000000000001", "https://lemmy.test/u/alice"))

	require.Equal(t, http.StatusAccepted,
		h.deliverToUserInbox(w.alice, w.undoFollow(groupFollowAliceID, groupFollowAliceID)))
	h.drain()

	// The Undo removes the record itself, before any sweep.
	assert.Equal(t, 0, groupFollowerRows(t, h.db, "did:plc:gfollowtech00000000000001", "https://lemmy.test/u/alice"),
		"alice's follower row is gone")
	assert.Empty(t, subscriptionRecordsOf(t, h, aliceDID), "alice's subscription record is gone")
	require.NoError(t, subscriptions.Sweep(ctx))
	assert.Empty(t, subscriptionRecordsOf(t, h, aliceDID), "no record comes back")
	assert.Equal(t, aliceDID, bridgedDIDOf(t, h.db, groupFollowAliceID), "alice's identity is kept")
}

// B3 (with R6): a follower whose profile carries #nobridge is accepted and
// fanned out to, but is consent_withheld: never minted (not by a sweep
// either) and without a subscription record.
func TestNoBridgeFollowerIsAcceptedAndFannedOutButNotSubscribed(t *testing.T) {
	const carolID = "https://lemmy3.test/u/carol"
	w := newDirectCommentWorld(t)
	h := w.h
	ctx := context.Background()
	subscriptions := w.wireFollowerSubscriptions(t, h.mat, nil, QueueOptions{MaxAttempts: 3})
	carol := h.newRemoteActor(carolID, person(carolID, "carol", map[string]any{
		"summary":   "<p>#nobridge</p>",
		"endpoints": map[string]any{"sharedInbox": "https://lemmy3.test/inbox"},
	}))

	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(carol, w.follow(carolID)))
	h.drain()

	accepts, err := groupAcceptDeliveries(t, h.db, "https://lemmy3.test/inbox")
	require.NoError(t, err)
	assert.Equal(t, 1, accepts, "carol's Follow is accepted")
	assert.Equal(t, followerSubscription{State: "consent_withheld"},
		followerSubscriptionOf(t, h.db, "did:plc:gfollowtech00000000000001", carolID))
	assert.Equal(t, "", bridgedDIDOf(t, h.db, carolID), "carol is not minted")

	// The Group's fan-out (its Announce of bob's direct comment) reaches carol.
	createBobComment(t, w)
	announces := reannouncesOf(t, h.db, directBobCreateID)
	require.Len(t, announces, 1, "the Group announces bob's Create once")
	assert.Contains(t, announces[0].Inboxes, "https://lemmy3.test/inbox", "carol's inbox is fanned out to")

	require.NoError(t, subscriptions.Sweep(ctx))
	assert.Equal(t, "", bridgedDIDOf(t, h.db, carolID), "a sweep does not mint carol")
	assert.Equal(t, followerSubscription{State: "consent_withheld"},
		followerSubscriptionOf(t, h.db, "did:plc:gfollowtech00000000000001", carolID))
}

// B4 (with R6, R8): with the PLC budget spent, a follower who needs minting
// still gets the Accept delivered and the Follow is processed once; the row
// waits pending with nothing submitted to PLC; once the budget returns, a
// sweep mints the follower and writes one record, and a second sweep adds
// nothing.
func TestFollowerMintWaitsForThePLCBudgetWithoutHoldingTheAccept(t *testing.T) {
	w := newGroupFollowWorld(t, true)
	h := w.h
	ctx := context.Background()
	inbox := w.serveVerifyingInbox(t)
	materializer, fixture := newBudgetedMaterializer(t, h)
	subscriptions := w.wireFollowerSubscriptions(t, materializer, fixture.clock.Now,
		QueueOptions{MaxAttempts: 3, ParkDelay: time.Hour})
	require.NoError(t, fixture.budget.Wait(ctx), "spend the budget's one free write")

	follow := w.follow(groupFollowAliceID)
	followID := follow["id"].(string)
	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(w.alice, follow))
	h.drain()
	drainDeliveries(t, ctx, newGroupAcceptWorker(t, w))

	inbox.mu.Lock()
	bodies := append([]map[string]any(nil), inbox.bodies...)
	inbox.mu.Unlock()
	require.Len(t, bodies, 1, "the Accept reaches alice's inbox while the budget is spent")
	assert.Equal(t, "Accept", bodies[0]["type"])

	event, err := h.events.GetEvent(ctx, followID)
	require.NoError(t, err)
	assert.NotNil(t, event.ProcessedAt, "alice's Follow is processed (error %q)", event.Error)
	assert.Nil(t, event.FailedAt, "alice's Follow is not failed")
	assert.Equal(t, 1, event.Attempts, "alice's Follow is processed once")
	assert.Empty(t, fixture.plc.recordedPosts(), "nothing is submitted to PLC while the budget is spent")
	assert.Equal(t, "", bridgedDIDOf(t, h.db, groupFollowAliceID), "alice is not minted yet")
	assert.Equal(t, followerSubscription{State: "pending"},
		followerSubscriptionOf(t, h.db, "did:plc:gfollowtech00000000000001", "https://lemmy.test/u/alice"))

	fixture.clock.Advance(time.Minute)
	require.NoError(t, subscriptions.Sweep(ctx))

	require.Len(t, fixture.plc.recordedPosts(), 1, "the sweep mints alice once the budget returns")
	aliceDID := bridgedDIDOf(t, h.db, groupFollowAliceID)
	require.NotEmpty(t, aliceDID)
	records := subscriptionRecordsOf(t, h, aliceDID)
	require.Len(t, records, 1, "one subscription record in alice's new repo")
	assert.Equal(t, "did:plc:gfollowtech00000000000001", records[0].Subject)
	assert.Equal(t, followerSubscription{State: "subscribed", FollowerDID: aliceDID, URI: records[0].URI},
		followerSubscriptionOf(t, h.db, "did:plc:gfollowtech00000000000001", "https://lemmy.test/u/alice"))

	require.NoError(t, subscriptions.Sweep(ctx))
	assert.Len(t, fixture.plc.recordedPosts(), 1, "a second sweep submits nothing")
	assert.Len(t, subscriptionRecordsOf(t, h, aliceDID), 1, "a second sweep writes no record")
}

// B5: a subscription record write that fails leaves the follower pending; the
// sweep writes the record and marks the row subscribed, with one record in
// the repo.
func TestFailedSubscriptionWriteIsRetriedBySweep(t *testing.T) {
	w := newGroupFollowWorld(t, true)
	h := w.h
	ctx := context.Background()
	subscriptions := w.wireFollowerSubscriptions(t, h.mat, nil, QueueOptions{MaxAttempts: 3})
	drop := installFaultTrigger(t, h, "follower_subscription_test_fail_write", "firehose_events", "INSERT",
		`NEW.ops::text LIKE '%social.coves.community.subscription%'`,
		"RAISE EXCEPTION 'injected subscription record write failure'")

	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(w.alice, w.follow(groupFollowAliceID)))
	h.drain()

	aliceDID := bridgedDIDOf(t, h.db, groupFollowAliceID)
	assert.Empty(t, subscriptionRecordsOf(t, h, aliceDID), "no record while the write fails")
	assert.Equal(t, "pending",
		followerSubscriptionOf(t, h.db, "did:plc:gfollowtech00000000000001", "https://lemmy.test/u/alice").State)

	drop()
	require.NoError(t, subscriptions.Sweep(ctx))

	aliceDID = bridgedDIDOf(t, h.db, groupFollowAliceID)
	require.NotEmpty(t, aliceDID, "alice has a Tidepool identity")
	records := subscriptionRecordsOf(t, h, aliceDID)
	require.Len(t, records, 1, "one subscription record in alice's repo")
	assert.Equal(t, "did:plc:gfollowtech00000000000001", records[0].Subject)
	assert.Equal(t, followerSubscription{State: "subscribed", FollowerDID: aliceDID, URI: records[0].URI},
		followerSubscriptionOf(t, h.db, "did:plc:gfollowtech00000000000001", "https://lemmy.test/u/alice"))
}
