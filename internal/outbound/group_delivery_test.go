package outbound

import (
	"context"
	"database/sql"
	"encoding/json"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/identity"
	"tidepool/internal/personas"
	"tidepool/internal/store"
	"tidepool/internal/testutil"
)

// Chunk 04 batch 2: Group-signed deliveries (the Accept{Follow} a hosted Group
// sends its followers). Every delivery here is enqueued through the production
// EnqueueGroupDelivery, so its ordering key and kill-switch community come from
// production; the Groups are real (minted by personas with sealed keys) and the
// worker signs with the real personas Service.

const (
	gdGroupOneDID     = "did:plc:gdgroupone000000000000000"
	gdGroupOneActorID = "https://coves.social/ap/actor/did:plc:gdgroupone000000000000000"
	gdGroupTwoDID     = "did:plc:gdgrouptwo000000000000000"
	gdGroupTwoActorID = "https://coves.social/ap/actor/did:plc:gdgrouptwo000000000000000"

	gdAliceID    = "https://a.test/u/alice"
	gdAliceInbox = "https://a.test/inbox"
	gdBobID      = "https://b.test/u/bob"
	gdBobInbox   = "https://b.test/inbox"
)

// groupDeliveryHarness is a database with two federating Groups, a personas
// Service that signs as them, and the production Enqueuer.
type groupDeliveryHarness struct {
	conn      *sql.DB
	personas  *personas.Service
	hosted    store.HostedCommunities
	followers store.GroupFollowers
	enqueuer  *Enqueuer
}

func newGroupDeliveryHarness(t *testing.T) *groupDeliveryHarness {
	t.Helper()
	conn := testutil.DB(t)
	testutil.Truncate(t, conn,
		"outbound_deliveries", "outbound_activities", "outbound_objects",
		"ap_actors", "federation_prefs", "hosted_communities")
	// Host contact state (chunk 18) lives on instances rows.
	testutil.TruncateIfExists(t, conn, "group_followers", "instances")

	custodian, err := identity.NewCustodian(outKEK)
	require.NoError(t, err)
	svc, err := personas.New(personas.Options{
		DB:                        conn,
		Custodian:                 custodian,
		UserOrigin:                outUserOrigin,
		NativeCommunityFederation: true,
	})
	require.NoError(t, err)

	followers := store.NewGroupFollowers(conn)
	require.NotNil(t, followers, "store.NewGroupFollowers returns a GroupFollowers")

	h := &groupDeliveryHarness{
		conn:      conn,
		personas:  svc,
		hosted:    store.NewHostedCommunities(conn),
		followers: followers,
		enqueuer:  newTestEnqueuer(t, conn, nil),
	}
	h.mintGroup(t, gdGroupOneDID, "gdone", gdGroupOneActorID)
	h.mintGroup(t, gdGroupTwoDID, "gdtwo", gdGroupTwoActorID)
	return h
}

// mintGroup mints a Group with a real sealed key and stores its hosted
// community as public, so it federates.
func (h *groupDeliveryHarness) mintGroup(t *testing.T, did, name, wantActorID string) {
	t.Helper()
	ctx := context.Background()
	actor, err := h.personas.CreateGroupForCommunity(ctx, did, name)
	require.NoError(t, err)
	require.Equal(t, wantActorID, actor.ActorID)
	require.NoError(t, h.hosted.Upsert(ctx, store.HostedCommunity{
		DID:        did,
		ActorID:    actor.ActorID,
		Name:       name,
		Handle:     "c-" + name + ".coves.social",
		Visibility: "public",
	}))
	_, err = h.hosted.GetFederating(ctx, did, true)
	require.NoError(t, err, "the Group federates before its Accept is enqueued")
}

func (h *groupDeliveryHarness) follow(t *testing.T, groupDID, followerID, followerInbox string) {
	t.Helper()
	require.NoError(t, h.followers.Upsert(context.Background(), store.GroupFollower{
		GroupDID:        groupDID,
		FollowerActorID: followerID,
		FollowerInbox:   followerInbox,
		State:           "accepted",
	}))
}

// followShared records followerID as an accepted follower of groupDID whose
// stored inbox is its host's shared inbox.
func (h *groupDeliveryHarness) followShared(t *testing.T, groupDID, followerID, sharedInbox string) {
	t.Helper()
	require.NoError(t, h.followers.Upsert(context.Background(), store.GroupFollower{
		GroupDID:            groupDID,
		FollowerActorID:     followerID,
		FollowerInbox:       sharedInbox,
		FollowerInboxShared: true,
		State:               "accepted",
	}))
}

// enqueueAccept enqueues the Group's Accept of followerID's Follow to inbox
// through the production EnqueueGroupDelivery, and returns the Accept's id.
func (h *groupDeliveryHarness) enqueueAccept(t *testing.T, groupDID, groupActorID, acceptID, followerID, inbox string) string {
	t.Helper()
	ctx := context.Background()
	tx, err := h.conn.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	require.NoError(t, h.enqueuer.EnqueueGroupDelivery(ctx, tx, groupDID, groupActorID,
		groupAccept(groupActorID, acceptID, followerID), []string{inbox}))
	require.NoError(t, tx.Commit())
	return acceptID
}

// groupAccept is the Group's Accept of followerID's Follow.
func groupAccept(groupActorID, acceptID, followerID string) *ap.Object {
	return &ap.Object{
		Context: json.RawMessage(`"https://www.w3.org/ns/activitystreams"`),
		ID:      acceptID,
		Type:    ap.TypeAccept,
		Actor:   &ap.Object{ID: groupActorID},
		To:      ap.Audience{followerID},
		Object: &ap.Object{
			ID:     followerID + "/follow/1",
			Type:   ap.TypeFollow,
			Actor:  &ap.Object{ID: followerID},
			Object: &ap.Object{ID: groupActorID},
		},
	}
}

func (h *groupDeliveryHarness) delivery(t *testing.T, acceptID, inbox string) *store.OutboundDelivery {
	t.Helper()
	d, err := store.NewOutboundDeliveries(h.conn).Get(context.Background(), acceptID, inbox)
	require.NoError(t, err, "the Accept to %s was enqueued", inbox)
	require.NotNil(t, d)
	return d
}

func (h *groupDeliveryHarness) worker(t *testing.T, sender ActivitySender, opts func(*WorkerOptions)) *Worker {
	t.Helper()
	return newWorker(t, h.conn, sender, func(o *WorkerOptions) {
		o.Signers = h.personas
		o.HostedCommunities = h.hosted
		o.GroupFollowers = h.followers
		o.NativeCommunityFederation = true
		o.MaxAttempts = 8
		o.BackoffBase = time.Hour
		if opts != nil {
			opts(o)
		}
	})
}

// postedIDs is the activity id of every POST the sender got, in order.
func postedIDs(t *testing.T, sender *fakeSender) []string {
	t.Helper()
	sender.mu.Lock()
	defer sender.mu.Unlock()
	ids := []string{}
	for _, p := range sender.posts {
		var activity struct {
			ID string `json:"id"`
		}
		require.NoError(t, json.Unmarshal(p.payload, &activity))
		ids = append(ids, activity.ID)
	}
	return ids
}

// failingFor answers 500 to every POST of the listed activity ids.
func failingFor(ids ...string) *fakeSender {
	failing := map[string]bool{}
	for _, id := range ids {
		failing[id] = true
	}
	sender := &fakeSender{}
	sender.respond = func(callNo int, inbox string) error {
		sender.mu.Lock()
		payload := sender.posts[callNo-1].payload
		sender.mu.Unlock()
		var activity struct {
			ID string `json:"id"`
		}
		_ = json.Unmarshal(payload, &activity)
		if failing[activity.ID] {
			return ap.HTTPError{URL: inbox, StatusCode: http.StatusInternalServerError}
		}
		return nil
	}
	return sender
}

// O1: a Group that stops federating after its Accept was enqueued has the
// delivery cancelled at claim, labelled group_not_federating, and nothing sent.
func TestGroupDelivery_CancelledWhenGroupStopsFederating(t *testing.T) {
	for _, tc := range []struct {
		name      string
		stop      func(t *testing.T, h *groupDeliveryHarness)
		switchOff bool
	}{
		{name: "frozen", stop: func(t *testing.T, h *groupDeliveryHarness) {
			frozenAt := time.Now()
			require.NoError(t, h.hosted.SetFrozen(context.Background(), gdGroupOneDID, &frozenAt))
		}},
		{name: "removed", stop: func(t *testing.T, h *groupDeliveryHarness) {
			require.NoError(t, h.hosted.SetVisibilityFrozenAndStatusRemoved(
				context.Background(), gdGroupOneDID, "public", nil, true))
		}},
		{name: "native federation switch off", switchOff: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newGroupDeliveryHarness(t)
			h.follow(t, gdGroupOneDID, gdAliceID, gdAliceInbox)
			id := h.enqueueAccept(t, gdGroupOneDID, gdGroupOneActorID,
				"https://coves.social/ap/activity/accept-1", gdAliceID, gdAliceInbox)
			if tc.stop != nil {
				tc.stop(t, h)
			}

			sender := &fakeSender{}
			w := h.worker(t, sender, func(o *WorkerOptions) { o.NativeCommunityFederation = !tc.switchOff })
			worked, err := w.DeliverNext(context.Background())
			require.NoError(t, err)
			require.True(t, worked)

			d := h.delivery(t, id, gdAliceInbox)
			assert.Equal(t, store.DeliveryStateCancelled, d.State)
			assert.Equal(t, "group_not_federating", d.LastErrorClass)
			assert.Zero(t, sender.count(), "nothing reaches the inbox")
			assert.Equal(t, 0, h.followerRows(t, gdGroupOneDID, gdAliceID),
				"alice never got an Accept, so she is not kept as a follower")
		})
	}
}

// followerRows counts group_followers rows for (group, follower).
func (h *groupDeliveryHarness) followerRows(t *testing.T, groupDID, followerID string) int {
	t.Helper()
	var count int
	require.NoError(t, h.conn.QueryRowContext(context.Background(), `
		SELECT count(*) FROM group_followers WHERE group_did = $1 AND follower_actor_id = $2`,
		groupDID, followerID).Scan(&count))
	return count
}

// O1b: a cancelled Accept of a repeated Follow leaves a follower whose earlier
// Accept was delivered: the peer holds that subscription as accepted.
func TestGroupDelivery_CancelKeepsAFollowerAlreadyAccepted(t *testing.T) {
	ctx := context.Background()
	h := newGroupDeliveryHarness(t)
	h.follow(t, gdGroupOneDID, gdAliceID, gdAliceInbox)
	first := h.enqueueAccept(t, gdGroupOneDID, gdGroupOneActorID,
		"https://coves.social/ap/activity/accept-1", gdAliceID, gdAliceInbox)
	sender := &fakeSender{}
	w := h.worker(t, sender, nil)
	drainWorker(t, ctx, w)
	require.Equal(t, store.DeliveryStateDelivered, h.delivery(t, first, gdAliceInbox).State)

	// alice follows again; the Group freezes before the second Accept goes.
	h.follow(t, gdGroupOneDID, gdAliceID, gdAliceInbox)
	second := h.enqueueAccept(t, gdGroupOneDID, gdGroupOneActorID,
		"https://coves.social/ap/activity/accept-2", gdAliceID, gdAliceInbox)
	frozenAt := time.Now()
	require.NoError(t, h.hosted.SetFrozen(ctx, gdGroupOneDID, &frozenAt))
	drainWorker(t, ctx, w)

	d := h.delivery(t, second, gdAliceInbox)
	assert.Equal(t, store.DeliveryStateCancelled, d.State)
	assert.Equal(t, "group_not_federating", d.LastErrorClass)
	assert.Equal(t, 1, h.followerRows(t, gdGroupOneDID, gdAliceID),
		"alice's earlier Accept was delivered, so she stays a follower")
	assert.Equal(t, 1, sender.count(), "only the first Accept was sent")
}

// O5: a Group delivery answered 410 is not re-resolved: its inbox is the
// follower's recorded inbox, and any other inbox would skip the follower
// check. The delivery is released inbox_gone after its one POST.
func TestGroupDelivery_GoneInboxIsNotReresolved(t *testing.T) {
	h := newGroupDeliveryHarness(t)
	h.follow(t, gdGroupOneDID, gdAliceID, gdAliceInbox)
	id := h.enqueueAccept(t, gdGroupOneDID, gdGroupOneActorID,
		"https://coves.social/ap/activity/accept-1", gdAliceID, gdAliceInbox)

	resolver := &rotatingResolver{normal: gdAliceInbox, fresh: "https://a.test/inbox-v2"}
	sender := &fakeSender{respond: func(_ int, inbox string) error {
		return ap.HTTPError{URL: inbox, StatusCode: http.StatusGone}
	}}
	w := h.worker(t, sender, func(o *WorkerOptions) { o.Inboxes = resolver })
	worked, err := w.DeliverNext(context.Background())
	require.NoError(t, err)
	require.True(t, worked)

	assert.Zero(t, resolver.freshCalls, "the Group delivery's inbox is never re-resolved")
	d := h.delivery(t, id, gdAliceInbox)
	assert.Equal(t, store.DeliveryClassInboxGone, d.LastErrorClass)
	assert.Equal(t, 1, sender.count(), "exactly one POST, to the follower's inbox")
}

// O2: Group deliveries are ordered per (Group, target inbox): a stuck inbox
// holds only that Group's later deliveries to that same inbox.
func TestGroupDelivery_OrderedPerGroupAndInbox(t *testing.T) {
	type enqueue struct {
		groupDID, groupActorID, acceptID, followerID, inbox string
	}
	const (
		g1ToAlice      = "https://coves.social/ap/activity/g1-alice-1"
		g1ToAliceLater = "https://coves.social/ap/activity/g1-alice-2"
		g1ToBob        = "https://coves.social/ap/activity/g1-bob-1"
		g2ToAlice      = "https://coves.social/ap/activity/g2-alice-1"
	)
	for _, tc := range []struct {
		name       string
		follows    [][3]string // group DID, follower id, follower inbox
		enqueues   []enqueue
		failing    []string // answered 500
		backingOff []string // next_attempt_at set an hour ahead before the worker runs
		retryDue   bool     // after the first drain, make every failed delivery due and drain again
		wantStates map[string]store.DeliveryState
		wantPosted []string
	}{
		{
			name: "a failing follower inbox does not hold the same Group's delivery to another inbox",
			follows: [][3]string{
				{gdGroupOneDID, gdAliceID, gdAliceInbox},
				{gdGroupOneDID, gdBobID, gdBobInbox},
			},
			enqueues: []enqueue{
				{gdGroupOneDID, gdGroupOneActorID, g1ToAlice, gdAliceID, gdAliceInbox},
				{gdGroupOneDID, gdGroupOneActorID, g1ToBob, gdBobID, gdBobInbox},
			},
			failing: []string{g1ToAlice},
			wantStates: map[string]store.DeliveryState{
				g1ToAlice: store.DeliveryStatePending,
				g1ToBob:   store.DeliveryStateDelivered,
			},
			wantPosted: []string{g1ToAlice, g1ToBob},
		},
		{
			name: "a failing delivery holds the same Group's later delivery to the same inbox",
			follows: [][3]string{
				{gdGroupOneDID, gdAliceID, gdAliceInbox},
			},
			enqueues: []enqueue{
				{gdGroupOneDID, gdGroupOneActorID, g1ToAlice, gdAliceID, gdAliceInbox},
				{gdGroupOneDID, gdGroupOneActorID, g1ToAliceLater, gdAliceID, gdAliceInbox},
			},
			failing:  []string{g1ToAlice},
			retryDue: true,
			wantStates: map[string]store.DeliveryState{
				g1ToAlice:      store.DeliveryStatePending,
				g1ToAliceLater: store.DeliveryStatePending,
			},
			wantPosted: []string{g1ToAlice, g1ToAlice},
		},
		{
			name: "one Group backing off to an inbox does not hold another Group's delivery to it",
			follows: [][3]string{
				{gdGroupOneDID, gdAliceID, gdAliceInbox},
				{gdGroupTwoDID, gdAliceID, gdAliceInbox},
			},
			enqueues: []enqueue{
				{gdGroupOneDID, gdGroupOneActorID, g1ToAlice, gdAliceID, gdAliceInbox},
				{gdGroupTwoDID, gdGroupTwoActorID, g2ToAlice, gdAliceID, gdAliceInbox},
			},
			backingOff: []string{g1ToAlice},
			wantStates: map[string]store.DeliveryState{
				g1ToAlice: store.DeliveryStatePending,
				g2ToAlice: store.DeliveryStateDelivered,
			},
			wantPosted: []string{g2ToAlice},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			h := newGroupDeliveryHarness(t)
			for _, f := range tc.follows {
				h.follow(t, f[0], f[1], f[2])
			}
			inboxOf := map[string]string{}
			for _, e := range tc.enqueues {
				h.enqueueAccept(t, e.groupDID, e.groupActorID, e.acceptID, e.followerID, e.inbox)
				inboxOf[e.acceptID] = e.inbox
			}
			for _, id := range tc.backingOff {
				_, err := h.conn.ExecContext(ctx,
					`UPDATE outbound_deliveries SET next_attempt_at = now() + interval '1 hour' WHERE activity_id = $1`, id)
				require.NoError(t, err)
			}

			sender := failingFor(tc.failing...)
			w := h.worker(t, sender, nil)
			drainWorker(t, ctx, w)
			if tc.retryDue {
				for _, id := range tc.failing {
					_, err := h.conn.ExecContext(ctx,
						`UPDATE outbound_deliveries SET next_attempt_at = now() - interval '1 second' WHERE activity_id = $1`, id)
					require.NoError(t, err)
				}
				drainWorker(t, ctx, w)
			}

			for id, want := range tc.wantStates {
				assert.Equal(t, want, h.delivery(t, id, inboxOf[id]).State, id)
			}
			assert.ElementsMatch(t, tc.wantPosted, postedIDs(t, sender))
		})
	}
}

// O3: the kill switches cover Group deliveries, the per-community switch keyed
// by the Group's actor id: the Accept is parked, not sent, not poisoned.
// Under the global OUTBOUND_DISABLED emergency stop the worker claims
// nothing at all (design note D9): the Accept is left as it was queued.
func TestGroupDelivery_KillSwitchesPark(t *testing.T) {
	for _, tc := range []struct {
		name     string
		switches func() *ConfigSwitches
		// claimed: the worker claims the Accept and parks it.
		claimed   bool
		wantClass string
	}{
		{name: "per-community switch on the Group actor id", switches: func() *ConfigSwitches {
			s := &ConfigSwitches{}
			s.SetDisabledSets(nil, map[string]struct{}{gdGroupOneActorID: {}})
			return s
		}, claimed: true, wantClass: "switch_parked"},
		{name: "global switch", switches: func() *ConfigSwitches {
			return &ConfigSwitches{Disabled: true}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newGroupDeliveryHarness(t)
			h.follow(t, gdGroupOneDID, gdAliceID, gdAliceInbox)
			id := h.enqueueAccept(t, gdGroupOneDID, gdGroupOneActorID,
				"https://coves.social/ap/activity/accept-1", gdAliceID, gdAliceInbox)

			sender := &fakeSender{}
			w := h.worker(t, sender, func(o *WorkerOptions) { o.Switches = tc.switches() })
			worked, err := w.DeliverNext(context.Background())
			require.NoError(t, err)
			assert.Equal(t, tc.claimed, worked, "claimed")

			d := h.delivery(t, id, gdAliceInbox)
			assert.Equal(t, store.DeliveryStatePending, d.State, "parked, not poisoned or cancelled")
			assert.Equal(t, tc.wantClass, d.LastErrorClass)
			if !tc.claimed {
				assert.Zero(t, d.Attempts, "nothing claimed: no attempt spent")
			}
			assert.Zero(t, sender.count(), "nothing is sent")
		})
	}
}

// O4: a Group-signed delivery goes only to an inbox that follows that Group;
// any other inbox, even one on the Group's own authority, is poisoned
// cross_authority with nothing sent. The follower row proves the same setup
// delivers.
func TestGroupDelivery_OnlyFollowerInboxesAreExempt(t *testing.T) {
	for _, tc := range []struct {
		name      string
		follows   [][3]string // group DID, follower id, follower inbox
		inbox     string
		wantState store.DeliveryState
		wantClass string
		wantSent  int
	}{
		{
			name:      "remote inbox with no follower row",
			inbox:     gdAliceInbox,
			wantState: store.DeliveryStatePoisoned,
			wantClass: "cross_authority",
		},
		{
			name:      "inbox that follows a different Group",
			follows:   [][3]string{{gdGroupTwoDID, gdAliceID, gdAliceInbox}},
			inbox:     gdAliceInbox,
			wantState: store.DeliveryStatePoisoned,
			wantClass: "cross_authority",
		},
		{
			name:      "inbox on the Group's own authority with no follower row",
			inbox:     "https://coves.social/inbox",
			wantState: store.DeliveryStatePoisoned,
			wantClass: "cross_authority",
		},
		{
			name:      "follower inbox is delivered",
			follows:   [][3]string{{gdGroupOneDID, gdAliceID, gdAliceInbox}},
			inbox:     gdAliceInbox,
			wantState: store.DeliveryStateDelivered,
			wantSent:  1,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newGroupDeliveryHarness(t)
			for _, f := range tc.follows {
				h.follow(t, f[0], f[1], f[2])
			}
			id := h.enqueueAccept(t, gdGroupOneDID, gdGroupOneActorID,
				"https://coves.social/ap/activity/accept-1", gdAliceID, tc.inbox)

			sender := &fakeSender{}
			w := h.worker(t, sender, nil)
			worked, err := w.DeliverNext(context.Background())
			require.NoError(t, err)
			require.True(t, worked)

			d := h.delivery(t, id, tc.inbox)
			assert.Equal(t, tc.wantState, d.State)
			assert.Equal(t, tc.wantClass, d.LastErrorClass)
			assert.Equal(t, tc.wantSent, sender.count())
		})
	}
}

// raceHostedCommunities runs between once after the worker's first federation
// check returns, before the worker acts on what it read.
type raceHostedCommunities struct {
	store.HostedCommunities
	between func()
	fired   bool
}

func (r *raceHostedCommunities) GetFederating(ctx context.Context, did string, switchOn bool) (*store.HostedCommunity, error) {
	community, err := r.HostedCommunities.GetFederating(ctx, did, switchOn)
	if !r.fired {
		r.fired = true
		r.between()
	}
	return community, err
}

// O1c: the worker reads the Group frozen, then the Group resumes and the same
// follower's new Follow commits before the cleanup. The cleanup rechecks under
// the community lock, cancels nothing and deletes nothing: the new Accept is
// delivered and the follower row stays.
func TestGroupDelivery_CancelRechecksFederationBeforeCleanup(t *testing.T) {
	ctx := context.Background()
	h := newGroupDeliveryHarness(t)
	h.follow(t, gdGroupOneDID, gdAliceID, gdAliceInbox)
	h.enqueueAccept(t, gdGroupOneDID, gdGroupOneActorID,
		"https://coves.social/ap/activity/accept-1", gdAliceID, gdAliceInbox)
	frozenAt := time.Now()
	require.NoError(t, h.hosted.SetFrozen(ctx, gdGroupOneDID, &frozenAt))

	var second string
	racing := &raceHostedCommunities{HostedCommunities: h.hosted, between: func() {
		require.NoError(t, h.hosted.SetFrozen(ctx, gdGroupOneDID, nil))
		h.follow(t, gdGroupOneDID, gdAliceID, gdAliceInbox)
		second = h.enqueueAccept(t, gdGroupOneDID, gdGroupOneActorID,
			"https://coves.social/ap/activity/accept-2", gdAliceID, gdAliceInbox)
	}}
	sender := &fakeSender{}
	w := h.worker(t, sender, func(o *WorkerOptions) { o.HostedCommunities = racing })
	drainWorker(t, ctx, w)

	require.True(t, racing.fired)
	assert.Equal(t, store.DeliveryStateDelivered, h.delivery(t, second, gdAliceInbox).State,
		"the new Follow's Accept is delivered")
	assert.Equal(t, 1, h.followerRows(t, gdGroupOneDID, gdAliceID), "alice stays a follower")
}

// O1d: when the Group is frozen again by the cleanup, the cancelled Accept's
// cleanup leaves the follower row to the newer Accept still pending; that
// Accept's own cancel removes it.
func TestGroupDelivery_CancelLeavesRowToAPendingNewerAccept(t *testing.T) {
	ctx := context.Background()
	h := newGroupDeliveryHarness(t)
	h.follow(t, gdGroupOneDID, gdAliceID, gdAliceInbox)
	first := h.enqueueAccept(t, gdGroupOneDID, gdGroupOneActorID,
		"https://coves.social/ap/activity/accept-1", gdAliceID, gdAliceInbox)
	frozenAt := time.Now()
	require.NoError(t, h.hosted.SetFrozen(ctx, gdGroupOneDID, &frozenAt))

	var second string
	racing := &raceHostedCommunities{HostedCommunities: h.hosted, between: func() {
		require.NoError(t, h.hosted.SetFrozen(ctx, gdGroupOneDID, nil))
		h.follow(t, gdGroupOneDID, gdAliceID, gdAliceInbox)
		second = h.enqueueAccept(t, gdGroupOneDID, gdGroupOneActorID,
			"https://coves.social/ap/activity/accept-2", gdAliceID, gdAliceInbox)
		refrozen := time.Now()
		require.NoError(t, h.hosted.SetFrozen(ctx, gdGroupOneDID, &refrozen))
	}}
	sender := &fakeSender{}
	w := h.worker(t, sender, func(o *WorkerOptions) { o.HostedCommunities = racing })
	worked, err := w.DeliverNext(ctx)
	require.NoError(t, err)
	require.True(t, worked)

	assert.Equal(t, store.DeliveryStateCancelled, h.delivery(t, first, gdAliceInbox).State)
	assert.Equal(t, 1, h.followerRows(t, gdGroupOneDID, gdAliceID),
		"the newer Accept is still pending, so its Follow's row stays")

	drainWorker(t, ctx, w)
	assert.Equal(t, store.DeliveryStateCancelled, h.delivery(t, second, gdAliceInbox).State)
	assert.Equal(t, 0, h.followerRows(t, gdGroupOneDID, gdAliceID),
		"the newer Accept's cancel removes the row")
	assert.Zero(t, sender.count())
}

// hookedGroupFollowers runs beforeDelete on the cancel's transaction just
// before DeleteUnconfirmedTx, and afterDelete on it once that returns.
type hookedGroupFollowers struct {
	store.GroupFollowers
	beforeDelete func(tx *sql.Tx)
	afterDelete  func(tx *sql.Tx)
}

func (h *hookedGroupFollowers) DeleteUnconfirmedTx(ctx context.Context, tx *sql.Tx, groupDID, followerActorID string) (bool, error) {
	if h.beforeDelete != nil {
		h.beforeDelete(tx)
	}
	removed, err := h.GroupFollowers.DeleteUnconfirmedTx(ctx, tx, groupDID, followerActorID)
	if h.afterDelete != nil {
		h.afterDelete(tx)
	}
	return removed, err
}

func backendPID(ctx context.Context, q interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}) (int, error) {
	var pid int
	err := q.QueryRowContext(ctx, `SELECT pg_backend_pid()`).Scan(&pid)
	return pid, err
}

// waitingOn reports whether backend pid is waiting on a lock another backend
// holds.
func waitingOn(t *testing.T, conn *sql.DB, pid int) bool {
	t.Helper()
	var waiting bool
	require.NoError(t, conn.QueryRowContext(context.Background(),
		`SELECT cardinality(pg_blocking_pids($1)) > 0`, pid).Scan(&waiting))
	return waiting
}

// await polls cond until it holds; the test fails after 10 s.
func await(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// O1e: the worker reads the Group frozen and its cancel transaction passes the
// federation recheck; then the Group resumes and alice's new Follow refreshes
// her row and enqueues a new Accept in a transaction that commits only once
// the cleanup's DELETE is waiting on it (or has finished). The cleanup must
// not delete the refreshed row: the new Accept is delivered and alice stays a
// follower.
func TestGroupDelivery_CancelCleanupOverlappingResumeAndFollowKeepsTheNewFollow(t *testing.T) {
	ctx := context.Background()
	h := newGroupDeliveryHarness(t)
	h.follow(t, gdGroupOneDID, gdAliceID, gdAliceInbox)
	first := h.enqueueAccept(t, gdGroupOneDID, gdGroupOneActorID,
		"https://coves.social/ap/activity/accept-1", gdAliceID, gdAliceInbox)
	frozenAt := time.Now()
	require.NoError(t, h.hosted.SetFrozen(ctx, gdGroupOneDID, &frozenAt))

	const second = "https://coves.social/ap/activity/accept-2"
	followerPID := make(chan int, 1)
	upserted := make(chan struct{})
	deleteReturned := make(chan struct{})
	followDone := make(chan error, 1)
	// resumeAndFollow is the resume plus the Follow path's transaction: the
	// share-locked recheck, the follower upsert and the Accept's enqueue.
	resumeAndFollow := func(workerPID int) error {
		tx, err := h.conn.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback() }()
		pid, err := backendPID(ctx, tx)
		if err != nil {
			return err
		}
		followerPID <- pid
		if _, err := tx.ExecContext(ctx,
			`UPDATE hosted_communities SET frozen_at = NULL WHERE did = $1`, gdGroupOneDID); err != nil {
			return err
		}
		if _, err := h.hosted.GetFederatingForShareTx(ctx, tx, gdGroupOneDID, true); err != nil {
			return err
		}
		if err := h.followers.UpsertTx(ctx, tx, store.GroupFollower{
			GroupDID: gdGroupOneDID, FollowerActorID: gdAliceID,
			FollowerInbox: gdAliceInbox, State: store.GroupFollowerAccepted,
		}); err != nil {
			return err
		}
		if err := h.enqueuer.EnqueueGroupDelivery(ctx, tx, gdGroupOneDID, gdGroupOneActorID,
			groupAccept(gdGroupOneActorID, second, gdAliceID), []string{gdAliceInbox}); err != nil {
			return err
		}
		close(upserted)
		for {
			select {
			case <-deleteReturned:
				return tx.Commit()
			default:
			}
			var waiting bool
			if err := h.conn.QueryRowContext(ctx,
				`SELECT cardinality(pg_blocking_pids($1)) > 0`, workerPID).Scan(&waiting); err != nil {
				return err
			}
			if waiting {
				return tx.Commit()
			}
			time.Sleep(5 * time.Millisecond)
		}
	}

	hooked := &hookedGroupFollowers{GroupFollowers: h.followers}
	fired := false
	hooked.beforeDelete = func(tx *sql.Tx) {
		if fired {
			return
		}
		fired = true
		workerPID, err := backendPID(ctx, tx)
		require.NoError(t, err)
		go func() { followDone <- resumeAndFollow(workerPID) }()
		pid := <-followerPID
		await(t, "the Follow to upsert or wait on the cancel", func() bool {
			select {
			case <-upserted:
				return true
			default:
				return waitingOn(t, h.conn, pid)
			}
		})
	}
	hooked.afterDelete = func(*sql.Tx) {
		select {
		case <-deleteReturned:
		default:
			close(deleteReturned)
		}
	}
	sender := &fakeSender{}
	w := h.worker(t, sender, func(o *WorkerOptions) { o.GroupFollowers = hooked })
	worked, err := w.DeliverNext(ctx)
	require.NoError(t, err)
	require.True(t, worked)
	require.True(t, fired)
	require.NoError(t, <-followDone)
	drainWorker(t, ctx, w)

	assert.Equal(t, store.DeliveryStateCancelled, h.delivery(t, first, gdAliceInbox).State)
	assert.Equal(t, store.DeliveryStateDelivered, h.delivery(t, second, gdAliceInbox).State,
		"the new Follow's Accept is delivered")
	assert.Equal(t, 1, h.followerRows(t, gdGroupOneDID, gdAliceID), "alice stays a follower")
}

// O1f: alice followed twice from different inboxes, so her two Accepts have
// different ordering keys; the Group freezes and two workers cancel them at
// once. Neither Accept was delivered, so her row goes.
func TestGroupDelivery_ConcurrentCancelsOfOneFollowerRemoveTheRow(t *testing.T) {
	ctx := context.Background()
	h := newGroupDeliveryHarness(t)
	const aliceSecondInbox = "https://a.test/u/alice/inbox"
	h.follow(t, gdGroupOneDID, gdAliceID, gdAliceInbox)
	first := h.enqueueAccept(t, gdGroupOneDID, gdGroupOneActorID,
		"https://coves.social/ap/activity/accept-1", gdAliceID, gdAliceInbox)
	h.follow(t, gdGroupOneDID, gdAliceID, aliceSecondInbox)
	second := h.enqueueAccept(t, gdGroupOneDID, gdGroupOneActorID,
		"https://coves.social/ap/activity/accept-2", gdAliceID, aliceSecondInbox)
	frozenAt := time.Now()
	require.NoError(t, h.hosted.SetFrozen(ctx, gdGroupOneDID, &frozenAt))

	// Each cancel waits, before its cleanup and again before it commits,
	// until the other cancel has reached the same point or is waiting on a
	// lock this one holds: unless locks serialize them, both cleanups run
	// before either commits.
	var mu sync.Mutex
	reached := map[string]int{}
	rendezvous := func(tx *sql.Tx, point string) {
		pid, err := backendPID(ctx, tx)
		if err != nil {
			t.Errorf("backend pid: %v", err)
			return
		}
		mu.Lock()
		reached[point]++
		mu.Unlock()
		deadline := time.Now().Add(10 * time.Second)
		for {
			mu.Lock()
			both := reached[point] == 2
			mu.Unlock()
			if both {
				return
			}
			var blocking bool
			if err := h.conn.QueryRowContext(ctx, `
				SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid)))`,
				pid).Scan(&blocking); err != nil {
				t.Errorf("blocking check: %v", err)
				return
			}
			if blocking {
				return
			}
			if time.Now().After(deadline) {
				t.Errorf("timed out waiting for the other cancel at %s", point)
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
	}
	hooked := &hookedGroupFollowers{
		GroupFollowers: h.followers,
		beforeDelete:   func(tx *sql.Tx) { rendezvous(tx, "cleanup") },
		afterDelete:    func(tx *sql.Tx) { rendezvous(tx, "commit") },
	}
	sender := &fakeSender{}
	workers := []*Worker{
		h.worker(t, sender, func(o *WorkerOptions) { o.GroupFollowers = hooked }),
		h.worker(t, sender, func(o *WorkerOptions) { o.GroupFollowers = hooked }),
	}
	var wg sync.WaitGroup
	errs := make([]error, len(workers))
	worked := make([]bool, len(workers))
	for i, w := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			worked[i], errs[i] = w.DeliverNext(ctx)
		}()
	}
	wg.Wait()
	for i := range workers {
		require.NoError(t, errs[i])
		require.True(t, worked[i], "each worker claims one Accept")
	}

	assert.Equal(t, store.DeliveryStateCancelled, h.delivery(t, first, gdAliceInbox).State)
	assert.Equal(t, store.DeliveryStateCancelled, h.delivery(t, second, aliceSecondInbox).State)
	assert.Equal(t, 0, h.followerRows(t, gdGroupOneDID, gdAliceID),
		"no Accept of alice was delivered, so her row goes")
	assert.Zero(t, sender.count())
}

// groupActivity is a Group-signed activity of type kind by actorID about
// object, addressed to the Group's followers.
func groupActivity(id, kind, actorID string, object *ap.Object) *ap.Object {
	return &ap.Object{
		Context: json.RawMessage(`"https://www.w3.org/ns/activitystreams"`),
		ID:      id,
		Type:    kind,
		Actor:   &ap.Object{ID: actorID},
		To:      ap.Audience{"https://www.w3.org/ns/activitystreams#Public"},
		Cc:      ap.Audience{gdGroupOneActorID + "/followers"},
		Object:  object,
	}
}

// enqueueGroupActivity enqueues activity as Group one's through the
// production EnqueueGroupDelivery to each inbox, in the order given.
func (h *groupDeliveryHarness) enqueueGroupActivity(t *testing.T, activity *ap.Object, inboxes ...string) {
	t.Helper()
	ctx := context.Background()
	tx, err := h.conn.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	require.NoError(t, h.enqueuer.EnqueueGroupDelivery(ctx, tx, gdGroupOneDID, gdGroupOneActorID,
		activity, inboxes))
	require.NoError(t, tx.Commit())
}

// enqueueGroupPayload enqueues an encoded activity as Group one's through
// the production EnqueueGroupPayload to inbox.
func (h *groupDeliveryHarness) enqueueGroupPayload(t *testing.T, id, kind, payload, inbox string) {
	t.Helper()
	ctx := context.Background()
	tx, err := h.conn.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	require.NoError(t, h.enqueuer.EnqueueGroupPayload(ctx, tx, gdGroupOneDID, gdGroupOneActorID,
		id, kind, json.RawMessage(payload), []string{inbox}))
	require.NoError(t, tx.Commit())
}

// B8: a deleted Group no longer federates, but its Announce of the service
// Person's Delete{Group} still goes to its follower inboxes so peers drop it.
// Every other row of a deleted Group (a bare Delete{Group} among them), any
// row of a Group that is merely frozen, and any row with the switch off is
// cancelled group_not_federating; the Delete still takes the follower-inbox
// check.
func TestGroupDelivery_DeletedGroupSendsOnlyItsOwnDelete(t *testing.T) {
	const (
		announceID = "https://coves.social/ap/activity/announce-delete-group-1"
		deleteID   = "https://coves.social/ap/activity/delete-group-1"
		updateID   = "https://coves.social/ap/activity/update-group-1"
		pageURL    = "https://coves.social/ap/object/at://did:plc:gdgroupone000000000000000/social.coves.community.post/3kpage"
		mallory    = "https://coves.social/ap/actor/did:plc:gdmallory0000000000000000"
		moderation = "https://coves.social/ap/actor/did:tidepool:moderation"
	)
	deleted := func(t *testing.T, h *groupDeliveryHarness) {
		_, err := h.conn.ExecContext(context.Background(),
			`UPDATE hosted_communities SET deleted_at = now() WHERE did = $1`, gdGroupOneDID)
		require.NoError(t, err)
	}
	frozenUnlisted := func(t *testing.T, h *groupDeliveryHarness) {
		frozenAt := time.Now()
		require.NoError(t, h.hosted.SetVisibilityFrozenAndStatusRemoved(
			context.Background(), gdGroupOneDID, "unlisted", &frozenAt, false))
	}
	announced := func(announcer string, inner *ap.Object) *ap.Object {
		return groupActivity(announceID, ap.TypeAnnounce, announcer, inner)
	}
	ownDelete := announced(gdGroupOneActorID,
		groupActivity(deleteID, ap.TypeDelete, moderation, &ap.Object{ID: gdGroupOneActorID}))

	for _, tc := range []struct {
		name      string
		state     func(t *testing.T, h *groupDeliveryHarness)
		activity  *ap.Object
		payload   string
		inbox     string
		switchOff bool
		wantState store.DeliveryState
		wantClass string
		wantSent  []string
	}{
		{
			name:      "deleted Group's Announce{Delete{Group}} is delivered",
			state:     deleted,
			activity:  ownDelete,
			inbox:     gdAliceInbox,
			wantState: store.DeliveryStateDelivered,
			wantSent:  []string{announceID},
		},
		{
			// Final review r4 I6: a Group's own lifecycle is not an
			// author's work; no consent decision on the Group's DID holds
			// or cancels it.
			name: "deleted Group's Announce{Delete{Group}} is delivered while the Group's DID is paused and opted out",
			state: func(t *testing.T, h *groupDeliveryHarness) {
				deleted(t, h)
				_, err := h.conn.ExecContext(context.Background(),
					`UPDATE ap_actors SET delivery_paused = true WHERE did = $1`, gdGroupOneDID)
				require.NoError(t, err)
				_, err = h.conn.ExecContext(context.Background(),
					`INSERT INTO federation_prefs (did, enabled, source) VALUES ($1, false, 'account')`, gdGroupOneDID)
				require.NoError(t, err)
			},
			activity:  ownDelete,
			inbox:     gdAliceInbox,
			wantState: store.DeliveryStateDelivered,
			wantSent:  []string{announceID},
		},
		{
			name:  "deleted Group's Announce{Update{Group}} is cancelled",
			state: deleted,
			activity: announced(gdGroupOneActorID, groupActivity(updateID, ap.TypeUpdate, moderation,
				&ap.Object{ID: gdGroupOneActorID, Type: ap.TypeGroup})),
			inbox:     gdAliceInbox,
			wantState: store.DeliveryStateCancelled,
			wantClass: store.CancelClassGroupNotFederating,
		},
		{
			name:  "deleted Group's Announce of a Delete of another object is cancelled",
			state: deleted,
			activity: announced(gdGroupOneActorID,
				groupActivity(deleteID, ap.TypeDelete, moderation, &ap.Object{ID: pageURL})),
			inbox:     gdAliceInbox,
			wantState: store.DeliveryStateCancelled,
			wantClass: store.CancelClassGroupNotFederating,
		},
		{
			name:  "Announce{Delete{Group}} whose announcer is not the Group is cancelled",
			state: deleted,
			activity: announced(mallory,
				groupActivity(deleteID, ap.TypeDelete, moderation, &ap.Object{ID: gdGroupOneActorID})),
			inbox:     gdAliceInbox,
			wantState: store.DeliveryStateCancelled,
			wantClass: store.CancelClassGroupNotFederating,
		},
		{
			name:  "Announce{Delete{Group}} with no inner actor is cancelled",
			state: deleted,
			activity: announced(gdGroupOneActorID,
				&ap.Object{ID: deleteID, Type: ap.TypeDelete, Object: &ap.Object{ID: gdGroupOneActorID}}),
			inbox:     gdAliceInbox,
			wantState: store.DeliveryStateCancelled,
			wantClass: store.CancelClassGroupNotFederating,
		},
		{
			name:      "deleted Group's bare Delete{Group} is cancelled",
			state:     deleted,
			activity:  groupActivity(deleteID, ap.TypeDelete, gdGroupOneActorID, &ap.Object{ID: gdGroupOneActorID}),
			inbox:     gdAliceInbox,
			wantState: store.DeliveryStateCancelled,
			wantClass: store.CancelClassGroupNotFederating,
		},
		{
			name:      "deleted Group's Announce whose payload does not parse is cancelled",
			state:     deleted,
			activity:  &ap.Object{ID: announceID, Type: ap.TypeAnnounce},
			payload:   `["not an activity"]`,
			inbox:     gdAliceInbox,
			wantState: store.DeliveryStateCancelled,
			wantClass: store.CancelClassGroupNotFederating,
		},
		{
			name:      "frozen, not deleted, Group's Announce{Delete{Group}} is cancelled",
			state:     frozenUnlisted,
			activity:  ownDelete,
			inbox:     gdAliceInbox,
			wantState: store.DeliveryStateCancelled,
			wantClass: store.CancelClassGroupNotFederating,
		},
		{
			name:      "switch off, deleted Group's Announce{Delete{Group}} is cancelled",
			state:     deleted,
			activity:  ownDelete,
			inbox:     gdAliceInbox,
			switchOff: true,
			wantState: store.DeliveryStateCancelled,
			wantClass: store.CancelClassGroupNotFederating,
		},
		{
			name:      "deleted Group's Announce{Delete{Group}} to a non-follower inbox is refused",
			state:     deleted,
			activity:  ownDelete,
			inbox:     gdBobInbox,
			wantState: store.DeliveryStatePoisoned,
			wantClass: "cross_authority",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newGroupDeliveryHarness(t)
			h.follow(t, gdGroupOneDID, gdAliceID, gdAliceInbox)
			tc.state(t, h)
			if tc.payload != "" {
				h.enqueueGroupPayload(t, tc.activity.ID, tc.activity.Type, tc.payload, tc.inbox)
			} else {
				h.enqueueGroupActivity(t, tc.activity, tc.inbox)
			}

			sender := &fakeSender{}
			w := h.worker(t, sender, func(o *WorkerOptions) { o.NativeCommunityFederation = !tc.switchOff })
			worked, err := w.DeliverNext(context.Background())
			require.NoError(t, err)
			require.True(t, worked)

			d := h.delivery(t, tc.activity.ID, tc.inbox)
			assert.Equal(t, tc.wantState, d.State)
			assert.Equal(t, tc.wantClass, d.LastErrorClass)
			wantSent := tc.wantSent
			if wantSent == nil {
				wantSent = []string{}
			}
			assert.Equal(t, wantSent, postedIDs(t, sender))
		})
	}
}
