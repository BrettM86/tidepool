package ingest

import (
	"context"
	"database/sql"
	"encoding/json"
	"expvar"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/testutil"
)

// blockedHostRefusals reads the door's blocked-host refusal counter.
func blockedHostRefusals(t *testing.T) int64 {
	t.Helper()
	counter, ok := expvar.Get("tidepool_inbox_blocked_host_refusals").(*expvar.Int)
	require.True(t, ok, "tidepool_inbox_blocked_host_refusals is a published expvar.Int")
	return counter.Value()
}

// B1 (acceptance): a host blocked through the admin API can no longer follow
// a federating hosted Group. Its Follow is refused at the inbox door with 403,
// no follower row appears, and the refusal is counted — while a Follow from
// the same host before the block was accepted.
func TestBlockedHostFollowOfHostedGroupRefused(t *testing.T) {
	cases := []struct {
		name     string
		signerID string
		username string
	}{
		{name: "signer on the blocked host", signerID: "https://bad.example/u/x", username: "x"},
		{name: "signer host with a trailing dot", signerID: "https://bad.example./u/z", username: "z"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			w := newGroupFollowWorld(t, true)
			h := w.h

			before := lemmyTestUser(h, "https://bad.example/u/y", "y")
			require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(before, w.follow(before.id)))
			h.drain()
			require.Equal(t, 1, groupFollowerRows(t, h.db, "did:plc:gfollowtech00000000000001", "https://bad.example/u/y"),
				"a Follow from bad.example before the block records a follower")

			rec := h.adminRequest(http.MethodPost, "/admin/blocked-hosts", map[string]any{
				"host": "bad.example", "reason": "spam", "created_by": "ops",
			})
			require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())

			signer := lemmyTestUser(h, tc.signerID, tc.username)
			refusalsBefore := blockedHostRefusals(t)
			code := h.deliverToUserInbox(signer, w.follow(signer.id))
			refusalsAfter := blockedHostRefusals(t)
			assert.Equal(t, http.StatusForbidden, code)
			assert.Equal(t, int64(1), refusalsAfter-refusalsBefore, "one blocked-host refusal counted")

			h.drain()
			assert.Equal(t, 0, groupFollowerRows(t, h.db, "did:plc:gfollowtech00000000000001", tc.signerID),
				"no follower row for the blocked signer")
		})
	}
}

// A Follow of a hosted Group is refused at the door when its signer is on an
// IDN or IPv6-literal host the operator blocked (in any spelling), and when
// the signer's host has no canonical form a block could name.
func TestBlockedHostDoorIDNAndIPv6Signers(t *testing.T) {
	cases := []struct {
		name, signerID, username, blocked string
	}{
		{name: "IDN signer, Unicode block", signerID: "https://bücher.example/u/w", username: "w", blocked: "Bücher.Example"},
		{name: "IDN signer, punycode block", signerID: "https://bücher.example/u/w", username: "w", blocked: "xn--bcher-kva.example"},
		{name: "punycode signer, Unicode block", signerID: "https://xn--bcher-kva.example/u/w", username: "w", blocked: "bücher.example"},
		{name: "IPv6 signer, bracketed block", signerID: "https://[2001:db8::1]/u/w", username: "w", blocked: "[2001:db8:0::1]"},
		{name: "IPv6 signer with port, bare block", signerID: "https://[2001:db8::1]:8443/u/w", username: "w", blocked: "2001:db8::1"},
		{name: "signer host with no canonical form", signerID: "https://bad!.example/u/w", username: "w"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			w := newGroupFollowWorld(t, true)
			h := w.h
			if tc.blocked != "" {
				blockHost(t, h, tc.blocked)
			}
			signer := lemmyTestUser(h, tc.signerID, tc.username)
			refusalsBefore := blockedHostRefusals(t)
			code := h.deliverToUserInbox(signer, w.follow(signer.id))
			refusalsAfter := blockedHostRefusals(t)
			assert.Equal(t, http.StatusForbidden, code)
			assert.Equal(t, int64(1), refusalsAfter-refusalsBefore, "one blocked-host refusal counted")

			h.drain()
			assert.Equal(t, 0, groupFollowerRows(t, h.db, "did:plc:gfollowtech00000000000001", tc.signerID),
				"no follower row for the refused signer")
		})
	}
}

// Blocking an IDN or IPv6-literal host removes followers whose actor ids
// spell that host differently (Unicode, fullwidth, uncompressed IPv6).
func TestBlockHostRemovesIDNAndIPv6Followers(t *testing.T) {
	cases := []struct{ blocked, followerID string }{
		{"xn--bcher-kva.example", "https://bücher.example/u/p"},
		{"bad.example", "https://\uff42\uff41\uff44.example/u/p"},
		{"2001:db8::1", "https://[2001:0db8:0:0::1]:8443/u/p"},
	}
	for _, tc := range cases {
		t.Run(tc.followerID, func(t *testing.T) {
			w := newGroupFollowWorld(t, true)
			h := w.h
			w.seedFollowerOf(t, "did:plc:gfollowtech00000000000001", tc.followerID)

			rec := h.adminRequest(http.MethodPost, "/admin/blocked-hosts", map[string]any{"host": tc.blocked})
			require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
			assert.Equal(t, float64(1), decodeJSON(t, rec)["removed_followers"])
			assert.Equal(t, 0, groupFollowerRows(t, h.db, "did:plc:gfollowtech00000000000001", tc.followerID))
		})
	}
}

// blockHost blocks host through the admin API and requires 201.
func blockHost(t *testing.T, h *harness, host string) {
	t.Helper()
	rec := h.adminRequest(http.MethodPost, "/admin/blocked-hosts", map[string]any{
		"host": host, "reason": "spam", "created_by": "ops",
	})
	require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
}

// decodeJSON decodes a recorder's body into a map.
func decodeJSON(t *testing.T, rec *httptest.ResponseRecorder) map[string]any {
	t.Helper()
	var body map[string]any
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body), rec.Body.String())
	return body
}

// groupDeliveryRows counts outbound deliveries signed by groupDID to targetInbox.
func groupDeliveryRows(t *testing.T, db *sql.DB, groupDID, targetInbox string) int {
	t.Helper()
	var count int
	require.NoError(t, db.QueryRowContext(context.Background(), `
		SELECT count(*)
		FROM outbound_deliveries d JOIN outbound_activities a ON a.activity_id = d.activity_id
		WHERE a.actor_did = $1 AND d.target_inbox = $2`, groupDID, targetInbox).Scan(&count))
	return count
}

// B2: blocking a host removes its accepted followers from every hosted Group
// (port variants included), reports how many, and keeps other hosts'
// followers; unblocking restores nothing.
func TestBlockHostRemovesItsFollowers(t *testing.T) {
	w := newGroupFollowWorld(t, true)
	h := w.h
	w.addGroup(t, "did:plc:gfollowsci000000000000001", "science")

	w.seedFollowerOf(t, "did:plc:gfollowtech00000000000001", "https://bad.example/u/p")
	w.seedFollowerOf(t, "did:plc:gfollowsci000000000000001", "https://bad.example:8443/u/p")
	w.seedFollowerOf(t, "did:plc:gfollowtech00000000000001", "https://good.example/u/q")
	// Lookalikes whose actor id contains "bad.example" but whose host is not it.
	lookalikes := []string{
		"https://notbad.example/u/q",
		"https://bad.example.org/u/q",
		"https://sub.bad.example/u/q",
		"https://good.example/u/bad.example",
		"https://good.example/u/q?next=https://bad.example/",
	}
	for _, actorID := range lookalikes {
		w.seedFollowerOf(t, "did:plc:gfollowtech00000000000001", actorID)
	}

	rec := h.adminRequest(http.MethodPost, "/admin/blocked-hosts", map[string]any{"host": "bad.example"})
	require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
	assert.Equal(t, float64(2), decodeJSON(t, rec)["removed_followers"])
	for _, actorID := range lookalikes {
		assert.Equal(t, 1, groupFollowerRows(t, h.db, "did:plc:gfollowtech00000000000001", actorID),
			"the follower %s is not on bad.example and stays", actorID)
	}

	assert.Equal(t, 0, groupFollowerRows(t, h.db, "did:plc:gfollowtech00000000000001", "https://bad.example/u/p"))
	assert.Equal(t, 0, groupFollowerRows(t, h.db, "did:plc:gfollowsci000000000000001", "https://bad.example:8443/u/p"))
	assert.Equal(t, 1, groupFollowerRows(t, h.db, "did:plc:gfollowtech00000000000001", "https://good.example/u/q"),
		"the good.example follower stays")

	rec = h.adminRequest(http.MethodDelete, "/admin/blocked-hosts/bad.example", nil)
	require.Equal(t, http.StatusNoContent, rec.Code, rec.Body.String())
	assert.Equal(t, 0, groupFollowerRows(t, h.db, "did:plc:gfollowtech00000000000001", "https://bad.example/u/p"),
		"unblocking does not restore the follower")
	assert.Equal(t, 0, groupFollowerRows(t, h.db, "did:plc:gfollowsci000000000000001", "https://bad.example:8443/u/p"),
		"unblocking does not restore the port-variant follower")
}

// B4: the admin blocked-host resource: create (normalized host), list,
// duplicate, invalid host, unknown delete, delete, and the created_by default.
func TestAdminBlockedHostsResource(t *testing.T) {
	h := newHarness(t)
	testutil.TruncateIfExists(t, h.db, "blocked_hosts")

	listHosts := func() []any {
		t.Helper()
		rec := h.adminRequest(http.MethodGet, "/admin/blocked-hosts", nil)
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		hosts, ok := decodeJSON(t, rec)["blocked_hosts"].([]any)
		require.True(t, ok, "blocked_hosts is a list: %s", rec.Body.String())
		return hosts
	}

	rec := h.adminRequest(http.MethodPost, "/admin/blocked-hosts", map[string]any{
		"host": "BAD.example", "reason": "spam", "created_by": "ops",
	})
	require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())

	hosts := listHosts()
	require.Len(t, hosts, 1)
	entry, ok := hosts[0].(map[string]any)
	require.True(t, ok)
	assert.Equal(t, "bad.example", entry["host"])
	assert.Equal(t, "spam", entry["reason"])
	assert.Equal(t, "ops", entry["created_by"])

	rec = h.adminRequest(http.MethodPost, "/admin/blocked-hosts", map[string]any{"host": "bad.example"})
	assert.Equal(t, http.StatusConflict, rec.Code, "duplicate host: %s", rec.Body.String())

	rec = h.adminRequest(http.MethodPost, "/admin/blocked-hosts", map[string]any{"host": "https://bad.example/x"})
	assert.Equal(t, http.StatusBadRequest, rec.Code, "invalid host: %s", rec.Body.String())

	rec = h.adminRequest(http.MethodDelete, "/admin/blocked-hosts/unknown.example", nil)
	assert.Equal(t, http.StatusNotFound, rec.Code, "unknown host: %s", rec.Body.String())

	rec = h.adminRequest(http.MethodDelete, "/admin/blocked-hosts/bad.example", nil)
	require.Equal(t, http.StatusNoContent, rec.Code, rec.Body.String())
	assert.Empty(t, listHosts(), "the list is empty after the delete")

	rec = h.adminRequest(http.MethodPost, "/admin/blocked-hosts", map[string]any{"host": "other.example"})
	require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
	hosts = listHosts()
	require.Len(t, hosts, 1)
	entry, ok = hosts[0].(map[string]any)
	require.True(t, ok)
	assert.Equal(t, "other.example", entry["host"])
	assert.Equal(t, "admin", entry["created_by"], "created_by defaults to admin")
}

// B5: an operator lists one Group's followers and removes one by actor id.
func TestAdminGroupFollowers(t *testing.T) {
	w := newGroupFollowWorld(t, true)
	h := w.h
	w.addGroup(t, "did:plc:gfollowsci000000000000001", "science")
	w.seedFollowerOf(t, "did:plc:gfollowtech00000000000001", "https://lemmy.test/u/a1")
	w.seedFollowerOf(t, "did:plc:gfollowtech00000000000001", "https://lemmy.test/u/a2")
	w.seedFollowerOf(t, "did:plc:gfollowsci000000000000001", "https://lemmy.test/u/b1")

	listActors := func() []string {
		t.Helper()
		rec := h.adminRequest(http.MethodGet, "/admin/groups/did:plc:gfollowtech00000000000001/followers", nil)
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		followers, ok := decodeJSON(t, rec)["followers"].([]any)
		require.True(t, ok, "followers is a list: %s", rec.Body.String())
		var actors []string
		for _, follower := range followers {
			entry, ok := follower.(map[string]any)
			require.True(t, ok)
			actor, _ := entry["actor_id"].(string)
			actors = append(actors, actor)
		}
		return actors
	}

	assert.ElementsMatch(t, []string{"https://lemmy.test/u/a1", "https://lemmy.test/u/a2"}, listActors())

	removePath := "/admin/groups/did:plc:gfollowtech00000000000001/followers?actor=" +
		url.QueryEscape("https://lemmy.test/u/a1")
	rec := h.adminRequest(http.MethodDelete, removePath, nil)
	require.Equal(t, http.StatusNoContent, rec.Code, rec.Body.String())
	assert.ElementsMatch(t, []string{"https://lemmy.test/u/a2"}, listActors())

	rec = h.adminRequest(http.MethodDelete, removePath, nil)
	assert.Equal(t, http.StatusNotFound, rec.Code, "second delete of the same follower: %s", rec.Body.String())
}

// B6: with bad.example blocked, only a Follow or Undo{Follow} of a servable
// hosted Group is refused at the door and counted; everything else from
// bad.example is handled as before.
func TestBlockedHostDoorScope(t *testing.T) {
	const signerID = "https://bad.example/u/x"
	cases := []struct {
		name     string
		switchOn bool
		// activity builds what bad.example/u/x delivers.
		activity     func(t *testing.T, w *groupFollowWorld) map[string]any
		wantCode     int
		wantRefusals int64
		// after runs after a drain for activities whose processing is asserted.
		after func(t *testing.T, w *groupFollowWorld)
	}{
		{name: "Follow of an unhosted actor IRI", switchOn: true,
			activity: func(t *testing.T, w *groupFollowWorld) map[string]any {
				follow := w.follow(signerID)
				follow["object"] = "https://coves.test/ap/actor/did:plc:gfollowunknown0000000001"
				follow["to"] = []any{"https://coves.test/ap/actor/did:plc:gfollowunknown0000000001"}
				return follow
			},
			wantCode: http.StatusAccepted, wantRefusals: 0},
		{name: "Follow of a Tidepool Person", switchOn: true,
			activity: func(t *testing.T, w *groupFollowWorld) map[string]any {
				native, err := w.personas.CreateActorForDID(context.Background(),
					"did:plc:gfollowperson000000000001", "carol.coves.test")
				require.NoError(t, err)
				require.Equal(t, "https://coves.test/ap/actor/did:plc:gfollowperson000000000001", native.ActorID)
				follow := w.follow(signerID)
				follow["object"] = "https://coves.test/ap/actor/did:plc:gfollowperson000000000001"
				follow["to"] = []any{"https://coves.test/ap/actor/did:plc:gfollowperson000000000001"}
				return follow
			},
			wantCode: http.StatusAccepted, wantRefusals: 0},
		{name: "Like that names no Group", switchOn: true,
			activity: func(t *testing.T, w *groupFollowWorld) map[string]any {
				return likeActivity("https://bad.example/activities/like/1", signerID)
			},
			wantCode: http.StatusAccepted, wantRefusals: 0,
			after: func(t *testing.T, w *groupFollowWorld) {
				event, err := w.h.events.GetEvent(context.Background(), "https://bad.example/activities/like/1")
				require.NoError(t, err)
				assert.NotNil(t, event.ProcessedAt, "the Like is processed as before")
			}},
		{name: "Follow of a hosted Group with the switch off", switchOn: false,
			activity: func(t *testing.T, w *groupFollowWorld) map[string]any {
				return w.follow(signerID)
			},
			wantCode: http.StatusAccepted, wantRefusals: 0},
		{name: "Undo of a Follow of a federating Group", switchOn: true,
			activity: func(t *testing.T, w *groupFollowWorld) map[string]any {
				return w.undoFollow(signerID, signerID)
			},
			wantCode: http.StatusForbidden, wantRefusals: 1},
		{name: "Follow of a frozen hosted Group", switchOn: true,
			activity: func(t *testing.T, w *groupFollowWorld) map[string]any {
				frozenAt := time.Now()
				require.NoError(t, w.hosted.SetFrozen(context.Background(), w.groupDID, &frozenAt))
				return w.follow(signerID)
			},
			wantCode: http.StatusForbidden, wantRefusals: 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			w := newGroupFollowWorld(t, tc.switchOn)
			h := w.h
			signer := lemmyTestUser(h, signerID, "x")
			blockHost(t, h, "bad.example")
			activity := tc.activity(t, w)

			refusalsBefore := blockedHostRefusals(t)
			code := h.deliverToUserInbox(signer, activity)
			refusalsAfter := blockedHostRefusals(t)
			assert.Equal(t, tc.wantCode, code)
			assert.Equal(t, tc.wantRefusals, refusalsAfter-refusalsBefore, "blocked-host refusals counted")

			if tc.after != nil {
				h.drain()
				tc.after(t, w)
			}
		})
	}
}

// B7: a Follow from bad.example accepted at the door before the block, but
// still queued when the block lands, records no follower and enqueues no
// Accept. Without the block the same Follow records both.
func TestBlockedHostQueuedFollowNotRecorded(t *testing.T) {
	cases := []struct {
		name          string
		block         bool
		wantFollowers int
		wantAccepts   int
	}{
		{name: "no block", block: false, wantFollowers: 1, wantAccepts: 1},
		{name: "blocked before the queue drains", block: true, wantFollowers: 0, wantAccepts: 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			w := newGroupFollowWorld(t, true)
			h := w.h
			signer := lemmyTestUser(h, "https://bad.example/u/x", "x")

			require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(signer, w.follow(signer.id)))
			if tc.block {
				blockHost(t, h, "bad.example")
			}
			h.drain()

			assert.Equal(t, tc.wantFollowers,
				groupFollowerRows(t, h.db, "did:plc:gfollowtech00000000000001", "https://bad.example/u/x"))
			assert.Equal(t, tc.wantAccepts,
				groupDeliveryRows(t, h.db, "did:plc:gfollowtech00000000000001", "https://bad.example/inbox"),
				"Accept deliveries to bad.example")
		})
	}
}

// raceLockKey is the session advisory lock that pauses a group_followers
// insert inside its trigger (see pauseGroupFollowerInserts).
const raceLockKey = 805050

// pauseGroupFollowerInserts holds advisory lock raceLockKey on its own
// connection and installs a BEFORE INSERT trigger on group_followers that
// waits for that lock, so any follower insert pauses inside its write until
// the returned release func runs. The lock is released and the trigger
// dropped when the test ends.
func pauseGroupFollowerInserts(t *testing.T, db *sql.DB) (release func()) {
	t.Helper()
	ctx := context.Background()
	_, err := db.ExecContext(ctx, fmt.Sprintf(`
		CREATE FUNCTION pause_group_follower_insert() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN PERFORM pg_advisory_lock(%[1]d); PERFORM pg_advisory_unlock(%[1]d); RETURN NEW; END $$;
		CREATE TRIGGER pause_group_follower_insert BEFORE INSERT ON group_followers
			FOR EACH ROW EXECUTE FUNCTION pause_group_follower_insert();`, raceLockKey))
	require.NoError(t, err)
	t.Cleanup(func() {
		_, err := db.ExecContext(context.Background(), `
			DROP TRIGGER IF EXISTS pause_group_follower_insert ON group_followers;
			DROP FUNCTION IF EXISTS pause_group_follower_insert();`)
		require.NoError(t, err)
	})

	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	_, err = conn.ExecContext(ctx, `SELECT pg_advisory_lock($1)`, raceLockKey)
	require.NoError(t, err)
	var released bool
	release = func() {
		if released {
			return
		}
		released = true
		_, err := conn.ExecContext(context.Background(), `SELECT pg_advisory_unlock($1)`, raceLockKey)
		require.NoError(t, err)
		require.NoError(t, conn.Close())
	}
	// Runs before the trigger drop, which would otherwise wait on a paused insert.
	t.Cleanup(release)
	return release
}

// waitingLockRequests counts lock requests not yet granted by backends of
// this test's database.
func waitingLockRequests(t *testing.T, db *sql.DB) int {
	t.Helper()
	var count int
	require.NoError(t, db.QueryRowContext(context.Background(), `
		SELECT count(*) FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid
		WHERE NOT l.granted AND a.datname = current_database()`).Scan(&count))
	return count
}

// B8: a Follow from bad.example accepted at the door, whose follower write is
// in progress (past the worker's blocked-host check) when the block of
// bad.example is added, leaves no follower once both finish.
func TestBlockedHostRacingFollowerWriteNotKept(t *testing.T) {
	w := newGroupFollowWorld(t, true)
	h := w.h
	signer := lemmyTestUser(h, "https://bad.example/u/x", "x")
	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(signer, w.follow(signer.id)))

	release := pauseGroupFollowerInserts(t, h.db)
	drained := make(chan struct{})
	go func() {
		defer close(drained)
		h.drain()
	}()

	deadline := time.Now().Add(10 * time.Second)
	for waitingLockRequests(t, h.db) < 1 {
		if time.Now().After(deadline) {
			t.Fatal("the worker's follower insert never paused on the advisory lock")
		}
		time.Sleep(10 * time.Millisecond)
	}

	blocked := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		blocked <- h.adminRequest(http.MethodPost, "/admin/blocked-hosts", map[string]any{
			"host": "bad.example", "reason": "spam", "created_by": "ops",
		})
	}()

	// Release the paused insert once the block has either finished or is
	// itself waiting on a lock held by the paused write.
	var rec *httptest.ResponseRecorder
	deadline = time.Now().Add(10 * time.Second)
wait:
	for {
		select {
		case rec = <-blocked:
			break wait
		default:
		}
		if waitingLockRequests(t, h.db) >= 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the block neither finished nor waited on a lock")
		}
		time.Sleep(10 * time.Millisecond)
	}
	release()

	if rec == nil {
		select {
		case rec = <-blocked:
		case <-time.After(10 * time.Second):
			t.Fatal("the block did not finish after the paused write was released")
		}
	}
	select {
	case <-drained:
	case <-time.After(10 * time.Second):
		t.Fatal("the worker did not finish after the paused write was released")
	}

	require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
	assert.Equal(t, 0, groupFollowerRows(t, h.db, "did:plc:gfollowtech00000000000001", "https://bad.example/u/x"),
		"no follower row for u/x once the block and the racing write finish")
}

// seedGroupAnnounce queues, through the production EnqueueGroupDelivery, one
// Group-signed Announce{Create{Page}} with id announceID delivered to inboxes.
func (w *groupFollowWorld) seedGroupAnnounce(t *testing.T, announceID string, inboxes []string) {
	t.Helper()
	ctx := context.Background()
	const pageID = "https://coves.test/ap/object/did:plc:gfollowauthor0000000000001/social.coves.community.postv2/3mblockpost01"
	const authorID = "https://coves.test/ap/actor/did:plc:gfollowauthor0000000000001"
	announce := &ap.Object{
		ID:    announceID,
		Type:  "Announce",
		Actor: &ap.Object{ID: groupFollowActorID},
		To:    ap.Audience{ap.PublicAudience},
		Cc:    ap.Audience{groupFollowActorID + "/followers"},
		Object: &ap.Object{
			ID:    "https://coves.test/ap/activity/c0ffee0000000000000000000000000000000000000000000000000000000001",
			Type:  "Create",
			Actor: &ap.Object{ID: authorID},
			To:    ap.Audience{groupFollowActorID, ap.PublicAudience},
			Object: &ap.Object{
				ID:       pageID,
				Type:     "Page",
				Name:     "a post announced before the block",
				Audience: ap.Audience{groupFollowActorID},
				To:       ap.Audience{groupFollowActorID, ap.PublicAudience},
			},
		},
	}
	tx, err := w.h.db.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	require.NoError(t, w.enqueuer.EnqueueGroupDelivery(ctx, tx, groupFollowDID, groupFollowActorID, announce, inboxes))
	require.NoError(t, tx.Commit())
}

// groupDeliveryState reads the state of activityID's delivery to targetInbox.
func groupDeliveryState(t *testing.T, db *sql.DB, activityID, targetInbox string) string {
	t.Helper()
	var state string
	require.NoError(t, db.QueryRowContext(context.Background(), `
		SELECT state FROM outbound_deliveries WHERE activity_id = $1 AND target_inbox = $2`,
		activityID, targetInbox).Scan(&state))
	return state
}

// Chunk 06 B13: blocking a host cancels the Group's pending fan-out
// deliveries to it; a pending delivery of the same Announce to another host
// stays pending.
func TestBlockHostCancelsPendingGroupAnnounceDeliveries(t *testing.T) {
	w := newGroupFollowWorld(t, true)
	h := w.h
	const announceID = "https://coves.test/ap/activity/b10c000000000000000000000000000000000000000000000000000000000013"
	w.seedGroupAnnounce(t, announceID, []string{"https://bad.example/inbox", "https://good.example/inbox"})
	require.Equal(t, "pending", groupDeliveryState(t, h.db, announceID, "https://bad.example/inbox"))
	require.Equal(t, "pending", groupDeliveryState(t, h.db, announceID, "https://good.example/inbox"))

	blockHost(t, h, "bad.example")

	assert.Equal(t, "cancelled", groupDeliveryState(t, h.db, announceID, "https://bad.example/inbox"),
		"the pending Announce to the blocked host is cancelled")
	assert.Equal(t, "pending", groupDeliveryState(t, h.db, announceID, "https://good.example/inbox"),
		"the same Announce to good.example stays pending")
}
