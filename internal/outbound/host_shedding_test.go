package outbound

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/nodeinfo"
	"tidepool/internal/store"
	"tidepool/internal/testutil"
)

// Dead-follower shedding (docs/PROTOCOL.md). A follower host whose
// Group deliveries fail for 72h is dropped dead, and one whose shared inbox
// answers 410 is dropped gone: its pending Group deliveries are held, held
// non-owed rows are cancelled host_dropped_stale 30 days after their hold, once confirmed,
// and new fan-out to it is written held, while its follower rows stay. A
// restore of a dead host releases the held rows in their original order per
// (Group, inbox); a gone host is never restored.

// shedRow is the fate of one delivery as the shedding rules read it.
type shedRow struct {
	state, heldReason, errorClass string
}

// shedRow reads activityID's delivery to inbox. When want names no error
// class (held or pending rows), the row's last error class is not compared:
// a held row may keep the class of the answer that dropped its host.
func (h *groupDeliveryHarness) shedRow(t *testing.T, activityID, inbox string, want shedRow) shedRow {
	t.Helper()
	var r shedRow
	require.NoError(t, h.conn.QueryRowContext(context.Background(), `
		SELECT state, held_reason, last_error_class FROM outbound_deliveries
		WHERE activity_id = $1 AND target_inbox = $2`, activityID, inbox).
		Scan(&r.state, &r.heldReason, &r.errorClass), "delivery of %s to %s exists", activityID, inbox)
	if want.errorClass == "" {
		r.errorClass = ""
	}
	return r
}

// rowsTo counts activityID's deliveries to inbox.
func (h *groupDeliveryHarness) rowsTo(t *testing.T, activityID, inbox string) int {
	t.Helper()
	var n int
	require.NoError(t, h.conn.QueryRowContext(context.Background(),
		`SELECT count(*) FROM outbound_deliveries WHERE activity_id = $1 AND target_inbox = $2`,
		activityID, inbox).Scan(&n))
	return n
}

// backdate places activityID's delivery to inbox age in the past.
func (h *groupDeliveryHarness) backdate(t *testing.T, activityID, inbox string, age time.Duration) {
	t.Helper()
	res, err := h.conn.ExecContext(context.Background(),
		`UPDATE outbound_deliveries SET created_at = $3 WHERE activity_id = $1 AND target_inbox = $2`,
		activityID, inbox, time.Now().Add(-age))
	require.NoError(t, err)
	n, err := res.RowsAffected()
	require.NoError(t, err)
	require.Equal(t, int64(1), n, "backdated the delivery of %s to %s", activityID, inbox)
}

// sheddingEnqueuer is the production Enqueuer with host contacts wired and
// its clock at now.
func (h *groupDeliveryHarness) sheddingEnqueuer(t *testing.T, now func() time.Time) *Enqueuer {
	t.Helper()
	contacts := store.NewHostContacts(h.conn)
	return newTestEnqueuer(t, h.conn, nil, func(o *EnqueuerOptions) {
		o.HostContacts = contacts
		o.Now = now
	})
}

// enqueueAnnounce enqueues Group one's Announce{Create} id through the
// production EnqueueGroupAnnounce of enq to inboxes.
func (h *groupDeliveryHarness) enqueueAnnounce(t *testing.T, enq *Enqueuer, id string, inboxes ...string) {
	t.Helper()
	ctx := context.Background()
	payload, err := json.Marshal(pacingAnnounce(id, ap.TypeCreate, id+"/create", id+"/page"))
	require.NoError(t, err)
	tx, err := h.conn.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	require.NoError(t, enq.EnqueueGroupAnnounce(ctx, tx, gdGroupOneDID, gdGroupOneActorID, "",
		&TranslatedActivity{ActivityID: id, Kind: "Announce", InnerKind: "Create", Payload: payload}, inboxes))
	require.NoError(t, tx.Commit())
}

// seedPending enqueues Group one's Announce id to inbox (through the Enqueuer
// with no host contacts, so nothing is shed at enqueue) and backdates it age.
func (h *groupDeliveryHarness) seedPending(t *testing.T, id, inbox string, age time.Duration) {
	t.Helper()
	h.enqueueGroupActivity(t, pacingAnnounce(id, ap.TypeCreate, id+"/create", id+"/page"), inbox)
	if age > 0 {
		h.backdate(t, id, inbox, age)
	}
}

func hostContact(t *testing.T, contacts store.HostContacts, host string) (store.HostContact, bool) {
	t.Helper()
	c, found, err := contacts.Get(context.Background(), host)
	require.NoError(t, err)
	return c, found
}

var (
	wantHeldHost   = shedRow{state: string(store.DeliveryStateHeld), heldReason: "host", errorClass: ""}
	wantCancelOld  = shedRow{state: string(store.DeliveryStateCancelled), heldReason: "", errorClass: "host_dropped_stale"}
	wantPendingRow = shedRow{state: string(store.DeliveryStatePending), heldReason: "", errorClass: ""}
)

// B7 (design note D5): a 410 from a follower host's shared inbox drops the
// host gone at once. The delivery answered 410 is held with the host's other
// pending deliveries (an 8-day-old one too: the 30 days run from the hold),
// never poisoned; the next Announce's deliveries to the host are written
// held; follower rows stay. A Restore leaves a gone host dropped and its
// rows held.
func TestHostShedding_SharedInboxGoneDropsHost(t *testing.T) {
	const (
		goneHost = "gone.example"
		shared   = "https://gone.example/inbox"
		personal = "https://gone.example/u/2/inbox"
		answered = "https://coves.social/ap/activity/shed-gone-answered"
		recent   = "https://coves.social/ap/activity/shed-gone-3d"
		old      = "https://coves.social/ap/activity/shed-gone-8d"
		newID    = "https://coves.social/ap/activity/shed-gone-new"
		okInbox  = "https://ok.example/inbox/1"
	)
	ctx := context.Background()
	h := newGroupDeliveryHarness(t)
	contacts := store.NewHostContacts(h.conn)
	hosts := newPacingHosts(t, map[string]hostResponder{goneHost: answer(http.StatusGone)})
	h.followShared(t, gdGroupOneDID, "https://gone.example/u/1", shared)
	h.follow(t, gdGroupOneDID, "https://gone.example/u/2", personal)
	h.follow(t, gdGroupOneDID, "https://ok.example/u/1", okInbox)
	// answered heads the shared inbox's line and old waits behind it; recent,
	// to the personal inbox, is not due yet, so the one claim is answered.
	h.seedPending(t, answered, shared, 0)
	h.seedPending(t, old, shared, 8*24*time.Hour)
	h.seedPending(t, recent, personal, 3*24*time.Hour)
	_, err := h.conn.ExecContext(ctx, `UPDATE outbound_deliveries SET next_attempt_at = now() + interval '1 hour'
		WHERE activity_id = $1`, recent)
	require.NoError(t, err)

	w := h.worker(t, hosts.sender(), func(o *WorkerOptions) { o.HostContacts = contacts })
	worked, err := w.DeliverNext(ctx)
	require.NoError(t, err)
	require.True(t, worked)
	require.Len(t, hosts.at(goneHost), 1, "one POST, answered 410")

	assert.Equal(t, wantHeldHost, h.shedRow(t, answered, shared, wantHeldHost), "the delivery answered 410 is held, not poisoned")
	assert.Equal(t, wantHeldHost, h.shedRow(t, old, shared, wantHeldHost), "the 8-day-old delivery is held from now")
	assert.Equal(t, wantHeldHost, h.shedRow(t, recent, personal, wantHeldHost), "the 3-day-old delivery")
	contact, found := hostContact(t, contacts, goneHost)
	assert.True(t, found, "gone.example has a contact row")
	assert.NotNil(t, contact.DroppedAt, "gone.example is dropped")
	assert.Equal(t, "gone", contact.DropReason)
	cancelled, err := contacts.CancelExpiredHeld(ctx, time.Now())
	require.NoError(t, err)
	assert.Zero(t, cancelled, "held moments ago: nothing is past the hold window")

	h.enqueueAnnounce(t, h.sheddingEnqueuer(t, time.Now), newID, shared, personal, okInbox)
	assert.Equal(t, wantHeldHost, h.shedRow(t, newID, shared, wantHeldHost), "the new delivery to the shared inbox is held")
	assert.Equal(t, wantPendingRow, h.shedRow(t, newID, okInbox, wantPendingRow), "ok.example gets the new Announce")
	assert.Equal(t, 1, h.followerRows(t, gdGroupOneDID, "https://gone.example/u/1"))
	assert.Equal(t, 1, h.followerRows(t, gdGroupOneDID, "https://gone.example/u/2"))

	restored, err := contacts.Restore(ctx, goneHost, time.Now())
	require.NoError(t, err)
	assert.False(t, restored, "a gone host is never restored")
	assert.Equal(t, wantHeldHost, h.shedRow(t, answered, shared, wantHeldHost), "the 410'd delivery stays held")
	assert.Equal(t, wantHeldHost, h.shedRow(t, newID, shared, wantHeldHost), "the new delivery stays held")
}

// B7b (design note D4): a 410 from a follower's personal inbox is an
// ordinary failure of the host: the delivery is released for a retry, not
// poisoned, the next one queued to the same inbox is not ended, and the
// host is not dropped: another inbox on it still gets its delivery, and the
// follower row stays.
func TestHostShedding_PersonalInboxGoneIsAnOrdinaryFailure(t *testing.T) {
	const (
		host     = "mixed.example"
		goneBox  = "https://mixed.example/u/gone/inbox"
		liveBox  = "https://mixed.example/inbox"
		first    = "https://coves.social/ap/activity/shed-personal-1"
		second   = "https://coves.social/ap/activity/shed-personal-2"
		toLiveID = "https://coves.social/ap/activity/shed-personal-live"
	)
	ctx := context.Background()
	h := newGroupDeliveryHarness(t)
	contacts := store.NewHostContacts(h.conn)
	hosts := newPacingHosts(t, map[string]hostResponder{host: func(w http.ResponseWriter, r *http.Request, _ int) {
		if r.URL.Path == "/u/gone/inbox" {
			w.WriteHeader(http.StatusGone)
			return
		}
		w.WriteHeader(http.StatusAccepted)
	}})
	h.follow(t, gdGroupOneDID, "https://mixed.example/u/gone", goneBox)
	h.followShared(t, gdGroupOneDID, "https://mixed.example/u/live", liveBox)
	h.seedPending(t, first, goneBox, 0)
	h.seedPending(t, second, goneBox, 0)
	h.seedPending(t, toLiveID, liveBox, 0)

	w := h.worker(t, hosts.sender(), func(o *WorkerOptions) { o.HostContacts = contacts })
	for i := 0; i < 3; i++ {
		_, err := w.DeliverNext(ctx)
		require.NoError(t, err)
	}

	wantRetried := shedRow{state: string(store.DeliveryStatePending), errorClass: store.DeliveryClassInboxGone}
	assert.Equal(t, wantRetried, h.shedRow(t, first, goneBox, wantRetried), "the delivery answered 410 is released for a retry")
	assert.Equal(t, wantPendingRow, h.shedRow(t, second, goneBox, wantPendingRow), "the follower's next delivery waits behind it")
	assert.Equal(t, 1, deliveredCount(t, h, toLiveID), "the shared inbox on the same host still gets its delivery")
	contact, _ := hostContact(t, contacts, host)
	assert.Nil(t, contact.DroppedAt, "a personal inbox's 410 does not drop the host")
	assert.Equal(t, 1, h.followerRows(t, gdGroupOneDID, "https://mixed.example/u/gone"), "the follower row stays")
	gotGone := 0
	for _, a := range hosts.at(host) {
		if a.inbox == goneBox {
			gotGone++
		}
	}
	assert.Equal(t, 1, gotGone, "one POST to the gone inbox")
}

// B8: restoring a dead host releases its held deliveries in their original
// order per (Group, inbox) and they are delivered, one that passed 7 days
// while held among them: no failure confirmed the host dead after its
// window, and the host answers again. The next Announce targets the host
// again.
func TestHostShedding_RestoreReleasesHeldInOrder(t *testing.T) {
	const (
		host  = "back.example"
		x1    = "https://coves.social/ap/activity/shed-restore-x1"
		x2    = "https://coves.social/ap/activity/shed-restore-x2"
		y1    = "https://coves.social/ap/activity/shed-restore-y1"
		aged  = "https://coves.social/ap/activity/shed-restore-aged"
		newID = "https://coves.social/ap/activity/shed-restore-new"
	)
	ctx := context.Background()
	h := newGroupDeliveryHarness(t)
	contacts := store.NewHostContacts(h.conn)
	hosts := newPacingHosts(t, map[string]hostResponder{host: answer(http.StatusAccepted)})
	inboxes := followInboxes(t, h, host, 3)
	inboxX, inboxY, inboxZ := inboxes[0], inboxes[1], inboxes[2]
	t0 := time.Now()
	h.seedPending(t, aged, inboxZ, 0)
	require.NoError(t, contacts.Drop(ctx, host, store.HostDropReasonDead, t0))
	h.seedPending(t, x1, inboxX, 0)
	h.seedPending(t, y1, inboxY, 0)
	h.seedPending(t, x2, inboxX, 0)
	// The rows written pending to the dropped host are held by the next
	// sweep, two days after the first hold.
	held, err := contacts.HoldPendingOnDroppedHosts(ctx, t0.Add(2*24*time.Hour))
	require.NoError(t, err)
	require.Equal(t, int64(3), held)
	for _, held := range []struct{ id, inbox string }{{x1, inboxX}, {x2, inboxX}, {y1, inboxY}, {aged, inboxZ}} {
		assert.Equal(t, wantHeldHost, h.shedRow(t, held.id, held.inbox, wantHeldHost), "back.example's %s is held", held.id)
	}

	now := t0.Add(8 * 24 * time.Hour)
	restored, err := contacts.Restore(ctx, host, now)
	require.NoError(t, err)
	assert.True(t, restored, "Restore reports the dropped host restored")
	assert.Equal(t, wantPendingRow, h.shedRow(t, aged, inboxZ, wantPendingRow), "the row held 8 days is released too")
	cancelled, err := contacts.CancelExpiredHeld(ctx, now)
	require.NoError(t, err)
	assert.Zero(t, cancelled, "nothing held is left to cancel")

	// The worker's clock runs 8 days ahead of the wall clock.
	later := func() time.Time { return time.Now().Add(8 * 24 * time.Hour) }
	w := h.worker(t, hosts.sender(), func(o *WorkerOptions) {
		o.HostContacts = contacts
		o.Now = later
	})
	runWorkers(t, w, 4)
	await(t, "x1, x2, y1 and the aged row delivered", func() bool { return deliveredCount(t, h, x1, x2, y1, aged) == 4 })

	gotX, gotY := []string{}, []string{}
	for _, a := range hosts.at(host) {
		switch a.inbox {
		case inboxX:
			gotX = append(gotX, a.activityID)
		case inboxY:
			gotY = append(gotY, a.activityID)
		}
	}
	assert.Equal(t, []string{x1, x2}, gotX, "arrival order at inbox X")
	assert.Equal(t, []string{y1}, gotY, "arrivals at inbox Y")
	contact, found := hostContact(t, contacts, host)
	assert.True(t, found)
	assert.Nil(t, contact.DroppedAt, "back.example is no longer dropped")

	h.enqueueAnnounce(t, h.sheddingEnqueuer(t, later), newID, inboxX)
	assert.Equal(t, wantPendingRow, h.shedRow(t, newID, inboxX, wantPendingRow), "the next Announce targets back.example again")
}

// nodeinfoHost serves a nodeinfo listing and document for its host, or 500
// while failing is set.
type nodeinfoHost struct {
	failing atomic.Bool
	gets    atomic.Int32
}

func newNodeinfoHost(t *testing.T, host string) (*nodeinfoHost, string) {
	t.Helper()
	n := &nodeinfoHost{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n.gets.Add(1)
		if n.failing.Load() {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/.well-known/nodeinfo":
			_, _ = fmt.Fprintf(w, `{"links":[{"rel":"http://nodeinfo.diaspora.software/ns/schema/2.0","href":"https://%s/nodeinfo/2.0"}]}`, host)
		case "/nodeinfo/2.0":
			_, _ = fmt.Fprint(w, `{"version":"2.0","software":{"name":"lemmy","version":"0.19.5"}}`)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	return n, srv.Listener.Addr().String()
}

// B10: the probe restores a dead host whose nodeinfo answers, on its
// schedule: no probe before 72 hours after the drop, a failing probe at 72
// hours leaves it dropped, a host that answers an hour later is not probed
// again until its 1-week probe, which restores it with its held delivery
// pending. A host whose nodeinfo keeps failing stays dropped.
func TestHostShedding_ScheduledProbeRestores(t *testing.T) {
	const (
		probeHost = "probe.example"
		darkHost  = "dark.example"
		heldID    = "https://coves.social/ap/activity/shed-probe-held"
	)
	ctx := context.Background()
	h := newGroupDeliveryHarness(t)
	contacts := store.NewHostContacts(h.conn)
	probeServer, probeAddr := newNodeinfoHost(t, probeHost)
	darkServer, darkAddr := newNodeinfoHost(t, darkHost)
	probeServer.failing.Store(true)
	darkServer.failing.Store(true)

	inbox := followInboxes(t, h, probeHost, 1)[0]
	darkInbox := followInboxes(t, h, darkHost, 1)[0]
	h.seedPending(t, heldID, inbox, 0)
	h.seedPending(t, "https://coves.social/ap/activity/shed-probe-dark", darkInbox, 0)
	t0 := time.Now()
	require.NoError(t, contacts.Drop(ctx, probeHost, store.HostDropReasonDead, t0))
	require.NoError(t, contacts.Drop(ctx, darkHost, store.HostDropReasonDead, t0))

	fetcher, err := nodeinfo.NewFetcher(&http.Client{Transport: hostRewrite{routes: map[string]string{
		probeHost: probeAddr, darkHost: darkAddr,
	}}}, "tidepool-test/1.0")
	require.NoError(t, err)
	var clock atomic.Int64
	clock.Store(t0.UnixNano())
	probe, err := NewHostProbe(HostProbeOptions{
		Contacts:   contacts,
		Instances:  store.NewInstances(h.conn),
		Discoverer: fetcher,
		Scheme:     "https",
		Now:        func() time.Time { return time.Unix(0, clock.Load()) },
	})
	require.NoError(t, err)

	dropped := func(host string) bool {
		c, found := hostContact(t, contacts, host)
		return found && c.DroppedAt != nil
	}

	require.NoError(t, probe.RunOnce(ctx))
	assert.Zero(t, darkServer.gets.Load(), "no probe before 72 hours after the drop")

	clock.Store(t0.Add(store.HostProbeOffset(0)).UnixNano())
	require.NoError(t, probe.RunOnce(ctx))
	assert.True(t, dropped(probeHost), "a failing probe leaves probe.example dropped")

	probeServer.failing.Store(false)
	clock.Store(t0.Add(store.HostProbeOffset(0) + time.Hour).UnixNano())
	require.NoError(t, probe.RunOnce(ctx))
	assert.True(t, dropped(probeHost), "probe.example is not probed again before its 1-week probe")

	clock.Store(t0.Add(store.HostProbeOffset(1)).UnixNano())
	require.NoError(t, probe.RunOnce(ctx))
	contact, found := hostContact(t, contacts, probeHost)
	assert.True(t, found, "probe.example has a contact row")
	assert.Nil(t, contact.DroppedAt, "the 1-week probe restores probe.example")
	assert.NotNil(t, contact.LastNodeinfoAt, "the successful probe is a nodeinfo response")
	assert.Equal(t, wantPendingRow, h.shedRow(t, heldID, inbox, wantPendingRow), "the held delivery is released")
	assert.True(t, dropped(darkHost), "dark.example, whose nodeinfo keeps failing, stays dropped")
	assert.Positive(t, darkServer.gets.Load(), "dark.example was probed")
}

// B11: the worker re-checks the host's recorded drop when it claims a Group
// delivery: a host dropped after the row was enqueued, or dropped before a
// path that does not shed enqueued it, gets no POST and the row is held.
func TestHostShedding_ClaimTimeHold(t *testing.T) {
	const (
		host     = "claim.example"
		inbox    = "https://claim.example/inbox/1"
		activity = "https://coves.social/ap/activity/shed-claim"
	)
	for _, tc := range []struct {
		name       string
		arrange    func(t *testing.T, h *groupDeliveryHarness, contacts store.HostContacts)
		wantReason string
	}{
		{
			name: "dropped after enqueue",
			arrange: func(t *testing.T, h *groupDeliveryHarness, contacts store.HostContacts) {
				require.NoError(t, contacts.RecordDeliverySuccess(context.Background(), host, time.Now()))
				h.enqueueAnnounce(t, h.sheddingEnqueuer(t, time.Now), activity, inbox)
				require.NoError(t, contacts.Drop(context.Background(), host, store.HostDropReasonGone, time.Now()))
			},
			wantReason: "gone",
		},
		{
			name: "enqueued by a path that does not shed, after a dead drop",
			arrange: func(t *testing.T, h *groupDeliveryHarness, contacts store.HostContacts) {
				require.NoError(t, contacts.Drop(context.Background(), host, store.HostDropReasonDead, time.Now()))
				h.seedPending(t, activity, inbox, 0)
			},
			wantReason: "dead",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newGroupDeliveryHarness(t)
			contacts := store.NewHostContacts(h.conn)
			h.follow(t, gdGroupOneDID, "https://claim.example/u/1", inbox)
			tc.arrange(t, h, contacts)
			require.Equal(t, 1, h.rowsTo(t, activity, inbox), "the delivery was enqueued")

			sender := &fakeSender{}
			w := h.worker(t, sender, func(o *WorkerOptions) { o.HostContacts = contacts })
			_, err := w.DeliverNext(context.Background())
			require.NoError(t, err)

			assert.Equal(t, []string{}, postedIDs(t, sender), "nothing is POSTed to claim.example")
			assert.Equal(t, wantHeldHost, h.shedRow(t, activity, inbox, wantHeldHost))
			contact, found := hostContact(t, contacts, host)
			assert.True(t, found, "claim.example has a contact row")
			assert.NotNil(t, contact.DroppedAt, "claim.example is dropped")
			assert.Equal(t, tc.wantReason, contact.DropReason)
		})
	}
}

// testProbe is a HostProbe over routes (host to httptest address) on clock.
func testProbe(t *testing.T, h *groupDeliveryHarness, contacts store.HostContacts, routes map[string]string,
	clock *atomic.Int64) *HostProbe {
	t.Helper()
	fetcher, err := nodeinfo.NewFetcher(&http.Client{Transport: hostRewrite{routes: routes}}, "tidepool-test/1.0")
	require.NoError(t, err)
	probe, err := NewHostProbe(HostProbeOptions{
		Contacts:   contacts,
		Instances:  store.NewInstances(h.conn),
		Discoverer: fetcher,
		Scheme:     "https",
		Now:        func() time.Time { return time.Unix(0, clock.Load()) },
	})
	require.NoError(t, err)
	return probe
}

// A probe pass cancels host_dropped_stale the held deliveries of hosts that
// never came back once 30 days have passed since their hold and a failed
// probe after that confirms the host dead.
func TestHostShedding_ProbePassCancelsHeldPastWindow(t *testing.T) {
	const (
		host    = "never.example"
		agedID  = "https://coves.social/ap/activity/shed-never-aged"
		youngID = "https://coves.social/ap/activity/shed-never-young"
	)
	ctx := context.Background()
	h := newGroupDeliveryHarness(t)
	contacts := store.NewHostContacts(h.conn)
	server, addr := newNodeinfoHost(t, host)
	server.failing.Store(true)
	inboxes := followInboxes(t, h, host, 2)
	t0 := time.Now()
	h.seedPending(t, agedID, inboxes[0], 0)
	require.NoError(t, contacts.Drop(ctx, host, store.HostDropReasonDead, t0))
	h.seedPending(t, youngID, inboxes[1], 0)
	var clock atomic.Int64
	clock.Store(t0.Add(2 * 24 * time.Hour).UnixNano())
	probe := testProbe(t, h, contacts, map[string]string{host: addr}, &clock)
	require.NoError(t, probe.RunOnce(ctx), "the pass two days on holds the row written pending to the dead host")
	require.Equal(t, wantHeldHost, h.shedRow(t, youngID, inboxes[1], wantHeldHost))

	clock.Store(t0.Add(31 * 24 * time.Hour).UnixNano())
	require.NoError(t, probe.RunOnce(ctx))

	assert.Equal(t, wantCancelOld, h.shedRow(t, agedID, inboxes[0], wantCancelOld), "held past 30 days")
	assert.Equal(t, wantHeldHost, h.shedRow(t, youngID, inboxes[1], wantHeldHost), "held under 30 days")
}

// Blocking a dropped host cancels its held deliveries host_blocked, so a
// later restore has nothing of the blocked host's to release.
func TestHostShedding_BlockCancelsHeldDeliveries(t *testing.T) {
	const (
		host = "blockme.example"
		id   = "https://coves.social/ap/activity/shed-block-held"
	)
	ctx := context.Background()
	h := newGroupDeliveryHarness(t)
	testutil.TruncateIfExists(t, h.conn, "blocked_hosts")
	contacts := store.NewHostContacts(h.conn)
	inbox := followInboxes(t, h, host, 1)[0]
	h.seedPending(t, id, inbox, 0)
	require.NoError(t, contacts.Drop(ctx, host, store.HostDropReasonDead, time.Now()))
	require.Equal(t, wantHeldHost, h.shedRow(t, id, inbox, wantHeldHost))

	_, err := store.NewBlockedHosts(h.conn).Add(ctx, store.BlockedHost{Host: host, Reason: "test", CreatedBy: "test"})
	require.NoError(t, err)

	want := shedRow{state: string(store.DeliveryStateCancelled), errorClass: store.CancelClassHostBlocked}
	assert.Equal(t, want, h.shedRow(t, id, inbox, want))
}

// The 30-day keep window runs from when a delivery was held on its host, not
// from when it was queued: a delivery queued 8 days ago (a kill switch,
// OUTBOUND_DISABLED, a long freeze) whose host is dead when it is finally
// claimed is held, never cancelled, and a restore sends it.
func TestHostShedding_HoldWindowRunsFromTheHold(t *testing.T) {
	const (
		host = "parked.example"
		id   = "https://coves.social/ap/activity/shed-parked-8d"
	)
	ctx := context.Background()
	h := newGroupDeliveryHarness(t)
	contacts := store.NewHostContacts(h.conn)
	inbox := followInboxes(t, h, host, 1)[0]
	require.NoError(t, contacts.Drop(ctx, host, store.HostDropReasonDead, time.Now()))
	h.seedPending(t, id, inbox, 8*24*time.Hour)

	sender := &fakeSender{}
	w := h.worker(t, sender, func(o *WorkerOptions) { o.HostContacts = contacts })
	_, err := w.DeliverNext(ctx)
	require.NoError(t, err)
	assert.Equal(t, []string{}, postedIDs(t, sender), "nothing is POSTed to the dead host")
	assert.Equal(t, wantHeldHost, h.shedRow(t, id, inbox, wantHeldHost), "held at claim, not cancelled")

	cancelled, err := contacts.CancelExpiredHeld(ctx, time.Now())
	require.NoError(t, err)
	assert.Zero(t, cancelled, "held moments ago: nothing past the window")
	_, err = contacts.Restore(ctx, host, time.Now())
	require.NoError(t, err)
	assert.Equal(t, wantPendingRow, h.shedRow(t, id, inbox, wantPendingRow), "the restore releases it")
}

// failingRestoreContacts fails the first Restore, as a deadlock or a timeout
// over a large held backlog would.
type failingRestoreContacts struct {
	store.HostContacts
	failures atomic.Int32
}

func (c *failingRestoreContacts) Restore(ctx context.Context, host string, at time.Time) (bool, error) {
	if c.failures.Add(1) == 1 {
		return false, fmt.Errorf("restore %q: injected failure", host)
	}
	return c.HostContacts.Restore(ctx, host, at)
}

// A probe whose nodeinfo answered but whose Restore failed is not recorded as
// a probe: the host stays due, and the next pass probes it again and
// restores it.
func TestHostShedding_FailedRestoreKeepsHostDueForProbe(t *testing.T) {
	const (
		host   = "retry.example"
		heldID = "https://coves.social/ap/activity/shed-retry-held"
	)
	ctx := context.Background()
	h := newGroupDeliveryHarness(t)
	contacts := &failingRestoreContacts{HostContacts: store.NewHostContacts(h.conn)}
	server, addr := newNodeinfoHost(t, host)
	inbox := followInboxes(t, h, host, 1)[0]
	h.seedPending(t, heldID, inbox, 0)
	t0 := time.Now()
	require.NoError(t, contacts.Drop(ctx, host, store.HostDropReasonDead, t0))

	var clock atomic.Int64
	clock.Store(t0.Add(store.HostProbeOffset(0)).UnixNano())
	probe := testProbe(t, h, contacts, map[string]string{host: addr}, &clock)
	require.Error(t, probe.RunOnce(ctx), "the injected Restore failure is reported")
	assert.Equal(t, wantHeldHost, h.shedRow(t, heldID, inbox, wantHeldHost), "still held after the failed restore")

	clock.Store(t0.Add(store.HostProbeOffset(0) + time.Minute).UnixNano())
	require.NoError(t, probe.RunOnce(ctx))
	assert.Equal(t, int32(2), contacts.failures.Load(), "the host was probed again a minute later")
	contact, _ := hostContact(t, contacts, host)
	assert.Nil(t, contact.DroppedAt, "the second probe restores the host")
	assert.Equal(t, wantPendingRow, h.shedRow(t, heldID, inbox, wantPendingRow), "the held delivery is released")
	assert.Positive(t, server.gets.Load())
}
