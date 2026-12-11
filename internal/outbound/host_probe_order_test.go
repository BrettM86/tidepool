package outbound

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/store"
	"tidepool/internal/testutil"
)

// failingCancelContacts fails every CancelExpiredHeld.
type failingCancelContacts struct {
	store.HostContacts
}

func (failingCancelContacts) CancelExpiredHeld(context.Context, time.Time, ...string) (int64, error) {
	return 0, fmt.Errorf("cancel expired held: injected failure")
}

// Final review r4 S2: the probe pass probes and restores before it cancels
// expired holds, and a failed cancel skips no probe.
func TestHostShedding_ProbeRunsWhenTheExpiredHoldCancelFails(t *testing.T) {
	const (
		host   = "back.example"
		heldID = "https://coves.social/ap/activity/probe-order-held"
	)
	ctx := context.Background()
	h := newGroupDeliveryHarness(t)
	contacts := failingCancelContacts{store.NewHostContacts(h.conn)}
	_, addr := newNodeinfoHost(t, host)
	inbox := followInboxes(t, h, host, 1)[0]
	h.seedPending(t, heldID, inbox, 0)
	require.NoError(t, contacts.Drop(ctx, host, store.HostDropReasonDead, time.Now()))

	var clock atomic.Int64
	clock.Store(time.Now().Add(store.HostProbeOffset(0)).UnixNano()) // the first probe is due
	require.Error(t, testProbe(t, h, contacts, map[string]string{host: addr}, &clock).RunOnce(ctx),
		"the cancel failure is reported")
	contact, _ := hostContact(t, contacts, host)
	assert.Nil(t, contact.DroppedAt, "the host was still probed and restored")
	assert.Equal(t, wantPendingRow, h.shedRow(t, heldID, inbox, wantPendingRow))
}

// Design note D7: the probe runs only for dead hosts that have held rows,
// on their schedule. A dead host with a held row is due, whether or not a follower is
// left on it (an owed row stays held until its Restore); a dead host with
// nothing held, a gone host and a blocked host are not.
func TestHostShedding_DueForProbeListsOnlyDeadHostsWithHeldRows(t *testing.T) {
	ctx := context.Background()
	h := newGroupDeliveryHarness(t)
	testutil.TruncateIfExists(t, h.conn, "blocked_hosts")
	contacts := store.NewHostContacts(h.conn)
	now := time.Now()
	followedInbox := followInboxes(t, h, "followed.example", 1)[0]
	h.seedPending(t, "https://coves.social/ap/activity/due-followed", followedInbox, 0)
	enqueueOutageBan(t, h, "https://coves.social/ap/activity/due-followerless-ban", "https://followerless.example/inbox")
	followInboxes(t, h, "empty.example", 1)
	goneInbox := followInboxes(t, h, "gone.example", 1)[0]
	h.seedPending(t, "https://coves.social/ap/activity/due-gone", goneInbox, 0)
	blockedInbox := followInboxes(t, h, "blocked.example", 1)[0]
	h.seedPending(t, "https://coves.social/ap/activity/due-blocked", blockedInbox, 0)
	for _, host := range []string{"followed.example", "followerless.example", "empty.example", "blocked.example"} {
		require.NoError(t, contacts.Drop(ctx, host, store.HostDropReasonDead, now))
	}
	require.NoError(t, contacts.Drop(ctx, "gone.example", store.HostDropReasonGone, now))
	_, err := store.NewBlockedHosts(h.conn).Add(ctx, store.BlockedHost{Host: "blocked.example", Reason: "test", CreatedBy: "test"})
	require.NoError(t, err)

	hosts, err := contacts.DueForProbe(ctx, now.Add(store.HostProbeOffset(0)-time.Minute))
	require.NoError(t, err)
	assert.Empty(t, hosts, "no host is probed before 72h after its drop")
	hosts, err = contacts.DueForProbe(ctx, now.Add(store.HostProbeOffset(0)))
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"followed.example", "followerless.example"}, hosts)
}

// Final review r4 S5: a Delete written pending to a dropped host while its
// Create is held (an enqueue that could not take the host's lock) stays
// after the Create once the host is restored: the claim refuses the Delete
// while the Create is held on its line, and the restore releases the Create
// at its own seq, ahead of the Delete.
func TestHostShedding_RestoreKeepsADeleteWrittenPendingAfterItsHeldCreate(t *testing.T) {
	const (
		host     = "reorder.example"
		createID = "https://coves.social/ap/activity/reorder-create"
		deleteID = "https://coves.social/ap/activity/reorder-delete"
	)
	ctx := context.Background()
	h := newGroupDeliveryHarness(t)
	contacts := store.NewHostContacts(h.conn)
	inbox := followInboxes(t, h, host, 1)[0]
	h.seedPending(t, createID, inbox, 0)
	require.NoError(t, contacts.Drop(ctx, host, store.HostDropReasonDead, time.Now()))
	h.seedPending(t, deleteID, inbox, 0)
	require.Equal(t, wantHeldHost, h.shedRow(t, createID, inbox, wantHeldHost))

	_, err := contacts.RecordVerifiedInbound(ctx, host, time.Now())
	require.NoError(t, err)
	restored, err := contacts.Restore(ctx, host, time.Now())
	require.NoError(t, err)
	require.True(t, restored)

	sender := &fakeSender{}
	w := h.worker(t, sender, nil)
	for range 2 {
		worked, err := w.DeliverNext(ctx)
		require.NoError(t, err)
		require.True(t, worked)
	}
	assert.Equal(t, []string{createID, deleteID}, postedIDs(t, sender), "the Create goes out before its Delete")
}
