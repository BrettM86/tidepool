package outbound

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/store"
)

// A later row written pending on a dead host's (Group, inbox) line (an
// enqueue that could not take the host's contact lock) behind an earlier
// row held on the host is never claimed while the earlier row is held. A
// Restore that commits between such a claim's unlocked drop read and its
// hold would otherwise let the later row go out ahead of the earlier one, so
// only the claim's refusal of a row behind a host-held one keeps the line's
// order (docs/PROTOCOL.md "Group delivery retry, outage and settle").
func TestHostRestoreRacingAClaimNeverSendsTheLaterRowFirst(t *testing.T) {
	const host = "held-ahead.example"
	ctx := context.Background()
	s := newDeliverySpecWorld(t, host)
	inbox := followInboxes(t, s.h, host, 1)[0]
	earlier, later := specActivity("held-ahead-ban"), specActivity("held-ahead-create")
	specOwedBan.enqueue(t, s, earlier, inbox)

	s.step(t, time.Minute)
	s.retrySteps(t, specStepsToDead, false)
	require.Equal(t, "dead", s.dropReason(t, host), "the host is dead after 72h of failures")
	require.Equal(t, specHeldHost, s.state(t, earlier, inbox), "the earlier ban is held")

	// The later row's enqueue misses the host's contact lock: written pending.
	locker, err := s.h.conn.BeginTx(ctx, nil)
	require.NoError(t, err)
	require.NoError(t, store.LockHostContactTx(ctx, locker, host))
	specCreate.enqueue(t, s, later, inbox)
	require.NoError(t, locker.Rollback())
	require.Equal(t, specPending, s.state(t, later, inbox), "the later row is written pending")

	// The host answers again; a restore commits inside a claim's window.
	s.peers.answerAll(http.StatusAccepted)
	raced := false
	s.w.beforeHostHold = func() {
		if raced {
			return
		}
		raced = true
		_, err := s.contacts.Restore(ctx, host, s.clock.Now())
		require.NoError(t, err)
	}
	sentBefore := len(s.peers.postsTo(host, "/inbox/1"))
	s.step(t, time.Minute)
	assert.NotContains(t, s.peers.postsTo(host, "/inbox/1")[sentBefore:], later,
		"the later row is not claimed while the earlier row on its line is held")

	restored, err := s.contacts.Restore(ctx, host, s.clock.Now())
	require.NoError(t, err)
	assert.Equal(t, !raced, restored, "the restore clears the dead drop unless the race already did")
	drain(t, s.w)
	assert.Equal(t, []string{earlier, later}, s.peers.postsTo(host, "/inbox/1")[sentBefore:],
		"after the restore the earlier row is sent, then the later, once each")
	assert.Equal(t, store.DeliveryStateDelivered, s.h.delivery(t, earlier, inbox).State)
	assert.Equal(t, store.DeliveryStateDelivered, s.h.delivery(t, later, inbox).State)
}
