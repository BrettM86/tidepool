package federationmetrics

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type fakeFollowerCounter struct {
	counts map[string]int64
	err    error
	calls  atomic.Int64
}

func (f *fakeFollowerCounter) CountByGroup(context.Context) (map[string]int64, error) {
	f.calls.Add(1)
	return f.counts, f.err
}

func TestSnapshot_ReportsFollowersLagDeliveriesAndRefusals(t *testing.T) {
	m := New()
	require.NoError(t, m.RefreshFollowers(t.Context(),
		&fakeFollowerCounter{counts: map[string]int64{"did:plc:groupa": 3, "did:plc:groupb": 1}}))
	m.RecordDelivery("a.example", "delivered")
	m.RecordDelivery("a.example", "delivered")
	m.RecordDelivery("b.example", "delivered")
	m.RecordDelivery("b.example", "poisoned")
	m.RecordFanoutLag(2 * time.Second)
	m.RecordFanoutLag(5 * time.Second)
	m.RecordRefusal("host_blocked")
	m.RecordRefusal("host_blocked")
	m.RecordRefusal("signer_mismatch")

	assert.Equal(t, Snapshot{
		FollowersPerGroup: map[string]int64{"did:plc:groupa": 3, "did:plc:groupb": 1},
		FanoutLag:         LagStats{Count: 2, TotalMilliseconds: 7000, MaxMilliseconds: 5000},
		Deliveries: map[string]map[string]int64{
			"a.example": {"delivered": 2},
			"b.example": {"delivered": 1, "poisoned": 1},
		},
		Refusals: map[string]int64{"host_blocked": 2, "signer_mismatch": 1},
	}, m.Snapshot())
}

// I4: reading the metrics never counts followers; only a refresh does.
func TestSnapshot_DoesNotReadTheStore(t *testing.T) {
	counter := &fakeFollowerCounter{counts: map[string]int64{"did:plc:groupa": 2}}
	m := New()
	require.NoError(t, m.RefreshFollowers(t.Context(), counter))
	for range 3 {
		assert.Equal(t, map[string]int64{"did:plc:groupa": 2}, m.Snapshot().FollowersPerGroup)
	}
	assert.Equal(t, int64(1), counter.calls.Load(), "only the refresh counted followers")
}

// S9: before any count, and after a failed one, followers per Group is null
// with the error, never an empty map that reads as zero followers.
func TestSnapshot_FollowerCountErrorIsNotZero(t *testing.T) {
	m := New()
	assert.Nil(t, m.Snapshot().FollowersPerGroup, "not counted yet")

	require.NoError(t, m.RefreshFollowers(t.Context(), &fakeFollowerCounter{counts: map[string]int64{"did:plc:groupa": 2}}))
	countErr := errors.New("count followers: connection refused")
	err := m.RefreshFollowers(t.Context(), &fakeFollowerCounter{err: countErr})
	require.ErrorIs(t, err, countErr)

	snapshot := m.Snapshot()
	assert.Nil(t, snapshot.FollowersPerGroup)
	assert.Contains(t, snapshot.FollowersError, "connection refused")
}

// I3: the per-host map holds at most maxDeliveryHosts hosts; deliveries to
// further hosts count under OtherHost, and known hosts keep counting.
func TestRecordDelivery_BoundsDistinctHosts(t *testing.T) {
	m := New()
	for i := range maxDeliveryHosts {
		m.RecordDelivery(fmt.Sprintf("h%d.example", i), "delivered")
	}
	m.RecordDelivery("late-one.example", "delivered")
	m.RecordDelivery("late-two.example", "poisoned")
	m.RecordDelivery("h0.example", "delivered")

	deliveries := m.Snapshot().Deliveries
	assert.Len(t, deliveries, maxDeliveryHosts+1)
	assert.Equal(t, map[string]int64{"delivered": 1, "poisoned": 1}, deliveries[OtherHost])
	assert.NotContains(t, deliveries, "late-one.example")
	assert.Equal(t, int64(2), deliveries["h0.example"]["delivered"])
}

// S8: a negative lag sample (the database and app clocks disagree) counts
// as zero.
func TestRecordFanoutLag_ClampsNegativeSamples(t *testing.T) {
	m := New()
	m.RecordFanoutLag(3 * time.Second)
	m.RecordFanoutLag(-2 * time.Second)

	assert.Equal(t, LagStats{Count: 2, TotalMilliseconds: 3000, MaxMilliseconds: 3000}, m.Snapshot().FanoutLag)
}

// I4: the refresh loop counts at once and then on every tick until its
// context ends.
func TestRunFollowerRefresh_RefreshesUntilCancelled(t *testing.T) {
	counter := &fakeFollowerCounter{counts: map[string]int64{"did:plc:groupa": 4}}
	m := New()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		m.RunFollowerRefresh(ctx, counter, 10*time.Millisecond, nil)
		close(done)
	}()
	require.Eventually(t, func() bool { return counter.calls.Load() >= 3 }, 5*time.Second, 5*time.Millisecond)
	cancel()
	<-done
	assert.Equal(t, map[string]int64{"did:plc:groupa": 4}, m.Snapshot().FollowersPerGroup)
}
