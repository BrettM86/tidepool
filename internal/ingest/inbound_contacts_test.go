package ingest

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/store"
)

// restoreCountingContacts is a dropped host whose Restore fails (or blocks
// until release is closed) and is counted.
type restoreCountingContacts struct {
	store.HostContacts
	mu       sync.Mutex
	restores int
	release  chan struct{}
	done     chan struct{}
}

func (c *restoreCountingContacts) RecordVerifiedInbound(context.Context, string, time.Time) (bool, error) {
	return true, nil
}

func (c *restoreCountingContacts) Restore(context.Context, string, time.Time) (bool, error) {
	c.mu.Lock()
	c.restores++
	c.mu.Unlock()
	if c.release != nil {
		<-c.release
	}
	defer func() { c.done <- struct{}{} }()
	return false, errors.New("restore failed")
}

func (c *restoreCountingContacts) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.restores
}

// Final review r4 S1: a failed Restore is retried after a backoff, not on
// every verified delivery, and never while one is still running.
func TestInboundContacts_FailedRestoreBacksOff(t *testing.T) {
	ctx := context.Background()
	contacts := &restoreCountingContacts{done: make(chan struct{}, 8)}
	c := newInboundContacts(contacts, slog.New(slog.NewTextHandler(io.Discard, nil)))
	now := time.Now()

	require.NoError(t, c.record(ctx, "dead.example", now))
	<-contacts.done
	require.Eventually(t, func() bool { return !c.restoreRunning("dead.example") }, 5*time.Second, time.Millisecond)
	for i := 1; i <= 5; i++ {
		require.NoError(t, c.record(ctx, "dead.example", now.Add(time.Duration(i)*time.Second)))
	}
	assert.Equal(t, 1, contacts.count(), "deliveries within the backoff start no new restore")

	require.NoError(t, c.record(ctx, "dead.example", now.Add(inboundContactInterval+time.Second)))
	<-contacts.done
	assert.Equal(t, 2, contacts.count(), "the next delivery after the backoff retries the restore")
}

func TestInboundContacts_NoSecondRestoreWhileOneRuns(t *testing.T) {
	ctx := context.Background()
	contacts := &restoreCountingContacts{release: make(chan struct{}), done: make(chan struct{}, 8)}
	c := newInboundContacts(contacts, slog.New(slog.NewTextHandler(io.Discard, nil)))
	now := time.Now()

	require.NoError(t, c.record(ctx, "slow.example", now))
	require.Eventually(t, func() bool { return contacts.count() == 1 }, 5*time.Second, time.Millisecond)
	require.NoError(t, c.record(ctx, "slow.example", now.Add(10*inboundContactInterval)))
	close(contacts.release)
	<-contacts.done
	time.Sleep(50 * time.Millisecond)
	assert.Equal(t, 1, contacts.count(), "a restore in flight is not started again")
}

// restoreRunning reports whether host's restore is in flight.
func (c *inboundContacts) restoreRunning(host string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.restoring[host]
}
