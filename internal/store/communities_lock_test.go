package store

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"tidepool/internal/db"
	"tidepool/internal/testutil"
)

// smallPool opens a second handle on the test database capped at maxOpen
// connections, so a test can reproduce pool exhaustion without starving the
// shared harness handle.
func smallPool(t *testing.T, maxOpen int) Communities {
	t.Helper()
	testDB(t) // migrate and truncate through the shared harness
	database, err := db.Open(context.Background(), testutil.DatabaseURL(t))
	require.NoError(t, err)
	database.SetMaxOpenConns(maxOpen)
	// Close waits for in-flight queries; bound it so a deadlocked pool fails
	// this test instead of hanging the package behind it.
	t.Cleanup(func() {
		closed := make(chan struct{})
		go func() {
			_ = database.Close()
			close(closed)
		}()
		select {
		case <-closed:
		case <-time.After(5 * time.Second):
			t.Error("the small pool did not close; its connections are still held")
		}
	})
	return NewCommunities(database)
}

// A lock holder makes its store calls on the pool, beside the connection its
// lock transaction pins, so concurrent lockers must never pin every pooled
// connection: on a two-connection pool, six concurrent lockers on the same
// and different communities, each making a store call while holding the
// lock, all finish.
func TestCommunities_LockSubscriptionDoesNotExhaustThePool(t *testing.T) {
	repo := smallPool(t, 2)
	ctx := context.Background()
	_, err := repo.UpsertCommunity(ctx, testCommunity())
	require.NoError(t, err)

	const lockers = 6
	errs := make(chan error, lockers)
	var wg sync.WaitGroup
	for i := range lockers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			groupIRI := testAPGroupID
			if i%2 == 1 {
				groupIRI = fmt.Sprintf("%s-other-%d", testAPGroupID, i)
			}
			release, err := repo.LockSubscription(ctx, groupIRI)
			if err != nil {
				errs <- err
				return
			}
			_, getErr := repo.GetByAPGroupID(ctx, testAPGroupID)
			if releaseErr := release(); releaseErr != nil {
				errs <- releaseErr
				return
			}
			errs <- getErr
		}()
	}
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(20 * time.Second):
		t.Fatal("concurrent subscription lockers deadlocked the connection pool")
	}
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
}

// A caller waiting for admission to the subscription lock stops waiting when
// its context is cancelled.
func TestCommunities_LockSubscriptionAdmissionWaitHonoursCancel(t *testing.T) {
	repo := smallPool(t, 2)
	ctx := context.Background()

	release, err := repo.LockSubscription(ctx, testAPGroupID)
	require.NoError(t, err)
	t.Cleanup(func() { _ = release() })

	waitCtx, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
	defer cancel()
	waited := make(chan error, 1)
	go func() {
		_, lockErr := repo.LockSubscription(waitCtx, testAPGroupID+"-other")
		waited <- lockErr
	}()
	select {
	case err := <-waited:
		require.ErrorIs(t, err, context.DeadlineExceeded)
	case <-time.After(10 * time.Second):
		t.Fatal("a cancelled admission wait did not stop")
	}
}
