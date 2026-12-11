package materialize

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	internalerrors "tidepool/internal/errors"
	"tidepool/internal/repo"
	"tidepool/internal/store"
	"tidepool/internal/testutil"
)

// removeActorRow's #account event takes the global repo commit lock. A direct
// Create holds that lock and then takes the author's account lock;
// SetConsentState holds the account lock and then locks the bridged_actors
// row. A removal that deleted the row before taking the commit lock closed a
// three-way cycle. The shared order is: commit lock, account lock,
// bridged_actors row.
func TestRemoveActorRow_TakesTheCommitLockBeforeTheActorRow(t *testing.T) {
	const (
		did  = "did:plc:ewvi7nxzyoun6zhxrhs64oiz"
		apID = "https://my-lemmy.org/u/alice"
	)
	h := newHarness(t)
	database := testutil.DB(t)
	ctx := context.Background()
	_, err := h.actors.UpsertActor(ctx, store.BridgedActor{
		APActorID: apID, ActorType: store.ActorTypePerson, DID: did,
		Handle: "alice.my-lemmy.org.ap.tidepool.test", ConsentState: store.ConsentStateOK,
	})
	require.NoError(t, err)

	// The direct Create: the commit lock, held from the start.
	create, err := database.BeginTx(ctx, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = create.Rollback() })
	_, err = create.ExecContext(ctx, `SET LOCAL lock_timeout = '10s'`)
	require.NoError(t, err)
	require.NoError(t, repo.LockCommitsTx(ctx, create))

	removeDone := make(chan error, 1)
	go func() { removeDone <- h.m.removeActorRow(ctx, apID, did) }()
	waitForLockWaiters(t, database, 1, nil)

	consentDone := make(chan error, 1)
	go func() { consentDone <- h.actors.SetConsentState(ctx, apID, store.ConsentStateNoBridge) }()
	// The flip either finishes (the removal waits on the commit lock without
	// the actor row) or blocks on the row the removal deleted.
	waitForLockWaiters(t, database, 2, consentDone)

	// The Create's account lock, as refuseDeletedAuthorTx takes it.
	require.NoError(t, store.LockAccountTx(ctx, create, did),
		"the Create's account lock must not deadlock against the removal and the consent flip")
	require.NoError(t, create.Commit())

	select {
	case err := <-removeDone:
		require.NoError(t, err, "the removal must not deadlock")
	case <-time.After(30 * time.Second):
		t.Fatal("the removal never finished")
	}
	select {
	case err := <-consentDone:
		// The removal may have committed first: the flip then finds no row.
		if err != nil {
			require.True(t, internalerrors.IsNotFound(err), "the consent flip must not deadlock: %v", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("the consent flip never finished")
	}
}

// waitForLockWaiters waits until want backends are blocked on a lock, or until
// done (when not nil) delivers a result, which it puts back. Other test
// binaries waiting on testutil's session lock (pg_advisory_lock) are not
// counted.
func waitForLockWaiters(t *testing.T, database *sql.DB, want int, done chan error) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if done != nil {
			select {
			case err := <-done:
				done <- err
				return
			default:
			}
		}
		var waiting int
		require.NoError(t, database.QueryRow(`
			SELECT count(*) FROM pg_stat_activity
			WHERE datname = current_database() AND wait_event_type = 'Lock'
			  AND query NOT LIKE '%pg_advisory_lock(%'`).Scan(&waiting))
		if waiting >= want {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("never saw %d backends waiting on a lock", want)
}
