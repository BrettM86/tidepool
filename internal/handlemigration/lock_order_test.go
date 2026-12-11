package handlemigration

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"tidepool/internal/repo"
	"tidepool/internal/store"
)

// A rename's identity event takes the global repo commit lock. A direct Create
// holds that lock and then takes the author's account lock; SetConsentState
// holds the account lock and then locks the bridged_actors row. A rename that
// locked the actor row before the commit lock closed a three-way cycle. The
// shared order is: commit lock, account lock, bridged_actors row.
func TestRunner_RenameTakesTheCommitLockBeforeTheActorRow(t *testing.T) {
	const (
		did       = "did:plc:ewvi7nxzyoun6zhxrhs64oiz"
		apID      = "https://my-lemmy.org/u/alice"
		old       = "alice.my-lemmy-org.tidepool.test"
		newHandle = "alice.my-lemmy.org.ap.tidepool.test"
	)
	for _, tc := range []struct {
		name   string
		rename func(h *renameHarness) error
	}{
		{"finalize", func(h *renameHarness) error {
			return h.runner.finalize(context.Background(), did, newHandle)
		}},
		{"abandon after a recorded revert", func(h *renameHarness) error {
			return h.runner.abandon(context.Background(), did, newHandle)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newRenameHarness(t)
			ctx := context.Background()
			h.insertOldActor(t, did, apID, old, "alice")
			require.NoError(t, h.actors.SetPendingHandle(ctx, did, newHandle))
			require.NoError(t, h.actors.MarkPendingRevertSubmitted(ctx, did, newHandle))

			// The direct Create: the commit lock, held from the start.
			create, err := h.db.BeginTx(ctx, nil)
			require.NoError(t, err)
			t.Cleanup(func() { _ = create.Rollback() })
			_, err = create.ExecContext(ctx, `SET LOCAL lock_timeout = '10s'`)
			require.NoError(t, err)
			require.NoError(t, repo.LockCommitsTx(ctx, create))

			renameDone := make(chan error, 1)
			go func() { renameDone <- tc.rename(h) }()
			waitForLockWaiters(t, h, 1, nil)

			consentDone := make(chan error, 1)
			go func() {
				consentDone <- h.actors.SetConsentState(ctx, apID, store.ConsentStateNoBridge)
			}()
			// The flip either finishes (the rename waits on the commit lock
			// without the actor row) or blocks on the row the rename holds.
			waitForLockWaiters(t, h, 2, consentDone)

			// The Create's account lock, as refuseDeletedAuthorTx takes it.
			require.NoError(t, store.LockAccountTx(ctx, create, did),
				"the Create's account lock must not deadlock against the rename and the consent flip")
			require.NoError(t, create.Commit())

			for name, done := range map[string]chan error{"rename": renameDone, "consent flip": consentDone} {
				select {
				case err := <-done:
					require.NoError(t, err, "the %s must not deadlock", name)
				case <-time.After(30 * time.Second):
					t.Fatalf("the %s never finished", name)
				}
			}
		})
	}
}

// waitForLockWaiters waits until want backends are blocked on a lock, or until
// done (when not nil) delivers a result, which it puts back. Other test
// binaries waiting on testutil's session lock (pg_advisory_lock) are not
// counted.
func waitForLockWaiters(t *testing.T, h *renameHarness, want int, done chan error) {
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
		require.NoError(t, h.db.QueryRow(`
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
