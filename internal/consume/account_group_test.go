package consume

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// recordingCommunityAccounts records the community repos whose #account
// status the dispatcher handed to the hosted community reconcile.
// A non-nil err is returned instead, as a failed queue write.
type recordingCommunityAccounts struct {
	mu   sync.Mutex
	dids []string
	err  error
}

func (r *recordingCommunityAccounts) CommunityAccountChanged(_ context.Context, did string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.err != nil {
		return r.err
	}
	r.dids = append(r.dids, did)
	return nil
}

func (r *recordingCommunityAccounts) DIDs() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.dids...)
}

// Final review r4 I6: an #account frame for a hosted community's repo never
// runs the Person account lifecycle on its Group actor: no terminal tier (no
// opt-out, no tombstone, no Delete{Person}), no pause. The community repo's
// status is the reconcile's (takedown is moderation and keeps the Group; a
// deletion the PDS proves deletes it), so the frame queues the community's
// reconcile instead.
func TestAccount_CommunityRepoStatusLeavesTheGroupActorToTheReconcile(t *testing.T) {
	for _, status := range []string{"deleted", "takendown", "deactivated"} {
		t.Run(status, func(t *testing.T) {
			database := dispatchTestDB(t)
			seedAPActor(t, database, dispatchNativeDID, "tech")
			_, err := database.ExecContext(context.Background(),
				`UPDATE ap_actors SET kind = 'group' WHERE did = $1`, dispatchNativeDID)
			require.NoError(t, err)
			terminator := &recordingTerminator{}
			communities := &recordingCommunityAccounts{}
			fixture := newDispatchFixture(t, database, func(opts *Options) {
				opts.Terminator = terminator
				opts.CommunityAccounts = communities
			})

			require.NoError(t, fixture.handle(t, accountFrameFor(dispatchNativeDID, false, status)))

			assert.Empty(t, terminator.DIDs(), "the Group actor never reaches the Person terminal tier")
			assert.False(t, deliveryPaused(t, database, dispatchNativeDID), "the Group actor is not paused")
			enabled, _ := actorEnabled(t, database, dispatchNativeDID)
			assert.True(t, enabled, "the Group actor row is untouched")
			assert.Equal(t, []string{dispatchNativeDID}, communities.DIDs(),
				"the community's reconcile is queued instead")
		})
	}
}

// Final review r9 R9-1: the community's account check is queued durably
// before the frame is acknowledged. A queue write that fails fails the
// frame, so the consumer retries it instead of dropping the check.
func TestAccount_CommunityRepoQueueFailureFailsTheFrame(t *testing.T) {
	database := dispatchTestDB(t)
	seedAPActor(t, database, dispatchNativeDID, "tech")
	_, err := database.ExecContext(context.Background(),
		`UPDATE ap_actors SET kind = 'group' WHERE did = $1`, dispatchNativeDID)
	require.NoError(t, err)
	queueErr := errors.New("queue write failed")
	communities := &recordingCommunityAccounts{err: queueErr}
	fixture := newDispatchFixture(t, database, func(opts *Options) {
		opts.CommunityAccounts = communities
	})

	err = fixture.handle(t, accountFrameFor(dispatchNativeDID, false, "deleted"))
	require.ErrorIs(t, err, queueErr, "the frame is not acknowledged")
}
