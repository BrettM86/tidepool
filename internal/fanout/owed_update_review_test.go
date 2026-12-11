package fanout

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/store"
)

// S3: an Update cancelled at its claim (the Group froze) after its subject
// was removed or held is recorded owed, so the subject's restore, or its
// next acceptance, still sends the edit peers never received.
func TestFanoutResume_UpdateCancelledAfterRemovalOrHoldIsOwed(t *testing.T) {
	for _, tc := range []struct {
		name string
		// leave removes or holds the edited post before the freeze.
		leave func(t *testing.T, svc *Service)
		// bringBack restores or re-accepts it after the resume.
		bringBack func(t *testing.T, svc *Service)
		state     string
		want      []string
	}{
		{
			name:      "removed",
			leave:     func(t *testing.T, svc *Service) { removal(t, svc, "create", fanPostURI, "") },
			bringBack: func(t *testing.T, svc *Service) { removal(t, svc, "delete", fanPostURI, "") },
			state:     "removed",
			want:      []string{"Create", "Delete", "Undo", "Update"},
		},
		{
			name:      "held",
			leave:     func(t *testing.T, svc *Service) { accept(t, svc, "delete", fanPostURI, "") },
			bringBack: func(t *testing.T, svc *Service) { accept(t, svc, "create", fanPostURI, fanCIDB) },
			state:     "held",
			want:      []string{"Create", "Update"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newFanoutWorld(t)
			w.mintServicePerson(t)
			svc := w.newService(t)
			inbox, client := w.serveFollowerInbox(t)
			worker := w.worker(t, client)
			authorPost(t, svc, "create", fanPostRKey, fanCIDA, "first title")
			accept(t, svc, "create", fanPostURI, fanCIDA)
			runWorkerUntilIdle(t, worker)

			authorPost(t, svc, "update", fanPostRKey, fanCIDB, "edited")
			accept(t, svc, "update", fanPostURI, fanCIDB)
			tc.leave(t, svc)
			freezeGroup(t, w)
			runWorkerUntilIdle(t, worker)
			state := announceState(t, w.db, fanPostURI)
			require.Equal(t, tc.state, state.State)
			assert.Equal(t, store.UnsentUpdateOwed, state.UnsentTransition, "the cancelled Update is owed")

			resumeGroupWith(t, w, svc)
			runWorkerUntilIdle(t, worker)
			tc.bringBack(t, svc)
			require.NoError(t, svc.RetryOwed(t.Context(), DefaultOwedRetryLimits))
			runWorkerUntilIdle(t, worker)

			for _, path := range []string{"a.test/inbox", "b.test/inbox"} {
				assert.Equal(t, tc.want, receivedInnerTypes(receivedAt(inbox.received(), path)),
					"what %s received", path)
			}
			assert.Empty(t, announceState(t, w.db, fanPostURI).UnsentTransition, "nothing stays owed")
		})
	}
}
