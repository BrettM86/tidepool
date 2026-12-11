package ingest

import (
	"context"
	"database/sql"
	"net/http"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/materialize"
)

// recordingGroupInvalidator records the Groups invalidated (chunk 19).
type recordingGroupInvalidator struct {
	mu     sync.Mutex
	groups []string
}

func (r *recordingGroupInvalidator) Invalidate(groupDID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.groups = append(r.groups, groupDID)
}

// take returns the Groups invalidated since the last take.
func (r *recordingGroupInvalidator) take() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	groups := r.groups
	r.groups = nil
	return groups
}

// withRecordingGroupCache rebuilds w's Handler with a recording Group cache.
func withRecordingGroupCache(t *testing.T, w *groupFollowWorld) *recordingGroupInvalidator {
	t.Helper()
	invalidator := &recordingGroupInvalidator{}
	previous := w.h.handlerExtras
	w.h.handlerExtras = func(options *HandlerOptions) {
		if previous != nil {
			previous(options)
		}
		options.GroupCache = invalidator
	}
	w.h.rebuildDispatch(w.h.mat, w.h.client, QueueOptions{MaxAttempts: 3})
	return invalidator
}

// I2 (chunk 19): bob's Delete of his announced post whose mapping soft-delete
// fails after the record delete and the announce state committed: the Group
// is invalidated even though processing fails, and the retry finishes the
// soft-delete, invalidates again and records no post_deleted refusal.
func TestDirectPostDeleteFailingAfterCommitInvalidatesAndRetries(t *testing.T) {
	w := newDirectPostWorld(t)
	h := w.h
	ctx := context.Background()
	bob, _, postURI, _, _ := acceptedBobPost(t, w)
	invalidator := withRecordingGroupCache(t, w)
	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob, bobPageDelete()))
	event := inboxEventOf(t, h.db, directBobPageDeleteID)
	drop := installFaultTrigger(t, h, "direct_post_test_fail_soft_delete", "ap_objects", "UPDATE",
		"NEW.deleted_at IS NOT NULL AND OLD.deleted_at IS NULL",
		"RAISE EXCEPTION 'injected ap_objects soft-delete failure'")

	err := h.handler.Process(ctx, event)
	require.Error(t, err, "the soft-delete fails")
	require.Falsef(t, materialize.IsSkip(err), "the failure is retried: %v", err)
	require.Equal(t, sql.NullString{String: "deleted", Valid: true}, postAnnounceStateOf(t, h.db, postURI).State,
		"precondition: the delete's state committed")
	assert.Equal(t, []string{groupFollowDID}, invalidator.take(), "the committed delete invalidates the Group")

	drop()
	refusalsBefore := directRefusalSnapshot(t)
	require.NoError(t, h.handler.Process(ctx, event), "the retry completes the delete")

	assert.Equal(t, refusalsBefore, directRefusalSnapshot(t), "the retry records no refusal")
	assert.Equal(t, []string{groupFollowDID}, invalidator.take(), "the retry invalidates the Group")
	var softDeleted bool
	require.NoError(t, h.db.QueryRowContext(ctx,
		`SELECT deleted_at IS NOT NULL FROM ap_objects WHERE ap_id = $1`, directBobPageID).Scan(&softDeleted))
	assert.True(t, softDeleted, "the retry soft-deletes the mapping")
}

// I5 (chunk 19): a direct Delete that applies invalidates the Group.
func TestDirectPostDeleteInvalidatesTheGroup(t *testing.T) {
	w := newDirectPostWorld(t)
	h := w.h
	bob, _, _, _, _ := acceptedBobPost(t, w)
	invalidator := withRecordingGroupCache(t, w)

	require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob, bobPageDelete()))
	h.drain()

	assert.Equal(t, []string{groupFollowDID}, invalidator.take())
}
