package ingest

import (
	"context"
	"net/http"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ap"
	"tidepool/internal/store"
)

// Operator re-subscribes of rejected and gave_up communities, and the Rejects
// that must not answer a Follow (chunk 30 review fixes).

// deadInbox answers every POST with 503 and records each activity's type, so
// a test can count what was sent to a peer that stays unreachable.
type deadInbox struct {
	mutex sync.Mutex
	types []string
}

func (d *deadInbox) received() []string {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	return append([]string(nil), d.types...)
}

// serveDeadInbox re-serves groupIRI's Group with its inbox and shared inbox
// on a path that always fails, and returns the inbox's record.
func (h *harness) serveDeadInbox(t *testing.T, groupIRI, username string) *deadInbox {
	t.Helper()
	inbox := &deadInbox{}
	h.mux.HandleFunc("POST /dead-inbox", func(w http.ResponseWriter, r *http.Request) {
		body, _ := readAll(r)
		activity, err := ap.ParseObject(body)
		inbox.mutex.Lock()
		if err == nil {
			inbox.types = append(inbox.types, activity.Type)
		} else {
			inbox.types = append(inbox.types, "unparsable")
		}
		inbox.mutex.Unlock()
		w.WriteHeader(http.StatusServiceUnavailable)
	})
	doc := communityGroupDocument(groupIRI, username)
	doc["inbox"] = originOf(groupIRI) + "/dead-inbox"
	doc["endpoints"] = map[string]any{"sharedInbox": originOf(groupIRI) + "/dead-inbox"}
	h.newRemoteActor(groupIRI, doc)
	return inbox
}

// setFollowRow forces rejectGroupID's follow state, attempts and provenance.
func (h *harness) setFollowRow(t *testing.T, state store.FollowState, attempts int, provenance store.FollowProvenance) {
	t.Helper()
	_, err := h.db.ExecContext(context.Background(), `
		UPDATE communities SET follow_state = $2, follow_attempts = $3, follow_provenance = $4
		WHERE ap_group_id = $1`, rejectGroupID, string(state), attempts, string(provenance))
	require.NoError(t, err)
}

// TestAdminResubscribeOfARefusedCommunityWithAFailingInboxStaysPending: an
// operator re-subscribe of a rejected or gave_up community whose inbox fails
// answers 502, as a failed re-subscribe of a pending row does, and leaves the
// row pending at attempt 1 so the retrier spends the budget the operator
// asked for. The community stays tracked: a follow-list sweep naming it sends
// no Follow and does not subscribe it as missing.
func TestAdminResubscribeOfARefusedCommunityWithAFailingInboxStaysPending(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name     string
		state    store.FollowState
		attempts int
	}{
		{name: "rejected", state: store.FollowStateRejected, attempts: 3},
		{name: "gave_up", state: store.FollowStateGaveUp, attempts: 5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			h.subscribePendingReject(t)
			h.setFollowRow(t, tc.state, tc.attempts, store.FollowProvenanceFollowList)
			rig := newInstanceRig(t, h, "communities:\n  - \""+rejectGroupID+"\"\n", instanceRigOptions{})
			inbox := h.serveDeadInbox(t, rejectGroupID, rejectUsername)

			rec := h.adminRequest(http.MethodPost, "/admin/communities",
				map[string]any{"community": rejectGroupID})

			assert.Equal(t, http.StatusBadGateway, rec.Code, rec.Body.String())
			require.Contains(t, inbox.received(), "Follow", "the re-subscribe tried to follow")
			community, err := h.communities.GetByAPGroupID(ctx, rejectGroupID)
			require.NoError(t, err)
			assert.Equal(t, store.FollowStatePending, community.FollowState,
				"a failed re-subscribe leaves the row pending for the retrier")
			assert.Equal(t, 1, community.FollowAttempts, "the operator's budget restarts at attempt 1")
			sentBefore := len(inbox.received())

			result := rig.sweep()

			assert.Empty(t, result.Subscribed, "the sweep does not subscribe a tracked community")
			assert.Empty(t, result.Failed)
			assert.Len(t, inbox.received(), sentBefore, "the sweep sends the community nothing")
			assert.Equal(t, store.FollowStatePending, h.followStateOf(rejectGroupID))
		})
	}
}

// TestAdminResubscribeOfAGaveUpCommunityWithdrawsFirst: a gave_up community
// whose Follow went out may already count Tidepool as a member (PieFed never
// re-Accepts a member's Follow), so the re-subscribe sends Undo then Follow,
// as it does for a pending row.
func TestAdminResubscribeOfAGaveUpCommunityWithdrawsFirst(t *testing.T) {
	h := newHarness(t)
	h.subscribePendingReject(t)
	h.setFollowRow(t, store.FollowStateGaveUp, 5, store.FollowProvenanceManual)
	community, err := h.communities.GetByAPGroupID(context.Background(), rejectGroupID)
	require.NoError(t, err)
	require.NotNil(t, community.FollowRequestedAt, "precondition: a Follow was sent")
	mark := h.deliveryCount()

	rec := h.adminRequest(http.MethodPost, "/admin/communities",
		map[string]any{"community": rejectGroupID})

	require.Equal(t, http.StatusAccepted, rec.Code, rec.Body.String())
	assert.Equal(t, []string{"Undo", "Follow"}, h.typesSince(t, mark))
	assert.Equal(t, store.FollowStatePending, h.followStateOf(rejectGroupID))
}

// TestAdminResubscribeOfARefusedCommunityRecordsManualProvenance: an operator
// re-subscribe of a rejected or gave_up community records it as followed by
// hand, whatever path followed it before.
func TestAdminResubscribeOfARefusedCommunityRecordsManualProvenance(t *testing.T) {
	for _, tc := range []struct {
		name       string
		state      store.FollowState
		provenance store.FollowProvenance
	}{
		{name: "rejected, follow list", state: store.FollowStateRejected, provenance: store.FollowProvenanceFollowList},
		{name: "gave_up, instance", state: store.FollowStateGaveUp, provenance: store.FollowProvenanceInstance},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			h.subscribePendingReject(t)
			h.setFollowRow(t, tc.state, 3, tc.provenance)

			rec := h.adminRequest(http.MethodPost, "/admin/communities",
				map[string]any{"community": rejectGroupID})

			require.Equal(t, http.StatusAccepted, rec.Code, rec.Body.String())
			community, err := h.communities.GetByAPGroupID(context.Background(), rejectGroupID)
			require.NoError(t, err)
			assert.Equal(t, store.FollowProvenanceManual, community.FollowProvenance)
		})
	}
}

// TestRejectNamingNoFollowIsSkipped: a Reject with no object, or whose object
// is not a Follow, answers no Follow of ours, so it leaves a pending row
// pending and is skipped. A Reject whose object is the bare id of the
// outstanding Follow still rejects it.
func TestRejectNamingNoFollowIsSkipped(t *testing.T) {
	const rejectID = rejectGroupID + "/activities/reject/under-test"
	for _, tc := range []struct {
		name string
		// object builds the Reject's object from the outstanding Follow id;
		// nil leaves the object out.
		object    func(followID string) any
		wantState store.FollowState
		wantSkip  string
	}{
		{
			name:      "no object",
			wantState: store.FollowStatePending,
			wantSkip:  "reject naming no Follow: " + rejectGroupID,
		},
		{
			name: "a Like object",
			object: func(followID string) any {
				return map[string]any{"id": followID, "type": "Like", "actor": "https://lemmy.world/u/someone"}
			},
			wantState: store.FollowStatePending,
			wantSkip:  "reject of a Like, not a Follow: " + rejectGroupID,
		},
		{
			name:      "the bare Follow id",
			object:    func(followID string) any { return followID },
			wantState: store.FollowStateRejected,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			group, followID := h.subscribePendingReject(t)
			activity := map[string]any{
				"id": rejectID, "type": "Reject", "actor": rejectGroupID, "to": []any{h.service.ID},
			}
			if tc.object != nil {
				activity["object"] = tc.object(followID)
			}

			status := h.deliver(group, activity)
			require.Equal(t, http.StatusAccepted, status)
			h.drain()

			assert.Equal(t, tc.wantState, h.followStateOf(rejectGroupID))
			if tc.wantSkip != "" {
				requireSkipped(t, h, rejectID, tc.wantSkip)
			} else {
				h.requireProcessed(t, rejectID)
				assert.Empty(t, skipReasonFor(t, h, rejectID, ""), "processed without a skip")
			}
		})
	}
}
