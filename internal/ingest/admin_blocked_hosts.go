package ingest

import (
	"encoding/json"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"

	"tidepool/internal/errors"
	"tidepool/internal/store"
)

// defaultBlockedHostCreatedBy is a block's created_by when the request names
// no operator.
const defaultBlockedHostCreatedBy = "admin"

// blockedHostJSON is one block in GET /admin/blocked-hosts.
type blockedHostJSON struct {
	Host      string    `json:"host"`
	Reason    string    `json:"reason"`
	CreatedBy string    `json:"created_by"`
	CreatedAt time.Time `json:"created_at"`
}

// handleBlockedHostsList answers GET /admin/blocked-hosts with every block,
// ordered by host.
func (a *Admin) handleBlockedHostsList(w http.ResponseWriter, r *http.Request) {
	if a.blocked == nil {
		http.Error(w, "blocked hosts are not configured", http.StatusNotImplemented)
		return
	}
	blocks, err := a.blocked.List(r.Context())
	if err != nil {
		a.logger.Error("list blocked hosts failed", "error", err)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	out := make([]blockedHostJSON, 0, len(blocks))
	for _, block := range blocks {
		out = append(out, blockedHostJSON{
			Host: block.Host, Reason: block.Reason, CreatedBy: block.CreatedBy, CreatedAt: block.CreatedAt,
		})
	}
	writeJSON(w, http.StatusOK, map[string]any{"blocked_hosts": out})
}

// handleBlockedHostsAdd answers POST /admin/blocked-hosts
// {"host","reason","created_by"}: it blocks the normalized host and removes
// its followers from every hosted Group, answering 201
// {"host","removed_followers"}. An invalid host is 400, a host already
// blocked 409.
func (a *Admin) handleBlockedHostsAdd(w http.ResponseWriter, r *http.Request) {
	if a.blocked == nil {
		http.Error(w, "blocked hosts are not configured", http.StatusNotImplemented)
		return
	}
	var req struct {
		Host      string `json:"host"`
		Reason    string `json:"reason"`
		CreatedBy string `json:"created_by"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, `body must be JSON: {"host":"bad.example","reason":"...","created_by":"..."}`, http.StatusBadRequest)
		return
	}
	host, err := store.NormalizeBlockedHost(req.Host)
	if err != nil {
		http.Error(w, "host must be a bare hostname: "+err.Error(), http.StatusBadRequest)
		return
	}
	createdBy := req.CreatedBy
	if createdBy == "" {
		createdBy = defaultBlockedHostCreatedBy
	}
	removed, err := a.blocked.Add(r.Context(), store.BlockedHost{Host: host, Reason: req.Reason, CreatedBy: createdBy})
	if errors.IsAlreadyExists(err) {
		http.Error(w, "host is already blocked", http.StatusConflict)
		return
	}
	if err != nil {
		a.logger.Error("block host failed", "host", host, "error", err)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	a.logger.Info("host blocked", "host", host, "removed_followers", removed)
	writeJSON(w, http.StatusCreated, map[string]any{"host": host, "removed_followers": removed})
}

// handleBlockedHostsRemove answers DELETE /admin/blocked-hosts/{host}: 204
// when the block was removed, 404 when the host was not blocked. Removed
// followers are not restored.
func (a *Admin) handleBlockedHostsRemove(w http.ResponseWriter, r *http.Request) {
	if a.blocked == nil {
		http.Error(w, "blocked hosts are not configured", http.StatusNotImplemented)
		return
	}
	host, err := store.NormalizeBlockedHost(chi.URLParam(r, "host"))
	if err != nil {
		http.Error(w, "host must be a bare hostname: "+err.Error(), http.StatusBadRequest)
		return
	}
	removed, err := a.blocked.Remove(r.Context(), host)
	if err != nil {
		a.logger.Error("unblock host failed", "host", host, "error", err)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	if !removed {
		http.Error(w, "host is not blocked", http.StatusNotFound)
		return
	}
	a.logger.Info("host unblocked", "host", host)
	w.WriteHeader(http.StatusNoContent)
}

// groupFollowerJSON is one follower in GET /admin/groups/{did}/followers.
// SubscriptionState is pending, subscribed or consent_withheld; FollowerDID
// is the follower's Tidepool DID once its subscription record is written.
type groupFollowerJSON struct {
	ActorID           string    `json:"actor_id"`
	Inbox             string    `json:"inbox"`
	State             string    `json:"state"`
	SubscriptionState string    `json:"subscription_state"`
	FollowerDID       string    `json:"follower_did,omitempty"`
	CreatedAt         time.Time `json:"created_at"`
}

// handleGroupFollowersList answers GET /admin/groups/{did}/followers with the
// hosted Group's followers.
func (a *Admin) handleGroupFollowersList(w http.ResponseWriter, r *http.Request) {
	if a.followers == nil {
		http.Error(w, "group followers are not configured", http.StatusNotImplemented)
		return
	}
	groupDID := chi.URLParam(r, "did")
	followers, err := a.followers.List(r.Context(), groupDID)
	if err != nil {
		a.logger.Error("list group followers failed", "group", groupDID, "error", err)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	out := make([]groupFollowerJSON, 0, len(followers))
	for _, follower := range followers {
		out = append(out, groupFollowerJSON{
			ActorID: follower.FollowerActorID, Inbox: follower.FollowerInbox,
			State: follower.State, SubscriptionState: follower.SubscriptionState,
			FollowerDID: follower.FollowerDID, CreatedAt: follower.CreatedAt,
		})
	}
	writeJSON(w, http.StatusOK, map[string]any{"followers": out})
}

// handleGroupFollowersRemove answers DELETE
// /admin/groups/{did}/followers?actor=<actor id>: 204 when the follower was
// removed, 404 when the Group had no such follower.
func (a *Admin) handleGroupFollowersRemove(w http.ResponseWriter, r *http.Request) {
	if a.followers == nil {
		http.Error(w, "group followers are not configured", http.StatusNotImplemented)
		return
	}
	groupDID := chi.URLParam(r, "did")
	actorID := r.URL.Query().Get("actor")
	if actorID == "" {
		http.Error(w, "query parameter actor is required", http.StatusBadRequest)
		return
	}
	removed, err := a.followers.Delete(r.Context(), groupDID, actorID)
	if err != nil {
		a.logger.Error("remove group follower failed", "group", groupDID, "error", err)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	if !removed {
		http.Error(w, "no such follower of the Group", http.StatusNotFound)
		return
	}
	a.logger.Info("group follower removed", "group", groupDID)
	// A follower holding a subscription record was left removing: delete the
	// record, then the row (the sweep finishes it if this fails).
	if a.subscriptions != nil {
		a.subscriptions.AfterRemoval(r.Context(), groupDID, actorID)
	}
	w.WriteHeader(http.StatusNoContent)
}
