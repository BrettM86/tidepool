package ap

import (
	"math"
	"strings"
	"sync"

	"golang.org/x/time/rate"
)

// MinimumPerHostRPS is the lowest per-host request-rate override the follow
// list accepts, in requests a second. A lower rate would leave a caller without
// a deadline waiting for minutes or more on one token. The follow-list parser
// enforces it; SetOverrides does not, so tests can use slower rates.
const MinimumPerHostRPS = 0.1

// HostLimits is a registry of per-host outbound request-rate overrides. Every
// Client built with the same registry waits on one shared limiter (burst 1)
// for an overridden host, so the host sees one combined pace however many
// clients talk to it. For an overridden host the shared limiter replaces each
// client's own per-host bucket. Hosts are matched on the exact hostname,
// case-insensitively and ignoring a trailing dot. It is safe for concurrent
// use.
type HostLimits struct {
	mu       sync.Mutex
	limiters map[string]*rate.Limiter
}

// NewHostLimits returns an empty registry.
func NewHostLimits() *HostLimits {
	return &HostLimits{limiters: make(map[string]*rate.Limiter)}
}

// SetOverrides replaces the override set whole: the map is the complete set,
// and a host missing from it loses its override. A host that keeps its
// override keeps its limiter (a changed rate is applied in place), so a
// reload never hands it a fresh token; new hosts get a limiter, removed hosts
// return to each client's own bucket. A wait already in progress finishes on
// the limiter it started on. An override may only slow a host: a rate that is
// NaN, infinite, not positive or above DefaultPerHostRPS is ignored, and the host keeps each client's own bucket.
func (h *HostLimits) SetOverrides(requestsPerSecond map[string]float64) {
	next := make(map[string]*rate.Limiter, len(requestsPerSecond))
	h.mu.Lock()
	defer h.mu.Unlock()
	for host, rps := range requestsPerSecond {
		if math.IsNaN(rps) || math.IsInf(rps, 0) || rps <= 0 || rps > DefaultPerHostRPS {
			continue
		}
		key := normalizeLimiterHost(host)
		if limiter, ok := h.limiters[key]; ok {
			if limiter.Limit() != rate.Limit(rps) {
				limiter.SetLimit(rate.Limit(rps))
			}
			next[key] = limiter
			continue
		}
		next[key] = rate.NewLimiter(rate.Limit(rps), 1)
	}
	h.limiters = next
}

// limiterFor returns the override limiter for host (already normalized), or
// nil when the host has no override.
func (h *HostLimits) limiterFor(host string) *rate.Limiter {
	if h == nil {
		return nil
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.limiters[host]
}

// normalizeLimiterHost lowercases host and strips a trailing dot so every
// spelling of one host shares a limiter.
func normalizeLimiterHost(host string) string {
	return strings.TrimSuffix(strings.ToLower(host), ".")
}
