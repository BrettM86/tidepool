package ap

import (
	"context"
	"math"
	"strings"
	"sync"
	"time"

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

// RequestsPerSecond returns host's override rate, or false when the host has
// none. A nil registry has no overrides.
func (h *HostLimits) RequestsPerSecond(host string) (float64, bool) {
	limiter := h.limiterFor(normalizeLimiterHost(host))
	if limiter == nil {
		return 0, false
	}
	return float64(limiter.Limit()), true
}

// TokenDelay returns how long from now until host's override bucket holds a
// token, counting tokens other clients have spent or reserved, without
// taking one. It is zero for a host with no override or a token at hand.
func (h *HostLimits) TokenDelay(host string, now time.Time) time.Duration {
	limiter := h.limiterFor(normalizeLimiterHost(host))
	if limiter == nil {
		return 0
	}
	tokens := limiter.TokensAt(now)
	if tokens >= 1 {
		return 0
	}
	return time.Duration((1 - tokens) / float64(limiter.Limit()) * float64(time.Second))
}

// ReserveToken takes a place in host's override bucket queue: it reserves
// one token and returns when it may be spent. A request sent with that token
// carries WithReservedHostToken so it does not wait on the bucket again. It
// reports false for a host with no override.
func (h *HostLimits) ReserveToken(host string, now time.Time) (time.Time, bool) {
	limiter := h.limiterFor(normalizeLimiterHost(host))
	if limiter == nil {
		return time.Time{}, false
	}
	reservation := limiter.ReserveN(now, 1)
	if !reservation.OK() {
		return time.Time{}, false
	}
	return now.Add(reservation.DelayFrom(now)), true
}

type reservedHostTokenKey struct{}

// WithReservedHostToken marks a request as already holding a token reserved
// from its host's override bucket (HostLimits.ReserveToken), so the client
// does not wait on that bucket for it.
func WithReservedHostToken(ctx context.Context) context.Context {
	return context.WithValue(ctx, reservedHostTokenKey{}, true)
}

func hasReservedHostToken(ctx context.Context) bool {
	reserved, _ := ctx.Value(reservedHostTokenKey{}).(bool)
	return reserved
}

// normalizeLimiterHost lowercases host and strips a trailing dot so every
// spelling of one host shares a limiter.
func normalizeLimiterHost(host string) string {
	return strings.TrimSuffix(strings.ToLower(host), ".")
}
