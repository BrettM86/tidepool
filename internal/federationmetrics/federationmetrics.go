// Package federationmetrics counts native community federation outcomes:
// followers per Group, fan-out lag, per-host delivery outcomes and inbound
// refusals.
package federationmetrics

import (
	"context"
	"expvar"
	"fmt"
	"log/slog"
	"maps"
	"sync"
	"time"
)

// FollowerCounter counts accepted, non-removing followers per Group DID.
type FollowerCounter interface {
	CountByGroup(ctx context.Context) (map[string]int64, error)
}

// LagStats summarizes fan-out lag samples.
type LagStats struct {
	Count             int64
	TotalMilliseconds int64
	MaxMilliseconds   int64
}

// Snapshot is the metrics at one moment.
type Snapshot struct {
	// FollowersPerGroup is the latest follower count per Group DID; nil
	// (published as null) before the first count and after a failed one.
	FollowersPerGroup map[string]int64
	// FollowersError is the latest follower count's error, if it failed.
	FollowersError string `json:",omitempty"`
	FanoutLag      LagStats
	// Deliveries maps host to outcome to count. Past maxDeliveryHosts
	// distinct hosts, further hosts count under OtherHost.
	Deliveries map[string]map[string]int64
	Refusals   map[string]int64
}

// maxDeliveryHosts bounds the distinct hosts Deliveries holds: follower
// inbox hosts are chosen by remote parties.
const maxDeliveryHosts = 1024

// OtherHost is the Deliveries key for hosts past maxDeliveryHosts.
const OtherHost = "other"

// Metrics accumulates federation counters. It is safe for concurrent use.
type Metrics struct {
	mu             sync.Mutex
	followers      map[string]int64
	followersError string
	fanoutLag      LagStats
	deliveries     map[string]map[string]int64
	refusals       map[string]int64
}

// New returns empty Metrics.
func New() *Metrics {
	return &Metrics{
		deliveries: make(map[string]map[string]int64),
		refusals:   make(map[string]int64),
	}
}

// RecordDelivery counts one delivery outcome for host, or for OtherHost
// once maxDeliveryHosts other hosts are counted.
func (m *Metrics) RecordDelivery(host, outcome string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	outcomes, ok := m.deliveries[host]
	if !ok && len(m.deliveries) >= maxDeliveryHosts {
		host = OtherHost
		outcomes, ok = m.deliveries[host]
	}
	if !ok {
		outcomes = make(map[string]int64)
		m.deliveries[host] = outcomes
	}
	outcomes[outcome]++
}

// RecordFanoutLag records one fan-out lag sample; a negative sample (the
// enqueue time comes from the database clock) counts as zero.
func (m *Metrics) RecordFanoutLag(d time.Duration) {
	milliseconds := max(d.Milliseconds(), 0)
	m.mu.Lock()
	defer m.mu.Unlock()
	m.fanoutLag.Count++
	m.fanoutLag.TotalMilliseconds += milliseconds
	m.fanoutLag.MaxMilliseconds = max(m.fanoutLag.MaxMilliseconds, milliseconds)
}

// RecordRefusal counts one refused inbound delivery for reason.
func (m *Metrics) RecordRefusal(reason string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.refusals[reason]++
}

// RefreshFollowers counts followers per Group through counter and stores
// the result for Snapshot. A failed count is stored as no counts with its
// error, and returned.
func (m *Metrics) RefreshFollowers(ctx context.Context, counter FollowerCounter) error {
	counts, err := counter.CountByGroup(ctx)
	m.mu.Lock()
	defer m.mu.Unlock()
	if err != nil {
		m.followers, m.followersError = nil, err.Error()
		return fmt.Errorf("federation metrics: count followers: %w", err)
	}
	if counts == nil {
		counts = map[string]int64{}
	}
	m.followers, m.followersError = counts, ""
	return nil
}

// RunFollowerRefresh refreshes the follower counts at once and then every
// interval until ctx ends, logging a failed count.
func (m *Metrics) RunFollowerRefresh(ctx context.Context, counter FollowerCounter, interval time.Duration, logger *slog.Logger) {
	if logger == nil {
		logger = slog.Default()
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		if err := m.RefreshFollowers(ctx, counter); err != nil && ctx.Err() == nil {
			logger.Warn("federation metrics: follower count failed", "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// Snapshot returns the current metrics. It reads memory only: follower
// counts are the latest refresh's.
func (m *Metrics) Snapshot() Snapshot {
	m.mu.Lock()
	defer m.mu.Unlock()
	snapshot := Snapshot{
		FollowersPerGroup: maps.Clone(m.followers),
		FollowersError:    m.followersError,
		FanoutLag:         m.fanoutLag,
		Deliveries:        make(map[string]map[string]int64, len(m.deliveries)),
		Refusals:          maps.Clone(m.refusals),
	}
	for host, outcomes := range m.deliveries {
		snapshot.Deliveries[host] = maps.Clone(outcomes)
	}
	return snapshot
}

var defaultMetrics = New()

// RecordDelivery counts one delivery outcome for host on the default metrics.
// Outcomes are "delivered", "retried" (each failed attempt that will be
// retried), "poisoned", "cancelled" and "held" (held on its dropped host).
func RecordDelivery(host, outcome string) { defaultMetrics.RecordDelivery(host, outcome) }

// RecordFanoutLag records one fan-out lag sample on the default metrics.
func RecordFanoutLag(d time.Duration) { defaultMetrics.RecordFanoutLag(d) }

// RecordRefusal counts one refused inbound delivery for reason on the
// default metrics.
func RecordRefusal(reason string) { defaultMetrics.RecordRefusal(reason) }

// RunDefaultFollowerRefresh is RunFollowerRefresh on the default metrics.
func RunDefaultFollowerRefresh(ctx context.Context, counter FollowerCounter, interval time.Duration, logger *slog.Logger) {
	defaultMetrics.RunFollowerRefresh(ctx, counter, interval, logger)
}

// DefaultSnapshot returns the default metrics, published as the expvar
// tidepool_federation.
func DefaultSnapshot() Snapshot {
	return defaultMetrics.Snapshot()
}

// The expvar reads memory only (the follower counts are refreshed by
// RunDefaultFollowerRefresh), so a scrape of /admin/metrics never queries
// the database; see internal/ingest/divergence.go on why.
func init() {
	expvar.Publish("tidepool_federation", expvar.Func(func() any { return DefaultSnapshot() }))
}
