package outbound

import "expvar"

// Delivery outcome counters, published under the tidepool_ prefix so they
// surface at /admin/metrics (ingest.Admin's scopedMetrics filters to that
// prefix). The worker bumps exactly one per terminal outcome, plus parked for
// each kill-switch/dry-run/causal-wait deferral.
var (
	metricDelivered = expvar.NewInt("tidepool_outbound_delivered")
	metricPoisoned  = expvar.NewInt("tidepool_outbound_poisoned")
	// UnreadablePayloads counts deliveries poisoned because their stored
	// activity could not be read back (store.PoisonClassPayloadUnreadable).
	UnreadablePayloads = expvar.NewInt("tidepool_outbound_unreadable_payloads")
	metricCancelled    = expvar.NewInt("tidepool_outbound_cancelled")
	metricParked       = expvar.NewInt("tidepool_outbound_parked")
	// metricMediaBudgetExhausted counts deliveries the media gate let through
	// with an image still unserved because its wait budget ran out.
	metricMediaBudgetExhausted = expvar.NewInt("tidepool_outbound_media_budget_exhausted")
)

// The Group delivery state machine's counters and gauges (docs/PROTOCOL.md "Group delivery retry, outage and settle"). The settles and the expiry also count in
// tidepool_outbound_cancelled or tidepool_outbound_poisoned.
var (
	// MetricGroupSettledHostRefused counts Group deliveries of an owed kind
	// cancelled host_refused at MaxAttempts counted failures.
	MetricGroupSettledHostRefused = expvar.NewInt("tidepool_outbound_group_settled_host_refused")
	// MetricGroupSettledPoisoned counts other Group deliveries poisoned at
	// MaxAttempts counted failures.
	MetricGroupSettledPoisoned = expvar.NewInt("tidepool_outbound_group_settled_poisoned")
	// MetricGroupHostDroppedStale counts Group deliveries held on a dropped
	// host past the hold window and cancelled host_dropped_stale.
	MetricGroupHostDroppedStale = expvar.NewInt("tidepool_outbound_group_host_dropped_stale")
	// MetricAcceptNotRecorded counts accepted deliveries whose write to
	// their host's clocks failed every try (recordAccepted).
	MetricAcceptNotRecorded = expvar.NewInt("tidepool_outbound_accept_not_recorded")
	// The gauges, refreshed by each host probe pass.
	metricHostsInOutage = expvar.NewInt("tidepool_outbound_hosts_in_outage")
	metricHostsDead     = expvar.NewInt("tidepool_outbound_hosts_dead")
	metricHostsGone     = expvar.NewInt("tidepool_outbound_hosts_gone")
	metricHeldByReason  = expvar.NewMap("tidepool_outbound_held_deliveries")
)
