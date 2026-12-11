package main

import (
	"context"
	"database/sql"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/config"
)

// Group fan-out sheds dead follower hosts only where an outbound worker
// runs, and workers run only inside the consumer: without both, no delivery
// success or probe is recorded and every host would go stale.
func TestFanoutHostContactsOnlyWithWorkers(t *testing.T) {
	db := &sql.DB{}
	assert.Nil(t, fanoutHostContacts(&config.Config{ConsumerEnabled: true, OutboundWorkers: 0}, db),
		"no workers: no shedding")
	assert.Nil(t, fanoutHostContacts(&config.Config{ConsumerEnabled: false, OutboundWorkers: 1}, db),
		"workers configured but no consumer to run them: no shedding")
	assert.NotNil(t, fanoutHostContacts(&config.Config{ConsumerEnabled: true, OutboundWorkers: 1}, db),
		"consumer and workers: shedding")
}

// The follower host probe runs only while the native community federation
// switch is on: with it off, no follower host is sent nodeinfo requests.
func TestFollowerHostProbeOnlyWithTheSwitch(t *testing.T) {
	db := &sql.DB{}
	cfg := &config.Config{BridgeScheme: "https", UserAgent: "tidepool-test/1.0"}
	probe, err := followerHostProbe(cfg, db, slog.Default())
	require.NoError(t, err)
	assert.Nil(t, probe, "switch off: no probe")

	cfg.NativeCommunityFederationEnabled = true
	probe, err = followerHostProbe(cfg, db, slog.Default())
	require.NoError(t, err)
	assert.NotNil(t, probe, "switch on: the probe runs")
}

// The emergency stops reach every host-state writer: under OUTBOUND_DISABLED
// or OUTBOUND_WORKERS=0 fan-out writes no host hold, the inbox restores no
// host, and the probe's sweep holds, expires, probes and restores nothing.
func TestEmergencyStopsReachTheHostStateWriters(t *testing.T) {
	db := &sql.DB{}
	for _, tc := range []struct {
		name    string
		cfg     config.Config
		stopped bool
	}{
		{name: "running", cfg: config.Config{ConsumerEnabled: true, OutboundWorkers: 1}},
		{name: "OUTBOUND_DISABLED", cfg: config.Config{ConsumerEnabled: true, OutboundWorkers: 1, OutboundDisabled: true}, stopped: true},
		{name: "OUTBOUND_WORKERS=0", cfg: config.Config{ConsumerEnabled: true, OutboundWorkers: 0}, stopped: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := tc.cfg
			assert.Equal(t, tc.stopped, fanoutHostContacts(&cfg, db) == nil, "fan-out host contacts nil under a stop")
			assert.Equal(t, tc.stopped, inboundHostContacts(&cfg, db) == nil, "inbound host contacts nil under a stop")
		})
	}

	// The probe under OUTBOUND_DISABLED touches no database: its RunOnce
	// returns at once. Running, the same probe reaches the (unreachable,
	// loopback) database and fails.
	unreachable, err := sql.Open("postgres", "postgres://tidepool@127.0.0.1:1/none?sslmode=disable&connect_timeout=1")
	require.NoError(t, err)
	t.Cleanup(func() { _ = unreachable.Close() })
	for _, disabled := range []bool{true, false} {
		cfg := &config.Config{BridgeScheme: "https", UserAgent: "tidepool-test/1.0",
			NativeCommunityFederationEnabled: true, OutboundWorkers: 1, OutboundDisabled: disabled}
		probe, err := followerHostProbe(cfg, unreachable, slog.Default())
		require.NoError(t, err)
		require.NotNil(t, probe)
		err = probe.RunOnce(context.Background())
		if disabled {
			assert.NoError(t, err, "OUTBOUND_DISABLED: the probe's sweep does nothing")
		} else {
			assert.Error(t, err, "running: the probe's sweep reads the database")
		}
	}
}
