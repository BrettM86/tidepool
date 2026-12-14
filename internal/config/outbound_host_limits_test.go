package config

import (
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestLoad_OutboundHostLimits covers the per-host fan-out cap and pace knobs:
// both default (2 in flight, 10 a second), parse set values, and reject an
// invalid value with a Load error naming the variable, as the neighbouring
// intVar and positiveFloatVar knobs do.
func TestLoad_OutboundHostLimits(t *testing.T) {
	type limits struct {
		concurrency int
		rate        float64
	}
	tests := []struct {
		name    string
		env     map[string]string
		want    limits
		wantErr string
	}{
		{name: "unset", want: limits{concurrency: 2, rate: 10}},
		{name: "both set", env: map[string]string{
			"OUTBOUND_HOST_CONCURRENCY": "3", "OUTBOUND_HOST_RATE": "2.5",
		}, want: limits{concurrency: 3, rate: 2.5}},
		{name: "zero concurrency", env: map[string]string{"OUTBOUND_HOST_CONCURRENCY": "0"},
			wantErr: "OUTBOUND_HOST_CONCURRENCY"},
		{name: "negative concurrency", env: map[string]string{"OUTBOUND_HOST_CONCURRENCY": "-1"},
			wantErr: "OUTBOUND_HOST_CONCURRENCY"},
		{name: "non-numeric concurrency", env: map[string]string{"OUTBOUND_HOST_CONCURRENCY": "many"},
			wantErr: "OUTBOUND_HOST_CONCURRENCY"},
		{name: "zero rate", env: map[string]string{"OUTBOUND_HOST_RATE": "0"},
			wantErr: "OUTBOUND_HOST_RATE"},
		{name: "negative rate", env: map[string]string{"OUTBOUND_HOST_RATE": "-2"},
			wantErr: "OUTBOUND_HOST_RATE"},
		{name: "non-numeric rate", env: map[string]string{"OUTBOUND_HOST_RATE": "fast"},
			wantErr: "OUTBOUND_HOST_RATE"},
		// The host gate refuses a delivery rate whose interval is longer
		// than an hour or shorter than a nanosecond, so Load refuses it
		// too instead of letting startup fail in hostgate.New.
		{name: "rate slower than one an hour", env: map[string]string{"OUTBOUND_HOST_RATE": "0.0001"},
			wantErr: "OUTBOUND_HOST_RATE"},
		{name: "rate just under one an hour", env: map[string]string{"OUTBOUND_HOST_RATE": "0.000277"},
			wantErr: "OUTBOUND_HOST_RATE"},
		{name: "rate exactly one an hour", env: map[string]string{
			"OUTBOUND_HOST_RATE": strconv.FormatFloat(1.0/3600, 'g', -1, 64),
		}, want: limits{concurrency: 2, rate: 1.0 / 3600}},
		{name: "rate faster than one a nanosecond", env: map[string]string{"OUTBOUND_HOST_RATE": "2e9"},
			wantErr: "OUTBOUND_HOST_RATE"},
		{name: "infinite rate", env: map[string]string{"OUTBOUND_HOST_RATE": "+Inf"},
			wantErr: "OUTBOUND_HOST_RATE"},
		{name: "negative infinite rate", env: map[string]string{"OUTBOUND_HOST_RATE": "-Inf"},
			wantErr: "OUTBOUND_HOST_RATE"},
		{name: "NaN rate", env: map[string]string{"OUTBOUND_HOST_RATE": "NaN"},
			wantErr: "OUTBOUND_HOST_RATE"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			clearConfigEnv(t)
			for name, value := range tc.env {
				t.Setenv(name, value)
			}

			cfg, err := Load(discardLogger())

			if tc.wantErr != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tc.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.want, limits{concurrency: cfg.OutboundHostConcurrency, rate: cfg.OutboundHostRate})
		})
	}
}
