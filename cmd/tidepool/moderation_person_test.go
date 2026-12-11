package main

import (
	"context"
	"database/sql"
	"encoding/hex"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/config"
	"tidepool/internal/identity"
	"tidepool/internal/personas"
	"tidepool/internal/testutil"
)

// startPersonasFixture returns a database with ap_actors emptied and the
// personas options main builds from it.
func startPersonasFixture(t *testing.T) (*sql.DB, personas.Options) {
	t.Helper()
	database := testutil.DB(t)
	testutil.Truncate(t, database, "ap_actors")
	t.Cleanup(func() {
		_, _ = database.ExecContext(context.Background(), `TRUNCATE ap_actors RESTART IDENTITY`)
	})
	kek, err := hex.DecodeString(rotateTestKEK)
	require.NoError(t, err)
	custodian, err := identity.NewCustodian(kek)
	require.NoError(t, err)
	return database, personas.Options{
		DB:         database,
		Custodian:  custodian,
		UserOrigin: "https://coves.social",
		Logger:     testLogger(),
	}
}

func countModerationServiceRows(t *testing.T, database *sql.DB) int {
	t.Helper()
	var count int
	require.NoError(t, database.QueryRowContext(context.Background(),
		`SELECT count(*) FROM ap_actors WHERE did = 'did:tidepool:moderation'`).Scan(&count))
	return count
}

// TestStartPersonas_SwitchOnEnsuresModerationPerson: with the switch on,
// start ensures the service moderation Person; a second start leaves one row.
func TestStartPersonas_SwitchOnEnsuresModerationPerson(t *testing.T) {
	database, opts := startPersonasFixture(t)
	cfg := &config.Config{NativeCommunityFederationEnabled: true}

	first, firstErr := startPersonas(t.Context(), cfg, opts, testLogger())
	second, secondErr := startPersonas(t.Context(), cfg, opts, testLogger())

	assert.Equal(t, 1, countModerationServiceRows(t, database),
		"two starts with the switch on must leave exactly one moderation row")
	require.NoError(t, firstErr)
	require.NoError(t, secondErr)
	assert.NotNil(t, first)
	assert.NotNil(t, second)
}

// TestStartPersonas_SwitchOffMintsNothing: with the switch off start builds
// the service and writes no moderation row.
func TestStartPersonas_SwitchOffMintsNothing(t *testing.T) {
	database, opts := startPersonasFixture(t)
	cfg := &config.Config{NativeCommunityFederationEnabled: false}

	svc, err := startPersonas(t.Context(), cfg, opts, testLogger())
	require.NoError(t, err)
	assert.NotNil(t, svc, "start must return the personas service")
	assert.Zero(t, countModerationServiceRows(t, database))
}

// TestStartPersonas_NameTakenLogsErrorAndStarts: a native persona holding
// moderation makes start log the refusal at ERROR and carry on.
func TestStartPersonas_NameTakenLogsErrorAndStarts(t *testing.T) {
	database, opts := startPersonasFixture(t)
	native, err := personas.New(opts)
	require.NoError(t, err)
	_, err = native.CreateActorForDID(t.Context(), "did:plc:m0derati0nnativepers0na1", "moderation.coves.social")
	require.NoError(t, err)

	logger, records := capturingLogger()
	cfg := &config.Config{NativeCommunityFederationEnabled: true}
	svc, err := startPersonas(t.Context(), cfg, opts, logger)

	var errorRecords int
	for _, record := range *records {
		if record.Level == slog.LevelError {
			errorRecords++
		}
	}
	assert.Equal(t, 1, errorRecords, "the moderation name refusal must be logged at ERROR")
	require.NoError(t, err, "a taken name must not fail start")
	assert.NotNil(t, svc, "start must return the personas service")
	assert.Zero(t, countModerationServiceRows(t, database))
}

// TestStartPersonas_NonConflictErrorFailsStart: an ensure failure other than
// a taken name — here the context is already cancelled, so the database
// lookup fails — must fail start rather than be logged and skipped.
func TestStartPersonas_NonConflictErrorFailsStart(t *testing.T) {
	database, opts := startPersonasFixture(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	cfg := &config.Config{NativeCommunityFederationEnabled: true}
	svc, err := startPersonas(ctx, cfg, opts, testLogger())

	require.Error(t, err, "a non-conflict ensure error must fail start")
	assert.ErrorIs(t, err, context.Canceled)
	assert.NotErrorIs(t, err, personas.ErrModerationNameTaken)
	assert.Nil(t, svc)
	assert.Zero(t, countModerationServiceRows(t, database))
}
