package store

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/testutil"
)

// TestInstances_HostGoneStreak pins the host-gone streak bookkeeping backfill
// relies on: RecordHostGone returns when the host's current streak began, a
// failure within HostGoneStreakGap (48h) of the previous one continues the
// streak, a longer quiet gap or ClearHostGone starts a new one, and a host
// with no instances row yet can start a streak. The steps run in order
// against one database; each step's state is what the previous steps left.
func TestInstances_HostGoneStreak(t *testing.T) {
	database := testutil.DB(t)
	testutil.Truncate(t, database, "instances")
	repo := NewInstances(database)
	ctx := context.Background()

	const (
		discoveredHost = "dead.example"
		newHost        = "never-seen.example"
		lateHost       = "late.example"
	)
	discoveredAt := time.Date(2026, 10, 1, 9, 0, 0, 0, time.UTC)
	require.NoError(t, repo.RecordSoftware(ctx, discoveredHost, "lemmy", "lemmy", "", discoveredAt))

	start := time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC)
	steps := []struct {
		name string
		host string
		// clearFirst calls ClearHostGone(host) before recording.
		clearFirst bool
		at         time.Time
		wantSince  time.Time
	}{
		{
			name:      "first failure starts the streak",
			host:      discoveredHost,
			at:        start,
			wantSince: start,
		},
		{
			name:      "failure 24h later continues the streak",
			host:      discoveredHost,
			at:        start.Add(24 * time.Hour),
			wantSince: start,
		},
		{
			name:      "failure exactly 48h after the previous one continues the streak",
			host:      discoveredHost,
			at:        start.Add(72 * time.Hour),
			wantSince: start,
		},
		{
			name:      "failure 49h after the previous one starts a new streak",
			host:      discoveredHost,
			at:        start.Add(121 * time.Hour),
			wantSince: start.Add(121 * time.Hour),
		},
		{
			name:       "ClearHostGone ends the streak so the next failure starts one",
			host:       discoveredHost,
			clearFirst: true,
			at:         start.Add(122 * time.Hour),
			wantSince:  start.Add(122 * time.Hour),
		},
		{
			name:      "host with no instances row starts a streak",
			host:      newHost,
			at:        start,
			wantSince: start,
		},
		{
			name:      "the new host's streak continues like any other",
			host:      newHost,
			at:        start.Add(24 * time.Hour),
			wantSince: start,
		},
		{
			name:      "late-record host starts a streak",
			host:      lateHost,
			at:        start,
			wantSince: start,
		},
		{
			name:      "late-record host fails again 40h later",
			host:      lateHost,
			at:        start.Add(40 * time.Hour),
			wantSince: start,
		},
		{
			name:      "an older failure recorded late continues the streak",
			host:      lateHost,
			at:        start.Add(1 * time.Hour),
			wantSince: start,
		},
		{
			// 40h after the latest failure, 79h after the late one: the late
			// record must not have moved the latest failure back to T+1h.
			name:      "a failure 40h after the latest continues the streak despite the late record",
			host:      lateHost,
			at:        start.Add(80 * time.Hour),
			wantSince: start,
		},
	}
	for _, step := range steps {
		t.Run(step.name, func(t *testing.T) {
			if step.clearFirst {
				require.NoError(t, repo.ClearHostGone(ctx, step.host))
			}
			goneSince, err := repo.RecordHostGone(ctx, step.host, step.at)
			require.NoError(t, err)
			assert.True(t, step.wantSince.Equal(goneSince),
				"goneSince = %v, want %v", goneSince, step.wantSince)
		})
	}

	// Streak bookkeeping leaves nodeinfo discovery state alone.
	discovered, err := repo.Get(ctx, discoveredHost)
	require.NoError(t, err)
	assert.Equal(t, "lemmy", discovered.SoftwareName, "software_name survives host-gone records")
	assert.True(t, discoveredAt.Equal(discovered.FetchedAt),
		"fetched_at survives host-gone records: got %v, want %v", discovered.FetchedAt, discoveredAt)

	created, err := repo.Get(ctx, newHost)
	require.NoError(t, err, "RecordHostGone creates the row for a host never discovered")
	assert.Equal(t, "", created.SoftwareName, "a row created by a host-gone record has no software name")
	assert.True(t, created.FetchedAt.IsZero(),
		"a row created by a host-gone record has no discovery time, so nodeinfo treats it as stale: got %v", created.FetchedAt)
}

// migration081BackfillStatement returns migration 081's platform backfill
// UPDATE from the Up section. testutil.DB has already applied 081, so a row
// inserted here is never backfilled by the migration itself; the statement
// is read from the file rather than copied so the test tracks the migration.
func migration081BackfillStatement(t *testing.T) string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Clean("../db/migrations/081_instance_platform.sql"))
	require.NoError(t, err, "migration 081 must be readable; this test tracks the file, not a copy")
	up := string(raw)
	if down := strings.Index(up, "-- +goose Down"); down >= 0 {
		up = up[:down]
	}
	start := strings.Index(up, "UPDATE instances")
	require.GreaterOrEqual(t, start, 0, "migration 081 must backfill platform for legacy rows")
	rest := up[start:]
	end := strings.Index(rest, ";")
	require.Greater(t, end, 0, "the backfill statement must terminate")
	return rest[:end+1]
}

// TestInstances_Platform pins the stored origin platform label: a recorded
// discovery stores it, a later failed discovery keeps both the software name
// and the label, a failed discovery with no label recorded stores an empty
// one, and migration 081 labels a legacy row with its software name except
// a "piefed" one (possibly PyLova), which stays unrecorded.
func TestInstances_Platform(t *testing.T) {
	database := testutil.DB(t)
	testutil.Truncate(t, database, "instances")
	repo := NewInstances(database)
	ctx := context.Background()
	discoveredAt := time.Date(2026, 11, 1, 9, 0, 0, 0, time.UTC)

	const host = "pylova.example"
	require.NoError(t, repo.RecordSoftware(ctx, host, "piefed", "pylova", "", discoveredAt))
	recorded, err := repo.Get(ctx, host)
	require.NoError(t, err)
	assert.Equal(t, "piefed", recorded.SoftwareName)
	require.NotNil(t, recorded.Platform, "a recorded discovery stores its platform")
	assert.Equal(t, "pylova", *recorded.Platform)

	require.NoError(t, repo.RecordFetchFailure(ctx, host, discoveredAt.Add(25*time.Hour)))
	failed, err := repo.Get(ctx, host)
	require.NoError(t, err)
	assert.Equal(t, "piefed", failed.SoftwareName, "a failed discovery keeps the software name")
	require.NotNil(t, failed.Platform, "a failed discovery keeps the recorded platform")
	assert.Equal(t, "pylova", *failed.Platform)

	const legacyHost = "legacy.example"
	const legacyPieFedHost = "legacy-piefed.example"
	for legacy, name := range map[string]string{legacyHost: "lemmy", legacyPieFedHost: "piefed"} {
		_, err = database.ExecContext(ctx,
			`INSERT INTO instances (host, software_name, fetched_at) VALUES ($1, $2, $3)`,
			legacy, name, discoveredAt)
		require.NoError(t, err)
	}
	_, err = database.ExecContext(ctx, migration081BackfillStatement(t))
	require.NoError(t, err)

	legacy, err := repo.Get(ctx, legacyHost)
	require.NoError(t, err)
	assert.Equal(t, "lemmy", legacy.SoftwareName)
	require.NotNil(t, legacy.Platform, "migration 081 labels a legacy row with its software name")
	assert.Equal(t, "lemmy", *legacy.Platform)

	require.NoError(t, repo.RecordFetchFailure(ctx, legacyHost, discoveredAt.Add(25*time.Hour)))
	legacyFailed, err := repo.Get(ctx, legacyHost)
	require.NoError(t, err)
	assert.Equal(t, "lemmy", legacyFailed.SoftwareName, "a failed discovery keeps a legacy row's software name")
	require.NotNil(t, legacyFailed.Platform, "a failed discovery keeps a backfilled platform")
	assert.Equal(t, "lemmy", *legacyFailed.Platform)

	legacyPieFed, err := repo.Get(ctx, legacyPieFedHost)
	require.NoError(t, err)
	assert.Equal(t, "piefed", legacyPieFed.SoftwareName)
	assert.Nil(t, legacyPieFed.Platform,
		"migration 081 leaves a legacy piefed row unlabelled: it may be PyLova, so it is rediscovered")

	require.NoError(t, repo.RecordFetchFailure(ctx, legacyPieFedHost, discoveredAt.Add(25*time.Hour)))
	legacyPieFedFailed, err := repo.Get(ctx, legacyPieFedHost)
	require.NoError(t, err)
	assert.Equal(t, "piefed", legacyPieFedFailed.SoftwareName)
	require.NotNil(t, legacyPieFedFailed.Platform, "a failed discovery with no platform recorded stores an empty one, not none")
	assert.Equal(t, "", *legacyPieFedFailed.Platform)

	const newHost = "new.example"
	require.NoError(t, repo.RecordFetchFailure(ctx, newHost, discoveredAt))
	created, err := repo.Get(ctx, newHost)
	require.NoError(t, err)
	assert.Equal(t, "", created.SoftwareName)
	require.NotNil(t, created.Platform, "a failed first discovery stores an empty platform, not none")
	assert.Equal(t, "", *created.Platform)
}

// TestInstances_SoftwareVersion pins the stored nodeinfo software.version
// (migration 082): RecordSoftware stores it and Get returns it, a later
// failed discovery keeps it, a later discovery replaces it, and a row that
// never recorded one (created by RecordHostGone or a failed discovery)
// reads "".
func TestInstances_SoftwareVersion(t *testing.T) {
	database := testutil.DB(t)
	testutil.Truncate(t, database, "instances")
	repo := NewInstances(database)
	ctx := context.Background()
	discoveredAt := time.Date(2026, 11, 1, 9, 0, 0, 0, time.UTC)

	const host = "lemmy10.example"
	require.NoError(t, repo.RecordSoftware(ctx, host, "lemmy", "lemmy", "1.0.0-beta.3", discoveredAt))
	recorded, err := repo.Get(ctx, host)
	require.NoError(t, err)
	assert.Equal(t, "lemmy", recorded.SoftwareName)
	assert.Equal(t, "1.0.0-beta.3", recorded.SoftwareVersion, "a recorded discovery stores its version")

	require.NoError(t, repo.RecordFetchFailure(ctx, host, discoveredAt.Add(25*time.Hour)))
	failed, err := repo.Get(ctx, host)
	require.NoError(t, err)
	assert.Equal(t, "1.0.0-beta.3", failed.SoftwareVersion, "a failed discovery keeps the version")

	require.NoError(t, repo.RecordSoftware(ctx, host, "lemmy", "lemmy", "0.19.20", discoveredAt.Add(50*time.Hour)))
	replaced, err := repo.Get(ctx, host)
	require.NoError(t, err)
	assert.Equal(t, "0.19.20", replaced.SoftwareVersion, "a later discovery replaces the version")

	const goneHost = "gone.example"
	_, err = repo.RecordHostGone(ctx, goneHost, discoveredAt)
	require.NoError(t, err)
	gone, err := repo.Get(ctx, goneHost)
	require.NoError(t, err)
	assert.Equal(t, "", gone.SoftwareVersion, "a host-gone row has no version")

	const failedHost = "never-answered.example"
	require.NoError(t, repo.RecordFetchFailure(ctx, failedHost, discoveredAt))
	neverAnswered, err := repo.Get(ctx, failedHost)
	require.NoError(t, err)
	assert.Equal(t, "", neverAnswered.SoftwareVersion, "a row with only failed discoveries has no version")
}
