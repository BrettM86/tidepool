package store

import (
	"database/sql"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/hostgate"
)

// gateNow is the fixed hold and pacing clock of the gate-on-store tests.
var gateNow = time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)

// fixedClock returns a hold clock that always reads at.
func fixedClock(at time.Time) func() time.Time {
	return func() time.Time { return at }
}

// newStoreGate builds a gate on the Postgres store with the hold clock fixed
// at holdNow; New loads the stored holds.
func newStoreGate(t *testing.T, database *sql.DB, holdNow time.Time) *hostgate.Gate {
	t.Helper()
	g, err := hostgate.New(t.Context(), hostgate.Options{Store: NewHostGateStates(database), HoldNow: fixedClock(holdNow)})
	require.NoError(t, err, "hostgate.New")
	require.NotNil(t, g)
	return g
}

// acquireGo acquires a turn and fails the test unless the decision is Go.
func acquireGo(t *testing.T, g *hostgate.Gate, host string, class hostgate.Class, callerKey string, opts ...hostgate.TurnOption) *hostgate.Turn {
	t.Helper()
	turn, d := g.Acquire(host, class, callerKey, gateNow, opts...)
	require.True(t, d.Go, "Acquire(%q, %v): want Go, got %+v", host, class, d)
	require.NotNil(t, turn, "Acquire(%q, %v): Go with a nil turn", host, class)
	return turn
}

// assertRateLimitedUntil fails unless d refuses for a 429 hold ending at want.
func assertRateLimitedUntil(t *testing.T, d hostgate.Decision, want time.Time, msg string) {
	t.Helper()
	require.False(t, d.Go, "%s: want RetryAt %v rate_limited, got Go", msg, want)
	assert.True(t, d.RetryAt.Equal(want), "%s: RetryAt want %v, got %v", msg, want, d.RetryAt)
	assert.Equal(t, hostgate.ReasonRateLimited, d.Reason, "%s: reason", msg)
}

// B7: a new gate on the store refuses classes under a stored live hold until
// the stored time and lets classes whose stored hold has ended go.
func TestHostGateStates_GateLoadsStoredHoldsAtStart(t *testing.T) {
	database := hostGateStatesDB(t)
	_, err := database.ExecContext(t.Context(), `
		INSERT INTO instances (host, fetch_rate_limited_until, delivery_rate_limited_until)
		VALUES ('peer.example', $1, $2), ('old.example', $3, NULL), ('delivery.example', NULL, $4)`,
		time.Date(2026, 12, 12, 10, 10, 0, 0, time.UTC),
		time.Date(2026, 12, 12, 10, 5, 0, 0, time.UTC),
		time.Date(2026, 12, 12, 9, 0, 0, 0, time.UTC),
		time.Date(2026, 12, 12, 10, 7, 0, 0, time.UTC))
	require.NoError(t, err, "seed holds")
	// A streak with no stored hold in either direction must load too.
	_, err = database.ExecContext(t.Context(), `
		INSERT INTO instances (host, fetch_rate_limited_streak) VALUES ('streak.example', 3)`)
	require.NoError(t, err, "seed streak-only row")

	g := newStoreGate(t, database, gateNow)

	_, d := g.Acquire("peer.example", hostgate.Background, "fetch-1", gateNow)
	assertRateLimitedUntil(t, d, time.Date(2026, 12, 12, 10, 10, 0, 0, time.UTC), "Background on peer.example")
	_, d = g.Acquire("peer.example", hostgate.Delivery, "deliver-1", gateNow)
	assertRateLimitedUntil(t, d, time.Date(2026, 12, 12, 10, 5, 0, 0, time.UTC), "Delivery on peer.example")

	acquireGo(t, g, "old.example", hostgate.Background, "fetch-2")
	acquireGo(t, g, "old.example", hostgate.Delivery, "deliver-2")

	_, d = g.Acquire("delivery.example", hostgate.Delivery, "deliver-3", gateNow)
	assertRateLimitedUntil(t, d, time.Date(2026, 12, 12, 10, 7, 0, 0, time.UTC), "Delivery on delivery.example")

	// The loaded streak shows in the next fetch 429: 3 -> 4, not 0 -> 1.
	turn := acquireGo(t, g, "streak.example", hostgate.Background, "fetch-3")
	require.NoError(t, turn.Done(t.Context(), hostgate.RateLimited(0)))
	row, ok := readInstanceHoldRow(t, database, "streak.example")
	require.True(t, ok, "streak.example row")
	assert.Equal(t, 4, row.fetchStreak, "streak.example fetch_rate_limited_streak")
}

// B8: a stored fetch streak survives a restart: the next fetch 429 counts
// from it (streak 3 -> 4) and both are written back.
func TestHostGateStates_GateContinuesStoredStreak(t *testing.T) {
	database := hostGateStatesDB(t)
	_, err := database.ExecContext(t.Context(), `
		INSERT INTO instances (host, fetch_rate_limited_until, fetch_rate_limited_streak)
		VALUES ('peer.example', $1, 3)`,
		time.Date(2026, 12, 12, 9, 0, 0, 0, time.UTC))
	require.NoError(t, err, "seed streak")

	g := newStoreGate(t, database, gateNow)
	turn := acquireGo(t, g, "peer.example", hostgate.Background, "fetch-1")
	require.NoError(t, turn.Done(t.Context(), hostgate.RateLimited(0)))

	row, ok := readInstanceHoldRow(t, database, "peer.example")
	require.True(t, ok, "peer.example row")
	assert.Equal(t, 4, row.fetchStreak, "fetch_rate_limited_streak")
	// The hold's length is task 01's rule; here it only has to be a new
	// hold written back, later than the stored one and than the 429 itself.
	require.True(t, row.fetchUntil.Valid, "fetch_rate_limited_until set")
	assert.True(t, row.fetchUntil.Time.After(time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)),
		"fetch_rate_limited_until %v later than the 429 at 10:00", row.fetchUntil.Time)
}

// B9: a fetch 429 through the gate stores its hold exactly, and a second gate
// on the same database refuses fetches until that time.
func TestHostGateStates_GateHoldSurvivesRestart(t *testing.T) {
	database := hostGateStatesDB(t)

	first := newStoreGate(t, database, gateNow)
	turn := acquireGo(t, first, "peer.example", hostgate.Background, "fetch-1", hostgate.MayCreateRow())
	require.NoError(t, turn.Done(t.Context(), hostgate.RateLimited(90*time.Second)))

	row, ok := readInstanceHoldRow(t, database, "peer.example")
	require.True(t, ok, "peer.example row created")
	assertTimeIs(t, time.Date(2026, 12, 12, 10, 1, 30, 0, time.UTC), row.fetchUntil, "fetch_rate_limited_until")

	second := newStoreGate(t, database, time.Date(2026, 12, 12, 10, 1, 0, 0, time.UTC))
	_, d := second.Acquire("peer.example", hostgate.Background, "fetch-2", gateNow)
	assertRateLimitedUntil(t, d, time.Date(2026, 12, 12, 10, 1, 30, 0, time.UTC), "Background after restart")
}

// B10: holds from differently spelled host names land on one row keyed by the
// bare lowercased hostname.
func TestHostGateStates_GateStoresUnderBareHostname(t *testing.T) {
	database := hostGateStatesDB(t)
	g := newStoreGate(t, database, gateNow)

	delivery := acquireGo(t, g, "Lemmy.World.", hostgate.Delivery, "deliver-1", hostgate.MayCreateRow())
	require.NoError(t, delivery.Done(t.Context(), hostgate.RateLimited(30*time.Second)))
	fetch := acquireGo(t, g, "lemmy.world:8536", hostgate.Background, "fetch-1", hostgate.MayCreateRow())
	require.NoError(t, fetch.Done(t.Context(), hostgate.RateLimited(60*time.Second)))

	rows, err := database.QueryContext(t.Context(), `SELECT host FROM instances ORDER BY host`)
	require.NoError(t, err)
	var hosts []string
	for rows.Next() {
		var host string
		require.NoError(t, rows.Scan(&host))
		hosts = append(hosts, host)
	}
	require.NoError(t, rows.Err())
	require.NoError(t, rows.Close())
	require.Equal(t, []string{"lemmy.world"}, hosts, "instances rows")

	row, ok := readInstanceHoldRow(t, database, "lemmy.world")
	require.True(t, ok, "lemmy.world row")
	assertTimeIs(t, time.Date(2026, 12, 12, 10, 0, 30, 0, time.UTC), row.deliveryUntil, "delivery_rate_limited_until")
	assertTimeIs(t, time.Date(2026, 12, 12, 10, 1, 0, 0, time.UTC), row.fetchUntil, "fetch_rate_limited_until")
}
