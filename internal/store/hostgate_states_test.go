package store

import (
	"database/sql"
	stderrors "errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/errors"
	"tidepool/internal/hostgate"
	"tidepool/internal/testutil"
)

var (
	holdSeedFetchedAt     = time.Date(2026, 12, 1, 8, 0, 0, 0, time.UTC)
	holdSeedGoneSince     = time.Date(2026, 11, 20, 6, 0, 0, 0, time.UTC)
	holdSeedGoneLastAt    = time.Date(2026, 11, 21, 7, 30, 0, 0, time.UTC)
	holdSeedDeliveryUntil = time.Date(2026, 12, 12, 9, 15, 0, 0, time.UTC)
	holdSeedFetchUntil    = time.Date(2026, 12, 12, 9, 45, 0, 0, time.UTC)
	holdUntil             = time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)
	holdEarlier           = time.Date(2026, 12, 12, 9, 30, 0, 0, time.UTC)
	holdSeedNodeinfoAt    = time.Date(2026, 12, 2, 11, 0, 0, 0, time.UTC)
	otherSeedFetchUntil   = time.Date(2026, 12, 12, 8, 0, 0, 0, time.UTC)
	otherSeedDeliveryAt   = time.Date(2026, 12, 12, 8, 30, 0, 0, time.UTC)
)

// instanceHoldRow is an instances row read back with plain SQL.
type instanceHoldRow struct {
	softwareName           sql.NullString
	softwareVersion        sql.NullString
	platform               sql.NullString
	fetchedAt              sql.NullTime
	hostGoneSince          sql.NullTime
	hostGoneLastAt         sql.NullTime
	lastNodeinfoResponseAt sql.NullTime
	fetchUntil             sql.NullTime
	fetchStreak            int
	deliveryUntil          sql.NullTime
}

func hostGateStatesDB(t *testing.T) *sql.DB {
	t.Helper()
	database := testutil.DB(t)
	testutil.Truncate(t, database, "instances")
	return database
}

func readInstanceHoldRow(t *testing.T, database *sql.DB, host string) (instanceHoldRow, bool) {
	t.Helper()
	var row instanceHoldRow
	err := database.QueryRowContext(t.Context(), `
		SELECT software_name, software_version, platform, fetched_at, host_gone_since, host_gone_last_at,
		       last_nodeinfo_response_at, fetch_rate_limited_until, fetch_rate_limited_streak, delivery_rate_limited_until
		FROM instances WHERE host = $1`, host).Scan(
		&row.softwareName, &row.softwareVersion, &row.platform, &row.fetchedAt, &row.hostGoneSince, &row.hostGoneLastAt,
		&row.lastNodeinfoResponseAt, &row.fetchUntil, &row.fetchStreak, &row.deliveryUntil)
	if err == sql.ErrNoRows {
		return row, false
	}
	require.NoError(t, err)
	return row, true
}

func countInstances(t *testing.T, database *sql.DB) int {
	t.Helper()
	var n int
	require.NoError(t, database.QueryRowContext(t.Context(), `SELECT count(*) FROM instances`).Scan(&n))
	return n
}

// seedDiscoveredPeer stores peer.example with discovery, host-gone and the
// given hold columns set.
func seedDiscoveredPeer(t *testing.T, database *sql.DB, fetchUntil any, streak int, deliveryUntil any) {
	t.Helper()
	_, err := database.ExecContext(t.Context(), `
		INSERT INTO instances (host, software_name, software_version, fetched_at, platform, host_gone_since,
		                       host_gone_last_at, last_nodeinfo_response_at,
		                       fetch_rate_limited_until, fetch_rate_limited_streak, delivery_rate_limited_until)
		VALUES ('peer.example', 'lemmy', '0.19.5', $1, 'lemmy', $2, $3, $4, $5, $6, $7)`,
		holdSeedFetchedAt, holdSeedGoneSince, holdSeedGoneLastAt, holdSeedNodeinfoAt, fetchUntil, streak, deliveryUntil)
	require.NoError(t, err, "seed peer.example")
}

// seedOtherPeer stores other.example with its own holds and streak, so a
// save to peer.example can be checked for touching only its named host. Its
// holds end before holdUntil: a save that leaked to it would move them later,
// since GREATEST keeps a later stored hold.
func seedOtherPeer(t *testing.T, database *sql.DB) {
	t.Helper()
	_, err := database.ExecContext(t.Context(), `
		INSERT INTO instances (host, fetch_rate_limited_until, fetch_rate_limited_streak, delivery_rate_limited_until)
		VALUES ('other.example', $1, 7, $2)`,
		otherSeedFetchUntil, otherSeedDeliveryAt)
	require.NoError(t, err, "seed other.example")
}

func assertOtherPeerUnchanged(t *testing.T, database *sql.DB) {
	t.Helper()
	row, ok := readInstanceHoldRow(t, database, "other.example")
	require.True(t, ok, "other.example row exists")
	assertTimeIs(t, otherSeedFetchUntil, row.fetchUntil, "other.example fetch_rate_limited_until unchanged")
	assert.Equal(t, 7, row.fetchStreak, "other.example fetch_rate_limited_streak unchanged")
	assertTimeIs(t, otherSeedDeliveryAt, row.deliveryUntil, "other.example delivery_rate_limited_until unchanged")
}

func assertSeededDiscovery(t *testing.T, row instanceHoldRow) {
	t.Helper()
	assert.Equal(t, sql.NullString{String: "lemmy", Valid: true}, row.softwareName, "software_name unchanged")
	assert.Equal(t, sql.NullString{String: "lemmy", Valid: true}, row.platform, "platform unchanged")
	assert.Equal(t, sql.NullString{String: "0.19.5", Valid: true}, row.softwareVersion, "software_version unchanged")
	assertTimeIs(t, holdSeedNodeinfoAt, row.lastNodeinfoResponseAt, "last_nodeinfo_response_at unchanged")
	assert.True(t, row.fetchedAt.Valid && row.fetchedAt.Time.Equal(holdSeedFetchedAt), "fetched_at unchanged: %v", row.fetchedAt)
	assert.True(t, row.hostGoneSince.Valid && row.hostGoneSince.Time.Equal(holdSeedGoneSince), "host_gone_since unchanged: %v", row.hostGoneSince)
	assert.True(t, row.hostGoneLastAt.Valid && row.hostGoneLastAt.Time.Equal(holdSeedGoneLastAt), "host_gone_last_at unchanged: %v", row.hostGoneLastAt)
}

func assertTimeIs(t *testing.T, want time.Time, got sql.NullTime, msg string) {
	t.Helper()
	assert.True(t, got.Valid && got.Time.Equal(want), "%s: want %v, got %v", msg, want, got)
}

var mayCreatePolicies = []bool{true, false}

// B2: a fetch hold and streak land on an existing row and leave every other
// column as it was.
func TestHostGateStates_FetchHoldAndStreakOnExistingRow(t *testing.T) {
	for _, mayCreate := range mayCreatePolicies {
		t.Run(fmt.Sprintf("mayCreate=%v", mayCreate), func(t *testing.T) {
			database := hostGateStatesDB(t)
			seedDiscoveredPeer(t, database, nil, 0, holdSeedDeliveryUntil)
			seedOtherPeer(t, database)
			states := NewHostGateStates(database)

			stored, err := states.SaveHold(t.Context(), "peer.example", hostgate.DirectionFetch, holdUntil, mayCreate)
			require.NoError(t, err)
			assert.True(t, stored, "SaveHold stored")
			stored, err = states.SaveFetchStreak(t.Context(), "peer.example", 2, mayCreate)
			require.NoError(t, err)
			assert.True(t, stored, "SaveFetchStreak stored")

			row, ok := readInstanceHoldRow(t, database, "peer.example")
			require.True(t, ok, "peer.example row exists")
			assertTimeIs(t, holdUntil, row.fetchUntil, "fetch_rate_limited_until")
			assert.Equal(t, 2, row.fetchStreak, "fetch_rate_limited_streak")
			assertTimeIs(t, holdSeedDeliveryUntil, row.deliveryUntil, "delivery_rate_limited_until unchanged")
			assertSeededDiscovery(t, row)
			assertOtherPeerUnchanged(t, database)
		})
	}
}

// B3: a delivery hold changes only delivery_rate_limited_until.
func TestHostGateStates_DeliveryHoldOnExistingRow(t *testing.T) {
	for _, mayCreate := range mayCreatePolicies {
		t.Run(fmt.Sprintf("mayCreate=%v", mayCreate), func(t *testing.T) {
			database := hostGateStatesDB(t)
			seedDiscoveredPeer(t, database, holdSeedFetchUntil, 3, nil)
			seedOtherPeer(t, database)
			states := NewHostGateStates(database)

			stored, err := states.SaveHold(t.Context(), "peer.example", hostgate.DirectionDelivery, holdUntil, mayCreate)
			require.NoError(t, err)
			assert.True(t, stored, "SaveHold stored")

			row, ok := readInstanceHoldRow(t, database, "peer.example")
			require.True(t, ok, "peer.example row exists")
			assertTimeIs(t, holdUntil, row.deliveryUntil, "delivery_rate_limited_until")
			assertTimeIs(t, holdSeedFetchUntil, row.fetchUntil, "fetch_rate_limited_until unchanged")
			assert.Equal(t, 3, row.fetchStreak, "fetch_rate_limited_streak unchanged")
			assertSeededDiscovery(t, row)
			assertOtherPeerUnchanged(t, database)
		})
	}
}

// B4: a hold never moves earlier; the later of the stored and saved times
// wins, whether the save is earlier or later than the stored hold.
func TestHostGateStates_HoldNeverMovesEarlier(t *testing.T) {
	directions := []struct {
		name      string
		direction hostgate.Direction
		column    string
	}{
		{"fetch", hostgate.DirectionFetch, "fetch_rate_limited_until"},
		{"delivery", hostgate.DirectionDelivery, "delivery_rate_limited_until"},
	}
	saves := []struct {
		name   string
		stored time.Time
		saved  time.Time
		want   string
	}{
		{"earlier save keeps", holdUntil, holdEarlier, " keeps the later hold"},
		{"later save extends", holdEarlier, holdUntil, " extends to the later hold"},
	}
	for _, d := range directions {
		for _, save := range saves {
			for _, mayCreate := range mayCreatePolicies {
				t.Run(fmt.Sprintf("%s/%s/mayCreate=%v", d.name, save.name, mayCreate), func(t *testing.T) {
					database := hostGateStatesDB(t)
					_, err := database.ExecContext(t.Context(),
						`INSERT INTO instances (host, fetched_at, `+d.column+`) VALUES ('peer.example', $1, $2)`,
						holdSeedFetchedAt, save.stored)
					require.NoError(t, err, "seed peer.example")
					states := NewHostGateStates(database)

					stored, err := states.SaveHold(t.Context(), "peer.example", d.direction, save.saved, mayCreate)
					require.NoError(t, err)
					assert.True(t, stored, "SaveHold stored")

					var until sql.NullTime
					require.NoError(t, database.QueryRowContext(t.Context(),
						`SELECT `+d.column+` FROM instances WHERE host = 'peer.example'`).Scan(&until))
					assertTimeIs(t, holdUntil, until, d.column+save.want)
				})
			}
		}
	}
}

// B5: with no stored row, a save creates a bare row only under mayCreate;
// without it the save stores nothing and reports false.
func TestHostGateStates_SaveWithNoRow(t *testing.T) {
	type saveCase struct {
		name  string
		save  func(*HostGateStates, *testing.T, bool) (bool, error)
		check func(*testing.T, instanceHoldRow)
	}
	saves := []saveCase{
		{
			name: "fetch hold",
			save: func(s *HostGateStates, t *testing.T, mayCreate bool) (bool, error) {
				return s.SaveHold(t.Context(), "new.example", hostgate.DirectionFetch, holdUntil, mayCreate)
			},
			check: func(t *testing.T, row instanceHoldRow) {
				assertTimeIs(t, holdUntil, row.fetchUntil, "fetch_rate_limited_until")
				assert.Equal(t, 0, row.fetchStreak, "fetch_rate_limited_streak")
				assert.False(t, row.deliveryUntil.Valid, "delivery_rate_limited_until NULL")
			},
		},
		{
			name: "delivery hold",
			save: func(s *HostGateStates, t *testing.T, mayCreate bool) (bool, error) {
				return s.SaveHold(t.Context(), "new.example", hostgate.DirectionDelivery, holdUntil, mayCreate)
			},
			check: func(t *testing.T, row instanceHoldRow) {
				assertTimeIs(t, holdUntil, row.deliveryUntil, "delivery_rate_limited_until")
				assert.Equal(t, 0, row.fetchStreak, "fetch_rate_limited_streak")
				assert.False(t, row.fetchUntil.Valid, "fetch_rate_limited_until NULL")
			},
		},
		{
			name: "fetch streak",
			save: func(s *HostGateStates, t *testing.T, mayCreate bool) (bool, error) {
				return s.SaveFetchStreak(t.Context(), "new.example", 1, mayCreate)
			},
			check: func(t *testing.T, row instanceHoldRow) {
				assert.Equal(t, 1, row.fetchStreak, "fetch_rate_limited_streak")
				assert.False(t, row.fetchUntil.Valid, "fetch_rate_limited_until NULL")
				assert.False(t, row.deliveryUntil.Valid, "delivery_rate_limited_until NULL")
			},
		},
	}
	for _, sc := range saves {
		t.Run(sc.name+"/mayCreate=true", func(t *testing.T) {
			database := hostGateStatesDB(t)
			stored, err := sc.save(NewHostGateStates(database), t, true)
			require.NoError(t, err)
			assert.True(t, stored, "save stored")

			row, ok := readInstanceHoldRow(t, database, "new.example")
			require.True(t, ok, "new.example row created")
			sc.check(t, row)
			assert.False(t, row.softwareName.Valid, "software_name NULL")
			assert.False(t, row.softwareVersion.Valid, "software_version NULL")
			assert.False(t, row.platform.Valid, "platform NULL")
			assert.False(t, row.fetchedAt.Valid, "fetched_at NULL")
			assert.False(t, row.hostGoneSince.Valid, "host_gone_since NULL")
			assert.False(t, row.hostGoneLastAt.Valid, "host_gone_last_at NULL")
			assert.False(t, row.lastNodeinfoResponseAt.Valid, "last_nodeinfo_response_at NULL")
		})
		t.Run(sc.name+"/mayCreate=false", func(t *testing.T) {
			database := hostGateStatesDB(t)
			stored, err := sc.save(NewHostGateStates(database), t, false)
			require.NoError(t, err)
			assert.False(t, stored, "save stored nothing")
			assert.Equal(t, 0, countInstances(t, database), "no instances row")
		})
	}
}

// B6: saving a zero streak resets it and leaves the fetch hold in place.
func TestHostGateStates_StreakResetKeepsFetchHold(t *testing.T) {
	for _, mayCreate := range mayCreatePolicies {
		t.Run(fmt.Sprintf("mayCreate=%v", mayCreate), func(t *testing.T) {
			database := hostGateStatesDB(t)
			seedDiscoveredPeer(t, database, holdUntil, 3, nil)
			seedOtherPeer(t, database)
			states := NewHostGateStates(database)

			stored, err := states.SaveFetchStreak(t.Context(), "peer.example", 0, mayCreate)
			require.NoError(t, err)
			assert.True(t, stored, "SaveFetchStreak stored")

			row, ok := readInstanceHoldRow(t, database, "peer.example")
			require.True(t, ok, "peer.example row exists")
			assert.Equal(t, 0, row.fetchStreak, "fetch_rate_limited_streak reset")
			assertTimeIs(t, holdUntil, row.fetchUntil, "fetch_rate_limited_until unchanged")
			assertSeededDiscovery(t, row)
			assertOtherPeerUnchanged(t, database)
		})
	}
}

// Invalid input: an empty host or an unknown direction is a validation error
// and stores nothing, under either may-create policy.
func TestHostGateStates_InvalidInputStoresNothing(t *testing.T) {
	saves := []struct {
		name  string
		field string
		save  func(*HostGateStates, *testing.T, bool) (bool, error)
	}{
		{
			name:  "hold with empty host",
			field: "host",
			save: func(s *HostGateStates, t *testing.T, mayCreate bool) (bool, error) {
				return s.SaveHold(t.Context(), "", hostgate.DirectionFetch, holdUntil, mayCreate)
			},
		},
		{
			name:  "hold with unknown direction",
			field: "direction",
			save: func(s *HostGateStates, t *testing.T, mayCreate bool) (bool, error) {
				return s.SaveHold(t.Context(), "new.example", hostgate.Direction(99), holdUntil, mayCreate)
			},
		},
		{
			name:  "fetch streak with empty host",
			field: "host",
			save: func(s *HostGateStates, t *testing.T, mayCreate bool) (bool, error) {
				return s.SaveFetchStreak(t.Context(), "", 1, mayCreate)
			},
		},
	}
	for _, sc := range saves {
		for _, mayCreate := range mayCreatePolicies {
			t.Run(fmt.Sprintf("%s/mayCreate=%v", sc.name, mayCreate), func(t *testing.T) {
				database := hostGateStatesDB(t)
				stored, err := sc.save(NewHostGateStates(database), t, mayCreate)
				var validationError errors.ValidationError
				require.True(t, stderrors.As(err, &validationError), "want a ValidationError, got %v", err)
				assert.Equal(t, sc.field, validationError.Field, "rejected field")
				assert.False(t, stored, "save stored nothing")
				assert.Equal(t, 0, countInstances(t, database), "no instances row")
			})
		}
	}
}
