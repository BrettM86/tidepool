package ap

import (
	"context"
	"database/sql"
	stderrors "errors"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/hostgate"
	"tidepool/internal/store"
	"tidepool/internal/testutil"
)

// storedHoldRow is an instances row's discovery and host-gone columns and its
// two 429 hold ends.
type storedHoldRow struct {
	softwareName           sql.NullString
	softwareVersion        sql.NullString
	platform               sql.NullString
	fetchedAt              sql.NullTime
	lastNodeinfoResponseAt sql.NullTime
	hostGoneSince          sql.NullTime
	hostGoneLastAt         sql.NullTime
	fetchUntil             sql.NullTime
	deliveryUntil          sql.NullTime
}

// readStoredHoldRow reads host's instances row; false when it has none.
func readStoredHoldRow(t *testing.T, database *sql.DB, host string) (storedHoldRow, bool) {
	t.Helper()
	var row storedHoldRow
	err := database.QueryRowContext(context.Background(), `
		SELECT software_name, software_version, platform, fetched_at, last_nodeinfo_response_at,
		       host_gone_since, host_gone_last_at, fetch_rate_limited_until, delivery_rate_limited_until
		FROM instances WHERE host = $1`, host).Scan(
		&row.softwareName, &row.softwareVersion, &row.platform, &row.fetchedAt, &row.lastNodeinfoResponseAt,
		&row.hostGoneSince, &row.hostGoneLastAt, &row.fetchUntil, &row.deliveryUntil)
	if stderrors.Is(err, sql.ErrNoRows) {
		return row, false
	}
	require.NoError(t, err)
	return row, true
}

// TestClientRateLimitedHoldsOnTheStore is DoD 03 items 27, 28 and 29
// (Decided default 5), on a real client whose gate is on the Postgres store
// with its hold clock fixed at T: a 429 with Retry-After 120 stores its hold
// in the host's instances row when the request may create one (object GETs
// and SendActivity) or the row already exists, and keeps it in memory only for
// a media fetch to a host with no row.
func TestClientRateLimitedHoldsOnTheStore(t *testing.T) {
	T := time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)
	holdEnd := T.Add(120 * time.Second)
	media := func(c *Client, host string) error {
		_, _, err := c.FetchMedia(context.Background(), "https://"+host+"/pictrs/image/a.png", 1<<20)
		return err
	}
	object := func(c *Client, host string) error {
		_, err := c.FetchObject(context.Background(), "https://"+host+"/post/1")
		return err
	}
	webfinger := func(c *Client, host string) error {
		_, err := c.ResolveHandle(context.Background(), "!technology@"+host)
		return err
	}
	send := func(c *Client, host string) error {
		return c.SendActivity(context.Background(), "https://"+host+"/inbox", map[string]any{
			"@context": "https://www.w3.org/ns/activitystreams",
			"id":       "https://tidepool.example/activities/follow-1",
			"type":     "Follow",
			"actor":    "https://tidepool.example/actor",
			"object":   "https://" + host + "/c/technology",
		})
	}
	tests := []struct {
		name string
		host string
		call func(c *Client, host string) error
		// seeded stores a discovered instances row for host first.
		seeded bool
		// wantRow is whether host has an instances row afterwards.
		wantRow bool
		// wantFetchUntil and wantDeliveryUntil are the stored hold ends
		// (zero: not checked).
		wantFetchUntil    time.Time
		wantDeliveryUntil time.Time
		// wantDiscoveryNull checks every discovery and host-gone column is
		// NULL (a row the hold created).
		wantDiscoveryNull bool
		// secondCallRefused makes the same call again and wants it refused
		// by the hold with no request sent.
		secondCallRefused bool
	}{
		{
			// DoD 27: FetchMedia takes no may-create turn, so the hold is in
			// memory only, and it still refuses the next media fetch.
			name: "a media fetch to a host with no row keeps its hold in memory",
			host: "media.example", call: media,
			wantRow: false, secondCallRefused: true,
		},
		{
			// Decided default 5: WebFinger GETs take no may-create turn.
			name: "a WebFinger lookup to a host with no row keeps its hold in memory",
			host: "webfinger.example", call: webfinger,
			wantRow: false, secondCallRefused: true,
		},
		{
			// DoD 28.
			name: "an object fetch to a host with no row creates the row with the fetch hold",
			host: "fresh-object.example", call: object,
			wantRow: true, wantFetchUntil: holdEnd, wantDiscoveryNull: true,
		},
		{
			// DoD 28.
			name: "a SendActivity POST to a host with no row creates the row with the delivery hold",
			host: "fresh-inbox.example", call: send,
			wantRow: true, wantDeliveryUntil: holdEnd, wantDiscoveryNull: true,
		},
		{
			// DoD 29.
			name: "a media fetch to a host with a row stores the fetch hold on it",
			host: "known-media.example", call: media, seeded: true,
			wantRow: true, wantFetchUntil: holdEnd,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			database := testutil.DB(t)
			testutil.Truncate(t, database, "instances")
			if tt.seeded {
				require.NoError(t, store.NewInstances(database).RecordSoftware(context.Background(),
					tt.host, "lemmy", "lemmy", "0.19.5", T.Add(-time.Hour)))
			}
			gate, err := hostgate.New(context.Background(), hostgate.Options{
				Store:   store.NewHostGateStates(database),
				HoldNow: func() time.Time { return T },
			})
			require.NoError(t, err)
			transport := &scriptedTransport{handler: func(*http.Request) (*http.Response, error) {
				resp := scriptedResponse(http.StatusTooManyRequests, "")
				resp.Header.Set("Retry-After", "120")
				return resp, nil
			}}
			client := newTestClient(t, ClientOptions{
				HTTPClient:  &http.Client{Transport: transport},
				MaxAttempts: 3,
				Gate:        gate,
			})

			require.Error(t, tt.call(client, tt.host), "the call answered 429 fails")

			row, ok := readStoredHoldRow(t, database, tt.host)
			require.Equal(t, tt.wantRow, ok, "%s has an instances row after the 429", tt.host)
			if !tt.wantFetchUntil.IsZero() {
				assert.True(t, row.fetchUntil.Valid && row.fetchUntil.Time.Equal(tt.wantFetchUntil),
					"fetch_rate_limited_until = %v, want %v", row.fetchUntil, tt.wantFetchUntil)
			}
			if !tt.wantDeliveryUntil.IsZero() {
				assert.True(t, row.deliveryUntil.Valid && row.deliveryUntil.Time.Equal(tt.wantDeliveryUntil),
					"delivery_rate_limited_until = %v, want %v", row.deliveryUntil, tt.wantDeliveryUntil)
			}
			if tt.wantDiscoveryNull {
				assert.False(t, row.softwareName.Valid, "software_name NULL")
				assert.False(t, row.softwareVersion.Valid, "software_version NULL")
				assert.False(t, row.platform.Valid, "platform NULL")
				assert.False(t, row.fetchedAt.Valid, "fetched_at NULL")
				assert.False(t, row.lastNodeinfoResponseAt.Valid, "last_nodeinfo_response_at NULL")
				assert.False(t, row.hostGoneSince.Valid, "host_gone_since NULL")
				assert.False(t, row.hostGoneLastAt.Valid, "host_gone_last_at NULL")
			}
			if tt.secondCallRefused {
				before := len(transport.seen())
				err := tt.call(client, tt.host)
				assert.Equal(t, before, len(transport.seen()), "requests sent by the second call")
				var retryAt *hostgate.RetryAtError
				assert.True(t, stderrors.As(err, &retryAt), "the second call returns *hostgate.RetryAtError, got %v", err)
			}
		})
	}
}
