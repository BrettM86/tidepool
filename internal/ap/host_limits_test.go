package ap

import (
	"context"
	"math"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newHostLimitsClient builds a test client sharing limits, answering every
// request with a Note from a scripted transport so no request leaves the test.
func newHostLimitsClient(t *testing.T, limits *HostLimits, perHostRPS float64, perHostBurst int) (*Client, *scriptedTransport) {
	t.Helper()
	transport := &scriptedTransport{handler: func(req *http.Request) (*http.Response, error) {
		return scriptedResponse(http.StatusOK, `{"type":"Note","id":"`+req.URL.String()+`"}`), nil
	}}
	return newTestClient(t, ClientOptions{
		HTTPClient:   &http.Client{Transport: transport},
		PerHostRPS:   perHostRPS,
		PerHostBurst: perHostBurst,
		HostLimits:   limits,
	}), transport
}

// waitWithin calls WaitForHost under a deadline of d.
func waitWithin(client *Client, d time.Duration, rawURL string) error {
	ctx, cancel := context.WithTimeout(context.Background(), d)
	defer cancel()
	return client.WaitForHost(ctx, rawURL)
}

// TestHostLimits_OverrideIsSharedAcrossClients: an overridden host has one
// bucket for every client built with the registry, so the token a fetch on one
// client spends is gone for the other.
func TestHostLimits_OverrideIsSharedAcrossClients(t *testing.T) {
	limits := NewHostLimits()
	limits.SetOverrides(map[string]float64{"paced.example": 0.001})
	clientA, transportA := newHostLimitsClient(t, limits, 0, 0)
	clientB, transportB := newHostLimitsClient(t, limits, 0, 0)

	_, err := clientA.FetchObject(context.Background(), "https://paced.example/post/1")
	require.NoError(t, err, "client A's fetch spends the overridden host's only token")
	assert.Equal(t, []string{"https://paced.example/post/1"}, transportA.seen())

	err = waitWithin(clientB, 50*time.Millisecond, "https://paced.example/api/v3/post?id=1")
	assert.ErrorIs(t, err, ErrRateLimitWait, "client B shares client A's bucket for the overridden host")
	assert.Empty(t, transportB.seen())
}

// TestHostLimits_HostWithoutOverrideKeepsEachClientsBucket: the registry leaves
// every other host on the client's own bucket.
func TestHostLimits_HostWithoutOverrideKeepsEachClientsBucket(t *testing.T) {
	limits := NewHostLimits()
	limits.SetOverrides(map[string]float64{"paced.example": 0.001})
	clientA, _ := newHostLimitsClient(t, limits, 0.001, 2)
	clientB, _ := newHostLimitsClient(t, limits, 0.001, 2)

	for _, client := range []*Client{clientA, clientB} {
		for range 2 {
			assert.NoError(t, waitWithin(client, 50*time.Millisecond, "https://other.example/post/1"),
				"each client has its own burst of 2 for a host without an override")
		}
	}
}

// TestHostLimits_Reload: SetOverrides takes effect on the next wait for a host
// whether it adds, changes or drops that host's override, and a reload that
// leaves an override unchanged does not refill its bucket.
func TestHostLimits_Reload(t *testing.T) {
	const target = "https://paced.example/post/1"

	for _, tc := range []struct {
		name         string
		perHostRPS   float64
		perHostBurst int
		run          func(t *testing.T, limits *HostLimits, client *Client)
	}{
		{
			name: "dropping an override returns the host to the client's own bucket",
			// The client's own bucket has one token; the override spends only
			// the registry's, so after the drop the own token is still there.
			perHostRPS: 0.001, perHostBurst: 1,
			run: func(t *testing.T, limits *HostLimits, client *Client) {
				limits.SetOverrides(map[string]float64{"paced.example": 0.001})
				require.NoError(t, waitWithin(client, 50*time.Millisecond, target))

				limits.SetOverrides(map[string]float64{})
				assert.NoError(t, waitWithin(client, 50*time.Millisecond, target),
					"after the drop the host waits on the client's own unspent bucket")
			},
		},
		{
			name:       "raising an override lets a refused wait through",
			perHostRPS: 0.001, perHostBurst: 1,
			run: func(t *testing.T, limits *HostLimits, client *Client) {
				limits.SetOverrides(map[string]float64{"paced.example": 0.001})
				require.NoError(t, waitWithin(client, 50*time.Millisecond, target))
				require.ErrorIs(t, waitWithin(client, 50*time.Millisecond, target), ErrRateLimitWait,
					"at 0.001 rps the next token is far away")

				limits.SetOverrides(map[string]float64{"paced.example": DefaultPerHostRPS})
				assert.NoError(t, waitWithin(client, 2*time.Second, target),
					"at the default rate the next token arrives within the deadline")
			},
		},
		{
			name:       "lowering an override paces the host at the new rate",
			perHostRPS: 1000, perHostBurst: 10,
			run: func(t *testing.T, limits *HostLimits, client *Client) {
				limits.SetOverrides(map[string]float64{"paced.example": DefaultPerHostRPS})
				require.NoError(t, waitWithin(client, 50*time.Millisecond, target))

				limits.SetOverrides(map[string]float64{"paced.example": 0.001})
				// Spend whatever token remains; at 0.001 rps a missing one is
				// refused at once, which is fine too.
				_ = waitWithin(client, 2*time.Second, target)
				assert.ErrorIs(t, waitWithin(client, 50*time.Millisecond, target), ErrRateLimitWait,
					"after lowering, the host is paced at 0.001 rps")
			},
		},
		{
			name:       "an override added after the client made its own bucket applies at once",
			perHostRPS: 1000, perHostBurst: 10,
			run: func(t *testing.T, limits *HostLimits, client *Client) {
				require.NoError(t, waitWithin(client, 50*time.Millisecond, target),
					"the client builds its own bucket for the host")

				limits.SetOverrides(map[string]float64{"paced.example": 0.001})
				require.NoError(t, waitWithin(client, 50*time.Millisecond, target),
					"the new override starts with one token")
				assert.ErrorIs(t, waitWithin(client, 50*time.Millisecond, target), ErrRateLimitWait,
					"the second wait is paced by the override, not the client's own bucket")
			},
		},
		{
			name:       "an unchanged override on reload does not refill its bucket",
			perHostRPS: 1000, perHostBurst: 10,
			run: func(t *testing.T, limits *HostLimits, client *Client) {
				limits.SetOverrides(map[string]float64{"paced.example": 0.001})
				require.NoError(t, waitWithin(client, 50*time.Millisecond, target))

				limits.SetOverrides(map[string]float64{"paced.example": 0.001})
				assert.ErrorIs(t, waitWithin(client, 50*time.Millisecond, target), ErrRateLimitWait,
					"the reload keeps the spent bucket")
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			limits := NewHostLimits()
			client, transport := newHostLimitsClient(t, limits, tc.perHostRPS, tc.perHostBurst)
			tc.run(t, limits, client)
			assert.Empty(t, transport.seen(), "waits send no request")
		})
	}
}

// TestHostLimits_HostSpelling: an override applies to the host however a URL
// spells it: any letter case, the scheme's default port, a trailing dot.
func TestHostLimits_HostSpelling(t *testing.T) {
	for _, tc := range []struct {
		name  string
		spend string
		check string
	}{
		{"uppercase with the default port", "https://REDDTHAT.COM:443/post/1", "https://reddthat.com/post/2"},
		{"trailing dot", "https://reddthat.com./post/1", "https://reddthat.com/post/2"},
		{"plain spelling spends what the trailing dot needs", "https://reddthat.com/post/1", "https://reddthat.com./post/2"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			limits := NewHostLimits()
			limits.SetOverrides(map[string]float64{"reddthat.com": 0.001})
			client, _ := newHostLimitsClient(t, limits, 1000, 10)

			require.NoError(t, waitWithin(client, 50*time.Millisecond, tc.spend))
			assert.ErrorIs(t, waitWithin(client, 50*time.Millisecond, tc.check), ErrRateLimitWait,
				"%s and %s share the reddthat.com override", tc.spend, tc.check)
		})
	}
}

// TestHostLimits_OutOfRangeOverrideIsIgnored: an override may only slow a host,
// so a rate above DefaultPerHostRPS (or +Inf) is ignored and the host stays on
// the client's own bucket. The 0.1 floor belongs to the follow-list parser.
func TestHostLimits_OutOfRangeOverrideIsIgnored(t *testing.T) {
	const target = "https://paced.example/post/1"

	for _, tc := range []struct {
		name         string
		override     float64
		perHostRPS   float64
		perHostBurst int
		secondWait   error
		why          string
	}{
		{
			name: "+Inf", override: math.Inf(1), perHostRPS: 0.001, perHostBurst: 1,
			secondWait: ErrRateLimitWait, why: "an unlimited override is ignored: the client's own 0.001 rps bucket is spent",
		},
		{
			name: "above the default", override: 6, perHostRPS: 0.001, perHostBurst: 1,
			secondWait: ErrRateLimitWait, why: "6 rps would speed the host up, so it is ignored: the client's own 0.001 rps bucket is spent",
		},
		{
			name: "at the 0.1 floor", override: 0.1, perHostRPS: 1000, perHostBurst: 10,
			secondWait: ErrRateLimitWait, why: "0.1 rps is honoured: the override's one token is spent and the next is 10s away",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			limits := NewHostLimits()
			limits.SetOverrides(map[string]float64{"paced.example": tc.override})
			client, transport := newHostLimitsClient(t, limits, tc.perHostRPS, tc.perHostBurst)

			require.NoError(t, waitWithin(client, 500*time.Millisecond, target), "the first wait has a token either way")
			err := waitWithin(client, 500*time.Millisecond, target)
			if tc.secondWait == nil {
				assert.NoError(t, err, tc.why)
			} else {
				assert.ErrorIs(t, err, tc.secondWait, tc.why)
			}
			assert.Empty(t, transport.seen(), "waits send no request")
		})
	}
}

// A token reserved with ReserveToken is the request's own: a request carrying
// WithReservedHostToken does not wait on the bucket again, and the token is
// gone from the bucket for everyone else. TokenDelay reads the bucket without
// taking from it.
func TestHostLimits_ReservedTokenIsSpentOnce(t *testing.T) {
	limits := NewHostLimits()
	limits.SetOverrides(map[string]float64{"slow.example": 0.001})
	client, _ := newHostLimitsClient(t, limits, 1000, 1000)
	now := time.Now()

	assert.Zero(t, limits.TokenDelay("slow.example", now), "a full bucket has a token at hand")
	assert.Zero(t, limits.TokenDelay("slow.example", now), "reading the bucket takes nothing")
	at, ok := limits.ReserveToken("Slow.Example.", now)
	require.True(t, ok)
	assert.False(t, at.After(now), "the bucket's only token is due at once")
	assert.Greater(t, limits.TokenDelay("slow.example", now), time.Minute, "the reserved token is gone from the bucket")

	reservedCtx, cancel := context.WithTimeout(WithReservedHostToken(context.Background()), 50*time.Millisecond)
	defer cancel()
	require.NoError(t, client.WaitForHost(reservedCtx, "https://slow.example/x"),
		"a request holding the reserved token does not wait on the bucket")
	err := waitWithin(client, 50*time.Millisecond, "https://slow.example/x")
	require.ErrorIs(t, err, ErrRateLimitWait, "anyone else waits for the next token")

	_, ok = limits.ReserveToken("fast.example", now)
	assert.False(t, ok, "a host with no override has no bucket to reserve from")
	assert.Zero(t, limits.TokenDelay("fast.example", now))
}
