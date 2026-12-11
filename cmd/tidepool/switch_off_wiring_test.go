package main

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/config"
	"tidepool/internal/groupcache"
	"tidepool/internal/outbound"
	"tidepool/internal/testutil"
)

// Final review r2: with the native community federation switch off, the
// hosted-Group label applier and the consumer dispatcher's hosted fan-out
// seams (hosted posts, community removals, account status) are still wired,
// so removals, author deletes and takedown lifts consumed while the switch
// is off are recorded owed for the retry once it is back on.
func TestSwitchOff_HostedFanoutAndLabelApplierAreWired(t *testing.T) {
	database, opts := startPersonasFixture(t)
	cfg := &config.Config{
		NativeCommunityFederationEnabled: false,
		APUserOrigin:                     "https://coves.social",
		PLCDirectoryURL:                  "http://127.0.0.1:1",
		AllowPrivateAddresses:            true,
	}
	svc, err := startPersonas(t.Context(), cfg, opts, testLogger())
	require.NoError(t, err)
	resolver, err := newHandleResolver(cfg, testLogger())
	require.NoError(t, err)
	cache := groupcache.New(groupcache.Options{})

	applier, err := hostedLabelApplier(cfg, database, svc, &outbound.Enqueuer{}, cache, testLogger())
	require.NoError(t, err)
	assert.NotNil(t, applier, "the hosted-Group label applier is built with the switch off")

	seams, err := withHostedFanout(cfg, database, dispatcherSeams{
		Minter: svc, Resolver: resolver, Enqueuer: &outbound.Enqueuer{}, GroupCache: cache, Logger: testLogger(),
	})
	require.NoError(t, err)
	got := dispatcherOptions(cfg, database, nil, seams)
	assert.NotNil(t, got.HostedPosts, "the hosted post handler is wired with the switch off")
	assert.NotNil(t, got.CommunityRemovals, "the community removal handler is wired with the switch off")
	assert.NotNil(t, got.HostedAccountStatus, "the hosted account-status handler is wired with the switch off")
}

// Final review r11 R11-2: with the native community federation switch off,
// the consumer still queues a hosted community repo's #account frame in
// hosted_community_account_checks, so a community account deleted at its
// PDS while the switch is off deletes its Group once the switch is back on.
func TestSwitchOff_CommunityAccountChecksAreQueued(t *testing.T) {
	const communityDID = "did:plc:r112switchoff"
	database, _ := startPersonasFixture(t)
	testutil.TruncateIfExists(t, database, "hosted_community_account_checks")
	cfg := &config.Config{NativeCommunityFederationEnabled: false}

	got := dispatcherOptions(cfg, database, nil, dispatcherSeams{})
	require.NotNil(t, got.CommunityAccounts, "the #account handler of community repos is wired with the switch off")
	require.NoError(t, got.CommunityAccounts.CommunityAccountChanged(t.Context(), communityDID))
	var n int
	require.NoError(t, database.QueryRowContext(t.Context(),
		`SELECT count(*) FROM hosted_community_account_checks WHERE community_did = $1`, communityDID).Scan(&n))
	assert.Equal(t, 1, n, "the account check is queued with the switch off")
}
