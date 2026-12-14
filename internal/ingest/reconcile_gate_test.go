package ingest

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/materialize"
)

// TestSweep_HeldCommunityFailsAndTheSweepGoesOn is DoD 03 item 25 (guard): an
// explicit add whose fetches a fetch hold refuses with the typed error fails
// on its own, and the sweep goes on to add the next explicit entry and the
// listed community; the typed error does not stop the adds as a throttle
// does.
func TestSweep_HeldCommunityFailsAndTheSweepGoesOn(t *testing.T) {
	const secondExplicitID = "https://other.example/c/explicit-two"
	h := newHarness(t)
	client := h.newClient(newFetchHeldGate(t, "peer.example"))
	materializerOptions := h.materializerOptions
	materializerOptions.Fetcher = client
	materializer, err := materialize.New(materializerOptions)
	require.NoError(t, err)
	adminOptions := h.adminOptions()
	adminOptions.Client = client
	adminOptions.Materializer = materializer
	admin, err := NewAdmin(adminOptions)
	require.NoError(t, err)
	rig := newInstanceRig(t, h, `communities:
  - "https://peer.example/c/explicit-one"
  - "https://other.example/c/explicit-two"
instances:
  - host: lemmy.world
`, instanceRigOptions{admin: admin})
	rig.serveGroup(peerExplicitID, nil)
	rig.serveGroup(secondExplicitID, nil)
	listedID := rig.addCommunity(lemmyFixtureHost, "listed")

	result := rig.sweep()

	assert.Equal(t, []string{peerExplicitID}, result.Failed)
	assert.Equal(t, []string{secondExplicitID, listedID}, result.Subscribed)
	assert.Equal(t, []int{0}, rig.fetchCounts(peerExplicitID), "a held host is sent nothing")
}
