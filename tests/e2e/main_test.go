//go:build e2e

package e2e

import (
	"fmt"
	"os"
	"testing"
)

// TestMain rejects an unknown TIDEPOOL_E2E_PEER before any test touches the
// stack, so a typo cannot run the suite against the wrong peer.
func TestMain(m *testing.M) {
	if _, err := selectedPeerName(os.Getenv("TIDEPOOL_E2E_PEER")); err != nil {
		fmt.Fprintln(os.Stderr, "e2e:", err)
		os.Exit(2)
	}
	os.Exit(m.Run())
}
