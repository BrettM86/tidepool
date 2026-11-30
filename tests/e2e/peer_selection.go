package e2e

import (
	"fmt"
	"slices"
	"strings"
)

// defaultPeer is the peer the suite runs against when TIDEPOOL_E2E_PEER is
// unset; the Makefile's PEER defaults to the same name.
const defaultPeer = "lemmy019"

// knownPeers lists the threadiverse peers the e2e suite can run against.
// Keep it in step with E2E_KNOWN_PEERS in the Makefile.
func knownPeers() []string { return []string{"lemmy019", "lemmy10", "piefed", "pylova", "mbin"} }

// selectedPeerName returns the peer named by a TIDEPOOL_E2E_PEER value, the
// default for an empty one, or an error naming the value and every known peer.
func selectedPeerName(value string) (string, error) {
	if value == "" {
		return defaultPeer, nil
	}
	if !slices.Contains(knownPeers(), value) {
		return "", fmt.Errorf("unknown TIDEPOOL_E2E_PEER %q; known peers: %s", value, strings.Join(knownPeers(), ", "))
	}
	return value, nil
}
