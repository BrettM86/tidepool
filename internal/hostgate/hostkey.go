package hostgate

import (
	"net"
	"strings"
)

// hostKey is a host's two keys.
type hostKey struct {
	// pacing keys in-memory pacing: the lowercased hostname without a
	// trailing dot, plus the port when it is not 80 or 443, so test peers
	// on one address stay separate.
	pacing string
	// stored keys holds, the fetch streak, the StateStore and overrides:
	// the bare lowercased hostname without a trailing dot.
	stored string
}

// parseHostKey derives host's keys. host is a hostname, optionally with a
// port (an IPv6 address with a port in brackets).
func parseHostKey(host string) hostKey {
	name := strings.ToLower(strings.TrimSpace(host))
	port := ""
	if h, p, err := net.SplitHostPort(name); err == nil {
		name, port = h, p
	} else if strings.HasPrefix(name, "[") && strings.HasSuffix(name, "]") {
		name = name[1 : len(name)-1]
	}
	name = strings.TrimSuffix(name, ".")
	key := hostKey{pacing: name, stored: name}
	if port != "" && port != "80" && port != "443" {
		key.pacing = net.JoinHostPort(name, port)
	}
	return key
}

// PacingKey returns the key the gate paces host under, so two spellings of one host compare equal.
func PacingKey(host string) string { return parseHostKey(host).pacing }
