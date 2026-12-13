package e2e

// No build tag: covesSignIn (coves_signin.go, also untagged) uses it, and its
// unit tests drive that against httptest fakes.

import (
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"sync/atomic"
)

// The Coves AppView rate-limits by client address: 100 requests a minute for
// every route and 10 OAuth login requests a minute (coves
// cmd/server/routes.go, internal/api/routes/oauth.go). It takes the address
// from X-Real-IP, which Caddy sets in production (coves
// internal/api/middleware GetClientIP). In the e2e stack the host reaches the
// AppView directly, so every scenario would share the host's one address and
// its budgets. Each harness and each sign-in sends its own X-Real-IP instead,
// so parallel scenarios neither queue behind one another's sign-ins nor run
// each other into 429s.

// appViewClientSerial numbers the addresses nextAppViewClientAddress hands out.
var appViewClientSerial atomic.Uint32

// nextAppViewClientAddress returns an address no earlier call in this process
// returned (until 65,536 calls), from 198.18.0.0/16, a range reserved for
// benchmarking (RFC 2544) that no real client has.
func nextAppViewClientAddress() string {
	serial := appViewClientSerial.Add(1)
	return fmt.Sprintf("198.18.%d.%d", (serial>>8)&0xff, serial&0xff)
}

// appViewClientAddressTransport sets X-Real-IP to address on the requests it
// sends to the AppView: every request when origin is nil, otherwise those
// whose port is origin's on a loopback host (the suite names the AppView both
// localhost and 127.0.0.1).
type appViewClientAddressTransport struct {
	next    http.RoundTripper
	origin  *url.URL
	address string
}

// RoundTrip implements http.RoundTripper. An empty address is an error rather
// than a request that silently falls back to the host's shared budget.
func (a appViewClientAddressTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if a.address == "" {
		return nil, errors.New("appViewClientAddressTransport: no address")
	}
	next := a.next
	if next == nil {
		next = http.DefaultTransport
	}
	if a.origin != nil && !sameLoopbackOrigin(req.URL, a.origin) {
		return next.RoundTrip(req)
	}
	// A RoundTripper must not modify the caller's request.
	req = req.Clone(req.Context())
	req.Header.Set("X-Real-IP", a.address)
	return next.RoundTrip(req)
}

// sameLoopbackOrigin reports whether target is origin's port on a loopback host.
func sameLoopbackOrigin(target, origin *url.URL) bool {
	return target.Port() == origin.Port() && covesLoopbackHost(target.Hostname()) && covesLoopbackHost(origin.Hostname())
}
