package ap

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"time"

	"tidepool/internal/errors"
)

// NewGuardedHTTPClient returns an *http.Client whose transport enforces the
// same SSRF egress guard the AP client uses (resolved-IP validation at dial
// time). Non-AP outbound HTTP — the identity package's PLC directory client
// — uses this so every egress path in the bridge shares one guard. As with
// the AP client, allowPrivate must only be true in development/tests
// (config.AllowPrivateAddresses, env ALLOW_PRIVATE_FETCH).
func NewGuardedHTTPClient(allowPrivate bool, timeout time.Duration) *http.Client {
	if timeout == 0 {
		timeout = DefaultRequestTimeout
	}
	guard := newEgressGuard(allowPrivate)
	return &http.Client{
		Timeout:   timeout,
		Transport: guardedTransport(nil, guard),
	}
}

// NewGuardedDialContext returns a dial function that enforces the same SSRF
// egress guard as NewGuardedHTTPClient (resolved-IP validation at dial
// time). It is for outbound connections that are not made through an
// *http.Client, such as a websocket dialer's NetDialContext. allowPrivate
// follows the same rule as NewGuardedHTTPClient.
func NewGuardedDialContext(allowPrivate bool) func(ctx context.Context, network, addr string) (net.Conn, error) {
	base := (&net.Dialer{Timeout: DefaultRequestTimeout, KeepAlive: 30 * time.Second}).DialContext
	return newEgressGuard(allowPrivate).dialContext(base)
}

// NewPrivateOnlyHTTPClient returns an *http.Client whose transport enforces
// the INVERSE of the SSRF guard at dial time: every destination must be
// loopback, RFC1918/ULA private, or link-local — anything public is refused.
// It backs dev-only paths that talk to local containers (currently the
// ALLOW_DEV_REQUEST_CRAWL startup crawl against the e2e stack's local relay),
// enforcing in code the project invariant that development and tests NEVER
// contact public infrastructure. Production paths must keep the standard
// guarded client (NewGuardedHTTPClient), where public destinations are the
// point.
func NewPrivateOnlyHTTPClient(timeout time.Duration) *http.Client {
	if timeout == 0 {
		timeout = DefaultRequestTimeout
	}
	guard := &egressGuard{
		privateOnly:  true,
		lookupIPAddr: net.DefaultResolver.LookupIPAddr,
	}
	return &http.Client{
		Timeout:   timeout,
		Transport: guardedTransport(nil, guard),
	}
}

// egressGuard blocks outbound requests to addresses an SSRF attacker would
// pivot through: loopback, RFC1918 private, link-local, unique-local,
// multicast, unspecified, the cloud-metadata endpoint, and the reserved
// ranges in reservedPrefixes (this network, shared address space, IETF
// protocol assignments, benchmarking, class E, IPv4-compatible IPv6, NAT64,
// 6to4). It rejects non-http(s) schemes and URL userinfo, validates any IP
// literal in a URL, and — crucially — validates the actually-resolved IP at dial time so a
// hostname that resolves to a blocked address (or rebinds between the DNS
// answer and the connect) is refused. This mirrors bridgy-fed's
// are_urls_safe egress check.
//
// The guard is config-gated (config.AllowPrivateAddresses /
// ClientOptions.AllowPrivateAddresses): production keeps it on; local dev and
// the httptest-based tests that hit 127.0.0.1 turn it off.
type egressGuard struct {
	allowPrivate bool
	// privateOnly inverts the guard: ONLY loopback/private/link-local
	// destinations are dialable, everything public is refused. Dev-only
	// (NewPrivateOnlyHTTPClient); it takes precedence over allowPrivate.
	privateOnly bool
	// lookupIPAddr resolves a hostname to candidate IPs. It is a field (not a
	// direct net.Resolver call) so tests can inject a DNS-rebinding scenario —
	// a hostname that resolves to a blocked address — without a real DNS server.
	lookupIPAddr func(ctx context.Context, host string) ([]net.IPAddr, error)
	// perAddressConnectTimeout bounds each resolved-IP dial, so an address
	// whose path is broken (an unroutable IPv6 answer) gives way to the next
	// one instead of consuming the whole request timeout. It applies even
	// when only one address resolves, so that address's dial is cut at this
	// bound (5s in production) rather than the request timeout (30s). Zero
	// means no per-address bound.
	perAddressConnectTimeout time.Duration
}

// defaultPerAddressConnectTimeout is the guard's per-address connect bound.
const defaultPerAddressConnectTimeout = 5 * time.Second

func newEgressGuard(allowPrivate bool) *egressGuard {
	return &egressGuard{
		allowPrivate:             allowPrivate,
		lookupIPAddr:             net.DefaultResolver.LookupIPAddr,
		perAddressConnectTimeout: defaultPerAddressConnectTimeout,
	}
}

// checkURL validates scheme, userinfo, and any IP-literal host before a
// request is dialed. Hostname-based blocking happens at dial time (checkIP
// against the resolved address).
func (g *egressGuard) checkURL(u *url.URL) error {
	if u.Scheme != "http" && u.Scheme != "https" {
		return errors.NewValidationError("url", fmt.Sprintf("unsupported scheme %q", u.Scheme))
	}
	if u.User != nil {
		return errors.NewValidationError("url", "url must not contain userinfo")
	}
	host := u.Hostname()
	if host == "" {
		return errors.NewValidationError("url", fmt.Sprintf("url %q has no host", u.String()))
	}
	if ip := net.ParseIP(host); ip != nil {
		return g.checkIP(ip)
	}
	return nil
}

// checkIP rejects addresses in the blocked ranges unless the guard is
// disabled for dev/test. In privateOnly mode the check is inverted: only
// local (loopback/private/link-local) addresses pass.
func (g *egressGuard) checkIP(ip net.IP) error {
	if g.privateOnly {
		if !isLocalIP(ip) {
			return errors.NewValidationError("url",
				fmt.Sprintf("address %s is public; this dev-only client permits local egress only", ip))
		}
		return nil
	}
	if g.allowPrivate {
		return nil
	}
	if isBlockedIP(ip) {
		return errors.NewValidationError("url",
			fmt.Sprintf("address %s is not an allowed egress target", ip))
	}
	return nil
}

// metadataV4 is the cloud instance-metadata address (AWS/GCP/Azure/etc.). It
// is link-local so isBlockedIP already catches it; naming it makes intent
// explicit and covers the mapped forms.
var metadataV4 = net.IPv4(169, 254, 169, 254)

// isLocalIP reports whether ip is a local destination the private-only
// dev client may dial: loopback, RFC1918 / unique-local private, or
// link-local unicast. Everything else — including unspecified and
// multicast — is refused.
func isLocalIP(ip net.IP) bool {
	if ip == nil {
		return false
	}
	return ip.IsLoopback() || ip.IsPrivate() || ip.IsLinkLocalUnicast()
}

// reservedPrefixes are non-public ranges the net.IP predicates miss. NAT64,
// 6to4 and the deprecated IPv4-compatible range ::/96 (RFC 4291 §2.5.5.1) are
// blocked whole because they embed arbitrary IPv4 addresses.
var reservedPrefixes = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"),
	netip.MustParsePrefix("100.64.0.0/10"),
	netip.MustParsePrefix("192.0.0.0/24"),
	netip.MustParsePrefix("198.18.0.0/15"),
	netip.MustParsePrefix("240.0.0.0/4"),
	netip.MustParsePrefix("::/96"),
	netip.MustParsePrefix("64:ff9b::/96"),
	netip.MustParsePrefix("64:ff9b:1::/48"),
	netip.MustParsePrefix("2002::/16"),
}

func isBlockedIP(ip net.IP) bool {
	if ip == nil {
		return true
	}
	address, ok := netip.AddrFromSlice(ip)
	if !ok {
		return true
	}
	address = address.Unmap()
	for _, prefix := range reservedPrefixes {
		if prefix.Contains(address) {
			return true
		}
	}
	if ip.IsLoopback() || ip.IsPrivate() || ip.IsLinkLocalUnicast() ||
		ip.IsLinkLocalMulticast() || ip.IsInterfaceLocalMulticast() ||
		ip.IsMulticast() || ip.IsUnspecified() {
		return true
	}
	if ip.Equal(metadataV4) {
		return true
	}
	return false
}

type dialFunc func(ctx context.Context, network, addr string) (net.Conn, error)

// dialContext wraps a base dialer, resolving the host and validating every
// candidate IP before connecting, then dialing a validated IP directly so a
// DNS answer cannot rebind to a blocked address between check and connect.
func (g *egressGuard) dialContext(base dialFunc) dialFunc {
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		if g.allowPrivate {
			return base(ctx, network, addr)
		}
		host, port, err := net.SplitHostPort(addr)
		if err != nil {
			return nil, err
		}
		// IP literal: validate and dial as-is.
		if ip := net.ParseIP(host); ip != nil {
			if err := g.checkIP(ip); err != nil {
				return nil, err
			}
			return base(ctx, network, addr)
		}
		ips, err := g.lookupIPAddr(ctx, host)
		if err != nil {
			return nil, err
		}
		var lastErr error
		for _, ipa := range ips {
			if err := g.checkIP(ipa.IP); err != nil {
				lastErr = err
				continue
			}
			// Dial the exact IP we validated (not the hostname) to defeat DNS
			// rebinding.
			conn, err := g.dialAddress(ctx, base, network, net.JoinHostPort(ipa.IP.String(), port))
			if err != nil {
				lastErr = err
				continue
			}
			return conn, nil
		}
		if lastErr == nil {
			lastErr = errors.NewValidationError("url",
				fmt.Sprintf("host %q did not resolve to any address", host))
		}
		return nil, lastErr
	}
}

// dialAddress dials one resolved address under the per-address connect
// timeout. When that timeout (not the caller's ctx) ends the dial, the error
// is a dial timeout naming the address, so it reads as a connect timeout and
// never as the caller's own deadline.
func (g *egressGuard) dialAddress(ctx context.Context, base dialFunc, network, addr string) (net.Conn, error) {
	if g.perAddressConnectTimeout <= 0 {
		return base(ctx, network, addr)
	}
	addressCtx, cancel := context.WithTimeout(ctx, g.perAddressConnectTimeout)
	defer cancel()
	conn, err := base(addressCtx, network, addr)
	if err != nil && ctx.Err() == nil && addressCtx.Err() != nil {
		return nil, &net.OpError{Op: "dial", Net: network, Addr: tcpAddrOrNil(addr), Err: addressConnectTimeoutError{base: err}}
	}
	return conn, err
}

// addressConnectTimeoutError is a dial cut off by the per-address connect
// bound. It reports Timeout() and unwraps to os.ErrDeadlineExceeded and the
// base dial's own error.
type addressConnectTimeoutError struct{ base error }

func (e addressConnectTimeoutError) Error() string {
	return "per-address connect timeout: " + e.base.Error()
}

func (addressConnectTimeoutError) Timeout() bool { return true }

func (addressConnectTimeoutError) Temporary() bool { return true }

func (e addressConnectTimeoutError) Unwrap() []error {
	return []error{os.ErrDeadlineExceeded, e.base}
}

// tcpAddrOrNil parses an ip:port for an OpError's Addr; nil when it does not
// parse.
func tcpAddrOrNil(addr string) net.Addr {
	tcpAddr, err := net.ResolveTCPAddr("tcp", addr)
	if err != nil {
		return nil
	}
	return tcpAddr
}

// defaultMaxRedirects is where net/http's default redirect policy stops:
// after 10 requests.
const defaultMaxRedirects = 10

// PacedRedirectClient returns a copy of client whose redirect hops each wait
// on limiter for the hop's URL before the hop is sent. client's own redirect
// policy (net/http's 10-request default when it has none) runs first, and a
// refused wait stops the redirect with that error. net/http hands the policy
// the caller's context, which does not carry Client.Timeout, so a hop wait is
// also bounded by client.Timeout when it is set.
func PacedRedirectClient(client *http.Client, limiter interface {
	WaitForHost(context.Context, string) error
}) *http.Client {
	paced := *client
	policy := client.CheckRedirect
	paced.CheckRedirect = func(request *http.Request, via []*http.Request) error {
		if policy != nil {
			if err := policy(request, via); err != nil {
				return err
			}
		} else if len(via) >= defaultMaxRedirects {
			return fmt.Errorf("stopped after %d redirects", defaultMaxRedirects)
		}
		ctx := request.Context()
		if client.Timeout > 0 {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, client.Timeout)
			defer cancel()
		}
		if err := limiter.WaitForHost(ctx, request.URL.String()); err != nil {
			return fmt.Errorf("wait on the host limiter: %w", err)
		}
		return nil
	}
	return &paced
}
