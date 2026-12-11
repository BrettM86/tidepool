package ap

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/errors"
)

func TestIsBlockedIP(t *testing.T) {
	blocked := []string{
		"127.0.0.1", "::1", // loopback
		"10.0.0.5", "192.168.1.1", "172.16.0.1", // RFC1918 private
		"169.254.169.254",         // cloud metadata (link-local)
		"169.254.0.1",             // link-local
		"fe80::1",                 // link-local v6
		"fc00::1", "fd12:3456::1", // unique-local v6
		"224.0.0.1", "ff02::1", // multicast
		"0.0.0.0", "::", // unspecified
		// IPv4-mapped IPv6 forms of blocked IPv4 addresses
		"::ffff:127.0.0.1", "::ffff:10.0.0.1", "::ffff:169.254.169.254",
	}
	for _, s := range blocked {
		ip := net.ParseIP(s)
		require.NotNil(t, ip, s)
		assert.True(t, isBlockedIP(ip), "%s must be blocked", s)
	}

	allowed := []string{"8.8.8.8", "1.1.1.1", "93.184.216.34", "2606:2800:220:1::1"}
	for _, s := range allowed {
		ip := net.ParseIP(s)
		require.NotNil(t, ip, s)
		assert.False(t, isBlockedIP(ip), "%s must be allowed", s)
	}
}

// TestIsBlockedIP_ReservedRanges covers special-purpose ranges the stdlib
// net.IP predicates do not flag: CGNAT/Tailscale, benchmarking, the reserved
// 240.0.0.0/4 block (including limited broadcast), "this network" 0.0.0.0/8,
// IETF protocol assignments, and the IPv6 transition prefixes (NAT64 and
// 6to4) that can translate to an internal IPv4 address. Addresses just
// outside each range must stay dialable.
func TestIsBlockedIP_ReservedRanges(t *testing.T) {
	cases := []struct {
		addr    string
		blocked bool
	}{
		// 100.64.0.0/10 shared address space (CGNAT, Tailscale)
		{"100.64.0.1", true},
		{"100.127.255.254", true},
		{"100.63.255.255", false},
		{"100.128.0.1", false},
		// 198.18.0.0/15 benchmarking
		{"198.18.0.1", true},
		{"198.19.255.255", true},
		{"198.17.255.255", false},
		{"198.20.0.1", false},
		// 240.0.0.0/4 reserved, including limited broadcast
		{"240.0.0.1", true},
		{"255.255.255.255", true},
		{"223.255.255.254", false},
		// 0.0.0.0/8 "this network"
		{"0.1.2.3", true},
		{"1.0.0.1", false},
		// 192.0.0.0/24 IETF protocol assignments
		{"192.0.0.8", true},
		{"192.0.1.1", false},
		// 64:ff9b::/96 NAT64; the whole prefix is blocked, even when it
		// embeds a public IPv4 address
		{"64:ff9b::a00:1", true},
		{"64:ff9b::101:101", true},
		// 64:ff9b:1::/48 local-use NAT64
		{"64:ff9b:1::a00:1", true},
		// 2002::/16 6to4
		{"2002:a00:1::", true},
		// IPv4-mapped IPv6 forms of reserved IPv4 addresses
		{"::ffff:100.64.0.1", true},
		{"::ffff:198.18.0.1", true},
		// public addresses
		{"1.1.1.1", false},
		{"2606:4700::1111", false},
	}
	for _, tc := range cases {
		t.Run(tc.addr, func(t *testing.T) {
			ip := net.ParseIP(tc.addr)
			require.NotNil(t, ip, tc.addr)
			if tc.blocked {
				assert.True(t, isBlockedIP(ip), "%s must be blocked", tc.addr)
			} else {
				assert.False(t, isBlockedIP(ip), "%s must be allowed", tc.addr)
			}
		})
	}
}

// TestDialGuard_BlocksResolvedSharedAddressSpace: a hostname resolving to a
// CGNAT/Tailscale address (100.64.0.0/10) is refused at dial time with the
// guard's validation error, and the base dialer is never called.
func TestDialGuard_BlocksResolvedSharedAddressSpace(t *testing.T) {
	g := newEgressGuard(false)
	g.lookupIPAddr = func(_ context.Context, _ string) ([]net.IPAddr, error) {
		return []net.IPAddr{{IP: net.IPv4(100, 64, 0, 1)}}, nil
	}
	dialed := false
	base := func(_ context.Context, _, _ string) (net.Conn, error) {
		dialed = true
		return stubConn{}, nil
	}
	_, err := g.dialContext(base)(context.Background(), "tcp", "tailnet.attacker.test:443")
	require.Error(t, err, "a hostname resolving to 100.64.0.1 must be refused at dial time")
	assert.False(t, dialed, "the guard must not dial a blocked resolved address")
	assert.True(t, errors.IsValidation(err), "refusal must be the guard's validation error, got %v", err)
	assert.Contains(t, err.Error(), "not an allowed egress target")
}

func TestCheckURL_SchemeAndUserinfo(t *testing.T) {
	g := newEgressGuard(false)
	cases := []string{
		"ftp://example.com/x",                // non-http scheme
		"file:///etc/passwd",                 // non-http scheme
		"https://user:pass@example.com",      // userinfo
		"https://127.0.0.1/x",                // blocked IP literal
		"https://169.254.169.254/x",          // metadata literal
		"https://[::ffff:127.0.0.1]/x",       // IPv4-mapped loopback literal
		"https://[::ffff:10.0.0.1]/x",        // IPv4-mapped private literal
		"https://[::ffff:169.254.169.254]/x", // IPv4-mapped metadata literal
	}
	for _, raw := range cases {
		u, err := url.Parse(raw)
		require.NoError(t, err, raw)
		assert.Error(t, g.checkURL(u), "%s must be refused", raw)
	}

	// A public hostname passes the URL-level check (its resolved IP is checked
	// later at dial time).
	u, _ := url.Parse("https://lemmy.world/c/technology")
	assert.NoError(t, g.checkURL(u))

	// With the guard relaxed (dev/test), private literals are allowed.
	off := newEgressGuard(true)
	u, _ = url.Parse("https://127.0.0.1:8443/x")
	assert.NoError(t, off.checkURL(u))
}

// TestFetch_BlocksLoopbackWhenGuardOn: with the guard on (production default),
// a fetch to a 127.0.0.1 httptest server is refused before any request. This
// is the initial-request egress check.
func TestFetch_BlocksLoopbackWhenGuardOn(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"type":"Note","id":"https://x.example/1"}`))
	}))
	defer server.Close()

	// Guard ON: do NOT set AllowPrivateAddresses.
	client := NewClient(ClientOptions{UserAgent: "tidepool-test/0", Signer: NewSigner(testKeyID, testRSAKey(t))})
	_, err := client.FetchObject(context.Background(), server.URL+"/1")
	require.Error(t, err)
	assert.True(t, errors.IsValidation(err), "loopback fetch must be an egress validation error, got %v", err)
	assert.Contains(t, err.Error(), "egress")
}

// TestFetch_AllowsLoopbackWhenGuardOff: the test/dev override lets the same
// fetch through.
func TestFetch_AllowsLoopbackWhenGuardOff(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"type":"Note","id":"https://x.example/1"}`))
	}))
	defer server.Close()

	client := NewClient(ClientOptions{
		UserAgent:             "tidepool-test/0",
		Signer:                NewSigner(testKeyID, testRSAKey(t)),
		AllowPrivateAddresses: true,
	})
	obj, err := client.FetchObject(context.Background(), server.URL+"/1")
	require.NoError(t, err)
	assert.Equal(t, "https://x.example/1", obj.ID)
}

// TestDialGuard_BlocksResolvedMetadata proves the DNS-rebinding / redirect
// defense: a hostname (which passes the URL-level check because it is not an
// IP literal) that RESOLVES to the cloud-metadata address is refused at dial
// time, when the actually-connected IP is validated. Every request — the
// initial one AND each redirect hop — dials through exactly this path.
func TestDialGuard_BlocksResolvedMetadata(t *testing.T) {
	g := newEgressGuard(false)
	g.lookupIPAddr = func(_ context.Context, _ string) ([]net.IPAddr, error) {
		return []net.IPAddr{{IP: net.IPv4(169, 254, 169, 254)}}, nil
	}
	dialed := false
	base := func(_ context.Context, _, _ string) (net.Conn, error) {
		dialed = true
		return stubConn{}, nil
	}
	_, err := g.dialContext(base)(context.Background(), "tcp", "metadata.attacker.test:80")
	require.Error(t, err, "a hostname resolving to metadata must be refused at dial time")
	assert.False(t, dialed, "the guard must not dial a blocked resolved address")
}

// TestDialGuard_BlocksResolvedPrivate covers a rebind to an RFC1918 address.
func TestDialGuard_BlocksResolvedPrivate(t *testing.T) {
	g := newEgressGuard(false)
	g.lookupIPAddr = func(_ context.Context, _ string) ([]net.IPAddr, error) {
		return []net.IPAddr{{IP: net.IPv4(10, 0, 0, 5)}}, nil
	}
	base := func(_ context.Context, _, _ string) (net.Conn, error) { return stubConn{}, nil }
	_, err := g.dialContext(base)(context.Background(), "tcp", "internal.attacker.test:80")
	require.Error(t, err)
}

// TestDialGuard_DialsValidatedIP: a hostname resolving to a public IP is
// dialed by its resolved IP literal (not the hostname), defeating a rebind
// between the DNS answer and the connect.
func TestDialGuard_DialsValidatedIP(t *testing.T) {
	g := newEgressGuard(false)
	g.lookupIPAddr = func(_ context.Context, _ string) ([]net.IPAddr, error) {
		return []net.IPAddr{{IP: net.IPv4(93, 184, 216, 34)}}, nil
	}
	var dialedAddr string
	base := func(_ context.Context, _, addr string) (net.Conn, error) {
		dialedAddr = addr
		return stubConn{}, nil
	}
	_, err := g.dialContext(base)(context.Background(), "tcp", "example.test:443")
	require.NoError(t, err)
	assert.Equal(t, "93.184.216.34:443", dialedAddr,
		"the guard must dial the validated IP literal, not the hostname")
}

// TestDialGuard_PerAddressConnectTimeout: a resolved address that never
// completes its connect is abandoned after the guard's per-address connect
// timeout, so the next resolved address is dialed within the request's
// overall deadline instead of the first dial consuming all of it.
func TestDialGuard_PerAddressConnectTimeout(t *testing.T) {
	g := newEgressGuard(false)
	g.perAddressConnectTimeout = 50 * time.Millisecond
	g.lookupIPAddr = func(_ context.Context, _ string) ([]net.IPAddr, error) {
		return []net.IPAddr{{IP: net.IPv4(203, 0, 113, 1)}, {IP: net.IPv4(203, 0, 113, 2)}}, nil
	}
	var dialed []string
	base := func(ctx context.Context, _, addr string) (net.Conn, error) {
		dialed = append(dialed, addr)
		if addr == "203.0.113.1:443" {
			<-ctx.Done()
			return nil, ctx.Err()
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return stubConn{}, nil
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	start := time.Now()
	conn, err := g.dialContext(base)(ctx, "tcp", "x.example:443")
	elapsed := time.Since(start)

	require.NoError(t, err, "the second resolved address must be dialed before the overall deadline")
	assert.Equal(t, stubConn{}, conn)
	assert.Equal(t, []string{"203.0.113.1:443", "203.0.113.2:443"}, dialed)
	assert.Less(t, elapsed, time.Second, "the stuck first address is abandoned after the per-address timeout")
}

// TestNewEgressGuard_PerAddressConnectTimeout pins the production guard's
// per-address connect bound.
func TestNewEgressGuard_PerAddressConnectTimeout(t *testing.T) {
	assert.Equal(t, 5*time.Second, newEgressGuard(false).perAddressConnectTimeout)
}

// TestDialGuard_BlocksResolvedIPv4MappedAddresses: a hostname resolving to
// the IPv4-mapped IPv6 form of a blocked IPv4 address is refused at dial time
// like the IPv4 form.
func TestDialGuard_BlocksResolvedIPv4MappedAddresses(t *testing.T) {
	for _, mapped := range []string{"::ffff:127.0.0.1", "::ffff:10.0.0.1", "::ffff:169.254.169.254"} {
		t.Run(mapped, func(t *testing.T) {
			g := newEgressGuard(false)
			g.lookupIPAddr = func(_ context.Context, _ string) ([]net.IPAddr, error) {
				return []net.IPAddr{{IP: net.ParseIP(mapped)}}, nil
			}
			dialed := false
			base := func(_ context.Context, _, _ string) (net.Conn, error) {
				dialed = true
				return stubConn{}, nil
			}
			_, err := g.dialContext(base)(context.Background(), "tcp", "mapped.attacker.test:443")
			require.Error(t, err, "%s must be refused at dial time", mapped)
			assert.False(t, dialed, "the guard must not dial %s", mapped)
		})
	}
}

// TestDialGuard_IPLiteralAddr validates a blocked IP-literal address passed
// straight to the dialer (no resolution step).
func TestDialGuard_IPLiteralAddr(t *testing.T) {
	g := newEgressGuard(false)
	base := func(_ context.Context, _, _ string) (net.Conn, error) { return stubConn{}, nil }
	_, err := g.dialContext(base)(context.Background(), "tcp", "169.254.169.254:80")
	require.Error(t, err, "a blocked IP literal must be refused at dial time")
}

// TestIsBlockedIP_IPv4CompatibleIPv6: the deprecated IPv4-compatible IPv6
// range ::/96 (RFC 4291 section 2.5.5.1) is non-public and blocked as a
// whole, like 64:ff9b::/96, whatever IPv4 address it embeds. Neighbouring
// public IPv6 addresses stay dialable, and IPv4-mapped (::ffff:0:0/96)
// handling is unaffected.
func TestIsBlockedIP_IPv4CompatibleIPv6(t *testing.T) {
	cases := []struct {
		addr    string
		blocked bool
	}{
		// ::/96 IPv4-compatible IPv6
		{"::7f00:1", true},    // embeds 127.0.0.1
		{"::a9fe:a9fe", true}, // embeds 169.254.169.254
		{"::a00:1", true},     // embeds 10.0.0.1
		{"::808:808", true},   // embeds public 8.8.8.8; whole prefix blocked
		{"::", true},          // unspecified
		{"::1", true},         // loopback
		// IPv4-mapped IPv6 handling unchanged
		{"::ffff:127.0.0.1", true},
		{"::ffff:8.8.8.8", false},
		// public neighbours
		{"1::7f00:1", false},
		{"2001:4860:4860::8888", false},
		{"2606:4700::1111", false},
		{"2003::1", false}, // just outside 2002::/16 6to4
	}
	for _, tc := range cases {
		t.Run(tc.addr, func(t *testing.T) {
			ip := net.ParseIP(tc.addr)
			require.NotNil(t, ip, tc.addr)
			if tc.blocked {
				assert.True(t, isBlockedIP(ip), "%s must be blocked", tc.addr)
			} else {
				assert.False(t, isBlockedIP(ip), "%s must be allowed", tc.addr)
			}
		})
	}
}

// TestDialGuard_IPv4CompatibleIPv6Literal: an IPv4-compatible IPv6 literal
// embedding loopback is refused at dial time without calling the base
// dialer; with allowPrivate the guard passes it through unchanged.
func TestDialGuard_IPv4CompatibleIPv6Literal(t *testing.T) {
	t.Run("guard on refuses", func(t *testing.T) {
		g := newEgressGuard(false)
		g.lookupIPAddr = func(_ context.Context, host string) ([]net.IPAddr, error) {
			t.Fatalf("an IP literal must not be resolved, got lookup for %q", host)
			return nil, nil
		}
		dialed := false
		base := func(_ context.Context, _, _ string) (net.Conn, error) {
			dialed = true
			return stubConn{}, nil
		}
		_, err := g.dialContext(base)(context.Background(), "tcp", "[::7f00:1]:443")
		require.Error(t, err, "[::7f00:1]:443 must be refused at dial time")
		assert.False(t, dialed, "the guard must not dial ::7f00:1")
		assert.True(t, errors.IsValidation(err), "refusal must be the guard's validation error, got %v", err)
		assert.Contains(t, err.Error(), "not an allowed egress target")
	})
	t.Run("allowPrivate passes through", func(t *testing.T) {
		g := newEgressGuard(true)
		var dialedAddr string
		base := func(_ context.Context, _, addr string) (net.Conn, error) {
			dialedAddr = addr
			return stubConn{}, nil
		}
		conn, err := g.dialContext(base)(context.Background(), "tcp", "[::7f00:1]:443")
		require.NoError(t, err)
		assert.Equal(t, stubConn{}, conn)
		assert.Equal(t, "[::7f00:1]:443", dialedAddr)
	})
}

// TestPrivateOnlyHTTPClient_RefusesPublicDestinations: the dev-only client
// (ALLOW_DEV_REQUEST_CRAWL's crawl path) is the INVERSE of the SSRF guard —
// it must refuse anything public at dial time, so a misconfigured
// RELAY_HOSTS in dev can never contact live infrastructure. 203.0.113.10 is
// TEST-NET-3: the refusal happens before any dial, so nothing is contacted.
func TestPrivateOnlyHTTPClient_RefusesPublicDestinations(t *testing.T) {
	client := NewPrivateOnlyHTTPClient(2 * time.Second)
	resp, err := client.Get("http://203.0.113.10/")
	if resp != nil {
		_ = resp.Body.Close()
	}
	require.Error(t, err, "a public literal-IP destination must be refused at dial time")
	assert.True(t, errors.IsValidation(err), "refusal must be the guard's validation error, got %v", err)
	assert.Contains(t, err.Error(), "public")
}

// TestPrivateOnlyHTTPClient_AllowsLoopback: the same client must still reach
// local servers — that is its whole purpose (local e2e relays).
func TestPrivateOnlyHTTPClient_AllowsLoopback(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()

	client := NewPrivateOnlyHTTPClient(2 * time.Second)
	resp, err := client.Get(server.URL)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	assert.Equal(t, http.StatusNoContent, resp.StatusCode)
}

// TestPrivateOnlyDialGuard_ResolvedPublicIP: a hostname that resolves to a
// public address is refused by the private-only guard at dial time, same
// resolved-IP mechanics as the SSRF guard but inverted.
func TestPrivateOnlyDialGuard_ResolvedPublicIP(t *testing.T) {
	g := &egressGuard{privateOnly: true}
	g.lookupIPAddr = func(_ context.Context, _ string) ([]net.IPAddr, error) {
		return []net.IPAddr{{IP: net.IPv4(93, 184, 216, 34)}}, nil
	}
	dialed := false
	base := func(_ context.Context, _, _ string) (net.Conn, error) {
		dialed = true
		return stubConn{}, nil
	}
	_, err := g.dialContext(base)(context.Background(), "tcp", "relay.example:443")
	require.Error(t, err, "a hostname resolving to a public address must be refused")
	assert.False(t, dialed, "the private-only guard must not dial a public resolved address")

	// The same guard dials a loopback resolution.
	g.lookupIPAddr = func(_ context.Context, _ string) ([]net.IPAddr, error) {
		return []net.IPAddr{{IP: net.IPv4(127, 0, 0, 1)}}, nil
	}
	_, err = g.dialContext(base)(context.Background(), "tcp", "relay.local:443")
	require.NoError(t, err)
	assert.True(t, dialed)
}

// stubConn is a no-op net.Conn so the dial guard tests never touch the network.
type stubConn struct{ net.Conn }

// recordingHostLimiter records every WaitForHost call and answers with wait.
type recordingHostLimiter struct {
	wait func(ctx context.Context) error

	mu    sync.Mutex
	waits []string
}

func (l *recordingHostLimiter) WaitForHost(ctx context.Context, rawURL string) error {
	l.mu.Lock()
	l.waits = append(l.waits, rawURL)
	l.mu.Unlock()
	if l.wait == nil {
		return nil
	}
	return l.wait(ctx)
}

func (l *recordingHostLimiter) seen() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.waits...)
}

// TestPacedRedirectClient_SelfRedirectLoopStopsAtGoDefault: each redirect
// hop waits on the limiter for its target before it is followed (the initial
// request's wait is the caller's), and a loop stops where Go's default
// policy does: 10 requests, so 9 hops.
func TestPacedRedirectClient_SelfRedirectLoopStopsAtGoDefault(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		http.Redirect(w, r, "/loop", http.StatusFound)
	}))
	defer server.Close()

	limiter := &recordingHostLimiter{}
	client := PacedRedirectClient(&http.Client{Timeout: 5 * time.Second}, limiter)

	resp, err := client.Get(server.URL + "/loop")
	if resp != nil {
		_ = resp.Body.Close()
	}
	require.Error(t, err, "a redirect loop must fail")
	assert.Equal(t, int32(10), requests.Load(), "the first request and 9 hops")
	hopWaits := limiter.seen()
	assert.Len(t, hopWaits, 9, "one limiter wait before each hop")
	for _, waited := range hopWaits {
		assert.Equal(t, server.URL+"/loop", waited)
	}
}

// TestPacedRedirectClient_HopWaitBoundedByClientTimeout: net/http hands
// CheckRedirect the caller's context, which does not carry Client.Timeout. A
// hop wait on a limiter that never grants a token still ends at the client's
// timeout.
func TestPacedRedirectClient_HopWaitBoundedByClientTimeout(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/start" {
			http.Redirect(w, r, "/end", http.StatusFound)
			return
		}
		_, _ = w.Write([]byte("ok"))
	}))
	defer server.Close()

	limiter := &recordingHostLimiter{wait: func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	}}
	client := PacedRedirectClient(&http.Client{Timeout: 50 * time.Millisecond}, limiter)

	done := make(chan error, 1)
	go func() {
		resp, err := client.Get(server.URL + "/start")
		if resp != nil {
			_ = resp.Body.Close()
		}
		done <- err
	}()
	guard, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	select {
	case err := <-done:
		require.Error(t, err, "the hop wait never gets a token")
		assert.ErrorIs(t, err, context.DeadlineExceeded)
		assert.Equal(t, []string{server.URL + "/end"}, limiter.seen())
	case <-guard.Done():
		t.Fatal("the hop wait was not bounded by the client's 50ms timeout")
	}
}

// TestPacedRedirectClient_HonorsExistingRedirectPolicy: a CheckRedirect that
// returns http.ErrUseLastResponse still stops at the redirect, with no hop
// wait.
func TestPacedRedirectClient_HonorsExistingRedirectPolicy(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/elsewhere", http.StatusFound)
	}))
	defer server.Close()

	limiter := &recordingHostLimiter{}
	client := PacedRedirectClient(&http.Client{
		Timeout: 5 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}, limiter)

	resp, err := client.Get(server.URL + "/start")
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	assert.Equal(t, http.StatusFound, resp.StatusCode)
	assert.Equal(t, "/elsewhere", resp.Header.Get("Location"))
	assert.Empty(t, limiter.seen(), "no hop is followed, so no hop wait")
}
