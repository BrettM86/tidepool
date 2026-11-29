package sync

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	gosync "sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ratelimit"
)

// Per-client-IP subscribeRepos cap: one IP may hold at most
// MaxSubscribersPerIP live connections, independent of the global cap.

// trustLoopback makes the harness honor X-Real-IP from the httptest peer
// (always 127.0.0.1), so real sockets can dial "from" distinct client IPs.
func trustLoopback(o *Options) {
	o.ClientIPs = ratelimit.NewClientIPResolver([]netip.Prefix{netip.MustParsePrefix("127.0.0.0/8")})
}

// dialAs dials subscribeRepos with X-Real-IP set to realIP (no header when
// realIP is empty). An accepted connection is closed at test cleanup; the
// caller owns resp.Body.
func dialAs(t *testing.T, h *harness, realIP string) (*websocket.Conn, *http.Response, error) {
	t.Helper()
	var header http.Header
	if realIP != "" {
		header = http.Header{"X-Real-IP": {realIP}}
	}
	conn, resp, err := websocket.DefaultDialer.Dial(h.wsURL(""), header)
	if conn != nil {
		t.Cleanup(func() { _ = conn.Close() })
	}
	return conn, resp, err
}

// openAs dials as realIP and requires the upgrade to succeed.
func openAs(t *testing.T, h *harness, realIP string) *websocket.Conn {
	t.Helper()
	conn, resp, err := dialAs(t, h, realIP)
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	require.NoError(t, err, "dial as %q must be admitted", realIP)
	return conn
}

// assertSubscriberLimitRefused requires a dial result to be a refused
// upgrade: HTTP 429 with XRPC error SubscriberLimitExceeded. Closes the body.
func assertSubscriberLimitRefused(t *testing.T, resp *http.Response, err error) {
	t.Helper()
	require.Error(t, err, "the dial must be refused before upgrading")
	require.NotNil(t, resp)
	defer func() { _ = resp.Body.Close() }()
	require.Equal(t, http.StatusTooManyRequests, resp.StatusCode)
	var body struct {
		Error string `json:"error"`
	}
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&body))
	require.Equal(t, "SubscriberLimitExceeded", body.Error)
}

// lockedBuffer is a goroutine-safe log sink: slog handler writes happen on
// server goroutines.
type lockedBuffer struct {
	mu  gosync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// countLines counts captured log lines containing every one of parts.
func (b *lockedBuffer) countLines(parts ...string) int {
	n := 0
	for _, line := range strings.Split(b.String(), "\n") {
		matched := line != ""
		for _, p := range parts {
			if !strings.Contains(line, p) {
				matched = false
				break
			}
		}
		if matched {
			n++
		}
	}
	return n
}

// captureLogs routes the server's logger into a returned lockedBuffer.
func captureLogs(logs *lockedBuffer) func(*Options) {
	return func(o *Options) { o.Logger = slog.New(slog.NewTextHandler(logs, nil)) }
}

// TestSubscribeRepos_PerIPCap is the acceptance test: one client IP is
// refused past its own cap while the global cap still has room, the refusal
// is counted, and a different IP is still admitted.
func TestSubscribeRepos_PerIPCap(t *testing.T) {
	h := newHarnessWithPoll(t, 500*time.Millisecond, trustLoopback, func(o *Options) {
		o.MaxSubscribers = 10
		o.MaxSubscribersPerIP = 2
	})

	openAs(t, h, "203.0.113.5")
	openAs(t, h, "203.0.113.5")
	waitForSubscribers(t, h, 2)

	before := SyncRateLimited.Value()
	_, resp, err := dialAs(t, h, "203.0.113.5")
	assertSubscriberLimitRefused(t, resp, err)
	assert.Equal(t, int64(1), SyncRateLimited.Value()-before, "the per-IP refusal is counted")

	openAs(t, h, "203.0.113.6")
}

// TestSubscribeRepos_PerIPCapDefault: a non-positive MaxSubscribersPerIP
// takes the default of 4.
func TestSubscribeRepos_PerIPCapDefault(t *testing.T) {
	for _, perIP := range []int{0, -1} {
		t.Run(fmt.Sprintf("MaxSubscribersPerIP=%d", perIP), func(t *testing.T) {
			h := newHarnessWithPoll(t, 500*time.Millisecond, func(o *Options) {
				o.MaxSubscribersPerIP = perIP
			})

			for i := 0; i < 4; i++ {
				openAs(t, h, "")
			}
			waitForSubscribers(t, h, 4)

			_, resp, err := dialAs(t, h, "")
			assertSubscriberLimitRefused(t, resp, err)
		})
	}
}

// TestSubscribeRepos_PerIPRefusalLogsUnsampled: every per-IP refusal logs
// its own WARN line; the admission limiter's sampler must not swallow them.
func TestSubscribeRepos_PerIPRefusalLogsUnsampled(t *testing.T) {
	logs := &lockedBuffer{}
	h := newHarnessWithPoll(t, 500*time.Millisecond, captureLogs(logs), func(o *Options) {
		o.MaxSubscribersPerIP = 1
	})

	openAs(t, h, "")
	waitForSubscribers(t, h, 1)

	// A primed hour-long sampler: any refusal log routed through it would be
	// suppressed.
	h.server.refusalLog = ratelimit.NewSampler(time.Hour)
	require.True(t, h.server.refusalLog.Allow(time.Now()))

	statuses := make([]int, 0, 3)
	for i := 0; i < 3; i++ {
		conn, resp, _ := dialAs(t, h, "")
		if conn != nil {
			_ = conn.Close()
		}
		if resp != nil {
			statuses = append(statuses, resp.StatusCode)
			_ = resp.Body.Close()
		}
	}

	assert.Equal(t, 3, logs.countLines("level=WARN", "subscribeRepos refused"),
		"each refused dial logs exactly one unsampled WARN line")
	assert.Equal(t, []int{http.StatusTooManyRequests, http.StatusTooManyRequests, http.StatusTooManyRequests}, statuses)
}

// dialWithHeader dials subscribeRepos at url with header. An accepted
// connection is closed at test cleanup (a second Close is harmless); the
// caller owns resp.Body.
func dialWithHeader(t *testing.T, url string, header http.Header) (*websocket.Conn, *http.Response, error) {
	t.Helper()
	conn, resp, err := websocket.DefaultDialer.Dial(url, header)
	if conn != nil {
		t.Cleanup(func() { _ = conn.Close() })
	}
	return conn, resp, err
}

// requireAdmitted requires a dial result to be an accepted upgrade.
func requireAdmitted(t *testing.T, resp *http.Response, err error) {
	t.Helper()
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	require.NoError(t, err, "the dial must be admitted")
}

// requirePerIPCleared waits until the per-IP map holds no entries and ip
// counts zero: every connection of that IP has released its slot.
func requirePerIPCleared(t *testing.T, h *harness, ip string) {
	t.Helper()
	require.Eventually(t, func() bool {
		return h.server.perIP.len() == 0 && h.server.perIP.count(ip) == 0
	}, 10*time.Second, 10*time.Millisecond, "per-IP slot for %s must be released", ip)
}

// TestSubscribeRepos_PerIPKeying: the per-IP bucket is the resolved client
// IP — a trusted single X-Real-IP, otherwise the TCP peer. X-Forwarded-For
// never selects a bucket, and an untrusted peer cannot pick one by header.
func TestSubscribeRepos_PerIPKeying(t *testing.T) {
	realIP := func(ip string) http.Header { return http.Header{"X-Real-IP": {ip}} }
	forwarded := func(ip string) http.Header { return http.Header{"X-Forwarded-For": {ip}} }

	tests := []struct {
		name    string
		trusted bool
		perIP   int
		dials   []http.Header
		// admitted[i] is whether dial i must upgrade; false means refused
		// with 429 SubscriberLimitExceeded.
		admitted []bool
	}{
		{
			name:     "trusted X-Real-IP values are separate buckets",
			trusted:  true,
			perIP:    1,
			dials:    []http.Header{realIP("203.0.113.5"), realIP("203.0.113.6"), realIP("203.0.113.5")},
			admitted: []bool{true, true, false},
		},
		{
			name:     "X-Forwarded-For is ignored, all dials share the peer bucket",
			trusted:  true,
			perIP:    2,
			dials:    []http.Header{forwarded("198.51.100.1"), forwarded("198.51.100.2"), forwarded("198.51.100.3")},
			admitted: []bool{true, true, false},
		},
		{
			name:     "untrusted peer's X-Real-IP is ignored",
			trusted:  false,
			perIP:    1,
			dials:    []http.Header{realIP("203.0.113.5"), realIP("203.0.113.6")},
			admitted: []bool{true, false},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			mutators := []func(*Options){func(o *Options) {
				o.MaxSubscribers = 10
				o.MaxSubscribersPerIP = tc.perIP
			}}
			if tc.trusted {
				mutators = append(mutators, trustLoopback)
			}
			h := newHarnessWithPoll(t, 500*time.Millisecond, mutators...)

			for i, header := range tc.dials {
				_, resp, err := dialWithHeader(t, h.wsURL(""), header)
				if tc.admitted[i] {
					requireAdmitted(t, resp, err)
				} else {
					assertSubscriberLimitRefused(t, resp, err)
				}
			}
		})
	}
}

// TestSubscribeRepos_PerIPReleasedOnEnd: however a connection ends, its
// per-IP slot is released, the IP's map entry is dropped, and a replacement
// dial from that IP is admitted.
func TestSubscribeRepos_PerIPReleasedOnEnd(t *testing.T) {
	t.Run("client close", func(t *testing.T) {
		h := newHarnessWithPoll(t, 500*time.Millisecond, trustLoopback, func(o *Options) {
			o.MaxSubscribersPerIP = 1
		})

		conn := openAs(t, h, "203.0.113.5")
		_, resp, err := dialAs(t, h, "203.0.113.5")
		assertSubscriberLimitRefused(t, resp, err)

		require.NoError(t, conn.Close())
		requirePerIPCleared(t, h, "203.0.113.5")
		openAs(t, h, "203.0.113.5")
	})

	t.Run("slow-consumer eviction", func(t *testing.T) {
		h := newHarnessWithPoll(t, 500*time.Millisecond, func(o *Options) {
			o.MaxSubscribersPerIP = 1
			// The silent client never answers pings; a long interval keeps the
			// read deadline from closing it before the write deadline does.
			o.PingInterval = time.Hour
		})
		h.server.writeTimeout = 500 * time.Millisecond
		// Shrink the server-side send buffer of the first (slow) socket only.
		var shrunk atomic.Bool
		h.server.onUpgrade = func(conn *websocket.Conn) {
			if !shrunk.CompareAndSwap(false, true) {
				return
			}
			if tcp, ok := conn.UnderlyingConn().(*net.TCPConn); ok {
				_ = tcp.SetWriteBuffer(1 << 10)
			}
		}

		// Slow client: tiny receive buffer, never read.
		dialer := websocket.Dialer{
			NetDialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
				conn, err := (&net.Dialer{}).DialContext(ctx, network, addr)
				if err != nil {
					return nil, err
				}
				if tcp, ok := conn.(*net.TCPConn); ok {
					_ = tcp.SetReadBuffer(1 << 10)
				}
				return conn, nil
			},
		}
		slow, resp, err := dialer.Dial(h.wsURL(""), nil)
		requireAdmitted(t, resp, err)
		t.Cleanup(func() { _ = slow.Close() })
		waitForSubscribers(t, h, 1)

		_, resp, err = dialAs(t, h, "")
		assertSubscriberLimitRefused(t, resp, err)

		payload := strings.Repeat("x", 1<<16)
		for i := 0; i < 20; i++ {
			putRecord(t, h, fmt.Sprintf("e%02d", i), payload)
		}
		require.Eventually(t, func() bool { return h.broadcaster.subscriberCount() == 0 },
			10*time.Second, 50*time.Millisecond, "slow consumer must be evicted")

		requirePerIPCleared(t, h, "127.0.0.1")
		openAs(t, h, "")
	})

	t.Run("request context cancelled", func(t *testing.T) {
		h := newHarnessWithPoll(t, 500*time.Millisecond, func(o *Options) {
			o.MaxSubscribersPerIP = 1
		})

		// A second front door over the same Server whose middleware hands
		// each request a context the test cancels at will.
		cancels := make(chan context.CancelFunc, 8)
		router := chi.NewRouter()
		h.server.Routes(router)
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			ctx, cancel := context.WithCancel(r.Context())
			defer cancel()
			cancels <- cancel
			router.ServeHTTP(w, r.WithContext(ctx))
		}))
		t.Cleanup(ts.Close)
		url := "ws" + strings.TrimPrefix(ts.URL, "http") + "/xrpc/com.atproto.sync.subscribeRepos"

		_, resp, err := dialWithHeader(t, url, nil)
		requireAdmitted(t, resp, err)
		cancelFirst := <-cancels
		waitForSubscribers(t, h, 1)

		_, resp, err = dialWithHeader(t, url, nil)
		assertSubscriberLimitRefused(t, resp, err)
		<-cancels

		// The client keeps its socket open; only the request context ends.
		cancelFirst()
		requirePerIPCleared(t, h, "127.0.0.1")
		require.Eventually(t, func() bool { return h.server.subscribers.Load() == 0 },
			10*time.Second, 10*time.Millisecond, "global slot must be released")

		_, resp, err = dialWithHeader(t, url, nil)
		requireAdmitted(t, resp, err)
		<-cancels
	})
}

// TestSubscribeRepos_RefusalLeavesCountersUnchanged: a refused dial, whether
// by the per-IP cap or the global cap, rolls back every reservation it made.
func TestSubscribeRepos_RefusalLeavesCountersUnchanged(t *testing.T) {
	t.Run("per-IP refusal", func(t *testing.T) {
		h := newHarnessWithPoll(t, 500*time.Millisecond, trustLoopback, func(o *Options) {
			o.MaxSubscribers = 10
			o.MaxSubscribersPerIP = 1
		})
		openAs(t, h, "203.0.113.5")
		waitForSubscribers(t, h, 1)

		_, resp, err := dialAs(t, h, "203.0.113.5")
		assertSubscriberLimitRefused(t, resp, err)

		assert.Equal(t, int64(1), h.server.subscribers.Load())
		assert.Equal(t, 1, h.server.perIP.count("203.0.113.5"))
	})

	t.Run("global refusal from another IP", func(t *testing.T) {
		h := newHarnessWithPoll(t, 500*time.Millisecond, trustLoopback, func(o *Options) {
			o.MaxSubscribers = 1
			o.MaxSubscribersPerIP = 4
		})
		openAs(t, h, "203.0.113.5")
		waitForSubscribers(t, h, 1)

		_, resp, err := dialAs(t, h, "203.0.113.6")
		assertSubscriberLimitRefused(t, resp, err)

		assert.Equal(t, int64(1), h.server.subscribers.Load())
		assert.Equal(t, 1, h.server.perIP.count("203.0.113.5"))
		assert.Equal(t, 0, h.server.perIP.count("203.0.113.6"))
		assert.Equal(t, 1, h.server.perIP.len(), "the refused IP leaves no map entry")
	})
}

// TestSubscribeRepos_ConcurrentDialsRespectCaps: simultaneous dials from one
// IP admit exactly the binding cap's worth, refuse the rest with 429, and
// leave both counters at exactly the admitted count.
func TestSubscribeRepos_ConcurrentDialsRespectCaps(t *testing.T) {
	tests := []struct {
		name     string
		global   int
		perIP    int
		dials    int
		admitted int
	}{
		{name: "global cap binds", global: 3, perIP: 4, dials: 4, admitted: 3},
		{name: "per-IP cap binds", global: 10, perIP: 2, dials: 10, admitted: 2},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarnessWithPoll(t, 500*time.Millisecond, func(o *Options) {
				o.MaxSubscribers = tc.global
				o.MaxSubscribersPerIP = tc.perIP
			})

			type result struct {
				conn *websocket.Conn
				resp *http.Response
				err  error
			}
			results := make([]result, tc.dials)
			start := make(chan struct{})
			var wg gosync.WaitGroup
			for i := range results {
				wg.Add(1)
				go func(i int) {
					defer wg.Done()
					<-start
					conn, resp, err := websocket.DefaultDialer.Dial(h.wsURL(""), nil)
					results[i] = result{conn: conn, resp: resp, err: err}
				}(i)
			}
			close(start)
			wg.Wait()
			// Accepted sockets stay open until every dial has finished.
			for _, r := range results {
				if r.conn != nil {
					t.Cleanup(func() { _ = r.conn.Close() })
				}
			}

			admitted := 0
			for _, r := range results {
				if r.conn != nil {
					admitted++
					if r.resp != nil && r.resp.Body != nil {
						_ = r.resp.Body.Close()
					}
					continue
				}
				assertSubscriberLimitRefused(t, r.resp, r.err)
			}
			require.Equal(t, tc.admitted, admitted)

			require.Eventually(t, func() bool {
				return h.server.subscribers.Load() == int64(tc.admitted) &&
					h.server.perIP.count("127.0.0.1") == tc.admitted
			}, 5*time.Second, 10*time.Millisecond,
				"global and per-IP counters must both equal the %d admitted connections", tc.admitted)
		})
	}
}

// TestSubscribeRepos_UpgradeFailureReleasesSlots: a plain GET that fails the
// WebSocket upgrade holds no global or per-IP slot afterwards.
func TestSubscribeRepos_UpgradeFailureReleasesSlots(t *testing.T) {
	h := newHarnessWithPoll(t, 500*time.Millisecond, func(o *Options) {
		o.MaxSubscribersPerIP = 1
	})

	resp, err := http.Get(h.http.URL + "/xrpc/com.atproto.sync.subscribeRepos")
	require.NoError(t, err)
	_ = resp.Body.Close()
	assert.Equal(t, http.StatusBadRequest, resp.StatusCode, "a non-WebSocket GET is not upgraded")

	require.Eventually(t, func() bool {
		return h.server.subscribers.Load() == 0 && h.server.perIP.len() == 0
	}, 5*time.Second, 10*time.Millisecond, "the failed upgrade must release its slots")
}
