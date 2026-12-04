package dns

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	miekgdns "github.com/miekg/dns"
	"github.com/stretchr/testify/require"
)

func freeDNSAddress(t *testing.T) string {
	t.Helper()
	for attempt := 0; attempt < 10; attempt++ {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		address := listener.Addr().String()
		packet, err := net.ListenPacket("udp", address)
		if err == nil {
			require.NoError(t, packet.Close())
			require.NoError(t, listener.Close())
			return address
		}
		require.NoError(t, listener.Close())
		if !errors.Is(err, syscall.EADDRINUSE) {
			require.NoError(t, err)
		}
	}
	t.Fatal("could not find a loopback port free for both UDP and TCP")
	return ""
}

func TestServe(t *testing.T) {
	t.Run("answers handle TXT over UDP and TCP and releases both sockets on cancellation", func(t *testing.T) {
		resolver := &recordingResolver{handles: map[string]string{"alice.lemmy-world.tdpl.example": "did:plc:abc"}}
		handler, err := NewHandler(handlerOptions(resolver))
		require.NoError(t, err)

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		address, done := serveOnFreeDNSAddress(t, ctx, handler)

		request := new(miekgdns.Msg)
		request.SetQuestion("_atproto.alice.lemmy-world.tdpl.example.", miekgdns.TypeTXT)
		for _, network := range []string{"udp", "tcp"} {
			t.Run(network, func(t *testing.T) {
				response, _, err := (&miekgdns.Client{Net: network, Timeout: time.Second}).Exchange(request, address)
				require.NoError(t, err, "Serve must receive the query over %s", network)
				require.Equal(t, miekgdns.RcodeSuccess, response.Rcode)
				require.True(t, response.Authoritative)
				require.Len(t, response.Answer, 1)
				txt, ok := response.Answer[0].(*miekgdns.TXT)
				require.True(t, ok)
				require.Equal(t, []string{"did=did:plc:abc"}, txt.Txt)
			})
		}

		cancel()
		requireClosedWithoutError(t, done)
		requireBothSocketsAvailable(t, address)
	})

	t.Run("occupied UDP address fails synchronously", func(t *testing.T) {
		packet, err := net.ListenPacket("udp", "127.0.0.1:0")
		require.NoError(t, err)
		defer func() { _ = packet.Close() }()
		handler, err := NewHandler(handlerOptions(&recordingResolver{}))
		require.NoError(t, err)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done, err := Serve(ctx, packet.LocalAddr().String(), handler, slog.New(slog.DiscardHandler))
		require.Error(t, err)
		require.Nil(t, done)
	})

	t.Run("immediate cancellation closes bound socket", func(t *testing.T) {
		handler, err := NewHandler(handlerOptions(&recordingResolver{}))
		require.NoError(t, err)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		address, done := serveOnFreeDNSAddress(t, ctx, handler)
		probe, err := net.ListenPacket("udp", address)
		if err == nil {
			_ = probe.Close()
		}
		require.Error(t, err, "Serve must bind before returning")
		cancel()
		requireClosedWithoutError(t, done)
		require.Eventually(t, func() bool {
			probe, err := net.ListenPacket("udp", address)
			if err != nil {
				return false
			}
			return probe.Close() == nil
		}, 2*time.Second, 10*time.Millisecond)
	})
}

func requireBothSocketsAvailable(t *testing.T, address string) {
	t.Helper()
	require.Eventually(t, func() bool {
		packet, err := net.ListenPacket("udp", address)
		if err != nil {
			return false
		}
		defer func() { _ = packet.Close() }()
		listener, err := net.Listen("tcp", address)
		if err != nil {
			return false
		}
		return listener.Close() == nil
	}, 2*time.Second, 10*time.Millisecond, "cancellation must release both UDP and TCP sockets")
}

func serveOnFreeDNSAddress(t *testing.T, ctx context.Context, handler *Handler) (string, <-chan error) {
	t.Helper()
	var (
		address string
		done    <-chan error
		err     error
	)
	for attempt := 0; attempt < 5; attempt++ {
		address = freeDNSAddress(t)
		done, err = Serve(ctx, address, handler, slog.New(slog.DiscardHandler))
		if !errors.Is(err, syscall.EADDRINUSE) {
			break
		}
	}
	require.NoError(t, err)
	require.NotNil(t, done)
	return address, done
}

func TestServeUDPRateLimitAndTCPBypass(t *testing.T) {
	options := handlerOptions(&recordingResolver{})
	options.UDPResponseRate = 2
	clock := newUDPRateLimitClock()
	options.Now = clock.now
	handler, err := NewHandler(options)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	address, done := serveOnFreeDNSAddress(t, ctx, handler)
	defer func() {
		cancel()
		requireClosedWithoutError(t, done)
	}()

	conn, err := net.Dial("udp", address)
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()
	require.NoError(t, conn.SetDeadline(time.Now().Add(2*time.Second)))
	newRequest := func(id uint16) *miekgdns.Msg {
		request := new(miekgdns.Msg)
		request.SetQuestion("lemmy-world.tdpl.example.", miekgdns.TypeSOA)
		request.Id = id
		return request
	}
	send := func(request *miekgdns.Msg) {
		t.Helper()
		packed, err := request.Pack()
		require.NoError(t, err)
		_, err = conn.Write(packed)
		require.NoError(t, err)
	}
	read := func() *miekgdns.Msg {
		t.Helper()
		buffer := make([]byte, 512)
		count, err := conn.Read(buffer)
		require.NoError(t, err)
		response := new(miekgdns.Msg)
		require.NoError(t, response.Unpack(buffer[:count]))
		return response
	}
	for _, id := range []uint16{101, 102} {
		send(newRequest(id))
		response := read()
		require.Equal(t, id, response.Id)
		require.Equal(t, miekgdns.RcodeSuccess, response.Rcode)
		require.False(t, response.Truncated)
		require.Len(t, response.Answer, 1)
		_, ok := response.Answer[0].(*miekgdns.SOA)
		require.True(t, ok)
	}

	suppressedRequests := map[uint16]*miekgdns.Msg{
		103: newRequest(103),
		104: newRequest(104),
	}
	suppressedRequests[104].SetQuestion("lemmy-world.tdpl.example.", miekgdns.TypeNS)
	suppressedRequests[104].Id = 104
	send(suppressedRequests[103])
	send(suppressedRequests[104])
	response := read()
	require.Contains(t, suppressedRequests, response.Id, "the first suppressed query is dropped; the second slips")
	require.True(t, response.Response, "a slip reply without the QR bit is discarded by resolvers")
	require.True(t, response.Truncated)
	require.Equal(t, miekgdns.RcodeSuccess, response.Rcode)
	require.Equal(t, suppressedRequests[response.Id].Question, response.Question)
	require.Empty(t, response.Answer)
	require.Empty(t, response.Ns)
	require.Empty(t, response.Extra)

	for connection := range 2 {
		request := newRequest(uint16(201 + connection*10))
		tcp, firstResponse := dialTCPAndQuery(t, address, request)
		require.Equal(t, request.Id, firstResponse.Id)
		require.False(t, firstResponse.Truncated)
		require.Len(t, firstResponse.Answer, 1)
		_, ok := firstResponse.Answer[0].(*miekgdns.SOA)
		require.True(t, ok)
		for query := 1; query < 10; query++ {
			request.Id = uint16(201 + connection*10 + query)
			require.NoError(t, tcp.WriteMsg(request))
			response, err := tcp.ReadMsg()
			require.NoError(t, err)
			require.Equal(t, request.Id, response.Id)
			require.Equal(t, miekgdns.RcodeSuccess, response.Rcode)
			require.False(t, response.Truncated)
			require.Len(t, response.Answer, 1)
			_, ok := response.Answer[0].(*miekgdns.SOA)
			require.True(t, ok)
		}
		require.NoError(t, tcp.Close())
	}
}

func requireClosedWithoutError(t *testing.T, done <-chan error) {
	t.Helper()
	select {
	case err, open := <-done:
		require.False(t, open, "cancellation must close the channel without sending an error, got %v", err)
	case <-time.After(2 * time.Second):
		t.Fatal("server channel was not closed after cancellation")
	}
}

func largeNSFixture(t *testing.T) string {
	t.Helper()
	resolver := &recordingResolver{handles: map[string]string{"alice.lemmy-world.tdpl.example": "did:plc:abc"}}
	options := handlerOptions(resolver)
	options.Nameservers = make([]string, 40)
	for index := range options.Nameservers {
		options.Nameservers[index] = fmt.Sprintf("ns.distinct-nameserver-domain-label-%02d.example", index)
	}
	handler, err := NewHandler(options)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	address, done := serveOnFreeDNSAddress(t, ctx, handler)
	t.Cleanup(func() {
		cancel()
		requireClosedWithoutError(t, done)
	})

	request := new(miekgdns.Msg)
	request.SetQuestion("lemmy-world.tdpl.example.", miekgdns.TypeNS)
	response, _, err := (&miekgdns.Client{Net: "tcp", Timeout: time.Second}).Exchange(request, address)
	require.NoError(t, err, "fixture precondition: full NS reply must be available over TCP")
	require.Len(t, response.Answer, 40, "fixture precondition: full NS reply")
	response.Compress = true
	packed, err := response.Pack()
	require.NoError(t, err)
	require.Greater(t, len(packed), 1300, "fixture precondition: packed full reply must exceed 1300 bytes")
	require.Less(t, len(packed), 4000, "fixture precondition: packed full reply must be under 4000 bytes")
	return address
}

func rawUDPQuery(t *testing.T, address string, request *miekgdns.Msg) (*miekgdns.Msg, int) {
	t.Helper()
	packed, err := request.Pack()
	require.NoError(t, err)
	conn, err := net.Dial("udp", address)
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()
	require.NoError(t, conn.SetDeadline(time.Now().Add(time.Second)))
	_, err = conn.Write(packed)
	require.NoError(t, err)
	buffer := make([]byte, 65535)
	count, err := conn.Read(buffer)
	require.NoError(t, err)
	response := new(miekgdns.Msg)
	require.NoError(t, response.Unpack(buffer[:count]))
	return response, count
}

func TestServeTCPFullNSAnswers(t *testing.T) {
	address := largeNSFixture(t)
	for _, tc := range []struct {
		name     string
		ednsSize uint16
	}{
		{"without OPT", 0},
		{"with OPT advertising 1232", 1232},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request := new(miekgdns.Msg)
			request.SetQuestion("lemmy-world.tdpl.example.", miekgdns.TypeNS)
			if tc.ednsSize != 0 {
				request.SetEdns0(tc.ednsSize, false)
			}
			response, _, err := (&miekgdns.Client{Net: "tcp", Timeout: time.Second}).Exchange(request, address)
			require.NoError(t, err)
			require.Equal(t, miekgdns.RcodeSuccess, response.Rcode)
			require.False(t, response.Truncated, "TCP must return the full reply")
			require.Len(t, response.Answer, 40)
			if tc.ednsSize != 0 {
				opt := response.IsEdns0()
				require.NotNil(t, opt, "TCP replies to EDNS queries must carry an OPT record")
				require.Equal(t, uint16(advertisedUDPPayloadSize), opt.UDPSize())
			} else {
				require.Nil(t, response.IsEdns0(), "replies to non-EDNS queries must not carry an OPT record")
			}
			for _, record := range response.Answer {
				_, ok := record.(*miekgdns.NS)
				require.True(t, ok, "expected NS, got %T", record)
			}
		})
	}
}

func TestServeUDPWithoutEDNSTruncatesNS(t *testing.T) {
	address := largeNSFixture(t)
	request := new(miekgdns.Msg)
	request.SetQuestion("lemmy-world.tdpl.example.", miekgdns.TypeNS)
	response, count := rawUDPQuery(t, address, request)
	require.Equal(t, miekgdns.RcodeSuccess, response.Rcode)
	require.True(t, response.Truncated)
	require.LessOrEqual(t, count, 512, "received datagram must fit legacy UDP")
	require.Nil(t, response.IsEdns0(), "replies to non-EDNS queries must not carry an OPT record")

	request.SetQuestion("_atproto.alice.lemmy-world.tdpl.example.", miekgdns.TypeTXT)
	response, count = rawUDPQuery(t, address, request)
	require.Equal(t, miekgdns.RcodeSuccess, response.Rcode)
	require.False(t, response.Truncated, "small UDP replies must not be truncated")
	require.LessOrEqual(t, count, 512)
	require.Nil(t, response.IsEdns0(), "replies to non-EDNS queries must not carry an OPT record")
	require.Len(t, response.Answer, 1)
	txt, ok := response.Answer[0].(*miekgdns.TXT)
	require.True(t, ok)
	require.Equal(t, []string{"did=did:plc:abc"}, txt.Txt)
}

func TestServeUDPWithLargeEDNSReturnsFullNS(t *testing.T) {
	address := largeNSFixture(t)
	request := new(miekgdns.Msg)
	request.SetQuestion("lemmy-world.tdpl.example.", miekgdns.TypeNS)
	request.SetEdns0(4096, false)
	response, count := rawUDPQuery(t, address, request)
	require.Equal(t, miekgdns.RcodeSuccess, response.Rcode)
	require.False(t, response.Truncated)
	require.Len(t, response.Answer, 40)
	require.LessOrEqual(t, count, 4096)
	opt := response.IsEdns0()
	require.NotNil(t, opt, "EDNS0 replies must carry an OPT record")
	require.Equal(t, uint16(advertisedUDPPayloadSize), opt.UDPSize(), "the OPT must advertise the server's own receive size")
}

func TestServeUDPWithSmallEDNSTruncatesNS(t *testing.T) {
	address := largeNSFixture(t)
	request := new(miekgdns.Msg)
	request.SetQuestion("lemmy-world.tdpl.example.", miekgdns.TypeNS)
	request.SetEdns0(1232, false)
	response, count := rawUDPQuery(t, address, request)
	require.Equal(t, miekgdns.RcodeSuccess, response.Rcode)
	require.True(t, response.Truncated)
	require.Greater(t, count, 512, "EDNS0 must allow more than legacy UDP")
	require.LessOrEqual(t, count, 1232)
	opt := response.IsEdns0()
	require.NotNil(t, opt, "EDNS0 replies must carry an OPT record")
	require.Equal(t, uint16(advertisedUDPPayloadSize), opt.UDPSize(), "the OPT must advertise the server's own receive size")
}

func TestServeUDPAnswersQueriesLargerThanLegacySize(t *testing.T) {
	resolver := &recordingResolver{handles: map[string]string{"alice.lemmy-world.tdpl.example": "did:plc:abc"}}
	handler, err := NewHandler(handlerOptions(resolver))
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	address, _ := serveOnFreeDNSAddress(t, ctx, handler)

	request := new(miekgdns.Msg)
	request.SetQuestion("_atproto.alice.lemmy-world.tdpl.example.", miekgdns.TypeTXT)
	request.SetEdns0(4096, false)
	opt := request.IsEdns0()
	opt.Option = append(opt.Option, &miekgdns.EDNS0_PADDING{Padding: make([]byte, 800)})
	packed, err := request.Pack()
	require.NoError(t, err)
	require.Greater(t, len(packed), 512, "fixture precondition: query must exceed legacy UDP size")
	require.LessOrEqual(t, len(packed), advertisedUDPPayloadSize, "fixture precondition: query must fit the advertised size")

	response, _ := rawUDPQuery(t, address, request)
	require.Equal(t, miekgdns.RcodeSuccess, response.Rcode)
	require.Len(t, response.Answer, 1)
	txt, ok := response.Answer[0].(*miekgdns.TXT)
	require.True(t, ok)
	require.Equal(t, []string{"did=did:plc:abc"}, txt.Txt)
}

var errInjectedRead = errors.New("injected read failure")

// failingPacketConn reads nothing until fail is closed, then returns a
// non-temporary read error, which stops the miekg serve loop.
type failingPacketConn struct {
	net.PacketConn
	fail chan struct{}
}

func (c *failingPacketConn) ReadFrom([]byte) (int, net.Addr, error) {
	<-c.fail
	return 0, nil, errInjectedRead
}

func TestServePacketConnReportsServeFailure(t *testing.T) {
	handler, err := NewHandler(handlerOptions(&recordingResolver{}))
	require.NoError(t, err)
	packet, err := net.ListenPacket("udp", "127.0.0.1:0")
	require.NoError(t, err)
	failing := &failingPacketConn{PacketConn: packet, fail: make(chan struct{})}

	done, err := servePacketConn(t.Context(), failing, handler)
	require.NoError(t, err)
	require.NotNil(t, done)
	select {
	case err := <-done:
		t.Fatalf("server stopped before the read failure: %v", err)
	default:
	}

	close(failing.fail)
	select {
	case err, open := <-done:
		require.True(t, open, "a serve failure must be sent before the channel closes")
		require.ErrorIs(t, err, errInjectedRead)
	case <-time.After(2 * time.Second):
		t.Fatal("serve failure was not reported")
	}
	select {
	case _, open := <-done:
		require.False(t, open, "the channel must close after the serve failure")
	case <-time.After(2 * time.Second):
		t.Fatal("server channel was not closed after the serve failure")
	}
}

var errInjectedAccept = errors.New("injected accept failure")

type failingListener struct {
	net.Listener
	fail chan struct{}
}

func (l *failingListener) Accept() (net.Conn, error) {
	<-l.fail
	return nil, errInjectedAccept
}

func TestServeConnsReportsEitherTransportFailure(t *testing.T) {
	for _, network := range []string{"udp", "tcp"} {
		t.Run(network, func(t *testing.T) {
			packet, err := net.ListenPacket("udp", "127.0.0.1:0")
			require.NoError(t, err)
			defer func() { _ = packet.Close() }()
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			require.NoError(t, err)
			defer func() { _ = listener.Close() }()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var fail chan struct{}
			if network == "udp" {
				failing := &failingPacketConn{PacketConn: packet, fail: make(chan struct{})}
				fail = failing.fail
				packet = failing
			} else {
				failing := &failingListener{Listener: listener, fail: make(chan struct{})}
				fail = failing.fail
				listener = failing
			}
			handler, err := NewHandler(handlerOptions(&recordingResolver{}))
			require.NoError(t, err)
			done, err := serveConns(ctx, packet, listener, handler, slog.New(slog.DiscardHandler))
			require.NoError(t, err)
			select {
			case reported, open := <-done:
				t.Fatalf("server stopped before %s failed: error=%v open=%v", network, reported, open)
			default:
			}
			close(fail)
			select {
			case reported, open := <-done:
				require.True(t, open, "failure must be sent before the channel closes")
				require.Error(t, reported)
			case <-time.After(2 * time.Second):
				t.Fatal("transport failure was not reported")
			}
			select {
			case reported, open := <-done:
				require.False(t, open, "the channel must close after one error, got %v", reported)
			case <-time.After(2 * time.Second):
				t.Fatal("server channel was not closed after the failure")
			}
		})
	}
}

// dialTCPAndQuery opens a DNS TCP connection and checks it is served.
func dialTCPAndQuery(t *testing.T, address string, request *miekgdns.Msg) (*miekgdns.Conn, *miekgdns.Msg) {
	t.Helper()
	conn, err := miekgdns.Dial("tcp", address)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	require.NoError(t, conn.SetDeadline(time.Now().Add(time.Second)))
	require.NoError(t, conn.WriteMsg(request))
	response, err := conn.ReadMsg()
	require.NoError(t, err)
	require.Equal(t, miekgdns.RcodeSuccess, response.Rcode)
	return conn, response
}

func TestServeTCPLimitsConcurrentConnections(t *testing.T) {
	handler, err := NewHandler(handlerOptions(&recordingResolver{}))
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	address, _ := serveOnFreeDNSAddress(t, ctx, handler)
	request := new(miekgdns.Msg)
	request.SetQuestion("lemmy-world.tdpl.example.", miekgdns.TypeSOA)

	held := make([]*miekgdns.Conn, 0, maxTCPConnections)
	for range maxTCPConnections {
		conn, _ := dialTCPAndQuery(t, address, request)
		held = append(held, conn)
	}

	extra, err := miekgdns.Dial("tcp", address)
	require.NoError(t, err)
	defer func() { _ = extra.Close() }()
	require.NoError(t, extra.SetDeadline(time.Now().Add(300*time.Millisecond)))
	require.NoError(t, extra.WriteMsg(request))
	_, err = extra.ReadMsg()
	var netError net.Error
	require.ErrorAs(t, err, &netError, "a connection over the limit must not be served")
	require.True(t, netError.Timeout(), "a connection over the limit must wait, got %v", err)

	require.NoError(t, held[0].Close())
	require.NoError(t, extra.SetDeadline(time.Now().Add(time.Second)))
	response, err := extra.ReadMsg()
	require.NoError(t, err, "a waiting connection must be served once a slot frees")
	require.Equal(t, miekgdns.RcodeSuccess, response.Rcode)
}

func TestServeTCPClosesConnectionAfterQueryLimit(t *testing.T) {
	handler, err := NewHandler(handlerOptions(&recordingResolver{}))
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	address, _ := serveOnFreeDNSAddress(t, ctx, handler)
	request := new(miekgdns.Msg)
	request.SetQuestion("lemmy-world.tdpl.example.", miekgdns.TypeSOA)

	conn, err := miekgdns.Dial("tcp", address)
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()
	require.NoError(t, conn.SetDeadline(time.Now().Add(2*time.Second)))
	for query := range maxTCPQueriesPerConnection {
		require.NoError(t, conn.WriteMsg(request), "query %d", query)
		response, err := conn.ReadMsg()
		require.NoError(t, err, "query %d must be answered", query)
		require.Equal(t, miekgdns.RcodeSuccess, response.Rcode)
	}
	_ = conn.WriteMsg(request)
	_, err = conn.ReadMsg()
	require.Error(t, err, "the connection must be closed after the query limit")
	var netError net.Error
	if errors.As(err, &netError) {
		require.False(t, netError.Timeout(), "the server must close the connection, not leave it idle")
	}
}

type temporaryAcceptError struct{}

func (temporaryAcceptError) Error() string   { return "too many open files" }
func (temporaryAcceptError) Timeout() bool   { return false }
func (temporaryAcceptError) Temporary() bool { return true }

// scriptedListener returns the scripted Accept errors, then a connection or,
// when the script is exhausted and repeat is set, the last error forever.
type scriptedListener struct {
	mutex    sync.Mutex
	errors   []error
	repeat   bool
	accepted int
	conn     net.Conn
}

func (l *scriptedListener) Accept() (net.Conn, error) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	l.accepted++
	if len(l.errors) == 0 {
		return l.conn, nil
	}
	err := l.errors[0]
	if !l.repeat || len(l.errors) > 1 {
		l.errors = l.errors[1:]
	}
	return nil, err
}

func (l *scriptedListener) acceptCount() int {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	return l.accepted
}

func (l *scriptedListener) Close() error   { return nil }
func (l *scriptedListener) Addr() net.Addr { return &net.TCPAddr{} }

func TestAcceptBackoffListener(t *testing.T) {
	t.Run("retries temporary errors with a warning", func(t *testing.T) {
		var logs bytes.Buffer
		client, server := net.Pipe()
		defer func() { _ = client.Close() }()
		defer func() { _ = server.Close() }()
		inner := &scriptedListener{errors: []error{temporaryAcceptError{}, temporaryAcceptError{}}, conn: server}
		listener := newAcceptBackoffListener(inner, slog.New(slog.NewTextHandler(&logs, nil)))

		conn, err := listener.Accept()
		require.NoError(t, err)
		require.Same(t, server, conn)
		require.Equal(t, 3, inner.acceptCount())
		require.Equal(t, 2, strings.Count(logs.String(), "level=WARN"), logs.String())
		require.Contains(t, logs.String(), "too many open files")
	})

	t.Run("passes other errors through without a warning", func(t *testing.T) {
		var logs bytes.Buffer
		inner := &scriptedListener{errors: []error{errInjectedAccept}}
		listener := newAcceptBackoffListener(inner, slog.New(slog.NewTextHandler(&logs, nil)))

		_, err := listener.Accept()
		require.ErrorIs(t, err, errInjectedAccept)
		require.Equal(t, 1, inner.acceptCount())
		require.Empty(t, logs.String())
	})

	t.Run("close interrupts the backoff", func(t *testing.T) {
		inner := &scriptedListener{errors: []error{temporaryAcceptError{}}, repeat: true}
		listener := newAcceptBackoffListener(inner, slog.New(slog.DiscardHandler))
		returned := make(chan error, 1)
		go func() {
			_, err := listener.Accept()
			returned <- err
		}()
		// Eight failures put the next backoff at 640ms.
		require.Eventually(t, func() bool { return inner.acceptCount() >= 8 }, 2*time.Second, time.Millisecond)
		require.NoError(t, listener.Close())
		select {
		case err := <-returned:
			require.ErrorIs(t, err, net.ErrClosed)
		case <-time.After(200 * time.Millisecond):
			t.Fatal("Close must interrupt the accept backoff")
		}
	})
}

// rawTCPQuery sends one length-prefixed query and returns the exact reply
// bytes the server wrote, without re-packing them.
func rawTCPQuery(t *testing.T, address string, request *miekgdns.Msg) []byte {
	t.Helper()
	packed, err := request.Pack()
	require.NoError(t, err)
	conn, err := net.Dial("tcp", address)
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()
	require.NoError(t, conn.SetDeadline(time.Now().Add(time.Second)))
	frame := make([]byte, 2+len(packed))
	binary.BigEndian.PutUint16(frame, uint16(len(packed)))
	copy(frame[2:], packed)
	_, err = conn.Write(frame)
	require.NoError(t, err)
	var length [2]byte
	_, err = io.ReadFull(conn, length[:])
	require.NoError(t, err)
	reply := make([]byte, binary.BigEndian.Uint16(length[:]))
	_, err = io.ReadFull(conn, reply)
	require.NoError(t, err)
	return reply
}

func TestServeResponsesAreCompressed(t *testing.T) {
	handler, err := NewHandler(handlerOptions(&recordingResolver{}))
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	address, done := serveOnFreeDNSAddress(t, ctx, handler)
	t.Cleanup(func() {
		cancel()
		requireClosedWithoutError(t, done)
	})

	wantAnswer := []string{
		"lemmy-world.tdpl.example.\t3600\tIN\tNS\tns1.tdpl.example.",
		"lemmy-world.tdpl.example.\t3600\tIN\tNS\tns2.tdpl.example.",
	}
	for _, tc := range []struct {
		name  string
		query func(t *testing.T, request *miekgdns.Msg) []byte
	}{
		{"UDP reply that fits without truncation", func(t *testing.T, request *miekgdns.Msg) []byte {
			packed, err := request.Pack()
			require.NoError(t, err)
			conn, err := net.Dial("udp", address)
			require.NoError(t, err)
			defer func() { _ = conn.Close() }()
			require.NoError(t, conn.SetDeadline(time.Now().Add(time.Second)))
			_, err = conn.Write(packed)
			require.NoError(t, err)
			buffer := make([]byte, 65535)
			count, err := conn.Read(buffer)
			require.NoError(t, err)
			require.LessOrEqual(t, count, 512, "precondition: reply must fit legacy UDP without truncation")
			return buffer[:count]
		}},
		{"TCP reply", func(t *testing.T, request *miekgdns.Msg) []byte {
			return rawTCPQuery(t, address, request)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request := new(miekgdns.Msg)
			request.SetQuestion("lemmy-world.tdpl.example.", miekgdns.TypeNS)
			wire := tc.query(t, request)

			response := new(miekgdns.Msg)
			require.NoError(t, response.Unpack(wire))
			require.Equal(t, miekgdns.RcodeSuccess, response.Rcode)
			require.False(t, response.Truncated)
			gotAnswer := make([]string, len(response.Answer))
			for index, record := range response.Answer {
				gotAnswer[index] = record.String()
			}
			require.Equal(t, wantAnswer, gotAnswer)

			response.Compress = false
			uncompressed, err := response.Pack()
			require.NoError(t, err)
			require.Less(t, len(wire), len(uncompressed),
				"reply must be packed with name compression: got %d bytes, uncompressed form is %d bytes", len(wire), len(uncompressed))
		})
	}
}
