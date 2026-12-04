package dns

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/netip"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	miekgdns "github.com/miekg/dns"
	"golang.org/x/net/netutil"

	internalerrors "tidepool/internal/errors"
	"tidepool/internal/identity"
	"tidepool/internal/ratelimit"
)

const handleLookupTimeout = 2 * time.Second

const (
	zoneRecordTTL    = 3600
	soaMinimumTTL    = 300
	soaRefresh       = 3600
	soaRetry         = 600
	soaExpire        = 1209600
	handleTXTTTL     = 300
	addressRecordTTL = 300
)

// maxConcurrentHandleLookups bounds how many DNS queries may run a handle
// lookup at once, so spoofed UDP floods cannot exhaust the shared database
// connection pool. Queries over the limit are answered SERVFAIL.
const maxConcurrentHandleLookups = 8

// advertisedUDPPayloadSize is the UDP payload size the server reads and
// advertises in its OPT record (the DNS Flag Day 2020 recommendation).
const advertisedUDPPayloadSize = 1232

// TCP limits keep a connection flood from exhausting the file descriptors,
// memory and CPU that the DNS server shares with the rest of the process.
const (
	maxTCPConnections          = 256
	tcpReadTimeout             = 2 * time.Second
	tcpIdleTimeout             = 3 * time.Second
	maxTCPQueriesPerConnection = 16
	acceptRetryInitialDelay    = 5 * time.Millisecond
	acceptRetryMaximumDelay    = time.Second
)

// Options configures an authoritative DNS handler for bridged handles.
type Options struct {
	ZoneRoot       string
	HandleZoneRoot string
	Nameservers    []string
	PublicIPv4     netip.Addr
	PublicIPv6     netip.Addr
	Serial         uint32
	Resolver       identity.Resolver
	Logger         *slog.Logger
	// UDPResponseRate is the number of UDP responses per second per client prefix.
	UDPResponseRate int
	// Now is the limiter's clock; nil means time.Now.
	Now func() time.Time
}

// Handler answers DNS queries in the configured handle subzones.
type Handler struct {
	zoneRoot       string
	handleZoneRoot string
	nameservers    []string
	publicIPv4     netip.Addr
	publicIPv6     netip.Addr
	serial         uint32
	resolver       identity.Resolver
	logger         *slog.Logger
	// lookupSlots holds one token per in-flight handle lookup.
	lookupSlots  chan struct{}
	udpRateLimit udpRateLimiter
	// writeFailureLog samples write-failure warnings; writeFailures counts
	// failures since the last logged one.
	writeFailureLog *ratelimit.Sampler
	writeFailures   atomic.Int64
}

// NewHandler validates options and constructs a handle DNS handler.
func NewHandler(options Options) (*Handler, error) {
	if strings.TrimSpace(options.ZoneRoot) == "" {
		return nil, fmt.Errorf("zone root is required")
	}
	zoneRoot, err := normalizeDomainName(options.ZoneRoot)
	if err != nil {
		return nil, fmt.Errorf("zone root: %w", err)
	}
	var handleZoneRoot string
	if strings.TrimSpace(options.HandleZoneRoot) != "" {
		handleZoneRoot, err = normalizeDomainName(options.HandleZoneRoot)
		if err != nil {
			return nil, fmt.Errorf("handle zone root: %w", err)
		}
	}
	if !options.PublicIPv4.Is4() {
		return nil, fmt.Errorf("public IPv4 address is required")
	}
	if options.PublicIPv6.IsValid() && !options.PublicIPv6.Is6() {
		return nil, fmt.Errorf("public IPv6 address must be IPv6")
	}
	if len(options.Nameservers) == 0 || strings.TrimSpace(options.Nameservers[0]) == "" {
		return nil, fmt.Errorf("at least one nameserver is required")
	}
	nameservers := make([]string, 0, len(options.Nameservers))
	for _, nameserver := range options.Nameservers {
		normalized, err := normalizeDomainName(nameserver)
		if err != nil {
			return nil, fmt.Errorf("nameserver: %w", err)
		}
		nameservers = append(nameservers, normalized)
	}
	if options.Resolver == nil {
		return nil, fmt.Errorf("resolver is required")
	}
	if options.UDPResponseRate <= 0 {
		return nil, fmt.Errorf("UDPResponseRate must be positive")
	}
	if options.Now == nil {
		options.Now = time.Now
	}
	logger := options.Logger
	if logger == nil {
		logger = slog.Default()
	}
	return &Handler{
		zoneRoot:       zoneRoot,
		handleZoneRoot: handleZoneRoot,
		nameservers:    nameservers,
		publicIPv4:     options.PublicIPv4,
		publicIPv6:     options.PublicIPv6,
		serial:         options.Serial,
		resolver:       options.Resolver,
		logger:         logger,
		lookupSlots:    make(chan struct{}, maxConcurrentHandleLookups),
		udpRateLimit: udpRateLimiter{
			rate:     options.UDPResponseRate,
			now:      options.Now,
			prefixes: make(map[netip.Prefix]*udpPrefixEntry),
		},
		writeFailureLog: ratelimit.NewSampler(writeFailureLogInterval),
	}, nil
}

// normalizeDomainName trims, lowercases and fully qualifies name, then checks
// that it is a non-root domain name that packs on the wire.
func normalizeDomainName(name string) (string, error) {
	normalized := miekgdns.Fqdn(strings.ToLower(strings.TrimSpace(name)))
	if normalized == "." {
		return "", fmt.Errorf("%q must not be the DNS root", name)
	}
	if strings.Contains(normalized, ":") {
		return "", fmt.Errorf("%q must be a domain name without a port", name)
	}
	// IsDomainName rejects empty labels, labels over 63 bytes and names over 255 bytes.
	if _, ok := miekgdns.IsDomainName(normalized); !ok {
		return "", fmt.Errorf("%q is not a valid domain name", name)
	}
	return normalized, nil
}

// ServeDNS answers handle TXT, label-apex SOA/NS, and label-apex and handle
// A/AAAA queries. It refuses zone transfers and returns NODATA for other
// in-zone questions.
func (h *Handler) ServeDNS(writer miekgdns.ResponseWriter, request *miekgdns.Msg) {
	response := new(miekgdns.Msg)
	response.SetReply(request)
	response.RecursionAvailable = false
	// SetReply does not copy the request's OPT record (RFC 6891 section 7).
	if request.IsEdns0() != nil {
		response.SetEdns0(advertisedUDPPayloadSize, false)
	}
	if len(request.Question) != 1 {
		response.Rcode = miekgdns.RcodeFormatError
		h.writeResponse(writer, response)
		return
	}

	question := request.Question[0]
	name := miekgdns.Fqdn(strings.ToLower(question.Name))
	// IsSubDomain and SplitDomainName treat an escaped dot (\.) as part of a label.
	if name == h.zoneRoot || !miekgdns.IsSubDomain(h.zoneRoot, name) {
		response.Rcode = miekgdns.RcodeRefused
		h.writeResponse(writer, response)
		return
	}

	// Zone transfers are not supported for handle subzones.
	if question.Qtype == miekgdns.TypeAXFR || question.Qtype == miekgdns.TypeIXFR {
		response.Rcode = miekgdns.RcodeRefused
		h.writeResponse(writer, response)
		return
	}
	response.Authoritative = true
	if h.handleZoneRoot != "" && (name == h.handleZoneRoot || miekgdns.IsSubDomain(h.handleZoneRoot, name)) {
		h.serveHandleZone(writer, response, question, name)
		return
	}

	nameLabels := miekgdns.SplitDomainName(name)
	labels := nameLabels[:len(nameLabels)-miekgdns.CountLabel(h.zoneRoot)]
	apex := labels[len(labels)-1] + "." + h.zoneRoot

	if question.Qtype == miekgdns.TypeTXT && len(labels) == 3 && labels[0] == "_atproto" {
		handle := labels[1] + "." + labels[2] + "." + strings.TrimSuffix(h.zoneRoot, ".")
		h.resolveHandleTXT(response, question.Name, handle, apex)
		h.writeResponse(writer, response)
		return
	}

	if len(labels) == 1 {
		switch question.Qtype {
		case miekgdns.TypeSOA:
			response.Answer = []miekgdns.RR{h.soa(apex)}
			h.writeResponse(writer, response)
			return
		case miekgdns.TypeNS:
			h.addNSAnswers(response, apex)
			h.writeResponse(writer, response)
			return
		}
	}
	// Address answers belong to the question name, including unknown handles.
	if len(labels) == 1 || len(labels) == 2 {
		switch question.Qtype {
		case miekgdns.TypeA:
			h.addAddressAnswer(response, question.Name, question.Qtype)
			h.writeResponse(writer, response)
			return
		case miekgdns.TypeAAAA:
			if h.publicIPv6.IsValid() {
				h.addAddressAnswer(response, question.Name, question.Qtype)
				h.writeResponse(writer, response)
				return
			}
		}
	}
	h.addSOA(response, apex)
	h.writeResponse(writer, response)
}

func (h *Handler) serveHandleZone(writer miekgdns.ResponseWriter, response *miekgdns.Msg, question miekgdns.Question, name string) {
	switch {
	case name == h.handleZoneRoot && question.Qtype == miekgdns.TypeSOA:
		response.Answer = []miekgdns.RR{h.soa(h.handleZoneRoot)}
	case name == h.handleZoneRoot && question.Qtype == miekgdns.TypeNS:
		h.addNSAnswers(response, h.handleZoneRoot)
	case question.Qtype == miekgdns.TypeTXT && strings.HasPrefix(name, "_atproto.") && name != "_atproto."+h.handleZoneRoot:
		h.resolveHandleTXT(response, question.Name, strings.TrimSuffix(strings.TrimPrefix(name, "_atproto."), "."), h.handleZoneRoot)
	case question.Qtype == miekgdns.TypeA || question.Qtype == miekgdns.TypeAAAA:
		h.addAddressAnswer(response, question.Name, question.Qtype)
	}
	// NODATA carries the zone SOA so resolvers cache it (RFC 2308 section 5).
	if response.Rcode == miekgdns.RcodeSuccess && len(response.Answer) == 0 && len(response.Ns) == 0 {
		h.addSOA(response, h.handleZoneRoot)
	}
	h.writeResponse(writer, response)
}

func (h *Handler) resolveHandleTXT(response *miekgdns.Msg, owner, handle, apex string) {
	select {
	case h.lookupSlots <- struct{}{}:
	default:
		h.logger.Debug("DNS handle lookup limit reached", "limit", maxConcurrentHandleLookups)
		response.Rcode = miekgdns.RcodeServerFailure
		return
	}
	lookupContext, cancel := context.WithTimeout(context.Background(), handleLookupTimeout)
	did, err := h.resolver.ResolveHandle(lookupContext, handle)
	cancel()
	<-h.lookupSlots
	switch {
	case err == nil:
		response.Answer = []miekgdns.RR{&miekgdns.TXT{
			Hdr: miekgdns.RR_Header{Name: owner, Rrtype: miekgdns.TypeTXT, Class: miekgdns.ClassINET, Ttl: handleTXTTTL},
			Txt: []string{"did=" + did},
		}}
	case internalerrors.IsNotFound(err) || internalerrors.IsValidation(err):
		h.addSOA(response, apex)
	default:
		h.logger.Error("DNS handle lookup failed", "handle", handle, "error", err)
		response.Rcode = miekgdns.RcodeServerFailure
	}
}

func (h *Handler) addNSAnswers(response *miekgdns.Msg, apex string) {
	for _, nameserver := range h.nameservers {
		response.Answer = append(response.Answer, &miekgdns.NS{
			Hdr: miekgdns.RR_Header{Name: apex, Rrtype: miekgdns.TypeNS, Class: miekgdns.ClassINET, Ttl: zoneRecordTTL},
			Ns:  nameserver,
		})
	}
}

func (h *Handler) addAddressAnswer(response *miekgdns.Msg, owner string, recordType uint16) {
	switch recordType {
	case miekgdns.TypeA:
		response.Answer = []miekgdns.RR{&miekgdns.A{
			Hdr: miekgdns.RR_Header{Name: owner, Rrtype: miekgdns.TypeA, Class: miekgdns.ClassINET, Ttl: addressRecordTTL},
			A:   net.IP(h.publicIPv4.AsSlice()),
		}}
	case miekgdns.TypeAAAA:
		if h.publicIPv6.IsValid() {
			response.Answer = []miekgdns.RR{&miekgdns.AAAA{
				Hdr:  miekgdns.RR_Header{Name: owner, Rrtype: miekgdns.TypeAAAA, Class: miekgdns.ClassINET, Ttl: addressRecordTTL},
				AAAA: net.IP(h.publicIPv6.AsSlice()),
			}}
		}
	}
}

// writeResponse sends response and logs a failure. A response that cannot be
// packed is replaced by a record-free SERVFAIL so the client is not left to time out.
func (h *Handler) writeResponse(writer miekgdns.ResponseWriter, response *miekgdns.Msg) {
	response.Compress = true
	err := writer.WriteMsg(response)
	if err == nil {
		return
	}
	var packError *miekgdns.Error
	if !errors.As(err, &packError) {
		h.logWriteFailure("DNS response write failed", err)
		return
	}
	h.logger.Error("DNS response could not be packed", "error", err)
	failure := new(miekgdns.Msg)
	failure.MsgHdr = response.MsgHdr
	failure.Question = response.Question
	failure.Rcode = miekgdns.RcodeServerFailure
	if opt := response.IsEdns0(); opt != nil {
		failure.Extra = []miekgdns.RR{opt}
	}
	failure.Compress = true
	if err := writer.WriteMsg(failure); err != nil {
		h.logWriteFailure("DNS SERVFAIL write failed", err)
	}
}

// writeFailureLogInterval bounds write-failure warnings: a query flood can
// make every write fail, and each failure would otherwise log a line.
const writeFailureLogInterval = 10 * time.Second

// logWriteFailure logs a sampled warning for a failed write. A *net.OpError
// names the client address, which is PII, so only its underlying error is logged.
func (h *Handler) logWriteFailure(message string, err error) {
	failures := h.writeFailures.Add(1)
	if !h.writeFailureLog.Allow(h.udpRateLimit.now()) {
		return
	}
	h.writeFailures.Add(-failures)
	var opError *net.OpError
	if errors.As(err, &opError) {
		err = opError.Err
	}
	h.logger.Warn(message, "error", err, "suppressed", failures-1)
}

func (h *Handler) addSOA(response *miekgdns.Msg, apex string) {
	response.Ns = []miekgdns.RR{h.soa(apex)}
}

func (h *Handler) soa(apex string) *miekgdns.SOA {
	return &miekgdns.SOA{
		Hdr:     miekgdns.RR_Header{Name: apex, Rrtype: miekgdns.TypeSOA, Class: miekgdns.ClassINET, Ttl: zoneRecordTTL},
		Ns:      h.nameservers[0],
		Mbox:    "hostmaster." + h.zoneRoot,
		Serial:  h.serial,
		Refresh: soaRefresh,
		Retry:   soaRetry,
		Expire:  soaExpire,
		Minttl:  soaMinimumTTL,
	}
}

// servePacketConn serves DNS on packet and takes ownership of it.
func servePacketConn(ctx context.Context, packet net.PacketConn, handler miekgdns.Handler) (<-chan error, error) {
	server := &miekgdns.Server{PacketConn: packet, Handler: handler, UDPSize: advertisedUDPPayloadSize}
	return serveServer(ctx, server, packet.Close, packet.LocalAddr())
}

// serveListener serves DNS on listener with bounded connections, timeouts and
// queries per connection, and takes ownership of it.
func serveListener(ctx context.Context, listener net.Listener, handler miekgdns.Handler, logger *slog.Logger) (<-chan error, error) {
	// The backoff wraps the limit so a retrying Accept does not hold a slot.
	limited := newAcceptBackoffListener(netutil.LimitListener(listener, maxTCPConnections), logger)
	server := &miekgdns.Server{
		Listener:      limited,
		Handler:       handler,
		ReadTimeout:   tcpReadTimeout,
		IdleTimeout:   func() time.Duration { return tcpIdleTimeout },
		MaxTCPQueries: maxTCPQueriesPerConnection,
	}
	return serveServer(ctx, server, limited.Close, listener.Addr())
}

// acceptBackoffListener retries temporary Accept errors such as EMFILE with
// exponential backoff and a warning, where miekg would retry at once and
// silently. Other errors, including the one Accept returns after Close, pass
// through.
type acceptBackoffListener struct {
	net.Listener
	logger    *slog.Logger
	closeOnce sync.Once
	closed    chan struct{}
}

func newAcceptBackoffListener(listener net.Listener, logger *slog.Logger) *acceptBackoffListener {
	return &acceptBackoffListener{Listener: listener, logger: logger, closed: make(chan struct{})}
}

func (l *acceptBackoffListener) Accept() (net.Conn, error) {
	var delay time.Duration
	for {
		conn, err := l.Listener.Accept()
		var netError net.Error
		if err == nil || !errors.As(err, &netError) || !netError.Temporary() { //nolint:staticcheck // Temporary is the test miekg applies to Accept errors.
			return conn, err
		}
		delay = min(max(delay*2, acceptRetryInitialDelay), acceptRetryMaximumDelay)
		l.logger.Warn("DNS TCP accept failed; retrying", "error", err, "retry_in", delay)
		timer := time.NewTimer(delay)
		select {
		case <-timer.C:
		case <-l.closed:
			timer.Stop()
			return nil, net.ErrClosed
		}
	}
}

// Close interrupts a backoff in progress and closes the wrapped listener.
func (l *acceptBackoffListener) Close() error {
	l.closeOnce.Do(func() { close(l.closed) })
	return l.Listener.Close()
}

// serveServer waits for startup and reports an unexpected stop unless the
// context is cancelled. It closes the socket once serving stops.
func serveServer(ctx context.Context, server *miekgdns.Server, closeSocket func() error, address net.Addr) (<-chan error, error) {
	started := make(chan struct{})
	stopped := make(chan error, 1)
	server.NotifyStartedFunc = func() { close(started) }
	go func() {
		err := server.ActivateAndServe()
		_ = closeSocket()
		stopped <- err
	}()
	select {
	case <-started:
	case err := <-stopped:
		if err == nil {
			err = errors.New("DNS server stopped before starting")
		}
		return nil, err
	}

	done := make(chan error, 1)
	go func() {
		defer close(done)
		var err error
		select {
		case <-ctx.Done():
			// Shutdown only fails when the server was never started.
			_ = server.Shutdown()
			// Wait for the serve goroutine; a stop after cancellation is not
			// reported (the ctx.Err check below returns first).
			err = <-stopped
		case err = <-stopped:
		}
		if ctx.Err() != nil {
			return
		}
		if err == nil {
			err = errors.New("DNS server stopped unexpectedly")
		}
		done <- fmt.Errorf("serve DNS on %s: %w", address, err)
	}()
	return done, nil
}

// Serve binds UDP and TCP on the same address before starting either server.
// Its channel reports one unexpected transport failure and closes after both
// transports stop; cancellation shuts both down without reporting an error.
// TCP accept failures that are retried are logged to logger.
func Serve(ctx context.Context, address string, handler *Handler, logger *slog.Logger) (<-chan error, error) {
	if logger == nil {
		logger = slog.Default()
	}
	packet, err := net.ListenPacket("udp", address)
	if err != nil {
		return nil, fmt.Errorf("bind DNS UDP %s: %w", address, err)
	}
	tcpAddress := address
	if _, port, splitErr := net.SplitHostPort(address); splitErr == nil && port == "0" {
		tcpAddress = packet.LocalAddr().String()
	}
	listener, err := net.Listen("tcp", tcpAddress)
	if err != nil {
		_ = packet.Close()
		return nil, fmt.Errorf("bind DNS TCP %s: %w", tcpAddress, err)
	}
	done, err := serveConns(ctx, packet, listener, handler, logger)
	if err != nil {
		return nil, fmt.Errorf("start DNS on %s: %w", address, err)
	}
	return done, nil
}

// udpResponseWriter applies the request's UDP payload limit before sending.
type udpResponseWriter struct {
	miekgdns.ResponseWriter
	size int
}

func (writer udpResponseWriter) WriteMsg(response *miekgdns.Msg) error {
	response.Truncate(writer.size)
	// Truncate clears Compress whenever the uncompressed message fits, so
	// re-assert it; Truncate already measured with compression otherwise.
	response.Compress = true
	return writer.ResponseWriter.WriteMsg(response)
}

type udpHandler struct{ miekgdns.Handler }

func (handler udpHandler) ServeDNS(writer miekgdns.ResponseWriter, request *miekgdns.Msg) {
	size := miekgdns.MinMsgSize
	requestOPT := request.IsEdns0()
	if requestOPT != nil {
		size = int(requestOPT.UDPSize())
		if size < miekgdns.MinMsgSize {
			size = miekgdns.MinMsgSize
		}
	}
	handler.Handler.ServeDNS(udpResponseWriter{ResponseWriter: writer, size: size}, request)
}

// serveConns takes ownership of both sockets and reports the first unexpected
// stop, closing its channel after both transports have stopped.
func serveConns(ctx context.Context, packet net.PacketConn, listener net.Listener, handler *Handler, logger *slog.Logger) (<-chan error, error) {
	serveContext, cancel := context.WithCancel(ctx)
	udpDone, err := servePacketConn(serveContext, packet, miekgdns.HandlerFunc(handler.serveUDP))
	if err != nil {
		cancel()
		_ = listener.Close()
		return nil, fmt.Errorf("start DNS UDP: %w", err)
	}
	tcpDone, err := serveListener(serveContext, listener, handler, logger)
	if err != nil {
		cancel()
		for range udpDone {
		}
		return nil, fmt.Errorf("start DNS TCP: %w", err)
	}

	done := make(chan error, 1)
	go func() {
		defer close(done)
		defer cancel()
		for udpDone != nil || tcpDone != nil {
			select {
			case err, open := <-udpDone:
				if !open {
					udpDone = nil
				} else if serveContext.Err() == nil {
					done <- err
					cancel()
				}
			case err, open := <-tcpDone:
				if !open {
					tcpDone = nil
				} else if serveContext.Err() == nil {
					done <- err
					cancel()
				}
			}
		}
	}()
	return done, nil
}
