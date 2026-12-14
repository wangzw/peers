package node

import (
	"bufio"
	"bytes"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	// gatewayRequestLinesMax bounds how many request lines the gateway keeps.
	gatewayRequestLinesMax = 10000
	// gatewayLogLinesMax bounds how many access-log lines the gateway keeps.
	gatewayLogLinesMax = 10000
	// gatewayBufferFlushBytes is the held body size at which a buffering
	// gateway writes what it holds and starts holding again.
	gatewayBufferFlushBytes = 64 << 10
	// gatewayReadChunk is the buffer size of one copy step.
	gatewayReadChunk = 32 * 1024
	// gatewayCutTick is how often the idle-cut monitor examines the streams.
	gatewayCutTick = 10 * time.Millisecond
	// gatewayIdleTick is how often an idle-connection watcher looks for the
	// other side's close.
	gatewayIdleTick = 50 * time.Millisecond
	// gatewayClientWatchTick is how often the client-close watcher looks for a
	// close while an exchange is in flight.
	gatewayClientWatchTick = 20 * time.Millisecond
	// gatewayPoolProbe bounds the read that decides whether an idle pooled
	// connection is still open.
	gatewayPoolProbe = 2 * time.Millisecond
	// gatewayForwardHeader is the forwarding header used when none is named.
	gatewayForwardHeader = "X-Forwarded-For"
	// gatewayUpstreamUnreachable is the body of the 502 answer.
	gatewayUpstreamUnreachable = "gateway: upstream unreachable"
)

// errGatewayClosed reports that the gateway closed under an in-flight operation.
var errGatewayClosed = errors.New("node: gateway: closed")

// GatewayConfig describes a test gateway to start. The gateway terminates TLS
// on Listen and forwards HTTP/1.1 requests to the plain HTTP upstream at
// Upstream.
type GatewayConfig struct {
	// Listen is the TCP address to accept clients on; port 0 picks one, and
	// Gateway.Addr reports it.
	Listen string
	// Upstream is the plain HTTP upstream's host:port.
	Upstream string
	// CertPEM and KeyPEM are the leaf the gateway presents.
	CertPEM, KeyPEM []byte
	// Header is the forwarding header's name; empty means X-Forwarded-For.
	Header string
	// RecordLimit bounds the recorded upstream prefix in bytes; zero or less
	// uses gatewayRecordLimit.
	RecordLimit int
	// AfterResponse, when set, runs after the gateway has handed a client the
	// whole answer and before it stops watching that client for a close. Tests
	// use it to close the client at that point; the gateway behaves the same
	// whether it is nil or not.
	AfterResponse func()
}

// GatewayMatch selects open client connections for Gateway.Stall. An empty
// field matches anything.
type GatewayMatch struct {
	// Path matches by prefix the path of the request the client connection
	// carries now, or carried last.
	Path string
	// Remote equals the client's address as the gateway sees it, host:port.
	Remote string
}

// Gateway is a user-space HTTPS reverse proxy in front of a plain HTTP
// upstream that tests can make misbehave the way real gateways do.
type Gateway struct {
	upstream string
	header   string
	listener net.Listener
	done     chan struct{}
	closeOne sync.Once
	wg       sync.WaitGroup

	mu           sync.Mutex
	closed       bool
	clients      map[*gatewayClient]struct{}
	pool         *gatewayPool
	buffer       bool
	cut          time.Duration
	forge        string
	strip        bool
	delayUpgrade time.Duration
	stalls       map[string][]*gatewayClient
	stallSeq     int
	requestLines []string
	// drop is the request rule DropUntil installs; nil when none is set.
	drop *gatewayDropRule
	// requestUpstreams pairs every request the gateway forwarded with the
	// client it arrived from and the local address of the upstream connection
	// it reached the relay on, in forwarding order.
	requestUpstreams []GatewayRequestUpstream
	// upstreamLocals is the local address of every upstream connection the
	// gateway has dialed, in dial order.
	upstreamLocals []string
	// recMu guards recBuf, recTotal and recTruncated: the bytes the gateway
	// exchanged with its upstream connections, the recorded prefix of them and
	// whether the prefix dropped some because it reached gatewayRecordLimit.
	recMu        sync.Mutex
	recBuf       []byte
	recTotal     int64
	recTruncated bool
	// recordLimit bounds recBuf; zero uses gatewayRecordLimit.
	recordLimit int
	// logMu guards logLines, the gateway's access log: one line per client
	// connection, request line and answer, never a header or a body.
	logMu    sync.Mutex
	logLines []string
	// afterResponse is the test seam AfterResponse supplies; it is nil unless
	// a test sets it and is never changed once the gateway starts.
	afterResponse func()
}

// StartGateway listens on cfg.Listen and forwards HTTP/1.1 requests to
// cfg.Upstream over plain HTTP.
func StartGateway(cfg GatewayConfig) (*Gateway, error) {
	if _, _, err := net.SplitHostPort(cfg.Upstream); err != nil {
		return nil, fmt.Errorf("node: gateway: Upstream %q is not a host:port: %w", cfg.Upstream, err)
	}
	cert, err := tls.X509KeyPair(cfg.CertPEM, cfg.KeyPEM)
	if err != nil {
		return nil, fmt.Errorf("node: gateway: CertPEM and KeyPEM do not form a key pair: %w", err)
	}
	header := cfg.Header
	if header == "" {
		header = gatewayForwardHeader
	}
	if !validGatewayHeaderName(header) {
		return nil, fmt.Errorf("node: gateway: Header %q is not a valid header name", cfg.Header)
	}
	tlsConfig := &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{cert},
		NextProtos:   []string{"http/1.1"},
	}
	listener, err := tls.Listen("tcp", cfg.Listen, tlsConfig)
	if err != nil {
		return nil, fmt.Errorf("node: gateway: Listen %q: %w", cfg.Listen, err)
	}
	g := &Gateway{
		upstream:      cfg.Upstream,
		header:        header,
		listener:      listener,
		done:          make(chan struct{}),
		clients:       make(map[*gatewayClient]struct{}),
		stalls:        make(map[string][]*gatewayClient),
		afterResponse: cfg.AfterResponse,
		recordLimit:   cfg.RecordLimit,
	}
	g.pool = newGatewayPool(g)
	g.wg.Add(2)
	go func() {
		defer g.wg.Done()
		g.acceptLoop()
	}()
	go func() {
		defer g.wg.Done()
		g.cutLoop()
	}()
	return g, nil
}

// Addr returns the address the gateway listens on.
func (g *Gateway) Addr() string { return g.listener.Addr().String() }

// Close stops the listener and closes every client and upstream connection. It
// is idempotent.
func (g *Gateway) Close() error {
	g.closeOne.Do(func() {
		g.mu.Lock()
		g.closed = true
		clients := make([]*gatewayClient, 0, len(g.clients))
		for c := range g.clients {
			clients = append(clients, c)
		}
		g.mu.Unlock()

		close(g.done)
		_ = g.listener.Close()
		g.pool.close()
		for _, c := range clients {
			c.closeAll()
		}
		g.wg.Wait()
	})
	return nil
}

// BufferStreams makes the gateway hold the body of each streamed response whose
// headers arrive after the call until the response ends or 64 KiB are held.
func (g *Gateway) BufferStreams(on bool) {
	g.mu.Lock()
	g.buffer = on
	g.mu.Unlock()
}

// CutStreamsAfter ends a streamed response or upgraded connection through which
// no byte has passed for d. Zero turns it off.
func (g *Gateway) CutStreamsAfter(d time.Duration) {
	g.mu.Lock()
	g.cut = d
	clients := g.clientSnapshotLocked()
	g.mu.Unlock()
	if d <= 0 {
		return
	}
	now := time.Now()
	for _, c := range clients {
		c.baselineCut(now)
	}
}

// Stall stops forwarding on every client connection open at the call that
// match selects and returns an id for Unstall. It fails when none matches.
func (g *Gateway) Stall(match GatewayMatch) (string, error) {
	g.mu.Lock()
	if g.closed {
		g.mu.Unlock()
		return "", errGatewayClosed
	}
	var selected []*gatewayClient
	for c := range g.clients {
		if c.matches(match) {
			selected = append(selected, c)
		}
	}
	if len(selected) == 0 {
		g.mu.Unlock()
		return "", errors.New("node: gateway: no open connection matches")
	}
	g.stallSeq++
	id := fmt.Sprintf("stall-%d", g.stallSeq)
	g.stalls[id] = selected
	g.mu.Unlock()

	for _, c := range selected {
		c.gate.stall()
	}
	return id, nil
}

// Unstall resumes forwarding on a stalled client connection; an unknown id
// changes nothing.
func (g *Gateway) Unstall(id string) {
	g.mu.Lock()
	selected := g.stalls[id]
	delete(g.stalls, id)
	g.mu.Unlock()
	for _, c := range selected {
		c.gate.unstall()
	}
}

// gatewayDropRule names a request to drop and the request that ends the drop,
// each by method and exact path. The rule drops every matching request recorded
// after DropUntil installed it, closing the connection without an answer, until
// a request matching until is recorded; the test of a request's class and the
// record happen together under the gateway's lock, so no request between the
// two is let through.
type gatewayDropRule struct {
	dropMethod, dropPath   string
	untilMethod, untilPath string
	ended                  bool
}

// DropUntil drops every request whose method and path equal the first pair
// until a request whose method and path equal the second pair is recorded after
// this call. A dropped request's connection is closed without an answer. A
// later call replaces the rule; ClearDrop removes it.
func (g *Gateway) DropUntil(dropMethod, dropPath, untilMethod, untilPath string) {
	g.mu.Lock()
	g.drop = &gatewayDropRule{dropMethod: dropMethod, dropPath: dropPath, untilMethod: untilMethod, untilPath: untilPath}
	g.mu.Unlock()
}

// ClearDrop removes the DropUntil rule; a later request is neither dropped nor
// counted as the rule's end.
func (g *Gateway) ClearDrop() {
	g.mu.Lock()
	g.drop = nil
	g.mu.Unlock()
}

// ForgeHeader makes every request forwarded after the call carry value in the
// forwarding header. An empty value turns it off.
func (g *Gateway) ForgeHeader(value string) {
	g.mu.Lock()
	g.forge = value
	g.mu.Unlock()
}

// StripHeader makes every request forwarded after the call carry no forwarding
// header. While both it and ForgeHeader are on, stripping wins.
func (g *Gateway) StripHeader(on bool) {
	g.mu.Lock()
	g.strip = on
	g.mu.Unlock()
}

// DelayUpgrade holds the upstream's answer to an upgrade request for d before
// writing it to the client. Zero turns it off.
func (g *Gateway) DelayUpgrade(d time.Duration) {
	g.mu.Lock()
	g.delayUpgrade = d
	g.mu.Unlock()
}

// PoolUpstream spreads requests over a pool of at most n upstream connections
// kept open. Zero turns the pool off; a negative value is a programming error.
func (g *Gateway) PoolUpstream(n int) {
	if n < 0 {
		panic("node: gateway: negative upstream pool size")
	}
	g.pool.resize(n)
}

// RequestLines returns the request lines read from clients so far, in arrival
// order.
func (g *Gateway) RequestLines() []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]string(nil), g.requestLines...)
}

// UpstreamLocalAddrs returns the local addresses of the upstream connections the
// gateway has dialed so far, in dial order. The upstream sees the address of the
// connection it accepted as its peer, so a test can prove a request reached it
// over a connection the gateway dialed rather than one the client dialed itself.
func (g *Gateway) UpstreamLocalAddrs() []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]string(nil), g.upstreamLocals...)
}

// gatewayRecordLimit bounds the recorded upstream prefix, matching the dial
// proxy's per-connection recording bound.
const gatewayRecordLimit = 1 << 20

// recordingConn records the bytes the gateway exchanges with one upstream
// connection, both what it writes to the relay and what it reads from it, so a
// test can scan the whole gateway-to-relay hop.
type recordingConn struct {
	net.Conn
	gw *Gateway
}

func (c *recordingConn) Write(p []byte) (int, error) {
	n, err := c.Conn.Write(p)
	if n > 0 {
		c.gw.recordUpstream(p[:n])
	}
	return n, err
}

func (c *recordingConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if n > 0 {
		c.gw.recordUpstream(p[:n])
	}
	return n, err
}

// recordUpstream records bytes the gateway exchanged with an upstream
// connection, in either direction, into the shared recorded prefix.
func (g *Gateway) recordUpstream(p []byte) {
	limit := g.recordLimit
	if limit <= 0 {
		limit = gatewayRecordLimit
	}
	g.recMu.Lock()
	defer g.recMu.Unlock()
	g.recTotal += int64(len(p))
	if len(g.recBuf) >= limit {
		g.recTruncated = true
		return
	}
	if room := limit - len(g.recBuf); len(p) > room {
		g.recTruncated = true
		p = p[:room]
	}
	g.recBuf = append(g.recBuf, p...)
}

// UpstreamBytes returns the number of bytes the gateway has read from and
// written to its upstream connections.
func (g *Gateway) UpstreamBytes() int64 {
	g.recMu.Lock()
	defer g.recMu.Unlock()
	return g.recTotal
}

// UpstreamTruncated reports whether the recorded upstream prefix dropped bytes
// because it reached gatewayRecordLimit, so a scan over it may miss a marker.
func (g *Gateway) UpstreamTruncated() bool {
	g.recMu.Lock()
	defer g.recMu.Unlock()
	return g.recTruncated
}

// logf appends one line to the gateway's access log.
func (g *Gateway) logf(format string, args ...any) {
	line := fmt.Sprintf(format, args...)
	g.logMu.Lock()
	g.logLines = append(g.logLines, line)
	if len(g.logLines) > gatewayLogLinesMax {
		g.logLines = g.logLines[1:]
	}
	g.logMu.Unlock()
}

// Log returns a copy of the gateway's access log, one line per client
// connection, request line and answer. It names each request's method and path
// but no query, header or body, so a test can check that a marker never reaches
// it.
func (g *Gateway) Log() []byte {
	g.logMu.Lock()
	defer g.logMu.Unlock()
	return []byte(strings.Join(g.logLines, "\n"))
}

// ScanUpstream reports, for each needle, whether the recorded upstream prefix,
// both directions of the hop, holds it.
func (g *Gateway) ScanUpstream(needles [][]byte) []bool {
	g.recMu.Lock()
	buf := append([]byte(nil), g.recBuf...)
	g.recMu.Unlock()
	found := make([]bool, len(needles))
	for i, needle := range needles {
		found[i] = bytes.Contains(buf, needle)
	}
	return found
}

// ScanUpstreamWebSocket reports, for each needle, whether the recorded
// upstream prefix holds it either in its raw bytes or in the payload of a
// WebSocket frame. A client frame is masked only by XOR, so a relay can read
// its payload; scanning the decoded payload shows what the relay could read.
func (g *Gateway) ScanUpstreamWebSocket(needles [][]byte) []bool {
	g.recMu.Lock()
	buf := append([]byte(nil), g.recBuf...)
	g.recMu.Unlock()
	found := g.ScanUpstreamInto(buf, needles)
	scanWebSocketPayloads(buf, needles, found)
	return found
}

// ScanUpstreamInto reports the raw-byte matches of needles in buf.
func (g *Gateway) ScanUpstreamInto(buf []byte, needles [][]byte) []bool {
	found := make([]bool, len(needles))
	for i, needle := range needles {
		found[i] = bytes.Contains(buf, needle)
	}
	return found
}

// scanWebSocketPayloads unmask every plausible WebSocket frame in data and
// sets found for the needles its payload holds.
func scanWebSocketPayloads(data []byte, needles [][]byte, found []bool) {
	for i := 0; i+2 <= len(data); i++ {
		opcode := data[i] & 0x0f
		switch opcode {
		case 0x0, 0x1, 0x2, 0x8, 0x9, 0xa:
		default:
			continue
		}
		if data[i+1]&0x80 == 0 {
			continue
		}
		length := int(data[i+1] & 0x7f)
		at := i + 2
		switch length {
		case 126:
			if at+2 > len(data) {
				continue
			}
			length = int(binary.BigEndian.Uint16(data[at:]))
			at += 2
		case 127:
			if at+8 > len(data) {
				continue
			}
			long := binary.BigEndian.Uint64(data[at:])
			if long > uint64(len(data)) {
				continue
			}
			length = int(long)
			at += 8
		}
		if length == 0 || length > len(data)-at-4 {
			continue
		}
		mask := data[at : at+4]
		payload := make([]byte, length)
		for j := 0; j < length; j++ {
			payload[j] = data[at+4+j] ^ mask[j%4]
		}
		for n, needle := range needles {
			if !found[n] && bytes.Contains(payload, needle) {
				found[n] = true
			}
		}
	}
}

func (g *Gateway) clientSnapshotLocked() []*gatewayClient {
	clients := make([]*gatewayClient, 0, len(g.clients))
	for c := range g.clients {
		clients = append(clients, c)
	}
	return clients
}

func (g *Gateway) acceptLoop() {
	for {
		conn, err := g.listener.Accept()
		if err != nil {
			return
		}
		c := &gatewayClient{
			gw:       g,
			conn:     conn,
			reader:   bufio.NewReader(conn),
			remote:   conn.RemoteAddr().String(),
			gate:     newGatewayGate(),
			poolMode: g.pool.enabled(),
		}
		c.lastActivity = time.Now()
		if !g.addClient(c) {
			_ = conn.Close()
			continue
		}
		g.logf("connection from %s", c.remote)
		g.wg.Add(1)
		go func() {
			defer g.wg.Done()
			defer g.removeClient(c)
			c.serve()
		}()
	}
}

func (g *Gateway) addClient(c *gatewayClient) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		return false
	}
	g.clients[c] = struct{}{}
	return true
}

func (g *Gateway) removeClient(c *gatewayClient) {
	g.mu.Lock()
	delete(g.clients, c)
	g.mu.Unlock()
}

// runAfterResponse runs the AfterResponse hook when a test set one.
func (g *Gateway) runAfterResponse() {
	if g.afterResponse != nil {
		g.afterResponse()
	}
}

func (g *Gateway) cutLoop() {
	ticker := time.NewTicker(gatewayCutTick)
	defer ticker.Stop()
	for {
		select {
		case <-g.done:
			return
		case now := <-ticker.C:
			g.checkCuts(now)
		}
	}
}

func (g *Gateway) checkCuts(now time.Time) {
	g.mu.Lock()
	d := g.cut
	clients := g.clientSnapshotLocked()
	g.mu.Unlock()
	if d <= 0 {
		return
	}
	for _, c := range clients {
		if c.streamExpired(now, d) {
			c.closeAll()
		}
	}
}

// GatewayRequestUpstream is one request the gateway forwarded: its request
// line, the client connection it arrived on, and the local address of the
// upstream connection it reached the relay on.
type GatewayRequestUpstream struct {
	Line     string
	Client   string
	Upstream string
}

// recordRequest appends the request line, returns it for recordRequestUpstream,
// and reports whether a DropUntil rule drops this request. The append and the
// rule's test share the lock, so the recorded order is the order the rule sees
// and no request slips between the drop and the request that ends it.
func (g *Gateway) recordRequest(req *http.Request) (line string, drop bool) {
	line = req.Method + " " + req.RequestURI + " " + req.Proto
	g.mu.Lock()
	g.requestLines = append(g.requestLines, line)
	if len(g.requestLines) > gatewayRequestLinesMax {
		g.requestLines = g.requestLines[1:]
	}
	rule := g.drop
	if rule != nil {
		if req.Method == rule.untilMethod && req.URL.Path == rule.untilPath {
			rule.ended = true
		} else {
			drop = !rule.ended && req.Method == rule.dropMethod && req.URL.Path == rule.dropPath
		}
	}
	g.mu.Unlock()
	g.logf("request %s %s %s", req.Method, req.URL.Path, req.Proto)
	return line, drop
}

// recordRequestUpstream pairs the request line with the client it arrived from
// and the upstream connection it was forwarded on, so a test can count the
// connections that carried one kind of request.
func (g *Gateway) recordRequestUpstream(line, client string, up *gatewayConn) {
	pair := GatewayRequestUpstream{Line: line, Client: client, Upstream: up.conn.LocalAddr().String()}
	g.mu.Lock()
	g.requestUpstreams = append(g.requestUpstreams, pair)
	if len(g.requestUpstreams) > gatewayRequestLinesMax {
		g.requestUpstreams = g.requestUpstreams[1:]
	}
	g.mu.Unlock()
}

// RequestUpstreams returns the requests the gateway forwarded, each with the
// client it arrived from and the local address of the upstream connection that
// carried it, in forwarding order.
func (g *Gateway) RequestUpstreams() []GatewayRequestUpstream {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]GatewayRequestUpstream(nil), g.requestUpstreams...)
}

func (g *Gateway) headerFaults() (strip bool, forge string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.strip, g.forge
}

func (g *Gateway) bufferOn() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.buffer
}

func (g *Gateway) delayUpgradeNow() time.Duration {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.delayUpgrade
}

// sleep waits d unless the gateway closes first.
func (g *Gateway) sleep(d time.Duration) bool {
	if d <= 0 {
		return true
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-g.done:
		return false
	case <-timer.C:
		return true
	}
}

// gatewayClient is one TLS connection from a client and the exchanges it
// carries.
type gatewayClient struct {
	gw       *Gateway
	conn     net.Conn
	reader   *bufio.Reader
	remote   string
	gate     *gatewayGate
	poolMode bool
	closeOne sync.Once

	mu           sync.Mutex
	closed       bool
	lastPath     string
	lastActivity time.Time
	streamActive bool
	upstream     *gatewayConn
	busyPooled   *gatewayConn
	// busyDone reports that the whole answer of the current exchange has
	// reached the client, so a later client close leaves busyPooled reusable.
	busyDone bool
	pending  []byte

	watchMu   sync.Mutex
	watchStop chan struct{}
	watchDone chan struct{}
}

func (c *gatewayClient) serve() {
	defer c.closeAll()
	for {
		req, err := http.ReadRequest(c.requestReader())
		if err != nil {
			return
		}
		// Record the request as it arrives even while the connection is
		// stalled, so RequestLines keeps arrival order and a later match can
		// select it. A DropUntil rule drops it here, closing the connection
		// without an answer.
		line, drop := c.gw.recordRequest(req)
		if drop {
			return
		}
		c.setLastPath(req.URL.Path)
		// A connection stalled while idle holds here, before it takes an
		// upstream connection, so the stall stays on this connection and a
		// pooled connection is not made busy for a request that waits.
		if !c.gate.wait() {
			return
		}
		// The upstream rode along while the client was idle; stop watching it
		// before this exchange reads its answer.
		c.stopIdleUpstreamWatch()
		upgrade := isUpgradeRequest(req)
		strip, forge := c.gw.headerFaults()

		up, pooled, dedicated, err := c.acquireUpstream(upgrade)
		if err != nil {
			c.writeBadGateway()
			return
		}
		c.gw.recordRequestUpstream(line, c.remote, up)
		if err := c.forwardRequest(req, up, strip, forge); err != nil {
			c.releaseUpstream(up, pooled, dedicated, false)
			return
		}
		// A close of the client while the exchange is in flight ends it.
		c.startClientWatch()
		resp, err := http.ReadResponse(up.rd, req)
		if err != nil {
			c.stopClientWatch()
			c.releaseUpstream(up, pooled, dedicated, false)
			return
		}
		// Interim answers such as 100 Continue and 103 Early Hints precede the
		// final answer; forward them and keep reading.
		for isInterimResponse(resp) {
			if err := c.forwardInterim(resp); err != nil {
				c.stopClientWatch()
				c.releaseUpstream(up, pooled, dedicated, false)
				return
			}
			resp, err = http.ReadResponse(up.rd, req)
			if err != nil {
				c.stopClientWatch()
				c.releaseUpstream(up, pooled, dedicated, false)
				return
			}
		}
		if upgrade {
			if !c.gw.sleep(c.gw.delayUpgradeNow()) {
				_ = resp.Body.Close()
				c.stopClientWatch()
				c.releaseUpstream(up, pooled, dedicated, false)
				return
			}
		}
		if err := c.forwardResponse(req, resp, up, upgrade); err != nil {
			c.stopClientWatch()
			c.releaseUpstream(up, pooled, dedicated, false)
			return
		}
		// The whole answer has reached the client; a test can pause here to
		// close the client before the watcher is stopped. An upgraded
		// connection already stopped the watcher inside forwardResponse.
		if !upgrade {
			c.gw.runAfterResponse()
		}
		c.stopClientWatch()
		if upgrade && resp.StatusCode == http.StatusSwitchingProtocols {
			c.releaseUpstream(up, pooled, dedicated, false)
			return
		}
		reusable := !resp.Close
		if !c.poolMode {
			// Without the pool the client connection owns the upstream
			// connection, so a client request to close ends both.
			reusable = reusable && !req.Close
		}
		c.releaseUpstream(up, pooled, dedicated, reusable)
		if req.Close || resp.Close {
			return
		}
		if !pooled && !dedicated && reusable {
			// Watch the client's own upstream while the client is idle, so an
			// upstream close ends the client connection too.
			c.watchIdleUpstream(up)
		}
	}
}

func (c *gatewayClient) setLastPath(path string) {
	c.mu.Lock()
	c.lastPath = path
	c.mu.Unlock()
}

// requestReader returns the reader for the next request, preferring bytes the
// close watcher read while an exchange was in flight.
func (c *gatewayClient) requestReader() *bufio.Reader {
	c.mu.Lock()
	pending := c.pending
	c.pending = nil
	c.mu.Unlock()
	if len(pending) == 0 {
		return c.reader
	}
	c.reader = bufio.NewReader(io.MultiReader(bytes.NewReader(pending), c.reader))
	return c.reader
}

// startClientWatch notices a client that closes while an exchange is in flight
// and closes the exchange with it. A byte the client sends meanwhile is kept for
// the next request.
func (c *gatewayClient) startClientWatch() {
	c.watchMu.Lock()
	if c.watchStop != nil {
		c.watchMu.Unlock()
		return
	}
	stop := make(chan struct{})
	done := make(chan struct{})
	c.watchStop = stop
	c.watchDone = done
	c.watchMu.Unlock()
	go c.clientWatchLoop(stop, done)
}

func (c *gatewayClient) clientWatchLoop(stop, done chan struct{}) {
	defer close(done)
	buf := make([]byte, 1)
	for {
		c.watchMu.Lock()
		select {
		case <-stop:
			c.watchMu.Unlock()
			return
		default:
		}
		if err := c.conn.SetReadDeadline(time.Now().Add(gatewayClientWatchTick)); err != nil {
			c.watchMu.Unlock()
			c.closeAll()
			return
		}
		c.watchMu.Unlock()
		n, err := c.reader.Read(buf)
		if n > 0 {
			c.mu.Lock()
			c.pending = append(c.pending, buf[:n]...)
			c.mu.Unlock()
			return
		}
		if err != nil {
			c.watchMu.Lock()
			stopped := false
			select {
			case <-stop:
				stopped = true
			default:
			}
			c.watchMu.Unlock()
			if stopped {
				return
			}
			if ne, ok := err.(net.Error); ok && ne.Timeout() {
				continue
			}
			c.closeAll()
			return
		}
	}
}

// stopClientWatch ends the client-close watcher and waits for it to finish
// reading.
func (c *gatewayClient) stopClientWatch() {
	c.watchMu.Lock()
	stop := c.watchStop
	done := c.watchDone
	c.watchStop = nil
	c.watchDone = nil
	if stop == nil {
		c.watchMu.Unlock()
		return
	}
	close(stop)
	// Waking the blocked read now makes the stop prompt.
	_ = c.conn.SetReadDeadline(time.Now())
	c.watchMu.Unlock()
	<-done
	_ = c.conn.SetReadDeadline(time.Time{})
}

// watchIdleUpstream watches the client's own upstream connection while the
// client is idle, so an upstream close ends the client connection.
func (c *gatewayClient) watchIdleUpstream(up *gatewayConn) {
	up.watchIdle(c.closeAll)
}

// stopIdleUpstreamWatch ends the idle-upstream watcher before an exchange reads
// the upstream's answer.
func (c *gatewayClient) stopIdleUpstreamWatch() {
	c.mu.Lock()
	up := c.upstream
	c.mu.Unlock()
	if up != nil {
		up.stopIdleWatch()
	}
}

func (c *gatewayClient) matches(match GatewayMatch) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if match.Remote != "" && match.Remote != c.remote {
		return false
	}
	if match.Path != "" && !strings.HasPrefix(c.lastPath, match.Path) {
		return false
	}
	return true
}

func (c *gatewayClient) acquireUpstream(upgrade bool) (*gatewayConn, bool, bool, error) {
	if upgrade {
		if c.poolMode {
			conn, err := c.gw.dialUpstream()
			if err != nil {
				return nil, false, false, err
			}
			// The dedicated connection is the client's alone, so Close and a
			// client close must find it.
			if !c.registerUpstream(conn) {
				_ = conn.conn.Close()
				return nil, false, false, errGatewayClosed
			}
			return conn, false, true, nil
		}
		up, err := c.defaultUpstream()
		if err != nil {
			return nil, false, false, err
		}
		return up, false, false, nil
	}
	if c.poolMode {
		conn, err := c.gw.pool.acquire()
		if err != nil {
			return nil, false, false, err
		}
		if !c.setBusyPooled(conn) {
			c.gw.pool.release(conn, false)
			return nil, false, false, errGatewayClosed
		}
		return conn, true, false, nil
	}
	up, err := c.defaultUpstream()
	if err != nil {
		return nil, false, false, err
	}
	return up, false, false, nil
}

func (c *gatewayClient) defaultUpstream() (*gatewayConn, error) {
	c.mu.Lock()
	up := c.upstream
	c.mu.Unlock()
	if up != nil {
		return up, nil
	}
	conn, err := c.gw.dialUpstream()
	if err != nil {
		return nil, err
	}
	if !c.registerUpstream(conn) {
		_ = conn.conn.Close()
		return nil, errGatewayClosed
	}
	return conn, nil
}

// registerUpstream records up as the client's own connection unless the client
// already closed. A connection dialed while Close ran is closed rather than
// left behind it.
func (c *gatewayClient) registerUpstream(up *gatewayConn) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return false
	}
	c.upstream = up
	return true
}

func (c *gatewayClient) setBusyPooled(conn *gatewayConn) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return false
	}
	c.busyPooled = conn
	c.busyDone = false
	return true
}

func (c *gatewayClient) clearBusyPooled() *gatewayConn {
	c.mu.Lock()
	defer c.mu.Unlock()
	conn := c.busyPooled
	c.busyPooled = nil
	return conn
}

// markResponseDone records that the whole answer has reached the client. A
// client close from then on leaves a busy pooled upstream connection reusable;
// only a close during the exchange closes it.
func (c *gatewayClient) markResponseDone() {
	c.mu.Lock()
	c.busyDone = true
	c.mu.Unlock()
}

func (c *gatewayClient) releaseUpstream(up *gatewayConn, pooled, dedicated, reusable bool) {
	switch {
	case dedicated:
		c.mu.Lock()
		if c.upstream == up {
			c.upstream = nil
		}
		c.mu.Unlock()
		_ = up.conn.Close()
	case pooled:
		if c.clearBusyPooled() == up {
			c.gw.pool.release(up, reusable)
		}
	default:
		if !reusable {
			c.mu.Lock()
			if c.upstream == up {
				c.upstream = nil
			}
			c.mu.Unlock()
			_ = up.conn.Close()
		}
	}
}

func (c *gatewayClient) beginStream() {
	c.mu.Lock()
	c.streamActive = true
	c.lastActivity = time.Now()
	c.mu.Unlock()
}

func (c *gatewayClient) endStream() {
	c.mu.Lock()
	c.streamActive = false
	c.mu.Unlock()
}

func (c *gatewayClient) noteStreamBytes() {
	c.mu.Lock()
	c.lastActivity = time.Now()
	c.mu.Unlock()
}

func (c *gatewayClient) baselineCut(now time.Time) {
	c.mu.Lock()
	if c.streamActive && c.lastActivity.Before(now) {
		c.lastActivity = now
	}
	c.mu.Unlock()
}

func (c *gatewayClient) streamExpired(now time.Time, d time.Duration) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.streamActive && now.Sub(c.lastActivity) >= d
}

func (c *gatewayClient) closeAll() {
	c.closeOne.Do(func() {
		c.gate.close()
		c.mu.Lock()
		c.closed = true
		up := c.upstream
		c.upstream = nil
		busy := c.busyPooled
		// A close after the whole answer reached the client leaves the busy
		// pooled connection for the serve loop to return to the pool; only a
		// connection busy with an unfinished exchange is closed here.
		completed := c.busyDone
		if !completed {
			c.busyPooled = nil
		}
		c.mu.Unlock()
		_ = c.conn.Close()
		if up != nil {
			_ = up.conn.Close()
		}
		if busy != nil && !completed {
			c.gw.pool.release(busy, false)
		}
	})
}

func (c *gatewayClient) forwardRequest(req *http.Request, up *gatewayConn, strip bool, forge string) error {
	if !c.gate.wait() {
		return errGatewayClosed
	}
	headers := cloneGatewayHeader(req.Header)
	upgrade := isUpgradeRequest(req)
	// Removing hop-by-hop headers first lets a client's Connection header drop
	// its own named headers without dropping the forwarding header the gateway
	// adds.
	removeHopByHop(headers, upgrade)
	applyForwardingHeader(headers, c.gw.header, strip, forge, clientIP(c.remote))
	chunked := headerHasToken(req.TransferEncoding, "chunked")
	switch {
	case upgrade:
	case chunked:
		headers.Set("Transfer-Encoding", "chunked")
	}
	// A pooled connection is shared, so the client's wish to close its own
	// connection must not close the upstream one.
	if req.Close && !upgrade && !c.poolMode {
		headers.Set("Connection", "close")
	}

	w := bufio.NewWriter(up.conn)
	if _, err := fmt.Fprintf(w, "%s %s %s\r\n", req.Method, req.RequestURI, req.Proto); err != nil {
		return err
	}
	if req.Host != "" {
		if _, err := fmt.Fprintf(w, "Host: %s\r\n", req.Host); err != nil {
			return err
		}
	}
	if err := writeGatewayHeaders(w, headers); err != nil {
		return err
	}
	if err := w.Flush(); err != nil {
		return err
	}
	if req.Body == nil || req.Body == http.NoBody {
		return nil
	}
	if chunked || req.ContentLength > 0 {
		return c.copyRequestBody(w, req.Body, chunked)
	}
	return nil
}

func (c *gatewayClient) copyRequestBody(w *bufio.Writer, body io.Reader, chunked bool) error {
	var sink gatewayBodySink = &gatewayRawSink{w: w}
	if chunked {
		sink = &gatewayChunkSink{w: w}
	}
	buf := make([]byte, gatewayReadChunk)
	for {
		if !c.gate.wait() {
			return errGatewayClosed
		}
		n, err := body.Read(buf)
		if n > 0 {
			if !c.gate.wait() {
				return errGatewayClosed
			}
			if werr := sink.write(buf[:n]); werr != nil {
				return werr
			}
			if werr := w.Flush(); werr != nil {
				return werr
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return err
		}
	}
	if ferr := sink.finish(); ferr != nil {
		return ferr
	}
	return w.Flush()
}

func (c *gatewayClient) forwardResponse(req *http.Request, resp *http.Response, up *gatewayConn, upgrade bool) error {
	if !c.gate.wait() {
		return errGatewayClosed
	}
	c.gw.logf("answer %s", resp.Status)
	headers := cloneGatewayHeader(resp.Header)
	upgradeAccepted := upgrade && resp.StatusCode == http.StatusSwitchingProtocols
	removeHopByHop(headers, upgradeAccepted)
	chunked := headerHasToken(resp.TransferEncoding, "chunked")
	hasBody := responseHasBody(resp, req.Method)
	streamed := isStreamedResponse(resp)
	if chunked && !upgradeAccepted {
		headers.Set("Transfer-Encoding", "chunked")
	}
	if resp.Close && !upgradeAccepted {
		headers.Set("Connection", "close")
	}
	// When the answer carries no body bytes, the header flush completes it, so
	// mark it done before that flush; otherwise the body's final flush does.
	if !hasBody || (!upgradeAccepted && !chunked && !streamed && resp.ContentLength == 0) {
		c.markResponseDone()
	}

	w := bufio.NewWriter(c.conn)
	if _, err := fmt.Fprintf(w, "%s %s\r\n", resp.Proto, resp.Status); err != nil {
		return err
	}
	if err := writeGatewayHeaders(w, headers); err != nil {
		return err
	}
	if err := w.Flush(); err != nil {
		return err
	}

	if upgradeAccepted {
		// The upgraded connection watches both sides itself.
		c.stopClientWatch()
		return c.copyUpgraded(up, w)
	}
	if !hasBody {
		_ = resp.Body.Close()
		return nil
	}
	buffer := streamed && c.gw.bufferOn()
	if streamed {
		c.beginStream()
	}
	err := c.copyResponseBody(w, resp.Body, resp.ContentLength, chunked, streamed, buffer)
	if streamed {
		c.endStream()
	}
	_ = resp.Body.Close()
	return err
}

// forwardInterim writes an interim answer such as 100 Continue or 103 Early
// Hints and leaves the exchange open for the final answer.
func (c *gatewayClient) forwardInterim(resp *http.Response) error {
	if !c.gate.wait() {
		return errGatewayClosed
	}
	headers := cloneGatewayHeader(resp.Header)
	removeHopByHop(headers, false)
	w := bufio.NewWriter(c.conn)
	if _, err := fmt.Fprintf(w, "%s %s\r\n", resp.Proto, resp.Status); err != nil {
		return err
	}
	if err := writeGatewayHeaders(w, headers); err != nil {
		return err
	}
	if err := w.Flush(); err != nil {
		return err
	}
	return resp.Body.Close()
}

func (c *gatewayClient) copyResponseBody(w *bufio.Writer, body io.Reader, contentLength int64, chunked, streamed, buffer bool) error {
	var sink gatewayBodySink = &gatewayRawSink{w: w}
	if chunked {
		sink = &gatewayChunkSink{w: w}
	}
	if streamed && buffer {
		sink = &gatewayBufferSink{inner: sink}
	}
	buf := make([]byte, gatewayReadChunk)
	remaining := contentLength
	for {
		if !c.gate.wait() {
			return errGatewayClosed
		}
		n, err := body.Read(buf)
		if n > 0 {
			if !c.gate.wait() {
				return errGatewayClosed
			}
			// A Content-Length body is whole once its last byte is written,
			// which the client may see at this flush before the loop reads EOF;
			// mark it done before that flush unless the buffer holds bytes back.
			if !buffer && remaining >= 0 && int64(n) >= remaining {
				c.markResponseDone()
			}
			if werr := sink.write(buf[:n]); werr != nil {
				return werr
			}
			if werr := w.Flush(); werr != nil {
				return werr
			}
			if remaining >= 0 {
				remaining -= int64(n)
			}
			if streamed {
				c.noteStreamBytes()
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return err
		}
	}
	// Finishing completes a chunked answer or flushes the bytes a buffer held
	// back, so mark it done before that flush too.
	c.markResponseDone()
	if ferr := sink.finish(); ferr != nil {
		return ferr
	}
	return w.Flush()
}

// copyUpgraded copies bytes both ways after a 101 answer until either side ends
// and then closes both connections.
func (c *gatewayClient) copyUpgraded(up *gatewayConn, w *bufio.Writer) error {
	if err := w.Flush(); err != nil {
		return err
	}
	c.beginStream()
	defer c.endStream()
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		c.rawCopy(up.conn, c.requestReader())
		// Closing both ends ends the other copy even when the upstream side has
		// nothing more to say.
		_ = up.conn.Close()
		c.closeAll()
	}()
	go func() {
		defer wg.Done()
		c.rawCopy(c.conn, up.rd)
		_ = up.conn.Close()
		c.closeAll()
	}()
	wg.Wait()
	return nil
}

func (c *gatewayClient) rawCopy(dst net.Conn, src io.Reader) {
	buf := make([]byte, gatewayReadChunk)
	for {
		if !c.gate.wait() {
			return
		}
		n, err := src.Read(buf)
		if n > 0 {
			if !c.gate.wait() {
				return
			}
			if _, werr := dst.Write(buf[:n]); werr != nil {
				return
			}
			c.noteStreamBytes()
		}
		if err != nil {
			return
		}
	}
}

func (c *gatewayClient) writeBadGateway() {
	c.gw.logf("answer 502 Bad Gateway")
	body := gatewayUpstreamUnreachable
	head := "HTTP/1.1 502 Bad Gateway\r\n" +
		"Content-Type: text/plain; charset=utf-8\r\n" +
		"Content-Length: " + strconv.Itoa(len(body)) + "\r\n" +
		"Connection: close\r\n\r\n"
	_ = c.conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
	_, _ = io.WriteString(c.conn, head+body)
}

// gatewayGate holds forwarding on a client connection without closing it.
type gatewayGate struct {
	mu      sync.Mutex
	cond    *sync.Cond
	stalled bool
	closed  bool
}

func newGatewayGate() *gatewayGate {
	g := &gatewayGate{}
	g.cond = sync.NewCond(&g.mu)
	return g
}

// wait blocks while the gate is stalled and reports false once it is closed.
func (g *gatewayGate) wait() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	for g.stalled && !g.closed {
		g.cond.Wait()
	}
	return !g.closed
}

func (g *gatewayGate) stall() {
	g.mu.Lock()
	g.stalled = true
	g.mu.Unlock()
}

func (g *gatewayGate) unstall() {
	g.mu.Lock()
	g.stalled = false
	g.cond.Broadcast()
	g.mu.Unlock()
}

func (g *gatewayGate) close() {
	g.mu.Lock()
	g.closed = true
	g.cond.Broadcast()
	g.mu.Unlock()
}

// gatewayConn is one plain connection to the upstream and its buffered reader.
type gatewayConn struct {
	conn net.Conn
	rd   *bufio.Reader
	// tracked reports whether the pool counts this connection in its open
	// total.
	tracked bool

	idleMu   sync.Mutex
	idleStop chan struct{}
	idleDone chan struct{}
}

func newGatewayConn(conn net.Conn) *gatewayConn {
	return &gatewayConn{conn: conn, rd: bufio.NewReader(conn)}
}

// watchIdle starts watching the connection while it carries no exchange. The
// connection should carry nothing, so bytes or an end mean it must not be used
// again; onEnd runs once in that case.
func (c *gatewayConn) watchIdle(onEnd func()) {
	c.idleMu.Lock()
	if c.idleStop != nil {
		c.idleMu.Unlock()
		return
	}
	stop := make(chan struct{})
	done := make(chan struct{})
	c.idleStop = stop
	c.idleDone = done
	c.idleMu.Unlock()
	go c.watchIdleLoop(stop, done, onEnd)
}

func (c *gatewayConn) watchIdleLoop(stop, done chan struct{}, onEnd func()) {
	defer close(done)
	buf := make([]byte, 1)
	for {
		c.idleMu.Lock()
		select {
		case <-stop:
			c.idleMu.Unlock()
			return
		default:
		}
		if err := c.conn.SetReadDeadline(time.Now().Add(gatewayIdleTick)); err != nil {
			c.idleMu.Unlock()
			onEnd()
			return
		}
		c.idleMu.Unlock()
		n, err := c.rd.Read(buf)
		if n > 0 {
			onEnd()
			return
		}
		if err != nil {
			c.idleMu.Lock()
			stopped := false
			select {
			case <-stop:
				stopped = true
			default:
			}
			c.idleMu.Unlock()
			if stopped {
				return
			}
			if ne, ok := err.(net.Error); ok && ne.Timeout() {
				continue
			}
			onEnd()
			return
		}
	}
}

// stopIdleWatch ends the idle watcher and waits for it to stop reading before
// an exchange uses the connection.
func (c *gatewayConn) stopIdleWatch() {
	c.idleMu.Lock()
	stop := c.idleStop
	done := c.idleDone
	c.idleStop = nil
	c.idleDone = nil
	if stop == nil {
		c.idleMu.Unlock()
		return
	}
	close(stop)
	_ = c.conn.SetReadDeadline(time.Now())
	c.idleMu.Unlock()
	<-done
	_ = c.conn.SetReadDeadline(time.Time{})
}

// probeIdle reports whether an idle connection is still open. An idle upstream
// sends nothing, so a short read that times out means open, while an end or
// data means the connection must be discarded.
func probeIdle(conn *gatewayConn) bool {
	if err := conn.conn.SetReadDeadline(time.Now().Add(gatewayPoolProbe)); err != nil {
		return false
	}
	buf := make([]byte, 1)
	n, err := conn.rd.Read(buf)
	_ = conn.conn.SetReadDeadline(time.Time{})
	if n > 0 {
		return false
	}
	if err == nil {
		return false
	}
	ne, ok := err.(net.Error)
	return ok && ne.Timeout()
}

func (g *Gateway) dialUpstream() (*gatewayConn, error) {
	d := net.Dialer{Timeout: dialTimeout}
	conn, err := d.Dial("tcp", g.upstream)
	if err != nil {
		return nil, err
	}
	g.mu.Lock()
	g.upstreamLocals = append(g.upstreamLocals, conn.LocalAddr().String())
	g.mu.Unlock()
	return newGatewayConn(&recordingConn{Conn: conn, gw: g}), nil
}

// gatewayPool keeps up to size upstream connections open and hands them to
// requests of client connections that started with the pool on.
type gatewayPool struct {
	gw   *Gateway
	mu   sync.Mutex
	cond *sync.Cond
	size int
	idle []*gatewayConn
	open int
	done bool
}

func newGatewayPool(gw *Gateway) *gatewayPool {
	p := &gatewayPool{gw: gw}
	p.cond = sync.NewCond(&p.mu)
	return p
}

func (p *gatewayPool) enabled() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.size > 0 && !p.done
}

// acquire returns a pooled connection, opening one while fewer than size are
// open and otherwise reusing the idle one used least recently.
func (p *gatewayPool) acquire() (*gatewayConn, error) {
	p.mu.Lock()
	for {
		if p.done {
			p.mu.Unlock()
			return nil, errGatewayClosed
		}
		if p.size == 0 {
			p.mu.Unlock()
			return p.gw.dialUpstream()
		}
		if p.open < p.size {
			p.open++
			p.mu.Unlock()
			conn, err := p.gw.dialUpstream()
			if err != nil {
				p.mu.Lock()
				p.open--
				p.cond.Broadcast()
				p.mu.Unlock()
				return nil, err
			}
			conn.tracked = true
			return conn, nil
		}
		if len(p.idle) > 0 {
			conn := p.idle[0]
			p.idle = p.idle[1:]
			p.mu.Unlock()
			if !probeIdle(conn) {
				// The upstream closed this idle connection; drop it and let a
				// later request open a replacement.
				p.mu.Lock()
				p.open--
				p.cond.Broadcast()
				p.mu.Unlock()
				_ = conn.conn.Close()
				p.mu.Lock()
				continue
			}
			return conn, nil
		}
		p.cond.Wait()
	}
}

// release returns a connection to the pool, or closes it when it cannot be
// reused or the pool is smaller than the connections open.
func (p *gatewayPool) release(conn *gatewayConn, reusable bool) {
	if conn == nil {
		return
	}
	p.mu.Lock()
	if !conn.tracked {
		p.mu.Unlock()
		_ = conn.conn.Close()
		return
	}
	if !reusable || p.done || p.size == 0 || p.open > p.size {
		p.open--
		p.cond.Broadcast()
		p.mu.Unlock()
		_ = conn.conn.Close()
		return
	}
	p.idle = append(p.idle, conn)
	p.cond.Broadcast()
	p.mu.Unlock()
}

// resize switches the pool to size, closing idle connections beyond it at once.
func (p *gatewayPool) resize(size int) {
	p.mu.Lock()
	p.size = size
	var closers []*gatewayConn
	for p.open > p.size && len(p.idle) > 0 {
		conn := p.idle[0]
		p.idle = p.idle[1:]
		p.open--
		closers = append(closers, conn)
	}
	p.cond.Broadcast()
	p.mu.Unlock()
	for _, conn := range closers {
		_ = conn.conn.Close()
	}
}

func (p *gatewayPool) close() {
	p.mu.Lock()
	p.done = true
	idle := p.idle
	p.idle = nil
	p.open -= len(idle)
	p.cond.Broadcast()
	p.mu.Unlock()
	for _, conn := range idle {
		_ = conn.conn.Close()
	}
}

// gatewayBodySink writes one response or request body to the client or the
// upstream.
type gatewayBodySink interface {
	write(p []byte) error
	finish() error
}

type gatewayRawSink struct{ w *bufio.Writer }

func (s *gatewayRawSink) write(p []byte) error {
	_, err := s.w.Write(p)
	return err
}

func (s *gatewayRawSink) finish() error { return nil }

type gatewayChunkSink struct{ w *bufio.Writer }

func (s *gatewayChunkSink) write(p []byte) error {
	if len(p) == 0 {
		return nil
	}
	if _, err := fmt.Fprintf(s.w, "%x\r\n", len(p)); err != nil {
		return err
	}
	if _, err := s.w.Write(p); err != nil {
		return err
	}
	_, err := s.w.WriteString("\r\n")
	return err
}

func (s *gatewayChunkSink) finish() error {
	_, err := s.w.WriteString("0\r\n\r\n")
	return err
}

// gatewayBufferSink holds bytes until they reach the flush size, writes them,
// then starts holding again.
type gatewayBufferSink struct {
	inner gatewayBodySink
	held  []byte
}

func (s *gatewayBufferSink) write(p []byte) error {
	s.held = append(s.held, p...)
	if len(s.held) < gatewayBufferFlushBytes {
		return nil
	}
	data := s.held
	s.held = nil
	return s.inner.write(data)
}

func (s *gatewayBufferSink) finish() error {
	if len(s.held) > 0 {
		if err := s.inner.write(s.held); err != nil {
			return err
		}
		s.held = nil
	}
	return s.inner.finish()
}

func cloneGatewayHeader(h http.Header) http.Header {
	out := make(http.Header, len(h))
	for name, values := range h {
		out[name] = append([]string(nil), values...)
	}
	return out
}

var gatewayHopHeaders = []string{
	"Connection",
	"Proxy-Connection",
	"Keep-Alive",
	"Proxy-Authenticate",
	"Proxy-Authorization",
	"Te",
	"Trailer",
	"Transfer-Encoding",
	"Upgrade",
}

// removeHopByHop removes the hop-by-hop headers from h, keeping Connection and
// Upgrade on an upgrade exchange.
func removeHopByHop(h http.Header, upgrade bool) {
	for _, value := range h.Values("Connection") {
		for _, token := range strings.Split(value, ",") {
			if token = strings.TrimSpace(token); token != "" {
				if upgrade && (strings.EqualFold(token, "connection") || strings.EqualFold(token, "upgrade")) {
					continue
				}
				h.Del(token)
			}
		}
	}
	for _, name := range gatewayHopHeaders {
		if upgrade && (http.CanonicalHeaderKey(name) == "Connection" || http.CanonicalHeaderKey(name) == "Upgrade") {
			continue
		}
		h.Del(name)
	}
}

func writeGatewayHeaders(w *bufio.Writer, h http.Header) error {
	names := make([]string, 0, len(h))
	for name := range h {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		for _, value := range h[name] {
			if _, err := fmt.Fprintf(w, "%s: %s\r\n", name, value); err != nil {
				return err
			}
		}
	}
	_, err := w.WriteString("\r\n")
	return err
}

// applyForwardingHeader writes the client's IP address into the forwarding
// header name according to the X-Forwarded-For, Forwarded or plain rule.
func applyForwardingHeader(h http.Header, name string, strip bool, forge string, ip string) {
	if strip {
		h.Del(name)
		return
	}
	if forge != "" {
		h.Set(name, forge)
		return
	}
	existing := strings.Join(h.Values(name), ", ")
	switch http.CanonicalHeaderKey(name) {
	case "X-Forwarded-For":
		if existing != "" {
			h.Set(name, existing+", "+ip)
		} else {
			h.Set(name, ip)
		}
	case "Forwarded":
		value := "for=" + ip
		if strings.Contains(ip, ":") {
			value = `for="[` + ip + `]"`
		}
		if existing != "" {
			h.Set(name, existing+", "+value)
		} else {
			h.Set(name, value)
		}
	default:
		h.Set(name, ip)
	}
}

func clientIP(remote string) string {
	host, _, err := net.SplitHostPort(remote)
	if err != nil {
		return remote
	}
	return host
}

func isUpgradeRequest(req *http.Request) bool {
	if req.Header.Get("Upgrade") == "" {
		return false
	}
	for _, value := range req.Header.Values("Connection") {
		for _, token := range strings.Split(value, ",") {
			if strings.EqualFold(strings.TrimSpace(token), "upgrade") {
				return true
			}
		}
	}
	return false
}

func headerHasToken(values []string, want string) bool {
	for _, value := range values {
		for _, token := range strings.Split(value, ",") {
			if strings.EqualFold(strings.TrimSpace(token), want) {
				return true
			}
		}
	}
	return false
}

func isStreamedResponse(resp *http.Response) bool {
	contentType := resp.Header.Get("Content-Type")
	mediaType, _, err := mime.ParseMediaType(contentType)
	if err != nil {
		mediaType = contentType
	}
	return strings.EqualFold(strings.TrimSpace(mediaType), "text/event-stream")
}

// isInterimResponse reports whether resp is a 1xx answer other than the 101
// that ends an upgrade.
func isInterimResponse(resp *http.Response) bool {
	return resp.StatusCode >= 100 && resp.StatusCode < 200 && resp.StatusCode != http.StatusSwitchingProtocols
}

func responseHasBody(resp *http.Response, method string) bool {
	if method == http.MethodHead {
		return false
	}
	switch {
	case resp.StatusCode >= 100 && resp.StatusCode < 200:
		return false
	case resp.StatusCode == http.StatusNoContent, resp.StatusCode == http.StatusNotModified:
		return false
	}
	return true
}

func validGatewayHeaderName(name string) bool {
	if name == "" {
		return false
	}
	for i := 0; i < len(name); i++ {
		b := name[i]
		switch {
		case b >= 'a' && b <= 'z', b >= 'A' && b <= 'Z', b >= '0' && b <= '9':
			continue
		}
		switch b {
		case '!', '#', '$', '%', '&', '\'', '*', '+', '-', '.', '^', '_', '`', '|', '~':
			continue
		}
		return false
	}
	return true
}
