package node

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

// dialTimeout bounds one upstream dial, so a connection to a black hole answers
// instead of waiting forever.
const dialTimeout = 10 * time.Second

// maxUnixSocketPath is the longest unix socket path that binds and connects on
// both linux and darwin.
const maxUnixSocketPath = 103

// DialRule tells the proxies how to treat connections to its targets.
type DialRule struct {
	// Targets name requested host:port pairs, host names or IP addresses.
	Targets []string
	// Action is "refuse", "hold" or "reset_on_data".
	Action string
	// Purpose, when non-empty, limits the rule to connections dialed with
	// exactly that purpose; empty applies it to every connection to its targets.
	Purpose string
}

// DialConn is one dial attempt or relayed connection the proxy recorded.
type DialConn struct {
	// ID names the attempt within this proxy.
	ID string
	// Network is the DIAL request's network: tcp, tcp4 or tcp6.
	Network string
	// Target is the requested host:port.
	Target string
	// Local and Remote are the upstream connection's addresses once connected.
	Local  string
	Remote string
	// Outcome is "" while the attempt is pending (held or dialing), then one
	// of "connected", "refused", "unreachable", "timeout" or "lookup".
	Outcome string
	// State is "held", "dialing", "open" or "closed".
	State string
	// CloseBy is "" until the connection closes, then "client", "target" or
	// "proxy".
	CloseBy string
	// Origin is "product" for a dial that arrived on the socket from another
	// process and "agent" for one made through DialProxy.Dial.
	Origin string
	// PID is the dialing process's pid, or 0 when it could not be read.
	PID int
	// Purpose is the purpose the dial carried, or "" when it carried none.
	Purpose string
	// At is when the DIAL line arrived.
	At time.Time
	// ConnectedAt is when the upstream dial succeeded.
	ConnectedAt time.Time
	// ClosedAt is when the connection ended.
	ClosedAt time.Time
	// BytesUp, BytesDown and BytesHeld are the bytes copied and still held.
	BytesUp   int64
	BytesDown int64
	BytesHeld int64
}

// ConnMatch selects connections; an empty field matches anything, and Local and
// Remote match in either orientation.
type ConnMatch struct {
	ID     string
	Local  string
	Remote string
	Target string
	// Purpose, when non-empty, limits the match to connections dialed with that
	// purpose; empty matches connections with and without one.
	Purpose string
}

// DialProxy serves the PEERS_TEST_DIAL_PROXY wire protocol on a unix socket. It
// resolves a name through its hosts table first, judges the resolved address
// against its rules, dials the target as the current account, and relays the
// connection through the stream core.
type DialProxy struct {
	socket     string
	socketInfo os.FileInfo
	listener   net.Listener
	wg         sync.WaitGroup

	mu       sync.Mutex
	closed   bool
	conns    []*dialConn
	byID     map[string]*dialConn
	clients  map[net.Conn]struct{}
	connSeq  int
	rules    []dialRule
	ruleSeq  int
	hosts    map[string]string
	records  []recordRule
	stalls   map[string][]*stream
	stallSeq int
}

type dialRule struct {
	id      string
	targets []string
	action  string
	purpose string
}

type recordRule struct {
	target string
	limit  int
}

// StartDialProxy listens on socket, created with mode 0600, and serves dial
// requests until Close is called. The socket is bound under a temporary name,
// chmodded, and renamed into place, so it never appears at socket with the
// umask's mode.
func StartDialProxy(socket string) (*DialProxy, error) {
	if socket == "" {
		return nil, errors.New("node: dial proxy: empty socket path")
	}
	if !peerPIDSupported() {
		return nil, errors.New("node: dial proxy: peer credentials are not supported on this platform")
	}
	if len(socket) > maxUnixSocketPath {
		return nil, fmt.Errorf("node: dial proxy: socket path %s is longer than %d bytes", socket, maxUnixSocketPath)
	}
	dir := filepath.Dir(socket)
	tmpDir, err := os.MkdirTemp(dir, ".dp")
	if err != nil {
		return nil, fmt.Errorf("node: dial proxy: create a temporary directory under %s: %w", dir, err)
	}
	cleanup := func() { _ = os.RemoveAll(tmpDir) }
	listenPath := filepath.Join(tmpDir, "s")
	if len(listenPath) > maxUnixSocketPath {
		cleanup()
		return nil, fmt.Errorf("node: dial proxy: temporary socket path %s is longer than %d bytes", listenPath, maxUnixSocketPath)
	}
	listener, err := net.Listen("unix", listenPath)
	if err != nil {
		cleanup()
		return nil, fmt.Errorf("node: dial proxy: listen on %s: %w", listenPath, err)
	}
	if err := os.Chmod(listenPath, 0o600); err != nil {
		_ = listener.Close()
		cleanup()
		return nil, fmt.Errorf("node: dial proxy: chmod %s: %w", listenPath, err)
	}
	if err := os.Rename(listenPath, socket); err != nil {
		_ = listener.Close()
		cleanup()
		return nil, fmt.Errorf("node: dial proxy: rename %s to %s: %w", listenPath, socket, err)
	}
	cleanup()
	if unixListener, ok := listener.(*net.UnixListener); ok {
		unixListener.SetUnlinkOnClose(false)
	}
	info, err := os.Stat(socket)
	if err != nil {
		_ = listener.Close()
		return nil, fmt.Errorf("node: dial proxy: stat %s: %w", socket, err)
	}
	p := &DialProxy{
		socket:     socket,
		socketInfo: info,
		listener:   listener,
		byID:       make(map[string]*dialConn),
		clients:    make(map[net.Conn]struct{}),
		hosts:      make(map[string]string),
		stalls:     make(map[string][]*stream),
	}
	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		p.acceptLoop()
	}()
	return p, nil
}

// Close stops the listener and closes every client and relayed connection. It
// is idempotent.
func (p *DialProxy) Close() error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil
	}
	p.closed = true
	clients := make([]net.Conn, 0, len(p.clients))
	for c := range p.clients {
		clients = append(clients, c)
	}
	conns := append([]*dialConn(nil), p.conns...)
	p.mu.Unlock()

	_ = p.listener.Close()
	for _, c := range clients {
		_ = c.Close()
	}
	for _, dc := range conns {
		if s := dc.streamSnapshot(); s != nil {
			s.close()
		}
	}
	p.wg.Wait()
	if info, err := os.Stat(p.socket); err == nil && os.SameFile(p.socketInfo, info) {
		_ = os.Remove(p.socket)
	}
	return nil
}

func (p *DialProxy) acceptLoop() {
	for {
		conn, err := p.listener.Accept()
		if err != nil {
			return
		}
		if !p.addClient(conn) {
			_ = conn.Close()
			continue
		}
		p.wg.Add(1)
		go func() {
			defer p.wg.Done()
			defer p.removeClient(conn)
			p.serve(conn)
		}()
	}
}

func (p *DialProxy) addClient(c net.Conn) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return false
	}
	p.clients[c] = struct{}{}
	return true
}

func (p *DialProxy) removeClient(c net.Conn) {
	p.mu.Lock()
	delete(p.clients, c)
	p.mu.Unlock()
}

func (p *DialProxy) serve(client net.Conn) {
	defer func() { _ = client.Close() }()

	_ = client.SetReadDeadline(time.Now().Add(30 * time.Second))
	line, err := readLine(client)
	_ = client.SetReadDeadline(time.Time{})
	if err != nil {
		return
	}
	network, addr, purpose, ok := parseDialLine(line)
	if !ok {
		_ = writeReply(client, "ERR lookup malformed DIAL line")
		return
	}
	pid := peerPID(client)
	origin := "product"
	if pid != 0 && pid == os.Getpid() {
		origin = "agent"
	}
	dc := p.newConn(network, addr, purpose, origin, pid)
	p.handleClient(client, dc)
}

func (p *DialProxy) newConn(network, target, purpose, origin string, pid int) *dialConn {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.connSeq++
	dc := &dialConn{
		id:      fmt.Sprintf("conn-%d", p.connSeq),
		network: network,
		target:  target,
		purpose: purpose,
		origin:  origin,
		pid:     pid,
		at:      time.Now(),
		state:   "dialing",
	}
	p.conns = append(p.conns, dc)
	p.byID[dc.id] = dc
	return dc
}

func (p *DialProxy) handleClient(client net.Conn, dc *dialConn) {
	var pending []byte

	addrs, code, text := p.resolve(dc.network, dc.target)
	if code != "" {
		dc.finish(code, "proxy")
		_ = writeReply(client, "ERR "+code+" "+text)
		return
	}
	dc.setAddresses(addrs)

	// A hold rule answers nothing until it is removed or the client leaves; the
	// dial is then judged by the rules in force.
	for p.matchRule("hold", dc) {
		dc.setState("held")
		dc.setOutcome("")
		if p.waitHold(client, dc, &pending) {
			dc.finish("", "client")
			return
		}
		dc.setState("dialing")
	}
	if p.matchRule("refuse", dc) {
		dc.finish("refused", "proxy")
		_ = writeReply(client, "ERR refused refused by rule")
		return
	}

	upstream, code, text, abandoned := p.dialUpstream(client, dc, &pending)
	if abandoned {
		dc.finish("", "client")
		return
	}
	if upstream == nil {
		dc.finish(code, "proxy")
		_ = writeReply(client, "ERR "+code+" "+text)
		return
	}
	p.relay(client, upstream, dc, pending)
}

// waitHold waits until no hold rule matches dc, reporting true when the client
// closed first. Bytes the client sends while held are kept in pending.
func (p *DialProxy) waitHold(client net.Conn, dc *dialConn, pending *[]byte) bool {
	for p.matchRule("hold", dc) {
		if clientGone(client, pending) {
			return true
		}
	}
	return false
}

// dialUpstream dials the resolved addresses in order, abandoning the dial when
// the client closes. It reports the matching ERR code and text on failure.
func (p *DialProxy) dialUpstream(client net.Conn, dc *dialConn, pending *[]byte) (net.Conn, string, string, bool) {
	lastCode, lastText := "unreachable", "no resolved address"
	for _, addr := range dc.addressesSnapshot() {
		ctx, cancel := context.WithTimeout(context.Background(), dialTimeout)
		resCh := make(chan dialResult, 1)
		go func(a string) {
			var d net.Dialer
			conn, err := d.DialContext(ctx, dc.network, a)
			resCh <- dialResult{conn: conn, err: err}
		}(addr)

		ticker := time.NewTicker(20 * time.Millisecond)
		abandoned := false
		var res dialResult
	wait:
		for {
			select {
			case res = <-resCh:
				break wait
			case <-ticker.C:
				if clientGone(client, pending) {
					abandoned = true
					break wait
				}
			}
		}
		ticker.Stop()
		cancel()
		if abandoned {
			res := <-resCh
			if res.conn != nil {
				_ = res.conn.Close()
			}
			return nil, "", "", true
		}
		if res.err == nil {
			return res.conn, "", "", false
		}
		lastCode, lastText = dialErrCode(res.err)
	}
	return nil, lastCode, lastText, false
}

type dialResult struct {
	conn net.Conn
	err  error
}

// relay answers OK and copies bytes between the client and the target until the
// stream ends.
func (p *DialProxy) relay(client, upstream net.Conn, dc *dialConn, pending []byte) {
	s := newStream(
		&prefixConn{Conn: client, prefix: pending},
		&dialTargetConn{Conn: upstream, proxy: p, dc: dc},
		p.recordLimitFor(dc),
	)
	dc.open(upstream, s)
	if err := writeReply(client, fmt.Sprintf("OK %s %s", upstream.LocalAddr(), upstream.RemoteAddr())); err != nil {
		_ = upstream.Close()
		s.close()
		dc.finish("connected", "client")
		return
	}
	s.start()
	s.wait()
	dc.setBytes(s.bytesUp(), s.bytesDown(), s.bytesHeld())
	dc.finish("connected", closeCause(s, dc))
	dc.storeRecording(s.recorded(dirUp), s.recorded(dirDown), s.recording())
	s.close()
}

// closeCause names who ended the connection: the proxy when a rule reset it,
// otherwise the side whose source ended first.
func closeCause(s *stream, dc *dialConn) string {
	if dc.resetDone.Load() {
		return "proxy"
	}
	dir, _, ok := s.firstEnd()
	if !ok {
		return ""
	}
	if dir == dirUp {
		return "client"
	}
	return "target"
}

func (p *DialProxy) resolve(network, addr string) ([]string, string, string) {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, "lookup", "invalid address " + addr
	}
	if mapped, ok := p.hostLookup(host); ok {
		if mappedHost, mappedPort, err := net.SplitHostPort(mapped); err == nil {
			host, port = mappedHost, mappedPort
		} else {
			host = mapped
		}
	}
	if ip := net.ParseIP(host); ip != nil {
		if network == "tcp4" && ip.To4() == nil {
			return nil, "lookup", "no IPv4 address for " + host
		}
		if network == "tcp6" && ip.To4() != nil {
			return nil, "lookup", "no IPv6 address for " + host
		}
		return []string{net.JoinHostPort(ip.String(), port)}, "", ""
	}
	lookup := "ip"
	switch network {
	case "tcp4":
		lookup = "ip4"
	case "tcp6":
		lookup = "ip6"
	}
	ips, err := net.DefaultResolver.LookupIP(context.Background(), lookup, host)
	if err != nil {
		return nil, "lookup", err.Error()
	}
	if len(ips) == 0 {
		return nil, "lookup", "no address for " + host
	}
	addrs := make([]string, 0, len(ips))
	for _, ip := range ips {
		addrs = append(addrs, net.JoinHostPort(ip.String(), port))
	}
	return addrs, "", ""
}

func (p *DialProxy) hostLookup(host string) (string, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	value, ok := p.hosts[host]
	return value, ok
}

// matchRule reports whether a rule of action matches the connection. A rule
// naming a purpose matches only a connection dialed with that purpose.
func (p *DialProxy) matchRule(action string, dc *dialConn) bool {
	p.mu.Lock()
	rules := append([]dialRule(nil), p.rules...)
	p.mu.Unlock()
	addrs := dc.addressesSnapshot()
	for _, rule := range rules {
		if rule.action != action {
			continue
		}
		if rule.purpose != "" && rule.purpose != dc.purpose {
			continue
		}
		if ruleMatches(rule.targets, dc.target, addrs) {
			return true
		}
	}
	return false
}

func ruleMatches(targets []string, requested string, addrs []string) bool {
	host, _, _ := net.SplitHostPort(requested)
	for _, target := range targets {
		if target == "" {
			continue
		}
		if target == requested {
			return true
		}
		if host != "" && strings.EqualFold(target, host) {
			return true
		}
		for _, addr := range addrs {
			if target == addr {
				return true
			}
			if ip, _, err := net.SplitHostPort(addr); err == nil && target == ip {
				return true
			}
		}
	}
	return false
}

// recordLimitFor returns the record limit a connection to dc should use: the
// latest matching Record call's limit, or -1 when no Record covers it.
func (p *DialProxy) recordLimitFor(dc *dialConn) int {
	p.mu.Lock()
	records := append([]recordRule(nil), p.records...)
	p.mu.Unlock()
	addrs := dc.addressesSnapshot()
	for i := len(records) - 1; i >= 0; i-- {
		if records[i].target == "" || ruleMatches([]string{records[i].target}, dc.target, addrs) {
			return records[i].limit
		}
	}
	return -1
}

// resetOnData resets the connection to the target when a reset_on_data rule
// matches it, once per connection.
func (p *DialProxy) resetOnData(dc *dialConn) bool {
	if dc.resetDone.Load() {
		return false
	}
	if !p.matchRule("reset_on_data", dc) {
		return false
	}
	if !dc.resetDone.CompareAndSwap(false, true) {
		return false
	}
	dc.mu.Lock()
	upstream := dc.upstream
	dc.mu.Unlock()
	if upstream != nil {
		resetConn(upstream)
	}
	dc.setCloseBy("proxy")
	return true
}

// validPurpose reports whether purpose has the wire form: 1 to 32 characters
// of a to z, 0 to 9 and '-'.
func validPurpose(purpose string) bool {
	if len(purpose) == 0 || len(purpose) > 32 {
		return false
	}
	for i := 0; i < len(purpose); i++ {
		c := purpose[i]
		if (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '-' {
			continue
		}
		return false
	}
	return true
}

// validDialRule reports why a rule cannot take effect, or nil. An unknown
// action, a malformed purpose or a rule with no non-empty target is refused
// rather than added.
func validDialRule(rule DialRule) error {
	switch rule.Action {
	case "refuse", "hold", "reset_on_data":
	default:
		return fmt.Errorf("node: dial proxy: unknown rule action %q", rule.Action)
	}
	if rule.Purpose != "" && !validPurpose(rule.Purpose) {
		return fmt.Errorf("node: dial proxy: rule purpose %q is not valid", rule.Purpose)
	}
	for _, target := range rule.Targets {
		if target != "" {
			return nil
		}
	}
	return errors.New("node: dial proxy: rule has no target")
}

// AddRule adds a rule and returns its id, or "" when the rule cannot take
// effect.
func (p *DialProxy) AddRule(rule DialRule) string {
	if err := validDialRule(rule); err != nil {
		return ""
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.ruleSeq++
	id := fmt.Sprintf("rule-%d", p.ruleSeq)
	p.rules = append(p.rules, dialRule{id: id, targets: append([]string(nil), rule.Targets...), action: rule.Action, purpose: rule.Purpose})
	return id
}

// RemoveRule removes a rule; an unknown id changes nothing.
func (p *DialProxy) RemoveRule(id string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	kept := p.rules[:0]
	for _, rule := range p.rules {
		if rule.id != id {
			kept = append(kept, rule)
		}
	}
	p.rules = kept
}

// SetHosts replaces the name table; a nil or empty map clears it. A name not in
// the table resolves through the system resolver.
func (p *DialProxy) SetHosts(hosts map[string]string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	table := make(map[string]string, len(hosts))
	for name, addr := range hosts {
		table[name] = addr
	}
	p.hosts = table
}

// Conns lists the attempts recorded, in arrival order. An empty target matches
// all; otherwise it matches the requested host:port, the remote IP:port, the
// remote IP or the requested host. Agent dials are left out unless includeAgent
// is set, and closed connections unless includeClosed is set.
func (p *DialProxy) Conns(target string, includeClosed, includeAgent bool) []DialConn {
	p.mu.Lock()
	conns := append([]*dialConn(nil), p.conns...)
	p.mu.Unlock()
	out := make([]DialConn, 0, len(conns))
	for _, dc := range conns {
		snap := dc.snapshot()
		if !includeAgent && snap.Origin == "agent" {
			continue
		}
		if !includeClosed && snap.State == "closed" {
			continue
		}
		if !targetMatches(target, snap) {
			continue
		}
		out = append(out, snap)
	}
	return out
}

func targetMatches(filter string, dc DialConn) bool {
	if filter == "" {
		return true
	}
	if filter == dc.Target || filter == dc.Remote {
		return true
	}
	if ip, _, err := net.SplitHostPort(dc.Remote); err == nil && filter == ip {
		return true
	}
	if host, _, err := net.SplitHostPort(dc.Target); err == nil && filter == host {
		return true
	}
	return false
}

// Reset resets every open connection the match selects and returns how many it
// reset.
func (p *DialProxy) Reset(match ConnMatch) int {
	count := 0
	for _, dc := range p.matchingOpen(match) {
		s := dc.streamSnapshot()
		if s == nil {
			continue
		}
		dc.resetDone.Store(true)
		dc.setCloseBy("proxy")
		s.reset(endB)
		count++
	}
	return count
}

// Stall holds delivery on every open connection the match selects and returns
// an id for Unstall. It fails when no connection matches.
func (p *DialProxy) Stall(match ConnMatch) (string, error) {
	conns := p.matchingOpen(match)
	if len(conns) == 0 {
		return "", errors.New("node: dial proxy: no open connection matches")
	}
	p.mu.Lock()
	p.stallSeq++
	id := fmt.Sprintf("stall-%d", p.stallSeq)
	p.mu.Unlock()
	streams := make([]*stream, 0, len(conns))
	for _, dc := range conns {
		if s := dc.streamSnapshot(); s != nil {
			s.stall()
			streams = append(streams, s)
		}
	}
	p.mu.Lock()
	p.stalls[id] = streams
	p.mu.Unlock()
	return id, nil
}

// Unstall releases a stall; an unknown id changes nothing.
func (p *DialProxy) Unstall(id string) {
	p.mu.Lock()
	streams := p.stalls[id]
	delete(p.stalls, id)
	p.mu.Unlock()
	for _, s := range streams {
		s.unstall()
	}
}

// Record records the connections to target dialed after the call, up to limit
// bytes of each direction; a limit of 0 records 4 MiB. An empty target records
// every later connection.
func (p *DialProxy) Record(target string, limit int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.records = append(p.records, recordRule{target: target, limit: limit})
}

// Scan reports for each needle whether it occurs in either recorded direction
// of the connection id. It returns nil when the id is unknown or the connection
// was not recorded, so a caller does not mistake an unrecorded connection for
// one with no match.
func (p *DialProxy) Scan(id string, needles [][]byte) []bool {
	up, down, recording := p.recordedData(id)
	if !recording {
		return nil
	}
	out := make([]bool, len(needles))
	for i, needle := range needles {
		out[i] = bytes.Contains(up, needle) || bytes.Contains(down, needle)
	}
	return out
}

// TLSRecords parses the recorded direction ("up" or "down") of connection id
// into TLS records. It fails for an unknown or unrecorded connection, and for a
// recording that holds no complete record.
func (p *DialProxy) TLSRecords(id, direction string) ([]TLSRecord, error) {
	records, _, err := p.TLSRecordsWithBytes(id, direction)
	return records, err
}

// TLSRecordsWithBytes is TLSRecords that also reports the number of bytes the
// recording held in that direction at the same moment, so a caller can tell a
// complete recording from one whose last record is still being written.
func (p *DialProxy) TLSRecordsWithBytes(id, direction string) ([]TLSRecord, int64, error) {
	var dir streamDir
	switch direction {
	case "up":
		dir = dirUp
	case "down":
		dir = dirDown
	default:
		return nil, 0, fmt.Errorf("node: dial proxy: direction %q is not up or down", direction)
	}
	up, down, recording := p.recordedData(id)
	if !recording {
		return nil, 0, fmt.Errorf("node: dial proxy: no recorded connection %q", id)
	}
	data := up
	if dir == dirDown {
		data = down
	}
	records, err := parseTLSRecords(data)
	if err != nil {
		return nil, 0, err
	}
	return records, int64(len(data)), nil
}

func (p *DialProxy) recordedData(id string) (up, down []byte, recording bool) {
	p.mu.Lock()
	dc := p.byID[id]
	p.mu.Unlock()
	if dc == nil {
		return nil, nil, false
	}
	return dc.recordingSnapshot()
}

func (p *DialProxy) matchingOpen(match ConnMatch) []*dialConn {
	p.mu.Lock()
	conns := append([]*dialConn(nil), p.conns...)
	p.mu.Unlock()
	var out []*dialConn
	for _, dc := range conns {
		snap := dc.snapshot()
		if snap.State != "open" {
			continue
		}
		if connMatches(match, snap) {
			out = append(out, dc)
		}
	}
	return out
}

func connMatches(match ConnMatch, dc DialConn) bool {
	if match.ID != "" && match.ID != dc.ID {
		return false
	}
	if match.Target != "" && match.Target != dc.Target {
		return false
	}
	if match.Purpose != "" && match.Purpose != dc.Purpose {
		return false
	}
	if match.Local != "" && match.Local != dc.Local && match.Local != dc.Remote {
		return false
	}
	if match.Remote != "" && match.Remote != dc.Remote && match.Remote != dc.Local {
		return false
	}
	return true
}

// Dial is the wire protocol's client, for the agent's own tools. It fails
// closed when the socket is unreachable.
func (p *DialProxy) Dial(ctx context.Context, network, addr string) (net.Conn, error) {
	return dialThroughProxy(ctx, p.socket, network, addr)
}

// dialConn is one recorded attempt or relayed connection.
type dialConn struct {
	id      string
	network string
	target  string
	purpose string
	origin  string
	pid     int
	at      time.Time

	resetDone atomic.Bool

	mu          sync.Mutex
	addrs       []string
	outcome     string
	state       string
	closeBy     string
	local       string
	remote      string
	connectedAt time.Time
	closedAt    time.Time
	stream      *stream
	upstream    net.Conn
	bytesUp     int64
	bytesDown   int64
	bytesHeld   int64
	// A closed connection keeps only its recordings and counters; the stream's
	// connections and buffers are released.
	recording    bool
	recordedUp   []byte
	recordedDown []byte
}

func (dc *dialConn) setAddresses(addrs []string) {
	dc.mu.Lock()
	dc.addrs = append([]string(nil), addrs...)
	dc.mu.Unlock()
}

func (dc *dialConn) addressesSnapshot() []string {
	dc.mu.Lock()
	defer dc.mu.Unlock()
	return append([]string(nil), dc.addrs...)
}

func (dc *dialConn) setState(state string) {
	dc.mu.Lock()
	dc.state = state
	dc.mu.Unlock()
}

func (dc *dialConn) setOutcome(outcome string) {
	dc.mu.Lock()
	dc.outcome = outcome
	dc.mu.Unlock()
}

func (dc *dialConn) setCloseBy(closeBy string) {
	dc.mu.Lock()
	dc.closeBy = closeBy
	dc.mu.Unlock()
}

func (dc *dialConn) open(upstream net.Conn, s *stream) {
	dc.mu.Lock()
	dc.upstream = upstream
	dc.stream = s
	dc.local = upstream.LocalAddr().String()
	dc.remote = upstream.RemoteAddr().String()
	dc.connectedAt = time.Now()
	dc.outcome = "connected"
	dc.state = "open"
	dc.mu.Unlock()
}

// finish records the outcome and closes the attempt.
func (dc *dialConn) finish(outcome, closeBy string) {
	dc.mu.Lock()
	if outcome != "" {
		dc.outcome = outcome
	}
	dc.state = "closed"
	// A rule reset already attributed the close to the proxy; keep it.
	if dc.closeBy != "proxy" {
		dc.closeBy = closeBy
	}
	dc.closedAt = time.Now()
	dc.mu.Unlock()
}

func (dc *dialConn) setBytes(up, down, held int64) {
	dc.mu.Lock()
	dc.bytesUp = up
	dc.bytesDown = down
	dc.bytesHeld = held
	dc.mu.Unlock()
}

// storeRecording keeps the recordings and counters and releases the stream.
func (dc *dialConn) storeRecording(up, down []byte, recording bool) {
	dc.mu.Lock()
	dc.recordedUp = up
	dc.recordedDown = down
	dc.recording = recording
	dc.stream = nil
	dc.mu.Unlock()
}

// recordingSnapshot returns a copy of the recorded directions. An open
// connection reads them from its live stream; a closed one from what it kept.
func (dc *dialConn) recordingSnapshot() (up, down []byte, recording bool) {
	dc.mu.Lock()
	defer dc.mu.Unlock()
	if dc.stream != nil {
		return dc.stream.recorded(dirUp), dc.stream.recorded(dirDown), dc.stream.recording()
	}
	return append([]byte(nil), dc.recordedUp...), append([]byte(nil), dc.recordedDown...), dc.recording
}

func (dc *dialConn) streamSnapshot() *stream {
	dc.mu.Lock()
	defer dc.mu.Unlock()
	return dc.stream
}

func (dc *dialConn) snapshot() DialConn {
	dc.mu.Lock()
	defer dc.mu.Unlock()
	up, down, held := dc.bytesUp, dc.bytesDown, dc.bytesHeld
	if dc.stream != nil {
		up = dc.stream.bytesUp()
		down = dc.stream.bytesDown()
		held = dc.stream.bytesHeld()
	}
	return DialConn{
		ID:          dc.id,
		Network:     dc.network,
		Target:      dc.target,
		Local:       dc.local,
		Remote:      dc.remote,
		Outcome:     dc.outcome,
		State:       dc.state,
		CloseBy:     dc.closeBy,
		Origin:      dc.origin,
		PID:         dc.pid,
		Purpose:     dc.purpose,
		At:          dc.at,
		ConnectedAt: dc.connectedAt,
		ClosedAt:    dc.closedAt,
		BytesUp:     up,
		BytesDown:   down,
		BytesHeld:   held,
	}
}

// prefixConn returns bytes already read from the client before the relay
// started, then reads through.
type prefixConn struct {
	net.Conn
	prefix []byte
}

func (c *prefixConn) Read(p []byte) (int, error) {
	if len(c.prefix) > 0 {
		n := copy(p, c.prefix)
		c.prefix = c.prefix[n:]
		return n, nil
	}
	return c.Conn.Read(p)
}

func (c *prefixConn) CloseWrite() error           { return closeWrite(c.Conn) }
func (c *prefixConn) SetLinger(seconds int) error { return setLinger(c.Conn, seconds) }

// errResetOnData ends a direction when a reset_on_data rule fires on a byte.
var errResetOnData = errors.New("node: dial proxy: connection reset by rule")

// dialTargetConn watches the target connection and resets it when a
// reset_on_data rule matches at the next byte in either direction.
type dialTargetConn struct {
	net.Conn
	proxy *DialProxy
	dc    *dialConn
}

func (c *dialTargetConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if n > 0 && c.proxy.resetOnData(c.dc) {
		// The batch arrived while the rule stood; drop it and report the reset.
		return 0, errResetOnData
	}
	return n, err
}

func (c *dialTargetConn) Write(p []byte) (int, error) {
	if c.proxy.resetOnData(c.dc) {
		return 0, errResetOnData
	}
	return c.Conn.Write(p)
}

func (c *dialTargetConn) CloseWrite() error           { return closeWrite(c.Conn) }
func (c *dialTargetConn) SetLinger(seconds int) error { return setLinger(c.Conn, seconds) }

// dialClientConn is the connection Dial returns; it reports the upstream
// addresses the proxy answered with.
type dialClientConn struct {
	net.Conn
	local, remote net.Addr
}

func (c *dialClientConn) LocalAddr() net.Addr {
	if c.local != nil {
		return c.local
	}
	return c.Conn.LocalAddr()
}

func (c *dialClientConn) RemoteAddr() net.Addr {
	if c.remote != nil {
		return c.remote
	}
	return c.Conn.RemoteAddr()
}

func (c *dialClientConn) CloseWrite() error           { return closeWrite(c.Conn) }
func (c *dialClientConn) SetLinger(seconds int) error { return setLinger(c.Conn, seconds) }

// clientGone reports whether the client closed while being watched, keeping
// any bytes it sent early in pending.
func clientGone(conn net.Conn, pending *[]byte) bool {
	buf := make([]byte, 32*1024)
	_ = conn.SetReadDeadline(time.Now().Add(20 * time.Millisecond))
	n, err := conn.Read(buf)
	_ = conn.SetReadDeadline(time.Time{})
	if n > 0 {
		*pending = append(*pending, buf[:n]...)
	}
	if err != nil {
		if ne, ok := err.(net.Error); ok && ne.Timeout() {
			return false
		}
		return true
	}
	return false
}

func readLine(conn net.Conn) (string, error) {
	var line strings.Builder
	one := make([]byte, 1)
	for line.Len() < 4096 {
		n, err := conn.Read(one)
		if n == 1 {
			if one[0] == '\n' {
				return line.String(), nil
			}
			line.WriteByte(one[0])
		}
		if err != nil {
			return "", err
		}
	}
	return "", errors.New("node: dial proxy: line too long")
}

func parseDialLine(line string) (network, addr, purpose string, ok bool) {
	fields := strings.Fields(line)
	if len(fields) != 3 && len(fields) != 4 {
		return "", "", "", false
	}
	if fields[0] != "DIAL" {
		return "", "", "", false
	}
	switch fields[1] {
	case "tcp", "tcp4", "tcp6":
	default:
		return "", "", "", false
	}
	if _, _, err := net.SplitHostPort(fields[2]); err != nil {
		return "", "", "", false
	}
	if len(fields) == 4 && !validPurpose(fields[3]) {
		return "", "", "", false
	}
	if len(fields) == 4 {
		return fields[1], fields[2], fields[3], true
	}
	return fields[1], fields[2], "", true
}

func writeReply(conn net.Conn, line string) error {
	_, err := io.WriteString(conn, line+"\n")
	return err
}

func parseTCPAddr(value string) net.Addr {
	host, port, err := net.SplitHostPort(value)
	if err != nil {
		return nil
	}
	number, err := strconv.Atoi(port)
	if err != nil {
		return nil
	}
	ip := net.ParseIP(host)
	if ip == nil {
		return nil
	}
	return &net.TCPAddr{IP: ip, Port: number}
}

// dialErrCode maps an upstream dial error to the wire code and text.
func dialErrCode(err error) (string, string) {
	switch {
	case errors.Is(err, context.DeadlineExceeded), os.IsTimeout(err):
		return "timeout", err.Error()
	case errors.Is(err, syscall.ECONNREFUSED):
		return "refused", err.Error()
	case errors.Is(err, syscall.EHOSTUNREACH), errors.Is(err, syscall.ENETUNREACH):
		return "unreachable", err.Error()
	default:
		return "unreachable", err.Error()
	}
}

// dialErrCodeName returns the error a wire code stands for.
func dialErrCodeName(code, text string) error {
	switch code {
	case "refused":
		return fmt.Errorf("node: dial proxy: refused: %s: %w", text, syscall.ECONNREFUSED)
	case "unreachable":
		return fmt.Errorf("node: dial proxy: unreachable: %s: %w", text, syscall.EHOSTUNREACH)
	case "timeout":
		return fmt.Errorf("node: dial proxy: timeout: %s: %w", text, context.DeadlineExceeded)
	default:
		return fmt.Errorf("node: dial proxy: %s: %s", code, text)
	}
}
