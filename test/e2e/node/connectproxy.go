package node

import (
	"bufio"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
)

const (
	// connectProxyHeaderLimit bounds the request header block one CONNECT may
	// carry.
	connectProxyHeaderLimit = 16 << 10
	// connectProxyConnectsMax bounds how many CONNECT records the proxy keeps.
	connectProxyConnectsMax = 10000
)

// ConnectProxyConfig describes a user-space HTTP CONNECT proxy to start.
type ConnectProxyConfig struct {
	// Listen is the TCP address to accept clients on; port 0 picks one, and
	// ConnectProxy.Addr reports it.
	Listen string
	// RequireAuth is the user:password the proxy requires; empty requires none.
	RequireAuth string
	// Status answers every CONNECT with this code instead of tunneling; 0
	// tunnels to the target, or to the target's Redirect entry.
	Status int
	// Redirect maps a CONNECT target host:port to another upstream host:port the
	// tunnel connects to instead. A target with no entry is dialed as asked.
	Redirect map[string]string
}

// ConnectRecord is one CONNECT the proxy received. It records whether a
// credential was sent, never its value.
type ConnectRecord struct {
	// Target is the host:port the client asked to reach.
	Target string
	// Status is the code the proxy answered; 200 for a tunnel.
	Status int
	// HasCredentials reports whether the request carried a Proxy-Authorization
	// header.
	HasCredentials bool
}

// ConnectProxy is a user-space HTTP CONNECT proxy that needs no privilege and
// changes no network configuration. It dials upstream through DialFromEnv, so
// the node's dial proxy applies.
type ConnectProxy struct {
	options  ConnectProxyConfig
	listener net.Listener
	done     chan struct{}
	closeOne sync.Once
	wg       sync.WaitGroup

	mu       sync.Mutex
	closed   bool
	connects []ConnectRecord
	conns    map[net.Conn]struct{}
}

// StartConnectProxy listens on cfg.Listen and accepts HTTP CONNECT requests.
func StartConnectProxy(cfg ConnectProxyConfig) (*ConnectProxy, error) {
	if cfg.Status != 0 && (cfg.Status < 100 || cfg.Status > 599) {
		return nil, fmt.Errorf("node: connect proxy: Status %d is not an HTTP status code", cfg.Status)
	}
	listener, err := net.Listen("tcp", cfg.Listen)
	if err != nil {
		return nil, fmt.Errorf("node: connect proxy: Listen %q: %w", cfg.Listen, err)
	}
	p := &ConnectProxy{
		options:  cfg,
		listener: listener,
		done:     make(chan struct{}),
		conns:    make(map[net.Conn]struct{}),
	}
	p.wg.Add(1)
	go p.serve()
	return p, nil
}

// Addr returns the address the proxy listens on.
func (p *ConnectProxy) Addr() string { return p.listener.Addr().String() }

// Connects returns a copy of the CONNECT records in arrival order.
func (p *ConnectProxy) Connects() []ConnectRecord {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]ConnectRecord(nil), p.connects...)
}

// Close stops the listener and closes every open connection. It is idempotent.
func (p *ConnectProxy) Close() error {
	p.closeOne.Do(func() {
		p.mu.Lock()
		p.closed = true
		conns := make([]net.Conn, 0, len(p.conns))
		for c := range p.conns {
			conns = append(conns, c)
		}
		p.mu.Unlock()

		close(p.done)
		_ = p.listener.Close()
		for _, c := range conns {
			_ = c.Close()
		}
		p.wg.Wait()
	})
	return nil
}

func (p *ConnectProxy) serve() {
	defer p.wg.Done()
	for {
		conn, err := p.listener.Accept()
		if err != nil {
			return
		}
		if !p.track(conn) {
			_ = conn.Close()
			continue
		}
		p.wg.Add(1)
		go func() {
			defer p.wg.Done()
			defer p.untrack(conn)
			defer func() { _ = conn.Close() }()
			p.handle(conn)
		}()
	}
}

func (p *ConnectProxy) track(conn net.Conn) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return false
	}
	p.conns[conn] = struct{}{}
	return true
}

func (p *ConnectProxy) untrack(conn net.Conn) {
	p.mu.Lock()
	delete(p.conns, conn)
	p.mu.Unlock()
}

func (p *ConnectProxy) record(rec ConnectRecord) {
	p.mu.Lock()
	p.connects = append(p.connects, rec)
	if len(p.connects) > connectProxyConnectsMax {
		p.connects = p.connects[1:]
	}
	p.mu.Unlock()
}

func (p *ConnectProxy) handle(conn net.Conn) {
	reader := bufio.NewReader(conn)
	target, auth, err := readConnectRequest(reader)
	if err != nil {
		return
	}
	hasCredentials := auth != ""
	if p.options.RequireAuth != "" {
		want := "Basic " + base64.StdEncoding.EncodeToString([]byte(p.options.RequireAuth))
		if auth != want {
			p.record(ConnectRecord{Target: target, Status: http.StatusProxyAuthRequired, HasCredentials: hasCredentials})
			_, _ = io.WriteString(conn, "HTTP/1.1 407 Proxy Authentication Required\r\nProxy-Authenticate: Basic\r\n\r\n")
			return
		}
	}
	if p.options.Status != 0 {
		p.record(ConnectRecord{Target: target, Status: p.options.Status, HasCredentials: hasCredentials})
		_, _ = io.WriteString(conn, "HTTP/1.1 "+strconv.Itoa(p.options.Status)+" "+statusText(p.options.Status)+"\r\n\r\n")
		return
	}
	upstreamAddr := target
	if redirected, ok := p.options.Redirect[target]; ok {
		upstreamAddr = redirected
	}
	ctx, cancel := context.WithTimeout(context.Background(), dialTimeout)
	upstream, err := DialFromEnv(ctx, "tcp", upstreamAddr)
	cancel()
	if err != nil {
		p.record(ConnectRecord{Target: target, Status: http.StatusBadGateway, HasCredentials: hasCredentials})
		_, _ = io.WriteString(conn, "HTTP/1.1 502 Bad Gateway\r\n\r\n")
		return
	}
	if !p.track(upstream) {
		_ = upstream.Close()
		return
	}
	defer p.untrack(upstream)
	defer func() { _ = upstream.Close() }()
	p.record(ConnectRecord{Target: target, Status: http.StatusOK, HasCredentials: hasCredentials})
	if _, err := io.WriteString(conn, "HTTP/1.1 200 Connection Established\r\n\r\n"); err != nil {
		return
	}
	p.tunnel(conn, reader, upstream)
}

// tunnel copies bytes both ways until either side ends and then closes both.
// The reader holds the bytes the client sent after its CONNECT, if any.
func (p *ConnectProxy) tunnel(conn net.Conn, reader *bufio.Reader, upstream net.Conn) {
	var once sync.Once
	closeBoth := func() {
		_ = conn.Close()
		_ = upstream.Close()
	}
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		_, _ = io.Copy(upstream, reader)
		once.Do(closeBoth)
	}()
	go func() {
		defer wg.Done()
		_, _ = io.Copy(conn, upstream)
		once.Do(closeBoth)
	}()
	wg.Wait()
}

// readConnectRequest reads one CONNECT request's target and its
// Proxy-Authorization header, bounded by connectProxyHeaderLimit.
func readConnectRequest(reader *bufio.Reader) (target, auth string, err error) {
	read := 0
	line, err := readConnectHeaderLine(reader, &read)
	if err != nil {
		return "", "", err
	}
	fields := strings.Fields(line)
	if len(fields) != 3 || fields[0] != "CONNECT" || !strings.HasPrefix(fields[2], "HTTP/") {
		return "", "", errors.New("node: connect proxy: not a CONNECT request")
	}
	target = fields[1]
	for {
		header, err := readConnectHeaderLine(reader, &read)
		if err != nil {
			return "", "", err
		}
		if header == "\r\n" || header == "\n" {
			return target, auth, nil
		}
		name, value, ok := strings.Cut(header, ":")
		if ok && strings.EqualFold(strings.TrimSpace(name), "Proxy-Authorization") {
			auth = strings.TrimSpace(value)
		}
	}
}

// readConnectHeaderLine reads one line and adds its length to read, failing when
// the header block passes connectProxyHeaderLimit.
func readConnectHeaderLine(reader *bufio.Reader, read *int) (string, error) {
	var line strings.Builder
	for {
		chunk, err := reader.ReadSlice('\n')
		line.Write(chunk)
		*read += len(chunk)
		if *read > connectProxyHeaderLimit {
			return "", errors.New("node: connect proxy: the request header block is too large")
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		if err != nil {
			return "", err
		}
		return line.String(), nil
	}
}

// statusText returns the reason phrase for code, or a generic one when the
// standard library knows none.
func statusText(code int) string {
	if text := http.StatusText(code); text != "" {
		return text
	}
	return "Proxy Answer"
}
