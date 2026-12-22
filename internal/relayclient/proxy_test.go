package relayclient

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"math/big"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/netdial"
	"github.com/wangzw/peers/internal/testkit/relaytest"
)

// lookupEnvMap returns a lookup function over a fixed map.
func lookupEnvMap(values map[string]string) func(string) (string, bool) {
	return func(key string) (string, bool) {
		value, ok := values[key]
		return value, ok
	}
}

// TestProxySelection checks the environment's proxy selection for a relay.
func TestProxySelection(t *testing.T) {
	tests := []struct {
		name     string
		env      map[string]string
		address  string
		wantAddr string
		wantVar  string
		wantUser string
		wantPass string
	}{
		{
			name:     "HTTPS_PROXY wins over https_proxy",
			env:      map[string]string{"HTTPS_PROXY": "http://upper.example:3128", "https_proxy": "http://lower.example:3128"},
			address:  "relay.example.net:443",
			wantAddr: "upper.example:3128",
			wantVar:  "HTTPS_PROXY",
		},
		{
			name:     "https_proxy is used when HTTPS_PROXY is empty",
			env:      map[string]string{"HTTPS_PROXY": "", "https_proxy": "http://lower.example:3128"},
			address:  "relay.example.net:443",
			wantAddr: "lower.example:3128",
			wantVar:  "https_proxy",
		},
		{
			name:    "HTTP_PROXY alone selects nothing",
			env:     map[string]string{"HTTP_PROXY": "http://proxy.example:3128"},
			address: "relay.example.net:443",
		},
		{
			name:    "NO_PROXY names the relay host",
			env:     map[string]string{"HTTPS_PROXY": "http://proxy.example:3128", "NO_PROXY": "relay.example.net"},
			address: "relay.example.net:443",
		},
		{
			name:    "NO_PROXY names a domain suffix",
			env:     map[string]string{"HTTPS_PROXY": "http://proxy.example:3128", "NO_PROXY": ".example.net"},
			address: "relay.example.net:443",
		},
		{
			name:    "NO_PROXY names host and port",
			env:     map[string]string{"HTTPS_PROXY": "http://proxy.example:3128", "NO_PROXY": "relay.example.net:443"},
			address: "relay.example.net:443",
		},
		{
			name:    "NO_PROXY names a CIDR",
			env:     map[string]string{"HTTPS_PROXY": "http://proxy.example:3128", "NO_PROXY": "203.0.113.0/24"},
			address: "203.0.113.9:443",
		},
		{
			name:    "NO_PROXY is a star",
			env:     map[string]string{"HTTPS_PROXY": "http://proxy.example:3128", "NO_PROXY": "*"},
			address: "relay.example.net:443",
		},
		{
			name:    "no_proxy is used when NO_PROXY is empty",
			env:     map[string]string{"HTTPS_PROXY": "http://proxy.example:3128", "no_proxy": "relay.example.net"},
			address: "relay.example.net:443",
		},
		{
			name:    "a loopback relay goes direct",
			env:     map[string]string{"HTTPS_PROXY": "http://proxy.example:3128"},
			address: "127.0.0.1:443",
		},
		{
			name:    "localhost goes direct",
			env:     map[string]string{"HTTPS_PROXY": "http://proxy.example:3128"},
			address: "localhost:443",
		},
		{
			name:     "an http proxy defaults to port 80",
			env:      map[string]string{"HTTPS_PROXY": "http://proxy.example"},
			address:  "relay.example.net:443",
			wantAddr: "proxy.example:80",
			wantVar:  "HTTPS_PROXY",
		},
		{
			name:     "an https proxy defaults to port 443",
			env:      map[string]string{"HTTPS_PROXY": "https://proxy.example"},
			address:  "relay.example.net:443",
			wantAddr: "proxy.example:443",
			wantVar:  "HTTPS_PROXY",
		},
		{
			name:     "a schemeless IPv4 proxy is accepted",
			env:      map[string]string{"HTTPS_PROXY": "10.0.0.1:3128"},
			address:  "relay.example.net:443",
			wantAddr: "10.0.0.1:3128",
			wantVar:  "HTTPS_PROXY",
		},
		{
			name:     "a schemeless IPv6 proxy is accepted",
			env:      map[string]string{"HTTPS_PROXY": "[::1]:3128"},
			address:  "relay.example.net:443",
			wantAddr: "[::1]:3128",
			wantVar:  "HTTPS_PROXY",
		},
		{
			name:     "credentials are kept",
			env:      map[string]string{"HTTPS_PROXY": "http://user:pass@proxy.example:3128"},
			address:  "relay.example.net:443",
			wantAddr: "proxy.example:3128",
			wantVar:  "HTTPS_PROXY",
			wantUser: "user",
			wantPass: "pass",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			route := readProxyEnv(lookupEnvMap(tt.env)).routeFor(tt.address)
			if route.addr != tt.wantAddr {
				t.Errorf("addr = %q, want %q", route.addr, tt.wantAddr)
			}
			if route.variable != tt.wantVar {
				t.Errorf("variable = %q, want %q", route.variable, tt.wantVar)
			}
			if route.user != tt.wantUser || route.password != tt.wantPass {
				t.Errorf("credentials = %q/%q, want %q/%q", route.user, route.password, tt.wantUser, tt.wantPass)
			}
			if route.unusable != "" {
				t.Errorf("unusable = %q, want empty", route.unusable)
			}
		})
	}
}

// TestProxyEnvironmentReadOnce checks that New reads the proxy variables once:
// changing them afterwards leaves the record's route as it was, and a record
// created later still names the first proxy, so a change takes effect only at
// the next process start.
func TestProxyEnvironmentReadOnce(t *testing.T) {
	env := map[string]string{"HTTPS_PROXY": "http://first.example:3128"}
	entry := config.RelayEntry{Name: "home", Address: "relay.example.net:443", APIKey: validKey("a"), Register: true}
	settings := &fakeSettings{relays: []config.RelayEntry{entry}, min: 40 * time.Millisecond, max: 80 * time.Millisecond, grace: 200 * time.Millisecond, dial: time.Second}
	c, err := New(Options{
		Identity:   relaytest.NewIdentity(t),
		Settings:   settings,
		OnAccepted: func(net.Conn, Purpose) {},
		Logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
		LookupEnv: func(key string) (string, bool) {
			value, ok := env[key]
			return value, ok
		},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(c.Close)
	if got, want := c.States()[0].Proxy, "first.example:3128"; got != want {
		t.Fatalf("Status.Proxy = %q, want %q", got, want)
	}
	env["HTTPS_PROXY"] = "http://second.example:3128"
	if got, want := c.States()[0].Proxy, "first.example:3128"; got != want {
		t.Fatalf("Status.Proxy changed to %q after New, want %q", got, want)
	}
	// An entry change creates a new record, which must read the environment
	// captured at New, not the changed one.
	added := entry
	added.Name, added.Address = "work", "relay2.example.net:443"
	c.Reconfigure([]config.RelayEntry{entry, added})
	states := c.States()
	if len(states) != 2 || states[1].Name != "work" {
		t.Fatalf("States() = %+v, want the added record", states)
	}
	if got, want := states[1].Proxy, "first.example:3128"; got != want {
		t.Fatalf("a record created after the later change names %q, want the first proxy %q", got, want)
	}
}

// TestProxyUnusableValue checks the fixed sentences for a proxy value that
// cannot be used: they name the variable and, for a scheme, the scheme, never
// the value. Each case asserts the whole sentence.
func TestProxyUnusableValue(t *testing.T) {
	const parsed = "the proxy named by HTTPS_PROXY could not be parsed"
	cases := []struct {
		name    string
		value   string
		want    string
		wantOut []string
	}{
		{name: "unparseable", value: "http://%zz", want: parsed, wantOut: []string{"%zz"}},
		{name: "empty host", value: "http://:3128", want: parsed, wantOut: []string{":3128"}},
		{name: "empty host with credentials", value: "http://proxyuser:hunter2-pw@:3128", want: parsed, wantOut: []string{"proxyuser", "hunter2-pw", ":3128"}},
		{name: "bare http", value: "http://", want: parsed, wantOut: []string{"http:"}},
		{name: "bare https", value: "https://", want: parsed, wantOut: []string{"https:"}},
		{name: "socks5", value: "socks5://secret-host.example:1080", want: "HTTPS_PROXY holds a proxy URL with unsupported scheme socks5; only http and https are supported", wantOut: []string{"secret-host.example", "1080"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := readProxyEnv(lookupEnvMap(map[string]string{"HTTPS_PROXY": tc.value}))
			if env.unusable != tc.want {
				t.Fatalf("sentence = %q, want %q", env.unusable, tc.want)
			}
			for _, forbidden := range tc.wantOut {
				if strings.Contains(env.unusable, forbidden) {
					t.Errorf("sentence %q contains %q", env.unusable, forbidden)
				}
			}
			route := env.routeFor("relay.example.net:443")
			if route.unusable != env.unusable || route.addr != "" {
				t.Errorf("route = %+v, want the unusable sentence and no proxy", route)
			}
		})
	}
}

// connectRecord is one CONNECT one test proxy received.
type connectRecord struct {
	target        string
	authenticated bool
	auth          string
}

// proxyOptions configures the test CONNECT proxy.
type proxyOptions struct {
	// tlsConfig serves the proxy over TLS when non-nil.
	tlsConfig *tls.Config
	// requireAuth is the user:password the proxy requires; empty requires none.
	requireAuth string
	// status answers every CONNECT with this code instead of tunneling.
	status int
	// successStatus answers a tunneled CONNECT with this 2xx code instead of
	// 200; 0 answers 200.
	successStatus int
	// redirect sends a CONNECT to target to another upstream address.
	redirect map[string]string
	// banner is written with the 200 answer, in the same write, before the
	// tunnel's bytes.
	banner string
	// answer replaces the proxy's answer with raw bytes.
	answer string
	// hang accepts a CONNECT and never answers; the client's cancellation or
	// timeout ends it.
	hang bool
	// dialDelay holds the upstream dial for this long, so a test can make the
	// dial outlast the client's budget.
	dialDelay time.Duration
}

// testProxy is a user-space HTTP CONNECT proxy for the tests.
type testProxy struct {
	listener net.Listener
	addr     string
	options  proxyOptions
	mu       sync.Mutex
	connects []connectRecord
	wg       sync.WaitGroup
}

// startTestProxy starts a CONNECT proxy on 127.0.0.1 and stops it at cleanup.
func startTestProxy(t *testing.T, options proxyOptions) *testProxy {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listening: %v", err)
	}
	if options.tlsConfig != nil {
		listener = tls.NewListener(listener, options.tlsConfig)
	}
	p := &testProxy{listener: listener, addr: listener.Addr().String(), options: options}
	p.wg.Add(1)
	go p.serve()
	t.Cleanup(func() {
		_ = listener.Close()
		p.wg.Wait()
	})
	return p
}

// Addr returns the proxy's host:port.
func (p *testProxy) Addr() string { return p.addr }

// ConnectRecords returns a copy of the CONNECT records.
func (p *testProxy) ConnectRecords() []connectRecord {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]connectRecord, len(p.connects))
	copy(out, p.connects)
	return out
}

// ConnectsTo returns how many CONNECTs the proxy received for target.
func (p *testProxy) ConnectsTo(target string) int {
	n := 0
	for _, record := range p.ConnectRecords() {
		if record.target == target {
			n++
		}
	}
	return n
}

func (p *testProxy) serve() {
	defer p.wg.Done()
	for {
		conn, err := p.listener.Accept()
		if err != nil {
			return
		}
		p.wg.Add(1)
		go func() {
			defer p.wg.Done()
			p.handle(conn)
		}()
	}
}

func (p *testProxy) record(target string, authenticated bool, auth string) {
	p.mu.Lock()
	p.connects = append(p.connects, connectRecord{target: target, authenticated: authenticated, auth: auth})
	p.mu.Unlock()
}

func (p *testProxy) handle(conn net.Conn) {
	defer func() { _ = conn.Close() }()
	reader := bufio.NewReader(conn)
	line, err := reader.ReadString('\n')
	if err != nil {
		return
	}
	fields := strings.Fields(line)
	if len(fields) < 2 || fields[0] != "CONNECT" {
		return
	}
	target := fields[1]
	auth := ""
	for {
		header, err := reader.ReadString('\n')
		if err != nil {
			return
		}
		if header == "\r\n" || header == "\n" {
			break
		}
		name, value, ok := strings.Cut(header, ":")
		if ok && strings.EqualFold(strings.TrimSpace(name), "Proxy-Authorization") {
			auth = strings.TrimSpace(value)
		}
	}
	authenticated := true
	if p.options.requireAuth != "" {
		want := "Basic " + base64.StdEncoding.EncodeToString([]byte(p.options.requireAuth))
		authenticated = auth == want
	}
	// Record the request before answering, refusing or dialing: a test that
	// reads the record to see what the client sent must not wait for a later
	// step or depend on how long one takes.
	p.record(target, authenticated, auth)
	if !authenticated {
		_, _ = io.WriteString(conn, "HTTP/1.1 407 Proxy Authentication Required\r\nProxy-Authenticate: Basic\r\n\r\n")
		return
	}
	if p.options.answer != "" {
		_, _ = io.WriteString(conn, p.options.answer)
		return
	}
	if p.options.status != 0 {
		_, _ = io.WriteString(conn, "HTTP/1.1 "+itoa(p.options.status)+" Refused\r\n\r\n")
		return
	}
	if p.options.hang {
		_, _ = io.Copy(io.Discard, reader)
		return
	}
	upstreamAddr := target
	if redirected, ok := p.options.redirect[target]; ok {
		upstreamAddr = redirected
	}
	if !isLoopbackAddr(upstreamAddr) {
		// Never reach outside the test: a CONNECT to anything but a local
		// upstream the test set up gets a fixed refusal, not a real dial.
		_, _ = io.WriteString(conn, "HTTP/1.1 502 Bad Gateway\r\n\r\n")
		return
	}
	if p.options.dialDelay > 0 {
		time.Sleep(p.options.dialDelay)
	}
	upstream, err := net.Dial("tcp", upstreamAddr)
	if err != nil {
		_, _ = io.WriteString(conn, "HTTP/1.1 502 Bad Gateway\r\n\r\n")
		return
	}
	defer func() { _ = upstream.Close() }()
	successStatus := 200
	if p.options.successStatus != 0 {
		successStatus = p.options.successStatus
	}
	// One write for the answer and the banner: separate writes let the
	// answer arrive alone often enough for a lost banner to pass.
	_, _ = io.WriteString(conn, "HTTP/1.1 "+itoa(successStatus)+" Connection Established\r\n\r\n"+p.options.banner)
	done := make(chan struct{}, 2)
	go func() {
		_, _ = io.Copy(upstream, reader)
		done <- struct{}{}
	}()
	go func() {
		_, _ = io.Copy(conn, upstream)
		done <- struct{}{}
	}()
	<-done
}

// isLoopbackAddr reports whether addr is a loopback address the test itself
// set up, so the proxy may tunnel there without reaching outside.
func isLoopbackAddr(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		host = addr
	}
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// firstHop dials one hop through netdial as a product caller does.
func firstHop(ctx context.Context, hop string) (net.Conn, error) {
	return netdial.DialContext(ctx, "tcp", hop)
}

// TestProxyTunnelFailures checks each fixed sentence a failed proxy step shows.
func TestProxyTunnelFailures(t *testing.T) {
	t.Run("407 without credentials", func(t *testing.T) {
		proxy := startTestProxy(t, proxyOptions{requireAuth: "user:pass"})
		_, err := dialRelay(context.Background(), proxyRoute{addr: proxy.Addr(), scheme: "http", variable: "HTTPS_PROXY"}, "relay.example.net:443", 5*time.Second, nil, "test", firstHop)
		want := "the proxy at " + proxy.Addr() + " requires authentication"
		if err == nil || err.Error() != want {
			t.Fatalf("error = %v, want %q", err, want)
		}
	})
	t.Run("407 with a wrong password", func(t *testing.T) {
		proxy := startTestProxy(t, proxyOptions{requireAuth: "user:pass"})
		_, err := dialRelay(context.Background(), proxyRoute{addr: proxy.Addr(), scheme: "http", user: "user", password: "wrong-secret", variable: "HTTPS_PROXY"}, "relay.example.net:443", 5*time.Second, nil, "test", firstHop)
		want := "the proxy at " + proxy.Addr() + " requires authentication"
		if err == nil || err.Error() != want {
			t.Fatalf("error = %v, want %q", err, want)
		}
		if strings.Contains(err.Error(), "wrong-secret") || strings.Contains(err.Error(), "user") {
			t.Errorf("error %q carries a credential", err)
		}
	})
	t.Run("credentials reach the proxy exactly", func(t *testing.T) {
		proxy := startTestProxy(t, proxyOptions{requireAuth: "user:pass"})
		_, _ = dialRelay(context.Background(), proxyRoute{addr: proxy.Addr(), scheme: "http", user: "user", password: "pass", variable: "HTTPS_PROXY"}, "relay.example.net:443", 5*time.Second, nil, "test", firstHop)
		// Wait for the record the proxy writes when it reads the request, not
		// for the dial's return, so a slow refusal or dial cannot hide it.
		waitFor(t, time.Second, "the proxy's CONNECT record", func() bool {
			return len(proxy.ConnectRecords()) >= 1
		})
		records := proxy.ConnectRecords()
		if len(records) != 1 {
			t.Fatalf("proxy saw %d CONNECTs, want 1", len(records))
		}
		want := "Basic " + base64.StdEncoding.EncodeToString([]byte("user:pass"))
		if records[0].auth != want {
			t.Errorf("Proxy-Authorization = %q, want %q", records[0].auth, want)
		}
		if !records[0].authenticated {
			t.Error("the proxy did not accept the credentials")
		}
	})
	t.Run("another status names the code", func(t *testing.T) {
		proxy := startTestProxy(t, proxyOptions{status: 403})
		_, err := dialRelay(context.Background(), proxyRoute{addr: proxy.Addr(), scheme: "http", variable: "HTTPS_PROXY"}, "relay.example.net:443", 5*time.Second, nil, "test", firstHop)
		want := "the proxy at " + proxy.Addr() + " refused the tunnel with status 403"
		if err == nil || err.Error() != want {
			t.Fatalf("error = %v, want %q", err, want)
		}
	})
	t.Run("an unreachable proxy", func(t *testing.T) {
		addr := closedAddr(t)
		_, err := dialRelay(context.Background(), proxyRoute{addr: addr, scheme: "http", variable: "HTTPS_PROXY"}, "relay.example.net:443", 5*time.Second, nil, "test", firstHop)
		want := "the proxy at " + addr + " could not be reached: the connection to the proxy failed"
		if err == nil || err.Error() != want {
			t.Fatalf("error = %v, want %q", err, want)
		}
	})
	t.Run("a non-HTTP answer", func(t *testing.T) {
		proxy := startTestProxy(t, proxyOptions{answer: "SSH-2.0-OpenSSH_9.0\r\n"})
		_, err := dialRelay(context.Background(), proxyRoute{addr: proxy.Addr(), scheme: "http", variable: "HTTPS_PROXY"}, "relay.example.net:443", 5*time.Second, nil, "test", firstHop)
		want := "the proxy at " + proxy.Addr() + " could not be reached: the proxy's answer was not HTTP"
		if err == nil || err.Error() != want {
			t.Fatalf("error = %v, want %q", err, want)
		}
	})
}

// TestProxyRecordsConnectBeforeDialing checks that the proxy records a CONNECT
// as soon as it reads the request, not after it reaches the target. It forces
// the dial to outlast the client's budget, the timing that left no record
// behind when credentials_reach_the_proxy_exactly failed on a loaded macOS
// runner.
func TestProxyRecordsConnectBeforeDialing(t *testing.T) {
	upstream, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listening: %v", err)
	}
	t.Cleanup(func() { _ = upstream.Close() })
	go func() {
		for {
			conn, err := upstream.Accept()
			if err != nil {
				return
			}
			_ = conn.Close()
		}
	}()

	proxy := startTestProxy(t, proxyOptions{requireAuth: "user:pass", dialDelay: time.Second})
	// The dial budget ends before the delayed dial, so a record written after
	// the dial would be missing when the client returns.
	_, _ = dialRelay(context.Background(), proxyRoute{addr: proxy.Addr(), scheme: "http", user: "user", password: "pass", variable: "HTTPS_PROXY"}, upstream.Addr().String(), 200*time.Millisecond, nil, "test", firstHop)
	deadline := time.Now().Add(400 * time.Millisecond)
	for len(proxy.ConnectRecords()) == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	records := proxy.ConnectRecords()
	if len(records) != 1 {
		t.Fatalf("proxy saw %d CONNECTs before its dial finished, want 1", len(records))
	}
	want := "Basic " + base64.StdEncoding.EncodeToString([]byte("user:pass"))
	if records[0].auth != want {
		t.Errorf("Proxy-Authorization = %q, want %q", records[0].auth, want)
	}
	if !records[0].authenticated {
		t.Error("the proxy did not accept the credentials")
	}
}

// TestProxyErrorTexts checks one whole sentence for each proxy row of the Error
// and Failure Semantics table: the relay unreachable prefix, the entry and
// relay, then the row's fixed sentence.
func TestProxyErrorTexts(t *testing.T) {
	entry := config.RelayEntry{Name: "home", Address: "relay.example.net:17444"}
	const label = "relay home (relay.example.net:17444)"
	cases := []struct {
		name     string
		sentence string
	}{
		{"proxy unreachable", "the proxy at proxy.example.net:3128 could not be reached: the proxy did not answer"},
		{"proxy refused the tunnel", "the proxy at proxy.example.net:3128 refused the tunnel with status 403"},
		{"proxy requires authentication", "the proxy at proxy.example.net:3128 requires authentication"},
		{"unsupported proxy scheme", "HTTPS_PROXY holds a proxy URL with unsupported scheme socks5; only http and https are supported"},
		{"unparsable proxy value", "the proxy named by HTTPS_PROXY could not be parsed"},
		{"proxy certificate", "the proxy at proxy.example.net:3128 could not be verified: the certificate could not be verified"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := transportError(entry, &proxySentenceError{sentence: tc.sentence})
			want := "relay unreachable: " + label + ": " + tc.sentence
			if got := err.Error(); got != want {
				t.Fatalf("error = %q, want %q", got, want)
			}
		})
	}
}

// TestProxyFirstHopCancellationKeepsContextError checks that a first hop that
// fails because the parent context was cancelled returns context.Canceled
// itself, not a proxy sentence wrapping it.
func TestProxyFirstHopCancellationKeepsContextError(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := dialRelay(ctx, proxyRoute{addr: "127.0.0.1:1", scheme: "http", variable: "HTTPS_PROXY"}, "relay.example.net:443", 5*time.Second, nil, "test", firstHop)
	if err != context.Canceled {
		t.Fatalf("error = %v (%T), want context.Canceled", err, err)
	}
}

// TestProxyBytesAfterAnswer checks that bytes the proxy sends after its 200
// answer reach the connection's first reads.
func TestProxyBytesAfterAnswer(t *testing.T) {
	upstream, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listening: %v", err)
	}
	var mu sync.Mutex
	var accepted []net.Conn
	t.Cleanup(func() {
		_ = upstream.Close()
		mu.Lock()
		defer mu.Unlock()
		for _, conn := range accepted {
			_ = conn.Close()
		}
	})
	go func() {
		for {
			conn, err := upstream.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			accepted = append(accepted, conn)
			mu.Unlock()
		}
	}()
	proxy := startTestProxy(t, proxyOptions{banner: "buffered-payload"})
	conn, err := dialRelay(context.Background(), proxyRoute{addr: proxy.Addr(), scheme: "http", variable: "HTTPS_PROXY"}, upstream.Addr().String(), 5*time.Second, nil, "test", firstHop)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer func() { _ = conn.Close() }()
	// The deadline turns a lost banner into a failure instead of a blocked
	// read.
	_ = conn.SetReadDeadline(time.Now().Add(time.Second))
	buf := make([]byte, len("buffered-payload"))
	if _, err := io.ReadFull(conn, buf); err != nil {
		t.Fatalf("read: %v", err)
	}
	if string(buf) != "buffered-payload" {
		t.Errorf("read %q, want the bytes after the answer", buf)
	}
}

// TestProxy2xxKeepsTunnel checks that a 2xx answer other than 200 leaves the
// tunnel in place, as the design says: the bytes still reach the upstream and
// come back.
func TestProxy2xxKeepsTunnel(t *testing.T) {
	upstream, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listening: %v", err)
	}
	t.Cleanup(func() { _ = upstream.Close() })
	go func() {
		for {
			conn, err := upstream.Accept()
			if err != nil {
				return
			}
			go func() {
				defer func() { _ = conn.Close() }()
				_, _ = io.Copy(conn, conn)
			}()
		}
	}()
	proxy := startTestProxy(t, proxyOptions{successStatus: 204})
	conn, err := dialRelay(context.Background(), proxyRoute{addr: proxy.Addr(), scheme: "http", variable: "HTTPS_PROXY"}, upstream.Addr().String(), 5*time.Second, nil, "test", firstHop)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer func() { _ = conn.Close() }()
	_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
	if _, err := conn.Write([]byte("through-the-tunnel")); err != nil {
		t.Fatalf("write: %v", err)
	}
	buf := make([]byte, len("through-the-tunnel"))
	if _, err := io.ReadFull(conn, buf); err != nil {
		t.Fatalf("read: %v", err)
	}
	if string(buf) != "through-the-tunnel" {
		t.Errorf("read %q, want the echoed bytes", buf)
	}
}

// TestProxyCONNECTHonoursCancellation checks that cancelling the context ends a
// wait for a proxy that accepted the CONNECT and never answers, so a shutdown
// does not wait out the dial timeout.
func TestProxyCONNECTHonoursCancellation(t *testing.T) {
	proxy := startTestProxy(t, proxyOptions{hang: true})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	type result struct {
		conn net.Conn
		err  error
	}
	done := make(chan result, 1)
	go func() {
		conn, err := dialRelay(ctx, proxyRoute{addr: proxy.Addr(), scheme: "http", variable: "HTTPS_PROXY"}, "relay.example.net:443", 30*time.Second, nil, "test", firstHop)
		done <- result{conn: conn, err: err}
	}()
	waitFor(t, 5*time.Second, "the proxy's CONNECT", func() bool {
		return proxy.ConnectsTo("relay.example.net:443") == 1
	})
	started := time.Now()
	cancel()
	select {
	case got := <-done:
		if got.conn != nil {
			_ = got.conn.Close()
			t.Fatal("dialRelay returned a connection after cancellation")
		}
		if !errors.Is(got.err, context.Canceled) {
			t.Fatalf("error = %v, want context.Canceled", got.err)
		}
		if elapsed := time.Since(started); elapsed > time.Second {
			t.Fatalf("dialRelay returned %v after cancellation, want within 1s", elapsed)
		}
	case <-time.After(time.Second):
		t.Fatal("dialRelay did not return within 1s of cancellation")
	}
}

// ignoreFirstDeadlineConn ignores its first SetDeadline call and passes later
// ones through. A test uses it so the connection deadline set from the dial
// timeout is dropped, and the context's cancellation callback is what ends a
// read blocked on a proxy that never answers.
type ignoreFirstDeadlineConn struct {
	net.Conn
	once sync.Once
}

func (c *ignoreFirstDeadlineConn) SetDeadline(t time.Time) error {
	ignored := false
	c.once.Do(func() { ignored = true })
	if ignored {
		return nil
	}
	return c.Conn.SetDeadline(t)
}

// TestProxyCONNECTTimeoutKeepsSentence checks that a proxy which accepts the
// CONNECT and never answers keeps the proxy sentence when the dial timeout ends
// the wait. The first hop ignores the connection deadline the dial timeout sets,
// so the read can only end through the context's cancellation callback; the
// parent context is not cancelled, so only that callback may unblock it and the
// sentence must survive.
func TestProxyCONNECTTimeoutKeepsSentence(t *testing.T) {
	proxy := startTestProxy(t, proxyOptions{hang: true})
	dial := func(ctx context.Context, hop string) (net.Conn, error) {
		conn, err := netdial.DialContext(ctx, "tcp", hop)
		if err != nil {
			return nil, err
		}
		return &ignoreFirstDeadlineConn{Conn: conn}, nil
	}
	conn, err := dialRelay(context.Background(), proxyRoute{addr: proxy.Addr(), scheme: "http", variable: "HTTPS_PROXY"}, "relay.example.net:443", 200*time.Millisecond, nil, "test", dial)
	if conn != nil {
		_ = conn.Close()
		t.Fatal("dialRelay returned a connection for a proxy that never answered")
	}
	var sentence *proxySentenceError
	if !errors.As(err, &sentence) {
		t.Fatalf("error = %v (%T), want a *proxySentenceError", err, err)
	}
	want := "the proxy at " + proxy.Addr() + " could not be reached: the proxy did not answer"
	if sentence.sentence != want {
		t.Fatalf("sentence = %q, want %q", sentence.sentence, want)
	}
}

// closedAddr returns a loopback address no listener holds.
func closedAddr(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listening: %v", err)
	}
	addr := listener.Addr().String()
	_ = listener.Close()
	return addr
}

// TestTLSToTheProxy checks TLS to an https proxy: a trusted certificate tunnels
// and an untrusted one fails with the TLS-to-proxy sentence. The proxy is
// reached as localhost and its certificate names only localhost, while the relay
// listens on 127.0.0.1, so the test fails if the proxy's ServerName is taken
// from the relay's address instead of the proxy's.
func TestTLSToTheProxy(t *testing.T) {
	cert, proxyCert := selfSignedCert(t)

	t.Run("trusted", func(t *testing.T) {
		relay := relaytest.New(t, relaytest.Options{})
		proxy := startTestProxy(t, proxyOptions{tlsConfig: &tls.Config{Certificates: []tls.Certificate{*cert}}})
		roots := relay.RootCAs().Clone()
		roots.AddCert(proxyCert)
		route := proxyRoute{addr: localhostAddr(t, proxy.Addr()), scheme: "https", variable: "HTTPS_PROXY"}
		c := newRoutedClient(t, config.RelayEntry{Name: "home", Address: relay.Addr(), APIKey: validKey("a"), Register: true}, route, roots, io.Discard)
		registerOnce(t, c)
		if got := proxy.ConnectsTo(relay.Addr()); got == 0 {
			t.Fatal("the proxy received no CONNECT for the relay")
		}
	})

	t.Run("untrusted", func(t *testing.T) {
		relay := relaytest.New(t, relaytest.Options{})
		proxy := startTestProxy(t, proxyOptions{tlsConfig: &tls.Config{Certificates: []tls.Certificate{*cert}}})
		route := proxyRoute{addr: localhostAddr(t, proxy.Addr()), scheme: "https", variable: "HTTPS_PROXY"}
		c := newRoutedClient(t, config.RelayEntry{Name: "home", Address: relay.Addr(), APIKey: validKey("a"), Register: true}, route, relay.RootCAs(), io.Discard)
		c.Start()
		want := "the proxy at " + route.addr + " could not be verified: the certificate could not be verified"
		waitFor(t, 6*time.Second, "the TLS-to-proxy detail", func() bool {
			states := c.States()
			return len(states) == 1 && strings.Contains(states[0].Detail, want)
		})
	})
}

// localhostAddr returns addr with its host replaced by localhost, so a proxy
// reached there presents the certificate it holds for localhost.
func localhostAddr(t *testing.T, addr string) string {
	t.Helper()
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		t.Fatalf("splitting %q: %v", addr, err)
	}
	return net.JoinHostPort("localhost", port)
}

// selfSignedCert returns a self-signed certificate for localhost and its parsed
// leaf. It names no IP address, so a client that uses the listener's IP as its
// server name fails the check.
func selfSignedCert(t *testing.T) (*tls.Certificate, *x509.Certificate) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generating the key: %v", err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()),
		Subject:      pkix.Name{CommonName: "test proxy"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames:     []string{"localhost"},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("creating the certificate: %v", err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("parsing the certificate: %v", err)
	}
	return &tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key, Leaf: leaf}, leaf
}

// newRoutedClient builds a Client for entry whose every relay address takes
// route, with the given roots and a log writer.
func newRoutedClient(t *testing.T, entry config.RelayEntry, route proxyRoute, roots *x509.CertPool, logOutput io.Writer) *Client {
	t.Helper()
	settings := &fakeSettings{
		relays: []config.RelayEntry{entry},
		min:    40 * time.Millisecond,
		max:    80 * time.Millisecond,
		grace:  200 * time.Millisecond,
		dial:   3 * time.Second,
	}
	c, err := New(Options{
		Identity:   relaytest.NewIdentity(t),
		Settings:   settings,
		OnAccepted: func(net.Conn, Purpose) {},
		RootCAs:    roots,
		Logger:     slog.New(slog.NewTextHandler(logOutput, &slog.HandlerOptions{Level: slog.LevelDebug})),
		LookupEnv:  emptyEnv,
		route:      func(string) proxyRoute { return route },
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(c.Close)
	return c
}

// TestProxyTunnelsRelayConnections checks that registration, a request, the
// stream and a data connection pass an http proxy, that the proxy sees no
// connection but the relay's, and that Status names the proxy.
func TestProxyTunnelsRelayConnections(t *testing.T) {
	relay := relaytest.New(t, relaytest.Options{})
	proxy := startTestProxy(t, proxyOptions{})
	route := proxyRoute{addr: proxy.Addr(), scheme: "http", variable: "HTTPS_PROXY"}
	entry := config.RelayEntry{Name: "home", Address: relay.Addr(), APIKey: validKey("a"), Register: true}
	c := newRoutedClient(t, entry, route, relay.RootCAs(), io.Discard)
	registerOnce(t, c)

	if got := proxy.ConnectsTo(relay.Addr()); got < 2 {
		t.Fatalf("the proxy received %d CONNECTs for the relay, want the request and stream clients' ones", got)
	}
	for _, record := range proxy.ConnectRecords() {
		if record.target != relay.Addr() {
			t.Fatalf("the proxy saw a CONNECT to %q, want only the relay %q", record.target, relay.Addr())
		}
	}
	if states := c.States(); len(states) != 1 || states[0].Proxy != proxy.Addr() {
		t.Fatalf("Status.Proxy = %q, want %q", states[0].Proxy, proxy.Addr())
	}

	before := proxy.ConnectsTo(relay.Addr())
	_, err := dialDataConn(context.Background(), entry, route, "prt_invalid", "", relay.RootCAs(), EntryFromConfigFile, "", "test", 5*time.Second, nil)
	if got := proxy.ConnectsTo(relay.Addr()); got != before+1 {
		t.Fatalf("the data connection sent %d CONNECTs, want one more", got-before)
	}
	var proxyFailure *proxySentenceError
	if err != nil && errors.As(err, &proxyFailure) {
		t.Fatalf("the data connection failed at the proxy: %v", err)
	}
}

// TestProxyCertificateCheckInsideTunnel checks that the relay's certificate is
// still checked inside the tunnel: a proxy that connects the tunnel to a server
// with another certificate fails the check and no request reaches it.
func TestProxyCertificateCheckInsideTunnel(t *testing.T) {
	relay := relaytest.New(t, relaytest.Options{})
	other := relaytest.New(t, relaytest.Options{Hosts: []string{"other.example"}})
	proxy := startTestProxy(t, proxyOptions{redirect: map[string]string{relay.Addr(): other.Addr()}})
	route := proxyRoute{addr: proxy.Addr(), scheme: "http", variable: "HTTPS_PROXY"}
	entry := config.RelayEntry{Name: "home", Address: relay.Addr(), APIKey: validKey("a"), Register: true}
	c := newRoutedClient(t, entry, route, relay.RootCAs(), io.Discard)
	c.Start()
	waitFor(t, 6*time.Second, "the certificate detail", func() bool {
		states := c.States()
		return len(states) == 1 && strings.Contains(states[0].Detail, "relay certificate could not be verified")
	})
	if requests := other.Requests(); len(requests) != 0 {
		t.Fatalf("the endpoint behind the tunnel received %d request(s)", len(requests))
	}
}

// TestProxyCredentialsNeverReachTexts checks that no failure text or log line
// carries the proxy's user or password.
func TestProxyCredentialsNeverReachTexts(t *testing.T) {
	var logs bytes.Buffer
	relay := relaytest.New(t, relaytest.Options{})
	proxy := startTestProxy(t, proxyOptions{requireAuth: "alice:topsecret"})
	route := proxyRoute{addr: proxy.Addr(), scheme: "http", user: "alice", password: "wrong-topsecret", variable: "HTTPS_PROXY"}
	entry := config.RelayEntry{Name: "home", Address: relay.Addr(), APIKey: validKey("a"), Register: true}
	c := newRoutedClient(t, entry, route, relay.RootCAs(), &logs)
	c.Start()
	waitFor(t, 6*time.Second, "the authentication detail", func() bool {
		states := c.States()
		return len(states) == 1 && strings.Contains(states[0].Detail, "requires authentication")
	})
	if output := logs.String(); strings.Contains(output, "topsecret") || strings.Contains(output, "alice") {
		t.Errorf("the log carries a credential:\n%s", output)
	}
	if detail := c.States()[0].Detail; strings.Contains(detail, "topsecret") || strings.Contains(detail, "alice") {
		t.Errorf("the detail %q carries a credential", detail)
	}
}

// TestProxyInfoLineNamesProxy checks the Info line a proxied record writes: the
// message is the run log's `relay <name>: reached through proxy <host:port>`,
// with the entry and the proxy host:port as fields and never a credential.
func TestProxyInfoLineNamesProxy(t *testing.T) {
	var logs bytes.Buffer
	relay := relaytest.New(t, relaytest.Options{})
	proxy := startTestProxy(t, proxyOptions{})
	route := proxyRoute{addr: proxy.Addr(), scheme: "http", user: "alice", password: "topsecret", variable: "HTTPS_PROXY"}
	entry := config.RelayEntry{Name: "home", Address: relay.Addr(), APIKey: validKey("a"), Register: true}
	settings := &fakeSettings{relays: []config.RelayEntry{entry}, min: 40 * time.Millisecond, max: 80 * time.Millisecond, grace: 200 * time.Millisecond, dial: 3 * time.Second}
	c, err := New(Options{
		Identity:   relaytest.NewIdentity(t),
		Settings:   settings,
		OnAccepted: func(net.Conn, Purpose) {},
		RootCAs:    relay.RootCAs(),
		Logger:     slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelInfo})),
		LookupEnv:  emptyEnv,
		route:      func(string) proxyRoute { return route },
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(c.Close)

	// New writes the line, so no wait is needed.
	var line map[string]any
	for _, raw := range strings.Split(strings.TrimSpace(logs.String()), "\n") {
		var rec map[string]any
		if err := json.Unmarshal([]byte(raw), &rec); err != nil {
			continue
		}
		if rec["msg"] == "relay_proxy_reached" {
			line = rec
			break
		}
	}
	if line == nil {
		t.Fatalf("no relay_proxy_reached line:\n%s", logs.String())
	}
	if want := "relay home: reached through proxy " + proxy.Addr(); line["message"] != want {
		t.Errorf("message = %v, want %q", line["message"], want)
	}
	if line["relay"] != "home" {
		t.Errorf("relay = %v, want home", line["relay"])
	}
	if line["proxy"] != proxy.Addr() {
		t.Errorf("proxy = %v, want %q", line["proxy"], proxy.Addr())
	}
	if output := logs.String(); strings.Contains(output, "topsecret") || strings.Contains(output, "alice") {
		t.Errorf("the log carries a credential:\n%s", output)
	}
}

// TestUnusableProxyVariableFailsEveryDial checks each unusable proxy value: New
// writes one Error line carrying its fixed sentence once, and every dial's
// detail carries the sentence and never the value.
func TestUnusableProxyVariableFailsEveryDial(t *testing.T) {
	const (
		parsed = "the proxy named by HTTPS_PROXY could not be parsed"
		socks5 = "HTTPS_PROXY holds a proxy URL with unsupported scheme socks5; only http and https are supported"
	)
	cases := []struct {
		name      string
		value     string
		sentence  string
		forbidden []string
	}{
		{name: "socks5", value: "socks5://secret-host.example:1080", sentence: socks5, forbidden: []string{"secret-host.example", "1080"}},
		{name: "unparsable", value: "http://%zz", sentence: parsed, forbidden: []string{"%zz"}},
		{name: "bare http", value: "http://", sentence: parsed, forbidden: []string{"http:"}},
		{name: "bare https", value: "https://", sentence: parsed, forbidden: []string{"https:"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var logs bytes.Buffer
			relay := relaytest.New(t, relaytest.Options{})
			entry := config.RelayEntry{Name: "home", Address: relay.Addr(), APIKey: validKey("a"), Register: true}
			settings := &fakeSettings{relays: []config.RelayEntry{entry}, min: time.Second, max: time.Second, grace: 200 * time.Millisecond, dial: 2 * time.Second}
			c, err := New(Options{
				Identity:   relaytest.NewIdentity(t),
				Settings:   settings,
				OnAccepted: func(net.Conn, Purpose) {},
				RootCAs:    relay.RootCAs(),
				Logger:     slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
				LookupEnv:  lookupEnvMap(map[string]string{"HTTPS_PROXY": tc.value}),
			})
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			t.Cleanup(c.Close)
			output := logs.String()
			var errorLines []string
			for _, line := range strings.Split(output, "\n") {
				if strings.Contains(line, "level=ERROR") {
					errorLines = append(errorLines, line)
				}
			}
			if len(errorLines) != 1 {
				t.Fatalf("New wrote %d Error lines, want one:\n%s", len(errorLines), output)
			}
			if !strings.Contains(errorLines[0], "HTTPS_PROXY") {
				t.Errorf("the Error line does not name the variable: %s", errorLines[0])
			}
			if got := strings.Count(errorLines[0], tc.sentence); got != 1 {
				t.Errorf("the Error line carries the sentence %d times, want once: %s", got, errorLines[0])
			}
			c.Start()
			// Two distinct details are two dials' results: a wait of
			// reconnect_min separates their next-attempt times.
			seen := map[string]bool{}
			deadline := time.Now().Add(10 * time.Second)
			for len(seen) < 2 {
				if time.Now().After(deadline) {
					t.Fatalf("saw %d dial details in 10s, want two", len(seen))
				}
				states := c.States()
				if len(states) != 1 {
					t.Fatalf("States() has %d records, want one", len(states))
				}
				if detail := states[0].Detail; detail != "" {
					if !strings.Contains(detail, tc.sentence) {
						t.Fatalf("a dial's detail does not carry the sentence: %q", detail)
					}
					seen[detail] = true
				}
				time.Sleep(5 * time.Millisecond)
			}
			states := c.States()
			if states[0].Proxy != "" {
				t.Errorf("Status.Proxy = %q, want empty for an unusable variable", states[0].Proxy)
			}
			for _, secret := range tc.forbidden {
				if strings.Contains(output, secret) {
					t.Errorf("the log carries %q:\n%s", secret, output)
				}
				if strings.Contains(states[0].Detail, secret) {
					t.Errorf("the detail %q carries %q", states[0].Detail, secret)
				}
			}
		})
	}
}

// TestStatusProxyEmptyWhenDirect checks that a loopback relay reached directly
// reports no proxy.
func TestStatusProxyEmptyWhenDirect(t *testing.T) {
	relay := relaytest.New(t, relaytest.Options{})
	entry := config.RelayEntry{Name: "home", Address: relay.Addr(), APIKey: validKey("a"), Register: false}
	settings := &fakeSettings{relays: []config.RelayEntry{entry}, min: 40 * time.Millisecond, max: 80 * time.Millisecond, grace: 200 * time.Millisecond, dial: 2 * time.Second}
	c, err := New(Options{
		Identity:   relaytest.NewIdentity(t),
		Settings:   settings,
		OnAccepted: func(net.Conn, Purpose) {},
		RootCAs:    relay.RootCAs(),
		Logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
		LookupEnv:  lookupEnvMap(map[string]string{"HTTPS_PROXY": "http://proxy.example:3128"}),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(c.Close)
	states := c.States()
	if len(states) != 1 || states[0].Proxy != "" {
		t.Fatalf("Status.Proxy = %q, want empty for a direct loopback relay", states[0].Proxy)
	}
}
