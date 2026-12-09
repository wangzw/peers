package relayclient

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"errors"
	"io"
	"net"
	"net/url"
	"strconv"
	"strings"
	"time"

	"golang.org/x/net/http/httpproxy"
)

// proxyRoute is how one relay record reaches its relay: directly, or through
// the HTTP proxy the environment names.
type proxyRoute struct {
	// addr is the proxy's host:port; empty for a direct route.
	addr string
	// scheme is the proxy URL's scheme, http or https; empty for a direct
	// route.
	scheme string
	// user and password are the credentials the proxy URL carries; empty when
	// it carries none.
	user, password string
	// variable is the environment variable that supplied the proxy; empty for
	// a direct route.
	variable string
	// unusable is the fixed sentence of a proxy variable that cannot be used;
	// non-empty makes every dial of the record fail.
	unusable string
}

// proxyEnv is the proxy configuration read once at process start.
type proxyEnv struct {
	// httpsProxy is the proxy for relay connections, and variable the name of
	// the environment variable that supplied it.
	httpsProxy, variable string
	// noProxy is the exclusions the environment names.
	noProxy string
	// unusable is the fixed sentence of a proxy value that cannot be used.
	unusable string
}

// readProxyEnv reads the proxy variables through lookup once. It never reads
// HTTP_PROXY: every connection to a relay is HTTPS.
func readProxyEnv(lookup func(string) (string, bool)) proxyEnv {
	var env proxyEnv
	if value, ok := lookup("HTTPS_PROXY"); ok && value != "" {
		env.httpsProxy, env.variable = value, "HTTPS_PROXY"
	} else if value, ok := lookup("https_proxy"); ok && value != "" {
		env.httpsProxy, env.variable = value, "https_proxy"
	}
	if value, ok := lookup("NO_PROXY"); ok && value != "" {
		env.noProxy = value
	} else if value, ok := lookup("no_proxy"); ok && value != "" {
		env.noProxy = value
	}
	if env.httpsProxy != "" {
		env.unusable = proxyUnusableSentence(env.httpsProxy, env.variable)
	}
	return env
}

// proxyUnusableSentence returns the fixed sentence for a proxy value that
// cannot be used, or "" when it can. It refuses a value that names a scheme
// with no host: httpproxy's fallback would read a bare "http://" as the host
// "http:" and dial this machine. Every other value follows httpproxy's parsing,
// so a bare host:port is accepted as net/http accepts it.
func proxyUnusableSentence(value, variable string) string {
	if parsed, err := url.Parse(value); err == nil && parsed.Scheme != "" && parsed.Host == "" && parsed.Opaque == "" {
		return "the proxy named by " + variable + " could not be parsed"
	}
	target := &url.URL{Scheme: "https", Host: "relay.invalid:443"}
	config := httpproxy.Config{HTTPSProxy: value}
	proxyURL, err := config.ProxyFunc()(target)
	if err != nil || proxyURL == nil {
		return "the proxy named by " + variable + " could not be parsed"
	}
	switch scheme := strings.ToLower(proxyURL.Scheme); scheme {
	case "http", "https":
		if proxyURL.Hostname() == "" {
			return "the proxy named by " + variable + " could not be parsed"
		}
		return ""
	default:
		return variable + " holds a proxy URL with unsupported scheme " + scheme + "; only http and https are supported"
	}
}

// The causes the "the proxy at <proxy> could not be reached" sentence carries,
// one fixed phrase for each step that failed before a tunnel existed.
const (
	proxyNotConnectedCause = "the connection to the proxy failed"
	proxyNoAnswerCause     = "the proxy did not answer"
	proxyNotHTTPCause      = "the proxy's answer was not HTTP"
	proxyNotVerifiedCause  = "the certificate could not be verified"
)

// routeFor returns the route to address under the environment's rules: Go's
// proxy selection for https://address, so a NO_PROXY match and a loopback
// address go direct.
func (env proxyEnv) routeFor(address string) proxyRoute {
	if env.unusable != "" {
		return proxyRoute{unusable: env.unusable}
	}
	if env.httpsProxy == "" {
		return proxyRoute{}
	}
	target := &url.URL{Scheme: "https", Host: address}
	config := httpproxy.Config{HTTPSProxy: env.httpsProxy, NoProxy: env.noProxy}
	proxyURL, err := config.ProxyFunc()(target)
	if err != nil {
		return proxyRoute{unusable: "the proxy named by " + env.variable + " could not be parsed"}
	}
	if proxyURL == nil {
		return proxyRoute{}
	}
	scheme := strings.ToLower(proxyURL.Scheme)
	port := proxyURL.Port()
	switch {
	case port != "":
	case scheme == "https":
		port = "443"
	default:
		port = "80"
	}
	route := proxyRoute{addr: net.JoinHostPort(proxyURL.Hostname(), port), scheme: scheme, variable: env.variable}
	if proxyURL.User != nil {
		route.user = proxyURL.User.Username()
		route.password, _ = proxyURL.User.Password()
	}
	return route
}

// dialRelay opens a connection to relay, directly or through the route's HTTP
// proxy, and returns it before the TLS to the relay. An https proxy is reached
// over TLS verified against roots; the tunnel then carries the relay's own TLS.
// firstHop dials one hop, the relay or the proxy, through netdial.
func dialRelay(ctx context.Context, route proxyRoute, relay string, dialTimeout time.Duration, roots *x509.CertPool, version string, firstHop func(context.Context, string) (net.Conn, error)) (net.Conn, error) {
	if route.unusable != "" {
		return nil, &proxySentenceError{sentence: route.unusable}
	}
	if dialTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, dialTimeout)
		defer cancel()
	}
	if route.addr == "" {
		return firstHop(ctx, relay)
	}
	conn, err := firstHop(ctx, route.addr)
	if err != nil {
		// Only a cancelled parent context replaces the sentence: a dial
		// timeout keeps it, so a proxy that never answers is still reported as
		// such.
		if ctxErr := ctx.Err(); errors.Is(ctxErr, context.Canceled) {
			return nil, ctxErr
		}
		return nil, &proxySentenceError{sentence: "the proxy at " + route.addr + " could not be reached: " + proxyNotConnectedCause, cause: err}
	}
	if deadline, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(deadline)
	}
	// A cancelled context ends a wait for the proxy, including a read blocked
	// on a proxy that accepted the CONNECT and never answers: a deadline in
	// the past unblocks the read, and the error below becomes the context's.
	// The callback keeps the dialed connection's value, not the variable, so a
	// later TLS wrap below cannot race with it; the TLS connection reads and
	// writes through the same socket, so the deadline still applies.
	dialed := conn
	stopCancel := context.AfterFunc(ctx, func() {
		_ = dialed.SetDeadline(time.Now())
	})
	defer stopCancel()
	if route.scheme == "https" {
		host, _, splitErr := net.SplitHostPort(route.addr)
		if splitErr != nil {
			host = route.addr
		}
		tlsConn := tls.Client(conn, &tls.Config{
			MinVersion: tls.VersionTLS12,
			ServerName: host,
			NextProtos: []string{"http/1.1"},
			RootCAs:    roots,
		})
		if err := tlsConn.HandshakeContext(ctx); err != nil {
			_ = conn.Close()
			// Only a cancelled parent context replaces the sentence: a dial
			// timeout keeps it, so a proxy that never answers is still reported
			// as such.
			if ctxErr := ctx.Err(); errors.Is(ctxErr, context.Canceled) {
				return nil, ctxErr
			}
			return nil, &proxySentenceError{sentence: "the proxy at " + route.addr + " could not be verified: " + proxyNotVerifiedCause, cause: err}
		}
		conn = tlsConn
	}
	reader := bufio.NewReaderSize(conn, 4096)
	status, err := exchangeCONNECT(conn, reader, route, relay, version)
	if err != nil {
		_ = conn.Close()
		// Only a cancelled parent context replaces the sentence: a dial
		// timeout keeps it, so a proxy that never answers is still reported as
		// such.
		if ctxErr := ctx.Err(); errors.Is(ctxErr, context.Canceled) {
			return nil, ctxErr
		}
		return nil, err
	}
	if status < 200 || status > 299 {
		_ = conn.Close()
		if status == 407 {
			return nil, &proxySentenceError{sentence: "the proxy at " + route.addr + " requires authentication"}
		}
		return nil, &proxySentenceError{sentence: "the proxy at " + route.addr + " refused the tunnel with status " + strconv.Itoa(status)}
	}
	// Stop the cancellation callback before clearing the deadline. Otherwise a
	// cancellation that lands between the clear and the deferred stop sets a
	// past deadline on the connection this function hands on.
	if !stopCancel() {
		_ = conn.Close()
		return nil, ctx.Err()
	}
	_ = conn.SetDeadline(time.Time{})
	return &bufferedConn{Conn: conn, r: reader}, nil
}

// exchangeCONNECT sends one CONNECT request for relay and reads the answer's
// status code, bounded by relayHeadersLimit. It never reads past the answer's
// header block, so the bytes the proxy sends after it reach the returned
// connection.
func exchangeCONNECT(conn net.Conn, reader *bufio.Reader, route proxyRoute, relay, version string) (int, error) {
	var request strings.Builder
	request.WriteString("CONNECT " + relay + " HTTP/1.1\r\n")
	request.WriteString("Host: " + relay + "\r\n")
	request.WriteString("User-Agent: " + userAgent(version) + "\r\n")
	if route.user != "" {
		credentials := base64.StdEncoding.EncodeToString([]byte(route.user + ":" + route.password))
		request.WriteString("Proxy-Authorization: Basic " + credentials + "\r\n")
	}
	request.WriteString("\r\n")
	if _, err := io.WriteString(conn, request.String()); err != nil {
		return 0, &proxySentenceError{sentence: "the proxy at " + route.addr + " could not be reached: " + proxyNotConnectedCause, cause: err}
	}
	status, err := readCONNECTStatus(reader)
	if err != nil {
		if errors.Is(err, errNotHTTP) {
			return 0, &proxySentenceError{sentence: "the proxy at " + route.addr + " could not be reached: " + proxyNotHTTPCause}
		}
		return 0, &proxySentenceError{sentence: "the proxy at " + route.addr + " could not be reached: " + proxyNoAnswerCause, cause: err}
	}
	return status, nil
}

// errNotHTTP reports that the proxy's answer does not begin like an HTTP
// status line.
var errNotHTTP = errors.New("relayclient: the proxy's answer is not HTTP")

// readCONNECTStatus reads an answer's status line and header block.
func readCONNECTStatus(reader *bufio.Reader) (int, error) {
	read := 0
	line, err := readHeaderLine(reader, &read)
	if err != nil {
		return 0, err
	}
	status, ok := parseStatusLine(line)
	if !ok {
		return 0, errNotHTTP
	}
	for {
		line, err := readHeaderLine(reader, &read)
		if err != nil {
			return 0, err
		}
		if line == "\r\n" || line == "\n" {
			return status, nil
		}
	}
}

// readHeaderLine reads one line and adds its length to read, failing when the
// header block passes relayHeadersLimit.
func readHeaderLine(reader *bufio.Reader, read *int) (string, error) {
	var line strings.Builder
	for {
		chunk, err := reader.ReadSlice('\n')
		line.Write(chunk)
		*read += len(chunk)
		if *read > relayHeadersLimit {
			return "", errors.New("relayclient: the proxy's header block is too large")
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

// parseStatusLine returns the status code of a status line, or false when the
// line is not one.
func parseStatusLine(line string) (int, bool) {
	rest, ok := strings.CutPrefix(line, "HTTP/")
	if !ok {
		return 0, false
	}
	space := strings.IndexByte(rest, ' ')
	if space < 0 {
		return 0, false
	}
	code := rest[space+1:]
	if end := strings.IndexAny(code, " \r\n"); end >= 0 {
		code = code[:end]
	}
	status, err := strconv.Atoi(code)
	if err != nil || status < 100 || status > 999 {
		return 0, false
	}
	return status, true
}

// bufferedConn returns the bytes the proxy sent after its CONNECT answer before
// the connection's own reads.
type bufferedConn struct {
	net.Conn
	r *bufio.Reader
}

// Read returns the buffered bytes first, then the connection's own.
func (c *bufferedConn) Read(p []byte) (int, error) { return c.r.Read(p) }

// proxySentenceError carries the one fixed sentence a failed proxy step shows.
// No text of the proxy's answer and no credential reaches it.
type proxySentenceError struct {
	sentence string
	cause    error
}

func (e *proxySentenceError) Error() string { return e.sentence }

// Unwrap returns the underlying dial or TLS failure so it stays reachable
// through errors.As and errors.Is.
func (e *proxySentenceError) Unwrap() error { return e.cause }
