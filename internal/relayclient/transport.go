package relayclient

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/netdial"
)

const (
	// relayHeadersLimit is the largest response header block the client reads,
	// above the relay's own 8 KiB so that headers a gateway adds still fit.
	relayHeadersLimit = 16 << 10
	// idleRequestConnections is the number of idle connections the request
	// client pools.
	idleRequestConnections = 2
	// defaultVersion is the version the User-Agent names when none is set.
	defaultVersion = "dev"
)

var (
	// requestIdleTimeout is how long the request client keeps an idle
	// connection open, before the relay closes an idle control-plane one. A
	// test shortens it; net/http measures it in real time.
	requestIdleTimeout = 30 * time.Second
	// relayResponseHeaderTimeout bounds the wait for a response header block.
	// A test shortens it; net/http measures it in real time.
	relayResponseHeaderTimeout = 15 * time.Second
)

// httpClients holds the two HTTP clients of one relay record: stream carries
// the registration stream and request carries every other request.
type httpClients struct {
	stream  *http.Client
	request *http.Client
}

// newHTTPClients builds the stream and request clients of one record. The
// stream client holds one connection for the life of the registration stream;
// the request client pools at most two idle connections for 30 seconds. Every
// connection runs its TLS handshake within dialTimeout.
func newHTTPClients(entry config.RelayEntry, route proxyRoute, roots *x509.CertPool, version string, dialTimeout time.Duration, source EntrySource, persistDir string) *httpClients {
	tlsConfig := relayTLSConfig(entry, roots, source, persistDir)
	newClient := func(purpose netdial.Purpose, pooled bool) *http.Client {
		transport := &http.Transport{
			// The tunnel to the relay, direct or through the environment's
			// proxy, comes from DialContext; net/http's own proxy handling
			// stays off so the test dial proxy and its fault injection keep
			// working.
			Proxy: nil,
			DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
				return dialRelay(ctx, route, address, dialTimeout, roots, version, func(ctx context.Context, hop string) (net.Conn, error) {
					return netdial.DialContext(netdial.WithPurpose(ctx, purpose), "tcp", hop)
				})
			},
			TLSClientConfig:        tlsConfig.Clone(),
			ForceAttemptHTTP2:      false,
			MaxResponseHeaderBytes: relayHeadersLimit,
			TLSHandshakeTimeout:    dialTimeout,
			ResponseHeaderTimeout:  relayResponseHeaderTimeout,
			DisableCompression:     true,
		}
		if pooled {
			transport.MaxIdleConns = idleRequestConnections
			transport.MaxIdleConnsPerHost = idleRequestConnections
			transport.IdleConnTimeout = requestIdleTimeout
		} else {
			transport.MaxIdleConns = 1
			transport.MaxIdleConnsPerHost = 1
		}
		return &http.Client{
			Transport: &relayRoundTripper{base: transport, version: version},
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		}
	}
	return &httpClients{
		stream:  newClient(netdial.PurposeRelayStream, false),
		request: newClient(netdial.PurposeRelayRequest, true),
	}
}

// relayRoundTripper sets the User-Agent and removes any Origin header from
// every request the client sends, so no request can carry an Origin and every
// request names the Broker's version.
type relayRoundTripper struct {
	base    http.RoundTripper
	version string
}

func (t *relayRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	clone := req.Clone(req.Context())
	if clone.Header == nil {
		clone.Header = make(http.Header)
	}
	if clone.Header.Get("User-Agent") == "" {
		clone.Header.Set("User-Agent", userAgent(t.version))
	}
	clone.Header.Del("Origin")
	return t.base.RoundTrip(clone)
}

// CloseIdleConnections closes the base transport's idle connections, so the
// http.Client that wraps this round tripper closes its pool when asked.
func (t *relayRoundTripper) CloseIdleConnections() {
	if c, ok := t.base.(interface{ CloseIdleConnections() }); ok {
		c.CloseIdleConnections()
	}
}

// userAgent returns the User-Agent the client sends for version.
func userAgent(version string) string {
	if version == "" {
		version = defaultVersion
	}
	return "peers/" + version
}

// doRequest performs req on client and returns the body of a 2xx answer. It
// bounds the response headers and body, never follows a redirect, and maps a
// non-2xx answer, a transport failure or a certificate refusal to an *Error.
func doRequest(ctx context.Context, client *http.Client, entry config.RelayEntry, facts *RelayFacts, req *http.Request) ([]byte, error) {
	resp, err := client.Do(req.WithContext(ctx))
	if err != nil {
		return nil, requestError(entry, err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, relayBodyLimit+1))
	if err != nil {
		return nil, transportError(entry, err)
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return nil, failureFromAnswer(entry, resp.StatusCode, body, facts)
	}
	if len(body) > relayBodyLimit {
		return nil, protocolError(entry, "body")
	}
	return body, nil
}

// openStream performs the registration request on the stream client and returns
// the event-stream body of a 2xx answer for the caller to read. It maps a
// non-2xx answer, a transport failure or a certificate refusal to an *Error and
// never follows a redirect.
func openStream(ctx context.Context, client *http.Client, entry config.RelayEntry, facts *RelayFacts, req *http.Request) (io.ReadCloser, error) {
	resp, err := client.Do(req.WithContext(ctx))
	if err != nil {
		return nil, requestError(entry, err)
	}
	if resp.StatusCode >= 200 && resp.StatusCode <= 299 {
		if ct := resp.Header.Get("Content-Type"); !hasEventStreamType(ct) {
			_ = resp.Body.Close()
			return nil, protocolError(entry, "first event was not registered")
		}
		return resp.Body, nil
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, relayBodyLimit+1))
	if err != nil {
		return nil, transportError(entry, err)
	}
	return nil, failureFromAnswer(entry, resp.StatusCode, body, facts)
}

// requestError maps a failure of client.Do to an *Error. A response header
// block over the bound is a protocol error naming the headers; an answer
// net/http cannot parse is a protocol error naming the body, so the relay's own
// bytes never reach a text; anything else is a transport failure.
func requestError(entry config.RelayEntry, err error) *Error {
	msg := err.Error()
	switch {
	case strings.Contains(msg, "server response headers exceeded"):
		return protocolError(entry, "headers")
	case strings.Contains(msg, "malformed HTTP status code"),
		strings.Contains(msg, "malformed HTTP response"),
		strings.Contains(msg, "malformed MIME header"):
		return protocolError(entry, "body")
	}
	return transportError(entry, err)
}

// transportError maps a dial, handshake or request failure to an *Error: a
// certificate the check refused becomes CertificateUnverified with its fixed
// sentence, a failed proxy step becomes Unreachable with the proxy's fixed
// sentence, and anything else Unreachable carrying the cause.
func transportError(entry config.RelayEntry, err error) *Error {
	var certificate *certificateSentenceError
	if errors.As(err, &certificate) {
		e := &Error{Reason: CertificateUnverified, Name: entry.Name, Relay: entry.Address, Cause: err}
		e.sentence = certificate.sentence
		return e
	}
	var proxy *proxySentenceError
	if errors.As(err, &proxy) {
		e := &Error{Reason: Unreachable, Name: entry.Name, Relay: entry.Address, Cause: err}
		e.sentence = proxy.sentence
		return e
	}
	return &Error{Reason: Unreachable, Name: entry.Name, Relay: entry.Address, Cause: err}
}

// relayTLSConfig returns the TLS configuration of every connection to the
// relay: TLS 1.2 and 1.3, ALPN http/1.1 only, the host of the entry's address
// as server name, and the certificate check of verifyRelayCertificate with the
// source of the entries the client keeps.
func relayTLSConfig(entry config.RelayEntry, roots *x509.CertPool, source EntrySource, persistDir string) *tls.Config {
	host, _, err := net.SplitHostPort(entry.Address)
	if err != nil {
		host = entry.Address
	}
	name := entry.Name
	trustSelfSigned := entry.TrustSelfSigned
	return &tls.Config{
		MinVersion: tls.VersionTLS12,
		ServerName: host,
		NextProtos: []string{"http/1.1"},
		// verifyRelayCertificate is the only place the certificate is judged,
		// so the handshake's own chain check is off and runs there instead.
		InsecureSkipVerify: true,
		VerifyConnection: func(state tls.ConnectionState) error {
			return verifyRelayCertificate(state.PeerCertificates, name, host, trustSelfSigned, roots, source, persistDir)
		},
	}
}
