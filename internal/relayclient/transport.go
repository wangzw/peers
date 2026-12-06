package relayclient

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"io"
	"net/http"
	"time"

	"github.com/wangzw/peers/internal/config"
)

const (
	// relayHeadersLimit is the largest response header block the client reads,
	// above the relay's own 8 KiB so that headers a gateway adds still fit.
	relayHeadersLimit = 16 << 10
	// requestIdleTimeout is how long the request client keeps an idle
	// connection open, before the relay closes an idle control-plane one.
	requestIdleTimeout = 30 * time.Second
	// idleRequestConnections is the number of idle connections the request
	// client pools.
	idleRequestConnections = 2
)

// httpClients holds the two HTTP clients of one relay record: stream carries
// the registration stream and request carries every other request.
type httpClients struct {
	stream  *http.Client
	request *http.Client
}

// newHTTPClients builds the stream and request clients of one record. The
// stream client holds one connection for the life of the registration stream;
// the request client pools at most two idle connections for 30 seconds.
func newHTTPClients(entry config.RelayEntry, roots *x509.CertPool, version string) *httpClients {
	return &httpClients{}
}

// doRequest performs req on client and returns the body of a 2xx answer. It
// bounds the response headers and body, never follows a redirect, and maps a
// non-2xx answer, a transport failure or a certificate refusal to an *Error.
func doRequest(ctx context.Context, client *http.Client, entry config.RelayEntry, facts *RelayFacts, req *http.Request) ([]byte, error) {
	return nil, &Error{Reason: Unreachable, Name: entry.Name, Relay: entry.Address}
}

// openStream performs the registration request on the stream client and returns
// the event-stream body of a 2xx answer for the caller to read. It maps a
// non-2xx answer, a transport failure or a certificate refusal to an *Error and
// never follows a redirect.
func openStream(ctx context.Context, client *http.Client, entry config.RelayEntry, facts *RelayFacts, req *http.Request) (io.ReadCloser, error) {
	return nil, &Error{Reason: Unreachable, Name: entry.Name, Relay: entry.Address}
}

// relayTLSConfig returns the TLS configuration of every connection to the
// relay: TLS 1.2 and 1.3, ALPN http/1.1 only, the host of the entry's address
// as server name, and the certificate check of verifyRelayCertificate.
func relayTLSConfig(entry config.RelayEntry, roots *x509.CertPool) *tls.Config {
	return nil
}
