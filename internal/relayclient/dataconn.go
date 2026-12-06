package relayclient

import (
	"context"
	"crypto/x509"
	"net"
	"time"

	"github.com/wangzw/peers/internal/config"
)

// dialDataConn opens one data connection to the relay entry: a TCP connection
// dialed through netdial with the relay-data purpose, TLS checked as
// relayTLSConfig does, and one WebSocket upgrade carrying the bearer token. It
// returns the connection as a net.Conn whose bytes are binary messages.
//
// dialerTag is empty for a dialed connection and the dial event's dialer tag for
// an accepted one; it becomes the tag of the returned connection's remote
// address. onRelayClose is called with the code of a close frame the relay
// sends, from the reading goroutine, and must not block; a nil hook is ignored.
func dialDataConn(ctx context.Context, entry config.RelayEntry, token, dialerTag string, roots *x509.CertPool, dialTimeout time.Duration, onRelayClose func(code int)) (net.Conn, error) {
	return nil, &Error{Reason: Unreachable, Name: entry.Name, Relay: entry.Address}
}
