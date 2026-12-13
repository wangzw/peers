package link

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"strings"
	"sync"

	"github.com/wangzw/peers/internal/relayclient"
	"github.com/wangzw/peers/pkg/relay/relayaddr"
)

// relayQuotaCloseCode is the relay close code that reports a used-up traffic
// quota.
const relayQuotaCloseCode = 4003

// relayConn wraps the connection RelayDialer.Dial returns and keeps the relay
// close frame its reads report.
type relayConn struct {
	net.Conn
	mu       sync.Mutex
	closeErr *relayclient.CloseError
}

// Read passes the read through and remembers a relay close frame it reports.
func (c *relayConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	var closeErr *relayclient.CloseError
	if errors.As(err, &closeErr) {
		c.mu.Lock()
		c.closeErr = closeErr
		c.mu.Unlock()
	}
	return n, err
}

// quotaExhausted reports whether the relay said this side's traffic quota is
// used up.
func (c *relayConn) quotaExhausted() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closeErr != nil && c.closeErr.Code == relayQuotaCloseCode
}

// isRelayAddress reports whether address begins with the relay scheme, compared
// without case.
func isRelayAddress(address string) bool {
	return len(address) >= len(relayaddr.Scheme) &&
		strings.EqualFold(address[:len(relayaddr.Scheme)], relayaddr.Scheme)
}

// dialRelayTLS reaches the endpoint named by relay and id through the relay
// client and runs the TLS client handshake over the joined connection, bounded
// by one link.dial_timeout; the relay client bounds Dial itself. purpose is the
// connection type the relay learns: PurposeLink for a link or pairing dial and
// PurposeFile for a file-transfer connection. It returns an error without
// dialing when Options.Relays is nil.
func (l *Link) dialRelayTLS(ctx context.Context, relay, id string, purpose relayclient.Purpose, check identityCheck) (*tls.Conn, peerIdentity, error) {
	if l.relays == nil {
		return nil, peerIdentity{}, errors.New("no relay client is available")
	}

	raw, err := l.relays.Dial(ctx, relay, id, purpose)
	if err != nil {
		return nil, peerIdentity{}, err
	}
	watched := &relayConn{Conn: raw}

	handshakeCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	if stop := l.clock.AfterFunc(l.settings.DialTimeout(), cancel); stop != nil {
		defer stop()
	}
	tc, identity, err := l.clientHandshake(handshakeCtx, watched, check)
	if err != nil {
		return nil, peerIdentity{}, err
	}
	identity.relayClose = watched
	return tc, identity, nil
}
