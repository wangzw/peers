package link

import (
	"context"
	"crypto/tls"
	"errors"
	"strings"

	"github.com/wangzw/peers/internal/relayaddr"
)

// isRelayAddress reports whether address begins with the relay scheme, compared
// without case.
func isRelayAddress(address string) bool {
	return len(address) >= len(relayaddr.Scheme) &&
		strings.EqualFold(address[:len(relayaddr.Scheme)], relayaddr.Scheme)
}

// dialRelayTLS reaches the endpoint named by relay and id through the relay
// client and runs the TLS client handshake over the joined connection, bounded
// by one link.dial_timeout; the relay client bounds Dial itself. It returns an
// error without dialing when Options.Relays is nil.
func (l *Link) dialRelayTLS(ctx context.Context, relay, id string, check identityCheck) (*tls.Conn, peerIdentity, error) {
	if l.relays == nil {
		return nil, peerIdentity{}, errors.New("no relay client is available")
	}

	raw, err := l.relays.Dial(ctx, relay, id)
	if err != nil {
		return nil, peerIdentity{}, err
	}

	handshakeCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	if stop := l.clock.AfterFunc(l.settings.DialTimeout(), cancel); stop != nil {
		defer stop()
	}
	return l.clientHandshake(handshakeCtx, raw, check)
}
