package link

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"

	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/internal/relayclient"
	"github.com/wangzw/peers/pkg/relay/relayaddr"
)

var _ pairing.Transport = (*Link)(nil)

// PairDial dials address for the pairing handshake, hands the connection to
// run, and turns it into a link once pairing committed the peer. A run error is
// returned unchanged; the caller's context bounds only dialing and run, never
// the link that starts afterwards. It implements pairing.Transport.
//
// When expect is non-empty the endpoint must present one of its fingerprints in
// the TLS handshake; the handshake aborts before this side presents its
// certificate, and an endpoint that fails returns *pairing.EndpointMismatchError.
func (l *Link) PairDial(ctx context.Context, address string, expect []pairing.Fingerprint, run func(pairing.PairConn) error) error {
	l.mu.Lock()
	closed := l.closed
	l.mu.Unlock()
	if closed {
		return ErrClosed
	}

	var check identityCheck
	if len(expect) > 0 {
		check = func(presented Fingerprint) bool {
			for _, fp := range expect {
				if presented == fp {
					return true
				}
			}
			return false
		}
	}

	relayed := isRelayAddress(address)
	var relay, rendezvous string
	if relayed {
		var err error
		relay, rendezvous, err = relayaddr.Parse(address)
		if err != nil {
			return fmt.Errorf("%w: %w", pairing.ErrDialFailed, err)
		}
		if l.relays == nil {
			return fmt.Errorf("%w: no relay client is available to dial %s", pairing.ErrDialFailed, address)
		}
	}

	var (
		tc     *tls.Conn
		id     peerIdentity
		target = address
		err    error
	)
	if relayed {
		// The endpoint must match the rendezvous id, and expect when given.
		relayCheck := func(presented Fingerprint) bool {
			if !relayaddr.Matches(address, presented) {
				return false
			}
			return check == nil || check(presented)
		}
		tc, id, err = l.dialRelayTLS(ctx, relay, rendezvous, relayclient.PurposeLink, relayCheck)
		target = relay
	} else {
		tc, id, err = l.dialTLS(ctx, address, check)
	}
	if err != nil {
		var mismatch *identityMismatchError
		if errors.As(err, &mismatch) {
			return &pairing.EndpointMismatchError{Presented: mismatch.Presented, Relay: relay}
		}
		if relayed {
			return fmt.Errorf("%w: %w", pairing.ErrDialFailed, err)
		}
		return fmt.Errorf("%w: %v", pairing.ErrDialFailed, err)
	}
	c, err := l.openClientStream(tc, id, target)
	if err != nil {
		return fmt.Errorf("%w: %v", pairing.ErrDialFailed, err)
	}

	if runErr := run(newPairConn(c, l.protocolVersion, l.lingerAfterSend)); runErr != nil {
		c.closeAsync(FailProtocol)
		return runErr
	}

	// run may have dropped this peer while re-pairing; taking the generation
	// after it keeps the Drop from suppressing the new connection.
	fp := id.fp
	gen := l.dropGeneration(fp)
	if role := l.peers.Role(fp); role != pairing.RoleDialer {
		l.logger.Error("link: paired peer is not a dialing-side peer",
			"peer", fp.String(), "role", role.String())
		c.closeAsync(FailProtocol)
		return nil
	}

	c.role = pairing.RoleDialer
	salt, failure, peerVersion, handshakeErr := l.dialerHandshake(c)
	if handshakeErr != nil || failure != FailNone {
		c.closeAfterFailedHandshake(failedHandshakeReason(failure))

		l.mu.Lock()
		if !l.closed && l.dropGen[fp] == gen {
			rec := l.ensureRecord(fp, pairing.RoleDialer, PhaseDialing)
			// An established link already covers this peer; do not replace its
			// state with the result of this extra pairing connection.
			if rec.conn == nil {
				// A pairing dial's failed Hello starts the waits again at
				// link.reconnect_min.
				rec.interrupted = false
				rec.backoffStep = 0
				if failure == FailNotAPeer {
					l.setPhase(rec, PhaseRejected, FailNotAPeer)
				} else {
					rec.lastFailure = failure
					rec.peerVersion = peerVersion
				}
				l.postFailure(fp, failureReportLocked(rec))
			}
		}
		l.mu.Unlock()

		if failure == FailNotAPeer {
			l.auditPeerRejected(fp)
			return nil
		}

		l.startDialLoop(fp, nil, nil, true)
		return nil
	}

	l.peers.ObserveConnected(fp, address)
	delivered, ok := l.install(fp, pairing.RoleDialer, c, salt, gen)
	if !ok {
		c.closeAsync(FailConnectionLost)
		return nil
	}
	// The connection is installed, so it must run even if Drop removed the
	// record before the loop starts; startDialLoop handles that case.
	l.startDialLoop(fp, c, delivered, false)
	return nil
}
