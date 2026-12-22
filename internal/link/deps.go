package link

import (
	"context"
	"crypto/tls"
	"log/slog"
	"net"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/internal/relayclient"
)

// Peers is the part of the peer table link depends on; *pairing.Pairing
// implements it.
type Peers interface {
	// Fingerprint returns this side's certificate fingerprint.
	Fingerprint() pairing.Fingerprint
	// TLSConfig returns the TLS configuration for dialing and serving, carrying
	// this side's certificate.
	TLSConfig() *tls.Config
	// Peers returns a copy of every peer entry.
	Peers() []pairing.Peer
	// Role returns this side's role for fp, or RoleUnknown when fp is not a peer.
	Role(fp pairing.Fingerprint) pairing.Role
	// Alias returns the alias fp reports for itself, or its rendered
	// fingerprint prefix when that alias is empty; ok is false when fp is not a
	// peer.
	Alias(fp pairing.Fingerprint) (string, bool)
	// Candidates returns the candidate addresses of fp in dial order, direct then
	// relay, for every peer whichever this side's role; relationship holds those of
	// addresses that come from the recorded or pairing source, in the same spelling
	// as in addresses; last is the address over which this side last opened a link
	// with fp, empty when none is recorded.
	Candidates(fp pairing.Fingerprint) (addresses []string, relationship []string, last string)
	// ObserveAlias records the alias fp reported for itself.
	ObserveAlias(fp pairing.Fingerprint, alias string)
	// ObservePeerAddresses replaces the observed peer list of fp, the list the peer
	// last told, with the list it told in Hello or PeerInfo, whichever this side's
	// role, or refuses it as a whole when it exceeds a cap.
	ObservePeerAddresses(fp pairing.Fingerprint, addresses []config.AdvertisedAddr)
	// ObserveConnected records address as fp's last connected address. The link
	// calls it on the dialing path, outside the lock, before installing the
	// connection; it may write to disk when the address changes, and it must
	// not call back into the link.
	ObserveConnected(fp pairing.Fingerprint, address string)
	// Accept runs the responder side of a pairing handshake over conn and
	// closes conn on failure.
	Accept(conn pairing.PairConn) error
}

// Settings is the part of the configuration link depends on; ConfigSettings
// implements it.
type Settings interface {
	// Alias returns the effective Broker alias.
	Alias() string
	// Advertised returns a copy of this side's advertised address list.
	Advertised() []config.AdvertisedAddr
	// DialTimeout returns link.dial_timeout.
	DialTimeout() time.Duration
	// ReconnectMin returns link.reconnect_min.
	ReconnectMin() time.Duration
	// ReconnectMax returns link.reconnect_max.
	ReconnectMax() time.Duration
	// ReconnectGrace returns link.reconnect_grace, how long after a link goes
	// down the dialer redials every link.reconnect_min.
	ReconnectGrace() time.Duration
	// RedialFor returns link.redial_for, how long a dialer redials a peer without a
	// link before it stops.
	RedialFor() time.Duration
	// KeepaliveInterval returns link.keepalive_interval.
	KeepaliveInterval() time.Duration
	// KeepaliveTimeout returns link.keepalive_timeout.
	KeepaliveTimeout() time.Duration
	// DirectProbeInterval returns link.direct_probe_interval; 0 turns the direct
	// probe off.
	DirectProbeInterval() time.Duration
	// Audit writes one configuration audit event.
	Audit(e config.Event)
}

// Clock is the time source link uses; RealClock implements it.
type Clock interface {
	// Now returns the current time.
	Now() time.Time
	// AfterFunc calls f after d and returns a function that stops the timer and
	// reports whether it prevented the call.
	AfterFunc(d time.Duration, f func()) (stop func() bool)
}

// Options configures New.
type Options struct {
	// Peers is the peer table; required.
	Peers Peers
	// Settings is the configuration view; required.
	Settings Settings
	// Relays reaches endpoints through a relay client; nil skips relay
	// candidates and accepts no relayed connection.
	Relays RelayDialer
	// Clock is the time source; real time when nil.
	Clock Clock
	// Logger receives diagnostic logs; slog.Default when nil.
	Logger *slog.Logger
	// ProtocolVersion is the link protocol version advertised in Hello and
	// compared on receipt; zero means linkpb.ProtocolVersion.
	ProtocolVersion uint32
}

// RelayDialer is the link's narrow interface to the relay client; *relayclient.Client
// satisfies it. Dial returns the data connection through the relay after the relay
// spliced it with the target's; its RemoteAddr has network "relay" and string
// "relay://<host:port>". A relayed connection AcceptRelayed receives has the remote
// address "relay://<host:port>#<dialer tag>". purpose is relayclient.PurposeLink for a
// link or pairing dial and relayclient.PurposeFile for a file-transfer connection.
// Usable reports whether a dial through relay may be attempted now. RegisteredSince
// reports when this Broker's current registration at relay began; zero when it holds
// no live registration there. AdmitFile counts c, a connection of type file that
// AcceptRelayed received, toward the relay's cap on file-transfer connections.
type RelayDialer interface {
	Dial(ctx context.Context, relay, rendezvousID string, purpose relayclient.Purpose) (net.Conn, error)
	Usable(relay string) bool
	RegisteredSince(relay string) time.Time
	AdmitFile(c net.Conn) error
}
