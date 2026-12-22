package broker

import (
	"context"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/link"
	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/pkg/peers/localpb"
)

// PairingOps is the part of *pairing.Pairing the peer RPCs use.
type PairingOps interface {
	// Peers lists the committed peers.
	Peers() []pairing.Peer
	// Fingerprint returns this Broker's identity fingerprint, or the zero
	// fingerprint when the instance has no identity.
	Fingerprint() pairing.Fingerprint
	// Alias returns the alias fp reports for itself, normalized, or its rendered
	// fingerprint prefix when that alias is empty; ok is false when fp is not a
	// committed peer.
	Alias(fp pairing.Fingerprint) (string, bool)
	// IsPeer reports whether fp is a committed peer.
	IsPeer(fp pairing.Fingerprint) bool
	// Role returns this side's role in the pair with fp.
	Role(fp pairing.Fingerprint) pairing.Role
	// Peer returns the committed entry for fp; ok is false when fp is not a
	// committed peer.
	Peer(fp pairing.Fingerprint) (pairing.Peer, bool)
	// RemoveEphemeral removes fp while it is still the ephemeral entry
	// committed at pairedAt and reports whether it did.
	RemoveEphemeral(fp pairing.Fingerprint, pairedAt time.Time) bool
	// PeerAtPairingAddress returns the persisted peer this side paired with by
	// a pairing key at the canonical form of address; a peer added from a card
	// never matches, and ok is false when there is none or the records stay in
	// memory.
	PeerAtPairingAddress(address string) (pairing.Peer, bool)
	// Connect dials address and completes the pairing handshake with the
	// one-time key, returning the committed peer and the host name shown in the
	// address.
	Connect(ctx context.Context, address, key string) (pairing.Peer, string, error)
	// CreateOneTimeKey creates a one-time pairing key valid for lifetime and
	// returns it with its expiry and the local addresses to show. A lifetime of
	// zero selects the default.
	CreateOneTimeKey(lifetime time.Duration) (key string, expires time.Time, shown []string, err error)
	// AddFromCard commits c as a peer on which this side has role, replacing an
	// entry with the same fingerprint, and reports whether it replaced one.
	AddFromCard(c pairing.CardInfo, role pairing.Role) (replaced bool, err error)
	// Unpair removes fp from the peer table and closes its link unless a new
	// pairing replaced it.
	Unpair(fp pairing.Fingerprint) error
}

// LinkPhase mirrors link.Phase without importing link.
type LinkPhase uint8

// Link phases reported for a peer.
const (
	// LinkNone reports no link record.
	LinkNone LinkPhase = iota
	// LinkDialing reports that a dial is in progress.
	LinkDialing
	// LinkWaiting reports that the acceptor is waiting for the dialer.
	LinkWaiting
	// LinkHandshaking reports that the handshake is in progress.
	LinkHandshaking
	// LinkEstablished reports that the link is established.
	LinkEstablished
	// LinkBackoff reports that the dialer is waiting before redialing.
	LinkBackoff
	// LinkRejected reports that the link was rejected and redialing has stopped.
	LinkRejected
	// LinkStopped reports that this side is the dialer and stopped redialing
	// after its redial window ended without a link.
	LinkStopped
)

// LinkFailure mirrors the link failures the status detail explains.
type LinkFailure uint8

// Link failures the broker reports.
const (
	// FailureNone reports no failure, or a failure this Broker does not
	// distinguish.
	FailureNone LinkFailure = iota
	// FailureNotAPeer means the peer answered Reject "not a peer".
	FailureNotAPeer
	// FailureRoleMismatch means the peer answered Reject "role mismatch".
	FailureRoleMismatch
	// FailureVersionIncompatible means the link protocol versions are incompatible.
	FailureVersionIncompatible
	// FailureInboundLimit means the peer overran this Broker's inbound limit.
	FailureInboundLimit
	// FailureUnreachable means none of the peer's addresses could be reached.
	FailureUnreachable
	// FailureConnectionLost means an established connection was lost.
	FailureConnectionLost
	// FailureQueueFull means the peer stopped reading and this Broker's send
	// queue filled.
	FailureQueueFull
	// FailureProtocol means the peer broke the link protocol.
	FailureProtocol
	// FailureBothAcceptors means the peer refused this side's connection
	// because both Brokers consider themselves the acceptor.
	FailureBothAcceptors
)

// RelayFailureKind mirrors link.RelayFailReason without importing link.
type RelayFailureKind uint8

// Relay failures the broker reports for a peer's latest attempt through a relay.
const (
	// RelayFailureNone reports no failed attempt through a relay.
	RelayFailureNone RelayFailureKind = iota
	// RelayFailureWrongEndpoint means the endpoint reached through the relay is
	// not the peer.
	RelayFailureWrongEndpoint
	// RelayFailureUserLimit means the relay refused because this side's relay
	// user exceeded a limit.
	RelayFailureUserLimit
	// RelayFailureCannotJoin means the relay cannot join the connection at this
	// time.
	RelayFailureCannotJoin
	// RelayFailureTargetNotRegistered means the relay states that the peer is
	// not registered there.
	RelayFailureTargetNotRegistered
	// RelayFailureRelayFull means the relay is full.
	RelayFailureRelayFull
	// RelayFailureQuotaExhausted means this side's relay user's traffic quota is
	// used up.
	RelayFailureQuotaExhausted
)

// RelayFailure is a peer's latest attempt through a relay as the broker reports
// it.
type RelayFailure struct {
	// Reason is the attempt's outcome.
	Reason RelayFailureKind
	// Relay is the relay's canonical host:port; empty with RelayFailureNone.
	Relay string
	// Limit is the Broker's name for the limit; RelayFailureUserLimit only.
	Limit string
	// LimitValue is the limit's value; zero when the relay has not reported it.
	LimitValue int64
	// Until is when a used-up quota resets; zero when unknown.
	Until time.Time
	// DialWaitUntil is link.RelayFailure.DialWaitUntil.
	DialWaitUntil time.Time
}

// PeerLinkStatus is the link state of one peer as the broker reports it.
type PeerLinkStatus struct {
	// Phase is the link's current phase.
	Phase LinkPhase
	// Failure is the last failure; a failure of an undistinguished kind reports
	// FailureNone.
	Failure LinkFailure
	// Detail is set only for FailureVersionIncompatible with a known peer version.
	Detail string
	// Via is the relay's canonical host:port when the link is established
	// through a relay; empty for a direct link and while no link is established.
	Via string
	// RelayFailure is the outcome of the peer's latest attempt through a relay.
	RelayFailure RelayFailure
	// OpenedHere is true in PhaseEstablished when this side opened the link's
	// current connection.
	OpenedHere bool
	// StoppedSince is when the record entered the stopped state; set only in
	// LinkStopped.
	StoppedSince time.Time
}

// PeerFailureReport is one report about a peer's failed link attempt, in the
// broker's own vocabulary. It mirrors link.FailureReport without importing link.
type PeerFailureReport struct {
	// Failure is the latest failure; a failure of an undistinguished kind
	// reports FailureNone.
	Failure LinkFailure
	// RelayFailure is the outcome of the latest attempt through a relay.
	RelayFailure RelayFailure
	// NotRegisteredOnly is true when every attempt of the round failed and every
	// relay tried said the peer is not registered there and has not restarted
	// since the link went down.
	NotRegisteredOnly bool
}

// PeerLinks is the part of link the peer RPCs and pairing need.
type PeerLinks interface {
	// PairDial dials address with the endpoint identities in expect and runs the
	// pairing handshake in run; when run succeeds link keeps the connection.
	PairDial(ctx context.Context, address string, expect []pairing.Fingerprint, run func(pairing.PairConn) error) error
	// Drop closes the link to fp without removing it from the peer table.
	Drop(fp pairing.Fingerprint)
	// Track rebuilds the link record for fp from the role the peer table gives,
	// dialing at once for a dialer and only recording an acceptor.
	Track(fp pairing.Fingerprint)
	// Kick ends fp's backoff early so this Broker redials at once when it is
	// the dialer; it does nothing for an accept-side record.
	Kick(fp pairing.Fingerprint)
	// Status returns fp's link state in the broker's own vocabulary.
	Status(fp pairing.Fingerprint) PeerLinkStatus
}

// fileDataLinks is the part of link the Broker uses to open file-transfer
// connections. peerLinkAdapter implements it; a PeerLinks that does not leaves
// a peer transfer unreachable.
type fileDataLinks interface {
	// OpenData opens a file-transfer connection to peer for offerID over the
	// link's current path.
	OpenData(ctx context.Context, peer pairing.Fingerprint, offerID string) (link.DataConn, error)
}

// peerRedialer is the part of link the Redial call uses. peerLinkAdapter
// implements it; a PeerLinks that does not makes Redial answer unimplemented.
type peerRedialer interface {
	// Redial makes link dial fp at once, whichever this side's role.
	Redial(fp pairing.Fingerprint) RedialStart
}

// RedialStart is link.Redial's result in the broker's vocabulary.
type RedialStart uint8

const (
	RedialStarted      RedialStart = iota // link.Redial returned nil
	RedialEstablished                     // link.ErrEstablished
	RedialNoCandidates                    // link.ErrNoCandidates
	RedialNoRecord                        // link.ErrNoRecord, and any other error
)

// BrokerCatalog supplies directory knowledge to ListBrokers. nil means no directory.
type BrokerCatalog interface {
	// CardAddresses returns the advertised address list the directory holds for
	// fp, kinds and order as listed, or nil when the directory does not list it.
	CardAddresses(fp pairing.Fingerprint) []config.AdvertisedAddr
	// UsableAddress reports whether this Broker can reach addr: a legally spelled
	// direct item, or a relay item whose relay this Broker holds an API key for.
	UsableAddress(addr config.AdvertisedAddr) bool
	// NonPeers returns the brokers with a card that are not peers.
	NonPeers() []*localpb.BrokerInfo
}
