package pairing

import (
	"crypto/ed25519"
	"encoding/hex"
	"errors"
	"sync"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/pkg/relay/relayaddr"
)

// Fingerprint is SHA-256 over a certificate's DER SubjectPublicKeyInfo. It is
// comparable and usable as a map key. A zero Fingerprint means "no identity".
type Fingerprint [32]byte

// String renders the fingerprint as 64 lowercase hexadecimal characters.
func (f Fingerprint) String() string { return hex.EncodeToString(f[:]) }

// IsZero reports whether f is the zero fingerprint.
func (f Fingerprint) IsZero() bool { return f == Fingerprint{} }

// Role is this Broker's role in one peer relationship.
type Role uint8

const (
	// RoleUnknown means the fingerprint is not a peer.
	RoleUnknown Role = iota
	// RoleDialer means this Broker initiated the pairing and redials.
	RoleDialer
	// RoleAcceptor means the peer initiated the pairing and this Broker waits.
	RoleAcceptor
)

// String returns "dialer", "acceptor" or "unknown".
func (r Role) String() string { return roleName(r) }

// AddressSource names where a candidate address came from.
type AddressSource uint8

const (
	// SourcePeer is the list the peer last told: at pairing in PairChallenge
	// or PairConfirm, and later in Hello or PeerInfo.
	SourcePeer AddressSource = iota + 1
	// SourceCard is an address carried by the peer's directory card.
	SourceCard
	// SourcePairing is the address dialed during pairing.
	SourcePairing
	// SourceRecorded is the list the other side told at pairing, in
	// PairChallenge or PairConfirm, or the list of the card the peer was added
	// from.
	SourceRecorded
)

// String returns "peer", "card", "pairing" or "recorded".
func (s AddressSource) String() string {
	switch s {
	case SourcePeer:
		return "peer"
	case SourceCard:
		return "card"
	case SourcePairing:
		return "pairing"
	case SourceRecorded:
		return "recorded"
	default:
		return "unknown"
	}
}

// Candidate is one dialable address and the source it came from.
type Candidate struct {
	Source AddressSource // where the address came from
	Addr   string        // a dialable host:port
}

// CardInfo is a verified broker card, from directory.ParseCard.
type CardInfo struct {
	Fingerprint Fingerprint
	PublicKey   []byte // 32-byte raw Ed25519 public key
	Alias       string
	Addresses   []config.AdvertisedAddr // recognized items only, card order
}

// Peer is the exported view of one peer-table entry. Peers returns copies:
// mutating Candidates or PublicKey does not change the table.
type Peer struct {
	Fingerprint Fingerprint // identifies the peer
	PublicKey   []byte      // raw 32-byte Ed25519 public key
	// Alias is the peer's effective alias without the fingerprint-prefix
	// fallback: the alias it last reported when that is not empty, otherwise the
	// alias recorded when it was added, otherwise empty.
	Alias    string
	Role     Role      // this Broker's role in the pair
	PairedAt time.Time // when this side's handshake succeeded
	// Candidates holds the candidate addresses of every peer in dial order.
	Candidates    []Candidate
	LastConnected string // last address this side opened a link over, for every peer
	// Recorded holds the relationship's recorded candidate addresses, as stored
	// in peers.json, in stored order.
	Recorded []string
	// AddressListRefused reports that the latest advertised address list the
	// peer sent was refused whole. It is kept in memory only.
	AddressListRefused bool
	// Ephemeral reports an entry committed from the other side's ephemeral
	// declaration; such an entry is kept only in memory.
	Ephemeral bool
	// FromCard reports that this side is the dialer and the relationship holds
	// no pairing address, so the peer was added from its card.
	FromCard bool
}

// DisplayAlias returns the alias a peer is shown and matched under: its
// effective alias, or its rendered fingerprint prefix when that is empty.
func (p Peer) DisplayAlias() string {
	if p.Alias != "" {
		return p.Alias
	}
	return fingerprintHex(p.Fingerprint)[:renderedPrefixLen]
}

// Sentinel errors. Callers match them with errors.Is.
//
// ErrNotListening is returned when no listen address is configured, ErrIdentity
// when the identity file is rejected, ErrStore when the peer table or
// configuration cannot be read or written, and ErrProtocol when a handshake frame
// is malformed.
var (
	ErrNotOpen         = errors.New("the pairing is not open")
	ErrNoTransport     = errors.New("the transport is nil")
	ErrInvalidAddress  = errors.New("invalid address")
	ErrPeerUnreachable = errors.New("the peer is unreachable")
	ErrNotListening    = errors.New("not listening")
	ErrIdentity        = errors.New("identity error")
	ErrStore           = errors.New("peer table error")
	ErrPairingRejected = errors.New("pairing rejected")
	ErrProtocol        = errors.New("protocol error")
	ErrInvalidLifetime = errors.New("invalid key lifetime")
	ErrOwnCard         = errors.New("the card is this Broker's own card")

	// ErrDialFailed marks an error caused by the dial itself: TCP connect, the
	// TLS handshake or the dial deadline. Transport implementations wrap such
	// errors with it; Connect maps only this sentinel to ErrPeerUnreachable.
	ErrDialFailed = errors.New("dial failed")
)

// RejectReason is the local reason a pairing was refused.
type RejectReason uint8

// RejectReason values. ReasonTimeout, ReasonNotConnected and ReasonCardMismatch
// are local only and never travel on the wire.
const (
	ReasonKeyInvalid RejectReason = iota + 1
	ReasonVerificationFailed
	ReasonTryLater
	ReasonTimeout
	ReasonNotConnected
	ReasonKeyExpired
	ReasonVersionIncompatible
	// ReasonCardMismatch means the endpoint presented a fingerprint that matches
	// no held card for the address dialed.
	ReasonCardMismatch
)

// PairingError is a refusal with a reason and a human-readable detail. Its
// message starts with "Not connected" and it unwraps to ErrPairingRejected, so
// brokers can map it to the pairing_rejected error code.
type PairingError struct {
	Reason    RejectReason // the refusal kind
	Detail    string       // the explanation shown after "Not connected: "
	Presented Fingerprint  // the endpoint's fingerprint, set with ReasonCardMismatch
	Cards     []CardRef    // held cards that were compared, in CardsByAddress order, set with ReasonCardMismatch
}

// Error implements error.
func (e *PairingError) Error() string { return "Not connected: " + e.Detail }

// Unwrap reports ErrPairingRejected so errors.Is(err, ErrPairingRejected) holds.
func (e *PairingError) Unwrap() error { return ErrPairingRejected }

// EndpointMismatchError is returned by Transport.PairDial when the endpoint does
// not present an expected identity, before this side presents its certificate.
type EndpointMismatchError struct {
	Presented Fingerprint // the identity the endpoint presented
	Relay     string      // the relay's canonical host:port for a relay address; empty otherwise
}

// Error implements error.
func (e *EndpointMismatchError) Error() string {
	if e.Relay != "" {
		return "the endpoint reached through relay " + relayaddr.Display(e.Relay) + " is not the Broker the address names; it presented fingerprint " + e.Presented.String()
	}
	return "the endpoint presented fingerprint " + e.Presented.String() + ", which is not an expected identity"
}

// Pairing holds the identity, the peer table, the one-time key table and the
// injected transport. Open returns one instance; all stateful operations are
// methods on it. A zero Pairing answers read-only queries as if the peer table
// were empty and refuses operations that need the identity or the transport.
type Pairing struct {
	settings  settings
	transport Transport
	clock     clock
	identity  *identity
	peers     *peerTable
	keys      *keyTable

	storeOps fileOps
	randRead func([]byte) (int, error) // crypto/rand.Read, injectable only in tests

	// cardsMu guards cards, which SetCardIndex writes during assembly and the
	// card check reads when it looks up the cards held for an address. cardIndex
	// copies the interface value under the lock so the lookup can call it with
	// no lock held.
	cardsMu sync.RWMutex
	cards   CardIndex

	// relayMu guards relayReg, which SetRelayRegistered writes during assembly
	// and CreateOneTimeKey reads. relayRegistered copies the query under the
	// lock and calls it without it.
	relayMu  sync.RWMutex
	relayReg func() bool
}

// Verify checks an Ed25519 signature made by the key behind pub. pub is either a
// raw 32-byte public key or a DER SubjectPublicKeyInfo. A wrong key or signature
// length is a false result, never a panic.
func Verify(pub, data, sig []byte) bool {
	if len(sig) != ed25519.SignatureSize {
		return false
	}
	switch len(pub) {
	case ed25519.PublicKeySize:
		return ed25519.Verify(pub, data, sig)
	case len(ed25519SubjectPublicKeyInfoPrefix) + ed25519.PublicKeySize:
		key, err := parseEd25519PublicKeyInfo(pub)
		if err != nil {
			return false
		}
		return ed25519.Verify(key, data, sig)
	default:
		return false
	}
}

// FingerprintOf derives a fingerprint from a raw 32-byte Ed25519 public key or a
// DER SubjectPublicKeyInfo. Any other length yields the zero Fingerprint.
func FingerprintOf(pub []byte) Fingerprint { return fingerprintOfPublicKey(pub) }

// Alias returns a committed peer's effective alias: the alias it last reported,
// normalized as stored, when that is not empty, otherwise the alias recorded
// when it was added, otherwise its rendered fingerprint prefix; ok is false
// when fp is not a committed peer.
func (p *Pairing) Alias(fp Fingerprint) (string, bool) {
	if p == nil || p.peers == nil {
		return "", false
	}
	return p.peers.alias(fp)
}

// PeersWithAlias returns the fingerprints of the committed peers whose
// effective alias equals alias, sorted by fingerprint.
func (p *Pairing) PeersWithAlias(alias string) []Fingerprint {
	if p == nil || p.peers == nil {
		return []Fingerprint{}
	}
	return p.peers.peersWithAlias(alias)
}

// PeersWithPrefix returns the fingerprints of the committed peers whose
// fingerprint starts with prefix, compared without regard to case, sorted by
// fingerprint.
func (p *Pairing) PeersWithPrefix(prefix string) []Fingerprint {
	if p == nil || p.peers == nil {
		return []Fingerprint{}
	}
	return p.peers.peersWithPrefix(prefix)
}
