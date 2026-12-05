package relayserver

import (
	"crypto/tls"
	"net/netip"
	"time"
)

// Mode is how the engine terminates the TLS of a served listener.
type Mode string

const (
	// ModeOff serves plain HTTP/1.1.
	ModeOff Mode = "off"
	// ModeSelfSigned terminates TLS with the certificate Config.TLS supplies.
	ModeSelfSigned Mode = "self_signed"
)

// Config is the engine's configuration.
type Config struct {
	// Address is the relay's canonical host:port.
	Address string
	// Mode is how TLS is terminated on a served listener.
	Mode Mode
	// TLS is the certificate the self-signed mode presents.
	TLS *tls.Config
	// TrustedGateways are the peers whose forwarding headers are trusted.
	TrustedGateways []netip.Prefix
	// ClientAddressHeader names the forwarding header a trusted gateway sets.
	ClientAddressHeader string
	// MaxConnections bounds the open TCP connections of a served listener.
	MaxConnections int
	// MaxUnauthenticated bounds the connections held before authentication.
	MaxUnauthenticated int
	// MaxUnauthenticatedPerSource bounds the unauthenticated connections of one
	// source.
	MaxUnauthenticatedPerSource int
	// MaxRelayedConnections bounds the relayed connections of the whole relay.
	MaxRelayedConnections int
	// Bandwidth is the relay-wide forwarding rate in bytes per second.
	Bandwidth int64
	// HandshakeTimeout bounds an unauthenticated connection's opening.
	HandshakeTimeout time.Duration
	// HeartbeatInterval is the interval of a registration stream's heartbeats.
	HeartbeatInterval time.Duration
	// RegistrationTimeout ends a registration after this long without a
	// keepalive.
	RegistrationTimeout time.Duration
	// StreamWriteTimeout bounds one write to a registration stream.
	StreamWriteTimeout time.Duration
	// AcceptTimeout bounds the time a target has to accept or decline a dial.
	AcceptTimeout time.Duration
	// TokenLifetime is how long a data-connection token lives.
	TokenLifetime time.Duration
	// PairTimeout bounds how long one data connection waits for its peer.
	PairTimeout time.Duration
	// IdleTimeout ends a relayed connection with no payload byte.
	IdleTimeout time.Duration
	// UsageLogInterval is the interval of the usage events.
	UsageLogInterval time.Duration
}

// DefaultConfig returns the engine's default configuration.
func DefaultConfig() Config {
	return Config{
		Mode:                        ModeSelfSigned,
		ClientAddressHeader:         "X-Forwarded-For",
		MaxConnections:              2048,
		MaxUnauthenticated:          512,
		MaxUnauthenticatedPerSource: 16,
		MaxRelayedConnections:       512,
		Bandwidth:                   67108864,
		HandshakeTimeout:            10 * time.Second,
		HeartbeatInterval:           15 * time.Second,
		RegistrationTimeout:         45 * time.Second,
		StreamWriteTimeout:          30 * time.Second,
		AcceptTimeout:               10 * time.Second,
		TokenLifetime:               15 * time.Second,
		PairTimeout:                 10 * time.Second,
		IdleTimeout:                 2 * time.Minute,
		UsageLogInterval:            15 * time.Minute,
	}
}
