package relayserver

import (
	"crypto/tls"
	"fmt"
	"net/netip"
	"time"

	"github.com/wangzw/peers/pkg/relay/relayaddr"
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

// fieldError returns an error naming an exported field and the reason it is
// rejected.
func fieldError(field, reason string) error {
	return fmt.Errorf("relayserver: %s: %s", field, reason)
}

// validate checks a configuration before a server is created from it.
func (c Config) validate() error {
	canonical, err := relayaddr.Canonical(c.Address)
	if err != nil {
		return fieldError("Config.Address", "must be a relay host:port")
	}
	if canonical != c.Address {
		return fieldError("Config.Address", "must already be in canonical form")
	}
	switch c.Mode {
	case ModeOff:
		if c.TLS != nil {
			return fieldError("Config.TLS", "must be nil in off mode")
		}
	case ModeSelfSigned:
		if c.TLS == nil {
			return fieldError("Config.TLS", "is required in self-signed mode")
		}
		if len(c.TLS.Certificates) == 0 && c.TLS.GetCertificate == nil {
			return fieldError("Config.TLS", "must supply a certificate")
		}
		if c.TLS.GetConfigForClient != nil {
			return fieldError("Config.TLS", "must not set GetConfigForClient")
		}
	default:
		return fieldError("Config.Mode", "must be off or self_signed")
	}
	return c.validateLimitsAndTimes()
}

// validateChanges checks the fields a running server may change.
func (c Config) validateChanges() error {
	return c.validateLimitsAndTimes()
}

// validateLimitsAndTimes checks the fields a New and a Reconfigure share.
func (c Config) validateLimitsAndTimes() error {
	if !validHeaderName(c.ClientAddressHeader) {
		return fieldError("Config.ClientAddressHeader", "must be an HTTP header name")
	}
	positive := []struct {
		name  string
		value int
	}{
		{"Config.MaxConnections", c.MaxConnections},
		{"Config.MaxUnauthenticated", c.MaxUnauthenticated},
		{"Config.MaxUnauthenticatedPerSource", c.MaxUnauthenticatedPerSource},
		{"Config.MaxRelayedConnections", c.MaxRelayedConnections},
	}
	for _, f := range positive {
		if f.value < 1 {
			return fieldError(f.name, "must be at least 1")
		}
	}
	if c.Bandwidth < 1 {
		return fieldError("Config.Bandwidth", "must be at least 1")
	}
	if c.MaxUnauthenticated > c.MaxConnections {
		return fieldError("Config.MaxUnauthenticated", "must not exceed Config.MaxConnections")
	}
	durations := []struct {
		name  string
		value time.Duration
	}{
		{"Config.HandshakeTimeout", c.HandshakeTimeout},
		{"Config.HeartbeatInterval", c.HeartbeatInterval},
		{"Config.RegistrationTimeout", c.RegistrationTimeout},
		{"Config.StreamWriteTimeout", c.StreamWriteTimeout},
		{"Config.AcceptTimeout", c.AcceptTimeout},
		{"Config.TokenLifetime", c.TokenLifetime},
		{"Config.PairTimeout", c.PairTimeout},
		{"Config.IdleTimeout", c.IdleTimeout},
		{"Config.UsageLogInterval", c.UsageLogInterval},
	}
	for _, f := range durations {
		if f.value <= 0 {
			return fieldError(f.name, "must be above zero")
		}
	}
	if c.HeartbeatInterval < 5*time.Second || c.HeartbeatInterval > 60*time.Second {
		return fieldError("Config.HeartbeatInterval", "must be from 5s to 60s")
	}
	if c.RegistrationTimeout < 2*c.HeartbeatInterval {
		return fieldError("Config.RegistrationTimeout", "must be at least twice Config.HeartbeatInterval")
	}
	if c.TokenLifetime < c.PairTimeout {
		return fieldError("Config.TokenLifetime", "must be at least Config.PairTimeout")
	}
	if c.UsageLogInterval < time.Minute {
		return fieldError("Config.UsageLogInterval", "must be at least 1m")
	}
	return nil
}

// validHeaderName reports whether s is an HTTP token.
func validHeaderName(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9':
			continue
		case c == '!', c == '#', c == '$', c == '%', c == '&', c == '\'', c == '*', c == '+',
			c == '-', c == '.', c == '^', c == '_', c == '`', c == '|', c == '~':
			continue
		}
		return false
	}
	return true
}
