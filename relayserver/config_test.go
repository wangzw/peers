package relayserver

import (
	"crypto/tls"
	"strings"
	"testing"
	"time"
)

func TestDefaultConfigValues(t *testing.T) {
	cfg := DefaultConfig()
	if cfg.Address != "" {
		t.Errorf("Address = %q, want empty", cfg.Address)
	}
	if cfg.Mode != ModeSelfSigned {
		t.Errorf("Mode = %q, want self_signed", cfg.Mode)
	}
	if cfg.TLS != nil {
		t.Error("TLS = non-nil, want nil")
	}
	if len(cfg.TrustedGateways) != 0 {
		t.Errorf("TrustedGateways = %v, want empty", cfg.TrustedGateways)
	}
	if cfg.ClientAddressHeader != "X-Forwarded-For" {
		t.Errorf("ClientAddressHeader = %q", cfg.ClientAddressHeader)
	}
	ints := map[string][2]int{
		"MaxConnections":              {cfg.MaxConnections, 2048},
		"MaxUnauthenticated":          {cfg.MaxUnauthenticated, 512},
		"MaxUnauthenticatedPerSource": {cfg.MaxUnauthenticatedPerSource, 16},
		"MaxRelayedConnections":       {cfg.MaxRelayedConnections, 512},
	}
	for name, pair := range ints {
		if pair[0] != pair[1] {
			t.Errorf("%s = %d, want %d", name, pair[0], pair[1])
		}
	}
	if cfg.Bandwidth != 67108864 {
		t.Errorf("Bandwidth = %d", cfg.Bandwidth)
	}
	durations := map[string][2]time.Duration{
		"HandshakeTimeout":    {cfg.HandshakeTimeout, 10 * time.Second},
		"HeartbeatInterval":   {cfg.HeartbeatInterval, 15 * time.Second},
		"RegistrationTimeout": {cfg.RegistrationTimeout, 45 * time.Second},
		"StreamWriteTimeout":  {cfg.StreamWriteTimeout, 30 * time.Second},
		"AcceptTimeout":       {cfg.AcceptTimeout, 10 * time.Second},
		"TokenLifetime":       {cfg.TokenLifetime, 15 * time.Second},
		"PairTimeout":         {cfg.PairTimeout, 10 * time.Second},
		"IdleTimeout":         {cfg.IdleTimeout, 2 * time.Minute},
		"UsageLogInterval":    {cfg.UsageLogInterval, 15 * time.Minute},
	}
	for name, pair := range durations {
		if pair[0] != pair[1] {
			t.Errorf("%s = %v, want %v", name, pair[0], pair[1])
		}
	}
}

func TestDefaultConfigValidates(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Address = "relay.example:443"
	cfg.Mode = ModeOff
	cfg.TLS = nil
	if err := cfg.validate(); err != nil {
		t.Fatalf("the defaults in off mode were refused: %v", err)
	}
}

func TestValidationRules(t *testing.T) {
	selfSignedTLS := &tls.Config{GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
		return nil, nil
	}}
	cases := []struct {
		name   string
		field  string
		mutate func(*Config)
		deps   func(*Deps)
	}{
		{name: "address missing port", field: "Config.Address", mutate: func(c *Config) { c.Address = "relay.example" }},
		{name: "address not canonical", field: "Config.Address", mutate: func(c *Config) { c.Address = "RELAY.example:443" }},
		{name: "unknown mode", field: "Config.Mode", mutate: func(c *Config) { c.Mode = "plain" }},
		{name: "self-signed without TLS", field: "Config.TLS", mutate: func(c *Config) { c.Mode = ModeSelfSigned; c.TLS = nil }},
		{name: "self-signed TLS without certificate", field: "Config.TLS", mutate: func(c *Config) {
			c.Mode = ModeSelfSigned
			c.TLS = &tls.Config{}
		}},
		{name: "self-signed TLS with GetConfigForClient", field: "Config.TLS", mutate: func(c *Config) {
			c.Mode = ModeSelfSigned
			c.TLS = &tls.Config{GetCertificate: selfSignedTLS.GetCertificate, GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) { return nil, nil }}
		}},
		{name: "off with TLS", field: "Config.TLS", mutate: func(c *Config) { c.Mode = ModeOff; c.TLS = selfSignedTLS }},
		{name: "bad header name", field: "Config.ClientAddressHeader", mutate: func(c *Config) { c.ClientAddressHeader = "bad header" }},
		{name: "zero max connections", field: "Config.MaxConnections", mutate: func(c *Config) { c.MaxConnections = 0 }},
		{name: "zero max unauthenticated", field: "Config.MaxUnauthenticated", mutate: func(c *Config) { c.MaxUnauthenticated = 0 }},
		{name: "zero per source", field: "Config.MaxUnauthenticatedPerSource", mutate: func(c *Config) { c.MaxUnauthenticatedPerSource = 0 }},
		{name: "zero max relayed", field: "Config.MaxRelayedConnections", mutate: func(c *Config) { c.MaxRelayedConnections = 0 }},
		{name: "unauthenticated above connections", field: "Config.MaxUnauthenticated", mutate: func(c *Config) {
			c.MaxConnections = 8
			c.MaxUnauthenticated = 9
		}},
		{name: "zero bandwidth", field: "Config.Bandwidth", mutate: func(c *Config) { c.Bandwidth = 0 }},
		{name: "zero handshake", field: "Config.HandshakeTimeout", mutate: func(c *Config) { c.HandshakeTimeout = 0 }},
		{name: "zero stream write", field: "Config.StreamWriteTimeout", mutate: func(c *Config) { c.StreamWriteTimeout = 0 }},
		{name: "zero accept", field: "Config.AcceptTimeout", mutate: func(c *Config) { c.AcceptTimeout = 0 }},
		{name: "zero token lifetime", field: "Config.TokenLifetime", mutate: func(c *Config) { c.TokenLifetime = 0 }},
		{name: "zero pair timeout", field: "Config.PairTimeout", mutate: func(c *Config) { c.PairTimeout = 0 }},
		{name: "zero idle", field: "Config.IdleTimeout", mutate: func(c *Config) { c.IdleTimeout = 0 }},
		{name: "zero usage interval", field: "Config.UsageLogInterval", mutate: func(c *Config) { c.UsageLogInterval = 0 }},
		{name: "heartbeat too short", field: "Config.HeartbeatInterval", mutate: func(c *Config) { c.HeartbeatInterval = 4 * time.Second }},
		{name: "heartbeat too long", field: "Config.HeartbeatInterval", mutate: func(c *Config) { c.HeartbeatInterval = 61 * time.Second }},
		{name: "registration timeout below twice heartbeat", field: "Config.RegistrationTimeout", mutate: func(c *Config) {
			c.HeartbeatInterval = 20 * time.Second
			c.RegistrationTimeout = 39 * time.Second
		}},
		{name: "token lifetime below pair timeout", field: "Config.TokenLifetime", mutate: func(c *Config) {
			c.PairTimeout = 8 * time.Second
			c.TokenLifetime = 7 * time.Second
		}},
		{name: "usage interval below a minute", field: "Config.UsageLogInterval", mutate: func(c *Config) { c.UsageLogInterval = 59 * time.Second }},
		{name: "missing users", field: "Deps.Users", deps: func(d *Deps) { d.Users = nil }},
		{name: "missing limits", field: "Deps.Limits", deps: func(d *Deps) { d.Limits = nil }},
		{name: "zero dialer tag key", field: "Deps.DialerTagKey", deps: func(d *Deps) { d.DialerTagKey = [32]byte{} }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := validConfig()
			deps := validDeps()
			if tc.mutate != nil {
				tc.mutate(&cfg)
			}
			if tc.deps != nil {
				tc.deps(&deps)
			}
			_, err := New(cfg, deps)
			if err == nil {
				t.Fatalf("New accepted an invalid configuration")
			}
			if !strings.Contains(err.Error(), tc.field+":") {
				t.Fatalf("error %q does not name %s", err, tc.field)
			}
		})
	}
}

func TestReconfigureValidation(t *testing.T) {
	srv, err := New(validConfig(), validDeps())
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	changed := validConfig()
	changed.Address = "other.example:443"
	if err := srv.Reconfigure(changed); err == nil || !strings.Contains(err.Error(), "Config.Address:") {
		t.Fatalf("Reconfigure of a changed address: %v", err)
	}
	changed = validConfig()
	changed.Mode = ModeSelfSigned
	if err := srv.Reconfigure(changed); err == nil || !strings.Contains(err.Error(), "Config.Mode:") {
		t.Fatalf("Reconfigure of a changed mode: %v", err)
	}
	changed = validConfig()
	changed.HeartbeatInterval = 20 * time.Second
	changed.RegistrationTimeout = 40 * time.Second
	if err := srv.Reconfigure(changed); err != nil {
		t.Fatalf("Reconfigure of a valid change: %v", err)
	}
}

func TestMemoryFigures(t *testing.T) {
	figures := map[Mode][2]int64{
		ModeOff:        {PerRelayedConnection(ModeOff), PerOtherConnection(ModeOff)},
		ModeSelfSigned: {PerRelayedConnection(ModeSelfSigned), PerOtherConnection(ModeSelfSigned)},
	}
	if figures[ModeOff] != [2]int64{163840, 32768} {
		t.Errorf("off figures = %v", figures[ModeOff])
	}
	if figures[ModeSelfSigned] != [2]int64{245760, 65536} {
		t.Errorf("self_signed figures = %v", figures[ModeSelfSigned])
	}
	if PerRelayedConnection("other") != 0 || PerOtherConnection("other") != 0 {
		t.Error("an unknown mode returned a figure")
	}
}
