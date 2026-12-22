package broker

import (
	"context"
	"fmt"
	"time"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/link"
	"github.com/wangzw/peers/internal/pairing"
	"github.com/wangzw/peers/internal/relayclient"
	"github.com/wangzw/peers/pkg/relay/relayaddr"
)

// pairingSigner is the part of *pairing.Pairing the relay client's identity
// needs.
type pairingSigner interface {
	Fingerprint() pairing.Fingerprint
	PublicKey() []byte
	Sign([]byte) []byte
}

// relayIdentity adapts a pairing identity to relayclient.Identity, giving the
// fingerprint as [32]byte.
type relayIdentity struct {
	source pairingSigner
}

func (i relayIdentity) Fingerprint() [32]byte { return [32]byte(i.source.Fingerprint()) }

func (i relayIdentity) PublicKey() []byte { return i.source.PublicKey() }

func (i relayIdentity) Sign(data []byte) []byte { return i.source.Sign(data) }

// relaySettings is the relay client's configuration view: entries are read from
// ConfigSource on every call and timings from link's settings.
type relaySettings struct {
	cfg     ConfigSource
	timings link.Settings
}

func (s relaySettings) Relays() []config.RelayEntry { return s.cfg.Relays() }

func (s relaySettings) ReconnectMin() time.Duration { return s.timings.ReconnectMin() }

func (s relaySettings) ReconnectMax() time.Duration { return s.timings.ReconnectMax() }

func (s relaySettings) ReconnectGrace() time.Duration { return s.timings.ReconnectGrace() }

func (s relaySettings) DialTimeout() time.Duration { return s.timings.DialTimeout() }

// relayRegistrationSink is where pairing receives the registration query.
type relayRegistrationSink interface {
	SetRelayRegistered(func() bool)
}

// relayAssembler constructs the relay client, binds it as link's relay dialer,
// gives pairing its registration query and applies relay entry changes while the
// Broker runs. It runs after the pairing and link assembler and before the
// configuration read/write assembler.
type relayAssembler struct {
	newClient          func(relayclient.Options) (*relayclient.Client, error)
	identity           relayclient.Identity
	setRelayRegistered func(relayRegistrationSink, func() bool)
	registrationSink   relayRegistrationSink // nil: asm.Pairing
	// kickRelay receives KickRelay for each relay entry a change added or
	// changed; nil means asm.Link.KickRelay.
	kickRelay func(string)
}

var (
	_ Assembler            = (*relayAssembler)(nil)
	_ link.RelayDialer     = (*relayclient.Client)(nil)
	_ relayclient.Identity = relayIdentity{}
	_ relayclient.Settings = relaySettings{}
	_ relayLifecycle       = (*relayclient.Client)(nil)
)

func newRelayAssembler() *relayAssembler {
	return &relayAssembler{
		newClient: relayclient.New,
		setRelayRegistered: func(sink relayRegistrationSink, f func() bool) {
			sink.SetRelayRegistered(f)
		},
	}
}

func (*relayAssembler) Name() string { return "relay client" }

// Assemble constructs the relay client and returns the component that starts and
// closes it. It does nothing when the pairing and link assembler left something
// it needs unset.
func (a *relayAssembler) Assemble(_ context.Context, cfg ConfigSource, deps *Deps, asm *Assembly) ([]Component, error) {
	if asm.Pairing == nil || asm.Link == nil || asm.relayDialer == nil {
		return nil, nil
	}

	identity := a.identity
	if identity == nil {
		identity = relayIdentity{source: asm.Pairing}
	}
	cfg.SetLocalFingerprint(identity.Fingerprint())

	sink := a.registrationSink
	if sink == nil {
		sink = asm.Pairing
	}

	entrySource := relayclient.EntryFromConfigFile
	persistDir := ""
	if deps.Embedded {
		entrySource = relayclient.EntryFromStartupOption
		persistDir = cfg.Paths().DataDir
	}

	client, err := a.newClient(relayclient.Options{
		Identity:     identity,
		Settings:     relaySettings{cfg: cfg, timings: asm.Link.Settings()},
		OnAccepted:   asm.Link.AcceptRelayed,
		OnRegistered: asm.Link.KickRelay,
		Logger:       deps.Logger,
		Version:      deps.Version,
		EntrySource:  entrySource,
		PersistDir:   persistDir,
	})
	if err != nil {
		return nil, fmt.Errorf("relay client: %w", err)
	}
	deps.Relays = client

	component := newRelayComponent(client)
	asm.relayDialer.set(client)
	a.setRelayRegistered(sink, component.AnyRegistered)
	kick := a.kickRelay
	if kick == nil {
		kick = asm.Link.KickRelay
	}
	cfg.SubscribeRelays(func(old, entries []config.RelayEntry) {
		client.Reconfigure(entries)
		kickChangedRelays(kick, old, entries)
	})
	// A reload between the constructor call and the subscription above reached
	// no subscriber; apply the entries as they are now.
	client.Reconfigure(cfg.Relays())
	return []Component{component}, nil
}

// kickChangedRelays calls kick with the canonical host:port of each entry in
// next that old did not hold or whose address or relay API key changed.
func kickChangedRelays(kick func(string), old, next []config.RelayEntry) {
	if kick == nil {
		return
	}
	previous := make(map[string]config.RelayEntry, len(old))
	for _, entry := range old {
		previous[entry.Name] = entry
	}
	for _, entry := range next {
		prev, existed := previous[entry.Name]
		if existed && prev.Address == entry.Address && prev.APIKey == entry.APIKey {
			continue
		}
		addr := entry.Address
		if canonical, err := relayaddr.Canonical(addr); err == nil {
			addr = canonical
		}
		kick(addr)
	}
}
