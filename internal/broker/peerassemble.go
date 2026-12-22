package broker

import (
	"context"
	"errors"
	"fmt"

	"github.com/wangzw/peers/internal/config"
	"github.com/wangzw/peers/internal/directory"
	"github.com/wangzw/peers/internal/link"
	"github.com/wangzw/peers/internal/pairing"
)

// countingLinkSettings forwards link's audit events through the Broker's
// ConfigSource, whose Audit counts the file events among them.
type countingLinkSettings struct {
	link.Settings
	audit func(config.Event)
}

func (s countingLinkSettings) Audit(e config.Event) { s.audit(e) }

// peerAssembler builds pairing and link and connects them to the Broker's peer
// surfaces. It only constructs instances; Run binds the listener and starts link
// after the local socket is ready.
type peerAssembler struct {
	openPairing func(t pairing.Transport) (PairingOps, *pairing.Pairing, error)
	newIdentity func(*pairing.Pairing) (directory.Identity, error)
	newLink     func(opts link.Options) (*link.Link, error)
	adapt       func(l *link.Link) (PeerLinks, LinkRunner)
}

var _ Assembler = (*peerAssembler)(nil)

func newPeerAssembler() *peerAssembler {
	return &peerAssembler{
		openPairing: func(t pairing.Transport) (PairingOps, *pairing.Pairing, error) {
			p, err := pairing.Open(t)
			if err != nil {
				return nil, nil, err
			}
			return p, p, nil
		},
		newIdentity: directory.NewIdentity,
		newLink:     link.New,
		adapt: func(l *link.Link) (PeerLinks, LinkRunner) {
			return peerLinkAdapter{l}, l
		},
	}
}

// Name is the assembler's name in startup errors.
func (*peerAssembler) Name() string { return "pairing and link" }

// Assemble opens pairing, builds link over the same pairing instance, binds the
// late transport, and fills Deps and Assembly.
func (a *peerAssembler) Assemble(ctx context.Context, cfg ConfigSource, deps *Deps, asm *Assembly) ([]Component, error) {
	lt := &lateTransport{}
	store, concrete, err := a.openPairing(lt)
	if err != nil {
		// Only the identity and the peer table live in the data directory; a
		// configuration failure here stays fatal.
		switch {
		case errors.Is(err, pairing.ErrIdentity):
			err = wrapDataUnavailable(dataKindIdentity, err)
		case errors.Is(err, pairing.ErrStore):
			err = wrapDataUnavailable(dataKindPeers, err)
		}
		return nil, fmt.Errorf("loading identity and peer table: %w", err)
	}

	newIdentity := a.newIdentity
	if newIdentity == nil {
		newIdentity = directory.NewIdentity
	}
	cardIdentity, err := newIdentity(concrete)
	if err != nil {
		return nil, fmt.Errorf("reading the identity for card export: %w", err)
	}

	relayDialer := &lateRelayDialer{}
	settings := link.Settings(link.ConfigSettings())
	if cfg != nil {
		// Forward link's audit events through the Broker's ConfigSource, so a
		// file event link records is counted with the Broker's own.
		settings = countingLinkSettings{Settings: settings, audit: cfg.Audit}
	}
	lk, err := a.newLink(link.Options{
		Peers:           concrete,
		Settings:        settings,
		Relays:          relayDialer,
		Clock:           link.RealClock(),
		Logger:          deps.Logger,
		ProtocolVersion: asm.LinkProtocolVersion,
	})
	if err != nil {
		return nil, fmt.Errorf("creating link: %w", err)
	}
	links, runner := a.adapt(lk)

	lt.set(links)

	deps.Pairing = store
	deps.PeerLinks = links
	deps.DirectoryIdentity = cardIdentity

	asm.Pairing = concrete
	asm.Link = lk
	asm.Runner = runner
	asm.relayDialer = relayDialer

	return []Component{&peerDataComponent{link: lk}}, nil
}

// dataHandlerLink is the part of link the Broker registers its file-transfer
// connection handlers on.
type dataHandlerLink interface {
	HandleDataOpen(func(context.Context, link.DataConn) error)
	HandleDataAccepted(func(link.DataConn, bool))
}

// peerDataComponent registers the Broker's file-transfer connection handler on
// the link the peer assembler built.
type peerDataComponent struct{ link dataHandlerLink }

// Name is the component's name in startup errors.
func (*peerDataComponent) Name() string { return "file-transfer connections" }

// Start registers the handler once the Broker exists.
func (c *peerDataComponent) Start(_ context.Context, b *Broker) error {
	if b == nil || c.link == nil {
		return nil
	}
	c.link.HandleDataOpen(b.handleDataOpen)
	c.link.HandleDataAccepted(b.deliverAcceptedData)
	return nil
}

// Stop releases nothing: the handler lives as long as the link.
func (*peerDataComponent) Stop() {}
