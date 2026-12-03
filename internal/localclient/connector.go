package localclient

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"

	"github.com/wangzw/peers/internal/broker/localpb"
)

// Phase classifies why a Connect returned no connection.
type Phase int

const (
	// PhaseNoBroker means no Broker answered for this account.
	PhaseNoBroker Phase = iota + 1
	// PhaseUnavailable means the selected Broker could not be reached or did
	// not answer.
	PhaseUnavailable
	// PhaseRejected means the Broker answered but closed the connection during
	// the handshake.
	PhaseRejected
	// PhaseVersionMismatch means the Broker speaks another local protocol
	// version.
	PhaseVersionMismatch
)

// Unavailable reports why a Connector returned no connection. Detail and
// Remedy are complete sentences shown to the user as they are.
type Unavailable struct {
	Phase  Phase  // PhaseNoBroker, PhaseUnavailable, PhaseRejected or PhaseVersionMismatch
	Detail string // what is wrong, for the user
	Remedy string // what to do, for the user; may be empty
}

// Error returns Detail, followed by ". To fix it, " and Remedy when Remedy is
// not empty.
func (u *Unavailable) Error() string {
	if u.Remedy == "" {
		return u.Detail
	}
	return u.Detail + ". To fix it, " + u.Remedy
}

// Conn is a connection whose Hello succeeded and was compatible. The caller
// closes CC when done.
type Conn struct {
	CC     *grpc.ClientConn
	Client localpb.LocalClient
	Target Target
	Hello  HelloResult
}

// ConnectorOptions configures a Connector.
type ConnectorOptions struct {
	// Target, when non-nil, is the selection already made; the Connector dials
	// only this target and never selects one.
	Target *Target
	// ProtocolVersion is sent in Hello and named in a version mismatch; 0 means
	// localpb.ProtocolVersion.
	ProtocolVersion uint32
	// Caller names a non-MCP calling program; the texts of the returned
	// Unavailable name it. An empty Caller keeps every text unchanged.
	Caller string
}

// Connector selects a Broker once and dials only that target afterwards. It
// holds no backoff: the caller waits between Connect calls.
type Connector struct {
	// gate serializes Broker selection, dial and Hello. A caller waiting for it
	// leaves when its context ends.
	gate chan struct{}

	mu sync.Mutex

	find         func(context.Context) (Target, error)
	probe        func(context.Context, string) probeInfo
	dial         func(Target) (*grpc.ClientConn, localpb.LocalClient, error)
	hello        func(context.Context, localpb.LocalClient, uint32) (HelloResult, error)
	waitNotReady func(context.Context, *grpc.ClientConn)

	protocolVersion uint32
	target          *Target
	// mismatchCC is the connection kept after a version mismatch and
	// mismatchUnavailable the error it produced, both until WaitMismatchEnd ends
	// the wait or a Connect finds the connection no longer READY.
	mismatchCC          *grpc.ClientConn
	mismatchUnavailable *Unavailable
	texts               callerTexts
}

// NewConnector returns a Connector that selects the Broker with Find.
func NewConnector() *Connector {
	return NewConnectorWith(ConnectorOptions{})
}

// NewConnectorWith returns a Connector configured by o.
func NewConnectorWith(o ConnectorOptions) *Connector {
	version := o.ProtocolVersion
	if version == 0 {
		version = localpb.ProtocolVersion
	}
	c := &Connector{
		gate:            make(chan struct{}, 1),
		find:            Find,
		probe:           inspectSocket,
		dial:            Dial,
		hello:           connectorHello,
		waitNotReady:    waitNotReady,
		protocolVersion: version,
		texts:           callerTexts{caller: o.Caller},
	}
	if o.Target != nil {
		t := *o.Target
		c.target = &t
	}
	return c
}

// Target returns the target the Connector selected, or false before it selects
// one.
func (c *Connector) Target() (Target, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.target == nil {
		return Target{}, false
	}
	return *c.target, true
}

// Connect returns a connection whose Hello succeeded and was compatible, or an
// *Unavailable describing why there is none. It returns ctx.Err() when ctx
// ends. While a connection kept after a version mismatch is still held and
// READY, Connect returns that error without dialing again; once it has left
// READY, Connect drops it and dials again.
func (c *Connector) Connect(ctx context.Context) (*Conn, error) {
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if err := c.acquire(ctx); err != nil {
		return nil, err
	}
	defer c.release()
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}

	c.mu.Lock()
	held := c.mismatchUnavailable
	if held != nil {
		// Only WaitMismatchEnd clears a held mismatch, and a Connector that is
		// not running a Connect loop never calls it. The kept connection left
		// READY, so the Broker is gone: drop it and dial again.
		if cc := c.mismatchCC; cc == nil || cc.GetState() != connectivity.Ready {
			if cc != nil {
				_ = cc.Close()
			}
			c.mismatchCC = nil
			c.mismatchUnavailable = nil
			held = nil
		}
	}
	c.mu.Unlock()
	if held != nil {
		return nil, held
	}

	c.mu.Lock()
	target := c.target
	c.mu.Unlock()
	if target == nil {
		t, err := c.find(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return nil, c.selectionUnavailable(err)
		}
		c.mu.Lock()
		c.target = &t
		c.mu.Unlock()
		target = &t
	}
	t := *target

	cc, client, err := c.dial(t)
	if err != nil {
		if cc != nil {
			_ = cc.Close()
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, c.failureStatus(ctx, t, err.Error())
	}

	res, err := c.helloAfterReady(ctx, cc, client)
	if err != nil {
		info, probed := c.probeInfo(ctx, t)
		// Only an answering socket plus a connection that is not READY means the
		// Broker closed the transport during the handshake; a returned gRPC
		// status keeps the connection READY.
		closedDuringHandshake := cc.GetState() != connectivity.Ready
		_ = cc.Close()
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		switch {
		case probed && info.Outcome == probeOK && closedDuringHandshake:
			return nil, &Unavailable{Phase: PhaseRejected, Detail: handshakeRejectionDetail(err)}
		case probed:
			return nil, c.probeFailureStatus(t, info, err.Error())
		default:
			return nil, c.failureStatusForTarget(t, err.Error())
		}
	}

	if !res.Compatible {
		// The Broker keeps the connection open on a version mismatch, so keep it
		// until WaitMismatchEnd sees it leave READY.
		u := &Unavailable{
			Phase:  PhaseVersionMismatch,
			Detail: c.texts.versionMismatchDetail(res.BrokerVersion, c.protocolVersion),
			Remedy: c.texts.loopRemedy(t),
		}
		c.mu.Lock()
		c.mismatchCC = cc
		c.mismatchUnavailable = u
		c.mu.Unlock()
		return nil, u
	}

	return &Conn{CC: cc, Client: client, Target: t, Hello: res}, nil
}

// helloAfterReady waits for cc to reach READY and then exchanges Hello, both
// within the same helloTimeout bound so that a Broker that neither completes
// the connection nor answers cannot hold up Connect longer than before.
func (c *Connector) helloAfterReady(ctx context.Context, cc *grpc.ClientConn, client localpb.LocalClient) (HelloResult, error) {
	ctx, cancel := context.WithTimeout(ctx, helloTimeout)
	defer cancel()
	waitReady(ctx, cc)
	return c.hello(ctx, client, c.protocolVersion)
}

func (c *Connector) acquire(ctx context.Context) error {
	select {
	case c.gate <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *Connector) release() { <-c.gate }

// Lost classifies, by probing the selected target, a connection from Connect
// that ended without an ErrorDetail from the Broker; it is never nil.
func (c *Connector) Lost(ctx context.Context) *Unavailable {
	c.mu.Lock()
	target := c.target
	c.mu.Unlock()
	if target == nil {
		return &Unavailable{Phase: PhaseUnavailable, Detail: unavailableText(loopLostText)}
	}
	return c.failureStatus(ctx, *target, loopLostText)
}

// WaitMismatchEnd blocks until the connection kept after a PhaseVersionMismatch
// leaves READY or ctx ends, then closes it. It returns nil when none is kept and
// ctx.Err() when ctx ends. The wait holds no Connector lock, so a Connect made
// meanwhile returns at once instead of waiting for it.
func (c *Connector) WaitMismatchEnd(ctx context.Context) error {
	c.mu.Lock()
	cc := c.mismatchCC
	c.mu.Unlock()
	if cc == nil {
		return nil
	}
	c.waitNotReady(ctx, cc)

	c.mu.Lock()
	held := c.mismatchCC == cc
	if held {
		c.mismatchCC = nil
		c.mismatchUnavailable = nil
	}
	c.mu.Unlock()
	if held {
		_ = cc.Close()
	}
	return ctx.Err()
}

func (c *Connector) selectionUnavailable(err error) *Unavailable {
	var mismatch *PeerMismatchError
	switch {
	case errors.Is(err, ErrNoBroker):
		return &Unavailable{Phase: PhaseNoBroker, Detail: c.texts.noBroker()}
	case errors.As(err, &mismatch):
		return &Unavailable{Phase: PhaseUnavailable, Detail: c.texts.selectionMismatch(mismatch)}
	default:
		return &Unavailable{Phase: PhaseUnavailable, Detail: unavailableText(err.Error())}
	}
}

func (c *Connector) failureStatus(ctx context.Context, t Target, detail string) *Unavailable {
	if info, probed := c.probeInfo(ctx, t); probed {
		return c.probeFailureStatus(t, info, detail)
	}
	return c.failureStatusForTarget(t, detail)
}

func (c *Connector) probeInfo(ctx context.Context, t Target) (probeInfo, bool) {
	if t.Kind != KindUser && t.Kind != KindSystem {
		return probeInfo{}, false
	}
	return c.probe(ctx, t.Path), true
}

func (c *Connector) noBrokerStatus(t Target) *Unavailable {
	if t.Kind == KindSystem {
		return &Unavailable{Phase: PhaseNoBroker, Detail: textNoSystemBroker}
	}
	return &Unavailable{Phase: PhaseNoBroker, Detail: c.texts.noBroker()}
}

func (c *Connector) probeFailureStatus(t Target, info probeInfo, detail string) *Unavailable {
	switch info.Outcome {
	case probeMissing, probeRefused:
		return c.noBrokerStatus(t)
	case probeWrongPeer:
		return &Unavailable{Phase: PhaseUnavailable, Detail: peerMismatchError(t.Path, t.Kind, info.PeerUID).Error()}
	case probeOK:
		if t.Kind == KindSystem {
			return &Unavailable{Phase: PhaseUnavailable, Detail: c.texts.systemBrokerUnresponsive(detail)}
		}
		return &Unavailable{Phase: PhaseUnavailable, Detail: unavailableText(detail)}
	default: // probeDenied, probeOther
		if t.Kind == KindSystem {
			return &Unavailable{Phase: PhaseUnavailable, Detail: c.texts.systemBrokerUnreachable(t.Path, detail)}
		}
		return &Unavailable{Phase: PhaseUnavailable, Detail: unavailableText(detail)}
	}
}

func (c *Connector) failureStatusForTarget(t Target, detail string) *Unavailable {
	if t.Kind == KindSystem {
		return &Unavailable{Phase: PhaseUnavailable, Detail: c.texts.systemBrokerUnresponsive(detail)}
	}
	return &Unavailable{Phase: PhaseUnavailable, Detail: unavailableText(detail)}
}

func loopRemedy(t Target) string {
	switch t.Kind {
	case KindSystem:
		return loopRemedySystem
	case kindTest:
		return fmt.Sprintf(loopRemedyTest, t.Path)
	default:
		return loopRemedyUser
	}
}

func versionMismatchDetail(brokerVersion, version uint32) string {
	if brokerVersion != 0 {
		return fmt.Sprintf("the running Broker speaks local protocol version %d; this MCP server speaks version %d",
			brokerVersion, version)
	}
	return fmt.Sprintf("the running Broker speaks a different local protocol version; this MCP server speaks version %d",
		version)
}

func handshakeRejectionDetail(err error) string {
	if d := errorDetail(err); d != nil {
		return d.GetMessage()
	}
	return textBrokerRefusedConnection
}
