package harness

import (
	"context"
	"testing"
	"time"

	"github.com/wangzw/peers/test/e2e/ctl"
)

// relayProbeAnswerMargin keeps the control request alive longer than the probe
// it carries, so a probe that waits out its timeout answers instead of the
// request being cancelled as the answer is written.
const relayProbeAnswerMargin = 5 * time.Second

// RelayProbe describes one probe of a relay from a node.
type RelayProbe struct {
	// Addr is the relay's host:port.
	Addr string
	// ServerName overrides the name verified in the relay's certificate; empty
	// uses the host of Addr.
	ServerName string
	// Fingerprint pins the leaf's fingerprint, in either letter case, instead of
	// verifying a chain; empty verifies the chain.
	Fingerprint string
	// RootCAsPEM holds the roots the chain is verified against; nil reads the
	// node's system bundle and trust directory at this probe.
	RootCAsPEM []byte
	// KeyOnly sends the key in a ClientHello with no request, so the relay only
	// authenticates it.
	KeyOnly bool
	// NoALPN offers no ALPN protocol.
	NoALPN bool
	// APIKey sends a Dial with this key; with KeyOnly it sends the key alone;
	// empty stops after the TLS handshake.
	APIKey string
	// DialID is the rendezvous id the Dial names; empty draws a fresh one.
	DialID string
	// Timeout bounds the probe; zero uses 15 seconds.
	Timeout time.Duration
}

// RelayProbeResult reports what a relay probe observed.
type RelayProbeResult struct {
	// HandshakeErr is the dial, TLS or verification failure; empty when the
	// handshake completed and the relay was verified.
	HandshakeErr string
	// ALPN is the negotiated ALPN protocol.
	ALPN string
	// Fingerprint is the SubjectPublicKeyInfo fingerprint of the leaf the relay
	// presented.
	Fingerprint string
	// Answer is "joined", a refusal reason name, "closed", "timeout",
	// "bad frame" or "unexpected <ServerMessage field name>"; empty when no
	// ClientHello was sent.
	Answer string
	// RetryAfter is the refusal's retry_after_ms.
	RetryAfter time.Duration
}

// ProbeRelay probes a relay from node and reports what it observed. A failed
// handshake or verification is part of the result; an error is an
// infrastructure failure and fails the test.
func (c *Cluster) ProbeRelay(t testing.TB, node string, p RelayProbe) RelayProbeResult {
	t.Helper()
	timeout := p.Timeout
	if timeout <= 0 {
		timeout = 15 * time.Second
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout+relayProbeAnswerMargin)
	defer cancel()
	res, err := c.control(node).ProbeRelay(ctx, ctl.RelayProbeRequest{
		Addr:        p.Addr,
		ServerName:  p.ServerName,
		Fingerprint: p.Fingerprint,
		RootCAsPEM:  p.RootCAsPEM,
		KeyOnly:     p.KeyOnly,
		NoALPN:      p.NoALPN,
		APIKey:      p.APIKey,
		DialID:      p.DialID,
		TimeoutMS:   p.Timeout.Milliseconds(),
	})
	if err != nil {
		t.Fatalf("harness: node %s: probing relay %s: %v", node, p.Addr, err)
		return RelayProbeResult{}
	}
	return RelayProbeResult{
		HandshakeErr: res.HandshakeErr,
		ALPN:         res.ALPN,
		Fingerprint:  res.Fingerprint,
		Answer:       res.Answer,
		RetryAfter:   time.Duration(res.RetryAfterMS) * time.Millisecond,
	}
}
