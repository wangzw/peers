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
	// Fingerprint is the relay protocol version 1 certificate pin. Version 2
	// pins no certificate, so setting it fails the test.
	Fingerprint string
	// RootCAsPEM holds the roots the chain is verified against; nil reads the
	// node's system bundle and trust directory at this probe.
	RootCAsPEM []byte
	// TrustSelfSigned also accepts a leaf that is self-issued and names the
	// server name or the host of Addr.
	TrustSelfSigned bool
	// KeyOnly authenticates the key only, which is GET /v2/me, and makes the
	// probe ignore DialID.
	KeyOnly bool
	// NoALPN offers no ALPN protocol.
	NoALPN bool
	// ALPN lists the protocols the probe offers, in preference order; empty
	// offers http/1.1. NoALPN overrides it.
	ALPN []string
	// APIKey authenticates the request the probe sends; empty sends GET
	// /v2/info, a key with no DialID sends GET /v2/me.
	APIKey string
	// DialID names the rendezvous id of the dial the probe sends when both
	// APIKey and DialID are set.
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
	// Fingerprint is a version 1 field that relay protocol version 2 leaves
	// empty: the probe verifies the relay and pins nothing.
	Fingerprint string
	// LeafSelfSigned reports whether the leaf is self-issued and carries a
	// valid signature by its own key.
	LeafSelfSigned bool
	// LeafNotAfter is the end of the leaf's validity period.
	LeafNotAfter time.Time
	// LeafSHA256 is the hex SHA-256 of the leaf's DER encoding, the identifier
	// that tells two certificates apart.
	LeafSHA256 string
	// LeafHosts are the names the leaf carries.
	LeafHosts []string
	// Answer is "ok" for a 2xx answer, the error code of an error answer,
	// "closed", "timeout", or "bad answer" for one that does not decode.
	Answer string
	// Status is the HTTP status of the answer; zero when there was none.
	Status int
	// RetryAfter is the error answer's retry_after_ms.
	RetryAfter time.Duration
	// Versions is the versions GET /v2/info returned.
	Versions []int
	// User, KeyID and Address are what GET /v2/me returned.
	User, KeyID, Address string
}

// ProbeRelay probes a relay from node and reports what it observed. A failed
// handshake or verification is part of the result; an error is an
// infrastructure failure and fails the test.
func (c *Cluster) ProbeRelay(t testing.TB, node string, p RelayProbe) RelayProbeResult {
	t.Helper()
	if p.Fingerprint != "" {
		t.Fatalf("harness: RelayProbe.Fingerprint is a relay protocol version 1 facility")
	}
	dialID := p.DialID
	if p.KeyOnly {
		dialID = ""
	}
	timeout := p.Timeout
	if timeout <= 0 {
		timeout = 15 * time.Second
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout+relayProbeAnswerMargin)
	defer cancel()
	res, err := c.control(node).ProbeRelay(ctx, ctl.RelayProbeRequest{
		Addr:            p.Addr,
		ServerName:      p.ServerName,
		RootCAsPEM:      p.RootCAsPEM,
		TrustSelfSigned: p.TrustSelfSigned,
		NoALPN:          p.NoALPN,
		ALPN:            p.ALPN,
		APIKey:          p.APIKey,
		DialID:          dialID,
		TimeoutMS:       p.Timeout.Milliseconds(),
	})
	if err != nil {
		t.Fatalf("harness: node %s: probing relay %s: %v", node, p.Addr, err)
		return RelayProbeResult{}
	}
	return RelayProbeResult{
		HandshakeErr:   res.HandshakeErr,
		ALPN:           res.ALPN,
		LeafSelfSigned: res.LeafSelfSigned,
		LeafNotAfter:   res.LeafNotAfter,
		LeafSHA256:     res.LeafSHA256,
		LeafHosts:      res.LeafHosts,
		Answer:         res.Answer,
		Status:         res.Status,
		RetryAfter:     time.Duration(res.RetryAfterMS) * time.Millisecond,
		Versions:       res.Versions,
		User:           res.User,
		KeyID:          res.KeyID,
		Address:        res.Address,
	}
}
