package node

import (
	"errors"
	"time"
)

// gatewayRequestLinesMax bounds how many request lines the gateway keeps.
const gatewayRequestLinesMax = 10000

// GatewayConfig describes a test gateway to start. The gateway terminates TLS
// on Listen and forwards HTTP/1.1 requests to the plain HTTP upstream at
// Upstream.
type GatewayConfig struct {
	// Listen is the TCP address to accept clients on; port 0 picks one, and
	// Gateway.Addr reports it.
	Listen string
	// Upstream is the plain HTTP upstream's host:port.
	Upstream string
	// CertPEM and KeyPEM are the leaf the gateway presents.
	CertPEM, KeyPEM []byte
	// Header is the forwarding header's name; empty means X-Forwarded-For.
	Header string
}

// GatewayMatch selects open client connections for Gateway.Stall. An empty
// field matches anything.
type GatewayMatch struct {
	// Path matches by prefix the path of the request the client connection
	// carries now, or carried last.
	Path string
	// Remote equals the client's address as the gateway sees it, host:port.
	Remote string
}

// Gateway is a user-space HTTPS reverse proxy in front of a plain HTTP
// upstream that tests can make misbehave the way real gateways do.
type Gateway struct {
	config GatewayConfig
}

// StartGateway listens on cfg.Listen and forwards HTTP/1.1 requests to
// cfg.Upstream over plain HTTP.
func StartGateway(cfg GatewayConfig) (*Gateway, error) {
	_ = cfg
	return nil, errors.New("node: gateway: not implemented")
}

// Addr returns the address the gateway listens on.
func (g *Gateway) Addr() string { return "" }

// Close stops the listener and closes every client and upstream connection. It
// is idempotent.
func (g *Gateway) Close() error { return nil }

// BufferStreams makes the gateway hold the body of each streamed response whose
// headers arrive after the call until the response ends or 64 KiB are held.
func (g *Gateway) BufferStreams(on bool) { _ = on }

// CutStreamsAfter ends a streamed response or upgraded connection through which
// no byte has passed for d. Zero turns it off.
func (g *Gateway) CutStreamsAfter(d time.Duration) { _ = d }

// Stall stops forwarding on every client connection open at the call that
// match selects and returns an id for Unstall. It fails when none matches.
func (g *Gateway) Stall(match GatewayMatch) (string, error) {
	_ = match
	return "", errors.New("node: gateway: not implemented")
}

// Unstall resumes forwarding on a stalled client connection; an unknown id
// changes nothing.
func (g *Gateway) Unstall(id string) { _ = id }

// ForgeHeader makes every request forwarded after the call carry value in the
// forwarding header. An empty value turns it off.
func (g *Gateway) ForgeHeader(value string) { _ = value }

// StripHeader makes every request forwarded after the call carry no forwarding
// header. While both it and ForgeHeader are on, stripping wins.
func (g *Gateway) StripHeader(on bool) { _ = on }

// DelayUpgrade holds the upstream's answer to an upgrade request for d before
// writing it to the client. Zero turns it off.
func (g *Gateway) DelayUpgrade(d time.Duration) { _ = d }

// PoolUpstream spreads requests over a pool of at most n upstream connections
// kept open. Zero turns the pool off; a negative value is a programming error.
func (g *Gateway) PoolUpstream(n int) { _ = n }

// RequestLines returns the request lines read from clients so far, in arrival
// order.
func (g *Gateway) RequestLines() []string { return nil }
