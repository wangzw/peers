// Package netdial performs the product's TCP dials through one function, so
// that a test build can hand every connection to a user-space dial proxy. A
// release build dials with the standard library's dialer and carries no hook.
package netdial

import (
	"context"
	"net"
)

// dial is the dial DialContext performs. A test build may replace it in init;
// a release build leaves it as the standard library dial.
var dial = defaultDial

// Purpose names a kind of connection a dial carries to a test build's dial
// proxy. A release build ignores it.
type Purpose string

const (
	// PurposeRelayRequest is a request to the relay.
	PurposeRelayRequest Purpose = "relay-request"
	// PurposeRelayStream is the connection that holds a registration with the
	// relay open.
	PurposeRelayStream Purpose = "relay-stream"
	// PurposeRelayData is a connection that carries the data of one relayed
	// connection.
	PurposeRelayData Purpose = "relay-data"
)

// purposeKey is the context key under which WithPurpose stores its purpose.
type purposeKey struct{}

// WithPurpose returns a child of ctx that marks its dials with purpose for the
// test dial proxy. A release build dials the same with and without it.
func WithPurpose(ctx context.Context, purpose Purpose) context.Context {
	return context.WithValue(ctx, purposeKey{}, purpose)
}

// DialContext dials network and address. Product code opens a TCP connection
// to another Broker or to a relay only through this function.
func DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	return dial(ctx, network, address)
}

// defaultDial is the release dial: the standard library's net.Dialer.
func defaultDial(ctx context.Context, network, address string) (net.Conn, error) {
	return (&net.Dialer{}).DialContext(ctx, network, address)
}
