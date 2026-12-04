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

// DialContext dials network and address. Product code opens a TCP connection
// to another Broker or to a relay only through this function.
func DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	return dial(ctx, network, address)
}

// defaultDial is the release dial: the standard library's net.Dialer.
func defaultDial(ctx context.Context, network, address string) (net.Conn, error) {
	return (&net.Dialer{}).DialContext(ctx, network, address)
}
