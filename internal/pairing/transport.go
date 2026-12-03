package pairing

import "context"

// Transport is injected by the broker during assembly; link implements it, so
// pairing never imports link.
type Transport interface {
	// PairDial dials address and hands the connection to run. It checks expect
	// inside the TLS handshake, before presenting this side's certificate, and
	// for a relay address also checks the rendezvous id: when expect is non-empty
	// the endpoint must present one of its fingerprints, and an endpoint that
	// fails the check receives neither the certificate nor a frame and makes
	// PairDial return *EndpointMismatchError; an empty expect checks no identity.
	// A failure to connect must wrap ErrDialFailed, keeping the wrapped error
	// reachable with errors.As, and run's error is returned unchanged. When run
	// returns nil the connection becomes a link and PairDial sends the link's
	// Hello; Connect does not.
	PairDial(ctx context.Context, address string, expect []Fingerprint, run func(PairConn) error) error

	// Drop closes the link to fp. It is safe with no link and may be called more
	// than once; pairing calls it outside the peer-table mutex.
	Drop(fp Fingerprint)
}
