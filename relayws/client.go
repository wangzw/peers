package relayws

import (
	"context"
	"net"
	"net/http"
	"net/url"
)

// ClientRequest describes a client opening handshake.
type ClientRequest struct {
	// URL gives the request target and the Host header.
	URL *url.URL
	// Subprotocol is the single subprotocol the handshake offers and requires.
	Subprotocol string
	// Header carries request headers such as Authorization. It must not name
	// Host, Upgrade, Connection or a Sec-WebSocket-* header.
	Header http.Header
	// MaxResponseHeaderBytes bounds the response's status line and headers; 0
	// means 8 KiB.
	MaxResponseHeaderBytes int
}

// Client performs the opening handshake over c, a connection the caller dialed
// and, when needed, secured.
//
// On a non-101 answer it returns the parsed response, whose Body holds at most
// the first 4 KiB of the answer's body, and an error wrapping ErrHandshake. On
// a 101 it accepts only the expected accept value, the offered subprotocol and
// no extension, and otherwise returns the parsed response with an error
// wrapping ErrHandshake. ctx bounds the handshake. Client never closes c.
func Client(ctx context.Context, c net.Conn, req ClientRequest) (*Conn, *http.Response, error) {
	return nil, nil, errNotImplemented
}
