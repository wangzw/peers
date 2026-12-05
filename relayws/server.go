package relayws

import "net/http"

// ServerOptions configures Accept.
type ServerOptions struct {
	// Subprotocol is the subprotocol the client must offer and Complete
	// echoes.
	Subprotocol string
}

// Accept checks an upgrade request and takes over its connection.
//
// It returns an error wrapping ErrHandshake, without taking over the
// connection, when the request is not an acceptable upgrade or the response
// writer cannot be hijacked; the caller may still answer through w. After
// Accept returns a Conn, the caller answers with Complete or Refuse.
func Accept(w http.ResponseWriter, r *http.Request, o ServerOptions) (*Conn, error) {
	return nil, errNotImplemented
}

// Complete answers the accepted upgrade with 101 Switching Protocols.
//
// It returns ErrState when the connection was not accepted or was already
// answered.
func (c *Conn) Complete() error {
	return errNotImplemented
}

// Refuse answers the accepted upgrade with an HTTP error and closes the
// connection.
//
// It accepts a status from 200 to 599 other than 101; any other status returns
// an error and writes nothing. It returns ErrState when the connection was not
// accepted or was already answered.
func (c *Conn) Refuse(status int, header http.Header, body []byte) error {
	return errNotImplemented
}
