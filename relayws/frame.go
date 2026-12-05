package relayws

// NextFrame reads one frame, payload included, into buf and returns it.
//
// It reports every frame kind. A frame whose payload does not fit buf returns
// an error wrapping io.ErrShortBuffer. After a read failure every later call
// returns an error wrapping ErrState.
func (c *Conn) NextFrame(buf []byte) (Frame, error) {
	return Frame{}, errNotImplemented
}

// WriteBinary writes a binary frame with the given payload, which may be empty
// and may not exceed MaxMessage bytes.
func (c *Conn) WriteBinary(payload []byte) error {
	return errNotImplemented
}

// WritePing writes a Ping frame with the given payload, which may not exceed
// 125 bytes.
func (c *Conn) WritePing(payload []byte) error {
	return errNotImplemented
}

// WritePong writes a Pong frame with the given payload, which may not exceed
// 125 bytes.
func (c *Conn) WritePong(payload []byte) error {
	return errNotImplemented
}

// WriteClose writes a close frame with a code and reason and marks the
// connection close-sent. It does not wait for the other side's close and does
// not close the connection.
func (c *Conn) WriteClose(code uint16, reason string) error {
	return errNotImplemented
}
