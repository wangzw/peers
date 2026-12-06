package relayclient

import "fmt"

// Addr is the remote address of a relayed connection: the canonical host:port
// of the relay and, for an accepted connection, the dialer tag.
type Addr struct {
	// Relay is the relay's canonical host:port.
	Relay string
	// DialerTag is the dialer's tag; empty for a dialed connection.
	DialerTag string
}

// Network returns the address's network, "relay".
func (a Addr) Network() string { return "relay" }

// String returns relay://<Relay>, with #<DialerTag> appended when the tag is
// set.
func (a Addr) String() string {
	if a.DialerTag == "" {
		return "relay://" + a.Relay
	}
	return "relay://" + a.Relay + "#" + a.DialerTag
}

// CloseError is the close frame a relay sent on a data connection, returned by
// Read.
type CloseError struct {
	// Code is the close code.
	Code int
	// Reason is the close reason; empty when the relay stated none.
	Reason string
}

// Error describes the close frame.
func (e *CloseError) Error() string {
	text := fmt.Sprintf("relay closed the data connection with code %d", e.Code)
	if e.Reason != "" {
		text += " (" + e.Reason + ")"
	}
	return text
}
