package transfer

// Error is an engine error with a Broker-style code and the fixed text of
// design-sdk-transfer.md's "Texts the Engine Produces".
type Error struct {
	// Code is "invalid_argument", "not_found" or "quota_exceeded".
	Code string
	// Text is the engine's own message.
	Text string
}

// Error returns Text.
func (e *Error) Error() string { return e.Text }
