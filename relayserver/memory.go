package relayserver

// The stated heap a mode holds per connection, fixed by measurement.
const (
	perRelayedConnectionOff        int64 = 163840
	perRelayedConnectionSelfSigned int64 = 245760
	perOtherConnectionOff          int64 = 32768
	perOtherConnectionSelfSigned   int64 = 65536
)

// PerRelayedConnection returns the stated heap one relayed connection holds in
// mode, or 0 for an unknown mode.
func PerRelayedConnection(mode Mode) int64 {
	switch mode {
	case ModeOff:
		return perRelayedConnectionOff
	case ModeSelfSigned:
		return perRelayedConnectionSelfSigned
	}
	return 0
}

// PerOtherConnection returns the stated heap one other connection holds in
// mode, or 0 for an unknown mode.
func PerOtherConnection(mode Mode) int64 {
	switch mode {
	case ModeOff:
		return perOtherConnectionOff
	case ModeSelfSigned:
		return perOtherConnectionSelfSigned
	}
	return 0
}
