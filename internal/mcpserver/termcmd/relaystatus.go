package termcmd

import (
	"context"
	"errors"
)

// RelayEntryStatus is one relay entry and its Broker state, as ReadRelayStatus
// reports it. Name, Address and Detail are cleaned for the terminal; State is
// the relay state's display name.
type RelayEntryStatus struct {
	Name    string
	Address string
	State   string
	Detail  string
}

// RelayStatus is one Broker's level, the configuration digest it adopted and its
// configured relays.
type RelayStatus struct {
	Level        string
	ConfigDigest string
	Relays       []RelayEntryStatus
}

// ReadRelayStatus connects to the selected Broker as the other terminal commands
// do and returns its level ("user", "system" or empty), ConfigDigest and each
// configured relay's state and detail. A selection error is returned so that
// errors.Is(err, localclient.ErrNoBroker) and errors.As for
// *localclient.NoPermissionError hold.
func ReadRelayStatus(ctx context.Context, sel Selector) (RelayStatus, error) {
	return RelayStatus{}, errors.New("termcmd: ReadRelayStatus is not implemented")
}
