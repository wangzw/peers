package termcmd

import (
	"context"

	"github.com/wangzw/peers/internal/broker/localpb"
)

// RelayEntryStatus is one relay entry and its Broker state, as ReadRelayStatus
// reports it. Name, Address, Detail and User are cleaned for the terminal; State
// is the relay state's display name. User is the relay user the entry's key
// belongs to, empty until the relay answered.
type RelayEntryStatus struct {
	Name    string
	Address string
	State   string
	Detail  string
	User    string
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
	client, level, closeConn, err := dial(ctx, sel)
	if err != nil {
		return RelayStatus{}, err
	}
	defer closeConn()

	callCtx, cancel := context.WithTimeout(ctx, UnaryTimeout)
	defer cancel()

	resp, err := client.Status(callCtx, &localpb.StatusRequest{})
	if err != nil {
		return RelayStatus{}, describedError(err)
	}
	out := RelayStatus{
		Level:        levelName(level),
		ConfigDigest: sanitizeText(resp.GetConfigDigest()),
	}
	for _, r := range resp.GetRelays() {
		out.Relays = append(out.Relays, RelayEntryStatus{
			Name:    sanitizeText(r.GetName()),
			Address: sanitizeText(r.GetAddress()),
			State:   localpb.RelayStateName(r.GetState()),
			Detail:  sanitizeText(r.GetDetail()),
			User:    sanitizeText(r.GetRelayUser().GetName()),
		})
	}
	return out, nil
}
