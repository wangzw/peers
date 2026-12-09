package termcmd

import (
	"context"
	"time"

	"github.com/wangzw/peers/internal/broker/localpb"
)

// RelayEntryStatus is one relay entry and its Broker state, as ReadRelayStatus
// reports it. Name, Address, Detail and User are cleaned for the terminal; State
// is the relay state's display name. Answered reports that the relay answered
// about the entry's key; User is then the relay user the key belongs to, which
// may be empty, and Connections and ConnectionLimit are that user's relayed
// connections and their limit, zero until it answered.
// WaitingUntil is the time of the next registration attempt, zero when none is
// scheduled. Stopped reports that the Broker has stopped using the relay until
// its entry changes or the Broker restarts.
type RelayEntryStatus struct {
	Name            string
	Address         string
	State           string
	Detail          string
	Answered        bool
	User            string
	Connections     int64
	ConnectionLimit int64
	WaitingUntil    time.Time
	Stopped         bool
}

// RelayStatus is one Broker's level, the configuration and relays digests it
// adopted and its configured relays.
type RelayStatus struct {
	Level        string
	ConfigDigest string
	RelaysDigest string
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
		RelaysDigest: sanitizeText(resp.GetRelaysDigest()),
	}
	for _, r := range resp.GetRelays() {
		var waitingUntil time.Time
		if ts := r.GetWaitingUntil(); ts != nil {
			waitingUntil = ts.AsTime()
		}
		entry := RelayEntryStatus{
			Name:         sanitizeText(r.GetName()),
			Address:      sanitizeText(r.GetAddress()),
			State:        localpb.RelayStateName(r.GetState()),
			Detail:       sanitizeText(r.GetDetail()),
			Answered:     r.GetRelayUser() != nil,
			User:         sanitizeText(r.GetRelayUser().GetName()),
			WaitingUntil: waitingUntil,
			Stopped:      r.GetStopped(),
		}
		if u := r.GetRelayUser(); u != nil {
			entry.Connections = u.GetUsage().GetRelayedConnections()
			entry.ConnectionLimit = u.GetLimits().GetRelayedConnections()
		}
		out.Relays = append(out.Relays, entry)
	}
	return out, nil
}
