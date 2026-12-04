package broker

import (
	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/internal/relayclient"
)

// RelayStates is the broker's view of the configured relays' registration
// states.
type RelayStates interface {
	// States returns one entry per configured relay, in configuration order.
	States() []relayclient.Status
}

var _ RelayStates = (*relayclient.Client)(nil)

// configuredRelays returns the relays' states in configuration order, empty
// when no relay client is configured. It must not be called while b.mu is held.
func (b *Broker) configuredRelays() []*localpb.RelayInfo {
	if b.deps.Relays == nil {
		return nil
	}
	return relaysInfo(b.deps.Relays.States())
}

// relaysInfo converts the relay client's states to the local API's relay list
// in the order given.
func relaysInfo(states []relayclient.Status) []*localpb.RelayInfo {
	out := make([]*localpb.RelayInfo, 0, len(states))
	for _, s := range states {
		out = append(out, &localpb.RelayInfo{
			Name:    s.Name,
			Address: s.Address,
			State:   relayStateToProto(s.State),
			Detail:  s.Detail,
		})
	}
	return out
}

// relayStateToProto maps the relay client's state to the local API's enum; a
// value outside the four states is unspecified.
func relayStateToProto(state relayclient.State) localpb.RelayState {
	switch state {
	case relayclient.Registered:
		return localpb.RelayState_RELAY_STATE_REGISTERED
	case relayclient.Registering:
		return localpb.RelayState_RELAY_STATE_REGISTERING
	case relayclient.RegistrationFailed:
		return localpb.RelayState_RELAY_STATE_REGISTRATION_FAILED
	case relayclient.RegistrationOff:
		return localpb.RelayState_RELAY_STATE_REGISTRATION_OFF
	default:
		return localpb.RelayState_RELAY_STATE_UNSPECIFIED
	}
}
