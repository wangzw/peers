package broker

import (
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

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

// configuredRelays returns the relays' states in configuration order with their
// waits, notice and relay user, empty when no relay client is configured. It
// must not be called while b.mu is held.
func (b *Broker) configuredRelays() []*localpb.RelayInfo {
	if b.deps.Relays == nil {
		return nil
	}
	return relaysInfo(b.deps.Relays.States())
}

// configuredRelaySummaries returns the relays' name, address, state and detail
// in configuration order, which is all ListBrokers carries. It must not be
// called while b.mu is held.
func (b *Broker) configuredRelaySummaries() []*localpb.RelayInfo {
	if b.deps.Relays == nil {
		return nil
	}
	return relaySummaries(b.deps.Relays.States())
}

// relaysInfo converts the relay client's states to the local API's relay list
// in the order given, with the waits, notice and relay user that Status carries.
func relaysInfo(states []relayclient.Status) []*localpb.RelayInfo {
	out := make([]*localpb.RelayInfo, 0, len(states))
	for _, s := range states {
		out = append(out, &localpb.RelayInfo{
			Name:             s.Name,
			Address:          s.Address,
			State:            relayStateToProto(s.State),
			Detail:           s.Detail,
			WaitingUntil:     timestampOrNil(s.NextAttempt),
			RelayAskedUntil:  timestampOrNil(s.RelayAsked),
			DialWaitingUntil: timestampOrNil(s.DialWaitUntil),
			Notice:           s.Notice,
			RelayUser:        relayUserInfo(s.Facts),
			Stopped:          s.Stopped != relayclient.NotStopped,
			Proxy:            s.Proxy,
		})
	}
	return out
}

// relaySummaries converts the relay client's states to the four fields that
// ListBrokers carries.
func relaySummaries(states []relayclient.Status) []*localpb.RelayInfo {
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

// timestampOrNil converts a time to the local API's timestamp, nil when zero.
func timestampOrNil(t time.Time) *timestamppb.Timestamp {
	if t.IsZero() {
		return nil
	}
	return timestamppb.New(t)
}

// relayUserInfo converts the relay's latest GET /v2/me answer, nil when the
// relay has not answered. The quota members are carried only when the relay
// imposes a quota.
func relayUserInfo(f *relayclient.RelayFacts) *localpb.RelayUser {
	if f == nil {
		return nil
	}
	user := &localpb.RelayUser{
		Name:  f.User,
		KeyId: f.KeyID,
		Limits: &localpb.RelayLimits{
			Registrations:           f.Limits.Registrations,
			RelayedConnections:      f.Limits.RelayedConnections,
			ControlConnections:      f.Limits.ControlConnections,
			AttemptsPerMinute:       f.Limits.AttemptsPerMinute,
			DialsPerTargetPerMinute: f.Limits.DialsPerTargetPerMinute,
			Bandwidth:               f.Limits.Bandwidth,
			Quota:                   f.Limits.Quota,
			QuotaPeriod:             f.Limits.QuotaPeriod,
		},
		Usage: &localpb.RelayUsage{
			Registrations:      f.Usage.Registrations,
			RelayedConnections: f.Usage.RelayedConnections,
			ControlConnections: f.Usage.ControlConnections,
			BytesSent:          f.Usage.BytesSent,
		},
		AsOf: timestampOrNil(f.AsOf),
	}
	if f.Limits.Quota > 0 {
		if f.Usage.QuotaUsed != nil {
			user.Usage.QuotaUsed = *f.Usage.QuotaUsed
		}
		if f.Usage.QuotaResetsAt != nil {
			user.Usage.QuotaResetsAt = timestampOrNil(*f.Usage.QuotaResetsAt)
		}
	}
	return user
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
