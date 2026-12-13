package broker

import (
	"context"
	"sort"

	"github.com/wangzw/peers/pkg/peers/localpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// Status returns the local part of the process status: every local agent with
// its membership and this Broker's own header, never another Broker. A caller
// without read permission on the configuration file gets only its own agents
// and neither digest; the rest of the header stays complete for every caller,
// the ignored relays section included. In diagnostics-only degradation it
// returns the version, the fault, the effective alias and the ignored relays
// section only. Status needs no agent identity and does not reread session
// records.
func (b *Broker) Status(ctx context.Context, req *localpb.StatusRequest) (*localpb.StatusResponse, error) {
	current := b.deps.Version
	if degraded := b.degradedState(); degraded != nil &&
		degraded.Level == localpb.DegradedLevel_DEGRADED_LEVEL_DIAGNOSTICS_ONLY {
		return &localpb.StatusResponse{
			CurrentVersion:       current,
			Degraded:             degraded,
			Alias:                b.effectiveAlias(),
			ObsoleteKeys:         b.obsoleteKeys(),
			IgnoredRelaysSection: b.ignoredRelaysSection(),
		}, nil
	}

	b.mu.Lock()
	agents := make([]*localpb.AgentStatusEntry, 0, len(b.agents))
	for _, a := range b.agents {
		topics := append([]string(nil), b.deps.Topics.TopicsOf(a.id)...)
		sort.Strings(topics)
		agents = append(agents, &localpb.AgentStatusEntry{
			AgentId:      string(a.id),
			Account:      a.caller.Username,
			Address:      b.addressOf(a),
			Topics:       topics,
			Status:       statusToProto(a.status),
			PreviousName: a.prevName,
		})
	}
	b.mu.Unlock()

	sort.Slice(agents, func(i, j int) bool { return agents[i].Address < agents[j].Address })

	granted := readAccessGranted(ctx)
	if !granted {
		caller, ok := CallerFrom(ctx)
		kept := agents[:0]
		if ok {
			for _, entry := range agents {
				snapshot, found := b.lookupAgent(AgentID(entry.AgentId))
				if found && snapshot.Caller.UID == caller.UID {
					kept = append(kept, entry)
				}
			}
		}
		agents = kept
	}

	// The available version comes from the periodic check and is empty for a
	// non-release build, which never checks.
	available, _ := b.updateChecker.Available()
	if !isReleaseVersion(current) {
		available = ""
	}
	resp := &localpb.StatusResponse{
		Agents:               agents,
		Alias:                b.effectiveAlias(),
		Fingerprint:          b.ownFingerprint(),
		AdvertisedAddresses:  b.advertisedAddresses(),
		Relays:               b.configuredRelays(),
		ObsoleteKeys:         b.obsoleteKeys(),
		AvailableVersion:     available,
		CurrentVersion:       current,
		Degraded:             b.degradedState(),
		Offline:              b.offline(),
		IgnoredRelaysSection: b.ignoredRelaysSection(),
	}
	// The digests follow the adoption of the configuration file and relays.yaml,
	// which only a caller with read permission on the configuration file can
	// see.
	if granted {
		resp.ConfigDigest = b.deps.Config.ConfigDigest()
		resp.RelaysDigest = b.deps.Config.RelaysDigest()
	}
	if state, ok := fileSecurityStateOf(b.deps.Config); ok {
		account := ""
		if !granted {
			if caller, found := CallerFrom(ctx); found {
				account = caller.Username
			}
		}
		count, since := state.counter.count(granted, account)
		resp.FileSecurityEvents = &localpb.FileSecurityEvents{
			Count:       count,
			Since:       timestamppb.New(since),
			AllAccounts: granted,
		}
	}
	return resp, nil
}

// obsoleteKeys returns the configuration's obsolete relay keys, or nil when the
// Broker has no configuration source.
func (b *Broker) obsoleteKeys() []string {
	if b.deps.Config == nil {
		return nil
	}
	return b.deps.Config.ObsoleteKeys()
}

// ignoredRelaysSection returns the configuration file whose relays section is
// ignored, or the empty string when the Broker has no configuration source.
func (b *Broker) ignoredRelaysSection() string {
	if b.deps.Config == nil {
		return ""
	}
	return b.deps.Config.IgnoredRelaysSection()
}

// effectiveAlias returns the effective broker.alias; a failed read is logged
// and answers empty.
func (b *Broker) effectiveAlias() string {
	v, err := b.deps.Config.Get("broker.alias")
	if err != nil {
		configSettings{log: b.log}.readFailed("broker.alias", err)
		return ""
	}
	return v.String
}

// ownFingerprint returns this Broker's identity fingerprint, empty when the
// Broker has no pairing or the instance has no identity.
func (b *Broker) ownFingerprint() []byte {
	if b.deps.Pairing == nil {
		return nil
	}
	f := b.deps.Pairing.Fingerprint()
	if f.IsZero() {
		return nil
	}
	return append([]byte(nil), f[:]...)
}

// advertisedAddresses returns the advertised address list in order.
func (b *Broker) advertisedAddresses() []*localpb.AdvertisedAddress {
	addrs := b.deps.Config.Advertised()
	out := make([]*localpb.AdvertisedAddress, 0, len(addrs))
	for _, a := range addrs {
		out = append(out, &localpb.AdvertisedAddress{Kind: a.Kind, Addr: a.Addr})
	}
	return out
}

func (b *Broker) offline() bool {
	v, err := b.deps.Config.Get("broker.offline")
	if err != nil {
		configSettings{log: b.log}.readFailed("broker.offline", err)
		return false
	}
	return v.Bool
}
