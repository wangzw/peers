package termcmd

import (
	"io"
	"strconv"

	"github.com/wangzw/peers/pkg/peers/localpb"
	"github.com/wangzw/peers/pkg/relay/relayaddr"
)

// statusDocumentFormat is the "format" member every --json document carries.
const statusDocumentFormat = 1

// statusServiceBroker is the "service" member of the Broker status document.
const statusServiceBroker = "broker"

// statusStateRunning is the "state" of a Broker that answered the status call.
const statusStateRunning = "running"

// statusDocument is the document peers-broker status --json writes while a
// Broker answered. A Broker running diagnostics only gets a
// diagnosticsOnlyDocument instead, which carries no offline, agents or relays.
type statusDocument struct {
	Format              int                       `json:"format"`
	Service             string                    `json:"service"`
	Level               string                    `json:"level,omitempty"`
	State               string                    `json:"state"`
	Version             string                    `json:"version"`
	Alias               string                    `json:"alias"`
	Fingerprint         string                    `json:"fingerprint,omitempty"`
	AdvertisedAddresses []statusAddress           `json:"advertised_addresses"`
	Offline             bool                      `json:"offline"`
	Degraded            *statusDegraded           `json:"degraded,omitempty"`
	Agents              []statusAgent             `json:"agents"`
	Relays              []statusRelay             `json:"relays"`
	ObsoleteKeys        []string                  `json:"obsolete_keys"`
	FileSecurityEvents  *statusFileSecurityEvents `json:"file_security_events,omitempty"`
	AvailableVersion    string                    `json:"available_version,omitempty"`
}

// statusFileSecurityEvents is the count of file security events the status
// line shows.
type statusFileSecurityEvents struct {
	Count uint64 `json:"count"`
	Since string `json:"since,omitempty"`
}

// diagnosticsOnlyDocument is the document a Broker running diagnostics only
// gets: the identity members it reports and the degraded state, without the
// offline flag, the agents or the relays.
type diagnosticsOnlyDocument struct {
	Format              int             `json:"format"`
	Service             string          `json:"service"`
	Level               string          `json:"level,omitempty"`
	State               string          `json:"state"`
	Version             string          `json:"version"`
	Alias               string          `json:"alias"`
	Fingerprint         string          `json:"fingerprint,omitempty"`
	AdvertisedAddresses []statusAddress `json:"advertised_addresses"`
	Degraded            *statusDegraded `json:"degraded"`
}

// statusAddress is one advertised address.
type statusAddress struct {
	Kind string `json:"kind"`
	Addr string `json:"addr"`
}

// statusDegraded is the degraded state of a Broker.
type statusDegraded struct {
	Level  string `json:"level"`
	Reason string `json:"reason"`
	Fix    string `json:"fix"`
}

// statusAgent is one registered agent, with the values the text shows. Status
// is left out when the Broker does not report one, and PreviousName appears
// only when the agent has one.
type statusAgent struct {
	Address      string   `json:"address"`
	Account      string   `json:"account"`
	Status       string   `json:"status,omitempty"`
	Topics       []string `json:"topics"`
	PreviousName string   `json:"previous_name,omitempty"`
}

// statusRelay is one configured relay. Proxy is the host:port of the HTTP
// proxy the relay is reached through, left out when the connection is direct.
// The relay-user members are pointers so they are left out until the relay has
// answered, and are present with a zero value once it has.
type statusRelay struct {
	Name            string  `json:"name"`
	Address         string  `json:"address"`
	State           string  `json:"state"`
	Detail          string  `json:"detail"`
	Proxy           string  `json:"proxy,omitempty"`
	User            *string `json:"user,omitempty"`
	Connections     *int64  `json:"connections,omitempty"`
	ConnectionLimit *int64  `json:"connection_limit,omitempty"`
	BytesSent       *int64  `json:"bytes_sent,omitempty"`
	Notice          string  `json:"notice"`
}

// writeStatusDocument writes the status command's JSON document for resp, the
// reply of a Broker that answered. It is the --json form of WriteStatus.
func writeStatusDocument(w io.Writer, level localpb.ServiceLevel, resp *localpb.StatusResponse) error {
	if resp == nil {
		resp = &localpb.StatusResponse{}
	}
	if resp.GetDegraded().GetLevel() == localpb.DegradedLevel_DEGRADED_LEVEL_DIAGNOSTICS_ONLY {
		return WriteJSON(w, diagnosticsOnlyDocument{
			Format:              statusDocumentFormat,
			Service:             statusServiceBroker,
			Level:               levelName(level),
			State:               statusStateRunning,
			Version:             resp.GetCurrentVersion(),
			Alias:               resp.GetAlias(),
			Fingerprint:         fingerprintHex(resp.GetFingerprint()),
			AdvertisedAddresses: statusAddresses(resp.GetAdvertisedAddresses()),
			Degraded:            statusDegradedState(resp.GetDegraded()),
		})
	}
	return WriteJSON(w, statusDocument{
		Format:              statusDocumentFormat,
		Service:             statusServiceBroker,
		Level:               levelName(level),
		State:               statusStateRunning,
		Version:             resp.GetCurrentVersion(),
		Alias:               resp.GetAlias(),
		Fingerprint:         fingerprintHex(resp.GetFingerprint()),
		AdvertisedAddresses: statusAddresses(resp.GetAdvertisedAddresses()),
		Offline:             resp.GetOffline(),
		Degraded:            statusDegradedState(resp.GetDegraded()),
		Agents:              statusAgents(resp),
		Relays:              statusRelays(resp.GetRelays()),
		ObsoleteKeys:        statusObsoleteKeys(resp.GetObsoleteKeys()),
		FileSecurityEvents:  statusFileSecurity(resp.GetFileSecurityEvents()),
		AvailableVersion:    resp.GetAvailableVersion(),
	})
}

// statusFileSecurity renders the file security count, or nil while the Broker
// reports none.
func statusFileSecurity(events *localpb.FileSecurityEvents) *statusFileSecurityEvents {
	if events == nil {
		return nil
	}
	return &statusFileSecurityEvents{
		Count: events.GetCount(),
		Since: auditJSONTime(events.GetSince()),
	}
}

// statusObsoleteKeys returns the ignored key names, an empty list rather than
// null when the Broker ignores none.
func statusObsoleteKeys(keys []string) []string {
	if keys == nil {
		return []string{}
	}
	return keys
}

func statusAddresses(addresses []*localpb.AdvertisedAddress) []statusAddress {
	out := make([]statusAddress, 0, len(addresses))
	for _, a := range addresses {
		if a == nil {
			continue
		}
		out = append(out, statusAddress{Kind: a.GetKind(), Addr: a.GetAddr()})
	}
	return out
}

// statusDegradedState renders the degraded state, or nil while the Broker runs
// normally.
func statusDegradedState(degraded *localpb.DegradedState) *statusDegraded {
	if degraded == nil {
		return nil
	}
	return &statusDegraded{
		Level:  degradedLevelJSON(degraded.GetLevel()),
		Reason: degraded.GetReason(),
		Fix:    degraded.GetFix(),
	}
}

// statusAgents renders the agents in the order the text lists them, each topic
// list sorted and empty rather than null.
func statusAgents(resp *localpb.StatusResponse) []statusAgent {
	agents := statusEntries(resp)
	out := make([]statusAgent, 0, len(agents))
	for _, a := range agents {
		topics := sortedTopics(a.GetTopics())
		if topics == nil {
			topics = []string{}
		}
		out = append(out, statusAgent{
			Address:      a.GetAddress(),
			Account:      a.GetAccount(),
			Status:       agentStatusJSON(a.GetStatus()),
			Topics:       topics,
			PreviousName: a.GetPreviousName(),
		})
	}
	return out
}

func statusRelays(relays []*localpb.RelayInfo) []statusRelay {
	out := make([]statusRelay, 0, len(relays))
	for _, r := range relays {
		if r == nil {
			continue
		}
		entry := statusRelay{
			Name:    r.GetName(),
			Address: canonicalRelayAddress(r.GetAddress()),
			State:   relayStateJSON(r.GetState()),
			Detail:  r.GetDetail(),
			Proxy:   r.GetProxy(),
			Notice:  r.GetNotice(),
		}
		if user := r.GetRelayUser(); user != nil {
			name := user.GetName()
			connections := user.GetUsage().GetRelayedConnections()
			limit := user.GetLimits().GetRelayedConnections()
			bytesSent := user.GetUsage().GetBytesSent()
			entry.User = &name
			entry.Connections = &connections
			entry.ConnectionLimit = &limit
			entry.BytesSent = &bytesSent
		}
		out = append(out, entry)
	}
	return out
}

// agentStatusJSON is an agent's status member: the lowercase name of a known
// value, the decimal number of an unknown one, and empty for a value the
// Broker did not report, which the document then leaves out.
func agentStatusJSON(v localpb.AgentStatus) string {
	if v == localpb.AgentStatus_AGENT_STATUS_UNSPECIFIED {
		return ""
	}
	return agentStatusName(v)
}

// relayStateJSON is a relay's state member: the word for a value the
// requirement lists, "unspecified" for the unset value, and the decimal number
// of a value outside the enum.
func relayStateJSON(v localpb.RelayState) string {
	if v == localpb.RelayState_RELAY_STATE_UNSPECIFIED {
		return "unspecified"
	}
	if name := localpb.RelayStateName(v); name != "unspecified" {
		return name
	}
	return strconv.Itoa(int(v))
}

// degradedLevelJSON is the degraded level member: `local_only` or
// `diagnostics_only`, and the decimal number of any other value.
func degradedLevelJSON(v localpb.DegradedLevel) string {
	switch v {
	case localpb.DegradedLevel_DEGRADED_LEVEL_LOCAL_ONLY:
		return "local_only"
	case localpb.DegradedLevel_DEGRADED_LEVEL_DIAGNOSTICS_ONLY:
		return "diagnostics_only"
	default:
		return strconv.Itoa(int(v))
	}
}

// canonicalRelayAddress returns the canonical spelling of a relay address,
// which keeps its port, or the address unchanged when it does not parse.
func canonicalRelayAddress(address string) string {
	if canonical, err := relayaddr.Canonical(address); err == nil {
		return canonical
	}
	return address
}
