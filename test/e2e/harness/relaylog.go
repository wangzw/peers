package harness

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"
)

const (
	relayEventConnClosed = "relay: connection closed"
	relayEventUnauth     = "relay: unauthenticated connections"
)

// RelayStatus is the relay's status record, decoded from design-relay
// "Status Record File". Unknown fields are ignored.
type RelayStatus struct {
	PID                       int
	Version                   string
	AvailableVersion          string
	Level                     string
	StartedAt                 time.Time
	UpdatedAt                 time.Time
	Listen                    string
	Address                   string
	TLS                       string
	SelfSignedNotAfter        time.Time
	ProtocolVersions          []int
	Users                     int
	Keys                      int
	UsersDigest               string
	UsersWatch                string
	UsersWatchFailedSince     time.Time
	UsersCheckedAt            time.Time
	UsersError                string
	ConfigError               string
	PendingRestart            []string
	ObsoleteKeys              []string
	Connections               int
	Unauthenticated           int
	Evictions                 int
	Registrations             int
	PendingDials              int
	RelayedConnections        int
	MaxRelayedConnections     int
	ThrottledConnections      int
	RelayThrottledConnections int
	BytesForwarded            int64
	Memory                    RelayMemory
	Warnings                  []RelayWarning
	Usage                     []RelayUsageRecord
}

// RelayMemory is the status record's memory object.
type RelayMemory struct {
	Available            int64
	Source               string
	Required             int64
	Share                int
	PerRelayedConnection int64
}

// RelayWarning is one entry of the status record's warnings array.
type RelayWarning struct {
	Code    string
	Message string
}

// RelayUsageRecord is one relay user's usage entry in the status record.
type RelayUsageRecord struct {
	User                     string
	Registrations            int
	RelayedConnections       int
	ControlConnections       int
	BytesSent                int64
	RelayedConnectionsOpened int64
	ThrottledMS              int64
	Since                    time.Time
	QuotaUsed                int64
	QuotaResetsAt            time.Time
}

// ParseRelayStatus decodes one status record JSON object. pid, version, level
// and updated_at are required; a missing or mistyped one is an error naming
// the field. A time is an RFC 3339 string. Unknown fields are ignored.
func ParseRelayStatus(data []byte) (RelayStatus, error) {
	fields, err := relayObjectFields(data)
	if err != nil {
		return RelayStatus{}, fmt.Errorf("relay status: %w", err)
	}
	var status RelayStatus
	if status.PID, err = relayInt(fields, "pid", true); err != nil {
		return RelayStatus{}, relayStatusError(err)
	}
	if status.Version, err = relayString(fields, "version", true); err != nil {
		return RelayStatus{}, relayStatusError(err)
	}
	if status.Level, err = relayString(fields, "level", true); err != nil {
		return RelayStatus{}, relayStatusError(err)
	}
	if status.UpdatedAt, err = relayTime(fields, "updated_at", true); err != nil {
		return RelayStatus{}, relayStatusError(err)
	}
	if status.AvailableVersion, err = relayString(fields, "available_version", false); err != nil {
		return RelayStatus{}, relayStatusError(err)
	}
	if status.StartedAt, err = relayTime(fields, "started_at", false); err != nil {
		return RelayStatus{}, relayStatusError(err)
	}
	if status.Listen, err = relayString(fields, "listen", false); err != nil {
		return RelayStatus{}, relayStatusError(err)
	}
	if status.Users, err = relayInt(fields, "users", false); err != nil {
		return RelayStatus{}, relayStatusError(err)
	}
	if status.Keys, err = relayInt(fields, "keys", false); err != nil {
		return RelayStatus{}, relayStatusError(err)
	}
	if status.UsersWatch, err = relayString(fields, "users_watch", false); err != nil {
		return RelayStatus{}, relayStatusError(err)
	}
	if status.UsersWatchFailedSince, err = relayTime(fields, "users_watch_failed_since", false); err != nil {
		return RelayStatus{}, relayStatusError(err)
	}
	if status.Registrations, err = relayInt(fields, "registrations", false); err != nil {
		return RelayStatus{}, relayStatusError(err)
	}
	if status.RelayedConnections, err = relayInt(fields, "relayed_connections", false); err != nil {
		return RelayStatus{}, relayStatusError(err)
	}
	if status.ThrottledConnections, err = relayInt(fields, "throttled_connections", false); err != nil {
		return RelayStatus{}, relayStatusError(err)
	}
	return status, nil
}

// RelayConnRecord is one authenticated leg or relayed connection from the
// relay's connection log, decoded from design-relay "Connection Log". Fields
// holds the whole log object.
type RelayConnRecord struct {
	Time                                   time.Time
	Kind, User, KeyID, PeerUser, PeerKeyID string
	RendezvousID, Source, TargetSource     string
	DialID, Endpoint, Code, Limit, Cause   string
	CloseReason                            string
	BytesUp, BytesDown                     int64
	Duration, Throttled                    time.Duration
	Count                                  int
	Fields                                 map[string]any
}

// RelayUnauthRecord is one summary of legs that never presented a valid key.
type RelayUnauthRecord struct {
	Time                time.Time
	Source              string
	Count               int
	Sources             int
	Reasons             map[string]int
	UntrustedForwarding int
}

// ParseRelayConnLog reads the relay's run log into its connection records and
// unauthenticated-leg summaries, in line order. A line that is not a JSON
// object, or an object of another event, is skipped. In a matching record a
// missing kind or close_reason, or a field of another type, is an error naming
// the line number. A duration is a JSON number of nanoseconds or a Go duration
// string.
func ParseRelayConnLog(data []byte) ([]RelayConnRecord, []RelayUnauthRecord, error) {
	var records []RelayConnRecord
	var unauth []RelayUnauthRecord
	for index, line := range strings.Split(string(data), "\n") {
		text := strings.TrimSpace(line)
		if text == "" {
			continue
		}
		var fields map[string]json.RawMessage
		if err := json.Unmarshal([]byte(text), &fields); err != nil || fields == nil {
			continue
		}
		event, err := relayString(fields, "event", false)
		if err != nil {
			continue
		}
		switch event {
		case relayEventConnClosed:
			record, err := parseRelayConnRecord(fields, []byte(text))
			if err != nil {
				return nil, nil, fmt.Errorf("relay connection log: line %d: %w", index+1, err)
			}
			records = append(records, record)
		case relayEventUnauth:
			record, err := parseRelayUnauthRecord(fields)
			if err != nil {
				return nil, nil, fmt.Errorf("relay connection log: line %d: %w", index+1, err)
			}
			unauth = append(unauth, record)
		}
	}
	return records, unauth, nil
}

func parseRelayConnRecord(fields map[string]json.RawMessage, line []byte) (RelayConnRecord, error) {
	var record RelayConnRecord
	var err error
	if record.Kind, err = relayString(fields, "kind", true); err != nil {
		return record, err
	}
	if record.CloseReason, err = relayString(fields, "close_reason", true); err != nil {
		return record, err
	}
	if record.Time, err = relayTime(fields, "time", false); err != nil {
		return record, err
	}
	if record.User, err = relayString(fields, "user", false); err != nil {
		return record, err
	}
	if record.KeyID, err = relayString(fields, "key_id", false); err != nil {
		return record, err
	}
	if record.PeerUser, err = relayString(fields, "peer_user", false); err != nil {
		return record, err
	}
	if record.PeerKeyID, err = relayString(fields, "peer_key_id", false); err != nil {
		return record, err
	}
	if record.RendezvousID, err = relayString(fields, "rendezvous_id", false); err != nil {
		return record, err
	}
	if record.Source, err = relayString(fields, "source", false); err != nil {
		return record, err
	}
	if record.BytesUp, err = relayInt64(fields, "bytes_up"); err != nil {
		return record, err
	}
	if record.BytesDown, err = relayInt64(fields, "bytes_down"); err != nil {
		return record, err
	}
	if record.Duration, err = relayDuration(fields, "duration"); err != nil {
		return record, err
	}
	if record.Throttled, err = relayDuration(fields, "throttled"); err != nil {
		return record, err
	}
	if err := json.Unmarshal(line, &record.Fields); err != nil {
		return record, fmt.Errorf("decoding the record: %w", err)
	}
	return record, nil
}

func parseRelayUnauthRecord(fields map[string]json.RawMessage) (RelayUnauthRecord, error) {
	var record RelayUnauthRecord
	var err error
	if record.Time, err = relayTime(fields, "time", false); err != nil {
		return record, err
	}
	if record.Source, err = relayString(fields, "source", false); err != nil {
		return record, err
	}
	if record.Count, err = relayInt(fields, "count", false); err != nil {
		return record, err
	}
	return record, nil
}

func relayStatusError(err error) error {
	return fmt.Errorf("relay status: %w", err)
}

func relayObjectFields(data []byte) (map[string]json.RawMessage, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		return nil, fmt.Errorf("not a JSON object: %w", err)
	}
	if fields == nil {
		return nil, fmt.Errorf("not a JSON object")
	}
	return fields, nil
}

func relayMissing(fields map[string]json.RawMessage, name string) bool {
	raw, ok := fields[name]
	return !ok || bytes.Equal(bytes.TrimSpace(raw), []byte("null"))
}

func relayString(fields map[string]json.RawMessage, name string, required bool) (string, error) {
	if relayMissing(fields, name) {
		if required {
			return "", fmt.Errorf("field %q is missing", name)
		}
		return "", nil
	}
	var value string
	if err := json.Unmarshal(fields[name], &value); err != nil {
		return "", fmt.Errorf("field %q is not a string: %w", name, err)
	}
	return value, nil
}

func relayInt(fields map[string]json.RawMessage, name string, required bool) (int, error) {
	if relayMissing(fields, name) {
		if required {
			return 0, fmt.Errorf("field %q is missing", name)
		}
		return 0, nil
	}
	var value int64
	if err := json.Unmarshal(fields[name], &value); err != nil {
		return 0, fmt.Errorf("field %q is not an integer: %w", name, err)
	}
	return int(value), nil
}

func relayInt64(fields map[string]json.RawMessage, name string) (int64, error) {
	if relayMissing(fields, name) {
		return 0, nil
	}
	var value int64
	if err := json.Unmarshal(fields[name], &value); err != nil {
		return 0, fmt.Errorf("field %q is not an integer: %w", name, err)
	}
	return value, nil
}

func relayTime(fields map[string]json.RawMessage, name string, required bool) (time.Time, error) {
	if relayMissing(fields, name) {
		if required {
			return time.Time{}, fmt.Errorf("field %q is missing", name)
		}
		return time.Time{}, nil
	}
	var text string
	if err := json.Unmarshal(fields[name], &text); err != nil {
		return time.Time{}, fmt.Errorf("field %q is not an RFC 3339 time: %w", name, err)
	}
	value, err := time.Parse(time.RFC3339, text)
	if err != nil {
		return time.Time{}, fmt.Errorf("field %q is not an RFC 3339 time: %w", name, err)
	}
	return value, nil
}

func relayDuration(fields map[string]json.RawMessage, name string) (time.Duration, error) {
	if relayMissing(fields, name) {
		return 0, nil
	}
	raw := bytes.TrimSpace(fields[name])
	if len(raw) > 0 && raw[0] == '"' {
		var text string
		if err := json.Unmarshal(raw, &text); err != nil {
			return 0, fmt.Errorf("field %q is not a duration: %w", name, err)
		}
		value, err := time.ParseDuration(text)
		if err != nil {
			return 0, fmt.Errorf("field %q is not a duration: %w", name, err)
		}
		return value, nil
	}
	var number json.Number
	if err := json.Unmarshal(raw, &number); err != nil {
		return 0, fmt.Errorf("field %q is not a duration: %w", name, err)
	}
	nanos, err := strconv.ParseInt(number.String(), 10, 64)
	if err != nil {
		return 0, fmt.Errorf("field %q is not a duration: %w", name, err)
	}
	return time.Duration(nanos), nil
}
