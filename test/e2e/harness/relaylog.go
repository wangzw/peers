package harness

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// Messages of the relay's version 2 connection log, as design-relay
// "Connection Log" writes them in the event field.
const (
	relayEventRelayedClosed      = "relay: relayed connection closed"
	relayEventDialFailed         = "relay: dial failed"
	relayEventRegistrationClosed = "relay: registration closed"
	relayEventRequestRefused     = "relay: request refused"
	relayEventRefusalsSuppressed = "relay: request refusals suppressed"
	relayEventUsage              = "relay: usage"
	relayEventRelayUsage         = "relay: relay usage"
	relayEventUnauth             = "relay: unauthenticated connections"
)

// Kinds ParseRelayConnLog reports in RelayConnRecord.Kind, one per message.
const (
	relayKindRelayed            = "relayed"
	relayKindDialFailed         = "dial_failed"
	relayKindRegistration       = "registration"
	relayKindRefused            = "refused"
	relayKindRefusalsSuppressed = "refusals_suppressed"
	relayKindUsage              = "usage"
	relayKindRelayUsage         = "relay_usage"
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
	DataDir                   string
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
	Quota                    int64
	QuotaUsed                int64
	QuotaResetsAt            time.Time
}

// ParseRelayStatus decodes one version 2 status record JSON object. pid,
// version, level and updated_at are required; a missing or mistyped one is an
// error naming the field. A missing optional field reads as its zero value, and
// a field of another type is an error naming it. A time is an RFC 3339 string.
// Unknown fields are ignored.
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
	if status.DataDir, err = relayString(fields, "data_dir", false); err != nil {
		return RelayStatus{}, relayStatusError(err)
	}
	if status.Address, err = relayString(fields, "address", false); err != nil {
		return RelayStatus{}, relayStatusError(err)
	}
	if status.TLS, err = relayString(fields, "tls", false); err != nil {
		return RelayStatus{}, relayStatusError(err)
	}
	if status.SelfSignedNotAfter, err = relayTime(fields, "self_signed_not_after", false); err != nil {
		return RelayStatus{}, relayStatusError(err)
	}
	if status.ProtocolVersions, err = relayIntSlice(fields, "protocol_versions"); err != nil {
		return RelayStatus{}, relayStatusError(err)
	}
	if status.Users, err = relayInt(fields, "users", false); err != nil {
		return RelayStatus{}, relayStatusError(err)
	}
	if status.Keys, err = relayInt(fields, "keys", false); err != nil {
		return RelayStatus{}, relayStatusError(err)
	}
	if status.UsersDigest, err = relayString(fields, "users_digest", false); err != nil {
		return RelayStatus{}, relayStatusError(err)
	}
	if status.UsersWatch, err = relayString(fields, "users_watch", false); err != nil {
		return RelayStatus{}, relayStatusError(err)
	}
	if status.UsersWatchFailedSince, err = relayTime(fields, "users_watch_failed_since", false); err != nil {
		return RelayStatus{}, relayStatusError(err)
	}
	if status.UsersCheckedAt, err = relayTime(fields, "users_checked_at", false); err != nil {
		return RelayStatus{}, relayStatusError(err)
	}
	if status.UsersError, err = relayString(fields, "users_error", false); err != nil {
		return RelayStatus{}, relayStatusError(err)
	}
	if status.ConfigError, err = relayString(fields, "config_error", false); err != nil {
		return RelayStatus{}, relayStatusError(err)
	}
	if status.PendingRestart, err = relayStringSlice(fields, "pending_restart"); err != nil {
		return RelayStatus{}, relayStatusError(err)
	}
	if status.ObsoleteKeys, err = relayStringSlice(fields, "obsolete_keys"); err != nil {
		return RelayStatus{}, relayStatusError(err)
	}
	if status.Connections, err = relayInt(fields, "connections", false); err != nil {
		return RelayStatus{}, relayStatusError(err)
	}
	if status.Unauthenticated, err = relayInt(fields, "unauthenticated", false); err != nil {
		return RelayStatus{}, relayStatusError(err)
	}
	if status.Evictions, err = relayInt(fields, "evictions", false); err != nil {
		return RelayStatus{}, relayStatusError(err)
	}
	if status.Registrations, err = relayInt(fields, "registrations", false); err != nil {
		return RelayStatus{}, relayStatusError(err)
	}
	if status.PendingDials, err = relayInt(fields, "pending_dials", false); err != nil {
		return RelayStatus{}, relayStatusError(err)
	}
	if status.RelayedConnections, err = relayInt(fields, "relayed_connections", false); err != nil {
		return RelayStatus{}, relayStatusError(err)
	}
	if status.MaxRelayedConnections, err = relayInt(fields, "max_relayed_connections", false); err != nil {
		return RelayStatus{}, relayStatusError(err)
	}
	if status.ThrottledConnections, err = relayInt(fields, "throttled_connections", false); err != nil {
		return RelayStatus{}, relayStatusError(err)
	}
	if status.RelayThrottledConnections, err = relayInt(fields, "relay_throttled_connections", false); err != nil {
		return RelayStatus{}, relayStatusError(err)
	}
	if status.BytesForwarded, err = relayInt64(fields, "bytes_forwarded"); err != nil {
		return RelayStatus{}, relayStatusError(err)
	}
	if status.Memory, err = relayMemory(fields, "memory"); err != nil {
		return RelayStatus{}, relayStatusError(err)
	}
	if status.Warnings, err = relayWarnings(fields, "warnings"); err != nil {
		return RelayStatus{}, relayStatusError(err)
	}
	if status.Usage, err = relayUsageRecords(fields, "usage"); err != nil {
		return RelayStatus{}, relayStatusError(err)
	}
	return status, nil
}

// RelayConnRecord is one connection log line, decoded from design-relay
// "Connection Log". Fields holds the whole log object.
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

// ParseRelayConnLog reads the relay's version 2 run log into its connection
// records and unauthenticated-leg summaries, in line order. Each message of
// design-relay "Connection Log" yields a record of its kind; a line that is not
// a JSON object, or a line of another event, is skipped. A field of another
// type is an error naming the line number. A duration is a JSON number of
// nanoseconds or a Go duration string.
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
		case relayEventRelayedClosed, relayEventDialFailed, relayEventRegistrationClosed,
			relayEventRequestRefused, relayEventRefusalsSuppressed, relayEventUsage, relayEventRelayUsage:
			record, err := parseRelayConnRecord(event, fields, []byte(text))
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

func parseRelayConnRecord(event string, fields map[string]json.RawMessage, line []byte) (RelayConnRecord, error) {
	record := RelayConnRecord{Kind: relayKind(event)}
	var err error
	if record.Time, err = relayTime(fields, "time", false); err != nil {
		return record, err
	}
	if record.DialID, err = relayString(fields, "dial_id", false); err != nil {
		return record, err
	}
	if record.User, err = relayFirstString(fields, "dialer_user", "user"); err != nil {
		return record, err
	}
	if record.KeyID, err = relayFirstString(fields, "dialer_key_id", "key_id"); err != nil {
		return record, err
	}
	if record.PeerUser, err = relayString(fields, "target_user", false); err != nil {
		return record, err
	}
	if record.PeerKeyID, err = relayString(fields, "target_key_id", false); err != nil {
		return record, err
	}
	if record.RendezvousID, err = relayString(fields, "rendezvous_id", false); err != nil {
		return record, err
	}
	if record.Source, err = relayFirstString(fields, "dialer_client", "client"); err != nil {
		return record, err
	}
	if record.TargetSource, err = relayString(fields, "target_client", false); err != nil {
		return record, err
	}
	if record.Endpoint, err = relayString(fields, "endpoint", false); err != nil {
		return record, err
	}
	if record.Code, err = relayString(fields, "code", false); err != nil {
		return record, err
	}
	if record.Limit, err = relayString(fields, "limit", false); err != nil {
		return record, err
	}
	if record.Cause, err = relayString(fields, "cause", false); err != nil {
		return record, err
	}
	if record.CloseReason, err = relayString(fields, "close_reason", false); err != nil {
		return record, err
	}
	if record.BytesUp, err = relayInt64(fields, "bytes_from_dialer"); err != nil {
		return record, err
	}
	if record.BytesDown, err = relayInt64(fields, "bytes_from_target"); err != nil {
		return record, err
	}
	if record.Duration, err = relayDuration(fields, "duration"); err != nil {
		return record, err
	}
	if record.Throttled, err = relayDuration(fields, "throttled"); err != nil {
		return record, err
	}
	if record.Count, err = relayInt(fields, "count", false); err != nil {
		return record, err
	}
	if err := json.Unmarshal(line, &record.Fields); err != nil {
		return record, fmt.Errorf("decoding the record: %w", err)
	}
	return record, nil
}

// relayKind returns the record kind the message names.
func relayKind(event string) string {
	switch event {
	case relayEventRelayedClosed:
		return relayKindRelayed
	case relayEventDialFailed:
		return relayKindDialFailed
	case relayEventRegistrationClosed:
		return relayKindRegistration
	case relayEventRequestRefused:
		return relayKindRefused
	case relayEventRefusalsSuppressed:
		return relayKindRefusalsSuppressed
	case relayEventUsage:
		return relayKindUsage
	case relayEventRelayUsage:
		return relayKindRelayUsage
	}
	return ""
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
	if record.Sources, err = relayInt(fields, "sources", false); err != nil {
		return record, err
	}
	if record.UntrustedForwarding, err = relayInt(fields, "untrusted_forwarding", false); err != nil {
		return record, err
	}
	if record.Reasons, err = relayReasonCounts(fields); err != nil {
		return record, err
	}
	return record, nil
}

// relayReasonCounts returns the non-zero reason counts of design-relay
// "Reason counts on the unauthenticated line".
func relayReasonCounts(fields map[string]json.RawMessage) (map[string]int, error) {
	reasons := []string{
		"evicted", "refused_at_accept", "deadline", "peer_closed", "source_limit",
		"relay_full", "tls_alert", "tls_relay_v1", "tls_failed", "not_http",
		"bad_request", "key_missing", "key_unknown", "token_invalid",
	}
	counts := make(map[string]int)
	for _, reason := range reasons {
		count, err := relayInt(fields, reason, false)
		if err != nil {
			return nil, err
		}
		if count != 0 {
			counts[reason] = count
		}
	}
	if len(counts) == 0 {
		return nil, nil
	}
	return counts, nil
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

// relayFirstString reads the first name present, so a message names the same
// concept under different fields (dialer_user or user, and so on).
func relayFirstString(fields map[string]json.RawMessage, names ...string) (string, error) {
	for _, name := range names {
		if !relayMissing(fields, name) {
			return relayString(fields, name, false)
		}
	}
	return "", nil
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

func relayStringSlice(fields map[string]json.RawMessage, name string) ([]string, error) {
	if relayMissing(fields, name) {
		return nil, nil
	}
	var values []string
	if err := json.Unmarshal(fields[name], &values); err != nil {
		return nil, fmt.Errorf("field %q is not a list of strings: %w", name, err)
	}
	return values, nil
}

func relayIntSlice(fields map[string]json.RawMessage, name string) ([]int, error) {
	if relayMissing(fields, name) {
		return nil, nil
	}
	var values []int
	if err := json.Unmarshal(fields[name], &values); err != nil {
		return nil, fmt.Errorf("field %q is not a list of integers: %w", name, err)
	}
	return values, nil
}

func relayMemory(fields map[string]json.RawMessage, name string) (RelayMemory, error) {
	var memory RelayMemory
	if relayMissing(fields, name) {
		return memory, nil
	}
	inner, err := relayNestedObject(fields, name)
	if err != nil {
		return RelayMemory{}, err
	}
	if memory.Available, err = relayInt64(inner, "available"); err != nil {
		return RelayMemory{}, relayNestedError(name, err)
	}
	if memory.Source, err = relayString(inner, "source", false); err != nil {
		return RelayMemory{}, relayNestedError(name, err)
	}
	if memory.Required, err = relayInt64(inner, "required"); err != nil {
		return RelayMemory{}, relayNestedError(name, err)
	}
	if memory.Share, err = relayInt(inner, "share", false); err != nil {
		return RelayMemory{}, relayNestedError(name, err)
	}
	if memory.PerRelayedConnection, err = relayInt64(inner, "per_relayed_connection"); err != nil {
		return RelayMemory{}, relayNestedError(name, err)
	}
	return memory, nil
}

func relayWarnings(fields map[string]json.RawMessage, name string) ([]RelayWarning, error) {
	if relayMissing(fields, name) {
		return nil, nil
	}
	var entries []map[string]json.RawMessage
	if err := json.Unmarshal(fields[name], &entries); err != nil {
		return nil, fmt.Errorf("field %q is not a list of objects: %w", name, err)
	}
	var warnings []RelayWarning
	for index, entry := range entries {
		var warning RelayWarning
		var err error
		if warning.Code, err = relayString(entry, "code", true); err != nil {
			return nil, fmt.Errorf("field %q entry %d: %w", name, index, err)
		}
		if warning.Message, err = relayString(entry, "message", true); err != nil {
			return nil, fmt.Errorf("field %q entry %d: %w", name, index, err)
		}
		warnings = append(warnings, warning)
	}
	return warnings, nil
}

func relayUsageRecords(fields map[string]json.RawMessage, name string) ([]RelayUsageRecord, error) {
	if relayMissing(fields, name) {
		return nil, nil
	}
	var entries []map[string]json.RawMessage
	if err := json.Unmarshal(fields[name], &entries); err != nil {
		return nil, fmt.Errorf("field %q is not a list of objects: %w", name, err)
	}
	var usage []RelayUsageRecord
	for index, entry := range entries {
		var record RelayUsageRecord
		var err error
		if record.User, err = relayString(entry, "user", true); err != nil {
			return nil, fmt.Errorf("field %q entry %d: %w", name, index, err)
		}
		if record.Registrations, err = relayInt(entry, "registrations", false); err != nil {
			return nil, fmt.Errorf("field %q entry %d: %w", name, index, err)
		}
		if record.RelayedConnections, err = relayInt(entry, "relayed_connections", false); err != nil {
			return nil, fmt.Errorf("field %q entry %d: %w", name, index, err)
		}
		if record.ControlConnections, err = relayInt(entry, "control_connections", false); err != nil {
			return nil, fmt.Errorf("field %q entry %d: %w", name, index, err)
		}
		if record.BytesSent, err = relayInt64(entry, "bytes_sent"); err != nil {
			return nil, fmt.Errorf("field %q entry %d: %w", name, index, err)
		}
		if record.RelayedConnectionsOpened, err = relayInt64(entry, "relayed_connections_opened"); err != nil {
			return nil, fmt.Errorf("field %q entry %d: %w", name, index, err)
		}
		if record.ThrottledMS, err = relayInt64(entry, "throttled_ms"); err != nil {
			return nil, fmt.Errorf("field %q entry %d: %w", name, index, err)
		}
		if record.Since, err = relayTime(entry, "since", false); err != nil {
			return nil, fmt.Errorf("field %q entry %d: %w", name, index, err)
		}
		if record.Quota, err = relayInt64(entry, "quota"); err != nil {
			return nil, fmt.Errorf("field %q entry %d: %w", name, index, err)
		}
		if record.QuotaUsed, err = relayInt64(entry, "quota_used"); err != nil {
			return nil, fmt.Errorf("field %q entry %d: %w", name, index, err)
		}
		if record.QuotaResetsAt, err = relayTime(entry, "quota_resets_at", false); err != nil {
			return nil, fmt.Errorf("field %q entry %d: %w", name, index, err)
		}
		usage = append(usage, record)
	}
	return usage, nil
}

func relayNestedObject(fields map[string]json.RawMessage, name string) (map[string]json.RawMessage, error) {
	var inner map[string]json.RawMessage
	if err := json.Unmarshal(fields[name], &inner); err != nil {
		return nil, fmt.Errorf("field %q is not an object: %w", name, err)
	}
	if inner == nil {
		return nil, fmt.Errorf("field %q is not an object", name)
	}
	return inner, nil
}

func relayNestedError(name string, err error) error {
	return fmt.Errorf("field %q: %w", name, err)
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
