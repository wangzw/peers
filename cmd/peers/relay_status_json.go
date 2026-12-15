package main

import (
	"io"

	"github.com/wangzw/peers/internal/mcpserver/termcmd"
	"github.com/wangzw/peers/internal/service"
	"github.com/wangzw/peers/pkg/relay/relayaddr"
)

// relayStatusFormat is the "format" member every --json document carries.
const relayStatusFormat = 1

// relayStatusServiceName is the "service" member of the relay status document.
const relayStatusServiceName = "relay"

// The "state" words of the relay status document, one per RelayCondition.
const (
	relayStateRunning          = "running"
	relayStateHolding          = "holding"
	relayStateStarting         = "starting"
	relayStateRecordUnreadable = "record_unreadable"
	relayStateNotRunning       = "not_running"
	relayStateNotInstalled     = "not_installed"
)

// relayStatusDocument is the document peers-relay status --json
// writes. The "record" member appears only while a status record describes the
// relay.
type relayStatusDocument struct {
	Format  int                  `json:"format"`
	Service string               `json:"service"`
	Level   string               `json:"level"`
	State   string               `json:"state"`
	PID     *int                 `json:"pid,omitempty"`
	Stale   *bool                `json:"stale,omitempty"`
	Detail  string               `json:"detail,omitempty"`
	Record  *relayRecordDocument `json:"record,omitempty"`
}

// relayRecordDocument mirrors the relay's status record fields the text form
// shows, and the record's obsolete keys and adoption errors, which the text
// leaves out. Members are named as the status record file names them. The
// fields that belong only to a serving relay are left out for a holding one, as
// the text does.
type relayRecordDocument struct {
	PID                       int                         `json:"pid"`
	Version                   string                      `json:"version"`
	AvailableVersion          string                      `json:"available_version,omitempty"`
	StartedAt                 string                      `json:"started_at"`
	UpdatedAt                 string                      `json:"updated_at"`
	Listen                    string                      `json:"listen,omitempty"`
	DataDir                   string                      `json:"data_dir,omitempty"`
	Address                   string                      `json:"address,omitempty"`
	TLS                       string                      `json:"tls,omitempty"`
	SelfSignedNotAfter        string                      `json:"self_signed_not_after,omitempty"`
	PendingRestart            []string                    `json:"pending_restart,omitempty"`
	ObsoleteKeys              []string                    `json:"obsolete_keys"`
	ConfigError               string                      `json:"config_error"`
	UsersError                string                      `json:"users_error"`
	Users                     *int                        `json:"users,omitempty"`
	Keys                      *int                        `json:"keys,omitempty"`
	ConfigDigest              string                      `json:"config_digest,omitempty"`
	Connections               *int                        `json:"connections,omitempty"`
	Unauthenticated           *int                        `json:"unauthenticated,omitempty"`
	Evictions                 *int                        `json:"evictions,omitempty"`
	Registrations             *int                        `json:"registrations,omitempty"`
	PendingDials              *int                        `json:"pending_dials,omitempty"`
	RelayedConnections        *int                        `json:"relayed_connections,omitempty"`
	MaxRelayedConnections     *int                        `json:"max_relayed_connections,omitempty"`
	ThrottledConnections      *int                        `json:"throttled_connections,omitempty"`
	RelayThrottledConnections *int                        `json:"relay_throttled_connections,omitempty"`
	BytesForwarded            *int64                      `json:"bytes_forwarded,omitempty"`
	Memory                    *relayMemoryDocument        `json:"memory,omitempty"`
	Usage                     *[]relayStatusUsageDocument `json:"usage,omitempty"`
	Warnings                  []relayWarningDocument      `json:"warnings"`
}

// relayMemoryDocument mirrors the memory object of the status record, carrying
// only the field the text shows: the bytes one relayed connection holds.
type relayMemoryDocument struct {
	PerRelayedConnection int64 `json:"per_relayed_connection"`
}

// relayStatusUsageDocument mirrors one relay user's usage record.
type relayStatusUsageDocument struct {
	User                     string  `json:"user"`
	Registrations            int     `json:"registrations"`
	RelayedConnections       int     `json:"relayed_connections"`
	ControlConnections       int     `json:"control_connections"`
	BytesSent                int64   `json:"bytes_sent"`
	RelayedConnectionsOpened int64   `json:"relayed_connections_opened"`
	ThrottledMS              int64   `json:"throttled_ms"`
	Since                    string  `json:"since,omitempty"`
	Quota                    *int64  `json:"quota,omitempty"`
	QuotaUsed                *int64  `json:"quota_used,omitempty"`
	QuotaResetsAt            *string `json:"quota_resets_at,omitempty"`
}

// relayWarningDocument mirrors one warning of the status record.
type relayWarningDocument struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// writeRelayStatusDocument writes the --json document for the relay service
// view, the JSON form of printRelayServiceStatus.
func writeRelayStatusDocument(w io.Writer, view service.RelayView, level service.Level) error {
	doc := relayStatusDocument{
		Format:  relayStatusFormat,
		Service: relayStatusServiceName,
		Level:   level.String(),
		State:   relayStateName(view.Condition),
	}
	switch view.Condition {
	case service.RelayStarting, service.RelayRunning, service.RelayHolding, service.RelayRecordUnreadable:
		pid := view.PID
		doc.PID = &pid
	}
	switch view.Condition {
	case service.RelayRunning, service.RelayHolding:
		stale := view.Stale
		doc.Stale = &stale
		record := relayRecordDocumentFor(view)
		doc.Record = &record
	case service.RelayRecordUnreadable:
		if view.ReadError != nil {
			doc.Detail = view.ReadError.Error()
		}
	}
	return termcmd.WriteJSON(w, doc)
}

// relayStateName maps a RelayCondition to the state word of the document.
func relayStateName(condition service.RelayCondition) string {
	switch condition {
	case service.RelayRunning:
		return relayStateRunning
	case service.RelayHolding:
		return relayStateHolding
	case service.RelayStarting:
		return relayStateStarting
	case service.RelayRecordUnreadable:
		return relayStateRecordUnreadable
	case service.RelayNotRunning:
		return relayStateNotRunning
	default:
		return relayStateNotInstalled
	}
}

// relayRecordDocumentFor builds the "record" object for a view whose record
// describes the relay. It carries the fields the text shows: a holding relay
// reports only its version, times and warnings, while a serving relay reports
// its listen address, deployment, counters, memory and usage too.
func relayRecordDocumentFor(view service.RelayView) relayRecordDocument {
	record := view.Record
	doc := relayRecordDocument{
		PID:              record.PID,
		Version:          record.Version,
		AvailableVersion: record.AvailableVersion,
		StartedAt:        formatRelayTime(record.StartedAt),
		UpdatedAt:        formatRelayTime(record.UpdatedAt),
		ObsoleteKeys:     relayObsoleteKeyList(record.ObsoleteKeys),
		ConfigError:      record.ConfigError,
		UsersError:       record.UsersError,
		Warnings:         relayWarningDocuments(record.Warnings),
	}
	if view.Condition != service.RelayRunning {
		return doc
	}
	doc.Listen = record.Listen
	doc.DataDir = record.DataDir
	doc.Address = canonicalRelayStatusAddress(record.Address)
	doc.TLS = record.TLS
	if record.TLS == "self_signed" && !record.SelfSignedNotAfter.IsZero() {
		doc.SelfSignedNotAfter = formatRelayTime(record.SelfSignedNotAfter)
	}
	doc.PendingRestart = record.PendingRestart
	doc.Users = intPtr(record.Users)
	doc.Keys = intPtr(record.Keys)
	doc.ConfigDigest = record.ConfigDigest
	doc.Connections = intPtr(record.Connections)
	doc.Unauthenticated = intPtr(record.Unauthenticated)
	doc.Evictions = intPtr(record.Evictions)
	doc.Registrations = intPtr(record.Registrations)
	doc.PendingDials = intPtr(record.PendingDials)
	doc.RelayedConnections = intPtr(record.RelayedConnections)
	doc.MaxRelayedConnections = intPtr(record.MaxRelayedConnections)
	doc.ThrottledConnections = intPtr(record.ThrottledConnections)
	doc.RelayThrottledConnections = intPtr(record.RelayThrottledConnections)
	doc.BytesForwarded = int64Ptr(record.BytesForwarded)
	doc.Memory = &relayMemoryDocument{
		PerRelayedConnection: record.Memory.PerRelayedConnection,
	}
	usage := relayUsageDocuments(record.Usage)
	doc.Usage = &usage
	return doc
}

// relayObsoleteKeyList renders the obsolete keys as an array, empty rather than
// null when the record lists none.
func relayObsoleteKeyList(keys []string) []string {
	if keys == nil {
		return []string{}
	}
	return keys
}

// relayWarningDocuments renders the warnings in record order, an empty list
// rather than null when there are none.
func relayWarningDocuments(warnings []service.RelayWarning) []relayWarningDocument {
	out := make([]relayWarningDocument, 0, len(warnings))
	for _, warning := range warnings {
		out = append(out, relayWarningDocument{Code: warning.Code, Message: warning.Message})
	}
	return out
}

// relayUsageDocuments renders one relay user's usage in the record's order.
func relayUsageDocuments(usage []service.RelayUserUsage) []relayStatusUsageDocument {
	out := make([]relayStatusUsageDocument, 0, len(usage))
	for _, u := range usage {
		entry := relayStatusUsageDocument{
			User:                     u.User,
			Registrations:            u.Registrations,
			RelayedConnections:       u.RelayedConnections,
			ControlConnections:       u.ControlConnections,
			BytesSent:                u.BytesSent,
			RelayedConnectionsOpened: u.RelayedConnectionsOpened,
			ThrottledMS:              u.Throttled.Milliseconds(),
		}
		if !u.Since.IsZero() {
			entry.Since = formatRelayTime(u.Since)
		}
		if u.Quota > 0 {
			entry.Quota = int64Ptr(u.Quota)
			entry.QuotaUsed = int64Ptr(u.QuotaUsed)
			if !u.QuotaResetsAt.IsZero() {
				resets := formatRelayTime(u.QuotaResetsAt)
				entry.QuotaResetsAt = &resets
			}
		}
		out = append(out, entry)
	}
	return out
}

// canonicalRelayStatusAddress returns the canonical spelling of the record's
// address, which keeps its port, or the address unchanged when it does not
// parse.
func canonicalRelayStatusAddress(address string) string {
	if canonical, err := relayaddr.Canonical(address); err == nil {
		return canonical
	}
	return address
}

func intPtr(v int) *int       { return &v }
func int64Ptr(v int64) *int64 { return &v }
