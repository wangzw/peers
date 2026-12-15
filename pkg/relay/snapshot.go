package relay

import "time"

// Snapshot is a consistent copy of the engine's live state.
type Snapshot struct {
	// Now is the engine clock's time when the snapshot was taken, the same
	// time the quota counters were rolled at.
	Now time.Time
	// Connections is the number of open connections of a served listener.
	Connections int
	// Unauthenticated is the number of connections held before authentication.
	Unauthenticated int
	// Evictions is the number of unauthenticated connections evicted since
	// start.
	Evictions int
	// Registrations is the number of live registrations.
	Registrations int
	// PendingDials is the number of dials held.
	PendingDials int
	// RelayedConnections is the number of relayed connections.
	RelayedConnections int
	// MaxRelayedConnections is the relay-wide relayed-connection limit.
	MaxRelayedConnections int
	// ThrottledConnections is the number of relayed connections waiting for
	// bandwidth.
	ThrottledConnections int
	// RelayThrottledConnections is the number of those waiting for the
	// relay-wide bucket.
	RelayThrottledConnections int
	// BytesForwarded is the relay-wide payload bytes forwarded.
	BytesForwarded int64
	// Warnings are the warnings the engine carries now.
	Warnings []Warning
	// Usage holds one record per relay user the engine holds counts or
	// persisted counters for, sorted by user name.
	Usage []UsageRecord
}

// Warning is one warning the engine carries.
type Warning struct {
	// Code is the warning's code.
	Code string
	// Message is its English text.
	Message string
}

// UsageRecord is one relay user's usage in a Snapshot.
type UsageRecord struct {
	// User is the relay user.
	User string
	// Registrations is the number of live registrations.
	Registrations int
	// RelayedConnections is the number of relayed connections.
	RelayedConnections int
	// ControlConnections is the number of control-plane connections.
	ControlConnections int
	// BytesSent is the cumulative payload bytes the user sent.
	BytesSent int64
	// RelayedConnectionsOpened is the number of relayed connections the user
	// opened.
	RelayedConnectionsOpened int64
	// Throttled is the time the user's sides waited for bandwidth.
	Throttled time.Duration
	// Since is when the user's counters began.
	Since time.Time
	// Quota is the payload bytes per quota period the user may send; set only
	// for a relay user with a quota.
	Quota int64
	// QuotaUsed is set only for a relay user with a quota.
	QuotaUsed int64
	// QuotaResetsAt is set only for a relay user with a quota.
	QuotaResetsAt time.Time
}
