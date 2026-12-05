package relay

import (
	"errors"
	"time"
)

// usageFile mirrors the JSON of the usage file.
type usageFile struct {
	Format  int                  `json:"format"`
	SavedAt time.Time            `json:"saved_at"`
	Relay   usageRelay           `json:"relay"`
	Users   map[string]usageUser `json:"users"`
}

// usageRelay holds the relay-wide persisted counters.
type usageRelay struct {
	Since                    time.Time `json:"since"`
	BytesForwarded           int64     `json:"bytes_forwarded"`
	RelayedConnectionsOpened int64     `json:"relayed_connections_opened"`
}

// usageUser holds one relay user's persisted counters.
type usageUser struct {
	Since                    time.Time `json:"since"`
	BytesSent                int64     `json:"bytes_sent"`
	RelayedConnectionsOpened int64     `json:"relayed_connections_opened"`
	ThrottledMS              int64     `json:"throttled_ms"`
	QuotaPeriodStart         time.Time `json:"quota_period_start"`
	QuotaUsed                int64     `json:"quota_used"`
}

// usageKind is where loadUsage took the counters from.
type usageKind int

const (
	// usageFresh means neither file existed.
	usageFresh usageKind = iota
	// usageCurrent means the counters came from usage.json.
	usageCurrent
	// usageRestored means the counters came from the backup.
	usageRestored
	// usageReset means both files were unusable.
	usageReset
)

// usageUnusable names a file that was unusable, the reason and the name it was
// set aside to.
type usageUnusable struct {
	Path     string
	Reason   string
	SetAside string
}

// usageOrigin says where the loaded counters came from and which files were
// unusable.
type usageOrigin struct {
	Kind     usageKind
	Unusable []usageUnusable
}

// decodeUsage parses the usage file's bytes, refusing JSON that does not parse,
// a format other than 1 and a negative counter without quoting the content.
func decodeUsage(data []byte) (usageFile, error) {
	return usageFile{}, errors.New("not implemented")
}

// loadUsage reads <dir>/usage.json and only when it is unusable its backup.
func loadUsage(dir string) (usageFile, usageOrigin, error) {
	return usageFile{}, usageOrigin{}, errors.New("not implemented")
}

// saveUsage writes u to <dir>/usage.json and keeps the previous complete save
// as its backup.
func saveUsage(dir string, u usageFile) error {
	return errors.New("not implemented")
}
