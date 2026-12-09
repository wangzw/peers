package relay

import (
	"errors"
	"log/slog"
	"path/filepath"
	"strings"
	"time"

	"github.com/wangzw/peers/internal/relay/relayusers"
	relayserver "github.com/wangzw/peers/pkg/relay"
)

// usageStore implements relayserver.UsageStore over the usage file and its
// backup. It keeps the counters of the users the adopted users and keys file
// holds only.
type usageStore struct {
	dir   string
	log   *slog.Logger
	users func() *relayusers.File
}

// newUsageStore returns a store over the usage file in dir. users returns the
// users and keys file the engine has adopted; a nil result keeps every user.
func newUsageStore(dir string, log *slog.Logger, users func() *relayusers.File) *usageStore {
	return &usageStore{dir: dir, log: log, users: users}
}

// Load returns the counters the usage file holds, or the backup's when that is
// the usable one. Counters from the backup come with an error wrapping
// relayserver.ErrUsageRestored and carrying the reason; two unusable files come
// with an error carrying the reason alone.
func (s *usageStore) Load() (relayserver.UsageSnapshot, error) {
	file, origin, err := loadUsage(s.dir)
	justSetAside := make(map[string]struct{}, len(origin.Unusable))
	for _, unusable := range origin.Unusable {
		if unusable.SetAside != "" {
			justSetAside[filepath.Base(unusable.SetAside)] = struct{}{}
		}
		s.log.Error("relay: usage file unreadable", "file", unusable.Path, "reason", unusable.Reason, "set_aside", filepath.Base(unusable.SetAside))
	}
	if len(origin.Unusable) > 0 {
		s.pruneSetAsides([]string{usageName, usageBackupName}, justSetAside)
	}
	if err != nil {
		return relayserver.UsageSnapshot{}, err
	}
	switch origin.Kind {
	case usageRestored:
		return s.snapshotFromFile(file), &usageRestoredError{reason: s.restoredReason(origin)}
	case usageReset:
		return relayserver.UsageSnapshot{}, errors.New(unusableReason(origin.Unusable))
	default:
		return s.snapshotFromFile(file), nil
	}
}

// pruneSetAsides removes the older set-asides of names and logs what it could
// not do. justSetAside holds the set-aside names the same load made, which are
// never removed.
func (s *usageStore) pruneSetAsides(names []string, justSetAside map[string]struct{}) {
	for _, name := range names {
		removals, listErr := pruneSetAsideUsage(s.dir, name, justSetAside)
		if listErr != nil {
			s.log.Warn("relay: cannot list usage directory", "dir", s.dir, "error", listErr)
			continue
		}
		for _, removal := range removals {
			s.log.Warn("relay: cannot remove set-aside usage file", "file", removal.Path, "error", removal.Err)
		}
	}
}

// Save writes snapshot to the usage file and keeps the previous save as its
// backup, with the users the adopted users and keys file holds only.
func (s *usageStore) Save(snapshot relayserver.UsageSnapshot) error {
	file := usageFile{
		SavedAt: snapshot.SavedAt,
		Relay: usageRelay{
			Since:                    snapshot.Relay.Since,
			BytesForwarded:           snapshot.Relay.BytesForwarded,
			RelayedConnectionsOpened: snapshot.Relay.RelayedConnectionsOpened,
		},
		Users: make(map[string]usageUser, len(snapshot.Users)),
	}
	adopted := s.adoptedUsers()
	for name, user := range snapshot.Users {
		if !adopted.holds(name) {
			continue
		}
		file.Users[name] = usageUser{
			Since:                    user.Since,
			BytesSent:                user.BytesSent,
			RelayedConnectionsOpened: user.RelayedConnectionsOpened,
			ThrottledMS:              int64(user.Throttled / time.Millisecond),
			QuotaPeriodStart:         user.QuotaPeriodStart,
			QuotaUsed:                user.QuotaUsed,
		}
	}
	if err := saveUsage(s.dir, file); err != nil {
		s.log.Error("relay: cannot save usage", "file", filepath.Join(s.dir, usageName), "error", err)
		return err
	}
	return nil
}

// snapshotFromFile maps the persisted counters to the engine's shape, keeping
// the adopted users only.
func (s *usageStore) snapshotFromFile(file usageFile) relayserver.UsageSnapshot {
	snapshot := relayserver.UsageSnapshot{
		SavedAt: file.SavedAt,
		Relay: relayserver.RelayUsage{
			Since:                    file.Relay.Since,
			BytesForwarded:           file.Relay.BytesForwarded,
			RelayedConnectionsOpened: file.Relay.RelayedConnectionsOpened,
		},
		Users: make(map[string]relayserver.UserUsage, len(file.Users)),
	}
	adopted := s.adoptedUsers()
	for name, user := range file.Users {
		if !adopted.holds(name) {
			continue
		}
		snapshot.Users[name] = relayserver.UserUsage{
			Since:                    user.Since,
			BytesSent:                user.BytesSent,
			RelayedConnectionsOpened: user.RelayedConnectionsOpened,
			Throttled:                time.Duration(user.ThrottledMS) * time.Millisecond,
			QuotaPeriodStart:         user.QuotaPeriodStart,
			QuotaUsed:                user.QuotaUsed,
		}
	}
	return snapshot
}

// restoredReason returns why the counters came from the backup: the unusable
// primary file, or that the primary file is missing.
func (s *usageStore) restoredReason(origin usageOrigin) string {
	if len(origin.Unusable) == 0 {
		return filepath.Join(s.dir, usageName) + " is missing"
	}
	return unusableReason(origin.Unusable)
}

// adoptedUsers returns the names the adopted users and keys file holds, or nil
// when no file is known.
func (s *usageStore) adoptedUsers() adoptedUserSet {
	if s.users == nil {
		return nil
	}
	file := s.users()
	if file == nil {
		return nil
	}
	set := make(adoptedUserSet, len(file.Users))
	for _, user := range file.Users {
		set[user.Name] = struct{}{}
	}
	return set
}

// adoptedUserSet holds the names of the adopted users; nil keeps every user.
type adoptedUserSet map[string]struct{}

// holds reports whether name is in the set; a nil set holds every name.
func (s adoptedUserSet) holds(name string) bool {
	if s == nil {
		return true
	}
	_, ok := s[name]
	return ok
}

// unusableReason describes the unusable files the way the engine quotes them.
func unusableReason(list []usageUnusable) string {
	parts := make([]string, 0, len(list))
	for _, unusable := range list {
		parts = append(parts, unusable.Path+" "+unusable.Reason+", set aside as "+filepath.Base(unusable.SetAside))
	}
	return strings.Join(parts, "; ")
}

// usageRestoredError reports counters continued from the backup. Its text is
// the reason, and it wraps relayserver.ErrUsageRestored.
type usageRestoredError struct{ reason string }

func (e *usageRestoredError) Error() string { return e.reason }
func (e *usageRestoredError) Unwrap() error { return relayserver.ErrUsageRestored }
