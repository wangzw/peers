package relay

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

const (
	// usageFormat is the only format the usage file supports.
	usageFormat = 1
	// usageMaxSize is the largest usage file the loader reads.
	usageMaxSize = 16 << 20
	// usageName and usageBackupName are the usage file and its backup.
	usageName       = "usage.json"
	usageBackupName = "usage.json.bak"
	// usageSetAsideLayout is the UTC time in a set-aside file's name.
	usageSetAsideLayout = "20060102T150405Z"
	// usageSetAsideKeep is how many set-aside files of one name are kept.
	usageSetAsideKeep = 3

	reasonNotRegular     = "not a regular file"
	reasonTooLarge       = "larger than 16 MiB"
	reasonNotParsable    = "does not parse"
	reasonBadFormat      = "has a format other than 1"
	reasonNegativeCounts = "has a negative counter"
)

// The errors decodeUsage returns; their text is the reason loadUsage reports.
var (
	errUsageNotParsable    = errors.New(reasonNotParsable)
	errUsageBadFormat      = errors.New(reasonBadFormat)
	errUsageNegativeCounts = errors.New(reasonNegativeCounts)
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
// set aside to. A failed set-aside leaves SetAside empty and records the rename
// error in SetAsideErr.
type usageUnusable struct {
	Path        string
	Reason      string
	SetAside    string
	SetAsideErr string
}

// usageOrigin says where the loaded counters came from and which files were
// unusable.
type usageOrigin struct {
	Kind     usageKind
	Unusable []usageUnusable
}

// usageFileJSON is the on-disk shape; times are RFC 3339 UTC to the second.
type usageFileJSON struct {
	Format  int                      `json:"format"`
	SavedAt string                   `json:"saved_at"`
	Relay   usageRelayJSON           `json:"relay"`
	Users   map[string]usageUserJSON `json:"users"`
}

// usageRelayJSON is the relay-wide part of the on-disk shape.
type usageRelayJSON struct {
	Since                    string `json:"since"`
	BytesForwarded           int64  `json:"bytes_forwarded"`
	RelayedConnectionsOpened int64  `json:"relayed_connections_opened"`
}

// usageUserJSON is one user's part of the on-disk shape.
type usageUserJSON struct {
	Since                    string  `json:"since"`
	BytesSent                int64   `json:"bytes_sent"`
	RelayedConnectionsOpened int64   `json:"relayed_connections_opened"`
	ThrottledMS              int64   `json:"throttled_ms"`
	QuotaPeriodStart         *string `json:"quota_period_start,omitempty"`
	QuotaUsed                int64   `json:"quota_used"`
}

// decodeUsage parses the usage file's bytes, refusing JSON that does not parse,
// a format other than 1 and a negative counter without quoting the content.
func decodeUsage(data []byte) (usageFile, error) {
	var u usageFile
	if err := json.Unmarshal(data, &u); err != nil {
		return usageFile{}, errUsageNotParsable
	}
	if u.Format != usageFormat {
		return usageFile{}, errUsageBadFormat
	}
	if u.Relay.BytesForwarded < 0 || u.Relay.RelayedConnectionsOpened < 0 {
		return usageFile{}, errUsageNegativeCounts
	}
	for _, user := range u.Users {
		if user.BytesSent < 0 || user.RelayedConnectionsOpened < 0 || user.ThrottledMS < 0 || user.QuotaUsed < 0 {
			return usageFile{}, errUsageNegativeCounts
		}
	}
	return u, nil
}

// encodeUsage returns the on-disk form of u with format 1 and times in UTC to
// the second.
func encodeUsage(u usageFile) ([]byte, error) {
	out := usageFileJSON{
		Format:  usageFormat,
		SavedAt: usageTimeText(u.SavedAt),
		Relay: usageRelayJSON{
			Since:                    usageTimeText(u.Relay.Since),
			BytesForwarded:           u.Relay.BytesForwarded,
			RelayedConnectionsOpened: u.Relay.RelayedConnectionsOpened,
		},
		Users: make(map[string]usageUserJSON, len(u.Users)),
	}
	for name, user := range u.Users {
		entry := usageUserJSON{
			Since:                    usageTimeText(user.Since),
			BytesSent:                user.BytesSent,
			RelayedConnectionsOpened: user.RelayedConnectionsOpened,
			ThrottledMS:              user.ThrottledMS,
			QuotaUsed:                user.QuotaUsed,
		}
		if !user.QuotaPeriodStart.IsZero() {
			text := usageTimeText(user.QuotaPeriodStart)
			entry.QuotaPeriodStart = &text
		}
		out.Users[name] = entry
	}
	return json.Marshal(out)
}

// usageTimeText returns t in UTC as RFC 3339 truncated to the second.
func usageTimeText(t time.Time) string {
	return t.UTC().Truncate(time.Second).Format(time.RFC3339)
}

// saveUsage writes u to <dir>/usage.json and keeps the previous usable save as
// its backup. A current file that does not decode is replaced without touching
// the backup.
func saveUsage(dir string, u usageFile) error {
	path := filepath.Join(dir, usageName)
	data, err := encodeUsage(u)
	if err != nil {
		return fmt.Errorf("cannot encode %s: %w", path, err)
	}
	removeTempFiles(dir, usageName)
	removeTempFiles(dir, usageBackupName)
	tmp, err := writeTempFile(dir, usageName, data)
	if err != nil {
		return err
	}
	if _, err := os.Lstat(path); err == nil {
		if readUsageFile(path).usable() {
			if err := linkReplace(dir, usageBackupName, path); err != nil {
				_ = os.Remove(tmp)
				return err
			}
		}
	} else if !errors.Is(err, fs.ErrNotExist) {
		_ = os.Remove(tmp)
		return fmt.Errorf("cannot check %s: %w", path, err)
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("cannot replace %s: %w", path, err)
	}
	if err := syncDir(dir); err != nil {
		return fmt.Errorf("cannot write %s: %w", path, err)
	}
	return nil
}

// usageRead is the outcome of reading one usage file.
type usageRead struct {
	path    string
	file    usageFile
	existed bool
	reason  string
}

// usable reports whether the file was read and decoded.
func (r usageRead) usable() bool {
	return r.existed && r.reason == ""
}

// readUsageFile reads and decodes one usage file without following a symbolic
// link.
func readUsageFile(path string) usageRead {
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		read := usageRead{path: path, existed: !errors.Is(err, fs.ErrNotExist)}
		switch {
		case errors.Is(err, syscall.ELOOP):
			read.reason = reasonNotRegular
		case read.existed:
			read.reason = "cannot be read: " + err.Error()
		}
		return read
	}
	defer func() { _ = f.Close() }()
	info, err := f.Stat()
	if err != nil {
		return usageRead{path: path, existed: true, reason: "cannot be read: " + err.Error()}
	}
	if !info.Mode().IsRegular() {
		return usageRead{path: path, existed: true, reason: reasonNotRegular}
	}
	if info.Size() > usageMaxSize {
		return usageRead{path: path, existed: true, reason: reasonTooLarge}
	}
	data, err := io.ReadAll(io.LimitReader(f, usageMaxSize+1))
	if err != nil {
		return usageRead{path: path, existed: true, reason: "cannot be read: " + err.Error()}
	}
	if len(data) > usageMaxSize {
		return usageRead{path: path, existed: true, reason: reasonTooLarge}
	}
	u, err := decodeUsage(data)
	if err != nil {
		return usageRead{path: path, existed: true, reason: err.Error()}
	}
	return usageRead{path: path, file: u, existed: true}
}

// loadUsage reads <dir>/usage.json and only when it is unusable its backup.
func loadUsage(dir string) (usageFile, usageOrigin, error) {
	removeTempFiles(dir, usageName)
	removeTempFiles(dir, usageBackupName)
	currentPath := filepath.Join(dir, usageName)
	backupPath := filepath.Join(dir, usageBackupName)
	current := readUsageFile(currentPath)
	if current.usable() {
		return current.file, usageOrigin{Kind: usageCurrent}, nil
	}
	stamp := time.Now().UTC().Format(usageSetAsideLayout)
	backup := readUsageFile(backupPath)
	if backup.usable() {
		origin := usageOrigin{Kind: usageRestored}
		if current.existed {
			origin.Unusable = append(origin.Unusable, setAsideUsage(current, stamp))
		}
		return backup.file, origin, nil
	}
	if !current.existed && !backup.existed {
		return usageFile{}, usageOrigin{Kind: usageFresh}, nil
	}
	origin := usageOrigin{Kind: usageReset}
	for _, read := range []usageRead{current, backup} {
		if !read.existed {
			continue
		}
		origin.Unusable = append(origin.Unusable, setAsideUsage(read, stamp))
	}
	return usageFile{}, origin, nil
}

// renameUsageFile renames an unusable usage file aside. Tests replace it to
// make the rename fail.
var renameUsageFile = os.Rename

// setAsideUsage renames read's unusable file aside under stamp and returns its
// facts. A failed rename is recorded in SetAsideErr and is not a load error: the
// caller still knows what the files hold.
func setAsideUsage(read usageRead, stamp string) usageUnusable {
	target := read.path + ".unreadable-" + stamp
	unusable := usageUnusable{Path: read.path, Reason: read.reason}
	if err := renameUsageFile(read.path, target); err != nil {
		unusable.SetAsideErr = err.Error()
		return unusable
	}
	unusable.SetAside = target
	return unusable
}

// usageSetAsideRemoval is a set-aside file that could not be removed.
type usageSetAsideRemoval struct {
	Path string
	Err  error
}

// removeSetAsideUsage removes one set-aside file by name. It unlinks only, so a
// directory can never be removed through a fallback. Tests replace it to fail a
// removal or to observe when a removal runs.
var removeSetAsideUsage = unix.Unlink

// pruneSetAsideUsage removes the regular set-aside files of name in dir beyond
// the newest usageSetAsideKeep, except those named in keep, which the load that
// calls it just made. A regular file named exactly
// <name>.unreadable-<UTC time in usageSetAsideLayout> is a set-aside file; a
// similar name, a directory or another non-regular entry, and the other usage
// file's set-asides are left alone. It returns every removal failure and
// attempts every removal; a failure to list dir is returned alone as listErr.
func pruneSetAsideUsage(dir, name string, keep map[string]struct{}) ([]usageSetAsideRemoval, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	prefix := name + ".unreadable-"
	var setAside []string
	for _, entry := range entries {
		if !entry.Type().IsRegular() {
			continue
		}
		stamp, ok := strings.CutPrefix(entry.Name(), prefix)
		if !ok {
			continue
		}
		parsed, err := time.Parse(usageSetAsideLayout, stamp)
		if err != nil || parsed.Format(usageSetAsideLayout) != stamp {
			continue
		}
		setAside = append(setAside, entry.Name())
	}
	if len(setAside) <= usageSetAsideKeep {
		return nil, nil
	}
	sort.Strings(setAside)
	var removals []usageSetAsideRemoval
	for _, old := range setAside[:len(setAside)-usageSetAsideKeep] {
		if _, ok := keep[old]; ok {
			continue
		}
		path := filepath.Join(dir, old)
		if err := removeSetAsideUsage(path); err != nil {
			removals = append(removals, usageSetAsideRemoval{Path: path, Err: err})
		}
	}
	return removals, nil
}
