package relay

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/wangzw/peers/internal/procsig"
	"github.com/wangzw/peers/internal/relay/relayusers"
	relayserver "github.com/wangzw/peers/pkg/relay"
)

const (
	// statusInterval is how often the writer checks whether the record changed.
	statusInterval = time.Second
	// statusMaxAge bounds how long a record may go unchanged before it is
	// rewritten anyway.
	statusMaxAge = 10 * time.Second
	// statusFileMaxSize bounds the size ReadStatus accepts.
	statusFileMaxSize = 16 << 20
)

// statusNow and newStatusTicker are seams tests replace to drive the writer's
// clock and cadence; production code never replaces them.
var (
	statusNow       = time.Now
	newStatusTicker = func(d time.Duration) relayTicker { return realRelayTicker{time.NewTicker(d)} }
)

// Warning is one entry of the status record's warnings.
type Warning struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// UserUsage is one relay user's usage in the status record.
type UserUsage struct {
	// User is the relay user's name.
	User string
	// Registrations is the number of registrations the user holds.
	Registrations int
	// RelayedConnections is the number of relayed connections the user holds.
	RelayedConnections int
	// ControlConnections is the number of control-plane connections the user
	// holds.
	ControlConnections int
	// BytesSent is the cumulative payload bytes the user sent.
	BytesSent int64
	// RelayedConnectionsOpened is the cumulative number of relayed connections
	// the user opened.
	RelayedConnectionsOpened int64
	// Throttled is the time the user's sides waited for bandwidth.
	Throttled time.Duration
	// Since is when the relay began counting the user; zero while it has not.
	Since time.Time
	// Quota is the payload bytes the user may send in one quota period; set
	// only for a user with a quota.
	Quota int64
	// QuotaUsed is the payload bytes the user sent in the current quota
	// period; set only for a user with a quota.
	QuotaUsed int64
	// QuotaResetsAt is when the user's current quota period ends; set only for
	// a user with a quota.
	QuotaResetsAt time.Time
}

// Memory is the status record's memory object: the memory the relay's
// connection caps need and the memory available to the relay.
type Memory struct {
	// Available is the bytes available to the relay; 0 when unknown.
	Available int64 `json:"available"`
	// Source is where Available came from: cgroup, system or unknown.
	Source string `json:"source"`
	// Required is the bytes the connection caps need.
	Required int64 `json:"required"`
	// Share is the percentage of Available the caps may need.
	Share int `json:"share"`
	// PerRelayedConnection is the stated bytes one relayed connection holds.
	PerRelayedConnection int64 `json:"per_relayed_connection"`
}

// SavedUsage is what a saved usage file holds: when the relay last saved it and
// each relay user's persisted counters, with the held counts zero.
type SavedUsage struct {
	// SavedAt is when the relay last saved the file.
	SavedAt time.Time
	// Users holds one entry per relay user the file names.
	Users map[string]UserUsage
}

// UsageListing is where `peers-relay user list` reads each relay user's usage
// from and the values it shows.
type UsageListing struct {
	// Running reports that a live relay wrote the status record the counters
	// came from.
	Running bool
	// SavedAt is when the usage file was last saved by a relay that is not
	// running; zero when Running.
	SavedAt time.Time
	// NoneSaved reports that no relay is running and no usage file exists yet.
	NoneSaved bool
	// Users holds one entry per relay user whose usage is known.
	Users map[string]UserUsage
	// Unavailable is the reader's refusal text when the status record or the
	// usage file could not be read; the usage columns are then unknown.
	Unavailable string
}

// userUsageJSON is the on-disk shape of one usage record.
type userUsageJSON struct {
	User                     string     `json:"user"`
	Registrations            int        `json:"registrations"`
	RelayedConnections       int        `json:"relayed_connections"`
	ControlConnections       int        `json:"control_connections"`
	BytesSent                int64      `json:"bytes_sent"`
	RelayedConnectionsOpened int64      `json:"relayed_connections_opened"`
	ThrottledMS              int64      `json:"throttled_ms"`
	Since                    *time.Time `json:"since,omitempty"`
	Quota                    *int64     `json:"quota,omitempty"`
	QuotaUsed                *int64     `json:"quota_used,omitempty"`
	QuotaResetsAt            *time.Time `json:"quota_resets_at,omitempty"`
}

// MarshalJSON writes the usage record with the field names and types of the
// status record; the throttle is integer milliseconds and since is absent
// while the relay has not counted the user.
func (u UserUsage) MarshalJSON() ([]byte, error) {
	out := userUsageJSON{
		User:                     u.User,
		Registrations:            u.Registrations,
		RelayedConnections:       u.RelayedConnections,
		ControlConnections:       u.ControlConnections,
		BytesSent:                u.BytesSent,
		RelayedConnectionsOpened: u.RelayedConnectionsOpened,
		ThrottledMS:              u.Throttled.Milliseconds(),
	}
	if !u.Since.IsZero() {
		since := u.Since.UTC()
		out.Since = &since
	}
	if u.Quota > 0 {
		quota := u.Quota
		out.Quota = &quota
		used := u.QuotaUsed
		out.QuotaUsed = &used
		if !u.QuotaResetsAt.IsZero() {
			resets := u.QuotaResetsAt.UTC()
			out.QuotaResetsAt = &resets
		}
	}
	return json.Marshal(out)
}

// UnmarshalJSON reads the usage record from the field names and types of the
// status record.
func (u *UserUsage) UnmarshalJSON(data []byte) error {
	var in userUsageJSON
	if err := json.Unmarshal(data, &in); err != nil {
		return err
	}
	*u = UserUsage{
		User:                     in.User,
		Registrations:            in.Registrations,
		RelayedConnections:       in.RelayedConnections,
		ControlConnections:       in.ControlConnections,
		BytesSent:                in.BytesSent,
		RelayedConnectionsOpened: in.RelayedConnectionsOpened,
		Throttled:                time.Duration(in.ThrottledMS) * time.Millisecond,
	}
	if in.Since != nil {
		u.Since = *in.Since
	}
	if in.Quota != nil {
		u.Quota = *in.Quota
	}
	if in.QuotaUsed != nil {
		u.QuotaUsed = *in.QuotaUsed
	}
	if in.QuotaResetsAt != nil {
		u.QuotaResetsAt = *in.QuotaResetsAt
	}
	return nil
}

// usageRecords returns one usage record per relay user the adopted users file
// holds, sorted by name, taking the engine's counters for a user it holds and
// zeros otherwise. A user the adopted file does not name is left out.
func usageRecords(file *relayusers.File, engine []relayserver.UsageRecord) []UserUsage {
	return usageRecordsWithQuota(file, engine, nil)
}

// usageRecordsWithQuota is usageRecords with a source of the quota limit and
// reset time for a user the engine holds no record for, so an idle user with a
// quota still shows its quota.
func usageRecordsWithQuota(file *relayusers.File, engine []relayserver.UsageRecord, quota func(user string) (int64, time.Time)) []UserUsage {
	if file == nil {
		return []UserUsage{}
	}
	held := make(map[string]relayserver.UsageRecord, len(engine))
	for _, u := range engine {
		held[u.User] = u
	}
	names := make([]string, 0, len(file.Users))
	for _, u := range file.Users {
		names = append(names, u.Name)
	}
	sort.Strings(names)
	out := make([]UserUsage, 0, len(names))
	for _, name := range names {
		r := held[name]
		entry := UserUsage{
			User:                     name,
			Registrations:            r.Registrations,
			RelayedConnections:       r.RelayedConnections,
			ControlConnections:       r.ControlConnections,
			BytesSent:                r.BytesSent,
			RelayedConnectionsOpened: r.RelayedConnectionsOpened,
			Throttled:                r.Throttled,
			Since:                    r.Since,
			Quota:                    r.Quota,
			QuotaUsed:                r.QuotaUsed,
			QuotaResetsAt:            r.QuotaResetsAt,
		}
		if entry.Quota == 0 && quota != nil {
			if limit, resets := quota(name); limit > 0 {
				entry.Quota = limit
				entry.QuotaResetsAt = resets
			}
		}
		out = append(out, entry)
	}
	return out
}

// Status is the relay's status record file. Readers ignore unknown fields. The
// writer writes every field even at zero except the conditional ones, so a
// reader never sees a missing key for a zero value.
type Status struct {
	PID                       int         `json:"pid"`
	Version                   string      `json:"version"`
	AvailableVersion          string      `json:"available_version"`
	Level                     string      `json:"level"`
	StartedAt                 time.Time   `json:"started_at"`
	UpdatedAt                 time.Time   `json:"updated_at"`
	Listen                    string      `json:"listen"`
	DataDir                   string      `json:"data_dir,omitempty"`
	Address                   string      `json:"address"`
	TLS                       string      `json:"tls"`
	SelfSignedNotAfter        *time.Time  `json:"self_signed_not_after,omitempty"`
	ProtocolVersions          []int       `json:"protocol_versions"`
	Users                     int         `json:"users"`
	Keys                      int         `json:"keys"`
	UsersDigest               string      `json:"users_digest"`
	ConfigDigest              string      `json:"config_digest"`
	UsersWatch                string      `json:"users_watch"`
	UsersWatchFailedSince     *time.Time  `json:"users_watch_failed_since,omitempty"`
	UsersCheckedAt            *time.Time  `json:"users_checked_at"`
	UsersError                string      `json:"users_error,omitempty"`
	ConfigError               string      `json:"config_error,omitempty"`
	PendingRestart            []string    `json:"pending_restart"`
	ObsoleteKeys              []string    `json:"obsolete_keys"`
	Connections               int         `json:"connections"`
	Unauthenticated           int         `json:"unauthenticated"`
	Evictions                 int         `json:"evictions"`
	Registrations             int         `json:"registrations"`
	PendingDials              int         `json:"pending_dials"`
	RelayedConnections        int         `json:"relayed_connections"`
	MaxRelayedConnections     int         `json:"max_relayed_connections"`
	ThrottledConnections      int         `json:"throttled_connections"`
	RelayThrottledConnections int         `json:"relay_throttled_connections"`
	BytesForwarded            int64       `json:"bytes_forwarded"`
	Memory                    Memory      `json:"memory"`
	Warnings                  []Warning   `json:"warnings"`
	Usage                     []UserUsage `json:"usage"`
}

// ReadStatus reads the status record file at path. It opens the file without
// following a symbolic link and accepts only a regular file owned by the
// account running the command, granting group and others no write permission
// and no larger than 16 MiB; a refusal names the path and the condition and
// never quotes the file's content. A missing file returns an error for which
// errors.Is(err, fs.ErrNotExist) holds. Unknown fields are ignored.
func ReadStatus(path string) (Status, error) {
	owner, ownerText, err := statusRecordOwner(path)
	if err != nil {
		return Status{}, err
	}
	return readStatusOwnedBy(path, owner, ownerText)
}

// statusRecordOwner returns the account a status record at path must belong to:
// the relay account for a system-level record, because the relay writes it as
// that account, and the account reading it otherwise. Tests replace it.
var statusRecordOwner = func(path string) (uint32, string, error) {
	if isSystemStatusPath(path) {
		uid, _, err := lookupRelayAccountRule()
		if err != nil {
			return 0, "", err
		}
		user, _ := Account()
		return uid, "the relay account " + user, nil
	}
	euid := uint32(os.Geteuid())
	return euid, fmt.Sprintf("the account reading it (%d)", euid), nil
}

// isSystemStatusPath reports whether path is a serving system-level relay's
// status record.
func isSystemStatusPath(path string) bool {
	dir := "/run/peers-relay"
	if goos == "darwin" {
		dir = "/var/lib/peers-relay/run"
	}
	return path == filepath.Join(dir, "relay-status.json")
}

// usageRecordOwner returns the account a usage record at path must belong to:
// the relay account for a system-level relay's usage file, because the relay
// writes it as that account, and the account reading it at the user level. The
// level decides it, because relay.data_dir can place a system-level usage file
// outside /var/lib/peers-relay/. Tests replace it.
var usageRecordOwner = func(level Level, path string) (uint32, string, error) {
	if level == LevelSystem {
		uid, _, err := lookupRelayAccountRule()
		if err != nil {
			return 0, "", err
		}
		user, _ := Account()
		return uid, "the relay account " + user, nil
	}
	euid := uint32(os.Geteuid())
	return euid, fmt.Sprintf("the account reading it (%d)", euid), nil
}

// readStatusOwnedBy opens and decodes the record at path, requiring a regular
// file owned by owner. ownerText names the required owner in a refusal.
func readStatusOwnedBy(path string, owner uint32, ownerText string) (Status, error) {
	f, info, err := openOwned(path, owner, func(problem openProblem, info os.FileInfo, uid uint32) error {
		switch problem {
		case openSymlinkRefused:
			return fmt.Errorf("%s is a symbolic link; the status record must be a regular file", path)
		case openNotRegularRefused:
			return fmt.Errorf("%s is not a regular file; the status record must be a regular file", path)
		default:
			return fmt.Errorf("%s is owned by user %d, not by %s; the status record must be owned by %s", path, uid, ownerText, ownerText)
		}
	})
	if err != nil {
		return Status{}, err
	}
	defer func() { _ = f.Close() }()
	if mode := info.Mode().Perm(); mode&0o022 != 0 {
		return Status{}, fmt.Errorf("%s has mode %04o; the status record must grant no write permission for group or others", path, mode)
	}
	if info.Size() > statusFileMaxSize {
		return Status{}, fmt.Errorf("%s is %d bytes; the status record must be at most %d bytes", path, info.Size(), statusFileMaxSize)
	}
	data, err := io.ReadAll(io.LimitReader(f, statusFileMaxSize+1))
	if err != nil {
		return Status{}, fmt.Errorf("cannot read the status record %s: %w", path, err)
	}
	if len(data) > statusFileMaxSize {
		return Status{}, fmt.Errorf("%s is larger than %d bytes; the status record must be at most %d bytes", path, statusFileMaxSize, statusFileMaxSize)
	}
	var st Status
	if err := json.Unmarshal(data, &st); err != nil {
		return Status{}, statusDecodeError(path, data)
	}
	return st, nil
}

// ReadV1SystemStatus reads the status record at path with the checks of
// ReadStatus, requiring the record to be owned by root because a relay holding
// as root, or a relay of relay protocol version 1 at the system level, writes
// it.
func ReadV1SystemStatus(path string) (Status, error) {
	return readStatusOwnedBy(path, 0, "root")
}

// readCheckedFile reads a relay record file at path with the checks the status
// record and the usage file share: no symbolic link is followed, the file is a
// regular file of the required owner, granting group and others no write
// permission and no larger than maxSize. The level decides the required owner of
// a usage file. kind names the file in a refusal, which never quotes the
// content. A missing file returns an error for which errors.Is(err,
// fs.ErrNotExist) holds.
func readCheckedFile(level Level, path, kind string, maxSize int64) ([]byte, error) {
	owner, ownerText, err := usageRecordOwner(level, path)
	if err != nil {
		return nil, err
	}
	f, info, err := openOwned(path, owner, func(problem openProblem, info os.FileInfo, uid uint32) error {
		switch problem {
		case openSymlinkRefused:
			return fmt.Errorf("%s is a symbolic link; the %s must be a regular file", path, kind)
		case openNotRegularRefused:
			return fmt.Errorf("%s is not a regular file; the %s must be a regular file", path, kind)
		default:
			return fmt.Errorf("%s is owned by user %d, not by %s; the %s must be owned by %s", path, uid, ownerText, kind, ownerText)
		}
	})
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	if mode := info.Mode().Perm(); mode&0o022 != 0 {
		return nil, fmt.Errorf("%s has mode %04o; the %s must grant no write permission for group or others", path, mode, kind)
	}
	if info.Size() > maxSize {
		return nil, fmt.Errorf("%s is %d bytes; the %s must be at most %d bytes", path, info.Size(), kind, maxSize)
	}
	data, err := io.ReadAll(io.LimitReader(f, maxSize+1))
	if err != nil {
		return nil, fmt.Errorf("cannot read the %s %s: %w", kind, path, err)
	}
	if int64(len(data)) > maxSize {
		return nil, fmt.Errorf("%s is larger than %d bytes; the %s must be at most %d bytes", path, maxSize, kind, maxSize)
	}
	return data, nil
}

// ReadUsage reads the usage file at path. It opens the file without following
// a symbolic link and accepts only a regular file owned by the account running
// the command, or by the relay account for a system-level relay's usage file,
// granting group and others no write permission and no larger than 16 MiB; a
// refusal names the path and the condition and never quotes the file's content.
// A missing file returns an error for which errors.Is(err, fs.ErrNotExist)
// holds. The counters are the persisted ones, with the held counts zero.
func ReadUsage(level Level, path string) (SavedUsage, error) {
	data, err := readCheckedFile(level, path, "usage file", usageMaxSize)
	if err != nil {
		return SavedUsage{}, err
	}
	file, err := decodeUsage(data)
	if err != nil {
		return SavedUsage{}, fmt.Errorf("%s %s", path, err)
	}
	saved := SavedUsage{
		SavedAt: file.SavedAt,
		Users:   make(map[string]UserUsage, len(file.Users)),
	}
	for name, user := range file.Users {
		saved.Users[name] = UserUsage{
			User:                     name,
			BytesSent:                user.BytesSent,
			RelayedConnectionsOpened: user.RelayedConnectionsOpened,
			Throttled:                time.Duration(user.ThrottledMS) * time.Millisecond,
			Since:                    user.Since,
			QuotaUsed:                user.QuotaUsed,
		}
	}
	return saved, nil
}

// UsageForListing decides where `peers-relay user list` reads each relay
// user's usage from: the status record of a live relay, or the usage file when
// no relay runs. A record that exists but cannot be read sets Unavailable and
// the command does not fall back to the usage file, since whether the relay
// runs is then unknown.
func UsageForListing(p Paths) UsageListing {
	st, err := ReadStatus(p.StatusFile)
	switch {
	case err == nil && procsig.Alive(st.PID):
		users := make(map[string]UserUsage, len(st.Usage))
		for _, u := range st.Usage {
			users[u.User] = u
		}
		return UsageListing{Running: true, Users: users}
	case err != nil && !errors.Is(err, fs.ErrNotExist):
		return UsageListing{Unavailable: err.Error()}
	}
	dir := p.DataDir
	if named, set, derr := DataDirInFile(p.ConfigFile); derr != nil {
		return UsageListing{Unavailable: derr.Error()}
	} else if set {
		dir = named
	}
	saved, err := ReadUsage(p.Level, filepath.Join(dir, usageName))
	switch {
	case err == nil:
		return UsageListing{SavedAt: saved.SavedAt, Users: saved.Users}
	case errors.Is(err, fs.ErrNotExist):
		return UsageListing{NoneSaved: true}
	default:
		return UsageListing{Unavailable: err.Error()}
	}
}

// statusDecodeError returns the refusal of a record that does not decode. A
// field that fails names itself and never quotes its value, because a failed
// time or number would put the file's content into the error text.
func statusDecodeError(path string, data []byte) error {
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		return fmt.Errorf("%s is not a valid status record: it is not a JSON object", path)
	}
	if field := statusFailedField(raw); field != "" {
		return fmt.Errorf("%s is not a valid status record: field %q is invalid", path, field)
	}
	return fmt.Errorf("%s is not a valid status record", path)
}

// statusFailedField returns the JSON name of the first field that does not
// decode on its own, or "" when every field decodes. A name that matches no
// field is ignored, as the full decode ignores it.
func statusFailedField(raw map[string]json.RawMessage) string {
	t := reflect.TypeOf(Status{})
	for i := 0; i < t.NumField(); i++ {
		f := t.Field(i)
		name, _, _ := strings.Cut(f.Tag.Get("json"), ",")
		if name == "" || name == "-" {
			continue
		}
		value, ok := raw[name]
		if !ok {
			continue
		}
		if err := json.Unmarshal(value, reflect.New(f.Type).Interface()); err != nil {
			return name
		}
	}
	return ""
}

// statusWriter writes the status record file of a running relay.
type statusWriter struct {
	srv     *relayserver.Server
	prog    *program
	path    string
	version string
	level   string
	log     *slog.Logger
	now     func() time.Time
	ticker  func(time.Duration) relayTicker

	availMu sync.RWMutex
	avail   func() string

	startedAt time.Time
	last      Status
	lastWrite time.Time

	stopCh   chan struct{}
	stopOnce sync.Once
	done     chan struct{}
}

// startStatus writes the first status record once the listener is bound and
// starts the writer. It returns an error when the first write fails.
func startStatus(ctx context.Context, prog *program, paths Paths, version string, log *slog.Logger) (*statusWriter, error) {
	w := &statusWriter{
		srv:       prog.server,
		prog:      prog,
		path:      paths.StatusFile,
		version:   version,
		level:     levelName(paths.Level),
		log:       log,
		now:       statusNow,
		ticker:    newStatusTicker,
		startedAt: statusNow().UTC(),
		stopCh:    make(chan struct{}),
		done:      make(chan struct{}),
	}
	if err := w.write(w.now()); err != nil {
		return nil, err
	}
	go w.run(ctx)
	return w, nil
}

// levelName returns the status record's level field.
func levelName(level Level) string {
	if level == LevelSystem {
		return "system"
	}
	return "user"
}

// setAvailable names the function the record reads available_version from; nil
// means empty. It is called before the writer's goroutine starts and at any
// later point.
func (w *statusWriter) setAvailable(f func() string) {
	w.availMu.Lock()
	w.avail = f
	w.availMu.Unlock()
}

func (w *statusWriter) available() string {
	w.availMu.RLock()
	f := w.avail
	w.availMu.RUnlock()
	if f == nil {
		return ""
	}
	return f()
}

// run rewrites the record once a second when something changed and at least
// every ten seconds, until the context or stop ends it.
func (w *statusWriter) run(ctx context.Context) {
	defer close(w.done)
	ticker := w.ticker(statusInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-w.stopCh:
			return
		case <-ticker.C():
			w.maybeWrite(w.now())
		}
	}
}

// stop ends the writer, waits until it has returned, and removes the record.
// The record stays while the relay shuts down and goes before the lock is
// released.
func (w *statusWriter) stop() {
	w.stopOnce.Do(func() { close(w.stopCh) })
	<-w.done
	w.remove()
}

// maybeWrite writes the record when a field other than updated_at changed or
// ten seconds passed, but never more than once a second.
func (w *statusWriter) maybeWrite(now time.Time) {
	next := w.snapshot(now.UTC())
	if next.sameExceptUpdated(w.last) && now.Sub(w.lastWrite) < statusMaxAge {
		return
	}
	if now.Sub(w.lastWrite) < statusInterval && !w.lastWrite.IsZero() {
		return
	}
	if err := w.write(now); err != nil {
		w.log.Warn("relay: cannot write the status record", "path", w.path, "error", err)
	}
}

// write snapshots the relay and atomically replaces the record.
func (w *statusWriter) write(now time.Time) error {
	st := w.snapshot(now.UTC())
	if err := writeStatusFile(w.path, st); err != nil {
		return fmt.Errorf("cannot write the status record %s: %w", w.path, err)
	}
	w.last = st
	w.lastWrite = now
	return nil
}

// snapshot returns the record's fields at one moment from the engine's
// snapshot and the program's state.
func (w *statusWriter) snapshot(now time.Time) Status {
	snap := w.srv.Snapshot()
	users, keys, usersDigest := w.prog.usersStatus()
	usersWatch, failedSince, checkedAt, usersError := w.prog.usersWatchStatus()
	configError, pendingRestart, obsoleteKeys, configDigest := w.prog.configStatus()
	memory, memoryCaps := w.prog.memoryStatus()

	warnings := make([]Warning, 0, len(snap.Warnings)+4)
	for _, warning := range snap.Warnings {
		warnings = append(warnings, Warning{Code: warning.Code, Message: warning.Message})
	}
	warnings = append(warnings, w.prog.warnings(memoryCaps)...)
	w.prog.syncWarningLines()

	st := Status{
		PID:                       os.Getpid(),
		Version:                   w.version,
		AvailableVersion:          w.available(),
		Level:                     w.level,
		StartedAt:                 w.startedAt,
		UpdatedAt:                 now,
		Listen:                    w.prog.listen,
		DataDir:                   w.prog.dataDir,
		Address:                   w.prog.startCfg.address,
		TLS:                       string(w.prog.mode),
		ProtocolVersions:          []int{2},
		Users:                     users,
		Keys:                      keys,
		UsersDigest:               usersDigest,
		ConfigDigest:              configDigest,
		UsersWatch:                usersWatch,
		UsersWatchFailedSince:     timePtr(failedSince),
		UsersCheckedAt:            timePtr(checkedAt),
		UsersError:                usersError,
		ConfigError:               configError,
		PendingRestart:            pendingRestart,
		ObsoleteKeys:              obsoleteKeys,
		Connections:               snap.Connections,
		Unauthenticated:           snap.Unauthenticated,
		Evictions:                 snap.Evictions,
		Registrations:             snap.Registrations,
		PendingDials:              snap.PendingDials,
		RelayedConnections:        snap.RelayedConnections,
		MaxRelayedConnections:     snap.MaxRelayedConnections,
		ThrottledConnections:      snap.ThrottledConnections,
		RelayThrottledConnections: snap.RelayThrottledConnections,
		BytesForwarded:            snap.BytesForwarded,
		Memory:                    memory,
		Warnings:                  warnings,
		Usage: usageRecordsWithQuota(w.prog.users.Load(), snap.Usage, func(user string) (int64, time.Time) {
			cfg := w.prog.cfg.Load()
			if cfg == nil {
				return 0, time.Time{}
			}
			lim := cfg.relayLimits(user)
			if lim.Quota <= 0 {
				return 0, time.Time{}
			}
			return lim.Quota, quotaResetsAt(lim.QuotaPeriod, snap.Now)
		}),
	}
	if w.prog.mode == relayserver.ModeSelfSigned {
		st.SelfSignedNotAfter = w.prog.selfSignedNotAfter()
	}
	return st
}

// remove deletes the record, ignoring a missing file.
func (w *statusWriter) remove() {
	if err := os.Remove(w.path); err != nil && !os.IsNotExist(err) {
		w.log.Warn("relay: cannot remove the status record", "path", w.path, "error", err)
	}
}

// sameExceptUpdated reports whether every field but the times a record writes on
// its own is equal. UsersCheckedAt changes with every comparison and must not by
// itself cause a write. A usage record's byte and time counters are refreshed at
// the ten-second writes, so only its held counts and the listed users count as a
// change here.
func (s Status) sameExceptUpdated(other Status) bool {
	s.UpdatedAt = time.Time{}
	other.UpdatedAt = time.Time{}
	s.UsersCheckedAt = nil
	other.UsersCheckedAt = nil
	s.Usage = usageHeldCounts(s.Usage)
	other.Usage = usageHeldCounts(other.Usage)
	return reflect.DeepEqual(s, other)
}

// usageHeldCounts returns copies of in holding only the fields that make a
// change of the record: the user and the counts it holds now.
func usageHeldCounts(in []UserUsage) []UserUsage {
	out := make([]UserUsage, len(in))
	for i, u := range in {
		out[i] = UserUsage{
			User:               u.User,
			Registrations:      u.Registrations,
			RelayedConnections: u.RelayedConnections,
			ControlConnections: u.ControlConnections,
			Quota:              u.Quota,
		}
	}
	return out
}

// quotaResetsAt returns the end of the UTC quota period containing now.
func quotaResetsAt(period relayserver.QuotaPeriod, now time.Time) time.Time {
	t := now.UTC()
	switch period {
	case relayserver.QuotaPeriodDay:
		return time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, time.UTC).AddDate(0, 0, 1)
	case relayserver.QuotaPeriodWeek:
		sinceMonday := (int(t.Weekday()) + 6) % 7
		return time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, time.UTC).AddDate(0, 0, -sinceMonday).AddDate(0, 0, 7)
	default:
		return time.Date(t.Year(), t.Month(), 1, 0, 0, 0, 0, time.UTC).AddDate(0, 1, 0)
	}
}

// timePtr returns a pointer to t, or nil when t is zero.
func timePtr(t time.Time) *time.Time {
	if t.IsZero() {
		return nil
	}
	return &t
}

// fillZeroArrays replaces a nil slice with an empty one so that the record
// writes every array field as an array even when it holds nothing.
func (s *Status) fillZeroArrays() {
	if s.ProtocolVersions == nil {
		s.ProtocolVersions = []int{}
	}
	if s.PendingRestart == nil {
		s.PendingRestart = []string{}
	}
	if s.ObsoleteKeys == nil {
		s.ObsoleteKeys = []string{}
	}
	if s.Warnings == nil {
		s.Warnings = []Warning{}
	}
	if s.Usage == nil {
		s.Usage = []UserUsage{}
	}
}

// writeStatusFile replaces path with st through a temporary file in the same
// directory, fsynced and renamed.
func writeStatusFile(path string, st Status) error {
	st.fillZeroArrays()
	data, err := json.Marshal(st)
	if err != nil {
		return err
	}
	data = append(data, '\n')
	dir := filepath.Dir(path)
	f, err := os.CreateTemp(dir, ".relay-status-*")
	if err != nil {
		return err
	}
	tmp := f.Name()
	defer func() { _ = os.Remove(tmp) }()
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Chmod(tmp, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// holdingStatusWriter writes the status record of a relay that holds without a
// listener. The record is static while it holds, so the writer rewrites it at
// least every statusMaxAge and removes it on stop.
type holdingStatusWriter struct {
	path      string
	version   string
	level     string
	obsolete  []string
	warnings  []Warning
	log       *slog.Logger
	now       func() time.Time
	ticker    func(time.Duration) relayTicker
	startedAt time.Time
	lastWrite time.Time

	stopCh   chan struct{}
	stopOnce sync.Once
	done     chan struct{}
}

// startHoldingStatus writes the first holding record and starts the writer.
func startHoldingStatus(ctx context.Context, path, version, level string, obsolete []string, warnings []Warning, log *slog.Logger) (*holdingStatusWriter, error) {
	w := &holdingStatusWriter{
		path:      path,
		version:   version,
		level:     level,
		obsolete:  obsolete,
		warnings:  warnings,
		log:       log,
		now:       statusNow,
		ticker:    newStatusTicker,
		startedAt: statusNow().UTC(),
		stopCh:    make(chan struct{}),
		done:      make(chan struct{}),
	}
	if err := w.write(w.now()); err != nil {
		return nil, err
	}
	go w.run(ctx)
	return w, nil
}

// run keeps the record fresh until the context or stop ends it.
func (w *holdingStatusWriter) run(ctx context.Context) {
	defer close(w.done)
	ticker := w.ticker(statusInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-w.stopCh:
			return
		case <-ticker.C():
			if w.now().Sub(w.lastWrite) >= statusMaxAge {
				if err := w.write(w.now()); err != nil {
					w.log.Warn("relay: cannot write the status record", "path", w.path, "error", err)
				}
			}
		}
	}
}

// stop ends the writer, waits until it has returned, and removes the record.
func (w *holdingStatusWriter) stop() {
	w.stopOnce.Do(func() { close(w.stopCh) })
	<-w.done
	w.remove()
}

// write snapshots the holding record and atomically replaces the file.
func (w *holdingStatusWriter) write(now time.Time) error {
	st := Status{
		PID:              os.Getpid(),
		Version:          w.version,
		Level:            w.level,
		StartedAt:        w.startedAt,
		UpdatedAt:        now.UTC(),
		ProtocolVersions: []int{2},
		ObsoleteKeys:     append([]string(nil), w.obsolete...),
		Warnings:         append([]Warning(nil), w.warnings...),
	}
	if err := writeStatusFile(w.path, st); err != nil {
		return fmt.Errorf("cannot write the status record %s: %w", w.path, err)
	}
	w.lastWrite = now
	return nil
}

// remove deletes the record, ignoring a missing file.
func (w *holdingStatusWriter) remove() {
	if err := os.Remove(w.path); err != nil && !os.IsNotExist(err) {
		w.log.Warn("relay: cannot remove the status record", "path", w.path, "error", err)
	}
}
