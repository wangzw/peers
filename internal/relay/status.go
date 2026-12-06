package relay

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"time"

	"github.com/wangzw/peers/internal/relay/relayusers"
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

// Status is the relay's status record file. Readers ignore unknown fields. The
// writer writes every field even at zero except the conditional ones, so a
// reader never sees a missing key for a zero value.
type Status struct {
	PID                       int        `json:"pid"`
	Version                   string     `json:"version"`
	AvailableVersion          string     `json:"available_version"`
	Level                     string     `json:"level"`
	StartedAt                 time.Time  `json:"started_at"`
	UpdatedAt                 time.Time  `json:"updated_at"`
	Listen                    string     `json:"listen"`
	Address                   string     `json:"address"`
	TLS                       string     `json:"tls"`
	SelfSignedNotAfter        *time.Time `json:"self_signed_not_after,omitempty"`
	ProtocolVersions          []int      `json:"protocol_versions"`
	Users                     int        `json:"users"`
	Keys                      int        `json:"keys"`
	UsersDigest               string     `json:"users_digest"`
	UsersWatch                string     `json:"users_watch"`
	UsersWatchFailedSince     *time.Time `json:"users_watch_failed_since,omitempty"`
	UsersCheckedAt            *time.Time `json:"users_checked_at"`
	UsersError                string     `json:"users_error,omitempty"`
	ConfigError               string     `json:"config_error,omitempty"`
	PendingRestart            []string   `json:"pending_restart"`
	ObsoleteKeys              []string   `json:"obsolete_keys"`
	Connections               int        `json:"connections"`
	Unauthenticated           int        `json:"unauthenticated"`
	Evictions                 int        `json:"evictions"`
	Registrations             int        `json:"registrations"`
	PendingDials              int        `json:"pending_dials"`
	RelayedConnections        int        `json:"relayed_connections"`
	MaxRelayedConnections     int        `json:"max_relayed_connections"`
	ThrottledConnections      int        `json:"throttled_connections"`
	RelayThrottledConnections int        `json:"relay_throttled_connections"`
	BytesForwarded            int64      `json:"bytes_forwarded"`
	Warnings                  []Warning  `json:"warnings"`
}

// ReadStatus reads the status record file at path. It opens the file without
// following a symbolic link and accepts only a regular file owned by the
// account running the command, granting group and others no write permission
// and no larger than 16 MiB; a refusal names the path and the condition and
// never quotes the file's content. A missing file returns an error for which
// errors.Is(err, fs.ErrNotExist) holds. Unknown fields are ignored.
func ReadStatus(path string) (Status, error) {
	owner := uint32(os.Geteuid())
	f, info, err := openOwned(path, owner, func(problem openProblem, info os.FileInfo, uid uint32) error {
		switch problem {
		case openSymlinkRefused:
			return fmt.Errorf("%s is a symbolic link; the status record must be a regular file", path)
		case openNotRegularRefused:
			return fmt.Errorf("%s is not a regular file; the status record must be a regular file", path)
		default:
			return fmt.Errorf("%s is owned by user %d, not by the account reading it (%d); the status record must be owned by the account that reads it", path, uid, owner)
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
	srv     *server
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
func startStatus(ctx context.Context, srv *server, paths Paths, version string, log *slog.Logger) (*statusWriter, error) {
	w := &statusWriter{
		srv:       srv,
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
	defer w.remove()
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

// stop ends the writer and waits until it has returned.
func (w *statusWriter) stop() {
	w.stopOnce.Do(func() { close(w.stopCh) })
	<-w.done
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

// snapshot returns the record's fields at one moment.
func (w *statusWriter) snapshot(now time.Time) Status {
	users, keys, usersDigest := w.srv.usersStatus()
	usersWatch, failedSince, checkedAt, usersError := w.srv.usersWatchStatus()
	registrations, relayed, throttled := w.srv.statusCounts()
	return Status{
		PID:                   os.Getpid(),
		Version:               w.version,
		AvailableVersion:      w.available(),
		Level:                 w.level,
		StartedAt:             w.startedAt,
		UpdatedAt:             now,
		Listen:                w.srv.addr(),
		Users:                 users,
		Keys:                  keys,
		UsersDigest:           usersDigest,
		UsersWatch:            usersWatch,
		UsersWatchFailedSince: timePtr(failedSince),
		UsersCheckedAt:        timePtr(checkedAt),
		UsersError:            usersError,
		Registrations:         registrations,
		RelayedConnections:    relayed,
		ThrottledConnections:  throttled,
	}
}

// remove deletes the record, ignoring a missing file.
func (w *statusWriter) remove() {
	if err := os.Remove(w.path); err != nil && !os.IsNotExist(err) {
		w.log.Warn("relay: cannot remove the status record", "path", w.path, "error", err)
	}
}

// sameExceptUpdated reports whether every field but the times a record writes on
// its own is equal. UsersCheckedAt changes with every comparison and must not by
// itself cause a write.
func (s Status) sameExceptUpdated(other Status) bool {
	s.UpdatedAt = time.Time{}
	other.UpdatedAt = time.Time{}
	s.UsersCheckedAt = nil
	other.UsersCheckedAt = nil
	return reflect.DeepEqual(s, other)
}

// timePtr returns a pointer to t, or nil when t is zero.
func timePtr(t time.Time) *time.Time {
	if t.IsZero() {
		return nil
	}
	return &t
}

// writeStatusFile replaces path with st through a temporary file in the same
// directory, fsynced and renamed.
func writeStatusFile(path string, st Status) error {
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

// setUsers records the adopted users and keys file.
func (s *server) setUsers(f *relayusers.File) {
	s.users.Store(f)
}

// usersStatus returns the user and key counts of the adopted users and keys
// file and the file's digest. Every user counts, and so does every key that is
// not revoked, disabled users' keys included.
func (s *server) usersStatus() (users, keys int, digest string) {
	f := s.users.Load()
	if f == nil {
		return 0, 0, ""
	}
	users = len(f.Users)
	for _, u := range f.Users {
		for _, k := range u.Keys {
			if k.Revoked.IsZero() {
				keys++
			}
		}
	}
	return users, keys, f.Digest
}

// adoptedUsersDigest returns the digest of the adopted users and keys file.
func (s *server) adoptedUsersDigest() string {
	f := s.users.Load()
	if f == nil {
		return ""
	}
	return f.Digest
}

// setUsersWatchOK records that watching the users file works and clears the
// failure time.
func (s *server) setUsersWatchOK() {
	s.watchMu.Lock()
	s.usersWatch = "ok"
	s.usersWatchFailedSince = time.Time{}
	s.watchMu.Unlock()
}

// setUsersWatchFailed records that watching the users file failed, keeping the
// time it first failed.
func (s *server) setUsersWatchFailed(reason string, now time.Time) {
	s.watchMu.Lock()
	s.usersWatch = "failed: " + reason
	if s.usersWatchFailedSince.IsZero() {
		s.usersWatchFailedSince = now
	}
	s.watchMu.Unlock()
}

// setUsersCheckedAt records the last comparison of the file's digest.
func (s *server) setUsersCheckedAt(now time.Time) {
	s.watchMu.Lock()
	s.usersCheckedAt = now
	s.watchMu.Unlock()
}

// setUsersError records why the users file on disk is not adopted, or clears it
// when reason is empty.
func (s *server) setUsersError(reason string) {
	s.watchMu.Lock()
	s.usersError = reason
	s.watchMu.Unlock()
}

// usersWatchStatus returns the users watch state for the status record.
func (s *server) usersWatchStatus() (watch string, failedSince, checkedAt time.Time, usersError string) {
	s.watchMu.Lock()
	defer s.watchMu.Unlock()
	return s.usersWatch, s.usersWatchFailedSince, s.usersCheckedAt, s.usersError
}

// statusCounts returns the registration, relayed-connection and currently
// throttled counts in one critical section of the state mutex.
func (s *server) statusCounts() (registrations, relayed, throttled int) {
	s.keys.mu.Lock()
	defer s.keys.mu.Unlock()
	return len(s.registrations), len(s.relayed), s.limits.throttledWaiting
}
