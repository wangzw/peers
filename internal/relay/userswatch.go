package relay

import (
	"context"
	"errors"
	"io/fs"
	"log/slog"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"github.com/fsnotify/fsnotify"

	"github.com/wangzw/peers/internal/relay/relayusers"
)

const (
	// usersWatchDigestInterval is how often the file's digest is compared with
	// the adopted content while the watch works.
	usersWatchDigestInterval = time.Minute
	// usersWatchFailureInterval is how often the file is read while its watch
	// has failed.
	usersWatchFailureInterval = 2 * time.Second
	// usersWatchRetryInterval is how often setting the watch up is retried.
	usersWatchRetryInterval = time.Minute
)

// usersFileWatcher is the part of fsnotify.Watcher the users watch uses.
type usersFileWatcher interface {
	Add(string) error
	Close() error
	Events() <-chan fsnotify.Event
	Errors() <-chan error
}

// realUsersFileWatcher adapts fsnotify.Watcher to the watcher interface.
type realUsersFileWatcher struct{ *fsnotify.Watcher }

func (w realUsersFileWatcher) Events() <-chan fsnotify.Event { return w.Watcher.Events }
func (w realUsersFileWatcher) Errors() <-chan error          { return w.Watcher.Errors }

// The seams a test replaces to drive the watch's clock, tickers and failure;
// production code never replaces them.
var (
	usersWatchNow       = time.Now
	newUsersFileWatcher = func() (usersFileWatcher, error) {
		fsw, err := fsnotify.NewWatcher()
		if err != nil {
			return nil, err
		}
		return realUsersFileWatcher{fsw}, nil
	}
	newUsersWatchTicker = func(d time.Duration) relayTicker { return realRelayTicker{time.NewTicker(d)} }
)

// usersWatcher rereads the users and keys file when it changes, compares its
// digest once a minute, and falls back to reading it every 2 seconds while its
// watch has failed.
type usersWatcher struct {
	ctx   context.Context
	prog  *program
	paths Paths
	rule  fileRule
	log   *slog.Logger

	mode   string // PEERS_TEST_RELAY_USERS_WATCH, read once at start
	silent bool
	fsw    usersFileWatcher

	stopCh   chan struct{}
	stopOnce sync.Once
	done     chan struct{}
}

// startUsersWatch puts the watch in place, reads the file once as a reload
// would, and serves changes until the context ends or stop is called.
func startUsersWatch(ctx context.Context, prog *program, paths Paths, log *slog.Logger) *usersWatcher {
	w := &usersWatcher{
		ctx:    ctx,
		prog:   prog,
		paths:  paths,
		rule:   prog.fileRule,
		log:    log,
		mode:   usersWatchInjection(),
		stopCh: make(chan struct{}),
		done:   make(chan struct{}),
	}
	if err := w.setUp(); err != nil {
		w.fail(err)
	} else {
		prog.setUsersWatchOK()
	}
	// Read once after the watch is in place, so a change between Run's first
	// load and the watch is not lost.
	w.reload()
	go w.run()
	return w
}

// setUp creates the watcher and adds the users file's directory. It reports
// success without a watcher in the injected silent mode.
func (w *usersWatcher) setUp() error {
	switch w.mode {
	case "fail":
		return usersWatchInjectedFailure()
	case "silent":
		w.silent = true
		return nil
	}
	fsw, err := newUsersFileWatcher()
	if err != nil {
		return err
	}
	if err := fsw.Add(filepath.Dir(w.paths.UsersFile)); err != nil {
		_ = fsw.Close()
		return err
	}
	w.fsw = fsw
	return nil
}

// fail records a watch that has failed and switches to the 2-second reading.
func (w *usersWatcher) fail(cause error) {
	if w.fsw != nil {
		_ = w.fsw.Close()
		w.fsw = nil
	}
	w.log.Warn("relay: users file watch failed; reading the file every 2 seconds", "error", cause)
	w.prog.setUsersWatchFailed(cause.Error(), usersWatchNow())
}

// retry tries to restore the watch and reports whether it works again.
func (w *usersWatcher) retry() bool {
	if err := w.setUp(); err != nil {
		w.prog.setUsersWatchFailed(err.Error(), usersWatchNow())
		return false
	}
	w.log.Info("relay: users file watch restored")
	w.prog.setUsersWatchOK()
	return true
}

// stop ends the watcher and waits until its goroutine has returned. It is safe
// after the watcher already ended with its context.
func (w *usersWatcher) stop() {
	w.stopOnce.Do(func() { close(w.stopCh) })
	<-w.done
}

// run serves filesystem events, compares the file's digest, and reads the file
// every 2 seconds while the watch has failed.
func (w *usersWatcher) run() {
	defer close(w.done)
	digestTicker := newUsersWatchTicker(usersWatchDigestInterval)
	failureTicker := newUsersWatchTicker(usersWatchFailureInterval)
	retryTicker := newUsersWatchTicker(usersWatchRetryInterval)
	defer digestTicker.Stop()
	defer failureTicker.Stop()
	defer retryTicker.Stop()
	deb := newRelayDebounce()
	failed := w.fsw == nil && !w.silent
	// restore asks the next debounced reread to add the users file's own watch
	// again. kqueue stops tracking a file it could not open and adding the
	// watched directory again does not scan it again.
	restore := false
	for {
		var events <-chan fsnotify.Event
		var errs <-chan error
		if w.fsw != nil {
			events = w.fsw.Events()
			errs = w.fsw.Errors()
		}
		var digestCh, failureCh <-chan time.Time
		if failed {
			failureCh = failureTicker.C()
		} else {
			digestCh = digestTicker.C()
		}
		select {
		case <-w.ctx.Done():
			deb.stop()
			w.close()
			return
		case <-w.stopCh:
			deb.stop()
			w.close()
			return
		case ev, ok := <-events:
			if !ok {
				w.fail(errors.New("the users file watcher stopped"))
				failed = true
				continue
			}
			if ev.Op&(fsnotify.Write|fsnotify.Create|fsnotify.Rename|fsnotify.Remove) == 0 {
				continue
			}
			if samePath(ev.Name, w.paths.UsersFile) {
				restore = true
				deb.arm()
			}
		case <-deb.c:
			deb.fired()
			if restore && w.fsw != nil {
				restore = false
				if err := w.fsw.Add(w.paths.UsersFile); err != nil {
					w.fail(err)
					failed = true
				}
			}
			w.reload()
		case err, ok := <-errs:
			if !ok {
				w.fail(errors.New("the users file watcher stopped"))
				failed = true
				continue
			}
			// The backend can report a file in the watched directory it cannot
			// open. It then stops tracking that file and reports no event for it,
			// so the error also schedules the reread an event would.
			if errors.Is(err, fs.ErrPermission) {
				w.log.Warn("relay: users file watch reported a permission error; keeping the watch", "path", w.paths.UsersFile, "error", err)
				restore = true
				deb.arm()
				continue
			}
			w.fail(err)
			failed = true
		case <-digestCh:
			w.compare()
		case <-failureCh:
			w.compare()
		case <-retryTicker.C():
			if failed {
				failed = !w.retry()
			}
		}
	}
}

func (w *usersWatcher) close() {
	if w.fsw != nil {
		_ = w.fsw.Close()
		w.fsw = nil
	}
}

// compare reads the file and adopts a content whose digest differs from the
// adopted one. A read or validation failure is recorded as users_error and
// changes nothing.
func (w *usersWatcher) compare() {
	w.prog.setUsersCheckedAt(usersWatchNow())
	f, err := loadUsersChecked(w.paths.UsersFile, w.rule)
	if err != nil {
		w.prog.setUsersError(err.Error())
		return
	}
	if f.Digest == w.prog.adoptedUsersDigest() {
		w.prog.setUsersError("")
		return
	}
	w.log.Warn("relay: users file change found by the digest check", "path", w.paths.UsersFile)
	w.adopt(f)
}

// reload reads the users and keys file, adopts a valid one and closes every
// connection authenticated with a key it no longer holds. An invalid file is
// logged with its path and reason and changes nothing.
func (w *usersWatcher) reload() {
	w.prog.setUsersCheckedAt(usersWatchNow())
	f, err := loadUsersChecked(w.paths.UsersFile, w.rule)
	if err != nil {
		w.log.Error("relay: users and keys file not adopted; keeping the previous file",
			"path", w.paths.UsersFile, "error", err)
		w.prog.setUsersError(err.Error())
		return
	}
	w.adopt(f)
	w.log.Debug("relay: users and keys reloaded", "path", w.paths.UsersFile, "users", len(f.Users))
}

// adopt installs a valid file and clears users_error.
func (w *usersWatcher) adopt(f *relayusers.File) {
	if changes := usersChanges(w.prog.users.Load(), f); len(changes) > 0 {
		w.log.Info("relay: users changed", "path", w.paths.UsersFile, "changes", changes)
	}
	adoptUsersFile(f, w.prog)
	w.prog.setUsersError("")
}

// usersChanges returns the users added, removed, disabled and enabled and the
// keys issued and revoked between old and now, sorted by user and key id. A key
// absent from now counts as revoked, and a key counts only by id, never by its
// hash.
func usersChanges(old, now *relayusers.File) []string {
	oldUsers := usersByName(old)
	nowUsers := usersByName(now)
	var changes []string
	for _, name := range unionNames(oldUsers, nowUsers) {
		before, hadBefore := oldUsers[name]
		after, hasAfter := nowUsers[name]
		switch {
		case hadBefore && !hasAfter:
			changes = append(changes, "user removed: "+name)
		case !hadBefore && hasAfter:
			changes = append(changes, "user added: "+name)
			changes = append(changes, keyChanges(name, relayusers.User{}, after)...)
		case hadBefore && hasAfter:
			if !before.Disabled && after.Disabled {
				changes = append(changes, "user disabled: "+name)
			}
			if before.Disabled && !after.Disabled {
				changes = append(changes, "user enabled: "+name)
			}
			changes = append(changes, keyChanges(name, before, after)...)
		}
	}
	return changes
}

// keyChanges returns the keys of one user that were issued or revoked.
func keyChanges(user string, before, after relayusers.User) []string {
	oldKeys := keysByID(before)
	newKeys := keysByID(after)
	var changes []string
	for _, id := range unionNames(oldKeys, newKeys) {
		oldKey, hadOld := oldKeys[id]
		newKey, hasNew := newKeys[id]
		switch {
		case !hadOld && hasNew:
			changes = append(changes, "key issued: "+id+" ("+user+")")
		case hadOld && !hasNew:
			changes = append(changes, "key revoked: "+id+" ("+user+")")
		case hadOld && hasNew && oldKey.Revoked.IsZero() && !newKey.Revoked.IsZero():
			changes = append(changes, "key revoked: "+id+" ("+user+")")
		}
	}
	return changes
}

// usersByName indexes a users file by user name; a nil file holds no user.
func usersByName(f *relayusers.File) map[string]relayusers.User {
	users := make(map[string]relayusers.User)
	if f == nil {
		return users
	}
	for _, user := range f.Users {
		users[user.Name] = user
	}
	return users
}

// keysByID indexes one user's keys by id.
func keysByID(user relayusers.User) map[string]relayusers.Key {
	keys := make(map[string]relayusers.Key, len(user.Keys))
	for _, key := range user.Keys {
		keys[key.ID] = key
	}
	return keys
}

// unionNames returns the names of both maps, sorted.
func unionNames[V any](a, b map[string]V) []string {
	seen := make(map[string]bool, len(a)+len(b))
	names := make([]string, 0, len(a)+len(b))
	for _, m := range []map[string]V{a, b} {
		for name := range m {
			if seen[name] {
				continue
			}
			seen[name] = true
			names = append(names, name)
		}
	}
	sort.Strings(names)
	return names
}
