package relay

import (
	"context"
	"log/slog"
	"path/filepath"
	"sync"

	"github.com/fsnotify/fsnotify"

	"github.com/wangzw/peers/internal/relay/relayusers"
)

// usersWatcher rereads the users and keys file when it changes and applies a
// valid file to the running relay.
type usersWatcher struct {
	ctx   context.Context
	srv   *server
	paths Paths
	log   *slog.Logger

	fsw *fsnotify.Watcher

	stopCh   chan struct{}
	stopOnce sync.Once
	done     chan struct{}
}

// startUsersWatch puts the watch in place, reads the file once as a reload
// would, and serves changes until the context ends or stop is called.
func startUsersWatch(ctx context.Context, srv *server, paths Paths, log *slog.Logger) *usersWatcher {
	w := &usersWatcher{
		ctx:    ctx,
		srv:    srv,
		paths:  paths,
		log:    log,
		stopCh: make(chan struct{}),
		done:   make(chan struct{}),
	}
	fsw, err := fsnotify.NewWatcher()
	if err != nil {
		log.Warn("relay: cannot create the users file watcher; file changes will not be noticed", "error", err)
	} else {
		w.fsw = fsw
		if err := fsw.Add(filepath.Dir(paths.UsersFile)); err != nil {
			log.Warn("relay: cannot watch the users file's directory",
				"dir", filepath.Dir(paths.UsersFile), "error", err)
		}
	}
	// Read once after the watch is in place, so a change between Run's first
	// load and the watch is not lost.
	w.reload()
	go w.run()
	return w
}

// stop ends the watcher and waits until its goroutine has returned. It is safe
// after the watcher already ended with its context.
func (w *usersWatcher) stop() {
	w.stopOnce.Do(func() { close(w.stopCh) })
	<-w.done
}

// run serves filesystem events until the context or the watcher ends.
func (w *usersWatcher) run() {
	defer close(w.done)
	var events <-chan fsnotify.Event
	var errs <-chan error
	if w.fsw != nil {
		events = w.fsw.Events
		errs = w.fsw.Errors
	}
	deb := newRelayDebounce()
	for {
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
				events = nil
				continue
			}
			if ev.Op&(fsnotify.Write|fsnotify.Create|fsnotify.Rename|fsnotify.Remove) == 0 {
				continue
			}
			if samePath(ev.Name, w.paths.UsersFile) {
				deb.arm()
			}
		case <-deb.c:
			deb.fired()
			w.reload()
		case err, ok := <-errs:
			if !ok {
				errs = nil
				continue
			}
			w.log.Warn("relay: users file watcher error", "error", err)
		}
	}
}

func (w *usersWatcher) close() {
	if w.fsw != nil {
		_ = w.fsw.Close()
	}
}

// reload reads the users and keys file, adopts a valid one and closes every
// connection authenticated with a key it no longer holds. An invalid file is
// logged with its path and reason and changes nothing.
func (w *usersWatcher) reload() {
	f, err := relayusers.Load(w.paths.UsersFile)
	if err != nil {
		w.log.Warn("relay: users and keys reload failed; keeping the previous file",
			"path", w.paths.UsersFile, "error", err)
		return
	}
	w.srv.replaceKeySet(f.KeySet())
	w.srv.setUsers(f)
	w.log.Debug("relay: users and keys reloaded", "path", w.paths.UsersFile, "users", len(f.Users))
}
