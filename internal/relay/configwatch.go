package relay

import (
	"bytes"
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/fsnotify/fsnotify"
)

const (
	// relayWatchDebounce is the quiet period after the last filesystem event
	// for a file before it is reread, so a burst of writes causes one reload.
	relayWatchDebounce = 100 * time.Millisecond
	// certificateCompareInterval is how often the certificate files' contents
	// are compared, which catches a symbolic link retargeted in another
	// directory.
	certificateCompareInterval = time.Minute
)

// relayTicker is the part of time.Ticker the certificate comparison uses; a
// test supplies a fake ticker to fire a comparison on command.
type relayTicker interface {
	C() <-chan time.Time
	Stop()
}

type realRelayTicker struct{ t *time.Ticker }

func (t realRelayTicker) C() <-chan time.Time { return t.t.C }
func (t realRelayTicker) Stop()               { t.t.Stop() }

// newCertificateTicker builds the certificate comparison ticker; tests replace
// it. Production code never replaces it.
var newCertificateTicker = func(d time.Duration) relayTicker {
	return realRelayTicker{time.NewTicker(d)}
}

// certContents is the content of the two certificate files at one moment.
type certContents struct {
	cert []byte
	key  []byte
}

func (c certContents) equal(other certContents) bool {
	return bytes.Equal(c.cert, other.cert) && bytes.Equal(c.key, other.key)
}

// configWatcher applies changes to the relay's configuration file and
// certificate files to the running relay.
type configWatcher struct {
	ctx   context.Context
	srv   *server
	paths Paths
	log   *slog.Logger
	level *slog.LevelVar

	fsw       *fsnotify.Watcher
	dirs      map[string]int
	certPaths [2]string
	lastCert  certContents

	stopCh   chan struct{}
	stopOnce sync.Once
	done     chan struct{}
}

// startConfigWatch puts the watches in place, reads the files once, and starts
// serving changes until ctx ends or stop is called.
func startConfigWatch(ctx context.Context, s *server, paths Paths, log *slog.Logger, level *slog.LevelVar) *configWatcher {
	w := &configWatcher{
		ctx:    ctx,
		srv:    s,
		paths:  paths,
		log:    log,
		level:  level,
		dirs:   make(map[string]int),
		stopCh: make(chan struct{}),
		done:   make(chan struct{}),
	}
	fsw, err := fsnotify.NewWatcher()
	if err != nil {
		log.Warn("relay: cannot create the file watcher; file changes will not be noticed", "error", err)
	} else {
		w.fsw = fsw
	}
	w.watchDir(filepath.Dir(paths.ConfigFile))
	w.applyConfig()
	cfg := *s.cfg.Load()
	w.watchCertificates(cfg)
	w.reloadCertificate(cfg)
	go w.run()
	return w
}

// stop ends the watcher and waits until its goroutine has returned. It is safe
// after the watcher already ended with its context.
func (w *configWatcher) stop() {
	w.stopOnce.Do(func() { close(w.stopCh) })
	<-w.done
}

// run serves filesystem events until the context or the watcher ends.
func (w *configWatcher) run() {
	defer close(w.done)
	var events <-chan fsnotify.Event
	var errs <-chan error
	if w.fsw != nil {
		events = w.fsw.Events
		errs = w.fsw.Errors
	}
	cfgDeb := newRelayDebounce()
	certDeb := newRelayDebounce()
	ticker := newCertificateTicker(certificateCompareInterval)
	defer ticker.Stop()
	for {
		select {
		case <-w.ctx.Done():
			cfgDeb.stop()
			certDeb.stop()
			w.close()
			return
		case <-w.stopCh:
			cfgDeb.stop()
			certDeb.stop()
			w.close()
			return
		case ev, ok := <-events:
			if !ok {
				events = nil
				continue
			}
			w.handleEvent(ev, cfgDeb, certDeb)
		case <-cfgDeb.c:
			cfgDeb.fired()
			w.applyConfig()
		case <-certDeb.c:
			certDeb.fired()
			w.reloadCertificate(*w.srv.cfg.Load())
		case <-ticker.C():
			cfg := *w.srv.cfg.Load()
			if now := readCertContents(cfg); !now.equal(w.lastCert) {
				w.reloadCertificate(cfg)
			}
		case err, ok := <-errs:
			if !ok {
				errs = nil
				continue
			}
			w.log.Warn("relay: file watcher error", "error", err)
		}
	}
}

func (w *configWatcher) close() {
	if w.fsw != nil {
		_ = w.fsw.Close()
	}
}

// handleEvent arms the debounce of the file an event concerns. Events for any
// other file in a watched directory cause no read and no log line.
func (w *configWatcher) handleEvent(ev fsnotify.Event, cfgDeb, certDeb *relayDebounce) {
	if ev.Op&(fsnotify.Write|fsnotify.Create|fsnotify.Rename|fsnotify.Remove) == 0 {
		return
	}
	if samePath(ev.Name, w.paths.ConfigFile) {
		cfgDeb.arm()
		return
	}
	cfg := w.srv.cfg.Load()
	if samePath(ev.Name, cfg.tlsCertFile) || samePath(ev.Name, cfg.tlsKeyFile) {
		certDeb.arm()
	}
}

// applyConfig rereads the configuration file and applies a valid one; an
// invalid one is logged and changes nothing.
func (w *configWatcher) applyConfig() {
	path := w.paths.ConfigFile
	cfg, err := LoadConfig(path)
	if err != nil {
		w.log.Warn("relay: configuration reload failed; keeping the previous configuration", "path", path, "error", err)
		return
	}
	old := w.srv.cfg.Load()
	if cfg.logLevel != old.logLevel {
		w.level.Set(logLevelValue(cfg.logLevel))
	}
	if cfg.listen != old.listen {
		w.log.Info("relay: relay.listen changed; it takes effect at the next start of the relay service",
			"path", path, "old", old.listen, "listen", cfg.listen)
	}
	w.srv.cfg.Store(&cfg)
	if w.srv.onConfigAdopted != nil {
		w.srv.onConfigAdopted(cfg)
	}
	if cfg.tlsCertFile != old.tlsCertFile || cfg.tlsKeyFile != old.tlsKeyFile {
		w.watchCertificates(cfg)
		w.reloadCertificate(cfg)
	}
	w.log.Debug("relay: configuration reloaded", "path", path)
}

// reloadCertificate loads the pair the configuration names and presents it on
// every handshake that starts afterwards.
func (w *configWatcher) reloadCertificate(cfg Config) {
	w.lastCert = readCertContents(cfg)
	pair, err := loadCertificatePair(cfg, w.paths.ConfigFile)
	if err != nil {
		w.log.Warn("relay: certificate reload failed; keeping the previous certificate", "error", err)
		return
	}
	w.srv.cert.Store(&pair)
	w.log.Debug("relay: certificate reloaded", "certificate", cfg.tlsCertFile, "key", cfg.tlsKeyFile)
}

// watchCertificates moves the watches to the directories of the certificate
// files the configuration names now.
func (w *configWatcher) watchCertificates(cfg Config) {
	next := [2]string{cfg.tlsCertFile, cfg.tlsKeyFile}
	for _, p := range w.certPaths {
		if p != "" && !hasPath(next, p) {
			w.unwatchDir(filepath.Dir(p))
		}
	}
	for _, p := range next {
		if p != "" && !hasPath(w.certPaths, p) {
			w.watchDir(filepath.Dir(p))
		}
	}
	w.certPaths = next
}

// watchDir adds a directory watch, keeping one per directory across the
// configuration and the certificate files.
func (w *configWatcher) watchDir(dir string) {
	if w.fsw == nil || dir == "" {
		return
	}
	if w.dirs[dir] > 0 {
		w.dirs[dir]++
		return
	}
	if err := w.fsw.Add(dir); err != nil {
		w.log.Warn("relay: cannot watch a directory for file changes", "dir", dir, "error", err)
		return
	}
	w.dirs[dir] = 1
}

// unwatchDir releases one directory watch and removes it when no file needs
// it.
func (w *configWatcher) unwatchDir(dir string) {
	if w.fsw == nil || dir == "" {
		return
	}
	switch w.dirs[dir] {
	case 0:
		return
	case 1:
		_ = w.fsw.Remove(dir)
		delete(w.dirs, dir)
	default:
		w.dirs[dir]--
	}
}

// readCertContents reads the two certificate files, ignoring read errors: a
// missing file shows as less content and is handled by the reload.
func readCertContents(cfg Config) certContents {
	cert, _ := os.ReadFile(cfg.tlsCertFile)
	key, _ := os.ReadFile(cfg.tlsKeyFile)
	return certContents{cert: cert, key: key}
}

// hasPath reports whether paths holds p.
func hasPath(paths [2]string, p string) bool {
	for _, q := range paths {
		if q == p {
			return true
		}
	}
	return false
}

// samePath reports whether a filesystem event name names path.
func samePath(name, path string) bool {
	if path == "" {
		return false
	}
	if name == path {
		return true
	}
	a, err := filepath.Abs(name)
	if err != nil {
		return false
	}
	b, err := filepath.Abs(path)
	return err == nil && a == b
}

// relayDebounce is one file's quiet-period timer.
type relayDebounce struct {
	timer *time.Timer
	c     <-chan time.Time
}

func newRelayDebounce() *relayDebounce { return &relayDebounce{} }

// arm starts the quiet period again after a change.
func (d *relayDebounce) arm() {
	if d.timer == nil {
		d.timer = time.NewTimer(relayWatchDebounce)
	} else {
		if !d.timer.Stop() {
			select {
			case <-d.timer.C:
			default:
			}
		}
		d.timer.Reset(relayWatchDebounce)
	}
	d.c = d.timer.C
}

// fired clears the timer channel after the quiet period ended.
func (d *relayDebounce) fired() { d.c = nil }

func (d *relayDebounce) stop() {
	if d.timer != nil {
		d.timer.Stop()
	}
}
