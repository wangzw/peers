package relay

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"path/filepath"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/fsnotify/fsnotify"

	"github.com/wangzw/peers/internal/relay/relayusers"
)

const (
	// relayWatchDebounce is the quiet period after the last filesystem event
	// for a file before it is reread, so a burst of writes causes one reload.
	relayWatchDebounce = 100 * time.Millisecond

	// configWatchDigestInterval is how often the configuration file's digest is
	// compared with the adopted content while the watch works.
	configWatchDigestInterval = time.Minute
	// configWatchFailureInterval is how often the configuration file is read
	// while its watch has failed.
	configWatchFailureInterval = 2 * time.Second
	// configWatchRetryInterval is how often setting the configuration watch up
	// is retried.
	configWatchRetryInterval = time.Minute
)

// relayTicker is the part of time.Ticker the watchers use; a test supplies a
// fake ticker to fire a tick on command.
type relayTicker interface {
	C() <-chan time.Time
	Stop()
}

type realRelayTicker struct{ t *time.Ticker }

func (t realRelayTicker) C() <-chan time.Time { return t.t.C }
func (t realRelayTicker) Stop()               { t.t.Stop() }

// configFileWatcher is the part of fsnotify.Watcher the configuration watch
// uses.
type configFileWatcher interface {
	Add(string) error
	Close() error
	Events() <-chan fsnotify.Event
	Errors() <-chan error
}

// realConfigFileWatcher adapts fsnotify.Watcher to the watcher interface.
type realConfigFileWatcher struct{ *fsnotify.Watcher }

func (w realConfigFileWatcher) Events() <-chan fsnotify.Event { return w.Watcher.Events }
func (w realConfigFileWatcher) Errors() <-chan error          { return w.Watcher.Errors }

// The seams a test replaces to drive the configuration watch's clock and
// watcher; production code never replaces them.
var (
	newConfigFileWatcher = func() (configFileWatcher, error) {
		fsw, err := fsnotify.NewWatcher()
		if err != nil {
			return nil, err
		}
		return realConfigFileWatcher{fsw}, nil
	}
	newConfigWatchTicker = func(d time.Duration) relayTicker { return realRelayTicker{time.NewTicker(d)} }
)

// warningLineCodes are the program warnings logged through a relay: warning
// line when raised and a relay: warning cleared line when cleared. The other
// program warnings are logged through their own lines.
var warningLineCodes = map[string]bool{
	"plain_http_exposed": true,
	"users_watch_failed": true,
}

// configWatcher applies changes to the relay's configuration file to the
// running relay: a valid change is adopted at once, an invalid one is logged
// and changes nothing.
type configWatcher struct {
	ctx   context.Context
	prog  *program
	paths Paths
	rule  fileRule
	log   *slog.Logger
	level *slog.LevelVar

	fsw configFileWatcher

	// adoptedDigest is the digest of the configuration content last adopted.
	adoptedDigest string
	// startDigest is the digest of the content read at start. The start logged
	// that content's obsolete keys before the watch began, so the first adoption
	// of the same content does not log them again; content that changed skips
	// no line.
	startDigest string
	// firstAdopt marks that no adoption has installed a configuration yet.
	firstAdopt bool
	// compareErr is the error of the last comparison that found the file not
	// adoptable, so an unchanged failure is logged once rather than every 2
	// seconds.
	compareErr string

	stopCh   chan struct{}
	stopOnce sync.Once
	done     chan struct{}
}

// startConfigWatch puts the watch in place, reads the file once, and serves
// changes until ctx ends or stop is called.
func startConfigWatch(ctx context.Context, prog *program, paths Paths, log *slog.Logger, level *slog.LevelVar) *configWatcher {
	w := &configWatcher{
		ctx:         ctx,
		prog:        prog,
		paths:       paths,
		rule:        prog.fileRule,
		log:         log,
		level:       level,
		stopCh:      make(chan struct{}),
		done:        make(chan struct{}),
		startDigest: prog.startCfgDigest,
		firstAdopt:  true,
	}
	if err := w.setUp(); err != nil {
		w.fail(err)
	}
	w.applyConfig()
	go w.run()
	return w
}

// setUp creates the watcher and adds the configuration file's directory.
func (w *configWatcher) setUp() error {
	fsw, err := newConfigFileWatcher()
	if err != nil {
		return err
	}
	if err := fsw.Add(filepath.Dir(w.paths.ConfigFile)); err != nil {
		_ = fsw.Close()
		return err
	}
	w.fsw = fsw
	return nil
}

// fail records a watch that has failed and switches to the 2-second reading.
func (w *configWatcher) fail(cause error) {
	if w.fsw != nil {
		_ = w.fsw.Close()
		w.fsw = nil
	}
	w.log.Warn("relay: configuration file watch failed; reading the file every 2 seconds", "error", cause)
}

// retry tries to restore the watch and reports whether it works again.
func (w *configWatcher) retry() bool {
	if err := w.setUp(); err != nil {
		return false
	}
	w.log.Info("relay: configuration file watch restored")
	return true
}

// stop ends the watcher and waits until its goroutine has returned. It is safe
// after the watcher already ended with its context.
func (w *configWatcher) stop() {
	w.stopOnce.Do(func() { close(w.stopCh) })
	<-w.done
}

// run serves filesystem events, compares the file's digest, and reads the file
// every 2 seconds while the watch has failed.
func (w *configWatcher) run() {
	defer close(w.done)
	digestTicker := newConfigWatchTicker(configWatchDigestInterval)
	failureTicker := newConfigWatchTicker(configWatchFailureInterval)
	retryTicker := newConfigWatchTicker(configWatchRetryInterval)
	defer digestTicker.Stop()
	defer failureTicker.Stop()
	defer retryTicker.Stop()
	deb := newRelayDebounce()
	failed := w.fsw == nil
	// restore asks the next debounced reread to add the configuration file's
	// own watch again. kqueue stops tracking a file it could not open and
	// adding the watched directory again does not scan it again.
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
				w.fail(errors.New("the configuration file watcher stopped"))
				failed = true
				continue
			}
			if ev.Op&(fsnotify.Write|fsnotify.Create|fsnotify.Rename|fsnotify.Remove) == 0 {
				continue
			}
			if samePath(ev.Name, w.paths.ConfigFile) {
				restore = true
				deb.arm()
			}
		case <-deb.c:
			deb.fired()
			if restore && w.fsw != nil {
				restore = false
				if err := w.fsw.Add(w.paths.ConfigFile); err != nil {
					w.fail(err)
					failed = true
				}
			}
			w.applyConfig()
		case err, ok := <-errs:
			if !ok {
				w.fail(errors.New("the configuration file watcher stopped"))
				failed = true
				continue
			}
			// The backend can report a file in the watched directory it cannot
			// open, such as the Broker's file when the relay account may not read
			// it. It then stops tracking that file and reports no event for it,
			// so the error also schedules the reread an event would.
			if errors.Is(err, fs.ErrPermission) {
				w.log.Warn("relay: configuration file watch reported a permission error; keeping the watch", "file", w.paths.ConfigFile, "error", err)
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

func (w *configWatcher) close() {
	if w.fsw != nil {
		_ = w.fsw.Close()
		w.fsw = nil
	}
}

// compare reads the configuration file and adopts a content whose digest
// differs from the adopted one. A read or validation failure is recorded as
// config_error and changes nothing.
func (w *configWatcher) compare() {
	cfg, digest, err := loadConfigForWatch(w.paths.ConfigFile, w.rule)
	if err != nil {
		reason := err.Error()
		// The same failure is logged once, not on every tick.
		if reason != w.compareErr {
			w.log.Error("relay: configuration file not adopted", "file", w.paths.ConfigFile, "error", err)
			w.compareErr = reason
		}
		w.prog.setConfigError(reason)
		return
	}
	w.compareErr = ""
	if digest == w.adoptedDigest {
		w.prog.setConfigError("")
		return
	}
	w.log.Warn("relay: configuration file change found by the digest check", "file", w.paths.ConfigFile)
	w.adopt(cfg, digest)
}

// loadConfigForWatch opens path without following a symbolic link, checks it
// against rule, decodes it, and returns the digest of the bytes it read.
func loadConfigForWatch(path string, rule fileRule) (Config, string, error) {
	f, err := openAndCheck(path, rule)
	if err != nil {
		return Config{}, "", err
	}
	defer func() { _ = f.Close() }()
	data, err := io.ReadAll(io.LimitReader(f, maxRelayConfigFileBytes+1))
	if err != nil {
		return Config{}, "", fmt.Errorf("cannot read the relay configuration %s: %w", path, err)
	}
	if len(data) > maxRelayConfigFileBytes {
		return Config{}, "", fmt.Errorf("%s: the file is larger than 1 MiB", path)
	}
	cfg, err := decodeRelayConfig(path, data)
	if err != nil {
		return Config{}, "", err
	}
	return cfg, relayusers.Digest(data), nil
}

// applyConfig rereads the configuration file and applies a valid one; an
// invalid one is logged and changes nothing.
func (w *configWatcher) applyConfig() {
	cfg, digest, err := loadConfigForWatch(w.paths.ConfigFile, w.rule)
	if err != nil {
		reason := err.Error()
		// The digest comparison sees the same failure on its next tick, so both
		// paths share compareErr and the failure is logged once.
		if reason != w.compareErr {
			w.log.Error("relay: configuration file not adopted", "file", w.paths.ConfigFile, "error", err)
			w.compareErr = reason
		}
		w.prog.setConfigError(reason)
		return
	}
	w.compareErr = ""
	w.adopt(cfg, digest)
}

// adopt installs cfg and records digest as the digest of the adopted content.
func (w *configWatcher) adopt(cfg Config, digest string) {
	old := w.prog.cfg.Load()

	engineCfg := cfg.engineConfig(nil)
	engineCfg.Address = w.prog.startCfg.address
	engineCfg.Mode = w.prog.startCfg.tls
	if err := w.prog.server.Reconfigure(engineCfg); err != nil {
		w.log.Error("relay: configuration file not adopted", "file", w.paths.ConfigFile, "error", err)
		return
	}

	logConfigChanges(w.log, w.paths.ConfigFile, *old, cfg)
	if cfg.logLevel != old.logLevel {
		w.level.Set(logLevelValue(cfg.logLevel))
	}
	if w.prog.onConfigAdopted != nil {
		w.prog.onConfigAdopted(cfg)
	}

	for _, key := range changedNextStartKeys(*old, cfg) {
		w.log.Info("relay: configuration change applies at the next start", "key", key, "file", w.paths.ConfigFile)
	}
	// The start logged the obsolete keys of the content it read; only an adoption
	// of that same content, as the first adoption, does not log them again. Any
	// other adoption logs them once more.
	if !w.firstAdopt || digest != w.startDigest {
		logObsoleteKeys(cfg.obsolete, w.paths.ConfigFile, w.log)
	}
	w.log.Debug("relay: configuration reloaded", "file", w.paths.ConfigFile)
	pending := pendingRestartKeys(w.prog.startCfg, cfg)
	w.prog.cfg.Store(&cfg)
	w.prog.setConfigState("", pending, cfg.obsolete, digest)
	if connectionCapsChanged(*old, cfg) {
		w.prog.setMemory(memoryCheck(cfg, w.prog.mode, w.log))
	}
	w.adoptedDigest = digest
	w.firstAdopt = false
}

// configChange is one changed key of the adopted configuration.
type configChange struct {
	key    string
	old    any
	new    any
	secret bool
}

// logConfigChanges writes one Info line naming every key whose value differs
// between old and now. A key that holds a secret shows only that it changed.
func logConfigChanges(log *slog.Logger, path string, old, now Config) {
	changes := configChanges(old, now)
	if len(changes) == 0 {
		return
	}
	texts := make([]string, len(changes))
	for i, change := range changes {
		texts[i] = configChangeText(change)
	}
	log.Info("relay: configuration changed", "file", path, "changes", texts)
}

// configChanges returns the changed fixed keys and per-user limits, sorted by
// key. A per-user limit counts only when its override changed, and then reports
// the effective values.
func configChanges(old, now Config) []configChange {
	var changes []configChange
	for i := range configKeyTable {
		spec := &configKeyTable[i]
		if _, perUser := userLimitLeaf(spec.name); perUser {
			continue
		}
		oldValue := configChangeValue(old, spec)
		newValue := configChangeValue(now, spec)
		if reflect.DeepEqual(oldValue, newValue) {
			continue
		}
		changes = append(changes, configChange{key: spec.name, old: oldValue, new: newValue, secret: spec.secret})
	}
	for _, user := range sortedLimitUsers(old, now) {
		for i := range configKeyTable {
			leaf, ok := userLimitLeaf(configKeyTable[i].name)
			if !ok {
				continue
			}
			oldSet := userLimitSet(old.userLimits[user], leaf)
			newSet := userLimitSet(now.userLimits[user], leaf)
			if oldSet == newSet && (!oldSet || reflect.DeepEqual(userLimitOverrideValue(old.userLimits[user], leaf), userLimitOverrideValue(now.userLimits[user], leaf))) {
				continue
			}
			changes = append(changes, configChange{
				key: "user_limits." + user + "." + leaf,
				old: userLimitValue(old, user, leaf),
				new: userLimitValue(now, user, leaf),
			})
		}
	}
	sort.SliceStable(changes, func(i, j int) bool { return changes[i].key < changes[j].key })
	return changes
}

// configChangeValue returns the value key holds in cfg for the change line. An
// unset relay.listen or relay.data_dir reads as unset rather than as the value
// in force.
func configChangeValue(cfg Config, spec *configKey) any {
	switch spec.name {
	case "relay.listen":
		if !cfg.listenSet {
			return nil
		}
		return cfg.listen
	case "relay.data_dir":
		if !cfg.dataDirSet {
			return nil
		}
		return cfg.dataDir
	}
	return configValue(cfg, spec, "")
}

// sortedLimitUsers returns the users named in either configuration's per-user
// limits, sorted.
func sortedLimitUsers(old, now Config) []string {
	seen := make(map[string]bool, len(old.userLimits)+len(now.userLimits))
	users := make([]string, 0, len(old.userLimits)+len(now.userLimits))
	for _, limits := range []map[string]limitSet{old.userLimits, now.userLimits} {
		for name := range limits {
			if seen[name] {
				continue
			}
			seen[name] = true
			users = append(users, name)
		}
	}
	sort.Strings(users)
	return users
}

// configChangeText renders one change for the run log.
func configChangeText(change configChange) string {
	if change.secret {
		return change.key + ": changed"
	}
	return change.key + ": " + changeValueText(change.old) + " -> " + changeValueText(change.new)
}

// changeValueText renders a configuration value as peers-relay config list
// does, with an unset value as "-".
func changeValueText(value any) string {
	switch v := value.(type) {
	case nil:
		return "-"
	case string:
		if v == "" {
			return "-"
		}
		return v
	case bool:
		return strconv.FormatBool(v)
	case int64:
		return strconv.FormatInt(v, 10)
	case []string:
		return "[" + strings.Join(v, ", ") + "]"
	default:
		return fmt.Sprint(value)
	}
}

// nextStartKeys are the keys that apply only at the next start, in the status
// record's order.
var nextStartKeys = []string{"relay.address", "relay.tls", "relay.listen", "relay.data_dir"}

// isNextStartKey reports whether name applies only at the next start.
func isNextStartKey(name string) bool {
	for _, key := range nextStartKeys {
		if key == name {
			return true
		}
	}
	return false
}

// changedNextStartKeys returns the next-start keys whose effective value differs
// between old and now, in the status record's order.
func changedNextStartKeys(old, now Config) []string {
	var keys []string
	for _, name := range nextStartKeys {
		if nextStartKeyDiffers(name, old, now) {
			keys = append(keys, name)
		}
	}
	return keys
}

// nextStartKeyDiffers reports whether one next-start key's effective value
// differs between old and now.
func nextStartKeyDiffers(name string, old, now Config) bool {
	switch name {
	case "relay.address":
		return old.addressSet != now.addressSet || old.address != now.address
	case "relay.tls":
		return old.tls != now.tls
	case "relay.listen":
		return old.Listen() != now.Listen()
	case "relay.data_dir":
		return old.dataDirSet != now.dataDirSet || old.dataDir != now.dataDir
	}
	return false
}

// pendingRestartKeys returns the next-start keys that differ from the values in
// force, so they take effect only at the next start.
func pendingRestartKeys(start, now Config) []string {
	return changedNextStartKeys(start, now)
}

// connectionCapsChanged reports whether an adopted configuration changed one of
// the caps the memory check covers.
func connectionCapsChanged(old, now Config) bool {
	return old.maxRelayed != now.maxRelayed || old.maxConns != now.maxConns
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
	if err != nil {
		return false
	}
	return a == b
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

// warnings returns the program's own warnings, in the record's order, after the
// engine's. memoryCaps is the memory_caps message from the check that produced
// the record's memory object.
func (p *program) warnings(memoryCaps string) []Warning {
	var out []Warning
	if memoryCaps != "" {
		out = append(out, Warning{Code: "memory_caps", Message: memoryCaps})
	}
	if p.plainHTTPExposed {
		out = append(out, Warning{Code: "plain_http_exposed", Message: plainHTTPExposedMessage(p.startCfg.Listen())})
	}
	if cfg := p.cfg.Load(); cfg != nil && len(cfg.obsolete) > 0 {
		out = append(out, Warning{Code: "obsolete_keys", Message: obsoleteKeysMessage(cfg.obsolete, p.configPath)})
	}
	if configError, _, _, _ := p.configStatus(); configError != "" {
		out = append(out, Warning{Code: "config_not_adopted", Message: configError + "; the relay keeps the configuration it adopted before"})
	}
	if _, _, _, usersError := p.usersWatchStatus(); usersError != "" {
		out = append(out, Warning{Code: "users_not_adopted", Message: usersError + "; the relay keeps the users and keys file it adopted before"})
	}
	if message, ok := p.usersWatchFailedWarning(); ok {
		out = append(out, Warning{Code: "users_watch_failed", Message: message})
	}
	return out
}

// usersWatchFailedWarning returns the users_watch_failed message while the
// users file watch has failed.
func (p *program) usersWatchFailedWarning() (string, bool) {
	watch, since, _, _ := p.usersWatchStatus()
	reason, ok := strings.CutPrefix(watch, "failed: ")
	if !ok {
		return "", false
	}
	return fmt.Sprintf("watching the users and keys file has failed since %s: %s; the relay reads the file every 2 seconds",
		since.UTC().Format(time.RFC3339), reason), true
}

// syncWarningLines logs the program warnings that are logged through a relay:
// warning line when raised and a relay: warning cleared line when cleared.
func (p *program) syncWarningLines() {
	_, memoryCaps := p.memoryStatus()
	current := make(map[string]string)
	for _, warning := range p.warnings(memoryCaps) {
		if warningLineCodes[warning.Code] {
			current[warning.Code] = warning.Message
		}
	}
	p.warnMu.Lock()
	var raised []Warning
	var cleared []string
	for code, message := range current {
		if _, ok := p.loggedWarnings[code]; !ok {
			raised = append(raised, Warning{Code: code, Message: message})
		}
		p.loggedWarnings[code] = message
	}
	for code := range p.loggedWarnings {
		if _, ok := current[code]; !ok {
			cleared = append(cleared, code)
			delete(p.loggedWarnings, code)
		}
	}
	p.warnMu.Unlock()
	for _, warning := range raised {
		p.raiseWarningLine(warning)
	}
	for _, code := range cleared {
		p.log.Info("relay: warning cleared", "code", code)
	}
}

// raiseWarningLine logs one raised program warning.
func (p *program) raiseWarningLine(warning Warning) {
	p.log.Warn("relay: warning", "code", warning.Code, "message", warning.Message)
}

// setConfigError records the reason the configuration file on disk is not
// adopted, keeping the previous pending-restart and obsolete-key lists.
func (p *program) setConfigError(reason string) {
	p.configMu.Lock()
	p.configError = reason
	p.configMu.Unlock()
}

// plainHTTPExposedMessage returns the plain_http_exposed warning's text.
func plainHTTPExposedMessage(listen string) string {
	return fmt.Sprintf("relay.tls is off and relay.listen %s is not a loopback address: the hop from the gateway must be the loopback interface or a network that encrypts it", listen)
}

// obsoleteKeysMessage returns the obsolete_keys warning's text.
func obsoleteKeysMessage(keys []string, path string) string {
	return fmt.Sprintf("no longer used and ignored: %s; remove them from %s", strings.Join(keys, ", "), path)
}

// logObsoleteKeys logs one Warn line per obsolete key the file sets.
func logObsoleteKeys(keys []string, path string, log *slog.Logger) {
	for _, key := range keys {
		log.Warn("relay: configuration key no longer used and ignored", "key", key, "file", path)
	}
}
