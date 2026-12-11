package relay

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/wangzw/peers/internal/accountdb"
	"github.com/wangzw/peers/internal/relay/relayusers"
	"github.com/wangzw/peers/internal/runlog"
	relayserver "github.com/wangzw/peers/pkg/relay"
)

// shutdownTimeout bounds the engine's shutdown on stop. It is below the service
// module's 20-second stop bound.
const shutdownTimeout = 10 * time.Second

// The startup failures a caller tells apart to pick an exit code. Each is
// attached with WithStartFailure, which keeps the refusal's text.
var (
	ErrAlreadyRunning    = errors.New("another relay of this level is already running")
	ErrListenUnavailable = errors.New("the listen address is unavailable")
	ErrInvalidConfig     = errors.New("the configuration is invalid")
	ErrRuntimeDir        = errors.New("the runtime or data directory is not usable")
)

// WithStartFailure tags err with class, one of the Err values above, without
// changing its text: error.Error returns err's message, and errors.Is reports
// both the class and err's causes.
func WithStartFailure(class, err error) error {
	if err == nil {
		return nil
	}
	return &startFailureError{class: class, err: err}
}

type startFailureError struct {
	class error
	err   error
}

func (e *startFailureError) Error() string { return e.err.Error() }

func (e *startFailureError) Unwrap() error { return e.err }

func (e *startFailureError) Is(target error) bool {
	return errors.Is(e.class, target) || errors.Is(e.err, target)
}

// afterShutdown, when set by a package test, runs after the engine's Shutdown
// returns and before the watchers stop and the status record is removed.
// Production code never sets it.
var afterShutdown func()

// geteuid returns the effective user id. Tests replace it to exercise the
// system level without running as root; production code never replaces it.
var geteuid = os.Geteuid

// listenTCP binds the relay's listener. Production code never replaces it; a
// test replaces it to inject a bind error.
var listenTCP = net.Listen

// lowPortRemedy is appended to a bind failure a user-level relay cannot
// overcome for lack of privilege.
const lowPortRemedy = "a user-level relay cannot bind a port below 1024: install the relay service with sudo, or name a port of 1024 or above in relay.address or relay.listen"

// certificateCheckInterval is how often the relay checks its self-signed
// certificate while running.
const certificateCheckInterval = 24 * time.Hour

// newCertificateTicker and certificateCheckNow are seams a test replaces to
// fire the daily certificate check on command and choose the time it checks at;
// production code never replaces them.
var (
	newCertificateTicker = func(d time.Duration) relayTicker { return realRelayTicker{time.NewTicker(d)} }
	certificateCheckNow  = time.Now
)

// Options configures Run.
type Options struct {
	// Paths names the relay's configuration, users and keys, and data files.
	Paths Paths
	// Version is the version of peers this binary is.
	Version string
	// Logger is the run log, as the Broker's. A nil Logger writes the run log
	// to standard error through runlog, gated by the configuration's log.level.
	Logger *slog.Logger

	// onListen, onServer and onProgram, when set by a package test, receive the
	// bound address, the running engine and the program.
	onListen  func(addr string)
	onServer  func(s *relayserver.Server)
	onProgram func(p *program)
}

// program is the running relay program: the adopted configuration and users
// file, the engine, and the state the status record reports.
type program struct {
	server *relayserver.Server
	log    *slog.Logger

	cfg      atomic.Pointer[Config]
	startCfg Config
	// startCfgDigest is the digest of the configuration content read at start.
	startCfgDigest string
	users          atomic.Pointer[relayusers.File]

	configPath string
	usersPath  string
	dataDir    string
	listen     string
	mode       relayserver.Mode
	// fileRule is the rule a serving relay checks its configuration and users
	// files against, and which the watchers recheck them with.
	fileRule fileRule

	plainHTTPExposed bool

	cert     atomic.Pointer[tls.Certificate]
	notAfter atomic.Pointer[time.Time]

	onConfigAdopted func(Config)

	watchMu               sync.Mutex
	usersWatch            string
	usersWatchFailedSince time.Time
	usersCheckedAt        time.Time
	usersError            string

	configMu       sync.Mutex
	configError    string
	pendingRestart []string
	obsoleteKeys   []string
	configDigest   string

	memoryMu   sync.Mutex
	memory     Memory
	memoryCaps string

	warnMu         sync.Mutex
	loggedWarnings map[string]string

	releaseLockFunc func()
}

// SetUsers adopts source in the engine.
func (p *program) SetUsers(source relayserver.UserSource) func() { return p.server.SetUsers(source) }

// setUsers records f as the adopted users and keys file.
func (p *program) setUsers(f *relayusers.File) { p.users.Store(f) }

// adoptedUsersDigest returns the digest of the adopted users and keys file.
func (p *program) adoptedUsersDigest() string {
	f := p.users.Load()
	if f == nil {
		return ""
	}
	return f.Digest
}

// usersStatus returns the user and key counts of the adopted users and keys
// file and the file's digest. Every user counts, and so does every key that is
// not revoked, disabled users' keys included.
func (p *program) usersStatus() (users, keys int, digest string) {
	f := p.users.Load()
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

// setUsersWatchOK records that watching the users file works and clears the
// failure time.
func (p *program) setUsersWatchOK() {
	p.watchMu.Lock()
	p.usersWatch = "ok"
	p.usersWatchFailedSince = time.Time{}
	p.watchMu.Unlock()
}

// setUsersWatchFailed records that watching the users file failed, keeping the
// time it first failed.
func (p *program) setUsersWatchFailed(reason string, now time.Time) {
	p.watchMu.Lock()
	p.usersWatch = "failed: " + reason
	if p.usersWatchFailedSince.IsZero() {
		p.usersWatchFailedSince = now
	}
	p.watchMu.Unlock()
}

// setUsersCheckedAt records the last comparison of the users file's digest.
func (p *program) setUsersCheckedAt(now time.Time) {
	p.watchMu.Lock()
	p.usersCheckedAt = now
	p.watchMu.Unlock()
}

// setUsersError records why the users file on disk is not adopted, or clears it
// when reason is empty.
func (p *program) setUsersError(reason string) {
	p.watchMu.Lock()
	p.usersError = reason
	p.watchMu.Unlock()
}

// usersWatchStatus returns the users watch state for the status record.
func (p *program) usersWatchStatus() (watch string, failedSince, checkedAt time.Time, usersError string) {
	p.watchMu.Lock()
	defer p.watchMu.Unlock()
	return p.usersWatch, p.usersWatchFailedSince, p.usersCheckedAt, p.usersError
}

// setConfigState records the configuration error, the keys that apply at the
// next start, the obsolete keys and the digest of the adopted content.
func (p *program) setConfigState(configError string, pendingRestart, obsolete []string, digest string) {
	p.configMu.Lock()
	p.configError = configError
	p.pendingRestart = pendingRestart
	p.obsoleteKeys = obsolete
	p.configDigest = digest
	p.configMu.Unlock()
}

// configStatus returns the configuration state for the status record.
func (p *program) configStatus() (configError string, pendingRestart, obsolete []string, digest string) {
	p.configMu.Lock()
	defer p.configMu.Unlock()
	return p.configError, append([]string(nil), p.pendingRestart...), append([]string(nil), p.obsoleteKeys...), p.configDigest
}

// setMemory records the memory object and the memory_caps message the check
// produced; an empty message means the caps stay within the share.
func (p *program) setMemory(m Memory, caps string) {
	p.memoryMu.Lock()
	p.memory = m
	p.memoryCaps = caps
	p.memoryMu.Unlock()
}

// memoryStatus returns the memory object and the memory_caps message for the
// status record, read under one lock so a record never takes the two from
// different checks.
func (p *program) memoryStatus() (Memory, string) {
	p.memoryMu.Lock()
	defer p.memoryMu.Unlock()
	return p.memory, p.memoryCaps
}

// currentCert returns the certificate pair in use.
func (p *program) currentCert() (*tls.Certificate, error) {
	cert := p.cert.Load()
	if cert == nil {
		return nil, errors.New("relay: no certificate is loaded")
	}
	return cert, nil
}

// setCert replaces the certificate pair in use and its expiry.
func (p *program) setCert(cert tls.Certificate, notAfter time.Time) {
	p.cert.Store(&cert)
	p.notAfter.Store(&notAfter)
}

// selfSignedNotAfter returns the expiry of the certificate in use.
func (p *program) selfSignedNotAfter() *time.Time {
	return p.notAfter.Load()
}

// Run runs the relay of the level opts.Paths describes until ctx ends. A
// configuration without relay.address holds: it takes the lock, writes a status
// record, binds nothing and serves nothing until ctx ends. Otherwise Run returns
// an error, without listening, when the configuration or the users and keys
// file is invalid, a file or the data directory fails its owner and mode check,
// or the listen address cannot be bound.
func Run(ctx context.Context, opts Options) error {
	levelVar := new(slog.LevelVar)
	levelVar.Set(slog.LevelInfo)
	log := runLogger(opts.Logger, levelVar)

	sc, err := prepareConfig(opts.Paths, levelVar)
	if err != nil {
		return failStart(log, WithStartFailure(ErrInvalidConfig, err))
	}
	// A system-level relay serves as the relay account, never as root; only a
	// relay that holds without relay.address may run as root.
	if !sc.hold && geteuid() == 0 {
		return failStart(log, rootRefusal())
	}
	if sc.hold {
		return runHolding(ctx, opts, sc, log)
	}
	if len(sc.errs) > 0 {
		return failStart(log, WithStartFailure(ErrInvalidConfig, sc.errs[0]))
	}

	prog, listener, err := startProgram(opts, sc.cfg, log)
	if err != nil {
		return failStart(log, err)
	}
	prog.startCfgDigest = sc.digest
	defer func() { _ = listener.Close() }()
	if opts.onProgram != nil {
		opts.onProgram(prog)
	}
	// The obsolete-key lines come before the first status record carries
	// obsolete_keys, so a reader that sees the keys finds their lines.
	logObsoleteKeys(sc.cfg.obsolete, opts.Paths.ConfigFile, log)
	prog.setConfigState("", nil, sc.cfg.obsolete, sc.digest)

	st, err := startStatus(ctx, prog, opts.Paths, opts.Version, log)
	if err != nil {
		shutdownEngine(prog.server)
		prog.releaseLock()
		return failStart(log, WithStartFailure(ErrRuntimeDir, err))
	}

	serveErr := make(chan error, 1)
	go func() { serveErr <- prog.server.Serve(listener) }()
	// Serve starts once the first status record exists; the watchers and the
	// version check follow. The version check starts before the configuration
	// watch so the watch's goroutine never reads a callback field before it is
	// set.
	uw := startUsersWatch(ctx, prog, opts.Paths, log)
	waitVersionCheck := startVersionCheck(ctx, prog, st, opts.Version, log)
	w := startConfigWatch(ctx, prog, opts.Paths, log, levelVar)
	certDone := startCertificateCheck(ctx, prog, log)

	if opts.onServer != nil {
		opts.onServer(prog.server)
	}
	if opts.onListen != nil {
		opts.onListen(prog.listen)
	}

	<-ctx.Done()
	stopCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	if err := prog.server.Shutdown(stopCtx); err != nil {
		log.Warn("relay: shutdown did not finish", "error", err)
	}
	cancel()
	if err := <-serveErr; err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Warn("relay: serve ended", "error", err)
	}
	if afterShutdown != nil {
		afterShutdown()
	}
	w.stop()
	uw.stop()
	certDone()
	waitVersionCheck()
	// The record stays through Shutdown and goes before the lock is released, so
	// a reader that takes the lock never finds a record of a relay it started.
	st.stop()
	prog.releaseLock()
	return nil
}

// failStart writes the startup_failed record the installation and start
// commands read, carrying err's text, and returns err.
func failStart(log *slog.Logger, err error) error {
	log.Error("startup_failed", "error", err.Error())
	return err
}

// startConfig is the configuration a run starts from: the applied file, the
// validation errors in file order, and whether the file sets relay.address.
type startConfig struct {
	cfg    Config
	digest string
	errs   []error
	hold   bool
}

// prepareConfig opens and parses the configuration file, checks the owner of
// the file only, applies every key, and decides whether the run holds. The log
// level the file sets is applied at once.
func prepareConfig(paths Paths, levelVar *slog.LevelVar) (startConfig, error) {
	euid := geteuid()
	level := levelFor(paths, euid)
	cfg, digest, errs, err := loadConfigForStart(paths.ConfigFile, ownerOnlyFileRule(level, euid))
	if err != nil {
		return startConfig{}, err
	}
	levelVar.Set(logLevelValue(cfg.logLevel))
	return startConfig{cfg: cfg, digest: digest, errs: errs, hold: !cfg.AddressSet()}, nil
}

// levelFor returns the service level the effective user id selects: system for
// root, otherwise the level the paths belong to.
func levelFor(paths Paths, euid int) Level {
	if euid == 0 {
		return LevelSystem
	}
	return paths.Level
}

// ownerOnlyFileRule returns the rule the holding state checks the configuration
// file against: the required owner of a regular file, no symbolic link, and no
// group or mode rule.
func ownerOnlyFileRule(level Level, euid int) fileRule {
	if level == LevelSystem {
		return fileRule{Level: LevelSystem, UID: 0, User: "root", OwnerOnly: true}
	}
	return fileRule{Level: LevelUser, UID: uint32(euid), User: strconv.Itoa(euid), OwnerOnly: true}
}

// startProgram performs the start order up to binding the listener: owner and
// mode checks, lock, users file, dialer tag key, certificate and bind.
func startProgram(opts Options, cfg Config, log *slog.Logger) (*program, net.Listener, error) {
	paths := opts.Paths
	euid := geteuid()
	level := levelFor(paths, euid)

	fileRule := fileRuleFor(level, euid)
	dirRule := dirRuleFor(level, euid)
	if level == LevelSystem {
		systemFile, systemDir, err := systemRelayRules()
		if err != nil {
			return nil, nil, err
		}
		fileRule, dirRule = systemFile, systemDir
	}
	namedDir, namedSet := cfg.DataDir()
	if namedSet {
		paths.DataDir = namedDir
	}
	if err := checkPaths(fileRule, dirRule, paths, namedSet); err != nil {
		return nil, nil, err
	}
	if level == LevelSystem {
		if err := ensureRuntimeDir(paths); err != nil {
			return nil, nil, WithStartFailure(ErrRuntimeDir, err)
		}
	}

	lock, err := acquireRelayLock(paths.LockFile)
	if err != nil {
		return nil, nil, err
	}

	users, err := loadUsersChecked(paths.UsersFile, fileRule)
	if err != nil {
		lock.release()
		return nil, nil, usersFileError(paths.UsersFile, err)
	}

	tagKey, err := loadOrCreateTagKey(paths.DataDir)
	if err != nil {
		lock.release()
		return nil, nil, err
	}

	prog := &program{
		log:            log,
		configPath:     paths.ConfigFile,
		usersPath:      paths.UsersFile,
		dataDir:        paths.DataDir,
		mode:           cfg.tls,
		startCfg:       cfg,
		fileRule:       fileRule,
		loggedWarnings: make(map[string]string),
	}
	prog.cfg.Store(&cfg)
	prog.releaseLockFunc = lock.release

	var tlsConfig *tls.Config
	if cfg.tls == relayserver.ModeSelfSigned {
		host := hostOf(cfg.address)
		cert, notAfter, generated, err := loadOrCreateSelfSigned(paths.DataDir, host, time.Now())
		if err != nil {
			lock.release()
			return nil, nil, err
		}
		prog.setCert(cert, notAfter)
		if generated {
			log.Info("relay: self-signed certificate generated", "not_after", notAfter.UTC().Format(time.RFC3339))
		}
		tlsConfig = &tls.Config{GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
			return prog.currentCert()
		}}
	}

	prog.plainHTTPExposed = cfg.tls == relayserver.ModeOff && !isLoopbackListen(cfg.Listen())

	engineCfg := cfg.engineConfig(tlsConfig)
	usage := newUsageStore(paths.DataDir, log, func() *relayusers.File {
		if adopted := prog.users.Load(); adopted != nil {
			return adopted
		}
		return users
	})
	srv, err := relayserver.New(engineCfg, relayserver.Deps{
		Users:        newRelayUserSource(users),
		Limits:       configLimitSource{cfg: &prog.cfg},
		Usage:        usage,
		Events:       newConnLogSink(log),
		DialerTagKey: tagKey,
	})
	if err != nil {
		lock.release()
		return nil, nil, err
	}
	prog.server = srv

	// The check runs after the engine loaded the usage file and before the
	// listener is bound.
	prog.setMemory(memoryCheck(cfg, cfg.tls, log))

	listener, err := listenTCP("tcp", cfg.Listen())
	if err != nil {
		lock.release()
		if needsLowPortRemedy(level, cfg.Listen(), err) {
			return nil, nil, WithStartFailure(ErrListenUnavailable, fmt.Errorf("relay.listen %s: %w; %s", cfg.Listen(), err, lowPortRemedy))
		}
		return nil, nil, WithStartFailure(ErrListenUnavailable, fmt.Errorf("relay.listen %s: %w", cfg.Listen(), err))
	}
	prog.listen = listener.Addr().String()

	adoptUsersFile(users, prog)
	// The startup read counts as a comparison, so the first record already
	// holds users_checked_at rather than writing it as null.
	prog.setUsersCheckedAt(usersWatchNow())
	return prog, listener, nil
}

// needsLowPortRemedy reports whether a failed bind needs the low-port remedy: a
// user-level relay's port below 1024 refused for lack of privilege.
func needsLowPortRemedy(level Level, listen string, err error) bool {
	if level != LevelUser {
		return false
	}
	if !errors.Is(err, syscall.EACCES) && !errors.Is(err, syscall.EPERM) {
		return false
	}
	_, port, splitErr := net.SplitHostPort(listen)
	if splitErr != nil {
		return false
	}
	n, atoiErr := strconv.Atoi(port)
	return atoiErr == nil && n > 0 && n < 1024
}

// runHolding runs the relay in the holding state until ctx ends: it takes the
// lock, writes a status record naming relay.address and everything that would
// stop it once the address is set, and serves nothing.
func runHolding(ctx context.Context, opts Options, sc startConfig, log *slog.Logger) error {
	paths := opts.Paths
	euid := geteuid()
	level := levelFor(paths, euid)

	lockPath, statusPath := paths.LockFile, paths.StatusFile
	// Only a hold as effective user id 0 writes the version 1 system paths. A
	// relay account is the system level too, but it holds under the configured
	// paths the installation gave it.
	if euid == 0 {
		lockPath, statusPath = v1SystemLockFile(), V1SystemStatusFile()
	}
	lock, err := acquireRelayLock(lockPath)
	if err != nil {
		return failStart(log, err)
	}
	defer lock.release()

	warnings := holdingWarnings(sc, paths, level, euid)
	// The obsolete-key lines and the address_not_set line come before the
	// status record carries what they report, as at a start that serves.
	logObsoleteKeys(sc.cfg.obsolete, paths.ConfigFile, log)
	for _, warning := range warnings {
		if warning.Code == "address_not_set" {
			log.Warn("relay: warning", "code", warning.Code, "message", warning.Message)
		}
	}
	w, err := startHoldingStatus(ctx, statusPath, opts.Version, levelName(level), sc.cfg.obsolete, warnings, log)
	if err != nil {
		return failStart(log, WithStartFailure(ErrRuntimeDir, err))
	}
	defer w.stop()

	<-ctx.Done()
	return nil
}

// holdingWarnings returns the status record's warnings for the holding state:
// address_not_set naming every key and the group or mode that would stop the
// relay once relay.address is set, and obsolete_keys when the file sets one.
func holdingWarnings(sc startConfig, paths Paths, level Level, euid int) []Warning {
	groupMode := ""
	if level == LevelUser {
		if f, err := openAndCheck(paths.ConfigFile, fileRuleFor(LevelUser, euid)); err != nil {
			groupMode = err.Error()
		} else {
			_ = f.Close()
		}
	} else {
		groupMode = systemHoldingGroupMode(paths.ConfigFile)
	}
	warnings := []Warning{{
		Code:    "address_not_set",
		Message: addressNotSetMessage(paths.ConfigFile, level == LevelSystem, sc.errs, groupMode),
	}}
	if len(sc.cfg.obsolete) > 0 {
		warnings = append(warnings, Warning{
			Code:    "obsolete_keys",
			Message: obsoleteKeysMessage(sc.cfg.obsolete, paths.ConfigFile),
		})
	}
	return warnings
}

// addressNotSetMessage returns the text of the address_not_set warning. A
// group or mode of the configuration file that the full rules refuse, and the
// keys the relay would refuse once relay.address is set, are named before the
// command that makes it serve.
func addressNotSetMessage(configPath string, systemLevel bool, keyErrors []error, groupMode string) string {
	msg := "relay.address is not set in " + configPath + ", so the relay serves nothing: set it to the host:port Brokers use to reach this relay"
	var items []string
	if len(keyErrors) > 0 {
		texts := make([]string, len(keyErrors))
		for i, err := range keyErrors {
			texts[i] = err.Error()
		}
		items = append(items, "the keys the relay would refuse once it is set ("+strings.Join(texts, "; ")+")")
	}
	if groupMode != "" {
		items = append(items, "the group or mode of "+configPath+" ("+groupMode+")")
	}
	if len(items) > 0 {
		msg += " and correct " + strings.Join(items, " and ")
	}
	sudo := ""
	if systemLevel {
		sudo = "sudo "
	}
	msg += ", update the Brokers that use this relay to this release, then run " + sudo + "peers-relay install"
	return msg
}

// releaseLockFunc releases the lock startProgram took.
func (p *program) releaseLock() {
	if p.releaseLockFunc != nil {
		p.releaseLockFunc()
		p.releaseLockFunc = nil
	}
}

// checkPaths checks the configuration and users files and the data directory
// against the rules of the level.
func checkPaths(fileRule fileRule, dirRule dirRule, paths Paths, namedDataDir bool) error {
	for _, path := range []string{paths.ConfigFile, paths.UsersFile} {
		f, err := openAndCheck(path, fileRule)
		if err != nil {
			if path == paths.ConfigFile {
				return WithStartFailure(ErrInvalidConfig, err)
			}
			return err
		}
		_ = f.Close()
	}
	if namedDataDir {
		// relay.data_dir names a directory the operator made; the relay never
		// creates it, so a missing one stops the start with the fix.
		if _, err := os.Lstat(paths.DataDir); errors.Is(err, os.ErrNotExist) {
			return WithStartFailure(ErrRuntimeDir, errors.New(dataDirMissingText(paths.DataDir, dirRule)))
		}
	} else if err := ensureDataDir(paths.DataDir); err != nil {
		return WithStartFailure(ErrRuntimeDir, err)
	}
	return WithStartFailure(ErrRuntimeDir, checkDataDir(paths.DataDir, dirRule))
}

// ensureRuntimeDir creates the system-level runtime directory on macOS, which
// keeps it under the data directory because the system clears /var/run at boot.
// On Linux the service manager creates it, and a missing one fails the start.
func ensureRuntimeDir(paths Paths) error {
	if goos != "darwin" {
		return nil
	}
	dir := filepath.Dir(paths.LockFile)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("cannot create the relay runtime directory %s: %w", dir, err)
	}
	if err := os.Chmod(dir, 0o700); err != nil {
		return fmt.Errorf("cannot set the mode of the relay runtime directory %s: %w", dir, err)
	}
	return nil
}

// fileRuleFor returns the owner-only rule a relay that holds checks its files
// against, and the rule a user-level relay uses. A serving system-level relay
// uses systemRelayRules.
func fileRuleFor(level Level, euid int) fileRule {
	if level == LevelSystem {
		return fileRule{Level: LevelSystem, UID: 0, User: "root", OwnerOnly: true}
	}
	return fileRule{Level: LevelUser, UID: uint32(euid), User: strconv.Itoa(euid)}
}

// dirRuleFor returns the rule the data directory of the level must satisfy.
func dirRuleFor(level Level, euid int) dirRule {
	if level == LevelSystem {
		return dirRule{Level: LevelSystem, UID: 0, User: "root"}
	}
	return dirRule{Level: LevelUser, UID: uint32(euid), User: strconv.Itoa(euid)}
}

// lookupRelayAccountRule returns the relay account's user id and its group's
// group id. Tests replace it.
var lookupRelayAccountRule = func() (uid, gid uint32, err error) {
	user, group := Account()
	u, err := accountdb.LookupName(user)
	if err != nil {
		return 0, 0, fmt.Errorf("cannot look up the relay account %q: %w", user, err)
	}
	gid, err = accountdb.LookupGroup(group)
	if err != nil {
		return 0, 0, fmt.Errorf("cannot look up the relay group %q: %w", group, err)
	}
	return u.UID, gid, nil
}

// systemRelayRules returns the rules a serving system-level relay applies: its
// two files owned by root with the relay group and mode 0640, and its data
// directory owned by the relay account with the relay group and mode 0700.
func systemRelayRules() (fileRule, dirRule, error) {
	uid, gid, err := lookupRelayAccountRule()
	if err != nil {
		return fileRule{}, dirRule{}, err
	}
	user, group := Account()
	return fileRule{Level: LevelSystem, UID: 0, User: "root", GID: gid, Group: group, HasGroup: true},
		dirRule{Level: LevelSystem, UID: uid, User: user, GID: gid, Group: group, HasGroup: true}, nil
}

// systemHoldingGroupMode reports what a system-level relay holding without
// relay.address would have to correct in its configuration file before its
// installation. The file the installation adopts, root's with mode 0600, and
// one that already satisfies the full system-level rule, root with the relay
// group and mode 0640, need no correction. Any other state is reported with
// the file's owner, group and mode and the state to reach before the
// installation.
func systemHoldingGroupMode(configPath string) string {
	if isRoot0600(configPath) {
		return ""
	}
	_, gid, err := lookupRelayAccountRule()
	if err != nil {
		return systemHoldingAdoptText(configPath)
	}
	_, group := Account()
	rule := fileRule{Level: LevelSystem, UID: 0, User: "root", GID: gid, Group: group, HasGroup: true}
	f, err := openAndCheck(configPath, rule)
	if err != nil {
		return err.Error()
	}
	_ = f.Close()
	return ""
}

// errNotRoot0600 refuses a file that is not a regular file root owns.
var errNotRoot0600 = errors.New("not a regular file owned by root")

// isRoot0600 reports whether path is a regular file that root owns with mode
// 0600, the state the system-level installation adopts for a relay file.
func isRoot0600(path string) bool {
	f, info, err := openOwned(path, 0, func(openProblem, os.FileInfo, uint32) error {
		return errNotRoot0600
	})
	if err != nil {
		return false
	}
	defer func() { _ = f.Close() }()
	_, _, mode, err := fileOwner(info)
	return err == nil && mode.Perm() == 0o600
}

// systemHoldingAdoptText reports a system-level configuration file in neither
// state the holding check accepts, naming the file's owner, group and mode and
// the state the operator can reach before the installation. It names the relay
// group only as what the installation creates and gives the file.
func systemHoldingAdoptText(path string) string {
	info, err := os.Lstat(path)
	if err != nil {
		return err.Error()
	}
	uid, gid, mode, err := fileOwner(info)
	if err != nil {
		return err.Error()
	}
	owner := strconv.FormatUint(uint64(uid), 10)
	if uid == 0 {
		owner = "root"
	}
	_, group := Account()
	return fmt.Sprintf("%s is owned by %s:%d with mode %s; the system-level relay needs owner root and mode 0600 before the installation, which creates the relay group %s and gives the file that group and mode 0640: run chown root %s && chmod 0600 %s",
		path, owner, gid, modeText(mode), group, path, path)
}

// rootRefusal returns the refusal of a serving run as root.
func rootRefusal() error {
	user, _ := Account()
	return fmt.Errorf("a system-level relay runs as account %s; start the service with sudo peers-relay start, or run it in the foreground with sudo -u %s peers-relay run", user, user)
}

// ensureDataDir creates the data directory with mode 0700 when it is missing.
func ensureDataDir(path string) error {
	info, err := os.Stat(path)
	if err == nil {
		if info.IsDir() {
			return nil
		}
		return nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := os.MkdirAll(path, 0o700); err != nil {
		return fmt.Errorf("cannot create the data directory %s: %w", path, err)
	}
	if err := os.Chmod(path, 0o700); err != nil {
		return fmt.Errorf("cannot set the mode of the data directory %s: %w", path, err)
	}
	return nil
}

// loadUsersChecked checks the users and keys file against rule and loads it
// from the descriptor it checked, so the content adopted is the content whose
// owner was checked.
func loadUsersChecked(path string, rule fileRule) (*relayusers.File, error) {
	f, err := openAndCheck(path, rule)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	return relayusers.LoadReader(path, f)
}

// usersFileError returns err unchanged: the loader and the check name the path.
func usersFileError(path string, err error) error {
	return err
}

// shutdownEngine stops the engine before a status write failure.
func shutdownEngine(s *relayserver.Server) {
	ctx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	_ = s.Shutdown(ctx)
}

// startCertificateCheck checks the self-signed certificate once a day and
// presents a renewed pair on handshakes that start afterwards. Outside
// self_signed mode it does nothing.
func startCertificateCheck(ctx context.Context, prog *program, log *slog.Logger) func() {
	if prog.mode != relayserver.ModeSelfSigned {
		return func() {}
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := newCertificateTicker(certificateCheckInterval)
		defer ticker.Stop()
		host := hostOf(prog.startCfg.address)
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C():
				cert, notAfter, generated, err := loadOrCreateSelfSigned(prog.dataDir, host, certificateCheckNow())
				if err != nil {
					log.Error("relay: cannot check the self-signed certificate", "path", filepath.Join(prog.dataDir, selfSignedDir), "error", err)
					continue
				}
				// The generated line comes before the pair in use changes, so a
				// reader that sees the new expiry finds its line.
				if generated {
					log.Info("relay: self-signed certificate generated", "not_after", notAfter.UTC().Format(time.RFC3339))
				}
				prog.setCert(cert, notAfter)
			}
		}
	}()
	return func() { <-done }
}

// hostOf returns the host part of a canonical host:port.
func hostOf(hostport string) string {
	host, _, err := net.SplitHostPort(hostport)
	if err != nil {
		return hostport
	}
	return host
}

// isLoopbackListen reports whether the host of a listen address is a loopback
// address; an empty host means every local address and is not loopback.
func isLoopbackListen(listen string) bool {
	host, _, err := net.SplitHostPort(listen)
	if err != nil || host == "" {
		return false
	}
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// logLevelValue converts a validated configuration log level name to its slog
// level.
func logLevelValue(name string) slog.Level {
	switch name {
	case "debug":
		return slog.LevelDebug
	case "warn":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}

// runLogger returns the run log. A given logger's handler is wrapped in a gate
// that reads level on every record, so a configuration change applies at once.
// A nil logger writes the run log to standard error through runlog at the same
// level.
func runLogger(given *slog.Logger, level *slog.LevelVar) *slog.Logger {
	if given == nil {
		return runlog.NewLogger(runlog.ServiceOutput(os.Stderr), level)
	}
	return slog.New(levelGate{inner: given.Handler(), level: level})
}

// levelGate filters a handler's records by the level it reads at that moment.
type levelGate struct {
	inner slog.Handler
	level *slog.LevelVar
}

func (g levelGate) Enabled(ctx context.Context, level slog.Level) bool {
	return level >= g.level.Level() && g.inner.Enabled(ctx, level)
}

func (g levelGate) Handle(ctx context.Context, r slog.Record) error {
	return g.inner.Handle(ctx, r)
}

func (g levelGate) WithAttrs(attrs []slog.Attr) slog.Handler {
	return levelGate{inner: g.inner.WithAttrs(attrs), level: g.level}
}

func (g levelGate) WithGroup(name string) slog.Handler {
	return levelGate{inner: g.inner.WithGroup(name), level: g.level}
}
