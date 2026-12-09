package config

import (
	"log/slog"
	"net/netip"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/wangzw/peers/internal/accountdb"
)

type ticker interface {
	C() <-chan time.Time
	Stop()
}

type realTicker struct{ *time.Ticker }

func (t realTicker) C() <-chan time.Time { return t.Ticker.C }
func (t realTicker) Stop()               { t.Ticker.Stop() }

func newRealTicker(d time.Duration) ticker { return realTicker{time.NewTicker(d)} }

type addressSource interface {
	DefaultRouteAddresses() ([]netip.Addr, error)
}

type core struct {
	mu sync.Mutex

	mode   Mode
	paths  PathSet
	values map[string]Value

	effectiveListen listenAddr
	listenOverride  bool

	explicitAlias bool

	advertised  []AdvertisedAddr
	routes      []netip.Addr
	routesValid bool

	relays []RelayEntry
	// relaysObsolete holds the full keys of the relay entry fields no longer
	// used, in file order.
	relaysObsolete []string
	// relayFP is this Broker's fingerprint once SetLocalFingerprint gives it;
	// relayFPSet decides whether the relay items join the advertised list.
	relayFP    [32]byte
	relayFPSet bool

	validators map[string][]func(old, new Value) error
	subs       map[string][]func(old, new Value)
	advSubs    []func(old, new []AdvertisedAddr)
	relaySubs  []func(old, new []RelayEntry)

	notify notifier

	// auditMu guards the audit pointer and auditClosed. Audit and ReadAudit run
	// without core.mu, while close clears the pointer, so they need their own
	// lock. auditClosed tells a late append that no log may be created again.
	auditMu     sync.RWMutex
	audit       *auditLog
	auditClosed bool

	// auditMaxMiB and auditKeep hold the rotation limits. The audit writer reads
	// them without core.mu, because Audit may run while a configuration change
	// holds that lock.
	auditMaxMiB atomic.Int64
	auditKeep   atomic.Int64

	watch *configWatcher

	file              *configDocument
	lastFileHash      [32]byte
	lastRelaysHash    [32]byte
	lastIgnoredListen string
	// digest is ConfigDigest's value: sha256: and the hash of the configuration
	// bytes this Broker last adopted. It is written only on the notification
	// queue, after the adoption's other notifications, and under c.mu.
	digest string
	// relaysDigest is RelaysDigest's value, written like digest.
	relaysDigest string
	// ignoredRelaysSection reports that the configuration file holds a relays
	// section that is ignored because relay entries come only from relays.yaml.
	ignoredRelaysSection bool

	closed        bool
	noBackground  bool
	skipDataCheck bool

	addrTicker     ticker
	addrTickerDone chan struct{}

	now          func() time.Time
	newTicker    func(time.Duration) ticker
	hostname     func() (string, error)
	accountName  func() (string, error)
	homeDir      func() (string, error)
	euid         func() int
	routesSrc    addressSource
	writeFile    func(path string, data []byte, mode Mode) error
	readFile     func(path string) ([]byte, error)
	statFile     func(path string) (os.FileInfo, error)
	logger       *slog.Logger
	checkRuntime func() (string, error)

	// configFileRootOnly reports whether the configuration file may be written
	// only by root; a test seam, and low listen ports are allowed only while it
	// returns true.
	configFileRootOnly func(path string) (bool, error)
	// systemPaths overrides the fixed system path set; a test seam placing the
	// system paths under a temporary directory.
	systemPaths func() PathSet
}

var defaultLogger = func() *slog.Logger { return slog.Default() }

// lookupAccount reads one entry of the account database; a seam so a test can
// state its answer, including its failure, instead of using the host's database.
var lookupAccount = accountdb.LookupUID

func accountHomeDir() (string, error) {
	if u, err := lookupAccount(uint32(os.Getuid())); err == nil && u.Home != "" {
		return u.Home, nil
	}
	return os.UserHomeDir()
}

// homeDirSource is the seam the peers_testenv build replaces; production code never replaces it.
var homeDirSource = accountHomeDir

// HomeDir returns the calling process's account's home directory as the user
// form of the configuration finds it: the account database entry of the real
// uid, else $HOME; it does not depend on Load.
func HomeDir() (string, error) {
	return homeDirSource()
}

func runningAccountName() (string, error) {
	u, err := lookupAccount(uint32(os.Geteuid()))
	if err != nil {
		return "", err
	}
	return u.Name, nil
}

func newCore() *core {
	hostname := os.Hostname
	c := &core{
		values:             make(map[string]Value),
		validators:         make(map[string][]func(old, new Value) error),
		subs:               make(map[string][]func(old, new Value)),
		now:                time.Now,
		newTicker:          newRealTicker,
		hostname:           hostname,
		accountName:        runningAccountName,
		homeDir:            homeDirSource,
		euid:               os.Geteuid,
		routesSrc:          platformAddressSource{},
		writeFile:          writeConfigFile,
		readFile:           readConfigFileLimited,
		statFile:           os.Stat,
		logger:             defaultLogger(),
		configFileRootOnly: configFileRootOnlyWritable,
	}
	c.publishAuditLimitsLocked()
	return c
}

// publishAuditLimitsLocked makes the current audit rotation keys visible to the
// audit writer, which reads them without core.mu. The caller must hold c.mu or
// be initializing the core.
func (c *core) publishAuditLimitsLocked() {
	maxMiB := defaultValue(keyTable["log.audit_max_mib"], defaultContext{}).Int
	keep := defaultValue(keyTable["log.audit_keep"], defaultContext{}).Int
	if v, ok := c.values["log.audit_max_mib"]; ok {
		maxMiB = v.Int
	}
	if v, ok := c.values["log.audit_keep"]; ok {
		keep = v.Int
	}
	c.auditMaxMiB.Store(maxMiB)
	c.auditKeep.Store(keep)
}

// auditLimitValues returns the rotation limits in effect for the audit writer.
func (c *core) auditLimitValues() auditLimits {
	return auditLimits{
		maxBytes: c.auditMaxMiB.Load() * auditSizeUnit,
		keep:     int(c.auditKeep.Load()),
	}
}

// hostnameString returns the sanitized hostname without taking the lock; the
// caller must hold it or be initializing the core.
func (c *core) hostnameString() string {
	return sanitizeHostnameFrom(c.hostname, c.logger)
}

func sanitizeHostnameFrom(fn func() (string, error), logger *slog.Logger) string {
	name, err := fn()
	if err != nil {
		logger.Error("config: cannot read the system hostname", "error", err)
		return ""
	}
	return sanitizeHostname(name)
}

// accountString returns the account name the Broker runs as, or its numeric uid
// when the lookup fails or the name is empty; the user and embedded forms carry
// an account part and a system Broker has none and never looks one up.
func (c *core) accountString() string {
	if c.mode != ModeUser && c.mode != ModeEmbedded {
		return ""
	}
	name, err := c.accountName()
	if err == nil && name != "" {
		return name
	}
	euid := c.euid
	if euid == nil {
		euid = os.Geteuid
	}
	uid := strconv.Itoa(euid())
	c.logger.Warn("config: cannot look up the account name; using the uid instead",
		"uid", uid, "error", err)
	return uid
}

// defaultAliasLocked derives the default alias for the current deployment
// mode, hostname and account. An embedded Broker adds the fingerprint suffix
// once SetLocalFingerprint has given its fingerprint. The caller must hold c.mu
// or be initializing the core.
func (c *core) defaultAliasLocked() string {
	hostname, account := c.hostnameString(), c.accountString()
	if c.mode == ModeEmbedded && c.relayFPSet {
		return embeddedDefaultAlias(hostname, account, c.relayFP)
	}
	return defaultAlias(c.mode, hostname, account)
}

// close stops every goroutine and open file; it is idempotent.
func (c *core) close() {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	c.closed = true
	w := c.watch
	stop := c.addrTickerDone
	t := c.addrTicker
	c.watch = nil
	c.addrTicker = nil
	notify := c.notify
	c.auditMu.Lock()
	audit := c.audit
	c.audit = nil
	c.auditClosed = true
	c.auditMu.Unlock()
	c.mu.Unlock()

	if w != nil {
		w.stop()
	}
	if t != nil {
		t.Stop()
	}
	if stop != nil {
		close(stop)
	}
	if notify != nil {
		notify.close()
	}
	if audit != nil {
		_ = audit.close()
	}
}
