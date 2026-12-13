package broker

import (
	"time"

	"github.com/wangzw/peers/internal/config"
)

// ConfigSource is the broker's injection point for configuration. Its methods
// mirror the exported functions of the config package; the broker never calls
// the config package directly.
type ConfigSource interface {
	// CheckRuntimeDir creates and verifies the runtime directory.
	CheckRuntimeDir() error
	// AccountLock returns the path of the account lock file.
	AccountLock() string
	// AccountLockCandidates returns the account lock path at every runtime
	// directory this account's Broker may use.
	AccountLockCandidates() []string
	// Load loads the configuration for the given mode.
	Load(mode config.Mode, listenOverride string) error
	// LoadEmbedded loads an embedded Broker's configuration.
	LoadEmbedded(o config.EmbeddedOptions) error
	// FlushAudit writes every open audit merge window at once and leaves the
	// audit log open; the embedded Broker's Stop calls it as its first step.
	FlushAudit()
	// BrokerDataDirs returns the data directories of the system Broker and of
	// the calling account's user Broker, without Load.
	BrokerDataDirs() (system, user string, err error)
	// Close releases the configuration singleton. It is idempotent.
	Close()
	// Paths returns the paths derived by Load; it returns the zero value
	// before Load.
	Paths() config.PathSet
	// Get returns the effective value of a key.
	Get(key string) (config.Value, error)
	// All returns every configuration entry.
	All() []config.Entry
	// Set validates and stores a value, returning the previous value.
	Set(actor config.Actor, key string, v config.Value) (config.Value, error)
	// ParseValue parses text according to the YAML type of the key.
	ParseValue(key, text string) (config.Value, error)
	// Validate registers a validation function for a key. The function runs
	// under the config lock and must not call exported config functions.
	Validate(key string, check func(old, new config.Value) error)
	// ProbeListen checks whether the Broker can listen on addr.
	ProbeListen(addr string) error
	// CheckLowPort applies the privileged-port rule to the loaded
	// configuration.
	CheckLowPort() error
	// Subscribe registers a callback for changes to a key. It panics if
	// called before Load.
	Subscribe(key string, onChange func(old, new config.Value))
	// SubscribeAdvertised registers a callback for changes to the advertised
	// addresses.
	SubscribeAdvertised(onChange func(old, new []config.AdvertisedAddr))
	// Advertised returns a copy of the advertised address list.
	Advertised() []config.AdvertisedAddr
	// Relays returns the configured relay entries in file order.
	Relays() []config.RelayEntry
	// ObsoleteKeys returns the relay entry keys that are no longer used and are
	// ignored, in file order.
	ObsoleteKeys() []string
	// SubscribeRelays registers a callback for changes to the relay entries.
	SubscribeRelays(onChange func(old, new []config.RelayEntry))
	// SetLocalFingerprint gives this Broker's fingerprint, from which a relay
	// address derives its rendezvous id.
	SetLocalFingerprint(fp [32]byte)
	// Audit appends an event to the audit log.
	Audit(e config.Event)
	// ReadAudit returns the events recorded since the given time, only the
	// newest limit of them when limit is above zero.
	ReadAudit(since time.Time, limit int) ([]config.Event, error)
	// ConfigDigest returns the digest of the configuration bytes this Broker
	// last adopted, in config.ConfigDigest's form.
	ConfigDigest() string
	// RelaysDigest returns the digest of the relays.yaml bytes this Broker last
	// adopted, in config.RelaysDigest's form.
	RelaysDigest() string
	// IgnoredRelaysSection returns the configuration file whose relays section
	// is ignored, or the empty string when there is none.
	IgnoredRelaysSection() string
}

type packageConfig struct{}

var _ ConfigSource = packageConfig{}

// PackageConfig returns the ConfigSource backed by the config package.
func PackageConfig() ConfigSource { return packageConfig{} }

func (packageConfig) CheckRuntimeDir() error { return config.CheckRuntimeDir() }

func (packageConfig) AccountLock() string { return config.AccountLock() }

func (packageConfig) AccountLockCandidates() []string { return config.AccountLockCandidates() }

func (packageConfig) Load(mode config.Mode, listenOverride string) error {
	return config.Load(mode, listenOverride)
}

func (packageConfig) LoadEmbedded(o config.EmbeddedOptions) error { return config.LoadEmbedded(o) }

func (packageConfig) FlushAudit() { config.FlushAudit() }

func (packageConfig) BrokerDataDirs() (system, user string, err error) {
	return config.BrokerDataDirs()
}

func (packageConfig) Close() { config.Close() }

func (packageConfig) Paths() config.PathSet { return config.Paths() }

func (packageConfig) Get(key string) (config.Value, error) { return config.Get(key) }

func (packageConfig) All() []config.Entry { return config.All() }

func (packageConfig) Set(actor config.Actor, key string, v config.Value) (config.Value, error) {
	return config.Set(actor, key, v)
}

func (packageConfig) ParseValue(key, text string) (config.Value, error) {
	return config.ParseValue(key, text)
}

func (packageConfig) Validate(key string, check func(old, new config.Value) error) {
	config.Validate(key, check)
}

func (packageConfig) ProbeListen(addr string) error { return config.ProbeListen(addr) }

func (packageConfig) CheckLowPort() error { return config.CheckLowPort() }

func (packageConfig) Subscribe(key string, onChange func(old, new config.Value)) {
	config.Subscribe(key, onChange)
}

func (packageConfig) SubscribeAdvertised(onChange func(old, new []config.AdvertisedAddr)) {
	config.SubscribeAdvertised(onChange)
}

func (packageConfig) Advertised() []config.AdvertisedAddr { return config.Advertised() }

func (packageConfig) Relays() []config.RelayEntry { return config.Relays() }

func (packageConfig) ObsoleteKeys() []string { return config.ObsoleteKeys() }

func (packageConfig) SubscribeRelays(onChange func(old, new []config.RelayEntry)) {
	config.SubscribeRelays(onChange)
}

func (packageConfig) SetLocalFingerprint(fp [32]byte) { config.SetLocalFingerprint(fp) }

func (packageConfig) Audit(e config.Event) { config.Audit(e) }

func (packageConfig) ReadAudit(since time.Time, limit int) ([]config.Event, error) {
	return config.ReadAudit(since, limit)
}

func (packageConfig) ConfigDigest() string { return config.ConfigDigest() }

func (packageConfig) RelaysDigest() string { return config.RelaysDigest() }

func (packageConfig) IgnoredRelaysSection() string { return config.IgnoredRelaysSection() }

// countingConfigSource counts every file event before it forwards the audit
// call to the wrapped source, so each file event the Broker records is also
// counted in Status. It carries the state Status and ReportFileEvent share.
type countingConfigSource struct {
	ConfigSource
	state *fileSecurityState
}

func (c countingConfigSource) Audit(e config.Event) {
	c.state.record(e)
	c.ConfigSource.Audit(e)
}

func (c countingConfigSource) fileSecurity() *fileSecurityState { return c.state }

// fileSecurityStateOf returns the file security state a counting ConfigSource
// carries, or false when cfg is not one.
func fileSecurityStateOf(cfg ConfigSource) (*fileSecurityState, bool) {
	carrier, ok := cfg.(interface{ fileSecurity() *fileSecurityState })
	if !ok {
		return nil, false
	}
	state := carrier.fileSecurity()
	if state == nil {
		return nil, false
	}
	return state, true
}
