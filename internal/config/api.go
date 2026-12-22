package config

import (
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"sync"
	"time"
)

// Mode is the Broker's deployment form; it decides the paths of the
// configuration file, data directory and audit log.
type Mode int

const (
	// ModeUser is a Broker serving one account.
	ModeUser Mode = iota
	// ModeSystem is a Broker serving every account on the host.
	ModeSystem
	// ModeEmbedded is an embedded Broker inside a peers mcp process; only
	// LoadEmbedded loads it.
	ModeEmbedded
)

// ValueKind is the type of a configuration value.
type ValueKind uint8

// The ValueKind constants are the types a configuration value can hold.
const (
	KindUnset ValueKind = iota
	KindString
	KindBool
	KindInt
	KindDuration
	KindStringList
	KindSecret
)

// Value is a configuration value; only the field selected by Kind is
// meaningful.
type Value struct {
	// Kind is the type of the value.
	Kind ValueKind
	// String is the value for KindString, and the text of a secret key.
	String string
	// Bool is the value for KindBool.
	Bool bool
	// Int is the value for KindInt.
	Int int64
	// Duration is the value for KindDuration.
	Duration time.Duration
	// Strings is the value for KindStringList; callers receive a copy.
	Strings []string
	// SecretIsSet reports whether a secret key has a value. Get and All never
	// return the value; it is read with Secret.
	SecretIsSet bool
}

// Entry is one configuration key and its effective value.
type Entry struct {
	// Key is the configuration key's name.
	Key string
	// Value is the key's effective value.
	Value Value
}

// Actor identifies who initiated a change or an event.
type Actor struct {
	// UIDKnown reports whether UID is the local caller's effective account; a
	// caller that could not establish an identity leaves it false and is
	// treated as unprivileged.
	UIDKnown bool
	// UID is the caller's effective account, used by rules that depend on root.
	UID uint32
	// Account is the caller's account name.
	Account string
	// Agent is the initiating agent's address, empty when not an agent.
	Agent string
}

// AdvertisedAddr is one entry in the advertised address list.
type AdvertisedAddr struct {
	// Kind is the address kind, deciding how another Broker reaches this one.
	Kind string
	// Addr is the address spelling for Kind; a direct address is host:port.
	Addr string
}

// The advertised address kinds, and the cap on the relay items of an
// advertised address list.
const (
	// AdvertisedKindDirect is the direct address kind.
	AdvertisedKindDirect = "direct"
	// AdvertisedKindRelay is the relay address kind.
	AdvertisedKindRelay = "relay"
	// MaxRelayAdvertised is the cap on the relay items of any advertised address
	// list.
	MaxRelayAdvertised = 4
)

// RelayEntry is one configured relay; Address is canonical. Exactly one of
// APIKey and APIKeyEnv is set in the file; after loading, APIKey holds the
// resolved key for an entry with APIKeyEnv, except under
// EmbeddedOptions.Offline.
type RelayEntry struct {
	// Name is the entry's name in relays.yaml.
	Name string
	// Address is the relay's canonical host:port.
	Address string
	// APIKey is the relay API key, resolved from APIKeyEnv when the entry
	// names a variable.
	APIKey string
	// APIKeyEnv is the name of the environment variable of the Broker process
	// that holds the relay API key.
	APIKeyEnv string
	// Register reports whether this Broker advertises the relay.
	Register bool
	// TrustSelfSigned reports whether this Broker accepts the relay's
	// self-signed certificate that names its host and is within its validity
	// period, when the certificate does not verify against the public
	// certificate authorities.
	TrustSelfSigned bool
}

// EmbeddedOptions configures LoadEmbedded.
type EmbeddedOptions struct {
	// PersistDir is empty or an absolute path that broker has already created,
	// checked and locked.
	PersistDir string
	// Relays are the session's --relay entries in option order, each with
	// APIKeyEnv set and APIKey empty. Address is as given on the command line;
	// LoadEmbedded canonicalizes it and sets APIKeyEnv to
	// RelayKeyVariable(name). A non-empty Relays replaces the stored entries as
	// a whole.
	Relays []RelayEntry
	// LookupEnv resolves an api_key_env; nil fails any load with an entry to
	// resolve. cmd/peers gives one that removes each variable it reads.
	LookupEnv func(name string) (value string, ok bool)
	// Offline loads for the --dir commands: no variable is resolved, no entry
	// needs a key, and an entry of P/relays.yaml that stores api_key is
	// accepted and its value never used.
	Offline bool
	// Logger receives every run-log line and, without PersistDir, every audit
	// record of this instance; required.
	Logger *slog.Logger
}

// PeerRef identifies a peer Broker.
type PeerRef struct {
	// Fingerprint is the peer Broker's fingerprint.
	Fingerprint [32]byte
	// Alias is the peer Broker's alias.
	Alias string
}

// EventKind is the closed set of audit event types.
type EventKind string

// The EventKind constants name each audit event type.
const (
	EventConfigSet          EventKind = "config_set"
	EventConfigFileChanged  EventKind = "config_file_changed"
	EventPairingKeyCreated  EventKind = "pairing_key_created"
	EventPairingSucceeded   EventKind = "pairing_succeeded"
	EventPairingFailed      EventKind = "pairing_failed"
	EventLinkUp             EventKind = "link_up"
	EventLinkDown           EventKind = "link_down"
	EventUnpaired           EventKind = "unpaired"
	EventConnectionRejected EventKind = "connection_rejected"
	EventRejectedByPeer     EventKind = "rejected_by_peer"
	// EventLocalAliasAssigned is kept readable for audit logs written before
	// 0.7.0; it is never written.
	EventLocalAliasAssigned EventKind = "local_alias_assigned"
	EventConfigRejected     EventKind = "config_rejected"
	EventUpdateApplied      EventKind = "update_applied"
	EventUpdateFailed       EventKind = "update_failed"
	EventAddressListRefused EventKind = "address_list_refused"
	EventCardInvalid        EventKind = "card_invalid"
	EventPeerAdded          EventKind = "peer_added"

	EventFileTokenRejected   EventKind = "file_token_rejected"
	EventFileContentMismatch EventKind = "file_content_mismatch"
	EventFileSendRefused     EventKind = "file_send_refused"
	EventFileWriteRefused    EventKind = "file_write_refused"
	EventFileTransferRefused EventKind = "file_transfer_refused"
)

var allEventKinds = map[EventKind]bool{
	EventConfigSet:           true,
	EventConfigFileChanged:   true,
	EventPairingKeyCreated:   true,
	EventPairingSucceeded:    true,
	EventPairingFailed:       true,
	EventLinkUp:              true,
	EventLinkDown:            true,
	EventUnpaired:            true,
	EventConnectionRejected:  true,
	EventRejectedByPeer:      true,
	EventLocalAliasAssigned:  true,
	EventConfigRejected:      true,
	EventUpdateApplied:       true,
	EventUpdateFailed:        true,
	EventAddressListRefused:  true,
	EventCardInvalid:         true,
	EventPeerAdded:           true,
	EventFileTokenRejected:   true,
	EventFileContentMismatch: true,
	EventFileSendRefused:     true,
	EventFileWriteRefused:    true,
	EventFileTransferRefused: true,
}

// TargetRef names the local agent of a file event.
type TargetRef struct {
	// Address is the agent's unique address.
	Address string
	// Account is the agent's account.
	Account string
}

// Event is one audit record.
type Event struct {
	// Time is the event time.
	Time time.Time
	// Event is the event type.
	Event EventKind
	// Actor is the initiating agent's address, empty when not an agent.
	Actor string
	// Account is the initiating account, empty when triggered by a peer, a file
	// change or the system.
	Account string
	// Peer is the related Broker, nil when unrelated.
	Peer *PeerRef
	// Target names the local agent of a file event, its unique address and
	// account; every file event sets it.
	Target *TargetRef
	// Key is the configuration key of a change.
	Key string
	// Old is the value before the change, nil when not a change.
	Old *Value
	// New is the value after the change, nil when not a change.
	New *Value
	// Count is the number of merged events, zero when not merged.
	Count uint64
	// Detail is supplementary text such as a failure reason.
	Detail string
	// MergeKey decides only whether two events merge and is not part of the
	// public record; for connection_rejected it takes precedence over
	// Peer.Fingerprint, which the other side chooses.
	MergeKey string
}

// PathSet is the set of files this package uses.
type PathSet struct {
	// RuntimeDir is the runtime directory holding the local socket and the
	// account lock.
	RuntimeDir string
	// RuntimeDirFallback describes why RuntimeDir is the fallback location; nil
	// when RuntimeDir is the preferred one.
	RuntimeDirFallback *RuntimeDirFallback
	// ConfigFile is the configuration file's path.
	ConfigFile string
	// RelaysFile is the relay entries file's path, relays.yaml beside
	// ConfigFile; empty for an in-memory embedded Broker.
	RelaysFile string
	// DataDir is the data directory's path.
	DataDir string
	// StateDir is the state directory's path.
	StateDir string
	// AuditLog is the audit log's path.
	AuditLog string
	// InMemory reports an embedded Broker without a persistence directory:
	// every path is empty and every record stays in memory.
	InMemory bool
}

// RuntimeDirFallback describes the preferred runtime directory that another
// account had taken when the fallback location was chosen.
type RuntimeDirFallback struct {
	// TakenPath is the preferred runtime directory that could not be used.
	TakenPath string
	// OwnerUID is the account that owns TakenPath, or -1 when it is a symbolic
	// link or not a directory and its owner is not inspected.
	OwnerUID int
}

// The exported errors are sentinels for callers to match with errors.Is.
var (
	ErrNotLoaded          = errors.New("the configuration is not loaded")
	ErrAlreadyLoaded      = errors.New("the configuration is already loaded")
	ErrUnknownKey         = errors.New("unknown configuration key")
	ErrSecretKey          = errors.New("a secret key can only be set in the file")
	ErrListenOverridden   = errors.New("the listen address is fixed by the command line")
	ErrInvalidValue       = errors.New("invalid value")
	ErrInvalidCombination = errors.New("invalid listen/advertise combination")
	ErrTooManyAddresses   = errors.New("too many advertised addresses")
	// ErrTooManyRelayAddresses reports that the relay entries set to register
	// exceed MaxRelayAdvertised.
	ErrTooManyRelayAddresses = errors.New("too many relay entries set to register")
	// ErrUnknownRelay reports a relay key whose entry does not exist; the
	// message names the configuration file and peers relay add.
	ErrUnknownRelay = errors.New("unknown relay entry")
	// ErrRelayEntryExists reports Add of a name an entry already has.
	ErrRelayEntryExists = errors.New("relay entry already exists")
	// ErrRelayEntryReadOnly reports a Set of a relay entry key that cannot be
	// changed through Set.
	ErrRelayEntryReadOnly = errors.New("a relay entry key cannot be changed through set_config or peers-broker config set")
	// ErrStoredRelayKey reports an edit that would store api_key in a
	// persistence directory, or an edit of such a file while an entry still
	// stores api_key, and the refusal of a persistence directory whose
	// relays.yaml stores api_key.
	ErrStoredRelayKey = errors.New("a persistence directory stores no relay API key")
	// ErrRelayKeyVariable reports an api_key_env whose variable is unset, empty
	// or malformed.
	ErrRelayKeyVariable = errors.New("the relay API key variable is unusable")
	ErrFileWrite        = errors.New("cannot write the configuration file")
	// ErrLowPortDenied reports that a system Broker refused a listen port
	// below 1024 because the caller is not root or another account can write
	// the configuration file.
	ErrLowPortDenied = errors.New("a listen port below 1024 requires root and a configuration file that only root can write")
	// ErrDataUnavailable reports that the data directory or the audit log
	// cannot be used; a Broker started with --allow-degraded runs diagnostics
	// only instead of exiting.
	ErrDataUnavailable = errors.New("the data directory or audit log is unavailable")
)

// ErrEmbeddedFixed reports a Set of a key an embedded Broker holds at a fixed
// empty value.
var ErrEmbeddedFixed = errors.New("an embedded Broker listens on no address and has no local socket")

// DataUnavailableError is a failed Load whose cause is the data directory or
// the audit log. Every other startup check has passed, so a system Broker can
// still bind its local socket with the loaded group and permissions while it
// runs diagnostics only. The error text names no configuration value.
type DataUnavailableError struct {
	// Paths are the resolved paths of the failed load.
	Paths PathSet
	// LocalSocketGroup is the loaded broker.local_socket_group.
	LocalSocketGroup string
	// LocalSocketMode is the loaded broker.local_socket_mode.
	LocalSocketMode string
	// Err is the underlying cause.
	Err error
}

// Error returns the sentinel text followed by the cause when there is one.
func (e *DataUnavailableError) Error() string {
	if e.Err == nil {
		return ErrDataUnavailable.Error()
	}
	return ErrDataUnavailable.Error() + ": " + e.Err.Error()
}

// Unwrap matches both ErrDataUnavailable and the concrete cause.
func (e *DataUnavailableError) Unwrap() []error {
	if e.Err == nil {
		return []error{ErrDataUnavailable}
	}
	return []error{ErrDataUnavailable, e.Err}
}

// global is the package singleton; tests replace it through installTestCore
// under globalTestMu.
var global struct {
	mu   sync.RWMutex
	core *core
}

func currentCore() *core {
	global.mu.RLock()
	defer global.mu.RUnlock()
	return global.core
}

// Load resolves the paths for mode and loads the configuration. A non-empty
// listenOverride replaces broker.listen for this run only. It returns
// ErrAlreadyLoaded when a configuration is already loaded, a
// *DataUnavailableError when the data directory or audit log cannot be used,
// and other errors when the configuration is invalid.
func Load(mode Mode, listenOverride string) error {
	global.mu.Lock()
	defer global.mu.Unlock()
	if global.core != nil {
		return ErrAlreadyLoaded
	}
	if err := takeAccountInitErr(); err != nil {
		return err
	}
	c := newCore()
	if err := c.load(mode, listenOverride); err != nil {
		c.close()
		return err
	}
	global.core = c
	return nil
}

// Close stops the background goroutines and closes the audit log. It is
// idempotent and is safe to call when nothing is loaded.
func Close() {
	global.mu.Lock()
	c := global.core
	global.core = nil
	global.mu.Unlock()
	if c != nil {
		c.close()
	}
}

// Paths returns the paths of the loaded instance: the runtime directory,
// configuration file, relay entries file, data directory, state directory and
// audit log; it returns a zero PathSet before Load.
func Paths() PathSet {
	c := currentCore()
	if c == nil {
		return PathSet{}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.paths
}

// Get returns the effective value of one key, or ErrNotLoaded before Load. A
// fixed key that is secret returns KindSecret with SecretIsSet and no value. A
// key of the relay grammar is read from its entry, api_key as a set secret; a
// relay key under a name with no entry returns ErrUnknownRelay, whose message
// names the configuration file and the command that adds the entry, and a key
// outside the relay grammar or the key table returns ErrUnknownKey.
func Get(key string) (Value, error) {
	c := currentCore()
	if c == nil {
		return Value{}, ErrNotLoaded
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.getLocked(key)
}

// KeyNames returns every configuration key in lexicographic order. It reads
// only the package's key table, so it works before Load and without a Broker.
func KeyNames() []string {
	return allKeyNames()
}

// KeyPatterns returns the key names with a variable part in the order address,
// api_key, api_key_env, register, trust_self_signed, written with <name> for
// the relay entry's name: relays.<name>.address, relays.<name>.api_key,
// relays.<name>.api_key_env, relays.<name>.register,
// relays.<name>.trust_self_signed. It does not depend on Load or on a Broker.
func KeyPatterns() []string {
	patterns := make([]string, 0, len(relayFields))
	for _, field := range relayFields {
		patterns = append(patterns, "relays.<name>."+field)
	}
	return patterns
}

// All returns every known key in lexicographic order: the fixed keys and the
// relay keys of every relay entry, relays.<name>.api_key_env only for an entry
// that names a variable.
func All() []Entry {
	c := currentCore()
	if c == nil {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.allLocked()
}

// Set validates one value and persists it, updates memory, writes an audit
// record and queues the notifications. It returns ErrNotLoaded before Load,
// ErrRelayEntryReadOnly for every key that begins with relays., whatever its
// value, ErrUnknownKey or ErrSecretKey for any other refused key,
// ErrListenOverridden or ErrLowPortDenied for broker.listen, ErrInvalidValue
// when a value fails its own check or two link keys disagree, ErrInvalidCombination
// when broker.listen and broker.advertise or broker.advertise_extra disagree,
// ErrTooManyAddresses when more than eight addresses are advertised, and
// ErrFileWrite when the file cannot be written.
func Set(actor Actor, key string, v Value) (Value, error) {
	c := currentCore()
	if c == nil {
		return Value{}, ErrNotLoaded
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.setLocked(actor, key, v)
}

// Secret returns the value of the pre-provisioned static key, or an empty string
// for any other key or before Load. A relay API key is read through Relays, so
// its key gives the empty string here.
func Secret(key string) string {
	c := currentCore()
	if c == nil {
		return ""
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.secretLocked(key)
}

// Advertised returns a copy of the advertised address list.
func Advertised() []AdvertisedAddr {
	c := currentCore()
	if c == nil {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return copyAddresses(c.advertised)
}

// SetLocalFingerprint gives this Broker's fingerprint, from which each relay
// item of the advertised address list derives its rendezvous id. It does nothing
// before Load or after Close; after Load a later call replaces the fingerprint
// and recomputes the list.
func SetLocalFingerprint(fp [32]byte) {
	c := currentCore()
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.setLocalFingerprintLocked(fp)
}

// Relays returns a copy of the configured relay entries in file order, API keys
// included. It and SubscribeRelays' notification lists are the only paths by
// which a relay API key leaves this package. It returns nil before Load, after
// Close and when no entry is configured.
func Relays() []RelayEntry {
	c := currentCore()
	if c == nil {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil
	}
	return copyRelays(c.relays)
}

// ConfigDigest returns "sha256:" followed by the 64 lowercase hexadecimal
// digits of the SHA-256 of the configuration file bytes this Broker last
// adopted: the bytes Load read (the empty input when the file is missing), the
// bytes a successful Set wrote, and the bytes of a reload. A file that cannot be
// parsed or is empty, and a failed write, leave it unchanged. A new digest
// becomes visible only after every subscriber notification of the same
// adoption has been delivered. It is empty before Load and after Close.
func ConfigDigest() string {
	c := currentCore()
	if c == nil {
		return ""
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return ""
	}
	return c.digest
}

// RelaysDigest returns "sha256:" followed by the 64 lowercase hexadecimal
// digits of the SHA-256 of the relays.yaml bytes this Broker last adopted, the
// empty input while the file is missing. A reload that keeps every entry
// because relays.yaml is invalid leaves it unchanged. A new digest becomes
// visible only after every subscriber notification of the same adoption has
// been delivered. It is empty before Load, after Close and for an embedded
// Broker.
func RelaysDigest() string {
	c := currentCore()
	if c == nil {
		return ""
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || c.mode == ModeEmbedded {
		return ""
	}
	return c.relaysDigest
}

// IgnoredRelaysSection returns the configuration file's path while that file
// has a top-level relays key, which is ignored because relay entries are read
// only from relays.yaml; it returns the empty string otherwise, before Load and
// after Close.
func IgnoredRelaysSection() string {
	c := currentCore()
	if c == nil {
		return ""
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || !c.ignoredRelaysSection {
		return ""
	}
	return c.paths.ConfigFile
}

// ObsoleteKeys returns the relay entry keys that are no longer used and are
// ignored, relays.<name>.fingerprint for each entry that has one, in file
// order; nil before Load, after Close or when there is none. It is a
// package-level function like Relays, since the package has no State type.
func ObsoleteKeys() []string {
	c := currentCore()
	if c == nil {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil
	}
	return copyStrings(c.relaysObsolete)
}

// SubscribeRelays registers a callback for changes of the relay entries; each
// notification carries the whole list before and after, API keys included, and
// is delivered in commit order with the other notifications. It panics before
// Load or with a nil callback.
func SubscribeRelays(onChange func(old, new []RelayEntry)) {
	c := currentCore()
	if c == nil {
		panic("config: SubscribeRelays called before Load")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if onChange == nil {
		panic("config: SubscribeRelays with a nil callback")
	}
	c.relaySubs = append(c.relaySubs, onChange)
}

// HasRelayKey reports whether a relay entry has relay's canonical host:port. It
// returns false when relay cannot be canonicalized, before Load and after Close.
func HasRelayKey(relay string) bool {
	c := currentCore()
	if c == nil {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.hasRelayKeyLocked(relay)
}

// Hostname returns the sanitized system hostname. It returns an empty string
// when os.Hostname fails, after logging the error.
func Hostname() string {
	if c := currentCore(); c != nil {
		return c.hostnameString()
	}
	return sanitizeHostnameFrom(os.Hostname, defaultLogger())
}

// SubscribeAdvertised registers a callback for changes of the advertised
// address list; it panics before Load or with a nil callback.
func SubscribeAdvertised(onChange func(old, new []AdvertisedAddr)) {
	c := currentCore()
	if c == nil {
		panic("config: SubscribeAdvertised called before Load")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if onChange == nil {
		panic("config: SubscribeAdvertised with a nil callback")
	}
	c.advSubs = append(c.advSubs, onChange)
}

// Validate registers an extra check for one key. Set and reload call it before
// committing, while the package lock is held, so it must not call this
// package's other exported functions. A check for broker.listen must only probe
// whether the address can be bound, for example with ProbeListen, and must not
// keep the listener it opens; the real bind happens later in the subscriber. It
// panics before Load, with a nil check or for an unknown key.
func Validate(key string, check func(old, new Value) error) {
	c := currentCore()
	if c == nil {
		panic("config: Validate called before Load")
	}
	if check == nil {
		panic("config: Validate with a nil callback for " + key)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := lookupKey(key); !ok {
		panic("config: Validate for unknown key " + key)
	}
	c.validators[key] = append(c.validators[key], check)
}

// probeListenNet is net.Listen for ProbeListen; tests replace it to observe the
// listener a probe opens.
var probeListenNet = net.Listen

// ProbeListen reports whether this process can bind addr, which uses the
// broker.listen syntax. It binds and closes a TCP listener, so no listener
// survives the check and the address stays free for the real listener; another
// process can still take it before the rebind. An empty addr means not
// listening and always succeeds.
func ProbeListen(addr string) error {
	if addr == "" {
		return nil
	}
	if _, err := parseListen(addr); err != nil {
		return err
	}
	ln, err := probeListenNet("tcp", addr)
	if err != nil {
		return fmt.Errorf("cannot bind %q: %w", addr, err)
	}
	if err := ln.Close(); err != nil {
		return fmt.Errorf("cannot close the probe listener on %q: %w", addr, err)
	}
	return nil
}

// ListenFromFile returns the effective broker.listen value of the file at path,
// using the default when the key is absent. A missing file is an empty
// configuration; an invalid value is an error. It only reads: it does not load
// the package or create any path.
func ListenFromFile(path string) (string, error) {
	doc, err := readConfigFile(path)
	if err != nil {
		return "", err
	}
	if err, bad := doc.invalid["broker.listen"]; bad {
		return "", err
	}
	value := ""
	if doc.present["broker.listen"] {
		value = doc.values["broker.listen"].String
	} else {
		spec, ok := lookupKey("broker.listen")
		if !ok {
			return "", errors.New("broker.listen is not a known key")
		}
		value = defaultValue(spec, defaultContext{}).String
	}
	if _, err := parseListen(value); err != nil {
		return "", wrapInvalid("broker.listen", err.Error())
	}
	return value, nil
}

// Subscribe registers a callback for changes of one key; it panics before Load,
// for an unknown key or with a nil callback.
func Subscribe(key string, onChange func(old, new Value)) {
	c := currentCore()
	if c == nil {
		panic("config: Subscribe called before Load")
	}
	if onChange == nil {
		panic("config: Subscribe with a nil callback for " + key)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := lookupKey(key); !ok {
		panic("config: Subscribe for unknown key " + key)
	}
	c.subs[key] = append(c.subs[key], onChange)
}

// Audit appends one record. A failure to write is logged and does not fail the
// operation that produced the event.
func Audit(e Event) {
	c := currentCore()
	if c == nil {
		defaultLogger().Error("config_audit_before_load", "audit_event", string(e.Event))
		return
	}
	c.auditAppend(e)
}

// AppendAudit writes one record to the audit log at path without loading the
// configuration. The Broker uses Audit; this entry point is for a process that
// is not the Broker, such as the detached launchd reload helper. An event that
// would merge in a running Broker is written as one record.
func AppendAudit(path string, e Event) error {
	if path == "" {
		return errors.New("the audit log path is empty")
	}
	a, err := openAudit(path, time.Now, slog.Default())
	if err != nil {
		return err
	}
	defer func() { _ = a.close() }()
	return a.append(e)
}

// ReadAudit returns the records at or after since from the kept generations, the
// current file and the open merge windows, sorted by time, oldest first; with limit
// greater than zero it returns only the newest limit of them. An embedded Broker
// without a persistence directory returns no record.
func ReadAudit(since time.Time, limit int) ([]Event, error) {
	c := currentCore()
	if c == nil {
		return nil, ErrNotLoaded
	}
	return c.readAudit(since, limit)
}

// FlushAudit writes every open audit merge window now, as its expiry would, and
// leaves the audit log open: a later mergeable event opens a new window. The
// embedded Broker's Stop calls it first. It does nothing before Load or after
// Close.
func FlushAudit() {
	c := currentCore()
	if c == nil {
		return
	}
	c.flushAudit()
}

func wrapInvalid(key, reason string) error {
	return fmt.Errorf("%w: %s: %s", ErrInvalidValue, key, reason)
}

func copyValue(v Value) Value {
	if v.Strings != nil {
		v.Strings = append([]string(nil), v.Strings...)
	}
	return v
}

func copyAddresses(in []AdvertisedAddr) []AdvertisedAddr {
	if in == nil {
		return nil
	}
	return append([]AdvertisedAddr(nil), in...)
}
