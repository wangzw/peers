# config

`config` stores the [Broker](../../glossary.md)'s configuration and audit log, and provides the location of each kind of file under the three deployment forms, or states that every record stays in memory. Configuration is a set of named, typed keys with defaults, settable by a user editing the file and readable and modifiable through the local interface; the list of named [relay](../../glossary.md) entries the Broker registers at and dials through is kept apart, in `relays.yaml` beside the configuration file ([ADR-relay-entries-file](../../adr/adr-relay-entries-file.md)). The audit log is an append-only record of events. A Broker has three forms: the system Broker, a user Broker and the [embedded Broker](../../glossary.md) that runs inside one session's MCP adapter. The first two keep their records in files at fixed locations and are configured by editing a file. The embedded Broker has no configuration file unless its session names a persistence directory: it keeps every record in memory, or in one persistence directory when its session names one, laid out as a user Broker's `~/.peers`, and takes its relay entries from the session's startup parameters or from that directory ([ADR-broker-deployment-modes](../../adr/adr-broker-deployment-modes.md)). At every level the configuration and the data are kept apart from the state the Broker writes while it runs ([ADR-data-and-state-directories](../../adr/adr-data-and-state-directories.md)). Other packages read the values and paths they need from here and hand it the events that must leave a trace. It references no other package of this project except `relayaddr`, `relayproto` and `accountdb`: `relayaddr` and `accountdb` depend only on the standard library, and `relayproto` only on `relayaddr`.

## Responsibilities

- Provide the paths of the runtime directory, configuration file, relay entries file, data directory, state directory, audit log and account lock by account and deployment form, and the location of an account's chat session directory ([ADR-broker-deployment-modes](../../adr/adr-broker-deployment-modes.md), [ADR-data-and-state-directories](../../adr/adr-data-and-state-directories.md)). The relay entries file `relays.yaml` lies beside the configuration file, and the state directory is the `state` subdirectory of the data directory at every level. For an embedded Broker, report through `PathSet.InMemory` that every record stays in memory when no persistence directory is given, with every path empty, and otherwise give the files inside the persistence directory (`REQ-embedded-broker-010`, `REQ-embedded-broker-011`, `REQ-embedded-broker-015`, `REQ-broker-config-165`).
- At `Load` of a system or user Broker, which runs after the account lock is taken, create a missing data or state directory with mode `0700`, and tighten an existing data directory, its state directory, and the configuration and relay entries files that lie in the data directory (user level) to `0700` and `0600` when they belong to the running account and grant the group or others any permission, writing one Warn line `mode_repaired` per path; refuse a symbolic link, a path of the wrong type or one another account owns, naming the path and what to do. The system level's `/etc/peers` and its files keep their group and mode. Provide `OpenOwned`, the one check-and-repair routine every module uses for the files it owns ([Mode Repair](#mode-repair), `REQ-broker-config-168`, `REQ-broker-config-169`, `REQ-broker-config-132`).
- Load an embedded Broker's configuration from `LoadEmbedded`: the relay entries given by the session's startup parameters replace the ones stored in `P/relays.yaml` as a whole, and are written there only when they differ from the stored entries; the values stored in the persistence directory apply otherwise. Resolve each entry's `api_key_env` through `EmbeddedOptions.LookupEnv`, and refuse an entry of `P/relays.yaml` that stores `api_key`. Refuse to start and name the item when an entry, a variable or a stored value is invalid, and start no file watch. With `EmbeddedOptions.Offline`, as `broker.OpenDir` loads a directory for the `--dir` commands, resolve no variable and accept an entry that stores `api_key` without using its value, so that `peers relay change --key-env` and `peers relay remove` can repair a directory an earlier release wrote; only a session's start refuses such an entry (`REQ-embedded-broker-005`, `REQ-embedded-broker-006`, `REQ-embedded-broker-015`, `REQ-embedded-broker-031`, `REQ-embedded-broker-032`, `REQ-embedded-broker-041`, `REQ-embedded-broker-028`).
- Load the configuration file at startup, taking defaults for missing keys, refusing to start and naming the key when a key's type or value is invalid; refuse to start and name both items when the combination of listen-address and advertised-address configuration is invalid, refuse to start and name the item when the advertised address list would hold more than 8 direct items or more than 4 relay items, refuse to start and name the relay option when a relay entry has no relay API key, and do not commit such runtime changes (`REQ-broker-config-032`, `REQ-broker-config-036`, `REQ-broker-config-079`, `REQ-broker-config-086`).
- Take the listen address given by a startup parameter as this run's value without writing it into the configuration file, so that `broker.listen` in the file has no effect in this run; during that time a call through the local interface that modifies `broker.listen` fails (`REQ-broker-config-025`, `REQ-broker-config-029`).
- Derive the default alias from the system hostname and the account running the Broker when no alias is configured, and for an embedded Broker the user form's alias followed by the first 6 hexadecimal digits of the fingerprint (`REQ-broker-pairing-002`, `REQ-embedded-broker-014`).
- Derive this run's advertised address list: the direct items from the listen address, `broker.advertise` and `broker.advertise_extra`, taking the addresses of the interface that holds the default route when listening on every address, followed by a relay item for each relay entry set to register, whatever that relay's state, for use by [link](design-link.md), [pairing](design-pairing.md) and [directory](design-directory.md) ([ADR-advertised-address](../../adr/adr-advertised-address.md), `REQ-broker-config-030`, `REQ-broker-config-031`, `REQ-broker-config-033`, `REQ-broker-config-035`, `REQ-broker-config-077`).
- Re-enumerate the local addresses every `broker.address_check_interval` and notify subscribers when the advertised address list changes (`REQ-broker-discovery-016`).
- Store the relay entries, each named and giving the relay's address, either a relay API key or the name of the environment variable that holds one (`api_key_env`), whether the Broker trusts a self-signed certificate of that relay and whether the Broker registers there; read them only from `relays.yaml` (an embedded Broker's `P/relays.yaml`), resolve each `api_key_env` from the Broker process's environment, ignore a `relays` section left in the configuration file with a warning naming `relays.yaml`, notify the relay client when they change, refuse every change of a relay entry through `Set`, and edit relay entries in `relays.yaml` for the `peers relay` commands, a persistence directory's file included (`REQ-broker-config-072`, `REQ-broker-config-073`, `REQ-broker-config-133`, `REQ-broker-config-134`, `REQ-broker-config-154`, `REQ-broker-config-155`, `REQ-relay-036`, `REQ-broker-config-170`). An embedded Broker's entries come only from `LoadEmbedded` and keep the order of the session's `--relay` options.
- Provide the system hostname, for `pairing` to show the local address in the result of creating a pairing key (`REQ-broker-pairing-028`).
- Store the two secrets, the pre-provisioned static key and the relay API keys: the static key is set only in the configuration file and the relay API keys only in `relays.yaml` or in the environment variable an entry names with `api_key_env` (an embedded Broker's relay API keys come only from the environment variables its entries name, whether the entries come from `--relay` options or from `P/relays.yaml`, and it has no pre-provisioned static key), no command or tool sets, changes, deletes or shows it, a read states only whether it is set, and neither audit nor logs record its value; validate the length of a pre-provisioned static key ([ADR-static-pairing-key](../../adr/adr-static-pairing-key.md), `REQ-broker-pairing-029` to `REQ-broker-pairing-031`, `REQ-broker-config-075`, `REQ-broker-config-076`, `REQ-broker-config-078`, `REQ-broker-config-095`).
- Provide reading by key and a validated modification of every other key: after validation passes, persist, update memory, write an audit record and notify the callers subscribed to that key; an embedded Broker without a persistence directory has nothing to persist, and one with a persistence directory persists in `config.yaml` there (`REQ-broker-config-001`, `REQ-broker-config-002`, `REQ-broker-config-006`, `REQ-broker-config-121`, `REQ-broker-config-122`, `REQ-embedded-broker-008`).
- Refuse the keys an embedded Broker holds at fixed empty values, which are the listen and advertised addresses and the local socket's group and mode, with `ErrEmbeddedFixed` (`REQ-embedded-broker-003`).
- Watch the configuration file and `relays.yaml`, adopting each legal new value item by item after another program changes either file, keeping the old value for an illegal item, and writing an audit record for each key that adopted a new value (`REQ-broker-config-017`, `REQ-broker-config-156`); an embedded Broker watches no file.
- Generate the configuration file template for the system and user forms, listing every configuration key and no `relays` section, for the service installation to write a not-yet-existing configuration file (`REQ-broker-config-040`, `REQ-broker-config-154`).
- Append audit records, merge repeated rejection events from the same source and repeated address-list and card refusals from the same peer or publisher, rotate the audit file into `log.audit_keep` generations before it passes `log.audit_max_mib`, provide reading across the kept generations in time order (`REQ-broker-config-138`); for an embedded Broker, merge as for every Broker and write the records without a persistence directory to the run log instead of a file, whatever `log.level` is, and with one to `P/state/audit.log`; write every open merge window at once on request (`FlushAudit`) (`REQ-broker-config-007` to `REQ-broker-config-009`, `REQ-broker-config-069`, `REQ-broker-pairing-050`, `REQ-broker-discovery-029`, `REQ-embedded-broker-010`, `REQ-embedded-broker-023`).

### Non-Responsibilities

- Does not decide a tool's read/write split or read-only marker; [mcpserver](design-mcpserver.md) owns that.
- Does not require user confirmation. Whether a change needs confirmation is decided by Claude Code's permission settings ([ADR-config-through-tools](../../adr/adr-config-through-tools.md)).
- Does not decide whether the caller may read or write the configuration. The configuration file's file permission is the basis of management permission ([ADR-management-by-config-file-permission](../../adr/adr-management-by-config-file-permission.md)); [broker](design-broker.md) makes that decision before calling this package, and this package only provides the configuration file's path. That basis does not apply to an embedded Broker, which only the MCP server process that runs it reaches and whose operations no permission decision gates.
- Does not bind the listen address; [link](design-link.md) owns that, and `broker` owns handling a bind failure.
- Does not store the peer table or the identity key; [pairing](design-pairing.md) owns those. Does not store the directory; [directory](design-directory.md) owns that.
- Does not read the project configuration file `.peers.yaml`; `mcpserver` owns that.
- Does not hold the relay service's configuration or its users and keys file; those are the relay's own files, changed by editing the file or with `peers-relay config set` ([relay](design-relay.md), `REQ-relay-116`). This package's keys are the Broker's alone.
- Does not keep relay state, register at relays or judge whether a relay answers; the relay client owns those ([relayclient](design-relayclient.md)), reading the entries from here.
- Does not read or write chat sessions; it only names the directory that holds them, and the command-line client owns their content ([chat](design-chat.md)).
- Does not know whether a key's value is feasible in another package's view. Such checks are registered by [broker](design-broker.md) as validation functions.
- Does not emit the run log. The run log is written by each package through the standard logging interface, and this package only provides its level setting. For an embedded Broker it writes its own run log lines and the `audit` events through `EmbeddedOptions.Logger`, never through the process's default logger.

## External Interface Contract

Called by the project's other packages; the signatures are stable. A configuration key's name and meaning are a stable promise to the user, and adding a key does not change the meaning of an existing key.

```go
// Load determines the paths by mode and loads the configuration; a non-empty
// listenOverride replaces broker.listen, valid only for this run, during which
// Set refuses changes to broker.listen and changes to this item in the
// configuration file are not adopted.
func Load(mode Mode, listenOverride string) error

// LoadEmbedded loads the configuration of an embedded Broker, with Mode ModeEmbedded.
// Like Load it succeeds only once and ends with Close. Without o.PersistDir every
// record stays in memory; with it the files live in that directory and its state
// subdirectory, which broker has already created, checked, repaired and locked.
func LoadEmbedded(o EmbeddedOptions) error

// EmbeddedOptions: PersistDir is empty or an absolute path. Relays are the entries of
// the session's --relay options in option order, each with APIKeyEnv set and APIKey
// empty; when it is not empty it replaces the stored entries as a whole. LookupEnv
// resolves an api_key_env; cmd/peers gives one that removes each variable it reads.
// Offline loads for the --dir commands: no variable is resolved, no entry needs a
// key, and an entry of P/relays.yaml that stores api_key is accepted and its value
// never used. Logger receives this package's run log lines and audit events.
type EmbeddedOptions struct {
    PersistDir string
    Relays     []RelayEntry
    LookupEnv  func(name string) (value string, ok bool)
    Offline    bool
    Logger     *slog.Logger
}

// BrokerDataDirs returns the data directories of the system Broker and of the calling
// account's user Broker as Load would resolve them, without loading; a peers_testenv
// build takes PEERS_TEST_HOME as the home directory, as Load does.
func BrokerDataDirs() (system, user string, err error)

func Paths() PathSet                     // runtime directory, configuration file, relays file, data directory, state directory, audit log
func AccountLock() string                // the account lock path; does not depend on Load

// ChatDir returns the calling process's account's chat session directory,
// <home>/.peers/chat, with the home directory found as HomeDir gives it. It does
// not depend on Load or on whether the account has a user-level installation.
func ChatDir() (string, error)

// HomeDir returns the calling process's account's home directory, the account
// database entry of the real uid with $HOME as the fallback, found as for the
// user form; it does not depend on Load.
func HomeDir() (string, error)

// Template generates the configuration file template by mode: a key with a fixed
// default is written with its value, a key without one is written as a comment.
func Template(mode Mode) []byte

func Get(key string) (Value, error)
func All() []Entry
func Set(actor Actor, key string, v Value) (old Value, err error)

// KeyPatterns returns the key names with a variable part: relays.<name>.address,
// relays.<name>.api_key, relays.<name>.api_key_env, relays.<name>.register and
// relays.<name>.trust_self_signed. The reference page test uses it beside the fixed
// key names.
func KeyPatterns() []string

// Secret returns the value of the pre-provisioned static key, empty when unset; it
// is called only by pairing when looking up a key during the handshake. A relay API
// key is read through Relays, so its key gives the empty string here.
func Secret(key string) string

// AdvertisedAddr is one item of the advertised address list. Kind is the address
// kind, deciding how another Broker reaches this Broker through this item; Addr is
// the address spelling for that kind: "host:port" for "direct", an IPv6 host in
// brackets, and the relay address "relay://<host:port>/<rendezvous id>" for "relay".
type AdvertisedAddr struct {
    Kind string
    Addr string
}

const (
    AdvertisedKindDirect = "direct"
    AdvertisedKindRelay  = "relay"
    MaxDirectAdvertised  = 8 // cap on the direct items of any advertised address list
    MaxRelayAdvertised   = 4 // cap on the relay items of any advertised address list
)

// Advertised returns this run's advertised address list: the direct items, at most
// 8, followed by one relay item per relay entry set to register, at most 4, in file
// order. Relay items appear only after SetLocalFingerprint. Empty when not listening
// and no relay entry is set to register.
func Advertised() []AdvertisedAddr

// SetLocalFingerprint gives this Broker's fingerprint, from which the rendezvous id
// of each relay item is derived. broker calls it once, after pairing.Open and before
// any component reads Advertised. It does nothing before Load; a later call replaces
// the fingerprint and recomputes the advertised address list.
func SetLocalFingerprint(fp [32]byte)

// RelayEntry is one configured relay; Address is canonical. Exactly one of APIKey and
// APIKeyEnv is set in the file; after loading, APIKey holds the resolved key for an
// entry with APIKeyEnv, except under EmbeddedOptions.Offline.
type RelayEntry struct {
    Name            string
    Address         string
    APIKey          string
    APIKeyEnv       string
    Register        bool
    TrustSelfSigned bool
}

// Relays returns the relay entries in file order, API keys included; it and
// SubscribeRelays' notification lists are the only paths by which a relay API key
// leaves this package, called by the relay client.
func Relays() []RelayEntry

// ObsoleteKeys returns the relay entry keys that are no longer used and are
// ignored, relays.<name>.fingerprint for each entry that has one, in file order;
// nil before Load.
func ObsoleteKeys() []string

// ConfigDigest returns "sha256:" followed by the 64 lowercase hexadecimal digits
// of the SHA-256 of the configuration file bytes this Broker last adopted: the
// bytes Load read (the empty input when the file is missing), the bytes a
// successful Set wrote, and the bytes of a reload. A file that cannot be parsed
// or is empty, and a failed write, leave it unchanged. A new digest becomes
// visible only after every subscriber notification of the same adoption has been
// delivered. It is empty before Load and after Close.
func ConfigDigest() string

// RelaysDigest returns "sha256:" and the hash of the relays.yaml bytes this
// Broker last adopted, the empty input while the file is missing. A reload that
// keeps every entry because relays.yaml is invalid leaves it unchanged. A new
// digest becomes visible only after every subscriber notification of the same
// adoption has been delivered. It is empty before Load, after Close and for an
// embedded Broker.
func RelaysDigest() string

// IgnoredRelaysSection returns the configuration file's path while that file has
// a top-level relays key, which is ignored because relay entries are read only
// from relays.yaml; it returns the empty string otherwise, before Load and after
// Close.
func IgnoredRelaysSection() string

// RelayFiles names the files a relay entry command works with. KeyByVariableOnly is
// set for a persistence directory: an Add or Change that would leave the entry with
// api_key fails with ErrStoredRelayKey and writes nothing. While any entry of the
// file stores api_key, the only edits accepted are a Change that sets APIKeyEnv on
// such an entry and a Remove of such an entry; every other Add, Change or Remove
// fails with ErrStoredRelayKey naming that entry and writes nothing.
type RelayFiles struct {
    ConfigFile        string
    RelaysFile        string
    KeyByVariableOnly bool
}

// RelayFilesForDir returns the relay entry files of persistence directory dir, with
// KeyByVariableOnly set.
func RelayFilesForDir(dir string) RelayFiles

// OpenOwned opens path for the module that owns it, without following a symbolic link
// and without blocking (O_NOFOLLOW|O_NONBLOCK, and O_DIRECTORY when dir is true), checks
// by fstat on the descriptor that it is a directory or a regular file as dir says and
// belongs to the running account, and that its device and inode equal an lstat of
// path; when it grants the group or others any permission it sets 0700 or 0600 by
// fchmod on the same descriptor and logs mode_repaired. A link, a wrong type, another
// owner or a changed inode returns ErrNotOwned naming the path and what to do. A
// missing path returns an error matching fs.ErrNotExist.
func OpenOwned(path string, dir bool, flag int) (*os.File, error)

// OpenOwnedUnrepaired opens and checks path as OpenOwned does and changes nothing;
// RepairOwned then applies OpenOwned's repair to the descriptor it returned. broker
// uses the pair for a persistence directory P, so that the lock it takes on P's
// descriptor comes before any change of P's mode.
func OpenOwnedUnrepaired(path string, dir bool, flag int) (*os.File, error)
func RepairOwned(f *os.File, path string) error

// OpenOwnedLogged and RepairOwnedLogged are OpenOwned and RepairOwned with the
// logger the mode_repaired Warn line is written to; a nil logger behaves as
// OpenOwned and RepairOwned. The embedded Broker and the persistence directory
// service pass their own run logger, so they never install it with
// slog.SetDefault.
func OpenOwnedLogged(path string, dir bool, flag int, logger *slog.Logger) (*os.File, error)
func RepairOwnedLogged(f *os.File, path string, logger *slog.Logger) error

// EnsureStateDir creates the state directory of the loaded configuration with mode
// 0700 when it is missing, its parent being the data directory, and checks it through
// OpenOwned. Every writer of a file in the state directory calls it before it opens
// that file for writing, so a state directory removed while the Broker runs is
// created again at the next write. It does nothing for an in-memory embedded Broker.
func EnsureStateDir() error

// EditRelayEntries applies edit to the relay entries of f.RelaysFile and
// returns the digest, in ConfigDigest's form, of the bytes now in the file. It
// applies the load rules, keeps every comment and every other key, and keeps
// the owner, group and permission bits or returns *KeepOwnerError. A missing
// file is created with f.ConfigFile's owner, group and mode, or mode 0600 and
// the caller as owner when that file is missing. It never reads or writes the
// configuration file's relays section.
func EditRelayEntries(f RelayFiles, edit func(*RelayEntries) error) (digest string, err error)

// ReadRelayEntries reads the relay entries of f.RelaysFile without writing it.
func ReadRelayEntries(f RelayFiles) (*RelayEntries, error)

// RelayEntries is opaque and keeps the file order. Its methods are Entries()
// []RelayEntry (API keys included), ObsoleteFields(name string) []string (the
// configuration keys of the no-longer-used fields the entry carries),
// Add(e RelayEntry) error (ErrRelayEntryExists for a name already present),
// Change(name string, c RelayChange) error and Remove(name string) error (both
// ErrUnknownRelay for a missing name).
type RelayEntries struct { /* opaque */ }

// RelayChange names the fields a Change replaces; a nil field keeps the value. Setting
// APIKey removes api_key_env and setting APIKeyEnv removes api_key.
type RelayChange struct {
    Address, APIKey, APIKeyEnv *string
    Register, TrustSelfSigned  *bool
}

// KeepOwnerError reports that the replacement file cannot be given the original
// owner, group and permission bits; Owner and Group are names, or numbers when
// there is none.
type KeepOwnerError struct {
    Path, Owner, Group string
    Mode               fs.FileMode
}

// ValidRelayAPIKey reports whether key has the form of a relay API key; the
// form is defined once by relayproto.ValidAPIKey.
func ValidRelayAPIKey(key string) bool

// ValidRelayKeyVariable reports whether name is an api_key_env variable name:
// an ASCII letter or _ followed by up to 127 ASCII letters, digits or _, and
// not the form of a relay API key; the file parser, an embedded Broker's
// loader, RelaysFile editing and cmd/peers share this one check.
func ValidRelayKeyVariable(name string) bool

// ValidRelayName reports whether name is a relay entry name, matching
// [a-z0-9][a-z0-9-]{0,31}; the file parser, an embedded Broker's loader and
// cmd/peers share this one grammar check.
func ValidRelayName(name string) bool

// RelayKeyVariable returns the default api_key_env of the relay entry name, the
// variable a --relay option and peers relay add --dir write: "PEERS_RELAY_API_KEY_"
// followed by name in upper case with "-" replaced by "_".
func RelayKeyVariable(name string) string

// RelayFilesFor returns the configuration and relays files a Broker of the mode
// uses for the calling account, computed as Load computes PathSet.ConfigFile
// and PathSet.RelaysFile.
func RelayFilesFor(mode Mode) (RelayFiles, error)

// SubscribeRelays registers a change notification for the relay entries; each
// notification carries the whole list before and after and is delivered in commit
// order with the other notifications.
func SubscribeRelays(onChange func(old, new []RelayEntry))

// HasRelayKey reports whether a relay entry exists for the relay's canonical
// host:port; every entry carries a relay API key.
func HasRelayKey(relay string) bool

// ValidDialHost reports whether a host without brackets is an IP address or domain
// name this system can dial. broker.advertise, broker.advertise_extra, a relay
// entry's address and a peer's self-reported addresses share this rule, so a value
// the configuration accepts but pairing would drop cannot appear, and vice versa. It
// applies the host rule of relayaddr, so relay addresses follow it too.
func ValidDialHost(host string) bool

// Hostname returns the system hostname, with characters outside the alias
// character set replaced by "-".
func Hostname() string

// SubscribeAdvertised registers a change notification for the advertised address
// list; each notification is delivered in the order it occurred.
func SubscribeAdvertised(onChange func(old, new []AdvertisedAddr))

// Actor is the initiator of a change or an event: the system account, and the
// agent's unique address when initiated by an agent.
type Actor struct {
    Account string
    Agent   string
}

// Validate registers an additional check for a key; Set and file reload call it
// before committing, and an error means no commit. It takes only fixed keys, a
// relay key being an unknown key that panics. The check runs while the
// package's mutex is held, and must not call this package's other exported
// functions; when another package must decide, it may call only that package's
// queries that take only their own lock.
func Validate(key string, check func(old, new Value) error)

// Subscribe registers a change notification for a key; each notification is
// delivered in commit order. It takes only fixed keys, a relay key being an
// unknown key that panics.
func Subscribe(key string, onChange func(old, new Value))

func Audit(e Event)

// ReadAudit returns the records at or after since from the kept generations, the
// current file and the open merge windows, sorted by time, oldest first; with limit
// greater than zero it returns only the newest limit of them.
func ReadAudit(since time.Time, limit int) ([]Event, error)

// FlushAudit writes every open merge window now, as the one record its expiry
// would write, and leaves the audit log open: a later mergeable event opens a
// new window. The embedded Broker's Stop calls it first; a no-op when not loaded.
func FlushAudit()

// Close stops the watch and notification goroutines and closes the audit log;
// callable repeatedly, a no-op when not loaded.
func Close()

// ParseValue parses the text in a SetConfig request into a Value by the key's type,
// checking only the type, not the value or the combination.
func ParseValue(key, text string) (Value, error)

// CheckRuntimeDir creates and checks the runtime directory's owner and permission,
// for broker to call before taking the account lock.
func CheckRuntimeDir() error

// ProbeListen probes whether addr can be bound, with addr in broker.listen's
// spelling. It binds and immediately closes, keeping no listener, so after the
// check passes the port can still be bound by the real listener. An empty address
// means not listening, which always succeeds.
func ProbeListen(addr string) error

type ValueKind uint8
const (
    KindUnset ValueKind = iota
    KindString
    KindBool
    KindInt
    KindDuration
    KindStringList
    KindSecret
)

// KeyKind is a configuration key's type, with values defined by the package's key
// table; outside the package it need not be constructed.
type KeyKind uint8

// Value is a typed representation of a configuration value, where only the field
// for its Kind is meaningful. Strings is a copy owned by the caller. A secret
// configuration key's value is kept only inside the package; Get and All return
// KindSecret and SecretIsSet.
type Value struct {
    Kind        ValueKind
    String      string
    Bool        bool
    Int         int64
    Duration    time.Duration
    Strings     []string
    SecretIsSet bool
}

type Entry struct {
    Key   string
    Value Value
}

// Event is one audit record. MergeKey takes part only in merge decisions and is not
// a public field of the audit file.
type Event struct {
    Time     time.Time
    Event    EventKind
    Actor    string
    Account  string
    Peer     *PeerRef
    Target   *TargetRef // the local agent a file event names: its unique address and account; every file event sets it
    Key      string
    Old      *Value
    New      *Value
    Count    uint64
    Detail   string
    // MergeKey takes part only in merge decisions and is not a public field of the
    // audit file; connection_rejected takes precedence over Peer.Fingerprint.
    MergeKey string
}

// PathSet: for an embedded Broker without a persistence directory InMemory is true
// and every path is empty; with persistence directory P, RuntimeDir is empty and the
// other paths are inside P (see Core Data Structures).
type PathSet struct {
    RuntimeDir         string
    RuntimeDirFallback *RuntimeDirFallback // nil for an embedded Broker
    ConfigFile         string
    RelaysFile         string // relays.yaml beside ConfigFile; empty for an in-memory embedded Broker
    DataDir            string
    StateDir           string // DataDir/state at every level; empty for an in-memory embedded Broker
    AuditLog           string
    InMemory           bool
}
```

`Mode` has the values `ModeSystem`, `ModeUser` and `ModeEmbedded`; `Load` takes the first two and `LoadEmbedded` loads `ModeEmbedded`. `Template` and `RelayFilesFor` serve only the first two, and an embedded Broker, which has no runtime directory and no account lock, calls neither `CheckRuntimeDir` nor `AccountLock`. `Relays` returns the entries of an embedded Broker in the order of its `--relay` options, or in the order of `P/relays.yaml` when they come from there. `ConfigDigest` and `RelaysDigest` are empty for an embedded Broker; the `peers relay` commands given `--dir` edit a persistence directory's `relays.yaml` only while no embedded Broker holds it, and a session started afterwards reads the result.

Semantics of calling an exported function before loading: `Get`, `Set` and `ReadAudit` return `ErrNotLoaded`; `All` and `Advertised` return `nil`; `Secret` returns the empty string; `Paths` returns the zero value; `Validate`, `Subscribe` and `SubscribeAdvertised` are assembly errors and panic directly; `Audit` writes a run log at error level and drops the event; `FlushAudit` and `Close` do nothing. `Load` succeeds only once; a second call returns `ErrAlreadyLoaded`. After `Close` the package returns to the unloaded state and the exported functions behave as above: `Set` returns `ErrNotLoaded`, `Secret` returns the empty string, the rest as when unloaded. `Relays` returns `nil` and `HasRelayKey` returns false before loading; `SubscribeRelays` before loading is an assembly error and panics. Errors are exported as sentinel values (`ErrNotLoaded`, `ErrAlreadyLoaded`, `ErrUnknownKey`, `ErrSecretKey`, `ErrListenOverridden`, `ErrInvalidValue`, `ErrInvalidCombination`, `ErrTooManyAddresses`, `ErrTooManyRelayAddresses`, `ErrUnknownRelay`, `ErrRelayEntryReadOnly`, `ErrRelayEntryExists`, `ErrEmbeddedFixed`, `ErrFileWrite`, `ErrStoredRelayKey` (an edit that would store `api_key` in a persistence directory), `ErrRelayKeyVariable` (an `api_key_env` whose variable is unset, empty or malformed) and `ErrNotOwned` (a path `OpenOwned` refuses; `broker` treats it as the data directory unavailable)), which callers tell apart with `errors.Is`. When the audit log is unavailable, `Load` wraps the error with a distinguishable sentinel and exports that sentinel; when the data directory is unavailable, `broker`'s assembler wraps the error with the same sentinel while opening the identity, peer table and directory. `broker` uses `errors.Is` against this sentinel to decide whether to enter diagnostics only; the rest of `Load`'s failures carry no such marker.

Reading a relay key: `Get` on a key under a relay entry name with no entry returns an error matching `ErrUnknownRelay`, whose message reads `relay entry "<name>" does not exist in <path>; add it with peers relay add <name>`, `<path>` being `relays.yaml`, the same text the editor gives `change` and `remove`, while a key outside the relay key grammar returns `ErrUnknownKey`. `Get` and `All` present `api_key` as set or unset without its value, `api_key_env` as the variable's name, `address` in its canonical form and `trust_self_signed` as a boolean, and `All` merges the five keys of every entry with the fixed keys in lexicographic order.

The low-port check at startup does not belong to `Load`. After `Load` succeeds and before the listen address is bound, `broker` calls a check function this package exports; it returns an error when `broker.listen`'s port is below 1024 while the configuration file is writable by the group or others, treated as an unavailable listen address.

The table below is the complete set of configuration keys; `<name>` stands for a relay entry's name:

| Key | Type | Default | Meaning |
|---|---|---|---|
| `broker.alias` | string | see "Default alias" | The alias this Broker reports, shown by every Broker in this Broker's display addresses and sender fields; not unique and locating nothing. 1 to 24 characters drawn from letters, digits, `.`, `-`, `_`; a configuration longer than 24 characters or containing other characters is invalid. Any value meeting these rules is accepted, also one a peer reports (`REQ-broker-pairing-002`, `REQ-broker-pairing-003`, `REQ-broker-pairing-037`, `REQ-broker-pairing-056`) |
| `broker.public` | bool | `false` | Whether public (`REQ-broker-discovery-001`) |
| `broker.listen` | string | `:17443` | The address and port actually bound; an empty host part means every local address, an explicitly configured empty value means not listening ([ADR-listen-by-default](../../adr/adr-listen-by-default.md), `REQ-broker-config-028`) |
| `broker.advertise` | string | empty | The advertised address configuration, with only the legal spellings empty, `host`, `host:port`, `:port`; see "Advertised address" ([ADR-advertised-address](../../adr/adr-advertised-address.md), `REQ-broker-config-030` to `REQ-broker-config-032`) |
| `broker.advertise_extra` | string list | empty | Additional advertised addresses, each `host` or `host:port` (`REQ-broker-config-033`) |
| `broker.address_check_interval` | duration | `1m` | The interval for re-enumerating the local addresses (`REQ-broker-discovery-016`) |
| `broker.local_socket_group` | string | empty | The group of the system Broker's local socket; empty inherits the runtime directory's group, ignored for a user Broker; the group must exist in the account database (on Linux queried via getent under the NSS configuration, see [ADR-account-database-source](../../adr/adr-account-database-source.md)), and a runtime change takes effect immediately (`REQ-broker-config-027`) |
| `broker.local_socket_mode` | string | `0666` | The file permission of the system Broker's local socket; fixed at `0600` for a user Broker (`REQ-broker-config-027`) |
| `broker.offline` | bool | `false` | Whether offline; when true, refuses messages from peers while links and the directory work as usual, and a runtime change takes effect immediately (`REQ-broker-config-065`, `REQ-agent-messaging-039`) |
| `broker.max_agents_per_account` | integer | `256` | The number of agents one account may hold on this Broker at one time, counted across all of that account's adapters; a registration that would create a further agent fails stating the limit; valid from 1 to 16384, the most registration streams 256 local connections of 64 streams each can carry, and a changed value applies to agents created afterwards, ending no registration (`REQ-agent-messaging-091`, `REQ-agent-messaging-092`) |
| `broker.session_scan_interval` | duration | `30s` | How often the MCP adapter of the Claude Code agent type rereads its own [session registry](../../glossary.md) record and reports a change of its name, status or session id, which catches a change whose notification was lost; valid from `5s` to `1h`, a value outside the range being invalid. `broker` sends the value in force in every `registration_complete`, so a change applies to registrations completed after it; other adapters and SDK programs ignore it (`REQ-broker-config-164`, `REQ-agent-messaging-150`) |
| `pairing.static_key` | string, secret | empty | The pre-provisioned static key, 16 to 128 characters, in effect once it has a value ([ADR-static-pairing-key](../../adr/adr-static-pairing-key.md), `REQ-broker-pairing-008`, `REQ-broker-pairing-009`, `REQ-broker-pairing-029`) |
| `relays.<name>.address` | string | none, required | The relay's `host` or `host:port`, port 443 when left out; two entries whose canonical addresses are equal are invalid (`REQ-broker-config-072`, `REQ-relay-110`) |
| `relays.<name>.api_key` | string, secret | none | The relay API key this Broker presents to the relay on every connection, of the form `relayproto.ValidAPIKey` checks; each entry has exactly one of `api_key` and `api_key_env`; a persistence directory's entry may not have it, and a session refuses to start on one that does (`REQ-broker-config-075`, `REQ-broker-config-086`, `REQ-embedded-broker-031`, `REQ-embedded-broker-032`) |
| `relays.<name>.api_key_env` | string | none | The name of the environment variable of the Broker process that holds the relay API key, matching `[A-Za-z_][A-Za-z0-9_]{0,127}`; exclusive with `api_key`; the variable is read at load and, on a system or user Broker, at each adoption of `relays.yaml`, and an embedded Broker removes it from its environment once read; the name is not secret, and `Get` and `All` return it (`REQ-broker-config-170`, `REQ-broker-config-171`) |
| `relays.<name>.register` | bool | `true` | Whether this Broker keeps a relay registration at the relay and advertises its relay address there; at most 4 entries may be `true`; dialing through the relay does not depend on it (`REQ-broker-config-073`, `REQ-broker-config-077`, `REQ-broker-config-079`) |
| `relays.<name>.trust_self_signed` | bool | `false` | Whether the Broker accepts the relay's self-signed certificate that names the entry's host and is within its validity period, when the certificate does not verify against the public certificate authorities; nothing about the certificate is pinned or remembered; `Set` refuses it (`REQ-broker-config-072`, `REQ-relay-078`) |
| `pairing.max_failures` | integer | `5` | The number of verification failures allowed before a one-time pairing key is invalidated |
| `pairing.max_attempts_per_minute` | integer | `10` | The pairing requests per source per minute allowed that match no pairing key; the cap across all sources of one relay is 4 times this and across all sources combined 10 times this (fixed multiples); successful requests that match the pre-provisioned static key are counted only when they arrive through a relay |
| `topics.auto_join` | bool | `true` | Whether to join the default topic automatically (`REQ-topics-020`) |
| `directory.reconcile_interval` | duration | `10m` | The interval of periodic reconciliation |
| `directory.max_records` | integer | `1000` | The cap on total directory records (`REQ-broker-discovery-011`) |
| `directory.max_records_per_link` | integer | `250` | The cap on records accepted over one link (`REQ-broker-discovery-015`) |
| `directory.max_topics_per_publisher` | integer | `16` | The combined cap on one publisher's public topic declarations and unknown-kind records (cards and revocations not counted) |
| `send.link_retries` | integer | `5` | Deprecated; no longer used. Kept so that existing configuration files stay valid. |
| `send.link_backoff` | duration | `500ms` | Deprecated; no longer used. Kept so that existing configuration files stay valid. |
| `send.request_timeout` | duration | `20s` | The budget of one send, that is the total time limit of the send call (`REQ-agent-messaging-018`, `REQ-agent-messaging-104`); a `send_message` issued from a Claude Code session is also bound by the tool's own fixed 30-second cap, and when this value is above 30 seconds, a call issued from a session ends one second before the tool's cap with the Broker's own result, see "Tool Call Timeouts" in [mcpserver](design-mcpserver.md) |
| `send.inbox_retries` | integer | `2` | The retry count when the agent's adapter definitely did not take the message (`REQ-agent-messaging-018`) |
| `send.inbox_backoff` | duration | `200ms` | The wait between those retries |
| `send.inbox_timeout` | duration | `5s` | The time allowed for one hand-off of a message to the agent's adapter, its report included |
| `send.dedupe_window` | duration | `5m` | The retention time of a deduplication table entry |
| `link.dial_timeout` | duration | `5s` | The connection deadline for each address while dialing; a `connect_broker` issued from a Claude Code session is also bound by the tool's own fixed 50-second cap, and when this value is above that cap the excess does not apply to calls issued from a session, while the terminal command `peers broker connect` has no cap of its own and this value applies in full, see "Tool Call Timeouts" in [mcpserver](design-mcpserver.md) |
| `link.reconnect_min` | duration | `1s` | The initial backoff interval for re-establishing the link |
| `link.reconnect_max` | duration | `60s` | The maximum backoff interval for re-establishing the link |
| `link.reconnect_grace` | duration | `2m` | How long a peer whose link went down stays reconnecting: its agents stay listed and addressable, a send to it waits for the link within `send.request_timeout`, and the dialer redials every `link.reconnect_min`. During it, the dialer tries the address of the last link first; after the period the backoff grows up to `link.reconnect_max` (`REQ-broker-pairing-018`, `REQ-relay-014`). After the period the peer is unreachable and a send to it fails at once until a link is established again (`REQ-broker-pairing-062`, `REQ-agent-messaging-102`). |
| `link.redial_for` | duration | `10m` | How long the dialer redials a peer without a link before it stops: from the loss of the link, from startup, from adding the peer's card, from a pairing that left the link down, from a redial asked for, or from a relay among the peer's candidates becoming usable while stopped; a stopped peer stays paired, is listed with link state `stopped`, and reconnects when it connects in, on `peers broker connect <broker>` or when such a relay becomes usable. Not less than `link.reconnect_grace`. Read when a redial window begins (`REQ-broker-pairing-080`, `REQ-broker-config-178`, `REQ-broker-config-179`) |
| `link.keepalive_interval` | duration | `15s` | The keepalive probe interval; the gRPC client's effective floor is 10 seconds, so a value below 10 seconds probes at 10 seconds |
| `link.keepalive_timeout` | duration | `10s` | The reply deadline of a keepalive probe |
| `link.direct_probe_interval` | duration | `5m` | The interval at which the side that opened a relayed link tries the peer's direct addresses; `0` turns the probe off, a negative value is invalid (`REQ-broker-config-074`, `REQ-broker-config-094`, `REQ-relay-015`) |
| `log.level` | string | `info` | The run log level |
| `log.audit_max_mib` | integer | `10` | The size in MiB an audit file may reach before the writer rotates it; `0` turns rotation off; valid from 0 to 1024, and a change applies at the next write (`REQ-broker-config-138`) |
| `log.audit_keep` | integer | `5` | The number of rotated audit generations kept beside the current file, so an audit log holds at most `keep+1` files; valid from 1 to 100, and a change applies at the next write (`REQ-broker-config-138`) |
| `update.check` | bool | `true` | Whether to periodically check GitHub for a newer release; once off, the Broker sends no check request (`REQ-update-001`) |
| `update.check_interval` | duration | `24h` | The interval of the periodic check, with a floor of `1h`, a value below the floor being invalid (`REQ-update-001`) |
| `files.receive_dir` | string | empty | The receiving directory of file transfers, a key of the [file policy](../../glossary.md); empty means `.peers-received` under the receiving adapter's working directory, and a relative value resolves against that directory ([sdk-transfer](sdk/design-sdk-transfer.md)) |
| `files.receive_quota_mib` | integer | `10240` | The limit in MiB on the regular files directly in the receiving directory, each counted at its allocated size and a part file of an accepted transfer at its offered size if larger; valid from 1 to 1048576 |
| `files.min_free_mib` | integer | `1024` | The free space in MiB that must remain on the receiving directory's file system after a received file; 0 or more |
| `files.no_write_dirs` | string list | see below | Directories in or below which no receiving directory may lie; an entry without `/` names a directory component |
| `files.never_send` | string list | see below | Paths never sent, with everything below them |
| `files.accept_from` | string list | `['*']` | Senders whose offers reach the receiving agent, which the receiving Broker evaluates for each offer; every offer that passes still waits for the agent's accept |
| `files.offer_lifetime` | duration | `30m` | The lifetime of an offer made or held; positive |
| `files.resume_window` | duration | `5m` | How long an accepted transfer survives after its last verified progress, or after its accept before any, whether or not a file-transfer connection carries it; positive |
| `files.stall_timeout` | duration | `2m` | How long an accepted transfer's verified offset may stay unchanged before the transfer fails with `connection_lost`; positive |
| `files.bandwidth` | integer | `16777216` | Bytes per second per [file-transfer connection](../../glossary.md) toward the receiving agent that this Broker forwards between two Brokers; same-Broker transfers are not limited; at least 1 |

The default value of `broker.listen` is only one value in the default configuration; the code treats this port specially in no way. The validity period of a one-time pairing key is chosen per key within the bounds `REQ-broker-pairing-006` gives, and the validity period and renewal interval of a directory record are fixed by the requirements (`REQ-broker-pairing-006`, `REQ-broker-discovery-007`, `REQ-broker-discovery-008`); none of these is a configuration key; the 1 000 000-byte cap on a message encoded into an inbox frame is likewise fixed (`REQ-agent-messaging-026`), and the 10-minute retention of an agent's previous name is a constant, both covered in [broker](design-broker.md). The defaults of `link.direct_probe_interval` and `relays.<name>.register` are fixed by the requirements (`REQ-broker-config-073`, `REQ-broker-config-074`), and so are the default and range of `broker.session_scan_interval` (`REQ-broker-config-164`) and the defaults of every `files.*` key, together with the range of `files.receive_quota_mib` (`REQ-file-transfer-008`, `REQ-file-transfer-021`, `REQ-file-transfer-046`, `REQ-file-transfer-050`, `REQ-file-transfer-080`, `REQ-file-transfer-081`, `REQ-file-transfer-083`, `REQ-file-transfer-086`, `REQ-file-transfer-088`, `REQ-file-transfer-104`). The other defaults in the table are initial values chosen by the implementation. The defaults and ranges of `log.audit_max_mib` and `log.audit_keep` are the implementation's choice, recorded in `REQ-broker-config-138`. Every key in the table is read through `Get` and `All`; every key except the two secrets and every `relays.<name>.*` key is modified through `Set`, which `peers-broker config set` and `set_config` use; on an embedded Broker the fixed keys of "Keys of an Embedded Broker" are refused as well (`REQ-broker-config-121`, `REQ-broker-config-122`, `REQ-broker-config-133`).

The key table is the only source the code reads, but the tests and files below copy the key set, a key's default or its range instead of reading the table, so that a change to the table fails a test until the copy agrees. Adding, removing or renaming a key, or changing a default or a range, therefore changes each of them in the same commit; the list is exhaustive:

- `internal/config/keys_test.go`: `TestKeyTableCompleteAndDefaults` holds the number of keys in `keyTable` and each key's kind and default; `TestValidateValueBoundaries` holds the values at and just beyond each bounded key's range, for `broker.session_scan_interval` `5s` and `1h` accepted and `4s` and `2h` refused (`REQ-broker-config-164`).
- `internal/config/testdata/template-system.yaml` and `internal/config/testdata/template-user.yaml`, the generated templates `TestTemplateGolden` compares byte for byte, rewritten through its `-update` flag; each holds `broker.session_scan_interval: 30s` under its description line.
- `test/e2e/system/config_template_test.go`: `cteKeys`, the complete key set with each key's kind, which `TestREQBrokerConfig040_SystemInstallWritesTemplate` and `TestREQBrokerConfig040_UserInstallWritesTemplate` compare with the installed file and with `get_config` (`REQ-broker-config-040`).
- `test/e2e/config_tools_test.go`: `cf121Keys`, the template's keys the terminal may set, and the `values` map of `TestConfigTools/EveryTemplateKeyThroughTerminal`, one valid value per key that differs from its default, such as `45s` for `broker.session_scan_interval` (`REQ-broker-config-121`).
- `internal/broker/broker_test.go`: `newFakeConfig`, whose `Get` refuses a key it holds no value for, so a key `broker` reads needs a value there, as `broker.session_scan_interval` does at each `registration_complete`; and `internal/broker/configrpc_test.go`: `TestGetConfigAll`, whose expected entries are every value that fake holds.
- `docs/site/content/en/docs/reference/configuration.md` and `docs/site/content/zh/docs/reference/configuration.md`, which `TestReferencePageConfiguration` compares with the key table and its defaults.

The `files.*` keys are the file policy of every account's adapters on this Broker. The Broker enforces `files.bandwidth` itself on file-transfer connections it forwards between two Brokers and evaluates `files.accept_from` for each offer it hands to a local agent; a transfer between two of its own agents is not limited by `files.bandwidth`. It hands the values of the other keys, lists unexpanded, to an adapter through `GetFilePolicy` ([broker](design-broker.md)), and the adapter reads them each time it uses them, so a change applies to the next offer, accept or file-transfer connection with no subscription. `config` validates their form only. A list entry beginning with `~/` names a path under the home directory of the adapter's account, and the adapter expands it. A `files.no_write_dirs` or `files.never_send` entry is an absolute path, a `~/` path or, for `files.no_write_dirs` only, one directory component without `/`, such as `.git`. A `files.accept_from` entry is an agent entry `name [<id>]@<fingerprint>`, `*@<fingerprint>` for every agent of one Broker, or `*`, where `<id>` is the agent's disambiguator or full ID, 6 to 64 lowercase hexadecimal digits, and `<fingerprint>` is the full fingerprint of 64 lowercase hexadecimal digits or a prefix of it of 12 to 63; any other entry is invalid and names the key. `config` validates this form only. `broker` resolves each entry to a full fingerprint and, for an agent entry, the agent's full ID, refuses through `SetConfig` an entry that resolves to no Broker or agent or to several, and hands `config` the list with each entry written in its resolved form, full fingerprint and full ID, so the stored value is what offers are matched against; an entry the file holds in a shorter form is resolved at the load, the reload or the set, or at the latest at the first offer decision that follows one before its change notification arrives, and the run log records each resolution (`REQ-file-transfer-020`, [broker](design-broker.md)).

The default of `files.no_write_dirs` is `/etc`, `/usr`, `/bin`, `/sbin`, `/lib`, `/lib32`, `/lib64`, `/boot`, `/System`, `/Library`, `/private/etc`, `~/.ssh`, `~/.gnupg`, `~/.aws`, `~/.config`, `~/.local`, `~/.bashrc.d`, `~/.zshrc.d`, `~/.ipython`, `~/.mozilla`, `~/.vscode`, `~/.cursor`, `~/.peers`, `~/.claude`, `~/.codex`, `~/Library/LaunchAgents`, and the components `.git`, `.claude`, `.github` and `site-packages`. The default of `files.never_send` is `/proc`, `/sys`, `/dev`, `~/.ssh`, `~/.gnupg`, `~/.aws`, `~/.azure`, `~/.kube`, `~/.docker/config.json`, `~/.config/gcloud`, `~/.config/gh`, `~/.config/op`, `~/.netrc`, `~/.git-credentials`, `~/.npmrc`, `~/.pypirc`, `~/.cargo/credentials.toml`, `~/.password-store`, `~/.local/share/keyrings`, `~/.peers`, `~/.claude/.credentials.json`, `~/.codex/auth.json`, `/etc/peers`, `/var/lib/peers`, `/etc/shadow` and `/etc/ssh`; `~/.peers`, `/etc/peers` and `/var/lib/peers` are the Broker directories `Paths` gives for the user and system forms. The user may change or empty either list (`REQ-file-transfer-079`, `REQ-file-transfer-082`); `Set` and `set_config` change every `files.*` key like any other key (`REQ-file-transfer-017`), and whether an agent's call goes ahead is decided by that agent's own permission system ([ADR-config-through-tools](../../adr/adr-config-through-tools.md)).

These cross-key constraints are checked by this package itself: `link.reconnect_max` is not less than `link.reconnect_min`, `link.keepalive_timeout` is less than `link.keepalive_interval`, and `link.redial_for` is not less than `link.reconnect_grace`, so a dialer redials a peer for at least as long as the peer is reconnecting. They are pure value rules; both `Set` and file reload check a group of keys together against candidate values: when the combination is legal the group adopts the new values together, and when illegal every key in the group keeps its old value. Comparing key by key against a not-yet-updated same-group key would make the result depend on key-name lexicographic order; for example, changing legal `15s`, `10s` to `5s`, `3s` would adopt only one of them, yielding a combination the user never wrote, so the decision is made by group. Constraints that another package must decide, such as whether the listen address can be bound, are still done by the validation functions `broker` registers.

### Keys of an Embedded Broker

An embedded Broker listens on no address and has no local socket, so five keys hold empty values and `Set` refuses each with `ErrEmbeddedFixed`: `broker.listen`, `broker.advertise`, `broker.advertise_extra`, `broker.local_socket_group` and `broker.local_socket_mode`. `broker` maps the refusal to `invalid_argument` with the text `an embedded Broker listens on no address and has no local socket; <key> cannot be set`. `pairing.static_key` cannot be set either, because an embedded Broker holds no pre-provisioned static key; an embedded Broker therefore accepts pairing only with one-time pairing keys, while it can initiate pairing with any key the other side holds. A fixed key of the list above, or `pairing.static_key`, that appears in the persistence directory's `config.yaml` is ignored, and the package writes one Warn line naming the key; the `relays` section of that file is read as "Relay entries of an embedded Broker" below describes. Every other key, `broker.public` included, is changed through `set_config`, takes effect through the existing subscriptions without a restart and is audited as on any Broker (`REQ-embedded-broker-003`, `REQ-embedded-broker-006`, `REQ-embedded-broker-008`, `REQ-embedded-broker-009`, [ADR-config-through-tools](../../adr/adr-config-through-tools.md), [ADR-static-pairing-key](../../adr/adr-static-pairing-key.md)). `log.audit_max_mib` and `log.audit_keep` apply to `P/state/audit.log`; without a persistence directory an embedded Broker accepts them and they have no effect (`REQ-broker-config-138`).

### Values in SetConfig

The `value` in a `SetConfig` request is a string carrying the text the model gave verbatim, not pre-encoded by the key's type. The Broker hands it to `ParseValue` to parse by the key's type: a string, bool, integer or duration key's value is a YAML scalar, such as `10m` or `true`; a string-list key's value is a YAML flow sequence, such as `[a, b]`. `ParseValue` requires the input to be a single YAML document with one root node whose tag matches the key's type; an unknown key returns `ErrUnknownKey`, and an extra document, a type mismatch or a list that is not a flow sequence returns `ErrInvalidValue`, with the error naming the key and the reason. A secret configuration key is parsed as a string scalar and then refused by `Set` with `ErrSecretKey`, while a key beginning with `relays.` is refused by the Broker before it is parsed, so `Set`'s refusal is the one reported (`REQ-broker-config-133`). Parsing checks only the type; alias length, port range, the advertised address caps, the relay entry rules and the combination rules are decided by `Set`. The parse result is turned into a `Value` and handed to `Set`; when a string cannot be parsed by the key's type, the call fails with `invalid_argument` and changes no state.

The `GetConfig` reply, the `SetConfig` reply and the values in audit records are still represented by `ConfigValue`. `Set` receives a parsed `Value`, not a string.

## Dependencies

`config` references only `relayaddr`, `relayproto`, `accountdb` and `macacl` among this project's packages: `relayaddr` to canonicalize relay addresses, derive the rendezvous id of each relay item and share its host rule, `relayproto` (`ValidAPIKey`) to check the form of a relay API key, `accountdb` (`LookupUID`) to find an account's home directory in the account database ([ADR-account-database-source](../../adr/adr-account-database-source.md)), and `macacl` to judge the macOS access control list of its configuration file. `relayproto` references only `relayaddr`, and none of the others references a package of this project, so `config` stays at the bottom of the module dependency graph.

## Core Data Structures

The location of each kind of file is decided by the deployment form ([ADR-data-and-state-directories](../../adr/adr-data-and-state-directories.md), `REQ-broker-config-165`):

| Content | Embedded with persistence directory P | User | System |
|---|---|---|---|
| Configuration file | `P/config.yaml` | `~/.peers/config.yaml` | `/etc/peers/config.yaml` |
| Relay entries file | `P/relays.yaml` | `~/.peers/relays.yaml` | `/etc/peers/relays.yaml` |
| Data directory: `identity.key`, `identity.crt`, `peers.json` | `P/` | `~/.peers/` | `/var/lib/peers/` |
| State directory: `peers-observed.json`, `directory.json`, `name-owners.json` and its set-asides | `P/state/` | `~/.peers/state/` | `/var/lib/peers/state/` |
| Audit log and its rotated generations `audit.log.<n>` | `P/state/audit.log` | `~/.peers/state/audit.log` | `/var/log/peers/audit.log` |
| Lock | a `flock` on the directory P itself; its holder recorded in `P/state/lock` | none; the account lock is in the runtime directory | none; the account lock is in the runtime directory |

The state directory is always the `state` subdirectory of the data directory; no parameter or key names it. Configuration and data change only on a management operation: `peers-broker init`, pairing, `peers broker add`, unpairing, a change of configuration and a change of relay entries, an embedded Broker's `--relay` options included when they differ from the stored entries; the one other write is the generation of the identity key and certificate, or of the certificate alone, by a Broker that starts without them; every other write goes to the state directory (`REQ-broker-config-166`). A missing state directory is created with mode `0700` at start, and a missing state file reads as empty: the Broker keeps its fingerprint, alias, configuration, relay addresses, peers and roles, shows each peer under the alias `peers.json` recorded when the peer was added until the peer reports its alias again, and a dialer dials the addresses `peers.json` recorded until it learns the peer's lists again, so a peer that moved since then is reached again only through a fresh card or a new pairing (`REQ-broker-config-167`). A state directory removed while the Broker runs is created again with mode `0700` at the Broker's next write to it, through `EnsureStateDir`, which the writers of `peers-observed.json`, `directory.json` and `name-owners.json` call before creating their temporary file: the write that found it missing goes on, and what the removed directory held is lost as at a start without it. The audit writer holds its file open, so before each write it compares the device and inode of an `lstat` of the audit log's path with those of its descriptor; when the path is missing it calls `EnsureStateDir` for a log in the state directory, creates `audit.log` as rotation creates the new file, and switches the descriptor, so the record goes to the new file rather than to the removed one. The holder record of a persistence directory is written only at start and is not written again, so until the next start an in-use refusal of that directory names no holder. When `EnsureStateDir` fails, because the path is now a symbolic link, not a directory or another account's, the write fails as a failed write of that file does, which for the audit log completes the operation and writes an error to the run log ("Error and Failure Semantics", row "Writing the audit log fails"), and the Broker keeps running (`REQ-broker-config-167`). A state directory that is a symbolic link, is not a directory, belongs to another account or cannot be created makes the data directory unavailable: a system or user Broker refuses to start or, with `--allow-degraded`, runs diagnostics only and retries as for any unavailable data directory, and an embedded Broker's startup fails; the error names the path and says to move it aside or remove it, after which the next start creates a new one (`REQ-broker-config-169`).

Without a persistence directory an embedded Broker's `PathSet.InMemory` is true and every path is empty: identity key, peer relationships and observations, directory, name ownership and configuration live in memory only, and audit records go to the run log. With persistence directory P, `RuntimeDir` is empty, `DataDir` is P, `StateDir` is `P/state`, `ConfigFile` is `P/config.yaml`, `RelaysFile` is `P/relays.yaml` and `AuditLog` is `P/state/audit.log`. Every module that persists keys off these paths and has no other switch, using in P the file names and formats of a user Broker's `~/.peers`, each file with mode `0600` (P and `P/state` are created, checked, locked and repaired by [broker](design-broker.md)). An ephemeral peer is never written to `peers.json` or `peers-observed.json` ([pairing](design-pairing.md)). `ModeEmbedded` creates no runtime directory, enumerates no default-route addresses and starts no file watch, so a change that another program makes to `P/config.yaml` or `P/relays.yaml` during a run is not adopted. An embedded Broker merges its audit records as "Audit Log Representation and Merging" describes for every Broker. Without a persistence directory it writes each record, the record a merge window is summarized into included, as a run log event `audit` carrying the record's fields through `EmbeddedOptions.Logger`, on the standard error of the MCP server process unless the Broker is given another output, and whatever `log.level` is, so a `set_config` that raises the level hides no later record; `ReadAudit` returns no record. This package passes each `audit` event to the logger's handler through its `Handle` method at level INFO, without calling its `Enabled` method, which is where the `runlog` handler applies `log.level`; `log.level` therefore filters the event out at no setting, and a handler given as `EmbeddedOptions.Logger` must filter only in `Enabled`. With a persistence directory it appends each record to `P/state/audit.log`.

An account's peers data directory `~/.peers` also holds that account's chat sessions under `~/.peers/chat/`, whether or not the account has a user-level installation and whichever Broker serves it; `ChatDir` gives this location, and a system Broker's paths never include it. The relay service's configuration file, users and keys file and data directory lie beside the Broker's at the same level and are listed in [relay](design-relay.md); this package does not read them.

The runtime directory holds the local socket `broker.sock`, the direct-transport handoff socket `handoff.sock` of a Broker that binds one (with the local socket's mode and group), and the account lock `broker.lock`. The runtime directory depends only on the process's account and the filesystem's state, not on the form, environment variables, configuration content or listen address: root's is `/run/peers/` on Linux and `/var/run/peers/` on macOS, so a system Broker and root's user Broker contend for the same lock; other accounts' preferred location is `/tmp/peers-<uid>/`, where `<uid>` is the process's account. When the preferred location already exists and is a symbolic link, is not a directory, or is owned by another account, it is treated as occupied by another account and the fallback location is used: on Linux `/run/user/<uid>/peers/`, on macOS `peers/` under the per-user temporary directory given by `getconf`'s `DARWIN_USER_TEMP_DIR`. The fallback location's parent directory must be owned by this account, not a symbolic link, and give the group and others no permission at all; when the preferred location is owned by this account but its permission is too broad it does not count as occupied and is still refused under the permission rule, because the account can itself correct it. When neither is available, startup is refused, with the error writing the occupier and reason of the preferred location and the exit code following the value used for a runtime directory failure. This rule depends only on the filesystem's state and the process's account and reads no environment variable; the Broker, the MCP server, the terminal commands, `peers-broker install`'s precheck and `peers-broker remove` use the same set of rules. An occupier can delete and recreate the preferred location, so different processes of the same account may compute different locations at different times; for this reason the Broker checks the account lock at both the preferred and fallback locations at startup and refuses to start if either is held by a running instance of this account, and the MCP server and terminal commands probe the local socket at the same two locations, adopting only the one that passes the process-credentials check, adopting the one whose account lock is held when both pass, and adopting the one chosen by the location rule when neither is held (`REQ-broker-config-013`). Root's runtime directory permission is `0755`; the system Broker's local socket has its group and permission set by `broker.local_socket_group` and `broker.local_socket_mode` after binding, which decides which accounts may connect; a user Broker's socket is fixed at `0600`; another account's runtime directory permission is `0700`. The runtime directory's owner must be this account, and startup is refused otherwise. The above location rules hold for release builds. The test build with the `peers_testenv` build tag is an exception: when `PEERS_TEST_RUNTIME_ROOT` is non-empty the runtime directory root takes its value, and when `PEERS_TEST_HOME` is non-empty the account home directory takes its value; when both are empty it has no effect, and release builds do not contain this code. The system level's fixed paths are a second exception in that build: when `PEERS_TEST_SYSTEM_ROOT` is non-empty, an absolute directory, the system level resolves its configuration file, relay entries file, data directory and audit log under it as `etc/peers/config.yaml`, `etc/peers/relays.yaml`, `var/lib/peers` and `var/log/peers/audit.log`; `BrokerDataDirs` and `RelayFilesFor` follow the same root. The variable is refused when it is not absolute, when it is empty the absolute paths stay in effect, and release builds do not contain this code.

A user Broker's data directory permission is `0700`, and the files in it `0600`. The system configuration file is created by `peers-broker install` run as root when absent, owned by root, grouped to the management group and permissioned `0660`, with content `Template(ModeSystem)`, and an existing file is left unchanged by installation; the management group defaults to `peers` and may be set with `--admin-group` ([ADR-admin-group](../../adr/adr-admin-group.md), `REQ-broker-config-040`, `REQ-broker-config-043`). The user configuration file is created by `peers-broker install` when absent, owned by this account and permissioned `0600`, with content `Template(ModeUser)`, and an existing file is left unchanged by installation. An administrator granting a group read or write permission on it delegates reading the configuration or management operations to that group's accounts. When the configuration file is absent and `Set` creates it, the system form also uses `0600` file permission: a system Broker does not know the management group and cannot copy the installation's group and `0660` to add the group.

An installation that registers no service has the configuration file generated by `peers internal write-config`, owned by the account that runs it with `0600` at both levels, because without a service no admin group is provided ([service](design-service.md), `REQ-broker-config-131`). At startup `Load` creates each missing directory of the form with the permission it requires, whatever the process umask: the user `~/.peers` and `~/.peers/state` with `0700`, the system `/etc/peers` and `/var/log/peers` with `0755` and `/var/lib/peers` and `/var/lib/peers/state` with `0700`. It refuses an existing directory that is a symbolic link, is not a directory or that another account owns, and one of `/etc/peers` and `/var/log/peers` that the group or others can write. A data or state directory of the running account that gives the group or others any access is tightened to `0700`, and the configuration and relay entries files of the user level to `0600`; each repair writes one Warn line `mode_repaired` with the path and the old and new modes ([Mode Repair](#mode-repair), `REQ-broker-config-168`). A refused data or state directory, or a state directory that cannot be created, is reported with the "data directory unavailable" sentinel, so `--allow-degraded` runs diagnostics only (`REQ-broker-config-169`). So `peers-broker run` and `peers-relay run` need no directory made beforehand (`REQ-broker-config-132`). A later `sudo peers-broker install` leaves such a file unchanged, as it does any existing file, so its group and mode stay as generated; to give an admin group access, use the `chgrp` and `chmod` commands the website's page "Manage a Broker by file permission" gives.

The configuration file's structure corresponds one-to-one with key names, for example `broker.alias` corresponds to `alias` under the top-level `broker`; `relays.home.address` corresponds to `address` under the entry `home` of the top-level `relays` mapping of `relays.yaml`, which is the only place relay entries are read. A key absent from its file takes its default, and a missing file is equivalent to an empty file. `Set` changes only the one key it modifies, keeping the rest of the file unchanged; when the file is absent it is created under the account running the Broker with file permission `0600`, creating the containing directory when absent too, the user directory `0700` and the system directory `0755`.

Default alias: when `broker.alias` is not configured, the system Broker takes the first segment of the host's system hostname (the part before the first `.`), and the user Broker takes the string formed in order by the hostname's first segment, `.` and the owning account name. The hostname comes from `os.Hostname()` preserving its case; the account name is the account running the Broker, looked up through the account database, the same source as the audit `account` field; when the account name cannot be found or is empty, the account-name part uses `os.Geteuid()`'s decimal uid, for example `hostA.1000`, unique on the host and the same every time, and at the same time writes a run log at Warn level saying the account name was not found and the uid is used instead. The alias is independent of the listen address, listen port and advertised address. Characters in the hostname and account name outside the alias character set are replaced by `-`. When the hostname cannot be obtained or is empty, the hostname part is `broker`. The total length does not exceed 24 characters (`REQ-broker-pairing-037`): when too long, first shorten the hostname part, keeping at least 1 character; if still too long, shorten the account-name part, and when the account-name part uses the uid, shorten the uid. After shortening, drop the trailing `.` and `-`, and when the result is empty use `broker`. When `broker.alias` is configured, its value is used and this section's rule does not apply.

An embedded Broker's default alias is computed in two steps ([ADR-default-alias-host-and-account](../../adr/adr-default-alias-host-and-account.md), `REQ-embedded-broker-014`). First the user form's alias is computed with a budget of 17 characters, which is 24 minus the 7 characters of the suffix, by the same rules and the same shortening order: the hostname part first, keeping at least 1 character, then the account part. Then `-` and the first 6 lowercase hexadecimal digits of the Broker's fingerprint are appended, and the suffix is never shortened. For host `runner1`, account `ci` and fingerprint `3f9a2c...` the alias is `runner1.ci-3f9a2c`; for a 30-letter hostname and account `ci` the hostname part is cut to 14 letters, giving the 14 letters, `.ci`, `-` and the 6 digits, 24 characters in all. `SetLocalFingerprint` computes it; the relay assembler calls it right after the pairing and link assembler opens the identity, before anything reads `broker.alias`, and the call replaces the default of `broker.alias` and notifies that key's subscribers when the alias is not set explicitly. The user form applies under every account, root included: under root on host `runner1` the alias is `runner1.root-` followed by the 6 digits, and an account without a name gives its decimal uid in the account part, as for a user Broker. With a persistence directory the fingerprint, and so the alias, is the same in every session; without one, every session reports a new alias. An explicitly set `broker.alias` replaces the whole value, suffix included.

Listen address: when `broker.listen`'s host part is empty, listen on every local address, including IPv6 addresses when IPv6 is enabled; when a host part is written, bind that address literally, where `0.0.0.0` and `::` are treated as every address when computing the advertised addresses. The port must not be 0.

When the system Broker's `broker.listen` port is below 1024, it takes effect only when the configuration file is writable by root alone: the group and others have no write permission, and the access control list grants no write right to another principal and no delete right: write data, append data, write attributes, write extended attributes, write security, take ownership, delete, or the generic all or write right ([macacl](design-macacl.md)); a delete right refuses the file because on macOS it lets another account remove root's configuration. When a call through the local interface sets `broker.listen` to a low port and the caller is not root, `broker` returns `permission_denied`, saying a low port requires root to modify and the configuration file must be writable only by root. When the configuration file is writable by the group or others, hot reload does not adopt a new low port and keeps the old value, recording in the run log at Warn level and appending a `config_rejected` audit record. At startup this rule does not change `Load`'s result but is checked by `broker` before binding the listen address: a foreground run exits with code 4, and a service with `--allow-degraded` enters local-only degraded run. The rejection message has two forms. `SetConfig`'s rejection says a low port requires root and a configuration file writable only by root, the configuration file is now writable by other accounts, and the fix is `chmod g-w <configuration file>` (and removing an access control list entry that grants write), or using a port of 1024 or above. Startup and hot reload share one message: it writes the current value of `broker.listen` in the file, says this value may have been written by another account able to write the file, that the value should be checked for what is wanted before tightening permission, and gives the same fix of `chmod g-w` or using a port of 1024 or above. A user Broker is not affected by this rule ([ADR-admin-group](../../adr/adr-admin-group.md), `REQ-broker-config-043`, `REQ-broker-config-058`). On macOS the access control list is read from the open file's descriptor, so an ordinary account reads it; a read or a mapping of the owner uid to its account UUID that fails refuses the file as not root-only writable, with the system error's description. Unit tests cover the decision through injected file-information and access-control-list readers, and the real read through `/bin/chmod +a` entries on a temporary file.

Advertised address: the direct items of this run's advertised address list are derived from the effective listen address and `broker.advertise` by the table below, with each `broker.advertise_extra` item appended after them ([ADR-advertised-address](../../adr/adr-advertised-address.md), `REQ-broker-config-030`, `REQ-broker-config-031`, `REQ-broker-config-033`); the relay items follow them, as described after the direct rules.

| Listen address | `broker.advertise` | The part of the list derived from this |
|---|---|---|
| Not empty | `host:port` | Only this item |
| Not empty | `host` | That host paired with the listen port |
| A specific address | empty | The listen address paired with the listen port (`REQ-broker-config-035`) |
| Every address | empty | The addresses of the interface that holds the default route, each paired with the listen port |
| Every address | `:port` | The addresses of the interface that holds the default route, each paired with that port |
| Empty, not listening | empty | Empty |

A combination outside the table is invalid, for example listening on a specific address while `broker.advertise` gives only a port, or not listening while `broker.advertise` is non-empty; when not listening, `broker.advertise_extra` must also be empty (`REQ-broker-config-032`). Relay entries are allowed whether or not the Broker listens. The combination is judged by this run's effective listen address, and when the listen address comes from a startup parameter it is authoritative. An item of `broker.advertise_extra` without a port takes the port used by the advertised addresses: when `broker.advertise` writes a port it takes that, otherwise the listen port. A host is an IP address or domain name, an IPv6 address written in brackets. A domain name is split by `.` into labels, each 1 to 63 ASCII letters, digits, `-` or `_`, not starting or ending with `-`, the whole name at most 253 bytes; a fully qualified name may carry one trailing `.`, which is dropped during validation, and two trailing dots leave an empty label, rejected as invalid. A host that does not satisfy this rule is rejected when loading the configuration and does not wait to fail at use. Duplicate items in the list keep only their first occurrence.

Each item of the advertised address list has a kind, deciding how another Broker reaches this Broker through this item. The Go interface represents an item as `AdvertisedAddr`, `Kind` being the kind and `Addr` the address spelling under that kind. A Broker produces exactly the following kinds. The direct kind, valued `direct`, is written `host:port`, an IPv6 host in brackets, and means a connection can be established directly to that address. The relay kind, valued `relay`, is written as a [relay address](../../glossary.md) `relay://<host:port>/<rendezvous id>` and means a connection can be established through that relay, at which this Broker keeps a relay registration under that rendezvous id ([relayaddr](design-relayaddr.md)). The configuration text has no syntax for expressing a kind: the legal spellings of `broker.advertise` and `broker.advertise_extra` are only the forms listed in the table above, any other spelling being invalid, and relay items come only from relay entries, so the configuration text cannot express an unknown kind. The wire representation of a kind belongs to the implementation. How to handle an unknown kind in a list another Broker tells or a card carries is covered in [link](design-link.md), [pairing](design-pairing.md) and [directory](design-directory.md).

The relay items follow the direct items: one per relay entry whose `register` is `true`, in the order of the entries (`Relays`), whatever the current relay state of that relay, so a relay that is unreachable or refuses the registration still has its item (`REQ-broker-config-077`). The item's `host:port` is the entry's canonical address, and its rendezvous id is `relayaddr.ID` of that address and this Broker's fingerprint, given by `SetLocalFingerprint`; the id is the same across restarts and differs between relays (`REQ-relay-010`, `REQ-relay-043`). An entry whose `register` is `false` contributes no item. A Broker that does not listen but has a relay entry set to register has a non-empty list holding only relay items.

The addresses of the interface that holds the default route: the IPv4 address on the interface that holds the default IPv4 route with the smallest metric, excluding link-local addresses in `169.254.0.0/16`; when a default IPv6 route exists, additionally the global unicast IPv6 address on the interface of the route with the smallest metric, excluding link-local and temporary addresses. A default IPv4 route is judged by both destination and mask being zero and the route being enabled, not requiring the gateway flag, so a route that only names a device (for example `default dev wg0`) also counts. When there is no default route this part is empty. Addresses on other networks the host is attached to are not included. Failing to enumerate the default routes at startup does not refuse startup: this part of the addresses is empty, a run log at error level records it, and the periodic enumeration fills it in on a later round. The test build with the `peers_testenv` build tag is an exception on Linux: when `PEERS_TEST_NET_DIR` is non-empty, an absolute directory, the default routes are read from `route` and `ipv6_route` in that directory, the IPv6 interface table from `if_inet6` there when that file exists, and the IPv4 addresses of the interfaces named in `ifaddrs` there instead of the kernel's, on every enumeration; a missing `ipv6_route` means no IPv6 default route, `ifaddrs` overrides IPv4 addresses only, and an unreadable or malformed override file makes the enumeration fail rather than fall back to the kernel's view; when the variable is empty it has no effect, and release builds do not contain this code.

The list has at most 8 direct items (`MaxDirectAdvertised`) and at most 4 relay items (`MaxRelayAdvertised`); every other package that receives an advertised address list applies the same two caps. A configuration where the one item containing a host in `broker.advertise` plus the number of `broker.advertise_extra` items exceeds 8 is invalid (`REQ-broker-config-036`); when the addresses of the interface that holds the default route push the direct items past 8, the later addresses in that part are dropped, and every `broker.advertise_extra` item is kept. A configuration with more than 4 relay entries set to register is invalid, naming `relays` (`ErrTooManyRelayAddresses`, `REQ-broker-config-079`); entries set not to register do not count.

This package re-enumerates the local addresses every `broker.address_check_interval`, recomputes the list after `broker.listen`, `broker.advertise`, `broker.advertise_extra` or the relay entries change and after `SetLocalFingerprint`, and notifies `SubscribeAdvertised`'s subscribers when the list differs from before (`REQ-broker-discovery-016`). The local address a peer sees on the connection does not take part in the computation.

Relay entries: `relays.yaml` holds a top-level `relays` mapping from an entry name to the entry's fields, and that file is the only source of relay entries; a `relays` section left in the configuration file is ignored ("A Relays Section Left in the Configuration File" below).

```yaml
relays:
  home:
    address: relay.example.net:17444
    api_key: "<relay API key>"
    register: true
    trust_self_signed: false
  ci:
    address: relay.example.com:7443
    api_key_env: PEERS_RELAY_API_KEY_CI
    register: false
```

- The name matches `[a-z0-9][a-z0-9-]{0,31}`, so a key `relays.<name>.<field>` always splits into three parts; it is a local label, shown in the Relays table of `peers-broker status` and in the `relays` item of `list_brokers`, and the order of entries in the file is the order there.
- `address` is required and is `host` or `host:port` with a host `ValidDialHost` accepts and a port from 1 to 65535, a missing port meaning 443. It is read with `relayaddr.CanonicalInput`; the Broker holds and reports it, and `peers relay add` and `change` write it, in canonical form with the port, so a release that requires the port still reads a file these commands wrote, while a value written by hand stays as written. Two entries with the same canonical address are invalid.
- `api_key` and `api_key_env`: an entry has exactly one. `api_key` must be `prk_` followed by 52 characters of `0123456789abcdefghjkmnpqrstvwxyz`, checked at load; an error names the key, never the value; it is a secret, see "Secret configuration keys". `api_key_env` names an environment variable of the Broker process, matching `[A-Za-z_][A-Za-z0-9_]{0,127}`, whose value must have that same form. A name that itself has that form is refused, at load and by `Add` and `Change`, as a relay API key given in place of a variable name; the error names the entry and never the name. An entry with both, or neither, is invalid, naming the entry. A persistence directory's `relays.yaml` may hold only `api_key_env`; an entry there with `api_key` refuses the start with `relay entry <name> in <path> stores its relay API key; a persistence directory stores none: replace api_key with api_key_env naming the variable that holds the key, for example with peers relay change <name> --dir <P> --key-env <variable>` (`REQ-broker-config-170`, `REQ-embedded-broker-032`).
- `trust_self_signed` is a boolean and defaults to `false`.
- `register` defaults to `true`.
- A field outside these five is ignored and kept in the file, as an unknown key elsewhere.

`relays.<name>.fingerprint` is no longer used and is ignored, with a warning: an entry that has it loads, the field is kept in the file and never validated, and at load and at every adoption of a `relays` section whose entries or obsolete keys changed the package writes one Warn line per such entry naming the key, and lists it in `ObsoleteKeys`. `Get` and `ParseValue` treat it as an unknown key, and `Set` refuses it with the other relay entry keys. It is not converted to `trust_self_signed`, because trusting any self-signed certificate is weaker than a pin.

An embedded Broker has no `relays` section to load from `P/config.yaml`, which is ignored with the same warning when it appears: `LoadEmbedded` takes the entries from `EmbeddedOptions.Relays`, each with `api_key_env` set to `RelayKeyVariable(name)`, applies the rules above to them (name, canonical address, at most 4 set to register, distinct names and distinct addresses), resolves each variable through `EmbeddedOptions.LookupEnv` and fails naming the item and the variable, never the key's value; `cmd/peers` has checked only the syntax of each `--relay` option ([mcpserver](design-mcpserver.md)). When `Relays` is not empty the entries replace the stored ones as a whole and, with a persistence directory, are written to `P/relays.yaml` only when an entry's name, address, `register`, `trust_self_signed` or `api_key_env` differs from what the file holds, or the file holds another entry; the file then holds `api_key_env` and never a key. When `Relays` is empty the entries stored in `P/relays.yaml` apply, their variables resolved the same way, and with no persistence directory there are none. The entries then change only when the MCP server process restarts with other parameters, or through the `peers relay` commands given `--dir` while no session holds the directory (`REQ-embedded-broker-005`, `REQ-embedded-broker-006`, `REQ-embedded-broker-031`, `REQ-embedded-broker-033`, `REQ-embedded-broker-028`).

On a system or user Broker `api_key_env` is resolved from the process environment at `Load` and again at each adoption of `relays.yaml`, and the variable is left in the environment. An unset, empty or malformed variable at startup refuses the start, naming the file, the entry and the variable; at a reload the section is not adopted, as for any invalid entry (`REQ-broker-config-086`, `REQ-broker-config-156`).

At startup an invalid `relays.yaml` refuses startup, naming the file and the key at fault, or `relays` for a duplicate address or more than 4 entries set to register (`REQ-broker-config-086`, `REQ-broker-config-154`). On a `relays.yaml` change the section is decided as one group: when every entry is valid, the addresses are distinct and at most 4 entries register, the whole section is adopted; otherwise every relay key keeps its old value and the run log records the reason at error level, so reading configuration still gives the previous relay list (`REQ-broker-config-156`). Each adopted key writes a `config_file_changed` record as any key does: a key of an added entry carries only `new`, a key of a removed entry only `old`, and an `api_key` record carries only the key. Renaming an entry is the removal of one entry and the addition of another.

`Set` refuses every key beginning with `relays.`, before reading the file and whatever follows and whatever the value, with `ErrRelayEntryReadOnly`; its message for a name that has an entry reads `relay entries cannot be changed through set_config or peers-broker config set; change this entry with peers relay change <name> or remove it with peers relay remove <name> at a terminal, or edit the relay entries file <path>` and for a name with no entry `relay entries cannot be added through set_config or peers-broker config set; add one with peers relay add <name> at a terminal, or in the relay entries file <path>`, `<path>` being `relays.yaml`, and it changes no state. Relay entries change only through `relays.yaml`, edited by hand or by `peers relay` (`REQ-broker-config-133`). On an embedded Broker the refusal is the same and its texts name the `--relay` option of the session's MCP server configuration instead of a configuration file: `relay entries of an embedded Broker cannot be changed during a session; change the --relay options of the session's MCP server configuration and restart the session`, which with a persistence directory P goes on `, or between sessions change the entries stored in P with peers relay add, change or remove given --dir <P>` (`REQ-embedded-broker-019`, `REQ-embedded-broker-028`).

An entry counts as changed when any of its values changes; renaming an entry is the removal of one entry and the addition of another. A committed change of the relay entries notifies `SubscribeRelays`' subscribers with the whole list before and after, and `SubscribeAdvertised`'s when the relay items change; the relay client resumes using a relay it had stopped using when that relay's entry changes (`REQ-relay-036`).

The list in a card and the display when creating a pairing key are covered in [directory](design-directory.md) and [pairing](design-pairing.md) respectively.

Secret configuration keys: the two secrets are `pairing.static_key` and every `relays.<name>.api_key`, and this class of key follows the rules below ([ADR-static-pairing-key](../../adr/adr-static-pairing-key.md)):

- It can be set only by editing its file, the configuration file for the static key and `relays.yaml`, or the environment variable an entry names, for a relay API key, except that an embedded Broker stores no relay API key, its entries naming the variable that holds each, and it has no pre-provisioned static key; a relay API key, or the variable that holds one, is also set by `peers relay add` and `peers relay change`, which edit `relays.yaml`. `Set` refuses every modification of the pre-provisioned static key with `invalid_argument`, saying the item can be set only in the configuration file, and every modification of a relay API key with `ErrRelayEntryReadOnly`; no tool sets, changes, deletes or shows it (`REQ-broker-pairing-031`, `REQ-broker-pairing-051`, `REQ-broker-config-075`, `REQ-broker-config-133`).
- `Get` and `All` give only whether it is set and return no value (`REQ-broker-pairing-030`, `REQ-broker-config-095`). The pre-provisioned static key's value reaches `pairing` only through `Secret`; a relay API key reaches the relay client only through `Relays` and the lists `SubscribeRelays` hands its subscribers.
- Reload after the configuration file is changed applies to it as usual; setting, replacing or deleting need no restart (`REQ-broker-config-017`, `REQ-broker-pairing-032`, `REQ-broker-pairing-033`, `REQ-relay-036`). Its `config_file_changed` audit record notes only that this item changed, carrying no `old` or `new`; no run log, audit log or error message shows its value (`REQ-broker-config-008`, `REQ-broker-pairing-030`, `REQ-broker-config-076`, `REQ-broker-config-078`).
- The pre-provisioned static key's length must be between 16 and 128 characters: an invalid value at startup refuses startup and names the key, and an invalid value at reload keeps this item's old value (`REQ-broker-pairing-029`). A relay API key must be `prk_` followed by 52 characters of `0123456789abcdefghjkmnpqrstvwxyz`, and its entry is invalid otherwise. Each value is stored as given, with no case or format normalization.
- The value must be written as a YAML string, a value written as a number or another type being invalid; when it contains characters that YAML would otherwise interpret, such as ` #`, it must be quoted.

The audit log has one JSON object per line:

| Field | Meaning |
|---|---|
| `time` | The event time, in RFC 3339 format |
| `event` | The event type, whose values are in the table below |
| `actor` | The initiating agent's unique address; empty when not initiated by an agent, or when triggered by a peer, a file change or the system |
| `account` | The initiating system account; empty when triggered by a peer, a file change or the system (`REQ-broker-config-007`) |
| `peer` | The related Broker's fingerprint and alias; empty when unrelated to a Broker |
| `target` | The local agent a file event names, its unique address and its account; every file event sets it, and a record caused by a peer leaves `actor` and `account` empty (`REQ-file-transfer-094`) |
| `key`, `old`, `new` | The key of a configuration change and its values before and after; a secret configuration key has only `key` |
| `count` | The number of merged events; absent when not merged |
| `detail` | Supplementary information such as a failure reason |

The event types are a closed set:

| Event | Trigger |
|---|---|
| `config_set` | A configuration change completed through the local interface |
| `config_file_changed` | A key adopted a new value after the configuration file was changed by another program |
| `pairing_key_created` | A one-time pairing key was created |
| `pairing_succeeded` | Pairing succeeded, with one record each for the initiator and the acceptor; `detail` is `ephemeral` when the peer declared itself an ephemeral peer |
| `pairing_failed` | Pairing failed, recording the reason |
| `link_up` | The link was established |
| `link_down` | The link went down |
| `unpaired` | The pairing was removed |
| `peer_added` | A peer was added from its broker card, written by `broker` with the card's fingerprint and alias and `detail` this side's role (`REQ-broker-config-175`) |
| `connection_rejected` | A connection from an unknown fingerprint was rejected |
| `rejected_by_peer` | This side's connection was rejected by the peer as "not a peer" |
| `file_token_rejected` | A receiving adapter reported content or a file-transfer connection presenting a receive token never issued for that offer, or a used token with different content |
| `file_content_mismatch` | A receiving adapter reported received content whose size or SHA-256 differs from the offer, including a direct copy's final digest, or a sealed record that failed authentication |
| `file_send_refused` | A sending adapter refused a file under `files.never_send` |
| `file_write_refused` | A receiving adapter refused a receiving directory under `files.no_write_dirs` |
| `file_transfer_refused` | `broker` or `link` refused an offer that failed the offer check; a decline or result with a reason its kind or its side may not carry, or a note or security mark it may not carry; a malformed local direct-copy block; a file message whose offer id is not a canonical UUID, that reuses the id of an open offer or one ended within the hour, or that does not match an offer held for that peer and agent; a kind from the wrong side or an accept for an offer no longer offered; a `Transfer` stream or file-transfer connection (`KindDataOpen`) that does not match an accepted offer; a direct-transport handoff whose peer uid, token, offer, agent or role does not match a pending side; or a relayed connection whose connection type does not match its first frame |
| `local_alias_assigned` | Kept so existing audit files read; nothing writes it |
| `config_rejected` | A configuration file reload rejected a value that would give the management group more than the ability to edit the file |
| `address_list_refused` | A peer's advertised address list was refused for holding more than 8 direct or more than 4 relay items, written by `pairing` with the peer's fingerprint |
| `card_invalid` | A validly signed card was treated as invalid for holding more than 8 direct or more than 4 relay items, written by `directory` with the publisher's fingerprint |
| `update_applied` | Written by no component; `ReadAudit` parses existing records of this kind, which record an update's old and new versions |
| `update_failed` | Written by no component; `ReadAudit` parses existing records of this kind, which record an update's failure reason |

A `config_file_changed` or `config_rejected` triggered by directly editing the configuration file has no account attribution, with `account` and `actor` empty; a change through the local interface records the caller's account. The audit log does not record a pairing key's value, message bodies or the sending and receiving of messages (`REQ-broker-config-008`). A secret configuration key's change records only the key name, see "Secret configuration keys".

An embedded Broker without a persistence directory writes each record to the run log with these field names, with one exception: the event kind goes under `audit_event`, not `event`. `runlog` takes a string `event` attribute as the line's own event name and moves the message to `message`, so an `event` field would make the line read `event: config_set` instead of the record's kind; `audit_event` is also the key `config_audit_merge_overflow` already uses. No field of the record uses a key `runlog` reserves, `time`, `level`, `event` or `message`. The record's own time, level and message supply the line's `time`, `level` and `event`, which is `audit`, so the fields of a `config_set` line are `event`, `audit_event`, `actor`, `account`, `key`, `old` and `new`. `internal/config/audit.go` (`writeRunLogLocked`, `auditRunLogAttrs`) writes it.

## Core Algorithms and Flows

### Generating the Configuration File Template

`Template(mode Mode) []byte` generates by deployment form a configuration file template listing every configuration key, for the service installation to write a not-yet-existing configuration file (`REQ-broker-config-040`).

The template is generated from the package's key table, which is its only source; no hand-written template constant exists. Each key in the key table carries one English line of description matching the key's "Meaning" column in the configuration key table.

Sections are ordered fixed: `broker`, `pairing`, `topics`, `directory`, `send`, `link`, `update`, `log`, with keys sorted by name within a section. The template has no `relays` section: relay entries live in `relays.yaml`, and installation does not create that file (`REQ-broker-config-154`). The file begins with an explanatory comment: the system form reuses the existing paragraph about file permission, and the user form writes a separate paragraph saying the file is for this account alone.

A key with a fixed default is written in two lines: the line above is `# <description>` and the line below is `<leaf>: <default>`. The value is written through the YAML encoder, or quoted by an equivalent rule, so that every effective value of `Load(Template(mode))` equals that key's default, for example `broker.listen`'s `:17443` must be quoted. The empty-default `broker.advertise`, `broker.advertise_extra`, `broker.local_socket_group` and `pairing.static_key`, and `broker.alias` whose default is computed at runtime, are written as comments in the form `# <leaf>: <example>`, with the next line saying "no fixed default" or "the default is computed at runtime". The example must pass the key's validation. The template does not write an empty string as an effective value: an empty string means something else on some keys, for example `broker.listen`'s empty string means not listening, differing from the default. The commented relay entry example that the template no longer carries is shown on the website's configuration reference page. `link.direct_probe_interval: 5m`, `broker.max_agents_per_account: 256` and `broker.session_scan_interval: 30s` are written as effective values.

The user template likewise lists `broker.local_socket_group` and `broker.local_socket_mode`, noting that these two take effect for the system form only.

### Changing a Key

`Set` does the following in order, doing none of the rest if one fails:

- First adopt, by the same set of rules as "Watching the Configuration File", any external change on disk not yet adopted (not done on an embedded Broker), and write a `config_file_changed` audit record for each key that adopted a new value. Validation therefore starts from the current value on disk, and an external change saved during the debounce period is not swallowed by this write.
- Check that the key exists, is not a secret configuration key and, on an embedded Broker, is not one of its fixed keys, that the value's type and range are legal and its combination with other keys is legal, then call the validation function registered for that key. When changing `broker.listen`, `broker.advertise` or `broker.advertise_extra`, check the new value together with the other two's current values against the combination rule and item cap in "Advertised address".
- When `PathSet.InMemory` is set, skip the file steps of this list and the adoption of external changes above: the value is committed in memory alone. Otherwise read the configuration file's current content, replace only this key, and rewrite it in place: truncate then write the whole content and sync to disk. The write-back rewrites the whole file, keeping the rest of the file unchanged, so the original file's owner, group, permission bits and access control list stay the same. When the file is absent it is created as this account with file permission `0600`; when the containing directory is absent it is created too, the user directory `0700` and the system directory `0755`. When the key is absent from the file, it is written by the placeholder-line rule in the next paragraph. The write path opens the configuration file with `O_NOFOLLOW`, so when it is a symbolic link the write fails and the original file is unchanged; this rule relies on the configuration directory `/etc/peers` being owned by root with the group not writable ([ADR-admin-group](../../adr/adr-admin-group.md), `REQ-broker-config-043`).
- Update the value in memory.
- Append a `config_set` audit record only when the value after the change differs from the value before it.
- Put this change into the notification queue.

When the key is absent from the file, `Set` first finds, within the section the key belongs to, a placeholder line matching `^\s*#\s*<leaf>:` followed by whitespace or the end of the line. At the first match it replaces that line with the effective `<leaf>: <new value>`, keeping the position and indentation and the explanatory comment above it; when none is found, it appends to the section's end or the file's end as before. Apart from this replacement, the rest of the file is untouched (`REQ-broker-config-040`).

The read and the write-back are not atomic: content written by another program in this window is overwritten and lost by this write-back, a cost accepted for the in-place rewrite. When the configuration file on disk is empty or absent, the write-back contains only the modified key and the file's original comments; other keys remain only in memory, in effect from memory for this run and back to their defaults after a restart.

When writing the file fails it returns `internal`, with memory and audit unchanged: this package does its best to write the original bytes back; regardless of whether the write-back succeeds, it changes the file hash recorded in memory to the hash of the current content on disk, so this process does not adopt the empty file or truncated content it left as an external change.

The notification queue is drained by one goroutine calling subscribers in commit order, so two modifications of the same key take effect in their modification order. Validation functions serve cases another package must decide and are registered by `broker`: a new value of `broker.listen` only does a bind probe, the validation function binding and immediately closing, keeping no listener, and after the change commits a subscriber binds for real; a failed probe means the change does not commit and the existing listener is unaffected (`REQ-broker-config-034`). When the new value equals the current value it does not probe and accepts the change directly: the running listener still holds the address, so a probe would necessarily fail. Between the probe and the real bind there is a time gap, during which the port may be taken by another process. The validation function runs while the package's mutex is held and must not call this package's other exported functions. When this run's listen address comes from a startup parameter, `Set`'s modification of `broker.listen` is refused with `invalid_argument` before validation, the error saying this run's listen address is given by a startup parameter and neither the configuration file's nor the memory value changes (`REQ-broker-config-029`).

Subscribers make a change take effect immediately, and subscription is handed to each package after `broker`'s assembly completes: a change to `broker.alias` makes each link receive a `PeerInfo` frame and makes `directory` reissue its card, and makes `broker` push the new display address to each registration stream; a change to `broker.listen` makes `link` listen on the new address; a change to the advertised address list, whether from modifying `broker.listen`, `broker.advertise` or `broker.advertise_extra` or from the periodic re-enumeration, is delivered through `SubscribeAdvertised`, making each established link receive a `PeerInfo` frame, whichever this side's role, and making `directory` reissue its card; a change to `broker.public` makes `directory` publish or withdraw the local records, and on becoming public `broker` separately redeclares by each agent's public topic set; a change to the relay entries is delivered through `SubscribeRelays` to the relay client, which reconfigures the changed entries, and through `SubscribeAdvertised` when it changes the relay items. `pairing.static_key` has no subscriber, and `pairing` reads the new value at the next handshake's key lookup; before `Secret` returns the value it reads the configuration file and compares the content hash, reloading when the content differs, so a delete or replacement still takes effect when a file-change notification is lost. Each interval, count and cap takes its new value at the next use; `link.direct_probe_interval` is read each time a probe timer is armed, and `broker.max_agents_per_account` at each registration. `broker.session_scan_interval` is read each time a registration completes and sent in its `registration_complete`; a running MCP adapter scans at the interval its last completed registration carried, or at the default of 30 seconds when that completion carried no positive interval, so a change reaches it when it registers again ([mcpserver](design-mcpserver.md), `REQ-broker-config-164`).

The take-effect timing of `link.keepalive_interval` and `link.keepalive_timeout` differs from the other intervals: [link](design-link.md) reads them on the acceptor side when first listening and creating the gRPC server, so a modification takes effect only after the acceptor side restarts; the dialer side applies them to the next outgoing connection. Changing only the host part of `broker.listen` (for example from `:17443` to `127.0.0.1:17443`) is refused: when validation probes binding with the new value, `link`'s old listener still holds the same port, so the probe fails; changing this item requires changing the port at the same time, or editing the configuration file and restarting the Broker, and on a failed change it keeps listening on the original address (`REQ-broker-config-034`).

### Watching the Configuration File

This package watches the configuration file of the system and user forms and, in the same directory, `relays.yaml`, and an embedded Broker starts no watch. Reload is driven only by filesystem notifications ([REF-fsnotify](../../references.md)), with no periodic rescan; an event for either base name with the same debounce reloads both files. When the configuration file content changes it reparses and compares key by key with the value in memory:

- Parse fails or an empty file is read: no change is adopted, the value in memory is unchanged, and a run log at error level records the reason. An empty file includes the window between truncation and write when another program rewrites in place; only the startup load treats an empty file as an empty configuration. When the truncation falls exactly on a line boundary, the remaining piece may still be a legal YAML document, and reload adopts it as an external change that deleted the other keys, so keys that no longer appear take their defaults; this is a cost accepted for judging changes by file content alone.
- Parse succeeds: decide key by key. A key whose value is legal and passes its validation function adopts the new value; a key that is illegal or fails its validation function keeps its old value, recorded at error level. Keys of a paired constraint are decided as a group, adopted together when the combination is legal and all kept otherwise, with the result independent of key-name lexicographic order. `broker.listen`, `broker.advertise` and `broker.advertise_extra` are decided as another group: check the combination rule and item cap against the whole after the change, adopting them together when legal and keeping all three otherwise. When a new value of `broker.listen` has a port below 1024 while the configuration file is writable by the group or others, the new value is not adopted and the old value is kept, recording in the run log at Warn level and appending a `config_rejected` audit record (`REQ-broker-config-043`).
- For each key that adopted a new value, update memory, append a `config_file_changed` audit record and put it into the notification queue.
- Put the adopted configuration digest into the notification queue after every other notification of the same adoption; see "The adopted digests" below.
- The configuration file's `relays` section is decided only for the ignored-section flag, never for entries ("A Relays Section Left in the Configuration File" below), so a configuration file change leaves the entries and the relays digest unchanged.

`relays.yaml` is reloaded on its own: a change, its creation included, or a configuration file change that rewrote the same bytes reparses it; an invalid file keeps every current entry and the run log records the reason at error level. An adopted change writes one `config_file_changed` record per changed relay key as any key does, notifies the relay subscribers once with the whole list before and after, notifies the advertised-address subscribers when the relay items change, and then moves the relays digest through the notification queue after those notifications (`REQ-broker-config-156`).

The adopted digests: `ConfigDigest` reports `sha256:` followed by the 64 lowercase hexadecimal digits of the configuration file bytes this Broker last adopted, and `RelaysDigest` the same for `relays.yaml`. The configuration digest is the bytes `Load` read, the empty input when the file is missing, the bytes a successful `Set` wrote, and the bytes of a configuration reload; a file that cannot be parsed or is empty, and a failed write, leave it as it was. The relays digest is the `relays.yaml` bytes `Load` read, the empty input while the file is missing, and the bytes of a relays reload; an invalid `relays.yaml` leaves it as it was. `Load` gives both directly because no subscriber exists yet; `Set` and a reload put the new value into the notification queue after the adoption's user notifications, so a caller that reads the new digest finds the relay client already reconfigured. Both are empty before `Load` and after `Close`, and for an embedded Broker.

This package does not handle file changes while it writes the file itself; after the write it records the file content's hash as adopted, producing no record. When a file-change notification is lost, `Secret` compares the file content hash before returning the value as a backstop, so the absence of a periodic rescan does not let an old key stay in effect forever.

When this run's listen address comes from a startup parameter, `broker.listen` does not take part in comparison or validation: its value changing in the file is not adopted, writes no audit record, and is recorded once in the run log; other keys reload as usual (`REQ-broker-config-017`).

When `Load` fails, this package does not start watching. A Broker in degraded run watches the directory of the configuration file and `relays.yaml`, re-runs the startup steps when either file changes, and after `Load` succeeds this package watches as usual ("Degraded Run" of [broker](design-broker.md)).

### A Relays Section Left in the Configuration File

The configuration file's `relays` section is never parsed as entries and never validated, so it never refuses the start; nothing moves it into `relays.yaml`. At load, and on a reload that adds or removes it, the package records whether a top-level `relays` key is present: while it is, `IgnoredRelaysSection` names the configuration file and, when it appears, one Warn line reads `config: ignoring the relays section of <config file>; relay entries are read only from <relays file>; move them there by hand`. The section stays in the file byte for byte, `Set` writes other keys without removing it, and the relay entry commands neither list nor change its entries. To move the entries by hand the user creates `relays.yaml` beside the configuration file with that file's owner, group and mode, moves the `relays` section into it unchanged, and deletes the section from the configuration file; a running system or user Broker adopts both changes, and an embedded Broker reads them at its next start (`REQ-broker-config-155`). The embedded form holds `P/config.yaml`'s `relays` section to the same rule and warns in its log.

### Editing Relay Entries

`EditRelayEntries` and `ReadRelayEntries` serve the `peers relay` commands and no other caller. Both take a `RelayFiles`, read `RelaysFile` only and never the configuration file's `relays` section; a section left there is neither listed nor changed. Both read the file without following a symbolic link and refuse one with `<path> is a symbolic link; peers relay changes only a regular file`, and both apply the load rules of the `relays` section, failing with that error, which names the key and never the key's value. `ReadRelayEntries` writes nothing; `EditRelayEntries`:

- opens the file for reading and writing without following a link, so an account without write permission fails at the open with an error naming the path;
- refuses, before writing anything, when the caller is neither root nor the file's owner, and when the temporary file cannot be given the original owner, group and permission bits, with a `*KeepOwnerError{Path, Owner, Group string; Mode fs.FileMode}`, the owner and group by name, the number when there is none, and the mode as four octal digits;
- parses the file, calls `edit` and checks the resulting bytes with every relay rule and a parse of the whole file; a failure writes nothing;
- keeps every comment and every key and value outside the edited entry; the YAML encoder may normalize indentation;
- `Add` appends the entry at the end of the `relays` section, creating the section when it is absent, with the four fields `address` (canonical), `api_key` or `api_key_env`, `register` and `trust_self_signed`; with `RelayFiles.KeyByVariableOnly`, an `Add` or `Change` that would leave the entry with `api_key` returns `ErrStoredRelayKey` and writes nothing; `Change` replaces named fields in place, keeping their comments, appends absent ones and removes the entry's obsolete fields; `Remove` removes the entry;
- writes a temporary file in the same directory under a name other than the relays file's base name, gives it the original owner, group and permission bits, syncs it, checks that the relays file still holds the bytes it read (otherwise `<path> changed while it was being edited; run the command again` and writes nothing), renames it over the file and syncs the directory; any failure removes the temporary file; the replacement carries no access control list, as the relay's replacement of its users and keys file also states ([design-relay](design-relay.md));
- when the result equals the bytes read, writes nothing and returns their digest;
- when the bytes are in the file but the directory cannot be synced, returns their digest together with the error, so the command reports the write it did make.

A missing file reads as no entries; `EditRelayEntries` then creates it, with its directory, as the Broker's own first write does: with `f.ConfigFile`'s owner, group and mode, or mode `0600` and the caller as owner when that file is missing. It creates the file by linking the temporary file to the path, so a file another writer created first is kept and the command fails with `<path> changed while it was being edited; run the command again`. The functions return the digest of the bytes now in the file in `ConfigDigest`'s form, and the Broker adopts the result through its file watch and audits it as any file change (`REQ-broker-config-134`).

For a persistence directory the caller holds the directory's lock through `broker.OpenDir` for the duration of the edit, so no embedded Broker reads the file mid-edit; the editor itself takes no lock. An entry of a persistence directory that stores `api_key`, written by an earlier release, can be changed with `APIKeyEnv` set, which drops the key, or removed (`REQ-embedded-broker-028`, `REQ-embedded-broker-032`). While such an entry remains, every other edit of that `relays.yaml` is refused with `ErrStoredRelayKey`, naming the entry and the two edits that repair it, so no edit rewrites the file with a key it was not asked to remove; the two repairing edits rewrite the file with its other entries as they are, so a directory with two such entries keeps the second key until that entry is repaired too (`REQ-embedded-broker-031`).

### Mode Repair

A git checkout writes directories `0755` and files `0644`, and a cache restore may do the same; the Broker therefore tightens, at start, the paths it owns instead of refusing them (`REQ-broker-config-168`, `REQ-broker-config-169`). The paths are the data directory, its state directory, the configuration and relay entries files when they lie in the data directory (user level and persistence directory), and the files the Broker reads or writes in those directories: `identity.key`, `identity.crt`, `peers.json`, and in the state directory `peers-observed.json`, `directory.json`, `name-owners.json`, `audit.log` and its generations and `lock`. No other entry is touched: a `.git` directory or another file in a persistence directory keeps its mode. Git records only whether a file is executable, so the repair shows no change in the checkout. The system level's `/etc/peers`, its files and `/var/log/peers` keep the group and mode their rules give.

Every path is checked and repaired by `OpenOwned` on the descriptor through which it is then used, never by path, except P, which `broker` checks with `OpenOwnedUnrepaired`, locks and only then repairs with `RepairOwned` on the same descriptor: it opens with `O_NOFOLLOW|O_NONBLOCK`, and `O_DIRECTORY` for a directory, so a symbolic link fails the open and a FIFO planted as a file does not block it; it reads the type and owner by `fstat` on that descriptor and compares its device and inode with an `lstat` of the path, so a path swapped between the two is refused; and it repairs by `fchmod` on the same descriptor. A symbolic link, a path that is not a directory or regular file as expected, one another account owns and a changed inode are refused, naming the path and saying to move it aside or remove it; one owned by the running account that grants the group or others any permission is set to `0700` (directories) or `0600` (files), and one Warn line `mode_repaired` gives the path, the old mode and the new mode.

The repair runs after the lock that keeps a second Broker out: the account lock for a system or user Broker, whose `Load` runs after it, and the lock on P for an embedded Broker and for `broker.OpenDir`. Each path has one owner, which opens it through `OpenOwned`: `config` the data and state directories of a system or user Broker and the configuration and relay entries files of a user Broker, the system level's files in `/etc/peers` being opened without repair; [broker](design-broker.md) P and `P/state`, the configuration and relay entries files of a persistence directory before `config.LoadEmbedded` reads them, `name-owners.json` and `lock`; [pairing](design-pairing.md) `identity.key`, `identity.crt`, `peers.json` and `peers-observed.json`, replacing its own refusal of a file the group or others can access; [directory](design-directory.md) `directory.json`; and `config` the audit log and its generations.

### Audit Log Representation and Merging

One JSON object per line, UTF-8. `time` is a UTC RFC 3339 nanosecond time; `event` is the event type's string value; `actor`, `account`, `key` and `detail` are omitted when empty. `peer` is `{"fingerprint":"<64 lowercase hex digits>","alias":"..."}`. `target` is `{"address":"<unique address>","account":"..."}` and is omitted when empty. `old` and `new` are typed objects `{"kind":"...","value":...}`, where `kind` is `string`, `bool`, `int`, `duration` or `string_list`: a duration's `value` is a string such as `10m`, an integer's `value` is a JSON number. The audit file is config's private format; `GetConfig`'s and `SetConfig`'s replies use `ConfigValue`, corresponding to the types here, with a secret configuration key represented separately by whether it is set. A secret configuration key's change keeps only `key` and writes no `old` or `new`. When opening the audit file, if the end is not a newline, append one first; a half line left by a crash still cannot be parsed but does not swallow the next record.

The audit file is rotated by size before a record would push it past `log.audit_max_mib` MiB, and it is read across its kept generations ([ADR-rotate-logs-in-writing-process](../../adr/adr-rotate-logs-in-writing-process.md), `REQ-broker-config-009`, `REQ-broker-config-138`). The size comes from `fstat` of the open descriptor on each write, so a line `AppendAudit` appended is counted too. Rotation runs in `writeEventLocked` under `auditLog.mu`, the lock every write, flush and read already takes, and only on a write; merge windows are unaffected, a window's record going into whichever file is current when it is flushed, and `FlushAudit` and `Close` are unchanged. Rotation happens only when the file is not empty and the record would pass the limit, and runs these steps: remove every `audit.log.<n>` with `n` at or beyond `log.audit_keep`, found by the exact name pattern `^audit\.log\.[1-9][0-9]*$` and removed by name, never recursively; rename each kept `.k` to `.k+1`, from the highest down; rename `audit.log` to `audit.log.1`; create-or-open the new `audit.log` without following a symbolic link, giving it the replaced file's mode, owner and group and calling `fchown` only when the owner or group differs; then switch the descriptor. A single record larger than the limit is written whole. The one-shot `AppendAudit` helper never rotates. An audit open whose ownership check finds that the path changed while it was being opened makes up to three attempts, and an exclusive create whose classifying `lstat` finds the file gone retries its create, so a rotation by this process or another process does not lose a record; a refusal for a symbolic link, a wrong type or another account's path is not retried, and a path that changes on every attempt is refused with `ErrNotOwned`. When a rename or the create fails, the writer keeps writing to the descriptor it holds, so no record is lost, writes the Error run log event `config_audit_rotate_failed` at most once a minute, retries only the create at the next write without shifting again, and does not enter degraded run. A refused `fchown` is handled like a failed rotation step: it is logged and writing continues.

`ReadAudit(since, limit)` reads the kept generations, the current file and the open merge windows, sorted by time, oldest first, and returns only the newest `limit` records when `limit` is greater than zero. It reads line by line through a buffered reader, opening each rotated generation read-only without following a symbolic link. With a limit it reads generations from the newest back and stops once the oldest record it has read is more than the 10-minute merge window older than the `limit`-th newest record or than `since`, because a record is written no more than 10 minutes after its time, so no unread record can sort into the result. `peers-broker audit --limit` keeps its meaning, and the Broker's `Audit` call passes its `limit` through and no longer trims.

`connection_rejected`, a `pairing_failed` caused by too-frequent attempts or an incompatible protocol version, `address_list_refused` and `card_invalid` are merged in memory before being written. The merge key is made of the event type, the source identifier and the reason: `connection_rejected` uses the source the caller gave, that is an IPv4 address, an IPv6 /64 prefix or the whole relayed remote address, `relay://<host:port>#<dialer tag>` for a connection accepted through a relay, using the peer fingerprint when there is no source; this kind of `pairing_failed` uses the merge key the caller gave and the reason in `detail`, and `pairing` fills in the source when the attempt rate is exceeded or the protocol version is incompatible (a /32 for IPv4, a /64 for IPv6, the whole relayed remote address, dialer tag included, through a relay), written `source:<source>`, with `detail` giving only the reason; `address_list_refused` uses `peer:<fingerprint>` of the peer that sent the list, and `card_invalid` uses `publisher:<fingerprint>` of the card's publisher, both with a fixed `detail`, so every refusal from one peer and every invalid card of one publisher within a window merge into one record whatever the lists held (`REQ-broker-pairing-050`, `REQ-broker-discovery-029`). Events of the same source and same reason merge into one, and different reasons of the same source merge separately, each keeping its own reason, so one record's `detail` never stands for another class of failure. On one merge key, the first event opens a 10-minute window counted from that event's time, and later events do not slide the window. Later events within the window are accumulated in memory only and not written. When the window expires or `Close` runs, the window is summarized into one record appended to the file, with the record's time being the window's first event time: a window with only one event carries no `count`, and with more than one `count` is the number of events. Ordinary windows in memory number at most 256, counting all mergeable events together. An event for an existing window merges as usual; when the merge key is not in the table and ordinary windows are full, the event merges into the summary window of its event kind. Each mergeable event kind has at most one summary window, not counted in the 256. The summary window starts from its first event and lasts the same 10 minutes, and on expiry writes one record whose time and event type are the first event's, `peer` empty, `detail` `other sources`, and `count` the number of merged events. When a summary window opens it writes a run log at Warn level `config_audit_merge_overflow`, with field `audit_event` the event type and `limit` 256. `ReadAudit` returns the records in the kept generations and the current file plus the window records still in memory, sorted by time. Expiry scheduling sorts by deadline and merge key, and windows with the same deadline are flushed in merge-key order; appending an event and scheduling a timer do not fully sort by the count of pending windows. Expiry is driven by one timer, always set at the earliest deadline. The timer fires on the monotonic clock and may fire slightly before the wall-clock deadline; when a firing finds no window expired, the implementation re-arms a timer for the remaining time, and the window is still flushed after its deadline. Flushing therefore does not depend on later events: as long as a mergeable window remains, one timer is set at the earliest deadline. The audit file is always append-only and never rewrites an existing line, and rotation removes the oldest generation beyond `log.audit_keep`. An embedded Broker merges by the same rules, in the same 10-minute windows under the same cap of 256, and writes every other record as it is made (`REQ-broker-config-069`, `REQ-broker-pairing-050`, `REQ-broker-discovery-029`): one that holds a relay registration accepts unauthenticated connections through that relay, so the cap protects it as it protects every Broker, and only these high-volume events merge, so what an end of the process can lose is bounded to them. Without a persistence directory no audit file exists: each record, the record a window is summarized into included, is written instead as a run log event `audit` through `EmbeddedOptions.Logger`, whatever `log.level` is, and `ReadAudit` returns no record. With a persistence directory `P/state/audit.log` is the audit file. `FlushAudit` writes every open window at once, as its expiry would, and leaves the audit log open, so a later mergeable event opens a new window; the embedded Broker's `Stop` calls it as its first step, so a window open when `Stop` begins is written even when the process is killed before `Stop` closes `config` ([broker](design-broker.md)). The merge key lives only in memory and is not written to the file. When the process crashes before a window is flushed, that window's records are lost, including a window with only one event; this is a cost accepted for keeping the file append-only. Audit events produced during and after `Close` must not be silently dropped: when the audit log is closed or not yet opened, the event is written to the run log at error level at least.

The `file_*` events merge in 10-minute windows. The merge key of `file_token_rejected`, `file_content_mismatch` and a `file_transfer_refused` a peer triggered is the event type, the peer's fingerprint, the account of the `target` agent and the reason, so one peer's events never raise the count of another peer's record or of another account's, and each reason keeps a record of its own; the merge key of `file_send_refused`, `file_write_refused` and a `file_transfer_refused` a local agent's own message triggered is the event type, the account and the reason. File windows do not count toward the 256 ordinary windows and never merge into a summary window, so a flood of other events cannot strip a file event of its peer; their number is bounded by the peer table, the accounts and the closed set of reasons. A merged record keeps the first event's `target` and, in `detail`, its reason and offer id, or the fixed text `malformed offer id` where that id is not a canonical UUID; the reason of a `file_transfer_refused` for a malformed message names the failed member in fixed text. A file event's record never carries content, a name, path or other string from a message body, or a token; `detail` carries only those fixed values and the resolved local path of a `file_send_refused` or `file_write_refused`, at most 1024 bytes (`REQ-file-transfer-066`, `REQ-file-transfer-067`, `REQ-file-transfer-094`). A file event's `MergeKey` is its reason, taken from the closed set, and is never the offer id or another value that changes per transfer.

`link_up` and `link_down` are not merged: the peer is already authenticated and falls within the trusted scope ("Authentication and Authorization Boundaries" of [architecture](../architecture.md)).

### Implementation Conventions

The conventions below are details the design does not fix and the implementation decides:

- `All` returns in key-name lexicographic order; the lists and string slices returned by `Get`, `All` and `Set` are copies.
- The keys of `Validate` and `Subscribe` must be in the key table and `Load` must have completed; an unknown key or a not-loaded state is an assembly error and panics directly.
- A second call to `Load` returns `ErrAlreadyLoaded`.
- The value set of `log.level` is `debug`, `info`, `warn`, `error`, and an unrecognized value is invalid.
- `broker.advertise` and `broker.advertise_extra` refuse `0.0.0.0` and `::` as hosts, since another Broker cannot connect to a wildcard address.
- `broker.local_socket_mode` accepts an unquoted integer spelling (such as `0666`) and validates the value as octal; other string keys written as numbers are still invalid.
- A same-value `Set` writes the file, writes audit and sends a notification as usual, because it is a change completed through the local interface.
- When the current configuration file cannot be parsed structurally, `Set` fails and does not overwrite the file; one key's invalid value does not block modification of other keys.
- A key repeated in any section (including unknown sections and keys), a top-level known section that is not a mapping, and the YAML merge key `<<` are all treated as parse errors; the rest of the unknown sections and keys are kept in the file, take no part in loading and are not modified by `Set`.
- Anchors and aliases in the configuration file (`&name`, `*name`) are treated as parse errors, and nesting of mappings and sequences beyond 32 levels likewise; the check only walks the node tree and does not follow alias pointers, so a self-referential alias does not form a cycle and an alias that would grow exponentially when expanded is not expanded. Each read of the configuration file reads at most 1 MiB plus 1 byte, and exceeding 1 MiB is treated as a read error.
- When listening on a specific address without `broker.advertise` configured, the implicit listen-address item counts toward the cap of 8 direct items; when the addresses from the default route exceed the cap, the later items in that part are dropped, and every `broker.advertise_extra` item is kept.
- The grouping basis of audit merging includes the event type, so two different event types are not merged just because their strings are equal.
- Summary windows are separated by event kind, each mergeable event kind having at most one.
- The watch debounce duration and the address-enumeration periodic ticker are injected through package fields; tests drive reload and periodic enumeration with a fake ticker and do not depend on real waits.
- Each platform's `defaultRouteAddresses` has a smoke test that calls it directly and asserts only `err == nil`; the macOS IPv4 and IPv6 route fixtures come from real `route -n get default` output collected on a macOS runner in CI run 44329785438: IPv4 is a normal route description with `gateway: 192.168.64.1` and `interface: en0`; IPv6 has no default route and its output is `route: writing to routing socket: not in table` with exit code zero; there is also a test for the `ifconfig` failure branch. On Linux the two package variables `routeReadFile` and `routeInterfaceAddrs` are the injection point the `peers_testenv` build replaces to serve the `PEERS_TEST_NET_DIR` view; a release build keeps them at `os.ReadFile` and `interfaceAddresses`.
- The `peers_testenv` build replaces the MiB unit of `log.audit_max_mib` with KiB when `PEERS_TEST_LOG_SIZE_KIB=1`, so that an end-to-end test rotates an audit file quickly; a release build contains none of this code, and a testenv build without the variable behaves as a release build.

### Test Hooks

A binary built with the `peers_testenv` build tag reads these environment variables; a release build contains none of them:

| Variable | Effect | For |
|---|---|---|
| `PEERS_TEST_ACCEPT_FROM_MIN_PREFIX` | A number from 1 to 11 replaces 12 as the shortest fingerprint prefix a `files.accept_from` entry may hold, so a test can pair peers whose fingerprints share such a prefix; `internal/config` reads it, so `Set` and a loaded file accept the lowered minimum | `REQ-file-transfer-020` |

## Error and Failure Semantics

| Situation | Behaviour |
|---|---|
| At startup the configuration file cannot be parsed or contains an invalid value | Refuse to start, also refusing with `--allow-degraded`; when unparsable the error gives a line and column, or names the offending section or key, or states the reason, without quoting a value from the file; when it contains an invalid value it names the key and the reason, without a secret configuration key's value |
| The configuration file exceeds 1 MiB | Reading stops at 1 MiB plus 1 byte, exceeding it being treated as a read error: at startup refuse to start, also refusing with `--allow-degraded`; at runtime keep every old value and record at error level |
| At startup the data directory or audit log is unavailable | `Load` returns an error; with `--allow-degraded` `broker` enters diagnostics-only degraded run, otherwise startup is refused |
| At startup `broker.listen`'s port is below 1024 and the configuration file is writable by the group or others | `broker` refuses before binding the listen address: a foreground run exits with code 4, and with `--allow-degraded` it enters local-only degraded run |
| At startup the listen address and advertised address configuration combination is invalid, or the advertised address configuration exceeds 8 direct items | Refuse to start; on an invalid combination the error names both `broker.listen` and `broker.advertise` or `broker.advertise_extra`, and on more than 8 items it names `broker.advertise_extra` |
| At startup `relays.yaml` is invalid: no address, neither or both of `api_key` and `api_key_env`, a malformed value, an address another entry also has, more than 4 entries set to register, or an `api_key_env` whose variable is unset, empty or malformed | Refuse to start, also refusing with `--allow-degraded`; the error names the file and the key at fault, or the variable, or `relays` for a duplicate address or more than 4 registering entries, without the relay API key's value |
| The configuration file holds a `relays` section | Start, neither using nor validating its entries, leaving it in the file; write one Warn line naming `relays.yaml`, and report the configuration file path through `IgnoredRelaysSection` and in `peers-broker status` |
| At startup enumerating the default route fails | Do not refuse startup; this part of the addresses is empty, recorded at error level, and filled in on a later round |
| The owner or permission of the runtime directory or the account-lock directory does not match | Refuse to start, the error naming the directory |
| The `value` in a `SetConfig` request cannot be parsed by the key's type | Return `invalid_argument`, naming the key and the reason, and change no state |
| `Set`'s key is absent, the value is invalid, or a validation function refuses | Return `invalid_argument` and change no state |
| `LoadEmbedded` is given an invalid relay entry, an entry whose variable is unset, empty or malformed, a persistence directory whose `relays.yaml` stores an `api_key`, or the persistence directory's files hold an invalid value or cannot be read | Return an error naming the item without a secret's value; `broker` ends the embedded Broker's startup with it (no degraded run) |
| A data or state directory, or a file the Broker owns in it, belongs to the running account and grants the group or others any permission | Tighten it to `0700` or `0600`, write one Warn `mode_repaired` with the path and both modes, and continue |
| A path that the repair would touch is a symbolic link, of the wrong type, belongs to another account or changed between `lstat` and open; or the state directory is missing and cannot be created | `ErrNotOwned`, or the creation error, naming the path and saying to move it aside or remove it. A system or user Broker reports it as the data directory unavailable: it exits, or with `--allow-degraded` runs diagnostics only; an embedded Broker's startup fails |
| An `Add` or `Change` of the relay entry editor would store `api_key` in a persistence directory's `relays.yaml`, or an edit of a persistence directory's `relays.yaml` other than setting `api_key_env` on, or removing, an entry that stores `api_key` while such an entry remains | Return `ErrStoredRelayKey`, naming the entry that stores the key in the second case, and write nothing |
| `Set` names a fixed key of an embedded Broker | Return `invalid_argument` with `ErrEmbeddedFixed` and the text of "Keys of an Embedded Broker"; change no state |
| `Set` modifies the pre-provisioned static key | Return `invalid_argument`, saying the item can be set only in the configuration file, and change no state |
| `Set` names a key that begins with `relays.` | Return `invalid_argument` with `ErrRelayEntryReadOnly` and the text naming `peers relay change` and `remove`, or `add`, and `relays.yaml`; change no state |
| The relay entry editor is given a symbolic link, a caller that is neither root nor the file's owner, a file whose owner, group and mode the replacement cannot keep, a load-rule failure, or a file changed during the edit | Return the editor's error naming the reason and change no state; the "Editing Relay Entries" rules leave no temporary file |
| At runtime `relays.yaml` is changed to content with any invalid entry | Every relay key keeps its old value, the configuration file reloads as usual, and the run log records the reason |
| `Set` makes the listen address and advertised address configuration combination invalid, or makes the advertised address configuration exceed 8 direct items | Return `invalid_argument`, saying which item conflicts, and change no state |
| `Set` modifies `broker.listen` while this run's listen address comes from a startup parameter | Return `invalid_argument`, saying this run's listen address is given by a startup parameter, and change no state |
| Writing the configuration file fails | Return `internal`, the value in memory unchanged, no audit record; this package does its best to write the original bytes back, and when the write-back also fails the file may be empty or incomplete. Regardless of whether the write-back succeeds, this package changes the file hash recorded in memory to the hash of the current content on disk, so this process does not adopt what it left; when the process crashes or the write-back also fails, the next startup loads the file's current content, and when the truncation falls exactly on a line boundary the file may be read as a legal but incomplete configuration, a cost accepted for the in-place rewrite |
| The configuration file read at runtime is empty | Treat as unparsable, keep every old value and record at error level |
| At runtime the configuration file is changed to invalid content, including an invalid combination | The invalid item keeps its old value, the other legal items are adopted as usual, and the run log records it |
| This run's listen address comes from a startup parameter while `broker.listen` in the configuration file changes | Not adopted, other keys reload as usual, and the run log records it |
| Writing the audit log fails | The operation that triggered it completes as usual, and the run log records at error level |
| A rotation step of the audit log fails | The writer keeps writing to the open audit descriptor, so the operation completes and no record is lost; it writes the Error run log event `config_audit_rotate_failed` at most once a minute, retries only the create at the next write, and does not enter degraded run |
| An event arrives while the audit log is closed or not yet opened | The event is written to the run log at error level and then dropped, not silently lost |

An account able to write the configuration file can rewrite it directly without the local interface, which is exactly what management permission being based on that file's write permission means; in the user form the audit log and configuration file belong to the same account, whose other processes can rewrite them, and this package does not guard against that path. In the system form the audit log is writable by root alone.

## Concurrency and Transaction Boundaries

`Set`'s and file reload's actions are serialized by one mutex, and subscribers are called outside the lock by the notification goroutine. A validation function registered for a key runs before `Set` and file reload commit, while the lock is held, so it must not call this package's other exported functions. `Get` reads the value in memory without touching disk. Appending to the audit log is protected by a separate lock, and each record is written as a complete line in one write call. Rotation runs under the same lock, on a write; merge windows, `FlushAudit` and `Close` are unchanged.

No validation function of `config` calls `pairing`, and while holding its own lock `pairing` calls no function of `config`, so the two packages' locks are never held together.

## Implementation Status

| Capability | Status | Code |
|---|---|---|
| The paths of both forms and the account lock path | Implemented | `internal/config/paths.go` (`resolvePaths`, `prepareDataDirs`, `CheckRuntimeDir`, `AccountLock`) |
| Configuration loading, defaults and validation | Implemented | `internal/config/keys.go`, `internal/config/file.go`, `internal/config/load.go` (`load`, `adoptValues`, `validateLoadedValues`) |
| Accepting a `broker.alias` equal to a peer's alias | Implemented | `internal/config/keys.go` (`broker.alias`), `internal/broker/configwire.go` (`subscribeConfigChanges`) |
| Startup parameter overriding the listen address and the default alias | Implemented | `internal/config/load.go`, `internal/config/alias.go` (`adoptValues`, `defaultAlias`) |
| Computing the advertised address list and combination validation | Implemented | `internal/config/advertise.go`, `internal/config/routes_common.go`, `internal/config/routes_linux.go`, `internal/config/routes_darwin.go`, `internal/config/routes_other.go` (`computeAdvertised`, `platformAddressSource`, `defaultRouteAddresses`) |
| Reading secret configuration keys, the modification restriction and length validation | Implemented | `internal/config/keys.go`, `internal/config/state.go`, `internal/config/api.go` (`validateValue`, `secretLocked`, `Secret`, `setLocked`) |
| Periodic re-enumeration of local addresses and change notification | Implemented | `internal/config/state.go`, `internal/config/load.go`, `internal/config/notify.go` (`startAddressTickerLocked`, `reevaluateAdvertised`, `newNotifier`) |
| Reading and modifying the configuration | Implemented | `internal/config/api.go`, `internal/config/state.go`, `internal/config/file.go` (`Get`, `Set`, `setLocked`, `setKey`) |
| Additional validation and change notification | Implemented | `internal/config/api.go`, `internal/config/notify.go` (`Validate`, `ProbeListen`, `Subscribe`, `newNotifier`) |
| Watching the configuration file | Implemented | `internal/config/watch.go`, `internal/config/state.go` (`startWatch`, `startWatchWithDebounce`, `reloadFromDisk`, `reloadLocked`) |
| Generating the configuration file template | Implemented | `internal/config/template.go` (`Template`, `templateExamples`, `templateSections`) |
| Replacing the comment placeholder line when modifying a configuration key | Implemented | `internal/config/file.go` (`replacePlaceholderLine`, `setKey`) |
| Appending, merging and reading the audit log | Implemented | `internal/config/audit.go` (`openAudit`, `append`, `mergeLocked`, `flushExpiredLocked`, `read`, `terminatePartialLine`) |
| Rotating the audit log and reading across its generations | Implemented | `internal/config/audit.go` (`rotateIfNeededLocked`, `resumeRotationLocked`, `removeGenerationsLocked`, `shiftGenerationsLocked`, `read`, `auditGenerationPathsLocked`, `auditReadCanStop`), `internal/config/core.go` (`publishAuditLimitsLocked`, `auditLimitValues`) |
| The audit actor as the initiating agent's unique address | Implemented | `internal/broker/peeraudit.go` (`auditActor`), `internal/broker/agents.go` (`uniqueAddressOf`), `internal/broker/address.go` (`FormatUnique`) |
| The `broker.offline` configuration key | Implemented | `internal/config/keys.go` (`broker.offline` in `keyTable`) |
| Relay entries, their validation, reading and refusal of a change through `Set` | Implemented | `internal/config/relays.go`, `internal/config/state.go`, `internal/config/api.go` (`parseRelaysSection`, `normalizeRelayField`, `checkRelayEntries`, `setLocked`, `ObsoleteKeys`) |
| The digests of the configuration file and of relays.yaml the Broker last adopted | Implemented | `internal/config/api.go`, `internal/config/state.go`, `internal/config/load.go` (`ConfigDigest`, `RelaysDigest`, `digestString`, `enqueueDigestLocked`, `enqueueRelaysDigestLocked`, `load`) |
| Reading relays.yaml, watching it, and ignoring a relays section left in the configuration file | Implemented | `internal/config/relaysfile.go`, `internal/config/state.go`, `internal/config/watch.go`, `internal/config/load.go` (`readRelaysFile`, `loadRelaysFile`, `reloadRelaysLocked`, `adoptIgnoredRelaysSection`, `ignoredRelaysSectionWarning`, `watchedBaseNames`) |
| Editing relay entries in relays.yaml, keeping its comments, owner, group and mode | Implemented | `internal/config/relayedit.go` (`EditRelayEntries`, `ReadRelayEntries`, `RelayEntries`, `RelayFilesFor`) |
| Relay items in the advertised address list and the cap of 4 | Implemented | `internal/config/advertise.go`, `internal/config/state.go`, `internal/config/load.go`, `internal/config/api.go` (`relayItems`, `composeAdvertised`, `SetLocalFingerprint`, `Advertised`) |
| The relay API key as a secret configuration key | Implemented | `internal/config/relays.go`, `internal/config/state.go`, `internal/config/api.go` (`parseRelaysSection`, `relayFieldValue`, `Get`, `All`, `Secret`, `setLocked`) |
| The `link.direct_probe_interval` configuration key | Implemented | `internal/config/keys.go` (`link.direct_probe_interval` in `keyTable`, `nonNegativeDuration`, `parseNode`) |
| The `broker.max_agents_per_account` configuration key | Implemented | `internal/config/keys.go` (`keyTable`) |
| The `broker.session_scan_interval` configuration key | Implemented | `internal/config/keys.go` (`broker.session_scan_interval` in `keyTable`, `validateValue`) |
| The chat session directory location | Implemented | `internal/config/chatdir.go` (`ChatDir`) |
| Merging `address_list_refused` and `card_invalid` audit records | Implemented | `internal/config/audit.go` (`auditMergeKey`) |
| `ModeEmbedded`, `LoadEmbedded`, `PathSet.InMemory` and memory storage | Implemented | `internal/config/embedded.go`, `internal/config/api.go` (`LoadEmbedded`, `loadEmbedded`, `embeddedPaths`, `Paths`) |
| Startup relay entries of an embedded Broker | Implemented | `internal/config/embedded.go`, `internal/config/relays.go` (`applyEmbeddedRelays`, `writeEmbeddedRelays`, `normalizeStartupRelayEntries`, `checkRelayEntries`) |
| Fixed keys of an embedded Broker and `ErrEmbeddedFixed` | Implemented | `internal/config/embedded.go`, `internal/config/state.go`, `internal/config/api.go` (`isEmbeddedFixedKey`, `embeddedFixedValue`, `setLocked`, `ErrEmbeddedFixed`) |
| Default alias of an embedded Broker | Implemented | `internal/config/alias.go`, `internal/config/state.go` (`embeddedDefaultAlias`, `fingerprintSuffix`, `setLocalFingerprintLocked`) |
| Audit of an embedded Broker: records merged as on every Broker and written as an `audit` event whatever `log.level` is or appended to `P/state/audit.log` | Implemented | `internal/config/audit.go` (`newMemoryAudit`, `writeRunLogLocked`, `auditAppend`, `openMemoryAudit`, `openAuditForPaths`, `ensureCurrentFileLocked`) |
| `FlushAudit` | Implemented | `internal/config/api.go`, `internal/config/audit.go` (`FlushAudit`, `flushAudit`, `flush`, `writePendingLocked`) |
| `BrokerDataDirs` | Implemented | `internal/config/paths.go` (`BrokerDataDirs`) |
| Classifying `Load` failures and the low-port check before binding | Implemented | `internal/config/api.go` (`ErrDataUnavailable`, `DataUnavailableError`), `internal/config/lowport.go` (`CheckLowPort`, `checkLowPortAtStartup`) |
| The `files.*` keys and the `file_*` audit events with their merging and the `target` member | Implemented | `internal/config/keys.go` (`keyTable`), `internal/config/api.go` (the five `EventKind` constants, `Event.Target`, `TargetRef`), `internal/config/audit.go` (`auditMergeKey`, `isFileEventKind`, `cutAuditDetail`) |
| The state directory and the layout of the three levels | Implemented | `internal/config/paths.go` (`resolvePaths`, `prepareDataDirs`), `internal/config/embedded.go` (`embeddedPaths`), `internal/config/systemroot.go` (`fixedSystemPaths`), `internal/config/owned.go` (`EnsureStateDir`) |
| Mode repair of the data and state directories and their files | Implemented | `internal/config/paths.go` (`ensureOwnedDir`, `repairOwnedUserFile`), `internal/config/owned.go` (`OpenOwned`, `OpenOwnedLogged`, `RepairOwned`, `RepairOwnedLogged`), `internal/config/audit.go` (`auditOpenFile`), `internal/directory/fileops.go` (`realFileOps.ReadFile`), `internal/broker/persistdir.go` (`openPersistDirAsLogged`, `completePersistDirAs`), `internal/broker/nameowner.go` (`(*nameOwnerState).load`), `internal/pairing/identity.go` (`readIdentityFile`), `internal/pairing/store.go` (`readFileOrNotExist`) |
| `api_key_env` and writing an embedded Broker's `relays.yaml` only on change | Implemented | `internal/config/relays.go` (`parseRelayEntry`, `resolveRelayKeyVariables`, `RelayKeyVariable`), `internal/config/relaysfile.go` (`loadRelaysFile`, `writeEmbeddedRelays`), `internal/config/state.go` (`reloadRelaysLocked`), `internal/config/relayedit.go` (`RelayEntries`, `RelayFilesForDir`), `internal/config/embedded.go` (`applyEmbeddedRelays`, `LoadEmbedded`) |
| The `link.redial_for` configuration key and its constraint with `link.reconnect_grace` | Implemented | `internal/config/keys.go` (`keyTable`, `crossKeyGroups`, `validateCrossKeysOn`), `internal/link/settings.go` (`configSettings.RedialFor`) |
