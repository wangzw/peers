# relay

`relay` is the program behind `peers-relay run`, one of the two [peers services](../glossary.md) and the operator-facing half of the [relay](../glossary.md): it owns the relay's configuration file, its users and keys file, its lock, its data directory, its status record file and its connection log, decides whether to hold or serve, and runs the relay engine on the listener it binds. The engine holds everything about relay protocol version 2, the admission, the limits and the forwarding, and reads no file; the program supplies it with users, limits, a dialer tag key and an event sink. The mental model is the operator's shell around the engine: it reads and checks the files on disk, holds when it cannot serve, and keeps the record and the log by which an operator knows what the relay is doing.

A first read takes Core Concepts, the Worked Example at the start of Core Algorithms and Flows, and State at a Glance, in that order. The External Interface Contract is the reference for the files, the commands and the record; Error and Failure Semantics lists every refusal.

## Core Concepts

The program has two deployment modes and a holding state. The deployment mode decides who terminates TLS in front of the relay. Behind a gateway the relay runs with `relay.tls` set to `off`, listens with plain HTTP/1.1 on the loopback interface by default, and the gateway terminates TLS towards Brokers; without a gateway it runs with `relay.tls` set to `self_signed`, listens with HTTPS and presents a certificate it generates and renews itself. Holding is the state of a relay whose configuration file parses but does not set `relay.address`: the process runs, takes the lock, writes a status record and serves nothing, so that a relay updated from a release that named certificate files keeps running until its operator sets the address.

The engine's listener is one value the program hands over. The program binds `relay.listen`, builds the engine's configuration from the relay configuration file, creates the engine, adopts the users and keys file into it, and starts serving. From then on the engine answers relay protocol version 2; the program changes what the engine reads only through an adopted configuration, an adopted users file and a rotated certificate.

## Responsibilities

- Load and validate the configuration file, hold while it sets no `relay.address`, and refuse to start on a configuration it cannot read, does not parse or refuses.
- Check the owner and mode of its files and its data directory, hold the lock of its level, and create the data directory when it is missing.
- Adopt the users and keys file into the engine's user source, close what a key that is no longer valid authenticated, and record the adopted content's digest.
- Generate and renew the self-signed certificate in `self_signed` mode, and create the dialer tag key.
- Bind `relay.listen` and run the engine on it until the run's context ends, then shut it down within the stop bound.
- Write the status record file and remove it on an orderly stop.
- Write one connection log record per engine event, and its own warnings and obsolete-key lines.
- Watch the configuration file and the users and keys file and adopt valid changes without a restart.
- Run the version check and publish the available version in the status record.

### Non-Responsibilities

- Does not implement relay protocol version 2, admission, limits, tokens or forwarding; those are [relayserver](design-relayserver.md)'s, with [relayproto](design-relayproto.md) and [relayws](design-relayws.md).
- Does not terminate, inspect or alter a link's TLS, and stores no message content, agent name, topic or pairing material.
- Does not install, start, stop or supervise itself, and `peers-relay` offers no command that does; the service module does that (`REQ-relay-045`).
- Does not generate a certificate for a deployment behind a gateway, and obtains no certificate from a certificate authority.
- Exposes no administration interface to the network and no local administration socket; the users and keys file is the only administration path ([ADR-relay-users-file](../../adr/adr-relay-users-file.md)).
- Is not read or changed through `peers-broker config` or an MCP tool; its configuration is changed by editing its file or with `peers-relay config set` (`REQ-relay-116`).
- Reads no Broker file and imports no Broker package.

## Glossary

| Term | Scope | Definition |
|---|---|---|
| deployment mode | The relay program | The value of `relay.tls`, `off` or `self_signed`, deciding who terminates TLS in front of the relay. |
| client address | The relay program and the engine | The address a connection's source is taken from: the connection's peer address, or, from a trusted gateway, the header `relay.client_address_header`. |
| source | The relay program and the engine's limits | The client address grouped as the limits count it: an IPv4 address, or the /64 holding an IPv6 address. |
| holding | The relay program | The state of a relay whose configuration file parses and is owned by the required owner but sets no `relay.address`: it runs, takes the lock, writes a status record and serves nothing. |

## External Interface Contract

The relay is used by Brokers through the engine; by `cmd/peers`, through `Run` and `peers-relay`; by the service module, through the paths, the templates and the readers that `cmd/peers` hands it and that [service](design-service.md) holds; and by the relay administrator, through the configuration file, the users and keys file and `peers-relay`. Each is described here.

### Running the Relay

Called by `cmd/peers` for `peers-relay run`. `cmd/peers` also hands `Account`, `PathsFor`, `ConfigTemplate`, `relayusers.Template`, the address check and the status readers to the service module, which does not import `relay`, for installation, readiness and `peers-relay status`.

At the system level the relay runs as the relay account. Its configuration and users and keys files belong to root with the relay group and mode 0640, its data directory to the relay account with the relay group and mode 0700, and its status record to the relay account. A run as root with `relay.address` set refuses to serve with `a system-level relay runs as account <account>; start the service with sudo peers-relay start, or run it in the foreground with sudo -u <account> peers-relay run`; a run as root without it holds, checking the configuration file's owner only; its `address_not_set` warning names no group or mode for a file the installation adopts, root's with mode 0600, or for one that already satisfies the full rule, root with the relay group and mode 0640. For any other state it names the file's owner, group and mode and the state to reach: the full rule's root, relay group and mode 0640 when the relay group exists, and otherwise root's with mode 0600, which the installation then adopts and gives the relay group and mode 0640. On macOS the relay creates its runtime directory under the default data directory, `/var/lib/peers-relay/`, with mode 0700 when missing, whatever `relay.data_dir` names; on Linux the service manager creates it, and a missing one fails the start naming the path. A status record at the system path must belong to the relay account, and one at the user path to the account reading it.

```go
// Run runs the relay of the level opts.Paths describes until ctx ends. A
// configuration without relay.address holds: it takes the lock, writes a status
// record, binds nothing and serves nothing, and checks only the configuration
// file's owner, root at the system level and the running account at the user
// level. A run as root with relay.address set refuses to serve and names the
// service command and the foreground command as the relay account. Otherwise Run
// returns an error, without listening, when the configuration or the users and
// keys file fails the level's owner, group and mode rule, the data directory
// fails its rule, or the listen address cannot be bound.
func Run(ctx context.Context, opts Options) error

type Options struct {
    Paths   Paths
    Version string       // the version of peers this binary is
    Logger  *slog.Logger // the run log, as the Broker's; nil: the run log on standard error through internal/runlog
}

// Account returns the relay account and its group: peers-relay on Linux,
// _peers-relay on macOS.
func Account() (user, group string)

// LevelFor returns the relay level of euid: the system level for root and for
// the relay account, and the account's user level otherwise.
func LevelFor(euid int) (Level, error)

// PathsFor returns the files of the relay service at level.
func PathsFor(level Level, home, runtimeDir string) Paths

type Paths struct {
    Level      Level // LevelUser or LevelSystem
    ConfigFile string
    UsersFile  string
    DataDir    string
    LockFile   string
    StatusFile string
}

// LoadConfig reads and validates a relay configuration file. A file without
// relay.address is not an error; AddressSet reports whether the file sets it.
func LoadConfig(path string) (Config, error)

// AddressSetInFile reports whether a configuration file sets relay.address,
// telling a file that parses but whose values are refused from a read or parse
// error.
func AddressSetInFile(path string) (bool, error)

// ConnectSettings are the relay connection settings a Broker needs: the
// canonical relay.address and whether relay.tls is self_signed.
type ConnectSettings struct {
	Address    string // the canonical relay.address, empty when the file does not set it
	SelfSigned bool   // relay.tls is self_signed, set or by default
}

// ReadConnectSettings reads relay.address and relay.tls from a configuration
// file, ignoring the other keys; the error names the cause, not the path.
func ReadConnectSettings(path string) (ConnectSettings, error)

func (c Config) AddressSet() bool
func (c Config) Listen() string // the set value, or the mode-dependent default

// ConfigTemplate is the configuration file the installer writes when none exists.
func ConfigTemplate() []byte

// ReadStatus reads the status record file.
func ReadStatus(path string) (Status, error)

// V1SystemStatusFile returns the status record path a relay of relay protocol
// version 1, or a relay holding under a version 1 definition, writes at the
// system level. It is /run/peers/relay-status.json on Linux and
// /var/run/peers/relay-status.json on macOS.
func V1SystemStatusFile() string

// ReadV1SystemStatus reads a version 1 system status record, requiring the
// owner root whatever account runs the command.
func ReadV1SystemStatus(path string) (Status, error)

// WaitAdopted waits until the relay of the request's level is known to have
// adopted the content, polling its status record every 100 ms; Bound is
// AdoptionBound in production. A record that names a live process and carries
// the address_not_set warning is no relay running.
func WaitAdopted(ctx context.Context, req AdoptionRequest) (AdoptionResult, error)

const AdoptionBound = 10 * time.Second

type AdoptionRequest struct {
    StatusFile string                     // the level's status record file
    UsersFile  string                     // the level's users and keys file
    Kind       ChangeKind                 // the change that was written
    Digest     string                     // the digest of the written content
    Holds      func(relayusers.File) bool // whether a users file holds the change
    Bound      time.Duration              // AdoptionBound in production
    Config     bool                       // watch config_digest instead of users_digest
}

type AdoptionResult struct {
    Adoption Adoption // Adopted or NotRunning
    PID      int      // the relay's pid when Adopted
}

type Adoption int

const (
    Adopted Adoption = iota + 1 // the running relay reported adopting the content
    NotRunning                  // no relay of the level runs; the next one to start reads the file
)

// NotAdoptedError reports that a running relay did not confirm the adoption.
type NotAdoptedError struct {
    PID    int    // 0 when no record was read
    Reason string // the reason the wait ended without a confirmation
}

// relayusers:
func Template() []byte // the users and keys file the installer writes when none exists
```

The service module asks `cmd/peers` for the address check rather than reading the file itself: the binding answers from `AddressSetInFile`, returning false with no error whenever the file can be read and parses and sets no `relay.address`, whatever its other keys hold, true with no error when it parses and sets the address, and an error only when the file cannot be read or does not parse.

#### Files and Paths

The relay's files are apart from every file of the Broker service (`REQ-broker-config-090`). The installer creates the two configuration files from the templates when they do not exist and never changes an existing one; the relay creates its data directory and runtime files.

| File | User level | System level | Owner and mode |
|---|---|---|---|
| configuration file | `~/.peers/relay.yaml` | `/etc/peers/relay.yaml` | the account at user level, 0600; root with the relay group at system level, 0640 (`REQ-relay-103`) |
| users and keys file | `~/.peers/relay-users.yaml` | `/etc/peers/relay-users.yaml` | as the configuration file |
| data directory | `~/.peers/relay/`, or the directory `relay.data_dir` names | `/var/lib/peers-relay/`, or the directory `relay.data_dir` names | the account at user level; the relay account with the relay group at system level; 0700 |
| lock file | `<runtime dir>/relay.lock` | `/run/peers-relay/relay.lock` (`/var/lib/peers-relay/run/relay.lock` on macOS) | the service's account; 0600 |
| status record file | `<runtime dir>/relay-status.json` | `/run/peers-relay/relay-status.json` (`/var/lib/peers-relay/run/relay-status.json` on macOS) | the service's account; 0600 |

`<runtime dir>` is the account's runtime directory as the Broker resolves it (`/tmp/peers-<uid>` or its fallback). The data directory holds the files the relay generates: `<data dir>/tls/key.pem` and `<data dir>/tls/cert.pem`, mode 0600, in `self_signed` mode only, and `<data dir>/dialer-tag.key`, 32 bytes, mode 0600; removing the last changes every dialer tag. It also holds the usage file and its backup; the data directory is the service's own, removed with its data by `peers uninstall --purge`, but a directory that `relay.data_dir` names outside the paths the purge removes is kept and the purge names it. On macOS the system-level runtime directory stays under `/var/lib/peers-relay/` whatever `relay.data_dir` names, so the default data directory still holds `run/`. On Linux the system-level unit lets the relay write only its data directory, `/var/lib/peers-relay`, and its runtime directory, `/run/peers-relay` (`ProtectSystem=strict`, `ProtectHome=yes`, `ReadWritePaths=/var/lib/peers-relay`, `RuntimeDirectory=peers-relay`), so a named data directory elsewhere needs a drop-in adding `ReadWritePaths` and must not lie under `/home`, `/root` or `/run/user`; a container without systemd needs nothing. A relay that holds as root uses the version 1 system lock and status paths, `/run/peers/relay.lock` and `/run/peers/relay-status.json` on Linux and their `/var/run` counterparts on macOS, defined apart from `PathsFor` so that a later system-level path change does not move them; a relay holding as the relay account uses its configured paths. A system-level relay runs as the relay account (`REQ-broker-config-089`), so a certificate and key it names must be readable by that account; a user-level relay reads them as its account.

#### Usage File

The relay keeps each relay user's usage in `<data dir>/usage.json` and the previous save as `<data dir>/usage.json.bak`. It writes them every 60 seconds while a persisted counter changed and at an orderly stop, through a synced temporary file, a hard link of the previous file renamed over `usage.json.bak`, a rename over `usage.json` and a directory sync, so a crash loses at most the last 60 seconds of counts. The file holds the relay's own `since`, bytes forwarded and relayed connections opened, and per relay user `since`, `bytes_sent`, `relayed_connections_opened`, `throttled_ms`, and the quota period start and used bytes; a period boundary passed while the relay was down is applied on the next roll.

At start the relay loads `usage.json` and, only when that file is missing, unreadable or of another format, the backup. An unusable file is set aside as `<name>.unreadable-<UTC time>`, and the relay writes one Error line `relay: usage file unreadable` with `file`, `reason` and `set_aside` for each unusable file, before the engine raises its warning. Counters continued from the backup raise `usage_restored`, whose message names the backup's `saved_at`; when both files are unusable the relay starts from zero and raises `usage_reset`; neither outcome refuses the start, and no file content appears in either message. After writing the `relay: usage file unreadable` line for a set-aside, the relay keeps only the three newest `usage.json.unreadable-*` regular files and, counted separately, the three newest `usage.json.bak.unreadable-*` regular files, removing the older ones by name and never counting or removing a directory or other non-regular entry with a matching name; the set-aside the same load made is never removed, whatever its stamp. A failed removal is logged at Warn as `relay: cannot remove set-aside usage file` naming the set-aside it could not remove, a failed listing of the data directory is logged at Warn as `relay: cannot list usage directory`, and in both cases the start continues (`REQ-relay-112`). A failed save writes one Error line `relay: cannot save usage` with `file` and `error`, and the engine keeps the change for its next minute save. A relay user absent from the adopted users and keys file is dropped at the next write, so a relay user removed and added again starts from zero.

### File Checks

A file check accepts only a regular file, opened without following a symbolic link, owned by the required account and, where the rule sets them, with the required group and mode. An owner and mode check also refuses a file whose access control list lets another principal write it. On Linux the list is the `system.posix_acl_access` attribute: a named-user or named-group entry that keeps a permission after the mask refuses the file, a file with no attribute (`ENODATA` or `ENOTSUP`) passes that part, and any other read error refuses the file with the system's description. On macOS the list is the `kauth_filesec` in the extended security information `fgetattrlist` returns for the open file's descriptor, so an ordinary account reads it: since the users and keys file holds key hashes, an allow entry of any account other than the owner refuses the file whatever right it grants, read included ([macacl](design-macacl.md)). An entry of the owner or of the well-known nobody principal never refuses, and a deny or audit entry never does. When the read fails or the owner uid cannot be mapped to its account UUID, the file is refused and the error carries the system's description.

At the user level the configuration file and the users and keys file are owned by the running account and grant group and others no permission (mode 0600); the data directory is owned by it and grants group and others no permission (mode 0700). At the system level the configuration and users and keys files must be owned by root with the relay account's group and mode 0640, and the data directory by the relay account with the relay group and mode 0700 (`REQ-relay-062`, `REQ-relay-103`). A missing data directory is created with mode 0700 by the account running the relay, then checked. A missing directory that `relay.data_dir` names is not created: the start is refused with `<dir> does not exist; relay.data_dir names it, and the <level>-level relay needs a directory there with owner <user>, group <group> and mode 0700`. Every other check is the same for the default directory and a directory `relay.data_dir` names. While the relay holds, only the owner of the configuration file is checked (root at the system level), and the group and mode rule applies once `relay.address` is set (`REQ-relay-060`, `REQ-relay-103`).

### Configuration File

YAML under the structural rules of the Broker's configuration file: one document, no anchors, aliases or merge keys. An unknown key makes the file invalid, so a misspelt limit cannot silently leave the default in force. Every key is optional for the file to be valid, but the relay serves only with `relay.address` set. The defaults are the engine's (`relayserver.DefaultConfig` and `relayserver.DefaultLimits`), formatted into the file's text and into the website's reference page.

| Key | Type and rule | Default | Applies |
|---|---|---|---|
| `relay.address` | `host` or `host:port` a Broker uses to reach the relay, port 443 when left out; read with `relayaddr.CanonicalInput` and held, reported and recorded in canonical form | none; the relay serves nothing without it | at the next start |
| `relay.tls` | `off` or `self_signed` | `self_signed` | at the next start |
| `relay.listen` | `host:port`; an empty host means every local address | with `self_signed`, `:443` when `relay.address` names no port and `:17444` when it names one; `127.0.0.1:17444` with `off` | at the next start |
| `relay.data_dir` | absolute directory path; must exist with the data directory's owner and mode | the level's data directory | at the next start |
| `relay.trusted_gateways` | list of IP addresses or prefixes; a bare address is a /32 or /128 | none | at once |
| `relay.client_address_header` | header name | `X-Forwarded-For` | at once |
| `relay.max_connections` | integer ≥ 1, open connections of every kind | 2048 | at once |
| `relay.max_unauthenticated` | integer ≥ 1 | 512 | at once |
| `relay.max_unauthenticated_per_source` | integer ≥ 1 | 16 | at once |
| `relay.max_relayed_connections` | integer ≥ 1 | 512 | at once |
| `relay.bandwidth` | integer ≥ 1, bytes per second for the whole relay | 67108864 | at once |
| `relay.handshake_timeout` | duration > 0 | 10s | at once |
| `relay.heartbeat_interval` | duration, 5s to 60s | 15s | at once |
| `relay.registration_timeout` | duration > 0 | 45s | at once |
| `relay.stream_write_timeout` | duration > 0 | 30s | at once |
| `relay.accept_timeout` | duration > 0 | 10s | at once |
| `relay.token_lifetime` | duration > 0 | 15s | at once |
| `relay.pair_timeout` | duration > 0 | 10s | at once |
| `relay.idle_timeout` | duration > 0 | 2m | at once |
| `relay.usage_log_interval` | duration, at least 1m | 15m | at once, from the next line |
| `limits.registrations` | integer ≥ 1, per relay user | 64 | at once |
| `limits.relayed_connections` | integer ≥ 1, per relay user | 32 | at once |
| `limits.control_connections` | integer ≥ 1, per relay user | four times that user's `limits.registrations` | at once |
| `limits.attempts_per_minute` | integer ≥ 1, per relay user | 600 | at once |
| `limits.dials_per_target_per_minute` | integer ≥ 1, per relay user and rendezvous id | 120 | at once |
| `limits.bandwidth` | integer ≥ 1, bytes per second per relay user | 1048576 | at once |
| `limits.link_connection_bandwidth` | integer ≥ 1, bytes per second per relayed connection of connection type `link` and direction (`REQ-relay-133`) | 1048576 | at once |
| `limits.file_connection_bandwidth` | integer ≥ 1, bytes per second per relayed connection of connection type `file` and direction (`REQ-relay-134`) | 524288 | at once |
| `limits.quota` | integer ≥ 0, payload bytes per quota period per relay user; 0 means no quota | 0 | at once |
| `limits.quota_period` | `day`, `week` or `month`, the calendar period `limits.quota` covers, all UTC: a day from 00:00, a week from Monday 00:00, a month from the first day 00:00 | `month` | at once |
| `user_limits.<user>.quota` | integer ≥ 0, override of `limits.quota` for relay user `<user>`; 0 means no quota for that user | the `limits.quota` value | at once |
| `user_limits.<user>.quota_period` | `day`, `week` or `month`, override of `limits.quota_period` for relay user `<user>` | the `limits.quota_period` value | at once |
| `user_limits.<user>.<limit>` | any other key of `limits`, for relay user `<user>` | the `limits` value | at once |
| `log.level` | `debug`, `info`, `warn` or `error` | `info` | at once |
| `update.check` | boolean | true | at once |
| `update.check_interval` | duration, at least 1h | 24h | at once |

A registered Broker holds two TCP connections at the relay: its registration event stream and a request connection that carries its keepalives and periodic probes. A relayed connection holds one connection at each end. `relay.max_connections` is therefore about twice the number of registered Brokers plus twice the number of relayed connections, the latter bounded by `relay.max_relayed_connections`.

A missing file is an error; a file that is empty or holds only comments gives every key its default. A key that is present has a value. Port 0 in `relay.listen` binds a port the system chooses. The rules that span keys make the file invalid and name both: `relay.max_unauthenticated` above `relay.max_connections`, `relay.registration_timeout` below twice `relay.heartbeat_interval`, and `relay.token_lifetime` below `relay.pair_timeout`.

`relay.tls_cert_file` and `relay.tls_key_file` are the obsolete keys. A file that sets either is valid: the relay ignores the value, logs Warn `relay: configuration key no longer used and ignored` per key with its `file`, and lists the keys in the status record's `obsolete_keys` with the warning `obsolete_keys`. Every other unknown key makes the file invalid.

The traffic quota keys `limits.quota`, `limits.quota_period`, `user_limits.<user>.quota` and `user_limits.<user>.quota_period` follow the same rules as the other keys: a quota is an integer of at least 0, a period is `day`, `week` or `month` and any other value is refused naming the key, and a per-user override replaces the global value; an explicit `user_limits.<user>.quota` of 0 overrides a global quota to no quota, which an absent override does not. The effective limits pass both the quota and its period to the engine.

The template lists every key once with one line of explanation above it. A key with a fixed default is written out with it; `relay.address`, `relay.listen`, `relay.data_dir`, `relay.trusted_gateways`, `limits.control_connections` and one `user_limits` entry are written as comments with an example. The template's comment for `limits.quota` says that a quota counts payload bytes the relay user sends in the calendar period, the day from 00:00, the week from Monday and the month from the first day, all UTC; the template names `limits.quota`, `limits.quota_period`, `user_limits.<user>.quota` and `user_limits.<user>.quota_period` as `quota: 0`, `quota_period: month`, and the two commented entries of the `user_limits` example. The obsolete keys do not appear. Its opening comment says that the relay serves nothing until `relay.address` is set, and that it listens with a self-signed certificate on port 443 when `relay.address` names no port and on port 17444 when it names one, unless `relay.tls` or `relay.listen` says otherwise. The website's relay configuration reference page repeats the table, and a test in `internal/relay` compares the two ([ADR-reference-pages-checked-by-tests](../../adr/adr-reference-pages-checked-by-tests.md)).

### The Self-Signed Certificate

In `self_signed` mode the relay keeps one key pair and certificate at `<data dir>/tls/key.pem` and `<data dir>/tls/cert.pem`, mode 0600. At start, and once every 24 hours while it runs, it loads them; when they are missing or do not parse, the key does not match the certificate, the certificate does not name the host of `relay.address`, or the certificate expires within 30 days, it generates a new pair and logs Info `relay: self-signed certificate generated` with `not_after` in RFC 3339 UTC. A handshake that starts after a new pair is loaded uses it; `Config.TLS` in the engine carries only `GetCertificate`, which returns the pair current at that moment. The status record's `self_signed_not_after` follows the pair in use. A failed daily check logs Error with the path and leaves the current pair in use. No fingerprint is logged or written. With `off`, the relay reads and writes nothing under `tls/` and the engine receives no TLS configuration.

### Users and Keys File

```yaml
# Relay users and the hashes of their API keys. Managed by `peers-relay`;
# edit by hand only for changes that issue no key.
users:
  alice:
    disabled: false
    note: "home lab"
    keys:
      - id: 7k2m9x4q
        hash: "sha256:3f1c9e…"          # 64 lowercase hex digits
        note: laptop
        created: 2026-12-03T10:00:00Z
      - id: 8n3n0y5r
        hash: "sha256:9a0b1c…"
        created: 2026-12-04T11:00:00Z
        revoked: 2026-12-05T09:00:00Z
```

- A user name matches `[a-z0-9][a-z0-9_-]{0,31}`, so it is usable as the `<user>` segment of `user_limits.<user>.<limit>`. Names are unique.
- `disabled` defaults to false; `note` is optional single-line text of at most 200 characters with no control characters, for a user and for a key.
- A relay API key is `prk_` followed by 52 lowercase Crockford Base32 characters encoding 256 bits from the operating system's random source. Only `peers-relay key issue` creates keys; no command accepts a key chosen by a person.
- `hash` is `sha256:` and the lowercase hexadecimal SHA-256 of the whole key text, `prk_` included ([ADR-relay-api-key-plain-hash](../../adr/adr-relay-api-key-plain-hash.md)). The file never holds a key (`REQ-relay-023`).
- `id` is 8 random lowercase Crockford Base32 characters, unique in the file; it names a key in listings, in `revoke` and in the connection log. Key hashes are unique in the file.
- `created` is the issue time in RFC 3339 UTC.
- `revoked` is the time the key was revoked, in RFC 3339 UTC; a revoked key keeps its entry, so the relay can tell it from a key it never issued, and removing a user removes its keys, revoked or not, which are then unknown.
- The file follows the structural rules of the configuration file: one document, no anchors, aliases or merge keys. The top level holds only `users`; a user holds only `disabled`, `note` and `keys`; a key holds `id` and `hash`, which are required, and optionally `note`, `created` and `revoked`. Any other key makes the file invalid, so a misspelt `disabled` cannot leave a user enabled.

A file that does not parse or validate (no `users` mapping, a bad name, a duplicate id or hash, a malformed hash, an unknown key) is not adopted. An empty file is invalid, not an empty set of users.

### `peers-relay`

Each command edits the users and keys file of one level and talks to no process: run as root or as the relay account it acts on the system-level file, which only root can change; run as any other account on that account's user-level file (`REQ-relay-064`). No command takes a level parameter. The commands appear in the `Relay:` help group. The running relay picks the change up by watching the file.

`key issue`, `key revoke`, `user disable`, `user enable`, `user remove` and `user add --issue-key` also read the level's status record file and wait until the running relay has adopted the written content, so the change is in effect when the command returns (`REQ-relay-039`). The wait ends as adopted when `users_digest` equals the written digest, or equals the digest of the users file on disk while that file holds the change: an issued key's hash present and not revoked, a revoked key id marked revoked or absent, a user present and disabled or enabled, a user absent, or a new user and its key present. A missing record, a record whose pid is no longer alive, or a record that carries the warning `address_not_set` ends it as no relay running. The wait is bounded by 10 seconds; when it is not confirmed, the command's context ends, or the status record cannot be read, the lines before the adoption line still go to standard output and the command exits 1 with the failure text below, using `the relay did not adopt the file: <users_error>` as the reason when the record carries `users_error`. A confirmed wait prints one more line: that the running relay adopted the change and what holds now, or that no relay runs and the change takes effect when one starts. `key issue` and `user add --issue-key` are the only commands whose output contains a key, and standard error never holds one.

A key given a file is written before the users file is replaced: the key is generated in memory, written with a newline to a new file created with `O_CREAT|O_EXCL|O_NOFOLLOW` and mode 0600, synced, and only then is the users file replaced. A failed replacement that leaves the users file unchanged removes the key file. When the rename succeeded and only the directory sync failed, the users file holds the key's hash, so the key is kept: the file stays, or without `--key-file` the key is printed as usual, the id is reported, and the command then fails with `<path> was changed, but its directory <directory> could not be synced: <cause>` and exits 1. An existing path fails with `cannot write the relay API key to <path>: the file exists; no key was issued`; any other failure to create or write it fails with `cannot write the relay API key to <path>: <cause>; no key was issued`.

`key issue` and `user add --issue-key` then print a hint that tells how a Broker connects to this relay with the key: a `peers relay add` command built from the `relay.address` in canonical form, with its port, and `relay.tls` that `ReadConnectSettings` reads from the configuration file of the same level, or one line saying the address is not set or the file cannot be read. The file is read after the key or the `Wrote …` line is printed and before the adoption wait, so it can neither lose nor delay the key, and it never fails the command. The website's command line reference gives every form.

| Command | Effect |
|---|---|
| `peers-relay user add <user> [--note <text>] [--issue-key [--key-note <text>] [--key-file <path>]]` | create an enabled user, optionally with one issued key |
| `peers-relay user list [--json]` | list users: NAME, STATE (`enabled` or `disabled`), KEYS (the number of keys that are not revoked), REGISTRATIONS, CONNECTIONS, SENT, QUOTA, NOTE |
| `peers-relay user disable <user>` | set `disabled: true` |
| `peers-relay user enable <user>` | set `disabled: false` |
| `peers-relay user remove <user>` | delete the user and its keys |
| `peers-relay key issue <user> [--note <text>] [--key-file <path>]` | generate a key, store its hash and print the key once, or write it to a file |
| `peers-relay key list [<user>] [--json]` | list keys: ID, USER, STATE (`active` or `revoked <RFC 3339 UTC>`), NOTE, CREATED |
| `peers-relay key revoke <key id>` | mark the key revoked |

`peers-relay user list` reads each relay user's usage from the status record of a running relay whose `pid` is alive, or, when no relay runs or the record is missing, from the usage file in the directory its configuration file names through `relay.data_dir`, or the level's data directory when the key is unset; it never writes or renames either file and reads them with the checks of the status record and usage readers. While the relay runs, REGISTRATIONS, CONNECTIONS and SENT come from the user's `usage` record, and a relay user the record does not list shows `-` in all three; while it does not run, REGISTRATIONS and CONNECTIONS are `-`, SENT comes from the usage file, and a relay user the file does not hold or a relay with no saved usage shows `0 B`. While the relay runs and the user has a traffic quota, QUOTA shows `<used> / <quota>` using the commands' byte formatting and otherwise `-`; while the relay does not run the saved usage does not carry the limit, so QUOTA is `-`. The first line names the users file and, while the relay does not run, whether the usage was saved at an RFC 3339 UTC time, no usage was saved yet, or the usage is not shown and why; an unreadable status record, usage file or configuration file, or an invalid `relay.data_dir`, leaves the usage columns `-` and does not fail the command. `peers-relay status` shows `bytes forwarded:` and `memory:` lines and a `Usage` section for a running relay whose QUOTA column shows `<used> / <quota>` for a user with a quota and `-` otherwise.

With `--json`, `peers-relay user list` writes `level`, `users_file`, `usage` and `users` (REQ-relay-113). `usage` gives `source` (`running`, `saved`, `none_saved` or `unavailable`) and, for `saved`, `saved_at`, and, for `unavailable`, `reason`. `users` lists each relay user sorted by name, giving `name`, `state` (`enabled` or `disabled`), `keys`, `note`, `registrations`, `relayed_connections` and `bytes_sent`; while the source is the running relay and the user has a traffic quota, an entry also gives `quota` (bytes per period), `quota_used` and `quota_resets_at` in RFC 3339 UTC, omitted otherwise and in every document whose source is not the running relay. A count the source does not give is left out rather than written as 0, except that while the relay does not run a user absent from saved usage gives `bytes_sent` 0 and leaves out `registrations` and `relayed_connections`. With `--json`, `peers-relay key list` writes `level`, `users_file`, `user` when an argument names one, and `keys`, each giving `id`, `user`, `state` (`active` or `revoked`), `revoked_at` when the key is revoked, `note` and `created_at`, the times in RFC 3339 UTC (REQ-relay-114). Neither document carries a relay API key or a key hash.

Output of a changing command, on standard output:

```text
Created relay user alice in the system-level relay's users file /etc/peers/relay-users.yaml.
```

```text
Issued relay API key 7k2m9x4q to relay user alice in the system-level relay's users file /etc/peers/relay-users.yaml.
prk_…
This key is not shown again. To connect a Broker that speaks relay protocol version 2, run on its host:
  peers relay add hub --address hub.example.com:17444 --key-file - --trust-self-signed
and paste the key when it asks.
The relay's certificate is self-signed; --trust-self-signed accepts it.
The running system-level relay (pid 1234) has adopted the key; it is in effect now.
```

```text
Revoked relay API key 7k2m9x4q of relay user alice in the system-level relay's users file /etc/peers/relay-users.yaml.
The running system-level relay (pid 1234) has adopted the revocation; the key is refused now.
```

When the wait is not confirmed, the lines before the adoption line are still printed and the command exits 1 with one of the following, where `<relay>` is `the running <level>-level relay (pid <pid>)`, or `the running <level>-level relay` when no record was read, and `<reason>` is the record's `users_error` as `the relay did not adopt the file: <users_error>` when the bound passes and the record carries it:

- issue, and `user add --issue-key`: `cannot confirm that <relay> adopted relay API key <id>: <reason>; a Broker that presents the key before the relay adopts it stops using the relay until its configuration changes or it restarts`;
- revoke: `cannot confirm that <relay> adopted the revocation of relay API key <id>: <reason>; Brokers using the key may keep working until the relay adopts the file`;
- disable: `cannot confirm that <relay> adopted the disabling of relay user <user>: <reason>; Brokers using the user's keys may keep working until the relay adopts the file`;
- enable: `cannot confirm that <relay> adopted the enabling of relay user <user>: <reason>; the user's keys stay refused until the relay adopts the file`;
- remove: `cannot confirm that <relay> adopted the removal of relay user <user>: <reason>; Brokers using the user's keys may keep working until the relay adopts the file`.

A command that finds nothing to change (`disable` of a disabled user, `enable` of an enabled one, a key already revoked) says so and that the file was not changed, and does not wait. Listings start with one line naming the level and the file. Exit status is 0 on success, 1 on any failure and 2 on a usage error. Failures, each naming the file:

- the file does not exist: `no <level>-level relay is installed for this account: <path> does not exist; install one with [sudo ]peers-relay install`;
- the account cannot write the file (changing commands) or read it (listings): `cannot change <path>: permission denied` for a changing command and `cannot read <path>: permission denied` for a listing, with nothing changed (`REQ-relay-042`);
- the file is a symbolic link: `cannot change <path>: the file is a symbolic link to <target>; peers-relay replaces only a regular file`;
- the replacement cannot keep the file's owner, group or mode: `cannot change <path>: cannot give the new file the owner <owner>, group <group> and mode <mode> of the file it replaces: <cause>`;
- the replacement cannot create its temporary file: `cannot change <path>: cannot create a file in <directory>: <cause>`;
- another writer kept replacing the file after three reopenings: `cannot change <path>: another writer kept replacing it; try again`;
- the file does not parse or validate: the parse error with its line;
- an unknown user or key id, a user name that already exists, or a name or note that breaks the rules of the users and keys file.

#### Configuration Commands

`peers-relay config list`, `peers-relay config get <key>` and `peers-relay config set <key> <value>` read and change the relay's configuration file of the level ([ADR-program-names](../../adr/adr-program-names.md), `REQ-relay-115` through `REQ-relay-117`). `list` and `get` need read permission on the file and fail naming it without it; `set` needs write permission, which at the system level is root's alone. `set` validates the whole resulting configuration with the relay's loader before writing, writes through a temporary file and `rename` with the file's owner, group and mode kept (`REQ-relay-103`), and edits the YAML node so that the file's comments and the order of its keys are kept. When the change alters the effective listen address, the command probes it by binding and closing it as the installation's probe does, and refuses an address that cannot be bound with the installation's wording, leaving the file unchanged. A key that applies only at the next start is reported as such and does not wait; a key that applies while the relay runs is followed by a wait, bounded by `AdoptionBound`, for the running relay's `config_digest` to match the written content, and the command exits 1 with the wording the user and key commands use when it is not confirmed. No relay running, or a relay that is not serving, ends the wait at once. An address `list` or `get` shows is written in canonical form with its port. A missing file fails with a hint to `peers-relay install`. `list` and `get` take `--json`, whose document gives `entries` sorted by `key`, each entry giving `key`, `type` and `value`, a secret carrying `set` instead of `value`, the shape `peers-broker config list` writes (`REQ-broker-config-145`, `REQ-relay-115`).

### Status Record File

The relay reports to local commands through this file, read by `peers-relay status`, by the readiness wait of `peers-relay install|start|restart` and by `peers update`. It is one JSON object:

| Field | Type | Meaning |
|---|---|---|
| `pid` | integer | the relay's process id |
| `version` | string | the version of peers the process runs |
| `available_version` | string | the newer official release the version check found; empty when none or when the check is off |
| `level` | string | `user` or `system` |
| `started_at`, `updated_at` | string, RFC 3339 UTC | when the process started; when this record was written |
| `listen` | string | the bound listen address |
| `data_dir` | string | the data directory in use; only while serving |
| `address` | string | the canonical `relay.address` in force |
| `tls` | string | `off` or `self_signed` |
| `self_signed_not_after` | string, RFC 3339 UTC | the expiry of the certificate in use; only in `self_signed` mode |
| `protocol_versions` | array of integers | `[2]` |
| `users`, `keys` | integer | relay users, and relay API keys that are not revoked, in the adopted users and keys file |
| `users_digest` | string | the digest of the adopted users and keys file: `sha256:` and the lowercase hexadecimal SHA-256 of its bytes |
| `config_digest` | string | the digest of the adopted configuration file, in the form `users_digest` uses |
| `users_watch` | string | `ok`, or `failed: <reason>` while the relay cannot watch the file and reads it every 2 seconds |
| `users_watch_failed_since` | string, RFC 3339 UTC | when the watch failed; only while it fails |
| `users_checked_at` | string, RFC 3339 UTC | the last comparison of the file's digest |
| `users_error` | string | why the users and keys file on disk is not adopted; absent while it is |
| `config_error` | string | why the configuration file on disk is not adopted; absent while it is |
| `pending_restart` | array of strings | the keys whose changed value applies at the next start |
| `obsolete_keys` | array of strings | the obsolete keys the adopted configuration file sets; empty when none |
| `connections`, `unauthenticated`, `evictions` | integer | open connections, unauthenticated connections, evictions that made room for a connection |
| `registrations` | integer | relay registrations held |
| `pending_dials` | integer | dials waiting for a target's answer |
| `relayed_connections` | integer | relayed connections joined and open |
| `max_relayed_connections` | integer | the relay-wide limit on relayed connections in force |
| `throttled_connections` | integer | relayed connections waiting for a relay user's bandwidth now |
| `relay_throttled_connections` | integer | relayed connections waiting for the relay-wide bandwidth now |
| `bytes_forwarded` | integer | payload bytes forwarded since the process started |
| `memory` | object | the memory the connection caps need and the memory available to the relay, with the members below |
| `usage` | array of objects | one record per relay user of the adopted users file, with the members below |
| `warnings` | array of objects | each warning's `code` and `message`, the engine's followed by the program's |

It carries no key, key id, key hash, token, rendezvous id or fingerprint; relay user names appear in `usage`, and in `config_error` when it names a `user_limits.<user>` key. The serving relay writes it once its listener is bound, whenever a field other than `updated_at` changes but at most once per second and at least every 10 seconds; the holding relay writes it once the lock is taken, on the same cadence. Each write goes to a temporary file in the same directory, is synced and renamed over the record. The relay removes it on an orderly exit. Every field of the table is written even at zero, except the conditional ones (`data_dir`, `self_signed_not_after`, `users_watch_failed_since`, `users_error`, `config_error`). A reader counts the relay as running version V exactly when `pid` is the main process id the service manager reports for the relay service, that process is alive (`procsig.Alive`), and `version` is V; a record whose `updated_at` is more than 30 seconds old is stale. Readers ignore unknown fields, and fields are only added.

`memory` holds `available` (bytes, 0 when unknown), `source` (`cgroup`, `system` or `unknown`), `required` (bytes), `share` (the percentage of `available` the caps may need, 50) and `per_relayed_connection` (bytes, the stated memory of the running mode). `usage` lists every relay user of the adopted users and keys file, sorted by name, one record with `user`, `registrations`, `relayed_connections`, `control_connections`, `bytes_sent`, `relayed_connections_opened`, `throttled_ms` and `since`, and `quota`, `quota_used` and `quota_resets_at` only for a relay user with a traffic quota. Its byte and time counters do not by themselves cause a write: they refresh at the record's writes for other fields and at the 10-second writes, while a change of `registrations`, `relayed_connections`, `control_connections` or the quota limit is a change of a field and causes a write, at most once per second.

The `warnings` list carries four codes of these fields. `memory_caps` carries the memory check's message (Memory Check). `connection_caps` says `relay.max_relayed_connections and relay.max_unauthenticated may together exceed relay.max_connections: relayed connections may be refused relay_full with limit max_connections before relay.max_relayed_connections is reached`. `usage_restored` says `usage counters continued from the backup saved at <saved_at>: the saved usage could not be read (<reason>)`, and `usage_reset` says `usage counters restarted from zero: the saved usage could not be loaded (<reason>)`.

`ReadStatus` opens the record without following a symbolic link, accepts only a regular file owned by the account running the command, or by the relay account for a record at the system path, granting group and others no write permission and no larger than 16 MiB, then decodes it; unknown fields are ignored and missing ones read as zero. A missing file returns an error for which `errors.Is(err, fs.ErrNotExist)` holds. A refused check or a decode failure returns an error naming the path and the condition and never quoting the content. `ReadV1SystemStatus` reads a record at the version 1 system path with the same checks, except that the required owner is root whatever account runs the command, because a relay holding as root writes it.

The fields the record shares with the version 1 record keep their names and JSON types (`pid`, `version`, `available_version`, `level`, `started_at`, `updated_at`, `listen`, `users`, `keys`, `users_digest`, `registrations`, `relayed_connections`, `throttled_connections`), so a version 1 reader decodes a version 2 record.

### Connection Log

Written to the relay service's run log through the same handler the Broker uses, one record per engine event, with the message the event names:

| Message | Fields |
|---|---|
| `relay: relayed connection closed` | `dial_id`, `dialer_user`, `dialer_key_id`, `target_user`, `target_key_id`, `rendezvous_id`, `dialer_client`, `target_client`, `dialer_protocol`, `target_protocol`, `bytes_from_dialer`, `bytes_from_target`, `duration`, `throttled`, `close_reason` |
| `relay: dial failed` | `dial_id`, `dialer_user`, `dialer_key_id`, `target_user`, `rendezvous_id`, `dialer_client`, `duration`, `close_reason`, `decline_reason` |
| `relay: registration closed` | `registration_id`, `user`, `key_id`, `rendezvous_id`, `client`, `duration`, `dials_notified`, `close_reason` |
| `relay: request refused` | `user`, `key_id`, `endpoint`, `code`, `limit`, `cause`, `rendezvous_id`, `client` |
| `relay: request refusals suppressed` | `user`, `count` |
| `relay: unauthenticated connections` | `source` (a prefix, or `other` with `sources`), `count`, and one count per reason field that is not zero: `evicted`, `refused_at_accept`, `deadline`, `peer_closed`, `source_limit`, `relay_full`, `tls_alert`, `tls_relay_v1`, `tls_failed`, `not_http`, `bad_request`, `key_missing`, `key_unknown`, `token_invalid`, `untrusted_forwarding` |
| `relay: usage` | `user`, `bytes_sent`, `bytes_sent_total`, `relayed_connections`, `relayed_connections_opened`, `registrations`, `throttled`, and `quota_used` for a relay user with a traffic quota |
| `relay: relay usage` | `bytes_forwarded`, `bytes_forwarded_total`, `relayed_connections`, `relayed_connections_opened`, `throttled_connections` |
| `relay: quota used up` | `user`, `quota`, `resets_at` |

The engine applies the bounds and emits the pending counts at shutdown; the sink adds no bound and writes nothing the event does not carry. An event type it does not know is ignored. Durations are Go duration strings and times RFC 3339 UTC. The log never contains a relay API key, a key hash, a relay token, a nonce or any byte a relayed connection carries (`REQ-relay-027`, `REQ-relay-044`).

The program writes its own lines. A raised warning is written at Warn `relay: warning` with `code` and `message`, and a cleared one at Info `relay: warning cleared` with `code`; the obsolete keys are written only through their per-key lines `relay: configuration key no longer used and ignored`; `config_not_adopted` and `users_not_adopted` are written through their own Error lines instead of a warning line. An adopted configuration writes one Info `relay: configuration changed` line with `file` and a `changes` array naming each changed key with its old and new value, an unset value as `-`, a secret value shown only as changed, and an adopted users and keys file writes one Info `relay: users changed` line with `path` and a `changes` array naming the users added, removed, disabled and enabled and the keys issued and revoked by id, a key absent from the adopted file counting as revoked; neither line carries an operator, a key, a key hash or a token. The watches write `relay: users file watch failed; reading the file every 2 seconds`, `relay: users file watch reported a permission error; keeping the watch`, `relay: users file watch restored`, `relay: users file change found by the digest check`, `relay: users and keys file not adopted; keeping the previous file`, `relay: configuration file watch failed; reading the file every 2 seconds`, `relay: configuration file watch reported a permission error; keeping the watch`, `relay: configuration file watch restored`, `relay: configuration file change found by the digest check`, `relay: configuration file not adopted`, `relay: configuration change applies at the next start`, and the certificate daily check writes `relay: cannot check the self-signed certificate`.

### Holding

A relay reads and parses its configuration file before it validates its keys. A file that cannot be read, fails the owner check or does not parse refuses the start; "parses" means one YAML document whose top level is a mapping, with no anchors, aliases or merge keys, and unknown keys and type errors are validation errors, not parse errors. When the parsed file sets no `relay.address`, the relay holds whenever the file parses: neither the validation of the other keys nor the group or mode of the file stops it.

While it holds, the relay checks only the configuration file, and of it the owner only; a failed owner check refuses the start. At the user level a failure of the full group and mode rule is reported in the warning instead. At the system level the warning reports nothing for a file the installation adopts, root's with mode 0600, or for one that already satisfies the full rule, root with the relay group and mode 0640, and reports any other state as the message section below describes. It takes the lock, writes the status record described above with `pid`, `version`, `level`, `started_at`, `updated_at`, `protocol_versions` `[2]`, `obsolete_keys` when the file sets one, and `warnings`, logs once at Warn `relay: warning` with `code` `address_not_set`, keeps the record fresh at least every 10 seconds, and runs until stopped; on stop it removes the record and releases the lock. It reads no users file, creates no data directory, key or certificate, starts no watcher and no version check, binds nothing and serves nothing. As effective user id 0 it uses the version 1 system lock and status paths.

The `address_not_set` message is:

```text
relay.address is not set in <path>, so the relay serves nothing: set it to the host:port Brokers use to reach this relay and correct the keys the relay would refuse once it is set (<error>; <error>) and the group or mode of <path> (<check text>), update the Brokers that use this relay to this release, then run <sudo >peers-relay install
```

The two correction items are left out when they do not apply. Each `<error>` is the text a start with `relay.address` set would give for a key, naming the key, or both keys for a cross-key rule, and the reason; the errors are collected in file order. `<check text>` is the text of the failed group or mode check, naming the file, its owner, group and mode and the required ones. At the user level the check is the 0600 mode rule, so the item appears when the file does not satisfy it. At the system level the check accepts root's with mode 0600, the state the installation adopts, and root with the relay group and mode 0640; the item appears only for another state and names the file's owner, group and mode and the state to reach. When the relay group exists that state is the full rule's root, relay group and mode 0640. When it does not, it is root's with mode 0600, which the installation then adopts and gives the relay group and mode 0640, and the relay group is named only as what the installation creates and gives the file. `<sudo >` is `sudo ` at the system level and empty at the user level. The warning also names every key that fails validation, whatever its kind.

`WaitAdopted` treats a record that names a live process and carries the warning `address_not_set` as no relay running, so a `peers-relay` change made while the relay holds reports that it takes effect when the relay starts and does not wait.

## Dependencies

| Dependency | Use |
|---|---|
| [relayserver](design-relayserver.md) | the relay engine: listener, admission, protocol, limits, forwarding, usage and events |
| [relayproto](design-relayproto.md) | the protocol's body shapes and form checks, used by the program's tests |
| [relayaddr](design-relayaddr.md) | the canonical form of `relay.address` |
| [macacl](design-macacl.md) | judging the macOS access control list of the relay's files |
| `relayusers` | the users and keys file: loading, the key set, atomic replacement and the template |
| `internal/update` | the version check `Checker` the Broker also uses |
| `internal/runlog` | the run log handler and level parsing the Broker also uses |
| `internal/procsig` | `Alive` in `ReadStatus`'s caller rule and in `WaitAdopted` |
| `internal/accountdb` | looking up the relay account's user id and the relay group |
| fsnotify ([REF-fsnotify](../../references.md)) | watching the configuration file and the users and keys file |
| the YAML library the Broker's configuration uses | parsing and rewriting the files through the node tree |

`relay` imports the engine `pkg/relay` under the name `relayserver`: both packages are named `relay`, and both declare `Config`, `UserUsage` and `Warning`.

`relay` imports neither `relayserver`'s wire protocol nor the Broker's packages (`broker`, `link`, `pairing`, `config`, `directory`, `topic`, `relayclient`, `mcpserver`), and only `cmd/peers` imports `relay`: it runs the relay and injects the account names and the paths, templates, address check and status readers into the service module, which does not import `relay` and receives the account names through `RelayHooks.Account`. `update`, which `relay` imports for the version checker, brings `service` and `config` into the relay's build; the relay calls neither and reads no Broker file or configuration key. `relay` reaches `relayserver` and `relayproto` along the module graph, and a relay therefore runs on a host with no Broker.

## UML Diagrams

The state diagram below is the life of the program. Loading reads and checks the configuration file; from there a file that parses and sets no `relay.address` enters holding, a file that parses and sets it enters serving, and a file that fails a check never leaves loading. Serving ends in stopping on the run's context; holding ends in stopping the same way, and stopping removes the status record before it releases the lock.

```mermaid
stateDiagram-v2
    [*] --> Loading: Run starts
    Loading --> Holding: the file parses and sets no relay.address
    Loading --> Serving: the file parses, sets relay.address, and every check passes
    Loading --> [*]: the file cannot be read, does not parse, or is refused
    Holding --> Stopping: the run's context ends
    Serving --> Stopping: the run's context ends
    Stopping --> [*]: the record is removed and the lock released
```

The sequence below is the start of a serving relay. The owner and mode checks and the lock come before any file content is trusted; the users file, the dialer tag key and the certificate are loaded before the listener is bound, and the engine is created and given the users before the first status record is written.

```mermaid
sequenceDiagram
    participant C as cmd/peers
    participant P as relay program
    participant F as files on disk
    participant E as relayserver engine
    C->>P: Run(ctx, Options)
    P->>F: open the configuration file without following a symbolic link, check its owner, read and parse
    alt no relay.address
        P->>F: take the lock, write the status record with warnings
    else relay.address set
        P->>F: validate the file, then check group and mode of both files and the data directory
        P->>F: take the lock, load the users and keys file, load or create dialer-tag.key
        P->>F: load or generate the self-signed pair (self_signed mode)
        P->>P: bind relay.listen
        P->>E: New(config, deps with the user source, limit source and event sink)
        P->>E: SetUsers(source), then record users_digest
        P->>F: write the status record
        P->>E: Serve(listener)
        P->>P: start the users watch, the configuration watch, the version check and the daily certificate check
    end
```

## Core Data Structures

The program keeps four pieces of state besides the engine's: the adopted configuration, the adopted users file, the status writer's inputs and the program's warnings.

- The adopted configuration is one immutable value under an atomic pointer. It carries the canonical address, the deployment mode, the effective listen address, the limit values, the log level, the update settings and the obsolete keys the file sets. `configLimitSource` reads the current value, so a limit change applies to the engine's next check. Every limit of `user_limits.<user>` overrides the `limits` value for that user, and an unset `limits.control_connections` is zero, which the engine reads as four times that user's `registrations`.
- The adopted users file is one immutable value under an atomic pointer, holding users, their keys and the content digest. `relayUserSource` maps a key hash to the user, key id and state, and answers `HasUser` for every user in the file, whatever the state of its keys. An adoption builds a new source and passes it to the engine's `SetUsers`.
- The status writer reads the engine's `Snapshot`, the program's counters and errors, the adopted configuration and the warnings, and writes the record on a 1-second tick when something other than the time changed and at least every 10 seconds.
- The program's warnings are ordered `address_not_set`, `plain_http_exposed`, `obsolete_keys`, `config_not_adopted`, `users_not_adopted`, `users_watch_failed`, after the engine's warnings. Each warning the program raises is logged once, and each cleared warning is logged once as cleared, so a state change is not re-logged on every record.
- The data directory holds the generated files: `tls/key.pem` and `tls/cert.pem` in `self_signed` mode, and `dialer-tag.key`.

### State at a Glance

| State | What it means | What is happening (relay program) | Mental image |
|---|---|---|---|
| Loading | The configuration file is being read and checked | Opening the file without following a symbolic link, checking its owner, parsing and validating it, and deciding hold or serve | The operator's checklist before the switchboard is powered |
| Holding | The configuration sets no `relay.address` | Holding the lock, keeping a status record that names the address and what would stop the relay, serving nothing | A switchboard in the rack with no line attached |
| Serving | The relay serves relay protocol version 2 | Listening, running the engine and the watches, and keeping the status record and the connection log current | The switchboard answering calls and metering them |
| Stopping | The run's context has ended | Shutting the engine down within the stop bound, stopping the watches, removing the record and releasing the lock | The operator pulling the power in order |

## Core Algorithms and Flows

### Worked Example

`alice`, an ordinary account, runs `peers-relay install`. The installer creates `~/.peers/relay.yaml` from the template and `~/.peers/relay-users.yaml`, finds that the configuration sets no `relay.address`, registers the service definition disabled, and prints that the relay service was not started and that `relay.address` must be set. She sets `relay.address: relay.example.test:17444` in the file and runs `peers-relay start`. She creates relay user `bob` and issues key `k1` with `peers-relay user add bob --issue-key`; the command finds no running relay and states that the change takes effect when one starts.

| Step | Event | Program state after the step |
|---|---|---|
| 1 | `Run` starts. It opens the configuration file, checks its owner, parses it, validates it, and finds `relay.address` set and canonical. | loaded: address `relay.example.test:17444`, mode `self_signed`, listen derived `:17444`. |
| 2 | It checks the group and mode of the two files and the owner and mode of the data directory, takes the lock, loads the users file with one user and one key, and loads or creates `dialer-tag.key`. | lock held; users adopted content: one user, one unrevoked key; tag key present. |
| 3 | In `self_signed` mode it finds no pair under `tls/`, generates one naming `relay.example.test`, and logs `relay: self-signed certificate generated`. | certificate and key at `<data dir>/tls/`; `self_signed_not_after` set. |
| 4 | It binds `:17444`, creates the engine with the limits from the file and the user source from the users file, calls `SetUsers` and records `users_digest`, then writes the first status record. | serving: `listen` is the bound address, `users` 1, `keys` 1, `registrations` 0. |
| 5 | Broker B, configured with `k1` and set to register, opens a registration stream. The engine refuses nothing: `bob` holds one registration. | `registrations` 1; the record's bytes and connection counters stay otherwise unchanged. |
| 6 | The operator revokes `k1` with `peers-relay key revoke`. The users watch reads the file, the program adopts the new source, the engine closes the registration, and the command sees the new digest. | `keys` 0; `registrations` 0. |

### Adopting the Users and Keys File

One function adopts a users file's content, at start and by the users watch. It builds a new user source from `(File).KeySet()`, calls the engine's `SetUsers` with it, records the content's digest as `users_digest`, and then calls the `finish` the engine returned. `SetUsers` installs the source before it returns: a request that arrives after the adoption authenticates against it. `finish` ends what depends on a key that is no longer valid: registrations, dials, and relayed connections either of whose data connections used a key that was revoked or whose user was removed or disabled. A file that fails to load or fails its check never reaches `SetUsers`, and the previous content stays in force. At start the startup read counts as a digest comparison, so the first record already carries `users_checked_at`.

### Reloading the Configuration

The configuration file's directory is watched. The file is read 100 ms after the last change event naming it, checked for owner and mode, and validated whole. A valid file is adopted: the values that apply at once reach the engine through `Reconfigure`, which receives `Address`, `Mode` and `TLS` as the engine was started with them, because a change of address, mode or data directory applies only at the next start; the limit source reads the new value; the log level and the update check take their new values; `config_error` is cleared; each changed next-start key is logged at Info `relay: configuration change applies at the next start` with `key` and `file` and listed in `pending_restart`; the adopted content's digest is recorded in `config_digest`; and the obsolete-key lines are written again. A `Reconfigure` error, which validation makes unreachable, is logged at Error and leaves the previous values in force. An invalid file is not adopted: the previous values stay, Error `relay: configuration file not adopted` carries `file` and `error`, and `config_error` holds the error until a valid file is adopted.

Once a minute the file is also read and its digest compared with the adopted content's digest. A difference the watch did not report is adopted the same way and logged at Warn `relay: configuration file change found by the digest check`. When the watch fails, Warn `relay: configuration file watch failed; reading the file every 2 seconds` carries `error`, the file is read and compared every 2 seconds, and setting up the watch is retried every minute, with Info `relay: configuration file watch restored` when it succeeds. A failed setup and a closed event or error channel fail the watch; a permission error the watcher reports while running, such as one for a file in the watched directory that the account cannot open, does not: it is logged at Warn `relay: configuration file watch reported a permission error; keeping the watch` with `file` and `error` and schedules the same debounced reread as an event. The backend stops tracking a file it could not open, reports no event for it afterwards, and adding the watched directory again does not scan it again, so the debounced reread adds the configuration file itself, and an event naming the file schedules the same add; when that add fails, the watch fails instead of staying silently in place. Events keep driving adoption and the digest comparison keeps its role. The configuration watch has no status field of its own. Wherever the watch or the start changes a state that the status record exposes and logs a line for it, the line is written before the state is recorded, so a reader that sees the new state finds its line. At start this covers the obsolete-key lines, which are written before the first record carries `obsolete_keys`, in the holding state too, once per start; the configuration watch's first adoption of the content read at start does not write them again, and only an adoption after the file changed writes them once more.

The users and keys file is watched the same way: 100 ms after the last event, a read, an owner and mode check and a load; a valid file is adopted, an invalid one keeps the previous content and sets `users_error`; a once-a-minute digest comparison catches a change the watch did not report; a failed watch logs once, reads every 2 seconds and retries every minute. The same errors fail it as fail the configuration watch, and a permission error the watcher reports while running is logged at Warn `relay: users file watch reported a permission error; keeping the watch` with `path` and `error` and schedules the same debounced reread as an event; that reread adds the users file itself, as the configuration watch's does, an event naming the file schedules the same add, and a failed add fails the watch. In a `peers_testenv` build, `PEERS_TEST_RELAY_USERS_WATCH=silent` makes the watch report success and deliver no event, and `PEERS_TEST_RELAY_USERS_WATCH=fail` makes every attempt to set it up fail, so end-to-end tests exercise the digest comparison and the 2-second reading; a release build has no such variable. The same build reads `PEERS_TEST_RELAY_TIME_DIVISOR`, an integer of at least 2 that divides the engine's real-time waits: the registration heartbeat and the value it advertises, the per-minute tasks, the usage interval, the data-connection ping interval, frame timeout and write timeout, and the control-frame window, with the durations it leaves undivided listed in `design-relayserver.md`. An unset, empty, non-integer or below-2 value divides nothing, so a `peers_testenv` build without it behaves as a release build; a release build has no such variable, and the relay program's own file watches and version check are never divided.

### The Version Check

The version check runs `internal/update`'s `Checker` with `update.check` and `update.check_interval`. Its result fills `available_version` in the status record; a failed check is logged and changes nothing else (`REQ-update-032`).

#### Memory Check

The relay computes the memory its connection caps need after the usage file is loaded and before the listener is bound, and again whenever an adopted configuration changes `relay.max_relayed_connections` or `relay.max_connections`, reading the available memory again each time:

```text
required = relay.max_relayed_connections × PerRelayedConnection(mode)
         + max(0, relay.max_connections − 2 × relay.max_relayed_connections) × PerOtherConnection(mode)
```

The figures are `relayserver.PerRelayedConnection` and `PerOtherConnection`: 160 KiB per relayed connection and 32 KiB per other connection with `relay.tls: off`, 240 KiB and 64 KiB with `relay.tls: self_signed`. The engine's benchmark `BenchmarkMemoryPerRelayedConnection` holds them. With the default caps of 512 relayed connections and 2048 connections the total is 112 MiB in `off` mode and 184 MiB in `self_signed` mode. The available memory is the smallest limit of the relay's cgroup (v2 `memory.max`, v1 `memory.limit_in_bytes`), the host's physical memory otherwise (Linux `MemTotal`, macOS `hw.memsize`), and a smaller `GOMEMLIMIT` replaces that value; the source is `cgroup`, `system` or `unknown`.

When `required` exceeds half of `available`, the relay logs one Warn line `relay: configured caps may exceed memory` with the integer fields `required` and `available` in whole bytes, `source`, `share` 50, and `key` and `suggested` when a key can bring `required` within the share, and adds the warning `memory_caps` to the status record with the message `relay.max_relayed_connections <r> and relay.max_connections <c> need about <required>, more than half of the <available> available to the relay (<source>); lower <key> to <suggested> or give the relay more memory`, ending `(<source>); give the relay more memory` when no key can. The key named is the one whose term in `required` is the larger, `relay.max_relayed_connections` on a tie; `suggested` is the largest value of at least 1 of that key for which `required` stays within the share, the other key unchanged, or, when that key has none, the other key with its largest such value. A recomputation that finds `required` within the share removes `memory_caps` and writes no line; one that still finds it above writes the Warn line again with the new values. When the available memory cannot be read, the relay logs one Info line `relay: available memory unknown` with `error`, records `source` `unknown` and `available` 0 with `required` still computed, and adds no warning. With the defaults in `self_signed` mode and a cgroup limit of 320 MiB the message is `relay.max_relayed_connections 512 and relay.max_connections 2048 need about 184 MiB, more than half of the 320 MiB available to the relay (cgroup); lower relay.max_relayed_connections to 292 or give the relay more memory`.

When `source` is `cgroup` and `GOMEMLIMIT` is not set, the relay sets the Go runtime's soft memory limit (`debug.SetMemoryLimit`) to 90% of `available` at each computation; otherwise it leaves the runtime's limit alone. The check never refuses a start and never changes a configured value.
## Error and Failure Semantics

A relay that refuses to start exits with the code for its cause and writes one Error run-log record `startup_failed` whose `error` field names the cause, the same record the Broker writes, which the installation and start commands read when the relay does not become ready ([service](design-service.md)): 3 when another relay of the level holds the lock, 4 when the listen address cannot be bound, 5 when the configuration is invalid, 8 when the runtime or data directory is not usable, and 1 for any other refusal. The refusals are: a configuration file that cannot be read, does not parse or fails its owner check; a configuration with `relay.address` set whose key is invalid, whose cross-key rule fails or whose listen address cannot be bound; a users and keys file that fails its check or does not load; a data directory that fails its owner and mode check, or a missing directory `relay.data_dir` names; a lock held by another relay of the level; and a certificate that cannot be loaded or generated. A start with `relay.address` set names the key or the file at fault and the reason. A start without it holds, unless the file cannot be read, does not parse or fails its owner check. A user-level relay that cannot bind a listen port below 1024 for lack of privilege adds "; a user-level relay cannot bind a port below 1024: install the relay service with sudo, or name a port of 1024 or above in relay.address or relay.listen" to the error.

A running relay never exits because of a bad file change, a failed version check or a misbehaving client. An invalid configuration change keeps the previous values and sets `config_error`; an invalid users file keeps the previous content and sets `users_error`; either failure is visible in the status record and the log until a valid content is adopted. A failed certificate check at the daily interval keeps the current pair in use. A failed listen bind, a lock held elsewhere and an invalid file are checked only at start.

The holding state is the one case in which a configuration that a serving start would refuse keeps the process running: the file parses and is owned by the required owner, and the warning names every key and every group or mode the full rules would refuse once `relay.address` is set. Once the address is set, the same file refuses the start, and the full owner, group and mode rules apply (`REQ-relay-060`, `REQ-relay-103`).

A restart of the relay service, including the one `peers update` performs, drops every relay registration and relayed connection on the relay. Brokers recover as [relayclient](design-relayclient.md) and [link](design-link.md) describe; no Broker is told why.

## Concurrency and Transaction Boundaries

The engine runs each accepted connection on its own goroutine, and the program adds one goroutine per watch, one for the version check, one for the daily certificate check and one for the status writer. The adopted configuration and the adopted users file are each an atomic pointer, so a reader never sees a partly applied value.

An adoption calls the engine's `SetUsers` outside the program's own locks and then records the digest, so a status record that carries a digest proves the engine already holds that content. The engine calls the event sink outside its locks, and the sink writes one record per event without adding state of its own. The status writer reads the engine's snapshot and the program's counters under the program's own mutexes, then writes the record outside them. A certificate rotation swaps the pair atomically, and a handshake reads the pair current at its start. `peers-relay` replaces the users file under an exclusive lock and a rename, and the relay reads the file without a lock, so a reader sees the old or the new content in full.

## Implementation Status

| Part | Status | Code |
|---|---|---|
| Configuration loading, validation and the template | Implemented | `internal/relay/config.go` `LoadConfig`, `Config.AddressSet`, `Config.Listen`, `ConfigTemplate` |
| Start, hold and stop | Implemented | `internal/relay/run.go` `Run`, `prepareConfig`, `startProgram`, `runHolding`, `holdingWarnings`, `addressNotSetMessage`; `internal/relay/lock.go` |
| Paths, including the version 1 system status path of a hold as root | Implemented | `internal/relay/paths.go` `PathsFor`, `V1SystemStatusFile` |
| Status record and its reader | Implemented | `internal/relay/status.go` `Status`, `Warning`, `ReadStatus`, `ReadV1SystemStatus`, `startStatus` |
| Connection log | Implemented | `internal/relay/connlog.go` `newConnLogSink` |
| User source and adoption | Implemented | `internal/relay/keyset.go` `newRelayUserSource`, `adoptUsersFile`; `internal/relay/adoption.go` `WaitAdopted` |
| Configuration watch | Implemented | `internal/relay/configwatch.go` `startConfigWatch` |
| Users watch | Implemented | `internal/relay/userswatch.go` `startUsersWatch`; `internal/relay/userswatch_testenv.go`, `internal/relay/userswatch_release.go` |
| Self-signed certificate | Implemented | `internal/relay/selfsigned.go` `loadOrCreateSelfSigned` |
| Dialer tag key | Implemented | `internal/relay/tagkey.go` `loadOrCreateTagKey` |
| Version check | Implemented | `internal/relay/versioncheck.go` `startVersionCheck` |
| Usage file | Implemented | `internal/relay/usage.go` `loadUsage`, `saveUsage`, `pruneSetAsideUsage`; `internal/relay/usagestore.go` `newUsageStore`, `(*usageStore).Load`, `(*usageStore).Save` |
| Keeping the three newest usage set-aside files | Implemented | `internal/relay/usage.go` `pruneSetAsideUsage`; `internal/relay/usagestore.go` `(*usageStore).Load` |
| Usage in the status record and the user list | Implemented | `internal/relay/status.go` `Status.Usage`, `UserUsage`, `ReadUsage`, `UsageForListing`; `internal/relay/bytes.go` `FormatBytes`; `cmd/peers/relay_cmd.go` `relayUsageCells`, `relayUserListFirstLine` |
| Memory check | Implemented | `internal/relay/memcheck.go` `memoryCheck`, `requiredMemory`, `suggestedCap`; `internal/relay/memory.go` `availableMemory`; `internal/relay/status.go` `Status.Memory`, `Memory` |
| `peers-relay` commands | Implemented | `cmd/peers/relay_cmd.go`; `internal/relay/relayusers/edit.go`, `internal/relay/relayusers/replace.go`; `internal/relay/adoption.go` `WaitAdopted` |
| `peers-relay config list`, `get` and `set` | Implemented | `internal/relay/configedit.go` `ListConfigValues`, `GetConfigValue`, `SetConfigValue`; `cmd/peers/relay_config_cmd.go`; `cmd/peers/wire.go` `relayPathsForLevel` |
| `--json` for `peers-relay user list` and `peers-relay key list` | Implemented | `cmd/peers/relay_cmd.go` `newRelayUserListDocument`, `newRelayKeyListDocument` |
| Traffic quota (REQ-relay-099) | Implemented | `internal/relay/config.go` `relayLimits`, `parseQuotaPeriod`; `internal/relay/configedit.go` `configValue`, `userLimitEntries`; `internal/relay/status.go` `UserUsage`, `usageRecordsWithQuota`; `cmd/peers/relay_cmd.go` `relayUsageCells`, `newRelayUserListDocument`; `cmd/peers/relay_status_cmd.go` `printRelayUsage`; `cmd/peers/relay_status_json.go` `relayUsageDocuments`; `internal/service/relay.go` `RelayUserUsage` |
| The per-connection bandwidth keys `limits.link_connection_bandwidth` and `limits.file_connection_bandwidth` | Implemented | `internal/relay/config.go` |
