# relay

`relay` is the [relay](../../glossary.md): the second kind of [peers service](../../glossary.md), run by the `peers` binary as `peers service run --relay`, that joins two authenticated [Brokers](../../glossary.md) and copies bytes between them so that two Brokers that cannot reach each other can still pair and keep a [relayed link](../../glossary.md) ([ADR-connection-layer-relay](../../adr/adr-connection-layer-relay.md)). It owns the relay protocol, the [relay users](../../glossary.md) and [relay API keys](../../glossary.md) kept in the users and keys file, the relay's configuration file, its limits, its connection log and its status record file. It is not a Broker: it hosts no agents, holds no peer table and has no trust in either Broker, and the link's TLS runs end to end through it, so it never sees what a link carries. The mental model is a switchboard that patches two callers together after checking each one's relay pass, and then only counts the minutes and the volume.

The document covers the Go package `internal/relay` with its subpackages `internal/relay/relaypb` (the protocol messages) and `internal/relay/relayusers` (the users and keys file), and the `peers relay` commands that edit that file. The Broker's side of the protocol is [relayclient](design-relayclient.md); the address format and the rendezvous id are [relayaddr](design-relayaddr.md). Installing, starting and removing the relay service, and updating it, belong to the service and update modules.

On a first read, take Core Concepts, the Worked Example at the start of Core Algorithms and Flows, and State at a Glance in that order. The External Interface Contract is the reference for the protocol, the files and the commands; Error and Failure Semantics lists every refusal.

## Core Concepts

A Broker that wants to be reachable through a relay opens a long-lived connection to it, the registration leg, and proves on it that it holds the identity key of the [rendezvous id](../../glossary.md) it registers. A dialer that wants that Broker opens its own connection to the relay, a dial leg, and names the rendezvous id. The relay cannot connect to the registered Broker, which is typically behind NAT, so it asks the Broker over the registration leg to open one more connection, an accept leg, for this one call. When the accept leg arrives, the relay joins the dial leg and the accept leg and from then on copies raw bytes between them in both directions. Each [relayed connection](../../glossary.md) is therefore its own pair of TCP connections, independent of the registration leg it was set up through ([ADR-relay-one-connection-per-leg](../../adr/adr-relay-one-connection-per-leg.md)).

Inside a relayed connection the two Brokers run the same TLS 1.3 handshake and the same `Hello` or pairing handshake as on a direct connection. The dialer checks the other end's certificate against the rendezvous id or the pinned fingerprint inside that handshake, before it presents its own certificate, so a relay that joins it to the wrong Broker learns nothing from it. Every leg authenticates to the relay with a relay API key, which grants use of the relay and nothing else: the Broker that is dialed admits a relayed connection under the same rules as a direct one (`REQ-relay-005`).

## Responsibilities

- Accept TLS 1.3 connections on the configured listen address, presenting the certificate and proving possession of the key read from the files the configuration names; refuse to start without them, and present a replaced pair on later connections without restarting (`REQ-relay-059` to `REQ-relay-061`, `REQ-relay-067`).
- Authenticate every leg by its relay API key against the hashes in the users and keys file, refusing a key that is unknown, revoked or of a disabled user (`REQ-relay-008`).
- Accept a relay registration only when its rendezvous id belongs to the identity key that signed it and the signature is bound to this connection; keep one registration per rendezvous id, and when a valid registration for the same id arrives, make it take effect, state on the old registration leg that it was superseded and close that leg, leaving relayed connections already joined under it open (`REQ-relay-009`, `REQ-relay-047` to `REQ-relay-049`).
- Join a dial leg only to a Broker registered at this relay, through an accept leg that Broker opens, and then copy bytes without parsing them (`REQ-relay-001`, `REQ-relay-002`, `REQ-relay-013`).
- Enforce the per-user limits on relay registrations, relayed connections, connection attempts per minute and bandwidth, each overridable for a single relay user; the per-connection limits on handshake time and idle time; and the relay-wide limits on total connections and unauthenticated connections per source (`REQ-relay-024` to `REQ-relay-026`, `REQ-relay-054`, `REQ-relay-066`).
- Tell a refused leg why it was refused, without telling a dialer anything about another relay user's usage (`REQ-relay-016`).
- Apply changes to the users and keys file without restarting, closing at once every leg and relayed connection authenticated with a key that is no longer valid (`REQ-relay-018`, `REQ-relay-019`, `REQ-relay-039`).
- Apply changes to its configuration file without restarting, except a changed listen address, which applies at the next start.
- Write one log line per authenticated connection when it closes, and never write a relay API key or anything a relayed connection carries to the log (`REQ-relay-027`, `REQ-relay-044`).
- Publish its version, the version available and its counters in the status record file, and check for new releases at the configured interval without letting a failed check affect relaying (`REQ-update-012`, `REQ-update-032` to `REQ-update-034`).
- Through `peers relay`, create, list, disable, enable and remove relay users and issue, list and revoke relay API keys in the users and keys file of the level that follows from the account running the command, refusing an account without write permission on that file, and state the level and file changed (`REQ-relay-017`, `REQ-relay-038`, `REQ-relay-040` to `REQ-relay-042`, `REQ-relay-064`, `REQ-relay-065`); `key issue` waits until the running relay of that level has adopted the key (`REQ-relay-039`).

### Non-Responsibilities

- Does not terminate, inspect or alter a link's TLS, and stores no message content, agent name, topic or pairing material.
- Does not admit or reject Brokers as peers; the dialed Broker's [link](design-link.md) and [pairing](design-pairing.md) do that inside the relayed connection.
- Does not connect to a registered Broker, does not forward a connection to another relay, and does not chain relays.
- Does not generate a certificate or obtain one from a certificate authority; the user supplies the certificate file and the key file.
- Does not install, start, stop or supervise itself, and `peers relay` offers no command that does (`REQ-relay-045`); the service module does that through `peers service … --relay`.
- Does not replace its own binary; `peers update` run in a terminal does that, and restarts the relay service when it is running.
- Exposes no administration interface to the network and no local administration socket; the users and keys file is the only administration path ([ADR-relay-users-file](../../adr/adr-relay-users-file.md)).
- Is not read or changed through `peers config` or any tool; its configuration is changed by editing its file.
- Reads no Broker file and imports no Broker package.

## Glossary

| Term | Scope | Definition |
|---|---|---|
| leg | The relay protocol (`relay`, `relayclient`) | One TCP connection from a Broker to a relay, authenticated with a relay API key; its first message makes it a registration leg, a dial leg or an accept leg. |
| registration leg | The relay protocol | The leg that carries a Broker's relay registration, its keepalives and the relay's join offers. |
| dial leg | The relay protocol | The leg a dialer opens to be joined to a rendezvous id; after the join it carries the dialer's side of the relayed connection. |
| accept leg | The relay protocol | The leg a registered Broker opens in answer to one join offer; after the join it carries that Broker's side of the relayed connection. |
| join | The relay protocol | The relay's pairing of one dial leg with one accept leg into a relayed connection, identified while pending by a join id. |

## External Interface Contract

The relay is used by Brokers, through the relay protocol; `cmd/peers`, through `Run`; the service and update modules, through the paths, the templates and the status record file that `cmd/peers` hands them; and the relay administrator, through the configuration file, the users and keys file and `peers relay`. Each is stable as described with it.

### Relay Protocol

The contract with [relayclient](design-relayclient.md). Brokers and relays of different releases interoperate under the evolution rule below.

Transport: TCP to the relay's listen address, then TLS 1.3 only, with ALPN `peers-relay/1`; a client that offers neither is closed during the handshake. The relay presents its configured certificate and requests no client certificate. After the TLS handshake each side writes messages framed as a 4-byte big-endian length followed by that many bytes of one serialized protobuf message; a frame longer than 16 KiB is a protocol error that closes the leg. The relay reads each frame with exact-length reads, so on a dial or accept leg no byte after the request is consumed before the splice starts.

```proto
syntax = "proto3";
package internal.relay.relaypb;

// The first message the Broker sends on every leg; it decides the leg's kind.
message ClientHello {
  uint32 protocol_version = 1;   // 1
  string api_key = 2;
  oneof request {
    Register register = 3;
    Dial dial = 4;
    Accept accept = 5;
  }
}

message Register {
  bytes  public_key = 1;     // the Broker's 32-byte Ed25519 identity public key
  string relay_address = 2;  // the relay's canonical host:port as the Broker's entry names it
  string rendezvous_id = 3;
  bytes  signature = 4;      // Ed25519 over the registration statement, see below
}

message Dial   { string rendezvous_id = 1; }
message Accept { bytes join_id = 1; }      // 16 bytes from the JoinOffer

// Sent by the Broker on a registration leg after Registered.
message ClientMessage {
  oneof message { Ping ping = 1; }
}
message Ping {}

// Sent by the relay.
message ServerMessage {
  oneof message {
    Registered registered = 1;
    Refused    refused = 2;
    JoinOffer  join_offer = 3;
    Joined     joined = 4;
    Superseded superseded = 5;
    Pong       pong = 6;
  }
}
message Registered {}
message Refused {
  RefuseReason reason = 1;
  uint32 retry_after_ms = 2;  // set only with USER_LIMIT for the attempt rate
}
message JoinOffer  { bytes join_id = 1; }  // carries nothing about the dialer
message Joined {}
message Superseded {}
message Pong {}

enum RefuseReason {
  REFUSE_REASON_UNSPECIFIED = 0;
  REFUSE_REASON_KEY_REJECTED = 1;           // key unknown, revoked, or its user disabled or removed
  REFUSE_REASON_USER_LIMIT = 2;             // the leg's own relay user is over a limit
  REFUSE_REASON_UNAVAILABLE = 3;            // the other side's user is over a limit, the relay is full, or the join did not complete
  REFUSE_REASON_TARGET_NOT_REGISTERED = 4;
  REFUSE_REASON_BAD_REGISTRATION = 5;       // id does not belong to the key, or the signature fails
  REFUSE_REASON_PROTOCOL_VERSION = 6;
  REFUSE_REASON_BAD_REQUEST = 7;
  REFUSE_REASON_JOIN_EXPIRED = 8;           // accept leg names no pending join
}
```

| Leg | First request | Relay's answer on success | Afterwards |
|---|---|---|---|
| registration leg | `Register` | `Registered` | framed messages: `Ping` and `Pong`, `JoinOffer`, and `Superseded` once before the relay closes it |
| dial leg | `Dial` | `Joined` | raw bytes of the relayed connection |
| accept leg | `Accept` | `Joined` | raw bytes of the relayed connection |

Every refusal is one `Refused` message, after which the relay closes the leg. The registration statement the Broker signs is:

```text
"peers relay register v1" ‖ 0x00 ‖ E ‖ relay_address ‖ 0x00 ‖ rendezvous_id
```

where `E` is 32 bytes of keying material exported from this leg's TLS connection with the label `EXPORTER-peers-relay-register` and an empty context ([REF-tls-exporter](../../references.md)).

Evolution: fields and messages are only added; a receiver ignores unknown fields; `protocol_version` rises only when an existing message changes meaning, and a relay refuses a version it does not support with `PROTOCOL_VERSION`. The ALPN string changes with an incompatible change of the framing.

Besides the generated messages, `relaypb` holds the protocol's constants (`ALPN`, `ProtocolVersion`, `MaxFrameSize`, `ExporterLabel`, `ExporterLength`), the frame reader and writer and the registration statement, so that the relay, `relayclient` and test relays share one implementation of the wire format.

### Running the Relay

Called by `cmd/peers` for `peers service run --relay`. `cmd/peers` also hands `PathsFor`, `ConfigTemplate`, `relayusers.Template`, `CertificateNamed` and `ReadStatus` to the service module, which does not import `relay`, for installation, readiness and `peers service status --relay`.

```go
// Run runs the relay of the level paths describes until ctx ends. It returns an
// error, without listening, when the configuration or the users and keys file
// is invalid, the certificate or key cannot be used, the lock is held by
// another relay or the listen address cannot be bound.
func Run(ctx context.Context, opts Options) error

type Options struct {
    Paths   Paths
    Version string       // the version of peers this binary is
    Logger  *slog.Logger // the run log, as the Broker's; nil: the run log on standard error through internal/runlog
}

// PathsFor returns the files of the relay service at the level the effective
// uid selects: system for root, otherwise the account's user level.
func PathsFor(euid int, home, runtimeDir string) Paths

type Paths struct {
    Level      Level // LevelUser or LevelSystem
    ConfigFile string
    UsersFile  string
    DataDir    string
    LockFile   string
    StatusFile string
}

// LoadConfig reads and validates a relay configuration file.
func LoadConfig(path string) (Config, error)

// CertificateNamed reports whether both relay.tls_cert_file and
// relay.tls_key_file are set; the installer installs without starting when not.
func (c Config) CertificateNamed() bool

// ConfigTemplate is the configuration file the installer writes when none exists.
func ConfigTemplate() []byte

// ReadStatus reads the status record file.
func ReadStatus(path string) (Status, error)

// WaitAdopted waits until the relay of the request's level is known to have
// adopted the content, polling its status record every 100 ms; Bound is
// AdoptionBound in production.
func WaitAdopted(ctx context.Context, req AdoptionRequest) (AdoptionResult, error)

const AdoptionBound = 10 * time.Second

type AdoptionRequest struct {
    StatusFile string        // the level's status record file
    UsersFile  string        // the level's users and keys file
    Digest     string        // Issued.Digest
    KeyHash    string        // relayusers.HashKey(Issued.Key)
    Bound      time.Duration // AdoptionBound in production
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

Files of the relay service. They are apart from every file of the Broker service (`REQ-broker-config-090`). The installer creates the two files from the templates when they do not exist and never changes an existing one; the relay creates the runtime files.

| File | User level | System level | Owner and mode |
|---|---|---|---|
| configuration file | `~/.peers/relay.yaml` | `/etc/peers/relay.yaml` | the account, or root at system level; 0600 (`REQ-relay-062`, `REQ-relay-063`) |
| users and keys file | `~/.peers/relay-users.yaml` | `/etc/peers/relay-users.yaml` | as the configuration file |
| data directory | `~/.peers/relay/` | `/var/lib/peers/relay/` | as the configuration file; 0700 |
| lock file | `<runtime dir>/relay.lock` | `/run/peers/relay.lock` (`/var/run/peers/relay.lock` on macOS) | the service's account; 0600 |
| status record file | `<runtime dir>/relay-status.json` | `/run/peers/relay-status.json` (`/var/run/peers/relay-status.json` on macOS) | the service's account; 0600 |

`<runtime dir>` is the account's runtime directory as the Broker resolves it (`/tmp/peers-<uid>` or its fallback). No admin group is created for the relay or given access to its files. The data directory holds no file the relay needs; it is the service's own directory, removed with its data by `peers uninstall --purge`. A system-level relay runs as root (`REQ-broker-config-089`), so the certificate and key files it names may be root's alone; a user-level relay reads them as its account.

#### File Checks

An owner and mode check of a relay file also refuses a file whose access control list grants more. A file without the attribute passes that part. On macOS only root may read the `com.apple.system.Security` attribute: a process that is not root passes the access control list part when that read fails with `EPERM` or `EACCES`, and its owner, group and mode checks still decide. An attribute of non-zero size fails at any level. When the process is root, as on Linux, a read that fails with any other error fails the check and is reported with the path and the error.

### Configuration File

YAML, under the structural rules of the Broker's configuration file: one document, no anchors, aliases or merge keys. An unknown key makes the file invalid, so a misspelt limit cannot silently leave the default in force. Every key is optional for the file to be valid; the relay starts only when both certificate keys are set (`REQ-relay-060`).

| Key | Type | Default | Applies |
|---|---|---|---|
| `relay.listen` | `host:port`; an empty host means every local address | `:17444` | at the next start |
| `relay.tls_cert_file` | path of a PEM certificate chain, leaf first | none; required | at once, for later connections |
| `relay.tls_key_file` | path of the PEM private key of that leaf | none; required | at once, for later connections |
| `relay.max_connections` | integer ≥ 1, open TCP connections of every kind | 10000 | at once |
| `relay.max_unauthenticated_per_source` | integer ≥ 1 | 16 | at once |
| `relay.handshake_timeout` | duration > 0 | 10s | at once, for later connections |
| `relay.idle_timeout` | duration > 0 | 2m | at once |
| `limits.registrations` | integer ≥ 1, per relay user | 64 | at once |
| `limits.relayed_connections` | integer ≥ 1, per relay user | 1024 | at once |
| `limits.attempts_per_minute` | integer ≥ 1, per relay user | 120 | at once |
| `limits.bandwidth` | integer ≥ 1, bytes per second per relay user | 4194304 (4 MiB/s) | at once |
| `user_limits.<user>.registrations`, `.relayed_connections`, `.attempts_per_minute`, `.bandwidth` | as the `limits` key of the same name, for relay user `<user>` | the `limits` value | at once |
| `log.level` | `debug`, `info`, `warn` or `error` | `info` | at once |
| `update.check` | bool | true | at once |
| `update.check_interval` | duration ≥ 1h | 24h | at once |

A missing file is an error; a file that is empty or holds only comments gives every key its default. A key that is present has a value. The certificate and key files are named by absolute paths. Port 0 in `relay.listen` binds a port the system chooses.

The relay's certificate fingerprint, which a Broker pins in `relays.<name>.fingerprint`, is computed the way a Broker's fingerprint is: the SHA-256 of the leaf certificate's SubjectPublicKeyInfo, written as 64 lowercase hexadecimal digits. A certificate renewed with the same key keeps its fingerprint. The keys and their defaults are listed on the website's relay configuration reference page, which a test in `internal/relay` compares with this table as `internal/config` does for the Broker's ([ADR-reference-pages-checked-by-tests](../../adr/adr-reference-pages-checked-by-tests.md)).

### Users and Keys File

```yaml
# Relay users and the hashes of their API keys. Managed by `peers relay`;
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
- A relay API key is `prk_` followed by 52 lowercase Crockford Base32 characters encoding 256 bits from the operating system's random source. Only `peers relay key issue` creates keys; no command accepts a key chosen by a person.
- `hash` is `sha256:` and the lowercase hexadecimal SHA-256 of the whole key text, `prk_` included ([ADR-relay-api-key-plain-hash](../../adr/adr-relay-api-key-plain-hash.md)). The file never holds a key (`REQ-relay-023`).
- `id` is 8 random lowercase Crockford Base32 characters, unique in the file; it names a key in listings, in `revoke` and in the connection log. Key hashes are unique in the file.
- `created` is the issue time in RFC 3339 UTC.
- `revoked` is the time the key was revoked, in RFC 3339 UTC; a revoked key keeps its entry, so the relay can tell it from a key it never issued, and removing a user removes its keys, revoked or not, which are then unknown.
- The file follows the structural rules of the configuration file: one document, no anchors, aliases or merge keys. The top level holds only `users`; a user holds only `disabled`, `note` and `keys`; a key holds `id` and `hash`, which are required, and optionally `note`, `created` and `revoked`. Any other key makes the file invalid, so a misspelt `disabled` cannot leave a user enabled.

A file that does not parse or validate (no `users` mapping, a bad name, a duplicate id or hash, a malformed hash, an unknown key) is not adopted. An empty file is invalid, not an empty set of users.

### Status Record File

The relay reports to local commands through this file, read by `peers service status --relay`, by the readiness wait of `peers service install|start|restart --relay` and by `peers update`. It is one JSON object:

| Field | Type | Meaning |
|---|---|---|
| `pid` | integer | the relay's process id |
| `version` | string | the version of peers the process runs |
| `available_version` | string | the newer official release the version check found; empty when none or when the check is off |
| `level` | string | `user` or `system` |
| `started_at`, `updated_at` | string, RFC 3339 UTC | when the process started; when this record was written |
| `listen` | string | the bound listen address |
| `certificate_fingerprint` | string | the fingerprint of the certificate presented now, in the form above |
| `certificate_not_after` | string, RFC 3339 UTC | its expiry |
| `users`, `keys` | integer | relay users, and relay API keys that are not revoked, in the adopted users and keys file |
| `users_digest` | string | the digest of the adopted users and keys file: `sha256:` and the lowercase hexadecimal SHA-256 of its bytes |
| `users_watch` | string | `ok`, or `failed: <reason>` while the relay cannot watch the file and reads it every 2 seconds |
| `users_watch_failed_since` | string, RFC 3339 UTC | when the watch failed; only while it fails |
| `users_checked_at` | string, RFC 3339 UTC | the last comparison of the file's digest |
| `users_error` | string | why the users and keys file on disk is not adopted; absent while it is |
| `registrations` | integer | relay registrations held |
| `relayed_connections` | integer | relayed connections joined and open |
| `throttled_connections` | integer | relayed connections waiting for bandwidth now |

It carries no user name, key, key id or rendezvous id. The relay writes it once its listener is bound, whenever a field other than `updated_at` changes but at most once per second, and at least every 10 seconds; each write goes to a temporary file in the same directory, is synced and renamed over the record. The relay removes it on an orderly exit. A reader counts the relay as running version V exactly when `pid` is the main process id the service manager reports for the relay service, that process is alive (`procsig.Alive`), and `version` is V; a record whose `updated_at` is more than 30 seconds old is stale. Readers ignore unknown fields, and fields are only added.

### Connection Log

Written to the relay service's run log through the same handler the Broker uses, one Info line `relay: connection closed` per authenticated leg or relayed connection when it closes:

| Field | Value |
|---|---|
| `kind` | `registration`, `relayed`, or `refused` for an authenticated leg the relay refused |
| `user`, `key_id` | the relay user and key of the leg; for `relayed`, the dialer's |
| `peer_user`, `peer_key_id` | for `relayed`, the registered Broker's relay user and key |
| `rendezvous_id` | the registered or dialed id |
| `source` | the leg's remote address; for `relayed`, the dial leg's |
| `bytes_up`, `bytes_down` | bytes from the dialer (or the registering Broker) and towards it |
| `duration` | from the TCP accept of the first leg to the close |
| `throttled` | total time spent waiting for bandwidth |
| `close_reason` | `peer_closed`, `idle_timeout`, `handshake_timeout`, `superseded`, `key_invalid`, `relay_stopping`, `protocol_error`, or `refused_<reason>` with the lowercase refusal reason |

A relayed connection writes one `relayed` line; its two legs do not write lines of their own. A leg that never presents a valid key writes no line of its own: once a minute each source with such legs gets one line `relay: unauthenticated connections` with `source`, `count` and, for those of its legs that failed the TLS handshake, one count per reason:

| Field | A TLS handshake that failed because |
|---|---|
| `tls_no_alpn` | the client offered no ALPN, or none that is `peers-relay/1` |
| `tls_unsupported_version` | the client offered `peers-relay/1` but not TLS 1.3 |
| `tls_not_tls` | the first bytes were not a TLS record, such as plain HTTP or a PROXY protocol header |
| `tls_alert` | the client aborted with a TLS alert, as a Broker does when the relay's certificate fails its check |
| `tls_timeout` | `relay.handshake_timeout` passed first, including a client that connected and sent nothing |
| `tls_peer_closed` | the client closed or reset the connection, including one that sent nothing, as a port scan or a TCP health check does |
| `tls_other` | any other TLS error, such as a ClientHello that does not decode or no cipher suite or key exchange group in common |

A reason field is written only when its count is not zero; `count` counts every leg of the source that closed without a valid key, so the reason counts sum to at most `count`. The relay checks the ALPN before the TLS version, so a client that offers neither is counted under `tls_no_alpn`. A handshake the relay ends by stopping, and a leg that completed TLS and then failed, add to `count` only. The line carries no value the client sent.

The log never contains a key, a hash or any byte a relayed connection carries. A dial leg that is refused, or that ends before it is joined, writes one `refused` line: `close_reason` is `handshake_timeout` when its join did not complete before its handshake deadline and `relay_stopping` when the relay stopped first. A leg refused before its key was found valid counts as unauthenticated. `source` is the remote `host:port` on a `relay: connection closed` line and the source as the limits define it, written as a prefix (`192.0.2.7/32`, `2001:db8::/64`), on a `relay: unauthenticated connections` line; counts not yet written are written when the relay stops.

### `peers relay`

Each command edits the users and keys file of one level and talks to no process: run as root it acts on the system-level file, run as any other account on that account's user-level file (`REQ-relay-064`). No command takes a level parameter. The commands appear in the `Relay:` help group. The running relay picks the change up by watching the file.

`key issue`, `key revoke`, `user disable`, `user enable`, `user remove` and `user add --issue-key` also read the level's status record file and wait until the running relay has adopted the written content, so the change is in effect when the command returns (`REQ-relay-039`). The wait ends as adopted when `users_digest` equals the written digest, or equals the digest of the users file on disk while that file holds the change: an issued key's hash present and not revoked, a revoked key id marked revoked or absent, a user present and disabled or enabled, a user absent, or a new user and its key present. A missing record or a record whose pid is no longer alive ends it as no relay running. The wait is bounded by 10 seconds; when it is not confirmed, the command's context ends, or the status record cannot be read, the lines before the adoption line still go to standard output and the command exits 1 with the failure text below, using `the relay did not adopt the file: <users_error>` as the reason when the record carries `users_error`. A confirmed wait prints one more line: that the running relay adopted the change and what holds now, or that no relay runs and the change takes effect when one starts. `key issue` and `user add --issue-key` are the only commands whose output contains a key, and standard error never holds one.

A key given a file is written before the users file is replaced: the key is generated in memory, written with a newline to a new file created with `O_CREAT|O_EXCL|O_NOFOLLOW` and mode 0600, synced, and only then is the users file replaced. A failed replacement that leaves the users file unchanged removes the key file. When the rename succeeded and only the directory sync failed, the users file holds the key's hash, so the key is kept: the file stays, or without `--key-file` the key is printed as usual, the id is reported, and the command then fails with `<path> was changed, but its directory <directory> could not be synced: <cause>` and exits 1. An existing path fails with `cannot write the relay API key to <path>: the file exists; no key was issued`; any other failure to create or write it fails with `cannot write the relay API key to <path>: <cause>; no key was issued`.

| Command | Effect |
|---|---|
| `peers relay user add <user> [--note <text>] [--issue-key [--key-note <text>] [--key-file <path>]]` | create an enabled user, optionally with one issued key |
| `peers relay user list` | list users: NAME, STATE (`enabled` or `disabled`), KEYS (the number of keys that are not revoked), NOTE |
| `peers relay user disable <user>` | set `disabled: true` |
| `peers relay user enable <user>` | set `disabled: false` |
| `peers relay user remove <user>` | delete the user and its keys |
| `peers relay key issue <user> [--note <text>] [--key-file <path>]` | generate a key, store its hash and print the key once, or write it to a file |
| `peers relay key list [<user>]` | list keys: ID, USER, STATE (`active` or `revoked <RFC 3339 UTC>`), NOTE, CREATED |
| `peers relay key revoke <key id>` | mark the key revoked |

Output of a changing command, on standard output:

```text
Created relay user alice in the system-level relay's users file /etc/peers/relay-users.yaml.
```

```text
Issued relay API key 7k2m9x4q to relay user alice in the system-level relay's users file /etc/peers/relay-users.yaml.
prk_…
This key is not shown again. Set it as relays.<name>.api_key in the Broker's configuration file.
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

- the file does not exist: `no <level>-level relay is installed for this account: <path> does not exist; install one with [sudo ]peers service install --relay`;
- the account cannot write the file (changing commands) or read it (listings): `cannot change <path>: permission denied` for a changing command and `cannot read <path>: permission denied` for a listing, with nothing changed (`REQ-relay-042`);
- the file is a symbolic link: `cannot change <path>: the file is a symbolic link to <target>; peers relay replaces only a regular file`;
- the replacement cannot keep the file's owner, group or mode: `cannot change <path>: cannot give the new file the owner <owner>, group <group> and mode <mode> of the file it replaces: <cause>`;
- the replacement cannot create its temporary file: `cannot change <path>: cannot create a file in <directory>: <cause>`;
- another writer kept replacing the file after three reopenings: `cannot change <path>: another writer kept replacing it; try again`;
- the file does not parse or validate: the parse error with its line;
- an unknown user or key id, a user name that already exists, or a name or note that breaks the rules of the users and keys file.

## Dependencies

| Dependency | Use |
|---|---|
| [relayaddr](design-relayaddr.md) | canonical `host:port` and rendezvous id derivation, to check a registration |
| `internal/update` | the version check `Checker` the Broker also uses |
| `internal/runlog` | the run log handler and level parsing the Broker also uses |
| `internal/procsig` | `Alive` in `ReadStatus`'s caller rule and in `WaitAdopted` |
| fsnotify ([REF-fsnotify](../../references.md)) | watching the configuration file, the users and keys file and the certificate files |
| the YAML library the Broker's configuration uses | parsing and rewriting the two files through the node tree |

`relay` imports none of the Broker's packages directly (`broker`, `link`, `pairing`, `config`, `directory`, `topic`, `relayclient`, `mcpserver`), and only `cmd/peers` imports `relay`: it runs the relay and injects the paths, templates, certificate check and status reader into the service module, which does not import `relay`. `update`, which `relay` imports for the version checker, brings `service` and `config` into the relay's build; the relay calls neither and reads no Broker file or configuration key. `relayclient` shares only `relayaddr` and `relaypb` with it. A relay therefore runs on a host with no Broker.

## UML Diagrams

The diagram below is a pairing through a relay, the flow every relayed link starts with. The relay answers the dial only after the target's accept leg arrives, and from `Joined` on it only copies bytes; everything after that is the link's own handshake. The dialer checks the target's certificate against the rendezvous id before it sends its own certificate, so if the relay joined it to another Broker the handshake stops there.

```mermaid
sequenceDiagram
    participant D as Dialer Broker
    participant R as Relay
    participant T as Target Broker
    T->>R: TLS, ClientHello{key T, Register{public key, relay, id, signature}}
    R->>R: key valid, limits, id derived from public key, signature over exporter
    R-->>T: Registered
    D->>R: TLS (relay certificate verified), ClientHello{key D, Dial{id}}
    R->>R: key valid, D's user limits, id registered, T's user limits, relay total
    R-->>T: JoinOffer{join id} on the registration leg
    T->>R: new TLS, ClientHello{key T, Accept{join id}}
    R-->>T: Joined
    R-->>D: Joined
    D->>T: inner TLS 1.3, T's certificate checked against the id before D's is sent
    D->>T: PairRequest … PairDone, then Hello
```

The state diagram below is the life of one leg at the relay. Every leg starts unauthenticated and counts against its source's limit until its key is valid. A registration leg and a joined pair of legs are the only long-lived states; a refusal from any state ends the leg after one `Refused` message.

```mermaid
stateDiagram-v2
    [*] --> Unauthenticated: TCP accepted
    Unauthenticated --> Closed: TLS fails, handshake time out, source or total limit
    Unauthenticated --> Registered: valid key and Register accepted
    Unauthenticated --> Joining: valid key and Dial accepted, join offered
    Unauthenticated --> Spliced: valid key and Accept names a pending join
    Unauthenticated --> Closed: Refused
    Registered --> Closed: Superseded, idle time out, peer closed, key invalid
    Joining --> Spliced: the target's accept leg arrives
    Joining --> Closed: Refused UNAVAILABLE at the handshake deadline
    Spliced --> Closed: either side closes, idle time out, key invalid
```

The class diagram below is the relay's in-memory state. Registrations are keyed by rendezvous id, pending joins by join id. Each relay user's counters are shared by every leg authenticated with any of its keys, and a relayed connection is counted against both its relay users.

```mermaid
classDiagram
    class Registration {
        +RendezvousID string
        +Leg conn
        +User string
        +KeyID string
        +PublicKey bytes
    }
    class PendingJoin {
        +JoinID bytes
        +DialLeg conn
        +Target Registration
        +Deadline time
    }
    class RelayedConnection {
        +DialLeg conn
        +AcceptLeg conn
        +DialerUser string
        +TargetUser string
        +BytesUp int
        +BytesDown int
    }
    class UserState {
        +Registrations int
        +RelayedConnections int
        +AttemptTimes list
        +Bucket tokenBucket
    }
    class KeySet {
        +ByHash map
    }
    Registration --> UserState : counted in
    PendingJoin --> Registration : offered on
    RelayedConnection --> UserState : counted in both
    KeySet --> UserState : key resolves to user
```

## Core Data Structures

All of the relay's state other than its two files is in memory: a restart drops every registration and relayed connection, and Brokers register again and redial on their own.

- The key set: a map from key hash to relay user and key id, built from the adopted users and keys file, holding only keys of enabled users. Looking up a presented key is one SHA-256 and one map lookup.
- The registration table: one entry per rendezvous id, holding the registration leg, the relay user and key id it authenticated with, and the public key it proved.
- Pending joins: one entry per join id (16 random bytes), holding the dial leg, the registration it was offered on, and the dial leg's handshake deadline. A pending join counts as a relayed connection of both users.
- Relayed connections: the two legs, the two relay users and keys, byte counts and time spent throttled.
- Per relay user: live registrations, relayed connections (joined and pending), the times of its registration and dial requests in the last 60 seconds, and a bandwidth token bucket.
- Per source: the number of unauthenticated connections. A source is the remote IPv4 address, or the /64 holding a remote IPv6 address, as for the Broker's limits.

### State at a Glance

| State | What it means | What is happening (relay) | Mental image |
|---|---|---|---|
| Unauthenticated | TCP accepted, TLS or the first message still pending | Running the TLS handshake and reading `ClientHello` under the handshake deadline; the connection counts against its source and the total | A caller on the line who has not yet shown a pass |
| Registered | A registration leg holding the relay registration of one rendezvous id | Answering `Ping`, sending `JoinOffer` when someone dials the id, closing on idle time out | A subscriber's line kept open so the switchboard can ring it |
| Joining | A dial leg whose target has been sent a join offer | Waiting for the target's accept leg until the dial leg's handshake deadline | A caller on hold while the operator rings the other party |
| Spliced | A dial leg and an accept leg joined into one relayed connection | Copying bytes both ways under both users' bandwidth limits, closing on idle time out | Two lines patched together; the operator only watches the meter |
| Closed | The leg is gone | Writing the connection log line and releasing its counts | The line hung up |

## Core Algorithms and Flows

### Worked Example

Relay R listens on `relay.example.net:17444` with the default limits. Relay user `alice` holds key `k1`, configured in Broker A; relay user `bob` holds key `k2`, configured in Broker B. Neither Broker can reach the other. A is set to register at R; its rendezvous id there is `idA`. B pairs with A using A's relay address `relay://relay.example.net:17444/idA` and a one-time pairing key A generated.

| Step | Event | Relay state after the step |
|---|---|---|
| 1 | A opens a leg, `ClientHello{k1, Register{pubA, relay.example.net:17444, idA, sig}}`. `k1` resolves to `alice`; alice made 1 request in the last minute and holds 0 registrations; `idA` equals the id derived from `pubA`; the signature verifies over this leg's exported keying material. R answers `Registered`. | registrations: `idA` → leg 1 (alice, k1). alice: 1 registration, 1 attempt. |
| 2 | B opens a leg, `ClientHello{k2, Dial{idA}}`. `k2` resolves to `bob`; bob's attempts and relayed connections are within limits; `idA` is registered; alice's relayed connections and the total are within limits. R creates join `j1` and sends `JoinOffer{j1}` on leg 1. | pending joins: `j1` → (B's dial leg, `idA`, deadline accept + 10 s). bob: 1 relayed connection, 1 attempt. alice: 1 relayed connection. |
| 3 | A opens a leg, `ClientHello{k1, Accept{j1}}`. `k1` resolves to `alice`, the user of the registration; `j1` is pending. R sends `Joined` on both legs and starts copying. | `j1` removed. relayed connections: c1 (B's leg, A's leg, bob, alice). |
| 4 | B starts TLS inside c1. B's link checks that A's certificate matches `idA` and only then sends its certificate; the pairing handshake and `Hello` follow. R copies the bytes, charging every byte to both bob's and alice's buckets. | c1's byte counts grow; the state is otherwise unchanged. |
| 5 | A's network changes; A abandons leg 1 and registers again over leg 2. The new registration is valid for `idA`, so R sends `Superseded` on leg 1 and closes it. | registrations: `idA` → leg 2. alice: still 1 registration. c1 unchanged and still open. |
| 6 | B shuts down; its side of c1 closes. R closes A's side and logs `kind=relayed user=bob peer_user=alice rendezvous_id=idA … close_reason=peer_closed`. | c1 removed. bob: 0 relayed connections. alice: 0 relayed connections. |

The relay never learned B's identity, which travelled inside the inner TLS, nor the pairing key, the aliases or any agent name. A's step 5 notice reached a leg A had already abandoned, so A ignores it ([relayclient](design-relayclient.md)).

### Accepting and Authenticating a Leg

On TCP accept the relay first applies the relay-wide limits. With `relay.max_connections` connections open, it still takes up to 64 further connections through TLS and `ClientHello` to answer them `UNAVAILABLE`, so that a dialer learns that the relay cannot join it and a registering Broker waits at its maximum interval; beyond those 64 it closes new connections at accept. A source already holding `relay.max_unauthenticated_per_source` unauthenticated connections has its new connection closed at accept, and other sources are unaffected (`REQ-relay-026`).

The handshake deadline, `relay.handshake_timeout`, runs from the TCP accept until the relay sends `Registered`, `Joined` or `Refused`. Within it the relay completes TLS, reads `ClientHello`, rejects a `protocol_version` it does not support with `PROTOCOL_VERSION`, and hashes `api_key` and looks it up. An unknown hash is refused `KEY_REJECTED`. From then on the leg counts against its relay user instead of its source. A TLS client that offers no ALPN, or another one, fails the handshake. Every failed TLS handshake is counted against its source by reason for the connection log (Connection Log). A leg taken beyond the total is answered `UNAVAILABLE` right after its `ClientHello`, before any other check. A `ClientHello` that does not decode, or carries no request, is refused `BAD_REQUEST`; a frame over 16 KiB closes the leg without a message.

### Registration and Supersession

For `Register` the relay checks, in order, and refuses at the first failure:

1. the user's attempts in the last 60 seconds are below its `attempts_per_minute`, else `USER_LIMIT` with `retry_after_ms` the time until the oldest attempt leaves the window;
2. `rendezvous_id` equals `relayaddr.ID(relay_address, fingerprint of public_key)` and the signature verifies with `public_key` over the statement built with this leg's exported keying material, else `BAD_REGISTRATION`;
3. the user's live registrations, not counting one this registration would supersede under the same user, are below its `registrations`, else `USER_LIMIT`.

A `public_key` that is not 32 bytes, or a `relay_address` from which no id can be derived, fails check 2. A request refused by check 1 is not itself counted as an attempt.

The relay then installs the registration and sends `Registered`. When the id already had a registration, the relay sends `Superseded` on the old leg and closes it; relayed connections and pending joins made through the old registration are not touched (`REQ-relay-047` to `REQ-relay-049`). A `Registered` write that fails restores the replaced registration, or leaves the id unregistered when the old leg had already closed.

Binding the signature to keying material exported from the leg's own TLS connection makes a captured registration useless on any other connection, so the relay needs no nonce and no extra round trip, and a relay cannot replay one Broker's registration elsewhere. The relay does not check that `relay_address` is one of its own names: it cannot know every name that reaches it, and an id derived from any spelling is still bound to the registering key, so no registrant can take another Broker's id. The identity key also signs TLS handshakes and broker cards; a registration statement cannot pass as either, since a TLS 1.3 signature covers 64 space bytes and a context string first, and a broker card is a record the directory accepts only with the publisher's fingerprint and its other fields present.

A registration leg stays open while the Broker sends `Ping` at least once per `relay.idle_timeout`; the relay answers each with `Pong`. Anything other than `Ping` on a registered leg is a protocol error that closes it.

### Dialing and Joining

For `Dial` the relay checks, in order, and refuses at the first failure:

1. the dialer's user's attempts in the last 60 seconds, else `USER_LIMIT` with `retry_after_ms`;
2. the dialer's user's relayed connections, else `USER_LIMIT`;
3. a registration for `rendezvous_id` at this relay, else `TARGET_NOT_REGISTERED` (`REQ-relay-013`);
4. the target registration's user's relayed connections, and the relay's total, else `UNAVAILABLE`.

`UNAVAILABLE` says nothing about which user or which limit, so a dialer learns nothing about another relay user's usage (`REQ-relay-016`). The relay then creates a join with a random 16-byte id, counts it as a relayed connection of both users, and sends `JoinOffer` on the target's registration leg. The target answers with a new accept leg carrying `Accept{join_id}` and a valid key of the registration's relay user: an invalid key is refused `KEY_REJECTED`, a valid key of another user `BAD_REQUEST`, an id with no pending join `JOIN_EXPIRED`. Accept legs are not counted as attempts. When the accept leg arrives, the relay sends `Joined` on the accept leg and on the dial leg and starts the splice. When the dial leg's handshake deadline passes first, the relay refuses the dial leg `UNAVAILABLE` and drops the join. An `Accept` whose `join_id` is not 16 bytes is refused `BAD_REQUEST`; an accept leg refused for another user's key leaves the join pending. The relay's total in check 4 is the number of open connections: a dial is refused when no connection is left for the accept leg, and an accept leg that arrives beyond the total is refused like any other leg, its join dropped and its dial leg refused `UNAVAILABLE` at once.

A join offer carries only the join id: the target learns nothing about the dialer until the inner TLS handshake, and the dialer's certificate is not sent before the dialer has checked the target's. The join offer is written under the dial leg's handshake deadline, so a target registration leg that stops reading cannot hold the dial past it.

### Splicing and Bandwidth

A relayed connection has one copy loop per direction. Each loop reads up to 32 KiB from one leg, takes that many tokens from both relay users' buckets, waiting until both have them, and writes the bytes to the other leg (`REQ-relay-066`). A bucket refills at the user's `bandwidth` bytes per second and holds at most one second's worth, so a connection is slowed to the lower of its two users' limits and to their share when other connections of either user are busy; it is never refused for bandwidth. A connection counts as throttled while one of its loops waits for tokens; the wait is summed into its log line and the count of such connections into the status record. Neither Broker is told: the relay cannot speak inside the inner TLS. When the dialer's relay user and the target's are the same user, the connection counts once against that user and is charged once to its bucket. A loop waits for at most one second's worth of tokens at a time, so a bandwidth below 32 KiB/s still carries data.

The idle deadline, `relay.idle_timeout`, closes a relayed connection when no byte has passed in either direction for that long. A link keeps its relayed connection busy with its own keepalive, every `link.keepalive_interval` (15 s by default), well inside the relay's default of 2 minutes. When either leg closes or fails, the relay closes the other.

### Limits

| Limit | Key | Counted | When exceeded |
|---|---|---|---|
| registrations per user | `limits.registrations` | live registrations under the user's keys | `USER_LIMIT` to the registering Broker |
| relayed connections per user | `limits.relayed_connections` | joined and pending relayed connections in which the user is the dialer's or the target's | dialer's user: `USER_LIMIT`; target's user: `UNAVAILABLE` to the dialer |
| attempts per minute per user | `limits.attempts_per_minute` | `Register` and `Dial` requests with a valid key in a sliding 60-second window | `USER_LIMIT` with `retry_after_ms` |
| bandwidth per user | `limits.bandwidth` | every byte copied on a relayed connection, charged to both its users | the copy waits; the connection stays open |
| handshake time | `relay.handshake_timeout` | TCP accept until `Registered`, `Joined` or `Refused` | the connection is closed; a dial leg waiting for its join gets `UNAVAILABLE` first |
| idle time | `relay.idle_timeout` | no byte either way on a relayed connection; no `Ping` on a registration leg | the connection is closed |
| total connections | `relay.max_connections` | open TCP connections of every kind | `UNAVAILABLE` after `ClientHello`; beyond 64 such connections, closed at accept |
| unauthenticated per source | `relay.max_unauthenticated_per_source` | connections from one source between accept and a valid key | the new connection is closed at accept |

`user_limits.<user>.<limit>` replaces the `limits` value for that relay user only (`REQ-relay-054`); an entry naming a user the users file does not hold has no effect. A lowered limit applies to new requests; connections and registrations already over it stay.

### Reloading the Users and Keys File

The relay reads the file without a lock: a replacement writes a new file and renames it over the old one, so a reader sees the old or the new content in full. The relay watches the file's directory and reads the file 100 ms after the last change event; once a minute it also reads the file and compares its digest with the adopted one, adopting a difference and logging `relay: users file change found by the digest check` at Warn. When the watcher cannot be created, the directory cannot be added or the watcher reports an error, the relay logs `relay: users file watch failed; reading the file every 2 seconds`, records `users_watch` as `failed: <reason>` with `users_watch_failed_since`, reads the file every 2 seconds and retries the watch every minute; a restored watch logs `relay: users file watch restored` and returns to the minute comparison. `users_checked_at` is the last comparison, and `users_error` names the path and reason a read or validation failed until a content is adopted or the file on disk has the adopted digest. An invalid file is not adopted: the relay logs the error with the file's path and keeps the previous set. A revoked key and a key of a disabled user are no longer valid and are refused as an unknown key. On adopting a file, the relay builds the new key set, compares it with the old one, and closes at once every leg authenticated with a key that is no longer valid, because it was revoked, its user was removed or disabled: registration legs, pending dial and accept legs, and every relayed connection either of whose legs used such a key, each logged with `close_reason=key_invalid` (`REQ-relay-018`, `REQ-relay-019`, `REQ-relay-039`, `REQ-relay-101`). Later legs with such a key are refused `KEY_REJECTED`. The relay sends no message on a registration leg it closes this way; the Broker learns of the rejection when it registers again. The relay records the adopted file's digest, published as `users_digest`, after it has swapped the key set, so a record holding a digest proves the key set already holds that content.

`peers relay` replaces the file atomically (`REQ-relay-102`): it opens it with `O_NOFOLLOW` for reading and writing, takes an exclusive `flock`, and checks with `lstat` that the path still names the locked file, reopening after at most three replacements by another writer. It changes the content through the YAML node tree so that comments and untouched entries keep their place, writes it to a temporary file in the same directory with the replaced file's owner, group and mode, syncs it, renames it over the file and syncs the directory. It removes temporary files older than an hour, refuses a symbolic link naming its target, and carries no ACL to the new file.

In a `peers_testenv` build, `PEERS_TEST_RELAY_USERS_WATCH=silent` makes the watch report success and deliver no event, and `PEERS_TEST_RELAY_USERS_WATCH=fail` makes every attempt to set it up fail, so end-to-end tests exercise the digest comparison and the 2-second reading; a release build has no such variable.

### Reloading the Configuration and the Certificate

At start the relay requires `relay.tls_cert_file` and `relay.tls_key_file` to be set and to load as a certificate chain and its matching private key; otherwise it does not start and says which item or file is at fault and why (`REQ-relay-060`). While running, it watches the configuration file and the directory of each certificate file, rereads after 100 ms without further change, and also compares the two certificate files' contents once a minute, which catches a renewal that replaces a symbolic link's target in another directory. A new pair is adopted only when both files load and match; the relay then presents it on every TLS handshake that starts afterwards, while existing connections keep theirs (`REQ-relay-061`). A pair that fails to load is not adopted: the relay keeps presenting the previous one and logs a warning naming the file and the reason.

A changed configuration file is validated whole. An invalid one is not adopted and the previous values stay, with the error logged. A valid one applies at once except `relay.listen`, which is logged as taking effect at the next start of the relay service. Changing the relay's configuration has no effect on the Broker service, and the relay reads no Broker file (`REQ-broker-config-091`).

### Starting and Stopping

`Run` loads and validates the configuration file, loads the certificate and key, takes an exclusive `flock` on the lock file (a second relay at the same level fails, naming the file), loads the users and keys file, binds the listen address, writes the status record, and then starts the watchers, the version check and accepting. Any failure before accepting returns an error and leaves no listener (`REQ-relay-060`); before returning, `Run` writes one Error run log record `startup_failed` whose `error` field names the cause, the same record the Broker writes, which the installation and start commands read when the relay does not become ready ([service](design-service.md)). When the context ends, the relay stops accepting, closes every leg and relayed connection with `close_reason=relay_stopping`, removes the status record and returns. `Run` returns nil once every leg is closed and every goroutine it started has ended; a nil `Logger` writes the run log to standard error through `internal/runlog`, gated by `log.level`. Every relay registration and relayed connection on the relay ends with it; Brokers register again and re-establish their links on their own.

The version check runs `internal/update`'s `Checker` with `update.check` and `update.check_interval`. Its result fills `available_version` in the status record; a failed check is logged and changes nothing else (`REQ-update-032`).

### What a Relay Learns

A relay sees which identities register (their public keys), from which source addresses and under which relay users; which rendezvous ids are dialed, by which relay user and from which source; and when connections open and close and how many bytes they carry. It does not see a dialer's Broker identity, which travels inside the inner TLS, nor aliases, agent names, topics, messages or pairing keys (`REQ-relay-001`). It can refuse, delay or cut any connection, claim that a target is not registered, or send `Superseded` and `KEY_REJECTED` falsely; each of these denies service and none lets it read, alter or impersonate. A relay address in a public broker card reveals which relay a Broker uses and its rendezvous id there.

## Error and Failure Semantics

What each refusal means, and what the Broker makes of it ([relayclient](design-relayclient.md) holds the Broker's texts):

| Refusal | Leg | Cause | Broker's reason |
|---|---|---|---|
| `KEY_REJECTED` | any | key unknown, revoked, or its user disabled or removed | relay rejected the API key; the Broker stops using the relay |
| `USER_LIMIT` | registration | the user's registrations or attempt rate | registration detail "relay refused: limit exceeded" |
| `USER_LIMIT` | dial | the dialer's user's relayed connections or attempt rate | relay refused: this relay user exceeded a limit |
| `UNAVAILABLE` | registration | the relay is full | registration detail "relay refused: limit exceeded" |
| `UNAVAILABLE` | dial | the target's user's relayed connections, the relay full, or no accept leg before the deadline | relay cannot join the connection at this time |
| `TARGET_NOT_REGISTERED` | dial | no registration for the id at this relay | target not registered at the relay |
| `BAD_REGISTRATION` | registration | id not derived from the key, or the signature fails | relay unreachable (a fault of the client or the relay) |
| `PROTOCOL_VERSION`, `BAD_REQUEST` | any | unsupported version, malformed or unexpected request | relay unreachable |
| `JOIN_EXPIRED` | accept | the join was dropped before the accept leg arrived | none shown; the dialer gets `UNAVAILABLE` |

A relay that refuses to start exits with status 1 and an error that names the configuration item or file at fault: an invalid configuration file (with the key and the reason), a certificate key or file not set, a file that cannot be read, a key that does not match the certificate, an invalid users and keys file, the lock held by another relay, or a listen address that cannot be bound. A running relay never exits because of a bad file change, a failed version check or a misbehaving client.

A restart of the relay service, including the one `peers update` performs, drops every relay registration and relayed connection on the relay. Brokers recover as [relayclient](design-relayclient.md) and [link](design-link.md) describe; no Broker is told why.

## Concurrency and Transaction Boundaries

Each accepted connection runs on its own goroutine until it is refused, registered, joining or spliced; a registration leg keeps one reader goroutine and a writer protected by a per-leg mutex, since `Pong`, `JoinOffer` and `Superseded` come from different goroutines; a relayed connection has one goroutine per direction. The registration table, pending joins, relayed connections, per-user and per-source counters and the key set are under one mutex. It is held only to check and update counters and tables, never across a network read or write or a bandwidth wait; closing a leg is started after the mutex is released. A check and the count it guards are one critical section, so two concurrent requests cannot both take the last slot of a limit.

Adopting a users and keys file swaps the key set and collects the legs to close in one critical section, then closes them outside it; a leg authenticating concurrently with an invalidated key either sees the old set and is closed by the sweep, or sees the new set and is refused. A writer holds an exclusive `flock` on the file it replaces and checks that the path still names that file, so two writers cannot lose a change; readers take no lock and see the old or the new file in full. Adopting a configuration swaps one immutable configuration value; every check reads the value current at that moment. The certificate pair is swapped atomically and read by each TLS handshake.

## Implementation Status

| Capability | Status | Code |
|---|---|---|
| Relay protocol messages | Implemented | `internal/relay/relaypb/relay.proto`, `internal/relay/relaypb/relay.pb.go`, `internal/relay/relaypb/protocol.go` `ReadFrame`, `WriteFrame`, `RegistrationStatement` |
| Listener, TLS with the configured certificate and its reload | Implemented | `internal/relay/server.go` `newServer`, `start`, `tlsConfig`; `internal/relay/run.go` `Run`, `loadCertificatePair`; `internal/relay/configwatch.go` `startConfigWatch`, `(*configWatcher).reloadCertificate` |
| Authentication by relay API key | Implemented | `internal/relay/keyset.go`, `internal/relay/server.go`, `relayusers.File.KeySet` |
| Registration, supersession and keepalive | Implemented | `internal/relay/register.go` |
| Dialing, joining and splicing | Implemented | `internal/relay/dial.go`, `internal/relay/splice.go` |
| Per-user, per-connection and relay-wide limits | Implemented | `internal/relay/limits.go` |
| Configuration file and its reload | Implemented | `internal/relay/config.go` `LoadConfig`; `internal/relay/configwatch.go` `startConfigWatch`, `(*configWatcher).applyConfig` |
| Users and keys file and its reload | Implemented | `internal/relay/relayusers/file.go` `Load`, `Template`, `File.KeySet`, `File.Digest`, `Digest`; `internal/relay/relayusers/edit.go` `Issued`, `IssueKey`; `internal/relay/relayusers/replace.go` `Replace`; `internal/relay/userswatch.go` `startUsersWatch`, `(*usersWatcher).compare`, `(*usersWatcher).reload`, `(*usersWatcher).retry`; `internal/relay/userswatch_testenv.go`, `internal/relay/userswatch_release.go`; `internal/relay/keyset.go` `swapKeySet`; `internal/relay/server.go` `replaceKeySet`, `closeKeyInvalid` |
| Connection log | Implemented | `internal/relay/connlog.go`; `internal/relay/leg.go` `(*leg).handshakeFailureReason`; `internal/relay/server.go` `tlsConfig` |
| Status record file and version check | Implemented | `internal/relay/status.go` `Status`, `Status.UsersDigest`, `ReadStatus`, `startStatus`; `internal/relay/versioncheck.go` `startVersionCheck` |
| `peers relay` commands | Implemented | `cmd/peers/relay_cmd.go`, `internal/relay/relayusers/edit.go`, `internal/relay/relayusers/replace.go` `Replace`, `internal/relay/adoption.go` `WaitAdopted`, `ChangeKind` |
