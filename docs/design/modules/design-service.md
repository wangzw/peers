# service

`service` is the package `internal/service`: it installs, controls and removes the two kinds of [peers service](../../glossary.md), the Broker service and the relay service, at the system level and at the user level, and it owns the service definitions the service manager (systemd on Linux, launchd on macOS) starts them from. It decides which level a command acts on, writes each definition in this binary's format, waits until a service it started is ready, rewrites every installed definition of a level after an update, and removes services and their data on uninstallation. It knows no Broker or relay internals: whether a started Broker or relay is ready is answered by probes the caller injects. The mental model is a two-by-two grid of service slots, kind by level, each slot holding at most one definition file that names one binary and carries no level, with the level of every operation fixed by the account that runs the command.

On first reading, take Core Concepts, Responsibilities, External Interface Contract and the Worked Example in order; Core Data Structures, the remaining flows and Error and Failure Semantics are reference. The update procedure that calls this module's rewrite and restart operations is in [update](design-update.md).

## Core Concepts

A host runs at most one service of each kind at each level. The system level is managed by root, and its services run as the account their definitions name: the system Broker as root and the relay as the relay account. The user level of an account runs as that account and is managed by it. The service manager keys a service by its definition's location and name (the unit name, or the launchd label in a domain), so the kind and the level of a slot are fixed by where its definition lives, not by anything inside it.

The level of a service-management command follows from the account that runs it: run as root, which includes `sudo`, the command acts on the system level; run as any other account, on that account's user level ([ADR-level-from-account](../../adr/adr-level-from-account.md), `REQ-broker-config-096`, `REQ-broker-config-088`). No command accepts a parameter that selects a level, and no definition passes one to the process it starts (`REQ-broker-config-097`, `REQ-broker-config-120`). `peers-broker run` and `peers-relay run` apply the same rule when the service manager starts one, so a definition installed at a level runs the service at that level because the service manager runs it as root or as the account. The kind follows from the program name, `peers-broker` for the Broker service and `peers-relay` for the relay service.

A definition names the binary it starts, and the binary's format decides what a definition contains. Only the binary that will run a service knows the definition it needs, so the definitions of a level are written by the `install` command of the binary being installed (`peers-broker install` or `peers-relay install`), and after an update by the new binary's post-update step, which rewrites in place every definition installed at the caller's level ([ADR-post-update-contract](../../adr/adr-post-update-contract.md)).

## Responsibilities

- Determine the level of a service-management command from the effective user id of the process that runs it: 0 is the system level, any other is that account's user level (`REQ-broker-config-096`, `REQ-broker-config-088`, `REQ-broker-config-115`, `REQ-broker-config-118`, `REQ-broker-config-119`).
- Install the Broker service or the relay service at that level: generate the kind's configuration file and, for the relay, its users and keys file when absent, create the kind's data directory, check the kind's listen address, write and register the definition, start the service and wait until it is ready; install the relay service without starting it when its configuration does not set `relay.address`, and state what to set and how to start it (`REQ-broker-config-040`, `REQ-broker-config-050`, `REQ-broker-config-063`, `REQ-broker-config-064`, `REQ-broker-config-080`, `REQ-broker-config-090`, `REQ-broker-config-103`, `REQ-broker-config-123`).
- Generate the Broker configuration file of the level without installing a service, for an installation by the install script that registers none: created exclusively from `config.Template`, owned by the account that runs the command, mode `0600` at both levels, in a directory created with `0700` (user) or `0755` (system); an existing file is left unchanged (`REQ-broker-config-131`).
- At the system level, provide the admin group when installing the Broker service and make it the group of a newly generated Broker configuration file; installing the relay service creates no group and grants none on the relay's files ([ADR-admin-group](../../adr/adr-admin-group.md), `REQ-broker-config-043`, `REQ-broker-config-124`, `REQ-relay-062`, `REQ-relay-063`).
- Start, stop and restart one service of the level, and remove it, reporting the kind and level acted on; fail with a `sudo` hint when the caller's user level has no such service and the system level has one (`REQ-broker-config-055`, `REQ-broker-config-081`, `REQ-broker-config-082`, `REQ-broker-config-100`, `REQ-broker-config-101`, `REQ-broker-config-102`, `REQ-broker-config-104`, `REQ-broker-config-105`, `REQ-broker-config-107`, `REQ-broker-config-116`, `REQ-broker-config-117`).
- Answer whether a service of a kind is installed at a level, which binary its definition starts, and whether the service manager runs it with which main process id; these answers feed the update procedure and `peers uninstall`.
- Show the relay service's own condition from the service manager and the relay's status record (`REQ-broker-config-108`, `REQ-broker-config-113`, `REQ-broker-config-114`, `REQ-update-013`, `REQ-update-019`).
- Rewrite, as the post-update step of the new binary, the definitions installed at the caller's level in this binary's format: the Broker's, and the relay's while the level's relay configuration sets `relay.address`, or only the relay's start command while it does not; keep what the user added, and restore them when the step fails (`REQ-update-009`, `REQ-update-010`, `REQ-update-042`, `REQ-update-044`).
- Save and restore the definitions of a level byte for byte for the update procedure's rollback, and report on Linux whether the service manager has loaded the definitions on disk (`REQ-update-011`).
- For a system-level update, list the host's accounts and read, without changing anything, each account's user-level definitions, reporting those that start a given binary with the command group of v0.5.0 to v0.10.0 (`REQ-update-047`).
- Uninstall a level with `peers uninstall`: remove both services, the binaries their definitions start, the caller's MCP registration, completions, man pages and the runtime directory, and on request the data of both kinds, the account's chat sessions included at the user level; touch no account's peers data directory at the system level (`REQ-broker-config-051` through `REQ-broker-config-054`, `REQ-broker-config-092`, `REQ-broker-config-093`, `REQ-broker-config-125` through `REQ-broker-config-128`).

### Non-Responsibilities

- It does not run a Broker or a relay. `peers-broker run` hands the process to [broker](design-broker.md) and `peers-relay run` to [relay](design-relay.md); this module only decides the level and the kind.
- It does not decide which running Broker a command talks to; that is the account selector of [localclient](design-localclient.md) (`REQ-broker-config-098`, `REQ-broker-config-099`).
- It does not download, verify or replace a binary and does not decide when services restart during an update; [update](design-update.md) does, and calls this module's operations.
- It does not define the content of the configuration files it generates: the Broker's template comes from [config](design-config.md) and the relay's two templates from [relay](design-relay.md), injected through `Options`.
- It does not define the relay status record; [relay](design-relay.md) writes it and this module reads the fields named under Core Data Structures.
- It does not install the binary or register the MCP adapter; the install script does, and calls `peers-broker install` for the Broker service (`REQ-broker-config-041`, `REQ-broker-config-083`). The script's design is described under Core Algorithms and Flows because its only service step is this module's command.

## External Interface Contract

### Commands

| Command | Acts on | Purpose |
|---|---|---|
| `peers-broker install [--admin-group <name>]` | Level of the caller | Install, register and start the Broker service. `--admin-group` applies only to the system-level Broker service and is a usage error when not run as root |
| `peers-relay install` | Level of the caller | Install, register and start the relay service |
| `peers-broker start`, `stop`, `restart`; `peers-relay start`, `stop`, `restart` | Level of the caller | Control one service of the level |
| `peers-broker remove`, `peers-relay remove` | Level of the caller | Stop the service, unregister it and delete its definition; configuration and data stay |
| `peers-relay status [--json]` | Level of the caller | Show the relay service's kind, level, condition, version, counters and update hint |
| `peers-broker run [--listen <address>] [--allow-degraded]`, `peers-relay run` | Level of the caller | Run the Broker or the relay in the foreground; `--listen` and `--allow-degraded` apply to the Broker only |
| `peers uninstall [--purge] [--yes]` | Level of the caller | Remove both services of the level, the installation files, and on request the data of both kinds |
| `peers internal post-update` (hidden) | Level of the caller | The post-update step, a cross-version contract (below) |
| `peers internal write-config` (hidden) | Level of the caller | Generate the Broker configuration file of the level when it is absent and print `<path> (generated)` or `<path> (kept)`; the install script runs it when it registers no service |

`peers-broker status`, `audit`, `online` and `offline` talk to the Broker the account selector chooses and are specified in [broker](design-broker.md). No service subcommand of `peers-broker` or `peers-relay` defines `--system` or `--user`; given one, cobra reports an unknown flag and the command exits 2 with nothing changed (`REQ-broker-config-097`).

Output of the control commands, written to standard output; `<kind>` is `Broker` or `relay` and `<level>` is `user` or `system`:

| Event | Line |
|---|---|
| Started, stopped, restarted | `The <level>-level <kind> service has started.`, `… has stopped.`, `… has restarted.` |
| Removed, by `peers-broker remove` or `peers-relay remove` and by `peers uninstall` alike | `Removed the <level>-level <kind> service (<unit name or launchd label>).` |
| Nothing to remove, by `peers-broker remove` or `peers-relay remove` and by `peers uninstall` alike | `No <kind> service is installed at the <level> level; nothing was removed.` |
| Broker service running degraded after `install`, `start` or `restart` (standard error, exit 3) | `The Broker is running degraded; run [sudo ]peers-broker status to see why and how to fix it.` |

`sudo ` is written when the level is system. The degraded sentence names neither the reason nor the fix (`REQ-broker-config-104`), and no output of `install`, `start` or `restart` states whether the Broker is offline (`REQ-broker-config-117`). `peers-broker remove` or `peers-relay remove` with nothing installed at the level, the system level included, exits 0 with the nothing-to-remove line, except in the case below.

When `start`, `stop`, `restart` or `remove` run by an account other than root find no service of the kind at that account's user level and one at the system level, the command exits 1 with `no <kind> service is installed at the user level, but one is installed at the system level; run it with sudo: sudo <program> <command>` and changes nothing (`REQ-broker-config-101`). Otherwise `start`, `stop` and `restart` with nothing installed at the level exit 1 with `no <kind> service is installed at the <level> level; install it with [sudo ]<program> install` (`REQ-broker-config-100`, `REQ-broker-config-116`).

Exit codes of these commands: 0 success; 1 failure, the reason on standard error; 2 usage error; 3 the Broker service is installed and running but the Broker runs degraded (`REQ-broker-config-064`, `REQ-broker-config-102`).

`peers internal write-config` takes no argument: any argument, `--system` and `--user` included, writes `peers internal write-config: unexpected argument "<argument>"` to standard error and exits 2 with nothing written (`REQ-broker-config-097`); a failure writes `peers internal write-config: <reason>` and exits 1. Unlike `peers internal post-update` it is no cross-version contract: only the install script of the same release archive runs it.

### Go interface

The callers are `cmd/peers` and [update](design-update.md). The signatures are a sketch; names that carry the design are kept.

```go
type Kind int  // KindBroker, KindRelay
type Level int // LevelUser, LevelSystem

func LevelOf(euid int) Level // 0 is LevelSystem

type Options struct {
    Kind  Kind
    Level Level
    Exe   string // the client binary; a definition starts progname.Path(Exe, prog)
    LookupAccount func(name string) (accountdb.User, error) // nil uses accountdb.LookupName
    // Injected by cmd/peers; the module imports neither broker nor relay.
    Ready  func(ctx context.Context, mainPID int) (ReadyState, error) // ReadyState{Ready, Degraded}; Broker: local socket answers from mainPID, then Status; relay: status record names mainPID
    Relay  RelayHooks                                                 // the relay module's names, paths, templates, address check and status readers
    ...                                                               // command runner, filesystem root and clocks for tests
}

type RelayHooks struct {
    Paths          func(euid int) RelayPaths                // relay.PathsFor
    Account        func() (user, group string)              // relay.Account
    ConfigTemplate func() []byte                            // relay.ConfigTemplate
    UsersTemplate  func() []byte                            // relayusers.Template
    AddressSet     func(configFile string) (bool, error)    // whether the file sets relay.address; an error only when the file cannot be read or does not parse
    Listen         func(configFile string) (string, error)  // the effective relay.listen
    ReadStatus     func(statusFile string) (RelayStatus, error)
    V1StatusFiles  func(level Level) []V1StatusFile         // the status record paths a relay of protocol version 1, or one holding under a version 1 definition, writes at the level
}

// V1StatusFile is a status record path such a relay writes and the reader of
// the record at it.
type V1StatusFile struct {
    Path string                                 // the record's path
    Read func(path string) (RelayStatus, error) // reads the record at path with that path's owner rule
}
}

// RelayAccount describes the unprivileged account a system-level relay runs as
// and the group of its own.
type RelayAccount struct {
    User, Group string
    UID, GID    uint32
    Created     bool // this call created the account
}

// EnsureRelayAccount creates the relay group and account when they do not
// exist, reuses ones that satisfy the installation's rules, and records what
// the installation created. It runs at the system level as root only.
func EnsureRelayAccount(ctx context.Context, opts Options) (RelayAccount, error)

// BrokerReady builds the Broker's readiness probe from its socket peer check and
// its status reader.
func BrokerReady(opts Options, status func(socketPath string) (DegradedState, bool, error)) func(ctx context.Context, mainPID int) (ReadyState, error)
// RelayReady builds the relay's readiness probe from its status record.
func RelayReady(opts Options) func(ctx context.Context, mainPID int) (ReadyState, error)

// RelayReport is what the update procedure reads from the relay status record.
type RelayReport struct {
    PID     int    // the pid the record names
    Version string // the record's version without a leading v
}
// ReadRelayReport reads the level's record and then each version 1 record that
// V1StatusFiles names, and reports the process of the first that names a live
// process; it compares neither the pid with the service's main process id nor
// the version with another, which the update procedure does.
func ReadRelayReport(Options) (RelayReport, error)

func Install(Options) (Result, error)
func CreateConfig(Options) (Result, error) // the Broker configuration file alone, no service; sets Result.ConfigPath and Result.ConfigNew
func Start(Options) (Result, error)
func Stop(Options) (Result, error)
func Restart(Options) (Result, error)
func RestartNoWait(Options) (Result, error) // issues the restart and returns without the readiness wait
func RestartPossible(Options) error         // user-level macOS only: whether this session can restart the running service
func LocalSocketPath(Options) string        // the level's local socket, the one the readiness wait probes
func Remove(Options) (Result, error)

func RuntimeDir(euid int) string // config.RuntimeDir: for cmd/peers, which may not import config
func CheckRuntimeDir() error     // config.CheckRuntimeDir: for cmd/peers, which may not import config

func Installed(Options) (bool, error)
func DefinitionBinary(Options) (path string, ok bool, err error)
func MainPID(Options) (pid int, running bool)

// Update support, called by the update procedure and the post-update step.
func SaveDefinitions(Options) (Saved, error) // bytes and mode of every installed definition of Options.Level
func (Saved) Restore() error               // write them back atomically, then reload on Linux
func RewriteDefinitions(Options) error     // the post-update step's work; Options.Exe names this binary
func DefinitionsLoaded(Options) error      // Linux: every installed unit is loaded as its file and drop-ins declare
func FindRemovedPathDefinitions(ctx context.Context, o Options, target string) (defs []RemovedPathDefinition, problems []RemovedPathProblem) // system-level update: other accounts' definitions that start target with a command group this release no longer accepts

// Uninstallation support.
func PurgeData(Level, Options) (removed []string, err error)
```

The module promises its callers the paths, names and definition contents under Core Data Structures, the command output above and the post-update contract below. Everything else is internal. `DefinitionBinary` returns the program-name link a definition starts, and its callers resolve it to the client binary with `progname.ClientBinary`.

`FindRemovedPathDefinitions` takes the system level's `Options` and the target path and returns each qualifying definition — the account, the kind, the definition path, the binary the definition names and the program whose `install` reinstalls it — together with the problems it met: the account list, or a definition with its path and reason. `Options` gains the seam that lists the accounts, which runs the platform command when it is nil.

### The post-update contract

The update procedure of the binary being replaced runs the new binary's hidden subcommand once, after the replacement and before any restart. Its name, arguments, effect and exit codes are a contract between consecutive releases ([ADR-post-update-contract](../../adr/adr-post-update-contract.md)):

- Invocation: `<new binary> internal post-update`, with argv[0] fixed to `peers` so the client tree runs, with no positional argument and no required option, working directory `/`, environment inherited from `peers update`. The step acts on the level of the account that runs it: the system level as root, that account's user level otherwise. It accepts no option that selects a level: `--system` and `--user`, alone or with a value attached by `=`, are usage errors, and the step exits 1 and changes no definition (`REQ-broker-config-097`).
- Effect: ensure the `peers-broker` and `peers-relay` links exist beside the binary, then rewrite in place, in this binary's format and naming this binary's links, the Broker's definition and, while the level's relay configuration sets `relay.address` (which it asks through the relay hook `AddressSet`), the relay's. While the configuration does not set it or cannot be read or parsed, it rewrites only the relay definition's start command to the `peers-relay` link and leaves the rest of that definition, its files, owners and directories as they are, so a relay of a release with relay protocol version 1 holds without serving once the caller restarts it and says what its operator must do; a relay definition with no start command to rewrite fails the step and is rolled back. A slot whose definition file does not exist is left empty; no definition file is created or deleted. A systemd drop-in directory is never touched, and a plist's `EnvironmentVariables` dictionary is carried into the rewritten plist, so a proxy variable an administrator put there survives the update (`REQ-broker-config-158`). On Linux the step then runs `systemctl daemon-reload` (with `--user` at the user level). On macOS it runs no `launchctl` command: a running service loads the rewritten plist when the caller restarts it, and a stopped service when it is next started.
- Failure: the step restores every definition it rewrote to its bytes and mode before the call, runs `daemon-reload` again on Linux, writes one line `peers internal post-update: <reason>` to standard error and exits 1.
- Exit codes: 0 the definitions are rewritten and, on Linux, reloaded; 1 any failure, usage errors included; 2 never produced by the step. A binary without the subcommand exits 2 through cobra's unknown-command path, and the caller reads 2 as "no post-update step" and continues (`REQ-update-010`).
- Evolution: a later release may add only optional options, written `--name=value`, and none named `--system` or `--user`. The step ignores any other option name, together with a value attached by `=`; a positional argument, including a value written apart from its option name, is a usage error and exits 1.
- The step starts, stops, restarts, enables and disables nothing, creates no account, writes no configuration file and reads only the level's relay configuration, to learn whether `relay.address` is set.

## Dependencies

`service` references `config` (paths, the runtime directory rule, the Broker configuration template and `broker.listen`), `accountdb` for group lookups ([ADR-account-database-source](../../adr/adr-account-database-source.md)), `procsig` to test whether a process id is alive, and `progname` for the program-name links and the path of each definition's start command ([ADR-program-names](../../adr/adr-program-names.md)). `DefaultOptions` and the user-level `PostUpdateOptions` take the account's home directory from `config.HomeDir`, the account database entry of the real uid with `$HOME` as the fallback. It references neither `broker` nor `relay`: `cmd/peers` injects the readiness probes and the relay module's paths, templates, address check and status readers. An import of `relay` would close a cycle, since `relay` and `broker` use the version checker of `update` and `update` uses `service`. It is referenced by `cmd/peers` and `update`. The direction keeps the service package below every process it manages and satisfies the architecture's bottom-up dependency rule. The service managers are reached only through their command-line tools, `systemctl` and `launchctl`.

## UML Diagrams

The state diagram shows one service slot, one kind at one level, as the service manager sees it. Every transition is a command of this module except boot or login, where the service manager starts every enabled Linux unit and every plist launchd finds in its directories. `install` of the relay service without `relay.address` set leads to `disabled`, a definition the service manager knows but does not start at boot or login; `start` enables before it starts, so it leaves `disabled` for `running`. `stop` keeps the service enabled, so a stopped service starts again at the next boot or login. An update changes no state in this diagram: a running service is restarted and stays running, a stopped or disabled one stays as it is.

```mermaid
stateDiagram-v2
    [*] --> NotInstalled
    NotInstalled --> Running: install
    NotInstalled --> Disabled: peers-relay install without relay.address
    Disabled --> Running: start
    Running --> Stopped: stop
    Stopped --> Running: start, restart, boot or login
    Running --> Running: restart, update
    Running --> NotInstalled: remove, uninstall
    Stopped --> NotInstalled: remove, uninstall
    Disabled --> NotInstalled: remove, uninstall
```

## Core Data Structures

### Names and Paths

Every path below is fixed and read by other components: the install script reads the Broker definition to find the binary's directory, `peers uninstall` and the update procedure read both kinds' definitions, and the website's file reference lists them.

| Item | User level | System level |
|---|---|---|
| Broker unit (Linux) | `$XDG_CONFIG_HOME/systemd/user/peers.service`, `~/.config` when `XDG_CONFIG_HOME` is empty or not absolute | `/etc/systemd/system/peers.service` |
| Relay unit (Linux) | `$XDG_CONFIG_HOME/systemd/user/peers-relay.service` | `/etc/systemd/system/peers-relay.service` |
| Broker plist (macOS), label `io.github.wangzw.peers` | `~/Library/LaunchAgents/io.github.wangzw.peers.plist`, domain `gui/<uid>` | `/Library/LaunchDaemons/io.github.wangzw.peers.plist`, domain `system` |
| Relay plist (macOS), label `io.github.wangzw.peers.relay` | `~/Library/LaunchAgents/io.github.wangzw.peers.relay.plist` | `/Library/LaunchDaemons/io.github.wangzw.peers.relay.plist` |
| Broker configuration, data, audit log | `~/.peers/config.yaml`, `~/.peers/relays.yaml`, `~/.peers/`, `~/.peers/state/audit.log` and the rotated generations `audit.log.<n>` | `/etc/peers/config.yaml`, `/etc/peers/relays.yaml`, `/var/lib/peers/`, `/var/log/peers/audit.log` and the rotated generations `audit.log.<n>` |
| Relay configuration file | `~/.peers/relay.yaml`, the account's, mode `0600` | `/etc/peers/relay.yaml`, root and the relay group, mode `0640` |
| Relay users and keys file | `~/.peers/relay-users.yaml`, the account's, mode `0600` | `/etc/peers/relay-users.yaml`, root and the relay group, mode `0640` |
| Relay data directory | `~/.peers/relay/`, or the directory `relay.data_dir` names, which the installation does not create, mode `0700` | `/var/lib/peers-relay/`, or the directory `relay.data_dir` names, which the installation does not create, the relay account, mode `0700` |
| Relay runtime files | `relay.lock`, `relay-status.json` in the account's runtime directory | `/run/peers-relay/` on Linux, `/var/lib/peers-relay/run/` on macOS, the relay account, mode `0700` for the directory and `0600` for the files |
| Relay account record | none | `/var/lib/peers/relay-account`, root, mode `0600` |
| Runtime files | `broker.sock`, `handoff.sock`, `broker.lock`, `update.lock` in the account's runtime directory | the same names in `/run/peers/` (macOS `/var/run/peers/`); `handoff.sock` has the local socket's mode and group, is removed when the Broker stops, and an embedded Broker creates none |
| Broker run log | Linux `journalctl --user -u peers.service`; macOS `~/Library/Logs/peers/broker.log`, with `broker.log.1` through `broker.log.3` beside it and each file at most 10 MiB | Linux `journalctl -u peers.service`; macOS `/var/log/peers/broker.log`, with `broker.log.1` through `broker.log.3` beside it and each file at most 10 MiB |
| Relay run log | Linux `journalctl --user -u peers-relay.service`; macOS `~/Library/Logs/peers/relay.log`, with `relay.log.1` through `relay.log.3` beside it and each file at most 10 MiB | Linux `journalctl -u peers-relay.service`; macOS `/var/log/peers-relay/relay.log`, the relay account, mode `0600`, in `/var/log/peers-relay/` (relay account, mode `0700`), with `relay.log.1` through `relay.log.3` beside it and each file at most 10 MiB |
| Chat sessions | `~/.peers/chat/` | none |
| Program-name links | `peers-broker` and `peers-relay` beside the binary, relative symbolic links to it | the same, beside a root-owned binary |

Every creator of the program-name links applies one rule, and a client whose base name is `peers-broker` or `peers-relay` is refused: an absent name is created, a link whose target text equals the client's base name is not written, any other symbolic link is replaced, and any other file makes the step fail; hard links are refused ([ADR-program-names](../../adr/adr-program-names.md)). A failure after the first link changed leaves that link. At the system level the link sits beside the binary, so whoever can replace the link can already replace the binary.

The runtime directory follows [config](design-config.md)'s rule, except the system-level relay's own runtime directory above. The relay's files lie in the same level's configuration and data directories as the Broker's and share no path with them (`REQ-broker-config-090`). At the system level the relay's two files belong to root and the relay group with mode `0640`, so the relay account reads them and can change neither, and the admin group grants nothing on them (`REQ-relay-062`).

### Service Definitions

Start commands carry no level parameter (`REQ-broker-config-120`):

| Kind | Linux `ExecStart`, macOS `ProgramArguments` |
|---|---|
| Broker | `<link>/peers-broker run --allow-degraded` |
| Relay | `<link>/peers-relay run` |

`<link>` is the directory of the installed binary, where its program-name links sit; the process's argv[0] is the link path, so the program name reaches the binary and chooses its tree ([ADR-program-names](../../adr/adr-program-names.md), `REQ-broker-config-151`). In a unit the path is written in the escaped form the install script decodes (`%` and `$` doubled, and in the double-quoted form `\` and `"` escaped). The definitions contain:

| Definition | Content besides the start command |
|---|---|
| Broker user unit | `Type=simple`, `Restart=always`, `RestartSec=5`, `UMask=0077`, `WantedBy=default.target` |
| Broker system unit | `Wants=` and `After=network-online.target`, `Type=simple`, `Restart=always`, `RestartSec=5`, `UMask=0022`, `NoNewPrivileges=yes`, `TasksMax=8192`, `LimitNOFILE=65536`, `WantedBy=multi-user.target` |
| Relay user unit | `Type=simple`, `Restart=always`, `RestartSec=5`, `UMask=0077`, `LimitNOFILE=65536`, `WantedBy=default.target` |
| Relay system unit | `User=peers-relay`, `Group=peers-relay`, `Wants=` and `After=network-online.target`, `Type=simple`, `Restart=always`, `RestartSec=5`, `UMask=0077`, `NoNewPrivileges=yes`, `AmbientCapabilities=CAP_NET_BIND_SERVICE`, `CapabilityBoundingSet=CAP_NET_BIND_SERVICE`, `TasksMax=4096`, `LimitNOFILE=65536`, `ProtectSystem=strict`, `ProtectHome=yes`, `PrivateTmp=yes`, `PrivateDevices=yes`, `RuntimeDirectory=peers-relay`, `RuntimeDirectoryMode=0700`, `RuntimeDirectoryPreserve=yes`, `ReadWritePaths=/var/lib/peers-relay`, `WantedBy=multi-user.target` |
| Broker plists | `RunAtLoad`, `KeepAlive`, `Umask` 63 (user) or 18 (system), `ProcessType` `Background` (user), `UserName` `root` (system), standard output and error to the Broker run log, `EnvironmentVariables` `PEERS_RUN_LOG` naming that log file |
| Relay plists | `RunAtLoad`, `KeepAlive`, `Umask` 63, `ProcessType` `Background` (user), `UserName` `_peers-relay` and `GroupName` `_peers-relay` (system), `SoftResourceLimits` and `HardResourceLimits` with `NumberOfFiles` 65536, standard output and error to the relay run log, `EnvironmentVariables` `PEERS_RUN_LOG` naming that log file |

The system-level relay's definitions start it as the relay account and never as root (`REQ-broker-config-089`): the Linux unit sets `User=` and `Group=` and grants no capability but `CAP_NET_BIND_SERVICE`, so the relay can bind a port below 1024 and holds nothing else; the plist names the same account and group. The relay holds no capability on macOS either; that system lets an unprivileged process bind a port below 1024 on any address.

The system relay unit runs the process as the relay account (`REQ-broker-config-089`) while confining it: the file system is read-only except the relay's data directory and the runtime directory, and the capability set holds only `CAP_NET_BIND_SERVICE`, which binds a port below 1024. The unit adds only the default data directory, `/var/lib/peers-relay`, to its writable paths: a data directory `relay.data_dir` names elsewhere is read-only to the relay until a drop-in under `/etc/systemd/system/peers-relay.service.d/` adds `ReadWritePaths=<dir>`, and it must not lie under `/home`, `/root` or `/run/user`, which `ProtectHome=yes` hides; a container without systemd needs nothing. The Broker's system unit carries no such confinement and sets no `MemoryMax`, since its memory grows with the accounts it serves and is bounded inside the process. launchd has no per-service equivalent of a cgroup limit, and its `NumberOfProcesses` counts per user id, so no plist limits processes.

### State at a Glance

The state of a service slot is computed on demand from the definition file and the service manager; this module stores none. The system level's definition lives under `/etc/systemd/system` or `/Library/LaunchDaemons` and the user level's under the account's configuration directory. In a `peers_testenv` build with `PEERS_TEST_SYSTEM_ROOT` non-empty the system level resolves its definition under that root and the host's service manager is not asked about it, so a test host sees no system installation of the developer's; a release build contains none of this code. That root covers only the definition file and the installed check: the paths a system-level installation or uninstallation writes stay absolute, namely the configuration file and log directory, the removal paths of `/etc/peers` and `/var/lib/peers`, the administration-group and relay-account records under `/var/lib/peers`, the relay's `/etc/peers/relay.yaml` and `/var/lib/peers-relay`, and `uninstall`'s kept paths. A test of a system-level installation or uninstallation therefore runs in a container, not on the test host.

| State | What it means | What the service manager is doing | Mental image |
|---|---|---|---|
| not installed | No definition file exists and the service manager neither loads nor enables one under the kind's name | Nothing | An empty slot |
| disabled | A definition is registered but not enabled: the relay service installed while its configuration did not set `relay.address`, or a service whose install failed after registration | Keeping the definition without starting it, also at boot or login | A plugged-in machine with its switch taped off |
| stopped | A definition is registered and enabled, no process runs | Waiting for the next boot or login, or a `start` | A machine switched off at the wall but set to come on in the morning |
| running | The service manager reports a main process id for the service | Supervising the process and restarting it if it exits | A machine running under a watchman |

Readiness is a property of `running`, checked by the injected probe: the Broker is ready when its local socket at the level answers from the main process id, and the relay when its status record names the main process id.

### The Relay Status Record Fields Read Here

[relay](design-relay.md) defines `relay-status.json` in the runtime directory of the relay's level. This module reads these fields and ignores the rest: `pid`, `version`, `available_version`, `started_at`, `updated_at`, `listen`, `address`, `tls`, `self_signed_not_after`, `users`, `keys`, `pending_restart`, `connections`, `unauthenticated`, `evictions`, `registrations`, `pending_dials`, `relayed_connections`, `max_relayed_connections`, `throttled_connections`, `relay_throttled_connections`, `bytes_forwarded`, `memory`, `usage`, `warnings`. The module looks for the record at the level's path, then at each version 1 path the relay hook `V1StatusFiles` names for the level, where a relay holding under a version 1 service definition writes it, and reads each through the relay module's reader; the status display, the readiness probe and the relay report use this lookup. A record counts as describing the running relay service only when `pid` equals the main process id the service manager reports and that process is alive (`procsig.Alive`); a record that fails this test is ignored. A record whose `listen` is empty describes a relay that holds: it runs and serves nothing.

`memory` carries `available`, `source`, `required`, `share` and `per_relayed_connection`. `usage` holds one record per relay user with `user`, `registrations`, `relayed_connections`, `control_connections`, `bytes_sent`, `relayed_connections_opened`, `throttled_ms` and `since`, and, only for a relay user with a traffic quota, `quota`, `quota_used` and `quota_resets_at`; this module reads the quota members. The status display shows `bytes_forwarded`, `memory.per_relayed_connection` and the usage records only while the record describes a running relay, in the `bytes forwarded:` and `memory:` lines and the `Usage` section, whose `QUOTA` column shows `<used> / <quota>` for a relay user with a quota and `-` otherwise; the relay user list reads the same quota members, shows the same `QUOTA` column and adds `quota`, `quota_used` and `quota_resets_at` to its JSON while the relay runs. Relay user names from the record are escaped like every other text from it.

## Core Algorithms and Flows

### Worked Example

Account `alice` on a Linux host has nothing installed. She installs a user-level relay service, sets `relay.address` and starts it.

| Step | Command or event | On disk | Service manager |
|---|---|---|---|
| 1 | `peers-relay install` as `alice` | `~/.local/bin/peers-broker` and `~/.local/bin/peers-relay` created as relative links to `peers`; `~/.peers/relay.yaml` and `~/.peers/relay-users.yaml` generated (`0600`, owned by `alice`, no `relay.address` set), `~/.peers/relay/` created (`0700`), `~/.config/systemd/user/peers-relay.service` written with `ExecStart=/home/alice/.local/bin/peers-relay run` | `daemon-reload`; unit known, not enabled, not started: disabled |
| 2 | `alice` sets `relay.address` in `~/.peers/relay.yaml` | `relay.yaml` sets `relay.address` | Unchanged |
| 3 | `peers-relay start` | — | `systemctl --user enable peers-relay.service`, then `start`; main process id 4242 |
| 4 | The relay binds `:17444` and writes its status record | `relay-status.json` with `pid` 4242 in `alice`'s runtime directory | Running |
| 5 | The start command reads the record, finds `pid` 4242 equal to the main process id, prints `The user-level relay service has started.` | Unchanged | Running |
| 6 | `sudo peers-broker install` by `alice` | `/etc/peers/config.yaml` generated, group `peers`, mode `0660`; `/etc/systemd/system/peers.service` written | System Broker running; `alice`'s relay untouched |

Step 1 prints the relay summary, whose first line ends in `not started)`, and closes with `The relay service was not started: /home/alice/.peers/relay.yaml does not set relay.address.` and `Set relay.address there to the host:port Brokers use to reach this relay, then run peers-relay start.`. At step 6 `sudo` makes the command act on the system level, so the relay slot of `alice`'s user level and the Broker slot of the system level are separate.

### Installing a Service

Common to both kinds, in order:

1. Determine the level from the effective user id; the program name gives the kind. Resolve the symbolic links of the running binary; refuse a binary under the temporary directory. Check no owner or write permission of the binary or its directories ([ADR-system-install-without-ownership-check](../../adr/adr-system-install-without-ownership-check.md)).
2. Ensure the `peers-broker` and `peers-relay` links exist beside the binary, applying the rule under Names and Paths ([ADR-program-names](../../adr/adr-program-names.md), `REQ-broker-config-150`). This runs before any other change, so a refused link leaves no relay account or group, configuration file, definition or service-manager command behind.
3. For the system-level relay, create or reuse the relay account and group before any file is written (`EnsureRelayAccount`, below). Then generate missing files, each created exclusively and left unchanged when it exists: the Broker writes its configuration from `config.Template` (system: root, the admin group, `0660`; user: the account, `0600`) (`REQ-broker-config-040`); the relay writes its configuration and its users and keys file from the relay module's templates (system: root, the relay group, `0640`; user: the account, `0600`) and creates its data directory with `0700`.
4. Precheck the kind's listen address, `broker.listen` or `relay.listen` (whose default follows `relay.tls` and `relay.address`: with `self_signed`, `:443` when `relay.address` names no port and `:17444` when it names one, and `127.0.0.1:17444` with `off`), by binding and releasing it; a relay whose configuration does not set `relay.address` is not prechecked, because it does not start. When the address is occupied, identify the occupant: only when the service manager's main process id for this slot equals the occupant's process id is it this service (a reinstall), which is stopped and waited for until the address is free, at most 20 seconds; any other occupant fails the installation with the address, `already in use`, the configuration file and the key, and registers nothing (`REQ-broker-config-103`).

    A user-level relay whose listen port is below 1024 and cannot be bound for lack of privilege fails with the remedy of [relay](design-relay.md)'s Error and Failure Semantics, followed by `, and run peers-relay install again`.
5. Write the definition starting the kind's link and register it with the service manager (below per platform). A reinstall keeps a systemd drop-in directory, which the installation never touches, and carries a plist's `EnvironmentVariables` into the rewritten plist, so proxy variables an administrator put there survive it (`REQ-broker-config-157`).
6. Decide whether to start. The Broker service always starts. The relay service starts only when its configuration sets `relay.address`, which it asks through the `AddressSet` hook; otherwise the definition stays registered and disabled, a running relay service of the slot is stopped and disabled, and the summary closes with the two lines of the Worked Example (`REQ-broker-config-123`).
7. Wait for readiness with the injected probe, at most 20 seconds (`readyBound`), covering the service's startup and launchd's 10-second throttle. For the Broker, a degraded run keeps the service installed and running and exits 3 (`REQ-broker-config-064`).
8. Print the summary.

A readiness timeout fails the installation; the error names the run log and folds in the `error` field of the last `startup_failed` record the service wrote after this installation began (Linux: `journalctl --since` bounds the query, then record times are compared; macOS: record times in the log file are compared). Without such a record it gives the service manager's state and last exit status (`systemctl show -p ActiveState -p SubState -p ExecMainStatus`, or `state` and `last exit code` of `launchctl print`) (`REQ-broker-config-049`). The relay writes the same `startup_failed` record with an `error` field to its run log.

On Linux, step 5 writes the unit only after the precheck passes, then runs `daemon-reload`, `enable` and `restart` (with `--user` at the user level); `restart` starts a stopped service and swaps in the new binary on a reinstall. A relay installed without `relay.address` gets `daemon-reload` only.

On macOS, the user level uses only the `gui/<uid>` domain, and when that domain does not exist the installation fails before writing the plist, saying that a user service is installed in a graphical login session and a host without one uses `sudo`. The plist is written before the precheck, because a reinstall uses the same file to unload and reload. Whether the label is loaded is read with `launchctl print <domain>/<label>` before any change. After the precheck, `launchctl bootout <domain>/<label>` runs once; exit status 3 (not loaded) is ignored and any other error fails. The installation then polls `launchctl print` every 100 milliseconds until it reports the service gone, which only exit status 113 or the output `Could not find service` mean; when the address belonged to this service it keeps polling the address until it can be bound, the unload wait and the address wait sharing one 20-second limit. It then runs `launchctl enable <domain>/<label>` and `launchctl bootstrap <domain> <plist>`, retrying a bootstrap that exits 5 (it raced the teardown) every 200 milliseconds within its own 10-second limit (`bootstrapRetryBound`). The worst case is 50 seconds: unload and address wait, bootstrap retry, readiness. A relay installed without `relay.address` gets the plist written and `launchctl disable <domain>/<label>`, with no bootstrap, so launchd does not start it at the next login or boot either.

A failure after the definition was written or enabled leaves nothing that starts at boot or login: Linux runs `systemctl disable --now`; on macOS a plist created by this run is deleted, and one that existed before is kept with `bootout` and `launchctl disable`. The error says whether a service that was running was stopped and gives the command that restores it (`launchctl enable` then `bootstrap`, or the install command again, `peers-broker install` or `peers-relay install`). Configuration files and the Linux unit file are kept. A precheck failure on macOS deletes only a plist created by this run; on Linux it happens before the unit is written. When the occupant of the address is not this service, the installed service keeps running in its original state.

Before writing a Broker definition, the installation checks the local socket of the level: when a Broker answers and its process id differs from the service manager's main process id, or the service manager runs nothing, it is a foreign Broker and the installation refuses and says to stop it first.

The Broker summary (`REQ-broker-config-050`):

```
peers <version> Broker service installed (<level> level, starts at <login|boot>)
  binary:      <path>
  config:      <path> (generated|kept)
  admin group: <name> (created | existing | existing, members: <names> | existing, no members listed)
  run log:     <journalctl command | log file>
  audit log:   <path>
  start:       [sudo ]peers-broker start
  stop:        [sudo ]peers-broker stop
  restart:     [sudo ]peers-broker restart
  uninstall:   [sudo ]peers uninstall
```

The relay summary:

```
peers <version> relay service installed (<level> level, starts at <login|boot> | not started)
  binary:      <path>
  config:      <relay.yaml path> (generated|kept)
  users:       <relay-users.yaml path> (generated|kept)
  run log:     <journalctl command | log file>
  start:       [sudo ]peers-relay start
  stop:        [sudo ]peers-relay stop
  restart:     [sudo ]peers-relay restart
  remove:      [sudo ]peers-relay remove
  uninstall:   [sudo ]peers uninstall
```

`sudo ` appears at the system level; `admin group:` only for the system-level Broker service. When a system installation keeps an existing Broker configuration file, the command that hands it to the admin group, `chgrp <group> <path> && chmod 0660 <path>`, follows the summary on its own line.

The system-level relay installation runs the relay account step before any file is written (`REQ-broker-config-135`). The account and its group are named by `RelayHooks.Account`: `peers-relay` on Linux, `_peers-relay` on macOS. An existing account is reused only when its user id is not 0 and the relay group of the same name is its primary group; an existing group only when no member other than the account belongs to it, counting its member list and every account whose primary group it is. A missing account is created with the relay group as its primary group: `groupadd --system peers-relay`, then `useradd --system --gid peers-relay --home-dir /var/lib/peers-relay --no-create-home --shell /usr/sbin/nologin --comment "peers relay" peers-relay`. On macOS the group and the account take the first id from 200 to 400 free as both user id and group id; an existing group keeps its id, and when that id is already another account's user id the new account takes the first free id in that range instead, because a user id must be unique. The account's `UserShell` is `/usr/bin/false`, its `NFSHomeDirectory` `/var/lib/peers-relay`, its `RealName` `peers relay` and `IsHidden` 1. A missing `groupadd` or `useradd` fails the installation before anything is written. `/var/lib/peers/relay-account` records one line `account <name>` and one line `group <name>`, each only when this installation created it, written atomically as root with mode 0600; a later installation adds a line and never removes one, and a purge reads it before removing `/var/lib/peers` (`REQ-broker-config-124`).

After the account step the system-level installation writes the two files from the relay templates as root with the relay group and mode 0640 when they are absent, and gives an existing file that is root's with mode 0600 the relay group and mode 0640; any other state is left to the relay's own owner and mode check. It creates `/var/lib/peers-relay/` (relay account, relay group, 0700), on Linux `/run/peers-relay/` (same), on macOS `/var/lib/peers-relay/run/` (same) and `/var/log/peers-relay/` (relay account, relay group, 0700) with `relay.log` in it (relay account, relay group, 0600), because launchd opens a daemon's standard output and error as the job's user before it starts the program; `/var/log/peers` stays root:wheel 0750 for the Broker's log. Then it writes the definition, so the relay starts with every directory it needs (`REQ-relay-062`).

### The Admin Group

Installing the system-level Broker service provides the admin group ([ADR-admin-group](../../adr/adr-admin-group.md), `REQ-broker-config-043`). The name is `peers` unless `--admin-group` names another. A missing group is created (Linux `groupadd --system`, macOS `dseditgroup`), and on macOS only a record-not-found answer from the directory service counts as missing; any other lookup failure fails the installation. An existing group is reused without changing its members, with two refusals, both before any file is written. A group with gid 0 is always refused. A group is also refused when all of these hold: it existed before this run; `/var/lib/peers/admin-group` does not record its name; a new configuration file is about to be generated; `--admin-group` did not name it; and it lists members. The error lists the members and offers `--admin-group <name>` to accept them or another name. Members are the account database's supplementary members, the accounts whose primary group it is and, on macOS, nested groups; a failure to read them refuses. When `--admin-group` names the group or an existing configuration file is kept, the check and the member read are skipped. A created group's name is written to `/var/lib/peers/admin-group`.

### The Install Script

The release archive's `install.sh` puts the binary in place, creates the `peers-broker` and `peers-relay` links beside it, runs `peers-broker install` with it for the Broker service, and registers the MCP adapter for the account that runs it (`REQ-broker-config-041`, `REQ-broker-config-150`). Writing, starting and reinstalling the service definition stay the install command's job, which is idempotent, so the script makes no decision about the service itself. The remote install script downloads the release archive, verifies its SHA-256 and runs the archive's `install.sh`, which performs every check (`REQ-broker-config-042`).

Level. The script has its own `--system` and `--user` options. Without either it chooses: the system level when run as root; when it can ask on a terminal, `Upgrade the system installation? [Y/n]` if a system Broker definition exists on the host, otherwise `Install for every account on this host? [y/N]`; the user level when it cannot ask. Both options together are a usage error, and `--user` as root is refused with a hint to drop it. At the system level a run that is not root re-executes itself as `sudo sh <script> --via-sudo --system <arguments>`; without `sudo` on the host it exits non-zero, saying `sudo` is needed and suggesting `--user`. `--via-sudo` is internal: a run as root that carries it exits 4 wherever it would exit 1, because `sudo` itself exits 1 when it fails or cannot run the command ([REF-sudo](../../references.md)). The outer run maps 4 to `install.sh: the system installation did not complete.` and `Fix the error above and run the script again.`, 1 to `install.sh: the system installation did not complete: sudo did not run the installer.` and `Fix the problem sudo reported above, or pass --user for a user install.`, passes 0 and 3 through, and reports any other status N as `install.sh: the system installation did not complete: the installer exited with status N.`. Answering n to the upgrade question changes nothing, exits 0 and says the system installation was not changed (`REQ-broker-config-044` through `REQ-broker-config-048`).

The script expresses the level to `peers` only through its identity: the system-level run, already root, calls `"$prefix/peers-broker" install [--admin-group <name>]`, and the user-level run calls it as the account. It forwards only an administrator-given `--admin-group`, and at the system level asks whether to add the account that ran `sudo` to the admin group, defaulting to no (`--join-admin-group` adds it, `--no-admin-group` skips the question; without a terminal it does not add it and prints the command). When `peers-broker install` exits 3, the script still registers the MCP adapter and prints its own summary, then exits 3.

Binary directory. With `--prefix` the binary goes there. Without it, when a Broker definition of the level exists at the path the install command writes, it goes into the directory of the program-name link that definition starts, so a reinstall keeps an earlier `--prefix` and the service and the MCP registration name one binary; otherwise into `/usr/local/bin` (system) or `~/.local/bin` (user). The script reads the definition without running the binary being installed: on macOS the first element of `ProgramArguments` through `plutil`, on Linux the first field of `ExecStart`, decoded from the escaped forms the install command writes. When the definition cannot be read, names no absolute path, names a directory that does not exist or, at the user level, a directory the account cannot write or a binary another account owns, the script warns with `install.sh: warning:` naming the definition file and uses the default (`REQ-broker-config-070`). A system installation writes the binary owned by root, group 0, mode `0755`, creating a missing directory and its parents as root with `0755`, and checks no owner or permission of the directory or those above it ([ADR-system-install-without-ownership-check](../../adr/adr-system-install-without-ownership-check.md)). When a binary already exists at the target, the script compares versions and prints `Upgraded from <old>.`, `Downgraded from <old>.`, `Reinstalled peers <version>.` or `Replaced peers <old>.` when the order cannot be told.

Without a service. On Linux the script runs `peers-broker install` only when the host has a service manager: `systemctl` is found on `PATH` and systemd is running, which the directory `/run/systemd/system` shows ([REF-sd-booted](../../references.md)). Otherwise, as with `--no-service`, it runs no `peers-broker install`, asks no admin group question and starts no Broker, and it first prints `install.sh: no Broker service was registered: <reason>.`, the reason being `systemctl was not found` or `systemd is not running on this host`; it registers the MCP adapter as usual and exits 0 (`REQ-broker-config-130`). On macOS launchd is always present, so only `--no-service` skips `peers-broker install`. An installation that registers no service runs `"$prefix/peers" internal write-config`, which generates the configuration file of the level when it is absent (`REQ-broker-config-131`); its failure fails the installation with `install.sh: cannot write the configuration file`. The summary is

```
peers <version> installed (no service)
  binary:     <path>
  config:     <path> (generated|kept)
  start:      [sudo ]<binary directory>/peers-broker run
  MCP:        <state>
  Codex:      <state>
  opencode:   <state>
```

followed by `No service starts the Broker; run the start command in a terminal and leave it running.`; `sudo ` appears at the system level when the script runs under `sudo` for an account other than root. The `MCP:` line reports the Claude Code registration, the `Codex:` line the Codex CLI one and the `opencode:` line the opencode one. The script's tests point it at another systemd directory through `PEERS_INSTALL_SYSTEMD_DIR`; a real run leaves the variable unset.

MCP registration. When the account has no registration named `peer`, the script runs `claude mcp add --scope user peer -- <binary> mcp --agent-type claude-code`; an existing registration is left unchanged, with or without `--agent-type`, so a rerun never registers twice (`REQ-broker-config-083`). When the `codex` command is found for the account, it registers the same binary in Codex CLI: with no `peer` registration it runs `codex mcp add peer -- <binary> mcp --agent-type codex`, adding `--env CODEX_HOME=<value>` at the user level when the environment sets `CODEX_HOME`, because a session does not pass that variable to the MCP server process; an existing registration is left unchanged (`REQ-broker-config-160`). When `codex` is not found the script prints that Codex CLI was not found and the command to register later, and `--no-mcp` skips registration in every agent program: Claude Code, Codex CLI and opencode (`REQ-broker-config-160`, `REQ-broker-config-162`). At the system level the account is the one that ran `sudo`.

opencode registration. When the `opencode` command is found for that account, the script reads the account's global opencode configuration, `opencode.jsonc` when it exists and `opencode.json` otherwise under `$XDG_CONFIG_HOME/opencode` or `$HOME/.config/opencode`, without starting the background service. A configuration with no `peer` server under `mcp.servers` is registered with `opencode mcp add --global peer -- <binary> mcp --agent-type opencode`; an existing `peer` server is left unchanged and the output names its command when that differs from the one the script would register. A configuration that carries comments, cannot be read or is not valid JSON is not passed to `opencode`, and the command is printed instead (`REQ-broker-config-162`). The output states that new opencode sessions get peers without restarting the background service. `--no-mcp` skips every agent program's registration, and an installation with no `opencode` command says so and prints the command.

Completions and man pages. The script writes a completion for each of `peers`, `peers-broker` and `peers-relay` in every shell it supports (`REQ-broker-config-153`). Each script comes from that program's own `completion` command, run through its link beside the binary: `<binary directory>/peers completion <shell>`, `<binary directory>/peers-broker completion <shell>` and `<binary directory>/peers-relay completion <shell>`, the last two hidden commands of the service programs whose output completes that program's tree. It writes the fish completion only when fish is installed and never creates fish's configuration directory otherwise. A system installation walks each level from `${DESTDIR:-}/usr/local` to the target directory, creating missing levels with mode `0755` once the level above is walked, and reads each level's owner only to decide who writes: the account `SUDO_USER` names when it owns the directory, root otherwise. Neither owner nor permission bits make it skip a file. A level that is a symbolic link or not a directory, or whose owner cannot be read, makes it skip that kind of file with one warning that gives the command to install it by hand. In a directory owned by the `SUDO_USER` account, that account creates the missing levels and writes the files through `sudo -u`, so root creates, writes or renames nothing there. A symbolic link at a file's place is replaced, not followed; a target that is a directory is not written; every write goes through a temporary file and `rename` with mode `0644`. A file that cannot be written gives one warning per shell or one for each man section, naming the pages of that section that failed and their directory, and the script's exit status is unchanged.

### Starting, Stopping and Restarting

| Command | Linux | macOS |
|---|---|---|
| `start` | `systemctl [--user] enable <unit>`, then `start <unit>` | when loaded, `launchctl kickstart <domain>/<label>`; otherwise `launchctl enable`, then `bootstrap <domain> <plist>` |
| `stop` | `systemctl [--user] stop <unit>` | `launchctl bootout <domain>/<label>`, then wait until launchd reports it unloaded |
| `restart` | `systemctl [--user] restart <unit>` | `bootout`, wait until unloaded (exit 3 ignored when not loaded), `enable`, `bootstrap` |

When the start command of an installed definition names a program-name link that is missing beside its binary, or names a name that is not a symbolic link to a client binary, `start` and `restart` fail before running any service-manager command, naming the definition's path and the installation command (`peers-broker install` or `peers-relay install`) that recreates the link and rewrites the definition.

`start` and `restart` of the system-level relay refuse before running any service-manager command when the relay account does not exist and the installed definition runs the relay as that account (the unit's `User=` line or the plist's `UserName` key names it): `cannot start the service: the relay account <account> does not exist; run sudo peers-relay install to create it`, and the same beginning `cannot restart the service:` (`REQ-broker-config-089`). A version 1 definition runs the relay as root, so it starts and restarts as before; `peers update` restarts it through `RestartNoWait`. `stop` needs no account.

`start` enables because a relay installed without `relay.address`, and a service whose install failed, are disabled. `stop` does not disable. A macOS `restart` rereads the plist, so a rewritten definition takes effect, and a `restart` never uses `kickstart -k`, which restarts with the definition already loaded. After `start` and `restart` the command waits for readiness as installation does and, for the Broker, reports a degraded run with exit 3 (`REQ-broker-config-102`). A relay that does not become ready within 20 seconds fails the command with the reason from its run log.

`RestartPossible` reports whether this process can restart the service of the level. It runs no command on a platform other than macOS or at the system level. At the user level on macOS it runs `launchctl managername`, which prints `Aqua` in a graphical login session, and returns an error naming the kind it found and the reason unless the kind is `Aqua`; an update asks it before changing anything.

### The macOS Run-Log Rotating Writer

The run log has no module document of its own; this subsection is its contract. On macOS a service's standard error is its installed run-log file, and the process rotates that file itself ([ADR-rotate-logs-in-writing-process](../../adr/adr-rotate-logs-in-writing-process.md), `REQ-broker-config-139`). Each of the four launchd definitions sets `EnvironmentVariables` `PEERS_RUN_LOG` to its `StandardErrorPath`. At start the run log engages the rotating writer only when `PEERS_RUN_LOG` names a regular file whose device and inode equal `fstat` of descriptor 2, and it is inert otherwise, whether standard error is the terminal, a pipe, journald, the embedded Broker's log output, or a foreground `peers-broker run` or `peers-relay run` redirected to a file. It checks that identity once, at start, and not again before a write.

The rotating writer takes no lock of its own; the logger that wraps it serializes each write. Before a write that would pass 10 MiB it renames `<name>.2` to `<name>.3` and `<name>.1` to `<name>.2`, from the highest generation down, so the rename overwrites `<name>.3`, then renames the log to `<name>.1`, opens a new file with `O_WRONLY|O_CREATE|O_EXCL|O_APPEND|O_NOFOLLOW` giving it the old file's mode and owner, and `dup2`s it onto descriptor 2 and, when descriptor 1 was the same file as descriptor 2 at engagement, onto descriptor 1 too; the process is not restarted and its id does not change. If a rotation step fails, whether it is the shift, the rename or a step after the new file exists, the writer keeps writing the descriptor it holds, removes the file it just created unless a descriptor already points at it, retries at most once a minute at the first write after that interval whatever that write's size, and writes at most one `run_log_rotate_failed` record a minute; a retry never shifts the generations a second time, and a retry for a file a descriptor already points at reuses it, opening it without `O_EXCL`. The readiness check reads `startup_failed` from the current file, because rotation happens before that write. The limits are fixed at 10 MiB and three generations, with no configuration key, and the run log is not evidence. On Linux the run log stays in journald, and newsyslog is not used. The `peers_testenv` build scales the cap to 10 KiB when `PEERS_TEST_LOG_SIZE_KIB=1`, and a release build contains none of this code.

### Removing a Service

`peers-broker remove` or `peers-relay remove` stops and unregisters the service and deletes the definition only after that succeeds; a failed stop keeps the file and returns the error. Linux runs `systemctl [--user] disable --now <unit>`, deletes the unit and runs `daemon-reload`, restoring the unit file when `daemon-reload` fails so that a later removal can complete. macOS runs `bootout`, with the same error handling as installation, and deletes the plist. A slot counts as installed when its definition file exists or the service manager still enables or loads it, so a deleted file with a loaded service is still removed. Configuration, users and keys, data and logs stay.

### Showing the Relay Service

`peers-relay status` reads the service manager and the status record of the caller's level and prints:

```
Relay service, <level> level
  state:        running (pid <pid>)
  note:         the relay has not updated its status since <RFC 3339 UTC>
  version:      peers <version>
  address:      <address>
  tls:          self_signed (self-signed certificate valid until <RFC 3339 UTC>)
  listen:       <listen address>
  started:      <RFC 3339 UTC>
  users:        <n> (<k> API keys)
  connections:  <n> (<u> unauthenticated; <e> evicted since start)
  registrations: <n>
  pending dials: <n>
  relayed connections: <n> of <max> (<t> waiting for bandwidth, <r> of them for the relay-wide limit)
  pending restart: <key>, <key> (take effect at the next start)

Warnings:
  <message>

Update: <available> available (running <version>); run [sudo ]peers update
```

`note:` appears only when the record's `updated_at` is more than 30 seconds old and gives that time. `address:` and `tls:` appear only when the record carries the value; `tls` is `self_signed`, with the date until which the generated certificate is valid when the record carries one, or `off` behind a gateway. `listen:` is the bound address. `users`, `connections`, `registrations`, `pending dials` and `relayed connections` give the record's counts; `connections` splits out the unauthenticated ones and those evicted since start, and `relayed connections` gives those forwarding now against `relay.max_relayed_connections`, how many wait for bandwidth and how many of those wait for the relay-wide limit. `pending restart:` names the changed keys that take effect at the next start, in record order, joined by `, `. `Warnings:` appears after a blank line only when the record carries warnings, one message per line in record order. `Update:` appears after a blank line only when `available_version` is not empty.

`state` is `running (pid N)` when the record describes the running service. A record whose `listen` is empty describes a relay that holds: it runs and serves nothing, and `state` is `running (pid N), not serving`, with only `note:`, `version:`, `started:`, `Warnings:` and `Update:` following. When the service manager runs the relay, no record describes it and a record exists at one of the level's paths but the reader refused it, `state` is `running (pid N); its status record cannot be read: <reason>`, `<reason>` naming the record's path and the failed condition, and nothing else follows. `starting` appears when the service manager runs the relay and no such record exists. `not running; start it with [sudo ]peers-relay start` appears when the slot is stopped or disabled, followed by nothing else.

Text taken from the record and the reader's error are printed with the rule `reference/cli.md` states for text the Broker supplies, so a relay process cannot write terminal control sequences into the terminal of root. The output names no certificate fingerprint. The output has no Agents table and no Relays table and names no relay user or key (`REQ-broker-config-114`). With no relay service at the level the command prints `No relay service is installed at the <level> level; install one with [sudo ]peers-relay install.`, or the `sudo` hint of the control commands when the caller is not root and the system level has one. Exit codes: 0 for a running relay, stale or not, and for a starting one; 1 for one that holds, whose record cannot be read, that is not running, or for no relay service.

With `--json`, `peers-relay status` writes one document in place of this text, with the same standard error and exit codes (REQ-broker-config-144). The document gives `service` (`relay`), `level`, `state`, `pid`, `stale` and `detail`; `state` is `running`, `holding`, `starting`, `record_unreadable`, `not_running` or `not_installed`, `stale` is a boolean, and `detail` gives the reason a record cannot be read. While a record describes the relay, the document also gives `record`, an object with the fields the text shows, named as in the status record file, together with `warnings`; `usage` appears only while the relay serves, and `available_version` only when a newer version is known. A `not_installed` document names the level the text names. `running` and `starting` exit 0; `holding`, `record_unreadable`, `not_running` and `not_installed` exit 1. A user-level `peers-relay status --json` that finds the relay only at the system level writes nothing to standard output and fails as the text does.

### Rewriting Definitions After an Update

`RewriteDefinitions` is the post-update step's work. It first ensures the `peers-broker` and `peers-relay` links beside the binary, creating a missing one before any definition is rewritten. For each kind whose definition file exists at the level, it reads the file, renders this binary's definition of that kind and level naming the kind's link, carries over a plist's `EnvironmentVariables` with the `PEERS_RUN_LOG` variable the definitions set, so a proxy variable an administrator put there survives the update (`REQ-broker-config-158`), and writes it through a temporary file and `rename`, keeping the file's mode. It rewrites a relay's definition in full only while the level's relay configuration sets `relay.address`, which it asks through the relay hook `AddressSet` with the level's configuration file; when that reports false, or an unreadable or unparseable configuration makes it return an error, it rewrites only that definition's start command to the `peers-relay` link and leaves the rest byte for byte as it is (`REQ-update-044`); a relay definition with no start command to rewrite fails the step. The `Paths` and `AddressSet` hooks are needed only when a relay definition exists, and a missing one fails the step naming it. It writes nothing for a kind with no file. On Linux it then runs `daemon-reload`. Any failure restores every file already rewritten from the bytes and mode read before, reloads again on Linux, and returns the first failure with any restore failure appended. On macOS the stopped service's plist is rewritten but not loaded: loading a plist with `RunAtLoad` starts the service, and a stopped service stays stopped through an update ([ADR-launchd-definition-loaded-on-restart](../../adr/adr-launchd-definition-loaded-on-restart.md)); it loads the new plist at its next `start`.

`DefinitionsLoaded` asks systemd, for each installed unit of the level, `systemctl [--user] show <unit> -p ExecStart -p Environment`, and fails unless the loaded `ExecStart` and `Environment` equal those the unit file and its drop-ins declare, naming the unit and the values it saw when they differ. systemd reports `NeedDaemonReload=no` both for an invalid `ExecStart` and for an unknown key, so the loaded values are compared with the files rather than a pending-reload flag. On macOS it returns success; the caller's restart is the load.

### Other Accounts' Definitions on a Removed Command Path

A system-level `peers update` asks for this after it succeeds or finds the installation up to date. The function lists the accounts with `getent passwd` on Linux, which yields what the NSS configuration enumerates, and with `dscl . -list /Users NFSHomeDirectory` on macOS, reading standard output only and stopping the command after 5 seconds. It skips root, an account whose home is empty, not absolute or `/`, and an account whose home an earlier account already had.

For each account it looks at the user-level slots of both kinds as this module writes them, with `~/.config` standing for `XDG_CONFIG_HOME`, which root cannot know for another account: `<home>/.config/systemd/user/peers.service` and `peers-relay.service` on Linux, `<home>/Library/LaunchAgents/io.github.wangzw.peers.plist` and `io.github.wangzw.peers.relay.plist` on macOS. A path that does not exist or cannot be reached (permission denied, not a directory) is skipped without a word. An existing definition is read only when it is a regular file: opened without following a symbolic link and without blocking, checked with `fstat`, and read up to 64 KiB. Anything else, and a definition that cannot be read or parsed, is a problem reported with its path and reason.

The start command is read as the loaded check reads a unit (the first `ExecStart=` of `[Service]`, its prefix characters dropped, split with systemd's quoting and `%%` and `$$` unescaped) or as the `<string>` items of the `ProgramArguments` array. A definition qualifies when its first word names the same file as the target, compared by device and inode so that a symbolic link to the target qualifies, and its second word is `service`, the command group with which releases v0.5.0 to v0.10.0 start a service (`service run --allow-degraded`, `service run --relay`) and which the client tree no longer has. The update procedure prints the binary a definition names, its first word, with a tab, a line break, a line separator or a paragraph separator printed as a space and every other control or Unicode format character, and invalid UTF-8, escaped by code point, so a definition another account writes cannot forge an output line (`REQ-update-047`). The slot gives the kind and the program its account runs: `peers-broker install` for the Broker slot, `peers-relay install` for the relay slot.

The function writes nothing, changes no owner or mode and runs no `systemctl` or `launchctl` command. It stops when the caller's context ends; accounts not reached are not checked. Its limits are those of its sources: an NSS source that does not enumerate hides its accounts, an automounted home is mounted by the look, and a unit kept under another `XDG_CONFIG_HOME` is not found.

### Uninstallation

`peers uninstall [--purge] [--yes]` acts on the caller's level and prints `Removing the <level>-level installation.` first; a data-only purge, which removes no installation, prints no such line. Every step after the first prints its result, and a failed step stops the command with the step, path and reason, exit 1, without undoing earlier steps; running it again continues (`REQ-broker-config-049`).

1. Determine the target. Root acts on the system level. An account other than root acts on its user level when a definition of either kind exists there, or when its registration in Claude Code or opencode names the binary at the default user prefix `~/.local/bin/peers` and that is the running executable. Otherwise, when `--purge` is given and the account's peers data directory exists, the account removes that data first: its data directory `~/.peers` and, when they exist, the user-level drop-in directory `~/.config/systemd/user/peers.service.d` on Linux and `~/Library/Logs/peers` on macOS, which only an earlier user-level installation leaves behind (step 2's confirmation applies, and a refusal asks no `sudo` question). When the system level has an installation, it then reruns the command through `sudo`, carrying `--purge` when it was given: directly with `--yes`, after asking on a terminal, and without a terminal and without `--yes` it exits 1 with the rerunnable `sudo peers uninstall[ --purge] --yes` (`REQ-broker-config-052`, `REQ-broker-config-127`). Without `--purge` or without the data directory, the same `sudo` rerun follows when the system level has an installation, and otherwise the command reports that nothing is installed and exits 0.
2. Decide on data. `--purge` removes data. `--yes` without `--purge` keeps it. Otherwise the command asks once. Root is asked `Also remove configuration, identity, audit and service logs? [y/N]`; any other account is asked `Also remove configuration, identity, audit and service logs, and the chat sessions and their message records in <data directory>? [y/N]` (`REQ-broker-config-053`, `REQ-broker-config-126`). An account other than root that gives `--purge` without `--yes` is asked `Remove <data directory>, including the chat sessions and their message records? [y/N]`, and a refusal removes nothing, prints `Nothing was removed.` and exits 0. Without a terminal and without `--yes` the command exits 1 and removes nothing, `--purge` included. When the account's home directory, the result of `config.HomeDir` rather than `$HOME`, is not absolute, the command fails before anything is removed.
3. Read the path each existing definition starts: the first field of `ExecStart` after the prefix characters systemd allows (`-@+!:`), or the first element of `ProgramArguments`. Resolve a path that is a `peers-broker` or `peers-relay` link to the client binary it points at with `progname.ClientBinary`.
4. Remove the relay service, then the Broker service, each printing the removal line or the nothing-to-remove line of `peers-broker remove` or `peers-relay remove` (`REQ-broker-config-092`, `REQ-broker-config-107`).
5. Remove the MCP registration of the account running the command at the user level, or of `SUDO_USER` at the system level (skipped with a manual command when it is empty or root), from both Claude Code and Codex CLI: only when `claude mcp get peer` reports a command whose binary is one of the client binaries read in step 3, `claude mcp remove -s user peer` runs; a registration with or without `--agent-type` matches. A registration naming a program-name link (`peers-broker` or `peers-relay`) never matches a client binary, whether or not the link resolves to it: the link runs another program, selected by `argv[0]`. Only when `codex mcp get peer --json` reports the same binary with `mcp --agent-type codex`, `codex mcp remove peer` runs; a registration that runs another program or another command is left unchanged (`REQ-broker-config-161`). When a program is not found the command prints its manual command.
6. Remove the three completion files the install script writes, one for each program name, and, at the system level, the man pages `peers.1` and `peers-*.1`, and `peers-*.8`; a completion file is removed only when it carries the exact marker line cobra generates for that program name, because `for peers` is a substring of `for peers-broker`, and a directory in a file's place is kept with the reason (`REQ-broker-config-153`).
7. Remove the runtime directory of the level.
8. When data is removed, remove the paths of the table below. At the system level the relay data directory, its run log directory on macOS and, on Linux, the relay runtime directory go with the data, then the relay account and group are deleted only when `/var/lib/peers/relay-account` names them: the account first (`userdel <name>`, or `dscl . -delete /Users/<name>`), then the group (`groupdel <name>`, or `dscl . -delete /Groups/<name>`), each printing `removed account <name>` and `removed group <name>`, and a deletion that fails is kept with the reason and the command that deletes it by hand while the purge continues. On Linux, when the record names only the account and the account's primary group has the account's name, the account is kept, no `userdel` runs, and the kept entry says that `userdel` would remove a group the installation did not create; when the record names the group too, a group already gone after `userdel` counts as removed and no `groupdel` runs. The admin group is deleted only when `/var/lib/peers/admin-group` records it, the recorded name is the Broker configuration file's current group, its gid is not 0 and it is no account's primary group; otherwise it is kept with the reason and the command that deletes it by hand. Both records are read before the data directory is removed, and `peers-relay remove` and `peers uninstall` without `--purge` keep the account and group.
9. At the system level, warn with the account names when another account's Broker answers on `/tmp/peers-*/broker.sock`, and continue.
10. Remove each distinct client binary read in step 3 that is an absolute path named `peers` and the same file (device and inode) as the running executable; keep any other with the reason and `rm <path>`. Beside each binary removed, remove `peers-broker` and `peers-relay` when they are symbolic links resolving to that binary or dangling symbolic links whose target text equals that binary's base name; a name that does not exist is skipped, and any other file of those names is kept with the reason (`REQ-broker-config-152`). Without a definition, the running executable counts only when step 1 found it at the default prefix.

| Data | Linux user | Linux system | macOS user | macOS system |
|---|---|---|---|---|
| Configuration, relay configuration, users and keys | in `~/.peers/` | `/etc/peers/` | in `~/.peers/` | `/etc/peers/` |
| Data, audit log, relay data, chat sessions | `~/.peers/` | `/var/lib/peers/`, `/var/lib/peers-relay/`, `/run/peers-relay/`, `/var/log/peers/audit.log` and each `/var/log/peers/audit.log.<n>` found by its name | `~/.peers/` | `/var/lib/peers/`, `/var/lib/peers-relay/`, `/var/log/peers/audit.log` |
| Relay data directory elsewhere | a directory `relay.data_dir` names outside the paths above is kept, with `kept the relay data directory <dir>: relay.data_dir in <config file> names it, and --purge removes only <default data dir>` | the same | the same | the same |
| Run logs | journal | journal | `~/Library/Logs/peers/` | `/var/log/peers/`, `/var/log/peers-relay/` |
| Drop-in directories | `peers.service.d/`, `peers-relay.service.d/` beside the units | the same | none | none |
| Admin group | none | by the rule above | none | by the rule above |
| Relay account and group | none | by `/var/lib/peers/relay-account` | none | by `/var/lib/peers/relay-account` |

A drop-in directory is removed only with data, because it may hold settings such as a proxy that the user wrote (`REQ-broker-config-157`). At the user level the whole data directory goes, so the account's chat sessions and their records go with it (`REQ-broker-config-125`). A system-level uninstallation removes no path under any account's home directory, so no account's peers data directory or chat session changes (`REQ-broker-config-128`); the MCP registrations of `SUDO_USER` in step 5 are the only changes it makes on an account's behalf.

## Error and Failure Semantics

| Situation | Command result |
|---|---|
| `--system` or `--user` given to any command | Unknown flag, exit 2, nothing changed |
| `--admin-group` passed to `peers-relay install`, or run by an account other than root | Usage error, exit 2 |
| The listen address of the kind is held by a process other than this slot's service | Exit 1 naming the address, `already in use`, the configuration file and the key; nothing registered |
| The service does not become ready within 20 seconds | Exit 1 with the run log location and the last `startup_failed` reason or the service manager's state; the slot left disabled |
| The Broker becomes ready but runs degraded | Exit 3 with the degraded sentence; the service stays installed and running |
| A service manager command fails | Exit 1 naming the command and its error output |
| No such service at the user level, one at the system level | Exit 1 with the `sudo` hint |
| The existing relay account has user id 0 | Exit 1: `cannot use the existing account <account> as the relay account: its user id is 0`; nothing written |
| The existing relay group has another member | Exit 1 naming the group and its sorted members and saying that a member reads the relay's configuration and key hashes; nothing written |
| The relay account does not exist and the installed definition runs the relay as that account, when start or restart runs | Exit 1: `cannot start the service: the relay account <account> does not exist; run sudo peers-relay install to create it`, or the same beginning `cannot restart the service:`; no service-manager command runs. A version 1 definition starts and restarts as before |
| `groupadd` or `useradd` is missing while the relay account is created | Exit 1: `cannot create the relay account: groupadd and useradd were not found` with the group and account to create by hand and the install command to rerun; nothing written |
| The post-update step fails | Exit 1 with one line on standard error; every rewritten definition restored |
| An uninstallation step fails | Exit 1 naming the step, path and reason; completed steps stay done |

Every command is idempotent in its result: installing again rewrites the definition and restarts a running service, removing a removed service reports nothing to remove, and uninstalling again continues where a failed run stopped.

## Concurrency and Transaction Boundaries

The module keeps no state between commands; concurrent commands on the same slot are serialized by the service manager only. `peers-broker` and `peers-relay` commands do not take the update lock of [update](design-update.md). The post-update step and `SaveDefinitions` treat the set of definitions of one level as one unit: either every rewritten file is in the new format or each is restored to its saved bytes. Writing a definition goes through a temporary file in the same directory and `rename`, so a reader sees the old or the new file, never a partial one.

## Implementation Status

| Capability | Status | Code |
|---|---|---|
| Package `internal/service`, independent of `broker` | Implemented | `internal/service` |
| Level from the effective user id, no level parameter on any command or definition | Implemented | `internal/service/level.go` `LevelOf`, `internal/service/units.go`, `cmd/peers/service_cmd.go` |
| Broker service install, readiness, degraded exit, summary | Implemented | `internal/service/install.go` `Install`, `waitReady`, `precheckListen`; `internal/mcpserver/termcmd/statusprobe.go` `ProbeDegraded`, injected by `cmd/peers/service_cmd.go` |
| Admin group at system-level installation | Implemented | `internal/service/admin_group.go` `ensureAdminGroup`, `checkReusedAdminGroup` |
| Broker service start, stop, restart | Implemented | `internal/service/control.go` `Start`, `Stop`, `Restart` |
| `start` enabling a disabled service on Linux | Implemented | `internal/service/control.go` `Start` |
| Broker service removal | Implemented | `internal/service/uninstall.go` `Uninstall` |
| Installed query, definition binary, main process id | Implemented | `internal/service/installed.go` `Installed`, `internal/service/remove.go` `ServiceBinary`, `internal/service/mainpid.go` `MainPID` |
| Relay service kind: definitions, install, install without `relay.address`, control, removal | Implemented | `internal/service/units.go` (relay renderers), `internal/service/install_relay.go`, `internal/service/control.go`, `cmd/peers/service_cmd.go` |
| `peers-relay status` of the version 2 status record, a holding relay included | Implemented | `internal/service/relay.go` `DescribeRelay`, `internal/service/relaystatus.go`, `cmd/peers/relay_status_cmd.go` |
| Rotating the macOS run logs in the writing process | Implemented | `internal/runlog/rotate.go` `ServiceOutput`, `internal/runlog/dup_*.go`, `internal/runlog/rotatecap_*.go`, `internal/service/units.go`, `internal/broker/run.go`, `internal/relay/run.go` |
| Removing the rotated audit generations in the Linux system purge | Implemented | `internal/service/remove.go` (`removeSystemAuditGenerations`, `isAuditGenerationName`) |
| Not-installed errors with the `sudo` hint for `remove`, shared removal wording, level in output | Implemented | `internal/service` `NotInstalledError`, `cmd/peers/service_cmd.go`, `cmd/peers/uninstall_cmd.go` |
| Post-update step without arguments, rewriting the installed definitions of the level, a relay's only while its configuration sets `relay.address` | Implemented | `internal/service/postupdate.go` `RewriteDefinitions`, `cmd/peers/internal_cmd.go` |
| Broker configuration file without a service, `peers internal write-config` | Implemented | `internal/service/install.go` `CreateConfig`; `cmd/peers/internal_cmd.go` |
| Saving and restoring the definitions of a level, loaded check | Implemented | `internal/service/postupdate.go` `SaveDefinitions`, `Saved.Restore`, `DefinitionsLoaded` |
| Carrying a proxy variable in a systemd drop-in or a launchd plist's `EnvironmentVariables` through a reinstall and an update (`REQ-broker-config-157`, `REQ-broker-config-158`) | Implemented | `internal/service/postupdate.go` (`definitionContent`, `renderDefinition`, `withPlistEnvironment`), `internal/service/install.go` (`writeUnit`) |
| Install script: level choice, `sudo` re-execution, binary directory, completions and man pages | Implemented | `scripts/install.sh` `service_binary_directory`, `ensure_install_dir`, `install_completion` |
| Install script calling `peers-broker install` without a level flag, and registering the MCP adapter with `--agent-type` in Claude Code, Codex CLI and opencode only when none exists | Implemented | `scripts/install.sh`; `cmd/peers/service_cmd.go` `newServiceCommand` |
| Install script without a service manager, configuration file of an installation without a service | Implemented | `scripts/install.sh` |
| `peers uninstall` of the Broker service level | Implemented | `cmd/peers/uninstall_cmd.go` `uninstallCmd`, `uninstallLevel`, `internal/service/remove.go` `PurgeData` |
| `peers uninstall` chat session confirmation and data-only purge | Implemented | `cmd/peers/uninstall_cmd.go` `uninstallAsAccount`, `uninstallLevel`, `purgeAccountData`, `purgeLevel` |
| `peers uninstall` of the relay service | Implemented | `cmd/peers/uninstall_cmd.go` `uninstallLevel`, `installationBinaries`, `installedAtLevel`, `systemInstallationPresent`; `internal/service/remove.go` `PurgeData`, `ServiceBinary` |
| `peers-relay status --json` | Implemented | `cmd/peers/relay_status_json.go` (`writeRelayStatusDocument`, `relayRecordDocumentFor`), `cmd/peers/relay_status_cmd.go` (`relayServiceStatus`) |
| Program-name links beside the binary and service definitions started through them | Implemented | `internal/progname/links.go` `EnsureLinks`, `internal/service/install.go` `Install` and `defaultOptions`, `internal/service/units.go` renderers, `cmd/peers/uninstall_cmd.go` `removeProgramNameLinks` |
| Start-command-only rewrite of the relay definition when `relay.address` is unset | Implemented | `internal/service/postupdate.go` `RewriteDefinitions`, `rewriteRelayStartCommand` |
| `start` and `restart` failing before any service-manager command when a definition starts a missing or non-link program name | Implemented | `internal/service/control.go` `checkProgramNameLink`, `definitionStartLink` |
| Service commands under `peers-broker` and `peers-relay` | Implemented | `cmd/peers/groups.go` `addBrokerCommands` and `addRelayCommands`, `cmd/peers/service_cmd.go` `serviceInstallCommand`, `serviceRemoveCommand`, `serviceControlCommand`, `cmd/peers/relay_cmd.go` `newRelayUserCommand`, `newRelayKeyCommand` |
| Reading other accounts' user-level definitions on a removed command path (REQ-update-047) | Implemented | `internal/service/removedpath.go` `FindRemovedPathDefinitions` |
