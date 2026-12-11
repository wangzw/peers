# update

`update` is the package `internal/update`: it looks up this project's official releases, decides whether one is newer, downloads, verifies and replaces the binary, and runs the whole `peers update` procedure in the process of the command. It also provides the periodic version check that the Broker and the relay each run to show the update hint. It owns neither the service definitions nor the service manager calls, which [service](design-service.md) provides, and no running [peers service](../../glossary.md) takes part in an update except by being restarted. The mental model is a transaction over one level, performed by the terminal process: save the binary and the definitions, replace the binary, let the new binary rewrite the definitions, restart what was running, and commit only when every restarted service reports the new version, rolling everything back otherwise ([ADR-self-update](../../adr/adr-self-update.md)).

On first reading, take Core Concepts, Responsibilities, the command contract in External Interface Contract and the Worked Example in order; the step table, the rollback, Error and Failure Semantics and Concurrency are reference.

## Core Concepts

An update replaces one file, the binary, that several processes run: the Broker service and the relay service of a level, and possibly services of another level whose definitions start the same file. Replacing the file changes no running process; each keeps its code until it restarts, and a service reports the version it actually runs. An update therefore has two halves: putting the new binary and definitions on disk, and moving the running services of the level onto them. The first half is atomic per file; the second can fail late, after a service has already come up on the new version. To keep the services of a level on one version, the procedure keeps a copy of everything it changes until the last restarted service reports the new version, and restores all of it when any step after the replacement fails (`REQ-update-011`, `REQ-update-035`, `REQ-update-036`).

The procedure acts on exactly one level, the level of the account that runs it: root updates the system level, any other account its own user level (`REQ-update-038`, [ADR-level-from-account](../../adr/adr-level-from-account.md)). It never stops, restarts or rewrites a service of the other level, also when that service runs the same binary file; such a service keeps running the old code until it next restarts (`REQ-update-031`). A service whose definition still starts the program through `peers service run`, the 0.10.0 path, fails at its next restart, until that account runs `peers-broker install` or `peers-relay install`. Such a service cannot be moved by the update, and when the installed release no longer accepts the command path its definition starts, it fails at its next start. Run as root, the procedure therefore ends by reading, without changing, the user-level definitions of the accounts it can list, and names each one that starts the target with a removed command path together with the command its account runs to reinstall it (`REQ-update-047`).

## Responsibilities

- Look up the latest official release of `wangzw/peers` on GitHub and compare versions, excluding prereleases, drafts and non-release builds (`REQ-update-001`, `REQ-update-012`).
- Run the version check periodically inside the Broker and inside the relay, keeping the available version in memory for the hint; a failed check affects nothing else (`REQ-update-001`, `REQ-update-012`, `REQ-update-032` through `REQ-update-034`).
- Compose the update hint shown by `peers-broker status`, `peers-relay status` and a session's first tool result (`REQ-update-002`, `REQ-update-003`, `REQ-update-013`).
- Run `peers update [--yes]` in the command's own process: refuse a non-release build, refuse the system-level installation unless run as root and a binary the account cannot write, all before any download; show both versions and ask; download, verify and stage the release; replace the binary; have the new binary create the program-name links and rewrite the definitions of the level, a relay's in full only while its configuration sets `relay.address` and only its start command otherwise; restart the services of the level that were running; wait up to 60 seconds until each reports the new version (`REQ-update-004` through `REQ-update-006`, `REQ-update-009`, `REQ-update-014`, `REQ-update-028` through `REQ-update-031`, `REQ-update-035`, `REQ-update-038`, `REQ-update-039`, `REQ-update-042`, `REQ-update-044`).
- At the system level, after a successful update and when the installation is up to date, name each account whose user-level definition starts the target with a removed command path and the command that account runs, reading the definitions through [service](design-service.md) within 10 seconds and changing nothing; an account list or a definition that cannot be read is noted and changes neither the outcome nor the exit code (`REQ-update-047`).
- Restore the old binary and the old definitions and bring the services that were running back on the old version when any step after the replacement fails, and report a failed rollback with the actual state (`REQ-update-011`, `REQ-update-036`, `REQ-update-037`, `REQ-update-040`, `REQ-update-041`).
- Allow one update of a level at a time.

### Non-Responsibilities

- It does not write service definitions or call the service manager; [service](design-service.md) does both, including the post-update step's rewrite.
- No Broker, relay or session performs any part of an update. The local interface has no update call, and no tool starts an update; a tool result carries only the hint (`REQ-update-029`).
- It does not read or write any account's MCP server registration in Claude Code, Codex CLI or opencode (`REQ-update-026`, `REQ-update-045`, `REQ-update-046`).
- It writes no audit record: neither the command nor a service records an update.
- It does not update both levels in one run, a system package manager's installation, or a release that is not official.
- It does not restart or find an [embedded Broker](../../glossary.md), which has no service definition and no local socket. It keeps running the binary it started with, and the next session that selects an embedded Broker starts the new binary ([ADR-broker-deployment-modes](../../adr/adr-broker-deployment-modes.md), `REQ-embedded-broker-020`, `REQ-update-003`).

## External Interface Contract

### `peers update [--yes]`

The command acts on the caller's level. Its output on standard output, the question on standard error:

```
peers <current> is installed at the <level> level; <latest> is available.
Release: <release page URL>
Update? [y/N] y
Installed peers <latest> at <binary path>.
Restarted the <level>-level Broker service; it runs peers <latest>.
The <level>-level relay service is not running and was not started; it runs peers <latest> when next started.
Sessions that are already open keep the old MCP server until they are reopened; this Broker's connections recover automatically.
```

A line per installed service says whether it was restarted onto the new version or left stopped; a kind with no service at the level gets no line, and with no service installed at all the binary line is the only one after the question. The session line appears when a Broker service was restarted. When a Broker that no service manager started answers on the level's local socket, the line `A Broker started outside the service manager (pid <pid>) still runs peers <current>; restart it to run <latest>.` follows. `--yes` skips the question; without a terminal and without `--yes` the command exits 1 saying to add `--yes`; a refusal prints `Update canceled; nothing was changed.` and exits 0 (`REQ-update-004`).

When the latest release is not newer, the command prints `peers <current> is up to date` and exits 0; when a running service of the level reports an older version than the binary on disk, it adds `The <level>-level <kind> service runs peers <old>; restart it with [sudo ]<program> restart.`, where `<program>` is `peers-broker` or `peers-relay` by the service's kind.

Run as root, the command then adds, after the success lines or after the up-to-date line and its restart hints, one line for each user-level service of another account whose definition starts the target with a command path the installed release no longer accepts, sorted by account name, the Broker before the relay: `The user-level <kind> service of account <account> starts <binary> with a command path the installed release no longer accepts; it fails at its next start until <account> runs <program> install.`, where `<binary>` is the path the definition names, with a tab, a line break, a line separator or a paragraph separator printed as a space and every other control or Unicode format character, and invalid UTF-8, escaped by code point, so a definition cannot write terminal control sequences into root's terminal, and `<program>` is `peers-broker` or `peers-relay`. With no such definition there is no line. What the check could not do goes to standard error as `peers update: cannot list the accounts to check their user-level services: <reason>`, `peers update: cannot check <definition path> of account <account>: <reason>` or `peers update: the check of other accounts' user-level services did not finish within 10 seconds`, and changes neither the outcome nor the exit code. At the 10-second bound the check returns what it found so far; the procedure waits at most one more second for that return, prints the findings it got before the note, and prints only the note when nothing returns within that second. Accounts not reached are not checked; those reached are named. An update performed by a release without this check, such as one from v0.10.0, prints none of these lines; the next `sudo peers update` runs the installed release and prints them with the up-to-date line (`REQ-update-047`).

Refusals before any download request, each exit 1 with nothing changed:

| Condition | Message |
|---|---|
| The running binary is not a release build | `version "<v>" is not a release build; only release builds can update themselves` |
| The caller is not root and the binary is one a system-level definition starts | `the system-level installation is updated as root; run sudo peers update` (`REQ-update-028`) |
| An installed definition of the level starts another binary | `the <level>-level <kind> service starts <path>, not <client>; run <path> update` |
| The binary's directory does not accept a new file from the caller | `cannot write to <dir>: <reason>; run peers update as an account that can write it` (`REQ-update-006`) |
| A running user-level service cannot be restarted from this session (macOS) | `the user-level <kind> service cannot be restarted from this session: <reason>; run peers update in a terminal of the account's graphical login session` |
| Another `peers update` of the level holds the lock | `another peers update of the <level> level is running` |

A failure after the replacement prints the failure as `peers update: <reason>`, then either the rollback line or the rollback failure report of "Rollback". Exit codes: 0 updated, up to date or canceled; 1 any failure, rolled back or not; 2 usage error; 3 updated, and the restarted Broker runs degraded, with the degraded sentence of [service](design-service.md).

### Go interface

```go
type Release struct{ Version, URL, Tag string }

func Latest(ctx context.Context, c *http.Client, api string) (Release, error)
func Newer(current, candidate string) bool
func IsReleaseVersion(v string) bool

// Stage downloads, verifies and extracts the release next to the target and
// checks that the staged binary reports the expected version. Nothing replaces
// the target until Commit.
func Stage(ctx context.Context, o StageOptions) (*Staged, error)
func (*Staged) Commit() error  // rename over the target, sync the directory
func (*Staged) Discard()

// Run performs the whole peers update procedure for one level.
func Run(ctx context.Context, o RunOptions) (Outcome, error)

// Checker is the periodic version check a Broker or a relay runs.
type CheckerOptions struct {
    Version  string                                      // the version this process runs
    Enabled  func() bool                                 // update.check
    Interval func() time.Duration                        // update.check_interval
    Lookup   func(ctx context.Context) (Release, error)
    ...                                                  // clock and logger
}
func NewChecker(CheckerOptions) *Checker
func (*Checker) Start(ctx context.Context)
func (*Checker) Available() (version, url string)
func (*Checker) Clear()
```

`RunOptions` carries the level, the target path, the service operations of [service](design-service.md) and two injected probes: the Broker probe asks the level's local socket for `Status.current_version` and the peer process id, without a preceding `Hello`, and the relay probe reads the relay status record. The procedure reaches running services only through these probes. `cmd/peers` builds the relay's `ServiceOps` from the relay slot's `service.Options`; its `Probe` converts `service.ReadRelayReport`, which tests the process id with `procsig`, a package `cmd` may not import. At the system level `cmd/peers` also sets the removed-path check of `RunOptions` to [service](design-service.md)'s reading of other accounts' user-level definitions for the target; `Run` calls it after a success and after an up-to-date result, under a 10-second deadline after which it stops waiting, and never at the user level.

### The Hint

The Broker keeps the checker's result for `UpdateStatus` and `Status.available_version`; the relay writes it as `available_version` in its status record ([relay](design-relay.md)). The texts are composed from the available version, the version the service runs and the service's level:

| Where | Text |
|---|---|
| `peers-broker status`, `peers-relay status` | `Update: <available> available (running <current>); run [sudo ]peers update` |
| First tool result of a session, once per available version ([mcpserver](design-mcpserver.md)) | ``peers <available> is available (this Broker runs <current>). To update, the user runs `[sudo ]peers update` in a terminal.`` |

`sudo ` is written when the service is at the system level. An embedded Broker never reports the system level, so the hint a session shows with it names `peers update` without `sudo`. Neither text names a tool (`REQ-update-003`).

## Dependencies

`update` references `service` for definitions, service manager queries and control, `config` for the update keys and the runtime directory, `procsig` to test process ids, and `progname` to start the post-update step with argv[0] `peers`. It references neither `broker` nor `relay`: the Broker and relay probes are injected by `cmd/peers`, and both processes use `update` for their checker, so the direction is `cmd/peers` → `update` → `service` → `config`, with `broker` → `update` and `relay` → `update` for the checker only. Release data comes from the GitHub REST API ([REF-github-rest-api](../../references.md)); downloads use HTTPS with the proxy variables of the environment of the process running `peers update`.

## UML Diagrams

The sequence diagram is a successful update of a level whose Broker service and relay service both run. The old binary's process drives every step. The new binary runs only as the post-update step, which returns before any restart. The services learn nothing of the update except that they are restarted, and the procedure learns that they run the new version only from their own reports: the Broker's `Status` on the level's local socket and the relay's status record, each tied to the main process id the service manager reports.

```mermaid
sequenceDiagram
    participant U as peers update (old binary)
    participant G as GitHub
    participant N as new binary
    participant M as service manager
    participant B as Broker service
    participant R as relay service
    U->>U: level, inventory, identity, lock
    U->>G: latest release
    U->>U: question, save binary and definitions
    U->>G: archive and checksums.txt
    U->>N: run --version in staging
    U->>U: rename over the target
    U->>N: internal post-update
    N->>M: rewrite definitions, daemon-reload on Linux
    N-->>U: exit 0
    U->>M: loaded check on Linux
    U->>M: restart Broker service, restart relay service
    M->>B: start new process
    M->>R: start new process
    U->>B: Status, until current_version is new
    U->>R: read status record, until version is new
    U->>U: remove the backup, report success
```

The state diagram is the procedure's own progress. Every arrow into `RollingBack` comes from a failure or an interrupting signal after the binary has been replaced; before that, every failure ends in `Done` with nothing changed.

```mermaid
stateDiagram-v2
    [*] --> Checking
    Checking --> Done: refused, or up to date
    Checking --> Confirming: newer release
    Confirming --> Done: canceled
    Confirming --> Staging: confirmed
    Staging --> Done: download, verification or version check failed
    Staging --> Replaced: renamed over the target
    Replaced --> Rewritten: post-update step done or absent, definitions loaded
    Replaced --> RollingBack: step failed or timed out
    Rewritten --> Waiting: running services restarted
    Rewritten --> RollingBack: a restart failed
    Waiting --> Done: every restarted service reports the new version
    Waiting --> RollingBack: wrong version, exit, or 60 seconds passed
    RollingBack --> RolledBack: every rollback step succeeded
    RollingBack --> RollbackFailed: a rollback step failed
    RolledBack --> [*]
    RollbackFailed --> [*]
    Done --> [*]
```

## Core Data Structures

### Inventory

At the start the procedure records, for each kind at the level, whether its definition is installed, the binary it starts and whether the service manager runs it with which main process id. The inventory decides the identity check, which services are restarted (those running at the start) and which are reported as left stopped. It is not recomputed during the update.

### Saved State

| Item | Form | Kept until |
|---|---|---|
| Old binary | A hard link `.peers-rollback-<random>` beside the target, made before the download | Success, or restored by the rollback |
| Old definitions | Bytes and mode of every installed definition of the level, in memory (`service.SaveDefinitions`) | The command exits |
| Restart set | The services whose restart the procedure issued | The command exits |

The hard link costs no copy and survives the rename, so the old binary stays on disk under the link's name. A link left by a killed process is reported by the next `peers update` of the level. A successful update, still holding `update.lock`, removes every reported link and the stale `.peers-update-*` files beside the binary that it found when it took `update.lock`, the staged binary and the check file included, and prints `peers update: <path> was left from an earlier peers update that did not finish; removed` for each link; only regular files are removed, so a directory, symbolic link or socket with a matching name is left alone, and a file it cannot remove is reported as `peers update: <path> was left from an earlier peers update that did not finish; it could not be removed: <reason>` without failing the update; an `.peers-update-*` file that a concurrent update removes first, because it took the file as its own write probe, does not fail this update. An update that fails or rolls back leaves them and prints the line `peers update: <path> is left from an earlier peers update that did not finish; it was left in place` (`REQ-update-043`).

### State at a Glance

The states exist only in the memory of the running command.

| State | What it means | What `peers update` is doing | Mental image |
|---|---|---|---|
| Checking | Nothing changed yet | Deciding the level, taking the inventory and the lock, checking identity and write permission, looking up the latest release | Reading the label before opening the box |
| Confirming | A newer release exists | Asking the question, unless `--yes` | Asking before touching anything |
| Staging | Confirmed | Saving the backup link and the definitions, downloading, verifying and test-running the new binary next to the target | Laying the spare part beside the machine |
| Replaced | The new binary is on disk | Running the post-update step, then the loaded check on Linux | The part swapped, the machines still running on the old one |
| Rewritten | Binary and definitions are new | Restarting the services that were running | Switching the machines over one by one |
| Waiting | Every restart issued | Polling the services until each reports the new version, at most 60 seconds | Watching the gauges come up |
| RollingBack | A step after the replacement failed or a signal arrived | Restoring binary and definitions, restarting what it restarted, waiting for the old version | Putting the old part back |
| Done, RolledBack, RollbackFailed | Final | Reporting | The logbook entry |

## Core Algorithms and Flows

### Worked Example

A Linux host has a system installation of peers 0.7.0 at `/usr/local/bin/peers`: the Broker service runs (main process id 812), the relay service is installed and stopped. Release 0.7.1 adds a setting to the Broker's definition. Root runs `sudo peers update` and confirms.

| Step | Event | Binary on disk | Definitions | Services |
|---|---|---|---|---|
| 1 | Inventory, identity, lock `/run/peers/update.lock`; latest is 0.7.1; confirmed | 0.7.0 | 0.7.0 format | Broker 0.7.0 (812), relay stopped |
| 2 | Save: link `/usr/local/bin/.peers-rollback-a1b2` to the binary; both units read into memory | 0.7.0, also under the link | 0.7.0 format | Unchanged |
| 3 | Download, verify, test-run `--version` in `/usr/local/bin/.peers-update-c3d4` | 0.7.0, staged 0.7.1 beside it | 0.7.0 format | Unchanged |
| 4 | Rename the staged file over `/usr/local/bin/peers` | 0.7.1 | 0.7.0 format | Broker still runs 0.7.0 code (812) |
| 5 | `/usr/local/bin/peers internal post-update` creates `/usr/local/bin/peers-broker` and `/usr/local/bin/peers-relay` as relative links, rewrites `peers.service` and `peers-relay.service` to start them, runs `daemon-reload` | 0.7.1 | 0.7.1 format, both units | Unchanged |
| 6 | Loaded check: both units' loaded `ExecStart` and `Environment` equal those on disk | 0.7.1 | 0.7.1 format | Unchanged |
| 7 | `systemctl restart peers.service`; the relay service is not touched | 0.7.1 | 0.7.1 format | Broker 0.7.1 (1290), relay stopped |
| 8 | `Status` on `/run/peers/broker.sock` from process 1290 reports 0.7.1 | 0.7.1 | 0.7.1 format | Unchanged |
| 9 | Remove the link and any stale `.peers-update-*` file; report | 0.7.1 | 0.7.1 format | Broker 0.7.1, relay stopped; `peers-relay start` later runs it on 0.7.1 with the new unit |

Had the relay service been running and failed to start at step 7, the rollback would rename the link back over the target (0.7.0 on disk), write both saved units back and run `daemon-reload` (0.7.0 format), restart the Broker service and the relay service, which were both restarted at step 7, and wait until both report 0.7.0, then exit 1 with `Rolled back to peers 0.7.0: …`. Services of `alice`'s user level running `/usr/local/bin/peers` keep their process ids and their 0.7.0 code throughout.

A second example is an update over a relay of relay protocol version 1. A Linux host has a system installation of peers 0.8.0 at `/usr/local/bin/peers`: the Broker service runs and the relay service runs, the relay as root under its version 1 definition, with the status record at `/run/peers/relay-status.json` and a configuration that does not set `relay.address`. Root runs `sudo peers update`, which 0.8.0's updater drives, and confirms.

| Step | Event | Binary on disk | Definitions | Services |
|---|---|---|---|---|
| 1 | Inventory, identity, lock; latest is 0.9.0; confirmed | 0.8.0 | 0.8.0 format | Broker 0.8.0, relay 0.8.0 |
| 2 | Save the backup link and both units | 0.8.0 | 0.8.0 format | Unchanged |
| 3 | Download, verify, test-run 0.9.0 beside the target | 0.8.0 | 0.8.0 format | Unchanged |
| 4 | Rename the staged file over `/usr/local/bin/peers` | 0.9.0 | 0.8.0 format | Both still run 0.8.0 code |
| 5 | `internal post-update` of 0.9.0 creates the links, rewrites `peers.service` and rewrites only `peers-relay.service`'s start command to the `peers-relay` link, because `/etc/peers/relay.yaml` sets no `relay.address` | 0.9.0 | Broker 0.9.0 format, relay 0.8.0 format except its start command | Unchanged |
| 6 | The step creates no account and no file; `/etc/peers/relay.yaml`, `/etc/peers/relay-users.yaml` (root, `0600`) and `/var/lib/peers/relay/` stay as they are; `daemon-reload` | 0.9.0 | Unchanged | Unchanged |
| 7 | Loaded check: the relay unit is unchanged and loaded | 0.9.0 | Unchanged | Unchanged |
| 8 | Restart both services | 0.9.0 | Unchanged | Broker 0.9.0; relay 0.9.0 under its version 1 definition |
| 9 | The Broker reports 0.9.0. The relay holds without serving and writes `/run/peers/relay-status.json` with its process id, 0.9.0 and the warning that names `relay.address` and the commands; 0.8.0's updater reads that record and accepts it | 0.9.0 | Unchanged | Unchanged |
| 10 | Remove the link and any stale `.peers-update-*` file; report both services restarted | 0.9.0 | Unchanged | Broker 0.9.0, relay 0.9.0 holding |

`sudo peers-relay status` then shows that the relay runs without serving and why. The operator sets `relay.address` and the other version 2 keys, and runs `sudo peers-relay install`, which creates the relay account and group, gives the configuration file and the users and keys file the relay group and mode `0640`, creates `/var/lib/peers-relay/`, rewrites the definition to run the relay as the relay account and restarts it. The relay then serves version 2 and writes `/run/peers-relay/relay-status.json`; a later `sudo peers update` rewrites the relay's definition as it rewrites the Broker's.

### Steps

| # | Step | On failure |
|---|---|---|
| 1 | Refuse a binary that is not a release build | Exit 1, nothing changed |
| 2 | Level from the effective user id; inventory of both kinds at the level | Exit 1, nothing changed |
| 3 | Target: the client binary, the running executable with symbolic links resolved. Identity: a caller other than root whose target is the binary of a system-level definition is refused; every installed definition of the level must start the target or a program-name link resolving to it; the target's directory must accept a temporary file from the caller. A definition that starts another binary makes the error name the client binary, `<client> update` | Exit 1, nothing changed, no request sent |
| 4 | Take the level's lock: `flock` on `update.lock` in the level's runtime directory, created `0600`, held until exit | Exit 1 |
| 5 | Look up the latest release; stop when it is not newer | Exit 1 on a lookup error, 0 when up to date |
| 6 | Question, unless `--yes` | Exit 0 when refused |
| 7 | Save the backup link and the definitions; fetch the release by its tag, so that the confirmed version is the one installed; download the archive and `checksums.txt`, verify, extract and test-run the new binary in the target's directory | Exit 1, nothing changed (`REQ-update-005`, `REQ-update-039`) |
| 8 | Rename the staged binary over the target and sync the directory | From here every failure rolls back |
| 9 | Run `<target> internal post-update` with argv[0] `peers` through `progname.Command`, at most 30 seconds; exit status 2 means no step unless its standard error carries a Go runtime panic, which is a failure | Rollback |
| 10 | Linux: `service.DefinitionsLoaded` | Rollback |
| 11 | Restart each service that was running at step 2, the Broker service before the relay service, without waiting for readiness between them (Linux `systemctl restart`, macOS `bootout`, unload wait, `enable`, `bootstrap`). A stopped service is not started (`REQ-update-030`) | Rollback |
| 12 | Wait: one 60-second deadline from the return of the last restart. Poll every 250 milliseconds. The Broker service reports when its level's local socket answers from the main process id and `Status.current_version` is the new version, which a Broker in diagnostics only also answers. The probe reads `Status` without a preceding `Hello`, so a restarted Broker whose local protocol version differs from the running binary's still answers. The relay service reports when its status record's `pid` is the main process id, that process is alive and `version` is the new version. The record is read at the level's path and, when that names no live process, at each path where a relay holding under a version 1 definition writes it, with the owner rule of that path (the relay hook `V1StatusFiles`), so an update over a relay that still holds completes too. A report of another version, an exit of the service, or the deadline fails the update | Rollback |
| 13 | Remove the backup link, the leftover links reported, and the stale `.peers-update-*` files beside the binary, both found when the lock was taken; print the result, naming each removed link | — |
| 14 | Run as root, after step 13 or after step 5 when the installation is up to date: read the user-level definitions of the accounts `service` lists, at most 10 seconds, and print a line for each that starts the target with a removed command path (`REQ-update-047`) | A note on standard error; the outcome and the exit code are unchanged |

The 60-second wait limit is a constant, not a configuration item (`REQ-update-035`); a binary built with the `peers_testenv` build tag reads `PEERS_TEST_UPDATE_WAIT` to shorten it, and a release build does not contain that code. The 60 seconds cover launchd's 10-second throttle, a service manager's restart delay and a service's startup up to the point where it answers with its version.

Verification follows [ADR-self-update](../../adr/adr-self-update.md): the archive must be named exactly `peers_<version>_<GOOS>_<GOARCH>.tar.gz`; the archive is limited to 100 MiB and `checksums.txt` to 64 KiB, read in lines of at most 1 KiB; the SHA-256 of the archive must equal its line in `checksums.txt`; extraction takes only the regular file `peers` and refuses path traversal and symbolic links; the staged binary must print exactly `peers <version>` for `--version` within 30 seconds; it gets the target's mode and owner and is synced before the rename.

### Rollback

Each step runs once, in order, and a failed step stops the rollback:

1. Rename the backup link over the target and sync the directory.
2. Write back every saved definition, bytes and mode, through a temporary file and `rename`; on Linux run `daemon-reload`.
3. Restart each service in the restart set, including one that came up on the new version; on macOS by `bootout` and `bootstrap`, which loads the restored plist. A service that was running and whose restart was never issued is not touched: it still runs the old code and its loaded definition is the old one.
4. Wait, as in step 12 with its own 60-second deadline, until each restarted service reports the old version, the version of the restored binary.

The rollback leaves the program-name links in place: they point at the client binary, and the restored old binary runs the client tree under any name and ignores them.

A rollback to an earlier release runs a Broker that reads only the configuration file's `relays` section: it does not read `relays.yaml`, so it uses the entries the section still holds, none once the user has moved them, and `relays.yaml` stays for the next update.

When all four succeed, the command prints `Rolled back to peers <old>: the binary and the service definitions were restored; <services> run peers <old> again.` and exits 1. When one fails it prints `Rollback failed: <reason>`, then the actual state: `The binary at <path> is peers <v>.`, from running `<path> --version` for at most 5 seconds, or `The version of the binary at <path> cannot be determined: <reason>.`; each definition that could not be restored with its path; and `Not running: the <level>-level <kind> service[, …].` from the service manager, or `Every peers service of the <level> level that was running when the update started is running.`. It exits 1, never prints a success statement, and does not retry (`REQ-update-037`, `REQ-update-040`, `REQ-update-041`).

### Signals

Before step 8, `SIGINT`, `SIGTERM` and `SIGHUP` stop the command, the staged file is removed and nothing has changed. From step 8 on, the first of them moves the command to the rollback; signals during the rollback are ignored, so a closed terminal or a dropped SSH session still leaves the level on one version. From step 8 on, every process the command starts runs in a process group of its own and `SIGPIPE` is ignored, so an interrupt or a hangup from the terminal and a closed output pipe reach only the command, which then rolls back. `SIGKILL` can leave a half-done update; the backup link remains beside the target.

### The Version Check

The checker runs only in a release build. It waits 1 minute after start, checks, then checks every `update.check_interval` (default 24 hours, values below 1 hour invalid) while `update.check` is true (default true). A changed interval or switch takes effect from the next period; turning the check off clears the available version at once. A failed request or an unparsable reply is logged at Debug and keeps the previous result; nothing else in the process waits on the check. The result lives in memory only. The Broker reads both keys from its configuration file, the relay from the relay's configuration file, so each service's check is configured independently (`REQ-broker-config-091`, `REQ-update-033`, `REQ-update-034`). An embedded Broker runs the same check, only in a release build, and reads both keys from the configuration its session's tools set (`set_config`) rather than from a file; its configuration is in memory unless a persistence directory is given ([config](design-config.md)), and a failed check affects nothing else. No startup option or environment variable sets either key: without a persistence directory every session starts with `update.check` true, so nothing set before a session starts prevents its first check, and `set_config update.check false` stops the checks that follow in that process; with a persistence directory the value is stored there and applies to the sessions started later with it (`REQ-embedded-broker-020`).

## Error and Failure Semantics

| Failure | When | Outcome |
|---|---|---|
| Not a release build, identity, another definition's binary, unwritable directory, lock held | Before any request | Exit 1, nothing changed |
| Release lookup fails | Before the question | Exit 1, nothing changed |
| Download, checksum, extraction or version test fails | Staging | Exit 1, target unchanged, running services untouched |
| Post-update step fails or exceeds 30 seconds | After the replacement | Rollback |
| A rewritten definition is not loaded (Linux) | After the replacement | Rollback |
| A restart command fails | After the replacement | Rollback |
| A service reports another version, exits, or does not report within 60 seconds | After the replacement | Rollback |
| A rollback step fails | During the rollback | Exit 1 with both failures and the actual state |
| The account list or a definition of another account cannot be read, or the check runs past 10 seconds | After a success or an up-to-date result, at the system level | A `peers update:` note on standard error; outcome and exit code unchanged |

The reason printed names the step, the service, and the error the service manager or the probe returned. An update can be run again after any failure; a rolled-back level is in the state it had before.

## Concurrency and Transaction Boundaries

One update of a level runs at a time: the lock is an exclusive `flock` on the level's `update.lock`, released by the kernel when the process exits, so a killed command leaves no stale lock. Updates of the two levels do not exclude each other, and `peers-broker` and `peers-relay` commands do not take the lock. The transaction boundary is the level: the binary file and every definition of the level change together or are restored together, and no service of the other level is part of it. The checker's result is guarded by a mutex; a reader sees the previous complete result or the new one.

## Implementation Status

| Capability | Status | Code |
|---|---|---|
| Package `internal/update`, independent of `broker` | Implemented | `internal/update` |
| Release lookup and version comparison | Implemented | `internal/update/api.go` `Latest`, `internal/update/version.go` `Newer`, `IsReleaseVersion` |
| Download, verification, staging and replacement | Implemented | `internal/update/apply.go` `Stage`, `Commit` |
| Periodic version check | Implemented | `internal/update/checker.go` `Checker`, `NewChecker`, `internal/broker/updatecheck.go` `startUpdateChecks`, `internal/relay/versioncheck.go` `startVersionCheck` |
| Version check and hint of an embedded Broker | Implemented | `internal/broker/embedded.go` `StartEmbedded`; `internal/mcpserver/updatehint.go` `hintText` |
| Hint texts naming `peers update` only | Implemented | `internal/mcpserver/termcmd/format.go` (`WriteStatus`), `internal/mcpserver/updatehint.go` `hintText`, `cmd/peers/relay_status_cmd.go` (`relayServiceStatus`) |
| Question and `--yes` | Implemented | `cmd/peers/update_cmd.go`, `internal/update/run.go` |
| Write permission check before any download | Implemented | `internal/update/run.go` (the identity step) |
| Root required for the system level | Implemented | `internal/update/run.go` (the identity step) |
| Update performed by the command's process at one level, rewriting every definition, restarting the running services and waiting 60 seconds | Implemented | `internal/update/run.go` `Run`, `internal/service/relayreport.go` |
| Update over a relay of a release with relay protocol version 1: the relay's definition kept while `relay.address` is unset, the report of a holding relay read at its version 1 path | Implemented | `internal/service/postupdate.go` `RewriteDefinitions`, `internal/service/relayreport.go` `ReadRelayReport` |
| Rollback of binary and definitions after any later failure | Implemented | `internal/update/run.go` `Run` |
| Rollback failure report, signals, update lock | Implemented | `internal/update/run.go` `Run` |
| Removing the leftover rollback links and stale update files after a successful update | Implemented | `internal/update/run.go` `Run` (`noteLeftovers`, `removeLeftovers`, `reportLeftoversLeftInPlace`), `internal/update/postupdate.go` `leftoverFiles`, `isRollbackLink`, `removeIfPresent` |
| Post-update step with the program names: the links created and argv[0] fixed to `peers` | Implemented | `internal/service/postupdate.go` `RewriteDefinitions`, `internal/progname/links.go` `EnsureLinks`, `internal/update/run.go` `postUpdateStep` |
| Start-command-only rewrite of the relay definition when `relay.address` is unset | Implemented | `internal/service/postupdate.go` `rewriteRelayStartCommand`, `rewriteUnitExecStart`, `rewritePlistProgramArguments` |
| Naming other accounts' user-level services left on a removed command path (REQ-update-047) | Implemented | `internal/update/run.go` `reportRemovedPathServices`, `cmd/peers/update_cmd.go` `updateCmd` |
