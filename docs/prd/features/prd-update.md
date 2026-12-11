# Automatic updates

## Problem Statement

After a user installs peers, new versions are published only on GitHub and the user does not go looking for them. A running [peers service](../../glossary.md) may therefore stay on an old version for a long time and miss fixes and improvements. The user needs a way to discover and install a new version without leaving the terminal, and at the same time installing a new version amounts to replacing a running process with new code, which the user must decide explicitly and never happen silently.

## Scope

This document covers the periodic check for official releases by each running Broker, whether it runs as the Broker service, was started by hand or is an [embedded Broker](../../glossary.md) (`REQ-embedded-broker-020`), and by the [relay](../../glossary.md) service, the update hint in the terminal status output and in a session, the version `peers-broker status` and `peers-relay status` show, and the terminal command `peers update`: the identity it must run as, its prompt, the download, verification and replacement of the binary for an official release, the rewrite of the service definitions, the restart of the running peers services of the level it updates, the wait until the restarted services run the new version, and the rollback when any step after the replacement of the binary fails. After replacing the binary, the new binary rewrites the service definitions of the level in its own format, so that a service restarted by the update, and a stopped service when it is next started, runs with the startup method the new version requires. It also covers the update of a level on which a relay service of a release that speaks relay protocol version 1 runs: the update completes, and the relay keeps running without serving until its operator sets its new configuration. It also covers the notice that a `peers update` run as root prints about other accounts' user-level services whose definitions start the system-level installation's binary with a command path it no longer accepts (`REQ-update-047`).

### Out of Scope

- Prereleases and drafts. The check and the update target official releases only.
- Signing of release artifacts and signature verification.
- Automatic updates for non-release builds, such as a binary running with a `dev` or `e2e` version.
- Automatic installation without confirmation. Installation must be confirmed by the user: answering the prompt in the terminal or explicitly passing a parameter that skips the prompt.
- Starting an update from a session. A tool result carries only the update hint (`REQ-update-003`).
- Updating a system-level installation as an account other than root.
- Updating both levels in one run of `peers update`.
- Distribution and upgrades through a system package manager.
- Audit records of updates. Neither `peers update` nor a peers service writes an audit record about an update.
- Updating with `peers update` an installation whose service definitions start a peers service with a parameter that selects the level (`REQ-broker-config-120`). `peers-broker run` and `peers-relay run` accept no such parameter (`REQ-broker-config-097`); running the install script again, under sudo for a system-level installation, rewrites the Broker service's definition.

## Actors

| Actor | Authority |
|---|---|
| User | Views status in the terminal and runs `peers update`, deciding whether to install a new version; updates a user-level installation as the account that owns it. |
| agent | Receives the update hint in a tool result. |
| Administrator | Runs the system-level peers services and updates the system-level installation as root. |

## Functional Requirements

### REQ-update-001

A Broker, whether it runs as the Broker service or was started by hand, MUST check, at the configured interval, whether this project has an official release on GitHub newer than the current version, excluding prereleases and drafts. A failed check MUST NOT affect other functions. The user MUST be able to turn the check off through configuration and to change the check interval. An embedded Broker is covered by `REQ-embedded-broker-020` instead.

- **Acceptance**: A Broker runs a version below the latest official release and learns of the new version within the check interval after startup; after the check is turned off and the Broker restarted, it sends no more check requests; with the check request made to fail, listing agents and sending messages work as usual.
- **Status**: Implemented
- **E2E test**: `TestREQUpdate001_PeriodicCheck`

### REQ-update-002

When a new version is available, a user viewing a Broker's status in the terminal MUST see the current version, the available version and the method to update.

- **Acceptance**: When a new version is available, running the status command produces output that contains both version numbers and the update command; when there is no new version, the update hint does not appear in the output.
- **Status**: Implemented
- **E2E test**: `TestREQUpdate002_StatusShowsAvailableVersion`

### REQ-update-003

When a new version is available, in every session with the tools enabled the result of the first tool call MUST carry an update hint stating the available version and that the update is made by running `peers update` in a terminal; in one session the same version is hinted only once.

- **Acceptance**: When a new version is available, calling a tool twice in a row in one session produces a hint only on the first result, and the hint names `peers update` and names no tool for updating; opening another session and calling again produces the hint once more.
- **Status**: Implemented
- **E2E test**: `TestREQUpdate003_SessionHintOncePerSession`

### REQ-update-004

The user MUST be able to run `peers update [--yes]` in the terminal. The command shows the current and available versions and asks whether to update; after the user confirms, it downloads this platform's release package, verifies it and then replaces the current binary, and restarts the Broker service of a user-level installation with the new version when it is running. `--yes` skips the prompt; with no terminal and no `--yes`, the command reports an error and exits with status 1.

- **Acceptance**: On a host where the service is installed as a user service, running the update command and confirming leads, when the command finishes, to `peers --version` printing the new version and the Broker running the new version; if the user declines, neither the binary nor any peers service changes; run with `--yes`, the command completes the update without asking.
- **Status**: Implemented
- **E2E test**: `TestREQUpdate004_ConfirmedUpdateRestartsUserService`, `TestREQUpdate004_RefusedUpdateChangesNothing`, `TestREQUpdate004_YesSkipsPrompt`

### REQ-update-005

For a user-level installation, `peers update` MUST fail, and leave the existing binary and the running Broker service unchanged, when the downloaded release package's checksum does not match, extraction fails, or the new binary cannot run with the expected version.

- **Acceptance**: On a user-level installation with the Broker service running, induce a release package checksum mismatch, a corrupted release package and a new binary reporting a different version number; in all three cases `peers update` reports an error, `peers --version` still prints the original version and the Broker service keeps running.
- **Status**: Implemented
- **E2E test**: `TestREQUpdate005_FailedUpdateKeepsBinaryAndService`

### REQ-update-006

For a user-level installation, when the account running `peers update` has no write permission on the directory containing the current binary, the update MUST fail before downloading and state that it must be run as an identity that has write permission on the directory.

- **Acceptance**: Running the user update command as an account without write permission on the directory containing the current binary makes the command report insufficient permission before it sends any download request, stating the required identity.
- **Status**: Implemented
- **E2E test**: `TestREQUpdate006_UpdateRequiresWritePermission`

### REQ-update-009

`peers update` MUST rewrite the service definition of each peers service installed at the level it updates, running or stopped, in the new version's format using the new binary, so that each service it restarts runs the new version with the new definition, and a stopped service, which stays stopped (`REQ-update-030`), runs the new version with the new definition when it is next started. The relay service's definition is rewritten only while the level's relay configuration sets `relay.address`; while it does not, the update leaves that definition as it is (`REQ-update-042`).

- **Acceptance**: At system level, run as root, and at user level, with the Broker service running, the relay service stopped and the relay's configuration setting `relay.address`, update from the current version to a next version whose service definitions differ. After the update, the Broker service runs the new version with a setting only the new version writes in effect, and the environment settings the user added earlier, such as a proxy, remain in effect; the relay service is still stopped. Start it with `peers-relay start`: it runs the new version with the setting only the new version writes in effect. Repeat with the Broker service stopped and the relay service running, starting the Broker service after the update, with the same result for each service. Verify on Linux and macOS separately.
- **Status**: Not implemented
- **E2E test**: `TestREQUpdate009_UpdateRewritesServiceUnitInNewFormat`, `TestREQUpdate009_UserLevelRewritesAndRestarts`, `TestREQUpdate009_StoppedServiceRunsNewDefinitionWhenStarted`, `TestREQUpdate009_LaunchDaemonRewrittenAndRestarted`, `TestREQUpdate009_StoppedLaunchDaemonRunsNewPlistWhenStarted`, `TestREQUpdate009_UserLaunchAgentRestarted` (macOS), `test/e2e/system/relay_service_update_test.go` `TestRelayUpdateRewritesDefinitionsUserLevel`, `TestRelayUpdateRewritesDefinitionsSystemLevel` (Linux), `test/e2e/darwinservice/system/relay_test.go` `TestRelayUpdateLaunchd` (macOS). On macOS the user-level relay update and the case where the relay runs while the Broker is stopped have no test, the environment settings the user added are asserted only for the system-level Broker; those parts keep the status at Not implemented.

### REQ-update-010

When the new binary does not provide a post-update step, `peers update` MUST treat it as needing no post-update step and complete the update.

- **Acceptance**: With the Broker service and the relay service running, update to a new version that implements no post-update step: the update succeeds and both services run the new version.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/update_post_install_test.go` `TestREQUpdate010_UpdateWithoutPostUpdateStep`, `test/e2e/system/relay_service_update_test.go` `TestRelayUpdateWithoutPostUpdateStep`

### REQ-update-011

When any step after the replacement of the binary fails, `peers update` MUST restore the old binary and the old service definitions of the level it updates, and report the failure with its reason.

- **Acceptance**: With the Broker service and the relay service running, update in each of these cases: the new version provides a post-update step and that step fails; that step exceeds its time limit; the service manager does not load a rewritten service definition; a service does not start; a service starts on another version; the wait of `REQ-update-035` runs out, its time limit shortened by a means available to tests. Each update fails and its output contains the reason, `peers --version` prints the old version, and the service definitions the service manager has loaded are those from before the update. Verify on Linux and macOS.
- **Status**: Not implemented
- **E2E test**: `TestREQUpdate011_FailedPostUpdateRollsBack`, `TestREQUpdate011_PostUpdateTimeoutRollsBack`, `TestREQUpdate011_UnloadedDefinitionRollsBack`, `TestREQUpdate011_AnotherVersionRollsBack`, `TestREQUpdate035_WaitTimeoutRollsBack`, `TestREQUpdate036_BrokerThatDoesNotStartRollsBack`, `TestREQUpdate011_FailedPostUpdateRestoresLaunchDaemon` (macOS), `test/e2e/system/relay_service_update_rollback_test.go` `TestRelayUpdate011FailedPostUpdate`, `TestRelayUpdate011PostUpdateTimeout`, `TestRelayUpdate011DefinitionNotLoaded`, `TestRelayUpdate011RelayDoesNotStart`, `TestRelayUpdate011RelayOnAnotherVersion`, `TestRelayUpdate035WaitTimeout` (Linux), `test/e2e/darwinservice/system/relay_test.go` `TestRelayUpdateLaunchd` (macOS). On macOS only the failed post-update step is tested; the time limit, a service that does not start, a service on another version and the REQ-update-035 wait have no macOS test (the unloaded-definition case is checked on Linux only by design).

### REQ-update-012

The relay service MUST check, at the configured interval, whether this project has an official release on GitHub newer than the current version, excluding prereleases and drafts.

- **Acceptance**: A relay service runs a version below the latest official release and learns of the new version within the check interval after startup, so that its status shows the available version (`REQ-update-013`).
- **Status**: Implemented
- **E2E test**: `test/e2e/system/relay_update_check_test.go` `TestREQUpdate012_RelayLearnsNewRelease`

### REQ-update-013

When a new version is available, a user viewing the relay service's status in the terminal MUST see the current version, the available version and the method to update.

- **Acceptance**: When a new version is available, running `peers-relay status` produces output that contains both version numbers and the update command; when there is no new version, the update hint does not appear in the output.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/relay_service_control_test.go` `TestRelayServiceStatus/REQ-update-013`

### REQ-update-014

`peers update` MUST restart with the new version the relay service of the level it updates and, at system level, the Broker service, each if it is running when the update starts.

- **Acceptance**: At user level, with the Broker service and the relay service running, run `peers update` and confirm: when the command finishes, the relay service runs the new version under a new process id. At system level, run as root, with the Broker service and the relay service running, run `peers update` and confirm: when the command finishes, `peers --version` prints the new version and both services run the new version under new process ids. At a level with only the relay service installed and running, the update leaves the relay service running the new version.
- **Status**: Implemented
- **E2E test**: `TestREQUpdate014_SystemUpdateRestartsBrokerService`, `test/e2e/system/relay_service_update_test.go` `TestRelayUpdateRestartsRunningServices`

### REQ-update-019

`peers-broker status` and `peers-relay status` MUST show the version of peers that the selected peers service is running.

- **Acceptance**: On a host with both the Broker service and the relay service installed and no newer official release, run `peers-broker status` and `peers-relay status`: each output contains the version `peers --version` prints. With a newer official release available, both outputs still contain that version. In the setup of `REQ-update-031`, after root updates the system level, `peers-broker status` run by account U, which acts on U's user Broker (`REQ-broker-config-099`), shows the old version while `peers --version` prints the new one.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/status_by_account_test.go` `TestServiceStatusByAccount/REQ-update-019` (the Broker half, no newer release: the version line holds `peers --version`), `test/e2e/system/update_test.go` `TestREQUpdate002_StatusShowsAvailableVersion` (the version line with a newer release available), `test/e2e/system/relay_service_control_test.go` `TestRelayServiceStatus/REQ-update-019` (the relay half), `test/e2e/system/relay_service_update_test.go` `TestRelayUpdateOtherLevelUntouched` (the `REQ-update-031` setup)

### REQ-update-026

An update through `peers update` MUST NOT change the MCP server registration of any account, including the account that runs it.

- **Acceptance**: On a user installation and on a system installation, several accounts hold MCP server registrations of peers, one of them without `--agent-type`. After `peers update`, `claude mcp get peer` for each account, the updating account included, shows exactly what it showed before the update.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/update_claude_test.go` `TestREQUpdate026_ClaudeRegistrationsUnchanged` (peer's registration with `--agent-type`, other's without, and root's: a user-level update run by peer and a system-level update run as root leave each account's stored registration and the `claude mcp get peer` report byte for byte unchanged)

### REQ-update-028

`peers update` MUST update a system-level installation only when run as root; run as any other account, it MUST fail before sending any download request and state that it must be run as root (with sudo).

- **Acceptance**: On a host with only a system-level installation and its Broker service and relay service running, an account that is not root but belongs to the Broker's admin group and has write permission on the Broker's configuration file runs `peers update`: the command fails, the test release server receives no download request, the output states that root (sudo) is needed, and the binary with its owner and permissions, each service's version and each service's process id are unchanged. Run with sudo, the update succeeds and both services run the new version.
- **Status**: Implemented
- **E2E test**: `TestREQUpdate028_NonRootRefusedOnSystemInstallation`, `test/e2e/system/relay_service_update_test.go` `TestRelayUpdateRootRequired`

### REQ-update-029

The download, verification and replacement of the binary in an update MUST be performed by the process that runs `peers update`, not by a peers service.

- **Acceptance**: At user level, and at system level run as root, with the Broker service and the relay service running, the test release server receives the release package and checksum requests only from the process running `peers update`, and neither service process sends it any request other than the version check (`REQ-update-001`, `REQ-update-012`). With every peers service of the level stopped, `peers update` replaces the binary the same way and `peers --version` then prints the new version.
- **Status**: Implemented
- **E2E test**: `TestREQUpdate029_CommandDownloadsNotTheService`, `test/e2e/system/relay_service_update_test.go` `TestRelayUpdateCommandDownloads`

### REQ-update-030

`peers update` MUST NOT start a peers service of the level it updates that is stopped when the update starts.

- **Acceptance**: At user level and at system level, with the Broker service running and the relay service stopped, after the update the Broker service runs the new version and the relay service is still stopped: the service manager reports it stopped and no relay process runs. The same with the Broker service stopped and the relay service running. With both stopped, the binary is replaced and neither service runs afterwards.
- **Status**: Implemented
- **E2E test**: `TestREQUpdate009_StoppedServiceRunsNewDefinitionWhenStarted`, `TestREQUpdate009_StoppedLaunchDaemonRunsNewPlistWhenStarted` (macOS), `test/e2e/system/relay_service_update_test.go` `TestRelayUpdateRewritesDefinitionsUserLevel`, `TestRelayUpdateRewritesDefinitionsSystemLevel`

### REQ-update-031

`peers update` MUST NOT stop, restart or modify any peers service at the level it does not update, also when that service runs the binary file that the update replaces.

- **Acceptance**: On a host with a system-level Broker service and relay service running, account U has a user-level Broker service running whose service definition runs the system installation's binary file with the old command path (`<system bin> service run --allow-degraded`). Root runs `peers update` and confirms: U's user-level Broker service keeps its process id, its service definition is unchanged, and `peers-broker status` run by U shows the old version (`REQ-update-019`); restarting that service fails, because the new binary refuses the old command path, until U reinstalls it with `peers-broker install`, after which it runs the new version through the program-name link. Separately, U updates a user-level installation of its own while both system-level services run: each system-level service keeps its process id, its service definition and the version it runs.
- **Status**: Implemented
- **E2E test**: `TestREQUpdate031_OtherLevelUntouched`, `test/e2e/system/relay_service_update_test.go` `TestRelayUpdateOtherLevelUntouched`

### REQ-update-032

A failed version check by the relay service MUST NOT affect relaying.

- **Acceptance**: With the relay service's check request made to fail, two Brokers register at the relay, and a [relayed link](../../glossary.md) between them is established and carries messages.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/relay_update_check_test.go` `TestREQUpdate032_FailedCheckKeepsRelaying`

### REQ-update-033

The user MUST be able to turn the relay service's version check off through the relay's configuration file.

- **Acceptance**: After the check is turned off in the relay's configuration file and the relay service restarted, the relay service sends no more check requests.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/relay_update_check_test.go` `TestREQUpdate033_CheckOffSendsNothing`

### REQ-update-034

The user MUST be able to change the interval of the relay service's version check through the relay's configuration file.

- **Acceptance**: Set the check interval in the relay's configuration file to a value shorter than the one in effect and restart the relay service: the relay service's check requests reach the test release server at the new interval.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/relay_update_check_test.go` `TestREQUpdate034_IntervalChange`

### REQ-update-035

`peers update` MUST report success only when every peers service it restarted runs the new version, waiting for that up to a time limit; running out of the time limit is a failure of the update, rolled back as `REQ-update-011` specifies.

- **Acceptance**: At user level, and at system level run as root, with the Broker service and the relay service running, update to a new version under which both services come up on the new version within the time limit: the command reports success, and at the moment it does, both services report the new version. With the time limit shortened by a means available to tests, update to a new version under which the relay service keeps reporting the old version after its restart: the command does not report success, fails when the shortened time limit runs out with output stating the reason, and is rolled back (`REQ-update-011`, `REQ-update-036`).
- **Status**: Implemented
- **E2E test**: `TestREQUpdate035_WaitTimeoutRollsBack`, `test/e2e/system/relay_service_update_rollback_test.go` `TestRelayUpdate035WaitTimeout`

### REQ-update-036

After a failure that `REQ-update-011` covers, every peers service of the level that was running when the update started MUST run the old version when `peers update` exits, also a service whose restart on the new version succeeded.

- **Acceptance**: At user level, and at system level run as root, with the Broker service and the relay service running, update to a new version under which the Broker service restarts on the new version and the relay service fails to start: when the command exits, both services run the old version. Update to a new version whose post-update step fails before any service is restarted: when the command exits, both services run the old version. With the relay service stopped when the update starts, update to a new version on which the Broker service fails to start: when the command exits, the Broker service runs the old version and the relay service is still stopped (`REQ-update-030`).
- **Status**: Implemented
- **E2E test**: `TestREQUpdate036_BrokerThatDoesNotStartRollsBack`, `test/e2e/system/relay_service_update_rollback_test.go` `TestRelayUpdate036RunningServicesBackOnOldVersion`

### REQ-update-037

When the rollback of `REQ-update-011` itself fails, `peers update` MUST report both failures and the actual state, naming the version of the binary on disk and each peers service of the level that is not running.

- **Acceptance**: With the Broker service and the relay service running, induce a failed restart of a service on the new version and then a failed restore, for example the old binary cannot be put back: the command's output contains the reasons of both failures, the version of the binary on disk and each peers service of the level that is not running.
- **Status**: Implemented
- **E2E test**: `TestREQUpdate037_RollbackFailureReportsState`, `test/e2e/system/relay_service_update_rollback_test.go` `TestRelayUpdate037RollbackFailureReportsState`

### REQ-update-038

`peers update` run as root MUST update the system-level installation.

- **Acceptance**: On a host with a system-level installation whose Broker service and relay service are running, an ordinary account A has a user-level installation whose Broker service is running. A runs `sudo peers update` and confirms: the system installation's binary prints the new version with `--version` and both system-level services run the new version; A's user-level binary still prints the old version and A's user-level Broker service keeps its process id (`REQ-update-031`).
- **Status**: Implemented
- **E2E test**: `TestREQUpdate031_OtherLevelUntouched`, `test/e2e/system/relay_service_update_test.go` `TestRelayUpdateOtherLevelUntouched`

### REQ-update-039

When the downloaded release package's checksum does not match, extraction fails, or the new binary cannot run with the expected version, `peers update` MUST leave a running relay service unchanged and, at system level, MUST also leave the existing binary and the running Broker service unchanged.

- **Acceptance**: Induce the three cases of `REQ-update-005` at user level with the Broker service and the relay service running: in each case `peers update` reports an error and the relay service keeps running the original version with the same process id. Induce them at system level, run as root, with both services running: in each case `peers update` reports an error, `peers --version` still prints the original version, and both services keep running the original version with the same process ids.
- **Status**: Implemented
- **E2E test**: `TestREQUpdate039_SystemStagingFailuresChangeNothing`, `test/e2e/system/relay_service_update_rollback_test.go` `TestRelayUpdate039StagingFailuresChangeNothing`

### REQ-update-040

When the rollback of `REQ-update-011` itself fails, `peers update` MUST NOT report success.

- **Acceptance**: In the setup of `REQ-update-037`, the command exits with a nonzero exit code and its output contains no statement that the update succeeded.
- **Status**: Implemented
- **E2E test**: `TestREQUpdate037_RollbackFailureReportsState`, `test/e2e/system/relay_service_update_rollback_test.go` `TestRelayUpdate037RollbackFailureReportsState`

### REQ-update-041

When the rollback of `REQ-update-011` itself fails, `peers update` MUST NOT retry the rollback in a loop.

- **Acceptance**: In the setup of `REQ-update-037`, with the restore failing on every attempt, the command exits and reports the failure instead of repeating the restore until it succeeds.
- **Status**: Implemented
- **E2E test**: `TestREQUpdate037_RollbackFailureReportsState`, `test/e2e/system/relay_service_update_rollback_test.go` `TestRelayUpdate037RollbackFailureReportsState`

### REQ-update-042

Updating a level on which a relay service of a release that speaks relay protocol version 1 runs MUST complete without a rollback and without action by the user; afterwards the level's Broker service MUST run the new release, and its relay service MUST keep running, serve nothing, and state what its operator must do to serve relay protocol version 2.

- **Acceptance**: With release 0.8.0 installed and its Broker service and relay service running, at user level and at system level, run as root, on Linux, and at user level on macOS, run `peers update` to the new release and confirm: the command reports success and is not rolled back (`REQ-update-011`), `peers --version` prints the new version, and the Broker service runs the new version. The relay service is still enabled, runs the new version and does not listen on its port, and `peers-relay status` names `relay.address` and the commands that make the relay serve. The relay's service definition is as it was before the update except that its start command names the `peers-relay` link; its configuration file and its users and keys file, with their owners and modes, are as they were before the update, and at system level no relay account exists. At user level on Linux, the relay's configuration also sets `relay.max_connections` to 256, below the version 2 default of `relay.max_unauthenticated`, and its file has mode 0644: the update completes the same way, the relay holds, the status also names both items, and it names the file, its mode 0644 and the required mode 0600; the file keeps mode 0644. Set `relay.address` in the relay's configuration, correct everything else the status names (the items and the file's mode), and run `peers-relay install` with the parameter that selects the relay service: the relay serves relay protocol version 2, and at system level its process runs as the relay account (`REQ-broker-config-089`).
- **Status**: Implemented
- **E2E test**: `test/e2e/system/relay_service_update_v1_test.go` `TestRelayUpdateOverProtocolV1UserLevel`, `TestRelayUpdateOverProtocolV1SystemLevel` (Linux), `test/e2e/darwinservice/relay_update_v1_test.go` `TestRelayUpdateOverProtocolV1LaunchAgent` (macOS)

### REQ-update-043

A `peers update` that succeeds MUST remove every `.peers-rollback-*` link and every stale `.peers-update-*` file, the staged binary and the check file included, that it found next to the binary when it took the update lock, and MUST report each removed link. An update that fails or rolls back MUST leave them and report each link as left in place.

- **Acceptance**: Plant a `.peers-rollback-*` link and a staged `.peers-update-*` file, then run a successful update. Both are gone, and the output names the link as removed. Make the update fail instead: both remain and the `left in place` line is printed.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/update_test.go` `TestREQUpdate043_SuccessfulUpdateRemovesLeftovers`, `TestREQUpdate043_FailedUpdateKeepsLeftovers`

### REQ-update-044

Updating a level installed by a release before the program names MUST complete without a rollback and without action by the user; afterwards both links exist beside the binary, every service definition of the level starts its program through its link, and each service that was running runs the new release.

- **Acceptance**: With 0.10.0 installed and its Broker service and relay service running, at user level and at system level on Linux and at user level on macOS, run `peers update` to the new release: the command reports success and is not rolled back, `peers-broker` and `peers-relay` exist beside the binary as symbolic links, each definition's start command names its link, and both services run the new release. The relay's definition, except its start command, is unchanged, apart from the `PEERS_RUN_LOG` environment variable the current launchd definitions set, which the macOS definition gains.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/update_from_0_10_0_test.go` `TestREQUpdate044_UpdateFrom0100UserLevel`, `TestREQUpdate044_UpdateFrom0100SystemLevel` (Linux) and `test/e2e/darwinservice/update_from_0_10_0_test.go` `TestREQUpdate044_UpdateFrom0100LaunchAgent` (macOS)

### REQ-update-045

An update through `peers update` MUST NOT change Codex CLI's MCP server registration of peers for any account.

- **Acceptance**: An account holds a Codex CLI registration of peers, `codex mcp get peer --json` is saved, and `peers update` runs on a user and a system installation: afterward the same command prints the same document.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/update_codex_test.go` `TestREQUpdate045_UserLevelLeavesCodexRegistration`, `TestREQUpdate045_SystemLevelLeavesCodexRegistration`

### REQ-update-046

An update through `peers update` MUST NOT change opencode's MCP server registration of peers for any account.

- **Acceptance**: An account's global opencode configuration holds the `peer` server, the file is saved, and `peers update` runs on a user and a system installation: afterward the file is byte for byte the same.
- **Status**: Implemented
- **E2E test**: `TestREQUpdate046_OpencodeRegistrationUnchanged`

### REQ-update-047

A `peers update` run as root MUST, after it updates the system-level installation and also when it finds that installation up to date, name each account whose user-level Broker service or relay service definition starts the system-level installation's binary file with a command path that binary no longer accepts, together with the command that account runs to reinstall that service. It MUST NOT change any file or service of another account, and an account list or a definition it cannot read MUST NOT change its result.

- **Acceptance**: On a host with a system-level installation, account U has a user-level Broker service definition that starts the system installation's binary with `service run --allow-degraded`, account W has a user-level relay service definition that starts it with `service run --relay`, and account V has a user-level Broker service definition that starts the `peers-broker` link beside it. Root runs `peers update --yes` to a newer release: the command succeeds, its output names U with `peers-broker install` and W with `peers-relay install` and names no other account, the definition files of U, V and W keep their bytes and modes, and no process of U, V or W is started or stopped. Root runs `peers update --yes` again and the installation is up to date: the output names U and W the same way. After U runs `peers-broker install`, root's next `peers update` names only W. With a FIFO in place of W's definition, the output names that file in one line and the command exits 0 without waiting on it; with no qualifying definition, the output has no such line. After root updates a system-level installation of v0.10.0 on which U's user-level Broker service, installed by v0.10.0 to start the system binary, runs, root's next `peers update` reports the installation up to date and names U with `peers-broker install`, and U's service keeps its process id. Verify on Linux, and on macOS with the accounts' launchd agents.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/update_removed_path_test.go` `TestREQUpdate047_SystemUpdateNamesRemovedPathServices`, `test/e2e/system/update_removed_path_test.go` `TestREQUpdate047_UpToDateAfterUpdateFrom0100`, `test/e2e/darwinservice/system/update_removed_path_test.go` `TestREQUpdate047_UpdateNamesRemovedPathUserServices`

## Assumptions and Dependencies

- Release artifacts are hosted on GitHub Releases, and each official release carries an installation package for this platform and architecture and a `checksums.txt`.
- The host where the user runs the update command can reach GitHub; when it cannot, both the check and the update fail, and other functions are unaffected.
- A version number is a semantic version, and the current version must be an official release for automatic update.
- When the relay service is running, `peers update` at its level restarts it (`REQ-update-014`); what the restart does to [relay registrations](../../glossary.md) and [relayed connections](../../glossary.md) is stated in [Relay](prd-relay.md).
