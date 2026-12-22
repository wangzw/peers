# Broker configuration, audit and operation

## Problem Statement

While working in a session, the user needs to view and adjust a [Broker](../../glossary.md)'s configuration without leaving the session to edit files. Some configuration options affect security. Who can read and who can change them should agree with the operating system's permission on the configuration file, and operating through tools is only a convenience; what was changed must also be findable afterward.

A Broker has three deployment forms. In production deployment an administrator runs it as a system service, and one Broker serves several accounts on the host; for personal use it runs under an ordinary account and serves only that account; after the user installs it as a service once, it starts at login and keeps running, without needing a manual start each time. Several Brokers on one host must not interfere with each other, and one account should not have two system or user Brokers at once. A session that can use neither runs an embedded Broker, specified in [Embedded Broker](prd-embedded-broker.md).

## Scope

This document covers the system and user deployment forms of a Broker and the service scope of each, a Broker's installation, startup, continuous running and uninstallation, degraded run, going offline and online, how the listen address and advertised addresses are determined, reading and modifying configuration and its permissions, the audit log, viewing status on the host, and the configuration of [relays](../../glossary.md) together with their [relay API keys](../../glossary.md). It also covers the relay service, a [peers service](../../glossary.md): installing and controlling it through `peers-relay` at system or user level, and uninstalling it together with the Broker service. Uninstallation covers an account's [chat sessions](../../glossary.md) as part of that account's peers data directory. It further covers which Broker a terminal command acts on, which level a service-management command and `peers-broker run` or `peers-relay run` act on, the start command in a service definition, what `peers-broker status` and `peers-relay status` show about a peers service, what the commands that change a peers service's state report, and the machine-readable `--json` output of the terminal commands this document specifies.

### Out of Scope

- A second confirmation independent of Claude Code's permission mechanism. Whether a tool call needs user confirmation is decided by the Claude Code permission settings of its session; this is independent of the file-permission precondition this document specifies, and the call runs only when both are satisfied.
- An administrator list or roles set up outside file permissions.
- Running several system or user Broker instances under one account.
- Automatically switching to another address or port when the listen address is occupied.
- A peer reading or modifying this Broker's configuration.
- Distributed tracing and metrics export.
- Listing other Brokers in `peers-broker status`; `peers broker list` lists them ([Broker discovery](prd-broker-discovery.md)).
- A parameter of a `peers` command that selects the level of a peers service. The level follows from the account that runs the command, root (sudo) for the system level.
- Reading or changing the relay's configuration through `peers-broker config` or an MCP tool. Reading and modifying configuration covers the Broker's configuration only; the relay's configuration is changed by editing the relay's configuration file or with `peers-relay config set` (`REQ-relay-116`).

## Actors

In this document, account means an operating-system account.

| Actor | Authority |
|---|---|
| agent | Listing agents, listing topics, joining and leaving topics and sending messages require no permission on the configuration file. Reading configuration requires the owning account to have read permission on the Broker's configuration file; modifying configuration, generating pairing keys, initiating pairing and unpairing require write permission. An embedded Broker requires none of these permissions (`REQ-embedded-broker-009`). |
| User | Through Claude Code's permission settings, decides which tool calls need confirmation. For a user Broker under their own account, can directly edit the configuration file, view status and the audit log in the local terminal, install it as a service (started immediately after installation and starting at login), or start it manually in the terminal. |
| Administrator | Installs and starts the system Broker, and by file permission decides which accounts may use it and which accounts may read or modify its configuration. |
| Relay administrator | Defined in [Relay](prd-relay.md). On the relay host, installs, starts, stops, restarts and removes the relay service through `peers-relay`, at its own user level or, with sudo, at system level, and views its status. |

## Functional Requirements

### REQ-broker-config-001

An agent whose account has read permission on the Broker's configuration file MUST be able to read that Broker's current configuration. The permission precondition is specified by `REQ-broker-config-022`.

- **Acceptance**: The alias, whether it is public, the listen address and whether it auto-joins the default topic in the read result match the Broker's actual behavior.
- **Status**: Implemented
- **E2E test**: `test/e2e/discovery_test.go` `TestDiscoveryCardReachesWholeNetwork`

### REQ-broker-config-002

An agent whose account has write permission on the Broker's configuration file MUST be able to modify that Broker's options, except the cases `REQ-broker-pairing-031`, `REQ-broker-config-029`, `REQ-broker-config-075` and `REQ-broker-config-133` specify as not modifiable through tools. The permission precondition is specified by `REQ-broker-config-021`.

- **Acceptance**: Change the alias to a new value; after the call succeeds, reading configuration again gives the new alias.
- **Status**: Implemented
- **E2E test**: `test/e2e/config_tools_test.go` `TestConfigTools/SetAliasIsAudited`

### REQ-broker-config-003

Reading configuration and modifying configuration MUST be authorizable separately.

- **Acceptance**: In Claude Code's permission settings allow only the tool that reads configuration; the agent reading configuration triggers no confirmation, and modifying configuration triggers confirmation.
- **Status**: Implemented
- **E2E test**: `test/realsession/probes/permissions.sh` (run through `.github/workflows/real-session.yml` pushing `probe/permissions`)

### REQ-broker-config-004

A tool with no side effect MUST be declared read-only ([REF-mcp](../../references.md)), and a tool with a side effect MUST NOT be declared read-only. No side effect means neither changing the Broker's state nor delivering messages.

- **Acceptance**: Check the declarations of all tools: listing agents, listing topics, listing Brokers and reading configuration carry the read-only annotation; joining and leaving topics, sending messages, generating pairing keys, initiating pairing, unpairing, modifying configuration, and setting online and offline do not carry the read-only annotation.
- **Status**: Implemented
- **E2E test**: `test/e2e/config_tools_test.go` `TestConfigToolAnnotations`

### REQ-broker-config-005

Generating a pairing key MUST be authorizable independently of modifying configuration.

- **Acceptance**: In Claude Code's permission settings allow only the tool that generates pairing keys; the agent generating a one-time pairing key triggers no confirmation, and modifying configuration triggers confirmation.
- **Status**: Implemented
- **E2E test**: `test/realsession/probes/permissions.sh` (run through `.github/workflows/real-session.yml` pushing `probe/permissions`)

### REQ-broker-config-006

Every modification an agent makes to configuration MUST be written to the audit log, recording the agent that initiated it and its owning account, the option changed, the value before, the value after and the time. For a pre-provisioned static key, only that it changed is recorded, not the value.

- **Acceptance**: After the alias is modified, the audit log gains one record whose content matches this change.
- **Status**: Implemented
- **E2E test**: `test/e2e/config_tools_test.go` `TestConfigTools/SetAliasIsAudited`

### REQ-broker-config-007

Each generation of a one-time pairing key, successful pairing, failed pairing, link establishment, link disconnection and unpairing MUST be written to the audit log, recording the event type, the fingerprints and aliases of the Brokers involved and the time; when an agent initiates it, the initiating agent and its owning account are also recorded.

- **Acceptance**: Run in turn the generation of a one-time pairing key, a failed pairing, a successful pairing, a network disconnect, a network restoration and an unpairing; the audit log gains one record of the corresponding type each, in order; among them, records initiated by an agent carry that agent's address and its owning account.
- **Status**: Implemented
- **E2E test**: `test/e2e/config_tools_cluster_test.go` `TestConfigToolsCluster/PairingAndLinkEventsInOrder`

### REQ-broker-config-008

The audit log MUST NOT record pairing key values or message bodies.

- **Acceptance**: After one pairing and one message send, searching the audit log for the pairing key used and the message body finds neither.
- **Status**: Implemented
- **E2E test**: `test/e2e/config_tools_cluster_test.go` `TestConfigToolsCluster/AuditHasNoSecrets`

### REQ-broker-config-009

A user whose account has read permission on the configuration file of a system or user Broker MUST be able to view that Broker's audit log in the local terminal, the rotated generations it keeps (`REQ-broker-config-138`) included.

- **Acceptance**: Run the command to view the audit log in the terminal as an account with read permission and the output contains all audit records produced earlier that the kept generations hold; run it as an account without read permission and get an insufficient permission error.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/permission_test.go` `TestREQBrokerConfig009_AuditNeedsReadPermissionOnSystemBroker` (system: the output an account with read permission sees corresponds one-to-one with all the Broker's audit records; an account without read permission is refused); `test/e2e/config_tools_test.go` `TestConfigTools/TerminalAuditCommand` (user: the output corresponds one-to-one with `Oracle.Audit`); `test/e2e/audit_rotation_test.go` `TestREQBrokerConfig138_AuditRotation` (user: the command lists the records the kept generations hold, oldest first, and `--limit 10` the newest ten)

### REQ-broker-config-138

A Broker that writes an audit file, an embedded Broker with a persistence directory included, MUST NOT let that file grow past `log.audit_max_mib` MiB. Before appending a record that would, it MUST rotate: remove the rotated generations at or beyond `log.audit_keep`, rename each kept `audit.log.<k>` to `audit.log.<k+1>` from the highest down, rename the current file to `audit.log.1`, and continue in a new `audit.log` with the replaced file's mode, owner and group, without losing or splitting a record. A system Broker runs as root and so gives a new audit.log the owner and group of the root-owned file it replaces. At most `log.audit_keep` rotated generations remain, so with `log.audit_keep: 2` the directory holds `audit.log`, `audit.log.1` and `audit.log.2`. A single record larger than the limit is written whole, and when a rotation step fails the writer keeps writing to the file it holds. `log.audit_max_mib` defaults to 10 and accepts 0 to 1024, where 0 never rotates. `log.audit_keep` defaults to 5 and accepts 1 to 100. Both keys apply at the next write without a restart. An embedded Broker without a persistence directory accepts both keys and they have no effect.

- **Acceptance**: With `log.audit_max_mib: 1` and `log.audit_keep: 2`, make changes until the file has rotated at least four times: the directory holds exactly `audit.log`, `audit.log.1` and `audit.log.2`; each is at most 1 MiB and every line parses; together they hold the newest records with no gap, ending at the last change; `peers-broker audit` lists those records, oldest first, and none older; and `--limit 10` gives the newest ten. The new `audit.log` has the mode and owner of the file it replaced. The same holds for the audit file of an embedded Broker with a persistence directory, its files inspected, and an embedded Broker without a persistence directory accepts both keys and writes no file. With `log.audit_max_mib: 0` the file passes 1 MiB and no `audit.log.1` appears. The end-to-end test runs these checks against a `peers_testenv` build, whose size unit is scaled down so that the same thresholds are reached quickly.
- **Status**: Implemented
- **E2E test**: `test/e2e/audit_rotation_test.go` `TestREQBrokerConfig138_AuditRotation`

### REQ-broker-config-010

A user MUST be able to view in the local terminal, with `peers-broker status`, the agents registered with the Broker and each agent's topics. A user whose account has no read permission on the configuration file sees only agents under their own account.

- **Acceptance**: Register two agents and have them join different topics; run `peers-broker status` as an account with read permission and the output lists these two agents and their topics. Run it on a system Broker as an account without read permission and the output contains only this account's own agents.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/permission_test.go` `TestREQBrokerConfig010_StatusWithoutReadPermissionShowsOwnAgents` (an account without read permission sees only its own agents; a non-root account with read permission sees two agents and their topics)

### REQ-broker-config-011

A Broker MUST output its runtime log in a structured format.

- **Acceptance**: Every line of the runtime log can be parsed as one record, with the fields time, level and event name.
- **Status**: Implemented
- **E2E test**: `test/e2e/broker_process_test.go` `TestBrokerProcessInContainer/REQ-broker-config-011 structured log`

### REQ-broker-config-139

On macOS, a Broker or relay service installed at system or user level MUST keep its run log at no more than 10 MiB. Before a write that would pass the limit, the service MUST rename the log to `<name>.1`, keep at most `<name>.1` through `<name>.3`, and continue, without restarting, in a new file with the replaced file's mode and owner. A system-level service is installed by `peers-broker install` run as root; the system-level relay keeps running as the relay account. A process whose standard error is not its installed run-log file MUST NOT rotate any file.

- **Acceptance**: A user-level Broker and a system-level relay each write more than 40 MiB of run log: `broker.log` and `relay.log` are each at most 10 MiB; `.1` through `.3` exist and `.4` does not; the newest event is in the current file; the process id is unchanged; and the relay's files are owned by the relay account with mode 0600. `peers-broker run` with its standard error redirected to a file creates no `.1`, and a process whose `PEERS_RUN_LOG` names a file other than the one its standard error is creates no `.1`. The end-to-end test runs against a `peers_testenv` build, whose run-log cap is scaled down to 10 KiB so the same thresholds are reached quickly.
- **Status**: Implemented
- **E2E test**: `test/e2e/darwinservice/runlog_rotation_test.go` `TestREQBrokerConfig139_UserRunLogRotation` (a user-level Broker rotates its run log several times without a new process; a foreground run whose standard error is another file creates no `.1`); `test/e2e/darwinservice/system/runlog_rotation_test.go` `TestREQBrokerConfig139_SystemRelayRunLogRotation` (a system-level relay rotates its run log, and its files are owned by the relay account with mode `0600`); the inert case with `PEERS_RUN_LOG` naming another file is covered by `internal/runlog/rotate_test.go` `TestServiceOutputSubprocess`, which also covers the in-process rotation sequence

### REQ-broker-config-038

The MCP server process MUST NOT start a system or user Broker, and starts an embedded Broker only when its configuration selects one (`REQ-embedded-broker-001`). When a session that has not selected an embedded Broker finds no available Broker following the order of `REQ-broker-config-026`, a tool call MUST return an error stating how to start a Broker; when the Broker starts afterward, the session can use it without reconnecting the MCP service.

- **Acceptance**: Start a session with the tools enabled on a host with no Broker process; the error a tool call returns states that the service can be installed or the Broker started in the terminal, and no Broker process appears on the host; then start this account's Broker in the terminal, and without reconnecting the MCP service in Claude Code, the next agent listing succeeds.
- **Status**: Implemented
- **E2E test**: `test/e2e/broker_process_test.go` `TestBrokerProcessLocal/REQ-broker-config-038 no Broker until started`; `test/e2e/broker_process_test.go` `TestBrokerProcessInContainer/REQ-broker-config-024 default address taken` and `TestBrokerProcessInContainer/REQ-agent-messaging-038 recover without reconnect` (terminal startup fails, the session reports an error, and it recovers after a manual start)

### REQ-broker-config-039

A user MUST be able to perform every query and management operation of a system or user Broker in the local terminal: view status, read the audit log, list Brokers, read configuration, modify configuration, set online and offline, generate one-time pairing keys, initiate pairing and unpair. A terminal command and the agent's corresponding operation follow the same permission rules, judged by the account running the command, and write the same audit records. An embedded Broker is reached only through its session's tools (`REQ-embedded-broker-002`).

- **Acceptance**: On a system Broker, an account without write permission on the configuration file generates a pairing key in a session and is refused; run the command to generate a pairing key in the terminal as the administrator and the output gives the key, the expiry time and the local advertised addresses, and another host initiates pairing in the terminal with this information and succeeds, and both sides listing Brokers in the terminal show the other as connected. Also as the administrator, read and modify one option in the terminal and unpair this peer, all succeeding, and the audit log records these operations and the accounts running them in order. Run the command to modify configuration as an account without write permission and it returns insufficient permission and gives the configuration file path.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/term_admin_test.go` `TestREQBrokerConfig039_TerminalAdminCommands`

### REQ-broker-config-040

When installing a service, if the configuration file for that level does not yet exist, it MUST generate a configuration file listing every option: options with a default value are written with the default, options with no fixed default are given as comments, and each option has a one-line explanation. An existing configuration file MUST NOT be changed.

- **Acceptance**: Install a user and a system service separately on hosts with no configuration file; in the generated configuration file every option the design specifies appears exactly once; the values written match the current values obtained when reading configuration. Uncomment one commented-out option and fill in a valid value, and the Broker adopts it without restarting. After modifying a commented-out option with the configuration tool, this option has only one effective value in the file, and other options and comments are unchanged. When the configuration file already exists, installing again leaves its content unchanged.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/config_template_test.go` `TestREQBrokerConfig040_SystemInstallWritesTemplate`, `TestREQBrokerConfig040_UserInstallWritesTemplate`

### REQ-broker-config-041

The release package MUST include an install script, and after extracting it the user can complete the installation with one command: install the binary in a suitable location, install the Broker as a service and start it, and register this system's MCP service in Claude Code for the user running the installation. A system installation has the script gain administrator identity through sudo itself. When fish is installed on the host, the install script MUST also install the fish completion; when the host has no fish it skips this and does not create fish's configuration directory. Running the install script repeatedly MUST NOT fail or register twice. On a host without a service manager the install script installs no service, as `REQ-broker-config-130` specifies.

- **Acceptance**: On a Linux host where this system has never been installed, extract the release package and run the install script as an ordinary account. Afterward in a new terminal, `peers --version` prints the release version, this account's user Broker is running, and `claude mcp get peer` shows it is registered. Run the install script as an ordinary account, answer y to the level prompt and enter the sudo password; the system Broker is running, the binary is owned by root and not writable by group or others, and the account that ran sudo has registered the MCP service in Claude Code. With `/usr/local/bin` owned by an ordinary account and writable by its group, the system installation succeeds and leaves that directory's owner and mode unchanged; when `/usr/local/bin` does not exist, the system installation creates it, owned by root and not writable by group or others. With `/usr/local/share` writable by its group and the zsh completion directory owned by another account and writable by its group, the system installation writes every completion and man page and prints no warning about them. Run each way once more, and both succeed, with the MCP service registered only once. Install on a host with fish and the fish completion file exists; install on a host without fish and the fish completion file does not exist and fish's configuration directory is not created either.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/install_script_test.go` `TestREQBrokerConfig041_UserInstallScript`, `TestREQBrokerConfig041_SystemInstallScript`, `TestREQBrokerConfig044_InstallScriptLevelPromptAcceptsSystemLevel` (system installation answering y to the level prompt), `TestREQBrokerConfig041_SystemInstallIntoAccountOwnedDirectory`, `TestREQBrokerConfig041_SystemInstallCreatesMissingDirectory`, `TestREQBrokerConfig041_SystemInstallWritesIntoForeignCompletionDirectory`

### REQ-broker-config-042

A user MUST be able to install online from this project's GitHub official releases with one command: the command downloads this platform's release package from the latest official version, verifies it, and then completes the installation with the install script in the package. A system installation runs the same command and answers y to the level prompt. The user can specify the version to install. When the checksum does not match or the download fails, the installation MUST abort and leave no change on the host.

- **Acceptance**: On a Linux host where this system has never been installed, run one online install command as an ordinary account, and the result is the same as running the install script in the release package locally; run the same command and answer y to the level prompt, and the result is the same as a local system installation. With a published version specified, that version is installed; with a nonexistent version specified, the command exits nonzero with the error `version <v> not found`, and the host has no change. Make the downloaded release package mismatch its checksum, and the command exits nonzero, with no change to the binary, service or MCP registration, and no temporary file left.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/remote_install_test.go` `TestREQBrokerConfig042_RemoteInstallUser`, `TestREQBrokerConfig042_RemoteInstallSystem`, `TestREQBrokerConfig042_RemoteInstallPinnedVersion`, `TestREQBrokerConfig042_RemoteInstallUnknownVersion`, `TestREQBrokerConfig042_RemoteInstallArchiveWithoutInstallScript`, `TestREQBrokerConfig042_RemoteInstallTruncatedScript`, `TestREQBrokerConfig042_RemoteInstallChecksumMismatch`

### REQ-broker-config-013

At most one system or user Broker instance runs under one account; [embedded Brokers](../../glossary.md) are not counted (`REQ-embedded-broker-013`). While an instance is running, starting another with any listen address or configuration MUST fail and state that an instance is already running.

- **Acceptance**: On a host with no Broker process, run the command to start the Broker five times at once under the same account; only one Broker process under that account keeps running and the rest exit with an error stating that an instance is already running; then start five sessions with the tools enabled under that account, and all register with this Broker; then start a Broker manually under the same account with another listen address, and startup fails with an error stating that an instance is already running, and the existing Broker is unaffected.
- **Status**: Implemented
- **E2E test**: `test/e2e/broker_process_test.go` `TestBrokerProcessLocal/REQ-broker-config-013 single instance`

### REQ-broker-config-014

After the last agent's session on that Broker ends, the Broker MUST keep running and keep its links with peers.

- **Acceptance**: End every session on the host; the Broker process is still there, and a peer's result of listing Brokers still shows it as connected.
- **Status**: Implemented
- **E2E test**: `test/e2e/links_test.go` `TestLinks/REQ-broker-config-014 broker outlives last session`

### REQ-broker-config-015

A user MUST be able to install the user Broker under their own account as a service: started immediately after installation, and starting at that account's login thereafter.

- **Acceptance**: After installation, without logging in again, this account's Broker process is already running; after logging in again, with no session started, this account's Broker process is already running and has restored links with peers. Both macOS and Linux satisfy this.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/user_service_test.go` `TestREQBrokerConfig015_UserServiceStartsAtLoginAndRestoresLink` (Linux: runs immediately after installation, starts after logging in again and restores the link); `test/e2e/darwinservice/darwin_test.go` `TestUserServiceRestoresLinkAfterRelogin` (macOS: simulates login with bootout/bootstrap, asserting a new pid appears and the peer link is restored to connected)

### REQ-broker-config-016

When a session's MCP server process is incompatible with the version of the running Broker, a tool call MUST fail and prompt the user to restart the Broker, and the system MUST NOT terminate the running Broker on its own.

- **Acceptance**: Connect an incompatible version's MCP server process to the running Broker, and a tool call returns an error prompting to restart the Broker, and the original Broker process and other agents registered with it are unaffected.
- **Status**: Implemented
- **E2E test**: `test/e2e/version_local_test.go` `TestLocalVersionMismatchReq016`, `TestLocalVersionMismatchRecoveryReq016`

### REQ-broker-config-017

After the user directly modifies the configuration file of a system or user Broker, the Broker MUST adopt the valid new values without restarting, keep the original values for invalid options, and write one audit record for each option that adopted a new value; for a pre-provisioned static key, only that it changed is recorded, not the value. During a run where the listen address is given by a startup parameter, a change to the listen address option is not covered by this. An embedded Broker watches no file; the configuration in its persistence directory is specified by `REQ-embedded-broker-015`.

- **Acceptance**: While the Broker runs, change the alias to a new value in the configuration file; without restarting the Broker, reading configuration again gives the new value, and the audit log gains one record with the before and after values of this option; when the same modification changes the alias to a new value and another option to an invalid value, the alias adopts the new value and the other option keeps its original value. When running with the startup parameter specifying listen `:17444`, modify both the listen address and the alias in the configuration file: the Broker still listens on port 17444, and the audit log gains only the record for the alias.
- **Status**: Implemented
- **E2E test**: `test/e2e/config_tools_test.go` `TestConfigTools/FileEditHotReload`

### REQ-broker-config-018

A Broker running with privileges as a system service, namely a system Broker, MUST be able to serve agents under several accounts on the host at once.

- **Acceptance**: A system Broker runs on the host, two different accounts each start a session with the tools enabled, and both sessions register with this Broker; after both join the same topic they see each other and can exchange messages.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/multi_account_test.go` `TestREQBrokerConfig018_TwoAccountsShareSystemBroker`

### REQ-broker-config-019

A user Broker MUST refuse registration and calls from other accounts.

- **Acceptance**: Account A runs a user Broker; account B's session's MCP server process and account B's commands in the terminal cannot connect to it, B's agent does not appear on A's Broker, and B cannot read its status, configuration or audit log.
- **Status**: Implemented
- **E2E test**: `test/e2e/accounts_test.go` `TestOtherAccountRejected/REQ-broker-config-019 filesystem layer`, `TestOtherAccountRejected/REQ-broker-config-019 credential layer`, `TestOtherAccountRejected/REQ-broker-config-019 account paths`

### REQ-broker-config-020

A system Broker MUST refuse to register as an agent a session that does not belong to the caller's account.

- **Acceptance**: Account B's process asks the system Broker to register a session of account A, and the session information it reports is exactly the same as that session's own MCP server process reports; the registration is refused, and no agent resulting from it appears in any agent's list.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/foreign_session_test.go` `TestREQBrokerConfig020_ForeignSocketOwnerRejected/session not registered`, `TestREQBrokerConfig020_ForeignSocketOwnerRejected/session registered first`

### REQ-broker-config-021

On a system or user Broker, modifying configuration, setting online and offline, generating pairing keys, initiating pairing and unpairing can be performed only when the caller's account has write permission on the Broker's configuration file; without write permission it MUST return insufficient permission and change no state. An embedded Broker checks no permission (`REQ-embedded-broker-009`).

- **Acceptance**: On a system Broker, an account without write permission on the configuration file calls these operations in turn, each returns insufficient permission, and the configuration, peers and valid pairing keys are unchanged; after the administrator grants write permission on the configuration file to the group the account belongs to, the same calls all succeed.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/permission_test.go` `TestREQBrokerConfig021_WriteNeedsConfigWritePermission`

### REQ-broker-config-022

On a system or user Broker, reading configuration can return configuration content only when the caller's account has read permission on the Broker's configuration file; without read permission it MUST return insufficient permission. An embedded Broker checks no permission (`REQ-embedded-broker-009`).

- **Acceptance**: On a system Broker, an account without read permission on the configuration file reads configuration, it returns insufficient permission and the result contains no option value; an account with read permission reads it and it returns the current configuration.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/permission_test.go` `TestREQBrokerConfig022_ReadNeedsConfigReadPermission`

### REQ-broker-config-023

Registering, listing agents, listing topics, listing Brokers, joining and leaving topics, and sending messages MUST NOT require any permission on the configuration file.

- **Acceptance**: On a system Broker, an account with neither read nor write permission on the configuration file starts a session; the session completes registration and successfully performs listing agents, listing topics, listing Brokers, joining a topic, leaving a topic and sending messages.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/permission_test.go` `TestREQBrokerConfig023_NoPermissionStillWorksOnSystemBroker`

### REQ-broker-config-024

A Broker started without degraded run allowed MUST fail to start and report that the address is unavailable when the listen address given by configuration or a startup parameter cannot be bound, and MUST NOT switch to another address or port.

- **Acceptance**: First make another process listen on port 17443 on every local address, then run `peers-broker run` in the terminal with the default configuration: startup fails with a nonzero exit code, the error states that the address `:17443` is unavailable, and the host has no process of this Broker or its listener on another port left.
- **Status**: Implemented
- **E2E test**: `test/e2e/broker_process_test.go` `TestBrokerProcessInContainer/REQ-broker-config-024 default address taken`

### REQ-broker-config-025

Starting a Broker MUST allow specifying the listen address, replacing the value in configuration.

- **Acceptance**: Keep the configuration at default and start with the listen address `:17444`: the Broker listens on port 17444 on every local address, does not listen on port 17443, and the configuration file content is unchanged.
- **Status**: Implemented
- **E2E test**: `cmd/peers/broker_cmd_test.go`: `TestBrokerListenFlagOverridesConfig`

### REQ-broker-config-026

When a session whose configuration does not select an embedded Broker has not yet selected a Broker and several Brokers are available, the MCP server process MUST pick the first available in this order: a running user Broker under this account; a system Broker this account is permitted to use.

- **Acceptance**: The host runs both a system Broker and account A's user Broker; the system Broker listens on `:17443` and A's user Broker on `:17444`. A's session registers with A's user Broker; after A's user Broker stops, a newly opened session registers with the system Broker; an account B without a user Broker has its session register with the system Broker. Setting an old removed variable `AGENT_PEER_SOCKET` in the session's environment does not affect the choice.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/select_reregister_test.go` `TestSelectOrderReq026`

### REQ-broker-config-027

A system Broker's administrator MUST be able to limit by file permission which accounts may use it.

- **Acceptance**: The administrator limits the system Broker's use to a group. Sessions of accounts in the group register with it as usual; an account outside the group has set its listen address to `:17444` in its own configuration, its session cannot register with the system Broker, and per `REQ-broker-config-038` it returns an error stating there is no available Broker; after this account starts its own user Broker, the session registers with it.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/socket_group_test.go` `TestREQBrokerConfig027_GroupRestrictsUse`, `TestSystemSocketGroupReappliedOnReload`, `TestSystemSocketGroupUnknownRejected`

### REQ-broker-config-028

Without configuration, a system or user Broker MUST listen on port 17443 on every local address, including IPv6 addresses when IPv6 is enabled; when the listen address is configured empty it does not listen. An embedded Broker listens on no address (`REQ-embedded-broker-003`).

- **Acceptance**: On a host with IPv6 enabled, start a Broker with the default configuration, and another host can reach its port 17443 over both the host's IPv4 and IPv6 addresses; after configuring the listen address empty and restarting, it listens on no port and can still connect out to peers it paired with.
- **Status**: Implemented
- **E2E test**: `test/e2e/addresses_test.go` `TestAdvertisedAddresses/REQ-broker-config-028 dual stack and no listen`

### REQ-broker-config-029

During a run where the listen address is given by a startup parameter, a call modifying the listen address through a tool MUST fail with the reason stated, and the configuration file MUST NOT be changed.

- **Acceptance**: Start the Broker with the startup parameter specifying listen `:17444`, then modify the listen address to `:17445` through a tool: the call returns an error stating that this run's listen address is given by a startup parameter; the configuration file content is unchanged and the Broker still listens on port 17444. After restarting without the parameter, the same modification succeeds.
- **Status**: Implemented
- **E2E test**: `test/e2e/config_tools_test.go` `TestConfigTools/ListenFlagBlocksSet`

### REQ-broker-config-030

When a Broker listens on every address and has no advertised address containing a host configured, the direct items of the advertised address list MUST be only the address of each default route's interface, plus addresses the user added through configuration.

- **Acceptance**: B runs with the default configuration; in the routes and interface addresses B reads, the interface of the default IPv4 route has the address `192.0.2.20`, another virtual network interface has the address `10.211.55.2`, and there is no default IPv6 route. After A pairs with B using B's address and a pairing key B generated, B's advertised address list in A's result of listing Brokers has only `192.0.2.20:17443`. After the routes B reads gain a default IPv6 route whose interface's global address is `2001:db8::20`, the list becomes `192.0.2.20:17443` and `[2001:db8::20]:17443`, still without `10.211.55.2`; after configuring B's advertised address to the port-only `:18443`, the ports in the list all change to 18443; after adding the advertised address `b.vpn.example` to B, the list gains `b.vpn.example:18443` at the end.
- **Status**: Implemented
- **E2E test**: `test/e2e/addresses_test.go` `TestAdvertisedAddresses/REQ-broker-config-030 default route addresses`

### REQ-broker-config-031

When an advertised address containing a host is configured, the direct items of the advertised address list MUST be that address first, followed only by addresses the user added through configuration.

- **Acceptance**: Public Broker B listens on port 17443 and has its advertised address configured to `b.example:443`: B's advertised address list in B's dialer's result of listing Brokers has `b.example:443` first, and so do other Brokers holding B's card, and the list has no default-route interface address. After changing the advertised address to the host-only `b.example`, the first item is `b.example:17443`; after adding the advertised address `b.vpn.example`, the list is `b.example:17443` and `b.vpn.example:17443` in order.
- **Status**: Implemented
- **E2E test**: `test/e2e/discovery_address_test.go` `TestCardShowsConfiguredAddresses`

### REQ-broker-config-032

When the listen address contains a specific host and the advertised address is port-only, or when the listen address is empty and the advertised address or an added advertised address is non-empty, the Broker MUST refuse to start and point out these two options; such a change during operation MUST fail and keep the original value.

- **Acceptance**: Configure the listen address to `192.0.2.20:17443` and the advertised address to the port-only `:18443`, then start the Broker; startup fails and the error points out both the listen address and the advertised address. Running with listen `192.0.2.20:17443` and no advertised address, modify the advertised address to `:18443` through a tool: the call returns an error, and reading configuration again gives the original value; make the same modification in the configuration file, the Broker does not adopt it, and reading configuration still gives the original value. When the listen address is configured empty and the advertised address or an added advertised address is non-empty, the result is the same.
- **Status**: Implemented
- **E2E test**: modification through a tool during operation is covered by `TestConfigTools/RuntimeAddressRulesThroughTools` in `test/e2e/config_tools_test.go`, the configuration-file path by `TestConfigTools/FileEditRejectsCombination`, and both the tool and configuration-file paths when the listen address is empty by `TestConfigTools/EmptyListenRejectsAddresses`; the startup failure half is covered by `test/e2e/addresses_test.go` `TestAdvertisedAddresses/REQ-broker-config-032 and 036 startup half`

### REQ-broker-config-033

A user MUST be able to configure added advertised addresses, and the added addresses appear in the advertised address list.

- **Acceptance**: After Broker B running with the default configuration adds the advertised addresses `b.vpn.example` and `198.51.100.7:8443`, in B's dialer's result of listing Brokers, B's advertised address list has `b.vpn.example:17443` and `198.51.100.7:8443` in order after the default-route interface address; after B is set public, other Brokers holding B's card list the same list.
- **Status**: Implemented
- **E2E test**: `test/e2e/discovery_address_test.go` `TestCardShowsConfiguredAddresses`

### REQ-broker-config-034

When the listen address is changed during operation to an unbindable address, the change MUST fail and the Broker MUST keep listening on the original listen address.

- **Acceptance**: The Broker listens on `:17444` and another process occupies port 17445 on every local address; modify the listen address to `:17445` through a tool, the call returns an error stating that the address is unavailable, reading configuration again gives `:17444`, and another host can still reach its port 17444; make the same modification in the configuration file and the result is the same.
- **Status**: Implemented
- **E2E test**: `test/e2e/config_tools_test.go` `TestConfigTools/UnbindableListen` (both the tool and the configuration-file paths; local dialing)

### REQ-broker-config-035

When a Broker listens on a specific address and has no advertised address configured, the direct items of the advertised address list MUST be the listen address first, followed only by addresses the user added through configuration.

- **Acceptance**: Configure the listen address to `192.0.2.20:17443` with no advertised address; B's advertised address list in B's dialer's result of listing Brokers has only `192.0.2.20:17443`; after adding the advertised address `b.vpn.example`, the list is `192.0.2.20:17443` and `b.vpn.example:17443` in order.
- **Status**: Implemented
- **E2E test**: `test/e2e/addresses_test.go` `TestAdvertisedAddresses/REQ-broker-config-035 specific listen`

### REQ-broker-config-036

When the advertised address configuration makes the direct items of the advertised address list exceed 8, the Broker MUST refuse to start and point out this option; such a change during operation MUST fail and keep the original value.

- **Acceptance**: Configure an advertised address containing a host and add 8 advertised addresses, then start the Broker; startup fails and the error points out the added advertised addresses option; when running with a configuration that adds only 7, add one more through a tool, the call returns an error, and reading configuration again gives the original value.
- **Status**: Implemented
- **E2E test**: modification through a tool during operation is covered by `TestConfigTools/RuntimeAddressRulesThroughTools` in `test/e2e/config_tools_test.go`, the configuration-file path by `TestConfigTools/FileEditRejectsAddressOverflow`; the startup failure half is covered by `test/e2e/addresses_test.go` `TestAdvertisedAddresses/REQ-broker-config-032 and 036 startup half`

### REQ-broker-config-037

After the Broker process a session registered with exits, the system MUST register the session again with the same Broker, and MUST NOT re-register it with another Broker.

- **Acceptance**: The host runs both a system Broker and account A's user Broker on different ports, and A's session registers with the user Broker; terminate the user Broker process, and before it restarts, the session's listing agents returns an error stating there is no available Broker, and no other Broker appears on the host; after it is restarted by the user service management mechanism or by the user, without reconnecting the MCP service, the session's next agent listing succeeds, and the session is still registered with this user Broker whose fingerprint is unchanged, and the session's agent does not appear on the system Broker. When account B's session registers with the system Broker, terminate the system Broker process, and before it is restarted by the system service management mechanism, B's user Broker does not appear on the host; after it restarts, B's session registers again with the system Broker.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/select_reregister_test.go` `TestReregisterUserBrokerReq037`, `TestReregisterSystemBrokerReq037`

### REQ-broker-config-043

When installing the system-level Broker service, the system MUST provide an admin group: create it when it does not exist, and make the newly generated configuration file owned by the group with read and write permission for the group. When the group already exists, has members and was not created by peers earlier, it MUST continue only after the administrator explicitly specifies this group before generating a new configuration file; the admin group's gid MUST NOT be 0. Members of the admin group can perform every operation that needs read and write permission on the configuration file without root or sudo. When installing a system service with the install script in the release package, the script MUST ask whether to add the administrator account running the installation to the admin group, defaulting to not adding; when it cannot ask, it treats it as not adding and gives the command to add.

- **Acceptance**: On a fresh host, run `sh ./install.sh` as an ordinary account, answer y to the level prompt, enter the sudo password and answer y to the admin group prompt; after the account that ran sudo logs in again, it successfully runs, without sudo in the terminal, generating a pairing key, modifying a configuration option and initiating pairing, and the audit records that account; when the prompt is answered with a blank line, or the script runs without a terminal, the account is not added to the admin group, and the output gives the command to add it; run with `--join-admin-group`, it joins without asking; an ordinary account not in the group running the same commands returns insufficient permission. When the configuration file already exists, reinstalling leaves its owning group and permissions unchanged. On a host that already has a `peers` group with members, with no `/var/lib/peers/admin-group` record and no configuration file, run `sudo peers-broker install` without `--admin-group`; the installation fails, the error lists the members and gives two ways out, `--admin-group peers` and switching to another group name, and the configuration file is not generated; reinstall with `--admin-group peers` and it succeeds, the summary's `admin group:` line marks the group as reused (after explicit specification it no longer reads the members), and the configuration file's owning group is this group. A group with gid 0 is refused even when explicitly specified.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/admin_group_test.go` `TestREQBrokerConfig043_SystemInstallAdminGroup` (the test environment configures sudo with NOPASSWD; the "enter the sudo password" step is covered jointly by statically reading the install script and the sudo re-execution case), `TestREQBrokerConfig043_ExistingAdminGroupNeedsConfirmation` (existing same-named group with members: refused without specifying and does not write the configuration file, succeeds after explicit specification, and the summary only marks it as reused and skips reading members); `test/e2e/darwinservice/system/admin_group_test.go` `TestSystemInstallCountsNestedAdminGroupMember` (macOS: a group nested in an existing `peers` group is named among its members when the installation refuses it)

### REQ-broker-config-044

A non-root installation without `--system` or `--user` that can prompt in the terminal MUST ask `Install for every account on this host? [y/N]`, complete a system installation through sudo when answered y, and complete a user installation for any other answer.

- **Acceptance**: On a host where this system has never been installed, run `curl -fsSL https://github.com/wangzw/peers/releases/latest/download/install.sh | sh` as an ordinary account: this prompt appears; after answering y and entering the sudo password, the system Broker is running, the binary is owned by root, and the account running the installation has registered the MCP service in Claude Code; on another host, answer with a blank line, and this account's user Broker is running and the host has no system service. After extracting the release package, run `sh ./install.sh`, and the result is the same.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/install_script_test.go` `TestREQBrokerConfig044_InstallScriptLevelPromptAcceptsSystemLevel`, `TestREQBrokerConfig044_InstallScriptLevelPromptDefaultsToUser`; `test/e2e/system/remote_install_test.go` `TestREQBrokerConfig042_RemoteInstallSystem`

### REQ-broker-config-045

An installation run as root MUST complete a system installation without asking.

- **Acceptance**: Run an online install command as root with no parameters; the level prompt does not appear during installation, and afterward the system Broker is running and the host has no root user service.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/install_script_test.go` `TestREQBrokerConfig045_InstallScriptRootDoesNotAsk`

### REQ-broker-config-046

A non-root installation that cannot prompt in the terminal MUST complete a user installation without asking.

- **Acceptance**: Run an online install command as an ordinary account in an environment with no controlling terminal, for example through `setsid` with standard input connected to `/dev/null`: the command waits for no input, and afterward this account's user Broker is running and the host has no system service.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/install_script_test.go` `TestREQBrokerConfig046_InstallScriptWithoutTerminal`

### REQ-broker-config-047

When a system service is already installed on the host, the prompt of `REQ-broker-config-044` MUST become `Upgrade the system installation? [Y/n]`; a blank line or y upgrades the system installation through sudo; n MUST NOT change the host, and the command exits with 0, stating that the system installation was not changed.

- **Acceptance**: On a host with an older system service installed, run an online install command as an ordinary account: the prompt is this sentence; after a blank line and entering the sudo password, the system Broker runs the new version and the configuration file content is unchanged. On another identical host, answer n: the command exits with 0, the binary, service and configuration are unchanged, and the output states that the system installation was not changed and does not suggest `--user`.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/install_script_test.go` `TestREQBrokerConfig047_InstallScriptUpgradePrompt`

### REQ-broker-config-070

When the install script runs without `--prefix` and a service of the level being installed is already installed, it MUST install the binary into the directory of the binary that the service definition runs, so that the reinstalled service and the MCP registration name the same binary. With `--prefix`, the given directory MUST be used; when no service of that level is installed, the default directory applies. When the service definition cannot be read, names no absolute path, names a directory that does not exist or, for a user installation, names a directory the account cannot write or a binary another account owns, the script MUST print a warning that names the definition file and use the default directory.

- **Acceptance**: On a Linux host, run `sh ./install.sh --system --prefix /opt/peers/bin`, then `sh ./install.sh --system` without `--prefix`: the only installed binary is `/opt/peers/bin/peers`, and `/usr/local/bin/peers` does not exist; the system service runs `/opt/peers/bin/peers`; `claude mcp get peer` for the account that ran sudo names `/opt/peers/bin/peers`, and the second run reports the MCP service as already registered. A user installation made with `--prefix <dir>` and run again without it installs into `<dir>`, and the user service runs `<dir>/peers`. On macOS the same holds with the launchd plist as the service definition. With a service definition that names a directory that no longer exists, the script prints a warning naming the definition file and installs into the default directory. A user installation whose service runs a binary another account owns, such as the system installation's binary, installs into the default directory with that warning and leaves that binary unchanged.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/install_script_test.go` `TestREQBrokerConfig070_ReinstallKeepsPrefixDirectory` (Linux system installation); the user installation, the macOS plist and the fallback are covered by unit tests in `scripts/installscript/install_test.go`: `TestInstallScriptSystemKeepsServiceDirectory`, `TestInstallScriptUserKeepsServiceDirectory`, `TestInstallScriptReadsRealDarwinPlist`, `TestInstallScriptFallsBackToDefaultDirectory`, `TestInstallScriptIgnoresBinaryOwnedByAnotherAccount`

### REQ-broker-config-048

An installation with `--user` MUST complete a user installation without asking; an installation with `--system` MUST complete a system installation without the level prompt.

- **Acceptance**: Run `curl ... | sh -s -- --user` as an ordinary account; the level prompt does not appear, and afterward the user Broker is running; run `curl ... | sh -s -- --system` as an ordinary account; the level prompt does not appear, and the script completes the system installation through sudo; with both flags together it exits with a usage error and the host has no change; run as root with `--user` and it is refused, prompting to drop `--user`.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/install_script_test.go` `TestREQBrokerConfig048_InstallScriptUserFlag`, `TestREQBrokerConfig048_InstallScriptSystemFlag`; both flags together by `scripts/installscript/install_test.go` `TestInstallScriptBothLevelsIsAUsageError`

### REQ-broker-config-130

On a Linux host where `systemctl` cannot be found or systemd is not running, the install script MUST install the binary and register the MCP service as it does on a host with a service manager, MUST NOT install a Broker service or start a Broker by any means, and MUST exit with 0; its output MUST state that no Broker service was registered and why, and MUST give the command that starts the Broker in the foreground.

- **Acceptance**: In a Linux container whose first process is not systemd and that has `systemctl` installed, run `sh ./install.sh` from the extracted release package as an ordinary account without a terminal: the command exits with 0, its output contains `install.sh: no Broker service was registered: systemd is not running on this host.` and a `start:` line giving `peers-broker run`, the installed binary prints the release version, `claude mcp get peer` shows the registration, no user unit file exists and no Broker runs. Run the printed start command: the Broker starts and `peers-broker status` reports it running. On a host where `systemctl` cannot be found the reason reads `systemctl was not found`, and a system installation behaves the same way and asks no admin group question.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/install_no_service_manager_test.go` `TestREQBrokerConfig130_InstallWithoutServiceManager/REQ-broker-config-130` (user installation, systemd not running), and `TestREQBrokerConfig130_InstallWithoutServiceManager/REQ-broker-config-131` runs the printed start command and checks that the Broker starts; the missing `systemctl`, the system installation and macOS keeping its service are covered by unit tests in `scripts/installscript/install_test.go`: `TestInstallScriptWithoutSystemctl`, `TestInstallScriptWithoutRunningSystemd`, `TestInstallScriptSystemWithoutServiceManager`, `TestInstallScriptDarwinIgnoresSystemdCheck`

### REQ-broker-config-131

An installation by the install script that registers no Broker service, because of `--no-service` or as `REQ-broker-config-130` specifies, MUST leave the configuration file of its level: when the file does not exist it MUST be generated with the content `REQ-broker-config-040` specifies, at the user level as `~/.peers/config.yaml` owned by the account with mode `0600` in a directory created with mode `0700`, and at the system level as `/etc/peers/config.yaml` owned by root with mode `0600` in a directory created with mode `0755`; an existing configuration file MUST NOT be changed. The output MUST give the configuration file's path.

- **Acceptance**: In the container of `REQ-broker-config-130`, with no `~/.peers`, run the install script as an ordinary account: `~/.peers` has mode `0700`, `~/.peers/config.yaml` is owned by the account, has mode `0600` and lists every option the design specifies, and the output's `config:` line gives its path followed by `(generated)`; the Broker started with the printed command starts. Run the script again: the file's content is unchanged and the line ends with `(kept)`. With `--no-service` on a host with a service manager the same holds and no service is installed. A system installation with `--no-service` leaves `/etc/peers/config.yaml` owned by root with mode `0600` in `/etc/peers` with mode `0755`.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/install_no_service_manager_test.go` `TestREQBrokerConfig130_InstallWithoutServiceManager/REQ-broker-config-131` (the user-level template, its modes and the second run); `--no-service` and the system level are covered by unit tests: `TestInstallScriptNoServiceWritesConfig`, `TestInstallScriptSystemNoServiceWritesConfig` and `TestInstallScriptReportsConfigWriteFailure` in `scripts/installscript/install_test.go`, and `TestCreateConfigModes` in `internal/service`

### REQ-broker-config-132

When the directory of its level's configuration file does not exist, `peers-broker run` MUST create it with the mode the Broker requires, `0700` for a user Broker's `~/.peers` and `0755` for a system Broker's `/etc/peers`, and start.

- **Acceptance**: As an ordinary account with no `~/.peers`, run `peers-broker run`: the Broker starts, `peers-broker status` reports it running, and `~/.peers` exists, is owned by the account and has mode `0700`. A system Broker started with no `/etc/peers` creates it owned by root with mode `0755`.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/service_run_config_dir_test.go` `TestREQBrokerConfig132_ServiceRunCreatesConfigDirectory` (user Broker); the system directories are covered by `TestPrepareDataDirsSystemPaths` in `internal/config/paths_test.go`, their modes under a restrictive umask by `TestPrepareDataDirsModesUnderUmask` in `internal/config`, and creation through `Load` by `TestLoadCreatesMissingUserDirectory` in `internal/config`

### REQ-broker-config-133

A tool, and `peers-broker config set`, MUST NOT be able to add or remove a relay entry or change any item of one. Such a call MUST fail, naming for an existing entry `peers relay change <name>` and `peers relay remove <name>`, for a name with no entry `peers relay add <name>`, and relays.yaml, and MUST change neither the file nor the relays the Broker uses. On an embedded Broker such a call fails as `REQ-embedded-broker-019` specifies. Reading configuration through a tool MUST give each entry's name, address, self-signed trust setting and registration setting, and of its relay API key only whether it is set.

- **Acceptance**: With relay R configured, `set_config` in a session and `peers-broker config set` each change R's address, set R's self-signed trust setting to true, set R's registration setting to false, add an entry S and remove R: each call fails, the calls on R naming `peers relay change R`, `peers relay remove R` and relays.yaml, the call on S naming `peers relay add S` and relays.yaml; relays.yaml is unchanged, and the `relays` item of `list_brokers` lists R with its state unchanged. `get_config` gives R's name, address, self-signed trust setting and registration setting, and states that its key is set.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/entrycommands_test.go` `TestREQBrokerConfig133_RelayEntryNotChangeableByTools`

### REQ-broker-config-134

`peers relay add`, `change`, `remove` and `list` MUST add, change, remove and list the relay entries of the Broker's relays.yaml. They MUST read a relay API key only from a file or from standard input, never from an argument, and MUST refuse a key file that other accounts can read or write, writing nothing. A changing command MUST keep relays.yaml's owner, group and mode or write nothing, and, when the Broker runs, MUST wait until the Broker has adopted the change and report the resulting relay state and detail, exiting nonzero when the change was not adopted in time or the outcome is a failure. After the adoption, `add` and `change` MUST wait through the Broker's retries for at most 60 seconds, ending sooner when the Broker's next attempt is not due within them: for an entry set to register while its relay state is registering, whatever its detail, and for an entry with registration off until the relay has reported the entry's relay user or the Broker has stopped using the relay. When such a command keeps waiting after a failed attempt it MUST say once, on standard error, that the attempt failed and that it waits for the next attempt, and when the wait ends without an outcome it MUST state the latest detail, when there is one, and that the Broker keeps trying.

- **Acceptance**: As an account with write permission on relays.yaml, with the Broker running: `peers relay add home --address relay.example.test:443 --key-file -`, with the key typed at the prompt, adds the entry; the command returns after the Broker adopted it, states that relay home is registered and exits 0; neither its output nor the terminal shows the key. With `--key-file <path>` naming a file of mode 0600 the key is read from it; naming a file of mode 0644 the command fails, naming the file and `chmod 600`, writes nothing, and the Broker's relays are unchanged. Against a relay with a self-signed certificate, `add` without `--trust-self-signed` writes the entry and reports relay state registering with a detail naming `peers relay change home --trust-self-signed`, exiting 1; that command then reports registered. With an address that spells the relay otherwise than its canonical address, `add` reports registration failed, naming both addresses, and exits 1. With a key the relay rejects, `add` reports registration failed with the cause and exits 1. `--register=false` adds the entry with registration off and reports that the relay accepted its key. `change home --key-file <path>` sets a new key, and the Broker registers with it. `peers relay list` shows each entry's name, address, registration setting, self-signed trust setting, that its key is set, its relay state and detail, and no key. `peers relay remove home` removes the entry; the relay disappears from the Relays table, and the registration there ends. An account that may write relays.yaml but does not own it runs `change`: the command fails, naming the file's owner, and the file is unchanged. With no Broker running, `add` writes the entry and states that it applies when the Broker starts. With the Broker running and the relay stopped, run `peers relay add home --address relay.example.test:443 --key-file <path>` and start the relay after the Broker's second failed attempt: the command writes exactly one line to standard error, stating that an attempt to register at relay home failed, with its reason, and that it waits for the next attempt, then states that relay home is registered and exits 0. With the relay kept stopped, the command exits 1 within 60 seconds after the Broker adopted the entry, stating that relay home is registering, the latest reason and that the Broker keeps trying. Changing the entry to registration off with a key the relay rejects reports registration off with a detail stating that the relay rejected the API key and exits 1 without waiting for the 60 seconds.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/entrycommands_test.go` `TestREQBrokerConfig134_RelayEntryCommands`; `test/e2e/system/relay_entry_commands_test.go` `TestREQBrokerConfig134_ChangeRefusedForNonOwner`; `test/e2e/relay_entry_outcomes_test.go` `TestRelayEntryCommandOutcomes` (the address spelled otherwise than the canonical address, the cause of a rejected key, and the accepted key of an entry with registration off); `test/e2e/relay_entry_outcomes_test.go` `TestRelayEntryWaitsThroughRetries` (a failed attempt followed by registration, and a rejected key with registration off)

### REQ-broker-config-135

When run as root, `peers-relay install` MUST create the relay account if it does not exist: an operating-system account with a user id other than 0, no password and a login shell that refuses logins, whose primary group is a group of the same name created with it. Installation MUST use an account and a group of that name that already exist only when the account's user id is not 0 and the group has no member other than that account; otherwise it MUST fail before writing anything, naming the account or the group at fault and why. `peers uninstall --purge` run as root MUST remove the relay account and its group together with the relay's files only when peers created them; `peers uninstall` without `--purge` MUST leave them.

- **Acceptance**: On a host without the relay account, run `sudo peers-relay install`: the account exists with a user id other than 0, has no usable password, has a login shell that refuses logins, and has as primary group the new group of the same name (`REQ-broker-config-124`); the relay runs as it (`REQ-broker-config-089`). Run `sudo peers uninstall` and answer the data prompt with a blank line: the account and its group still exist. Install again and run `sudo peers uninstall --purge`: neither exists. On a host where an account of that name, with its group, exists before the installation, install and run `sudo peers uninstall --purge`: the account and its group still exist. On a host where an account of that name has user id 0, the installation fails, names the account and changes nothing. On a host where the account and its group exist and another account is a member of that group, the installation fails, names the group and its other member, and changes nothing.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/relay_account_test.go` `TestRelayAccountCreatedAndPurged`, `TestRelayAccountReuseRefused`

### REQ-broker-config-136

For each relay entry whose relay answered the Broker, the Relays table of `peers-broker status` MUST show the relay user the entry's key belongs to, that user's relayed connections against its limit, and the bytes it has sent through the relay, as the relay last reported them, read from the relay at least every 5 minutes.

- **Acceptance**: A Broker's entry R holds a key of relay user U with a limit of 32 relayed connections, and the Broker holds one relayed link through R over which it sent N bytes: within 5 minutes of the transfer the Relays table shows U, `1/32` relayed connections and at least N bytes sent. The `relays` item of `list_brokers` keeps its fields.
- **Status**: Implemented
- **E2E test**: `test/e2e/relay_usage_test.go` `TestRelayUsageInStatus`

### REQ-broker-config-137

When a relay refuses a dial from a Broker of one relay user to a Broker registered there under a different relay user, because the target's relay user is at its limit, the relay MUST report the refusal on the target Broker's relay registration, at most once a minute for each limit, and the target Broker's `peers-broker status` MUST show, below the Relays table, a line naming the relay that states that a dial to this Broker was refused, when, and which limit refused it. A dial between two Brokers of the same relay user is refused to the dialer and is not reported to the target. The line MUST stay for one hour after the latest refusal the relay reported, while the Broker runs and the relay's entry is unchanged, and MUST NOT be shown after that hour.

- **Acceptance**: At a relay where relay user U's limit on relayed connections is 1, Broker A registers with a key of U, and Broker B, holding a key of relay user V, pairs with A through the relay and keeps the relayed link, so U is at its limit; A's `peers-broker status` shows no line for the relay below the Relays table. Broker C, holding a key of relay user W, dials A through the relay and is refused: A's `peers-broker status` then shows below the Relays table one line for the relay stating that a dial to this Broker was refused, a time no earlier than C's dial and no later than the moment the line is read, and the limit on relayed connections, while neither B's nor C's shows such a line, and the `relays` item of `list_brokers` keeps its fields. The line is still shown one hour after the report and is gone one second later; a report within that hour replaces the time and starts the hour again.
- **Status**: Implemented
- **E2E test**: `test/e2e/relay_dial_refused_test.go` `TestRelayDialRefusedNotice`; the hour by `TestDialRefusedNoticeKeptForOneHour` in `internal/relayclient/record_test.go`, and the relay's report at most once a minute by `TestDialRefusedNotifiesRegistrationOncePerMinute` in `pkg/relay/server_test.go`

### REQ-broker-config-049

When installation, upgrade or uninstallation fails, the output MUST state the specific reason, and MUST NOT say only that it cannot connect or did not start.

- **Acceptance**: Induce the following failures separately, and in each case the command exits nonzero and the output contains the content in parentheses: the listen address is occupied by another process (the address, the configuration file path and the option `broker.listen`); `systemctl` or `launchctl` returns failure (the command run and its error output); no permission on the installation directory or the configuration file (the path and the missing permission); the Broker exits during startup (the reason in the `startup_failed` record in the runtime log).
- **Status**: Implemented
- **E2E test**: `test/e2e/system/install_port_conflict_test.go` `TestSystemServiceInstallListenPortConflict`, `test/e2e/darwinservice/install_port_test.go` `TestUserServiceInstallRefusesAnOccupiedListenPort` (when the address is occupied the error contains the address, the configuration file path and `broker.listen`); the remaining failure paths are covered by unit tests: `TestInstallLinuxStepFailures`, `TestInstallDarwinBootstrapFailureReportsTheOutput`, `TestCreateConfigRemovesPartialFileOnWriteFailure`, `TestInstallReportsTheStartupFailureOnTimeout` and `TestInstallReportsTheServiceManagerStateOnTimeout` in `internal/service/install_test.go` (command failure, insufficient permission, exit during startup and service manager state), `TestUninstallStopsAfterAFailedStep` and `TestUninstallReportsPathsRemovedBeforeAPurgeFailure` in `cmd/peers/uninstall_cmd_test.go` (the step, paths and reason of a failed uninstallation), and `TestStageFailureLeavesTargetUnchanged` in `internal/update/apply_test.go` and `TestLatestRejectsAPIError` and `TestLatestRejectsInvalidContent` in `api_test.go` (the reason for a failed upgrade)

### REQ-broker-config-050

After installation or upgrade succeeds, the output MUST give the installation level, the binary path, the version, the configuration file path, the runtime log location, the audit log path, the commands to start, stop and restart the Broker, and the uninstall command.

- **Acceptance**: Complete one user installation and one system installation separately; the output contains each of the above, the paths in it exist on the host, and the start, stop, restart and uninstall commands it gives all succeed when copied and run.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/install_summary_test.go` `TestREQBrokerConfig050_SystemServiceInstallPrintsSummary`, `TestREQBrokerConfig050_UserServiceInstallPrintsSummary` (Linux: system and user, the paths exist and the configuration is reused, and the `start`, `stop`, `restart` and `uninstall` commands in the summary all run successfully when copied); `test/e2e/darwinservice/install_summary_test.go` `TestREQBrokerConfig050_UserServiceInstallPrintsSummary` and `test/e2e/darwinservice/system/install_summary_test.go` `TestREQBrokerConfig050_SystemServiceInstallPrintsSummary` (macOS: user and system, the same assertions and copying); `test/e2e/system/install_script_test.go` `TestREQBrokerConfig050_InstallScriptUserSummary`, `TestREQBrokerConfig050_InstallScriptSystemSummary` (Linux: user and system installations through the install script in the release package, the summary appears in the script output, and the paths exist and are copied and run)

### REQ-broker-config-051

`peers uninstall` MUST determine the installed level and remove that level's service definition, the binary the service definition starts, the uninstalling account's MCP registration in Claude Code, that level's runtime directory, and the completion files the install script wrote; for a system installation it also removes this project's man pages.

- **Acceptance**: On a host with a completed user installation, run `peers uninstall` and answer the data prompt with a blank line: afterward this account's Broker process does not exist, and the service definition file, the binary and the runtime directory do not exist, and `claude mcp get peer` reports not registered; the configuration file, relays.yaml, identity, audit log and service log remain. Run it for a system installation and the result is the same. When the host has both a system and a user installation, a non-root account uninstalls only the user installation, and afterward the output states that the host still has a system installation and `sudo peers uninstall`. Run it again and the command succeeds and reports that nothing is installed.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/uninstall_test.go` `TestUninstallREQBrokerConfig051UserLevel`, `TestUninstallREQBrokerConfig051SystemLevel`, `TestUninstallREQBrokerConfig051NoService`, `TestUninstallREQBrokerConfig051UnrecordedGroup`; `test/e2e/darwinservice/uninstall_test.go` `TestUninstallREQBrokerConfig051UserLevel`

### REQ-broker-config-052

When a non-root account has only a system installation, `peers uninstall` MUST re-run through sudo: re-run directly when `--yes` is given; when there is a terminal, ask first and re-run after y. With no terminal and no `--yes` it reports an error and exits with status 1, and the error message gives `sudo peers uninstall ... --yes` that can be re-run directly.

- **Acceptance**: The host has only a system installation; run `peers uninstall` as an ordinary account without a terminal: the command reports an error with status 1, the error message contains `sudo peers uninstall` and `--yes`, and the host has no change; copy this command, run it and enter the sudo password, and the system installation is removed per `REQ-broker-config-051`. Run the same command on a terminal and after answering y the command re-runs through sudo, and the system installation is likewise removed; run with `--yes` and it re-runs through sudo directly without asking.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/uninstall_test.go` `TestUninstallREQBrokerConfig052NonRootSystemOnly`, `TestUninstallREQBrokerConfig052TwoLevels`

### REQ-broker-config-053

Uninstallation MUST ask `Also remove configuration, identity, audit and service logs? [y/N]`, extended for an account other than root as `REQ-broker-config-126` specifies, and remove this data only when answered y; `--yes` skips the prompt and keeps this data. A system installation also removes an admin group whose installation record proves it was created by this project; without an installation record it keeps the admin group and outputs the reason for keeping it and the manual removal command. An uninstallation without `--purge` MUST NOT remove them in other cases. With no terminal and no `--yes`, the command reports an error and exits with status 1, removing nothing, and the same for `--purge`.

- **Acceptance**: Uninstall on a host with a system installation and answer this prompt with a blank line: the configuration file, relays.yaml, identity and peer table, and audit log are there, and the admin group still exists; after reinstalling, the Broker's fingerprint is the same as before uninstallation, and existing peers are still peers. On another host, answer y: this data does not exist; with an installation record the admin group does not exist either, and without a record the admin group is kept and the reason for keeping it and the manual removal command are output. With no terminal and no `--yes`, the command exits with status 1 and removes nothing.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/uninstall_test.go` `TestUninstallREQBrokerConfig051UserLevel`, `TestUninstallREQBrokerConfig051SystemLevel` (assertions for keeping data and the admin group)

### REQ-broker-config-054

`peers uninstall --purge`, run as root, or run by any other account with `--yes`, MUST, without the data prompt, remove everything listed in `REQ-broker-config-051` and `REQ-broker-config-053`; afterward none of these paths has this system's files or directories, and the service definition, binary and MCP registration do not exist; the admin group is removed only when the installation record proves this project created it, and without a record it is kept with the reason and the manual removal command output.

- **Acceptance**: On a host with a completed user and system installation, one paired peer and produced audit records, run `peers uninstall --purge` as root, and as the account with `--yes`: the command does not ask about the data; afterward the configuration file and configuration directory, data directory, audit log and its rotated generations, and runtime directory do not exist, the Broker service cannot be found in the service manager, and `claude mcp get peer` reports not registered; with an installation record `getent group peers` (on macOS `dscl . -read /Groups/peers`) reports it does not exist, and without a record the admin group is kept and the reason and the manual removal command are output.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/uninstall_test.go` `TestUninstallREQBrokerConfig051UserLevel`, `TestUninstallREQBrokerConfig051SystemLevel` (system level: `--purge` also removes the rotated `audit.log.<n>` generations), `TestUninstallREQBrokerConfig051UnrecordedGroup`, `TestUninstallREQBrokerConfig054OtherAccountBroker`

### REQ-broker-config-055

A user MUST be able to start, stop and restart the Broker service with `peers-broker start`, `stop` and `restart`.

- **Acceptance**: On a host with both a system service and account A's user service, A runs `peers-broker stop` and A's user Broker stops while the system Broker is unaffected; A runs `sudo peers-broker restart` and the system Broker runs with a new process id while A's user Broker is still stopped; A runs `peers-broker start` and the user Broker runs again.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/service_control_test.go` `TestServiceControl/stop and start act on one level only`; `test/e2e/darwinservice/control_test.go` `TestUserServiceControl`; `test/e2e/darwinservice/system/control_test.go` `TestSystemServiceControl`

### REQ-broker-config-100

When no Broker service is installed at the level it acts on, `peers-broker start` MUST fail and state that no service of that level is installed.

- **Acceptance**: On a host with no Broker service installed, run `sudo peers-broker start`: the command exits nonzero and states that no system-level service is installed.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/service_control_test.go` `TestServiceControl/no installed service names the level`; `test/e2e/darwinservice/system/control_test.go` `TestServiceControlNotInstalled`

### REQ-broker-config-101

When an account other than root runs `peers-broker start`, `stop`, `restart` or `remove` and the service is not installed at that account's user level but is installed at the system level, the command MUST fail, state that the service is installed at the system level, and tell the user to run it with sudo.

- **Acceptance**: On a host with only the system Broker service installed and running, an ordinary account runs each of `peers-broker start`, `stop`, `restart` and `remove`: each exits with 1, its output states that the service is installed at the system level, names sudo and contains no `--system`, and the system service is unchanged: it keeps running with the same process id and its service definition is in place. On a host with only a system-level relay service, the same holds for each command run under `peers-relay`.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/level_from_account_test.go` `TestLevelFromAccount/REQ-broker-config-101` (the Broker half), `test/e2e/system/relay_service_control_test.go` `TestRelayServiceBothLevels/REQ-broker-config-101` (the relay half)

### REQ-broker-config-102

When, after `peers-broker start` or `restart`, the service is running but the Broker is in degraded run, the command MUST exit with exit code 3.

- **Acceptance**: First stop A's user service and let another process occupy the configured listen port, then A runs `peers-broker start`: the exit code is 3, the service manager reports the service as running, and `peers-broker status` reports degraded run.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/service_control_test.go` `TestServiceControl/start reports a degraded Broker and keeps the service running` (asserts the exit code 3 of `peers-broker start` and that the stdout of `peers-broker status` contains `Broker: degraded (local only):` and `Fix:`); `test/e2e/darwinservice/control_test.go` `TestUserServiceControlDegraded` (the same assertions)

### REQ-broker-config-056

A Broker started without `--allow-degraded` MUST, when any startup step fails, output the reason on standard error and end with a nonzero exit code.

- **Acceptance**: In the terminal with `peers-broker run`, induce the three failures of an unparseable configuration file, an occupied listen address and an unreadable identity file; each time the process exits with a nonzero exit code, the last line of standard error states the reason, and the runtime directory has no local socket left.
- **Status**: Implemented
- **E2E test**: `test/e2e/degraded_run_test.go` `TestDegradedRun/REQ-broker-config-056 foreground failures exit`

### REQ-broker-config-057

A Broker started with `--allow-degraded`, after acquiring the account lock, MUST NOT exit when the listen address cannot be bound or the data directory or audit log is unavailable, and MUST answer on the local socket; when reading or parsing the configuration file fails, a value is invalid, or another startup failure unrelated to the data directory occurs, it MUST still exit as without the parameter.

- **Acceptance**: Start with `peers-broker run --allow-degraded` and make the identity file in the data directory unreadable by the current account, or make the directory containing the audit log unwritable: the process keeps running, and `peers-broker status` can connect to it and output the fault; the same when the listen address is occupied. Write unparseable content into the configuration file and start with the same parameter; the process ends with a nonzero exit code, the same as without the parameter.
- **Status**: Implemented
- **E2E test**: `test/e2e/degraded_run_test.go` `TestDegradedRun/REQ-broker-config-057 diagnostics entry and recovery`

### REQ-broker-config-058

In degraded run where only the listen address cannot be bound, the Broker MUST provide local registration, listing, topic and local message functions as usual, and generating a pairing key MUST fail with the error stating the unbindable address and the option `broker.listen`. When a system Broker's listen port is below 1024 and the configuration file is writable by other accounts, this requirement applies.

- **Acceptance**: With another process occupying port 17443, start the Broker with `--allow-degraded` and the default configuration: two sessions register successfully, and after joining the same topic they exchange messages successfully; a session calling `create_pairing_key` returns `broker_degraded`, with the message containing `:17443` and `broker.listen`; the host does not listen on any port; `peers-broker status` outputs the fault; sending to a peer for which this side is the acceptor returns `peer_unreachable`, with the degraded reason appended at the end of the message. Also set the system Broker's listen port below 1024 and make the configuration file group-writable; after startup it likewise enters local only degraded run, and the repair hint of `peers-broker status` contains `chmod g-w` or switching to a port above 1024.
- **Status**: Implemented
- **E2E test**: `test/e2e/degraded_run_test.go` `TestDegradedRun/REQ-broker-config-058 local only keeps local features`; peer_unreachable carrying the degraded reason is covered by the unit test `TestPeerUnreachableReasonOnlyForAcceptor` in `internal/broker/send_rpc_test.go`; the low-port repair hint containing `chmod g-w` is covered by the unit test `TestDegradedFixHints` in `internal/broker/degradedstate_test.go`

### REQ-broker-config-059

In degraded run where the data directory or audit log is unavailable, `peers-broker status` MUST output the fault and a repair hint, and every tool call in a session MUST return `broker_degraded` and the reason.

- **Acceptance**: Start with `--allow-degraded` with the audit log's directory unwritable; `peers-broker status` outputs the audit log's path, the reason and the repair method, with a nonzero exit code; calls to `list_agents`, `send_message` and `get_config` in a session all return `broker_degraded`, with the message matching the reason `peers-broker status` outputs; the session does not need to reconnect the MCP service.
- **Status**: Implemented
- **E2E test**: `test/e2e/degraded_run_test.go` `TestDegradedRun/REQ-broker-config-059 diagnostics from the audit log`

### REQ-broker-config-060

A Broker with `--allow-degraded` that fails before acquiring the account lock MUST exit as without the parameter.

- **Acceptance**: Start with `--allow-degraded` while an existing instance holds the account lock; the process exits the way `REQ-broker-config-056` describes, and the existing instance is unaffected.
- **Status**: Implemented
- **E2E test**: `test/e2e/degraded_run_test.go` `TestDegradedRun/REQ-broker-config-060 before-lock failures exit`

### REQ-broker-config-061

In degraded run, the Broker MUST retry the failed step immediately when the configuration file changes and once a minute; after a retry succeeds it exits degraded run without restarting the process. On a failed retry it writes the runtime log only when the reason changes.

- **Acceptance**: Start with `--allow-degraded` with the audit log's directory unwritable; after restoring that directory's permission without restarting the Broker, within 60 seconds `peers-broker status` no longer reports the fault. Also start with the default configuration with port 17443 occupied; after changing `broker.listen` to a free port without restarting the Broker, within 60 seconds `peers-broker status` no longer reports the fault, the Broker listens on the new port, and the process id is unchanged.
- **Status**: Implemented
- **E2E test**: `test/e2e/degraded_run_test.go` `TestDegradedRun/REQ-broker-config-059 diagnostics from the audit log`, `TestDegradedRun/REQ-broker-config-061 recovery listens on the new port`

### REQ-broker-config-062

In degraded run where the listen address cannot be bound, the Broker MUST retry binding at intervals of no more than 1 minute, and once the address is available, start listening without restarting the process.

- **Acceptance**: Start with `--allow-degraded` while port 17443 is occupied; end the process occupying that port without changing configuration, within 2 minutes another host can reach this Broker's port 17443, `peers-broker status` no longer reports the fault, and the Broker's process id is unchanged.
- **Status**: Implemented
- **E2E test**: `test/e2e/degraded_run_test.go` `TestDegradedRun/REQ-broker-config-062 listen retry reaches the address`

### REQ-broker-config-063

The service definition `peers-broker install` generates MUST start the Broker in a way that allows degraded run.

- **Acceptance**: Install the user and system services separately; on Linux the unit file's `ExecStart` and on macOS the plist's `ProgramArguments` both contain `--allow-degraded`; on a host with installation completed, stop the service, let another process occupy the configured listen port, and run `peers-broker start`: the Broker enters degraded run, the service manager reports the service as running, for at least 30 seconds (six times `RestartSec=5`) the process pid is unchanged and the service manager does not restart it, and `peers-broker status` reports degraded run.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/service_control_test.go` `TestServiceControl/start reports a degraded Broker and keeps the service running` (also asserting that the user and system unit files contain `--allow-degraded`, keeping the exit code 3 of `peers-broker start`, and asserting that the stdout of `peers-broker status` contains `Broker: degraded (local only):` and `Fix:`); `test/e2e/darwinservice/control_test.go` `TestUserServiceControlDegraded` (also asserting that the plist contains `--allow-degraded`, with the same status-line assertions); the content of the service definition template for both levels is also covered by `internal/service/units_test.go`; the verbatim output of the terminal status line is covered by the "Show degraded run and offline in the terminal and in a session" unit

### REQ-broker-config-064

When the Broker enters degraded run after the service is registered, `peers-broker install` MUST keep the installed and running service and exit with exit code 3.

- **Acceptance**: On a host with installation completed, make the audit log's directory unwritable and run `peers-broker install`: the command exits with 3; the service definition and binary are both there, the service manager reports the service as running, and `peers-broker status` reports degraded run.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/install_summary_test.go` `TestREQBrokerConfig064_ReinstallReportsDegradedAuditLog` (Linux); `test/e2e/darwinservice/install_summary_test.go` `TestREQBrokerConfig064_ReinstallReportsDegradedAuditLog` (macOS, user level); `test/e2e/darwinservice/system/install_summary_test.go` `TestREQBrokerConfig064_SystemReinstallReportsDegradedAuditLog` (macOS, system level)

### REQ-broker-config-103

When the precheck before registration finds the listen address occupied, `peers-broker install` MUST refuse and register no service.

- **Acceptance**: Before installation, let another process occupy port 17443 and run `peers-broker install`: the installation fails and states that the address is unavailable, the service definition is not written, and the host has no such service.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/install_port_conflict_test.go` `TestSystemServiceInstallListenPortConflict/an occupied port fails the install and registers nothing` (Linux); `test/e2e/darwinservice/install_port_test.go` `TestUserServiceInstallRefusesAnOccupiedListenPort` (macOS)

### REQ-broker-config-065

A system or user Broker's offline state MUST be saved in configuration, and after a Broker restart it keeps the state from before the restart. An embedded Broker is covered by `REQ-embedded-broker-022` instead.

- **Acceptance**: Set the Broker offline and restart it; `peers-broker status` still reports offline, and a peer's send to its agents is still refused; change `broker.offline` to `false` in the configuration file without restarting, and the peer's send succeeds, and the audit log gains one record of this option's change.
- **Status**: Implemented
- **E2E test**: `test/e2e/offline_test.go` `TestBrokerOffline/REQ-broker-config-065 state survives restart and a file edit`

### REQ-broker-config-066

A user MUST be able to run `peers-broker offline` and `peers-broker online` in the terminal to take the Broker offline and online, with the same permission as modifying configuration.

- **Acceptance**: Run `peers-broker offline` as an account with write permission on the configuration file and the command succeeds, and `peers-broker status` reports offline; after running `peers-broker online` it reports online; run them as an account without write permission and it returns insufficient permission and gives the configuration file path, with the state unchanged; the audit log records each change and the account that ran it.
- **Status**: Implemented
- **E2E test**: `test/e2e/offline_test.go` `TestBrokerOffline/REQ-broker-config-066 terminal commands`; `test/e2e/system/permission_test.go` `TestREQBrokerConfig021_WriteNeedsConfigWritePermission` (without write permission, `offline` and `online` return `permission_denied` and give the configuration file path, and the configuration file is unchanged)

### REQ-broker-config-067

An agent MUST be able to use the tool `set_broker_online` to take the connected Broker offline or online, and this tool MUST be authorizable independently of modifying configuration.

- **Acceptance**: A session calls `set_broker_online` with the parameter `online` false and the call succeeds, taking the Broker offline; true takes it online. When Claude Code's permission settings allow only this tool, calling it triggers no confirmation and `set_config` triggers confirmation. An account without write permission on the configuration file calling it returns `permission_denied`. The tool declaration does not carry the read-only annotation.
- **Status**: Implemented
- **E2E test**: `test/e2e/offline_test.go` `TestBrokerOffline/REQ-broker-config-067 tool changes the state`; `test/e2e/system/permission_test.go` `TestREQBrokerConfig021_WriteNeedsConfigWritePermission` (without write permission it returns `permission_denied`); `test/e2e/config_tools_test.go` `TestConfigToolAnnotations` (declared not read-only). Claude Code authorizing a tool individually and not triggering confirmation when only it is allowed is Claude Code's permission behavior, not verified in end-to-end tests; the declaration level is covered by the tool-declaration test in `internal/mcpserver/tools_test.go`

### REQ-broker-config-068

`peers-broker status` MUST show whether this Broker is offline.

- **Acceptance**: After the Broker goes offline, the output of `peers-broker status` has a line stating that this Broker is offline and the command to go online, and in a session the result of `list_brokers` carries this Broker's offline state; after going online these statements disappear.
- **Status**: Implemented
- **E2E test**: `test/e2e/offline_test.go` `TestBrokerOffline/REQ-broker-config-068 status shows the state` (`Status.offline`, `ListBrokers.local.offline`, and the offline status line of `peers-broker status`; after going online the status line disappears)

### REQ-broker-config-069

For unauthenticated connections from one source rejected within the merge window, no matter how many certificates the other side switches, the audit log gains only one record; however many sources are rejected in the same period, the number of records the audit log gains also has a cap.

- **Acceptance**: An unpaired peer initiates one connection each with five different certificates from the same source address, and each is rejected; then read the audit log, and there is only one `connection_rejected` record, with `count` 5 and `detail` carrying the prefix of this source. When forging many connections from different sources, the ordinary records all mergeable events write to the audit log within one 10-minute window total no more than 256, and the excess is merged into one summary record whose `detail` is `other sources`.
- **Status**: Implemented
- **E2E test**: `test/e2e/security_test.go` `TestREQBrokerConfig069_RejectedConnectionsMergeBySource`

### REQ-broker-config-071

A Broker started from within a Claude Code session's process tree MUST start and serve agents as a Broker started outside it does.

- **Acceptance**: From a command a Claude Code session runs, start `peers-broker run` with the default configuration: the Broker starts and keeps running, two sessions on the host register with it, and after joining the same topic they exchange a message successfully. Starting the same way with `--allow-degraded` gives the same result.
- **Status**: Implemented
- **E2E test**: `test/e2e/session_command_test.go` `TestBrokerFromSessionCommand` (both subtests: the default command and `--allow-degraded`)

### REQ-broker-config-072

A user MUST be able to configure a list of relays, each entry named and giving the relay's address, a relay API key, whether the Broker trusts a self-signed certificate of that relay, and whether the Broker registers at that relay.

- **Acceptance**: Configure two relays under different names in relays.yaml: both appear under their names with a [relay state](../../glossary.md) in the result of `REQ-broker-discovery-020`, the Relays table of `peers-broker status` included, and reading configuration shows each entry's name, address, self-signed trust setting and registration setting, with the relay API key shown only as set. An entry whose relay API key is not of the form of a relay API key makes the Broker refuse to start, with an error naming `relays.<name>.api_key` and not its value. An entry that still sets `relays.<name>.fingerprint` loads: the Broker starts and ignores the key, and its run log and `peers-broker status` carry a warning that names `relays.<name>.fingerprint` and states that it is no longer used and ignored.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/relay_status_test.go` `TestREQBrokerConfig072_RelayEntriesInStatus`

### REQ-broker-config-073

A Broker MUST register at a configured relay unless that relay's entry sets registration off.

- **Acceptance**: Configure relay R with no registration setting: the Broker keeps a [relay registration](../../glossary.md) at R, and the relay state of R is registered. Set registration off for R: the Broker keeps no relay registration at R, and the relay state of R is registration off.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/entries_test.go` `TestREQBrokerConfig073_RegisterUnlessOff`

### REQ-broker-config-074

The direct probe interval, at which the side that opened a [relayed link](../../glossary.md)'s current connection tries the peer's direct addresses (`REQ-relay-015`), MUST be configurable with a default of 5 minutes.

- **Acceptance**: Reading configuration on a Broker with the default configuration gives 5 minutes. Set the interval to 1 minute, link two peers through a relay while their direct path is blocked, then unblock it: within one interval the dialer's `list_brokers` result shows the link as direct (`REQ-broker-discovery-019`).
- **Status**: Implemented
- **E2E test**: `test/e2e/relay_paths_test.go` `TestRelayLinkPaths`

### REQ-broker-config-075

On a system or user Broker, setting, changing or deleting a relay API key through a tool or through `peers-broker config set` MUST fail with an error stating where it can be set, and MUST change neither the file nor the key the Broker uses. The key is set by editing relays.yaml, through the terminal commands that add and change a relay entry (`REQ-broker-config-134`), or, for an entry that names an environment variable in its place, in that variable of the Broker's process (`REQ-broker-config-170`). An embedded Broker takes its relay entries as `REQ-embedded-broker-006` specifies and each relay API key as `REQ-embedded-broker-041` specifies, and a tool call that sets, changes or deletes an embedded Broker's relay API key fails as `REQ-embedded-broker-019` specifies.

- **Acceptance**: An account with write permission on relays.yaml sets, changes and deletes a relay API key of entry R through `set_config` in a session and through `peers-broker config set`: each attempt returns an error naming `peers relay change R` and relays.yaml, and relays.yaml's content and the key the Broker authenticates with are unchanged.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/entries_test.go` `TestREQBrokerConfig075_KeyNotSetThroughTools`

### REQ-broker-config-076

Tool results, terminal command output, the runtime log and the audit log MUST NOT contain the value of a relay API key.

- **Acceptance**: Set a relay API key in relays.yaml and let the Broker register with it, then replace it in the file and let the Broker register with the new key, then add a further relay entry with `peers relay add`, reading the key from standard input, and change its key with `peers relay change`, reading the new key from a file, reading configuration through a tool and in the terminal along the way. Searching every tool result and terminal output produced, the runtime log and the audit log finds none of the four values.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/entries_test.go` `TestREQBrokerConfig076_NoKeyInOutput`

### REQ-broker-config-077

A Broker's advertised address list MUST contain a [relay address](../../glossary.md) for exactly those configured relays at which it is set to register, whatever the current state of each relay registration.

- **Acceptance**: Configure relays R1 and R2 set to register and R3 set not to register: the Broker's advertised address list in a dialer's `list_brokers` result contains its relay address at R1 and its relay address at R2 besides its direct items, and no relay address at R3; when the Broker is public, the list in its card in a non-peer's `list_brokers` result is the same. Make R2 unreachable so that the relay state of R2 is registering: the relay address at R2 is still in both lists. A Broker whose listen address is empty and that has R1 configured has a non-empty advertised address list that contains its relay address at R1.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/advertised_test.go` `TestREQBrokerConfig077_AdvertisedRelayAddresses`

### REQ-broker-config-078

When the user replaces a relay API key in relays.yaml, the Broker MUST write one audit record that this key changed, containing neither its old nor its new value.

- **Acceptance**: While the Broker runs, replace a relay API key in relays.yaml: the audit log gains one record that this option changed, and the record contains neither the old nor the new key value.
- **Status**: Implemented
- **E2E test**: `test/e2e/config_tools_test.go` `TestConfigTools/RelayAPIKeyReplacementIsAudited`

### REQ-broker-config-079

When the relay configuration makes the relay items of the advertised address list exceed 4, the Broker MUST refuse to start and point out the relay option; such a change during operation MUST fail and keep the original value.

- **Acceptance**: Configure five relays set to register, then start the Broker: startup fails and the error points out the relay option. Configure five relays of which only four are set to register: the Broker starts, and its advertised address list has four relay items. While it runs, add a sixth relay set to register in relays.yaml: the Broker does not adopt it, and reading configuration gives the original value. Switch registration on for the fifth relay with `peers relay change` and its registration parameter: the command fails before writing, stating that at most 4 relays may register, and reading configuration gives the original value.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/entries_test.go` `TestREQBrokerConfig079_RelayItemsLimit`

### REQ-broker-config-080

`peers-relay install` MUST install the relay service, and `peers-broker install` the Broker service.

- **Acceptance**: On a host with no peers service installed and a relay configuration file that sets `relay.address`, run `peers-relay install`: the relay service runs and accepts relay registrations from Brokers, and no Broker service is installed. On another such host, run `peers-broker install`: the Broker service is installed and running, and no relay service is installed.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/relay_service_install_test.go` `TestRelayServiceInstallUserLevel`, `TestRelayServiceInstallSystemLevel`

### REQ-broker-config-081

`peers-relay start`, `stop`, `restart`, `remove` and `status` MUST act on the relay service.

- **Acceptance**: On a host with both the Broker service and the relay service installed and running, run each command under `peers-relay`: `stop` stops the relay service, `start` starts it, `restart` runs it with a new process id, `status` shows the relay service as running (`REQ-broker-config-113`), and `remove` removes its service definition so that the service manager no longer knows the relay service. Throughout, the Broker service keeps running with the same process id.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/relay_service_control_test.go` `TestRelayServiceControl/REQ-broker-config-081`

### REQ-broker-config-082

The Broker service and the relay service MUST be installable, controllable and removable on one host independently of each other.

- **Acceptance**: On a host with only the relay service installed, its configuration setting `relay.address`, the relay service runs and accepts relay registrations, and `peers-broker status` states that no Broker service is installed. On a host with both services installed, stopping or restarting either service, or removing it with `peers-relay remove` (relay service) or `peers-broker remove` (Broker service), leaves the other running with the same process id and with its service definition unchanged.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/relay_service_control_test.go` `TestRelayServiceControl`, `TestRelayServiceAlone`

### REQ-broker-config-083

The install script MUST register the MCP server in Claude Code with `--agent-type claude-code` (`REQ-agent-messaging-061`) for the account that runs it when that account has no MCP server registration of peers, on a first run and on a rerun.

- **Acceptance**: Complete a user installation and a system installation with the install script: in each case `claude mcp get peer` for the account that ran the installation (for a system installation, the account that ran sudo) shows the installed binary's path followed by `mcp --agent-type claude-code`, and a new session of that account registers as an agent. Remove that registration with `claude mcp remove` and run the install script again: `claude mcp get peer` shows the registration again in the same form. Run the script once more with the registration in place: the registration appears once and is unchanged.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/install_script_test.go` `TestREQBrokerConfig083_UserInstallRegistersAgentType`, `TestREQBrokerConfig083_SystemInstallRegistersAgentType`

### REQ-broker-config-086

A Broker MUST treat a relay entry that gives neither a relay API key nor the environment variable that holds one as invalid configuration: it refuses to start with such an entry and points out the relay option, and does not adopt such an entry when the configuration changes during operation.

- **Acceptance**: Configure a relay entry without a relay API key, then start the Broker: startup fails and the error points out the relay option, as for any invalid value (`REQ-broker-config-056`). While a Broker runs with a valid relay list, remove the relay API key of one entry in relays.yaml: the Broker does not adopt the change (`REQ-broker-config-017`), and reading configuration still gives the original relay list.
- **Status**: Implemented
- **E2E test**: `test/e2e/config_tools_test.go` `TestConfigTools/RelayEntryWithoutKey`

### REQ-broker-config-087

After the registrations of all agents on a Broker end, including agents whose [adapter](../../glossary.md) is not the [MCP adapter](../../glossary.md), the Broker MUST keep running and keep its links with peers.

- **Acceptance**: End every session on the host and end the registrations of a test adapter's agents; the Broker process is still there, and a peer's result of listing Brokers still shows it as connected.
- **Status**: Implemented
- **E2E test**: `test/e2e/adapter_remote_test.go` `TestAdapterAcrossHosts/REQ-broker-config-087 registrations end but the Broker keeps its links`

### REQ-broker-config-088

The relay service MUST be installable and controllable at system level and at user level; the level follows from the account that runs the command, system level when run as root and that account's user level otherwise, as for the Broker service (`REQ-broker-config-096`), and does not depend on whether the command acts on the Broker service or the relay service.

- **Acceptance**: As an ordinary account, run `peers-relay install`: a relay service of that account runs and accepts relay registrations. On another host, run it with sudo: a system-level relay service runs. On a host with a Broker service and a relay service at each level, `peers-relay stop`, `start`, `restart`, `status` and `remove` act only on the account's user-level relay service when run by an ordinary account, and only on the system-level relay service when run with sudo. Throughout, the Broker service at each level keeps running with the same process id.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/relay_service_install_test.go` `TestRelayServiceInstallUserLevel`, `TestRelayServiceInstallSystemLevel` (the install sentences), `test/e2e/system/relay_service_control_test.go` `TestRelayServiceBothLevels/REQ-broker-config-088` (the both-levels sentence)

### REQ-broker-config-089

A system-level relay MUST run as the relay account and never as root, except a relay that holds (`REQ-relay-060`) under a service definition an earlier release installed, which runs as root until `peers-relay install` replaces the definition: the service manager MUST start every other system-level relay as that account, with no privilege beyond binding a port below 1024, and starting a system-level relay service whose definition runs it as the relay account MUST fail, stating that the relay account is missing and that installing the relay service creates it, when that account does not exist.

- **Acceptance**: After a system-level relay service is installed and started, its process runs with the relay account's user id, which is not 0, and the relay account's group, and it accepts relay registrations; on Linux its effective and permitted capability sets hold the capability to bind ports below 1024 and no other. Set `relay.listen` to `:443` and restart the service: the relay listens on port 443 and its process still runs as the relay account. Remove the relay account and run `sudo peers-relay start`: the command fails, stating that the relay account is missing and that installing the relay service creates it, and no relay process runs.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/relay_service_install_test.go` `TestRelayServiceInstallSystemLevel/REQ-broker-config-089`, `test/e2e/darwinservice/system/relay_test.go` `TestRelayServiceLaunchDaemon`

### REQ-broker-config-090

The relay service of a level MUST have its own configuration file, users and keys file and data directory, apart from the configuration file and data directory of the Broker service, with its configuration file and users and keys file in that level's peers configuration directory. At user level its data directory MUST lie in the account's peers data directory; at system level its data directory and its runtime directory MUST belong to the relay account, lie outside the Broker service's data and runtime directories, and exist when the service manager starts the relay after a host restart, with no action by root.

- **Acceptance**: Install both services at user level: the relay's configuration file, users and keys file and data directory are paths different from the Broker's configuration file and data directory, and lie in the account's peers configuration and data directories. On another host install both at system level: the relay's two files are different paths in the system peers configuration directory; the relay's data directory and runtime directory are owned by the relay account and lie outside the Broker's data and runtime directories, and a process running as the relay account cannot list the Broker's data directory. On macOS the relay's runtime directory lies under its data directory and not under `/var/run`, which the system clears at boot; on Linux the relay service's unit has the service manager create the runtime directory at every start.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/relay_service_install_test.go` `TestRelayServiceInstallUserLevel`, `TestRelayServiceInstallSystemLevel`, `test/e2e/darwinservice/system/relay_test.go` `TestRelayServiceLaunchDaemon`

### REQ-broker-config-091

A change to the configuration file of one peers service MUST NOT change the configuration or the running state of the other peers service.

- **Acceptance**: With both services running at one level, change an option in the relay's configuration file, for example the update check interval of `REQ-update-034`: reading the Broker's configuration gives the same values as before, the Broker's audit log gains no record, and the Broker's process id is unchanged. Change the Broker's alias in its configuration file: the relay service keeps its process id and keeps accepting relay registrations.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/relay_service_control_test.go` `TestRelayServiceConfigurationApart/REQ-broker-config-091`

### REQ-broker-config-092

`peers uninstall` MUST remove the relay service installed at the level it uninstalls, together with the Broker service there.

- **Acceptance**: On a host with both services installed at user level, run `peers uninstall` and answer the data prompt with a blank line: the service manager knows neither service, no process of either runs, and the relay's configuration file, users and keys file and data directory remain. On a host with only the relay service installed at that level, `peers uninstall` removes it the same way.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/relay_service_uninstall_test.go` `TestUninstallREQBrokerConfig092RelayService`

### REQ-broker-config-093

`peers uninstall --purge` MUST also remove the relay's configuration file, users and keys file and data directory at the level it uninstalls.

- **Acceptance**: On a host with both services installed at one level and a [relay user](../../glossary.md) holding a relay API key, run `peers uninstall --purge`: none of the relay's configuration file, users and keys file and data directory exists. Install the relay service again: a Broker configured with the earlier key is refused, and its relay detail states that the relay rejected the API key.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/relay_service_uninstall_test.go` `TestUninstallREQBrokerConfig093RelayPurge`

### REQ-broker-config-094

A direct probe interval of 0 MUST turn the direct probe of a relayed link off.

- **Acceptance**: Set the interval to 0, link two peers through a relay while their direct path is blocked, then unblock it: more than 5 minutes later the dialer's `list_brokers` result still shows the link as relayed (`REQ-broker-discovery-019`).
- **Status**: Implemented
- **E2E test**: `test/e2e/relay_paths_test.go` `TestRelayDirectProbeOff`

### REQ-broker-config-095

Reading configuration, through a tool or in the terminal, MUST state of each relay API key only whether it is set.

- **Acceptance**: Set a relay API key in relays.yaml and read configuration through `get_config` in a session and through the terminal command that reads configuration: each states that the key is set and does not contain its value.
- **Status**: Implemented
- **E2E test**: `test/e2e/config_tools_test.go` `TestConfigTools/RelayReading`

### REQ-broker-config-096

`peers-broker install`, `start`, `stop` and `restart` and `peers uninstall` MUST act on the Broker service at system level when run as root and, run as any other account, on that account's user-level Broker service. When `peers uninstall` run by a non-root account re-runs itself through sudo is specified by `REQ-broker-config-052`. The level `peers update` acts on is specified by `REQ-update-038`.

- **Acceptance**: On a host with both a system service and account A's user service, A's `peers-broker stop` stops only A's user Broker and `sudo peers-broker restart` restarts only the system Broker, as in `REQ-broker-config-055`. On a host with no service installed, an ordinary account's `peers-broker install` installs that account's user service and no system service, and `sudo peers-broker install` installs the system service. On a host with both levels installed, an ordinary account's `peers uninstall` removes only its user installation (`REQ-broker-config-051`).
- **Status**: Implemented
- **E2E test**: `test/e2e/system/service_control_test.go` `TestServiceControl/stop and start act on one level only`; `test/e2e/system/service_test.go` `TestServiceInstall/root without a level flag installs the system installation`; `test/e2e/system/install_summary_test.go` `TestREQBrokerConfig050_UserServiceInstallPrintsSummary`; `test/e2e/system/uninstall_test.go` `TestUninstallREQBrokerConfig052TwoLevels`

### REQ-broker-config-097

`peers` commands MUST NOT accept a parameter that selects the level of a peers service.

- **Acceptance**: Run every service subcommand of `peers-broker` and `peers-relay`, `peers-broker run` and `peers-relay run` included, and every subcommand of `peers` that its help does not list, with `--system` and again with `--user`: each fails with a usage error, and no service, configuration or offline state changes. The help of `peers` and of each of its subcommands lists no parameter that selects a level. The install script's own `--system` option is not affected.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/level_from_account_test.go` `TestLevelFromAccount/REQ-broker-config-097` (every visible `peers-broker` and `peers-relay` subcommand, the hidden `mcp` subtest, and the hidden `internal`, `internal post-update`, `internal access-check`, `internal write-config`, `help`, `__complete` and `__completeNoDesc` subcommands with each level flag), `cmd/peers/cli_test.go` `TestNoCommandHasALevelFlag` (no command in the tree defines `--system` or `--user`); the relay half is covered by unit tests: `cmd/peers/service_cmd_test.go` `TestServiceRelayRejectsLevelFlags` (service install, remove, start, stop and restart with `--relay`), `cmd/peers/termcmd_cmd_test.go` `TestServiceCommandsRejectLevelFlags` (service status, audit, online and offline), `cmd/peers/relay_cmd_test.go` `TestRelayAdminCommandsRejectLevelFlags` (the relay user and key commands, as root and as an ordinary account), `cmd/peers/app_test.go` `TestServiceHelpListsNoLevelFlags` (no `service` command's help lists either flag) and `cmd/peers/broker_cmd_test.go` `TestBrokerRejectsLevelFlags`

### REQ-broker-config-098

`peers broker` commands, `peers key create` and `peers config` commands MUST act on the Broker that serves the account running them: that account's user Broker when it runs one, otherwise the system Broker; run as root, the system Broker.

- **Acceptance**: On a host with a system Broker and account A's user Broker on different ports and with different aliases, A's `peers-broker config get` reads its user Broker's alias, account B without a user Broker reads the system Broker's alias, and `sudo peers-broker config get` reads the system Broker's alias. `peers broker list` and `peers key create` run by A, by B and with sudo select the same Broker as `peers-broker config get` in each case: the Brokers listed and the advertised addresses `peers key create` gives are those of the selected Broker. Stop A's user Broker service, leaving it installed: A's `peers-broker config get` reads the system Broker's alias.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/level_from_account_test.go` `TestLevelFromAccount/REQ-broker-config-098`

### REQ-broker-config-099

`peers-broker status`, `audit`, `online` and `offline` MUST act on the Broker `REQ-broker-config-098` selects.

- **Acceptance**: On a host with a system Broker and account A's user Broker on different ports, account B without a user Broker and with read and write permission on the system Broker's configuration file runs `peers-broker offline`: the system Broker goes offline and A's user Broker does not; B's `peers-broker status` describes the system Broker (its level and alias, `REQ-broker-config-108` and `REQ-broker-config-109`) and `peers-broker audit` lists the system Broker's records. A runs the same commands: they act on A's user Broker. Run with sudo, they act on the system Broker. In each case, the command to go online that the offline line of `peers-broker status` gives, run as printed by the same account, takes that Broker online.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/status_by_account_test.go` `TestServiceStatusByAccount/REQ-broker-config-099`

### REQ-broker-config-104

When `peers-broker install`, `start` or `restart` leaves the service running with the Broker in degraded run, the command MUST state in one sentence that the Broker is degraded and point to `peers-broker status`, without stating the reason or the fix.

- **Acceptance**: In the setup of `REQ-broker-config-064`, run `peers-broker install`; in the setup of `REQ-broker-config-102`, run `peers-broker start`, and with that service running degraded, run `peers-broker restart`. Each output contains one sentence stating that the Broker is degraded and naming `peers-broker status`, and contains neither the degraded reason nor a `Fix:` line. `peers-broker status` then shows the reason and the fix.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/level_from_account_test.go` `TestLevelFromAccount/REQ-broker-config-104` (the setups of `REQ-broker-config-064` and `-102` at the system level)

### REQ-broker-config-105

`peers-broker remove`, `start`, `stop`, `restart`, `online` and `offline`, `peers-broker config set`, `peers broker connect` and `disconnect`, `peers key create`, `peers update` and `peers uninstall` MUST state in their output the level of the peers service they acted on. The level `peers-broker install` reports is specified by `REQ-broker-config-050`.

- **Acceptance**: Run each of these commands once against a user-level and once against a system-level peers service: each output names the level it acted on, user or system, and the level named is the level of the service whose state changed.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/level_from_account_test.go` `TestLevelFromAccount/REQ-broker-config-105` (the service-management commands and `peers uninstall`; the relay half belongs to the relay units), `test/e2e/system/level_in_output_test.go` `TestLevelInCommandOutput/REQ-broker-config-105` (the Broker-facing commands); `test/e2e/system/update_post_install_test.go` `TestREQUpdate009_UpdateRewritesServiceUnitInNewFormat`; `test/e2e/system/update_terminal_test.go` `TestREQUpdate009_UserLevelRewritesAndRestarts`, `TestREQUpdate009_StoppedServiceRunsNewDefinitionWhenStarted`

### REQ-broker-config-106

`peers-broker online` and `offline` MUST state in their output whether the Broker's offline state changed.

- **Acceptance**: Run `peers-broker offline` on an online Broker: the output states that the Broker went offline. Run it again: the output states that the Broker was already offline and nothing changed. The same holds for `peers-broker online` on an offline Broker and then on an online one. The audit log gains a record only for the run that changed the state (`REQ-broker-config-006`).
- **Status**: Implemented
- **E2E test**: `test/e2e/system/level_in_output_test.go` `TestLevelInCommandOutput/REQ-broker-config-106`

### REQ-broker-config-107

`peers-broker remove` and `peers uninstall` MUST describe the removal of a service in the same words, both when a service was removed and when none was installed.

- **Acceptance**: On two identical hosts with the Broker service installed at the same level, run `peers-broker remove` on one and `peers uninstall` on the other: the line `peers-broker remove` prints about removing the service and the line `peers uninstall` prints for its service step are identical. On two hosts with no service installed at that level, the line each command prints about the service is likewise identical.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/level_from_account_test.go` `TestLevelFromAccount/REQ-broker-config-107`

### REQ-broker-config-108

`peers-broker status` and `peers-relay status` MUST show the kind of the peers service they describe, Broker service or relay service, and its level.

- **Acceptance**: Run `peers-broker status` as an ordinary account that runs a user Broker, as an ordinary account without one on a host with a system Broker, and with sudo: the outputs name the Broker service and the levels user, system and system. Run `peers-relay status` on a host with a relay service: the output names the relay service and its level. The version of peers the output shows is specified by `REQ-update-019`.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/status_by_account_test.go` `TestServiceStatusByAccount/REQ-broker-config-108` (the Broker half), `test/e2e/system/relay_service_control_test.go` `TestRelayServiceStatus/REQ-broker-config-108` (the relay half, both levels)

### REQ-broker-config-109

`peers-broker status` MUST show this Broker's alias, fingerprint and advertised address list.

- **Acceptance**: On a Broker with a relay configured to register (`REQ-broker-config-077`) and paired with one peer, an account with read permission on the Broker's configuration file runs `peers-broker status` without creating a pairing key: the alias, the fingerprint and every item of the advertised address list in the output, relay items included, equal those the peer's `list_brokers` result shows for this Broker.
- **Status**: Implemented
- **E2E test**: `test/e2e/status_division_test.go` `TestStatusAndBrokerListDivision/REQ-broker-config-109 status shows this Broker's identity` (the Broker half), `test/e2e/system/status_by_account_test.go` `TestServiceStatusByAccount/REQ-broker-config-109` (the permission half: an account without read permission on the system configuration sees the same alias, fingerprint and addresses as an account with it) and `test/e2e/system/relay_status_test.go` `TestREQBrokerConfig109_RelayHalf` (the relay half: the status output, relay item included, equals the peer's `list_brokers` card)

### REQ-broker-config-110

`peers-broker status` MUST NOT list other Brokers.

- **Acceptance**: On a Broker with two peers, one connected and one not, and the card of a non-peer it holds, the output of `peers-broker status` contains none of these three Brokers' aliases or fingerprints, while `peers broker list` lists all three (`REQ-broker-discovery-012`).
- **Status**: Implemented
- **E2E test**: `test/e2e/status_division_test.go` `TestStatusAndBrokerListDivision/REQ-broker-config-110 status lists no other Broker` (a connected peer, a peer whose link is down and a public non-peer's card)

### REQ-broker-config-111

`peers broker list` MUST NOT print a line about this Broker being offline or degraded.

- **Acceptance**: With the Broker offline, and separately in local only degraded run, `peers broker list` lists the other Brokers and prints no line stating that this Broker is offline, no line stating that it is degraded and no `Fix:` line, while `peers-broker status` shows the offline line (`REQ-broker-config-068`) and the degraded reason and fix (`REQ-broker-config-058`).
- **Status**: Implemented
- **E2E test**: `test/e2e/offline_test.go` `TestBrokerOffline/REQ-broker-config-111 broker list prints no state line` (offline, with and without `--json`) and `test/e2e/degraded_run_test.go` `TestDegradedRun/REQ-broker-config-058 local only keeps local features/REQ-broker-config-111 broker list prints no state line` (local only, with and without `--json`)

### REQ-broker-config-112

When the Broker is in [diagnostics only](../../glossary.md) degraded run, `peers broker list` MUST fail and point to `peers-broker status`.

- **Acceptance**: Start the Broker with `--allow-degraded` and the audit log's directory unwritable, then run `peers broker list`: it exits nonzero, its output names `peers-broker status` and contains no `Fix:` line. `peers-broker status` shows the reason and the fix (`REQ-broker-config-059`).
- **Status**: Implemented
- **E2E test**: `test/e2e/degraded_run_test.go` `TestDegradedRun/REQ-broker-config-059 diagnostics from the audit log/REQ-broker-config-112 broker list fails and points to service status` (with and without `--json`)

### REQ-broker-config-113

`peers-relay status` MUST show whether the relay service runs.

- **Acceptance**: With the relay service running, run `peers-relay status`: the output states that the relay service runs. Stop the relay service with `peers-relay stop`, then run the same status command: the output states that the relay service does not run. The kind and level it shows are specified by `REQ-broker-config-108`, and the version and update hint by `REQ-update-019` and `REQ-update-013`.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/relay_service_control_test.go` `TestRelayServiceControl/REQ-broker-config-113`

### REQ-broker-config-114

`peers-relay status` MUST NOT show an Agents table or a Relays table.

- **Acceptance**: On a host with the Broker service and the relay service running at one level, a registered agent and a relay on another host configured on the Broker, run `peers-relay status`: the output contains neither an Agents table nor a Relays table and names neither the agent nor the configured relay, while `peers-broker status` shows both tables.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/relay_service_control_test.go` `TestRelayServiceStatus/REQ-broker-config-114`

### REQ-broker-config-115

`peers-broker remove` MUST remove the Broker service at system level when run as root and, run as any other account, that account's user-level Broker service.

- **Acceptance**: On a host with a system Broker service and account A's user Broker service, A's `peers-broker remove` removes only A's user Broker service and the system Broker keeps running. On another host with both levels installed, `sudo peers-broker remove` removes only the system Broker service and A's user Broker keeps running.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/service_control_test.go` `TestServiceControl/REQ-broker-config-115`

### REQ-broker-config-116

When no Broker service is installed at the level it acts on, `peers-broker stop` and `restart` MUST fail and state that no service of that level is installed.

- **Acceptance**: On a host with no Broker service installed, run `sudo peers-broker stop` and `sudo peers-broker restart`: each command exits nonzero and states that no system-level service is installed.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/service_control_test.go` `TestServiceControl/REQ-broker-config-116`

### REQ-broker-config-117

The output of `peers-broker install`, `start` and `restart` MUST NOT state whether the Broker is offline.

- **Acceptance**: With `broker.offline` set to true, run `peers-broker install`, then `peers-broker restart`, then `peers-broker stop` and `peers-broker start`: no output of `install`, `restart` or `start` contains a line stating that the Broker is offline, while `peers-broker status` states that it is offline.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/service_control_test.go` `TestServiceControl/REQ-broker-config-117`

### REQ-broker-config-118

`peers-broker run` MUST run the Broker as the system Broker when run as root and, run as any other account, as that account's user Broker.

- **Acceptance**: On a host where the system level's and account A's configuration files set different aliases and listen ports, run `peers-broker run` as root: the Broker listens on the system level's port and a peer pairing with it sees the system level's alias. Stop it and run `peers-broker run` as A: the Broker listens on A's port and a peer pairing with it sees A's alias.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/broker_run_level_test.go` `TestBrokerRunLevel/REQ-broker-config-118`

### REQ-broker-config-119

`peers-relay run` MUST run the relay as the system-level relay service when run as the relay account, MUST refuse to run when run as root, stating how to start the system-level relay service and how to run it in the foreground as the relay account, and, run as any other account, MUST run that account's user-level relay service.

- **Acceptance**: On a host where relay API key K1 is issued in the system level's users and keys file and K2 in account A's, run `peers-relay run` as the relay account: a Broker registers at the relay with K1, and a Broker using K2 is refused with "relay rejected the API key" (`REQ-relay-016`). Stop it and run the same command as root: it exits nonzero, no process listens on the relay's port, and the output names `sudo peers-relay start` and the foreground command run as the relay account. Run the same command as A: a Broker registers with K2, and a Broker using K1 is refused the same way.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/relay_service_admin_test.go` `TestRelayServiceRunByAccount/REQ-broker-config-119`

### REQ-broker-config-120

The start command in a service definition that peers writes MUST carry no parameter that selects the level. The kind of service, Broker or relay, is not a level parameter.

- **Acceptance**: As an ordinary account and with sudo, run `peers-broker install` and `peers-relay install`, on Linux and on macOS: the start command of each service definition the service manager loaded contains neither `--system` nor `--user`, each service runs at the level of the account that installed it, and the relay service's start command names the `peers-relay` link.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/level_from_account_test.go` `TestLevelFromAccount/REQ-broker-config-120` (the Linux Broker half), `test/e2e/darwinservice/system/darwin_test.go` `TestSystemService` and `test/e2e/darwinservice/darwin_test.go` `TestUserService` (the macOS Broker half, which assert `ProgramArguments`), `test/e2e/system/relay_service_install_test.go` `TestRelayServiceInstallUserLevel`, `TestRelayServiceInstallSystemLevel` (the Linux relay half), `test/e2e/darwinservice/relay_test.go` `TestRelayServiceUserLaunchAgent`, `test/e2e/darwinservice/system/relay_test.go` `TestRelayServiceLaunchDaemon` (the macOS relay half).

### REQ-broker-config-148

The `peers` binary MUST run the command tree chosen by the base name it is started under: `peers-broker` runs the Broker service's administration commands, `peers-relay` runs the relay service's administration commands, and any other name, `peers` included, runs the client commands. The command paths `peers service`, `peers config`, `peers relay user`, `peers relay key` and `peers-broker config relay` MUST exist under no program name.

- **Acceptance**: Each program's help lists only its own commands. `peers service status`, `peers config list`, `peers relay user list`, `peers relay key list` and `peers-broker config relay list` each exit 2 with an unknown-command error and name no new path. `peers-broker status` works. A copy of the binary named `x` runs the client tree.
- **Status**: Implemented
- **E2E test**: `test/e2e/program_names_test.go` `TestREQBrokerConfig148_ProgramNames`

### REQ-broker-config-149

`peers --version`, `peers-broker --version` and `peers-relay --version` MUST each print exactly `peers <version>`.

- **Acceptance**: Run the three commands on one installed binary: each output is the single line `peers <version>`, and the version is the same in all three.
- **Status**: Implemented
- **E2E test**: `test/e2e/program_names_test.go` `TestREQBrokerConfig149_VersionOutput`

### REQ-broker-config-150

The install script, `peers-broker install`, `peers-relay install` and `peers update` MUST leave `peers-broker` and `peers-relay` beside the binary as symbolic links whose relative target names the binary. An absent name MUST be created and a symbolic link whose target text differs from the binary's base name MUST be replaced; a link whose target text equals the binary's base name MUST NOT be written; any other file of that name MUST make the step fail. A failure after the first link changed leaves that link. A client binary whose base name is `peers-broker` or `peers-relay` MUST be refused.

- **Acceptance**: Install on a host with no such names beside the binary: both exist as symbolic links beside the binary, each relative target being the binary's base name. Record one link's modification time and run the step again: it is unchanged. Replace one link with a symbolic link to another file and run the step again: the link is replaced and points at the binary. Replace one name with a regular file and run the step: it fails, and the regular file is unchanged. Remove both names, put a regular file at the second name, and run the step: it fails before creating either link, and neither name changes. Run the step from a copy of the binary named `peers-broker`: it is refused and neither name is created. Run `peers update` on an installation made by a release before the program names: both links exist afterwards.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/program_links_test.go` `TestREQBrokerConfig150_Links` (Linux) and `test/e2e/darwinservice/program_links_test.go` `TestREQBrokerConfig150_Links` (macOS); the update clause in `test/e2e/system/update_from_0_10_0_test.go` `TestREQUpdate044_UpdateFrom0100UserLevel`, `TestREQUpdate044_UpdateFrom0100SystemLevel`

### REQ-broker-config-151

A service definition that peers writes MUST start the Broker service as `peers-broker run --allow-degraded` and the relay service as `peers-relay run`, each through the link beside the installed binary.

- **Acceptance**: Install the Broker service and the relay service at the user level on Linux and on macOS: the Broker definition's start command is the absolute path of the `peers-broker` link followed by `run --allow-degraded`, and the relay definition's start command is the absolute path of the `peers-relay` link followed by `run`. Start each service: each process runs the new release.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/service_test.go` `TestServiceInstall` and `TestServiceUnitsVerify` (the Linux user-level definition through the link), `test/e2e/system/relay_service_install_test.go` `TestRelayServiceInstallUserLevel` (Linux), `test/e2e/darwinservice/darwin_test.go` `TestUserService` and `test/e2e/darwinservice/system/darwin_test.go` `TestSystemService` (macOS)

### REQ-broker-config-152

`peers uninstall` MUST remove `peers-broker` and `peers-relay` beside each binary it removes only when they are symbolic links resolving to that binary, and MUST leave any other file of those names.

- **Acceptance**: With the binary and both links installed, run `peers uninstall`: the binary and both links are gone. Install again, replace `peers-relay` with a regular file, and run `peers uninstall`: the binary and `peers-broker` are gone, and the regular file `peers-relay` remains.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/program_links_test.go` `TestREQBrokerConfig152_Uninstall` (Linux)

### REQ-broker-config-153

For each shell the install script supports, it MUST install a completion for each of `peers`, `peers-broker` and `peers-relay` that completes that program's command tree, and `peers uninstall` MUST remove all three.

- **Acceptance**: Install on a host with bash, zsh and fish: for each shell, the completion of each program name exists and completes only that program's tree, so `peers-broker <TAB>` offers its own commands and none of the client's. Run `peers uninstall`: all three completions are gone.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/install_script_test.go` `TestREQBrokerConfig153_Completions` (bash, zsh and fish on a host that has all three: at each level the script writes the shell's completion, every program name's file holds that program's own header, `__complete` offers that program's commands and none of another's, and `peers uninstall` removes all of them; a user installation writes no zsh completion by design, and the script tells the account the command that installs one)

### REQ-broker-config-121

Reading and modifying configuration in the terminal MUST cover every option of the Broker's configuration other than the relay list, the direct probe interval and the limit on the agents one account holds (`REQ-broker-config-072`, `REQ-broker-config-074`, `REQ-agent-messaging-092`), except that the pre-provisioned static key is set only in the configuration file (`REQ-broker-pairing-051`) and reading configuration does not show its value (`REQ-broker-pairing-030`).

- **Acceptance**: As an account with write permission on the configuration file, for each option the generated configuration file of `REQ-broker-config-040` lists, other than the pre-provisioned static key and the options of `REQ-broker-config-072`, `REQ-broker-config-074` and `REQ-agent-messaging-092`: `peers-broker config get` gives its current value, and `peers-broker config set` with a valid value different from the current one succeeds and the next `peers-broker config get` gives the new value. `peers-broker config list` lists each of these options and states of the pre-provisioned static key only whether it is set.
- **Status**: Implemented
- **E2E test**: `test/e2e/config_tools_test.go` `TestConfigTools/EveryTemplateKeyThroughTerminal`

### REQ-broker-config-122

Reading configuration in the terminal MUST cover the relay list, the direct probe interval and the limit on the agents one account holds (`REQ-broker-config-072`, `REQ-broker-config-074`, `REQ-agent-messaging-092`), stating of a relay API key only whether it is set (`REQ-broker-config-095`). Modifying configuration with `peers-broker config set` MUST cover the direct probe interval and the limit on the agents one account holds, and MUST change no item of a relay entry: relay entries are changed only as `REQ-broker-config-133` allows.

- **Acceptance**: As an account with write permission on the configuration file and relays.yaml, with relay R configured in relays.yaml: `peers-broker config get` gives the direct probe interval and R's address, self-signed trust setting and registration setting, and states of R's relay API key only that it is set. `peers-broker config set` changes the direct probe interval to a valid different value, succeeding, and the next `peers-broker config get` gives the new value. `peers-broker config set` of R's address, self-signed trust setting or registration setting fails, naming `peers relay change R`, `peers relay remove R` and relays.yaml, and R is unchanged. `peers-broker config get` gives the limit on the agents one account holds, and `peers-broker config set` changes it to a valid different value, which the next `peers-broker config get` gives.
- **Status**: Implemented
- **E2E test**: `test/e2e/config_tools_test.go` `TestConfigTools` (`RelayReading` and `RelayTerminal`: the relay list, the refusal of relay entry keys and `link.direct_probe_interval` through the tools and the terminal, and the limit on the agents one account holds through `peers-broker config get` and `set`)

### REQ-broker-config-123

When the relay's configuration does not set `relay.address`, `peers-relay install` MUST install the relay service without starting it, and state which configuration item to set and the command that starts the relay service.

- **Acceptance**: As an ordinary account, and on another host with sudo, run `peers-relay install` while the relay's configuration does not set `relay.address`: the service manager knows the relay service, no relay process runs, and the output names `relay.address` and the `peers-relay start` command. Set `relay.address` and run that command: the relay service runs and accepts relay registrations from Brokers.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/relay_service_install_test.go` `TestRelayServiceInstallWithoutCertificate`

### REQ-broker-config-124

Installing the system-level relay service MUST NOT create a group other than the relay account's own group.

- **Acceptance**: On a host with no peers service installed, no group named `peers` and no relay account, run `sudo peers-relay install`: the host's group list differs from the one before the installation only by the relay account's group, which is the relay account's primary group and has no other member, and the relay's configuration file and users and keys file grant that group read permission only and grant no other group any permission (`REQ-relay-062`).
- **Status**: Implemented
- **E2E test**: `test/e2e/system/relay_account_test.go` `TestRelayAccountCreatedAndPurged`

### REQ-broker-config-125

`peers uninstall` run by an account other than root MUST remove that account's [chat sessions](../../glossary.md) and their message records when `--purge` is given or the data prompt of `REQ-broker-config-053` is answered y.

- **Acceptance**: Account U has a user-level installation and the chat sessions `alice` and `bob`, each with a message sent and one received. U runs `peers uninstall --purge` and confirms: U's peers data directory no longer exists, and no file of either chat session remains on the host. Account W, set up the same way, runs `peers uninstall` and answers the data prompt y: the same holds for W.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/uninstall_chat_test.go` `TestUninstallREQBrokerConfig125Purge` (the `--purge` case) and `TestUninstallREQBrokerConfig125DataQuestion` (the data-prompt case)

### REQ-broker-config-126

Before `peers uninstall` run by an account other than root removes that account's peers data directory, whether because `--purge` was given or because the data prompt of `REQ-broker-config-053` was answered y, it MUST ask a confirmation that names that account's chat sessions and their message records, unless `--yes` is given.

- **Acceptance**: Account U has a user-level installation and the chat session `alice`. U runs `peers uninstall --purge` on a terminal: before anything is removed, the command asks a confirmation that names chat sessions and their message records, and answering no removes nothing. U runs `peers uninstall` on a terminal: the data prompt names chat sessions and their message records.
- **Status**: Implemented
- **E2E test**: `cmd/peers/uninstall_cmd_test.go` `TestUninstallAccountPurgeConfirmation/any other answer removes nothing` (the refused purge case) and `TestUninstallAccountPurgeConfirmation/the data question names the chat sessions` (the data-prompt case)

### REQ-broker-config-127

An account other than root that has no user-level installation MUST be able to remove its peers data directory, its chat sessions included, with `peers uninstall --purge`, also on a host that has a system installation.

- **Acceptance**: Account V creates the chat session `alice` while the system Broker serves it, and the system installation is then removed, so that no peers service is installed on the host. V runs `peers uninstall --purge` with the `peers` binary of a release package and confirms: V's peers data directory no longer exists, and no file of `alice` remains on the host. On another host, account V has no user-level installation, the system Broker serves it and V has the chat session `alice`; V runs `peers uninstall --purge --yes`: V's peers data directory no longer exists, no file of `alice` remains on the host, and the system installation is handled as `REQ-broker-config-052` specifies.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/uninstall_chat_test.go` `TestUninstallREQBrokerConfig127` (the data-only purge case and the `--purge --yes` case)

### REQ-broker-config-128

A system-level `peers uninstall`, with or without `--purge`, MUST NOT remove or change any account's chat sessions or other files in that account's peers data directory.

- **Acceptance**: On a host with a system installation, accounts U and V each have a chat session with a message record. Run `sudo peers uninstall --purge`: every file in U's and V's peers data directories is present and unchanged, and U and V each still resume their chat session with its message record shown once a Broker serves them again.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/uninstall_chat_test.go` `TestUninstallREQBrokerConfig128`

### REQ-broker-config-129

A system Broker MUST decide whether a caller's account may read or write the Broker's configuration file in a check process that runs as root with that account's effective user id, effective group id and groups, while the process's real and saved user ids remain root.

- **Acceptance**: On a Linux host, start a system Broker's permission check for account A: while it runs, the check process's real and saved user ids are 0, its effective user id, effective group id and groups are A's, and a process of A that sends signal 0 to the check process gets "operation not permitted". For files owned by root: a file of mode 0640 whose group is A's primary group is judged readable for A and not readable for an account outside that group, a file of mode 0757 whose group is root is judged writable for A, and a file of mode 0750 whose group is root is judged not writable for A.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/root_helper_test.go` `TestBrokerHelperRealIdentity`

### REQ-broker-config-140

After setting aside an unreadable name-owner table as `name-owners.json.corrupt-<time>`, a Broker MUST keep only the three newest `name-owners.json.corrupt-*` files and remove the older ones. Only regular files count, and a directory or other non-regular entry with a matching name is neither counted nor removed.

- **Acceptance**: Start with four older `name-owners.json.corrupt-*` files and a corrupt `name-owners.json`, then register an agent. Exactly the three newest set-aside files remain, the new one included; a non-regular entry with a matching name is left as it is.
- **Status**: Implemented
- **E2E test**: `test/e2e/broker_data_files_test.go` `TestBrokerKeepsThreeNewestNameOwnerSetAsides`

### REQ-broker-config-141

After taking its account lock, or for an embedded Broker the lock of its persistence directory, and before loading its data, a Broker MUST remove the temporary files an interrupted write of `directory.json`, `peers.json`, `peers-observed.json`, `name-owners.json`, the identity key or the identity certificate leaves beside that file, in the data directory or the state directory. It MUST NOT remove any other file and MUST NOT remove recursively.

- **Acceptance**: Plant, beside the file each belongs to, a temporary file of each kind an interrupted write leaves: in the data directory `.peers.json.tmp-<hex>`, `.identity.key-<digits>` and `.identity.crt-<digits>`, and in the state directory `directory.json.tmp-<hex>`, `.peers-observed.json.tmp-<hex>` and `.name-owners.json.tmp-<digits>`, plus files whose names differ by one character. After start the six temporary files are gone, the others remain, and the fingerprint and peers are unchanged.
- **Status**: Implemented
- **E2E test**: `test/e2e/state_directory_levels_test.go` `TestStateDirectoryUserLevel/REQ-broker-config-141 stale temporaries swept`

### REQ-broker-config-142

`peers broker list`, `peers broker connect`, `peers key create`, `peers-broker config list`, `peers-broker config get`, `peers relay list`, `peers-broker status` and `peers-relay status`, `peers-broker audit`, `peers-relay user list`, `peers-relay key list` and `peers chat list` MUST accept `--json`. With it, a command MUST write at most one JSON document to standard output: one compact object on one line followed by a newline, whose first member is `format` with the value 1, and nothing else. A document MUST be complete when the command exits 0 and in the exit-1 states `REQ-broker-config-143`, `REQ-broker-pairing-069` and `REQ-broker-pairing-070` name; only the streamed document of `peers-broker audit` (`REQ-broker-config-146`) may be truncated, exiting 1. A failing command MUST write no document, except those three states and that truncated audit. Standard error and the exit code MUST be those of the same run without `--json`. A member's name MUST be the name the MCP tools and the status record use for the same data, and otherwise snake_case. A `level` member is `user` or `system`, the word the text writes for the level. A value MUST be a JSON value of its type: a time is RFC 3339 UTC to the second, a duration the Go duration string `peers-broker config set` accepts, a relay address canonical with its port, a boolean a JSON boolean, a fingerprint 64 lowercase hexadecimal digits and a byte count a raw integer. A list with no items MUST be `[]`, never `null`, and a member present with no text MUST be `""`, while a member whose value is unknown or does not apply MUST be left out. A value reused from an MCP result struct MUST keep that struct's `omitempty`, and an unknown enum value MUST be written as its decimal string, except in the `broker list` document, whose entries equal the `list_brokers` result's exactly. Text that is not valid UTF-8 MUST become U+FFFD. A string MUST be written exactly rather than cleaned as the text output cleans it: `\n`, `\r`, `\t`, `\b` and `\f` keep their short escapes, every other escaped character is `\uXXXX`, an escaped character above U+FFFF is a surrogate pair, and the escaped set is the C0 controls, DEL, the C1 controls, U+2028, U+2029 and the format characters (Cf). A configuration secret MUST give only whether it is set, and a relay API key only its identifier and state. Removing or renaming a member, changing a member's type, unit or meaning, or leaving out a member that was always present is a breaking change. Without `--json`, every command's output MUST be unchanged.

- **Acceptance**: Run each command once with one row or more: its `--json` output parses as exactly one object whose first member is `format` 1, and nothing follows it. With no Broker running, `peers broker list --json` exits 1, writes nothing to standard output, and writes the same standard-error line as without the flag. `peers-broker audit --json --limit x` exits 2 with the usual usage text. The documents `REQ-broker-config-143`, `REQ-broker-pairing-069` and `REQ-broker-pairing-070` write in their exit-1 states are complete. Every member is named as an MCP tool or the status record names the same data, and otherwise in snake_case; a `level` reads `user` or `system`. A text containing a newline, a tab, U+0001 and U+2028 gives `\n`, `\t`, `\u0001` and `\u2028`, and a format character above U+FFFF gives a surrogate pair; text that is not valid UTF-8 reads U+FFFD. A list with no items reads `[]` and not `null`, a member with no text reads `""`, a member that does not apply is absent, a byte count is an integer, a fingerprint 64 lowercase hex digits, an unknown enum value its decimal string, and every time RFC 3339 UTC to the second. A `broker list` entry equals the `list_brokers` entry, its omitted members included. Each command without `--json` writes the text its existing tests assert. No document carries the value of a configuration secret or of a relay API key, or a relay API key hash.
- **Status**: Implemented
- **E2E test**: `test/e2e/json_output_test.go` `TestJSONOutputPairing/REQ-broker-config-142 no Broker running` and `internal/mcpserver/termcmd/client_test.go` `TestRunPeerConnectJSON` (an unknown enum value in the connect document as its decimal string) and `internal/mcpserver/termcmd/client_test.go` `TestRunPeerListJSON` (each broker list entry equal to the `list_brokers` entry) and `internal/mcpserver/termcmd/json_test.go` `TestWriteJSONKeepsShortEscapes` and `TestWriteJSONEscapesControlAndFormatCharacters` and `TestWriteJSONEscapesSupplementaryAsSurrogatePair` and `TestWriteJSONInvalidUTF8BecomesReplacement` (the escaping clauses: short escapes kept, other control and format characters as `\uXXXX`, a character above U+FFFF as a surrogate pair, invalid UTF-8 as U+FFFD) and `test/e2e/json_config_audit_test.go` `TestJSONOutputConfigAndAudit/ConfigListAndGet` (a config list and a config get document parse as one object with `format` 1 first) and `test/e2e/json_output_test.go` `TestJSONOutputServiceStatus` and `test/e2e/system/relay_service_scenarios_test.go` `TestREQBrokerConfig144_StatusRelayJSON` and `test/e2e/relayreg/json_test.go` `TestREQRelay113_UserListJSON` and `test/e2e/relayreg/json_test.go` `TestREQRelay114_KeyListJSON` and `test/e2e/chat_test.go` `TestChatSessionManagement/REQ-human-channel-038 list --json`

### REQ-broker-config-143

`peers-broker status --json` MUST write one document giving `service` (`broker`), `level`, `state`, `version`, `alias`, `fingerprint`, `advertised_addresses`, `offline`, `agents`, `relays` and `obsolete_keys`; `level` is the word `REQ-broker-config-142` defines; `state` is one of `running`, `not_running`, `not_installed` and `no_permission`. Each item of `advertised_addresses` gives `kind` and `addr`. The document gives `degraded`, an object with `level` (`local_only` or `diagnostics_only`), `reason` and `fix`, only while the Broker runs degraded. Each item of `agents` gives `address`, `account`, `status`, `topics` and `previous_name` when the agent has one. Each item of `relays` gives `name`, `address`, `state` and `detail`, `state` being one of `registered`, `registering`, `registration failed`, `registration off` and `unspecified`, and, once the relay answers for that entry, `user`, `connections`, `connection_limit`, `bytes_sent` and `notice`. `obsolete_keys` lists the key names the text reports, and `available_version` is present only when set. A document is written in the states where the text is written and exits 1: diagnostics only, no running Broker, and an account without read permission; a `not_installed` document names the level the text names.

- **Acceptance**: Cover a Broker with an agent, a relay and the offline state; local-only degraded run (exit 0, `degraded.level` `local_only`); diagnostics-only degraded run (exit 1, `degraded.level` `diagnostics_only`); an installed service that is not running and no service installed (`state` `not_running` and `not_installed`, exit 1); an account the socket refuses (`state` `no_permission`, exit 1); and an account that may reach the socket but cannot read the configuration file (exit 0, other accounts' agents absent). Every run parses as one object with `format` 1, gives `service` `broker` and a `level` of `user` or `system`, gives each `advertised_addresses` item its `kind` and `addr`, each `agents` item its `address`, `account`, `status` and `topics` with `previous_name` when present, and each `relays` item its `name`, `address`, a `state` from the set above and `detail`, with `user`, `connections`, `connection_limit`, `bytes_sent` and `notice` once the relay answers. `available_version` is present only when set, and a `not_installed` document names the level.
- **Status**: Implemented
- **E2E test**: `test/e2e/json_output_test.go` `TestJSONOutputServiceStatus`; `test/e2e/system/status_by_account_test.go` `TestREQBrokerConfig143_NoPermissionJSON`; `test/e2e/system/status_by_account_test.go` `TestServiceStatusStoppedSystemService` (an installed service that is not running, exit 1); `test/e2e/system/permission_test.go` `TestREQBrokerConfig010_StatusWithoutReadPermissionShowsOwnAgents` (an account that reaches the socket but cannot read the configuration file: exit 0 with other accounts' agents absent, each agent's account, status, topics and previous_name, each advertised address's kind and addr, and the fingerprint); `test/e2e/system/relay_status_test.go` `TestREQBrokerDiscovery034_SystemBrokerRelays` (an answering relay's user, connections, connection_limit, bytes_sent and notice); `test/e2e/system/update_test.go` `TestREQUpdate002_StatusShowsAvailableVersion` (available_version present only when set)

### REQ-broker-config-144

`peers-relay status --json` MUST write one document giving `service` (`relay`), `level`, `state`, `pid`, `stale` and `detail`; `state` is one of `running`, `holding`, `starting`, `record_unreadable`, `not_running` and `not_installed`; `stale` is a boolean; and `detail`, for `record_unreadable`, gives the reason. While a record describes the relay, the document also gives `record`, an object with the fields the text shows, named as in the status record file, together with `warnings`. `usage` is present only while the relay serves, not while it holds, and `available_version` only when a newer version is known, as `REQ-broker-config-143` states for the Broker. A `not_installed` document names the level the text names. The exit codes MUST be those of the text.

- **Acceptance**: Cover each of `running`, `holding`, `starting`, a record that cannot be read, not running and not installed; each run parses as one object with `format` 1, its `state` is the expected word, and its exit code is the text's. While a record describes the relay, `record` carries the fields the text shows together with `warnings`; a serving relay's `record` carries `usage` and a holding relay's does not, and `available_version` is present only when a newer version is known. A `record_unreadable` document gives the reason in `detail`. A user-level `peers-relay status --json` that finds the relay only at the system level writes nothing to standard output and fails on standard error as the text does. No document carries a relay API key or a key hash.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/relay_service_scenarios_test.go` `TestREQBrokerConfig144_StatusRelayJSON`; `test/e2e/system/relay_service_scenarios_test.go` `TestREQRelay060_HoldingInServiceStatus` (holding); `test/e2e/system/relay_status_json_test.go` `TestREQBrokerConfig144_UserLevelSystemRelayJSON` (a user-level run that finds the relay only at the system level: no standard output and the text's standard error); `test/e2e/system/relay_status_json_test.go` `TestREQBrokerConfig144_AvailableVersionJSON` (the record's available_version when set)

### REQ-broker-config-145

`peers-broker config list --json` and `peers-broker config get <key> --json` MUST write one document whose `entries` give each configuration item's `key`, `type` and `value`. `type` is one of `string`, `bool`, `int`, `duration`, `string_list` and `secret`. `value` is a JSON value of that type: a string, a JSON boolean, an integer, a Go duration string, or an array of strings. For a secret, the entry MUST give `set`, a boolean, instead of `value`, and MUST NOT give the value. Entries MUST be sorted by key. `config get` gives one entry, and an unknown key fails as the text does.

- **Acceptance**: A duration entry reads `"10m0s"`, and a boolean entry is a JSON boolean. `pairing.static_key` and `relays.R.api_key` each carry `set` and no value. `peers-broker config list --json` gives its entries in ascending `key` order, so `link.dial_timeout` comes before `pairing.static_key` although the configuration file writes `pairing` before `link`. `peers-broker config get broker.alias --json` gives one entry whose `key` is `broker.alias`, and `peers-broker config get unknown.key --json` exits 1 with the text's standard-error line and no document. Standard error and the exit code are the text's.
- **Status**: Implemented
- **E2E test**: `test/e2e/json_config_audit_test.go` `TestJSONOutputConfigAndAudit/ConfigListAndGet` (entries sorted by key, a duration in Go's form, a secret set with no value, and no secret text)

### REQ-broker-config-146

`peers-broker audit --json` MUST write one document whose `events` are the audit records in arrival order, oldest first, each giving `time`, `event`, and the non-empty members among `actor`, `account`, `peer`, an object with `alias` and `fingerprint`, `key`, `old_value` and `new_value`, each an object with `type` and either `value` or `set`, `count` and `detail`. `--limit` MUST apply as it does without `--json`, giving the newest events. A failure after the first event leaves a truncated document and exits 1 with its standard-error line.

- **Acceptance**: An audit log with several events gives them oldest first, each with its time and event, and the members it carries. `--limit 2` gives the newest two, oldest first of the two. `--limit x` exits 2 with the usual usage text. In a `peers_testenv` build with `PEERS_TEST_AUDIT_FAIL_AFTER=1` and at least two events, `peers-broker audit --json` leaves a document holding the first event and exits 1 with its standard-error line.
- **Status**: Implemented
- **E2E test**: `test/e2e/json_config_audit_test.go` `TestJSONOutputConfigAndAudit/ServiceAudit` (the document's events equal the text output's, oldest first, and `--limit 2` gives the newest two) and `test/e2e/json_config_audit_test.go` `TestJSONOutputConfigAndAudit/ServiceAuditTruncated` (a `PEERS_TEST_AUDIT_FAIL_AFTER=1` stream that fails after the first event leaves a document holding that event, truncated, and exits 1 with the text's standard-error line)

### REQ-broker-config-147

`peers relay list --json` MUST write one document giving `level`, `file` and `entries`. `file` is the path of the file that holds the entries. Each entry gives `name`, `address` (canonical, with its port), `register`, `trust_self_signed`, `api_key_set`, a boolean that gives no key, and, where the text prints an `ignored:` line for it, `obsolete_fields`, the key names that line reports. A file with no entry gives `"entries": []`. The exit codes MUST be those of the text.

- **Acceptance**: No key text from relays.yaml appears on standard output. A file with one entry gives one item of `entries` with its five members, and `file` names the relay entries file the entries came from. A file with no entry gives `"entries": []`. An entry `home` with an obsolete `fingerprint` carries `obsolete_fields` `["relays.home.fingerprint"]`, an entry without one carries none, and the key names equal the text's `ignored:` lines. Standard error and the exit code are the text's.
- **Status**: Implemented
- **E2E test**: `test/e2e/json_config_audit_test.go` `TestJSONOutputConfigAndAudit/ConfigRelayList` (with and without a running Broker, the canonical `:443` address, no key, and `obsolete_fields` equal to the text's `ignored:` keys)

### REQ-broker-config-154

The relay entries of a system or user Broker MUST be kept only in relays.yaml beside its configuration file (`~/.peers/relays.yaml` or `/etc/peers/relays.yaml`), in the `relays` mapping that `REQ-broker-config-072` describes. The configuration file MUST be no source of relay entries: peers writes no `relays` section into it, and its template has no `relays` section; a `relays` section left there is ignored as `REQ-broker-config-155` requires. A missing relays.yaml means no relay entries. A relays.yaml that peers creates MUST have the configuration file's owner, group and mode. Changing relay entries requires write permission on relays.yaml and reading them read permission. `peers uninstall --purge` MUST remove relays.yaml with the level's data.

- **Acceptance**: With relay R only in relays.yaml, the Broker starts and registers at R as before. With no relays.yaml and the configuration file of a mode other than the default, `peers relay add` creates relays.yaml with that file's owner, group and mode and leaves the configuration file unchanged. A relays.yaml that owns no entry gives no relay entry, and the configuration file's template has no `relays` section. `peers uninstall --purge` leaves no relays.yaml.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/relaysfile_test.go` `TestREQBrokerConfig154_RelaysFile`; `test/e2e/system/relays_file_test.go` `TestREQBrokerConfig154_SystemRelaysFile`; `test/e2e/system/uninstall_test.go` `TestUninstallREQBrokerConfig051UserLevel`, `TestUninstallREQBrokerConfig051SystemLevel`; `internal/config/template_test.go` `TestTemplateHasNoRelaysSection`

### REQ-broker-config-155

Nothing MUST move a `relays` section of the configuration file into relays.yaml. A Broker whose configuration file has a `relays` section MUST start, MUST neither use nor validate the section's entries, MUST leave the section in the file, and MUST write a warning naming relays.yaml in the run log and in `peers-broker status`. The relay entry commands (`REQ-broker-config-134`) MUST neither list nor change the section's entries. To move the entries by hand, the user creates relays.yaml beside the configuration file with that file's owner, group and mode, moves the `relays` section into it unchanged, and deletes the section from the configuration file; a running system or user Broker adopts both changes, and an embedded Broker reads them at its next start. The same holds for an embedded Broker's `P/config.yaml` and `P/relays.yaml`, with the warning in its log.

- **Acceptance**: A configuration file with a `relays` section whose entry differs from relays.yaml's: the Broker starts, the run log has the warning naming relays.yaml, `peers-broker status` states that the section is ignored and names relays.yaml, and the section's entry is neither registered, nor listed by `peers relay list`, nor given by `get_config`; the configuration file is unchanged byte for byte. Follow the hand-move steps: the Broker adopts relays.yaml's entries and the warning stops.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/relaysfile_test.go` `TestREQBrokerConfig155_SectionIgnored`

### REQ-broker-config-156

A change of relays.yaml while the Broker runs MUST be adopted as `REQ-broker-config-017` adopts a configuration file change, with one audit record per changed relay key, and an invalid file MUST keep every current entry.

- **Acceptance**: While the Broker runs, edit relays.yaml by hand and it adopts the change without a restart, writing one audit record per changed relay key. Replace it with an invalid file and the Broker keeps every current entry and logs the refusal.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/relaysfile_test.go` `TestREQBrokerConfig156_RelaysFileWatched`

### REQ-broker-config-157

`peers-broker install`, run again over an installed service, MUST keep the proxy variables an administrator put in a systemd drop-in directory or in a launchd plist's `EnvironmentVariables` dictionary, at both levels and on both platforms, so the Broker service and the relay service still see them after the reinstall. The installation MUST NOT touch a systemd drop-in directory, and MUST carry a plist's `EnvironmentVariables` into the rewritten plist. This requirement does not cover a variable written into the generated systemd unit file, which installation regenerates.

- **Acceptance**: On Linux, set `HTTPS_PROXY` in a drop-in and run `peers-broker install` again: `systemctl show -p Environment` still carries it, and the Broker still reaches its relay through the proxy. On macOS, set `HTTPS_PROXY` in a plist `EnvironmentVariables` dictionary, keeping `PEERS_RUN_LOG`, and run `peers-broker install` again: the plist still carries it.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/broker_config_157_158_test.go` `TestProxyVariablesKeptAcrossReinstallAndUpdate` (Linux system level: the drop-ins of the Broker service and of the relay service stay byte for byte, `systemctl show -p Environment` still carries `HTTPS_PROXY` and `NO_PROXY` for both, and the Broker still registers at its relay through the proxy after each reinstall); the Linux user level's drop-in and the macOS plists at both levels, for both the Broker and the relay, are covered by `TestInstallKeepsProxyEnvironment` in `internal/service/install_test.go`

### REQ-broker-config-158

`peers update` MUST keep the proxy variables an administrator put in a systemd drop-in directory or in a launchd plist's `EnvironmentVariables` dictionary, at both levels and on both platforms, so the Broker service and the relay service still see them after the update. The post-update rewrite MUST NOT touch a systemd drop-in directory, and MUST carry a plist's `EnvironmentVariables` into the rewritten plist. This requirement does not cover a variable written into the generated systemd unit file, which update regenerates.

- **Acceptance**: On Linux, set `HTTPS_PROXY` in a drop-in and run `peers update` to a new binary: `systemctl show -p Environment` still carries it, and the Broker still reaches its relay through the proxy. On macOS, set `HTTPS_PROXY` in a plist `EnvironmentVariables` dictionary, keeping `PEERS_RUN_LOG`, and run `peers update`: the plist still carries it.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/broker_config_157_158_test.go` `TestProxyVariablesKeptAcrossReinstallAndUpdate` (Linux system level: the drop-ins of the Broker service and of the relay service stay byte for byte, `systemctl show -p Environment` still carries `HTTPS_PROXY` and `NO_PROXY` for both, and the Broker still registers at its relay through the proxy after the update to the new binary); the Linux user level's drop-in and the macOS plists at both levels, for both the Broker and the relay, are covered by `TestRewriteDefinitionsKeepsProxyEnvironment` and `TestRewriteDefinitionsCoversBothKinds` in `internal/service/postupdate_test.go`

### REQ-broker-config-159

An embedded Broker MUST take its proxy variables from the environment of the MCP server process, which inherits the session's environment.

- **Acceptance**: An embedded Broker started with `HTTPS_PROXY` in the session's environment reaches its relay through the proxy.
- **Status**: Implemented
- **E2E test**: `test/e2e/embedded_broker_test.go` `TestEmbeddedBroker` (the `REQ-broker-config-159 reaches the relay through HTTPS_PROXY` subtest: the relay is unreachable directly, the proxy sees the CONNECT, and the embedded Broker registers)

### REQ-broker-config-160

When the `codex` command is found for the account the install script registers the MCP server for, the install script MUST register the MCP server in Codex CLI with `--agent-type codex` (`REQ-agent-messaging-123`) for that account when that account has no Codex MCP server registration of peers, on a first run and on a rerun.

- **Acceptance**: With a `codex` command on the account's `PATH`, complete a user installation and a system installation with the install script: in each case `codex mcp get peer` for the account that ran the installation (for a system installation, the account that ran sudo) shows the installed binary's path followed by `mcp --agent-type codex`. Remove that registration with `codex mcp remove peer` and run the install script again: it appears again in the same form. Run the script once more: the registration appears once and is unchanged. Without a `codex` command, the install script completes and prints that Codex CLI was not found. With `--no-mcp`, no agent program's registration is made.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/install_script_test.go` `TestREQBrokerConfig160_UserInstallRegistersCodex`, `TestREQBrokerConfig160_SystemInstallRegistersCodex`

### REQ-broker-config-161

`peers uninstall` MUST remove the uninstalling account's Codex CLI MCP server registration of peers when it runs the binary being removed with `mcp --agent-type codex`.

- **Acceptance**: After an installation that registered peers in Codex CLI, `peers uninstall`: `codex mcp get peer` reports no server named `peer`. A `peer` registration in Codex CLI that runs another program is left unchanged.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/uninstall_test.go` `TestUninstallREQBrokerConfig161UserLevel`, `TestUninstallREQBrokerConfig161SystemLevel`, `cmd/peers/uninstall_mcp_test.go` `TestRemoveCodexRegistrationRemovesMatchingCommand`, `TestRemoveCodexRegistrationLeavesAnotherCommand`, `TestRemoveCodexRegistrationWithoutRegistration`, `cmd/peers/uninstall_cmd_test.go` `TestUninstallPrintsTheCodexRegistrationOutcome`, `TestUninstallStopsWhenTheCodexRegistrationFails`

### REQ-broker-config-162

When the `opencode` command is found for the account the install script registers the MCP server for, the install script MUST read that account's global opencode configuration file and, when the file holds no MCP server named `peer`, register the MCP server in it with `opencode mcp add --global` under the name `peer` with `--agent-type opencode` (`REQ-agent-messaging-139`); it MUST leave an existing `peer` entry unchanged, noting when its command differs from the one it would register, and MUST run nothing and print that command when the file has comments, cannot be read or is not valid JSON. The install script's output MUST state that new opencode sessions get peers without restarting the background service.

- **Acceptance**: With an `opencode` command on the account's `PATH` and no global opencode configuration, complete a user installation and a system installation with the install script: in each case the global opencode configuration of the account that ran the installation (for a system installation, the account that ran sudo) holds `mcp.servers.peer` of type `local` whose command is the installed binary's path followed by `mcp`, `--agent-type` and `opencode`, and the install output states that new opencode sessions get peers without restarting the background service. Run the script again with the entry in place: the file is unchanged. Change the entry's command and run the script again: the entry is left unchanged and the output notes the difference. Add a comment to the file and run the script again: nothing is run and the output prints the `opencode mcp add --global` command. Without an `opencode` command, the install script completes and prints that opencode was not found. With `--no-mcp`, no agent program's registration is made.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/install_script_test.go` `TestREQBrokerConfig162_UserInstallRegistersOpencode`, `TestREQBrokerConfig162_SystemInstallRegistersOpencode`, `TestREQBrokerConfig162_NoMCPMakesNoRegistration`, `TestREQBrokerConfig162_WithoutOpencode`

### REQ-broker-config-163

`peers uninstall` MUST remove the MCP server named `peer` from the uninstalling account's global opencode configuration when that server runs the binary being removed with `mcp --agent-type opencode`, keeping the other members, their order and the file's mode, and MUST print manual steps instead when the file has comments.

- **Acceptance**: After an installation that registered peers in opencode, `peers uninstall`: the global opencode configuration holds no MCP server named `peer`, every other member is present in its original order, and the file has its previous mode. A `peer` server in that configuration that runs another program is left unchanged. After an installation into a configuration with comments that holds the `peer` entry, `peers uninstall`: the file is unchanged and the command prints manual steps to remove the `peer` entry.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/uninstall_test.go` `TestUninstallREQBrokerConfig163Opencode`

### REQ-broker-config-164

A Broker MUST accept `broker.session_scan_interval`, the interval at which the MCP adapter of the Claude Code agent type rereads its session registry record (`REQ-agent-messaging-150`), as a duration from `5s` to `1h`, defaulting to `30s`, MUST refuse any other value, and MUST give the value in force to an adapter each time one of its registrations completes, so that a change applies to the registrations completed after it.

- **Acceptance**: With the Broker running and the key unset, register an SDK agent: the agent's state carries a scan interval of 30 seconds. Set `broker.session_scan_interval` to `5s` through `set_config`: an SDK agent whose registration completes afterwards carries a scan interval of 5 seconds, and the agent registered before still carries 30 seconds. Setting `4s` or `2h` is refused.
- **Status**: Implemented
- **E2E test**: `test/conformance/session_bound_test.go` `TestConformanceSession`

### REQ-broker-config-165

A Broker MUST keep what it records while it runs, other than its configuration file, its relay entries file, its identity key and certificate and its peer relationships, in the `state` subdirectory of its data directory: `<dir>/state` for an embedded Broker with persistence directory `<dir>`, `~/.peers/state` for a user Broker and `/var/lib/peers/state` for a system Broker, which runs as root, except that a system Broker keeps its audit log in `/var/log/peers`.

- **Acceptance**: Run a user Broker, an embedded Broker with persistence directory P and, in a container, a system Broker; on each, pair with a peer, register an agent, change the alias, exchange messages and stop. Of the files each Broker created or changed during the run, those outside the state directory are only `config.yaml`, `relays.yaml`, `identity.key`, `identity.crt` and `peers.json`, the system Broker's audit log excepted; the audit records are in `~/.peers/state/audit.log`, `P/state/audit.log` and `/var/log/peers/audit.log`; the embedded Broker's holder record is `P/state/lock`, and the user and system Brokers write no lock in their data directories.
- **Status**: Implemented
- **E2E test**: `test/e2e/persist_dir_state_test.go` `TestPersistDirStateDirectory/REQ-broker-config-165 embedded Broker keeps state in P/state`; `test/e2e/state_directory_levels_test.go` `TestStateDirectoryUserLevel/REQ-broker-config-165 user Broker keeps state in ~/.peers/state`; `test/e2e/system/state_directory_test.go` `TestStateDirectorySystemLevel/REQ-broker-config-165 system Broker keeps state in /var/lib/peers/state`

### REQ-broker-config-166

A Broker MUST change its configuration file, its relay entries file and the files of its data directory outside the state directory only through a management operation, initialising a persistence directory, pairing, adding a peer from its broker card, unpairing, changing configuration or changing relay entries, or by generating its identity key and certificate when it starts on a data directory that holds neither, or its certificate when the directory holds only the key.

- **Acceptance**: Persistence directory P is paired with Broker B and its `P/state` is empty; record the content of every file in P outside `P/state`. Start a session with P and the `--relay` options P's entries were stored from, exchange messages with an agent on B, change B's alias and B's advertised address list while linked, restart B so that the link drops and returns, and end the session. Do the same again with `P/state` replaced by an empty directory. After both runs every recorded file is unchanged byte for byte and no file outside `P/state` was added or removed, and `git status` in a repository holding P reports no change. A user Broker through the same events leaves `~/.peers/config.yaml`, `relays.yaml`, `identity.key`, `identity.crt` and `peers.json` unchanged, while `set_config`, `peers broker add` and `disconnect_broker` each change the file they act on.
- **Status**: Implemented
- **E2E test**: `test/e2e/persist_dir_state_test.go` `TestPersistDirStateDirectory/REQ-broker-config-166 configuration and data unchanged by a run`; `test/e2e/persist_dir_state_test.go` `TestPersistDirStateDirectory/REQ-broker-config-166 user Broker files change only by management`

### REQ-broker-config-167

A Broker whose state directory is missing or empty at start MUST create it, start with the fingerprint, alias, configuration, relay addresses, peers and roles it had, establish without a pairing key its links with the peers for which it is the dialer and an address recorded with the relationship still reaches the peer, and accept without a pairing key the links the peers for which it is the acceptor open to it; a Broker whose state directory is removed while it runs MUST create it again at its next write there and go on running.

- **Acceptance**: Persistence directory P is set to register at relay R, is the dialer of Broker B, recorded with B's relay address at R, and the acceptor of Broker C through R. Start a session with P and an empty `P/state`, exchange messages with agents on B and C, and end it; within one minute, start again with `P/state` removed. Both runs report the same fingerprint, alias and configuration and the same relay address at R, list B and C with the same roles, and establish both links without a pairing key; B and C list the embedded Broker under the same fingerprint as one peer that is not ephemeral, and their agents exchange messages with its agent. During the second run remove `P/state` and call `set_config` to change the alias: the call succeeds, `P/state` exists again with mode `0700`, it holds `audit.log` with the record of that change, and the links with B and C stay connected. A user Broker started after `~/.peers/state` is removed keeps its fingerprint, alias, peers and roles and re-establishes its links the same way. A user Broker D that is the dialer of E, paired at E's direct address A1, learned E's later address A2 from E's `Hello`, and lost its state directory while E moved from A1 to A2 lists E with its role and makes its attempts to A1 only; after `peers broker add` of E's fresh card with `--role dialer` on D, the link is established without a pairing key.
- **Status**: Implemented
- **E2E test**: `test/e2e/persist_dir_state_test.go` `TestPersistDirStateDirectory/REQ-broker-config-167 empty and removed state directory`; `test/e2e/persist_dir_state_test.go` `TestPersistDirStateDirectory/REQ-broker-config-167 user Broker state directory removed`; `test/e2e/persist_dir_state_test.go` `TestPersistDirStateDirectory/REQ-broker-config-167 dialer without observed addresses`; `test/e2e/state_directory_levels_test.go` `TestStateDirectoryUserLevel/REQ-broker-config-167 user Broker state directory removed while running`

### REQ-broker-config-168

At start, a Broker MUST set to mode `0700` its data directory and state directory, and to mode `0600` the files it keeps in them and the configuration and relay entries files that lie in its data directory, when they belong to the account running it and grant the group or others any permission, writing a warning that names each path it changed. The paths this repair covers do not include `/etc/peers` and its files, whose group and mode a system Broker, which runs as root, keeps as configured.

- **Acceptance**: Clone a repository holding an initialised persistence directory P, so that its directories have mode `0755` and its files `0644`, and start a session with P: the Broker starts and registers, P and `P/state` have mode `0700`, every file the Broker keeps there has `0600`, the run log has one warning per changed path giving its old and new mode, `git status` reports no change, and P's `.git` directory and an untracked file `README` keep their modes. Set `~/.peers` to `0755` and `~/.peers/identity.key` to `0644` and start a user Broker: it starts and both are repaired, each with a warning. A system Broker started in a container with `/etc/peers/config.yaml` owned by root with the admin group and mode `0660` leaves both unchanged.
- **Status**: Implemented
- **E2E test**: `test/e2e/persist_dir_state_test.go` `TestPersistDirStateDirectory/REQ-broker-config-168 checked-out directory repaired`; `test/e2e/state_directory_levels_test.go` `TestStateDirectoryUserLevel/REQ-broker-config-168 user directory repaired`; `test/e2e/system/state_directory_test.go` `TestStateDirectorySystemLevel/REQ-broker-config-168 system configuration kept`

### REQ-broker-config-169

A Broker MUST NOT start its service when its data directory, its state directory or a file it keeps in them is a symbolic link, is not a directory or a regular file as expected, or belongs to an account other than the one running it, or when its state directory is missing and cannot be created; the error MUST name the path and what to do. An embedded Broker's startup then fails; a system or user Broker exits, or with `--allow-degraded` runs diagnostics only, as `REQ-broker-config-057` and `REQ-broker-config-059` specify for an unavailable data directory.

- **Acceptance**: Make in turn `P/state` a symbolic link to a directory of the account, `P/state` a regular file, `P/peers.json` a symbolic link to a file of the account, and `P/identity.key` a file owned by another account that the test image provides: each time, every tool call of a session started with P returns an error naming that path and saying to move it aside or remove it, that path is left as it is, and no file in P outside `P/state` is added, removed or changed. A user Broker whose `~/.peers/state` is a symbolic link exits with an error naming the path; started with `--allow-degraded`, it runs diagnostics only, `peers-broker status` gives the path and the fix, and a session's tool calls return `broker_degraded` with that reason.
- **Status**: Implemented
- **E2E test**: `test/e2e/persist_dir_state_test.go` `TestPersistDirStateDirectory/REQ-broker-config-169 unusable state and data files refused`; `test/e2e/state_directory_levels_test.go` `TestStateDirectoryUserLevel/REQ-broker-config-169 user state directory refused`

### REQ-broker-config-170

A relay entry of a system, user or embedded Broker MUST be able to give, in place of a relay API key, the name of an environment variable of the Broker's process that holds the key, and the Broker MUST then authenticate to that relay with the variable's value.

- **Acceptance**: A user Broker started with `PEERS_KEY_HOME` holding a valid relay API key and a relays.yaml entry home that names `PEERS_KEY_HOME` registers at home; relays.yaml does not contain the key; `get_config` gives the variable's name and shows the key as set. An embedded Broker whose stored entry names `CI_RELAY_KEY` registers when that variable is set.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/keyenv_test.go` `TestREQBrokerConfig170_RelayKeyByEnvironment`; `test/e2e/embedded_broker_test.go` `TestEmbeddedBroker/REQ-broker-config-170 stored entry naming CI_RELAY_KEY registers`

### REQ-broker-config-171

A Broker MUST NOT start with a relay entry that gives both a relay API key and an environment variable, that names a variable whose name is not an ASCII letter or `_` followed by at most 127 ASCII letters, digits or `_` or has the form of a relay API key, or that names a variable that is unset, empty or not of the form of a relay API key, and MUST NOT adopt such an entry when its relays.yaml changes while it runs; its error MUST name the entry, MUST name the variable unless its name has the form of a relay API key, and MUST NOT contain the variable's value or a name of that form.

- **Acceptance**: Start a user Broker whose entry home names `PEERS_KEY_HOME` with the variable unset, then set to an empty string, then to a malformed value: each start fails with an error naming `home` and `PEERS_KEY_HOME` that does not contain the value. An entry that gives both `api_key` and `api_key_env`, and one whose `api_key_env` is `PEERS-KEY` or 129 characters long, each make the start fail naming the entry. Start a session with persistence directory P whose entry r names `PEERS_RELAY_API_KEY_R` without that variable: every tool call that needs the Broker returns an error naming r and `PEERS_RELAY_API_KEY_R`. While a user Broker runs, change relays.yaml so that an entry names an unset variable: the Broker keeps every current entry and logs the refusal, as `REQ-broker-config-156` specifies for an invalid file. An entry whose `api_key_env` has the form of a relay API key makes the start fail with an error naming the entry that does not contain that name, and `peers relay add r --address <R> --key-env <a name of that form>` exits with status 2, writes nothing and prints no part of the name.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/keyenv_test.go` `TestREQBrokerConfig171_RelayKeyVariableRefusals`; `test/e2e/embedded_broker_test.go` `TestEmbeddedBroker/REQ-broker-config-171 stored entry variable error reaches tool calls`

### REQ-broker-config-172

`peers relay add` and `peers relay change` MUST accept `--key-env <variable>` in place of a key file, writing the entry with the variable's name and neither reading nor writing a key, and `peers relay list` MUST show for such an entry the variable's name in place of whether a key is set.

- **Acceptance**: With `PEERS_KEY_HOME` in a running user Broker's environment, `peers relay add home --address <R> --key-env PEERS_KEY_HOME` writes an entry naming `PEERS_KEY_HOME`, and the Broker adopts it and registers at R; `peers relay list` shows `env:PEERS_KEY_HOME` for it. `--key-env` together with `--key-file` is a usage error that writes nothing. `peers relay change home --key-file <path>` replaces the variable with the key from the file, and `peers relay change home --key-env PEERS_KEY_HOME` replaces the key with the variable.
- **Status**: Implemented
- **E2E test**: `test/e2e/relayreg/keyenv_test.go` `TestREQBrokerConfig172_RelayKeyEnvCommands`

### REQ-broker-config-173

A Broker started on a data directory whose `peers.json` an earlier release wrote MUST keep every peer with its role, reading for a peer on which it is the dialer only the address it paired at, MUST establish without a pairing key its links with the peers for which it is the dialer and that address still reaches the peer, and MUST accept without a pairing key the links the peers for which it is the acceptor open to it.

- **Acceptance**: Under the release tagged `v0.16.1`, A is the dialer of B and the acceptor of C, and C keeps running. Stop A and, within one minute, start the Broker under test on A's data directory: A lists B and C with their roles, both links are established with no user action and no pairing key, and A's `peers.json` is unchanged until a management operation. Under `v0.16.1`, A is also the dialer of D, paired at D's address A1, and holds D's later address A2 that D told after pairing; D moves from A1 to A2 and A is upgraded: A lists D with its role and makes its attempts to A1 only, and after A pairs again with a pairing key D generates, the link is established.
- **Status**: Implemented
- **E2E test**: `test/e2e/peers_file_upgrade_test.go` `TestREQBrokerConfig173_EarlierPeersFile`

### REQ-broker-config-174

A Broker started on a data directory that holds a state file an earlier release kept there, `directory.json`, `name-owners.json` or, at the user level and in a persistence directory, `audit.log` and its rotated generations, and in a persistence directory `lock`, MUST start without reading it, leave it in place and write a warning naming it; its name-owner table then starts empty, so that the first account whose agent registers a name owns it from then on, until the name is released as `REQ-agent-messaging-049` specifies.

- **Acceptance**: Start a user Broker and an embedded Broker on data directories a `v0.16.1` Broker used: each starts, its run log has one warning per such file naming the file and the state directory, the files are unchanged, and new audit records go to the state directory. On a system Broker under `v0.16.1`, account U1's agent registers the name `builder` and disconnects; upgrade the system Broker and have account U2's agent register `builder` first: U2's agent is listed as `builder` with no disambiguator, and U1's agent registering afterwards gets one.
- **Status**: Implemented
- **E2E test**: `test/e2e/persist_dir_state_test.go` `TestPersistDirStateDirectory/REQ-broker-config-174 directory of an earlier release`; `test/e2e/state_directory_levels_test.go` `TestStateDirectoryUserLevel/REQ-broker-config-174 user Broker on an earlier release's data`; `test/e2e/system/state_directory_test.go` `TestStateDirectorySystemLevel/REQ-broker-config-174 system name ownership starts empty`

### REQ-broker-config-175

Adding a peer from its broker card MUST be written to the audit log, recording the card's fingerprint and alias, this side's role, the time and the account that ran the command.

- **Acceptance**: `peers broker add <card> --role acceptor` on a user Broker, and `peers broker add <card> --role dialer --dir P`: `peers-broker audit` on the user Broker, and `P/state/audit.log`, each gain one record of the addition naming the card's fingerprint and alias, the role and the account; neither record contains the card text.
- **Status**: Implemented
- **E2E test**: `test/e2e/persist_dir_cards_test.go` `TestPersistDirCardExchange/REQ-broker-config-175 addition audited`

### REQ-broker-config-176

On a system or user Broker, adding a peer from its broker card MUST require write permission on the Broker's configuration file, as `REQ-broker-config-021` requires for pairing, and without it MUST return insufficient permission and change no peer.

- **Acceptance**: On a system Broker, an account without write permission on the configuration file runs `peers broker add <card> --role acceptor`: it fails with insufficient permission, and the Broker's peers are unchanged; after the administrator grants that account's group write permission on the configuration file, the same command succeeds.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/card_permission_test.go` `TestREQBrokerConfig176_AddPeerNeedsConfigWritePermission`

### REQ-broker-config-177

On a system or user Broker, exporting its broker card MUST require read permission on the Broker's configuration file, as `REQ-broker-config-022` requires for reading configuration, and without it MUST return insufficient permission and no card.

- **Acceptance**: On a system Broker, an account without read permission on the configuration file runs `peers broker card`: it fails with insufficient permission and prints no card; an account with read permission gets the card.
- **Status**: Implemented
- **E2E test**: `test/e2e/system/card_permission_test.go` `TestREQBrokerConfig177_ExportCardNeedsConfigReadPermission`

### REQ-broker-config-178

The time for which a dialer keeps trying to establish a link before it stops (`REQ-broker-pairing-080`) MUST be configurable as `link.redial_for`, with a default of 10 minutes.

- **Acceptance**: On a Broker with the default configuration, `get_config` and `peers-broker config get` read `link.redial_for` as 10 minutes. On dialer B set `link.reconnect_grace` to 20 seconds and `link.reconnect_max` to 10 seconds, set `link.redial_for` to 40 seconds through `set_config`, and stop acceptor A's Broker: B's attempts to A follow one another within 2 seconds during the first 20 seconds after the link went down, none starts later than 40 seconds plus `link.dial_timeout` after it, and none in the 60 seconds after that. Set `link.redial_for` to 60 seconds by editing B's configuration file, without restarting B, start A, wait for the link, and stop A's Broker again: none of B's attempts starts later than 60 seconds plus `link.dial_timeout` after the link went down, and one starts later than 45 seconds after it.
- **Status**: Implemented
- **E2E test**: `test/e2e/link_redial_window_test.go` `TestLinkRedialForKey`

### REQ-broker-config-179

A Broker MUST refuse a value of `link.redial_for` less than `link.reconnect_grace`, and a value of `link.reconnect_grace` greater than `link.redial_for`, keeping both keys' earlier values.

- **Acceptance**: With `link.reconnect_grace` at its default of 2 minutes, setting `link.redial_for` to 1 minute through `set_config` and through `peers-broker config set` fails with an error naming both keys, and `get_config` reads both unchanged; setting `link.reconnect_grace` to 11 minutes with `link.redial_for` at its default fails the same way. Editing the running Broker's configuration file to `link.redial_for: 1m` is not adopted: `get_config` reads 10 minutes, and a dialer whose acceptor is stopped still starts an attempt later than 1 minute plus `link.dial_timeout` after the link went down.
- **Status**: Implemented
- **E2E test**: `test/e2e/link_redial_window_test.go` `TestLinkRedialForKeyConstraint`

## Data Requirements

A Broker's configuration and audit log are stored on the local disk, and who can read and who can change them is decided by their file permissions. A user Broker's configuration file and audit log belong to the account running it, and only that account can read and write them. A system Broker's configuration file by default can be read and written only by root and the admin group. The audit log is append-only and no record is rewritten; the system removes records only by dropping the oldest rotated generation beyond `log.audit_keep`, so `log.audit_keep: 2` leaves `audit.log`, `audit.log.1` and `audit.log.2` (`REQ-broker-config-138`), or by an uninstallation that removes the data. A relay API key is stored in the Broker's relays.yaml, beside the configuration file and with the configuration file's owner, group and mode, and any account that can read relays.yaml can read it, unless the relay entry names the environment variable that holds it: relays.yaml then holds only the variable's name, and the key is in the environment of the Broker's process (`REQ-broker-config-170`). An embedded Broker without a persistence directory keeps its configuration and relay entries, relay API keys included, only in memory and writes its audit records to its run log; one with a persistence directory keeps its configuration and relay entries there, each relay entry naming the variable that holds its relay API key (`REQ-embedded-broker-031`), and its audit log in the state directory, readable only by the account running the session (`REQ-embedded-broker-010`, `REQ-embedded-broker-015`). An embedded Broker decides no permission by these files (`REQ-embedded-broker-009`).

A Broker's files are of three kinds (`REQ-broker-config-165`). Configuration is the configuration file and relays.yaml. Data is the identity key and certificate and the peer relationships, in the data directory. State is everything else the Broker records while it runs, in the `state` subdirectory of the data directory, except the system Broker's audit log, which stays in `/var/log/peers`. Configuration and data change only through a management operation, or when a Broker generates its missing identity, or only its missing certificate, at start (`REQ-broker-config-166`). The state directory may be lost: the Broker then keeps its identity, configuration, relay addresses, peers and roles (`REQ-broker-config-167`), and loses the aliases and addresses it learned from peers until it learns them again, so that it shows a peer under the alias recorded when the peer was paired or added from its card (`REQ-broker-pairing-096`) and a dialer reaches a peer only at the addresses recorded then, the directory records until it receives them again, the name-owner table, which starts empty so that the first account whose agent registers a name owns it from then on (`REQ-agent-messaging-049`), and the audit records. For `REQ-broker-config-057` and `REQ-broker-config-059`, a state directory that cannot be used is an unavailable data directory (`REQ-broker-config-169`).

A Broker upgraded from a release that kept every file in the data directory moves no file. It reads of an earlier `peers.json` only each peer's fingerprint, public key, role, pairing time and pairing address, so a dialer whose pairing address no longer reaches the peer must add the peer's current card or pair again (`REQ-broker-config-173`), and it reads none of the state files left in the data directory, so its name-owner table starts empty (`REQ-broker-config-174`).

An account's peers data directory is `~/.peers` in that account's home directory. It holds the data of that account's user-level peers services and, under `~/.peers/chat/`, its chat sessions, whether or not the account has a user-level installation.

Each Broker instance has its own configuration and audit records, and several Brokers on the same host share neither. The relay service of a level has its own configuration file, users and keys file and data directory, apart from the Broker's (`REQ-broker-config-090`); the admin group grants no permission on the relay's files (`REQ-relay-062`). A system or user Broker's offline state is saved in the configuration file, and an embedded Broker's as `REQ-embedded-broker-022` specifies; what data uninstallation removes is specified by `REQ-broker-config-051` through `REQ-broker-config-054`, `REQ-broker-config-092`, `REQ-broker-config-093`, `REQ-broker-config-125`, `REQ-broker-config-127` and `REQ-broker-config-128`.

## External Interface Requirements

- Claude Code: whether a tool call needs user confirmation is decided by Claude Code according to the session's permission settings.
- Operating system: which account the caller belongs to and what permission that account has on the configuration file is decided by what the operating system reports, not by the caller's statement. A system Broker is started by macOS's or Linux's system service management mechanism, and a user Broker, when installed as a service, is started by the user service management mechanism.

## Constraints

- The default configuration listens on port 17443 on every local address; 17443 is only a value in the default configuration, and the system gives this port no special treatment.
- When a second Broker on the same host starts with the default configuration, the listen address is already occupied: on a fresh or reinstall, the precheck finds the address occupied by another process, and the installation fails and registers no service (`REQ-broker-config-103`); when starting an already-installed service afterward, the service enters local only degraded run, and starting in the foreground fails to start. Degraded run provides only local functions, and the user or administrator must specify another address or port for it.

## Assumptions and Dependencies

- The system identifies the account the calling process belongs to, not a person and not a model. Any process under an account can call the Broker with that account's permissions.
- When an account has write permission on the configuration file and has added the tools that modify configuration, generate pairing keys or initiate pairing to Claude Code's auto-approval list, these operations have no confirmation any more. The audit log is the evidence afterward.
- The model in a session can, with the file access permission its session has, directly read and write the configuration file and audit log the account is permitted to access. The system does not guard against this path; Claude Code's permission confirmation for file operations covers it.
- Generating pairing keys, initiating pairing and unpairing do not write to the configuration file, and they likewise require write permission on the configuration file.
- `peers update` rewrites the service definitions of the level it updates (`REQ-update-009`), and rerunning the install script rewrites the definition of the Broker service, the service it installs. Replacing the binary by any other means leaves the service definitions as they were written. A service definition that starts a peers service with a parameter that selects the level is not supported by `peers-broker run` (`REQ-broker-config-097`); rerunning the install script, under sudo for a system-level installation, rewrites it.
- A relay service serves only with `relay.address` set; without it the relay runs, serves nothing and states the item to set (`REQ-relay-060`). Every acceptance in this document in which a relay service serves has it set.
- The system-level relay runs as the relay account, which the relay's level follows from: the relay account is the system level of the relay, and every account other than root and the relay account is its own user level (`REQ-broker-config-119`).
- The address of the default route's interface cannot be reached from outside a network that translates addresses; this case needs an advertised address containing a host configured, added advertised addresses, or a relay at which the Broker keeps a relay registration.
- An account that can write the Broker's configuration file can modify `broker.offline`, equivalent to running the online and offline commands.
- An agent that runs terminal commands through its own shell can run `peers relay add` and `change`; whether it may is decided by the permissions of that shell, not by peers.
