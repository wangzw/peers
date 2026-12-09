# Keep a post-update contract between the old and new binaries

## Context

A service definition holds the command and arguments that start a [peers service](../glossary.md), and their format changes across versions. `peers update` is run by the old binary, which knows only its own format; writing the definitions in that format after replacing the binary would put the old startup method back, and the new version's would never take effect.

The update must leave every installed definition of the level in the format the new version requires, also for a service that is stopped and keeps stopped (`REQ-update-009`). It must know whether that rewrite succeeded before it restarts anything, so that a failure can restore the old binary and the old definitions (`REQ-update-011`). Both kinds of service at the level, the Broker service and the relay service, are rewritten together.

The release being replaced restarts every service it found running once the step has run and waits for each to report the new version, reading a relay's report at the path that release knows, and its rollback restores the binary and the definitions and nothing else. A relay of a release with relay protocol version 1 has a configuration without `relay.address`, which the new release's relay needs before it serves; at the system level its definition runs it as root, while the new release's definition runs it as the relay account, which only installing the relay service creates.

## Options Considered

### The old binary rewrites the definitions

The running old binary writes the definitions before or after replacing the binary.

**Rejected**: it knows only the old format, so after a format change it writes the old format back.

### The new binary rewrites its own definition when the service starts

The new binary, once the service manager starts it, rewrites the definition it was started from.

**Rejected**: a stopped service is never started by an update, so its definition would stay in the old format, and the next start would run the new binary with an old start command it may refuse. A manually started process would reach the same logic, and a failure would come after the restart, when the caller can no longer roll back cleanly.

### The old binary runs `peers service install` of the new binary

After replacing the binary, the update runs the new binary's install command for each installed kind.

**Rejected**: the install command is a user-facing command whose flags change across releases, so the old binary would have to know the new command line, which is what the contract avoids. Installing also generates configuration files, provides the admin group, prechecks the listen address and starts the service, so it would start a stopped service and change state an update must not touch.

### The new binary stops and disables a relay that cannot serve the new protocol

The step stops and disables a relay whose configuration lacks `relay.address`, so that the caller does not restart it.

**Rejected**: the release being replaced restarts every service it recorded as running and rolls back when one does not report, and the rollback restores neither the enabled state nor anything else the step changed, so the update always ends in a rollback.

### The new binary migrates such a relay to the new definition and account

The step rewrites the relay's definition in the new format and creates the relay account it needs.

**Rejected**: at the system level the new definition needs the relay account, which the step would have to create, and the relay could not serve without `relay.address` anyway; creating the account belongs to installation, which the operator runs once the configuration is set.

### The old binary runs a fixed hidden subcommand of the new binary

After replacing the binary and before restarting anything, the old binary runs a hidden subcommand of the new binary. The new binary rewrites every installed definition of the level in its own format and has the service manager reread them where that does not start a service.

**Adopted**; see Decision.

## Decision

Adopt the division in which the old binary invokes and the new binary owns the format. The invocation is `<new binary> internal post-update`, with no argument and argv[0] fixed to `peers`, so the client tree runs: the step acts on the level of the account that runs it ([ADR-level-from-account](adr-level-from-account.md)). It first ensures the `peers-broker` and `peers-relay` links exist beside the binary ([ADR-program-names](adr-program-names.md)), then rewrites in place the definition of each service installed at that level, never creates or deletes one, and starts each service through its link. While the level's relay configuration does not set `relay.address`, it rewrites only the relay definition's start command and leaves the rest of that definition, its files and its owners and directories as they are: such a relay, restarted by the caller, holds without serving and says what its operator must do (`REQ-update-042`). It keeps what the user added outside the generated content (systemd drop-ins, a plist's `EnvironmentVariables`), reloads systemd on Linux and calls no `launchctl` on macOS ([ADR-launchd-definition-loaded-on-restart](adr-launchd-definition-loaded-on-restart.md)). It starts, stops, restarts, enables and disables nothing and creates no account; it reads the level's relay configuration only to learn whether `relay.address` is set. On failure it restores every definition it rewrote and exits 1.

The name, the absence of required arguments and the exit codes are a contract between consecutive releases. A later release may add only optional options, written `--name=value`; the step ignores option names it does not know, except `--system` and `--user`, which would select a level and are usage errors with or without a value, and a positional argument is a usage error. Exit status 2 is reserved for a binary that has no such subcommand, which cobra's unknown-command path produces; the caller then treats the update as needing no post-update step. Exit status 2 whose standard error carries a Go runtime panic is not an absent step: it is a failure of the step and rolls the update back.

## Consequences

The definition format can change between releases, and the release being replaced can still bring every installed definition of the level into the new format, including those of stopped services.

**Costs accepted:**

- Every release must implement this hidden subcommand with this name and these exit codes.
- A caller that passes arguments the step does not accept, such as `--system`, `--user` or a level written as `--level system`, fails the step and rolls the update back; such a release reaches this one only through the install script, which rewrites the definitions.
- Each update adds one process start and, on Linux, one service manager reload, both inside the step's time limit.
- The step creates the program-name links before it rewrites definitions, so a link it cannot create fails the update and rolls it back.
- When the step fails, the whole update fails and the binary is rolled back, even if the new binary itself would run.
- A relay of a release with relay protocol version 1 keeps its old definition, except its start command, through the update and serves nothing until its operator sets `relay.address` and installs the relay service again.
- An account can run the subcommand directly to rewrite the definitions of its own level, with the same effect as reinstalling them without restarting.

## Invalidation Conditions

The service definitions are no longer generated by the binary, or peers is installed and upgraded by a system package manager that owns the definitions.
