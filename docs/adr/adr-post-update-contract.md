# Keep a post-update contract between the old and new binaries

## Context

A service definition holds the command and arguments that start a [peers service](../glossary.md), and their format changes across versions. `peers update` is run by the old binary, which knows only its own format; writing the definitions in that format after replacing the binary would put the old startup method back, and the new version's would never take effect.

The update must leave every installed definition of the level in the format the new version requires, also for a service that is stopped and keeps stopped (`REQ-update-009`). It must know whether that rewrite succeeded before it restarts anything, so that a failure can restore the old binary and the old definitions (`REQ-update-011`). Both kinds of service at the level, the Broker service and the relay service, are rewritten together.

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

### The old binary runs a fixed hidden subcommand of the new binary

After replacing the binary and before restarting anything, the old binary runs a hidden subcommand of the new binary. The new binary rewrites every installed definition of the level in its own format and has the service manager reread them where that does not start a service.

**Adopted**; see Decision.

## Decision

Adopt the division in which the old binary invokes and the new binary owns the format. The invocation is `<new binary> internal post-update`, with no argument: the step acts on the level of the account that runs it ([ADR-level-from-account](adr-level-from-account.md)). It rewrites in place the definition of each service installed at that level, never creates or deletes one, keeps what the user added outside the generated content (systemd drop-ins, a plist's `EnvironmentVariables`), reloads systemd on Linux and calls no `launchctl` on macOS ([ADR-launchd-definition-loaded-on-restart](adr-launchd-definition-loaded-on-restart.md)). It starts, stops and restarts nothing. On failure it restores every definition it rewrote and exits 1.

The name, the absence of required arguments and the exit codes are a contract between consecutive releases. A later release may add only optional options, written `--name=value`; the step ignores option names it does not know, except `--system` and `--user`, which would select a level and are usage errors with or without a value, and a positional argument is a usage error. Exit status 2 is reserved for a binary that has no such subcommand, which cobra's unknown-command path produces; the caller then treats the update as needing no post-update step. Exit status 2 whose standard error carries a Go runtime panic is not an absent step: it is a failure of the step and rolls the update back.

## Consequences

The definition format can change between releases, and the release being replaced can still bring every installed definition of the level into the new format, including those of stopped services.

**Costs accepted:**

- Every release must implement this hidden subcommand with this name and these exit codes.
- A caller that passes arguments the step does not accept, such as `--system`, `--user` or a level written as `--level system`, fails the step and rolls the update back; such a release reaches this one only through the install script, which rewrites the definitions.
- Each update adds one process start and, on Linux, one service manager reload, both inside the step's time limit.
- When the step fails, the whole update fails and the binary is rolled back, even if the new binary itself would run.
- An account can run the subcommand directly to rewrite the definitions of its own level, with the same effect as reinstalling them without restarting.

## Invalidation Conditions

The service definitions are no longer generated by the binary, or peers is installed and upgraded by a system package manager that owns the definitions.
