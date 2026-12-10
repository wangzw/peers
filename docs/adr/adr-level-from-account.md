# Take the level and the Broker a command acts on from the account that runs it

## Context

A host can run a [peers service](../glossary.md) of each kind at two levels: the system level, run as root and serving every permitted account, and the user level of each account. An account may run a user Broker while the system Broker serves other accounts, and an account in the Broker's admin group manages the system Broker without root through its write permission on the configuration file ([ADR-admin-group](adr-admin-group.md)). Every command therefore has to land on one of several Brokers or service slots, and two kinds of command need an answer:

- Commands that talk to a running Broker, such as `peers broker`, `peers key create`, `peers-broker config` and `peers-broker status`, must reach the Broker that serves the account, because that Broker's agents, peers and configuration are what the account sees in its sessions.
- Commands that manage services, the `install`, `remove`, `start`, `stop`, `restart` and `run` commands of `peers-broker` and `peers-relay`, `peers update` and `peers uninstall`, act on files and service-manager entries that only root may change at the system level and only the account at its user level.

Some commands read or write a Broker's file while no Broker runs: `peers relay` reads and edits `relays.yaml`, and there is no running Broker whose level decides it.

Service definitions are written by peers itself and start the process the service manager runs, as root or as the account. A start command that carries a level can disagree with the identity it runs under, and such a definition fails at every start.

## Options Considered

### Level flags on the commands, defaulting by identity

Every `peers-broker` and `peers-relay` subcommand takes `--system` or `--user`, defaulting to the system level for root and the user level otherwise; the commands that talk to a Broker use the account's own selection; definitions pass the level to `peers-broker run` or `peers-relay run`.

**Rejected**: two selection rules on one host send commands of one account to different Brokers. With its user Broker stopped, an account's `peers-broker config get` reaches the system Broker while `peers-broker status` looks only at the user level and fails with a hint to pass `--system`, a flag that `peers-broker config get` does not accept. The flag on a service-management command carries no information beyond the identity: `--system` without root fails for lack of permission, and `--user` as root names root's own user level, which shares the system level's runtime directory and lock. A definition's level flag duplicates the identity the service manager already gives the process and is a second source that can disagree with it.

### A configured preferred Broker per account

Each account names in a file of its own which Broker its commands talk to.

**Not adopted**: no requirement asks an account to choose against the default, and the file would be one more place a command's target is decided. It is compatible with the adopted option and can be added on top of it.

### Relay entry commands follow the identity rule while no Broker runs

With no Broker running, relay entry commands take the level from the identity that runs them, an account that is not root using its own user-level file.

**Rejected**: an account served by a system Broker would list or edit a user file that no Broker reads.

### Take both answers from the account that runs the command

A command that talks to a running Broker acts on the Broker that serves the account: the account's user Broker when one is running, otherwise the system Broker; run as root, the system Broker. A command that manages services acts on the caller's user level, or on the system level when run as root, which includes `sudo`. No command and no service definition has a level parameter; the program name, `peers-broker` or `peers-relay`, selects the kind of service, not the level.

**Adopted**; see Decision.

## Decision

Adopt taking the level and the target Broker from the effective identity of the process that runs the command. A user Broker counts only while it runs: one that is installed and stopped does not make the account's commands go to the user level, except the relay entry commands below. The rule holds for every other command, the hidden ones included: `peers-broker run` runs the system Broker as root and the account's user Broker otherwise; `peers-relay run` runs the system-level relay as the relay account, refuses to run as root while the relay's configuration sets `relay.address`, and runs the account's user-level relay as any other account, and the post-update step rewrites the definitions of the level of the account that runs it. The relay entry commands are the exception while no Broker runs: they read or edit a relays.yaml without a Broker to select, so they take the level of the Broker service installed for the account: run as root, the system level; otherwise the user level when a user-level Broker service is installed for the account, else the system level when a system-level one is, else the user level. Every command that changes state states in its output the level of the service it acted on.

## Consequences

Each account has one answer to "which Broker", shared by its terminal commands and by its sessions that do not select an embedded Broker; an embedded Broker has no level and no command reaches it, so it does not change that answer, and each service-management command has one answer to "which level", the one `sudo` already expresses. Definitions carry no level, so a definition cannot contradict the identity it runs under. With no Broker running, peers relay acts on the file of the Broker that will serve the account once started, so an account with an installed and stopped user Broker edits its own file.

**Costs accepted:**

- An account in the admin group that runs a user Broker of its own reaches the system Broker only with `sudo`, although its write permission on the configuration file would otherwise let it manage the system Broker without root.
- While an account's user Broker is stopped, its commands reach the system Broker, which a user may not expect; the output of the state-changing commands names the level they acted on.
- Scripts and documentation that pass `--system` or `--user` to `peers-broker` or `peers-relay` fail with a usage error, and definitions that pass a level to `peers-broker run` or `peers-relay run` fail at start until the install script rewrites them.
- Root has no user level of its own: every command run as root acts on the system level.
- The relay account is the system level of the relay; `peers-relay` run as that account acts on the system level and cannot change its files.

## Invalidation Conditions

An account needs to manage both levels without changing identity, or a host needs more than one system or user Broker per account; the identity then no longer determines a single target.
