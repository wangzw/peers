# Deploy a Broker as a system service, a user service or inside one session

## Context

The account is the isolation boundary between agents on a host. Each [adapter](../glossary.md) runs under the account of the agents it represents and writes into them as that account, and a [Broker](../glossary.md) tells adapters apart by the account of each adapter process. A Broker run by an ordinary account holds that account's configuration, identity and peers, so it can serve only that account's adapters. A common practice in production is to run the daemon as a system service, installed and maintained by an administrator. On a personal development machine, the user wants to use it under an ordinary account without involving an administrator. One host may have several accounts each running sessions.

Some sessions run where no Broker is installed and installing or starting one is not possible or not wanted: a shared host, a CI runner, a container, a short-lived machine. Several such sessions may run at once under one account on one host, each needing to reach other Brokers without accepting an inbound connection, without another process of its account being able to act as its agent, and without leaving its identity or peers on the host after it ends (`REQ-embedded-broker-002`, `REQ-embedded-broker-003`, `REQ-embedded-broker-010`, `REQ-embedded-broker-013`).

## Options Considered

### User only, one per account

A Broker always runs under an ordinary account and serves only sessions of the same account.

**Rejected**: on a multi-account host, each account would be installed, configured and paired separately, and an administrator could not provide one Broker for the whole host.

### System only, one per host

A Broker always runs with privileges as a system service and serves every account on the host.

**Rejected**: installation and startup both need privileges, so a user on a personal development machine must first perform a system installation and cannot use it under an ordinary account alone.

### Start a user Broker on demand from the MCP server process

When a session finds no usable Broker, that session's MCP server process starts a user Broker and detaches it from the session's process tree, so a personal user need not install or start a Broker in advance.

**Rejected**: the Broker's lifecycle is the responsibility of the service manager or the user, and an adapter only connects. Starting on demand hands the Broker's startup and its failure handling to the session; once the user has installed a user Broker as a service, it already starts at login and keeps running, so there is no problem here to solve. For the sessions that cannot install a Broker, the detached Broker would outlive the session, serve every session of the account and keep its identity and peers on disk.

### Start a user Broker in the background from the session's own environment

The job or shell that starts the session first starts a user Broker in the background with `peers-broker run`, and the session connects to it as usual.

**Rejected**: the account lock admits one user Broker per account, so the second of two concurrent sessions under one account cannot start its own; they would share one Broker, one identity and one set of peers. The Broker writes the account's configuration and data directories, which keep its identity and peers on the host after the session ends, and every process of the account can register agents on its local socket.

### Run a user Broker with a temporary data directory removed when the session ends

The session's Broker keeps its identity, peers and configuration in a directory created for the session and removed when the session ends.

**Rejected**: a session that is killed or loses its host removes nothing, so its identity key and peers stay on the host, which `REQ-embedded-broker-010` forbids; the Broker still needs a local socket and account lock of its own.

### Allow several instances under one account

One account starts several Brokers with different configurations or listen addresses, each serving the sessions that connect to its local socket.

**Rejected**: a session of the account cannot tell which instance it belongs to; the same session may be registered on two instances and appear in the network under two identities, and it may receive duplicate messages. An embedded Broker avoids this: the session's own MCP server configuration selects it, and no other process can reach it.

### Put the user Broker's runtime directory under `/run/user/<uid>` by default

The runtime directory of a non-root account is taken to be `/run/user/<uid>/peers`, and `/tmp/peers-<uid>` is no longer used.

**Rejected**: logind deletes `/run/user/<uid>` when the account's last session ends. Using it by default would mean that an account's Broker and a later session see different locations at different times, and both the single-instance constraint for one account and "always find the local socket at the same place" would no longer hold. It is enabled only when `/tmp/peers-<uid>` is occupied by another account, but that occupant can delete and recreate the directory at any time, so processes of one account would still compute different locations at different times. For this reason, when starting, a Broker checks the account lock in both the preferred and the fallback location, and refuses to start under the same account if a running instance holds either; adapters and terminal commands probe the local socket in both locations and use only the one that passes the process-credential check; when both pass, they use the one whose account lock is held, that is, where the Broker is running, and when neither is held, they use the one selected by the location rule. Changes back and forth in occupancy therefore neither let two instances arise under one account nor leave a session unable to find the running Broker.

### Three forms: system, user, and embedded in one session's MCP adapter

A system Broker runs with privileges as a system service, at most one per host, and serves agents under the accounts on the host that may use it. A user Broker runs under an ordinary account and serves only agents under the same account, and one host may have several accounts each running one. At most one system or user Broker runs under one account. An [embedded Broker](../glossary.md) runs inside the MCP server process of one session that selects it, serves that session's agent alone, offers its local interface to no other process, listens on no TCP address, takes no account lock and ends with the session.

**Adopted**; see Decision.

## Decision

A Broker has three deployment forms: system, user and embedded. A system Broker serves agents under several accounts on the host, and a user Broker serves only agents under the same account. The system or user form follows from the account that runs the Broker: root runs the system Broker and any other account its own user Broker ([ADR-level-from-account](adr-level-from-account.md)). At most one system or user Broker instance runs under one account, whichever configuration it starts with; its lifecycle is the responsibility of the service manager that starts it or of the user, and an adapter only connects to it and never starts it.

An embedded Broker runs inside the MCP server process of one session, only when the session's MCP server configuration selects it, and lives and ends with that process. It serves that session's agent alone, has no local socket, listens on no TCP address, takes no account lock and does not count toward the account's one instance. It writes nothing to disk unless it is given a persistence directory, which one embedded Broker at a time may use. Each instance of any form has its own fingerprint, peers, directory and configuration, and is an independent Broker in the network.

## Consequences

An administrator can provide one Broker for the whole host, and a personal user can use it without privileges. A session on a host without a Broker can take part by selecting an embedded Broker, and concurrent sessions of one account each have their own. Each adapter registers its agents on one instance. A system Broker serves several accounts while acting as none of them: it writes into no agent and reads no account's files, because whatever must run as an account, such as reading a Claude Code session's registry or writing into its inbox socket, is done by that account's own adapter; the only process it runs with a caller's identity is the configuration access check, which switches only its effective identity ([ADR-management-by-config-file-permission](adr-management-by-config-file-permission.md)). An embedded Broker has no level and no terminal command reaches it, so the target a command selects is unaffected by it.

**Costs accepted:**

- The forms differ in file locations, permission checks and how they start, so each must be implemented and tested separately.
- The account lock of a non-privileged account lives in a directory named after the account under `/tmp`, and other local accounts can create this directory first. When the preferred directory is occupied by another account, that account's user Broker uses the platform's per-user location (on Linux `/run/user/<uid>`, on macOS the per-user temporary directory); when that location is also unavailable, for example when the account has no logind session on Linux, the user Broker refuses to start.
- A system Broker puts the agents of several accounts under one Broker: agents of different accounts are visible to each other whenever they share a topic, and they share one fingerprint, one set of peers and one alias.
- Several Brokers on one host are unrelated in the network and pair separately; another host that wants to talk to two accounts on this host may have to pair twice.
- When an account has both a system and a user Broker available, an adapter connects to the account's running user Broker before the system Broker, and the user must know which one their agents are registered on.
- The user must first install a service, or start a Broker in a terminal, before an adapter that does not select an embedded Broker can register; until then, such an adapter gets only an error explaining how to start a Broker.
- Instance uniqueness is judged by account and host and cannot rely on a file under the home directory, because the home directory may be shared by several hosts.
- An embedded Broker without a persistence directory has a new identity in every session, so every session pairs anew with a fresh pairing key, and the other side holds it only as an [ephemeral peer](../glossary.md) ([ADR-ephemeral-peer](adr-ephemeral-peer.md)).
- An embedded Broker is reached only through its relay registrations, and dials a relay address only through a relay one of its relay entries names, with that entry's relay API key. Its relay entries come from its startup parameters or, when it has a persistence directory and its startup parameters give none, from the relay entries stored in that directory, and each entry's key comes only from an environment variable of its process ([ADR-relay-key-by-variable](adr-relay-key-by-variable.md)). Two embedded Brokers pair only through a relay at which the accepting one holds a relay registration and for which the initiating one has a relay entry.
- A running embedded Broker's status, peers and configuration are visible only through its session's tools; no terminal command reaches it. The terminal commands given a persistence directory read and change its configuration, relay entries and peers only while no embedded Broker uses it, and show no link or relay state.
- A subagent definition that declares the MCP server inline starts another MCP server process, and with it another embedded Broker with its own identity.
