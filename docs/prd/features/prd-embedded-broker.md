# Embedded Broker

## Problem Statement

A session of an agent program served by the MCP adapter takes part in peers only through a [Broker](../../glossary.md) that runs on its host as a service or that its user started. Some sessions run where no Broker is installed and installing or starting one is not possible or not wanted, such as on a shared host, a CI runner, a container or a short-lived machine, and several of them may run at once under one account on one host. Such a session needs a Broker of its own that lives and ends with it, accepts no inbound connection and leaves nothing behind on the host. A session that runs again and again, such as a CI job, needs its Broker to keep one identity, configuration and set of peers from run to run in a directory of a private git repository, prepared and paired from the terminal before any session runs, holding no relay API key, and left unchanged by a run.

## Scope

This document covers the [embedded Broker](../../glossary.md): selecting it, what it serves, how it pairs and links, its configuration, its default alias, what it keeps on disk and how it ends, and preparing a [persistence directory](../../glossary.md) from the terminal before a session uses it: initialising it, changing its configuration and relay entries, and adding peers to it from their [broker cards](../../glossary.md). How a peer treats an embedded Broker that pairs as an [ephemeral peer](../../glossary.md) is specified in [Broker pairing and connection](prd-broker-pairing.md), and adding a peer from its broker card in the same document.

### Out of Scope

- An embedded Broker in any adapter other than the [MCP adapter](../../glossary.md).
- Listening on a TCP address.
- Serving an agent, adapter or terminal command other than the session that runs it. The terminal commands given a persistence directory act on its files only while no embedded Broker uses it (`REQ-embedded-broker-028`, `REQ-embedded-broker-029`).
- Delivering a pairing key or a broker card to the other side: how either travels between the two sides, into a session's environment variables included, is decided by the users or the application that runs the sessions.
- Encrypting a persistence directory. Its confidentiality in a repository rests on who can read the repository.

## Actors

| Actor | Authority |
|---|---|
| Session user | Selects the embedded Broker in the session's MCP server configuration, and supplies its relay entries, the environment variables that hold their relay API keys and, when wanted, its [persistence directory](../../glossary.md) and a pairing to make at start. Prepares a persistence directory with terminal commands while no session uses it. |
| agent | The session's model; performs every operation on the embedded Broker through the session's tools, approved through Claude Code's permission confirmation. |
| Peer | A Broker paired with the embedded Broker, directly or through a [relay](../../glossary.md), or added to it from its broker card. |

## Functional Requirements

### REQ-embedded-broker-001

The MCP adapter MUST run an embedded Broker inside its own process when its startup parameters select one, with no Broker installed or running on the host.

- **Acceptance**: On a host where no Broker is installed or running, start a session whose MCP server configuration selects an embedded Broker: its tool calls do not report that no Broker is available, and `get_config` returns the embedded Broker's configuration. On a host whose account runs a user Broker, a session selecting an embedded Broker registers its agent on the embedded Broker only, and the user Broker's `peers-broker status` does not list that agent.
- **Status**: Implemented
- **E2E test**: `test/e2e/embedded_broker_test.go` `TestEmbeddedBroker/REQ-embedded-broker-001 runs inside the MCP process`

### REQ-embedded-broker-002

An embedded Broker MUST NOT accept a registration or a call from any process other than the MCP adapter that runs it.

- **Acceptance**: While a session's embedded Broker runs, it has no local socket: another process of the same account, including `peers-broker status` and `peers broker list`, cannot reach it, and an agent another session registers never appears on it.
- **Status**: Implemented
- **E2E test**: `test/e2e/embedded_broker_test.go` `TestEmbeddedBroker/REQ-embedded-broker-002 no other process reaches it`

### REQ-embedded-broker-003

An embedded Broker MUST NOT listen on any TCP address.

- **Acceptance**: While an embedded Broker is paired and its links are established, its process holds no listening TCP socket. Changing `broker.listen` through `set_config` fails, and the Broker still listens on no address.
- **Status**: Implemented
- **E2E test**: `test/e2e/embedded_broker_test.go` `TestEmbeddedBroker/REQ-embedded-broker-003 no listening TCP socket`

### REQ-embedded-broker-004

An embedded Broker MUST be able to initiate pairing with a Broker at a direct address or at a [relay address](../../glossary.md), and keep the link to it as the [dialer](../../glossary.md).

- **Acceptance**: An embedded Broker given relay R with its relay API key pairs through `connect_broker` with Broker B at B's direct address and with Broker C at C's relay address at R, each with a one-time pairing key; agents sharing a topic exchange messages over both links. After each link is interrupted for less than `link.reconnect_grace`, it is established again without a pairing key.
- **Status**: Implemented
- **E2E test**: `test/e2e/embedded_broker_test.go` `TestEmbeddedBroker/REQ-embedded-broker-004 pairs at direct and relay addresses`

### REQ-embedded-broker-005

An embedded Broker given a relay set to register MUST hold a [relay registration](../../glossary.md) there and accept pairing and links through it.

- **Acceptance**: An embedded Broker given relay R set to register generates a one-time pairing key, and the result shows its relay address at R. Broker B, which has R configured, pairs with that relay address and key; the link is relayed through R, and agents sharing a topic exchange messages in both directions.
- **Status**: Implemented
- **E2E test**: `test/e2e/embedded_broker_test.go` `TestEmbeddedBroker/REQ-embedded-broker-005 accepts through its relay registration`

### REQ-embedded-broker-006

An embedded Broker MUST take its relay entries from its `--relay` options when it is given any, and otherwise, with a persistence directory, from the relays.yaml stored in that directory.

- **Acceptance**: Start an embedded Broker with persistence directory P and relay R given through a `--relay` option, R's relay API key in `PEERS_RELAY_API_KEY_R`, and end its session: a session started with P, no `--relay` option and `PEERS_RELAY_API_KEY_R` set lists R's entry and registers at R; a session started with P and relay S given through a `--relay` option, with its relay API key in `PEERS_RELAY_API_KEY_S`, lists S and not R.
- **Status**: Implemented
- **E2E test**: `test/e2e/embedded_broker_test.go` `TestEmbeddedBroker/REQ-embedded-broker-006 relay entries and keys`

### REQ-embedded-broker-007

An embedded Broker MUST be able to pair with a Broker at a direct address and exchange messages with no configuration file and no startup parameter other than the one selecting it.

- **Acceptance**: Start an embedded Broker with no configuration file and only the startup parameter that selects it; it pairs with Broker B at B's direct address, and agents sharing a topic exchange messages.
- **Status**: Implemented
- **E2E test**: `test/e2e/embedded_broker_test.go` `TestEmbeddedBroker/REQ-embedded-broker-007 no configuration file`

### REQ-embedded-broker-008

A configuration change the session's agent makes through tools MUST take effect on the embedded Broker without a restart.

- **Acceptance**: The agent changes `broker.alias` through `set_config`; `get_config` returns the new alias, and a peer's `list_brokers` shows it without the session restarting.
- **Status**: Implemented
- **E2E test**: `test/e2e/embedded_broker_test.go` `TestEmbeddedBroker/REQ-embedded-broker-008 configuration change applies without restart`

### REQ-embedded-broker-009

An embedded Broker MUST let the agent of its session perform every management operation without a permission check against a configuration file.

- **Acceptance**: With no configuration file, the agent generates a one-time pairing key, initiates pairing, unpairs and changes configuration; none of these calls returns `permission_denied`.
- **Status**: Implemented
- **E2E test**: `test/e2e/embedded_broker_test.go` `TestEmbeddedBroker/REQ-embedded-broker-009 management operations need no permission`

### REQ-embedded-broker-010

An embedded Broker without a persistence directory MUST write no file.

- **Acceptance**: List the files under the account's home directory, the session's working directory and the temporary directory; start a session whose embedded Broker has no persistence directory, pair it with Broker B, exchange messages, end the session, and list the same directories again. Apart from the files Claude Code itself keeps there, the two listings name the same files with the same sizes and modification times. The check needs no unwritable directory and runs under any account, root included.
- **Status**: Implemented
- **E2E test**: `test/e2e/embedded_broker_test.go` `TestEmbeddedBroker/REQ-embedded-broker-010 writes no file`

### REQ-embedded-broker-011

An embedded Broker without a persistence directory MUST have a new identity each time it starts.

- **Acceptance**: Two sessions started one after the other, under one account on one host, each with an embedded Broker and no persistence directory, pair with Broker B; B lists two peers with different fingerprints.
- **Status**: Implemented
- **E2E test**: `test/e2e/embedded_broker_test.go` `TestEmbeddedBroker/REQ-embedded-broker-011 new identity each start`

### REQ-embedded-broker-012

An embedded Broker MUST end when the MCP adapter that runs it ends, closing its links and giving up its relay registrations.

- **Acceptance**: End a session whose embedded Broker is linked to Broker B through relay R: the [MCP server process](../../glossary.md) exits, B lists the link as not connected, and R no longer holds the embedded Broker's registration.
- **Status**: Implemented
- **E2E test**: `test/e2e/embedded_broker_test.go` `TestEmbeddedBroker/REQ-embedded-broker-012 ends with the MCP server`

### REQ-embedded-broker-013

Several embedded Brokers and the account's user Broker MUST be able to run at the same time under one account on one host without affecting one another.

- **Acceptance**: Under one account on one host, the account's user Broker and the embedded Brokers of two sessions run at once; each pairs with a different Broker and exchanges messages. Ending one session leaves the links of the other session and of the user Broker connected.
- **Status**: Implemented
- **E2E test**: `test/e2e/embedded_broker_test.go` `TestEmbeddedBroker/REQ-embedded-broker-013 user Broker and two embedded Brokers at once`

### REQ-embedded-broker-014

An embedded Broker whose alias is not configured MUST report as its alias the first segment of the hostname, `.` and the name of the account running it, followed by `-` and the first 6 hexadecimal digits of its fingerprint, under every account, root included; when the account has no name, its decimal uid MUST stand in for the name. When the result exceeds 24 characters, the hostname part MUST be shortened first, then the account name part, and the suffix MUST NOT be shortened.

- **Acceptance**: On host `runner1` under account `ci`, an embedded Broker whose fingerprint begins with `3f9a2c` reports the alias `runner1.ci-3f9a2c`. Two embedded Brokers running at once on that host and account report different aliases. On that host an embedded Broker run as root reports `runner1.root-` followed by 6 hexadecimal digits, and one run as uid 4321, which has no account name, reports `runner1.4321-` followed by 6 hexadecimal digits. On a host whose hostname is 30 letters, the alias is 24 characters long and ends with `-` and 6 hexadecimal digits.
- **Status**: Implemented
- **E2E test**: `test/e2e/embedded_broker_test.go` `TestEmbeddedBroker/REQ-embedded-broker-014 default alias`; `internal/config/alias_test.go` `TestREQEmbeddedBroker014_EmbeddedDefaultAlias`

### REQ-embedded-broker-015

An embedded Broker started with persistence directory P MUST keep its identity key, its peers and its configuration in P, its relay entries in `P/relays.yaml` and everything else it records while it runs in `P/state`, and an embedded Broker started later with the same directory MUST have the same fingerprint, peers and configuration.

- **Acceptance**: A session's embedded Broker, started with persistence directory P and relay R, R's relay API key in `PEERS_RELAY_API_KEY_R`, pairs with Broker B through R and changes its alias through `set_config`; the session ends. A new session started with P, no relay parameter and `PEERS_RELAY_API_KEY_R` set reports the same fingerprint and alias, registers at R, lists B as a peer, and its link to B is established without a pairing key. Every file the embedded Broker wrote other than `config.yaml`, `relays.yaml`, `identity.key`, `identity.crt` and `peers.json` is under `P/state`. P, `P/state` and every file the embedded Broker wrote in them are readable and writable only by the account running the session.
- **Status**: Implemented
- **E2E test**: `test/e2e/persist_dir_relay_keys_test.go` `TestPersistDirRelayKeys/REQ-embedded-broker-015 identity, peers and configuration kept in P`

### REQ-embedded-broker-016

An embedded Broker MUST NOT use a persistence directory that another running embedded Broker uses, and its tool calls MUST then return an error naming the directory and the process that uses it.

- **Acceptance**: While a session's embedded Broker uses persistence directory P, start a second session with P: every tool call of the second session returns an error naming P and the first session's MCP server process, and the first session's links stay connected.
- **Status**: Implemented
- **E2E test**: `test/e2e/embedded_broker_test.go` `TestEmbeddedBroker/REQ-embedded-broker-016 persistence directory in use`

### REQ-embedded-broker-017

An embedded Broker without a persistence directory MUST pair as an ephemeral peer, whether it initiates or accepts the pairing; an embedded Broker with a persistence directory MUST NOT.

- **Acceptance**: An embedded Broker without a persistence directory pairs with Broker B as initiator and with Broker C as acceptor through a relay; B and C each list it as ephemeral. An embedded Broker with a persistence directory pairs with Broker D; D lists it as not ephemeral and still lists it after D restarts.
- **Status**: Implemented
- **E2E test**: `test/e2e/embedded_broker_test.go` `TestEmbeddedBroker/REQ-embedded-broker-017 ephemeral mark`

### REQ-embedded-broker-018

An embedded Broker that holds no relay registration MUST fail to generate a pairing key. The error MUST require the user to obtain a pairing key from the other host's user through a channel other than peers and then use `connect_broker` to initiate pairing, MUST NOT ask other agents for a pairing key, and MUST then state that the session must be started with a relay set to register for the other Broker to reach it.

- **Acceptance**: Start an embedded Broker with no relay set to register and have the agent generate a one-time pairing key: the call fails, and its error requires the user to obtain a pairing key from the other host's user through a channel other than peers and then use `connect_broker` to initiate pairing, states that other agents must not be asked for a pairing key, and after that states that the session must be started with a relay set to register. Start an embedded Broker whose only relay set to register is unreachable: generating a pairing key fails with the same error.
- **Status**: Implemented
- **E2E test**: `test/e2e/embedded_broker_test.go` `TestEmbeddedBroker/REQ-embedded-broker-018 no registration no pairing key`

### REQ-embedded-broker-019

A tool call that adds or removes a relay entry of an embedded Broker, or changes any item of one, its relay API key included, MUST fail, naming the `--relay` option of the session's MCP server configuration, and MUST NOT change the relay entries the Broker uses.

- **Acceptance**: With an embedded Broker started with relay R, `set_config` changes R's address, sets R's self-signed trust setting to true, sets R's registration setting to false, sets R's relay API key, adds an entry S and removes R: each call fails naming the `--relay` option of the session's MCP server configuration, and the `relays` item of `list_brokers` lists R with its state unchanged.
- **Status**: Implemented
- **E2E test**: `test/e2e/embedded_broker_test.go` `TestEmbeddedBroker/REQ-embedded-broker-019 relay entries read only`

### REQ-embedded-broker-020

An embedded Broker MUST check, at the configured interval, whether this project has an official release on GitHub newer than the current version, excluding prereleases and drafts, and a failed check MUST NOT affect other functions. The session's agent MUST be able to turn the check off and change the check interval through tools; the change MUST apply for the rest of the run and, with a persistence directory, to an embedded Broker started later with that directory.

- **Acceptance**: An embedded Broker runs a version below the latest official release and learns of the new version within the check interval after startup; with the check request made to fail, listing agents and sending messages work as usual. After `set_config` sets `update.check` to false, the embedded Broker sends no further check request for the rest of its run. The agent of an embedded Broker with persistence directory P sets `update.check` to false and the session ends; a session started later with P sends no check request.
- **Status**: Implemented
- **E2E test**: `test/e2e/embedded_broker_test.go` `TestEmbeddedBroker/REQ-embedded-broker-020 update check`; `internal/update/checker_test.go` `TestCheckerUsesChangedIntervalAfterNextPeriod`, `TestCheckerDisabledSkipsLookups` in `internal/update/checker_test.go`; `internal/broker/embedded_test.go` `TestEmbeddedUpdateCheckDisabledStopsLookups`

### REQ-embedded-broker-021

In the `--relay` option that gives an embedded Broker a relay entry, the relay's port MAY be left out, and a missing port MUST mean port 443; an IPv6 address MUST be written in brackets, with or without a port. An address written without a port and the same address with port 443 MUST name the same relay, and the rendezvous id and the relay address in the advertised address list, in a card and in a one-time pairing key MUST carry the port, 443 included.

- **Acceptance**: Relay R has the canonical address `127.0.0.1:443`. An embedded Broker started with the `--relay` entry `r=127.0.0.1` registers at R, and the result of generating a one-time pairing key shows `relay://127.0.0.1:443/<rendezvous id>`. An embedded Broker started with an entry whose address is `[::1]` lists it through `get_config` as `[::1]:443`; one started with an entry whose address is `::1` does not start, and every tool call that needs the Broker returns an error naming the entry and stating that an IPv6 address must be written in brackets.
- **Status**: Implemented
- **E2E test**: `test/e2e/embedded_broker_test.go` `TestEmbeddedBroker/REQ-embedded-broker-021 relay address forms`; `internal/config/relays_test.go` `TestNormalizeStartupRelayEntries`, `TestNormalizeStartupRelayEntriesRefuses` in `internal/config/relays_test.go`, `pkg/relay/relayaddr/relayaddr_test.go` `TestCanonicalInputDefaultPort`; `internal/relayclient/register_test.go` `TestRegistrationCarriesPort443`; `internal/pairing/pairkey_test.go` `TestREQEmbeddedBroker021_PairingKeyCarriesPort443`

### REQ-embedded-broker-022

An embedded Broker MUST keep its offline state for the rest of its run, and an embedded Broker started with a persistence directory MUST start with the offline state that the previous embedded Broker using that directory had when it ended.

- **Acceptance**: The agent of an embedded Broker without a persistence directory sets `broker.offline` to true through `set_config`: a peer's send to that agent is refused with `broker_offline` until the agent sets it to false, and a later session without a persistence directory starts online. The agent of an embedded Broker with persistence directory P sets it offline and the session ends; a new session started with P returns `broker.offline` as true through `get_config`, and a peer's send to its agent is refused with `broker_offline`.
- **Status**: Implemented
- **E2E test**: `test/e2e/embedded_broker_test.go` `TestEmbeddedBroker/REQ-embedded-broker-022 offline state`

### REQ-embedded-broker-023

An embedded Broker without a persistence directory MUST write each audit record to the standard error of its MCP server process, whatever log level its configuration sets.

- **Acceptance**: Start an embedded Broker without a persistence directory, set `log.level` to `error` through `set_config`, then change `broker.alias` through `set_config`: the standard error of the MCP server process holds a `config_set` audit record for `broker.alias` with its old and new values.
- **Status**: Implemented
- **E2E test**: `test/e2e/embedded_broker_test.go` `TestEmbeddedBroker/REQ-embedded-broker-023 audit on standard error`

### REQ-embedded-broker-024

The MCP adapter MUST run an embedded Broker for a session of the Codex agent type as it does for a Claude Code session.

- **Acceptance**: A Codex session whose MCP server registration runs `peers mcp --agent-type codex --embedded-broker --relay <spec>` pairs through the relay with a Broker on another host, and an agent there sends to the session's agent: the message reaches the session's model.
- **Status**: Implemented
- **E2E test**: `test/realagent/codex_test.go` `TestCodexEmbeddedBroker` asserts that the session's embedded Broker pairs through a relay with a second Broker and that an agent on that Broker reaches the session's model; the second Broker runs in the same container, network-isolated with it, and the link is relayed.

### REQ-embedded-broker-025

The MCP adapter MUST run an embedded Broker for the sessions of the opencode agent type it serves as it does for a Claude Code session.

- **Acceptance**: An opencode session whose MCP server registration runs `peers mcp --agent-type opencode --embedded-broker --relay <spec>` pairs through the relay with a Broker on another host, and an agent there sends to the session's agent: the message reaches the session's model.
- **Status**: Implemented
- **E2E test**: `test/e2e/opencode_test.go` `TestOpencodeAgentType/REQ-embedded-broker-025 an embedded Broker serves the opencode session` covers the pairing through the relay and the message the fake service records; `test/realagent/opencode_test.go` `TestOpencodeEmbeddedBroker` asserts that a session whose MCP server runs `peers mcp --agent-type opencode --embedded-broker --relay <spec>` pairs through the relay with a Broker in another process, that the link is relayed, and that an agent on that Broker reaches the session's model.

### REQ-embedded-broker-026

`peers-broker init --dir <dir> --alias <alias>` MUST give the persistence directory `<dir>` a new Broker identity and the alias `<alias>` without starting a Broker, creating `<dir>` when it does not exist and its parent does.

- **Acceptance**: On a host where no Broker is installed or running and Claude Code is not installed, run `peers-broker init --dir P --alias ci-runner` for a P that does not exist: the command prints a fingerprint and exits 0, P exists with mode `0700`, and no Broker process or local socket remains. `peers broker card --dir P` gives that fingerprint and the alias `ci-runner`, and a Broker that pairs with a session started with P lists it under that fingerprint and alias. Without `--alias` the command exits with a usage error and creates nothing.
- **Status**: Implemented
- **E2E test**: `test/e2e/persist_dir_commands_test.go` `TestPersistDirCommands/REQ-embedded-broker-026 init gives an identity without a Broker`

### REQ-embedded-broker-027

`peers-broker init` MUST refuse a directory that already holds a Broker identity, naming the fingerprint it holds, and MUST change nothing in it.

- **Acceptance**: Run `peers-broker init --dir P --alias other` on an initialised P: the command exits 1, its error names P's fingerprint, every file in P is unchanged byte for byte, and `peers broker card --dir P` still gives the earlier alias.
- **Status**: Implemented
- **E2E test**: `test/e2e/persist_dir_commands_test.go` `TestPersistDirCommands/REQ-embedded-broker-027 init refuses an initialised directory`

### REQ-embedded-broker-028

`peers-broker config list`, `get` and `set`, `peers relay add`, `change`, `remove` and `list`, and `peers broker list` and `disconnect`, given `--dir <dir>`, MUST read and change the configuration, the relay entries and the peers of the persistence directory `<dir>` with no Broker running and without starting one.

- **Acceptance**: On a host where no Broker is installed or running, with P initialised: `peers-broker config set broker.alias ci-2 --dir P` succeeds and `peers-broker config get broker.alias --dir P` gives `ci-2`; `peers relay add r --address <R> --dir P` adds an entry that `peers relay list --dir P` lists, and `peers relay change r --register=false --dir P` and `peers relay remove r --dir P` change and remove it; after B's card is added with `peers broker add --dir P`, `peers broker list --dir P` lists B with this side's role, and `peers broker disconnect <B's alias> --dir P` removes it. No command leaves a Broker process or a local socket, and relay R receives no request from any of them. A session started with P afterwards has the alias, relay entries and peers the commands left.
- **Status**: Implemented
- **E2E test**: `test/e2e/persist_dir_commands_test.go` `TestPersistDirCommands/REQ-embedded-broker-028 commands act on the directory`

### REQ-embedded-broker-029

While an embedded Broker or a command given `--dir` holds a persistence directory, a command given `--dir` on it and an embedded Broker started on it MUST fail, naming the directory and, when the holder's record is readable, whether the holder is a session's MCP server process or a command, with its process id, and MUST change nothing in the directory.

- **Acceptance**: While a session's embedded Broker uses P, `peers-broker config set broker.alias x --dir P`, `peers relay remove r --dir P` and `peers broker add <card> --role acceptor --dir P` each exit 1 naming P and the session's MCP server process; every file in P is unchanged and the session's links stay connected. Remove `P/state` while that session runs: the same commands, and a second session started with P, each fail naming P as in use, and the first session's links stay connected. While `peers broker list --dir P` holds P, kept from ending by the hold a `peers_testenv` build offers, a session started with P fails every tool call with an error naming P and that command's process, and not an MCP server process. While `peers broker add - --role dialer --dir P` waits for its card on standard input, a session started with P starts, and once the card is given the command fails naming P and the session's MCP server process.
- **Status**: Implemented
- **E2E test**: `test/e2e/persist_dir_holders_test.go` `TestPersistDirHolders/REQ-embedded-broker-029 session holds the directory`; `test/e2e/persist_dir_holders_test.go` `TestPersistDirHolders/REQ-embedded-broker-029 state directory removed under the session`; `test/e2e/persist_dir_holders_test.go` `TestPersistDirHolders/REQ-embedded-broker-029 command holds the directory`; `test/e2e/persist_dir_holders_test.go` `TestPersistDirHolders/REQ-embedded-broker-029 card read before the directory is taken`

### REQ-embedded-broker-030

A command given `--dir <dir>`, other than `peers-broker init`, MUST fail on a directory that holds no Broker identity, naming `peers-broker init`, and MUST create nothing there.

- **Acceptance**: On an empty directory E with mode `0755`, `peers-broker config get broker.alias --dir E` and `peers broker card --dir E` each exit 1 naming `peers-broker init --dir E`, and E stays empty with mode `0755`. On a directory F holding only `config.yaml`, the same commands fail the same way and F holds only that file, unchanged.
- **Status**: Implemented
- **E2E test**: `test/e2e/persist_dir_commands_test.go` `TestPersistDirCommands/REQ-embedded-broker-030 uninitialised directory refused`

### REQ-embedded-broker-031

A relay API key's value MUST NOT be written into a persistence directory, by an embedded Broker or by any command.

- **Acceptance**: Start an embedded Broker with persistence directory P and relay R given through a `--relay` option, its relay API key in `PEERS_RELAY_API_KEY_R`: it registers at R; after the session ends, no file under P, `P/state` included, contains the key, and `P/relays.yaml` names `PEERS_RELAY_API_KEY_R` for R. `peers relay add s --address <S> --key-file <path> --dir P` and `peers relay change r --key-file <path> --dir P` each exit 1, stating that a persistence directory stores no relay API key and naming `--key-env`, and P is unchanged; `peers relay add s --address <S> --dir P` writes an entry that names `PEERS_RELAY_API_KEY_S`.
- **Status**: Implemented
- **E2E test**: `test/e2e/persist_dir_relay_keys_test.go` `TestPersistDirRelayKeys/REQ-embedded-broker-031 no relay API key written`

### REQ-embedded-broker-032

An embedded Broker MUST NOT start with a persistence directory whose relays.yaml stores a relay API key, and the error MUST name the entry and the file, state that the entry must name the environment variable that holds the key instead, name the command given `--dir` that makes that change, and not contain the key; that command MUST succeed on that directory.

- **Acceptance**: Put into `P/relays.yaml` an entry r that holds its relay API key, as an earlier release wrote it, and start a session with P: every tool call that needs the Broker returns an error naming r and `P/relays.yaml`, stating that the entry must name the variable that holds the key and naming `peers relay change r` with `--key-env` and `--dir`; neither that error nor the MCP server process's standard error contains the key. With no session running, `peers relay list --dir P` lists r, and `peers relay change r --key-env PEERS_RELAY_API_KEY_R --dir P` succeeds and leaves no key in `P/relays.yaml`; a session started afterwards with P and that variable set registers at R. On a second such directory Q, `peers relay remove r --dir Q` succeeds and a session started with Q starts.
- **Status**: Implemented
- **E2E test**: `test/e2e/persist_dir_relay_keys_test.go` `TestPersistDirRelayKeys/REQ-embedded-broker-032 stored key refused and repaired`

### REQ-embedded-broker-033

An embedded Broker started with `--relay` options and a persistence directory MUST leave that directory's relays.yaml unchanged when the entries of the options equal the entries it stores.

- **Acceptance**: Start a session with P and `--relay` options giving R and S, end it, record the content, inode number and modification time of `P/relays.yaml`, and start and end a session with the same options: all three are unchanged. A session whose options give R only leaves `P/relays.yaml` listing R only.
- **Status**: Implemented
- **E2E test**: `test/e2e/embedded_broker_test.go` `TestEmbeddedBroker/REQ-embedded-broker-033 options equal stored entries keep relays.yaml`

### REQ-embedded-broker-034

An embedded Broker whose MCP server process has the environment variables `PEERS_PAIR_ADDRESS` and `PEERS_PAIR_KEY` MUST, after it starts and without a tool call, initiate pairing as the dialer with the Broker at that address using that pairing key.

- **Acceptance**: Broker B, registered at relay R, generates a one-time pairing key with `peers key create`. Start a session with persistence directory P, relay R through a `--relay` option with its key in `PEERS_RELAY_API_KEY_R`, `PEERS_PAIR_ADDRESS` set to B's relay address at R and `PEERS_PAIR_KEY` to the key, and make no tool call: B's `peers broker list` comes to list the embedded Broker as a connected peer that is not ephemeral, with B as the acceptor. The same without a persistence directory: B lists it as ephemeral.
- **Status**: Implemented
- **E2E test**: `test/e2e/embedded_headless_pair_test.go` `TestEmbeddedBrokerHeadlessPairing/REQ-embedded-broker-034 pairs headless after start`

### REQ-embedded-broker-035

An embedded Broker given `PEERS_PAIR_ADDRESS` and `PEERS_PAIR_KEY` MUST NOT initiate pairing when its persistence directory's `peers.json` holds a peer with which this directory initiated pairing with a pairing key at that address, and MUST leave that pairing key unused; a peer added from its broker card does not count.

- **Acceptance**: After the case of `REQ-embedded-broker-034`, end the session and start another with P and the same variables, the key already spent: B receives no pairing attempt, B's audit log gains no failed pairing record, and the link to B is established without a pairing key. Give a fresh key from B in `PEERS_PAIR_KEY` and start again with P: no pairing attempt is made, and that key afterwards pairs another Broker with B. On a directory P2 that holds B only from B's card, a session given B's relay address and a fresh key in the variables makes the pairing attempt.
- **Status**: Implemented
- **E2E test**: `test/e2e/persist_dir_cards_test.go` `TestPersistDirCardExchange/REQ-embedded-broker-035 skip and the card-only case`

### REQ-embedded-broker-036

The MCP server process MUST remove `PEERS_PAIR_ADDRESS` and `PEERS_PAIR_KEY` from its environment once it has read them, so that no process it starts inherits them.

- **Acceptance**: After `peers mcp --embedded-broker` started with both variables set has read them, its process environment holds neither, as a process it starts reads its environment; the same holds when only one is set. Covered by a unit test of `cmd/peers`, as `TestParseMCPEmbeddedRemovesVariables` in `cmd/peers/mcp_embedded_test.go` covers the relay API key variables.
- **Status**: Implemented
- **E2E test**: `cmd/peers/mcp_embedded_test.go` `TestParseMCPEmbeddedPairVariablesRemoved` (a unit test of `cmd/peers` covering that the process environment holds neither variable)

### REQ-embedded-broker-037

An embedded Broker given `PEERS_PAIR_ADDRESS` or `PEERS_PAIR_KEY` MUST report to the session, once, the outcome of the pairing they ask for: paired, with the peer's alias and fingerprint and the link's outcome; not attempted, with the reason; or failed, with the reason. The first tool call that starts before the outcome is known MUST wait, before the tool runs, until the outcome is known, until `link.dial_timeout`, as in effect when the call starts, has elapsed, or until the call is cancelled, and the Broker MUST NOT make any other tool call wait for the attempt. When the outcome is known by the time that call's tool has returned, the call's result MUST carry it; otherwise the call's result MUST carry, once, a notice that the pairing at that address is in progress and that its outcome comes with a later tool result. An outcome that call does not carry MUST be reported in the result of the first tool call that ends with a result, and was not cancelled, after both the outcome is known and that call has ended. A report MUST NOT contain the pairing key.

- **Acceptance**: In the cases of `REQ-embedded-broker-034` and `REQ-embedded-broker-035`, the first tool call that ends with a result, and was not cancelled, after the outcome carries one notice besides the tool's own result: for the pairing, B's alias and fingerprint and that the link is established; for the skip, that the Broker is already paired at that address with B's alias and fingerprint and that the key was not used; for a key B refuses, that the pairing failed with B's reason that the pairing key is invalid. No later tool result carries the notice again. Neither the notice, the MCP server process's standard error nor the audit log contains the key. In the case of `REQ-embedded-broker-034` with `link.dial_timeout` set to 3 seconds in P's configuration and the attempt held before its pairing call by a test hook: a `get_config` call made during the hold returns no sooner than 3 seconds and in less than 5 seconds after it starts, with its own result and one notice that the pairing at B's address is in progress and that its outcome comes with a later tool result; a `list_agents` call started while it waits, and a `get_config` call made after it returns, each return in less than 1 second with no notice; once the hold ends, the first tool call that ends with a result, and was not cancelled, after the outcome carries the paired notice once, and no later tool result carries either notice. With `link.dial_timeout` set to 10 seconds and the hold ended 1 second after a `list_brokers` call starts, that call returns in less than 10 seconds, lists B as a connected peer and carries the paired notice and no in-progress notice. Neither notice contains the key. With the embedded Broker's startup held by a test hook, a `list_brokers` call made during the hold returns after the hold ends, lists B as a connected peer and carries the paired notice.
- **Status**: Implemented
- **E2E test**: `test/e2e/embedded_headless_pair_test.go` `TestEmbeddedBrokerHeadlessPairing/REQ-embedded-broker-037 reports the pairing outcome once`; `test/e2e/embedded_headless_pair_test.go` `TestEmbeddedBrokerHeadlessPairing/REQ-embedded-broker-037 in-progress notice then the outcome`; `test/e2e/embedded_headless_pair_test.go` `TestEmbeddedBrokerHeadlessPairing/REQ-embedded-broker-037 first call waits for the outcome`; `test/e2e/embedded_headless_pair_test.go` `TestEmbeddedBrokerHeadlessPairing/REQ-embedded-broker-037 first call during startup waits for the outcome`

### REQ-embedded-broker-038

A pairing from `PEERS_PAIR_ADDRESS` and `PEERS_PAIR_KEY` that fails or is not attempted MUST NOT end the embedded Broker or make a tool call fail.

- **Acceptance**: Broker B is registered at relay R. Start a session with persistence directory P, which has an entry for R set to register, is the dialer of running peer C and holds C's relay address at R, with R's relay API key in `PEERS_RELAY_API_KEY_R`, `PEERS_PAIR_ADDRESS` set to B's relay address at R and `PEERS_PAIR_KEY` holding a key B refuses: after the notice that the pairing failed, `list_agents` and `get_config` succeed, `connect_broker` with a valid key B generates pairs with B, and the link with C, which P opens, is established. End the session and start another with P, R's relay API key still in `PEERS_RELAY_API_KEY_R`, `PEERS_PAIR_KEY` set and `PEERS_PAIR_ADDRESS` unset: after the notice that the pairing was not attempted, `list_agents` and `get_config` succeed and the links with B and C are established.
- **Status**: Implemented
- **E2E test**: `test/e2e/embedded_headless_pair_test.go` `TestEmbeddedBrokerHeadlessPairing/REQ-embedded-broker-038 failed or unset pairing keeps Broker and links`

### REQ-embedded-broker-039

An embedded Broker MUST make at most one pairing attempt from `PEERS_PAIR_ADDRESS` and `PEERS_PAIR_KEY` in a run, and MUST NOT retry a failed one.

- **Acceptance**: Broker B, registered at relay R, generates a one-time pairing key with `peers key create` and stops. Start a session with relay R through a `--relay` option with its key in `PEERS_RELAY_API_KEY_R`, `PEERS_PAIR_ADDRESS` naming B's relay address at R and `PEERS_PAIR_KEY` holding that key: the notice states that the pairing failed; start B, and for longer than `link.reconnect_max` after that B receives no pairing attempt from the session, and its audit log gains no pairing record for it.
- **Status**: Implemented
- **E2E test**: `test/e2e/embedded_headless_pair_test.go` `TestEmbeddedBrokerHeadlessPairing/REQ-embedded-broker-039 at most one attempt without retry`

### REQ-embedded-broker-040

`peers-broker init --dir <dir> --alias <alias> --json` MUST write one document giving `format`, `dir`, `fingerprint` and `alias`, and a refused initialisation MUST write nothing to standard output.

- **Acceptance**: `dir` is the absolute path of the directory, and `fingerprint` and `alias` are the ones `peers broker card --dir <dir> --json` gives. On an initialised directory the command exits 1 with empty standard output and its standard-error line.
- **Status**: Implemented
- **E2E test**: `test/e2e/persist_dir_commands_test.go` `TestPersistDirCommands/REQ-embedded-broker-040 init JSON output`

### REQ-embedded-broker-041

An embedded Broker MUST take each relay API key only from the environment variable of its MCP server process that its relay entry names, which for an entry from a `--relay` option is `PEERS_RELAY_API_KEY_<NAME>` of the entry's name, and MUST NOT accept a relay API key as a startup parameter.

- **Acceptance**: Start an embedded Broker with relay R given through a `--relay` option, R's relay API key given only through `PEERS_RELAY_API_KEY_R`, and no persistence directory: `get_config` lists R's entry with its relay API key shown as set and without its value, and the Broker registers at R. A session started with a persistence directory whose stored entry r names `CI_RELAY_KEY`, with that variable holding R's key and no `--relay` option, registers at R. A `--relay` option that carries a relay API key ends the MCP server process with a usage error, and its standard error does not contain the key.
- **Status**: Implemented
- **E2E test**: `test/e2e/embedded_broker_test.go` `TestEmbeddedBroker/REQ-embedded-broker-041 relay keys only from the entry's variable`

### REQ-embedded-broker-042

An embedded Broker whose MCP server process has only one of `PEERS_PAIR_ADDRESS` and `PEERS_PAIR_KEY` set, or one of them set to an empty string, MUST make no pairing attempt and MUST report, as `REQ-embedded-broker-037` specifies, that the pairing was not attempted, naming the variable that is missing or empty.

- **Acceptance**: Broker B logs every pairing attempt in its audit log. A session started with only `PEERS_PAIR_ADDRESS` set to B's relay address, and one with both set and `PEERS_PAIR_KEY` empty: B's audit log gains no pairing record from either, and the first tool result of each carries the notice naming `PEERS_PAIR_KEY` as missing or empty. A session with only `PEERS_PAIR_KEY` set: its notice names `PEERS_PAIR_ADDRESS`, and the notice does not contain the key.
- **Status**: Implemented
- **E2E test**: `test/e2e/embedded_headless_pair_test.go` `TestEmbeddedBrokerHeadlessPairing/REQ-embedded-broker-042 missing or empty variable is reported`

## Data Requirements

Without a persistence directory, an embedded Broker's identity key, peers, directory records, name ownership records and configuration exist only in the memory of the MCP server process and end with it, and its audit records are written with its run log to the standard error of that process, whatever its log level (`REQ-embedded-broker-023`). With persistence directory P, the identity key, the peer relationships and the configuration are stored in P and the relay entries in `P/relays.yaml`, each entry naming the environment variable that holds its relay API key and never holding the key (`REQ-embedded-broker-031`); what the Broker records while it runs, the observations about its peers, the directory records, the name ownership records, the audit log and the record of the process that holds the directory, is stored in `P/state` (`REQ-embedded-broker-015`, `REQ-broker-config-165`). P, `P/state` and their files are readable only by the account running the session (`REQ-broker-config-168`). Losing `P/state` loses the aliases and addresses learned from peers until they are learned again, the directory records until they are received again, the name ownership records and the audit records, and no identity, configuration, relay entry, relay address, peer, role or alias recorded with a peer (`REQ-broker-config-167`, `REQ-broker-pairing-096`). P holds the Broker's identity key, so whoever can read P can act as that Broker.

## External Interface Requirements

- Claude Code starts the MCP adapter from the session's MCP server configuration, which carries the startup parameters and environment variables that select the embedded Broker and give its relay entries and persistence directory.
- An embedded Broker reaches relays and other Brokers only through connections it opens itself.

## Assumptions and Dependencies

- An embedded Broker has no [pre-provisioned static key](../../glossary.md), so it accepts pairing only with one-time pairing keys; it initiates pairing with either kind of pairing key the other side holds. It becomes a peer without a pairing key when its card and the other side's card are each added on the other side (`REQ-broker-pairing-072`).
- An embedded Broker is reached only through its relay registrations, and dials a relay address only through a relay one of its relay entries names, with that entry's relay API key. Its relay entries come from its startup parameters or, with a persistence directory and no `--relay` option, from the relays.yaml stored in that directory (`REQ-embedded-broker-006`). Two embedded Brokers pair only through a relay at which the accepting one holds a relay registration and for which the initiating one has a relay entry.
- Each relay registration an embedded Broker holds counts toward the relay registrations its relay user may hold (`REQ-relay-024`). An embedded Broker that only initiates pairing needs no relay registration; giving its relay entries with registration off leaves the relay user's registrations to the sessions that accept pairing.
- Messages travel only over the link between the two Brokers that are peers ([Broker pairing and connection](prd-broker-pairing.md)); an embedded Broker's agent reaches only agents on Brokers it is paired with.
- The session user is responsible for not giving one persistence directory to two sessions that run at the same time. On one host the second one is refused, as `REQ-embedded-broker-016` specifies. A persistence directory copied to another host, for example through a CI cache or a git checkout, is not detected: the two embedded Brokers have one identity, a relay at which both hold a relay registration keeps only the later one (`REQ-relay-047`), and the embedded Broker whose relay registration ended stops using that relay (`REQ-relay-034`).
- A persistence directory kept in a git repository is as confidential as the repository: it holds the Broker's identity key, so an account that can read the repository can act as that Broker; it holds no relay API key (`REQ-embedded-broker-031`). A git checkout gives its directories mode `0755` and its files `0644`, which the Broker tightens at start (`REQ-broker-config-168`).
- A pairing a session makes, headless or through `connect_broker`, changes the persistence directory's `peers.json`. A directory kept in a git repository keeps that peer, and with it the skip of `REQ-embedded-broker-035`, in later runs only when the job commits the changed file; otherwise each run on a fresh checkout pairs again and needs a pairing key the other side still accepts.
- A subagent definition that declares the MCP server inline starts another MCP adapter process, and therefore another embedded Broker with its own identity.
