# Embedded Broker

## Problem Statement

A session of an agent program served by the MCP adapter takes part in peers only through a [Broker](../../glossary.md) that runs on its host as a service or that its user started. Some sessions run where no Broker is installed and installing or starting one is not possible or not wanted, such as on a shared host, a CI runner, a container or a short-lived machine, and several of them may run at once under one account on one host. Such a session needs a Broker of its own that lives and ends with it, accepts no inbound connection and leaves nothing behind on the host.

## Scope

This document covers the [embedded Broker](../../glossary.md): selecting it, what it serves, how it pairs and links, its configuration, its default alias, what it keeps on disk and how it ends. How a peer treats an embedded Broker that pairs as an [ephemeral peer](../../glossary.md) is specified in [Broker pairing and connection](prd-broker-pairing.md).

### Out of Scope

- An embedded Broker in any adapter other than the [MCP adapter](../../glossary.md).
- Listening on a TCP address.
- Serving an agent, adapter or terminal command other than the session that runs it.
- Delivering a pairing key to the other side: how a pairing key travels between the two sides is decided by the users or the application that runs the sessions.

## Actors

| Actor | Authority |
|---|---|
| Session user | Selects the embedded Broker in the session's MCP server configuration, and supplies its relay entries and, when wanted, its [persistence directory](../../glossary.md). |
| agent | The session's model; performs every operation on the embedded Broker through the session's tools, approved through Claude Code's permission confirmation. |
| Peer | A Broker paired with the embedded Broker, directly or through a [relay](../../glossary.md). |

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

An embedded Broker MUST take its relay entries and their relay API keys as follows, and MUST NOT accept a relay API key as a startup parameter: with `--relay` options, the relay entries come only from those options and their relay API keys only from the environment variables of its MCP server process; with a persistence directory and no `--relay` option, the relay entries and their relay API keys come from the relays.yaml stored in that directory.

- **Acceptance**: Start an embedded Broker with relay R given through a `--relay` option, a relay API key for R given only through an environment variable, and no persistence directory: `get_config` lists R's entry with its relay API key shown as set and without its value, and the Broker registers at R. Start an embedded Broker with persistence directory P, R given through a `--relay` option and its relay API key through an environment variable, and end its session: a session started with P, no `--relay` option and no such variable lists R's entry with its relay API key shown as set and registers at R; a session started with P and relay S given through a `--relay` option, with its relay API key through an environment variable, lists S and not R. A `--relay` option that carries a relay API key ends the MCP server process with a usage error, and its standard error does not contain the key.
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

An embedded Broker started with a persistence directory MUST keep its identity key, its peers and its configuration in that directory, the relay entries in its `P/relays.yaml`, and an embedded Broker started later with the same directory MUST have the same fingerprint, peers and configuration.

- **Acceptance**: A session's embedded Broker, started with persistence directory P and relay R, pairs with Broker B through R and changes its alias through `set_config`; the session ends. A new session started with P and no relay parameter reports the same fingerprint and alias, registers at R, lists B as a peer, and its link to B is established without a pairing key. The files the embedded Broker wrote in P are readable and writable only by the account running the session.
- **Status**: Implemented
- **E2E test**: `test/e2e/embedded_broker_test.go` `TestEmbeddedBroker/REQ-embedded-broker-015 persistence directory`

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

## Data Requirements

Without a persistence directory, an embedded Broker's identity key, peers, directory records, name ownership records and configuration exist only in the memory of the MCP server process and end with it, and its audit records are written with its run log to the standard error of that process, whatever its log level (`REQ-embedded-broker-023`). With a persistence directory, the same data is stored in that directory, the relay entries and their relay API keys in its relays.yaml, readable only by the account running the session.

## External Interface Requirements

- Claude Code starts the MCP adapter from the session's MCP server configuration, which carries the startup parameters and environment variables that select the embedded Broker and give its relay entries and persistence directory.
- An embedded Broker reaches relays and other Brokers only through connections it opens itself.

## Assumptions and Dependencies

- An embedded Broker has no [pre-provisioned static key](../../glossary.md), so it accepts pairing only with one-time pairing keys; it initiates pairing with either kind of pairing key the other side holds.
- An embedded Broker is reached only through its relay registrations, and dials a relay address only through a relay one of its relay entries names, with that entry's relay API key. Its relay entries come from its startup parameters or, with a persistence directory and no `--relay` option, from the relays.yaml stored in that directory (`REQ-embedded-broker-006`). Two embedded Brokers pair only through a relay at which the accepting one holds a relay registration and for which the initiating one has a relay entry.
- Each relay registration an embedded Broker holds counts toward the relay registrations its relay user may hold (`REQ-relay-024`). An embedded Broker that only initiates pairing needs no relay registration; giving its relay entries with registration off leaves the relay user's registrations to the sessions that accept pairing.
- Messages travel only over the link between the two Brokers that are peers ([Broker pairing and connection](prd-broker-pairing.md)); an embedded Broker's agent reaches only agents on Brokers it is paired with.
- The session user is responsible for not giving one persistence directory to two sessions that run at the same time. On one host the second one is refused, as `REQ-embedded-broker-016` specifies. A persistence directory copied to another host, for example through a CI cache, is not detected: the two embedded Brokers have one identity, a relay at which both hold a relay registration keeps only the later one (`REQ-relay-047`), and the embedded Broker whose relay registration ended stops using that relay (`REQ-relay-034`).
- A subagent definition that declares the MCP server inline starts another MCP adapter process, and therefore another embedded Broker with its own identity.
