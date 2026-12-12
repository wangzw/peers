# Architecture

## Overview

peers is a Go program compiled into a single binary `peers`. By subcommand it runs as the Broker service, as the relay service, as an adapter, or as a command a user runs in a terminal. An [adapter](../glossary.md) holds [agents](../glossary.md) on the local interface of the Broker that serves its account: the MCP adapter `peers mcp --agent-type claude-code`, one per Claude Code session, the command-line client `peers chat`, one per running chat session, and a program built on the [SDK](../glossary.md) in Go, Python or TypeScript with its own agents. The Broker does the rest: it keeps the agent table its adapters fill, maintains topic membership, keeps links with peers, exchanges directory records and rosters, and hands each message for a local agent to the adapter holding it. Two Brokers that cannot reach each other link through a relay, a separate service that joins their connections and copies bytes without seeing what a link carries ([ADR-connection-layer-relay](../adr/adr-connection-layer-relay.md)). Each kind of peers service runs at two levels, system and user; the code is the same, and the account a process runs as decides its level, its files and, for the Broker, the accounts it serves. A Broker also runs as an [embedded Broker](../glossary.md) inside the MCP adapter of one Claude Code session when `peers mcp` is started with `--embedded-broker`; it serves that session's agent alone and ends with the session ([ADR-broker-deployment-modes](../adr/adr-broker-deployment-modes.md), [ADR-level-from-account](../adr/adr-level-from-account.md)).

### Core Concepts

The concepts below are ordered by dependency; their definitions are in the [glossary](../glossary.md).

| Concept | Relationship to other concepts | Lifecycle and scope |
|---|---|---|
| peers service | The Broker service or the relay service, installed at the system level (the Broker runs as root and the relay as the relay account) or a user level (run as that account); a host has at most one service of each kind at each level, and the two kinds are independent | The definition lives until removed; the process restarts with the service manager; its version is the version of the binary it runs |
| Broker | Identified by its fingerprint; holds the agents of the accounts it serves and its own peers; several Broker instances on one host are independent of each other | The identity key of a system or user Broker is generated and written to disk on first start and never changes; the process may restart; at most one system or user instance per account. An embedded Broker without a persistence directory generates a new identity in memory at each start, one with a persistence directory keeps it there; it is not counted toward the account's one instance and ends with its MCP server process |
| adapter | A process of the account whose agents it holds; it states each agent's name and stable identifier string on one registration stream per agent, reports name and status changes, and accepts or refuses each message the Broker hands it ([ADR-agents-as-adapter-registrations](../adr/adr-agents-as-adapter-registrations.md)) | Lives as its program does: the MCP adapter with its Claude Code session, the command-line client while `peers chat` runs; registers again after a lost stream |
| agent | Belongs to one Broker and one account; its identity is derived from that account and the stable identifier string, so a Claude Code agent keeps the identifier Claude Code displays ([ADR-agent-identity-from-stable-identifier](../adr/adr-agent-identity-from-stable-identifier.md)); its name is the one its adapter states; it may join several topics | Exists while at least one registration of it lasts and is removed when the last one ends, with no grace period; registering again gives the same identity; not written to disk |
| chat session | The stored half of one command-line client agent: name, identifier, default topic, topic membership and message record of one account | Stored under `~/.peers/chat/` until deleted or purged; its agent exists only while `peers chat` runs it |
| agent address | Every agent has two. The [unique address](../glossary.md), the agent's name and disambiguator `@` its Broker's [fingerprint prefix](../glossary.md), locates it; the [display address](../glossary.md), the name, a disambiguator where the name needs one, `@` the alias its Broker reports, is for people. A message's [sender field](../glossary.md) is the display address, `#` and the fingerprint prefix ([ADR-two-agent-addresses](../adr/adr-two-agent-addresses.md)) | Assembled from the current name, disambiguator, fingerprint and alias each time it is used, not stored |
| topic | Associates agents on several Brokers by name and decides visibility | Membership lasts with the agent and is not written to the Broker's disk; a public declaration is a record in the directory |
| peer | Produced by a pairing, keyed by the other side's fingerprint, carrying the alias the other side last reported and this side's role in the pair; when this side is the dialer it also has the other side's candidate addresses, direct and relay | Written to disk, kept across Broker restarts, deleted on unpairing; an [ephemeral peer](../glossary.md) is kept only in memory and removed once its link has been down for longer than `link.reconnect_grace` ([ADR-ephemeral-peer](../adr/adr-ephemeral-peer.md)) |
| link | One per peer pair, established by the dialer directly or through a relay, carrying rosters, directory records and messages | Exists only in memory; after a disconnect the dialer re-establishes it ([ADR-initiator-redials](../adr/adr-initiator-redials.md)) |
| relay | A peers service that Brokers authenticate to with relay API keys over its HTTP control plane, relay protocol version 2, either behind a gateway that terminates TLS or with a certificate it generates itself; it joins a dial to the Broker registered under the dialed rendezvous id by splicing two data connections | Its users and keys are a file on its host; registrations and relayed connections exist only in its memory and end when it restarts |
| relay registration | Bound by a statement signed with the Broker's identity key over a relay nonce, the relay's canonical address and the rendezvous id, and lasting as long as its registration stream | Exists while the registration stream lasts; the Broker registers again after a loss, and stops only after a rejected key or a supersession until that relay's entry changes or the Broker restarts |
| directory | The broker cards and public topic declarations this Broker holds, each signed by its publisher | Written to disk by a system or user Broker, kept in memory or in the persistence directory by an embedded Broker; deleted when a record expires or is withdrawn |
| message | From one agent to another, over at most one link | Exists in memory only for the duration of one send call; only an adapter's program records the messages its agents sent and received, through the storage it gives the [SDK](../glossary.md), and the command-line client records them into its session's record |

```mermaid
flowchart TB
    program["agent program: an agent session (Claude Code, Codex, opencode), a person at peers chat, or a program built on the SDK"] -->|represented by| adapter[adapter]
    adapter -->|holds a registration of| agent[agent]
    agent -->|belongs to| broker[Broker]
    agent -->|joins| topic[topic]
    broker -->|pairing produces| peer[peer]
    peer -->|carried by| link[link]
    broker -->|holds| registration[relay registration]
    registration -->|at| relay[relay]
    link -->|direct, or through| relay
    link -->|exchanges| roster[roster of shared topics]
    link -->|propagates hop by hop| record[directory records]
    link -->|delivers| message[message]
    message -->|handed to| adapter
    topic -->|decides| visibility[whether two agents can see each other]
    roster --> visibility
    visibility -->|permits| message
```

The diagram cannot show the propagation scope of each kind of data: a roster reaches only the other end of a link, and only for topics both sides have members in; a directory record is passed on by each Broker that accepts it to its own other peers; a message travels only on the one link between sender and receiver, whether that link is direct or relayed, and fails without a link. A relay forwards no message from one link to another: a relayed link is one TLS session between the two Brokers, and the relay carries its bytes.

An agent address names the Broker hosting the agent in one of two ways. A unique address names it by fingerprint prefix, resolved among the Broker reading the address and that Broker's peers, so it names the same agent on every Broker that is that Broker or its peer. A display address names it by alias; each Broker reports its own alias and every Broker shows it unchanged, so a host has one display name everywhere, and because aliases are not unique a display address resolves only when exactly one agent matches. The receiver's Broker composes a message's sender field from the link the message arrived on, and a reply copied from it reaches the sender's Broker by the prefix after `#` ([ADR-two-agent-addresses](../adr/adr-two-agent-addresses.md)).

Only the identity key, the peer table, the name-owner table, the configuration, the directory and the audit log are written to a system or user Broker's disk, and no ephemeral peer is among the peer table's entries written; a pre-provisioned static key and the relay API keys are items in the configuration. An embedded Broker without a persistence directory writes none of them and keeps them in memory; one with a persistence directory writes them there, in the file names and formats of a user Broker's data directory ([config](modules/design-config.md)). Agents, topic membership, links, relay registrations and messages are not written to the Broker's disk; after a Broker restart they are restored by the adapters registering again, by the links exchanging again and by the relay client registering again. A relay writes its users and keys file, its status record file and nothing about what it carries.

### Design Mainline

| Problem | Mechanism | Where it is specified |
|---|---|---|
| Reach agents of different kinds without the Broker knowing what program an agent is | An agent is a registration an adapter holds on the local interface; the Broker hands each message to that adapter over the same stream and maps the adapter's report of accepted, not accepted or uncertain onto success, not delivered or unknown ([ADR-agents-as-adapter-registrations](../adr/adr-agents-as-adapter-registrations.md), [ADR-inbox-write-is-success](../adr/adr-inbox-write-is-success.md)) | [adapter](modules/design-adapter.md), [broker](modules/design-broker.md) |
| Let a program outside the module become an adapter without reimplementing the runtime | The local interface's contract, client and adapter runtime move under `pkg/peers`, the runtime becoming the SDK, with persistence left to the program through a store interface ([ADR-agent-sdk-under-pkg](../adr/adr-agent-sdk-under-pkg.md), [ADR-sdk-persistence-by-program](../adr/adr-sdk-persistence-by-program.md)) | [sdk](modules/sdk/design-sdk.md), [adapter](modules/design-adapter.md) |
| Let programs in Python and TypeScript become adapters with the Go SDK's behaviour | Native SDKs that generate their messages and clients from the local interface's proto and implement the SDK contract, each checking the answering account on a socket it opens itself, all held to one conformance suite run against a running Broker ([ADR-native-sdks-over-local-interface](../adr/adr-native-sdks-over-local-interface.md), [ADR-sdk-account-check-on-own-socket](../adr/adr-sdk-account-check-on-own-socket.md), [ADR-sdk-conformance-suite](../adr/adr-sdk-conformance-suite.md)) | [sdk](modules/sdk/design-sdk.md), [sdk-python](modules/sdk/design-sdk-python.md), [sdk-typescript](modules/sdk/design-sdk-typescript.md), [sdk-conformance](modules/sdk/design-sdk-conformance.md) |
| Keep an agent's identity across restarts of its adapter, and make a Claude Code agent's disambiguator the identifier Claude Code displays | The agent ID is one hash over the caller's account and the stable identifier string, or over an inbox socket path the caller's account owns, the same input Claude Code hashes ([ADR-agent-identity-from-stable-identifier](../adr/adr-agent-identity-from-stable-identifier.md)) | [broker](modules/design-broker.md), [adapter](modules/design-adapter.md) |
| Claude Code: Know a Claude Code session's name, status and end without the Broker reading any account's files | The session's own MCP adapter reads its record in the session registry, reports the normalized name and the status, and ends its registration when the session ends ([ADR-register-through-mcp-server-process](../adr/adr-register-through-mcp-server-process.md)) | [mcpserver](modules/design-mcpserver.md), [inbox](modules/design-inbox.md) |
| Claude Code: Deliver into a Claude Code session that does not know this system exists, and let an idle session start processing on its own | The session's own MCP adapter, a child of the session, writes one signed frame into the session's inbox socket, presenting the child token when its environment has one ([ADR-inbox-write-by-mcp-adapter](../adr/adr-inbox-write-by-mcp-adapter.md)) | [mcpserver](modules/design-mcpserver.md), [inbox](modules/design-inbox.md) |
| Let a person take part as an agent, with a conversation that survives the program | The command-line client runs one chat session as one agent, restores its membership after every registration, and keeps the session and its message record under the account's `~/.peers/chat/` | [chat](modules/design-chat.md) |
| Limit who can see whom without leaking topic names to unrelated peers | Use topics as the scope of visibility ([ADR-topic-scoped-visibility](../adr/adr-topic-scoped-visibility.md)); the two ends of a link exchange salted digests of topic names and exchange rosters only for topics whose digests match ([ADR-salted-topic-digest](../adr/adr-salted-topic-digest.md)) | [topic](modules/design-topic.md) |
| Confirm the other side's identity without a certificate authority | Self-signed certificates; on first connection each side proves its certificate fingerprint to the other with the pairing key, and afterwards only saved fingerprints are trusted ([ADR-pairing-key-trust](../adr/adr-pairing-key-trust.md)) | [pairing](modules/design-pairing.md) |
| Keep two-way communication when only one side is reachable | One bidirectional stream, established by the side that initiated pairing and re-established after a disconnect, with both directions equal once established ([ADR-grpc-stream-links](../adr/adr-grpc-stream-links.md), [ADR-initiator-redials](../adr/adr-initiator-redials.md)) | [link](modules/design-link.md), [pairing](modules/design-pairing.md) |
| Connect two Brokers when neither can reach the other | The target holds a relay registration as an event stream over the relay's HTTP control plane; the dialer sends a dial request naming the target's rendezvous id there; the target receives a dial notification and accepts or declines; the two open data connections as WebSockets carrying one-time relay tokens, and the relay splices them while the link's TLS runs end to end ([ADR-connection-layer-relay](../adr/adr-connection-layer-relay.md), [ADR-relay-http-control-plane](../adr/adr-relay-http-control-plane.md)); direct candidates are tried first, and a relayed link moves to a direct connection when a periodic probe succeeds | [relay](modules/design-relay.md), [relayclient](modules/design-relayclient.md), [relayaddr](modules/design-relayaddr.md), [link](modules/design-link.md) |
| Stop an endpoint that is not the intended Broker, reached through a relay or at an address that names another host, from learning anything | Every dial that has an expected identity checks the other side's certificate inside the TLS handshake, before presenting this side's certificate; a pairing at a globally unique address whose endpoint matches none of the cards held for it fails ([ADR-advertised-address](../adr/adr-advertised-address.md), [ADR-card-mismatch-fails-pairing](../adr/adr-card-mismatch-fails-pairing.md)) | [link](modules/design-link.md), [pairing](modules/design-pairing.md) |
| Let a relay's administrator grant and revoke use of the relay without a network administration interface | Relay users and the hashes of their relay API keys live in a file on the relay host, administered through `peers-relay` by whoever can write it, and reloaded by the relay without a restart; the relay's control plane serves Brokers only and offers no administration ([ADR-relay-users-file](../adr/adr-relay-users-file.md), [ADR-relay-api-key-plain-hash](../adr/adr-relay-api-key-plain-hash.md)) | [relay](modules/design-relay.md) |
| Make a public Broker known to the whole connected network without letting a propagator forge it | Records signed by the publisher, with a version and an expiry time, reconciled hop by hop over links ([ADR-signed-directory-reconciliation](../adr/adr-signed-directory-reconciliation.md)) | [directory](modules/design-directory.md) |
| Give the final result when a send call returns, leaving no follow-up state | Sending is synchronous throughout, and the result is success, not delivered or unknown; the receiver deduplicates by message id; the system itself queues no messages ([ADR-synchronous-delivery](../adr/adr-synchronous-delivery.md)) | [broker](modules/design-broker.md) |
| Make a reply reach its sender, and make a host's name the same on every Broker, whatever aliases Brokers report | Two addresses per agent: the unique address locates by fingerprint prefix, the display address shows each Broker's own alias; the receiver's Broker composes the sender field as display address, `#` and the sender's fingerprint prefix, and a send reads the Broker only from the prefix after `#` ([ADR-two-agent-addresses](../adr/adr-two-agent-addresses.md)) | [broker](modules/design-broker.md), [mcpserver](modules/design-mcpserver.md) |
| Provide both administrator-supplied services and self-service for unprivileged accounts on one host, without a parameter that can name the wrong level | Two levels, beside the embedded form; the account that runs a command decides the level it acts on and the Broker it talks to, and a service runs at the level of the account the service manager starts it as ([ADR-broker-deployment-modes](../adr/adr-broker-deployment-modes.md), [ADR-level-from-account](../adr/adr-level-from-account.md)) | [service](modules/design-service.md), [localclient](modules/design-localclient.md), [broker](modules/design-broker.md) |
| Let a session take part where no Broker is installed, with concurrent sessions of one account isolated and nothing left on the host | An embedded Broker inside the MCP server process, reached through an in-process socket pair, storing in memory or in a persistence directory ([ADR-broker-deployment-modes](../adr/adr-broker-deployment-modes.md)) | [broker](modules/design-broker.md), [mcpserver](modules/design-mcpserver.md), [localclient](modules/design-localclient.md), [config](modules/design-config.md) |
| Keep Brokers that pair with short-lived sessions from accumulating dead peers | The session's Broker declares itself ephemeral in the pairing handshake; the other side keeps it in memory and removes it after `link.reconnect_grace` ([ADR-ephemeral-peer](../adr/adr-ephemeral-peer.md)) | [pairing](modules/design-pairing.md), [broker](modules/design-broker.md) |
| Let two hosts pair by default without several Brokers on one host displacing each other | Listen on all local addresses under the default configuration; when the listen address cannot be bound, do not switch automatically, a foreground run fails to start and a service run enters a degraded run with local features working ([ADR-listen-by-default](../adr/adr-listen-by-default.md), [ADR-degraded-run](../adr/adr-degraded-run.md)) | [broker](modules/design-broker.md), [link](modules/design-link.md), [config](modules/design-config.md) |
| Tell other Brokers where to connect to a Broker that listens on all addresses or is reachable only through relays | The advertised address list holds up to 8 direct items and up to 4 relay items, one for each relay the Broker is set to register at; the acceptor tells it to the dialer in the handshake reply, `Hello` and `PeerInfo`, and a public Broker signs it into its card; a received list over either cap is refused as a whole; items of an unknown kind are skipped ([ADR-advertised-address](../adr/adr-advertised-address.md)) | [config](modules/design-config.md), [link](modules/design-link.md), [pairing](modules/design-pairing.md), [directory](modules/design-directory.md) |
| Determine who is calling and who may perform management operations when several accounts share a Broker | The caller's account is taken from the credentials of the process on the other end of the local socket (process credentials); a management operation on a system Broker requires that the caller's account have write permission on the configuration file, and an embedded Broker, which only the MCP server process that runs it reaches, checks none ([ADR-management-by-config-file-permission](../adr/adr-management-by-config-file-permission.md)) | [broker](modules/design-broker.md) |
| Let a user control reading and changing configuration separately, and investigate later | Split reading and writing into different tools with a read-only attribute, and write an audit log entry on every change ([ADR-config-through-tools](../adr/adr-config-through-tools.md)) | [mcpserver](modules/design-mcpserver.md), [config](modules/design-config.md) |
| Update the binary several services run without leaving a level on mixed versions | `peers update`, run in a terminal at one level, saves the binary and definitions, replaces the binary, has the new binary rewrite the level's definitions, restarts the services that were running and rolls everything back unless each reports the new version within 60 seconds ([ADR-self-update](../adr/adr-self-update.md), [ADR-post-update-contract](../adr/adr-post-update-contract.md), [ADR-launchd-definition-loaded-on-restart](../adr/adr-launchd-definition-loaded-on-restart.md)) | [update](modules/design-update.md), [service](modules/design-service.md) |

## Module Dependency Graph

```mermaid
graph TD
    cmd[cmd/peers] --> broker
    cmd --> mcpserver
    cmd --> chat
    cmd --> sdk[pkg/peers]
    pysdk[sdk/python] -.->|generated from local.proto| localpb
    tssdk[sdk/typescript] -.->|generated from local.proto| localpb
    cmd --> relay
    cmd --> service
    cmd --> update
    cmd --> localclient[pkg/peers/localclient]
    cmd --> relayaddr[pkg/relay/relayaddr]
    cmd --> config
    cmd --> progname
    broker --> localpb[pkg/peers/localpb]
    broker --> deliverpb
    deliverpb --> localpb
    broker --> topic
    broker --> directory
    broker --> link
    broker --> pairing
    broker --> relayclient
    broker --> relayproto[pkg/relay/relayproto]
    broker --> envelope[pkg/peers/envelope]
    broker --> update
    broker --> runlog
    broker --> config
    broker --> accountdb
    broker --> procsig
    broker --> relayaddr
    mcpserver --> sdk
    broker --> progname
    mcpserver --> adapter
    mcpserver --> localclient
    mcpserver --> inbox
    mcpserver --> envelope
    mcpserver --> localpb
    mcpserver --> relayaddr
    mcpserver --> netdial
    mcpserver --> procsig
    chat --> sdk
    chat --> adapter
    chat --> localclient
    chat --> envelope
    chat --> localpb
    sdk --> localclient
    sdk --> localpb
    sdk --> envelope
    localclient --> localpb
    peerstest[pkg/peers/peerstest] --> localpb
    inbox --> envelope
    topic --> link
    topic --> envelope
    directory --> link
    directory --> pairing
    directory --> config
    directory --> relayaddr
    link --> pairing
    link --> relayclient
    link --> config
    link --> relayaddr
    link --> netdial
    pairing --> config
    pairing --> relayaddr
    relayclient --> relayproto
    relayclient --> config
    relayclient --> relayaddr
    relayclient --> netdial
    relayclient --> relayws[pkg/relay/relayws]
    relayserver[pkg/relay]
    relay --> relayproto
    relay --> relayserver
    relay --> relayaddr
    relay --> update
    relay --> runlog
    relay --> procsig
    relay --> accountdb
    relayproto --> relayaddr
    relayserver --> relayproto
    relayserver --> relayaddr
    relayserver --> relayws
    update --> service
    update --> config
    update --> procsig
    update --> progname
    service --> config
    service --> accountdb
    service --> procsig
    service --> progname
    config --> relayaddr
    config --> relayproto
    config --> accountdb
    relayws
```

Arrows point from user to provider. Packages of this project reference only along the arrows; the standard library, external dependencies and vendored source under `third_party` are not subject to this. `envelope`, `relayaddr`, `relayws`, `runlog`, `accountdb`, `procsig`, `netdial` and `progname` are leaves that reference only the standard library: `envelope` holds the name, signature and frame-size rules every agent and message share, `relayaddr` the relay address and rendezvous id spellings a Broker and a relay must compute identically, `relayws` the WebSocket framing of a relay's data connections, which dials nothing, `runlog` the run log handler the Broker and the relay share, `accountdb` the account-database lookup, `procsig` the checked process signal, `netdial` the TCP dial every connection to another Broker or relay and the MCP adapter's delivery to an opencode background service go through, and `progname` the program names and the links that carry them. `relayserver`, `relayaddr`, `relayproto` and `relayws`, and the SDK `sdk` with its subpackages `localpb`, `localclient`, `envelope` and `peerstest`, are the reusable packages under `pkg/`, outside `internal/`, so that programs outside this module can import them, and they reference no package under `internal/`. `envelope` stays a leaf, and so does `localpb`. No package has an arrow to `peerstest`: it is a test-only package, which any package's test files may import and no non-test file may, as for the testkit, and the dependency check tests test imports against this rule; the internal testkit is itself imported only by test files, so its own files may import `peerstest`. `relayserver`, the relay engine, is the package `relay` at `pkg/relay` and references only the standard library, `relayproto`, `relayaddr` and `relayws`; those three are its subpackages under `pkg/relay/` and none references the engine; `relayproto`, the wire contract of relay protocol version 2, references only `relayaddr`. `relay` imports the engine under the name `relayserver`, because both packages are named `relay`. `config` references only `relayaddr`, `relayproto` and `accountdb`, to canonicalize relay addresses, to check the form of a relay API key and to obtain an account's home directory. `cmd/peers`, `broker` and `mcpserver` reference `relayaddr` only to write relay addresses for people without `:443`, through `relayaddr.Display`. Packages under `internal/testkit` are referenced only by `_test.go` files; a non-test file referencing one is rejected by the dependency check. `link` provides only an authenticated frame channel and does not parse topic or directory frames; `topic` and `directory` each register their own frame kinds with `link`. `mcpserver` references `netdial` for the opencode agent type's synthetic delivery, whose HTTP client dials only a loopback IP address through `netdial.DialContext`. The dashed arrows from `sdk/python` and `sdk/typescript` are code generation from `local.proto`, not references: the Python and TypeScript SDKs reference no Go package, no Go package references them, and the dependency check, which reads Go packages, does not see them.

`localpb` and `deliverpb` are `broker`'s proto packages, listed as separate nodes in the graph; `localpb` is at `pkg/peers/localpb` and is the local interface's contract. `deliverpb` carries cross-Broker delivery frames and is referenced only by `broker`. The MCP adapter and the command-line client reference `localpb`, never the `broker` package; they run in other processes, except that `cmd/peers` runs an embedded Broker inside `peers mcp`. `relayclient` references nothing of `relay`: it speaks relay protocol version 2 through `relayproto` and `relayws`, and `link` references `relayclient` only for its error type; `relayclient` references neither `link` nor `pairing`. `relay` references none of the Broker's runtime packages (`broker`, `link`, `pairing`, `directory`, `topic`, `relayclient`, adapters) and reads no Broker file; `update`, which it uses for the version check, brings `service` and `config` into its build without the relay reading a Broker configuration key. `service` references neither `broker` nor `relay`: `cmd/peers` injects the readiness probes and the relay's paths, templates, address check and status reader, since `relay` → `update` → `service` would otherwise close a cycle. The `lookupgate` subpackage inside the `broker` package is the account-database lookup gate shared by `broker` and the configuration access check, so that one process runs at most 4 getent lookups at a time; it depends only on the standard library and belongs to the `broker` node.

Collaboration that has no arrow in the graph but is needed at run time is done by `broker` through interface injection or forwarding. Interface injection is used for `pairing`: initiating a handshake requires dialing and unpairing requires closing a link, which `link` implements and `broker` hands to `pairing` as an interface during assembly; `broker` also gives `pairing` the directory's cards by address for the card check and the relay client's "a relay registration is held" query. The relay client and `link` reference each other through `broker`: the relay client is `link`'s relay dialer through `link.RelayDialer`, and the accepted relayed connections reach `link.AcceptRelayed` through a callback bound late. The other collaborations are forwarding: `broker` subscribes to configuration changes and notifies `link`, `directory` and the relay client; the advertised address list a card carries is passed by `broker` to `pairing` to record as candidate addresses, and a change in the local advertised address list is announced by `broker` to `link` and `directory`; public topic declarations are calls `broker` makes to the relevant packages in turn.

`cmd/peers` assembles the embedded Broker inside `peers mcp` and hands `mcpserver` an injected in-process dialer, which `mcpserver` passes to `localclient` through the SDK's `ClientOptions.Dial`, so `mcpserver` still references no part of `broker` and the graph gains no arrow for it; the relay entries the embedded Broker takes are `config` values that `cmd/peers` builds over its existing arrow to `config`, which `peers relay` and the command wiring already use ([broker](modules/design-broker.md), [mcpserver](modules/design-mcpserver.md)).

`cmd/peers` is the assembly entry point and has no design document of its own. It is one binary with three program names chosen by the base name of argv[0]: `peers` runs the client tree, `peers-broker` the Broker service's administration tree and `peers-relay` the relay service's, and any other base name runs the client tree ([ADR-program-names](../adr/adr-program-names.md)). Shell completion and man pages are generated per program name; the pages of `peers-broker` and `peers-relay`, every subcommand included, are in man section 8 and the client's pages in section 1, so a client page and a program page that share a command path are different files, and the generator fails on a duplicate page name within a section. The commands are specified where their behaviour is: `peers-broker run`, the Broker-facing terminal commands and their exit codes in [broker](modules/design-broker.md), service installation and control and `peers uninstall` in [service](modules/design-service.md), `peers update` in [update](modules/design-update.md), `peers-relay` in [relay](modules/design-relay.md), the client's `peers relay` in [broker](modules/design-broker.md), `peers chat` in [chat](modules/design-chat.md) and `peers mcp` in [mcpserver](modules/design-mcpserver.md). The `peers-broker status` and `peers-broker audit` clients live in `termcmd`, a subpackage of `mcpserver` that selects the Broker through `localclient`, and `pairingprompt`, which generates the pairing connection prompt, is also its subpackage, without changing the dependency graph. The terminal commands write each `--json` document through `termcmd.WriteJSON`, the single writer, and `termcmd` imports its parent `mcpserver` for the `BrokerOut` shape that `broker list` reuses; both sit inside one module node, so the graph gains no arrow, and `mcpserver` does not import `termcmd`. The command line is built with cobra, which generates the command tree, help groups, usage and shell completion ([ADR-cli-framework](../adr/adr-cli-framework.md)); cobra is an external dependency of `cmd/peers` and does not appear in the project package dependency graph.

## Logical Deployment Architecture

```mermaid
graph LR
    subgraph hostA[Host A: system Broker]
        subgraph acctA1[Account 1]
            sessionA1["agent session (Claude Code, Codex, opencode)"] -->|standard input and output| mcpA1[MCP adapter]
            mcpA1 -.->|inbox socket, as the session's child| sessionA1
        end
        subgraph acctA2[Account 2]
            personA2[person at a terminal] --- chatA2[peers chat]
            chatA2 --- chatdirA2[(~/.peers/chat)]
        end
        mcpA1 -->|local socket, registration stream| brokerA[system Broker]
        chatA2 -->|local socket, registration stream| brokerA
        brokerA --- diskA[(system configuration and data)]
    end
    subgraph hostB[Host B: user Broker behind NAT]
        subgraph acctB1[Account 3]
            sessionB1["agent session (Claude Code, Codex, opencode)"] -->|standard input and output| mcpB1[MCP adapter]
            mcpB1 -.->|inbox socket| sessionB1
            mcpB1 -->|local socket| brokerB[user Broker]
            cliB[terminal command] -->|local socket| brokerB
            brokerB --- diskB[(account configuration and data)]
        end
    end
    subgraph hostC[Host C: relay service]
        gatewayC[gateway, optional] --> relayC[relay]
        relayC --- usersC[(relay configuration, users and keys file)]
    end
    subgraph hostD[Host D: CI runner with an embedded Broker]
        sessionD["agent session (Claude Code, Codex, opencode)"] -->|standard input and output| mcpD[MCP adapter with embedded Broker]
        mcpD -.->|inbox socket| sessionD
    end
    mcpD ==>|registration stream, accept, data connection| gatewayC
    brokerA ==>|registration stream, accept, data connection| gatewayC
    brokerB ==>|dial, data connection| gatewayC
    brokerB -.->|link TLS end to end, carried by the relay| brokerA
```

A system Broker runs as root, at most one per host, serving the accounts on the host permitted to connect to its local socket (`REQ-broker-config-018`, `REQ-broker-config-027`). A user Broker runs as an ordinary account and serves only agents of that account (`REQ-broker-config-019`); several accounts on one host may each run one. An embedded Broker runs inside the MCP adapter of one session, serves that session's agent alone, has no local socket, no listening address and, without a persistence directory, no disk; it reaches other Brokers only through connections it opens, dialing direct or relay addresses as dialer and holding relay registrations so that it can accept pairing and links through a relay, which makes the intended topology a star around a relay (`REQ-embedded-broker-004`, `REQ-embedded-broker-005`). At most one system or user Broker per account, plus any number of embedded Brokers (`REQ-broker-config-013`, `REQ-embedded-broker-013`). Each instance on one host has its own identity, peer table, directory, configuration and audit log, is an independent Broker in the connected network, and pairs on its own. A relay service runs at a level the same way, has its own configuration file, users and keys file and data directory, and runs on a host whether or not a Broker runs there (`REQ-broker-config-089`, `REQ-broker-config-090`).

Every adapter runs as the account whose agents it holds. A Claude Code session's MCP adapter is started by Claude Code as a child of the session, has the same lifetime as the session, reads its own session's record and writes into its own session's inbox socket; the command-line client is run by the person and stores its chat sessions in that account's home directory. The Broker reads no session registry and writes into no agent; the only process a system Broker starts with another account's identity is the configuration access check, which switches only its effective identity to test one permission. A link is the only connection between two Brokers. In the diagram B is the dialer and cannot reach A, which is behind NAT as well: A holds a relay registration at C, B dials A's rendezvous id there, and C joins B's data connection to the one A opens for that dial; once the link is established A and B are equal on it, and C copies bytes it cannot read.

The relay listens in one of two deployments. Behind a gateway the gateway terminates TLS towards the Brokers and forwards HTTP/1.1 to the relay, which listens with plain HTTP on the loopback interface by default and trusts the gateway's client-address header only when the gateway's address is in `relay.trusted_gateways`. Without a gateway the relay terminates TLS itself with a self-signed certificate it generates and renews, which a Broker accepts only through its relay entry's self-signed trust control.

## Physical Deployment Architecture

| Process | How it is started | Count | Listens |
|---|---|---|---|
| system Broker, `peers-broker run` as root | Started by the system service an administrator installs with `sudo peers-broker install` | At most one per host | Local socket; the TCP address given by `broker.listen` |
| user Broker, `peers-broker run` as an account | Started as a service the user installs (the Broker starts right after installation and thereafter on login), or started by the user in a terminal | At most one per account | Local socket; the TCP address given by `broker.listen` |
| relay, `peers-relay run` | Started by the relay service installed with `[sudo ]peers-relay install`, as the relay account at the system level and as the account at a user level; installed without starting while its configuration does not set `relay.address` | At most one per level | The TCP address given by `relay.listen`; none while holding |
| configuration access check, `peers internal access-check` | Spawned by the system Broker each time it judges a caller's permission on the configuration file, running as root and switching only the effective identity to the caller's account, exiting after the check; at most 8 at once, at most 2 per account, with account lookups and caller-name lookups sharing the process-wide 4 getent slots | On demand | None |
| MCP adapter, `peers mcp --agent-type claude-code` | Started by Claude Code according to the session's MCP configuration, as a child of the session | One per session, and one more for each subagent definition that declares it | None |
| MCP adapter, `peers mcp --agent-type codex` | Started by Codex's managed app-server daemon, as its child; it outlives the TUI's exit | One per session thread, holding one registration from the session's first tool call until the daemon ends the process | None |
| MCP adapter, `peers mcp --agent-type opencode` | Started by opencode's background service, as its child | One per working directory, holding one registration per session from the session's first tool call until the process ends | None |
| embedded Broker, inside `peers mcp --agent-type claude-code --embedded-broker` | Started with the MCP adapter by Claude Code, in the same process | One per MCP server process that selects it | None |
| command-line client, `peers chat new` or `peers chat resume` | Run by a person in a terminal, or by automation with its line mode | At most one per chat session | None |
| `peers update` | Run by the user in a terminal, as root for the system level; runs the new binary's `peers internal post-update` once | At most one per level | None |
| other terminal commands, e.g. `peers-broker status`, `peers-relay key issue` | Run by the user | On demand | None |

The `peers` binary is installed in one directory with two relative symbolic links beside it, `peers-broker` and `peers-relay`, which run that binary under their program names ([ADR-program-names](../adr/adr-program-names.md)); a service definition starts the binary through its link.

Under the default configuration of a system or user Broker `broker.listen` is `:17443`, and the Broker listens on port 17443 of all local addresses, including IPv6 addresses when IPv6 is enabled ([ADR-listen-by-default](../adr/adr-listen-by-default.md), `REQ-broker-config-028`); a relay listens by default with `relay.tls: self_signed` on `:443` when `relay.address` names no port and on `:17444` when it names one, and on `127.0.0.1:17444` with `relay.tls: off`. These ports are only values in the default configurations, and the code special-cases no port. When a second account's Broker on the same host starts under the default configuration, the listen address is already taken: on a fresh install or reinstall, the pre-check finds the address taken by another process, the installation fails and registers no service (`REQ-broker-config-103`); for an already installed service started later, the service enters a local-only degraded run, and a foreground start fails to start and reports the address unavailable, leaving the user to switch to another address or port in the startup parameter `--listen` or the configuration (`REQ-broker-config-024`, `REQ-broker-config-025`, `REQ-broker-config-058`). `--listen` applies only to the current run and does not read or write the configuration file; during it, a call through a tool that changes the listen address fails (`REQ-broker-config-029`). Other Brokers connect to a Broker using its advertised address list: by default the addresses of the interface holding the default route, each paired with the listen port, followed by one relay address for each relay the Broker is set to register at ([ADR-advertised-address](../adr/adr-advertised-address.md), `REQ-broker-config-030`, `REQ-broker-config-077`). A Broker whose listen address is empty listens on no TCP address and is reached only through its relay registrations.

The locations of the files depend on the level: the Broker's are in [config](modules/design-config.md), and the service definitions, the relay's files and the chat session directory are in [service](modules/design-service.md). A user installation's configuration, data and audit log are under the account's `~/.peers/`, and a system installation's under `/etc/peers/`, `/var/lib/peers/` and `/var/log/peers/`; the relay's configuration file and users and keys file sit beside the Broker's in the same level's configuration directory, owned by root with the relay group and mode `0640` at the system level and by the account at a user level. The runtime directory holds the local socket, the account lock (the lock file guaranteeing at most one system or user Broker instance per account), the relay's lock and status record file, and the lock that allows one `peers update` per level; it depends only on the account and the state of the file system, never on the level, the configuration or environment variables. A service is a launchd daemon on macOS and a systemd system unit on Linux at the system level, and a launchd user agent or a systemd user unit at a user level; installation starts the service and waits until it is ready, and removal stops it and removes its definition, keeping its configuration and data unless `peers uninstall --purge` removes them.

An MCP adapter started with `--embedded-broker` uses only its own embedded Broker and selects nothing; no terminal command and no other adapter reaches an embedded Broker, and the Broker a command selects is unaffected by any embedded Broker on the host ([localclient](modules/design-localclient.md)). Other adapters and terminal commands that talk to a Broker select it in a fixed order: the user Broker running under the caller's account, then the system Broker; run as root, the system Broker. An installed user Broker that is not running does not count. When none answers, an adapter's calls return an error stating that no Broker is available and how to start one, and it keeps trying the same selection in the background; nothing starts a Broker on the caller's behalf ([localclient](modules/design-localclient.md), `REQ-broker-config-026`, `REQ-broker-config-098`, `REQ-broker-config-099`).

## Data Flow

A cross-host send to a Claude Code session passes along the following path; a relay appears only when the link is relayed.

```mermaid
sequenceDiagram
    participant M as Sender model
    participant TA as Sender's MCP adapter
    participant BA as Broker A
    participant R as Relay (relayed link only)
    participant BB as Broker B
    participant TB as Target's MCP adapter
    participant S as Target session
    M->>TA: send_message(to, message)
    TA->>BA: Send
    BA->>BA: Check frame size, parse the address, check visibility
    BA->>R: Deliver inside the link's TLS
    R->>BB: the same bytes
    BB->>BB: Deduplicate, check visibility, compose the sender field
    BB->>TB: delivery (delivery id, message id, sender field, body, time limit)
    TB->>S: Write one frame into the inbox socket
    TB-->>BB: delivery_report: accepted, not accepted or uncertain
    BB-->>R: DeliverResult (success or error)
    R-->>BA: the same bytes
    BA-->>TA: Success, not delivered or unknown
    TA-->>M: Result
```

Visibility is checked once at each end of the link: Broker A against the roster of B it holds, and Broker B against the roster of A it holds and its local membership. The delivery request carries no sender alias; Broker B composes the sender field from the alias Broker A reported on the link and A's fingerprint prefix. The target's adapter decides what accepting means: the MCP adapter accepts once the frame is written into its session, and the command-line client once the message is shown and recorded. Broker B retries within the budget only after a report that the adapter did not accept the message; an uncertain report, or a stream that ends after the hand-off, makes the result unknown. When Broker A gets no definite reply, the result is "unknown" rather than "not delivered". When the target is local, the link round trip is omitted and the Broker checks and hands the message to the target's adapter directly (`REQ-agent-messaging-028`).

## Cross-Cutting Design

### Error Model

Every error carries a stable error code and a description for the model. The description begins with a phrase stating the result: a send that definitely did not reach the target's adapter begins with `Not sent`, one that cannot be determined begins with `Delivery unknown`, and a failed pairing begins with `Not connected`, so that the model does not take a failure or an unknown as success. For an error returned by a link peer, when the code is within the set the receiver may return, the original code is kept and the description is relayed by the local side by quotation, indicating which Broker produced it; a code outside the set is treated as `delivery_unknown`.

Error codes are a closed set:

| Error code | Meaning | Produced by |
|---|---|---|
| `invalid_argument` | A parameter is missing, malformed or not allowed, a registration statement breaks its rules, or the current configuration does not allow the call | Various modules |
| `too_large` | The message, encoded into an inbox frame, exceeds the limit | `broker` |
| `not_found` | The Broker part, name, disambiguator, topic or peer does not exist | `broker`, `pairing` |
| `ambiguous` | The address matches several visible agents, on one Broker or on several Brokers reporting one alias; or a fingerprint prefix names several Brokers; or the Broker part is one Broker's alias and another's fingerprint prefix (`REQ-agent-messaging-101`); or a `Disconnect` value names several peers (`REQ-broker-pairing-057`) | `broker` |
| `not_visible` | The caller and the target share no topic | `broker` |
| `peer_unreachable` | The link is not established and the delivery request was never sent; or during pairing the other side's direct address cannot be connected | `broker`, `link`, `pairing` |
| `inbox_unwritable` | It is certain that the target's adapter did not accept the message, or the target agent was removed; the name stays for compatibility with peers of earlier releases | `broker` |
| `delivery_unknown` | It cannot be determined whether the target's adapter accepted the message | `broker` |
| `pairing_rejected` | The pairing key is invalid or expired, verification failed, attempts are too frequent, or the endpoint at a globally unique address matches none of the cards held for it | `pairing` |
| `permission_denied` | The caller's account lacks the read or write permission on the Broker's configuration file that the call requires, or a registration names an inbox socket or identity of another account | `broker` |
| `broker_offline` | A peer delivery is refused while this Broker is offline | `broker` |
| `broker_degraded` | A call uses a feature unavailable during a degraded run | `broker` |
| `not_registered` | The call needs an agent identity that is invalid or belongs to another account; or, as an event on a registration stream, the Broker runs diagnostics only | `broker`, adapters |
| `version_mismatch` | The protocol version of the local interface or the link is incompatible, or a client of an earlier release uses the removed registration call | `broker`, `link`, `localclient` |
| `quota_exceeded` | A quota is full: a limit on the number of directory records, topics or an account's agents, too frequent topic changes, or a peer's inbound quota | `broker`, `directory`, `topic` |
| `relay_failed` | A pairing through a relay failed for one of the relay reasons, which `relay_reason` names, or named a relay this Broker has stopped using | `broker`, from `relayclient` and `link` |
| `internal` | An internal error not of the kinds above | Various modules |

### Interface Contract Conventions

Cross-module binary interfaces are fixed by the proto definitions of each package. The proto packages are `pkg/peers/localpb`, `internal/broker/deliverpb`, `internal/link/linkpb`, `internal/pairing/pairingpb`, `internal/topic/topicpb` and `internal/directory/directorypb`; one proto per directory, the proto package name being the directory path relative to the repository root separated by dots (such as `internal.link.linkpb`), with one exception: `localpb` sits at `pkg/peers/localpb` and keeps the proto package `internal.broker.localpb`, because the gRPC method paths carry it. The generated Go code is placed in the same directory as the proto and committed to the repository. The Python and TypeScript SDKs generate their messages and clients from `pkg/peers/localpb/local.proto` itself, keeping its proto package, and commit the generated code under their own source trees; `make gen-check` compares every generated tree with a fresh generation. Proto packages reference each other only along the module dependency direction; there is no shared address package: `localpb`, `linkpb`, `pairingpb` and `directorypb`, which carry advertised addresses, each define an `AdvertisedAddress` message, while `topicpb` and `deliverpb` do not. A directory record's payload is the `RecordBody` message defined by `directorypb`, the record's `raw` is its serialized result, and the signature is computed over `raw`.

Frame `kind` values are divided into numbered ranges by package, and the allocation is closed:

| Range | Owning package |
|---|---|
| 1-99 | link (`linkpb`) |
| 100-199 | pairing (`pairingpb`) |
| 200-299 | topic (`topicpb`) |
| 300-399 | directory (`directorypb`) |
| 400-499 | `broker`'s delivery package (`deliverpb`) |

kind constants are written by hand in a `kind.go` inside the corresponding proto package directory, not as a proto enum, so that a peer can receive an unknown kind without enum conversion. The payload message of each kind and its category (status frame, request frame or reply frame) are in [link](modules/design-link.md), [topic](modules/design-topic.md), [directory](modules/design-directory.md), [pairing](modules/design-pairing.md) and [broker](modules/design-broker.md).

The protocol versions are the local interface version `localpb.ProtocolVersion` for the local `Local` service, the link version `linkpb.ProtocolVersion` for the link handshake, and the relay protocol's version as the path prefix `/v2/` and `versions` in `GET /v2/info` ([relayproto](modules/design-relayproto.md)); there is no relay ALPN, and version 2 does not interoperate with version 1. Pairing frames travel on the link stream and are covered by the link version; pairing has no version constant of its own. Pairing happens before the link's `Hello`, so `PairRequest` carries the sender's link version in field 4, and the acceptor compares it before looking up the key, so that two sides of different versions do not misreport a version incompatibility as an invalid key. Adding a kind, a call, a message or a field is a compatible change and does not raise a version; only changing the meaning of an existing kind or existing field raises it. The local interface is at version 1 and registers agents through `RegisterAgent`; the `Register` call remains only to refuse a client of an earlier release with `version_mismatch` and a text saying how to reconnect it. Appending a value to an existing enum is likewise a compatible change, such as the expired-key reason appended to pairing rejection reasons; an old version handles an unknown value by each module's own rule, and `pairing` treats it as a protocol error. A removed field or call keeps its number reserved. Version comparison and handling of incompatibility are in [broker](modules/design-broker.md), [link](modules/design-link.md) and [relay](modules/design-relay.md).

Equal versions are compatible; an omitted version is treated as incompatible, and both ends compare the version the other reports. The handshake's own numbering and meaning stay fixed across all versions: the local `Hello` request and reply each carry the version in the first field, the `Status` call of the local service with the meaning of `current_version` (field 4) and `degraded` (field 6) in its reply and the rule that a client may call `Status` without a preceding `Hello`, the three original fields of `ErrorDetail`, value 13 of `version_mismatch` among the error codes, the version field of the link `Hello`, the `reason` field of `Reject` and its value 1 for "protocol version incompatible", and the pairing `PairRequest`'s `protocol_version` (field 4) and value 5 for "version incompatible" among `PairReject` reasons. If the handshake's own numbering or meaning changed, the two ends could not learn of their incompatibility.

The raise of the link protocol from version 1 to 2 is the first version raise that changes meaning. A new initiator can only get "invalid key" from an old acceptor: the old acceptor does not know field 4 and does not find the key by the old lookup. This asymmetry is unavoidable for a first raise; for later raises both ends compare as in the paragraph above, so the pairing stage can already report the version incompatibility.

Handling of unknown input is uniform: an unknown status frame or reply frame is dropped; an unknown request frame is answered with "unsupported", and the reply names the request's kind; unknown fields in a known frame are ignored; items of an unknown kind in the advertised address list are skipped one by one without affecting the rest ([link](modules/design-link.md), [pairing](modules/design-pairing.md)).

Local errors are placed in the details of a gRPC status, carrying exactly one `ErrorDetail` with the stable error code, a description for the model, the fingerprint of the Broker that produced the error, which is empty for a locally produced error, and for `relay_failed` the relay reason. A registration stream's `not_registered` during diagnostics only is not an error but an event on the stream, which stays open. Error code values and their mapping are in [broker](modules/design-broker.md). A cross-Broker delivery reply is `deliverpb`'s `DeliverResult`, whose `result` is a oneof of `delivered` and `error`, with `delivered` carrying `Delivered` and `error` carrying `localpb.ErrorDetail`; when the sender's Broker converts it into the `ErrorDetail` of the local `Send` reply, it fills in the fingerprint of the Broker that produced the error.

Fingerprints are 32 raw binary bytes on the wire, not a hex string; hex is for display only. The agent identity is placed in a request message field, not in gRPC metadata.

The advertised address message consists of a kind and an address; the kinds produced are `direct`, written `host:port`, and `relay`, written as a relay address `relay://<host:port>/<rendezvous id>`. The kind is a string rather than an enum, so that an unknown kind can be carried as is and skipped where used ([ADR-advertised-address](../adr/adr-advertised-address.md), [config](modules/design-config.md), [relayaddr](modules/design-relayaddr.md)).

The `--json` output of a terminal command is a second external contract, for scripts. A command given `--json` writes one compact JSON document on one line, whose first member is `format` with the value 1, and nothing else on standard output ([ADR-terminal-json-output](../adr/adr-terminal-json-output.md)). Removing or renaming a member, changing a member's type, unit or meaning, or leaving out a member that was always present is a breaking change and needs a new format. Member names are the names the MCP tools and the status record use for the same data, and otherwise snake_case. A string is written exactly, rather than cleaned as the text output cleans it: `\n`, `\r`, `\t`, `\b` and `\f` keep their short escapes, every other escaped character is `\uXXXX`, a character above U+FFFF is a surrogate pair, and the escaped set is the C0 controls, DEL, the C1 controls, U+2028, U+2029 and the format characters (Cf). A time is RFC 3339 UTC, a duration the form `peers-broker config set` accepts, and a relay address canonical with its port. Standard error and the exit code are those of the run without `--json`, and no error object is written; a configuration secret gives only whether it is set and a relay API key only its identifier and state. `cmd/peers` writes every document through `termcmd.WriteJSON`, which produces one compact document and a newline with HTML escaping off and the same escaping of control and format characters, and builds a document written in parts, such as the streamed audit, with `termcmd.EncodeJSONValue`.

### Authentication and Authorization Boundaries

| Boundary | Authentication | Authorization scope |
|---|---|---|
| Adapter, terminal command to user Broker | The local socket's permission is `0600`, and the Broker additionally checks with process credentials that the caller's account is the same as its own; the caller checks the answering account the same way before sending a byte | Every operation of the local interface |
| Adapter, terminal command to system Broker | The local socket's file permission decides which accounts can connect; the caller's account comes from process credentials; a uid with no account entry shares an unknown-account bucket, and a failed or timed-out lookup refuses the connection | Registration, listing, topic operations and sending have no precondition, with topic changes rate-limited per account, each account holding at most `broker.max_agents_per_account` agents and 256 local connections of at most 64 streams each, and the whole Broker holding at most 4096 local connections, of which at most 64 wait on an account lookup for at most 5 seconds each; reading configuration, audit and other accounts' agents in status requires read permission on the configuration file; changing configuration, generating a pairing key, and initiating or unpairing require write permission |
| MCP adapter to its embedded Broker | An in-process Unix socket pair created for the connection; the caller's account comes from the process credentials of the MCP server process itself, which the same-account rule admits | Every operation of the local interface, with no configuration-file permission check; the per-account connection and stream limits apply |
| Adapter to agent identity | The Broker derives the identity from the caller's account and the stated stable identifier string; when an inbox socket path is stated, the Broker itself checks with `lstat` that the socket is owned by the caller's account | A connection registers only agents of its own account. Any process of that account can register any identity of that account, and a message goes to the agent's earliest open registration |
| Broker to Broker | Mutual TLS, with the peer's certificate fingerprint in the peer table, or the pairing handshake completed within this connection; the same over a relayed connection, whose TLS runs end to end | Exchange rosters of shared topics and directory records, and deliver messages to visible agents |
| Broker to relay | TLS 1.3 to the address of a relay entry in the Broker's configuration, the relay's certificate verified inside the handshake against the system roots for the entry's host or, when the entry's self-signed trust control is on, accepted as a self-signed certificate that names that host and is within its validity period; a bearer relay API key on every control-plane request over HTTPS to the relay or its gateway; one-time relay tokens on the data connections; a registration signed with the Broker's identity key over a relay nonce, the relay's canonical address and the rendezvous id | The relay user's use of the relay within its limits; a registration only under the rendezvous id derived from the signing key |
| Relay administrator to relay | Write permission on the relay's users and keys file, root's alone at the system level and the account's at a user level; no network or local administration interface | Creating, disabling and removing relay users, issuing and revoking relay API keys |
| MCP adapter to its Claude Code session | Writes as a child process of the session, presenting the child token from its own environment when present and no token otherwise, never a token the session publishes for other processes | Decided by that session's inbound controls ([ADR-inbox-write-by-mcp-adapter](../adr/adr-inbox-write-by-mcp-adapter.md)) |
| Model to tool | Claude Code's permission settings | Each tool is authorized separately; this is independent of the Broker-side permission decision, and the operation runs only if both pass |
| `peers update`, `peers-broker`, `peers-relay`, `peers uninstall` | The account running the command | Its own user level; the system level only as root |

The caller's identity is not a parameter of any call, and the Broker does not trust the caller's statement: the stable identifier string and inbox socket path stated in a registration only feed the identity derivation, and the account always comes from process credentials, so no caller can register an agent whose identity belongs to another account. Process credentials are given by the operating system when the connection is established and read once when the connection is accepted; every call on that connection belongs to this account. What is identified is the account of the process, not a person or a model: any process of the same account can call with that account's permissions. A user Broker's configuration file belongs to its own account, so no permission decision is made, and an embedded Broker, which only the MCP server process that runs it reaches, makes none either ([ADR-management-by-config-file-permission](../adr/adr-management-by-config-file-permission.md)). A system Broker spawns, on each decision, a permission-check process that switches its effective identity to the caller's account and performs the actual access check on the configuration file, rather than inferring from permission bits; supplementary groups are read from the account database on each decision, so an account's group membership takes effect for the next call ([ADR-management-by-config-file-permission](../adr/adr-management-by-config-file-permission.md), `REQ-broker-config-021` through `REQ-broker-config-023`). When the check process reports a protocol version mismatch, the call fails with `internal`.

A Broker cannot verify the agent names and membership a peer reports and can only trust them; the scope of this trust is no wider. A peer cannot speak for an agent on another Broker: the sender in a delivery request must be in the roster the peer on this link sent, and the sender field is composed by the receiver from the fingerprint of the link the request arrived on and the alias that peer reported, never from the delivery request. An alias is unauthenticated display text: a peer may report any alias, including one another Broker reports, and only the fingerprint prefix in an address identifies a Broker. Authentication only determines who the peer is; it does not let it occupy local resources without bound: the Broker limits, per source, the status-frame queue, concurrent request handling, deduplication-table entries and the inbound quota per target agent one peer can occupy, and exceeding a limit affects only that peer ([ADR-peer-resource-limits](../adr/adr-peer-resource-limits.md)). Unauthenticated connections are limited per source, the connections a relay joins counting as one source per relay and dialer tag and, all tags together, under a limit per relay ([ADR-unauthenticated-connection-limits](../adr/adr-unauthenticated-connection-limits.md)).

The advertised address list an acceptor gives in the handshake reply, `Hello` and `PeerInfo`, and the list a card carries, are likewise unverified. They only decide where the dialer should dial; every dial to a known peer checks the expected fingerprint inside the TLS handshake before presenting this side's certificate, an address whose endpoint fails the check is abandoned, and a wrong address merely fails to connect; the local address a peer sees on the connection is not used ([ADR-advertised-address](../adr/adr-advertised-address.md)). A card is self-reported, so a card that lists another Broker's globally unique address makes a pairing at that address fail for every holder of the card until the card expires or that Broker's own card is held too ([ADR-card-mismatch-fails-pairing](../adr/adr-card-mismatch-fails-pairing.md)).

### Data Consistency and Transaction Boundaries

The system has no cross-process transactions. Rosters and the directory are eventually consistent across Brokers: they are exchanged in full when a link is established and pushed incrementally afterwards, and a peer's roster is invalidated as a whole when the link disconnects. Writes to the peer table, the directory, a chat session's `session.json` and the relay's status record are atomic replacement of a single file, and a chat session's message record is appended one synced line at a time; the Broker's configuration file is rewritten in place on the original file, preserving the owner, group, permission bits and access control lists set by the administrator, while the `peers relay` editor replaces that file and keeps the owner, group and permission bits but carries no access control list ([config](modules/design-config.md)), and `peers-relay` rewrites the users and keys file in place under an exclusive lock. An embedded Broker without a persistence directory keeps every record in memory, and one with a persistence directory replaces files in that directory atomically in the same way. Sending is not a transaction: when the receiver's adapter accepts the message but the reply is lost, the sender resends under the budget with the same message id, and the receiver's deduplication table ensures the adapter is handed only one copy; when the budget runs out with no definite reply, the result is unknown (`REQ-agent-messaging-027`). An update of a level is the one multi-step change treated as a unit: the binary and the level's service definitions are saved before the replacement and restored, with the services that were running, when any later step fails ([update](modules/design-update.md)).

### Concurrency Model

Inside a Broker each link has a read goroutine, a write goroutine and a goroutine that processes status frames in order; delivery requests are handled concurrently on their own, with at most 64 in total across all connections of one peer at once, and when the quota is used up the routing goroutine stops reading frames and the pressure is passed back to the peer by HTTP/2 flow control; each local interface call has a handler goroutine, and each registration stream has a receive loop and a sender fed by its own queue. The agent table, membership, the peer table, the directory and the relay client's records are each protected by their own lock, and a lock is never held across a network wait or a wait for an adapter's report. When sending a status frame to a link, taking the snapshot and placing it on the send queue are done under the same lock, and all frames produced by one event are enqueued within one hold of the lock, so that a snapshot taken later is sent later. One send executes from start to finish in the goroutine that called it, and holds no lock while waiting for a link reply or an adapter's report; up to 64 deliveries to one registration may be outstanding at once. A relay runs one goroutine per connection until it is registered or joined, and one per direction of a relayed connection; its counters and tables are under one lock that is never held across network I/O or a bandwidth wait.

### Failure and Degradation

The Broker service definition carries `--allow-degraded`; a listen bind failure after the account lock is acquired, or an unavailable data directory or audit log, makes the Broker enter a degraded run instead of exiting ([ADR-degraded-run](../adr/adr-degraded-run.md)). When only the listen address cannot be bound, local agents keep registering and communicating, peers cannot connect in, the relay client holds no relay registration, and the Broker retries the bind with backoff; when the data directory or audit log is unavailable, the local socket offers diagnostics only, tool calls return `broker_degraded` with a reason, and it retries every minute, leaving the degraded state without a restart once the condition recovers. A configuration file that cannot be read, fails to parse or holds invalid values, and other startup failures unrelated to the data directory, make the process exit even with the parameter. A Broker run in the foreground does not carry the parameter and exits on any startup failure. A relay that cannot start, for example because its configuration names no usable certificate, exits and names the cause; a running relay never exits because of a bad file change or a failed version check.

While a link is disconnected, its peer is reconnecting for `link.reconnect_grace`: the peer's agents stay listed and a send to one of them waits for the link within the send's budget; after that the peer is unreachable, its agents disappear from lists, and a send to one of them fails at once ([broker](modules/design-broker.md)). The dialer retries without a limit on the total duration, except that it stops dialing a peer it removes as an ephemeral peer, trying direct candidates before relay candidates; for `link.reconnect_grace` after a link goes down it redials after only a random offset and then every `link.reconnect_min`, trying the address of the last link first, and otherwise its wait grows from `link.reconnect_min` to `link.reconnect_max`; every wait carries a random offset. A relay registration that fails or is lost is retried with a wait that grows from `link.reconnect_min` to `link.reconnect_max` and a random offset, so Brokers do not return in step after a relay restarts; a relay that rejects the Broker's relay API key, or supersedes the registration in use, is not used for registering or dialing until its entry changes or the Broker restarts. A restart of the relay service drops every registration and relayed connection on it, and Brokers recover by these rules. When the acceptor changes its address after a link disconnects and before it is re-established, and the dialer gets no new address from a card or a relay address, the link cannot recover by itself and requires re-pairing; while the link is disconnected, a message the acceptor sends waits only within the send budget for the other side to connect in ([ADR-initiator-redials](../adr/adr-initiator-redials.md)).

An embedded Broker has no degraded run: a startup failure is final for its MCP server process, and every tool call that needs the Broker returns it ([mcpserver](modules/design-mcpserver.md)). It ends with its MCP server process and gives up its relay registrations; a killed process leaves nothing beyond what its persistence directory already holds, its lock file included ([broker](modules/design-broker.md)). A relay that rejects its relay API key or supersedes its registration is not used, and a relay that states a canonical address other than the entry's is not registered at, until the session restarts, because its entries cannot change during a run; with a persistence directory, a restart without `--relay` options keeps the stored entries and keys. An ephemeral peer is removed once `link.reconnect_grace` has passed since its link went down, and when this side is the dialer it stops dialing it.

After the Broker process exits, every registration stream ends and the Broker removes nothing it persisted; each adapter reconnects to the same Broker with backoff, the backoff reset only after registration completes, and registers again with the same statement and its remembered topics (`REQ-broker-config-037`), so an idle session can still receive messages after a Broker restart: an adapter that was connected to a user Broker reconnects only to its local socket, waiting for the service manager or the user to restart it, and one that was connected to a system Broker likewise reconnects only to it; neither switches to another Broker. When the Broker is unavailable or registration has not completed, an adapter does not exit, its calls return an error stating the reason, and the connection keeps retrying in the background (`REQ-agent-messaging-038`). When a Claude Code update makes the frame format incompatible, inbound deliveries to Claude Code agents fail as not accepted, and recovery is by updating [inbox](modules/design-inbox.md) and its library. A failure after `peers update` replaced the binary rolls the level back to the old binary, definitions and running services; a rollback that itself fails is reported with the actual state rather than retried.

### Observability

The Broker and the relay output a run log as one JSON object per line, through the same handler in `runlog`, with fields for the time, level and event name, plus other fields that vary by event (`REQ-broker-config-011`). Every send records the message id, sender, target, result and duration, and not the body. The relay writes one line per relayed connection, per dial that never reached forwarding, per registration and per refused request, with the relay users, key ids, rendezvous id, client addresses, byte counts and close reason, and never a key or a byte of what it carried; its status record file gives its version, the available version, its canonical address, its deployment mode and its counters to `peers-relay status`. The audit log is separate from the run log; see [config](modules/design-config.md): it records configuration changes, pairing events, refused advertised address lists and invalid cards, and no update, and it is kept within `log.audit_max_mib` by rotation into `log.audit_keep` generations (`REQ-broker-config-138`). On macOS an installed service's run log is held at 10 MiB by rotating it in the process that writes it, into three generations, while on Linux the journal holds the run log (`REQ-broker-config-139`, [ADR-rotate-logs-in-writing-process](../adr/adr-rotate-logs-in-writing-process.md)). `peers-broker status` describes the Broker itself: level, version, alias, fingerprint, advertised addresses, degraded and offline state, its agents and the relay state and detail of each configured relay; when the caller's account lacks read permission on the configuration file, it omits other accounts' agents only. `peers broker list` describes every other Broker: link state, whether the link is direct or relayed and through which relay, and the status detail. Audit entries carry the initiating system account. An embedded Broker writes its run log to the standard error of its MCP server process, writes its audit records there too as `audit` events or, with a persistence directory, to the audit log in it, and is shown by no terminal command; its state is visible only through the session's `get_config` and `list_brokers` tools. `list_brokers` and `peers broker list` mark ephemeral peers.

### Performance and Capacity Targets

The limits below bound what one process holds; each is specified where it is enforced, and the configurable ones are configuration keys with these defaults.

| Limit | Default | Specified in |
|---|---|---|
| Agents one account holds on a Broker | 256, `broker.max_agents_per_account` | [broker](modules/design-broker.md) |
| Local connections | 256 per account, 64 streams per connection, 4096 per Broker | [broker](modules/design-broker.md) |
| Unauthenticated link connections | 8 per source, a relay and dialer tag counting as one source; 16 per relay; 64 in total | [link](modules/design-link.md) |
| Advertised address list | 8 direct and 4 relay items | [config](modules/design-config.md) |
| Per relay user | 32 relayed connections, 64 relay registrations, 600 attempts per minute, 120 dials per minute to one rendezvous id, 1 MiB/s sent, control-plane connections 4 × the registration limit; relay-wide 2048 connections, 512 unauthenticated, 512 relayed connections, 64 MiB/s | [relay](modules/design-relay.md), [relayserver](modules/design-relayserver.md) |
| Message frame | 1 000 000 bytes, not configurable | [envelope](modules/design-envelope.md) |
| Wait for restarted services after an update | 60 seconds, not configurable | [update](modules/design-update.md) |

### Security Boundaries

- All link content is encrypted by TLS 1.3, end to end between the two Brokers whether the link is direct or relayed.

A gateway sees every control-plane request and response in plaintext: relay API keys, nonces, registration statements, dial notifications, tokens and usage, the client's address, and the timing and size of every data connection. A relay sees the same requests, the client's address only as the trusted-gateway rule gives it, and at rest only the hashes of relay API keys; from a registration's public key it computes the registrant's fingerprint, so it can recognize the same Broker at other relays. Neither sees inside the two Brokers' end-to-end TLS: a dialer's identity unless the dialer also registers, aliases, agent names, topics, messages or pairing keys.

| Attacker | Can | Cannot |
|---|---|---|
| Anonymous client | Reach `GET /v2/info`; hold unauthenticated slots with slow requests until evicted or their shortened deadline passes; make the relay hash guesses at keys | Register, dial, accept or open a relayed connection; guess a 256-bit key; evict an honest connection that has progressed further than its own |
| Relay user with a valid key | Register its own Broker's rendezvous ids; dial any rendezvous id it knows and so learn whether that Broker is registered at this relay; learn from a refusal that a target's relay user is at one of its limits, without learning which; hold up to the target share of another relay user's relayed-connection limit with pending dials and spliced connections in their handshake window; send dial notifications at a target; consume its own limits and quota | Register another Broker's rendezvous id without its identity key; replay a captured registration; take more than the target share of another relay user's relayed connections; hold more authenticated connections than its own limit; reach any Broker that does not admit it under the Broker's own pairing rules; read or alter a link; learn another relay user's name, usage or which of its limits refused a dial; learn a dialer's identity |
| Malicious relay or gateway | See every relay API key presented to it, tokens, public keys and rendezvous ids of registrants, which relay user dials which rendezvous id, client addresses, timing and volume; compute each registrant's fingerprint and so recognize the same Broker at every relay where it registers; link a dialer to a Broker identity when the dialer also registers there; join the two data connections of a dial with both its tokens into a tunnel charged to the two relay users; refuse, delay or cut anything; send false supersessions, key rejections or refusals and make a Broker stop using this relay; join a dialer to the wrong Broker; send values a Broker refuses as a protocol error | Use a captured key at any other relay; use a captured registration statement at another relay; have a Broker show, log unchecked or put into a URL any text it sends; redirect a Broker's request elsewhere; read, alter or impersonate inside a relayed link; learn aliases, agent names, topics, messages or pairing keys |
| On-path attacker between a Broker and the relay or its gateway | Block or delay traffic; observe the relay's host name, timing and volume; when a relay entry has the self-signed trust control on, intercept the TLS with a self-signed certificate naming the same host and so capture the relay API key and tokens and act as that relay user at that relay | With ordinary verification, anything more than blocking and observation; in either case, read or alter a relayed link, or register a Broker's rendezvous id without its identity key |
| Eavesdropper on a local network | Observe traffic volume and the relay's host name; on the hop between a gateway and a relay with `relay.tls: off`, when that hop crosses a network it can read, see keys, tokens and all control-plane content | Read anything on an HTTPS hop, in either deployment; read a relayed link anywhere |
| Web page in a browser on a Broker's host | Send requests to the relay's address | Have a request accepted, since a request with an `Origin` header is refused before its credential is checked, or read any answer, since no CORS header is sent |

A registered Broker can be probed for presence by the relay's other users at the rates the dial limits allow, and two relay users can together hold a target relay user's whole relayed-connection limit with connections the target Broker closes within seconds. From a registration's public key the relay computes the Broker's fingerprint and can correlate one Broker across relays, so one rendezvous id per relay does not make a Broker's registrations unlinkable. A party holding both relay tokens of one dial can join its two data connections. Admission by eviction lets an attacker with many sources evict honest connections that need more than a second to progress, and close new connections at accept by a flood of them, which a gateway or the network in front of the relay must absorb. A trusted gateway must append or overwrite the client-address header.

- A relay API key grants use of a relay and nothing else: the dialed Broker admits a relayed connection under the same rules as a direct one. The relay stores only the SHA-256 of each key, shows a key's plaintext once when it is issued, and never logs it ([ADR-relay-api-key-plain-hash](../adr/adr-relay-api-key-plain-hash.md)); a Broker's relay API keys are configuration items no call returns.
- The MCP adapter writes into its session as the session's own child, so Claude Code delivers the message without asking for approval when no inbound policy applies, and an inbound policy the user sets still governs it ([REF-claude-code-cross-session-messaging](../references.md), [ADR-inbox-write-by-mcp-adapter](../adr/adr-inbox-write-by-mcp-adapter.md)). The child token stays in the adapter's memory: it is removed from the adapter's environment at start, never passed to the Broker, and never presented to another session.
- The Broker reads no account's session registry, writes into no agent, and runs no process as an account it serves; the configuration access check switches only its effective identity and only to test one permission. A system-level relay runs as the relay account, its files belong to root and the relay group, and the admin group of the system Broker grants nothing on them.
- Under a system Broker, agents of different accounts on one host that join the same topic can see each other and exchange messages, and isolation between accounts appears only in management operations, agent identity and name ownership. A name belongs to the account that registered it first: the owner account's agent keeps a display address and sender field without a disambiguator, another account's same-named agent always carries the 12-character disambiguator in them, and a target without a disambiguator reaches only the owner account's agents; a unique address always carries the disambiguator; a name idle for 7 days is released ([ADR-name-ownership-by-account](../adr/adr-name-ownership-by-account.md)). The party that registered first therefore holds the name's short display address long-term; an agent not of the owner account whose 12-character identifier shares a prefix with another's can still be mistaken, requiring about 2^48 hashes. Within one account, any process can register a Claude Code session's identity and, registering before the session's own adapter, receive the messages sent to that session; this does not cross the account boundary.
- The message body is untrusted input. The sender field is set by the receiver's Broker and carried apart from the body to the adapter; the envelope start and end tags in the body, case-insensitively, are delivered as plain text after a backslash is inserted after `<` ([envelope](modules/design-envelope.md)).
- The MCP adapter's usage instructions tell the model that an operation refused or that would be intercepted in this session must not be handed to another agent, that pairing keys and connection prompts are shown to the user only, and that a message from a sender containing `@`, and the public topic names, descriptions and other Brokers' addresses listed by `list_topics` and `list_brokers`, come from other agents or other Brokers, possibly from another host or another account; a peer Broker's own words quoted in a `send_message` error are unverified ([mcpserver](modules/design-mcpserver.md)). This only constrains the model; the real boundary is still Claude Code's inbound controls and tool confirmation.
- A user Broker's configuration and data, and an account's chat sessions, are not protected from other processes of the same account, including file operations initiated by the model in a session; the peer table, configuration, audit log and message records can all be rewritten this way, bounded by Claude Code's permission confirmation for file operations. A system Broker's configuration and data are protected by file permissions, and an account able to write the configuration file can perform management operations.
- An embedded Broker has no local socket, so no other process of the account can register on it or act on it. A relay API key reaches it only through an environment variable that the MCP server process removes from its environment at start, never on the command line, which every account on the host can read, or, with a persistence directory and no `--relay` option, from the `config.yaml` there, where an earlier session stored it. The files of a persistence directory have mode `0600` and are readable by other processes of the account, as a user Broker's data is. The ephemeral declaration is unverified and only shortens the declaring side's own pairing ([ADR-ephemeral-peer](../adr/adr-ephemeral-peer.md)).
- A party holding a pairing key can become a peer. A pre-provisioned static key takes effect only after it is set in the configuration file; through a tool it can neither be set nor read, and an embedded Broker holds none; one written into its persistence directory's `config.yaml` is ignored ([ADR-static-pairing-key](../adr/adr-static-pairing-key.md)).
- An update of the system level runs only as root, in the terminal process of `peers update`; no Broker, relay or session can start one, and the admin group has no update path ([ADR-self-update](../adr/adr-self-update.md)).

Every SDK, in every language, reads the process credentials of the process answering on a local socket before writing to it, on every connection, and refuses a socket answered by an account that may not serve it.

### Extension Points

The extension points reserved in the design are below, with the rules in the owning module:

- A new kind of agent joins as a new adapter through the [sdk](modules/sdk/design-sdk.md), with no change to the Broker; an IM adapter built on the SDK is described in [adapter](modules/design-adapter.md).
- A further language joins as a new SDK under `sdk/`, documented as a sub-module of [sdk](modules/sdk/README.md), with a driver, a per-language program that speaks the suite's line protocol, that passes every scenario of the [conformance suite](modules/sdk/design-sdk-conformance.md).
- A new agent type of the MCP adapter, see [adapter](modules/design-adapter.md) and [mcpserver](modules/design-mcpserver.md).
- How a message reaches an agent not on the local host, see [broker](modules/design-broker.md).
- The source of a peer roster, see [topic](modules/design-topic.md).

## Architecture Invariants

- A message body is written to no persistent storage of a Broker or a relay, including the run log and the audit log; only an adapter's program records the messages of its own agents, through the storage it gives the [SDK](../glossary.md), and the command-line client records them into its session's record.
- The system has no message queue of its own: after a send call returns, no Broker initiates a new delivery.
- A message passes over at most one link. When a Broker handles a delivery request, a request whose sender is not in the roster of that link's peer is always refused, and a received message is not sent to another link ([ADR-direct-links-only](../adr/adr-direct-links-only.md)).
- A peer pair has exactly one link, established only by the side that initiated pairing; the acceptor never dials the other side, and the connections it opens to a relay serve only its own registration and the dials the relay notifies to it.
- Every TCP connection a Broker opens to another Broker either targets a peer for which this side is the dialer, dialing its candidate addresses, or dials an address given in a pairing call; every connection a Broker opens to a relay goes to the address of a relay entry in its configuration.
- A relay never terminates, parses or forwards between links: every byte it carries for two Brokers is inside the TLS session they run end to end.
- Every dial that has an expected identity checks the other side's certificate inside the TLS handshake before presenting this side's certificate; a Broker sends a relay API key only on a connection to the relay of the entry holding that key, after the relay's certificate passed its check.
- An advertised address list holds at most 8 direct and at most 4 relay items; a received list or card beyond either cap is refused as a whole, never truncated.
- A roster is sent only to the other end of a link, and contains only topics for which both sides' digests match.
- A Broker that is not public issues no card; a Broker propagates information only about Brokers whose signed records it holds ([ADR-brokers-private-by-default](../adr/adr-brokers-private-by-default.md)).
- The Broker writes into no agent, reads no account's session registry and holds no code specific to an agent program; it reaches an agent only through the registration stream of the adapter holding it.
- Only a Claude Code session's own MCP adapter writes into that session's inbox socket, presenting only a token from its own environment, never a token the session publishes for other processes; only `inbox` performs I/O against Claude Code's registry and frame formats, and only `mcpserver` references `inbox`.
- An agent's identity is derived only from the account in the registering connection's process credentials and the stated stable identifier string or inbox socket path; a stated socket path is accepted only when the socket is owned by that account. The Broker never logs, returns or shows a stable identifier string.
- At most one system or user Broker process per account holds the account lock at one time; an embedded Broker takes none. The account lock's path does not vary with the level, the configuration content, the listen address or environment variables. Test builds with the `peers_testenv` build tag are an exception: `PEERS_TEST_RUNTIME_ROOT` and `PEERS_TEST_HOME` may change the runtime directory and the account home directory, and a release build does not contain this code.
- When the configured listen address cannot be bound, the Broker does not listen on any other address or port: a foreground run exits at the startup stage, a service with `--allow-degraded` enters a local-only degraded run and retries the bind, and a change made during the run is not committed.
- No command, service definition or internal step takes a parameter that selects a level: the account a process runs as decides the level of a service command and the Broker a command talks to.
- Changing configuration, generating a pairing key, initiating pairing and unpairing on a system or user Broker are performed only when the caller's account has write permission on that Broker's configuration file; an embedded Broker, which only the MCP server process that runs it reaches, checks no permission. Reading configuration and audit on a system Broker returns only with read permission. A relay's users and keys are changed only by an account that can write the users and keys file, and no network or socket interface changes them.
- The value of a key-type configuration item, the pre-provisioned static key or a relay API key, is never returned through the local interface nor written to the run log or the audit log.
- The caller's account comes only from the process credentials of the local socket or, for an embedded Broker, of the in-process socket pair; the agent identity carried in a call is not a basis for identity.
- No adapter and no terminal command starts a system or user Broker; they connect only to a running one. Only an MCP server process started with `--embedded-broker` runs a Broker, inside itself, assembled by `cmd/peers`.
- An embedded Broker binds no file-system path and listens on no TCP address, and no terminal command reaches it.
- A peer that declared itself ephemeral is never written to disk.
- No Broker, relay or session performs any part of an update; `peers update` acts on one level, and the services it restarted all report the new version or the level is rolled back.
- For a message from a remote side, the fingerprint prefix in the sender field comes from the link the delivery request arrived on and the alias from the peer table, never from the delivery request; for a locally sent message, both are this Broker's own.
- A fingerprint prefix in an address resolves only among this Broker and its peers, and a prefix or address that matches more than one candidate is refused, never resolved to one of them.
- Each package of this project references only the project packages its own arrows in the module dependency graph point at, and the graph has no cycle; the standard library, external dependencies and vendored source under `third_party` are not subject to this.
- A package under `pkg/` references no package under `internal/`, so that its exported API names nothing a program outside this module cannot import and a change under `internal/` never changes what it offers; no Go package sits in a top-level directory other than `cmd/`, `internal/`, `pkg/`, `scripts/`, `test/` and `third_party/`, and `sdk/`, which holds the Python and TypeScript SDKs, holds no Go file.
- No SDK reads an environment variable to select or reach a Broker, and no package published to the Python Package Index or the npm registry contains code that reads a `PEERS_TEST_` variable. Test builds with the `peers_testenv` build tag are an exception: `PEERS_TEST_RUNTIME_ROOT` and `PEERS_TEST_HOME` may change the runtime directory and the account home directory, and a release build does not contain this code.
- The Python and TypeScript SDKs open no connection other than to a Broker's local Unix socket: every connection they make comes from one connection factory per SDK, which creates an `AF_UNIX` socket and checks the answering account before anything is written.

## Implementation Status

| Module | Status |
|---|---|
| [broker](modules/design-broker.md) | Implemented |
| [adapter](modules/design-adapter.md) | Implemented |
| [sdk](modules/sdk/design-sdk.md) | Implemented |
| [localclient](modules/design-localclient.md) | Implemented |
| [envelope](modules/design-envelope.md) | Implemented |
| [mcpserver](modules/design-mcpserver.md) | Implemented |
| [inbox](modules/design-inbox.md) | Implemented |
| [chat](modules/design-chat.md) | Implemented |
| [topic](modules/design-topic.md) | Implemented |
| [link](modules/design-link.md) | Implemented |
| [pairing](modules/design-pairing.md) | Implemented |
| [directory](modules/design-directory.md) | Implemented |
| [config](modules/design-config.md) | Implemented |
| [relayaddr](modules/design-relayaddr.md) | Implemented |
| [relayproto](modules/design-relayproto.md) | Implemented |
| [relayws](modules/design-relayws.md) | Implemented |
| [relayclient](modules/design-relayclient.md) | Implemented |
| [relayserver](modules/design-relayserver.md) | Partially implemented |
| [relay](modules/design-relay.md) | Partially implemented |
| [service](modules/design-service.md) | Implemented |
| [update](modules/design-update.md) | Implemented |
