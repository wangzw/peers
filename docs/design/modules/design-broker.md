# broker

`broker` is the body of the [Broker](../../glossary.md) process and the assembly entry point. It decides from the account it runs as whether the process is the system Broker or a user Broker, holds the agent table that adapters fill through their registrations, serves the local interface to adapters and terminal commands and decides each call's account and permission, executes one send from address resolution to a result, hands each message for a local agent to the adapter holding that agent, and wires together packages that do not reference each other, the relay client among them. Topic membership, links, pairing, the directory, configuration and relay registrations are each implemented by their own package; writing a message into an agent program belongs to the agent's adapter; installing, controlling and updating peers services belong to [service](design-service.md) and [update](design-update.md). It can be seen as an agent table that adapters fill, a local interface gated per account, a synchronous send that ends in an adapter's report, plus the wiring between packages.

On first reading, read Core Concepts, Responsibilities, External Interface Contract and, in Core Algorithms and Flows, the Worked Example, "Registration" and "Delivery to Adapters" in order; Core Data Structures, the terminal output paragraphs and Error and Failure Semantics are for reference.

## Core Concepts

An [agent](../../glossary.md) on this Broker is a registration that an [adapter](../../glossary.md) holds on the [local interface](../../glossary.md). The Broker learns an agent's name and status only from what its adapter states and reports, and it reaches the agent only by handing each message to that adapter over the same registration stream and waiting for the adapter's report of whether it accepted the message. One registration stream is one registration; several registrations with the same identity are one agent, and the agent exists while at least one of them lasts. Everything specific to an agent program, such as Claude Code's session registry and inbox frames, stays in the adapter, which runs under the agent's own account, so the Broker writes into no agent and acts as no account it serves ([ADR-agents-as-adapter-registrations](../../adr/adr-agents-as-adapter-registrations.md)). The result of a send is the target adapter's report mapped onto success, not delivered and unknown, the same three results a send to another host has.

## Responsibilities

- Determine the deployment form from the account the process runs as: run as root it is the system Broker, serving agents under the accounts on the host permitted to use it; run as any other account it is that account's user Broker, serving only agents of that account ([ADR-broker-deployment-modes](../../adr/adr-broker-deployment-modes.md), [ADR-level-from-account](../../adr/adr-level-from-account.md), `REQ-broker-config-018`, `REQ-broker-config-118`). No parameter selects the form (`REQ-broker-config-097`); the Broker reports it as its level in `Hello`.
- On startup, acquire the account lock (the lock file guaranteeing at most one Broker instance per account), load the configuration, assemble the packages, bind the listen address, listen on the local socket, start links and then start the relay registrations (`REQ-broker-config-013`). Starting inside a Claude Code session's process tree is no different from starting outside it (`REQ-broker-config-071`). Without `--allow-degraded`, a failure at any step exits (`REQ-broker-config-024`, `REQ-broker-config-056`); with it, a listen bind failure after the account lock, or an unavailable data directory or audit log, makes the process enter a degraded run, keep the local socket and report the fault, retrying the failed step when the configuration changes and every minute ([ADR-degraded-run](../../adr/adr-degraded-run.md), `REQ-broker-config-057` through `REQ-broker-config-062`); other failures exit as usual.
- On accepting each local interface connection, read the credentials of the process on the other end of the local socket (process credentials) to determine the caller's account; a user Broker refuses connections from other accounts. The account and permission rules apply to every adapter by its process's account (`REQ-broker-config-019`, `REQ-agent-messaging-059`).
- Decide whether each call may run by the caller account's access permission on the configuration file, checked on a system Broker by a short-lived process with the caller's effective identity ([ADR-management-by-config-file-permission](../../adr/adr-management-by-config-file-permission.md), `REQ-broker-config-021` through `REQ-broker-config-023`, `REQ-broker-config-129`).
- Accept registrations on `RegisterAgent`: validate the adapter's statement, derive the agent's identity from the caller's account and the [stable identifier string](../../glossary.md), check that a stated inbox socket is owned by the caller's account, refuse a name that is not compliant, refuse a new agent beyond the account's agent limit, attach a further registration with an existing identity to that agent, and remove the agent when its last registration ends, clearing its topic membership ([ADR-agent-identity-from-stable-identifier](../../adr/adr-agent-identity-from-stable-identifier.md), `REQ-agent-messaging-054` through `REQ-agent-messaging-057`, `REQ-agent-messaging-069` through `REQ-agent-messaging-071`, `REQ-agent-messaging-087`, `REQ-agent-messaging-091`, `REQ-agent-messaging-092`, `REQ-broker-config-020`, `REQ-broker-config-087`).
- Apply the name and status reports an adapter sends for its agent: a new compliant name renames the agent and invalidates the old address, a non-compliant one removes the agent, and the last reported status is the agent's status, idle when none was reported (`REQ-agent-messaging-005`, `REQ-agent-messaging-030`, `REQ-agent-messaging-032`, `REQ-agent-messaging-072`, `REQ-agent-messaging-073`).
- Generate each agent's addresses ([ADR-two-agent-addresses](../../adr/adr-two-agent-addresses.md)): the unique address, the agent's name and disambiguator `@` its Broker's fingerprint prefix; and the display address, the name, a disambiguator when the name belongs to another account, is not unique under the owner account, cannot appear as is in a signature or is shortened because it does not fit, `@` the alias its Broker reports. When the name is shortened the disambiguator is fixed to the full 12 characters (`REQ-agent-messaging-003`, `REQ-agent-messaging-004`, `REQ-agent-messaging-006`, `REQ-agent-messaging-029`, `REQ-agent-messaging-037`, `REQ-agent-messaging-047`, `REQ-agent-messaging-075`, `REQ-agent-messaging-093`).
- Resolve a target address to a local or a remote agent: the Broker by fingerprint prefix or alias among this Broker and its peers, then the agent by the name part; refuse a fingerprint prefix that names several Brokers and an address that matches several agents, listing the candidates' unique addresses, and give the current address when a former name is the target (`REQ-agent-messaging-007`, `REQ-agent-messaging-031`, `REQ-agent-messaging-094`, `REQ-agent-messaging-095`, `REQ-agent-messaging-096`, `REQ-agent-messaging-101`).
- Execute a send: check the frame size and visibility, hand a local target's message to the adapter holding it, and request delivery for a remote target from the peer through `link`, synchronously throughout ([ADR-synchronous-delivery](../../adr/adr-synchronous-delivery.md)), with the result being success, not delivered or unknown (`REQ-agent-messaging-013` through `REQ-agent-messaging-020`, `REQ-agent-messaging-026` through `REQ-agent-messaging-028`).
- Handle a peer's delivery request: check `broker.offline`, deduplicate, verify the sender, check visibility, compose the sender field, hand the message to the target's adapter within the requested budget and retry, and return the result (`REQ-agent-messaging-022`, `REQ-agent-messaging-097`, `REQ-agent-messaging-076` through `REQ-agent-messaging-082`). When offline, refuse with `broker_offline` and hand the message to no adapter; links, membership, directory reconciliation and new pairings are unaffected (`REQ-agent-messaging-039` through `REQ-agent-messaging-041`).
- Hand each message for a local agent to the adapter holding the agent's earliest open registration and turn the adapter's report into the send result: accepted is success, not accepted is retried and then not delivered, uncertain is unknown ([ADR-inbox-write-is-success](../../adr/adr-inbox-write-is-success.md), `REQ-agent-messaging-058`, `REQ-agent-messaging-065`, `REQ-agent-messaging-066`, `REQ-agent-messaging-074`, `REQ-agent-messaging-089`).
- Relay between packages: inject the ability to dial and close a link into `pairing`; subscribe to configuration changes and notify `link`, `directory` and the relay client; hand the advertised address list carried by a peer's card to `pairing` to update candidate addresses, and announce a change in the local advertised address list to `link` and `directory` ([ADR-advertised-address](../../adr/adr-advertised-address.md), `REQ-broker-config-030`, `REQ-broker-discovery-016`); give `pairing` the directory's cards by address for its card check at pairing ([ADR-card-mismatch-fails-pairing](../../adr/adr-card-mismatch-fails-pairing.md), `REQ-broker-pairing-023`); on a join with a public declaration, call `directory`'s `DeclarePublicTopic` first and only then `topic`'s `Join`, and do not join if either fails; when the last local agent that joined a topic publicly leaves it or is removed, call `directory`'s `RetirePublicTopic` (`REQ-topics-025`).
- Assemble the [relay](../../glossary.md) client: construct it with this Broker's identity and the relay entries, make it `link`'s relay dialer and hand the relayed connections it accepts to `link`, pass relay entry changes to it, give `pairing` whether any relay registration is held, and start its registrations after `link` (`REQ-broker-config-073`, `REQ-broker-config-077`, `REQ-broker-pairing-041`).
- Aggregate the state of `topic`, `link`, `pairing`, `directory` and the relay client to answer requests to list agents, list Brokers and view status. `Status` describes this Broker only: its alias, fingerprint, advertised address list, the version it runs and the available version, offline and degraded state, its agents and the relay state of each configured relay (`REQ-broker-config-108` through `REQ-broker-config-110`, `REQ-broker-discovery-020`, `REQ-broker-discovery-022`, `REQ-broker-discovery-023`, `REQ-broker-discovery-025`, `REQ-broker-discovery-034`). `ListBrokers` describes every other Broker, with each peer's link state, whether its link is direct or relayed and through which relay, and its status detail, and carries the relays as well (`REQ-broker-discovery-012`, `REQ-broker-discovery-019`, `REQ-broker-discovery-024`, `REQ-broker-discovery-026`, `REQ-broker-discovery-028`). When listing agents, note a former name within 10 minutes of a rename (`REQ-agent-messaging-032`).
- Periodically check this project's latest formal release on GitHub and keep the current and available versions in memory for `UpdateStatus` and `Status`; a failed check only logs at Debug and does not affect other functions (`REQ-update-001` through `REQ-update-003`).
- Do the version handshake on the local interface: when `Hello`'s version number differs from this process's, return `version_mismatch` without disconnecting, mark the connection as "rejected", and thereafter return `version_mismatch` for other calls on the connection; a version incompatibility does not make the process exit (`REQ-broker-config-016`).

### Non-Responsibilities

- It provides no tools to the model and does not decide a tool's name or description; the [MCP adapter](../../glossary.md) in [mcpserver](design-mcpserver.md) does.
- It writes into no agent and reads no account's session registry, and it holds no code specific to an agent program; each adapter does that for its own agents, and for Claude Code the MCP adapter through [inbox](design-inbox.md) (`REQ-agent-messaging-074`, `REQ-agent-messaging-088`).
- It runs no process as an account it serves and reads or writes no file as that account. The only child process that takes on a caller's identity is the configuration access check, which switches only its effective identity and only to test a permission.
- It does not decide whether two agents are visible; [topic](design-topic.md) does, and `broker` only calls its decision.
- It does not decide how a name is normalized or when it is compliant, or how large a frame is; [envelope](design-envelope.md) does.
- It does not manage TLS, reconnection, relay candidates or frame sending and receiving; [link](design-link.md) does. It does not hold relay registrations, keep relay state or dial through a relay; [relayclient](design-relayclient.md) does.
- It does not store the peer table, perform the pairing handshake or compare cards with the presented fingerprint; [pairing](design-pairing.md) does.
- It does not decide the locations of the various files or how the default alias is derived; [config](design-config.md) does.
- It does not choose which Broker an adapter or a terminal command connects to; [localclient](design-localclient.md) does.
- It stores no messages. After a send call returns, the message body is discarded.
- It does not limit sending frequency or detect message loops; Claude Code's inbound controls at the receiving end do ([ADR-no-broker-rate-limiting](../../adr/adr-no-broker-rate-limiting.md)).
- It establishes no separate administrator list and does not trust an identity the caller reports.
- It installs, starts, stops and restarts no service, replaces no binary and performs no part of an update; [service](design-service.md) and [update](design-update.md) do, run by the user in a terminal ([ADR-self-update](../../adr/adr-self-update.md), `REQ-update-029`).

## External Interface Contract

The local interface is a gRPC service on a Unix domain socket, located in the runtime directory given by `config` and named `broker.sock`. Its callers are processes on the same host: adapters, which register agents through it, and terminal commands. The two ends judge whether they can interoperate by the local protocol version exchanged in `Hello`, which stays 1: within it the interface only adds calls, fields and enum values, and a removed field or call keeps its number reserved.

`Hello` returns the protocol version and the Broker's level (`ServiceLevel`: `SERVICE_LEVEL_USER` for a user Broker, `SERVICE_LEVEL_SYSTEM` for the system Broker), from which terminal commands state which level's Broker they acted on. When `Hello`'s version differs from this process's, it returns `version_mismatch` and marks the connection as "rejected"; thereafter every call on that connection except `Hello` returns the same error, and a later `Hello` with a matching version does not clear the mark. Other connections and registered agents are unaffected, the process does not exit, and `Hello` is not required to precede other calls (`REQ-broker-config-016`).

The proto below is a sketch; message names follow `local.proto`.

```proto
service Local {
  rpc Hello(HelloRequest) returns (HelloResponse);                     // version handshake; reports the level
  rpc RegisterAgent(stream AgentUp) returns (stream AgentDown);         // one stream is one registration
  rpc Register(stream RegisterRequest) returns (stream RegisterResponse); // refused at once: clients of an earlier release
  rpc ListAgents(ListAgentsRequest) returns (ListAgentsResponse);
  rpc Send(SendRequest) returns (SendResponse);
  rpc JoinTopic / LeaveTopic / ListTopics ...
  rpc ListBrokers / Connect / Disconnect / CreatePairingKey ...
  rpc GetConfig / SetConfig ...
  rpc Status / Audit ...                                               // used by terminal commands
  rpc UpdateStatus(UpdateStatusRequest) returns (UpdateStatusResponse); // current and available versions
}
```

The registration stream carries the adapter's statement and reports up and the Broker's events and deliveries down. `AgentUp` is a `oneof`:

| Field | Number | Message | Rule |
|---|---|---|---|
| `registration` | 1 | `Registration{name = 1, stable_id = 2, inbox_socket_path = 3, optional AgentStatus status = 4}`; `inbox_socket_path` is empty unless the agent receives on a socket the adapter owns | The first frame, exactly once |
| `name_report` | 2 | `NameReport{name = 1}` | Any time after `registration_complete` |
| `status_report` | 3 | `StatusReport{AgentStatus status = 1}` | Any time after `registration_complete`; `AGENT_STATUS_UNSPECIFIED` means the status is none of the known values |
| `delivery_report` | 4 | `DeliveryReport{uint64 delivery_id = 1, DeliveryOutcome outcome = 2, string detail = 3}` | Once per `delivery`; `detail` goes to the Broker's Debug log only and is never relayed to a sender |

`DeliveryOutcome` is `DELIVERY_OUTCOME_UNSPECIFIED` (0, handled as uncertain), `DELIVERY_OUTCOME_ACCEPTED` (1), `DELIVERY_OUTCOME_NOT_ACCEPTED` (2, definitely not handed on, so retrying is safe) or `DELIVERY_OUTCOME_UNCERTAIN` (3, may have been handed on). `AgentDown` is a `oneof`:

| Field | Number | Message | Meaning |
|---|---|---|---|
| `registration_complete` | 1 | `RegistrationComplete{agent_id = 1, agent_address = 2, auto_join = 3, agent_unique_address = 4}` | The registration took effect; sent once per stream. `agent_address` is the display address, `agent_unique_address` the unique address |
| `not_registered` | 2 | `RegistrationProblem{reason, detail}` | Only with reason `broker_degraded`, while the Broker runs [diagnostics only](../../glossary.md); the stream stays open. The other `NotRegisteredReason` values stay in the enum and are not sent |
| `agent_changed` | 3 | `AgentChangedEvent{agent_id = 1, agent_address = 2, status = 3, previous_name = 4, agent_unique_address = 5}` | The display address, the unique address or the former name changed |
| `delivery` | 4 | `Delivery{uint64 delivery_id = 1, string message_id = 2, string sender = 3, string text = 4, uint32 time_limit_ms = 5}` | A message for this agent: `delivery_id` increases per stream from 1, `message_id` is a canonical UUID, `sender` is the sender field this Broker composed (the sender's display address, `#` and its Broker's fingerprint prefix), `text` is the body as sent, `time_limit_ms` is the time within which the adapter must report |

`Register` stays in the service only to answer a client of an earlier release: it ends every stream at once with an `ErrorDetail` of code `version_mismatch` and the text `This MCP server runs an older peers than the Broker. Add --agent-type claude-code to the peer MCP server's registration (claude mcp add) and reconnect it with /mcp, or restart the Broker if it is the one running the older peers.` A client of this release meeting a Broker of an earlier release gets `Unimplemented` on `RegisterAgent` and reports `version_mismatch` itself.

The status and listing messages carry the following; field numbers continue the existing messages:

| Message | Content |
|---|---|
| `HelloResponse` | `protocol_version = 1`, `ServiceLevel level = 2` |
| `ServiceLevel` | `SERVICE_LEVEL_UNSPECIFIED = 0` (answered by a Broker of an earlier release), `SERVICE_LEVEL_USER = 1`, `SERVICE_LEVEL_SYSTEM = 2` |
| `StatusResponse` | `agents = 1`; number 2 and the name `peers` reserved; `available_version = 3`, `current_version = 4`, `offline = 5`, `degraded = 6`; `alias = 7` (this Broker's alias); `bytes fingerprint = 8`; `repeated AdvertisedAddress advertised_addresses = 9` (this Broker's advertised address list in order, direct and relay items); `repeated RelayInfo relays = 10`; `repeated string obsolete_keys = 11` (the relay entry keys that are no longer used and are ignored, as `relays.<name>.fingerprint`) |
| `ListBrokersResponse` | `brokers = 1`, `local = 2`, `repeated RelayInfo relays = 3` |
| `BrokerInfo` | the existing fields 1 to 8, plus `LinkPath link_path = 9` (`LINK_PATH_UNSPECIFIED`, `LINK_PATH_DIRECT`, `LINK_PATH_RELAYED`) and `string relay_address = 10` (the relay's `host:port`), both set only for an established link |
| `RelayInfo` | `name = 1` (the entry name), `address = 2` (the relay's `host:port`), `RelayState state = 3`, `detail = 4`; never the relay API key |
| `RelayState` | `RELAY_STATE_UNSPECIFIED = 0`, `REGISTERED = 1`, `REGISTERING = 2`, `REGISTRATION_FAILED = 3`, `REGISTRATION_OFF = 4`; written in text as `registered`, `registering`, `registration failed` and `registration off` |
| `ErrorDetail` | adds `RelayFailureReason relay_reason = 4`, set with the error code `relay_failed` (20): `UNSPECIFIED = 0`, `UNREACHABLE = 1`, `CERTIFICATE_UNVERIFIED = 2`, `KEY_REJECTED = 3`, `NO_KEY = 4`, `TARGET_NOT_REGISTERED = 5`, `WRONG_ENDPOINT = 6`, `USER_LIMIT = 7`, `CANNOT_JOIN = 8` |
| `ListAgentsResponse` | `self_address = 1` (the caller's display address), `agents = 2`, `self_unique_address = 3` |
| `AgentEntry` | the existing fields 1 to 5, `address = 1` being the display address, plus `unique_address = 6` |
| `ConnectRequest` | `address = 1`, `key = 2`, `agent_id = 4`; number 3 and the name `local_alias` reserved |
| `ConnectResponse` | `alias = 1`, `fingerprint = 2`, `shown_host = 3`; number 4 and the name `warnings` reserved; `ConnectLinkOutcome link_outcome = 5` (`CONNECT_LINK_OUTCOME_UNSPECIFIED = 0`, answered by a Broker of an earlier release, `ESTABLISHED = 1`, `FAILED = 2`, `NOT_ESTABLISHED = 3`), `LinkPath link_path = 6` and `string relay_address = 7`, set as in `BrokerInfo`, and `string status_detail = 8` |
| `AuditEventKind` | adds `ADDRESS_LIST_REFUSED = 15` and `CARD_INVALID = 16` (event names `address_list_refused` and `card_invalid`, written by `pairing` and `directory`); `UPDATE_APPLIED = 13`, `UPDATE_FAILED = 14` and `LOCAL_ALIAS_ASSIGNED = 11` stay readable from existing audit files and nothing writes them |
| `ErrorCode` | numbers 10, 16 and 17 and the name `ERROR_CODE_NEEDS_LOCAL_ALIAS` reserved; `ERROR_CODE_RELAY_FAILED = 20` added |

`ErrorCode` also carries `broker_offline` and `broker_degraded`, both mapped to gRPC `FailedPrecondition`. `StatusResponse.degraded` gives the degree (`local_only` or `diagnostics_only`), step, reason and fix hint. `ListBrokersResponse` carries `local`, holding `offline` and `degraded` (the latter with level, step, reason and fix), from which `list_brokers` reports this Broker's offline and degraded state. A reply must carry `local`: its absence is a protocol-violating response, and `list_brokers` returns an error.

In diagnostics-only degradation, the local interface answers `Hello` as usual, level included; `Status` returns a reply containing only `current_version`, `degraded` and, when the configuration was loaded, `alias`; `RegisterAgent` sends `not_registered` with reason `broker_degraded` on the downstream stream, and the stream stays open; `Register` is refused as always; other calls return `broker_degraded` with the description `degraded.reason`. On leaving diagnostics only, the degraded service closes all local connections, and the full service answers on the same socket path, with clients reconnecting by their existing rules.

`CreatePairingKey` takes no parameter other than a nullable `agent_id` and generates only a one-time pairing key; the reply additionally carries this Broker's advertised addresses for display, the relay address at each relay set to register among them whatever its relay state (`REQ-broker-pairing-044`). When this run does not listen and no relay registration is held it is refused with `invalid_argument`, and in local-only degradation it is refused with `broker_degraded`, with a description containing the address that cannot be bound and `broker.listen` (`REQ-broker-pairing-025`, `REQ-broker-pairing-028`, `REQ-broker-pairing-036`, `REQ-broker-pairing-041`, `REQ-broker-config-058`). `Connect` carries the other side's address and a pairing key (`REQ-broker-pairing-010`); a `local_alias` sent by a client of an earlier release is an unknown field and is ignored; the address is `host:port`, `hostname(host:port)`, a [relay address](../../glossary.md) `relay://<host:port>/<rendezvous id>` or `hostname(relay://<host:port>/<rendezvous id>)` (`REQ-broker-pairing-042`). Each item in `ListBrokers` carries that Broker's advertised address list, and a peer also carries whether this side is its dialer or acceptor (`REQ-broker-discovery-012`). `SetConfig` refuses to change `broker.listen` when this run's listen address comes from a startup parameter (`REQ-broker-config-029`), and always refuses key-type configuration items (items set only through the configuration file whose values are not returned through the local interface: the pre-provisioned static key and each relay API key) (`REQ-broker-pairing-031`, `REQ-broker-config-075`); `GetConfig` gives only whether a key-type configuration item is set (`REQ-broker-pairing-030`, `REQ-broker-config-095`).

`SetConfig` first resolves the audit initiator and changes nothing when `agent_id` is invalid; for a missing key, a key-type configuration item, and a `broker.listen` fixed by `--listen` for this run, it refuses before handling the value, with a description that does not depend on how the value is written, which it also gives when the value cannot be parsed. When `GetConfig`'s `key` is empty, it returns all configuration items in lexicographic order of key names; when non-empty, it returns only that item, and an unknown key returns `invalid_argument`. When `Audit`'s `since` is absent, it returns all records; when `limit` is non-zero, it returns the latest N, still sent in temporal order, ending when read and not following new events.

`Disconnect`'s `broker` parameter names one peer by its alias or by a fingerprint prefix of 8 to 64 hex digits, case-insensitive. The value matches a peer whose alias equals it or whose fingerprint starts with it; exactly one matching peer is unpaired, several give `ambiguous` with a description listing each one's alias and fingerprint, and none, or only this Broker, gives `not_found`. Unpairing disconnects the link through the injected close-link interface (`REQ-broker-pairing-021`, `REQ-broker-pairing-057`).

A successful `Connect` prompts an immediate dial to that peer and then waits for the link before it replies (`REQ-broker-pairing-060`). The pairing dial runs the link's `Hello` exchange on the pairing connection before it returns ([link](design-link.md), "Pairing Dial"), so the link is usually established by then; otherwise `Connect` reads `PeerLinks.Status` for the peer until the first of: the phase is established, which gives `ESTABLISHED`; the phase is rejected, the failure is role mismatch or version incompatible, or there is no link record, none of which retrying without user action can change, which gives `FAILED`; or the wait ends, which gives `NOT_ESTABLISHED`. The wait ends 15 seconds after the pairing returned, timed with `Deps.Clock`, or 5 seconds before the call's deadline, taken from a child context of the call's context, when the call has one and that comes first; with less than 5 seconds left it does not wait and reports the current status. A canceled call ends the wait the same way and never turns the committed pairing into an error. The wait holds no lock. A successful reply carries the alias the other side reports, fingerprint and the host name in the address (`REQ-broker-pairing-010`), and the link's outcome, path and status detail (`REQ-broker-pairing-061`): `link_path` and `relay_address` as `ListBrokers` sets them for an established link, and `status_detail` the text `ListBrokers` gives the peer at that moment, or `the link was removed before it was established; pair again to reconnect` when there is no link record. Error codes on failure:

| Failure | Error code | `relay_reason` |
|---|---|---|
| The address is written invalidly | `invalid_argument` | — |
| The other side refuses, the handshake times out, the connection closes before the handshake completes, or the other side violates the pairing protocol (`REQ-broker-pairing-011`) | `pairing_rejected` | — |
| The address is one `pairing` checks against cards, and the presented fingerprint matches none of the cards held for it; the description names the card's publisher by alias and fingerprint (`REQ-broker-pairing-023`, `REQ-broker-pairing-052`) | `pairing_rejected` | — |
| A direct address cannot be connected | `peer_unreachable` | — |
| Pairing through a relay fails for one of the reasons of `REQ-relay-016`: relay unreachable; relay certificate could not be verified; relay rejected the API key; no API key for the relay named in the address; target not registered at the relay; endpoint reached through the relay is not the Broker the address names; relay refused: this relay user exceeded a limit; relay cannot join the connection at this time | `relay_failed` | `UNREACHABLE`, `CERTIFICATE_UNVERIFIED`, `KEY_REJECTED`, `NO_KEY`, `TARGET_NOT_REGISTERED`, `WRONG_ENDPOINT`, `USER_LIMIT`, `CANNOT_JOIN`, in that order |
| The relay named in the address is one this Broker has stopped using; the attempt opens no connection to it (`REQ-relay-057`, `REQ-relay-058`) | `relay_failed` | `KEY_REJECTED` when stopped because the relay rejected the API key, `UNSPECIFIED` when stopped because the relay registration was superseded |

`broker` finds the relay cause with `errors.As` on the error `pairing.Connect` returns: a `*relayclient.Error`, reachable through the `pairing.ErrPeerUnreachable` that carries a failure at the relay, gives the reason, including the stopped relay; a `*pairing.EndpointMismatchError` with its relay set gives `WRONG_ENDPOINT`; a `*pairing.PairingError` with reason card mismatch is `pairing_rejected`. Only an `ErrPeerUnreachable` that carries no relay client error stays `peer_unreachable`. The description is the text that error carries, which begins with the reason as `REQ-relay-016` words it; a stopped relay's text names the relay's entry and `host:port`, says whether it rejected the API key ("relay rejected the API key") or its registration was superseded by another registration under the same identity, and says that changing that relay's entry in the configuration file or restarting the Broker resumes its use. `Connect` makes one attempt and does not retry a pairing that a relay refused for a limit (`REQ-relay-051`).

For a peer's advertised address list in `ListBrokers`: it is the list `directory` holds for the peer in `KnownBroker.Addresses`, its direct and relay items in the directory's order. When the directory does not list the peer, it is built from the acceptor-source candidates of this side as the dialer (none for the acceptor): direct candidates first, then a relay candidate in canonical spelling with kind `relay`. A Broker's status is one of three depending on whether the link is established and whether a usable address of it is known; `directory`'s `UsableAddress` decides that a relay address is usable exactly when this Broker holds a relay API key for that relay (`REQ-broker-discovery-013`, `REQ-broker-discovery-021`). `link_state` is the peer's link state, and `link_path` and `relay_address` say whether an established link is direct or relayed and through which relay (`REQ-broker-discovery-019`). `status_detail` joins with `; ` every applicable text of the following list, which is exhaustive:

- refused, or the role is wrong: re-pairing is needed;
- the protocol version is incompatible: the other side's version, when known;
- the link was closed for an inbound limit: the peer exceeded this host's inbound limit for status frames on one connection, the link has been closed and reconnects after backoff, and the audit log's `link_down` record can be checked;
- the dialer's latest attempt through a relay reached another endpoint: `the endpoint reached through relay <host:port> is not the Broker the address names` (`REQ-broker-discovery-024`);
- the dialer's latest attempt through a relay was refused for a limit: `relay <host:port> refused: this relay user exceeded a limit` or `relay <host:port> cannot join the connection at this time` (`REQ-broker-discovery-028`);
- this Broker refused the peer's latest advertised address list: `the peer's advertised address list exceeded the limit (more than 8 direct or more than 4 relay items) and was not adopted` (`REQ-broker-discovery-026`).

The relay texts come from `link`'s latest failure through a relay for that peer, which `link` clears when an attempt through a relay succeeds or the link is established; the address-list text comes from `pairing`'s refusal mark for the peer. Other failure reasons give no description. Sorting puts peers before non-peers, and within a kind sorts by alias then fingerprint (`REQ-broker-discovery-012`, `REQ-broker-discovery-013`, `REQ-broker-pairing-035`). `relays` lists every configured relay in configuration order with its relay state and detail, as the relay client gives them, to every caller (`REQ-broker-discovery-020`, `REQ-broker-discovery-022`, `REQ-broker-discovery-023`, `REQ-broker-discovery-025`).

The caller's account is not a parameter of any call; it comes from the connection's process credentials. The table below is the precondition of each call; a user Broker's checker always allows, the configuration file belongs to its own account, and the permission preconditions in the table are checked only on a system Broker.

| Call | Needs agent identity | Permission on the configuration file | Requirement |
|---|---|---|---|
| `Hello` | No | None | `REQ-broker-config-016` |
| `RegisterAgent`, `Register`, `ListAgents`, `ListTopics`, `JoinTopic`, `LeaveTopic`, `Send` | Yes, except `RegisterAgent` and `Register` | None | `REQ-broker-config-023` |
| `ListBrokers` | No | None | `REQ-broker-config-023`, `REQ-broker-discovery-033` |
| `UpdateStatus` | No | None | `REQ-update-002`, `REQ-update-003` |
| `GetConfig`, `Audit` | No | Read | `REQ-broker-config-022` |
| `Status` | No | Read; without read permission only other accounts' agents are omitted | `REQ-broker-config-010`, `REQ-broker-discovery-034` |
| `SetConfig`, `CreatePairingKey`, `Connect`, `Disconnect` | No | Write | `REQ-broker-config-021` |

`set_broker_online` changes `broker.offline` through `SetConfig`, with write permission, the same level as `SetConfig`.

A call that needs an agent identity carries the agent identity obtained at registration, and returns `not_registered` when the identity is invalid or belongs to another account. When permission is insufficient it returns `permission_denied` and changes no state. Claude Code's permission confirmation for a tool call happens before the call reaches the local interface and is independent of this table's decision.

`UpdateStatus` needs no agent identity and no permission on the configuration file, the same class as `ListBrokers`. Its reply carries `current_version`, `available_version` and `release_url`; when there is no available version, `available_version` is empty. When `UpdateStatus` returns an error, an adapter treats it as a failed query: it skips the hint, does not record it as queried, and retries on the next tool call; a reply of `Unimplemented` is likewise treated as a failed query.

Terminal commands do not judge permission themselves: `GetConfig`, `SetConfig`, `CreatePairingKey`, `Connect` and `Disconnect` are decided by the Broker's interceptor according to the account running the command, the same as the table above, and the terminal side neither pre-judges nor makes exceptions. On `permission_denied`, the English error text the Broker gives is written to standard error as is, containing the configuration file's path, and the process exits with code 1.

The four management calls `SetConfig`, `Connect`, `Disconnect` and `CreatePairingKey` carry an optional `agent_id`, used only to fill the audit record's `actor` field; an empty value is allowed; a non-empty value that is invalid or belongs to another account returns `not_registered`; the field takes no part in the permission decision and is not exposed as a tool parameter.

`Connect`, `Disconnect` and `CreatePairingKey` first resolve the audit initiator and produce no side effect when `agent_id` is invalid. On the initiator's side, `pairing_key_created`, `pairing_succeeded`, `pairing_failed` and `unpaired` are written by `broker`; `pairing_failed` is written only for a failure after dialing or the handshake has begun, with the reason and the address in the request as details; no audit contains the pairing key. The acceptor side's pairing audits are written by `pairing` (`REQ-broker-config-007`, `REQ-broker-config-008`).

The calls the four write operations of terminal commands, `config set`, `key create`, `broker connect` and `broker disconnect`, send have an empty `agent_id`; the audit record's `account` is the account running the command and `actor` is empty. No audit field is added.

`RegisterAgent` is decided by "Registration" under Core Algorithms and Flows. A refused statement ends the stream with a gRPC status carrying an `ErrorDetail`, and the adapter holds no registration afterwards; an accepted one gets `registration_complete` carrying the agent identity, the display address, the unique address and the current value of `topics.auto_join`. A second registration with the same identity from the same account gets the same agent identity. Afterwards the downstream stream carries `agent_changed` when the agent's address or former name changes, with the current status, and a `delivery` for each message handed to this registration; after a change of `broker.alias`, every registration stream receives `agent_changed` with the new display address. `JoinTopic` and `LeaveTopic` with an empty name return `invalid_argument` with the text `this agent has no default topic; pass a topic name`: an adapter with a default topic expands a call without a name into one call per default topic itself (`REQ-topics-026`, `REQ-topics-033`).

Command line: the commands below run the Broker or call its local interface. Installing, removing, starting, stopping and restarting the Broker service and the relay service, the service definitions, the installation summary, the install script and `peers uninstall` are in [service](design-service.md); `peers update`, its rollback and the post-update step are in [update](design-update.md); `peers relay` and `peers service run --relay` are in [relay](design-relay.md); `peers chat` is in [chat](design-chat.md).

| Command | Call | Purpose |
|---|---|---|
| `peers service run [--listen <address>] [--allow-degraded]` | — | Run the Broker in the foreground, invoked by the service definition: run as root it runs the system Broker, run as another account that account's user Broker (`REQ-broker-config-118`). `--listen` replaces the listen address in the configuration, applies only to this run, and does not read or write that item in the configuration file; during it, a call through a tool that changes the listen address fails (`REQ-broker-config-025`, `REQ-broker-config-029`). `--allow-degraded` allows a degraded run, see "Degraded Run"; a service definition written by `service install` always carries it, and a foreground run omits it by default (`REQ-broker-config-063`). With `--relay` the command runs the relay instead, and `--listen` and `--allow-degraded` are then usage errors |
| `peers mcp --agent-type <type>` | — | Run as the MCP adapter, started by Claude Code according to the session's tool configuration; see [mcpserver](design-mcpserver.md) |
| `peers service status` | `Hello`, `Status` | Describe this Broker: level, version, alias, fingerprint, advertised addresses, degraded and offline state, agents, relays and the update hint (`REQ-broker-config-010`, `REQ-broker-config-068`, `REQ-broker-config-108` through `REQ-broker-config-110`) |
| `peers service offline` | `SetConfig` | Set `broker.offline` to true (`REQ-broker-config-066`) |
| `peers service online` | `SetConfig` | Set `broker.offline` to false (`REQ-broker-config-066`) |
| `peers service audit [--limit <count>]` | `Audit` | View the audit log as a stream; `--limit` specifies how many of the latest records to take, and 0 means no limit (`REQ-broker-config-009`) |
| `peers config list` | `GetConfig` | List all configuration items (`REQ-broker-config-039`, `REQ-broker-config-121`, `REQ-broker-config-122`) |
| `peers config get <key>` | `GetConfig` | Read one configuration item (`REQ-broker-config-039`) |
| `peers config set <key> <value>` | `SetConfig` | Change a configuration item (`REQ-broker-config-039`) |
| `peers key create` | `CreatePairingKey` | Generate a one-time pairing key and output the key, expiry time, local advertised addresses and connection prompt (`REQ-broker-config-039`, `REQ-broker-pairing-038`) |
| `peers broker list` | `ListBrokers` | List every other Broker with its connection status, link and status detail (`REQ-broker-config-039`, `REQ-broker-discovery-030` through `REQ-broker-discovery-033`) |
| `peers broker connect <address> --key <key>` | `Connect` | Initiate pairing (`REQ-broker-config-039`) |
| `peers broker disconnect <broker>` | `Disconnect` | Unpair (`REQ-broker-config-039`) |
| `peers --version` | — | Output the version this binary reports and exit 0 |

No command has a parameter that selects a level (`REQ-broker-config-097`): a level option is an unknown flag and exits as a usage error. Help is shown in groups (pairing, local services, relay, messaging, installation); the `help` command itself is not in the help list, and `mcp` and `internal` are hidden.

`broker connect`'s `<address>` is the same as the `connect_broker` tool, written as `host:port`, `hostname(host:port)`, a relay address or `hostname(<relay address>)`; `broker disconnect`'s `<broker>` is the same as the `disconnect_broker` tool, written as an alias or a fingerprint prefix of 8 to 64 hex digits. Every terminal command supports `-h` and `--help`. On a parameter error it first outputs `<path>: <reason>`, then `Run '<path> --help' for usage.`, and exits with the usage-error code (2); the full usage text is printed only when a command group is run without a verb.

On failure the process exits with a non-zero code, and the last line of standard error is `peers <subcommand>: <reason>`, where the reason is the upstream error's text as is; a usage error adds a line `Run '<path> --help' for usage.`. A command's result is written only to standard output, and the Broker's JSON run log is written separately to standard error. Exit codes of `peers service run` and of the commands above distinguish the reason, and the table is exhaustive for them:

| Exit code | Meaning |
|---|---|
| 0 | Normal completion; a Broker or adapter process receiving SIGINT or SIGTERM and exiting normally is also 0 |
| 1 | Other failures: a Broker runtime error (including loss of the account lock), a terminal command unable to connect to the Broker, an error returned by the Broker, a differing version |
| 2 | Usage error: unknown subcommand, unknown flag, extra positional argument, invalid flag value (including an empty or invalidly written `--listen`, an out-of-range `--limit`) |
| 3 | Startup failure: an existing instance holds the account lock |
| 4 | Startup failure: the listen address is unavailable |
| 5 | Startup failure: the configuration is invalid |
| 8 | Startup failure: the runtime directory's owner or permission does not match |

Exit codes 6 and 7 are unassigned and are not given another meaning. The exit codes of the service management commands are in [service](design-service.md).

When `broker.listen`'s port is below 1024 and the configuration file is writable by group or other, the refusal happens at the listen bind step, with exit code 4, not 5; a Broker run as a service with `--allow-degraded` enters a local-only degraded run.

`--listen`'s value must be non-empty. To not listen in this run, set `broker.listen` in the configuration to empty. Whether an address is written validly is decided by `config`, and an invalid one exits as a usage error.

Process-level signals are handled uniformly by `cmd/peers`: the first SIGINT or SIGTERM cancels the run, and the second terminates the process directly.

Which Broker a command that calls the local interface talks to is decided by the caller's account, with no explicit parameter: the account's user Broker when one is running under it, otherwise the system Broker; run as root, the system Broker ([ADR-level-from-account](../../adr/adr-level-from-account.md), `REQ-broker-config-098`, `REQ-broker-config-099`). An installed user Broker that is not running does not count. The selection is [localclient](design-localclient.md)'s; it only finds a running Broker and starts none. When no running Broker is found, a command other than `service status` reports an error stating the two ways to start one, `peers service install` and `peers service run`. After connecting, it calls `Hello` first, and on a differing local protocol version reports `version_mismatch` and exits, stating the Broker's and this binary's versions and suggesting restarting the Broker with this binary. A single unary call times out after 10 seconds; the `Audit` stream has no overall time limit and relies on signal cancellation.

A command that changes state states the level of the Broker it acted on, taken from `Hello`'s level (`REQ-broker-config-105`, `REQ-broker-config-106`). Every table cell that comes from the Broker is cleaned as "Listing Agents and Viewing Status" describes; a fingerprint is written as full 64-digit lowercase hex, not shortened; an enum value is written in lowercase without its prefix, the relay state with spaces as `RelayState` gives it and the others in snake case; an empty value is written as `-`. Each command's output:

- `service status`: see "Listing Agents and Viewing Status".
- `service offline` and `service online`: equivalent to `config set broker.offline <value>`, with an audit record the same as `config set`; one line `The <level>-level Broker is now offline.` or `The <level>-level Broker is now online.`, or, when the value was already the requested one, `The <level>-level Broker was already offline; nothing changed.` or `The <level>-level Broker was already online; nothing changed.`, decided from `SetConfigResponse.old_value`.
- `service audit`: one line per event, in arrival order: the RFC 3339 UTC time, the event name, and the non-empty fields among `actor`, `account`, `peer`, `key`, `old`, `new`, `count` and `detail`; a value that is empty or contains a space, quote or equals sign is quoted.
- `config list`: one line per item, written as `<key> = <value>`, sorted by `key`; each relay entry appears as its separate keys `relays.<name>.address`, `relays.<name>.api_key`, `relays.<name>.register` and `relays.<name>.trust_self_signed`; a key-type configuration item writes only `set` or `unset`, never its value.
- `config get`: outputs only one item, written as in `config list`; an unknown key returns an error.
- `config set`: one line, `Changed <key> on the <level>-level Broker: <old> -> <new>`.
- `key create`: outputs in order `One-time pairing key of the <level>-level Broker:`, `Key: <key>`, `Expires: <RFC 3339 UTC>` and `Addresses:`, then one line per advertised address, relay addresses included, indented two spaces; when there is a displayable address, it finally outputs a directly pasteable connection prompt, the same content as `create_pairing_key`'s `connect_prompt`, both generated by the same function (`REQ-broker-pairing-038`). The prompt first gives a natural-language request that can be pasted into a session on the other host, then the equivalent terminal command `peers broker connect <address> --key <key>`, with the address quoted by shell rules; with several addresses it lists them all and says any one the other side can reach may be chosen, giving the first address in the command and saying the rest may be substituted; with no displayable address it outputs no prompt. When the Broker refuses with `invalid_argument` because this run does not listen and holds no relay registration, the command exits with code 1.
- `broker list`: a table with columns ALIAS, FINGERPRINT, PEER (`yes` or `no`), STATUS, DIRECTION, LINK (the peer's link state), PATH (`direct`, `relay <host:port>`, or `-` when no link is established), ADDRESSES (`<kind> <addr>` joined by `, `, relay items included) and DETAIL (`status_detail`), in the order the Broker returns; with no Brokers it outputs `Brokers: none`. It prints no line about this Broker and does not read `local` (`REQ-broker-config-111`). Every account that can use the Broker gets every Broker listed, with no permission on the configuration file (`REQ-broker-discovery-033`). When the Broker runs diagnostics only, the call returns `broker_degraded` and the command writes `peers broker list: the Broker cannot list other Brokers while it runs degraded (diagnostics only); run peers service status for the reason and the fix` to standard error and exits 1 (`REQ-broker-config-112`).
- `broker connect`: the line `Paired the <level>-level Broker with <alias> (<fingerprint>).`, then one line by `link_outcome`: `Link established, direct.`, `Link established through relay <host:port>.`, `Link failed: <status_detail>.`, or `Link not established yet: <status_detail>; this Broker keeps trying, and peers broker list shows when it is up.`, without `: <status_detail>` when the detail is empty. A Broker of an earlier release reports no outcome, and only the first line is printed. The command exits 0 when the link is established or no outcome is reported, and 1, with nothing on standard error, when the link failed or is not established yet. On failure the Broker's description, with the relay reason for `relay_failed`, is the reason.
- `broker disconnect`: one line `Unpaired the <level>-level Broker from <broker>.`.

`Audit` is a server-side streaming call: audit events arrive one by one as one stream in temporal order, ending when read. The request carries an optional `limit`: when non-zero, it returns the latest N events, which still arrive in temporal order; when 0, it means no limit. Reading keeps no cursor or paging state, each call rereads on its own, and `limit` only truncates this stream's content.

The grammar of a target address is a stable promise to the model ([ADR-two-agent-addresses](../../adr/adr-two-agent-addresses.md)):

```
target             = name-part "@" broker-part
name-part          = name [ " [" disambiguator "]" ]
broker-part        = alias "#" fingerprint-prefix   ; a sender field: the Broker is read from the prefix only
                   / fingerprint-prefix             ; as in a unique address
                   / alias                          ; as in a display address
disambiguator      = 6 to 12 lowercase hex characters
fingerprint-prefix = 8 to 64 lowercase hex characters
alias              = 1 to 24 characters from letters, digits, ".", "-", "_"
```

An address is split at its last `@`. An agent's name contains no whitespace, `@` or `*`, so the trailing ` [` of the name part appears only before a disambiguator; a name may contain `#`, which delimits the fingerprint prefix only after the last `@`, where an alias never contains one. A broker part without `#` that is 8 to 64 lowercase hex characters is read both as a prefix and as an alias ("Sending").

The Broker renders four strings for an agent:

- The fingerprint prefix: the first 12 lowercase hex digits of the hosting Broker's fingerprint.
- The unique address: the agent's whole name with the disambiguator the hosting Broker publishes, always present, `@` and the prefix; it is never shortened (`REQ-agent-messaging-093`).
- The display address: the name part with a disambiguator under the rules of "Core Data Structures", `@` and the alias the hosting Broker reports; a Broker whose alias is empty after normalization is shown under its prefix (`REQ-agent-messaging-004`, `REQ-broker-pairing-054`).
- The sender field: the display address, `#` and the prefix (`REQ-agent-messaging-022`).

The unique address, the display address and the sender field carry the disambiguator whenever the cleaned name itself ends with a space, `[`, 6 to 12 lowercase hex digits and `]`, so that parsing the address gives the same name back.

The name in the display address and the sender field is the agent's name after signature cleaning, and each of the two is at most 64 code points and 200 bytes. When either does not fit, the name is shortened from the end and the full 12-character disambiguator attached; the alias and the prefix are kept complete (`REQ-agent-messaging-037`). The sender field must pass `envelope.SignatureIntact`.

## Dependencies

`broker` references `topic`, `directory`, `link`, `pairing`, `config`, `relayclient`, `envelope`, `update` (for the release check), `runlog` (for the run log handler it shares with the relay) and the leaf packages `accountdb` and `procsig`, and is not referenced by these packages, satisfying the module dependency graph's direction; it references neither `inbox` nor any adapter package. The delivery request body on the link uses A2A's Message structure with only one text part ([REF-a2a](../../references.md), [ADR-a2a-message-body](../../adr/adr-a2a-message-body.md)), and `broker` converts between it and plain text. Process credentials come from the operating system: `SO_PEERCRED` on Linux and `LOCAL_PEERCRED` on macOS.

## UML Diagrams

The diagram below is the order of one registration's life. The statement is validated and the identity derived before the agent table changes, so a refused statement leaves no trace; a report is applied to the agent of the registration that sent it; ending the last registration removes the agent and clears its membership in the same step ([ADR-agents-as-adapter-registrations](../../adr/adr-agents-as-adapter-registrations.md)).

```mermaid
sequenceDiagram
    participant A as adapter
    participant B as broker
    participant T as topic
    A->>B: Hello
    B-->>A: protocol version, level
    A->>B: RegisterAgent: registration (name, stable identifier string, inbox socket path?, status?)
    B->>B: account from process credentials, validate, derive the agent ID
    alt refused
        B-->>A: stream ends with an ErrorDetail
    else accepted
        B->>B: create the agent or attach to it, record name ownership, recompute disambiguators
        B-->>A: registration_complete (agent ID, agent address, auto_join)
        A->>B: JoinTopic (agent ID, topic)
        B->>T: Join
        A->>B: name_report or status_report
        B-->>A: agent_changed when the address changes
        A--xB: stream ends
        B->>T: LeaveAll when it was the agent's last registration
    end
```

The diagram below is the call order of the packages when handling a peer's delivery request. The offline check precedes the deduplication lookup; when not offline, the deduplication lookup precedes the other checks, so a duplicate request triggers no further check or hand-off and directly gets the first result; while the first request is still being handled, a duplicate request waits for its result. The hand-off to the adapter is described in "Delivery to Adapters", and it is retried within the budget only after a report that the adapter did not accept the message.

```mermaid
sequenceDiagram
    participant L as link
    participant B as broker
    participant T as topic
    participant P as pairing
    participant A as adapter
    L->>B: Deliver (message id, sender name and disambiguator, target, remaining budget, body)
    B->>B: Read broker.offline
    alt offline
        B-->>L: broker_offline
    else online
        B->>B: Look up the deduplication table by peer fingerprint and message id
        alt already has a result or is being handled
            B-->>L: the first result
        else not seen before
            B->>T: Whether the sender is in that peer's roster, and whether the target is visible
            T-->>B: visible
            B->>P: that peer's alias
            P-->>B: alias
            B->>A: delivery (delivery id, message id, sender field, body, time limit)
            A-->>B: delivery_report: accepted, not accepted or uncertain
            B->>B: Record the result in the deduplication table
            B-->>L: result
        end
    end
```

The diagram below is the life of one registration stream on the Broker. A stream that has ended is never reused; an adapter that wants the agent again opens a new stream, which is a new registration with the same identity.

```mermaid
stateDiagram-v2
    state "opening" as Opening
    state "waiting (degraded)" as Waiting
    state "registered" as Registered
    state "ended" as Ended
    [*] --> Opening: RegisterAgent stream accepted
    Opening --> Waiting: the Broker runs diagnostics only
    Opening --> Registered: statement valid, registration_complete sent
    Opening --> Ended: statement refused
    Waiting --> Ended: the degraded service closes local connections
    Registered --> Ended: stream ends, a non-compliant name report, or event overflow
    Ended --> [*]
```

## Core Data Structures

The agent record exists only in memory and is identified by the agent ID ([ADR-agent-identity-from-stable-identifier](../../adr/adr-agent-identity-from-stable-identifier.md)):

| Field | Meaning |
|---|---|
| `ID` | The lowercase hex SHA-256 of the string `session:` concatenated with the identity input: in the socket form, the stated inbox socket path after `filepath.Clean`; in the plain form, `acct/` followed by the caller's uid in decimal, `/` and the stable identifier string. A cleaned absolute path begins with `/` and a plain input with `acct/`, so the two forms never share an input. The same account and string always give the same `ID` |
| `Ref` | The disambiguator: the shortest prefix of the first 12 characters of `ID` that distinguishes it among all agents on this Broker, at least 6 characters; the algorithm is the same as Claude Code's identifier in its session list, so for an agent in the socket form, which a Claude Code session's MCP adapter uses, the two values are the same under Claude Code's default configuration, while when the compared scopes differ the lengths may differ and the shorter is a prefix of the longer. When the name belongs to another account it is fixed to the first 12 characters of `ID`. When the name is long enough that some rendering of its display address or sender field, under any valid alias length (1 to 24), would shorten it, it is likewise fixed to the first 12 characters of `ID`, so that a shortened address always resolves. When agents being added or removed on this Broker makes an agent's `Ref` longer or shorter, a change is pushed per agent ([ADR-name-ownership-by-account](../../adr/adr-name-ownership-by-account.md), `REQ-agent-messaging-006`, `REQ-agent-messaging-047`, `REQ-agent-messaging-071`) |
| `RefPinned` | True means the name belongs to another account, `Ref` is fixed to 12 characters, and an identifier shorter than 12 does not match this agent. It is false when `Ref` is fixed to 12 only because the name does not fit |
| `RefMandatory` | True means the display address and the sender field must carry a disambiguator (the unique address always does): the name belongs to another account, the name is not unique under the owner account, or the name has no owner and is not unique in the whole table. `recomputeRefsLocked` recomputes with the agent table, and on a change it pushes `agent_changed` and updates topic membership |
| `Account` | The account from the process credentials of the registering connection; in the socket form also the owner of the socket file |
| `Name` | The compliant name the adapter stated or last reported |
| `PrevName`, `PrevNameAt` | The most recent former name and the time of the rename; cleared by a one-shot timer after 10 minutes of retention and pushed once as a change; the retention time is a constant, not configurable |
| `PublicTopics` | The set of topic names this agent joined publicly, used to withdraw the public declaration on leaving or removal, and to declare again when the Broker becomes public |
| `Status` | The status the adapter last reported, one of `idle`, `busy`, `waiting`, `shell`; `idle` when the adapter has reported none; unknown when reported as `AGENT_STATUS_UNSPECIFIED`, which is its value on the wire |
| `Registrations` | The agent's open registrations in the order they attached |

The Broker keeps neither the stable identifier string nor the inbox socket path once the ID is derived, and never logs, returns or shows them; logs carry the first 12 characters of `ID`.

A registration record exists for each open `RegisterAgent` stream: the caller's account, the agent ID once registered, the stream's state, the downstream event queue, the next `delivery_id` and the table of deliveries queued or handed and not yet settled, keyed by `delivery_id`.

### State at a Glance

The registration stream's states are the closed set opening, waiting (degraded), registered and ended; the Broker is the actor in every row.

| State | What it means | What the Broker is doing | Mental image |
|---|---|---|---|
| opening | The stream is accepted and its statement is not yet valid | Counting, validating the statement and deriving the agent ID | A visitor at the desk with a form |
| waiting (degraded) | The Broker runs diagnostics only | Has sent `not_registered` with `broker_degraded` and holds the stream until the degraded service closes connections | The desk is closed and the visitor may wait |
| registered | `registration_complete` has been sent | Applying reports, pushing `agent_changed` and deliveries | The visitor has a badge and a mailbox |
| ended | The stream is gone or was refused | Settling the deliveries handed to it and removing the agent when it was the last registration | The badge is handed back |

The name-owner table is persisted in `name-owners.json` in the data directory ([ADR-name-ownership-by-account](../../adr/adr-name-ownership-by-account.md)):

| Field | Meaning |
|---|---|
| name | The agent's name, compliant and therefore already normalized, also the key in the file |
| owner account | The uid of the account that registered this name first, kept during and before release |
| last-held time | The time when the owner account's last holder left or renamed, RFC 3339; a held entry is updated to the scan time during the hourly scan, and written as the write time when written to disk |

"Held" means at least one registered agent on the owner account currently has this name. The file format is `{"format":1,"records":[{"name":<name>,"uid":<uint32>,"last_held":<RFC 3339>}]}`; entries count against a quota by account key, and when the key differs from the uid (the uid has no account entry and shares the unknown-account key) an `account_key` is written separately, defaulting to the uid so an old file still reads. On registering or renaming to a name, if the name has no unexpired entry, it is recorded as the current account; if it has one, it is unchanged. An entry expires only when no one holds it and 7 days have passed since the last-held time; a scan runs hourly, expiry is also judged on lookup, and release precision is within an hour. The hourly scan also refreshes currently held entries to the scan time and marks them dirty for writing, so a name still held after a restart counts its 7 days from the most recent write time, not from its registration time and being released by mistake. Expiry triggered by a lookup path (such as `list_agents`) goes through the same path as the scan: on an ownership change it recomputes the disambiguator and pushes `agent_changed` and membership changes, not transferring silently. When an entry expires while another account currently holds the name, ownership passes to the account of the earliest-registered agent among them. Each account has at most 1024 entries, uids with no account entry share one quota (counted by the result of `accountKeyFor`, consistent with the other per-account limits, so a container rotating subuids cannot multiply it), and the whole table has at most 65536 entries; on exceeding, the oldest unheld entries are evicted (the per-account limit evicts that account's, and the whole-table limit then evicts the oldest in the whole table). The account key is computed outside `Broker.mu`, and neither the registration nor the rename path queries the account database under the lock. When all of an account's entries are held, a new name is not recorded, the name temporarily has no owner, behaviour is the same as with no owner table, and one Warn `name_owner_table_full` is logged (fields uid, account_key, limit), once per account until it falls back below the limit. The file is sorted by name, byte-identical for identical content, permission 0600, written through a temporary file plus rename with a directory sync; writes and scans do not happen while holding `Broker.mu`, which only takes a snapshot. When the file cannot be parsed or its format is unknown, one Warn `name_owners_unreadable` is logged and it starts from an empty table, and before the next write the file is renamed to `name-owners.json.corrupt-<time>` and kept; a failure to read at all is treated as the data directory being unavailable. A write failure is logged as Warn, only the first of consecutive failures is logged, and logging resumes after one success. A user Broker runs the same code, with all entries owned by one account.

The caller record is one per local interface connection, created when the connection is accepted and discarded when it closes: the account from the process credentials and the account name the supplementary groups rely on. Every call on the same connection belongs to this account.

The deduplication table's key is the source and message id: a request from a peer has the peer fingerprint as source, and the key with the local side as source is reserved for the future, with no user in this version. The value is the message's handling state (handling, has a result) and the result. An entry's retention period counts from when the result was obtained, using that moment's `send.dedupe_window` but not shorter than this request's budget deadline, whichever is later, and it is deleted on expiry; a handling entry does not expire. Expired-entry cleanup is spread across lookups: each lookup checks only a limited number of entries, and the key being looked up is checked separately, so an expired entry is not returned as a hit even if this round did not reach it. The table holds at most 65536 entries; once full, new messages do not enter the table and are answered directly with `inbox_unwritable`, with the description `Not sent: the Broker is temporarily holding too many messages`; all expired entries are cleared before the fullness check. Each source also holds at most 4096 entries; when a source fills its share, its new message ids do not enter the table and are answered directly with `quota_exceeded`, with the description `Not sent: this Broker holds too many recent messages from your Broker`, while other sources are unaffected. The share is counted by the source peer fingerprint, regardless of which session the message is sent to. The table is in memory only and is cleared after a Broker restart. A local send does not enter the table in this version: the local path generates a new message id for each send and never resends with the same id. A message id must be a UUID, and a request whose id is not a UUID is refused with `invalid_argument`.

Frames on the link that belong to this package:

| kind | Frame | Category | Content | Purpose |
|---|---|---|---|---|
| 400 | `DeliverRequest` | Request frame | Message id, sender name and disambiguator, target, remaining budget, A2A Message body | Request the peer Broker to hand the message to the adapter holding the target agent |
| 401 | `DeliverResult` | Reply frame | A oneof of `delivered` and `error` | The reply to `DeliverRequest` |

Both frames are transported through `link`'s `Request`, and `DeliverResult` comes back as `DeliverRequest`'s reply.

`broker` keeps no relay state of its own: `Status` and `ListBrokers` read the relay client's states at each call, and a relay entry's name, address, relay state and detail come from it in configuration order.

## Core Algorithms and Flows

### Worked Example

Broker A's alias is `hostA` and its fingerprint begins `6e604bee53a1`; Broker B's alias is `hostB` and its fingerprint begins `9f8e7d6c5b4a`. A initiated pairing with B's address and pairing key, and is B's dialer; the link is established. A's `api-worker` and B's `frontend` share topic `github.com/org/repo`. `api-worker` calls send to target `frontend@hostB`, B's first reply is lost on the way back because the link breaks, and the link is then re-established by A.

| Step | Event | A's state | B's deduplication table |
|---|---|---|---|
| 1 | A receives `Send`, generates message id `m1`, the frame size is within the limit | The budget starts counting | Empty |
| 2 | A finds `hostB` reported by B alone among A and its peers, finds the unique `frontend` in B's roster, `topic` judges it visible | Same | Empty |
| 3 | A sends `Deliver(m1)` over the link with the remaining budget | Sent, waiting for a reply | Empty |
| 4 | B finds no `m1`, verifies the sender and visibility, and hands the message with the sender field `api-worker@hostA#6e604bee53a1` to the MCP adapter of `frontend`'s session, which writes it into the session and reports accepted | Waiting for a reply | `m1`: success |
| 5 | The link breaks and B's reply is lost | Sent, no definite reply | `m1`: success |
| 6 | A re-establishes the link and resends with the same `m1` and a new remaining budget | Waiting for a reply | `m1`: success |
| 7 | B hits the table, writes nothing, and returns the first result | Gets a definite reply | `m1`: success |
| 8 | A returns success to `api-worker`'s MCP adapter | None | `m1`: success, deleted on expiry |

The target agent receives only one message. When the link is not re-established before the budget runs out, A stops before step 6 and returns `delivery_unknown`, because the request was already sent in step 3.

A registration and its reports, for account `alice` (uid 1000) running a Claude Code session named `api-worker` whose inbox socket is `/tmp/claude-1000/s1.sock`:

| Step | Event | Agent table | Name-owner table |
|---|---|---|---|
| 1 | The session's MCP adapter opens `RegisterAgent` and states the name `api-worker`, the stable identifier string and the inbox socket path both `/tmp/claude-1000/s1.sock`, and the status `idle` | Empty | No `api-worker` entry |
| 2 | The Broker reads uid 1000 from the process credentials, finds a socket owned by uid 1000 at that path, and derives the ID from `session:/tmp/claude-1000/s1.sock` | Empty | Same |
| 3 | No agent has that ID and `alice` holds fewer agents than `broker.max_agents_per_account`: the agent is created and `registration_complete` carries the display address `api-worker@hostA` and the unique address `api-worker [3f9c2a]@6e604bee53a1` | `api-worker`, idle, one registration | `api-worker` owned by 1000, held |
| 4 | A second MCP server process of the same session, declared by a subagent definition, states the same values | The same agent, two registrations | Same |
| 5 | The session is renamed and one adapter reports the name `api-v2` | `api-v2`, former name `api-worker` for 10 minutes; `agent_changed` on both registrations | `api-v2` owned by 1000, held; `api-worker` last held now |
| 6 | The second MCP server process exits and its stream ends | `api-v2`, one registration | Same |
| 7 | The session ends and its MCP adapter ends its registration | Empty; `api-v2`'s membership cleared | `api-v2` last held now, released after 7 idle days |

### Process Startup and Single Instance

1. Determine the form from the effective uid: 0 is the system Broker, any other is that account's user Broker.
2. Take an exclusive file lock on the account lock; if it cannot be taken, report that an instance is already running and exit; after taking the resolved lock, also check the account lock in the other candidate runtime directory of this account, and either one held by a running instance of this account is treated as an existing instance with the same error text. The account lock's path is given by `config`, depends only on this process's account, and is independent of the form, configuration content and listen address; starting another instance with a different listen address likewise cannot take the lock. A system Broker takes root's account lock, so root runs one Broker at a time.
3. Load the configuration and use the address given by `--listen` as this run's listen address. With `--allow-degraded`, a `Load` failure because the audit log is unavailable makes the process switch to diagnostics only; a configuration file read or parse failure, a value-validation failure and an advertised-address preparation failure all make the process exit as without the parameter.
4. Run the assemblers in order: the assemblers open the identity and peer table and give the identity's fingerprint to `config.SetLocalFingerprint`, so the advertised address list holds a relay address for each relay set to register before anything reads it; they construct link and inject the dial-and-close-link ability into `pairing`, construct the relay client and topic and the directory, with each package's instance established at this time; the assembler for configuration read/write and audit comes last and adds the permission interceptor to the local interface's server options; then the local interface is constructed and the components are started, and the components register link frame handlers, configuration-change subscriptions and the `broker.listen` validation function at this time, before the local socket is bound and `link` is started, so they take effect before any inbound connection and link event. The identity, peer table and directory are opened by an assembler, not in `Load`; the assembler wraps the "data directory unavailable" error from opening them with a sentinel exported by `config` (in [config](design-config.md)'s "Error and Failure Semantics"). With `--allow-degraded`, `run.go` recognizes this sentinel with `errors.Is` and switches to diagnostics only; other assembly or component startup failures exit fatally as usual.
5. Bind the listen address. This step is performed after all components are started, with the address being this run's effective listen address. On a bind failure, without `--allow-degraded` it reports the address unavailable and exits; with it, it enters a local-only degraded run and does not switch to another address or port ([ADR-listen-by-default](../../adr/adr-listen-by-default.md), [ADR-degraded-run](../../adr/adr-degraded-run.md), `REQ-broker-config-024`, `REQ-broker-config-058`). When the listen address configuration is empty, this step is skipped. A `broker.listen` change delivered after components start and before each component's `AfterReady` is not bound immediately: in the `AfterReady` stage it is compared with the effective value at that time and the address bound in this step, and if different it binds once more, and if the same it skips.
6. Only the lock-holding process deletes a leftover local socket file and binds the local socket: a user socket has permission `0600`; a system socket sets its group and permission from the configuration after binding, by default the runtime directory's group and `0666`, and an administrator setting it to a group and a group-writable permission restricts the accounts that can connect to that group (`REQ-broker-config-027`). After binding it turns off Go's default delete-on-close behaviour; before deleting the local socket file it verifies the file is still the one this process bound. The system Broker sets the group first and then the permission; when `broker.local_socket_group` names a nonexistent group, startup fails and names the item, exiting even with `--allow-degraded`. When these two change through the configuration file or `SetConfig`, they are reapplied to the socket file immediately, and established connections are unaffected. If the socket file disappears between the bind and the setting of its mode, the bind closes that listener and binds again, up to three attempts, logging each retry as `local_socket_bind_retry` with the socket path and the attempt number and recording `local_socket_rebound` once a retry succeeds, so a concurrent cleanup of the runtime directory does not fail the startup; the socket left by a successful retry carries the same permission and group as an undisturbed bind.
7. Start `link`: dial the peers for which this side is the dialer, and wait for connections from the peers for which this side is the acceptor, directly or through a relay ([ADR-initiator-redials](../../adr/adr-initiator-redials.md), `REQ-broker-pairing-019`).
8. Start the relay client: it begins a relay registration at each relay set to register (`REQ-broker-config-073`). It starts after `link`, so a relayed connection it accepts always finds `link` ready. In a local-only degraded run it starts only once the listen bind succeeds ("Relay Client Assembly").

After receiving an exit signal, it closes the relay client first, which closes its registrations and pending accept legs, then closes `link`, stops the local interface, stops the components in reverse startup order, deletes its own local socket, and closes but does not delete the account lock file.

The delivery frame handler and link subscriptions are registered during assembly, before the local socket is bound and `link` is started, so they take effect before any inbound connection and link event.

While holding the lock, the Broker checks the runtime directory every minute: it exits if the path of the account lock is no longer the file it holds, so that two instances do not appear after the lock file is cleaned up; when the local socket file is deleted or replaced by a different socket file, it rebinds, and when it is replaced by a regular file, it logs a Warn and does not replace it. During the check it sets the account lock file, the runtime directory and the local socket's timestamps to the same moment, and when setting by path does not follow symlinks, so a `/tmp` cleanup rule by time does not delete a running Broker's files. Each of the three targets logs a Warn on a starting failure and an Info after recovery: the account lock as `account_lock_touch_failed` and `account_lock_touch_recovered`, the runtime directory as `runtime_dir_touch_failed` and `runtime_dir_touch_recovered`, and the local socket as `local_socket_touch_failed` and `local_socket_touch_recovered`; the same failure logs only its first occurrence and its recovery, not every time, and does not exit, giving the path and reason in fields on failure. When the runtime directory is occupied by another account and the [fallback location](design-config.md) is used, after the first configuration load it logs one Warn `runtime_dir_fallback`, with fields for the occupied preferred location, the occupant's uid and the fallback path.

When another account's Broker on the same host already occupies the default configuration's listen address: a fresh install or reinstall is refused by the installation's pre-check and registers no service (`REQ-broker-config-103`); for an already installed service started later, the foreground instance fails in step 5 and a service run enters a local-only degraded run, local agents keep communicating, and it starts listening automatically once the user switches to another address or port. When the agent table is empty, the Broker does not exit (`REQ-broker-config-014`, `REQ-broker-config-087`).

The run log has one JSON object per line, with keys `time` (RFC 3339, UTC), `level` and `event`, and the rest event fields; each key appears only once in a line. When the caller needs to attach explanatory text, it goes in the `message` field. A user Broker writes to standard error; when started by a user service manager, standard error is collected by that manager. The level changes immediately with a change to `log.level`. A group named `event` and a non-string `event` value go into `event_details`.

### Degraded Run

A degraded run ([degraded run](../../glossary.md)) is the state a Broker with `--allow-degraded` is in when a step fails after the account lock is acquired. The process does not exit, keeps the account lock, answers on the local socket, and reports the fault through `Status`, the errors of local calls and the run log. A failure before the account lock does not enter a degraded run and exits as usual: the runtime directory unavailable, or an existing instance holding the account lock (`REQ-broker-config-060`). A failure to bind the local socket likewise exits, since a degraded run relies on it to report the fault.

Degradation has two degrees:

| Degree | Entry condition | Local interface | Leaving degradation |
|---|---|---|---|
| local only (`local_only`) | Only the listen address fails to bind and the other steps succeed; a system low-port rule refusing the bind also falls in this degree | All calls as usual; `CreatePairingKey` returns `broker_degraded` with a description containing the address and `broker.listen`; `Status` and `ListBrokers` carry the fault; a send to a peer for which this side is the acceptor returns `peer_unreachable` by the existing rules, with the degradation reason appended to the description | The bind retry succeeds |
| diagnostics only (`diagnostics_only`) | A failure after the account lock and before the listen bind, and the failure is that the data directory (identity, peer table, directory files) or the audit log is unavailable | `Hello` as usual; `Status` returns `current_version`, `degraded` and `alias`; `RegisterAgent` sends `not_registered` with reason `broker_degraded`, and the stream stays open; other calls return `broker_degraded` | The retry of all startup steps from the failed one succeeds |

During startup, the following failures are fatal even with `--allow-degraded`: the configuration file cannot be read or fails to parse, a value is invalid, advertised-address preparation fails, `broker.local_socket_group` names a nonexistent group, and an assembly or component startup failure unrelated to the data directory. When the configuration is untrusted, no diagnostic service is offered, to avoid deciding who can connect to the local socket with a misread value.

#### State at a Glance

```mermaid
stateDiagram-v2
    state "Starting" as Starting
    state "Normal" as Normal
    state "Local only" as LocalOnly
    state "Diagnostics only" as DiagOnly
    [*] --> Starting
    Starting --> [*]: failure before the account lock, any step failed without --allow-degraded, or configuration, socket group or unrelated assembly failure
    Starting --> Normal: all steps succeed
    Starting --> LocalOnly: only the listen bind failed
    Starting --> DiagOnly: the data directory or audit log is unavailable
    DiagOnly --> LocalOnly: after retry only the listen bind still fails
    DiagOnly --> Normal: retry succeeds
    LocalOnly --> Normal: the bind retry succeeds, or broker.listen changes to a bindable address
    Normal --> [*]: exit signal
    LocalOnly --> [*]: exit signal
    DiagOnly --> [*]: exit signal
```

| State | Meaning | What makes it leave |
|---|---|---|
| Local only | No link listener exists, so peers in the acceptor role cannot connect in; links for which this side is the dialer work as usual | The bind-retry timer, or a change to `broker.listen` |
| Diagnostics only | Only the degraded service answers on the local socket; there is no agent table, links or configuration | A configuration file change notification, or the per-minute retry |

#### Entering and Retrying

The order of startup steps is unchanged ("Process Startup and Single Instance"). With `--allow-degraded`, `fail` no longer releases the account lock and exits, but instead:

1. Undo the components started before the failure, as the current `fail` does, keeping only the account lock.
2. If the failure happened before the local socket bind, bind the local socket now. A system installation sets the group and permission from `broker.local_socket_group` and `broker.local_socket_mode` in the configuration file; the configuration has loaded successfully, so these two can be obtained.
3. Run the degraded service on the local socket, and write one `degraded_entered` run log with fields for the degree, step and reason; `startup_failed` is written as usual, and the installation command reads it.
4. Start retrying.

A listen bind failure does not call `fail`: the Broker performs the local socket bind and the `link` start as usual, records "listen not bound", and enters local only.

Retry rules:

- On a configuration file change, retry immediately. In diagnostics only, `config`'s watch is not running (it is not started when `Load` fails), so the degraded service watches the configuration file's directory itself; in local only, it reuses the `broker.listen` change subscription and calls `link.Listen` on a change, logging `listen_rebind_failed` on failure.
- A failure in diagnostics only is also retried every minute; a failed retry is logged only when the reason changes, to avoid a line every minute. When retrying in diagnostics only, a `Load` failure from reading, parsing or validating the configuration does not exit, and only updates the reason and fix hint to this failure; the fatal classification applies only to the startup stage.
- A listen bind failure is also retried with backoff: 1 second first, doubling each time, capped at 1 minute (`REQ-broker-config-062`). In a run where the address is given by `--listen`, `broker.listen` in the configuration file does not participate, and only this retry applies.

On leaving diagnostics only, the degraded service closes all local interface connections, the local socket file is not rebound, and the full local service then answers on the same socket. After the connection leaves READY, each adapter reconnects by its existing rules and calls `Hello` and registers again ([adapter](design-adapter.md)), and a Claude Code session does not need to reconnect its MCP server. On leaving, it writes a `degraded_left` run log.

The degraded service's fault description contains no configuration item value or key, following `config`'s conventions for startup errors ([config](design-config.md)'s "Error and Failure Semantics"). The fix hint is given per step:

| Step | `fix` |
|---|---|
| Listen bind | `peers config set broker.listen <free address>`, or edit `broker.listen` in `<configuration file path>`; add `sudo` for system. When the low-port rule refuses, instead `chmod g-w <configuration file>`, or use a port above 1024 |
| Data directory (identity, peer table, directory, name ownership) | Check `<data directory>`'s owner and permission, then `peers service restart`; without a restart it retries every minute |
| Audit log | Check `<audit log path>`'s owner and permission, then `peers service restart`; without a restart it retries every minute |

### Caller Identification and Permission Decision

On accepting a local interface connection, it reads the process credentials once to get the caller's account, recorded as the connection's caller record. A user Broker refuses a connection whose account differs from its own at this step. What is identified is the process's account: any process of the same account can call with that account's permissions.

Each account holds at most 256 local connections at once, and each connection runs at most 64 streams at once; the whole Broker holds at most 4096 local connections at once, summed over accounts. 4096 is far below the system unit's `LimitNOFILE` (65536): each connection occupies at least one descriptor, and the Broker also holds relay legs, the link listener and the configuration file, leaving room at 4096. When the connection count reaches the limit, new connections fail and close at the handshake stage, and are accepted again only after the count falls below the limit.

The handshake first looks up the caller's account cache without blocking. A uid cached as a real account takes a global connection slot directly without entering the lookup queue; when a cache entry expires, the old name keeps being used and is refreshed in the background, and expiry itself does not send an account into the queue. Other connections first take a lookup-wait slot, then the global slot: a lookup waits for a getent slot, waiting connections count toward the global limit, the wait-slot count has its own limit of 64, and connections beyond it are refused immediately. A lookup wait is capped at 5 seconds, the same as the budget before a permission check begins, because both wait on the same process-wide getent gate; a timeout or lookup failure always refuses the connection (fail closed), and the global slot and wait slot are returned immediately.

A uid with no account entry shares one "unknown account" bucket and takes part in every per-account limit. A normal account may own a whole subuid range, so a rootless container can connect with tens of thousands of uids that have no account entry; if each uid had its own quota, the per-account limits would be meaningless. Unknown uids share one per-account quota rather than being refused outright, so rootless containers can still connect. Only a definite "no such account" enters this bucket; a lookup failure or timeout is refused by fail closed above, entering neither the unknown bucket nor the unknown cache. A user Broker admits only its own account, and these values are large enough not to affect normal use; the diagnostics-only service in a degraded run uses the same connection and stream limits; it holds no agents, so the per-account agent limit does not apply.

A limit refusal logs Warn `local_connection_limit_reached` (fields uid, limit, scope being account or broker), at most one per account per minute, and a global-limit refusal likewise at most one per minute, so a retrying client cannot flood the run log.

The account name is used for the caller record and error descriptions. A successfully found name is cached for 5 minutes; when no account entry is found or the name is empty, the decimal uid is cached as the name for 30 seconds, and the uid enters the unknown-account bucket. A lookup failure (timeout, unavailable auxiliary source and the like) refuses only the current request, writes no cache, and the next lookup queries the account database again. After a real account's entry expires, the old name keeps being used and is requeried in the background; on a background lookup failure the old name is kept and retried after 30 seconds, and only a definite "no such account" deletes the entry and downgrades the uid to unknown account. Real accounts and no-account uids use separate caches: the real-account cache's entry count depends on the host's account count with no entry limit, so no-account uids cannot push it out; the no-account negative cache is separate, holds at most 1024 entries, evicts in least-recently-used order, and on a hit moves the uid to the front. Concurrent misses for the same uid run only one lookup, and the rest wait for its result. Caller-name lookups and the account lookup of a permission check share one getent gate for the whole process, running at most 4 lookups at once; two callers each opening a gate would let twice the limit of getent processes run at once.

When a call requiring configuration-file permission arrives, it decides "whether the caller's account has read or write permission on the configuration file":

- A user Broker makes no decision. Its configuration file belongs to its own account, and the caller is that account.
- A system Broker spawns a permission-check process on each decision: the child process runs as root, and before entering the protocol loop it switches the supplementary groups, effective group and effective uid in turn to the caller account's values in the account database at that moment, while the real and saved uids remain root, so the caller can neither stop nor read this process. When the target uid and gid already equal the child process's effective identity, it does not switch: skipping requires both the effective uid and effective gid to be the same, and since the Broker starts the child as root, that holds only when the account being checked is also root, so there is no fail-open that decides for another account under root's effective identity. The child process runs this binary with the hidden subcommand `peers internal access-check`, performs one read or write access check on the configuration file, returns the result and exits. The check calls `faccessat2` (`AT_EACCESS`) directly, deciding by effective identity, with `R_OK` for a read check and `W_OK` for a write check; a nonexistent file, a caller without permission, or a path segment that is not a directory is judged not allowed. The decision is not inferred from permission bits, so the result includes the effect of group permissions and access control lists. `faccessat2` requires Linux 5.8 or later; when the kernel returns `ENOSYS` or `EPERM`, the check is treated as its own failure, the call fails with `internal`, and there is no fallback to permission-bit inference, because that fallback would bypass access control lists. macOS has no separate `faccessat2`, and `faccessat(AT_EACCESS)` is decided by the kernel by effective identity, with no permission-bit fallback. The child process's standard error is not inherited from the Broker, and anything written to it is discarded. On a check timeout, a spawn failure, or the child reporting an effective uid that differs from the caller's, the call fails with `internal`; when the account database has no caller uid, it is judged not allowed.

A system Broker runs at most 8 check processes at once, at most 2 per uid. A check first looks up the caller's account, then takes that account's slot, and finally the global slot, so one account cannot fill every slot; taking a slot and the check itself share a 5-second timeout budget, and when a slot cannot be taken within the budget the call fails with `quota_exceeded`, with the explanation `Too many configuration access checks are running; try again shortly.`, rather than proceeding, and one Warn `access_check_busy` (field uid) is logged, at most one per uid per minute. Both slots are released after the child process is reaped, and a timed-out check likewise releases them after the child stops.

The account lookup uses the process-wide getent gate above, at most 4 at once, combined with caller-name lookups. A uid whose lookup fails or times out gets no per-uid slot entry and the request is refused as a failure (fail closed); only a definite "no such account" shares the unknown-account bucket and is judged not allowed, logging one Warn `access_check_unknown_account` (field uid), with all no-account uids sharing one rate-limit window of at most one per minute, the rate limit storing one timestamp and not growing with the uid count. The account slot table keeps only accounts that actually exist; a slot idle for 5 minutes is deleted, and there is a total limit of 4096 entries; when the total limit is full and no idle entry can be deleted, a new account's check fails with `internal`, without growing the table.

On macOS, identity switching does not go through `setgroups`: Darwin's `setgroups` and `initgroups` both limit the static group table by `NGROUPS` (16), so an account in more than 16 groups would get `EINVAL` from a direct switch. The check process first `setegid`s to the account's primary group, then calls Darwin's `initgroups` system call (number 243 in `bsd/kern/syscalls.master`, signature `initgroups(u_int gidsetsize, gid_t *gidset, int gmuid)`, with no libc stub), passing a static table containing only the primary group and the account uid as `gmuid`, and the kernel resolves the other groups through memberd when judging group membership, and finally `seteuid`s to the account uid. The static table therefore never exceeds `NGROUPS`, and the decision is still made by the kernel according to the account's full group membership, including group permissions and ACLs. A failure at any step is handled as a check failure, with no permission-bit fallback. On a switch failure, the check process writes an error with errno into the response's `Error` field and exits with failure; on reading the response the Broker checks `Error` first, and if non-empty fails with `internal` and logs that text at Warn, so errno enters the Broker log and the response is never judged as allowed. This system-call number is a private interface, guarded by macOS's end-to-end tests.

The permission-check process's environment sets only `HOME`, `USER` and `LOGNAME` (from the account database), a fixed `PATH`, and the variables carrying the caller's identity, `PEERS_ACCESS_CHECK_UID`, `PEERS_ACCESS_CHECK_GID` and `PEERS_ACCESS_CHECK_GROUPS`, read and parsed by `lookupIdentityEnv` and `parseID` (`internal/broker/helper/account.go`); no other environment variable is passed. Linux replaces the supplementary groups from the group table in the environment, and Darwin resolves them through `initgroups` in the kernel. The process is a child of the Broker, answers one check and exits.

A system Broker accepts connections from all accounts; which accounts can use it is limited by the local socket's file permission.

On Linux, accounts and groups come from the system's account database through `getent`, whose sources are determined by the NSS configuration, and accounts from sources such as LDAP, SSSD and extrausers can likewise spawn permission-check processes. The lookup uses the absolute path `/usr/bin/getent` or `/bin/getent`, the child environment gives only `LANG=C`, the account name or uid is preceded by `--`, and a single call is limited to 5 seconds. The reply must be exactly one line and match the request; when getent reports not found, it is treated as the account not being in the account database, and when getent is not found, times out, returns another exit code or has an abnormal format, it falls back to `os/user` and logs one Warn, at which point only local-file sources are visible ([ADR-account-database-source](../../adr/adr-account-database-source.md)).

An administrator granting write permission on a system Broker's configuration file to a group delegates management operations to that group's accounts. The decision result is not cached, and changes to file permissions and group membership take effect for the next call. A system Broker's configuration file is created when the system service is installed; when the file does not exist, a call requiring permission always returns `permission_denied`.

A system installation creates the administration group and makes it the group of the new configuration file, and an administrator can also hand an existing file to a group with `chgrp` and `chmod` ([ADR-admin-group](../../adr/adr-admin-group.md), `REQ-broker-config-043`). The administration group is equivalent to being able to edit the configuration file by hand, and gains no ability beyond the configuration file. When `broker.listen`'s port is below 1024, it takes effect only when the configuration file is writable by root alone: a change through `SetConfig` with a caller that is not root returns `permission_denied`; when the file is writable by group or other, hot reload keeps the old value and logs a Warn and a `config_rejected` audit, and startup refuses to start. The configuration directory `/etc/peers` is owned by root and not group-writable, and the configuration file is opened with `O_NOFOLLOW`; details are in [config](design-config.md). A reload triggered by editing the configuration file directly has no account attribution, and the audit's `account` and `actor` are empty.

The permission decision is performed by the local interface's gRPC interceptors, with unary and streaming calls decided by their respective interceptors: it looks up a table by the call's full method name, the entries correspond to the permission table in the external interface contract, and the interceptors are attached to the local service through server options. A user Broker's checker always allows and reads no file; the system Broker's checker spawns a permission-check process that performs one read or write access check on the configuration file. A call outside the table returns `internal`; a checker's own failure returns `internal`, not proceeding, except that a failure to take a check slot because the per-account or global quota is full within the budget returns `quota_exceeded` and says to retry shortly. On insufficient permission it returns `permission_denied`, stating whether read or write permission is missing and giving the configuration file's path. `Status` is not refused for lacking read permission: the interceptor records the read decision in the call's context, and `Status` therefore only omits other accounts' agents, returning everything else as usual.

Topic changes are rate-limited by the caller's account. Each call to `JoinTopic` and `LeaveTopic` consumes one token of that account, with a token bucket of capacity 64 refilling 4 per second; when tokens are insufficient it returns `quota_exceeded`, saying to try again later, and changes no membership. An adapter with a default topic expands a call without a name into one call per default topic, each consuming one token; a call with an empty name is refused before it consumes a token. `LeaveAll` on an agent's removal is not rate-limited. A user Broker has one account; a system Broker counts each account separately, with the time taken from `Deps.Clock`.

A system Broker also limits the number of local topics per account: an account may hold membership in at most 128 topics that have members, and `JoinTopic` returns `quota_exceeded`, saying the topic count has reached the limit, when that account would exceed it; an agent already in one of that account's topics joining again still succeeds. Both limits apply: this one and the topic registry's global limit of 512: when an account first hits 128 the broker refuses, and when all accounts together hit 512 the registry returns `ErrTopicLimit`, both mapped to `quota_exceeded`. A user Broker has one account and is subject only to the global limit of 512.

### Registration

The Broker handles a `RegisterAgent` stream in this order:

1. Identify the caller from the connection's process credentials (unchanged from every other call), and read the first upstream frame. A first frame that is not `registration` ends the stream with `invalid_argument` and the text `a registration stream starts with one registration and carries no other`.
2. Validate the statement. The stable identifier string must be 1 to 512 bytes of valid UTF-8 without control or format characters. When `inbox_socket_path` is set, the path must be absolute, contain no `..` element and equal the stable identifier string, and the identity takes the socket form; otherwise the plain form. The name must pass `envelope.CheckName` (`REQ-agent-messaging-069`). A failure ends the stream with `invalid_argument` and the text `the stable identifier string must be 1 to 512 bytes of UTF-8 without control or format characters`, `the inbox socket path must be absolute, contain no "..", and equal the stable identifier string`, or, for the name, `NameError.Error()` (`the name <rule>`), which never echoes the name.
3. In the socket form, check that the path names a socket file whose owner uid equals the caller's uid, with `lstat` by the Broker process itself; otherwise the stream ends with `permission_denied` and the text `the inbox socket does not belong to this account` (`REQ-broker-config-020`).
4. Derive the agent ID ("Core Data Structures"), and take the caller's account key (`accountKeyFor`, outside `Broker.mu`); when the account lookup fails or times out (not "no such account"), the stream ends with `internal`.
5. Under `Broker.mu`:
   - When an agent of the same account has the ID, attach this stream as a further registration of it, apply the stated name and status as reports ("Reports from Adapters"), and send `registration_complete` with the same `agent_id` (`REQ-agent-messaging-035`).
   - When an agent of another account has the ID, end the stream with `permission_denied` and the same text as step 3.
   - Otherwise, when the account key already holds `broker.max_agents_per_account` agents, end the stream with `quota_exceeded` and the text `cannot register: account <account> already holds <n> agents, the limit set by broker.max_agents_per_account`, and log Warn `register_limit_reached` (fields uid, limit) once per refusal (`REQ-agent-messaging-091`). Otherwise create the agent with the stated name and status, record the name for the account in the name-owner table when it has no unexpired entry there, recompute the disambiguators, and send `registration_complete`.

While the Broker runs diagnostics only, the degraded service sends `not_registered` with `broker_degraded` instead and keeps the stream open.

`broker.max_agents_per_account` (integer, default 256, valid from 1 to 16384, the most streams 256 connections of 64 streams each can carry) counts the agents an account holds, across all its adapters; registrations attached to an agent the account already holds do not count, and every uid in the [unknown-account bucket](../../glossary.md) shares one count (`REQ-agent-messaging-092`). The value is read at each new agent: lowering it below an account's current count ends no registration, and only that account's next new agent is refused. The stream limits of the local interface stay as they are: at most 64 streams per connection and at most 256 local connections per account, so an adapter holding more than 64 registrations opens further connections.

A registration ends when its stream ends for any reason: the adapter closes it, the adapter process exits, the connection breaks, or the Broker refuses or overflows it. When the last registration of an agent ends, the agent is removed: `topic` clears all its membership, public declarations the agent was the last local public member for are retired, the name-owner table's last-held time is updated when the name is no longer held by the owner account, the roster change reaches the peers, and the disambiguators are recomputed. There is no grace period: a later registration with the same identity is a new registration with the same ID, and its adapter rejoins its topics (`REQ-agent-messaging-012`, `REQ-agent-messaging-056`). After a Broker restart every stream has ended; each adapter registers again and gets the same ID.

Downstream events other than deliveries go through each registration's own queue. Consecutive not-yet-sent `agent_changed` events for the same agent are merged into the latest one, and other events are appended in the order they arise. When the queue waiting to be sent reaches 64 events, the Broker ends the stream with `quota_exceeded`, with a description stating the backlog exceeds 64, and logs one Warn `register_events_overflow` (fields uid, agent). The connection itself is not closed, and the adapter can register again. Deliveries have their own limit ("Delivery to Adapters").

### Reports from Adapters

- Name: a compliant `name_report` that differs from the current name renames the agent: `Name` becomes the new name, the former name is recorded in `PrevName` and `PrevNameAt`, the old address immediately becomes invalid, every registration of the agent receives `agent_changed`, and `topic` pushes the membership change (`REQ-agent-messaging-005`). When the new name has no unexpired entry in the name-owner table it is recorded for the agent's account; when the old name is no longer held by the owner account, its last-held time is updated to that moment. With several registrations, the report applied last wins.
- A `name_report` that is not compliant removes the agent and ends each of its registrations with the same `invalid_argument` a refused statement gets (`REQ-agent-messaging-030`).
- Status: a `status_report` updates `Status` and pushes the membership change; it sends no `agent_changed`.
- A second `registration`, or a report before `registration_complete`, breaks the protocol and ends the stream with `invalid_argument` and the text `a registration stream starts with one registration and carries no other`; on a waiting stream reports are ignored. A `delivery_report` with an unknown or already settled `delivery_id` is ignored.

### Delivery to Adapters

Every message for a local agent, from a local send or a peer's delivery request, reaches the agent through one hand-off writer; the steps before it (size check, address resolution, visibility, `broker.offline`, deduplication, the per-peer inbound limit, sender field composition) and after it (settling the result, recording it for deduplication) are those of "Sending" and "Handling Delivery Requests". One attempt:

1. Choose the target agent's registration that attached earliest and is still open. With none, the attempt is not handed.
2. The attempt's duration is the smaller of `send.inbox_timeout` and the time left to the send's local deadline. When it is not greater than 250 milliseconds, the attempt is not made and counts as not handed.
3. When the registration already has 64 deliveries queued or handed and not yet settled, the attempt is not handed.
4. Queue a `delivery` with the next `delivery_id`, `time_limit_ms` set to the attempt's duration minus 250 milliseconds, `sender` set to the composed sender field, `message_id` to the delivery request's message id or, for a local send, the id the Broker generated, and `text` to the body. Once the event is passed to the stream the attempt is handed.
5. Wait for the matching `delivery_report` until the attempt's duration has elapsed.

| Observation | Outcome | Retried within the budget |
|---|---|---|
| `ACCEPTED` | Written: the send succeeds | No |
| `NOT_ACCEPTED` | Not written | Yes, up to `send.inbox_retries` times, waiting `send.inbox_backoff` between attempts; each retry chooses the registration again |
| `UNCERTAIN` or `DELIVERY_OUTCOME_UNSPECIFIED` | Uncertain | No |
| Not handed: no open registration, 64 deliveries outstanding, the stream ended before the hand-off, or too little time left | Not written | Yes, as for `NOT_ACCEPTED` |
| Handed, and the stream ended before a report or the attempt's duration elapsed | Uncertain; a late report is ignored and logged at Debug | No |

When every attempt within the budget was not written, the result is `inbox_unwritable` with the description `Not sent: <name> did not accept the message`, or `Not sent: <name> is no longer registered` when the agent was removed before or during the send; when an attempt was uncertain, the result is `delivery_unknown` with the description `Delivery unknown: <name> did not confirm the message; it may have been delivered`. `<name>` is the target's name part as the address gives it. The code `inbox_unwritable` keeps its name so that peers of earlier releases recognize it. Success means the target's adapter reported that it accepted the message: for a Claude Code agent its MCP adapter wrote the frame into the session ([ADR-inbox-write-by-mcp-adapter](../../adr/adr-inbox-write-by-mcp-adapter.md)), and for the command-line client the message was shown and recorded (`REQ-agent-messaging-015`, `REQ-agent-messaging-066`). Because `sender` and `text` are separate fields, a body cannot change the sender field the adapter receives (`REQ-agent-messaging-078`, `REQ-agent-messaging-079`). The configuration keys `send.inbox_retries` (default 2), `send.inbox_backoff` (default 200ms) and `send.inbox_timeout` (default 5s) govern the hand-off to an adapter.

### Peer Reachability

`broker` keeps one reachability record per peer in the peer table, in memory only: the state (`connected`, `reconnecting` or `unreachable`), the time the state began and the latest reason. Each Broker's record reflects only what it observed; the two sides of a pair can disagree, as after one side restarts. A record starts `unreachable`, with the reason that no link has been established since this Broker started, when the Broker starts or loads the peer, and, for a pairing committed after startup, `connected` when the link is established at that moment and otherwise `reconnecting` from that moment with the grace timer armed, so a pairing whose `Hello` failed becomes `unreachable` once the grace period has passed; the commit is the return of `Connect` on the dialing side, and the accepting side, which has no commit event, gives that record to a peer the first time the tracker meets it without one. The tracker subscribes to `link`: `onUp` makes the record `connected` and stops its timer; `onDown` makes a `connected` record `reconnecting` from the time of the event and arms a timer for `link.reconnect_grace`, read at that moment; the timer's expiry makes the record `unreachable` from that time. `link`'s failure report (`OnFailure`) updates the reason of a record that is not `connected`. A report whose reason is `FailNotAPeer`, `FailRoleMismatch` or `FailVersionIncompatible` makes the record `unreachable` at once. A report that says every attempt of the round failed and every relay tried said the peer is not registered there without having restarted since the link went down makes a `reconnecting` record `unreachable` at once (`REQ-relay-068`); until the relay client can tell this, no report says so. On becoming `unreachable` the tracker calls `topic`'s `DiscardRetained` for the peer and ends the waits of the sends to that peer. Unpairing deletes the record and calls `DiscardRetained`. A direct probe's replacement of a relayed connection, which `link` reports as `onDown` followed by `onUp`, leaves the record `connected` once the `onUp` arrives and leaves no timer running (`REQ-broker-pairing-062`).

The tracker has its own mutex, below `Broker.mu`. It never calls `link`, `topic` or a waiting send while holding it: it records a transition and the actions the transition implies under the lock and runs them after unlocking. It does call `pairing`'s `IsPeer` under its lock, so the peer table's mutex nests below the tracker's; `pairing` never calls back into the tracker or `broker` while holding the peer table's mutex, so the nesting has one direction only. Readers take a copy of one record through one method and hold no lock across a wait. `link` delivers its failure reports and its up and down events on one queue in posting order ([link](design-link.md)), so a report never overtakes the `onUp` that ended its round. The grace timer runs on the Broker's clock; each record carries a generation that every transition advances, and a timer that fires for an earlier generation does nothing. `link.reconnect_grace` is read once, when the link goes down; `link.reconnect_min` is read at each use. A send whose request was written at least once returns `delivery_unknown` when the record becomes `unreachable` during its wait, never a not-sent result.

A link whose connection has silently failed stays established until keepalive closes it, at most `link.keepalive_interval` plus `link.keepalive_timeout`; until then the peer is `connected`, and a request written in that time ends in `delivery_unknown` when no reply arrives within the budget. This is the one case in which a send across a broken path still gives an unknown result.

The reason is chosen from the latest teardown or failure report, in this order of precedence: `FailNotAPeer`, `FailRoleMismatch` or `FailVersionIncompatible`; a `LastRelayFailure` other than none; `LastFailure` otherwise. Its text:

| Source | Reason text |
|---|---|
| No link since start | `no link has been established since this Broker started` |
| `FailUnreachable` | `none of its addresses could be reached` |
| `FailConnectionLost` | `the connection was lost` |
| `FailQueueFull` | `the peer stopped reading and this Broker's send queue filled` |
| `FailProtocol` | `the peer broke the link protocol` |
| `FailInboundLimit` | `the peer sent more state frames than this Broker's inbound limit allows on one connection; the link was closed and will reconnect after a backoff; check the audit log for the link_down record` |
| `FailVersionIncompatible` | `link protocol version incompatible with this peer; upgrade the older Broker`, continued on the accepting side by `: peer speaks link protocol version <N>` |
| `FailRoleMismatch` | `both Brokers consider themselves the dialer for this pair; pair again to fix the roles` |
| `FailNotAPeer` | `the peer no longer recognizes this Broker as its peer (it was unpaired on that side); redialing has stopped; pair again to reconnect` |
| `RelayFailWrongEndpoint` | `the endpoint reached through relay <host:port> is not the Broker the address names` |
| `RelayFailUserLimit` | `relay <host:port> refused: this relay user exceeded a limit` |
| `RelayFailCannotJoin` | `relay <host:port> cannot join the connection at this time` |

Every text of a source that already has a `status_detail` text is that text exactly. The reason for a relay that says the target is not registered is added by the relay redesign (section (f)).

A send that fails because the record is `unreachable` calls `link.Kick` for the peer when this side is the dialer and the peer is not rejected, at most once per `link.reconnect_min` for one peer, and does not wait for the round (`REQ-broker-pairing-064`).

### Sending

1. Verify the body is non-empty, generate a message id, and compute with `envelope`'s `FrameSize` the byte count of the body plus the longest possible signature encoded into a frame, returning `too_large` when it exceeds `envelope.MaxFrameBytes` (1 000 000 bytes), whatever adapter holds the target (`REQ-agent-messaging-026`). This limit is a constant, not configurable. The longest possible sender field is based on the sender's current name and disambiguator: the alias length ranges from 1 to 24, the fingerprint prefix is 12 digits, and whether the sender's name is unique on its own Broker has two cases, each rendered by the sender field rules, taking the one with the largest encoded frame length. The receiver renders the field, so the sender takes the upper bound over all these cases; a local target uses the same value, so the limits are the same locally and across hosts (`REQ-agent-messaging-028`). This frame length is computed by the exported `MaxSendFrameSize`, and the end-to-end tests use it to find the `too_large` boundary.
2. Resolve the target's Broker part. The whole address is first trimmed and split at its last `@`. The candidates are this Broker and the committed peers in the peer table; a Broker's alias is `broker.alias`'s effective value for this Broker and the alias a peer last reported for a peer, compared case-sensitively.
   - When the Broker part contains `#`, the text after its `#` is read as a fingerprint prefix (8 to 64 lowercase hex digits) and matches every candidate whose fingerprint starts with it; the text before `#` is not read. Text after `#` that is not such a prefix matches no candidate (`REQ-agent-messaging-097`).
   - Otherwise the Broker part matches every candidate whose alias equals it, and, when it is 8 to 64 lowercase hex digits, every candidate whose fingerprint starts with it.
   - When two or more candidates match by fingerprint, or one matches by alias and a different one by fingerprint, it returns `ambiguous`, listing each one's alias and fingerprint, whether or not their agents match (`REQ-agent-messaging-095`, `REQ-agent-messaging-101`). When nothing matches, it returns `not_found` with the description `no Broker is known as "<broker part>"`.
   - When exactly one candidate matches, the name part is resolved on it (`REQ-agent-messaging-094`). When several match by alias alone, the name part is resolved on each: a single target on exactly one of them is the target; targets, or ambiguities, on two or more give `ambiguous`, listing every matching agent's unique address; when none yields a target, it returns `not_visible` when some candidate has a match invisible to the caller, and otherwise `not_found` with the description `no agent named "<name>" on the Brokers known as "<broker part>": <alias (fingerprint)>, ...; agents are visible only to agents they share a topic with` (`REQ-agent-messaging-096`); but when a candidate the caller can see matched the name but was skipped because it requires a ref or belongs to another account, when a candidate the caller can see holds the address's ref under another name, or when a candidate the caller can see has the name as its previous name, the description is instead the one the single-Broker path gives for the same candidates, with `on Broker <alias>` written `on the Brokers known as "<broker part>"`. When no candidate yields a target and some of the Brokers known as the Broker part are unreachable, the `not_found` description ends, once per unreachable Broker in fingerprint order, with `; Broker <alias> (<fingerprint>) has been unreachable since <time>, so its agents are not known`, `<time>` written in RFC 3339 UTC to the second (`REQ-agent-messaging-106`).

   When the name part ends with ` [` followed by 6 to 12 lowercase hex digits, that is taken as the disambiguator, and uppercase hex is not treated as a disambiguator.
3. Local target: with the send's budget, as step 4 defines it, as the total budget, resolve the name part, ask `topic` whether the caller and the target are visible, and then hand the message to the target's adapter ("Delivery to Adapters"). The sender field is the caller's display address under this Broker's alias, `#` and this Broker's prefix: the name part carries a disambiguator when `RefMandatory` is true, when the original name differs from the cleaned result, when the name does not fit and is shortened, or when the cleaned name ends like a disambiguator under the address grammar. When the adapter does not accept the message, it retries `send.inbox_retries` times, and after an uncertain hand-off it does not retry; the budget running out returns not delivered. Two local agents may belong to different accounts, and the visibility rule does not change because of that.
4. Remote target: the send's budget starts when `Broker.Send` is entered and ends after `send.request_timeout`, or one second before the call's own deadline when the call carries an earlier one; it covers every attempt, direct and relayed, every wait for a link or a roster and every resend (`REQ-agent-messaging-104`). By the peer's reachability record ("Peer Reachability"):
   - `unreachable`: return at once `peer_unreachable` with the description `Not sent: Broker <alias> has been unreachable since <time>; latest reason: <reason>`, `<time>` written in RFC 3339 UTC to the second. When the reason is not `FailNotAPeer`, `FailRoleMismatch` or `FailVersionIncompatible`, it is followed by `; this Broker keeps trying to reconnect` when this side is the dialer, or `; this Broker is waiting for it to connect` when this side is the acceptor. Nothing is resolved and nothing waited for, and the dialer is prompted as "Peer Reachability" says (`REQ-agent-messaging-017`, `REQ-agent-messaging-105`).
   - `connected` or `reconnecting`: while the link is not established, wait for `link`'s establishment notification until the budget runs out; the send does not prompt a redial, because `link` redials every `link.reconnect_min` while the peer is reconnecting. When the record becomes `unreachable` during the wait, return at once: with `delivery_unknown` and step 5's `no reply` description when the delivery request was written to a link at least once during this send, otherwise as for an `unreachable` record. When the link is established and `topic`'s `RosterReady` for the peer has not fired on that link, wait for it until the budget runs out. Then resolve the name part and check visibility against the peer roster `topic` holds, which while the peer is reconnecting is the retained roster ([topic](design-topic.md), `REQ-agent-messaging-102`, `REQ-agent-messaging-107`); a send whose budget ran out waiting for `RosterReady` resolves against what has arrived. Once the link is established, send the delivery request through `link` and wait for a reply until the budget runs out. The delivery request carries as is the name and disambiguator the caller wrote in the address, not replaced by the member entry's full identifier: a short identifier may come from the owner account's old address, and only the receiver's local ownership judgment can tell whom it points at. A remote member's disambiguator matches by mutual prefix: an address identifier and a member entry identifier match when one is a prefix of the other. When the request could not be handed to the transport because the link just broke, it waits for the link again by the same rule. When the link breaks after the request was written, it waits for the link and resends with the same message id.
5. Settle the result. When a definite reply from the peer is obtained, it is returned as is; when the reply is an error, the `DeliverResult`'s `error` is converted to the local interface's `ErrorDetail`, with the source Broker fingerprint filled as that peer's fingerprint, ignoring the source fingerprint the peer carries. When the error code is within the set the receiver may return (`not_found`, `ambiguous`, `not_visible`, `invalid_argument`, `too_large`, `inbox_unwritable`, `broker_offline`, `delivery_unknown`), the original code is kept and the description is generated locally: strip the leading `Not sent: ` or `Delivery unknown: ` from the peer's description, truncate at a UTF-8 character boundary to at most 512 bytes, add `...` at the end when truncated, and quote it with `strconv.Quote`, written as `Not sent: Broker <alias> said: "<quoted content>"`, with the prefix changed to `Delivery unknown: ` when the code is `delivery_unknown`. When the code is outside the set, the result is `delivery_unknown`, with the local fixed text `Delivery unknown: Broker <alias> returned an error this Broker does not recognize`, not relaying the peer's text. An error the peer returns is not retried. When the peer answers "unsupported" (`link` returns `*link.UnsupportedError`), it returns `version_mismatch` and does not resend: the request reached the other side, which definitely did not handle it. When the reply cannot be decoded, or the reply is not a `DeliverResult`, the result is `delivery_unknown`. When the budget runs out, the result is `delivery_unknown` with the description `Delivery unknown: no reply from <alias> within <elapsed>; the message may have been delivered` when the delivery request was written to a link at least once during this send; otherwise it is `peer_unreachable`, with the description `Not sent: the link to Broker <alias> is reconnecting and was not restored within <budget>; retry shortly` while the record is `reconnecting`, or `Not sent: the link to Broker <alias> did not carry the request within <budget>; retry shortly` while it is `connected`. `<budget>` is the send's budget and `<elapsed>` the time since the send began, both as Go durations rounded to the millisecond (`REQ-agent-messaging-027`, `REQ-agent-messaging-103`).

A send between local agents and a send to a peer do not check `broker.offline` (`REQ-agent-messaging-041`).

For name-part resolution, the name part is the text before the address's last `@`, and the name is first normalized with `envelope`'s `NormalizeName`. Resolution first searches among the agents visible to the caller, and ambiguity is judged only among visible agents:

- One ending in ` [6 to 12 lowercase hex digits]` locates the agent by the disambiguator, with the name for verification. Among visible agents it takes those whose `ID` starts with the identifier; when there is exactly one it then compares the name, the name in the address having first been cleaned by the signature rules: when the identifier is 12 characters, it matches if the cleaned name is exactly the current name, or equals the name this agent gets when its display address or sender field is shortened under some valid alias length (1 to 24 bytes) (the alias length is decided by whoever rendered the address, which may not be this host's current view); a name that is only a prefix of the current name but not equal to any such shortened name does not match. When the identifier is shorter than 12 characters, the cleaned name must be exactly the current name, or the candidate must belong to this name's owner account, otherwise it does not match, and a shortened prefix no longer matches because the address was shortened. A prefix name not belonging to the owner account (for example, naming one's own agent `worker2` to answer `worker`, or naming it `worker` plus padding so the address is shortened) is therefore not selected by a short identifier. When the cleaned name equals a former name and does not match the current name, it returns `not_found`, with the description giving its current address; when it is neither the current name nor a former name it returns `not_found`; when the cleaned name in the address is empty it does not match and likewise returns `not_found`. When several start with the identifier it returns `ambiguous` and lists each one's current address.
- Everything else is taken as a whole name. When the name has an owner, it searches only among the owner account's visible agents for the same name; when exactly one, it takes it, and when several it returns `ambiguous` and lists each one's address with its disambiguator; another account's same-named agent takes no part in the by-name search and can be located only by an address with a disambiguator. When the name has no owner, it searches among all visible agents. A remote member entry whose `RefRequired` is true takes no part in the by-name search.
- When the owner account has no visible same-named agent but another account has a visible same-named agent, or there is a visible same-named member whose `RefRequired` is true, it returns `not_found`, with the description `no agent named "worker" on this Broker: the name belongs to another account; an agent of a different account is reached only by its full address with a disambiguator`. When the receiver handles a delivery request it uses `on this Broker`, and a local send and a send to a peer replace `on this Broker` with `on Broker <alias>`, the alias the named Broker reports. The description does not give these agents' addresses. When the owner account has the name but it is not visible, it still returns `not_visible`.
- When no target exists but a visible agent has it as a former name, it returns `not_found`, with the description giving that agent's current address; the former-name hint likewise takes only the owner account's agents (`REQ-agent-messaging-031`, `REQ-agent-messaging-048`).

When the target exists but matches only agents invisible to the caller, it returns `not_visible`, with no such agent's address in the description; when neither visible nor invisible has a match, it returns `not_found` by the former-name rule above, and without a former-name match the description is `no agent named "<name>" on this Broker; agents are visible only to agents they share a topic with`, with `on this Broker` replaced as for the other-account text. The hint states the visibility rule and never that the agent exists: a remote agent is a candidate only while the peer roster holds it, and the peer roster holds only members of topics in the link's intersection ([topic](design-topic.md)), so a remote agent in no topic, or only in topics no agent of this Broker is in, gives `not_found`, not `not_visible`. `not_visible` means the caller and the target share no topic ([architecture](../architecture.md)).

A remote agent's name, disambiguator and former name come from the member entries the peer sends over the link, with the same resolution rules.

### Handling Delivery Requests

On receiving a request frame, it first validates: `body.message_id` must equal the message id, `parts` must have exactly one item and it must be non-empty text, the remaining budget must exist, and the sender name and target name must each be at most 1024 bytes of original text, otherwise it is refused with `invalid_argument`; a request that fails validation does not enter the deduplication table. This name limit is a constant, not configurable, counted by original bytes, so the strings the receiver writes into logs, error descriptions and the deduplication table are bounded. `role` is not checked.

0. Read `broker.offline`; when true, reply with `broker_offline`, with the description `Broker <this Broker's alias> is offline and refuses messages from other hosts`, do not enter the deduplication table, write no audit, and log one `delivery_refused_offline` run log at Debug.
1. Look up the deduplication table. An existing result returns that result, and a handling entry waits for its result. Whether the sender is still in the roster at this moment is irrelevant to an existing entry: the first request already passed the verification, and a resend must get the same result.
2. On a miss, the sender's name and disambiguator must exactly match the name and disambiguator of one member entry of the link peer that is in the current intersection, counting for a topic whose `Roster` has not yet arrived on this link the peer's retained entries for it ([topic](design-topic.md)). When no entry matches and `RosterReady` for the peer has not fired on this link, wait for it within the request's remaining budget and check again. Otherwise it is refused with `not_visible` and does not enter the deduplication table. The delivery request frame and membership-change status frames are not guaranteed to arrive in order at the receiver ([link](design-link.md)); when the peer just changed its disambiguator and the membership change has not been handled, this delivery is refused; the disambiguator changes only when the peer Broker's agents are added or removed, so the window is short and the cost is accepted. After passing verification it reserves the entry as handling: the reservation is an atomic "reserve on a miss", so of two concurrent requests with the same identifier only one performs the write. When the source already has 4096 entries it refuses with `quota_exceeded`, with the description `Not sent: this Broker holds too many recent messages from your Broker`, and when the whole table is full it refuses with `inbox_unwritable`, with the description `Not sent: the Broker is temporarily holding too many messages`; neither case writes. Concurrency is allowed among the lookup, the verification and the reservation.
3. Resolve the target by the rules above, with ambiguity judged only among agents visible to the sender, so the sender learns nothing about agents it cannot see. The receiver judges once more by local name ownership: a bare address resolves only to the owner account's agent, and when the name belongs to another account it returns `not_found` and logs `delivery_refused_owner`; the sender's judgment merely fails earlier. When the target does not exist or is not visible, the address in the description gives only the name part (the name, with ` [disambiguator]` when needed) followed by `on this Broker`, without the alias: the receiver writes this Broker's role, and the sender names the Broker by the alias that Broker reports.
4. Compose the sender field, the sender's display address, `#` and that peer's fingerprint prefix: the name, with ` [disambiguator]` when needed, `@`, the alias that peer last reported, `#` and the prefix of the fingerprint of the link the request arrived on. The name is first cleaned by `envelope`'s `CleanSignature`, and the field uses the cleaned name; a disambiguator is attached when the cleaned name ends like a disambiguator under the address grammar, when the original name differs from the cleaned result, when the sender's own member entry has `RefRequired` true, or when the sender's name is not unique on its Broker (`REQ-agent-messaging-029`, `REQ-agent-messaging-047`). Here "not unique" is judged by the same member entries as step 2, counting distinct disambiguators by name. The field fits the bounds by the rules under the address grammar (`REQ-agent-messaging-037`); the generated field after `CleanSignature` must be exactly the original, so the receiver can always identify the sender (`REQ-agent-messaging-022`).
5. Compute the local deadline from the remaining budget, as the current time plus the smaller of the remaining budget and the local `send.request_timeout`; when the remaining budget is not greater than 0 it hands nothing, with result `inbox_unwritable`. When the target agent no longer exists, it hands nothing, with result `inbox_unwritable` and the description `Not sent: <name> is no longer registered`.
6. Take a token. Each (source peer fingerprint, target agent) has a token bucket of capacity 10 refilling 1 per 10 seconds; without a token it hands nothing, with result `quota_exceeded` and the description `Not sent: <target name> is receiving too many messages from your Broker; try again in <seconds> seconds`, the seconds rounded up, and the unit written `second` when it is 1. One message takes only one token, and the `send.inbox_retries` retries below do not take another. The token buckets are in memory only, a full bucket is the same as none, and the bucket is deleted when the target agent ends or the peer is unpaired; it is not deleted when the link disconnects, so a peer reconnecting cannot refresh its quota. The table's size is therefore at most the product of the number of paired peers and the number of local agents. Before the deadline it hands the message to the target's adapter ("Delivery to Adapters"), retrying `send.inbox_retries` times when the adapter does not accept it; after the deadline it stops handing. This handling is not cancelled by a link disconnect, running until it gets a result or reaches the deadline, and the result is recorded in the deduplication table as usual, so a sender's resend gets this result. A local send does not go through here and is not subject to this limit.
7. When the adapter accepts the message, the result is success; when a hand-off was uncertain, the result is `delivery_unknown`; otherwise it is `inbox_unwritable`. The result is recorded in the deduplication table and returned.

The delivery request body is an A2A Message with only one text part. Its `message_id` reuses the delivery request's message id, and its `role` is `ROLE_USER`. The receiver hands the text part to the target's adapter as `Delivery.text`.

### Advertised Address Relay

When `directory` opens, it registers the `OnCard` callback, which `relayCard` handles: when the publisher is a peer for which this side is the dialer, it hands the advertised address list the card carries to `pairing`'s `UpdateCardAddresses`, as candidate addresses sourced from a card; a card of a peer for which this side is the acceptor, or of a non-peer, is not written to the peer table. When `config`'s advertised address list changes, `broker` calls `link`'s `AnnounceAddresses`, so each link for which this side is the acceptor receives `PeerInfo`, and calls `directory`'s `Reissue`, issuing a new version of the card immediately when this Broker is public (`REQ-broker-discovery-016`).

The directory is opened by the directory assembler during assembly. `directoryAssembler.Assemble` constructs `directory.Deps` with the identity obtained from `directory.NewIdentity(asm.Pairing)`, `asm.Pairing` as the peer table, `directory.NewLinkTransport(asm.Link)`, `deps.Logger` and `wallClock`, opens the directory through `directory.Open`, and registers `OnCard` at this time. When `asm.Pairing` or `asm.Link` is nil it does not assemble, `Deps.Directory` stays nil, and the Broker uses the built-in non-public implementation; any error from `directory.NewIdentity` fails startup. `directoryAdapter.install` fills the same adapter into `Deps.Directory`, `Deps.Catalog` and `Deps.CardIssuer`, and the adapter implements `PublicTopicDirectory`, `BrokerCatalog` and `CardIssuer`. The assembler also hands the adapter to `pairing` as its card index through `(*Pairing).SetCardIndex`, and `pairing` looks up the cards held for an address with its `CardsByAddress`.

`directoryComponent.Start` calls the directory's `Start` before link listening, then registers the `broker.public` subscription and reads the current value once to call `SetPublic`, covering a change between configuration load and the subscription; a `SetPublic` failure logs a `set_public_failed` run log and does not fail startup. This component does not subscribe to `broker.alias` or the advertised address list, whose relays are handled by the configuration read/write and audit assembler.

When `broker.public` changes from false to true, `publicChanged` takes a snapshot of `publicTopicSet` and calls `DeclarePublicTopic` for each in name order; a single failure logs `public_topic_redeclare_failed` and does not affect the rest. After declaring, it takes the snapshot again and calls `RetirePublicTopic` for topics that lost public members between the two; when it changes from true to false, it only calls `SetPublic(false)`, and withdrawing cards and declarations is done by the directory itself (`REQ-broker-discovery-009`, `REQ-topics-024`).

After a restart, `directoryComponent.AfterReady` calls `RetireInactiveTopics` two minutes after readiness, withdrawing public topics left by the previous run that no agent redeclared this time; `Stop` cancels this timer first, then closes the directory.

When this side first holds a Broker's card and later initiates pairing with it, `OnCard` does not fire again, and the card's address enters the candidate addresses only at the other side's next renewal, at most about a day apart; the handshake has already obtained the address the acceptor gave, so the candidate addresses are not empty.

When `broker.alias` changes, `broker` calls in turn `link`'s `AnnounceAlias`, `directory`'s `Reissue`, and pushes the new address to each registration stream: `AnnounceAlias` makes each link receive `PeerInfo`, `Reissue` issues a new card immediately when this Broker is public, and the address push makes each registration stream receive `agent_changed` with the new display address. When the advertised address list changes, it calls in turn `link`'s `AnnounceAddresses` and `directory`'s `Reissue`. When `broker.listen` changes, it calls `link`'s `Listen` to bind on the new address, and on failure logs one `listen_rebind_failed` run log at error level, with the address and error as fields, without retry. `config` calls subscribers serially in registration order, so these relays execute in commit order. When one change triggers both the alias and the advertised address list notifications, `Reissue` is called once for each notification and not merged.

After a successful pairing nothing further is compared: `pairing` checks the presented fingerprint against the cards it holds for the address during the pairing itself, through the card index the directory assembler installs (`REQ-broker-pairing-023`, [ADR-card-mismatch-fails-pairing](../../adr/adr-card-mismatch-fails-pairing.md)).

### Relay Client Assembly

The relay assembler runs after the peer assembler has constructed `link` and before the configuration read/write assembler:

1. It constructs the relay client with this Broker's identity (`*pairing.Pairing` signs relay registrations, through an adapter that gives its fingerprint as `[32]byte`), the settings `config` provides (relay entries in file order, `link.reconnect_min`, `link.reconnect_max`, `link.keepalive_interval`, `link.keepalive_timeout`, `link.dial_timeout`), a callback for accepted relayed connections, the Broker's logger, and the real clock and a random source as `link` has them ([relayclient](design-relayclient.md)).
2. The relay client is `link`'s relay dialer and `link` receives the relay client's accepted connections, so the two reference each other: `link` is constructed first, by the peer assembler, with a relay dialer that the relay assembler binds to the relay client once the client exists, as the transport `pairing` uses is bound (`internal/broker/latetransport.go`); until it is bound the dialer reports every relay unusable and fails a dial without connecting. The relay client's accept callback is `link`'s `AcceptRelayed`.
3. It gives `pairing` the relay client's "a relay registration is held" query through `(*Pairing).SetRelayRegistered`, so a Broker that does not listen can generate a pairing key while it holds a relay registration (`REQ-broker-pairing-041`).
4. It subscribes to relay entry changes and calls the relay client's `Reconfigure` with the new entries. A change that alters the relay items of the advertised address list also reaches the existing advertised address subscription, so `link`'s `AnnounceAddresses` and `directory`'s `Reissue` run as for any other change of the list.
5. The component starts the relay client after `link` (startup step 8) and closes it before `link`.

`directory` and the peer status rule judge a relay address usable through `config`'s `HasRelayKey`, not through the relay client (`REQ-broker-discovery-013`, `REQ-broker-discovery-021`). A peer whose only known address is at a relay this Broker has stopped using, shown as `registration failed`, or as `registration off` with dialing stopped, is therefore still marked connectable, while `link` skips that address because the relay client's `Usable` reports false, and opens no connection to that relay until its entry changes or the Broker restarts (`REQ-relay-034`). In local-only degradation the relay client is constructed and not started: it holds no relay registration and receives no join offer, so peers connect in neither directly nor through a relay, as [local only](../../glossary.md) states, while a dial through a relay to a peer for which this side is the dialer works as a direct dial does; a relay set to register shows `registering` until the bind succeeds and the component starts the relay client. In diagnostics only it is not constructed, and `relays` is empty.

### Listing Agents and Viewing Status

The list-agents result consists of the local visible agents and the visible remote agents on each link. Each item gives the agent's display address and unique address, rendered by the rules under the address grammar with the alias and fingerprint of the Broker hosting it; a remote item whose peer is no longer in the peer table (the peer was unpaired) is not listed. A local agent's display address carries a disambiguator by name ownership: the owner account's agent carries none when it coexists with no other same-named agent, another account's same-named agent always carries 12 characters, and a name that does not fit and is shortened also carries the full 12 characters; a remote member carries one according to its publisher's `RefRequired`. Each item also gives the account name that registered it, and a remote member gives the account name its publisher self-reports; the account name is for display only and takes no part in addressing, filtering or resolution (`REQ-agent-messaging-050`). Nothing in an item shows the agent's adapter or agent type (`REQ-agent-messaging-060`). When a former name is still within its retention period, the item notes the former name (`REQ-agent-messaging-032`). The caller's own display and unique addresses are given separately, under this Broker's alias and prefix. The `broker` filter keeps the items of every Broker among this Broker and its peers whose alias equals the value and, for 8 to 64 lowercase hex digits, of the Broker whose fingerprint starts with it, so it may keep items of several Brokers; a value that starts the fingerprints of several of them returns `ambiguous` listing each one's alias and fingerprint (`REQ-agent-messaging-099`). Visibility depends only on topics and has nothing to do with which account an agent belongs to.

Terminal output cleans strings coming from the Broker: tab, newline, carriage return, the line separator U+2028 and the paragraph separator U+2029 are shown as spaces, other control characters (C0, DEL, C1) and Unicode format characters (category Cf, including bidirectional overrides) are shown as `\xNN` (code point below 0x100), `\uNNNN` (up to 0xFFFF) or `\UNNNNNNNN` (above 0xFFFF), and an invalid UTF-8 byte is shown as `\xNN`. A value already quoted with `strconv.Quote` is not processed again.

`Status` lists all local agents and their membership, never another Broker. When the caller's account lacks read permission on the configuration file, it omits only other accounts' agents; the alias, fingerprint, advertised addresses, versions, offline and degraded state, the relays and the obsolete relay keys are given in full to every account that can use the Broker (`REQ-broker-config-010`, `REQ-broker-discovery-034`).

Remote agents of a `reconnecting` peer are listed by `ListAgents` from the retained roster, unmarked; whether a peer's agents are listed follows this Broker's own record.

`service status` writes, in order:

```
Broker service, <level> level
  version:      peers <current_version>
  alias:        <alias>
  fingerprint:  <64 lowercase hex>
  addresses:    <kind> <addr>, <kind> <addr>, ...
Broker: degraded (local only): listen address :17443 is unavailable: address already in use
Fix: peers config set broker.listen <free address>, or edit broker.listen in /home/u/.peers/config.yaml
Broker: offline; messages from other hosts are refused. Run peers service online to accept them.

Agents (<n>):
ADDRESS  ACCOUNT  STATUS  TOPICS  PREVIOUS NAME

Relays (<n>):
NAME  ADDRESS  STATE  DETAIL
ignored: <key> is no longer used; remove it with peers config relay change <name>

Update: <available_version> available (running <current_version>); run [sudo ]peers update
```

- The header is always written; the level comes from `Hello`, the rest from `Status`. `addresses` lists the advertised address list in order, each item written `<kind> <addr>` as `broker list` writes it, and is `-` when the list is empty.
- The degraded lines appear only during a degraded run, and the offline line only when offline and not in diagnostics only (`REQ-broker-config-068`).
- The Agents table lists agents sorted by address; ADDRESS is the display address, topics joined by commas in lexicographic order; it is `Agents: none` when empty.
- The Relays table lists every configured relay in configuration order: NAME is the entry name, ADDRESS its `host:port`, STATE its relay state written `registered`, `registering`, `registration failed` or `registration off`, DETAIL the detail; it is `Relays: none` when no relay is configured. No relay API key appears (`REQ-broker-discovery-020`, `REQ-broker-config-076`).
- One `ignored:` line per item of `obsolete_keys`, in order, follows the Relays table (`REQ-broker-config-072`).
- The update line appears when `available_version` is non-empty, with `sudo ` when the level is system (`REQ-update-002`, `REQ-update-028`).
- In diagnostics only it writes the header (the alias from the configuration, `-` for the fingerprint and addresses), the degraded line written `Broker: degraded (diagnostics only): <reason>` and the `Fix:` line, nothing else, and exits 1.
- When no running Broker is found, it writes the state of the Broker services it can see, from the queries of [service](design-service.md), and exits 1: `Broker service, user level` and `  state:        installed, not running; start it with peers service start` when the caller's user level has an installed Broker service; otherwise `Broker service, system level` and `  state:        installed, not running; start it with sudo peers service start` when the system level has one; otherwise `No Broker service is installed at the user or system level; install one with peers service install.`, which for root names only the system level.
- It exits 0 when the Broker runs normally or local only, 1 in diagnostics only, when no Broker runs and on any error, and 2 on a usage error.

`service status` with `--relay` describes the relay service instead and is in [service](design-service.md); it calls no Broker.

`ListTopics` returns the topics the caller has joined and the known public topics, with public topics listing only those the caller has not joined (`REQ-topics-013`). Each public topic gives the name, description, the description's publisher, the publisher's alias, and the number of valid declarations of the name: `publisher_fingerprint` is the publisher's 64-digit lowercase hex fingerprint, `publisher_alias` is the alias a peer last reported and the alias a valid card carries for another publisher, empty when neither exists, and `declarers` is the number of valid declarations of the name. The description is taken in tiers by local, peer and other publisher, with the rules in [directory](design-directory.md)'s "External Interface Contract". These three fields are only added and do not raise the local protocol version (`REQ-topics-031`).

### Version Checking

The periodic check runs inside the Broker process. After starting it first waits 1 minute, then checks once immediately, and thereafter checks every `update.check_interval`; it does not check when `update.check` is false. After changing `update.check` or `update.check_interval`, the current period is not interrupted and the new value takes effect from the next period. When `update.check` becomes false, the available version already in memory is cleared immediately, and `service status` and adapters' update hints no longer report that version, without waiting for the next period or a restart; when it becomes true again, checks from the next period onwards refill the result. The check result is kept in memory only, not written to disk, and is checked again after a Broker restart. When the check request fails or the reply cannot be parsed, it only logs a Debug run log, writes no audit and does not affect other functions; when the current version is not a formal release, it does not check at all and logs nothing (`REQ-update-001`). The result is protected by a mutex, and a reader sees the previous complete result or a new one.

Version comparison uses semantic versioning. When the current version is not a valid formal release, such as `dev`, `e2e` or a version with `SNAPSHOT`, the Broker does not check. The available version is only the version returned by the GitHub API's latest formal release endpoint; pre-releases and drafts do not participate ([REF-github-rest-api](../../references.md)).

`UpdateStatus` returns the current version, the available version and the release page address; when there is no available version, the available version is empty. `Status` carries the same two versions, from which `service status` writes its update line, and an adapter appends its update hint from `UpdateStatus` ([mcpserver](design-mcpserver.md)). The version check is the only part of updating inside the Broker: the update itself is `peers update`, run by the user in a terminal, which downloads, verifies and replaces the binary and restarts the running peers services of its level ([update](design-update.md), [ADR-self-update](../../adr/adr-self-update.md)). The Broker answers no call that starts an update, and it writes no audit record about an update.

## Error and Failure Semantics

| Situation | Error code | Retry? |
|---|---|---|
| The body is empty, the message id is not a UUID, or the sender name or target name's original text exceeds 1024 bytes; changing `broker.listen` when this run's listen address comes from a startup parameter; changing `broker.listen` to a new address that cannot be bound (`REQ-broker-config-034`); changing a key-type configuration item; an invalidly written `Connect` address; generating a pairing key when this run does not listen and holds no relay registration; `JoinTopic` or `LeaveTopic` with an empty name | `invalid_argument` | No |
| A registration's first frame is not `registration`, a frame breaks the stream's protocol, the stable identifier string or inbox socket path breaks its rule, or the stated or reported name is not compliant | `invalid_argument` | No; the adapter corrects the statement |
| Joining a topic publicly when this Broker is not public | `invalid_argument` | No |
| The number of local public topic declarations reaches the limit | `quota_exceeded` | No |
| The number of topics with local members, or the number of local members in one topic, reaches the limit, or under a system Broker an account's topic count reaches the 128 limit | `quota_exceeded` | No |
| Topic changes by one account exceed the allowed rate | `quota_exceeded` | Yes, retry later |
| The registration downstream stream's backlog exceeds the limit | `quota_exceeded` | The adapter may register again |
| The account already holds `broker.max_agents_per_account` agents and the registration would create another | `quota_exceeded` | After one of the account's agents is removed |
| A public topic description is invalid | `invalid_argument` | No |
| The encoded frame exceeds the limit | `too_large` | No |
| The Broker part names no Broker among this Broker and its peers, the name or disambiguator does not exist; the target is an agent's former name and the description gives its current address; a target without a disambiguator names a name that belongs to another account and the description states this | `not_found` | No |
| The address matches several visible agents, on one Broker or on several Brokers reporting one alias; a fingerprint prefix names several Brokers; `Disconnect`'s `broker` names several peers | `ambiguous` | No |
| The caller and the target are not visible | `not_visible` | No |
| The caller's account lacks the required permission on the configuration file | `permission_denied` | No |
| A registration states an inbox socket that is not a socket owned by the caller's account, or an identity another account's agent holds | `permission_denied` | No |
| A permission check cannot take a free check slot because the per-account or global quota is full | `quota_exceeded` | Yes, retry later |
| A peer delivery request arrives while this Broker is offline | `broker_offline` | No |
| A call uses a feature unavailable during a degraded run: any call in diagnostics only, `CreatePairingKey` in local only | `broker_degraded` | No |
| The agent identity on a call is invalid or belongs to another account; a registration arrives while the Broker runs diagnostics only (an event, with the stream left open) | `not_registered` | No |
| `Hello` with another protocol version, a later call on a rejected connection, or any `Register` stream | `version_mismatch` | No |
| The other side refuses the pairing, the handshake fails, or the presented fingerprint matches none of the cards held for a checked address | `pairing_rejected` | No |
| The peer is unreachable; the budget ran out while the delivery request was never written to a link; a direct `Connect` address cannot be connected | `peer_unreachable` | No for an unreachable peer, which fails at once and prompts the dialer to redial; a send to a reconnecting peer waits within the budget for the link, which the dialer redials every `link.reconnect_min` and the acceptor waits for |
| A pairing through a relay fails for a relay reason, or names a relay this Broker has stopped using | `relay_failed` | No; a stopped relay resumes after its entry changes or the Broker restarts |
| The target's adapter definitely did not accept the message, or the target agent was removed | `inbox_unwritable` | Yes, retried by the Broker hosting the target, returned when exhausted |
| A peer's delivery fills that source's deduplication-table share, or a peer exceeds the quota to the same agent | `quota_exceeded` | No |
| No definite reply after the request was sent, or the target's adapter reported uncertain, or its stream ended or its time ran out after the hand-off | `delivery_unknown` | Resend after the link is re-established; not retried after an uncertain hand-off |
| An in-set error returned by the peer | The original error code, with the description relayed locally as `Broker <alias> said: "..."` | No |
| An out-of-set error returned by the peer | `delivery_unknown`, with locally fixed text | No |

When the peer returns an out-of-set error code, it also logs one `peer_delivery_error_unrecognized` run log at Warn, with fields for the peer fingerprint and the error code's integer value, not the peer's description.

When it refuses by-name resolution because of name ownership, it logs one `delivery_refused_owner` at Info, with fields for name, owner_uid, matched_uids (the uids of the skipped same-named agents, ascending) and from (the local sender's short identifier or the peer fingerprint), not the body; a normal send after the original owner leaves also triggers it, so it uses Info rather than Warn. When the owner table is full and all of that account's entries are held, it logs Warn `name_owner_table_full` (uid, account_key, limit), once per account key until it falls back below the limit. When `name-owners.json` cannot be parsed or its format is unknown, it logs Warn `name_owners_unreadable` and starts from an empty table.

A startup failure is not returned through the local interface, except for a degradable failure after the account lock when `--allow-degraded` is given: a listen bind failure and an unavailable data directory or audit log are returned through `Status` and `broker_degraded`, see "Degraded Run". The process exits with a non-zero code and states the reason on standard error: an existing instance holding the account lock, an invalid configuration, a listen address unavailable, a runtime directory whose owner or permission does not match. A user Broker is started by a service manager or by the user in a terminal, and an adapter's call returns an error stating that no Broker is available before it starts and answers the local socket. Exit code values and the standard error format are in the command line part of "External Interface Contract".

A send is idempotent for the same message id, and idempotence holds only while the deduplication table retains the entry; when the receiver's Broker restarts between two requests, the same message may be written twice. After returning a not-delivered kind of error the system delivers no more (`REQ-agent-messaging-019`); after returning `delivery_unknown` it likewise delivers no more, but the message may already have been written.

### Error Codes and gRPC Status Codes

Local interface errors are returned as gRPC statuses, and the status carries an `ErrorDetail`. Error codes map to gRPC status codes by the table below, and an unknown numeric error code is handled as `internal`.

| Error code | gRPC status code |
|---|---|
| `unspecified` | `Internal` |
| `invalid_argument` | `InvalidArgument` |
| `too_large` | `InvalidArgument` |
| `not_found` | `NotFound` |
| `ambiguous` | `FailedPrecondition` |
| `not_visible` | `FailedPrecondition` |
| `peer_unreachable` | `Unavailable` |
| `inbox_unwritable` | `Unavailable` |
| `delivery_unknown` | `Unknown` |
| `pairing_rejected` | `FailedPrecondition` |
| `permission_denied` | `PermissionDenied` |
| `not_registered` | `FailedPrecondition` |
| `version_mismatch` | `FailedPrecondition` |
| `quota_exceeded` | `ResourceExhausted` |
| `broker_offline` | `FailedPrecondition` |
| `broker_degraded` | `FailedPrecondition` |
| `relay_failed` | `Unavailable` |
| `internal` | `Internal` |

## Concurrency and Transaction Boundaries

The agent table is protected by one read-write lock, `Broker.mu`: creating, attaching and removing agents, applying reports and recomputing disambiguators happen under it. Each registration stream has one receive loop, which applies the adapter's reports and settles delivery reports, and one sender fed by the stream's queue. A delivery attempt waits outside `Broker.mu`, on the registration's table of deliveries queued or handed and not yet settled, keyed by `delivery_id`, which has its own lock; removing the last registration of an agent settles every delivery handed to it as uncertain, and every queued one not yet handed as not handed, before the agent leaves the table. Several deliveries to one agent may be outstanding at once, up to 64 per registration, with no guaranteed order among them.

A send reads the agent table and the roster only briefly while resolving the address, and holds no lock while waiting for a link reply or an adapter's report. The reachability tracker's lock is below `Broker.mu`, and the peer table's lock nests below the tracker's; a send waits for a link, a roster or a reply holding neither. Several sends of the same agent may run in parallel, with no guaranteed arrival order among them. The deduplication table has its own lock, and the reservation (reserve on a miss as handling) is atomic, so of two concurrently arriving requests with the same identifier only one performs the hand-off while the other waits for its result. Configuration-change relays execute serially in the order `config` commits, the relay entry change among them.

The caller record is written once when the connection is established and is read-only afterwards. No lock is held between a permission decision and the following operation: when the file permission is revoked after the decision passes, this call still executes. The permission-check process's slots are protected by one lock inside the checker: a check takes that account's slot first, then the global slot, and both are released after the child process is reaped. Account lookups for the agent limit, name-owner table writes and scans happen outside `Broker.mu`, which only takes a snapshot.

`Status` and `ListBrokers` read the relay client's states outside `Broker.mu`; the relay client copies them under its own lock and never holds it across a network operation. A peer management call holds no agent table lock while waiting for the pairing handshake; `Connect`'s duration is bounded by `pairing`'s handshake limit and, through a relay, by the relay client's dial limits, and then by its wait for the link.

### Test Hooks

A binary built with the `peers_testenv` build tag reads a duration offset from the file pointed at by the environment variable `PEERS_TEST_CLOCK_FILE` and replaces `wallClock` (`internal/broker/wallclock.go`) with a clock returning the current time plus that offset (`internal/broker/wallclock_testenv.go`). `wallClock` is passed only by the directory assembler to `directory.Deps.Now`, and link, pairing and the Broker's own timing are unaffected. A release build does not contain this hook.

## Extension Points

An agent of a new kind joins as a new adapter on the local interface, with no change to the Broker: it states names and a stable identifier string, reports status, and accepts or refuses each delivery ([adapter](design-adapter.md)). Every adapter is bound by the same account rules and limits.

How a message reaches an agent not on the local host is a second extension point, reserved for interoperation with agents using other protocols. The current implementation has only one: request the peer Broker to deliver through `link`, directly or through a relay. Address resolution yields "which agent on which peer", independent of how it is reached. The following rules apply to any way of reaching: the send result is only success, not delivered or unknown; one send has `send.request_timeout` as its budget; a message resent with the same message id is deduplicated by message id.

## Implementation Status

| Capability | Status | Code |
|---|---|---|
| Deployment form from the account, with no level parameter | Implemented | `internal/broker/run.go` (`Run`) |
| Account lock and listen address binding | Implemented | `internal/broker/lock.go` (`AcquireAccountLock`), `internal/broker/localsock.go` (`BindLocalSocket`), `internal/broker/run.go` (`Run`) |
| Starting inside a session's process tree | Implemented | `internal/broker/run.go` (`Run`) |
| Local interface and version handshake | Implemented | `internal/broker/broker.go` (`New`), `internal/broker/hello.go` (`Hello`, `answerHello`), `internal/broker/version_reject.go` |
| Level in `Hello` | Implemented | `internal/broker/hello.go` (`answerHello`), `internal/broker/degradedsvc.go` (`Hello`) |
| Caller identification | Implemented | `internal/broker/caller.go` (`ReadPeerCred`, `CallerFrom`) |
| Permission decision hookup and the user Broker's always-allow | Implemented | `internal/broker/access.go` (`methodAccess`, `accessUnaryInterceptor`, `accessStreamInterceptor`, `allowAllAccess`), `internal/broker/configassemble.go` (`configWiring`) |
| System permission-check process | Implemented | `internal/broker/helper/access.go` (`AccessChecker`, `RunAccessCheck`), `internal/broker/helper/access_darwin.go`, `internal/broker/system_wiring.go` (`systemChecker`) |
| Registration through `RegisterAgent`: statement, identity forms, ownership, compliance, attach and removal | Implemented | `internal/broker/registeragent.go` (`RegisterAgent`), `internal/broker/statement.go` (`checkStatement`) |
| Agent limit per account as `broker.max_agents_per_account` | Implemented | `internal/broker/agentlimit.go` (`agentLimitLocked`), `internal/broker/registeragent.go` (`startAdapterRegistration`) |
| Name and status reports from adapters | Implemented | `internal/broker/registeragent.go`, `internal/broker/tracking.go` |
| Refusing `Register` from clients of an earlier release | Implemented | `internal/broker/register.go` (`Register`), `internal/broker/degradedsvc.go` |
| Delivery to adapters and outcome mapping | Implemented | `internal/broker/adapterdelivery.go` (`adapterHandoff`, `deliveryQueue`), `internal/broker/inboxwrite.go` (`writeInbox`) |
| Address generation and resolution | Implemented | `internal/broker/address.go` (`AgentIDFor`, `ComputeRefs`, `FormatDisplay`, `ParseAddress`, `splitNameRef`, `validRef`), `internal/broker/resolve.go` (`parseTargetAddress`, `pickTarget`, `pickTargetByName`, `localRefMatch`, `truncatedNameAtSomeAlias`), `internal/broker/agents.go` (`nameRefFlagsLocked`, `recomputeRefsLocked`) |
| Unique and display addresses, the fingerprint prefix and the sender field | Implemented | `internal/broker/address.go` (`FingerprintPrefix`, `FormatDisplay`, `FormatUnique`, `FormatSender`, `ParseAddress`), `internal/broker/agents.go` (`uniqueAddressOf`, `truncatedNeedsFullRef`), `internal/broker/signature.go` (`MaxSendFrameSize`), `internal/broker/receive.go` (sender field), `internal/broker/listagents.go` |
| Resolving the Broker part by fingerprint prefix or alias among this Broker and its peers | Implemented | `internal/broker/brokerref.go` (`matchBrokers`, `brokerLabel`, `selfFingerprint`), `internal/broker/address.go` (`ParseAddress`, `ParseBrokerRef`), `internal/broker/send.go` (`sendResolved`, `sendAmongAliases`), `internal/broker/listagents.go` (broker filter) |
| Name ownership and expiry release | Implemented | `internal/broker/nameowner.go` (`nameOwnerState`, `recordNameOwnerLocked`, `expireNameOwnerLocked`, `releaseNameOwnerLocked`) |
| Send, retry and result settlement | Implemented | `internal/broker/send.go` (`Send`), `internal/broker/sendpeer.go` (`sendToPeer`) |
| Delivery request handling, signature and deduplication | Implemented | `internal/broker/receive.go` (`handleDeliver`), `internal/broker/signature.go` (`signatureFor`), `internal/broker/dedupe.go` (`dedupeTable`) |
| Relays between packages | Implemented | `internal/broker/latetransport.go` (`lateTransport`), `internal/broker/peerassemble.go`, `internal/broker/topicassemble.go`, `internal/broker/localalias.go` (`localAliasChanged`) |
| Configuration change and advertised address change relays | Implemented | `internal/broker/configwire.go`, `internal/broker/configassemble.go` |
| Card addresses to pairing | Implemented | `internal/broker/discoveryrelay.go` (`relayCard`) |
| Card index for pairing's card check | Implemented | `internal/broker/dirassemble.go` (`assembleWith`) |
| Directory assembly: public switch, public topic adapter and non-peer listing | Implemented | `internal/broker/diradapter.go` (`directoryAdapter`), `internal/broker/dirassemble.go` (`directoryAssembler`, `directoryComponent`), `internal/broker/discoveryrelay.go` (`publicChanged`) |
| Relay client assembly | Implemented | `internal/broker/relayassemble.go` (`relayAssembler`), `internal/broker/laterelay.go` (`lateRelayDialer`), `internal/broker/relaycomponent.go` (`relayComponent`), `internal/broker/run.go` (`Run`) |
| Pairing and peer management local calls | Partially implemented | `internal/broker/connect_rpc.go` (`Connect`), `internal/broker/disconnect_rpc.go`, `internal/broker/pairkey_rpc.go`, `internal/broker/listbrokers.go` (`ListBrokers`), `internal/broker/peerinfo.go` (`peerStatusDetail`, `sortBrokerInfos`) |
| Relay failure reasons in `Connect` | Implemented | `internal/broker/peererrors.go` (`connectError`), `internal/broker/peeraudit.go` (`connectEvent`), `internal/broker/errors.go` (`toStatus`, `grpcCode`), `internal/broker/localpb/local.proto` (`RelayFailureReason`) |
| The address-list status detail in `ListBrokers` | Implemented | `internal/broker/peerinfo.go` (`peerStatusDetail`) |
| `ListBrokers` link path, relay, relays and the relay status details | Implemented | `internal/broker/peerinfo.go` (`peerBrokerInfo`, `peerStatusDetail`), `internal/broker/peerlinkadapter.go` (`peerLinkStatus`), `internal/broker/listbrokers.go` (`ListBrokers`), `internal/broker/relays.go` (`configuredRelays`, `relaysInfo`, `relayStateToProto`) |
| `Status` describing this Broker only: header fields and relays, no peers | Implemented | `internal/broker/status.go` (`Status`), `internal/broker/degradedsvc.go` (`Status`), `internal/broker/relays.go` (`configuredRelays`, `relaysInfo`, `relayStateToProto`) |
| Configuration read/write and audit local calls | Implemented | `internal/broker/configrpc.go`, `internal/broker/auditrpc.go` |
| Terminal commands that call the local interface, with the level in their output | Partially implemented | `internal/mcpserver/termcmd/client.go` (`RunStatus`, `RunPeerList`, `RunSetOnline`, `RunConfigSet`, `RunPairingKeyCreate`, `RunPeerConnect`, `RunPeerDisconnect`, `dial`), `internal/mcpserver/termcmd/format.go` (`WriteStatus`, `WriteBrokerList`), `cmd/peers/termcmd_cmd.go` (`serviceStatusCommand`) |
| Version check and `UpdateStatus` | Implemented | `internal/broker/updatecheck.go` (`startUpdateChecks`, `UpdateStatus`), `internal/update/checker.go` (`Checker`) |
| No local call that starts an update: `ApplyUpdate` removed from the local interface | Implemented | `internal/broker/localpb/local.proto` (`Local` has no `ApplyUpdate`; `ErrorCode` 16 and 17 reserved) |
| Run log handler in `internal/runlog`, shared with the relay | Implemented | `internal/runlog/runlog.go` (`NewLogger`, `ParseLogLevel`) |
| Degraded run | Implemented | `internal/broker/run.go` (`Run`), `internal/broker/degradedstate.go` (`degradedStateFor`), `internal/broker/degradedsvc.go`, `internal/broker/listenretry.go`, `internal/broker/diagwatch.go`, `internal/broker/datafault.go` |
| Refusing delivery when offline | Implemented | `internal/broker/receive.go` (`handleDeliver`), `internal/broker/delivery_wire.go`, `internal/broker/status.go` (`Status`), `internal/broker/listbrokers.go` (`ListBrokers`) |
