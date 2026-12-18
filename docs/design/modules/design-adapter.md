# adapter

An [adapter](../../glossary.md) is a process on a [Broker](../../glossary.md)'s host that holds [agents](../../glossary.md) on the Broker's [local interface](../../glossary.md) and represents them: it states each agent's name and [stable identifier string](../../glossary.md), reports its status, accepts the messages the Broker hands it for each agent and reports whether it accepted each one. This document owns that contract, the registration stream as every adapter sees it, and the default-topic rules of `internal/adapter`. The runtime every adapter in this repository is built on, the registration lifecycle, delivery dispatch, topic memory and state machine, is the [SDK](sdk/design-sdk.md): the [MCP adapter](design-mcpserver.md), the [command-line client](design-chat.md) and the test adapter of the end-to-end tests use it. The Broker's side of the same stream, the agent table and how a delivery result reaches the sender are in [broker](design-broker.md). The mental model is a tenancy: an agent exists exactly as long as an adapter keeps a registration stream open for it, and everything addressed to the agent arrives on that stream and is answered on it.

Reading guide: Core Concepts, the registration stream under External Interface Contract, and Determining the Default Topic give the model; the contract tables, the project configuration file and the address normalization are reference for implementers. The runtime that carries the stream is [sdk](sdk/design-sdk.md).

## Core Concepts

The Broker does not know what kind of program an agent is. It knows only registrations: a registration is one bidirectional stream on the local interface, opened by an adapter process, whose first frame states the agent's name and stable identifier string ([ADR-agents-as-adapter-registrations](../../adr/adr-agents-as-adapter-registrations.md)). The agent exists while at least one registration of it lasts; when the last one ends, for any reason, the Broker removes the agent. Nothing is kept for a grace period, and registering again is a new registration that yields the same identity.

The same stream carries messages to the agent. The Broker hands each message to the adapter as a delivery event and waits for the adapter's report: accepted, not accepted, or uncertain. What "accepted" means is the adapter's business and is the only point at which a send succeeds ([ADR-inbox-write-is-success](../../adr/adr-inbox-write-is-success.md)): the MCP adapter accepts for the `claude-code` agent type once the frame is written into its session's [inbox socket](../../glossary.md), for the `codex` agent type once Codex reports the message queued for the session's thread, over its app-server control socket or through `codex queue` when the socket is unavailable, and for the `opencode` agent type once opencode's background service answers with the added message; the command-line client accepts once the message is shown and recorded. "Not accepted" is a promise that the message went nowhere, so the Broker may retry; "uncertain" makes the sender's result Delivery unknown. Because the Broker writes into no agent itself, it holds no code specific to Claude Code or to any other agent program.

An agent's identity is derived by the Broker from the caller's account and the stable identifier string the adapter states ([ADR-agent-identity-from-stable-identifier](../../adr/adr-agent-identity-from-stable-identifier.md)). The same account and string give the same agent ID, and so the same [disambiguator](../../glossary.md) rules, whenever the adapter registers again, including after it restarts. An adapter that receives on an inbox socket it owns states that socket's path, and the identity is then the one Claude Code itself shows for the session.

## Responsibilities

- State the registration-stream contract every adapter follows: the frame layout, and the rules on the name, the stable identifier string, the inbox socket path, the status, the name report, the delivery report, the three outcomes, the message body and the agent type, together with the refusals the Broker sends.
- Determine the default topics of a working directory: the project configuration file's topic list, else the normalized repository origin, else none; and state whether the project configuration file turns automatic joining off (`REQ-topics-015` to `REQ-topics-021`, `REQ-topics-032`, `REQ-topics-033`).
- Read the project configuration file from a working directory upward, following links and checking ownership, and give an undecided answer when the repository lookup times out.
- Normalize a repository address to a topic name by its spelling (`REQ-topics-017`).

### Non-Responsibilities

- Does not select or reach the Broker, and does not check the account answering on the socket; [localclient](design-localclient.md) owns both.
- Does not register agents, dispatch deliveries, keep topic memory, register again after a loss or back off; the [SDK](sdk/design-sdk.md) owns the runtime.
- Does not decide whether to join a default topic, or when; each adapter decides with the Broker's `auto_join` and the project file's `auto_join` (the MCP adapter on its first registration, the command-line client when a session is created).
- Does not write a message anywhere or persist anything; the adapter's handler hands a delivery on, the SDK carries the outcome back, and the program's store keeps what it chooses.
- Does not decide name compliance; [envelope](design-envelope.md) owns the rule and the Broker enforces it.

## External Interface Contract

### Registration Stream

Every adapter, inside or outside this repository, registers through one RPC of the local interface. The message definitions are part of `pkg/peers/localpb`; the Broker's handling of them is in [broker](design-broker.md).

```proto
service Local {
  rpc RegisterAgent(stream AgentUp) returns (stream AgentDown);
  ...
}

message AgentUp {          // adapter to Broker
  oneof event {
    Registration registration = 1;    // the first frame, exactly once
    NameReport name_report = 2;       // after registration_complete
    StatusReport status_report = 3;   // after registration_complete
    DeliveryReport delivery_report = 4; // once per delivery
  }
}

message Registration {
  string name = 1;
  string stable_id = 2;
  string inbox_socket_path = 3;       // empty unless the agent receives on a socket the adapter owns
  optional AgentStatus status = 4;    // absent: no status reported
}

message NameReport { string name = 1; }
message StatusReport { AgentStatus status = 1; }

message DeliveryReport {
  uint64 delivery_id = 1;
  DeliveryOutcome outcome = 2;
  string detail = 3;                  // for the Broker's debug log only
}

enum DeliveryOutcome {
  DELIVERY_OUTCOME_UNSPECIFIED = 0;   // treated as uncertain
  DELIVERY_OUTCOME_ACCEPTED = 1;
  DELIVERY_OUTCOME_NOT_ACCEPTED = 2;
  DELIVERY_OUTCOME_UNCERTAIN = 3;
}

message AgentDown {        // Broker to adapter
  oneof event {
    RegistrationComplete registration_complete = 1; // agent_id, agent_address, agent_unique_address, auto_join, agent_sender_field
    RegistrationProblem not_registered = 2;         // only broker_degraded
    AgentChangedEvent agent_changed = 3;
    Delivery delivery = 4;
  }
}

message Delivery {
  uint64 delivery_id = 1;   // increasing per stream, from 1
  string message_id = 2;    // a canonical UUID
  string sender = 3;        // the sender field: the sender's display address, "#" and its Broker's fingerprint prefix
  string text = 4;          // the body as sent
  uint32 time_limit_ms = 5; // the time within which the report must arrive
}
```

`RegistrationComplete`, `RegistrationProblem`, `AgentChangedEvent` and `AgentStatus` are the existing messages of the local interface. `RegistrationComplete` and `AgentChangedEvent` carry `agent_sender_field`, the sender field this Broker renders for the agent's messages to agents on this Broker, equal to the `sender` a local recipient sees; it is empty where the Broker cannot render one or from a Broker of an earlier release. `localpb.ProtocolVersion` stays 1: adding a call and messages is a compatible change of the local interface. The earlier `Register` call stays in the service definition only so that an MCP server process of an earlier release still running in a session gets a reason: the Broker ends every `Register` stream at once with `version_mismatch` and the text `This MCP server runs an older peers than the Broker. Add --agent-type claude-code to the peer MCP server's registration (claude mcp add) and reconnect it with /mcp, or restart the Broker if it is the one running the older peers.` (`REQ-broker-config-016`).

The rules every adapter follows on the stream:

| Item | Rule |
|---|---|
| Name | Compliant by [envelope](design-envelope.md)'s `CheckName`; the Broker refuses any other name and never rewrites one (`REQ-agent-messaging-069`). The agent takes exactly this name (`REQ-agent-messaging-055`). |
| Stable identifier string | 1 to 512 bytes of valid UTF-8 with no control or format character. The adapter states the same string whenever it registers the same agent again, including after it restarts; two agents of one account with different strings are different agents (`REQ-agent-messaging-070`, `REQ-agent-messaging-087`). The string is not a secret. |
| Inbox socket path | Set only by an adapter whose agent receives on a local socket that the adapter's account owns; it must be absolute, contain no `..` element and equal the stable identifier string. The Broker checks that it names a socket owned by the caller's account (`REQ-broker-config-020`). |
| Status | One of `idle`, `busy`, `waiting`, `shell`, or `AGENT_STATUS_UNSPECIFIED` when the adapter knows the agent's status is none of them. An agent whose adapter never reports a status is listed as idle; one reported as unspecified is listed without a status (`REQ-agent-messaging-072`, `REQ-agent-messaging-073`). |
| Name report | Renames the agent: the previous name is kept for 10 minutes, the old address stops resolving at once, and every registration of the agent gets `agent_changed`. With several registrations the latest report wins. A non-compliant name report removes the agent and ends every registration of it with the name refusal (`REQ-agent-messaging-005`, `REQ-agent-messaging-030`). |
| Delivery report | Exactly one per delivery, carrying its `delivery_id`, within `time_limit_ms` of receiving the delivery. A report for an unknown or already settled id, or one that arrives late, is ignored. |
| Accepted | The adapter has handed the message on in the way its kind defines and is answerable for it; the sender's send succeeds (`REQ-agent-messaging-066`). |
| Not accepted | Reported only when the message has certainly not been handed on; the Broker may hand the same message again, to this or another registration of the agent, within the send's time budget (`REQ-agent-messaging-089`). |
| Uncertain | Anything else; the sender's result is Delivery unknown, and the Broker does not hand the message again (`REQ-agent-messaging-065`). |
| Message body | Kept in memory only; an adapter writes no body to disk, except a program that supplies a store to the [SDK](sdk/design-sdk.md) and records its own agents' messages there (`REQ-human-channel-021`). |
| Agent type | Nothing on the stream states what kind of program the agent is, so nothing another agent sees can show it (`REQ-agent-messaging-060`). |

The Broker hands a delivery to the registration of the agent that attached earliest and is still open, at most 64 unreported deliveries per registration, and sets `time_limit_ms` to the attempt's duration minus 250 milliseconds; an attempt lasts at most `send.inbox_timeout` (5 seconds by default) and never beyond the send's own deadline. `sender` is the signature the Broker composes for the receiving side: it passes [envelope](design-envelope.md)'s `SignatureIntact`, and the body travels in a separate field, so no body text can change it (`REQ-agent-messaging-078`, `REQ-agent-messaging-079`).

An adapter hands the deliveries of one registration to its handler one at a time, in the order the Broker sends them on the stream. A delivery whose time limit passes while it waits for an earlier one is reported not accepted, with a detail saying it waited past its time limit, and its handler is not called. While a handler runs, the time limit still bounds the report: when the handler returns by the limit, its own outcome is reported even if the limit passes in the same instant, and otherwise the report is uncertain. A handler that has not returned by the deadline does not hold back the next delivery: once the dispatcher has settled the late one as uncertain, the next delivery is handed off, so an agent type that must not overlap keeps its own per-session serialization, as the Codex and opencode writers do.

An adapter may open a registration at any time after it starts. The [MCP adapter](design-mcpserver.md) opens it for some agent types only on the first tool call that carries the session's identity ([ADR-register-on-first-tool-call](../../adr/adr-register-on-first-tool-call.md)).

A registration ends when its stream ends, whatever the cause: the adapter closes it, the adapter's process exits, the connection breaks, or the Broker refuses the registration. When the last registration of an agent ends, the Broker removes the agent from its lists, from every topic and from connected peers' lists, without a grace period (`REQ-agent-messaging-056`). While the Broker runs with diagnostics only, it answers a registration with `not_registered` and reason `broker_degraded` and keeps the stream open; it sends no other `not_registered` reason on this stream.

The Broker refuses a registration by ending the stream with a gRPC status carrying one `ErrorDetail`:

| Situation | Code | Text |
|---|---|---|
| The first frame is not `registration`, or a second `registration` arrives | `invalid_argument` | `a registration stream starts with one registration and carries no other` |
| The stable identifier string breaks its rule | `invalid_argument` | `the stable identifier string must be 1 to 512 bytes of UTF-8 without control or format characters` |
| The inbox socket path breaks its rule | `invalid_argument` | `the inbox socket path must be absolute, contain no "..", and equal the stable identifier string` |
| The name, in the registration or a later name report, is not compliant | `invalid_argument` | `the name <rule>`, with `<rule>` from `CheckName` |
| The inbox socket is not a socket owned by the caller's account, or the agent ID already belongs to another account's agent | `permission_denied` | `the inbox socket does not belong to this account` |
| The account already holds as many agents as `broker.max_agents_per_account` allows | `quota_exceeded` | `cannot register: account <account> already holds <n> agents, the limit set by broker.max_agents_per_account` |
| The caller's account cannot be looked up | `internal` | the existing account lookup text |

The account limit counts agents, across all of the account's adapters, and defaults to 256 (`REQ-agent-messaging-091`, `REQ-agent-messaging-092`); a registration that attaches to an agent the account already holds does not count again. One local connection carries at most 64 streams, and one account holds at most 256 local connections; a stream beyond 64 on one connection waits until one of them ends and is not refused.

A topic call with an empty name (`JoinTopic`, `LeaveTopic`) is answered with `invalid_argument` and the text `this agent has no default topic; pass a topic name`. An adapter that has a default topic expands a call without a name into calls by name itself; an adapter without a working directory passes the empty name and gets this error (`REQ-topics-033`).

### Default Topics

```go
// DefaultTopics returns the default topics of dir and whether the project file
// turns automatic joining off; Settled is false when a transient failure, such as
// a git timeout, left the answer undecided. log receives the warnings of
// "Project Configuration File"; nil means slog.Default().
func DefaultTopics(ctx context.Context, dir string, log *slog.Logger) DefaultTopicsResult

type DefaultTopicsResult struct {
    Topics      []string // the default topics of the directory; empty when none
    AutoJoinOff bool     // the project configuration file found sets auto_join to false
    Settled     bool     // false when a transient failure, such as a git timeout, left the answer undecided
}

// Automatic returns Topics when brokerAutoJoin is true and AutoJoinOff is false, nil otherwise.
func (r DefaultTopicsResult) Automatic(brokerAutoJoin bool) []string
```

The rule behind `DefaultTopics` and the meaning of an unsettled result are in "Determining the Default Topic".

## Dependencies

`adapter` reads the repository through the system's `git` command and references no package of this project, as the dependency graph shows. The registration-stream and default-topic rules it states are enforced by [broker](design-broker.md) and [envelope](design-envelope.md), which run in other packages, and the runtime that carries the stream is [sdk](sdk/design-sdk.md). The MCP adapter and the command-line client depend on this package for the default-topic rules and on the SDK for the runtime.

## Core Data Structures

### Project Configuration File

The [project configuration file](../../glossary.md) is `.peers.yaml`, searched from the working directory upward to the root, the first one found taking precedence. The search follows symbolic links: a link to a regular file is read as that file; a dangling link, or one whose target is not a regular file, counts as absent and the search continues upward. A file is used only when the file, after following links, and the directory holding it are owned by the adapter's account or by root; another file is skipped with a warning in the adapter's log and the search continues upward.

```yaml
topics: [team-backend, github.com/org/repo]   # replaces the topic from origin
auto_join: true                               # false joins nothing automatically
```

An empty `topics` list counts as no declaration. A file that cannot be read or does not parse makes the working directory's default topics empty and stops the search there.

## Core Algorithms and Flows

### Determining the Default Topic

`DefaultTopics(dir)` gives the topics by the first of these conditions that holds:

1. A project configuration file is found and its `topics` is not empty: those topics.
2. The git repository containing `dir` has an `origin` whose address can be normalized: the topic named by the normalized address.
3. Otherwise: none.

Apart from the topics, the result states whether the project configuration file found sets `auto_join` to false. The topics are determined either way, because a join without a name uses them even when automatic joining is off (`REQ-topics-026`). The caller joins the topics automatically only when the Broker's `auto_join` from `registration_complete` (the configuration key `topics.auto_join`) is true and the project file does not turn automatic joining off; a call to join without a name is an explicit request and joins the topics regardless of both switches. An automatic join never carries a public declaration (`REQ-topics-019`). `origin` is read with `git -C <dir> config --local --get remote.origin.url`, without applying `insteadOf` rewrites, and with a 5-second limit; a timed-out read leaves the result unsettled, so the caller may ask again later.

### Normalizing the Repository Address

The normalized result is the lowercase hostname, `/`, and the repository path. The address is handled by its spelling:

| Spelling | Recognized by | Hostname and path |
|---|---|---|
| A URL with the protocol `https`, `http`, `ssh` or `git` | Contains `://` | Parsed as a URL: the host part without user information and port; the URL's path |
| An scp-like address, such as `git@github.com:org/repo.git` | No `://`, and a `:` before the first `/` | The part before the first `:` without what precedes its last `@`; everything after the `:` |
| A local path or the `file` protocol | Neither of the above | Not normalized; no default topic |

Leading and trailing `/` and a trailing `.git` are removed from the path, and the hostname is lowercased while the path keeps its case. User information is recognized only within the host part, so no character of a password enters the result. `git@github.com:org/repo.git`, `ssh://git@github.com/org/repo.git` and `https://github.com/org/repo` all give `github.com/org/repo` (`REQ-topics-017`).

## Error and Failure Semantics

The default-topic lookup never ends an adapter's process; it returns a result whose caller decides. A project configuration file that cannot be read or does not parse makes the default topics empty and stops the search at that file, which the adapter logs as a warning. A `git` read that times out, or a repository whose `origin` cannot be normalized, leaves no default topic; a timeout additionally leaves `Settled` false, so the caller may ask again once the repository answers. A working directory that is not a git repository and has no project configuration file gives no default topic.

## Extension Points

### IM Adapters

An [IM adapter](../../glossary.md) is the model for any long-running adapter that represents several parties at once; peers provides none. It is a process its user starts on a host that runs a Broker, built on the [SDK](sdk/design-sdk.md) and this contract:

- It registers one agent per IM conversation, in the plain form: the conversation's identifier as the stable identifier string, no inbox socket path, and a compliant name it derives itself from the conversation. A non-compliant name is refused, never rewritten, so the adapter normalizes before stating.
- It has no working directory, so it has no default topic: a topic call without a name returns `this agent has no default topic; pass a topic name`. It joins topics by name, for example from its own configuration.
- It posts each delivery to the conversation and reports `ACCEPTED` once the IM service has taken the post, `NOT_ACCEPTED` when the service refused it before posting, and `UNCERTAIN` on a timeout after sending.
- It sends what the conversation says through the agent, and ends the agent when the conversation ends.
- The IM service keeps the conversations and their history; the adapter supplies no store and writes no message to disk.
- It is bound by the account rules of every adapter (`REQ-agent-messaging-059`, `REQ-agent-messaging-075`) and by the account's limit on agents, so the number of conversations it can hold at once is at most `broker.max_agents_per_account` minus the account's other agents. Beyond 64 conversations it opens further connections.

### Agent Types of the MCP Adapter

A new agent program served through MCP is added as an agent type of [mcpserver](design-mcpserver.md), not as a new adapter: the agent type decides how the MCP adapter finds its agent's name and status, how it writes an accepted message into the agent, and when the identity is known, at start or on a tool call. An agent type also decides whether one MCP server process serves one session or several; for several, the process holds one registration per session.

## Implementation Status

| Capability | Status | Code |
|---|---|---|
| `RegisterAgent` messages on the local interface | Implemented | `pkg/peers/localpb/local.proto` (`RegisterAgent`, `AgentUp`, `AgentDown`) |
| Refusing the earlier `Register` call with the reconnect text | Implemented | `internal/broker/register.go` |
| Default topic of a working directory | Implemented | `internal/adapter/defaulttopic.go` `DefaultTopics`, `gitOrigin`; `internal/adapter/project.go` `findProjectConfig`, `checkProjectConfigOwner` |
| Repository address normalization | Implemented | `internal/adapter/remote.go` `normalizeRemote` |
