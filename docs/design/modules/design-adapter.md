# adapter

An [adapter](../../glossary.md) is a process on a [Broker](../../glossary.md)'s host that holds [agents](../../glossary.md) on the Broker's [local interface](../../glossary.md) and represents them: it states each agent's name and [stable identifier string](../../glossary.md), reports its status, accepts the messages the Broker hands it for each agent and reports whether it accepted each one. This document owns that contract, the registration stream as every adapter sees it, and `internal/adapter`, the runtime every adapter in this repository is built on: the [MCP adapter](design-mcpserver.md), the [command-line client](design-chat.md) and the test adapter of the end-to-end tests. The Broker's side of the same stream, the agent table and how a delivery result reaches the sender are in [broker](design-broker.md). The mental model is a tenancy: an agent exists exactly as long as an adapter keeps a registration stream open for it, and everything addressed to the agent arrives on that stream and is answered on it.

Reading guide: Core Concepts, then the registration stream under External Interface Contract, then the Worked Example give the model; the remaining contract tables, the runtime API and the flows are reference for implementers. Extension Points describes an IM adapter built on the same contract.

## Core Concepts

The Broker does not know what kind of program an agent is. It knows only registrations: a registration is one bidirectional stream on the local interface, opened by an adapter process, whose first frame states the agent's name and stable identifier string ([ADR-agents-as-adapter-registrations](../../adr/adr-agents-as-adapter-registrations.md)). The agent exists while at least one registration of it lasts; when the last one ends, for any reason, the Broker removes the agent. Nothing is kept for a grace period, and registering again is a new registration that yields the same identity.

The same stream carries messages to the agent. The Broker hands each message to the adapter as a delivery event and waits for the adapter's report: accepted, not accepted, or uncertain. What "accepted" means is the adapter's business and is the only point at which a send succeeds ([ADR-inbox-write-is-success](../../adr/adr-inbox-write-is-success.md)): the MCP adapter accepts once the frame is written into its session's [inbox socket](../../glossary.md); the command-line client accepts once the message is shown and recorded. "Not accepted" is a promise that the message went nowhere, so the Broker may retry; "uncertain" makes the sender's result Delivery unknown. Because the Broker writes into no agent itself, it holds no code specific to Claude Code or to any other agent program.

An agent's identity is derived by the Broker from the caller's account and the stable identifier string the adapter states ([ADR-agent-identity-from-stable-identifier](../../adr/adr-agent-identity-from-stable-identifier.md)). The same account and string give the same agent ID, and so the same [disambiguator](../../glossary.md) rules, whenever the adapter registers again, including after it restarts. An adapter that receives on an inbox socket it owns states that socket's path, and the identity is then the one Claude Code itself shows for the session.

## Responsibilities

The responsibilities below are the runtime's; the duties of every adapter are stated as rules of the registration stream under External Interface Contract.

- Open one registration stream per agent over a connection that [localclient](design-localclient.md) selects and checks, and state the agent's name, stable identifier string, optional inbox socket path and optional status (`REQ-agent-messaging-054`, `REQ-agent-messaging-055`).
- Hold several registrations in one process, opening further connections to the same Broker when one connection's stream limit is reached (`REQ-agent-messaging-057`).
- After a stream is lost, register again with the same statement on the same Broker, with backoff, and rejoin the topics the registration remembers (`REQ-broker-config-037`, `REQ-topics-022`, `REQ-topics-034`).
- Dispatch each delivery to the adapter's handler and send exactly one report for it within the delivery's time limit, reporting uncertain when the handler does not finish in time (`REQ-agent-messaging-058`, `REQ-agent-messaging-065`, `REQ-agent-messaging-066`).
- Send name and status reports for an agent when its adapter asks (`REQ-agent-messaging-072`).
- Remember, per registration, the topics joined with their public declaration and description, and tell the adapter after each successful join or leave so an adapter that persists membership can store it.
- Determine the default topic of a working directory by the project configuration file and the repository's `origin` ([ADR-default-topic-from-repository](../../adr/adr-default-topic-from-repository.md), `REQ-topics-015` to `REQ-topics-021`, `REQ-topics-032`).
- End a registration when its adapter closes it, so the Broker removes the agent (`REQ-agent-messaging-056`).

### Non-Responsibilities

- Does not select or reach the Broker itself, and does not check the account answering on the socket; [localclient](design-localclient.md) owns both.
- Does not decide whether to join a default topic, or when; each adapter decides with the Broker's `auto_join` and the project file's `auto_join` (the MCP adapter on its first registration, the command-line client when a session is created).
- Does not write a message anywhere. The adapter's handler hands a delivery on; the runtime only carries the handler's outcome back.
- Does not persist anything. Topic membership survives a lost stream only in memory; an adapter that keeps it across process restarts, such as the command-line client, stores it itself.
- Does not decide name compliance; [envelope](design-envelope.md) owns the rule and the Broker enforces it.

## External Interface Contract

### Registration Stream

Every adapter, inside or outside this repository, registers through one RPC of the local interface. The message definitions are part of `internal/broker/localpb`; the Broker's handling of them is in [broker](design-broker.md).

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
    RegistrationComplete registration_complete = 1; // agent_id, agent_address, agent_unique_address, auto_join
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

`RegistrationComplete`, `RegistrationProblem`, `AgentChangedEvent` and `AgentStatus` are the existing messages of the local interface. `localpb.ProtocolVersion` stays 1: adding a call and messages is a compatible change of the local interface. The earlier `Register` call stays in the service definition only so that an MCP server process of an earlier release still running in a session gets a reason: the Broker ends every `Register` stream at once with `version_mismatch` and the text `This MCP server runs an older peers than the Broker. Add --agent-type claude-code to the peer MCP server's registration (claude mcp add) and reconnect it with /mcp, or restart the Broker if it is the one running the older peers.` (`REQ-broker-config-016`).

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
| Message body | Kept in memory only; an adapter writes no body to disk, except the command-line client's record of its own chat session (`REQ-human-channel-021`). |
| Agent type | Nothing on the stream states what kind of program the agent is, so nothing another agent sees can show it (`REQ-agent-messaging-060`). |

The Broker hands a delivery to the registration of the agent that attached earliest and is still open, at most 64 unreported deliveries per registration, and sets `time_limit_ms` to the attempt's duration minus 250 milliseconds; an attempt lasts at most `send.inbox_timeout` (5 seconds by default) and never beyond the send's own deadline. `sender` is the signature the Broker composes for the receiving side: it passes [envelope](design-envelope.md)'s `SignatureIntact`, and the body travels in a separate field, so no body text can change it (`REQ-agent-messaging-078`, `REQ-agent-messaging-079`).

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

### Runtime API

```go
// Client holds every registration of one adapter process with one Broker.
func NewClient(conn *localclient.Connector, log *slog.Logger) *Client

type Statement struct {
    Name            string
    StableID        string
    InboxSocketPath string               // empty for the plain form
    Status          *localpb.AgentStatus // nil: none reported
}

type Handler interface {
    // Deliver hands one message on; ctx ends at the delivery's time limit.
    Deliver(ctx context.Context, d Delivery) Outcome
    // State is called on every change of the registration's state.
    State(s State)
}

type Delivery struct{ ID uint64; MessageID, Sender, Text string }
type Outcome int // Accepted, NotAccepted, Uncertain

type Phase int
const (
    Connecting Phase = iota + 1 // no registration in effect and none refused
    Waiting                     // the Broker runs with diagnostics only and holds the stream open
    Registered                  // registration_complete arrived; the agent exists
    Refused                     // the Broker refused the statement with invalid_argument or permission_denied
)
type State struct {
    Phase       Phase
    Unavailable *localclient.Unavailable    // Connecting: why the last attempt had no usable Broker connection; nil otherwise
    Refusal     *localpb.ErrorDetail        // Connecting: the Broker's refusal with a code other than invalid_argument and permission_denied, or the runtime's version_mismatch for an earlier Broker; Refused: the Broker's refusal; nil otherwise
    Problem     *localpb.RegistrationProblem // Waiting: the Broker's not_registered event; nil otherwise
    AgentID     string                      // Registered: from registration_complete
    Address     string                      // Registered: from registration_complete, replaced by each agent_changed
    AutoJoin    bool                        // Registered: from registration_complete
}

type Options struct {
    Topics       []Topic                 // memory to restore on the first completion
    OnComplete   func(ctx context.Context, r *Registration, first bool, autoJoin bool)
    OnMembership func(topics []Topic)    // after each change of the topic memory
    OnDropped    func(name string, err error) // restoration removed the topic on a definite refusal; before OnMembership reports it
}

func (c *Client) Open(st Statement, h Handler, opts Options) *Registration

func (r *Registration) AgentID() (string, bool)
func (r *Registration) Local() localpb.LocalClient
func (r *Registration) ReportName(name string) error
func (r *Registration) ReportStatus(s localpb.AgentStatus) error
func (r *Registration) Join(ctx context.Context, name string, public bool, description string) ([]string, error)
func (r *Registration) JoinIf(ctx context.Context, name string, public bool, description string, cond func() bool) (bool, error)
func (r *Registration) Leave(ctx context.Context, name string) ([]string, error)
func (r *Registration) Close()

type Topic struct{ Name string; Public bool; Description string }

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

`ReportName` with a name `CheckName` refuses returns the `*NameError` without sending anything; the adapter decides whether to close the registration. A refused registration (`invalid_argument` or `permission_denied`) stays refused until its adapter calls `ReportName` with another name, which opens it again with the new name. `Join` and `Leave` go to the Broker with the registration's agent ID and update the memory only on success. `JoinIf` is `Join` with a condition consulted under the per-registration lock after the lock is held and before the Broker call; when the condition returns false nothing is sent, the memory is unchanged, and it returns false with a nil error. The condition must not call back into the adapter and must not block.

## Dependencies

`adapter` references [localclient](design-localclient.md) for selecting and dialing the Broker, `internal/broker/localpb` for the messages of the local interface, [envelope](design-envelope.md) for the name rule, and the system's `git` command to read a repository's `origin`. It does not reference the `broker` package, which runs in another process. The MCP adapter, the command-line client and the end-to-end test adapter reference it; it references none of them.

## UML Diagrams

The sequence below is one registration's life on the stream: statement, completion, a delivery and its report, a lost stream and the registration made again. A delivery is answered on the stream it arrived on, and the Broker's send waits for that report, not for anything the receiving program does afterwards.

```mermaid
sequenceDiagram
    participant H as Handler (adapter)
    participant R as adapter runtime
    participant B as Broker
    R->>B: RegisterAgent: registration{name, stable_id, status?}
    B-->>R: registration_complete{agent_id, agent_address, agent_unique_address, auto_join}
    R->>H: State(registered)
    R->>B: JoinTopic(agent_id, t1)
    B-->>R: delivery{1, message_id, sender, text, time_limit_ms}
    R->>H: Deliver(ctx bounded by time_limit_ms)
    H-->>R: Accepted
    R->>B: delivery_report{1, ACCEPTED}
    Note over B: the sender's Send returns success
    Note over R,B: the Broker restarts and the stream ends
    R->>H: State(connecting)
    R->>B: RegisterAgent: the same registration
    B-->>R: registration_complete{same agent_id}
    R->>B: JoinTopic(agent_id, t1)
```

The state diagram below is one `Registration` handle in the runtime. Only `Close` leaves the diagram; a refusal waits for its adapter to restate the name, and every other loss returns to connecting.

```mermaid
stateDiagram-v2
    [*] --> connecting: Open
    connecting --> waiting: not_registered (broker_degraded)
    connecting --> registered: registration_complete
    waiting --> registered: registration_complete
    registered --> connecting: stream lost, or refused with quota_exceeded or internal
    waiting --> connecting: stream lost
    connecting --> refused: refused with invalid_argument or permission_denied
    registered --> refused: refused with invalid_argument or permission_denied
    refused --> connecting: ReportName with another name
    connecting --> [*]: Close
    waiting --> [*]: Close
    registered --> [*]: Close
    refused --> [*]: Close
```

## Core Data Structures

### State at a Glance

The actor is the runtime, acting for one registration handle.

| State | What it means | What is happening | Mental image |
|---|---|---|---|
| connecting | No registration is in effect and none is refused | Selecting or dialing the Broker, or waiting out the backoff, then opening a stream with the statement; the state carries the last reason: no Broker, Broker unavailable, the failure of an embedded Broker's startup, version mismatch, or the Broker's `quota_exceeded` or `internal` refusal | A tenant knocking on the door at growing intervals |
| waiting | The Broker runs with diagnostics only and holds the stream open | Waiting for `registration_complete` on the same stream | The office is closed for repairs; the tenant waits in the lobby |
| registered | `registration_complete` arrived; the agent exists | Dispatching deliveries and their reports, sending name and status reports, restoring and changing topic membership | The tenant has the keys and the mailbox |
| refused | The Broker rejected this statement as invalid or as another account's | Nothing until the adapter states another name or closes the handle | The application was turned down; it needs different papers |

### Topic Memory

Each registration remembers the topics joined through it, each with the public declaration and the description given at join time. The memory is filled from `Options.Topics` when the handle is opened and changed by successful `Join` and `Leave` calls and by restoration, which removes a topic the Broker refused definitely and clears the public declaration of a topic it rejoins without one; it lives as long as the handle and is never written to disk by the runtime. `OnMembership` receives a copy after every change, and `OnDropped` receives the name of each topic restoration removes, with the Broker's error, before that change.

### Project Configuration File

The [project configuration file](../../glossary.md) is `.peers.yaml`, searched from the working directory upward to the root, the first one found taking precedence. The search follows symbolic links: a link to a regular file is read as that file; a dangling link, or one whose target is not a regular file, counts as absent and the search continues upward. A file is used only when the file, after following links, and the directory holding it are owned by the adapter's account or by root; another file is skipped with a warning in the adapter's log and the search continues upward.

```yaml
topics: [team-backend, github.com/org/repo]   # replaces the topic from origin
auto_join: true                               # false joins nothing automatically
```

An empty `topics` list counts as no declaration. A file that cannot be read or does not parse makes the working directory's default topics empty and stops the search there.

## Core Algorithms and Flows

### Worked Example

A test adapter process of account `u` (uid 1001) on host B, whose Broker's alias is `hostB`, registers one agent `bot` with the stable identifier string `room-7`.

| Step | Event | Handle state | Topic memory | The Broker's agent table |
|---|---|---|---|---|
| 1 | `Open` with `{name: bot, stable_id: room-7}`; `localclient` selects u's user Broker; the runtime opens a stream and sends the registration | connecting | empty | empty |
| 2 | The Broker forms the identity input `acct/1001/room-7`, computes the agent ID as the SHA-256 of `session:acct/1001/room-7`, adds the agent with no reported status and answers `registration_complete{agent_id, bot@hostB, agent_unique_address: bot [<ref>]@<B's fingerprint prefix>, auto_join: true}` | registered | empty | `bot`, idle, one registration |
| 3 | The adapter calls `Join(t1)`; the Broker adds the agent to `t1` | registered | `t1` | `bot` in `t1` |
| 4 | `alice@hostA` sends `hi`; the Broker sends `delivery{1, …, sender: alice@hostA#<A's fingerprint prefix>, time_limit_ms: 4750}`; the handler records the message and returns `Accepted`; the runtime reports `ACCEPTED` and alice's send succeeds | registered | `t1` | unchanged |
| 5 | The Broker restarts; the stream ends; the new Broker process starts with no agent | connecting | `t1` | empty |
| 6 | After 250 ms, then 500 ms, the runtime reaches the new Broker and sends the same registration; the same input gives the same agent ID; on `registration_complete` the runtime rejoins `t1` from memory | registered | `t1` | `bot` in `t1`, same agent ID |
| 7 | The adapter calls `Close`; the stream ends; it was the agent's only registration, so the Broker removes `bot` from `t1` and from every list | — | discarded | empty |

Step 6 is what `REQ-topics-034` requires: an adapter that kept running across a Broker restart is back in its topics without any action by its user.

### Registering Again After a Lost Stream

After a stream ends without a refusal of the statement, the runtime connects again through the same `localclient.Connector`, which dials only the Broker selected first, and states the current name and status. The wait before an attempt starts at 250 milliseconds and doubles after each failure up to 5 seconds; it resets only when `registration_complete` arrives, so a Broker that accepts `Hello` but keeps refusing registrations does not reset it. A refusal with `quota_exceeded` or `internal` is retried the same way, so a registration beyond the account's limit succeeds once another of the account's agents ends. A refusal with `invalid_argument` or `permission_denied` cannot change while the statement is the same, so the handle stays refused.

### Restoring Topic Membership

After each `registration_complete`, the first included when `Options.Topics` is not empty, the runtime rejoins every remembered topic with its original public declaration and description, one call at a time. A topic whose public declaration the Broker refuses because the topic is no longer public is joined without the declaration. A join refused with `quota_exceeded` does not mean the topic is wrong: it is either the topic change rate limit or a count cap (at most 512 topics with local members, at most 128 per account on a system Broker), and the two share one error code. Such a topic stays in memory and goes into a deferred set; the round continues with the remaining topics, and after the round the deferred set is retried as a whole, for as long as the registration lasts. The wait between rounds starts at 250 milliseconds and doubles up to 30 seconds, with random jitter truncated to the same bounds so that several registrations of one account do not retry in step. A round is one loop over the topics, so one topic blocked by a cap does not hold up the others. A refusal with any other code (an invalid name, for example) is definite: the runtime calls `OnDropped` with the topic's name and the Broker's error, removes the topic from memory and logs a warning; an error without `ErrorDetail` stops the round and keeps the topic. So does a refusal with `not_registered`: the registration is ending, and the next completion restores the topic. After several failures in a row for one topic, one warning is logged. The restoring loop belongs to one completion: a new `registration_complete` or `not_registered` on the stream stops the running round and starts the next at once. The round works from the topic memory as it stood when the completion arrived, so a topic joined through `OnComplete` during that same completion is not part of it.

`OnComplete` runs after the restoring round has taken its topics and been started, with `first` true for the first completion of the handle; the MCP adapter joins its default topics there, and the command-line client joins the stored default topic of a new session.

### Dispatching Deliveries

Each delivery runs in its own goroutine with a context that ends at `time_limit_ms` after the delivery arrived. The runtime sends the handler's outcome as the report; when the handler has not returned when the context ends, the runtime reports `UNCERTAIN` at once and discards the handler's later outcome. A delivery that arrives while the handle is closing is reported `NOT_ACCEPTED` without calling the handler. Reports are written on the stream in the order the handlers finish.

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

The runtime never ends an adapter's process. Every failure becomes a handle state with its reason, delivered through `Handler.State`:

| Failure | Handle state | Reason carried |
|---|---|---|
| No Broker answers, or the selected Broker cannot be reached | connecting | `localclient.Unavailable` |
| The Broker speaks another protocol version | connecting | `localclient.Unavailable` with `PhaseVersionMismatch` |
| The Broker answers `RegisterAgent` with `Unimplemented`: it runs an earlier release | connecting | `version_mismatch` with `the running Broker is an older peers than this adapter; restart it with the installed peers` |
| The Broker runs with diagnostics only | waiting | The `broker_degraded` detail |
| The Broker refuses with `quota_exceeded` or `internal` | connecting | The Broker's `ErrorDetail` |
| The Broker refuses with `invalid_argument` or `permission_denied` | refused | The Broker's `ErrorDetail` |
| The stream ends without `ErrorDetail` | connecting | `localclient`'s classification of the probe that follows |

`Join` and `Leave` on a handle that is not registered return `not_registered` without calling the Broker. A delivery whose handler panics is reported `UNCERTAIN`, and the panic is logged.

## Concurrency and Transaction Boundaries

A `Client` serializes opening and closing streams; each registration has one goroutine reading the stream and one writing it, fed by a queue, so reports from concurrent deliveries never interleave on the wire. Topic calls of one registration, including the restoring round, are serialized by a per-registration lock, so a user's `Leave` cannot race the restoring round into rejoining the topic. A conditional `JoinIf` consults its condition under that lock, so the decision and the Broker call are one ordered step against a `Leave` or another join. `OnMembership` and `OnDropped` run under that lock, so they must not call `Join`, `JoinIf` or `Leave` on the same handle. `Handler.State` is called from one goroutine per registration, in the order the changes happen. Handlers of different deliveries run concurrently and must be safe for that.

## Extension Points

### IM Adapters

An [IM adapter](../../glossary.md) is the model for any long-running adapter that represents several parties at once; peers provides none. It is a process its user starts on a host that runs a Broker, built on this contract alone:

- It opens one registration per IM conversation, in the plain form: the conversation's identifier as the stable identifier string, no inbox socket path, and a compliant name it derives itself from the conversation. A non-compliant name is refused, never rewritten, so the adapter normalizes before stating.
- It has no working directory, so it has no default topic: a topic call without a name returns `this agent has no default topic; pass a topic name`. It joins topics by name, for example from its own configuration.
- It posts each delivery to the conversation and reports `ACCEPTED` once the IM service has taken the post, `NOT_ACCEPTED` when the service refused it before posting, and `UNCERTAIN` on a timeout after sending.
- It sends what the conversation says with the local interface's `Send`, using that conversation's agent ID, and ends the registration when the conversation ends.
- The IM service keeps the conversations and their history; the adapter keeps no chat sessions and writes no message to disk.
- It is bound by the account rules of every adapter (`REQ-agent-messaging-059`, `REQ-agent-messaging-075`) and by the account's limit on agents, so the number of conversations it can hold at once is at most `broker.max_agents_per_account` minus the account's other agents. Beyond 64 conversations it opens further connections.

### Agent Types of the MCP Adapter

A new agent program served through MCP is added as an agent type of [mcpserver](design-mcpserver.md), not as a new adapter: the agent type decides only how the MCP adapter finds its agent's name and status and how it writes an accepted message into the agent.

## Implementation Status

| Capability | Status | Code |
|---|---|---|
| `RegisterAgent` messages on the local interface | Implemented | `internal/broker/localpb/local.proto` (`RegisterAgent`, `AgentUp`, `AgentDown`) |
| Refusing the earlier `Register` call with the reconnect text | Implemented | `internal/broker/register.go` |
| Runtime: registrations, re-registration and backoff | Implemented | `internal/adapter/client.go` `Client`, `acquire`, `release`; `internal/adapter/registration.go` `Registration`, `Open`, `run`, `serveStream`, `nextRegistrationBackoff` |
| Runtime: delivery dispatch and reports | Implemented | `internal/adapter/delivery.go` `Delivery`, `Outcome`, `dispatcher`; `internal/adapter/registration.go` `streamState.reportDelivery` |
| Runtime: name and status reports | Implemented | `internal/adapter/registration.go` `ReportName`, `ReportStatus` |
| Topic memory and restoration after registration | Implemented | `internal/adapter/topics.go` `topicMemory`, `newTopicMemory`, `join`, `joinIf`, `leave`, `restore`; `internal/adapter/registration.go` `Options.OnDropped` |
| Default topic of a working directory | Implemented | `internal/adapter/defaulttopic.go` `DefaultTopics`, `gitOrigin`; `internal/adapter/project.go` `findProjectConfig`, `checkProjectConfigOwner` |
| Repository address normalization | Implemented | `internal/adapter/remote.go` `normalizeRemote` |
