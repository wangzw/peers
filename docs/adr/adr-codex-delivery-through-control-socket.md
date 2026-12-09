# Deliver into a Codex session through the app-server control socket

## Context

A message reaches a Codex session's model as a new turn, or at the end of the running turn, only through the session's own Codex home. Two interfaces of Codex CLI offer that hand-off from another process:

- The app-server control socket at `CODEX_HOME/app-server-control/app-server-control.sock` is a WebSocket over a Unix socket, opened with an HTTP `GET /rpc` upgrade. The request `thread/queue/add` takes `threadId`, `input` and `clientUserMessageId` and queues the input into the running TUI session ([REF-codex-cli](../references.md)). The socket is private to the session's account, and the request is marked experimental: the client must declare the `experimentalApi` capability in `initialize`.
- `codex queue --thread <thread id> --message <text>` takes the text as one command-line argument and prints the queued message on standard output ([REF-codex-cli](../references.md)).

The files in the Codex home have no contract for another process to write.

The [MCP adapter](../glossary.md) must report each delivery as accepted, not accepted or uncertain, and the sender's result follows from that report ([ADR-inbox-write-is-success](adr-inbox-write-is-success.md)). It knows the session's thread id from the tool call that registered it, and the Codex home from its own environment or Codex's default.

Linux limits one command-line argument to 131 072 bytes including its terminating byte ([REF-linux-execve](../references.md)).

## Options Considered

### Send thread/queue/add over the app-server control socket

The adapter connects to the session's control socket and speaks the daemon's request directly, declaring the experimental capability. The message text travels in the request, never on a command line.

**Adopted** — see Decision.

### Run codex queue as a child of the MCP adapter

For each delivery the adapter runs `codex queue --thread <thread id> --message <text> -C <working directory>` as its child, with `CODEX_HOME` in the environment when the adapter has one, and treats exit 0 as acceptance.

**Adopted as the fallback** — used when the control socket is absent or refuses the request, and the only route on which the text appears on a command line.

### Write into the Codex home's files

The adapter writes the message into the session's rollout or queue files.

**Rejected**: the files have no contract for another process, and a partial or malformed write could corrupt the session.

## Decision

Adopt the app-server control socket as the delivery route into a Codex session, with `codex queue` as the fallback.

The adapter opens `CODEX_HOME/app-server-control/app-server-control.sock` as a WebSocket client over a Unix socket, declares `experimentalApi` in `initialize`, and sends one `thread/queue/add` request per delivery, with the session's thread id as `threadId`, the composed envelope as `input`, and the peers message id as `clientUserMessageId`. A reply to that request is Codex reporting the message queued; the send succeeds only on that report, and success does not mean the model has read the message.

When the socket is absent, or the request is refused as unsupported by a missing method, the `-32600` capability error or a protocol mismatch, the delivery falls back to `codex queue`, and the run log records one warning per MCP server process naming the reason. After a socket request has been sent, a timeout does not fall back to `codex queue`, because the daemon may have queued the message; the report is then uncertain.

A thread the session's Codex home does not hold is not accepted on either route. On the fallback, a message whose envelope exceeds 131 071 bytes is not handed to Codex; the socket route takes the larger size peers already limits messages to.

## Consequences

Each delivery is one request on the socket route and one process on the fallback; on the fallback, deliveries run one at a time in the order the Broker handed them, so messages reach the thread's queue in that order. The accepted point is Codex's report that the message is queued, not that the model read it.

**Costs accepted:**

- The control socket's request is experimental: `thread/queue/add` is outside Codex's stable protocol, and a Codex upgrade may change or withdraw it without notice, which keeps the fallback in the design.
- The socket route depends on the socket's location under the session's Codex home and on the client declaring the experimental capability.
- On the fallback, one process runs per message and the text is one command-line argument: a message over 131 071 bytes cannot be delivered, the text appears in the process list readable by any account on the host, and delivery depends on a `codex` executable on the adapter's `PATH`.
- For as long as delivery falls back, the run log carries one warning per MCP server process, naming the reason.
- All sessions that share a Codex home queue into that home; a session configured with another home receives nothing, and its send is not accepted.
- A queued message reaches the model at once when the session is idle and at the end of the running turn when it is busy.

## Invalidation Conditions

The decision rests on the socket's request queueing into the running TUI session with only the session's account able to reach the socket, and on `codex queue` exiting 0 exactly when the message has been queued. If exit 0 is observed on the fallback without the message reaching the thread, the fallback's acceptance point is wrong. The decision gives way when Codex publishes a stable and documented request for another process, which the socket route then uses, and when the socket is removed, which leaves only the fallback.
