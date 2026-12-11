# Write into a Claude Code session from its own MCP adapter, with the child token when present

## Context

A message for a Claude Code session is written into the session's [inbox socket](../glossary.md). Claude Code's documentation states how the receiving session treats what arrives there ([REF-claude-code-cross-session-messaging](../references.md)):

- When no `crossSessionInbound` value applies, a session that prompts for permissions delivers a message unless the sender identifies itself as bypassing permission prompts, and a session that bypasses permission prompts holds each message for approval; a headless session cannot show the approval dialog and drops a held message when the approval deadline passes.
- When no `crossSessionInbound` value applies, Claude Code delivers a message it verifies as coming from the session's own child processes. It verifies by process evidence: on Linux also for a child that has exited, on macOS only while the writing process runs, and not at all in a container where Claude Code runs as process ID 1. Where process evidence is missing, it verifies a child that presents, on the auth line that opens the connection, the token Claude Code exports to the session's children as `CLAUDE_CODE_MESSAGING_TOKEN`.
- An explicit `crossSessionInbound` value of `accept`, `hold` or `refuse` governs every message, own children's included.
- On macOS and Linux the auth line is optional.

The requirements ask that a message reach a session without approval when no inbound policy is set, also in a session that skips permission prompts and in a headless one, while an explicit policy still governs (`REQ-agent-messaging-024`, `REQ-agent-messaging-064`, `REQ-agent-messaging-090`). Each session's MCP server process is started by the session process as its direct child and holds the session's registration ([ADR-agents-as-adapter-registrations](adr-agents-as-adapter-registrations.md)). The transport library, when given no token and not told to send none, falls back to the token the target session publishes in its key file for other local sessions ([REF-claude-code-socket-transport](../references.md)). The messages written come from other agents, possibly on other hosts.

The decision below covers the `claude-code` agent type. The Codex agent type uses neither the inbox socket nor the session registry; it delivers through the session's app-server control socket, falling back to `codex queue` ([ADR-codex-delivery-through-control-socket](adr-codex-delivery-through-control-socket.md)).

## Options Considered

### The Broker writes, presenting no token

The Broker connects to the session's inbox socket and writes without an auth line, staying outside every session's process tree.

**Rejected**: the Broker is no session's child, so a session that skips permission prompts holds every message for approval and a headless one drops them after the deadline, which the requirements exclude. A system Broker would also have to write as each served account through a helper process.

### Present the token the target session publishes

The writer reads the token the session publishes in its key file for other local sessions and presents it, as the transport library does by default when no token is given.

**Rejected**: that token classes the writer as another of the user's local sessions, not as the receiving session's own child, so the permission-mode rules still apply and a session that bypasses permission prompts still holds the messages; it would also present messages from other hosts as coming from a local session.

### The MCP adapter writes, never presenting a token

The session's own MCP adapter writes every message with no auth line and relies on process evidence alone.

**Rejected**: where Claude Code has no process evidence, as in a container where it runs as process ID 1, the write is not verified as the session's own and is held in a session that skips permission prompts (`REQ-agent-messaging-086`).

### The MCP adapter writes, presenting the child token from its own environment when present

The session's own MCP adapter writes every message. When its environment holds `CLAUDE_CODE_MESSAGING_TOKEN`, it presents that token on the auth line; otherwise it sends no auth line. It never reads or presents a token the session publishes.

**Adopted** — see Decision.

## Decision

Adopt writing from the session's own MCP adapter: the `claude-code` agent type writes each accepted message into its own session's inbox socket, presenting the child token from its own environment when the token is there and no auth line otherwise, and never presenting the token the session publishes for other processes.

## Consequences

When no inbound policy is set, every message peers delivers reaches the session without approval, in ordinary, permission-skipping and headless sessions alike; an explicit `accept`, `hold` or `refuse` still governs. The Broker never writes into a session, so it can run anywhere, including inside a session's process tree (`REQ-broker-config-071`).

**Costs accepted:**

- Messages from other agents, on other hosts included, reach a session as its own child's would when no policy is set; a user who wants them held must set `hold` or `refuse` for that session.
- The child token is presented by the adapter, and the receiver also checks that the writer descends from the session process: on Linux by process evidence with an ancestor bound near 12 levels, on macOS at least to 35 (probe runs 48725627927 and 48725886955). A writer outside the session's process tree is held back with or without the token, so the token is not a capability on its own. The MCP adapter keeps it in memory only, removes it from its own environment so no process it starts inherits it, never sends it to the Broker and never logs it (`REQ-agent-messaging-063`).
- The transport library presents a published token by default, so the call site must set either the child token or the option for no auth line on every write; omitting both breaks this decision without an error.
- A native Windows inbox requires the auth line on every connection, and peers does not run on native Windows.

## Invalidation Conditions

The decision rests on Claude Code behaviour its documentation states for a session's own child processes, together with an assumption the documentation does not state: the documentation names hooks and Bash commands as examples of such children and as the processes the token is exported to, and this decision assumes that a session's MCP server process, also started by the session process as its child, is verified the same way, that it finds `CLAUDE_CODE_MESSAGING_SOCKET` in its environment, and that it receives `CLAUDE_CODE_MESSAGING_TOKEN` where the token is needed. If a session holds for approval a message its MCP server process wrote while no inbound policy applies, or if Claude Code stops exporting the socket or the token to its MCP server processes, the decision fails for the affected sessions.
