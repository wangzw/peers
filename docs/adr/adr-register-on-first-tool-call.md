# Register an agent on the first tool call that carries its identity

## Context

An [agent](../glossary.md) exists while an adapter holds its registration, and the Broker hands a message to an agent only through that registration ([ADR-agents-as-adapter-registrations](adr-agents-as-adapter-registrations.md)). An agent program that reveals its session to the [MCP adapter](../glossary.md) only inside a tool call therefore cannot be registered when its MCP server starts: the adapter knows no name, no identity and no end, and any registration it opened would describe the wrong session or none.

Claude Code exposes a session's identity to its MCP server at start, through the environment and the session registry, which is what [ADR-register-through-mcp-server-process](adr-register-through-mcp-server-process.md) relies on. Codex CLI does not: its MCP server learns the session's thread id, and only that, in each tool call's `params._meta` ([REF-codex-cli](../references.md)). The thread id is stable across `codex resume`, and no name, status or end signal accompanies it.

A registration opened before the identity is known would make an agent that cannot receive visible to other agents, and a send to it would succeed into nothing. A session of such an agent type must stay invisible until its first tool call.

## Options Considered

### Read the Codex session index at start

The adapter reads `session_index.jsonl` in the Codex home and registers the session whose entry it finds.

**Rejected**: an MCP server process cannot tell which of the sessions in that file started it, so it can register the wrong session or none, and the file has no public contract.

### Require an identity in the MCP server configuration

The user writes the session's identity into the MCP server configuration, and the adapter registers it at start.

**Rejected**: one MCP server configuration serves every session of a Codex home, so the setting cannot name one session.

### Register a placeholder agent at start and rename it on the first call

The adapter registers a placeholder name and identity at start and reports the real ones on the first tool call.

**Rejected**: a placeholder is a visible target that cannot receive, so a send to it succeeds into nothing.

### Switch the one registration when a call carries another identity

The adapter keeps one registration per MCP server process, and a tool call carrying an identity other than the registered one closes that registration and opens one for the new identity.

**Rejected**: one opencode MCP server process serves several sessions at once, so switching would make the sessions take the registration from each other on every call. One registration per distinct session identity serves every agent type that names its session inside a tool call, Codex included, and behaves as switching does for a process that serves one session.

### Register on the first tool call that carries the identity

The adapter stays unregistered until a tool call carries the session's identity, then registers with the stated name, identity and no status, and is invisible before that call.

**Adopted** — see Decision.

## Decision

Adopt registration on the first tool call for an agent type whose agent program names its session only inside a tool call. Such an adapter opens no registration before that call, the session appears in no list and accepts no message until then, and a tool call that needs the agent identity waits for the registration that call starts. The adapter keeps one registration per distinct session identity its tool calls carry, until the MCP server process ends: a later call carrying another identity opens another registration, and no registration is closed or reopened because another identity appears.

## Consequences

A session that calls none of this system's tools never becomes an agent. The first tool call that needs the agent identity can wait for the registration before it proceeds, and a call that does not need it does not wait. The identity a registration states is the one the call carries, so a process that serves more than one identity keeps a registration for each, and none takes the place of another.

**Costs accepted:**

- A session that calls no tool is invisible and cannot be a send target, however long it runs.
- The first call that needs the agent identity waits for the registration before it proceeds.
- A registration outlives its session's terminal: a session that has exited stays registered, and other agents can list it and send to it, until the MCP server process ends.
- A tool call that arrives before any identity has been seen cannot be served under an agent identity; it returns an error saying the call carried none.

## Invalidation Conditions

The decision rests on the program revealing the session identity only inside a tool call. If an agent program exposes the identity to its MCP server before the first call, as Claude Code does, registering at start serves that type and this decision no longer applies to it. If the identity in a tool call stops being stable across a resume, the registration no longer denotes the same agent. If a tool call can carry more than one session identity, or a process cannot keep a registration for each identity it has served, one registration per identity no longer fits.
