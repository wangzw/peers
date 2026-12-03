# Register a session as an agent through its MCP adapter, which reads the session's own record

## Context

A Claude Code session becomes an [agent](../glossary.md) only if it chooses to: a session handling sensitive work must not become visible just because peers is installed on the host. The [Broker](../glossary.md) needs, for each participating session, its name, its busy or idle status, the location of its [inbox socket](../glossary.md), and the moment it ends; the name and status change during the session's life.

Claude Code writes each session's name, status and inbox socket path into the host's [session registry](../glossary.md), one record per session process, rewritten in place on change and deleted when the session exits; the format has no published compatibility promise. When a session enables peers' tools, Claude Code starts the [MCP adapter](../glossary.md) for it at session start, as a direct child of the session process. On Claude Code v2.1.327 the MCP server process's environment variable `CLAUDE_CODE_MESSAGING_SOCKET` holds the inbox socket path of its session; the variable is absent when the session binds no inbox, and also when the inbox is bound after the MCP server process starts. Claude Code's documentation promises the variable to hooks and Bash commands only ([REF-claude-code-cross-session-messaging](../references.md)). The MCP server process receives no notification of a rename.

The registry lives in the account's own configuration directory. A [system Broker](../glossary.md) serves several accounts and would read each one's registry only by running a process as that account. Agents are registrations held by adapters, and the Broker contains nothing specific to Claude Code ([ADR-agents-as-adapter-registrations](adr-agents-as-adapter-registrations.md)).

## Options Considered

### The Broker scans the session registry and registers every session

The Broker reads every record in the session registry and registers each session as an agent.

**Rejected**: whether a session takes part would no longer depend on the session, and every session on the host would be included.

### The MCP adapter reports the socket path and the Broker reads the record

The MCP adapter registers with the inbox socket path from its environment; the Broker finds the session's record in the caller's account's registry, takes the name and status from it, and watches it for changes.

**Rejected**: the Broker would read every served account's registry, a system Broker through a process acting as each account, and the Broker would hold code for Claude Code's registry format.

### The Broker follows the MCP adapter's ancestor chain to the session process

The Broker starts from the process at the other end of the local socket, walks up its parents, and reads the record of the session process it finds.

**Rejected**: it requires the parent relationship to hold under every way of starting the MCP server, which fails through a wrapper script or across PID namespaces, and it only recovers the socket path, which the environment already gives.

### Periodically call `claude agents --json` for the name and status

The Broker or the adapter runs this command periodically and takes each session's name and status from its output.

**Rejected**: it reads the same registry, each call runs Claude Code's full start-up and deletes files left by exited sessions, it can only poll and never learns of a change, its output has no inbox socket path, and the user's settings can turn it off.

### The MCP adapter reads its own session's record and reports to the Broker

The MCP adapter takes the socket path from its environment, finds its own session's record in its own account's registry, states the normalized name and the status, watches the record, reports renames and status changes, and ends the registration when the record is deleted.

**Adopted** — see Decision.

## Decision

Adopt registration through the session's own MCP adapter: only a session that enables peers' tools becomes an agent; its MCP adapter takes the inbox socket path from its environment, reads and watches its own session's record in the session registry as the session's account, states the normalized session name and the status, reports each rename and status change, and ends the registration when the record is deleted. The Broker reads no session registry.

## Consequences

Whether a session takes part is decided by whether it enables the tools. No process reads another account's registry, and the Broker learns everything about a session from its adapter's reports. Name and status changes are learned from the record's file-change notifications, without polling.

**Costs accepted:**

- A session that has not enabled the tools cannot receive peers' messages, even when its user wants it to.
- The registry format has no compatibility promise, so the MCP adapter may need changing after a Claude Code update.
- The socket path in the MCP server process's environment is observed behaviour that the documentation does not promise for MCP servers.
- When the socket path is absent from the environment, the session cannot become an agent until its MCP server is reconnected.
- A session with no registry record cannot become an agent.
- The agent's name and status are only as current as the adapter's reports, and an MCP adapter that is killed removes the agent while the session keeps running.
- After the Broker exits unexpectedly, each agent comes back only when its MCP adapter registers again.
