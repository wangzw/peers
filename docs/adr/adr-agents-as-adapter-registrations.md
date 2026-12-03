# Make an agent a registration held by an adapter, and deliver through that adapter

## Context

An [agent](../glossary.md) can be a Claude Code session, a person at a terminal, or a party behind some other program, and peers must treat them alike: the same addresses, the same visibility, the same send results, and nothing that shows another agent what kind of program it talks to. Each kind is written into differently: a Claude Code session through its [inbox socket](../glossary.md), a person through a terminal, an IM conversation through an IM service.

Three constraints bound where that writing can happen:

- A [system Broker](../glossary.md) serves several accounts. Writing into an account's session, or reading that account's [session registry](../glossary.md), from the Broker requires acting as that account, which a system Broker does only through a process it runs under that account.
- Claude Code delivers a cross-session message without asking for approval, when no inbound policy applies, only when it verifies the message came from one of the session's own child processes; a message from any other process is held for approval in a session that skips permission prompts ([REF-claude-code-cross-session-messaging](../references.md)). The Broker is no session's child.
- The send result is synchronous: success, not sent, or Delivery unknown, decided before the call returns ([ADR-synchronous-delivery](adr-synchronous-delivery.md)). Whoever writes into the agent must report what happened in time for that decision.

## Options Considered

### The Broker writes into each agent itself

The Broker knows each kind of agent and writes into it: into a Claude Code session's inbox socket directly on a user Broker, and through a helper process it runs under the session's account on a system Broker; the Broker also reads each session's record for its name and status.

**Rejected**: the Broker would contain code for every kind of agent program, a system Broker would act as every account it serves, and every message would come from a process that is not the receiving session's child, so a session that skips permission prompts would hold each one for approval.

### Each adapter binds a delivery socket and the Broker dials it

An adapter registers an agent and names a local socket; the Broker connects to that socket to hand each message over.

**Rejected**: every adapter adds a socket with its own ownership check, its own lifetime separate from the registration, and a second channel whose failure must be reconciled with the registration's. An agent could appear registered while its delivery socket is gone.

### An agent is a registration stream, and deliveries travel on it

An adapter opens one bidirectional stream per agent on the local interface; the agent exists while a stream of it lasts. The Broker hands each message to the adapter as an event on that stream, and the adapter answers with accepted, not accepted or uncertain, which decides the send result. The Claude Code session's own MCP adapter, a child of the session, writes into its session.

**Adopted** — see Decision.

## Decision

Adopt registrations held by adapters as the only form of agent: an agent exists while an adapter holds a registration stream for it on the Broker's local interface, the adapter states its name and stable identifier string and reports its status, and the Broker delivers each message by handing it to that adapter on the stream and taking the adapter's report as the outcome. The Broker writes into no agent and reads no session registry.

## Consequences

The Broker holds nothing specific to Claude Code or to any agent program; a new kind of agent is a new adapter on the local interface. A system Broker does not act as the accounts it serves to read or write their files. Messages into a Claude Code session come from the session's own child, so a session that skips permission prompts and a headless session receive them without approval when no inbound policy is set, while an explicit policy still governs. An agent disappears as soon as its adapter's stream ends, whether the adapter exits, is killed or loses its connection.

**Costs accepted:**

- Delivery depends on the adapter staying responsive: a slow adapter costs the sender the attempt's time, and a stuck one turns sends into Delivery unknown.
- Killing a session's MCP server process removes its agent while the session keeps running.
- Every message into one Claude Code session comes from one writing process, so the receiving session counts them as one sender and applies one rate-limit budget to all of them ([ADR-no-broker-rate-limiting](adr-no-broker-rate-limiting.md)).
- Any process of an account can register agents under that account, including a registration in the name of one of the account's own sessions that would receive that session's messages first; the account remains the isolation boundary.
- The Broker does not verify a Claude Code session's name or status itself; it trusts what the session's adapter reports.

## Invalidation Conditions

The decision rests on Claude Code verifying a message from the session's MCP server process as coming from its own child. If Claude Code stops treating its MCP server processes that way, with or without the child token, the reason for writing from the adapter instead of the Broker no longer holds for Claude Code sessions, though the registration model still serves the other adapters.
