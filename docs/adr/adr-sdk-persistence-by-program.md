# Leave an SDK agent's persistence to the program through a store interface

## Context

The SDK serves programs with different storage. The command-line client keeps a chat session's membership and message record in files under the account's home directory; an [IM adapter](../glossary.md) leaves the conversations and their history to the IM service; a tool may keep its own database or nothing at all. The topic membership of an agent registered without a session survives a lost registration only because the adapter remembers it, and a program that wants a resumption to keep that agent's topics and its message record needs somewhere to put them. The topics of a [session-bound agent](../glossary.md) are kept by the Broker as the [session value](../glossary.md) of its [session key](../glossary.md) and come back to the agent when it registers ([ADR-session-value-copied-to-new-key](adr-session-value-copied-to-new-key.md)); a program that keeps such an agent's message record still needs somewhere to put it.

## Options Considered

### The SDK writes a fixed file layout

The SDK defines where topics and records are stored and writes them itself.

**Rejected**: it assumes every program wants storage and forces one layout on programs whose history belongs elsewhere, an IM service among them.

### Persistence only in the command-line client

The command-line client keeps its session files, and the SDK offers no persistence.

**Rejected**: every other program that wants resumption or a record reimplements topic and record keeping, and the SDK's topic restoration serves only the command-line client.

### An interface the program implements or omits

The SDK defines a store interface and calls it when the program supplies one; a program that supplies none persists nothing.

**Adopted** — see Decision.

## Decision

Adopt an optional store interface: the program gives it to an agent's options, and the SDK appends a record for each message sent and each message accepted by the agent. For an agent registered without a session, the SDK also loads the agent's topics from the store and saves the membership after each change. For a session-bound agent, the SDK calls no topic method of the store: the Broker keeps the agent's topics, the SDK holds the last session value the agent received, and a program that closes the agent and registers another for the same session key, the same reported process and session id, passes that value in the new agent's options. The value belongs to its session key, so it is not passed to an agent that reports another process. A nil store persists nothing. The session naming, identifiers, locks and resumption stay the program's, and the stable identifier string is not part of the store. The command-line client implements the interface over its session files.

## Consequences

Each program decides its own storage, and the SDK writes no file of its own. A program that wants a durable agent supplies a store; one that does not gets a purely in-memory agent.

**Costs accepted:**

- Record durability and ordering are the store's responsibility; the SDK only calls the store and logs its errors without changing any outcome.
- The SDK serializes the store calls of one agent, so an implementation need not be safe for concurrent calls; a slow call delays the other store calls of that agent.
- A program that wants the SDK's topic restoration for an agent registered without a session must implement the interface correctly; a wrong store silently loses a topic's public declaration or description.
- Neither a store nor a kept session value brings back a session-bound agent's topics across a restart of the process it reports: the new process is another session key, so after both that process and the Broker restart, the agent takes what the Broker's copy rules find, often no topic, since a program's agent has no default topic (REQ-topics-033).
