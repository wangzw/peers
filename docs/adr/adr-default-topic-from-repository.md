# Derive the default topic from the project declaration or the repository address

## Context

An agent in no [topic](../glossary.md) is invisible to other agents. Agents working in the same project are the most common parties to communicate, they are spread across hosts, and each workspace is a copy of the same git repository. The same repository has several spellings of its remote address. Some adapters run in a workspace: a Claude Code session's MCP adapter runs in the session's project directory, and the command-line client runs wherever its user starts it. Others, such as an IM adapter or a program built on the [SDK](../glossary.md), have no working directory at all. A chat session is resumed later, possibly from another directory.

## Options Considered

### No default topic

After registering, each agent is in no topic, and the user asks it to join one.

**Rejected**: An agent in the same project would have to join by hand on every start, and both sides would have to agree on the name in advance, or the list stays empty.

### Use the repository remote address as the default topic

An agent whose adapter has a working directory joins automatically a topic named after the normalized result of that directory's git repository's `origin` address. A project can declare a topic list in the project configuration file to replace it, and can turn automatic joining off; it can also be turned off entirely in the Broker configuration.

**Adopted**; see Decision.

## Decision

An agent whose adapter has a working directory has a default topic: the topic list the project configuration file of that directory declares when there is one, otherwise the normalized result of the directory's `origin` address, and nothing when neither exists. An agent registered without a session joins it automatically: a Claude Code session's agent determines and joins it when its MCP adapter first registers; a chat session determines it once, when the session is created, and keeps it with the session wherever it is resumed. When the adapter of a [session-bound agent](../glossary.md) has a working directory, the adapter determines it before the agent's first registration and states it in the [session report](../glossary.md); the Broker joins it only when the agent's [session key](../glossary.md) starts new, with no [session entry](../glossary.md) of its own, no [session value](../glossary.md) brought back for it and none to copy, and a key whose topics are kept, copied or brought back does not join it again ([ADR-session-value-copied-to-new-key](adr-session-value-copied-to-new-key.md)). An agent whose adapter has no working directory, an SDK program's agent included, has no default topic, and a session report from such an adapter states none. Automatic joining can be turned off in the Broker configuration or the project configuration file, and an automatically joined topic is private.

## Consequences

On two paired hosts, two agents of the same repository are visible to each other with no action. A project can use the project configuration file to split one large repository into several topics, or to have several repositories share one topic.

**Costs accepted:**

- Enabling the tools means being visible to remote agents of the same repository, and a user who does not want that must turn automatic joining off.
- The default topic's name is determined by the repository address, and anyone who can reach the repository can derive it.
- A fork's `origin` differs from the upstream, so the agents on the two sides are not in the same topic by default.
- Once the address normalization rule is in use, changing it puts agents of the old and new versions into different topics.
- A repository whose `origin` is a local path cannot derive a default topic this way: the same path on different hosts is not the same repository.
- An IM conversation, or any agent of an adapter without a working directory, starts in no topic and must be joined to topics by name.
- A chat session's default topic reflects the directory it was created in, not the one it is resumed in.
- A default topic a session-bound agent left stays left for every key whose topics are kept, copied or brought back, and a conversation that continues in another process from another directory keeps the copied topics rather than joining that directory's default topic.
- The first registration of a session-bound agent whose adapter has a working directory waits for its default topic to be determined, so a slow repository read delays it, up to that read's time limit.
