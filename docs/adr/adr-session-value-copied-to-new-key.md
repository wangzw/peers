# Keep a Claude Code session's name and topics in Broker memory by process and session id, and copy them to a new key

## Context

A Claude Code conversation outlives the process and the session id it started with. `/clear` gives the running process a new session id; an in-process `/resume` switches the process to another conversation's id; `claude --resume` and `claude --continue` start a new process with an existing id; a move to a background session with `/background` or `/bg` hands the conversation to a new background process under a new id ([REF-claude-code-agent-view](../references.md)), recording the move as a `continued-in` line in the original transcript; `/fork` and `--fork-session` start a new process with a new id beside the original; `/mcp reconnect` restarts only the session's MCP server process. The session registry record fields that tell these apart (`sessionId`, `startedAt`, `jobId`) and the `continued-in` line are not documented by Claude Code.

An agent's identity and disambiguator follow the process, through its inbox socket path ([ADR-agent-identity-from-stable-identifier](adr-agent-identity-from-stable-identifier.md)). With membership lasting only as long as the agent, a conversation that moves to another process starts in its default topics and loses the topics its session joined by hand.

A program built on the [SDK](../glossary.md) can register an agent for a session of its own in the same way: it states the process, the session id and any earlier session id the session continues itself, and its agent's topics follow that session as a Claude Code session's do.

The constraints in force:

- A Broker keeps topic membership only in memory and writes it to no disk; nothing about agents survives a Broker restart except what adapters bring back when they register again.
- No Broker stores a message for later delivery, and a send returns its final result when the call returns ([ADR-synchronous-delivery](adr-synchronous-delivery.md)).
- A topic is a scope of visibility and communication permission ([ADR-topic-scoped-visibility](adr-topic-scoped-visibility.md)); every message goes to one agent, and nothing is broadcast.
- The Broker reads no Claude Code file; only a session's own MCP adapter reads its session registry record ([ADR-register-through-mcp-server-process](adr-register-through-mcp-server-process.md)).
- The Broker, the adapters and the SDKs come from one release, and the local interface stays at version 1.
- Claude Code gives no order among the processes of one conversation. Two processes can run the same session id at once: a `--resume` of a running session, a parked original that comes back beside its background session, a branch made on resume. One Claude Code process can run several MCP server processes, one per subagent definition that declares this system's server, and they read a change of the session id milliseconds apart. After a Broker restart the adapters of running sessions register in no controlled order, and an MCP server process started while the Broker was down has nothing to bring back.

## Options Considered

### Persist session membership on disk

The Broker, or each adapter, writes every session's topics to a file keyed by session id and reads it when a session appears again, so that an ended session's topics also survive a Broker restart.

**Rejected**: it breaks the constraint that a Broker keeps topic membership only in memory, and adds a file format, its expiry, its cleanup across accounts on a system Broker and its migration between releases, all keyed by an undocumented session id. The case it adds over the adopted option is a session resumed after a Broker restart, which then starts in its default topics.

### Elect one holder per session id

One entry per session id, held by one process of the session; the other processes of the session hold no membership, and a claim is decided by comparing the session ids each process has run.

**Rejected**: the election needs an order among the processes of one session that Claude Code does not give, so every case above needs a rule of its own and the rules multiply with each Claude Code change; a process that loses the election has its own `join_topic` and `leave_topic` calls refused although it is a registered agent; and while the holder changes, a send by the session's name reaches a process that no longer shows the session's topics.

### Chain session ids and version the topics

Every process carries the chain of session ids its conversation has run, each change of topics carries a version, and the processes of one conversation converge on the highest version across their chains.

**Rejected**: every adapter keeps and sends a growing list of ids, and the Broker merges chains and versions by convergence rules whose result for a given sequence of `/clear`, `/resume` and background moves cannot be read off one process's state; when two processes of one session both change topics, convergence takes one change and discards the other.

### Gate delivery on a consistent session state

The Broker marks a process whose session state disagrees with its own as left or held, and holds, refuses or withdraws deliveries to it until it agrees; the adapter and the SDK check each delivery against that state.

**Rejected**: it breaks synchronous delivery, since a message waits on or is withheld for a state the sender cannot see; it puts a session check into every adapter's delivery path; and it serves only to cover the disagreements the holder and the version chains create.

### Copy the value to a new key in Broker memory

The Broker keeps, per uid and in memory only, one session entry per session key, a process together with the session id it runs, holding the session value: the name and the topics. A key the Broker holds keeps its own value. A key it holds no entry for takes back the value its adapter last received for it, when the adapter brings one; otherwise it copies the value of the original session's most recently updated entry, else of the same process's entry it ended last, else starts in its default topics. Every key is its own agent.

**Adopted** — see Decision.

## Decision

Adopt a [session entry](../glossary.md) per [session key](../glossary.md), held in Broker memory per uid and never written to disk. The adapter of a [session-bound agent](../glossary.md) sends a [session report](../glossary.md) in each registration and whenever its session id, or the earlier session id it continues, differs from what its registration stream last carried; the Broker keeps the agent's topics as the [session value](../glossary.md) of the key it reports.

- A key this Broker run holds, live or ended, keeps its own value, so a process that comes back to a key it left gets that key's value from when it left it.
- An entry no agent holds is invisible, is kept for a limited time within caps, and is lost when the Broker restarts. The Broker sends each value to the agent's adapter; the MCP adapter keeps the latest one for the life of its MCP server process, an SDK agent keeps it for the life of the agent, starting from the value its program passes in for the same session key when there is one, and each brings it back in its reports. When the Broker holds no entry for that key, whether the entry was lost to a Broker restart, expired or was evicted by a cap, the value brought back becomes the key's entry and takes precedence over a copy and the default topics.
- A key this Broker run does not hold, and no report brings a value back for, copies a value, the first that applies: the most recently updated entry of the original session, the one the report names as the earlier session it continues and otherwise another process's entry with the key's own session id; else the entry of the same process that ended last; else the default topics. A copy is a snapshot: later changes to either entry do not reach the other.
- There is no holder, no comparison of session ids by age and no gate on delivery. Two processes of one session are two agents with the same name, each a member of the session's topics; a send by that name fails as ambiguous, and each unique address reaches its own process.

## Consequences

A conversation keeps its name and topics across `/clear`, `/resume`, `--resume`, `--continue`, a move to a background session and a restart of its MCP server process while the Broker runs, and the running sessions keep theirs across a Broker restart. Agent identity, disambiguators, name ownership, routing, visibility and delivery are unchanged; a session id travels only on its agent's own registration stream and reaches no peer. Agents without a session report keep restoring their own topics, and an SDK program's store holds no topics for an agent registered with its session.

**Costs accepted:**

- A session running in two processes gives two agents with one name, and a send by that name fails as ambiguous until one of them ends.
- A Broker restart forgets every ended entry, so a session resumed after it starts in its default topics.
- After a Broker restart, the first registration of a key decides its value: when an MCP server process with nothing to bring back registers before the one carrying the key's value, the key takes what the copy rules find, often the default topics, and the value that arrives later is ignored.
- A process that comes back to a key it held gets that key's value from when it left, not changes another process made since; an in-process `/resume` of a conversation the Broker holds nothing for keeps the current topics under the resumed conversation's name.
- A move to a background session is recognized only through the `continued-in` line read within a bounded scan; when the scan finds no single line, the background session starts in its default topics.
- The caps on ended entries are shared by every account of a system Broker, so one account that ends many sessions can make another's ended entries be forgotten early.
- The design depends on Claude Code record fields and a transcript line that Claude Code does not document.
- A session-bound agent registered with a Broker of an earlier release registers without topics and without an error, because that Broker ignores the report and the adapter no longer joins topics itself.

## Invalidation Conditions

- Claude Code documents a conversation identity that is stable across processes and session ids, or stops writing the record fields or the `continued-in` line this design reads.
- Sessions resumed after a Broker restart, or keys decided by a registration with nothing to bring back, are observed to lose topics often enough that users rejoin by hand; persisting entries is then weighed again.
