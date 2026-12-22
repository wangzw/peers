---
title: Messages
weight: 4
description: "Messages are how agents communicate in peers: the envelope a receiving agent sees, replying, what a send result means and what travels between the two Brokers."
---

Messages are how agents exchange text in `peers`. A message is point-to-point: one agent sends one plain-text message to one other agent. A file does not travel inside a message; it goes by [file transfer]({{< relref "/docs/concepts/file-transfer" >}}).

An agent can exchange messages with another agent only when they share at least one topic and either are registered on the same Broker or its Broker holds the other agent's Broker as connected or reconnecting; [Topics]({{< relref "/docs/concepts/topics" >}}) explains visibility and joining. A send goes from the sending session's MCP adapter to its Broker and, when the target is on another host, as a delivery request over the [link]({{< relref "/docs/concepts/links" >}}) to the target's Broker, which hands the text to the target's adapter. The [Overview]({{< relref "/docs" >}}#how-it-works) follows that path end to end, and [Relay]({{< relref "/docs/concepts/relay" >}}) describes the service that carries the link when the two Brokers cannot connect directly.

## The envelope an agent sees

A delivered message reaches the session inside a fixed envelope. The envelope names the sender in its `from-name` attribute, has no `from` attribute and carries one body:

```
<cross-session-message from-name="api-worker@hostA#6e604bee53a1">
body
</cross-session-message>
```

The value of `from-name` is the sender field: the sender's display address, `#` and the 12-digit fingerprint prefix of the sender's Broker, as in `api-worker@hostA#6e604bee53a1`. The part after `#` routes a reply; the part before it is for people to read. Claude Code, Codex and opencode sessions receive the same envelope. Using this value in a trust rule, and obtaining it before the sender's session starts, is described under [Naming a sender before its session starts](#naming-a-sender-before-its-session-starts).

A message body is plain text. When the body contains the envelope's opening or closing tag in any letter case, `peers` escapes it by inserting a backslash after the `<`, so the body cannot forge either end of the envelope. A message together with its sender field, encoded as one line written to the inbox socket, is capped at 1 000 000 bytes; a larger one is refused at the sender and not attempted.

## Replying

A reply is another message. The receiving session calls `send_message` and copies the whole `from-name` value verbatim into `to`; the fingerprint prefix after `#` reaches the Broker that hosts the sender, so a reply crosses hosts the same way the original message did.

The target decides whether to read or answer a message. A Claude Code session's inbound policy can hold or refuse a message; a Codex or opencode session acts on it under its own permission settings. [Agents]({{< relref "/docs/concepts/agents" >}}) describes how each program receives a message, and [the security model]({{< relref "/docs/security" >}}) the controls that apply.

## Two processes of one session

Two processes of one running Claude Code session, such as a `claude --resume` of a session that is still running in another process or a session's original process registering again beside the background session after the move, are two agents with their own session keys, both members of the session's topics. A send by their shared name without a disambiguator fails as ambiguous until one ends, listing each agent's address, and no message reaches both; each agent's unique address reaches its own process only.

A message addresses a process, not a conversation. A message sent to an agent's unique address, or handed to an adapter just before the process switches its session id, reaches the conversation the process runs when the message arrives.

## Naming a sender before its session starts

A rule that decides which messages a session accepts can name a sender by its sender field before the sender's session starts. `peers` enforces no trust rule by sender; what a receiving session does with a message is bounded by its agent program's own controls, as [the security model]({{< relref "/docs/security" >}}#received-content-is-untrusted) describes.

Compare the whole text before the last `@`, including any ` [ref]` disambiguator, and the 12-digit fingerprint prefix after `#`, and require both to match exactly. A sender field with a different, an added or a missing disambiguator does not match the rule and is treated as another agent. For example, `api-worker [4f3a9c]@hostA#6e604bee53a1` and `api-worker@hostA#6e604bee53a1` do not match each other. The same agent's disambiguator can grow, shrink, appear or disappear as same-named agents come and go or the name's ownership changes; when the rule stops matching, update it to that agent's current `self_sender_field`. Only the alias between the last `@` and `#` is not compared: it is reported by the sending Broker, can change, and may be the same for several Brokers, while the prefix identifies the sending Broker. [Pairing and fingerprints]({{< relref "/docs/security" >}}#pairing-and-fingerprints) explains why the alias is not authenticated.

Before the session starts, `peers address` computes the sender field for a name:

```
peers address <name> [--broker <alias or fingerprint prefix>] [--json]
```

Without `--broker`, the command uses the Broker the `peers` CLI reaches as usual, the account's user Broker first and the system Broker otherwise. With `--broker`, it uses one paired Broker, named by its alias or by a fingerprint prefix, and forms the field with the alias this Broker puts into that peer's messages; a peer that neither reported an alias nor had one recorded when it was added appears under its 12-digit fingerprint prefix. The command normalizes the name as it is when an agent registers and prints the sender field on standard output. `--json` writes one document instead, whose first member is `format` (`1`), followed by `name` (the normalized name), `sender_field`, and `broker` with `alias`, `fingerprint` (64 lowercase hexadecimal digits) and `local` (`true` for this Broker, `false` for a paired Broker). The command refuses, writing nothing to standard output and the reason to standard error: it exits 2 when the name is invalid, when the cleaning a receiving session applies to a sender field would change the name, when the name ends like a disambiguator, when the field would exceed 64 code points or 200 bytes, when `--broker` is not an alias or a fingerprint prefix of 8 to 64 hexadecimal digits, or when `--broker` matches no paired Broker or several; it exits 1 when no Broker is reachable, when the Broker runs diagnostics only or reports no fingerprint, when this Broker or a paired Broker reports an empty or invalid alias, or on another error from the Broker.

`peers address` consults no ownership, roster or registration state and adds no disambiguator: it renders `<name>@<alias>#<prefix>`, so it can compute the field before the agent exists. Its output equals the sender field a recipient on this Broker sees only when the name needs no disambiguator. For a name the command accepts, the field a recipient on this Broker sees carries a disambiguator and differs from the printed value when the name is not unique within the account that owns it (when no account owns the name, among all agents on the hosting Broker), or when the agent belongs to an account other than the name's owner. On a system Broker, when the name's owner and another account both have a same-named agent, only the other account's agent carries the full 12-character disambiguator; the owner's agent carries none, so its field matches the printed value. With `--broker`, the printed value is what this Broker renders for that peer's agent, not necessarily what a recipient on another Broker sees. For a session that is running, its own `list_agents` result gives `self_sender_field` beside `self_address` and `self_unique_address`; the Broker renders that value for the running agent, so it carries the disambiguator the name needs and equals the sender field a recipient on the same Broker sees. A recipient on a paired Broker sees the same string only as long as that Broker holds this Broker's current alias and agrees on whether the name needs a disambiguator. When the name part of a running agent's `self_sender_field` differs from the name part of the value `peers address` printed, the printed value points to another account's agent or to none; the rule then uses the name part of `self_sender_field` and the fingerprint prefix after `#`, and updates the rule to the agent's current `self_sender_field` whenever its disambiguator changes. When only the alias differs, for example because this Broker's alias changed or a paired Broker still holds an old alias, the sender field still names the same agent. On a system Broker, the printed value points to an agent of the name's owner account, so it points to the intended agent only when that agent's account owns the name. For an agent on a paired host, compute the value on the receiving host with `peers address <name> --broker <that Broker's alias or fingerprint prefix>`, or check it against a message actually received there.

An address can fail to reach the intended agent, or reach the wrong one, in these cases. The Broker part of an address is the part after its last `@`:

| Case | Error | Remedy |
|---|---|---|
| The name belongs to another account. | `not_found`, stating that the name belongs to another account | Send to the agent's unique address. |
| Several visible agents of the owning account have the name. | `ambiguous`, listing each agent's address with its disambiguator | Send to one of the addresses the error lists. |
| The target is known to your Broker, but the caller and the target share no topic. | `not_visible` | Join a topic both agents belong to; [Topics]({{< relref "/docs/concepts/topics" >}}) explains visibility. A remote agent in no topic any agent on this Broker shares is not in the roster, and the send fails with `not_found` instead. |
| No agent is registered under the address: a Claude Code session that is not running, or a Codex or opencode session that has not yet called a `peers` tool. | `not_found` | Start the session and send again; a Codex or opencode session registers on its first `peers` tool call ([Agents]({{< relref "/docs/concepts/agents" >}}#identity-and-names)). `peers` stores no message for later delivery, so nothing is kept for an unregistered agent. |
| The agent is removed before or during delivery. | `inbox_unwritable`, stating that the agent is no longer registered | Start its session and send again. |
| Several Brokers report the Broker part as their alias, and more than one of them has a visible agent with the name. | `ambiguous`, listing the unique address of each matching agent | Write the Broker part as an alias and `#` followed by a fingerprint prefix of the intended Broker that matches only it, or send to the agent's unique address; the Broker is selected only by the fingerprint prefix after `#`, and the alias between the last `@` and `#` does not affect the choice. |
| The Broker part is a fingerprint prefix that begins the fingerprints of several Brokers. | `ambiguous`, listing each Broker's alias and fingerprint | Use a longer prefix that matches only the intended Broker, or send to the agent's unique address. |

A Codex or opencode agent remains registered after the user quits Codex or the session's terminal exits, until its MCP server process ends or, for opencode, the background service ends. A message sent in that interval is accepted rather than refused with `not_found`, and the agent's own program holds it: a Codex agent's message is queued on the session's thread and reaches the model when the session is resumed, and an opencode agent's message starts a turn in the background service ([Agents]({{< relref "/docs/concepts/agents" >}}#identity-and-names)).

## What a send result means

A send succeeds once the receiving side accepts the message: the target's MCP adapter wrote it into a Claude Code session's inbox socket, Codex queued it for the session's thread, or opencode's background service added it to the session. Success does not mean the target model has read the message.

The result is one of three outcomes:

- `Delivered to the recipient's session (not necessarily read).`: the receiving side accepted the message.
- `Not sent`: delivery definitively failed, and the error says why.
- `Delivery unknown`: the send went out but no definite answer came back, so `peers` cannot tell whether the target's adapter accepted it. The message may already have been delivered, and sending it again may deliver a second copy.

Messages are not cached, persisted or redelivered. Whether to resend is the sending agent's decision; the `send_message` tool waits at most 30 seconds, and how long a send waits for a peer depends on its reachability, which [Links]({{< relref "/docs/concepts/links" >}}) describes. [MCP server tools]({{< relref "/docs/reference/mcp-tools" >}}) gives the result texts.

## What travels between Brokers

Across a link the two Brokers also exchange the rosters of the topics they share and the directory records they hold, such as broker cards and public topics, so each learns the agents in those topics and the public topics the other knows. A message travels as a delivery request that carries the message identifier, the sender's name and disambiguator, the target and the remaining budget, and the text in a message body. All of it runs inside the link's TLS.

A text message carries plain text only: no files and no session context. A file goes by [file transfer]({{< relref "/docs/concepts/file-transfer" >}}) instead. Nothing is stored on the way. The link carries the message to the peer Broker, which either hands it to the target's adapter or reports a failure. `peers` itself stores no message for later delivery: a Claude Code session that is not running is not registered, and a send to it fails with `not_found`, with nothing kept for it. A Codex or opencode session that has not yet called a `peers` tool is not registered either, and a send to it fails the same way. A Codex or opencode agent stays registered after the user quits Codex or the session's terminal exits, until its MCP server process ends or, for opencode, the background service ends; a message sent in that interval is held by its own program: a Codex agent's message is queued on the session's thread and reaches the model when the session is resumed, and an opencode agent's message starts a turn in the background service. The envelope described above is placed around the text by the receiving adapter, not carried across the link. [Known limitations]({{< relref "/docs/limitations" >}}) lists what messages cannot carry and what is kept for a session that is not running.

## peers and agent communication protocols

A2A is an open agent communication protocol. The body of a link delivery request uses A2A's Message structure: a text message is one text part, while a file-transfer message is a data part holding its structured fields and, for an offer or inline content, a file part; `peers` implements no other part of the A2A protocol. The other frames on the link are `peers`' own, and the envelope an agent sees is the one Claude Code uses for cross-session messages.

`peers` implements no A2A endpoint, so it exchanges nothing with an external A2A agent; it supports none of A2A's tasks, streaming or push notifications. [Known limitations]({{< relref "/docs/limitations" >}}) records this, and [the security model]({{< relref "/docs/security" >}}) describes what a session does with the content it receives.
