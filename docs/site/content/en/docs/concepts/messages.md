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

The value of `from-name` is the sender field: the sender's display address, `#` and the 12-digit fingerprint prefix of the sender's Broker, as in `api-worker@hostA#6e604bee53a1`. The part after `#` routes a reply; the part before it is for people to read. Claude Code, Codex and opencode sessions receive the same envelope.

A message body is plain text. When the body contains the envelope's opening or closing tag in any letter case, `peers` escapes it by inserting a backslash after the `<`, so the body cannot forge either end of the envelope. A message together with its sender field, encoded as one line written to the inbox socket, is capped at 1 000 000 bytes; a larger one is refused at the sender and not attempted.

## Replying

A reply is another message. The receiving session calls `send_message` and copies the whole `from-name` value verbatim into `to`; the fingerprint prefix after `#` reaches the Broker that hosts the sender, so a reply crosses hosts the same way the original message did.

The target decides whether to read or answer a message. A Claude Code session's inbound policy can hold or refuse a message; a Codex or opencode session acts on it under its own permission settings. [Agents]({{< relref "/docs/concepts/agents" >}}) describes how each program receives a message, and [the security model]({{< relref "/docs/security" >}}) the controls that apply.

## What a send result means

A send succeeds once the receiving side accepts the message: the target's MCP adapter wrote it into a Claude Code session's inbox socket, Codex queued it for the session's thread, or opencode's background service added it to the session. Success does not mean the target model has read the message.

The result is one of three outcomes:

- `Delivered to the recipient's session (not necessarily read).`: the receiving side accepted the message.
- `Not sent`: delivery definitively failed, and the error says why.
- `Delivery unknown`: the send went out but no definite answer came back, so `peers` cannot tell whether the target's adapter accepted it. The message may already have been delivered, and sending it again may deliver a second copy.

Messages are not cached, persisted or redelivered. Whether to resend is the sending agent's decision; the `send_message` tool waits at most 30 seconds, and how long a send waits for a peer depends on its reachability, which [Links]({{< relref "/docs/concepts/links" >}}) describes. [MCP server tools]({{< relref "/docs/reference/mcp-tools" >}}) gives the result texts.

## What travels between Brokers

Across a link the two Brokers also exchange the rosters of the topics they share and the directory records they hold, such as broker cards and public topics, so each learns the agents in those topics and the public topics the other knows. A message travels as a delivery request that carries the message identifier, the sender's name and disambiguator, the target and the remaining budget, and the text in a message body. All of it runs inside the link's TLS.

A text message carries plain text only: no files and no session context. A file goes by [file transfer]({{< relref "/docs/concepts/file-transfer" >}}) instead. Nothing is stored on the way. The link carries the message to the peer Broker, which either hands it to the target's adapter or reports a failure; no message is queued for a session that is not running. The envelope described above is placed around the text by the receiving adapter, not carried across the link. [Known limitations]({{< relref "/docs/limitations" >}}) lists what messages cannot carry.

## peers and agent communication protocols

A2A is an open agent communication protocol. The body of a link delivery request uses A2A's Message structure: a text message is one text part, while a file-transfer message is a data part holding its structured fields and, for an offer or inline content, a file part; `peers` implements no other part of the A2A protocol. The other frames on the link are `peers`' own, and the envelope an agent sees is the one Claude Code uses for cross-session messages.

`peers` implements no A2A endpoint, so it exchanges nothing with an external A2A agent; it supports none of A2A's tasks, streaming or push notifications. [Known limitations]({{< relref "/docs/limitations" >}}) records this, and [the security model]({{< relref "/docs/security" >}}) describes what a session does with the content it receives.
