---
title: Overview
weight: 1
description: "peers connects Claude Code, Codex and opencode sessions on two paired hosts, directly or through a relay that cannot read the messages, so agents that share a topic can discover each other, exchange plain-text messages and send each other a regular file by file transfer."
---

## What it solves

`peers` is cross-host messaging and file transfer for coding agents: sessions on two paired hosts that share a topic exchange plain-text messages and can send each other one regular file by [file transfer]({{< relref "/docs/concepts/file-transfer" >}}).

Claude Code's built-in [cross-session messaging](https://code.claude.com/docs/en/cross-session-messaging) reaches the other sessions on the same host directly. While a session is connected to Remote Control, it also reaches the same user's sessions on other machines and in the cloud through Anthropic's servers; Remote Control requires a claude.ai sign-in. `peers` connects two paired hosts, directly or through a relay that cannot read the messages: the hosts can belong to different people, and messages pass between their two Brokers, not through Anthropic's servers. Claude Code, Codex and opencode sessions on different hosts discover each other and exchange plain-text messages.

## How it works

A Broker usually runs as a daemon on each host, registering the agent sessions on that host and keeping its links to other Brokers. A session can also run an embedded Broker inside its own MCP server process, with no Broker installed on the host; it serves that session alone and ends with its MCP server process ([Run an embedded Broker]({{< relref "guides/embedded-broker.md" >}})). A session enables the `peers` tools and registers with its Broker, which makes it an agent. Two users pair their Brokers with a pairing key. After that, agents on both sides that share at least one topic can see each other and send messages. A message that arrives for a session is delivered by that session's own MCP server process: into a Claude Code session's inbox socket, through Codex's daemon control socket for a Codex session, or through the background service of an opencode session. An idle session starts working on it without user input. Each agent has a display address that people read, `name@alias`, and a unique address that always routes, `name [ref]@fingerprint`; a message names its sender by the sender field, the sender's display address followed by `#` and the sender Broker's fingerprint prefix, and a reply copies it.

```mermaid
flowchart LR
  subgraph hostA["Host A"]
    sessionA1["Claude Code, Codex or opencode<br/>session"]
    sessionA2["Claude Code, Codex or opencode<br/>session"]
    brokerA["Broker"]
    sessionA1 --- brokerA
    sessionA2 --- brokerA
  end
  subgraph hostB["Host B"]
    brokerB["Broker"]
    sessionB1["Claude Code, Codex or opencode<br/>session"]
    sessionB2["Claude Code, Codex or opencode<br/>session"]
    brokerB --- sessionB1
    brokerB --- sessionB2
  end
  brokerA <-->|paired link| brokerB
```

The diagram shows the installed case: a user or system Broker on each host.

Sessions on the same host can register on one Broker too. When the other session appears in Claude Code's built-in session list, as another session of the same account does, the model starts a conversation with it through Claude Code's built-in session tools rather than through `peers`, unless you name it by its agent address or ask for `peers`; a message that arrives with a sender field is still answered through `peers` by copying it. Another account's session on a system Broker is not in that list and is reached through `peers`.

## Platform requirements

`peers` runs on macOS and Linux, on amd64 and arm64. Native Windows is not supported.

Claude Code v2.1.224 or later is required, and Codex CLI 0.175.0 or later for a Codex session and opencode 2.5.0 or later for an opencode session. See [known limitations]({{< relref "limitations.md" >}}) for how `peers` depends on each agent program.

## Next steps

To learn the vocabulary, continue with [Concepts]({{< relref "/docs/concepts" >}}). To set up a host, see the [Guides]({{< relref "/docs/guides" >}}); the [Reference]({{< relref "/docs/reference" >}}) lists tools, commands and configuration keys. To see how `peers` differs from Claude Code's built-in messaging, Remote Control and single-host MCP servers, read [Compared with other options]({{< relref "/docs/compare" >}}).
