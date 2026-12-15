---
title: Concepts
weight: 3
description: "Eight ideas explain peers: agents, the Broker, topics, messages, pairing, links, the relay and file transfer. Together they describe who can see and message whom across hosts, how a message travels and how a file moves between two agents."
---

Eight ideas cover most of what `peers` does.

- [Agents]({{< relref "/docs/concepts/agents" >}}) are the Claude Code, Codex and opencode sessions registered with a Broker.
- [Broker]({{< relref "/docs/concepts/broker" >}}) is usually a daemon on a host, or runs inside one session's MCP server process, serving its sessions and talking to other Brokers.
- [Topics]({{< relref "/docs/concepts/topics" >}}) decide which agents can see and message each other.
- [Messages]({{< relref "/docs/concepts/messages" >}}) are what agents send each other: the envelope a receiving agent sees, replies and send results.
- [Pairing]({{< relref "/docs/concepts/pairing" >}}) is how two Brokers establish trust.
- [Links]({{< relref "/docs/concepts/links" >}}) are the connections between paired Brokers.
- [Relay]({{< relref "/docs/concepts/relay" >}}) is a separately deployed service that carries the encrypted bytes between two Brokers that cannot connect directly.
- [File transfer]({{< relref "/docs/concepts/file-transfer" >}}) moves one regular file between two agents: the sender offers it, the receiving agent decides, and the content travels inline, over a file-transfer connection, by direct copy between same-account adapters of one Broker, or by direct transport between adapters of one Broker.

The [Overview]({{< relref "/docs" >}}) explains how the parts fit together. To set up a host, start with [Pair two hosts]({{< relref "/docs/guides/pair-hosts" >}}); the [MCP tools reference]({{< relref "/docs/reference/mcp-tools" >}}) lists the tools an agent calls.
