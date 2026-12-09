---
title: Concepts
weight: 3
description: "Six ideas explain peers: Broker, agents, topics, pairing, links and the relay. Together they decide who can see and message whom across hosts."
---

Six ideas cover most of what `peers` does.

- [Broker]({{< relref "/docs/concepts/broker" >}}) is usually a daemon on a host, or runs inside one session's MCP server process, serving its sessions and talking to other Brokers.
- [Agents]({{< relref "/docs/concepts/agents" >}}) are the Claude Code, Codex and opencode sessions registered with a Broker.
- [Topics]({{< relref "/docs/concepts/topics" >}}) decide which agents can see and message each other.
- [Pairing]({{< relref "/docs/concepts/pairing" >}}) is how two Brokers establish trust.
- [Links]({{< relref "/docs/concepts/links" >}}) are the connections between paired Brokers.
- [Relay]({{< relref "/docs/concepts/relay" >}}) is a separately deployed service that carries the encrypted bytes between two Brokers that cannot connect directly.

The [Overview]({{< relref "/docs" >}}) explains how the parts fit together. To set up a host, start with [Pair two hosts]({{< relref "/docs/guides/pair-hosts" >}}); the [MCP tools reference]({{< relref "/docs/reference/mcp-tools" >}}) lists the tools an agent calls.
