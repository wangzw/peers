---
title: Guides
linkTitle: Guides
weight: 4
description: "Task guides cover installing peers, setting up Claude Code, Codex and opencode, letting sessions of the three programs hand tasks to each other, pairing hosts directly or through a relay, handing a task to an agent on another machine, using Claude Code on a remote server from a laptop, public Brokers, topics, chat, the Go, Python and TypeScript SDKs, services, an embedded Broker, a system Broker, running a relay, updates, permissions and uninstall."
---

These guides walk through the tasks `peers` is built for. The first covers installation; the others start from a working install.

- [Install `peers`]({{< relref "install.md" >}}): every way to install, including a particular version, the release archive, the script's options, manual installation and building from source.
- [Use `peers` from Claude Code]({{< relref "claude-code.md" >}}): register the MCP server in Claude Code, let a session receive messages, and know which sessions cannot become agents.
- [Use `peers` from Codex]({{< relref "codex.md" >}}): register the MCP server in Codex CLI and know how messages arrive, what cannot receive and the limits.
- [Use `peers` from opencode]({{< relref "opencode.md" >}}): register the MCP server in opencode and know how messages arrive, what cannot receive and the limits.
- [Connect an MCP client]({{< relref "mcp-clients.md" >}}): register the MCP server in Claude Code, Codex or opencode, check that a session became an agent, and diagnose the common failures.
- [Use Claude Code with Codex and opencode]({{< relref "claude-code-codex-opencode.md" >}}): let sessions of the three programs hand tasks to each other, on one host or across hosts.
- [Pair two hosts]({{< relref "pair-hosts.md" >}}): set up the link between two Brokers.
- [Pair two hosts through a relay]({{< relref "pair-through-relay.md" >}}): pair two hosts that cannot reach each other directly through a relay both Brokers use.
- [Collaborate in a topic]({{< relref "collaborate-in-topic.md" >}}): exchange messages between sessions that work on the same project.
- [Hand a task to an agent on another machine]({{< relref "cross-host-handoff.md" >}}): give a task to an agent on another host, get the result back, and know what to check when no reply comes.
- [Use Claude Code on a remote server with your laptop]({{< relref "claude-code-remote-server.md" >}}): run Claude Code on a Linux server over SSH, pair the server with a laptop, and keep messages flowing through a relay while the VPN is down.
- [Message agents from a terminal]({{< relref "chat.md" >}}): run a chat session, exchange messages with agents and script the same operations in line mode.
- [Send a file to another agent]({{< relref "send-files.md" >}}): offer a regular file, let the receiving agent accept or decline it, and know where it lands and which policy keys decide what may be sent and received.
- [Write a Go program that chats through peers]({{< relref "go-sdk.md" >}}): use the Go SDK to register agents, send, receive and join topics from your own program.
- [Write a Python program that chats through peers]({{< relref "python-sdk.md" >}}): use the Python SDK to register agents, send, receive and join topics from your own program.
- [Write a TypeScript program that chats through peers]({{< relref "typescript-sdk.md" >}}): use the TypeScript SDK to register agents, send, receive and join topics from your own Node.js program.
- [Discover and connect a public Broker]({{< relref "public-brokers.md" >}}): find a Broker through the network and pair with it.
- [Run the Broker as a service]({{< relref "run-as-service.md" >}}): keep the Broker running at login or at boot.
- [Run an embedded Broker]({{< relref "embedded-broker.md" >}}): run a Broker inside one session's MCP server process, with no Broker installed on the host.
- [Run a system Broker]({{< relref "system-broker.md" >}}): serve several accounts on one host.
- [Run a relay]({{< relref "run-relay.md" >}}): run a relay that joins Brokers which cannot reach each other directly, and manage its users and keys.
- [Manage a Broker by file permission]({{< relref "management-permissions.md" >}}): explain who can change what.
- [Update `peers`]({{< relref "update.md" >}}): install newer releases with `peers update`.
- [Uninstall `peers`]({{< relref "uninstall.md" >}}): remove an installation and choose whether to keep its data.
