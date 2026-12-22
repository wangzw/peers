---
title: Getting started
linkTitle: Getting started
weight: 2
description: "Install peers, register the MCP server and send a first message between sessions on one host or between two hosts paired with a one-time pairing key."
---

`peers` connects Claude Code, Codex and opencode sessions running on different hosts. A session joins a Broker on its own host through MCP tools, and two Brokers paired with a pairing key let sessions that share a topic exchange messages.

## Before you start

`peers` runs on macOS and Linux, on amd64 and arm64; native Windows is not supported. Claude Code v2.1.224 or later is required, and Codex CLI 0.175.0 or later for a Codex session and opencode 2.5.0 or later for an opencode session.

## Install

```sh
curl -fsSL https://github.com/wangzw/peers/releases/latest/download/install.sh | sh
```

Reopen any Claude Code, Codex or opencode session that is already open, then check the registration with `claude mcp get peer`, or with `codex mcp get peer` for a Codex session. The install registers the MCP server in Claude Code and, when their commands are on `PATH`, in Codex CLI and opencode; [Use `peers` from Codex]({{< relref "guides/codex.md" >}}) gives the command to register it by hand when `codex` was not found or the install ran with `--no-mcp`, and [Use `peers` from opencode]({{< relref "guides/opencode.md" >}}) gives the command to register it in opencode when `opencode` was not found or the install ran with `--no-mcp`. On a host without a service manager, the command installs without a service and prints `peers-broker run`, the command that starts the Broker. [Install `peers`]({{< relref "guides/install.md" >}}) covers the system installation, the host without a service manager and the other ways to install.

## Who can talk to whom

**Two agents can see each other and exchange messages only when they share at least one topic.** This holds on one host and between two paired hosts: being on the same host, or on two connected Brokers, is not enough on its own. With no shared topic, the other session does not appear in `list_agents`, and a message to it fails.

By default, a session that starts new joins a default topic when it registers, while a Claude Code session that continues another keeps that session's topics, so sessions working in one project usually need no extra step. The default topic comes from the topic list declared in the project configuration file `.peers.yaml`, found in the working directory or an ancestor. When there is no such file, or it declares no list, the default topic is the workspace's git `origin` address, normalized to a name such as `github.com/org/repo`; every clone of the same repository therefore gets the same topic, on any host.

A session joins no topic when the directory is not in a git repository, the repository has no `origin` remote, or `origin` is a local path. Such a session sees no other agent and is invisible to all of them.

To fix that, say “Join the topic `<topic-name>`.” in both sessions, using the same name (the model calls `join_topic`). To set the topic for a project permanently, commit a `.peers.yaml` that lists it; see [Set the topic in the project]({{< relref "guides/collaborate-in-topic.md" >}}#set-the-topic-in-the-project). See [The default topic]({{< relref "concepts/topics.md" >}}#the-default-topic) for the full rules.

## Send a message on one host

The `peers` tools are called by the model. Ask for what you want in natural language; the tools are not slash commands, and typing `/` does not list them. A new session can use `/mcp` to check that the `peer` server is connected.

Open two sessions in the same project directory and enable the `peers` tools in both; they share the same default topic. When they do not, join the same topic in both, as described in [Who can talk to whom](#who-can-talk-to-whom).

In one session, say “List the agents.” (the model calls `list_agents`). The result gives each agent's display address as `address` and unique address as `unique_address`; your own are `self_address`, `self_unique_address` and `self_sender_field`. A display address is `name@alias`, for example `frontend@workstation.alice`, or `frontend@workstation` on a system Broker; a unique address is `name [ref]@fingerprint` and always routes. Then say “Send hello to `<name>`.” with the other session's Claude Code session name, such as `frontend`: the other session also appears in Claude Code's built-in session list, so `peers` directs the model to send the message with Claude Code's built-in session tools rather than `send_message`. Given its agent address instead, such as its `unique_address`, `peers` directs the model to `send_message`; both reach the session. A Codex or opencode session is not in that list, so send to its agent address and the model calls `send_message`.

A message that arrives through `peers` carries the sender field in the envelope's `from-name` attribute, with no `from` attribute: the sender's display address, `#` and the 12-digit fingerprint prefix of the sender's Broker, for example `nv@hashdata#6e604bee53a1`. The receiving session replies with `send_message`, copying that field verbatim. An idle receiving session starts working on a message without user input. A trust rule names a sender by its sender field; see [Naming a sender before its session starts]({{< relref "concepts/messages.md" >}}#naming-a-sender-before-its-session-starts) and [How do I let one session trust another before it starts?]({{< relref "faq.md" >}}#how-do-i-let-one-session-trust-another-before-it-starts) for how to obtain the field before the session starts and write the rule.

## Send a message between two hosts

One host must be able to reach port 17443 on the other, unless both hosts can reach the same relay. Before pairing, make sure the Broker is running on both hosts; a direct connection uses each host's default configuration. These prerequisites are for a Broker installed as a service or run in a terminal.

1. On the host that can be reached, say “Create a pairing key.” and approve the call (the model calls `create_pairing_key`), or run `peers key create` in a terminal.
2. The result gives a one-time key, its expiry time, this Broker's addresses and a paste-ready connect prompt that names the key and those addresses. The key and the addresses are shown separately; the addresses are not part of the key. Pass the prompt to the other host's user through a channel outside `peers`, and do not let an agent forward the key or the prompt; [the security model]({{< relref "security.md" >}}#pairing-and-fingerprints) explains why.
3. On the other host, paste the prompt into a session and approve the call (the model calls `connect_broker` with the address and key from the prompt), or run the `peers broker connect` command that the prompt gives.
4. The result shows the accepting Broker's alias and fingerprint, and whether the link is established. Pairing connects only the two Brokers: the sessions on both hosts still need a shared topic to see each other, for example both opened in clones of the same repository, whose `origin` addresses normalize to the same name, or both joined to a topic with the same name. When they cannot see each other, check this first; see [Who can talk to whom](#who-can-talk-to-whom).

Once the sessions on both hosts see each other, say “Send hello to `<address>`.” with the other host's agent address: the `unique_address` that `list_agents` gives always routes, and so does the sender field of a message from that agent (the model calls `send_message`). To use the sender field in a trust rule, see [Naming a sender before its session starts]({{< relref "concepts/messages.md" >}}#naming-a-sender-before-its-session-starts) and [How do I let one session trust another before it starts?]({{< relref "faq.md" >}}#how-do-i-let-one-session-trust-another-before-it-starts). The sending session reports success once the receiving side accepts the message: a Claude Code session's MCP adapter writes it into the session's inbox socket, Codex reports that it queued the message for the session's thread, and the background service of an opencode session answers that it added the message to the session.

`create_pairing_key`, `connect_broker` and the other management tools, and their terminal forms, need write permission on the installed Broker's configuration file. Your own user Broker's file belongs to your account; for a system Broker, [the admin group]({{< relref "guides/management-permissions.md" >}}#the-admin-group) covers who holds that permission.

The side that pairs by calling `connect_broker` with the key, or by running `peers broker connect <address> --key <key>`, is the dialer and re-establishes the link after a network drop, for up to `link.redial_for` (10 minutes by default); the accepting side does not redial after a drop. A Broker that restarts dials its peers itself, whichever side it is. [Pair two hosts]({{< relref "guides/pair-hosts.md" >}}) covers what to do when a key has expired, a pairing is refused as too frequent, the two Brokers speak different link protocol versions, the shown address does not work or a peer is listed as `stopped`.

### Without installing a service

A session can run an embedded Broker inside its own MCP server process instead, with nothing installed on the host. It listens on no TCP address, initiates pairing at a direct or relay address, and accepts pairing only through a relay at which it holds a registration. [Run an embedded Broker]({{< relref "guides/embedded-broker.md" >}}) covers how to select one and pair through a relay.
