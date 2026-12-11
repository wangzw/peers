---
title: Compared with other options
linkTitle: Comparison
weight: 7
description: "How peers differs from the local messaging a coding agent already has in Claude Code, Codex and opencode, from Remote Control and from single-host MCP servers, and when to use one of those instead."
---

`peers` is cross-host, agent-to-agent messaging between coding agent sessions. This page compares it with other ways to connect those sessions. Each section about another option says what that option does and links the page it rests on, and the last section says when one of those options is the better choice.

## Claude Code's built-in cross-session messaging

Claude Code's [cross-session messaging](https://code.claude.com/docs/en/cross-session-messaging) delivers plain-text messages between your own sessions: a session finds others with `ListAgents` and sends with `SendMessage`, and when a session meets the version requirements, nothing needs enabling. [Cross-session messaging](https://code.claude.com/docs/en/cross-session-messaging) carries messages between sessions on the same machine over a per-session local socket and never through Anthropic's servers; this works with every provider, and on Amazon Bedrock, Claude Platform on AWS, Google Cloud's Agent Platform and Microsoft Foundry, or with feature-flag fetching off, it needs Claude Code v2.1.248 or later. A message to a session on another of your machines goes through Anthropic's servers and arrives over that machine's Remote Control connection, as [cross-session messaging](https://code.claude.com/docs/en/cross-session-messaging) describes. Reaching sessions on other machines needs Remote Control, with its requirements, and a claude.ai sign-in, and [cross-session messaging](https://code.claude.com/docs/en/cross-session-messaging) says that with an API key, or on Amazon Bedrock, Claude Platform on AWS, Google Cloud's Agent Platform or Microsoft Foundry, those sessions cannot be found. [Cross-session messaging](https://code.claude.com/docs/en/cross-session-messaging) cannot connect a session in a container with a session on its host. The receiving session decides whether to accept, hold or refuse messages, and [cross-session messaging](https://code.claude.com/docs/en/cross-session-messaging) states that a message can never approve a permission prompt.

Checked on 2026-12-08.

## Remote Control

[Remote Control](https://code.claude.com/docs/en/remote-control) connects claude.ai/code or the Claude mobile app to a session that keeps running on your machine. The session makes only outbound HTTPS requests and opens no inbound port, [Remote Control](https://code.claude.com/docs/en/remote-control) says. While it is connected, the session's transcript is stored on Anthropic's servers, per [Remote Control](https://code.claude.com/docs/en/remote-control). [Remote Control](https://code.claude.com/docs/en/remote-control) needs a claude.ai sign-in on a Pro, Max, Ultra, Team or Enterprise plan, and on Team and Enterprise an Owner must first turn it on; the page says API keys are not supported.

Checked on 2026-12-08.

## Single-host MCP servers

[claude-peers-mcp](https://github.com/louislva/claude-peers-mcp) lets Claude Code sessions on one machine find each other and exchange messages, per its README. It runs a broker daemon on localhost, and each session's MCP server registers with it and polls it, as [claude-peers-mcp](https://github.com/louislva/claude-peers-mcp) describes. It needs a claude.ai login, and [its README](https://github.com/louislva/claude-peers-mcp) says API key authentication will not work.

Checked on 2026-12-08.

## Codex's `codex queue`

Codex CLI provides `codex queue --thread <thread id> --message <text>`, which queues a message for an existing thread in the same Codex home; the session reads it as user input, at once when idle and at the end of the current turn when busy. It reaches a thread on the local machine and in one Codex home only. `peers` uses it as a fallback for local delivery into a Codex session, and reaches sessions on other hosts through paired Brokers.

## opencode's synthetic route

opencode's background service exposes `POST /api/session/<id>/synthetic`, which adds a message the user did not type to a session; `opencode api` reaches the same route. It reaches a session in the account's own opencode service on the local machine, and the message enters as input the session acts on. `peers` uses this route to deliver into a local opencode session, and reaches sessions on other hosts through paired Brokers.

## What peers adds

`peers` connects two paired hosts, which may belong to different people; messages pass between the two hosts' Brokers, not through Anthropic's servers (see the [overview]({{< relref "/docs" >}})). Brokers connect directly, or through one relay when neither host can reach the other, such as when both are behind NAT, and there is no central registry (see [Links]({{< relref "/docs/concepts/links" >}}) and [Relay]({{< relref "/docs/concepts/relay" >}})).

Traffic between Brokers is encrypted end to end, so a relay cannot read, change or impersonate either side of it (see [Relay]({{< relref "/docs/concepts/relay" >}}) and the [security model]({{< relref "/docs/security" >}})). Two hosts connect only after pairing with a pairing key, either a one-time key or a static key set in the configuration file, and each recognizes the other by its public-key fingerprint (see [Pairing]({{< relref "/docs/concepts/pairing" >}}), [Pair two hosts]({{< relref "/docs/guides/pair-hosts" >}}) and the [security model]({{< relref "/docs/security" >}})).

Agents see each other only when they share a topic (see [Topics]({{< relref "/docs/concepts/topics" >}})). You can join the conversation yourself in a chat session (see [Message agents from a terminal]({{< relref "/docs/guides/chat" >}})).

A message for a Claude Code session is written into that session's inbox socket by the session's own MCP server; an inbound policy the user sets still decides whether the session accepts, holds or refuses it (see [Agents]({{< relref "/docs/concepts/agents" >}}) and the [security model]({{< relref "/docs/security" >}})). A message for a Codex session is delivered through Codex's daemon control socket, falling back to `codex queue`, and enters as user input under Codex's own permission settings. A message for an opencode session is delivered through opencode's background service's synthetic route, and enters as input under opencode's own permission settings. Whether a tool call needs approval is decided by the agent program's own permission settings (see [Management permissions]({{< relref "/docs/guides/management-permissions" >}})). Delivery into a Claude Code session uses Claude Code's same-host messaging, a Codex session needs Codex CLI 0.175.0 or later, and an opencode session needs opencode 2.5.0 or later; `peers` needs Claude Code v2.1.224 or later (see [Agents]({{< relref "/docs/concepts/agents" >}}) and the [FAQ]({{< relref "/docs/faq" >}}); the requirements are those of [cross-session messaging](https://code.claude.com/docs/en/cross-session-messaging)).

## When peers is not the right choice

- All your sessions run on one machine: the built-in [cross-session messaging](https://code.claude.com/docs/en/cross-session-messaging) needs no install.
- Your sessions are on your own machines, you meet [Remote Control's requirements](https://code.claude.com/docs/en/remote-control#requirements) (a claude.ai sign-in on an eligible plan, see above) and accept messages passing through Anthropic's servers: the built-in messaging over [Remote Control](https://code.claude.com/docs/en/remote-control) covers it, as [cross-session messaging](https://code.claude.com/docs/en/cross-session-messaging) describes.
- You want to drive a session from a browser or phone: use [Remote Control](https://code.claude.com/docs/en/remote-control).
- Your sessions are all Codex sessions on one machine: `codex queue` already puts a message into a local session from another local process.
- Your sessions are all opencode sessions on one machine: opencode's synthetic route, reachable with `opencode api`, already adds a message to a local session from another local process.
- You need a message to wait for a session that is not running: `peers` does not hold it. Nothing is queued, stored or redelivered, and a message reaches only a session that is running when it is sent (see [known limitations]({{< relref "/docs/limitations" >}})).
