---
title: Compared with other options
linkTitle: Comparison
weight: 7
faq: true
description: "How peers differs from the local messaging a coding agent already has in Claude Code, Codex and opencode, from Remote Control and from single-host MCP servers, and when to use one of those instead."
---

`peers` is cross-host, agent-to-agent messaging between coding agent sessions. The table gives the short answer for each option; the sections below take one option at a time and link the page that explains it, and the last section says when an alternative is the better choice.

| Option | What it connects | Across hosts | Across agent programs | Through Anthropic's servers | Use it instead when |
|---|---|---|---|---|---|
| Claude Code cross-session messaging | Your own Claude Code sessions | Only through Remote Control | No | For other machines, yes | All your sessions are on one machine |
| Remote Control | claude.ai/code or the Claude app to a session on your machine | Yes, as a remote terminal | No | While connected, the transcript is stored there | You want to drive a session from a browser or phone |
| Single-host MCP server | Claude Code sessions on one machine | No | No | No | All your sessions are on one machine and you want the smallest setup |
| `codex queue` | Codex threads in one Codex home on one machine | No | No | No | All your sessions are local Codex |
| opencode synthetic route | opencode sessions in the account's local service | No | No | No | All your sessions are local opencode |
| `peers` | Sessions on two or more paired hosts, possibly different people's | Yes | Yes: Claude Code, Codex and opencode | No, directly or through a relay | Sessions on different machines should exchange tasks |

## How is `peers` different from Claude Code's built-in cross-session messaging?

Built-in cross-session messaging connects your own Claude Code sessions on one machine over a local socket and needs no install. Reaching another of your machines sends the message through Anthropic's servers over Remote Control, which needs a claude.ai sign-in on an eligible plan. `peers` reaches sessions on other hosts, including hosts that belong to other people and sessions of other agent programs, through Brokers that exchange messages directly or through a relay, outside Anthropic's servers.

Claude Code's [cross-session messaging](https://code.claude.com/docs/en/cross-session-messaging) delivers plain-text messages between your own sessions: a session finds others with `ListAgents` and sends with `SendMessage`, and when a session meets the version requirements, nothing needs enabling. [Cross-session messaging](https://code.claude.com/docs/en/cross-session-messaging) carries messages between sessions on the same machine over a per-session local socket and never through Anthropic's servers; this works with every provider, and on Amazon Bedrock, Claude Platform on AWS, Google Cloud's Agent Platform and Microsoft Foundry, or with feature-flag fetching off, it needs Claude Code v2.1.248 or later. A message to a session on another of your machines goes through Anthropic's servers and arrives over that machine's Remote Control connection, as [cross-session messaging](https://code.claude.com/docs/en/cross-session-messaging) describes. Reaching sessions on other machines needs Remote Control, with its requirements, and a claude.ai sign-in, and [cross-session messaging](https://code.claude.com/docs/en/cross-session-messaging) says that with an API key, or on Amazon Bedrock, Claude Platform on AWS, Google Cloud's Agent Platform or Microsoft Foundry, those sessions cannot be found. [Cross-session messaging](https://code.claude.com/docs/en/cross-session-messaging) cannot connect a session in a container with a session on its host. The receiving session decides whether to accept, hold or refuse messages, and [cross-session messaging](https://code.claude.com/docs/en/cross-session-messaging) states that a message can never approve a permission prompt.

Checked on 2026-12-08.

## How is `peers` different from Remote Control?

Remote Control connects claude.ai/code or the Claude mobile app to a session that keeps running on your machine, so you can drive it from a browser or phone, and while it is connected the session's transcript is stored on Anthropic's servers. `peers` gives you no remote terminal: it lets agent sessions on different hosts exchange tasks and replies, and their messages do not pass through Anthropic. Use Remote Control when you want to operate a session remotely, and `peers` when sessions on different machines should work together.

[Remote Control](https://code.claude.com/docs/en/remote-control) connects claude.ai/code or the Claude mobile app to a session that keeps running on your machine. The session makes only outbound HTTPS requests and opens no inbound port, [Remote Control](https://code.claude.com/docs/en/remote-control) says. While it is connected, the session's transcript is stored on Anthropic's servers, per [Remote Control](https://code.claude.com/docs/en/remote-control). [Remote Control](https://code.claude.com/docs/en/remote-control) needs a claude.ai sign-in on a Pro, Max, Ultra, Team or Enterprise plan, and on Team and Enterprise an Owner must first turn it on; the page says API keys are not supported.

Checked on 2026-12-08.

## How is `peers` different from a single-host MCP server?

A single-host MCP server such as claude-peers-mcp lets Claude Code sessions on one machine find each other and exchange messages through a broker daemon on localhost. `peers` does the same within one host and also joins sessions on paired hosts, and it adds Codex and opencode sessions. Choose the single-host server when every session is on one machine and you want the smallest setup.

[claude-peers-mcp](https://github.com/louislva/claude-peers-mcp) lets Claude Code sessions on one machine find each other and exchange messages, per its README. It runs a broker daemon on localhost, and each session's MCP server registers with it and polls it, as [claude-peers-mcp](https://github.com/louislva/claude-peers-mcp) describes. It needs a claude.ai login, and [its README](https://github.com/louislva/claude-peers-mcp) says API key authentication will not work.

Checked on 2026-12-08.

## How is `peers` different from `codex queue`?

`codex queue` puts a message into an existing thread in the same Codex home on the local machine, and it reaches no other host and no other agent program. `peers` uses that route as a fallback for local delivery into a Codex session, and reaches sessions on other hosts through paired Brokers.

Codex CLI provides `codex queue --thread <thread id> --message <text>`, which queues a message for an existing thread in the same Codex home; the session reads it as user input, at once when idle and at the end of the current turn when busy. It reaches a thread on the local machine and in one Codex home only. `peers` uses it as a fallback for local delivery into a Codex session, and reaches sessions on other hosts through paired Brokers.

## How is `peers` different from opencode's synthetic route?

opencode's `POST /api/session/<id>/synthetic` route, also reachable with `opencode api`, adds a message to a session in the account's own opencode service on the local machine. `peers` uses that route for local delivery into an opencode session, and reaches sessions on other hosts through paired Brokers.

opencode's background service exposes `POST /api/session/<id>/synthetic`, which adds a message the user did not type to a session; `opencode api` reaches the same route. It reaches a session in the account's own opencode service on the local machine, and the message enters as input the session acts on. `peers` uses this route to deliver into a local opencode session, and reaches sessions on other hosts through paired Brokers.

## What does `peers` add to these?

`peers` adds cross-host reach: two paired hosts, which may belong to different people, exchange messages through their Brokers, directly or through a relay, without Anthropic's servers in between. It also spans agent programs, so a Claude Code session can hand a task to a Codex or opencode session on another host. The options above stay within one machine or one provider's infrastructure.

`peers` connects two paired hosts, which may belong to different people; messages pass between the two hosts' Brokers, not through Anthropic's servers (see the [overview]({{< relref "/docs" >}})). Brokers connect directly, or through one relay when neither host can reach the other, such as when both are behind NAT, and there is no central registry (see [Links]({{< relref "/docs/concepts/links" >}}) and [Relay]({{< relref "/docs/concepts/relay" >}})).

Traffic between Brokers is encrypted end to end, so a relay cannot read, change or impersonate either side of it (see [Relay]({{< relref "/docs/concepts/relay" >}}) and the [security model]({{< relref "/docs/security" >}})). Two hosts connect only after pairing with a pairing key, either a one-time key or a static key set in the configuration file, and each recognizes the other by its public-key fingerprint (see [Pairing]({{< relref "/docs/concepts/pairing" >}}), [Pair two hosts]({{< relref "/docs/guides/pair-hosts" >}}) and the [security model]({{< relref "/docs/security" >}})).

Agents see each other only when they share a topic (see [Topics]({{< relref "/docs/concepts/topics" >}})). You can join the conversation yourself in a chat session (see [Message agents from a terminal]({{< relref "/docs/guides/chat" >}})).

A message for a Claude Code session is written into that session's inbox socket by the session's own MCP server; an inbound policy the user sets still decides whether the session accepts, holds or refuses it (see [Agents]({{< relref "/docs/concepts/agents" >}}) and the [security model]({{< relref "/docs/security" >}})). A message for a Codex session is delivered through Codex's daemon control socket, falling back to `codex queue`, and enters as user input under Codex's own permission settings. A message for an opencode session is delivered through opencode's background service's synthetic route, and enters as input under opencode's own permission settings. Whether a tool call needs approval is decided by the agent program's own permission settings (see [Management permissions]({{< relref "/docs/guides/management-permissions" >}})). Delivery into a Claude Code session uses Claude Code's same-host messaging, a Codex session needs Codex CLI 0.175.0 or later, and an opencode session needs opencode 2.5.0 or later; `peers` needs Claude Code v2.1.224 or later (see [Agents]({{< relref "/docs/concepts/agents" >}}) and the [FAQ]({{< relref "/docs/faq" >}}); the requirements are those of [cross-session messaging](https://code.claude.com/docs/en/cross-session-messaging)).

## When is `peers` not the right choice?

`peers` is not the right choice when every session is on one machine, when your own machines can already use the built-in messaging over Remote Control, or when a message must wait for a session that is not running. The list below gives each case and the alternative to use.

- All your sessions run on one machine: the built-in [cross-session messaging](https://code.claude.com/docs/en/cross-session-messaging) needs no install.
- Your sessions are on your own machines, you meet [Remote Control's requirements](https://code.claude.com/docs/en/remote-control#requirements) (a claude.ai sign-in on an eligible plan, see above) and accept messages passing through Anthropic's servers: the built-in messaging over [Remote Control](https://code.claude.com/docs/en/remote-control) covers it, as [cross-session messaging](https://code.claude.com/docs/en/cross-session-messaging) describes.
- You want to drive a session from a browser or phone: use [Remote Control](https://code.claude.com/docs/en/remote-control).
- Your sessions are all Codex sessions on one machine: `codex queue` already puts a message into a local session from another local process.
- Your sessions are all opencode sessions on one machine: opencode's synthetic route, reachable with `opencode api`, already adds a message to a local session from another local process.
- You need a message to wait for a session that is not running: `peers` does not hold it. Nothing is queued, stored or redelivered, and a message reaches only a session that is running when it is sent (see [known limitations]({{< relref "/docs/limitations" >}})).
