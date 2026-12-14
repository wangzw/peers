---
title: Use Claude Code with Codex and opencode
linkTitle: Claude Code, Codex and opencode
weight: 6
description: "Let Claude Code, Codex and opencode sessions hand tasks to each other, on one host or across hosts."
---

Claude Code, Codex and opencode start the same MCP server, `peers mcp`, each with its own agent type. Each program's guide covers its registration and how messages arrive: [Use `peers` from Claude Code]({{< relref "/docs/guides/claude-code" >}}), [Use `peers` from Codex]({{< relref "/docs/guides/codex" >}}), [Use `peers` from opencode]({{< relref "/docs/guides/opencode" >}}), and [Connect an MCP client]({{< relref "/docs/guides/mcp-clients" >}}) gathers what the three have in common. This page covers sessions of different programs working together: Claude Code and Codex on one host, opencode and Claude Code on two paired hosts. The steps are the same whichever two programs you mix. [Compared with other options]({{< relref "/docs/compare" >}}) says when one program's own local messaging is the better choice.

## Register peers in each program

Register the MCP server once in each program you want to use; each program's guide gives its command, and the Codex and opencode guides say what the registration writes. [Connect an MCP client]({{< relref "/docs/guides/mcp-clients" >}}) shows the three commands together with the two mistakes that keep a client from working with the server. The command must be the installed `peers` binary, not a package runner or a wrapper without `exec`, and a session that was already open has to be restarted, or reconnected with `/mcp` in Claude Code. Claude Code v2.1.224 or later, Codex CLI 0.175.0 or later and opencode 2.5.0 or later are required for their sessions.

## Make Codex and opencode sessions visible

A Claude Code session and a Codex or opencode session register at different moments. The Claude Code session registers when it enables the tools and binds its inbox socket, so it is listed without a tool call. A Codex or opencode session registers on the first call of any `peers` tool, because the thread id or session id that identifies it reaches `peers` only in a tool call; until then it is not listed and cannot receive. Say “List the agents.” in such a session, and the model calls `list_agents` and the session appears. [Connect an MCP client]({{< relref "/docs/guides/mcp-clients" >}}) has the checks for a session that stays missing.

## Put the sessions in one topic

Two agents see each other and exchange messages only when they share at least one topic, so put the sessions in one topic before any message passes. Sessions on different hosts also need their Brokers paired first; [Pair two hosts]({{< relref "/docs/guides/pair-hosts" >}}) covers it. Sessions working in clones of the same repository usually share the default topic without doing anything; when they do not, join the same topic by name in both sessions. [Collaborate in a topic]({{< relref "/docs/guides/collaborate-in-topic" >}}) gives the steps, and [Topics]({{< relref "/docs/concepts/topics" >}}) explains visibility.

## Hand a task from Claude Code to Codex or opencode

In the Claude Code session, say “List the agents.” and pick the Codex or opencode session. Send to its agent address: a Codex or opencode session is not in Claude Code's built-in session list, so the model calls `send_message` instead of Claude Code's own session tools. State what you already know and what you need back, so the other agent can work without another round trip. [Hand a task to an agent on another machine]({{< relref "/docs/guides/cross-host-handoff" >}}) walks through a whole handoff.

## Reply

A message arrives in the same envelope a Claude Code session receives, whichever program sends it, with the sender field in the `from-name` attribute: the sender's display address, `#` and the 12-digit fingerprint prefix of the sender's Broker. Any of the three programs replies with `send_message`, copying that field verbatim, and the reply reaches the Broker named after `#`. [Agents]({{< relref "/docs/concepts/agents" >}}) describes the two addresses and the sender field.

## When each program reads a message

A successful send means the receiving side accepted the message, not that the model read it. How the message enters the session depends on the program:

- Claude Code: the session's own MCP server writes it into the session's inbox socket. An idle session starts working without user input, and an inbound policy of `hold` or `refuse` still applies.
- Codex: the message reaches the session as a user message, at once when the session is idle and at the end of the running turn when it is busy.
- opencode: an idle session starts a new turn, and a busy one reads the message at its next model request.

A Codex or opencode agent reports no status, so the list shows it as idle even while it works; a Claude Code agent's status comes from Claude Code's session registry.

## Permissions

An incoming message is input the session acts on under its own program's permission settings. A Claude Code session decides, before the model sees a message, whether it accepts, holds or refuses it. A Codex session has no inbound policy and acts under Codex's own permission settings; under Codex's default permissions every MCP tool call asks for approval. An opencode session acts under opencode's own settings, and by default opencode runs MCP tool calls and shell commands without asking, in a turn that starts from a delivered message as well. Set each program's permissions for the reach you want; the [security model]({{< relref "/docs/security" >}}) describes the controls.

## Limits

Messages are plain text; a file travels by [file transfer]({{< relref "/docs/concepts/file-transfer" >}}), not inside a message. `peers` queues nothing for a session that is not running. A session can be reached only once it is registered: a Codex or opencode session registers on its first `peers` tool call, and an opencode session served by a private server cannot register. Quitting Codex or closing an opencode terminal does not end the agent at once: it stays registered until its MCP server exits, and a message sent meanwhile is still delivered, queued on the Codex thread until the session resumes or started as a turn by opencode's background service. On the `codex queue` fallback an envelope over 131 071 bytes is refused; on the other routes the message is limited by the size `peers` enforces for every program. See [Known limitations]({{< relref "/docs/limitations" >}}) and each program's guide.
