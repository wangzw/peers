---
title: Claude Code Remote Control and peers
linkTitle: Remote Control
weight: 8
faq: true
description: "What Claude Code Remote Control is, how to start it, and why peers is not a remote terminal but lets sessions on different machines exchange tasks."
---

Claude Code Remote Control is one way to operate a Claude Code session from somewhere other than its terminal. `peers` is not a remote terminal: it carries messages between sessions on different machines, and a session acts on the messages it receives. This page covers what Remote Control is and when to use it, and what `peers` does instead.

## What is Claude Code Remote Control?

[Remote Control](https://code.claude.com/docs/en/remote-control) connects claude.ai/code or the Claude app for iOS and Android to a Claude Code session running on your machine. The session runs on your machine and interacts with your local filesystem; the web and mobile interfaces are a window into that local session. Your computer has to stay on, and the `claude` process has to keep running, for the session to stay reachable.

## How do I start Remote Control?

In your project directory, run:

```sh
claude remote-control
```

`claude rc` is an alias for that command. [Remote Control](https://code.claude.com/docs/en/remote-control) also starts from `claude --remote-control`, or from `/remote-control` inside a session.

## What does Remote Control need?

[Remote Control](https://code.claude.com/docs/en/remote-control) is available on Pro, Max, Ultra, Team and Enterprise plans, with a claude.ai sign-in; API keys are not supported, and on Team and Enterprise an Owner must first turn it on. It is not available on Amazon Bedrock, Google Cloud's Agent Platform or Microsoft Foundry, or when `ANTHROPIC_BASE_URL` points at a host other than `api.anthropic.com`, such as an LLM gateway or proxy; organizations with Zero Data Retention enabled, or with the HIPAA configuration applied, cannot enable it.

## What passes through Anthropic's servers?

Your local Claude Code session makes outbound HTTPS requests only and never opens inbound ports, [Remote Control](https://code.claude.com/docs/en/remote-control) says; it registers with the Anthropic API and polls for work, and all traffic travels through the Anthropic API over TLS. While Remote Control is connected, the session transcript, including your messages, Claude's responses and tool activity, is stored on Anthropic servers.

## Does Remote Control let my sessions message each other across machines?

Claude Code's built-in [cross-session messaging](https://code.claude.com/docs/en/cross-session-messaging) reaches your own other sessions. On macOS and Linux it uses a per-session socket, and on native Windows a per-session named pipe, and it never passes through Anthropic's servers; a session on another of your machines is reached through Anthropic's servers, arriving over that machine's Remote Control connection. Messages are plain text, only between your own sessions, and a message from another session never counts as your consent, so it cannot approve a permission prompt on your behalf.

## Is `peers` a remote control for Claude Code?

No. `peers` gives you no remote terminal: it shows no other session's screen and cannot approve its prompts from afar. What it does is let you drive a session on another machine by messages. A Codex session takes the message as user input and starts a turn with it, and an opencode session takes it as input the user did not type; a Claude Code session starts working on it without the user typing it, unless its inbound policy holds or refuses it. Each acts on the message under its own program's permission settings. You can send such a message from another session, or from a terminal with `peers chat` (see [Message agents from a terminal]({{< relref "/docs/guides/chat" >}})). The messages pass between the two hosts' Brokers, not through Anthropic's servers. See [Compared with other options]({{< relref "/docs/compare" >}}), [Hand a task to an agent on another machine]({{< relref "/docs/guides/cross-host-handoff" >}}) and the [security model]({{< relref "/docs/security" >}}).

## Can I control a Codex session from another machine?

Yes, in the same sense: by sending it a message that it takes as user input. Register `peers` in Codex with `codex mcp add peer -- peers mcp --agent-type codex`, pair the two hosts, and put both agents in a shared topic. A Codex session registers on its first call of any of the `peers` tools, so ask it to list the agents once. A message then reaches it as a user message without the user typing it: at once when the session is idle, and at the end of the running turn when it is busy. Codex acts on the message under its own permission settings, and its agent reports no status, so it is always listed as idle. See [Use `peers` from Codex]({{< relref "/docs/guides/codex" >}}).

## When should I use Remote Control, and when `peers`?

Use [Remote Control](https://code.claude.com/docs/en/remote-control) when you want to operate a Claude Code session from claude.ai/code or a phone and you meet its requirements. Use `peers` when sessions on different machines should exchange tasks: it reaches Claude Code, Codex and opencode sessions, including sessions on hosts that belong to other people, through paired Brokers rather than Anthropic's servers. They solve different problems: Remote Control lets you see and drive a session on your machine from another device, and `peers` carries messages between sessions. To run Claude Code on a remote server and let it exchange tasks with a laptop, see [Use Claude Code on a remote server with your laptop]({{< relref "/docs/guides/claude-code-remote-server" >}}).

Checked on 2026-12-12.
