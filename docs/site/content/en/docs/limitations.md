---
title: Known limitations
weight: 9
description: "peers sends plain-text messages and transfers one regular file per offer between two agents; it stores no message for later delivery: nothing is kept for a Claude Code session that is not running, while a Codex or opencode agent's own program holds a message only while its MCP server process lives; it cannot talk to external A2A agents and relies on interfaces of the agent programs that they may change."
---

Some things you might expect `peers` to do, it does not.

- **Share a session's context.** A message carries text and a file transfer carries one file; neither carries session history or context. See [Messages]({{< relref "concepts/messages.md" >}}).
- **Hold a message for a session that is not running.** `peers` stores no message for later delivery; the waiting is done by the agent program. A Claude Code session that is not running is not registered: a send to it returns `not_found`, and nothing is kept for it. A Codex or opencode agent stays registered after you quit Codex or close the opencode terminal, until its MCP server process ends (for Codex, when Codex's app-server daemon ends the session's MCP server process; for opencode, also when the background service ends). A message delivered meanwhile is queued on the Codex thread and reaches the model when the session is resumed, or starts a turn in opencode's background service that you see when you open the session again. Once that process or service ends, the agent is removed and nothing is kept for it. The sending agent decides whether to try again. See [Links]({{< relref "concepts/links.md" >}}).
- **Keep topics joined by hand when Claude Code moves a session to a background session.** A session Claude Code moved to a background session continues as a new agent in its default topics, so a topic joined by hand must be joined again.
- **Run on native Windows.** `peers` runs on macOS and Linux, on amd64 and arm64. See the [security model]({{< relref "security.md" >}}).
- **Talk to other A2A agents.** `peers` implements no A2A endpoint, so it cannot exchange messages with an external A2A agent; it supports none of A2A's tasks, streaming or push notifications.
- **Chain relays.** A connection passes through one relay; relays do not chain.
- **Keep working across an update of Claude Code, Codex or opencode.** `peers` relies on interfaces of Claude Code, Codex and opencode that those programs do not promise to keep, so an update of one of them can stop delivery until `peers` follows.
- **Get a status from a Codex or opencode agent.** A Codex or opencode agent reports no status and is always listed as idle, even while it works.
- **End a Codex or opencode agent at once.** Quitting Codex or closing an opencode terminal does not end its agent: it stays registered until its MCP server exits. See [Use `peers` from Codex]({{< relref "guides/codex.md" >}}) and [Use `peers` from opencode]({{< relref "guides/opencode.md" >}}).
