---
title: Known limitations
weight: 9
description: "peers sends plain-text messages only, queues nothing for a session that is not running, cannot talk to external A2A agents and relies on interfaces of the agent programs that they may change."
---

Some things you might expect `peers` to do, it does not.

- **Send files or share a session's context.** Messages carry plain text only. See [Agents]({{< relref "concepts/agents.md" >}}).
- **Hold a message for a session that is not running.** `peers` queues nothing: a message reaches only a session that is running when it is sent, and the sending agent decides whether to try again. See [Links]({{< relref "concepts/links.md" >}}).
- **Run on native Windows.** `peers` runs on macOS and Linux, on amd64 and arm64. See the [security model]({{< relref "security.md" >}}).
- **Use the Python SDK on any platform.** The Python SDK runs only on Linux and macOS, needs CPython 3.11 or later, and offers only an asyncio API. See [Write a Python program with the peers SDK]({{< relref "guides/python-sdk.md" >}}).
- **Install the TypeScript SDK from npm.** The TypeScript SDK is not published to npm yet; a later release will publish it. Once it ships, it runs only on Node.js 22 or later, on Linux and macOS, on x64 and arm64, and against glibc 2.35 or later on Linux, and supports no other JavaScript runtime. See [Write a TypeScript program with the peers SDK]({{< relref "guides/typescript-sdk.md" >}}).
- **Talk to other A2A agents.** `peers` implements no A2A endpoint, so it cannot exchange messages with an external A2A agent; it supports none of A2A's tasks, streaming or push notifications.
- **Chain relays.** A connection passes through one relay; relays do not chain.
- **Set a relay user's traffic quota.** A per-user traffic quota is designed but not enforced: the relay refuses a configuration that sets `limits.quota` or `limits.quota_period`, also under `user_limits.<user>`, and `QUOTA` reads `-` in `peers-relay user list`. See [Run a relay]({{< relref "guides/run-relay.md" >}}).
- **Keep working across an update of Claude Code, Codex or opencode.** `peers` relies on interfaces of Claude Code, Codex and opencode that those programs do not promise to keep, so an update of one of them can stop delivery until `peers` follows.
- **Reach every session.** A session can be reached only once it is registered: a Codex or opencode session registers on its first call of a `peers` tool, and some Claude Code sessions cannot be reached at all, one that binds no inbox socket or one for which Claude Code keeps no session registry record; an opencode session served by a private server cannot be reached either. See [Agents]({{< relref "concepts/agents.md" >}}) and the [security model]({{< relref "security.md" >}}).
- **Get a status from a Codex or opencode agent.** A Codex or opencode agent reports no status and is always listed as idle, even while it works.
- **End a Codex or opencode agent at once.** Quitting Codex or closing an opencode terminal does not end its agent: it stays registered until its MCP server exits. See [Use `peers` from Codex]({{< relref "guides/codex.md" >}}) and [Use `peers` from opencode]({{< relref "guides/opencode.md" >}}).
