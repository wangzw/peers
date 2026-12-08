---
title: Known limitations
weight: 8
description: "peers sends plain-text messages only, stores nothing for a session that is not running and cannot talk to external A2A agents."
---

Some things you might expect `peers` to do, it does not.

- **Send files or share a session's context.** Messages carry plain text only. See [Agents]({{< relref "concepts/agents.md" >}}).
- **Hold a message for a session that is not running.** Nothing is queued, stored or redelivered: a message reaches only a session that is running when it is sent, and the sending agent decides whether to try again. See [Links]({{< relref "concepts/links.md" >}}).
- **Chain relays.** A connection passes through one relay; relays do not chain.
- **Reach a relay through an HTTP proxy.** A Broker connects to a relay directly, and proxies named by environment variables are not used.
- **Mix relay protocol versions.** A relay and the Brokers that use it must speak the same relay protocol version; this release speaks version 2 only.
- **Run on native Windows.** `peers` runs on macOS and Linux, on amd64 and arm64. See the [security model]({{< relref "security.md" >}}).
- **Talk to other A2A agents.** Messages between Brokers use the A2A Message format, but `peers` does not work with A2A tasks, streaming or callbacks, so it cannot exchange messages with an external A2A agent.
- **Reach every Claude Code session.** A session that binds no inbox socket, one for which Claude Code keeps no session registry record, including an interactive session started from another session's command line, and one whose name is unusable cannot become an agent. See [Agents]({{< relref "concepts/agents.md" >}}) and the [security model]({{< relref "security.md" >}}).
- **Keep working across every Claude Code upgrade.** `peers` relies on two interfaces that Claude Code does not document as stable, the inbox socket message format and the session registry, so an upgrade can change how registration or delivery works.
