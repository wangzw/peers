---
title: Known limitations
weight: 8
description: "peers sends plain-text messages only, stores nothing for a session that is not running, cannot talk to external A2A agents and serves one session with an embedded Broker."
---

Some things you might expect `peers` to do, it does not.

- **Send files or share a session's context.** Messages carry plain text only. See [Agents]({{< relref "concepts/agents.md" >}}).
- **Hold a message for a session that is not running.** Nothing is queued, stored or redelivered: a message reaches only a session that is running when it is sent, and the sending agent decides whether to try again. See [Links]({{< relref "concepts/links.md" >}}).
- **Connect to an embedded Broker directly, or share one.** An embedded Broker listens on no TCP address, offers no local socket, and serves only the session that runs it. It initiates pairing at a direct or relay address and accepts pairing only through a relay at which it holds a registration. See [Run an embedded Broker]({{< relref "guides/embedded-broker.md" >}}).
- **Keep an ephemeral peer's pairing beyond its link.** A peer that declared itself ephemeral is kept only in memory by the side that paired with it and is removed once its link has been down for longer than `link.reconnect_grace`, two minutes by default. An embedded Broker without a persistence directory declares itself ephemeral in every pairing, so a restart of the other side or a link interruption longer than the grace needs a new pairing key.
- **Detect a persistence directory copied to another host.** The lock that keeps two embedded Brokers off one persistence directory holds on one host only, so a directory copied elsewhere, such as through a CI cache, is not detected: the two embedded Brokers share one identity, and a relay at which both register keeps only the later registration.
- **Chain relays.** A connection passes through one relay; relays do not chain.
- **Reach a relay through an HTTP proxy.** A Broker connects to a relay directly, and proxies named by environment variables are not used.
- **Mix relay protocol versions.** A relay and the Brokers that use it must speak the same relay protocol version; this release speaks version 2 only.
- **Run on native Windows.** `peers` runs on macOS and Linux, on amd64 and arm64. See the [security model]({{< relref "security.md" >}}).
- **Talk to other A2A agents.** Messages between Brokers use the A2A Message format, but `peers` does not work with A2A tasks, streaming or callbacks, so it cannot exchange messages with an external A2A agent.
- **Reach every Claude Code session.** A session that binds no inbox socket, one for which Claude Code keeps no session registry record, including an interactive session started from another session's command line, and one whose name is unusable cannot become an agent. See [Agents]({{< relref "concepts/agents.md" >}}) and the [security model]({{< relref "security.md" >}}).
- **Keep working across every Claude Code upgrade.** `peers` relies on two interfaces that Claude Code does not document as stable, the inbox socket message format and the session registry, so an upgrade can change how registration or delivery works.
