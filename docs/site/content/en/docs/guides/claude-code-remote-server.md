---
title: Use Claude Code on a remote server with your laptop
linkTitle: Remote server
weight: 11
faq: true
description: "Run Claude Code on a remote Linux server over SSH, and let it exchange tasks with an agent on your laptop through peers, directly over a VPN or through a relay."
---

`peers` does not make Claude Code remote. You run Claude Code on the server as you would otherwise, and the work happens on the server's files. What `peers` adds is a way for a session on your laptop to hand tasks to the server session and receive the results over the link between the two hosts. This page is about that setup: Claude Code over SSH on a Linux development server, reached over a VPN that is not always up, and a second Claude Code session on the laptop.

It is also not a remote terminal: `peers` gives you no shell on the server and runs no command for you on the other host. For how it differs from Remote Control and Claude Code's built-in cross-session messaging, see [Comparison]({{< relref "/docs/compare" >}}).

## How do I run Claude Code on a remote server?

Two ways in Claude Code's documentation fit this setup. The desktop app's SSH sessions run Claude Code on the remote machine and install it there the first time you connect; the remote machine must be x86_64 or arm64, have glibc 2.17 or later or musl, run an SSH server with SFTP, have a working shell, and have about 1 GB of space under `~/.claude/remote/` that is not mounted `noexec`, as [SSH sessions](https://code.claude.com/docs/en/desktop) describes. Or run `claude` in a terminal on the server; [Where to run Claude Code](https://code.claude.com/docs/en/platforms) lists the CLI as the choice for remote servers.

On a headless server, sign in through the separate login URL that the terminal shows above its paste prompt, as [troubleshooting installation](https://code.claude.com/docs/en/troubleshoot-install) describes. In the desktop app's SSH sessions, Claude Code does not read variables exported in the shell profile; for that setup, put proxy and CA certificate variables in `env` of `~/.claude/settings.json` on the server, as [SSH sessions](https://code.claude.com/docs/en/desktop) says.

## What does peers add?

One Broker on each host. Pair the two Brokers once and put both sessions in one topic, and then a session on either host sends a task to an agent on the other with `send_message`, and the answer comes back the same way. An agent is visible only when it shares a topic with you and your Broker holds its Broker as connected or reconnecting. Sessions whose workspaces share a git origin join the same default topic at registration, so two clones of one repository need no extra step. [Collaborate in a topic]({{< relref "collaborate-in-topic.md" >}}) shows how to put two sessions in one topic when their workspaces do not share a default topic.

Each session runs its own Claude Code, with its own files, tools and permission settings, so the laptop session needs no shell on the server. [Use peers from Claude Code]({{< relref "claude-code.md" >}}) registers the MCP server, and [Hand a task to an agent on another machine]({{< relref "cross-host-handoff.md" >}}) walks through one handoff.

On a server, keep the Broker running with the system-level service, or enable lingering first with `loginctl enable-linger`, which may need an administrator: a user-level service on systemd stops when the account's last session ends, and on a server reached only over SSH that is every logout. [Run the Broker as a service]({{< relref "run-as-service.md" >}}) describes both.

## How do I advertise the server's VPN address?

By default a Broker advertises only the address of each default route's interface, plus the addresses you add. Check the addresses that `peers key create` shows: if the address your laptop uses to reach the server over the VPN is not among them, add it under `broker.advertise_extra` in the server Broker's configuration file:

```yaml
broker:
  advertise_extra: [vpn.example.com]
```

Each item is `host` or `host:port`; an item without a port uses the port in `broker.advertise` when it has one, otherwise the listen port. Create the key after the change, because the connect prompt names the addresses the server advertises at that moment. If the two Brokers are already paired, the server sends its new advertised address list to the dialer over the link while the link is up. [Configuration keys]({{< relref "/docs/reference/configuration" >}}) documents the key.

## Which host should create the pairing key?

The server. Pairing has two roles: the side that creates the key is the acceptor, which does not redial after a drop and waits for the other side, and the side that pastes the connect prompt is the dialer, which opens and reopens the link, as [Links]({{< relref "/docs/concepts/links" >}}) describes. If the acceptor's address changes while the link is down and the dialer has not learned the new one, the link comes back only when the acceptor's Broker restarts and reaches the dialer, when its user runs `peers broker connect <broker>`, or when the dialer's user adds a fresh card from the acceptor; otherwise the two hosts must pair again. A laptop's address changes as it moves between networks; the server's VPN address stays the same. So make the laptop the dialer: create the key on the server and connect from the laptop.

On the server, say “Create a pairing key.” or run:

```sh
peers key create
```

On the laptop, paste the connect prompt into a session, or run the `peers broker connect` command it contains:

```sh
peers broker connect <address> --key <key>
```

[Pair two hosts]({{< relref "pair-hosts.md" >}}) gives both sides, the key's lifetime and the other options.

## How do I keep messaging when the VPN is down?

Both hosts use one [relay]({{< relref "/docs/concepts/relay" >}}) that both can reach. It carries the encrypted bytes of the link and cannot read them. The server holds a relay registration there, and both Brokers hold a relay API key for it, so the laptop can dial the server's relay address while the VPN is down. When the VPN is up, the same two Brokers link directly; the relay is only the path that survives the outage. Run the relay yourself or use one you trust, as [Run a relay]({{< relref "run-relay.md" >}}) describes, and [Pair two hosts through a relay]({{< relref "pair-through-relay.md" >}}) covers the relay entries, the key and the registration.

## What happens to messages when the VPN drops?

The dialer redials without a key, for up to `link.redial_for` (10 minutes by default). For `link.reconnect_grace` (2 minutes by default) the peer is `reconnecting`: its agents stay listed and addressable, and a send waits for the link within `send.request_timeout` (20 seconds by default). Within `link.reconnect_grace` each round first tries the address the link last used, the relay address when the link was relayed; after that it tries the server's direct addresses first and then its relay address, so the link normally comes back through the relay and messages continue. If no link comes back, nothing is queued: after the grace period the peer is `unreachable`, its agents are no longer listed, and a send fails at once with `Not sent`. A send whose delivery request went out but got no definite answer reports `Delivery unknown`, and sending again may deliver a second copy. After `link.redial_for` the laptop stops redialing and lists the server as `stopped`; once the server is reachable again, run `peers broker connect <alias>` on the laptop or restart its Broker. When the laptop neither listens on an address the server can reach nor registers at a relay, the server cannot dial it when the server comes back; if the server may be down for longer, give the laptop a relay entry that registers and give the server a relay entry with a relay API key for the same relay, which need not register. [Links]({{< relref "/docs/concepts/links" >}}) covers the states and the send results.

## When does the link return to a direct connection?

While the link is relayed, the Broker that opened it tries the peer's direct addresses every `link.direct_probe_interval`, 5 minutes by default; `0` turns the probe off. When the VPN is back and a direct address passes, the link moves to the direct connection without user action; a probe that finds no reachable address changes nothing and the link stays relayed. Because the server advertises its VPN address, the probe can use it.

## How do I see whether the link is direct or relayed?

Run `peers broker list` on either host. The `PATH` column says `direct`, `relay <host:port>`, or `-` when no link is established, and `REACHABILITY` says whether the peer is `connected`, `reconnecting` or `unreachable`. In a session, `list_brokers` returns `link_path` `direct` or `relayed`, with `relay_address` for a relayed link. After a pairing whose link goes through the relay, `peers broker connect` says `Link established through relay <host:port>.` on its second line rather than `Link established, direct.` [CLI reference]({{< relref "/docs/reference/cli" >}}) lists the columns.
