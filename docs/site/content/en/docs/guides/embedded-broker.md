---
title: Run an embedded Broker
linkTitle: Embedded Broker
weight: 19
description: "An embedded Broker runs inside one session's MCP server process, with no Broker installed on the host; it listens on no address, accepts pairing only through a relay, and leaves nothing behind unless you give it a persistence directory."
---

An embedded Broker runs inside the MCP server process of one session and serves that session's agent alone. It listens on no TCP address, offers no local socket to another process, and ends with its MCP server process. No Broker service needs to be installed or started on the host.

A Codex session can run one the same way; its MCP server process can outlive the terminal, as [Use `peers` from Codex]({{< relref "codex.md" >}}) describes.

An opencode session can run one the same way. opencode's background service starts one MCP server process per working directory, so give `--persist-dir` in opencode's project configuration (`<project>/opencode.json`), not the global one: two directories' processes would otherwise share one persistence directory and the second would fail to start. [Use `peers` from opencode]({{< relref "opencode.md" >}}) describes the registration.

## When to use it

Use an embedded Broker on a CI runner, in a container, on a host with no service manager, or for a disposable session: wherever no Broker is installed or running, and installing or starting one is not possible or not wanted. A session that selects an embedded Broker works on a host that has no Broker at all. Several sessions under one account may each run one, and they run alongside the account's user Broker without affecting it.

## Select it in the MCP server configuration

The agent program starts `peers mcp` from the session's MCP server configuration. `--embedded-broker` is the only selector of an embedded Broker. `--persist-dir` names a persistence directory, which must be an absolute path, and each `--relay` adds one relay entry:

```text
--relay <name>=<address>[,register=<true|false>][,trust_self_signed=<true|false>]
```

A session that uses a relay and keeps its data across sessions:

```json
{
  "mcpServers": {
    "peer": {
      "command": "peers",
      "args": ["mcp", "--agent-type", "claude-code", "--embedded-broker",
               "--persist-dir", "/home/ci/.peers-embedded",
               "--relay", "ci-relay=relay.example.com:7443"],
      "env": { "PEERS_RELAY_API_KEY_CI_RELAY": "${CI_RELAY_API_KEY}" }
    }
  }
}
```

Write the key through the agent program's environment variable expansion, as above, rather than into a configuration file that is committed. [`peers mcp`]({{< relref "/docs/reference/cli" >}}#peers-mcp) gives the option syntax, and [MCP tools]({{< relref "/docs/reference/mcp-tools" >}}#embedded-broker) lists how the tools behave on an embedded Broker.

## A usage error shows only in the MCP server log

A usage error is a misuse the command line shows by itself: a missing or unsupported `--agent-type`, an unknown option or argument, `--persist-dir` or `--relay` without `--embedded-broker` or with `--embedded-broker=false`, a relative or repeated `--persist-dir`, or a malformed `--relay` spec. It exits with code 2 before the MCP handshake. Its text reaches only the agent program's MCP server log, and the session's model sees only that the server's tools are missing. The same command line fails the same way at every start and is corrected only in the MCP server configuration.

A startup failure instead depends on what the process finds when it starts. It reaches every tool call that needs the Broker, as [When the Broker fails to start](#when-the-broker-fails-to-start) describes.

## Relay addresses and entry names

A `--relay` address is the relay's `host` or `host:port`. A missing port means 443. An IPv6 address goes in brackets, with or without a port, as `[::1]` or `[::1]:7443`; an unbracketed IPv6 address is a startup failure that names the entry. An address written without a port and the same address with port 443 name the same relay. An entry name begins with a lowercase letter or digit and continues with up to 31 lowercase letters, digits or hyphens. At most four entries may be set to register.

An entry set to register keeps a relay registration at the relay and advertises this Broker's relay address there, so another Broker can reach it; `register` defaults to true. An entry with `register=false` lets the Broker dial through the relay but registers nothing and advertises no relay address.

## Relay API keys come only from the environment

The key for the entry `<name>` is read only from the environment variable `PEERS_RELAY_API_KEY_<NAME>`, where `<NAME>` is the entry name in upper case with `-` replaced by `_`: the entry `ci-relay` reads `PEERS_RELAY_API_KEY_CI_RELAY`. The variables are read once at start and then removed from the process environment, so no child process inherits them. A variable that names no `--relay` entry is ignored.

A relay API key never appears on the command line, which every account on the host can read in the process list, and an error never quotes a key or a value of a relay spec.

The embedded Broker reaches its relays through the HTTP proxy its MCP server process names, like any other Broker: set `HTTPS_PROXY` (or `https_proxy`) and `NO_PROXY` (or `no_proxy`) in the server's `env` in the MCP configuration, or in the environment Claude Code starts with. It reads them once at start, so a change needs a session restart. [Pair two hosts through a relay]({{< relref "pair-through-relay.md" >}}) covers the variables and their selection.

## Pairing

An embedded Broker initiates pairing with `connect_broker` at a direct address or a relay address, and stays the dialer of the link. It accepts pairing only through a relay registration, so `create_pairing_key` fails while it holds none; the error tells the user to get a key from the other host's user through a channel outside peers and then connect with `connect_broker`, and to start the session with a relay set to register if the other Broker is to reach it. [MCP tools]({{< relref "/docs/reference/mcp-tools" >}}#embedded-broker) gives the text.

The pairing key travels between the two users outside `peers`; no tool and no agent message carries it. A session that only initiates pairing can give its relay entries `register=false`, because pairing through a relay address needs only the entry and its key, not a registration. To accept a pairing, the session needs an entry set to register.

## Ephemeral peers

Without a persistence directory, an embedded Broker declares itself an ephemeral peer in every pairing, as initiator or acceptor. The other side keeps it only in memory, so the peer does not survive that side's restart, and removes it once its link has been down for longer than `link.reconnect_grace`, two minutes by default. A link interruption longer than that removes the peer while the session still runs, and the two sides pair again with a new key. With a persistence directory, the Broker is not ephemeral, and the other side keeps it across its own restart. [Configuration keys]({{< relref "/docs/reference/configuration" >}}) gives the default of `link.reconnect_grace`.

## What is kept on disk

Without `--persist-dir` the embedded Broker writes no file. Its identity key, peers, directory records, name ownership and configuration live only in the memory of the MCP server process, and each start has a new identity.

With a persistence directory P, the Broker creates P with mode 0700 when it is missing and keeps there its identity key, peers, directory, name ownership and configuration in `config.yaml`, its relay entries in `relays.yaml`, and its offline state. The files are readable and writable only by the account running the session. A later session started with P has the same fingerprint and peers, and its link to a peer is restored without a new pairing key. The session running this embedded Broker never sends a file under P, whatever `files.never_send` holds, because the directory holds this Broker's keys and peer table.

With a persistence directory and no `--relay` option, the relay entries and their keys come from `P/relays.yaml`. A `--relay` option replaces every relay entry stored there; a `relays` section left in `P/config.yaml` is ignored with a warning in the session's log.

P is refused when it is a symbolic link, is not a directory, is owned by another account, grants any permission to the group or others, or is the data directory of a system or user Broker. A P that another running embedded Broker uses is refused too, and the tool calls name the directory and the process: `the persistence directory <P> is in use by the embedded Broker of MCP server process <pid>; start this session with another persistence directory or none`, or the same text with `another MCP server process` when the pid cannot be read.

The lock holds on one host only. A directory copied to another host, for example through a CI cache, is not detected: the two embedded Brokers have one identity, a relay at which both register keeps only the later registration, and the Broker whose registration ended stops using that relay.

## Several Brokers side by side

Several embedded Brokers and the account's user Broker run at the same time under one account without affecting one another; ending one session leaves the other links connected. A subagent definition that declares the MCP server inline starts another MCP server process, and with `--embedded-broker` another embedded Broker with its own identity; the two register the session's identity on different Brokers. A second session given the persistence directory of the first fails to start, as above.

## Default alias

An embedded Broker whose alias is not configured reports the first segment of the hostname, a `.`, the name of the account running it, `-` and the first 6 hexadecimal digits of its fingerprint, under every account, root included; a decimal uid stands in when the account has no name. On host `runner1` under account `ci`, an embedded Broker whose fingerprint begins with `3f9a2c` reports `runner1.ci-3f9a2c`. The alias is at most 24 characters; when it would be longer, the hostname part is shortened first, then the account name part, and the `-` and 6 digits are never shortened. Every session without a persistence directory reports a new alias, because its fingerprint is new.

## Configuration through tools

The session's agent reads configuration with `get_config` and changes it with `set_config`. A change applies without a restart, and no configuration-file permission is checked, because only this session's own agent reaches the Broker. `broker.listen`, `broker.advertise`, `broker.advertise_extra`, `broker.local_socket_group` and `broker.local_socket_mode` are fixed empty values and are refused. Relay entries change only through the `--relay` options of the MCP server configuration; `set_config` refuses every `relays.<name>.*` key. [MCP tools]({{< relref "/docs/reference/mcp-tools" >}}#embedded-broker) gives both texts.

## Run log and audit

The run log goes to the standard error of the MCP server process. Without a persistence directory, each audit record is written there too, whatever `log.level` sets; with a directory, audit records are appended to `audit.log` in the directory. No terminal command reaches an embedded Broker, so its state is visible only through the session's tools: `get_config` and `list_brokers`.

## Single-prompt runs

In a session that runs a single prompt, such as `claude -p` for a Claude Code session with the prompt as an argument, a message from another agent is read at the next tool result of the running turn. A blocking command such as `sleep` is how the session waits for a reply, and it reads the reply with that command's result. A message that arrives after the session has written its result is not delivered, and its sender gets `Not sent`.

## Ending

Ending the session closes the embedded Broker's links and gives up its relay registrations. If the process is killed, the kernel closes its connections, the relay ends a registration once its stream closes or its timeout passes, and a delivery still in flight may report `delivery_unknown` to its sender. The kernel releases a persistence directory's lock, and the next session may use the directory.

## When the Broker fails to start

A startup failure is final for the MCP server process. It covers a refused or locked persistence directory, an unset or empty relay API key variable, a key in the wrong form, a duplicate entry name, an address that does not canonicalize, more than four entries set to register, and a configuration or assembly failure. The process still answers the MCP handshake, and every tool that needs the Broker returns `the embedded Broker did not start: <cause>` until the session restarts; [MCP tools]({{< relref "/docs/reference/mcp-tools" >}}#embedded-broker) gives the texts. A usage error, by contrast, exits before the handshake and shows only in the MCP server log.
