---
title: Pairing
weight: 4
description: "Pairing lets two Brokers establish trust with a one-time key; each side then recognizes the other by its public-key fingerprint, with no certificate authority."
---

Pairing is how two Brokers establish trust. The accepting side creates a one-time pairing key, and the initiating side uses it to connect; after a successful handshake each Broker saves the other's identity and recognizes it by its public-key fingerprint. No certificate authority is involved, and the trust is built one pair at a time.

## Pairing keys

The accepting side creates a one-time pairing key by saying “Create a pairing key.” (the model calls `create_pairing_key`), or with `peers key create`. It is valid for 10 minutes unless its creator chooses another validity, up to 24 hours, with the `expires_in` parameter or `--expires-in`, and it stops working after one successful pairing whatever its validity. The result also gives a paste-ready connect prompt that names the key and this Broker's addresses. The user passes the prompt, or the key and an address, to the other host's user through a channel outside `peers`; the address is not secret and can travel separately. Do not let an agent forward the key or the prompt; [the security model]({{< relref "/docs/security" >}}#pairing-and-fingerprints) explains why.

A Broker can also use a pre-provisioned static key written into its configuration file by the user or administrator. The key can be used for any number of pairings and does not expire. `peers` never generates it; the configuration file that `peers service install` generates includes a comment showing how to generate one, for example with `openssl rand -hex 32`.

An embedded Broker accepts only one-time pairing keys: it holds no pre-provisioned static key, and `set_config` refuses that key. It can still initiate pairing with either kind of key the other side holds.

The initiating side says “Connect to the Broker at `<address>` with the key `<key>`.” (the model calls `connect_broker`), or runs `peers broker connect <address> --key <key>`, with the other Broker's address and the key. The address is written `host:port`, `hostname(host:port)`, `relay://<relay host:port>/<rendezvous id>`, or `hostname(relay://…)`; the parenthesized forms are how `create_pairing_key` and the output of `peers key create` show it, and a Broker reachable only through [a relay]({{< relref "/docs/concepts/relay" >}}) shows the relay form. A wrong, expired or already used key makes the pairing fail, and neither side saves the other's identity. The pairing also fails when too many requests arrive too quickly, or when the two Brokers speak different link protocol versions; [Pair two hosts]({{< relref "/docs/guides/pair-hosts" >}}) describes both.

## After pairing

The two Brokers are now peers. Each Broker shows the other under the alias that Broker reports for itself. Aliases need not be unique: this Broker's own alias, another peer's alias and the aliases of several peers may all be equal, and pairing never asks for a local alias. The new peer appears under the alias it reports.

When a peer changes its alias, this Broker shows it, and the display addresses of its agents, under the new alias as soon as its peers hear it, even when the new alias equals this Broker's or another peer's. A unique address carries the peer's fingerprint, so it keeps naming one Broker when an alias does not. To stop trusting a peer, unpair it: `disconnect_broker` and `peers broker disconnect` take the peer's alias when no other peer reports it, or 8 or more hexadecimal digits of its fingerprint in either letter case. When several peers report the alias, the call refuses and lists each candidate as `<alias> (<fingerprint>)`, and none is unpaired.

## Pairing survives a restart

Pairing survives a restart of either Broker, and re-establishing a link after a network failure needs no pairing key. The exception is an ephemeral peer: the other side keeps it only in memory, so it is gone after that side restarts, and the two sides pair again with a new key.

## Ephemeral peers

An embedded Broker without a persistence directory has a new identity each time it starts, so a pairing with it lasts only for its session. It declares itself an ephemeral peer in every pairing, as initiator or acceptor. The other side keeps an ephemeral peer only in memory: it does not survive that side's restart, and it is removed once its link has been down for longer than `link.reconnect_grace`, two minutes by default. Both listings mark it: the `EPHEMERAL` column of [`peers broker list`]({{< relref "/docs/reference/cli" >}}#peers-broker-list) and the `ephemeral` field of [`list_brokers`]({{< relref "/docs/reference/mcp-tools" >}}#brokers) say `yes` and `true` for an ephemeral peer and `no` and `false` for every other peer. An embedded Broker with a persistence directory is an ordinary peer: the other side keeps it across a restart like any long-lived Broker. [Run an embedded Broker]({{< relref "/docs/guides/embedded-broker" >}}) covers the persistence directory.

See [Broker]({{< relref "/docs/concepts/broker" >}}) for the alias and fingerprint, [Links]({{< relref "/docs/concepts/links" >}}) for the connection that pairing allows, [Pair two hosts]({{< relref "/docs/guides/pair-hosts" >}}) for the pairing steps, and [MCP tools]({{< relref "/docs/reference/mcp-tools" >}}) and [Configuration keys]({{< relref "/docs/reference/configuration" >}}) for `connect_broker` and the static key.
