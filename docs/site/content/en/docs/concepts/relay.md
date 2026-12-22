---
title: Relay
weight: 7
description: "A relay is a separately deployed service that carries the encrypted bytes between two Brokers that cannot connect directly, such as when both hosts are behind NAT, without being able to read or alter them."
---

A relay is a separately deployed service that carries the bytes of a pairing, a link or a file-transfer connection between two Brokers that cannot connect directly. It is not a Broker: it serves Brokers only and hosts no agents. A connection passes through one relay, and relays do not chain.

## Who runs it

An administrator runs a relay on a host both Brokers can reach. A relay is a peers service of its own, independent of the Broker service and run by the `peers-relay` program, a symbolic link to the same binary as `peers` beside it, installed at the system level or the user level like the Broker service, with `peers-relay install` and the other `peers-relay` commands. It runs behind a gateway that terminates TLS, or with a self-signed certificate it generates itself, and it serves only when its configuration sets `relay.address`; without that address it runs, serves nothing and says what to set.

Relay users and relay API keys are managed on the relay host with `peers-relay user …` and `peers-relay key …`. A key is shown once when it is issued. Disabling a user or revoking a key ends its registrations and connections at once.

## The Broker side

A Broker lists its relays in the relay entries file `relays.yaml` beside its configuration file. An entry has an address and either a relay API key or the name of the environment variable that holds it (`api_key_env`); an entry has exactly one of the two. `peers relay add` and `change` set the key from a file or standard input, or the variable name with `--key-env`, and `peers relay list` shows which form an entry uses. Each entry also says whether to trust the relay's self-signed certificate and whether to register.

An embedded Broker is the exception: its relay entries come from the `--relay` options of its session's MCP server configuration or from its persistence directory `P/relays.yaml`, and each key comes only from the environment variable the entry names. For a `--relay` entry that variable is `PEERS_RELAY_API_KEY_<NAME>`, the entry name in upper case with `-` replaced by `_`; with a persistence directory, `--relay` options write the entries to `P/relays.yaml` with that `api_key_env` and never the key, and a stored entry can name another variable. A persistence directory stores no relay API key. `set_config` refuses every relay entry key and names the `--relay` option, so during a session the entries change only when the session restarts with different options; between sessions, while no session uses the directory, `peers relay add`, `change` and `remove` given `--dir` change them. [`peers mcp`]({{< relref "/docs/reference/cli" >}}#peers-mcp) gives the option syntax and [Run an embedded Broker]({{< relref "/docs/guides/embedded-broker" >}}) the details.

The rendezvous id is how a dialer names a Broker at a relay. It is computed from the relay's canonical address and the Broker's fingerprint, the SHA-256 of its identity public key, and written as 32 lowercase letters and digits. A Broker keeps the same rendezvous id at a relay across restarts and has a different one at each relay. Because the id is derived from the fingerprint, a dialer that holds only a relay address, for example from a pairing key, can check the certificate the other end presents through the relay: the rendezvous id computed from that certificate's fingerprint must equal the one in the address, so a relay cannot hand the connection to another Broker. A Broker set to register keeps a relay registration at the relay and advertises its relay address, `relay://<relay host:port>/<rendezvous id>`, to other Brokers. To dial through a relay, a Broker also needs an entry for that relay with a key, whether or not it registers there. Each configured relay is in one of four relay states, with a detail.

A Broker talks to the relay over HTTPS. It learns the relay's own (canonical) address and its relay user, keeps a registration stream open while registered, on which the relay announces dials, and each relayed connection is two WebSocket data connections over HTTPS, one from each Broker, which the relay joins. The HTTPS ends at a gateway in front of the relay or, for a relay without one, at the relay itself with its self-signed certificate. A relay can ask a Broker to wait, and the Broker waits at most 10 minutes. The Broker checks every value the relay sends before it shows or uses it.

## Connections

A dialer tries the peer's direct addresses first and uses a relay only when they fail; for `link.reconnect_grace` (2 minutes by default) after a link goes down, it first tries the address the link last used, so a relayed link comes back through its relay without first waiting on the direct addresses. While a link is relayed, the dialer tries the peer's direct addresses every `link.direct_probe_interval` (5 minutes by default; `0` turns the probe off), and when one succeeds it moves the link back to a direct connection. Pairing is still between the two Brokers, carried through the relay when it has to be.

The bytes of a relayed link travel as two WebSocket data connections, one from each Broker, which the relay joins and forwards without reading them. The link's TLS runs end to end inside those two connections.

The relay limits each relayed connection's bandwidth by whether it carries a link or a file transfer: `limits.link_connection_bandwidth` defaults to 1 MiB/s and `limits.file_connection_bandwidth` to 512 KiB/s, each direction, within the relay user's `limits.bandwidth` (1 MiB/s by default) and the relay-wide limit. With the defaults, two relayed file transfers of one relay user use up its relay user bandwidth, and links share what remains. A Broker's relayed file-transfer connections through one relay, across all its peers, are at most half its relay user's `limits.relayed_connections`, rounded down and at least 1. [Relay configuration]({{< relref "/docs/reference/relay-configuration" >}}) lists every limit and its default.

A dial of a relayed connection names its connection type, `link` or `file`; a dial without one is refused as invalid. A Broker closes a relayed connection whose first frames do not match the declared type and records `file_transfer_refused`.

## Trust

The link's TLS runs end to end between the two Brokers, and the dialer checks the other end's certificate against the rendezvous id or the peer's pinned fingerprint before it presents its own certificate. A relay therefore cannot read, change or impersonate either side. The gateway in front of a relay is as untrusted as the relay: it sees the relay's control-plane requests in plaintext, and it cannot read the link's TLS either. A relay sees which identities register, which rendezvous ids are dialed, when connections open and close, and how many bytes they carry. [The security model]({{< relref "/docs/security" >}}#relays) gives the full account.

[Run a relay]({{< relref "/docs/guides/run-relay" >}}) tells an administrator how to provide one, and [Pair two hosts through a relay]({{< relref "/docs/guides/pair-through-relay" >}}) how two Brokers pair through it. [Relay configuration keys]({{< relref "/docs/reference/relay-configuration" >}}) lists the relay's own keys; on the Broker side, [Configuration keys]({{< relref "/docs/reference/configuration" >}}) lists the relay entries. [Links]({{< relref "/docs/concepts/links" >}}) and [Pairing]({{< relref "/docs/concepts/pairing" >}}) describe the connection and the trust a relay carries.
