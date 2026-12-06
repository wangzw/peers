---
title: Run a relay
linkTitle: Run a relay
weight: 9
description: "Provide a relay that joins two Brokers which cannot reach each other: supply its certificate, create relay users and keys, and set its limits."
---

A relay joins two Brokers that cannot reach each other and copies the bytes between them without being able to read them. It is not a Broker: it hosts no agents, holds no peers and trusts neither Broker. It only forwards an encrypted connection, so the two Brokers still trust each other by their fingerprints exactly as on a direct connection.

A host can run a relay service, a Broker service or both, at user level for one account or at system level for the whole host. The `peers` binary runs the relay; there is no separate relay program.

## Before you start

- A host that the Brokers using the relay can reach on its port over raw TCP, as [Reach the relay by raw TCP](#reach-the-relay-by-raw-tcp) describes.
- A TLS certificate and its private key, in PEM files that you supply: a certificate from a public certificate authority for the relay's host name, or a self-signed one whose fingerprint you give to the Broker users. A Broker checks the relay's certificate against the public authorities or against the fingerprint pinned for that relay before it sends its relay API key. The relay generates no certificate and obtains none from a certificate authority.

## Install the relay service

Run the install command as the account that will own the relay, or with `sudo` for the system level:

```sh
peers service install --relay
```

At user level the install writes `~/.peers/relay.yaml` and `~/.peers/relay-users.yaml` (owner: the account, mode `0600`) and creates `~/.peers/relay/` (mode `0700`). At system level it writes `/etc/peers/relay.yaml` and `/etc/peers/relay-users.yaml` (owner: root, mode `0600`) and creates `/var/lib/peers/relay/` (mode `0700`). No admin group is created for the relay.

When the relay's configuration file does not name both `relay.tls_cert_file` and `relay.tls_key_file`, the install registers the service but does not start it, and the summary closes with:

```text
The relay service was not started: /home/alice/.peers/relay.yaml names no certificate file and key file.
Set relay.tls_cert_file and relay.tls_key_file there, then run peers service start --relay.
```

## Name the certificate

Set `relay.tls_cert_file` to the PEM certificate chain, leaf first, and `relay.tls_key_file` to the PEM private key of that leaf. Edit the relay's configuration file directly; `peers config` neither reads nor changes the relay's configuration. Then start the relay:

```sh
peers service start --relay
```

A certificate replaced while the relay runs is presented on connections made afterwards, without a restart; existing connections keep the certificate they started with. A pair that fails to load is not adopted, and the relay logs a warning naming the file and the reason.

## Choose the port

The relay listens on `:17444` by default. Set `relay.listen` in the relay's configuration file to change the address; a change applies at the next start of the relay service. A relay can listen on any port, port 443 included, so Brokers on a network that allows only outbound connections to port 443 can reach it. A user-level relay runs as an ordinary account, which on Linux cannot listen on a port below 1024 unless `net.ipv4.ip_unprivileged_port_start` is changed; a system-level relay runs as root, so a relay on port 443 is normally the system-level one.

## Reach the relay by raw TCP

The relay terminates TLS itself and presents its own certificate, so a client must reach it as raw TCP: nothing in front of the relay may terminate TLS. A TLS-terminating proxy, a load balancer that terminates TLS or a hosting platform's shared edge address fails, because the connection then ends at the proxy and not at the relay. Use an address that passes TCP through unchanged, such as a dedicated address of the platform.

## Create relay users and keys

Each Broker that uses the relay authenticates with a relay API key issued to a relay user. On the relay host, create a user and issue a key in one step:

```sh
peers relay user add alice --issue-key
```

The two separate commands do the same: `peers relay user add alice` and `peers relay key issue alice`.

The key is shown once, and the command's output says to set it as `relays.<name>.api_key` in the Broker's configuration file. Hand it to its Broker user through a channel outside `peers`, as you would a pairing key. With `--key-file <path>`, `key issue` and `user add --issue-key` write the key to a new file with mode 0600 instead of showing it.

`peers relay key issue`, `peers relay key revoke`, `peers relay user disable`, `peers relay user enable`, `peers relay user remove` and `peers relay user add --issue-key` return once the running relay has adopted the change, so it works as soon as the command returns. With no relay running, the change takes effect when the relay starts. If the relay does not confirm the change within 10 seconds, the command says why and exits 1.

`peers relay user list` shows the users with their state and key count. `peers relay user disable` and `peers relay user enable` turn a user's keys off and on, and `peers relay user remove` deletes the user and its keys. `peers relay key list` shows a user's keys, and `peers relay key revoke` marks one revoked; it stays listed as revoked. Every change applies at once, without a restart, and connections authenticated with a key that is no longer valid are closed at once. When the relay cannot watch the users and keys file, it reads it every 2 seconds, and `peers service status --relay` shows a `Warnings:` line saying that watching failed and why.

`peers relay` acts on the level that follows from the account running it: as root it changes the system-level relay's users and keys file, and as any other account that account's user-level file. Every command names the level and the file it changed. Write permission on that file decides who may change it; there is no admin group for the relay. [Command line]({{< relref "/docs/reference/cli" >}}) lists every command and flag.

## Set limits

A relay limits each relay user, each connection and the relay as a whole. Every limit is set in the relay's configuration file, and `user_limits.<user>` overrides a per-user limit for one relay user. [Relay configuration]({{< relref "/docs/reference/relay-configuration" >}}) lists every key and its default.

- Per relay user: relay registrations, relayed connections, attempts per minute and bandwidth.
- Per connection: handshake time and idle time.
- Relay-wide: total connections and unauthenticated connections per source.

A registration the relay refuses because of a limit leaves the Broker's relay state `registering`, with the detail `relay refused: limit exceeded`. A dial the relay refuses because of a limit fails with `relay refused: this relay user exceeded a limit` when the limit is the dialer's own, and with `relay cannot join the connection at this time` when it is the relay's total, the other user's limit, or the join did not complete. Bandwidth counts every byte against both relay users, the dialer's and the registered Broker's, and slows the connection to the lower limit or to its share; the connection stays open and neither Broker is told.

## Check the relay

Run `peers service status --relay`, with `sudo` for the system-level service. The output describes the running relay:

```text
Relay service, <level> level
  state:        running (pid <pid>)
  version:      peers <version>
  address:      <address>
  tls:          self_signed (self-signed certificate valid until <RFC 3339 UTC>)
  listen:       <listen address>
  started:      <RFC 3339 UTC>
  users:        <n> (<k> API keys)
  connections:  <n> (<u> unauthenticated; <e> evicted since start)
  registrations: <n>
  pending dials: <n>
  relayed connections: <n> of <max> (<t> waiting for bandwidth, <r> of them for the relay-wide limit)

Warnings:
  <message>
```

`tls` is the deployment mode: `self_signed` with the date until which the relay's generated certificate is valid, or `off` behind a gateway. `connections` counts open TCP connections, the unauthenticated ones and those evicted since start. `relayed connections` gives those forwarding now against `relay.max_relayed_connections` and how many wait for bandwidth. `pending restart` names changed keys that apply at the next start. `Warnings:` lists each warning the relay raises, one per line.

While the configuration does not set `relay.address`, the relay runs and serves nothing: `state` reads `running (pid <pid>), not serving`, a warning names the key, any other key the relay would refuse once it is set, and the commands to run, and the command exits 1. When the record exists but cannot be read, `state` reads `running (pid <pid>); its status record cannot be read: <reason>`, naming the record's path and the failed condition, and the command exits 1. `state` is `running (pid <pid>)` when the service manager's process matches the status record, `starting` before the record appears, and `not running; start it with ... peers service start --relay` when the slot is stopped or disabled. With no relay service at the level, the command says so.

The relay writes one `relay: connection closed` line for each authenticated connection or relayed connection when it closes, giving the kind, the relay user and key id, the rendezvous id, the byte counts, the duration and the close reason. The log never holds a relay API key or anything a relayed connection carries. For sources that present no valid key, the relay writes one `relay: unauthenticated connections` line per source once a minute with `source` and `count`, and when some of those connections failed the TLS handshake, the line also counts them by reason, each field written only when it is not zero.

| Field | A TLS handshake that failed because |
|---|---|
| `tls_no_alpn` | the client offered no ALPN, or none that is `peers-relay/1` |
| `tls_unsupported_version` | the client offered `peers-relay/1` but not TLS 1.3 |
| `tls_not_tls` | the first bytes were not a TLS record, such as plain HTTP or a PROXY protocol header |
| `tls_alert` | the client aborted with a TLS alert, as a Broker does when the relay's certificate fails its check |
| `tls_timeout` | `relay.handshake_timeout` passed first, including a client that connected and sent nothing |
| `tls_peer_closed` | the client closed or reset the connection, including one that sent nothing, as a port scan or a TCP health check does |
| `tls_other` | any other TLS error, such as a ClientHello that does not decode or no cipher suite or key exchange group in common |

```json
{"time":"2026-12-05T10:00:00Z","level":"INFO","event":"relay: unauthenticated connections","source":"203.0.113.9/32","count":5,"tls_no_alpn":3,"tls_timeout":1}
```

A connection through something in front of the relay that does not pass the bytes through unchanged shows as `tls_not_tls` or `tls_no_alpn`, a Broker that rejects the relay's certificate as `tls_alert`, and port scans and TCP health checks as `tls_peer_closed` or `tls_timeout`. The relay writes no line per failed connection, so a scan grows the log by at most one line per source per minute.

## Check the relay from outside

From another host, confirm that the relay is reachable by raw TCP and read its fingerprint:

```sh
openssl s_client -connect <host>:<port> -alpn peers-relay/1 </dev/null | openssl x509 -noout -pubkey | openssl pkey -pubin -outform DER | sha256sum
```

Here `<host>:<port>` is the address Brokers use. The command prints the fingerprint as 64 hexadecimal digits followed by `-`, the value to give Broker users who pin the certificate. `openssl x509 -fingerprint -sha256` prints another value, because it hashes the whole certificate, and a Broker does not accept that value as the fingerprint.

The value `e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855`, the SHA-256 of empty input, means no certificate arrived: nothing answered, or something in front of the relay ended the connection, as a TLS-terminating shared address does. A probe must offer ALPN `peers-relay/1`, as `-alpn` does: a client that offers no ALPN, or another one, fails the TLS handshake, and the client sees an `internal error` alert.

## Stop, restart and remove

Run `peers service stop --relay`, `peers service restart --relay` and `peers service remove --relay`, with `sudo` at system level. `remove` stops and unregisters the service and deletes only its definition; the configuration, users and keys, data and logs stay. A restart, including the one `peers update` performs, drops every relay registration and relayed connection on the relay; Brokers register again and re-establish their links on their own, so no Broker needs to be told.

## Update and uninstall

To update `peers` and the relay service, see [Update `peers`]({{< relref "update.md" >}}). To remove the installation and choose whether to keep its data, see [Uninstall `peers`]({{< relref "uninstall.md" >}}).

## Next step

Give each Broker user a relay API key and the relay's host and port, then follow [Pair two hosts through a relay]({{< relref "pair-through-relay.md" >}}).
