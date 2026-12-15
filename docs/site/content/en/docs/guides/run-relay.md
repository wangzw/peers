---
title: Run a relay
linkTitle: Run a relay
weight: 21
description: "Provide a relay that joins two Brokers which cannot reach each other: set its address, put it behind a gateway or let it use a self-signed certificate, create relay users and keys, and set its limits."
---

A relay joins two Brokers that cannot reach each other and copies the bytes between them without being able to read them. It is not a Broker: it hosts no agents, holds no peers and trusts neither Broker. It only forwards an encrypted connection, so the two Brokers still trust each other by their fingerprints exactly as on a direct connection.

A host can run a relay service, a Broker service or both, at user level for one account or at system level for the whole host. The `peers-relay` program runs the relay; it is a symbolic link to the same binary as `peers`, beside it, and the program name selects the relay's command tree.

## Before you start

- A host that the Brokers using the relay can reach, and the host, followed by `:<port>` unless Brokers reach it on port 443, that they will use as `relay.address`.
- Either a gateway that terminates TLS in front of the relay, or nothing in front of it. A gateway is an HTTPS reverse proxy outside peers: it holds the certificate for the relay's host name, forwards HTTP/1.1 including WebSocket upgrades, and passes the client's address to the relay. With nothing in front, the relay generates its own self-signed certificate, and each Broker's relay entry turns on `relays.<name>.trust_self_signed` so that the Broker accepts it. A Broker verifies the relay's certificate, against the public authorities or under that setting, before it sends its relay API key.

## Install the relay service

Run the install command as the account that will own the relay, or with `sudo` for the system level:

```sh
peers-relay install
```

At user level the install writes `~/.peers/relay.yaml` and `~/.peers/relay-users.yaml` (owner: the account, mode `0600`) and creates `~/.peers/relay/` (mode `0700`). At system level it writes `/etc/peers/relay.yaml` and `/etc/peers/relay-users.yaml` (owner: root, group: the relay account's group `peers-relay`, mode `0640`) and creates `/var/lib/peers-relay/` (owner: the relay account, mode `0700`). At system level it also adopts an existing configuration or users and keys file that is root's with mode `0600`, as a relay updated from v0.8.0 leaves it: it gives the file the relay group and mode `0640`. The install creates the relay account and group `peers-relay` (`_peers-relay` on macOS) unless they exist, reusing an existing account only when its user id is not 0 and the relay group is its primary group, and an existing group only when it has no other member. The relay runs as that account, on Linux with only the capability to bind ports below 1024. Administration with `peers-relay` at system level needs `sudo`. Do not add members to the relay group, since a member reads the relay's configuration and key hashes. The install waits up to 20 seconds for the relay to report itself ready; a timeout fails it, says where the service logs go and includes the reason from the last `startup_failed` entry in that log.

When the relay's configuration file does not set `relay.address`, the install registers the service but does not start it, and the summary closes with:

```text
The relay service was not started: /home/alice/.peers/relay.yaml does not set relay.address.
Set relay.address there to the host:port Brokers use to reach this relay, then run peers-relay start.
```

At system level the second line ends `then run sudo peers-relay start.`

## Set the relay's address

Set `relay.address` to the host that Brokers use to reach the relay, followed by `:<port>` unless they reach it on port 443, in the canonical form the relay reports. Edit the relay's configuration file directly or change one key with `peers-relay config set`; `peers-broker config` neither reads nor changes the relay's configuration, and `peers-relay config` does not read or change the Broker's. Then start the relay:

```sh
peers-relay start
```

`start` and `restart` wait up to 20 seconds for the relay to report itself ready, and a timeout fails the command, says where the service logs go and includes the reason from the last `startup_failed` entry in that log.

A relay started without `relay.address` keeps running and serves nothing. It writes a `relay: warning` record at level `warn` whose `message` field is:

```text
relay.address is not set in /home/alice/.peers/relay.yaml, so the relay serves nothing: set it to the host:port Brokers use to reach this relay, update the Brokers that use this relay to this release, then run peers-relay install
```

The same warning is in the status record, under `warnings`. When another key of the file would be refused once `relay.address` is set, the message names that key, or both keys of a rule that spans two, before the command. At the user level it also names the file when its mode is not `0600`. At the system level it names no group or mode for a file that is root's with mode `0600`, the state the installation adopts, or root with the relay group and mode `0640`. For another state it names the file's owner, group and mode and the state to reach: the full rule's root, relay group and mode `0640` when the relay group exists, and otherwise root's with mode `0600`, which the installation then adopts and gives the relay group and mode `0640`. Starting the relay without the address is what keeps a relay updated from an earlier release running until its configuration is corrected.

## Change the relay's configuration

`peers-relay config list` and `peers-relay config get <key>` read the relay's configuration file and need read permission on it, and print each key's description below its value line; `peers-relay config set <key> <value>` changes one key and needs write permission, which at the system level is root's alone. `set` validates the whole resulting configuration with the relay's own loader before writing, so a value the relay would refuse is not written, then writes the file atomically, keeping its owner, group and mode, and edits the YAML so that the file's comments and the order of its keys stay. When the change alters the effective listen address, it first probes the address by binding and closing it as the install does, and refuses one it cannot bind with the installation's wording, leaving the file unchanged; an unchanged address is not probed, so a running relay holding its port does not make the command fail. A key that applies only at the next start is reported as such and the command returns. Every other key applies while the relay runs: after writing, the command waits up to 10 seconds for the running relay to adopt the file and returns when the change is in effect, and when the relay does not confirm within that time it exits 1 with the failure text the user and key commands use. `list` and `get` write an address in canonical form with its port, and a missing file fails with a hint to `peers-relay install`. [Relay configuration]({{< relref "/docs/reference/relay-configuration" >}}) lists every key and its default.

## Choose a deployment

The relay listens in one of two modes, chosen by `relay.tls`.

### Behind a gateway

Set `relay.tls: off`. The relay listens with plain HTTP/1.1 on `127.0.0.1:17444` by default, and the gateway terminates TLS towards the Brokers.

The gateway must forward HTTP/1.1, WebSocket upgrades included; stream event responses without buffering; keep an idle timeout of at least 30 seconds on streamed responses and WebSocket connections; append the client's address to `relay.client_address_header` or write over it on every request; and not log the `Authorization` header.

List the gateway's addresses in `relay.trusted_gateways`. A bare address is a single host, and an entry may be a prefix. The list must not be a wide range, because every address in it can name its own source. The relay takes a client's address from the forwarding header only for a peer in this list. When such a header arrives from a peer outside it, the relay raises the `untrusted_forwarding` warning, and every client behind that peer counts as one source.

When `relay.listen` names an address that is not a loopback address with `relay.tls: off`, the relay warns at every start with `plain_http_exposed` that the hop from the gateway must be the loopback interface or a network that encrypts it. It does not refuse to start, because it cannot tell which it is.

### Without a gateway

Set `relay.tls: self_signed`, the default. The relay listens with HTTPS on `:443` when `relay.address` names no port and on `:17444` when it names one, and presents a certificate it generates itself, naming the host of `relay.address`. It keeps the key pair in `<data dir>/tls/key.pem` and `<data dir>/tls/cert.pem`, mode `0600`, and generates a new pair when the files are missing or do not parse, when the key does not match the certificate, when the certificate does not name that host, or when it expires within 30 days. It checks the pair once a day while it runs, and it logs and writes no fingerprint. Deleting the files makes Brokers accept a new certificate, because a Broker records nothing about it.

Each Broker that uses the relay sets the self-signed trust control for its entry:

```sh
peers relay change <name> --trust-self-signed
```

## Choose the port

With `relay.tls: self_signed` the relay listens on `:443` when `relay.address` names no port and on `:17444` when it names one, 443 included; with `relay.tls: off` it listens on `127.0.0.1:17444`. Set `relay.listen` in the relay's configuration file to bind another address, for example the port `relay.address` names when Brokers reach the relay on that port directly; a change applies at the next start of the relay service. A user-level relay runs as an ordinary account, which on Linux cannot listen on a port below 1024 unless `net.ipv4.ip_unprivileged_port_start` is changed, and the relay then fails to start, saying so; the system-level relay runs as the relay account, which on Linux holds only the capability to bind ports below 1024, so a relay on port 443 is normally the system-level one, and a user-level relay writes a port in `relay.address`, such as `relay.example.net:17444`, and listens on 17444.

## Create relay users and keys

Each Broker that uses the relay authenticates with a relay API key issued to a relay user. On the relay host, create a user and issue a key in one step:

```sh
peers-relay user add alice --issue-key
```

The two separate commands do the same: `peers-relay user add alice` and `peers-relay key issue alice`.

The key is shown once, followed by the `peers relay add` command that connects a Broker to this relay with it, to be run on the Broker's host; the command takes the relay's address from `relay.address` and adds `--trust-self-signed` when `relay.tls` is `self_signed`. Hand it to its Broker user through a channel outside `peers`, as you would a pairing key. With `--key-file <path>`, `key issue` and `user add --issue-key` write the key to a new file with mode 0600 instead of showing it.

`peers-relay key issue`, `peers-relay key revoke`, `peers-relay user disable`, `peers-relay user enable`, `peers-relay user remove` and `peers-relay user add --issue-key` return once the running relay has adopted the change, so it works as soon as the command returns. With no relay running, or while it holds without an address, the change takes effect when the relay starts and serves. If the relay does not confirm the change within 10 seconds, the command says why and exits 1.

`peers-relay user list` shows the users with their state and key count. `peers-relay user disable` and `peers-relay user enable` turn a user's keys off and on, and `peers-relay user remove` deletes the user and its keys. `peers-relay key list` shows a user's keys, and `peers-relay key revoke` marks one revoked; it stays listed as revoked. Every change applies at once, without a restart, and connections authenticated with a key that is no longer valid are closed at once. When the relay cannot watch the users and keys file, it reads it every 2 seconds, and `peers-relay status` shows a `Warnings:` line saying that watching failed and why.

`peers-relay` acts on the level that follows from the account running it: root and the relay account act on the system-level relay's users and keys file, and only root can change it; any other account acts on its own user-level file. Every command names the level and the file it changed. Write permission on that file decides who may change it; there is no admin group for the relay. [Command line]({{< relref "/docs/reference/cli-relay" >}}) lists every command and flag.

## Set limits

A relay limits each relay user, each connection and the relay as a whole. Every limit is set in the relay's configuration file, and `user_limits.<user>` overrides a per-user limit for one relay user. [Relay configuration]({{< relref "/docs/reference/relay-configuration" >}}) lists every key and its default.

- Per relay user: relay registrations, relayed connections, control-plane connections, registration and dial attempts per minute, dials to one rendezvous id per minute, bytes sent per second, and the traffic quota, the payload bytes it may send in one calendar period.
- Per connection: handshake time, idle time, registration keepalive time, and the bandwidth of one relayed connection by its connection type, a link or a file transfer.
- Relay-wide: open connections, unauthenticated connections, relayed connections and bandwidth.

A registered Broker holds two connections at the relay: its registration event stream and a request connection that carries its keepalives and periodic probes. A relayed connection holds one at each end. Size `relay.max_connections` at about twice the number of registered Brokers plus twice the number of relayed connections, the latter bounded by `relay.max_relayed_connections`.

A registration the relay refuses because of a limit leaves the Broker's relay state `registering`, with a detail such as `relay refused: this relay user exceeded a limit: <limit> (<value>)`. A dial the relay refuses because of a limit of the dialer's relay user fails with `relay refused: this relay user exceeded a limit: relay <name> (<host:port>): <limit> (<value>)`; the limit can be `registrations`, `relayed connections`, `attempts per minute`, `pending dials to one relay user`, the share of one relay user's relayed connections, which is shown without a value, `control-plane connections` or `dials to this target per minute`. A dial refused because the relay carries as many relayed connections as it allows fails with `relay is full: relay <name> (<host:port>) carries as many connections as it allows`. A dial the relay cannot join, because the target is at a limit of its relay user, did not answer or declined, or a data connection came too late or never, fails with `relay cannot join the connection at this time: relay <name> (<host:port>): <cause>`, naming no other relay user.

Every payload byte counts against the bandwidth limit of the relay user of the side that sent it, and each relayed connection is also held to the limit of its connection type, so a relayed file transfer cannot starve the links beside it. A side over its limit, or every side at the relay-wide limit, is slowed and its connection stays open. [Pair two hosts through a relay]({{< relref "pair-through-relay.md" >}}) lists the full table of these failure texts.

A Broker's relayed file-transfer connections through one relay, across all its peers, are at most half its relay user's `limits.relayed_connections`, rounded down and at least 1.

Each relay user also has a traffic quota: the payload bytes it may send through the relay in one calendar period, set by `limits.quota` in bytes and `limits.quota_period` to `day`, `week` or `month` (all UTC: a day starts at 00:00, a week on Monday 00:00, and a month on the first day 00:00); `0` means no quota. `user_limits.<user>.quota` and `user_limits.<user>.quota_period` override the quota and period for one relay user, and an explicit `0` sets no quota for that user. When the quota is used up, the user's dials fail with `relay refused: this relay user's traffic quota is used up: relay <name> (<host:port>): until <RFC 3339 UTC>`, dials to its registrations fail with `relay cannot join the connection at this time`, and its relayed connections close with WebSocket close code 4003 and reason `quota_exhausted`. The count resets at the start of the next period; a quota lowered below the bytes already sent applies at the next dial or forwarded message.

## Size the relay's memory

A relayed connection holds a fixed amount of memory, not an amount that grows with the bytes it carries: 160 KiB with `relay.tls: off` and 240 KiB with `relay.tls: self_signed`, while any other connection holds 32 KiB or 64 KiB in those modes. Kernel socket buffers are not included.

At start, and again whenever an adopted configuration changes `relay.max_relayed_connections` or `relay.max_connections`, the relay compares the memory its connection caps need with the memory available to it. The needed memory is `relay.max_relayed_connections` times the figure per relayed connection, plus the connections that `relay.max_connections` leaves beyond two per relayed connection times the figure per other connection. With the defaults the caps need 112 MiB in `off` mode and 184 MiB in `self_signed` mode, so the warning stays silent while at least 224 MiB or 368 MiB is available.

The available memory is the relay's control group limit when one is set and the system's memory otherwise; a `GOMEMLIMIT` byte count smaller than that replaces it. When the limit comes from a control group and `GOMEMLIMIT` is not set, the relay sets the Go runtime's soft memory limit to 90% of the available memory.

When the caps need more than half of the available memory, the relay writes a `relay: configured caps may exceed memory` line to its log and a `memory_caps` warning under `Warnings:` in `peers-relay status`. The warning names the key whose term is larger and a value of it that brings the need within half:

```text
relay.max_relayed_connections 512 and relay.max_connections 2048 need about 184 MiB, more than half of the 320 MiB available to the relay (cgroup); lower relay.max_relayed_connections to 292 or give the relay more memory
```

The check never refuses a start and never changes a configured value; lower the key the warning names, or give the relay more memory. The engine's benchmark holds the stated figures:

```sh
go test -run '^$' -bench '^BenchmarkMemoryPerRelayedConnection$' -benchtime 1x ./pkg/relay/
```

## See usage

The relay counts, for each relay user, the payload bytes it has sent through the relay, the relayed connections it has opened, the time it has waited for bandwidth, and when it began counting. While the relay runs, `peers-relay status` and `peers-relay user list` show each relay user's registrations, open relayed connections and bytes sent; while it does not run, `peers-relay user list` shows the bytes sent as last saved. The time waited for bandwidth goes to the usage log, and the start of counting goes to the saved usage and the status record; no command prints either in a table.

In `peers-relay status`, right after the relayed connections come two lines for the bytes the relay has forwarded and the memory one relayed connection takes, and after the warnings a `Usage` section lists one row per relay user:

```text
  bytes forwarded: 1.2 MiB
  memory:       240 KiB per relayed connection

Usage (2):
  USER   REGISTRATIONS  CONNECTIONS  SENT   QUOTA
  alice  1              2            4 KiB  4 KiB / 10 MiB
  bob    0              0            0 B    -
```

`REGISTRATIONS` is the registrations the relay user holds, `CONNECTIONS` its open relayed connections, and `SENT` the payload bytes it has sent. `QUOTA` shows `<used> / <quota>` for a relay user with a traffic quota, using the commands' byte formatting, and `-` for a user without one. The `bytes forwarded:` line, the `memory:` line and the `Usage` section appear only while a relay runs, and with no relay user the section reads `Usage: none`.

`peers-relay user list` adds the columns `REGISTRATIONS`, `CONNECTIONS`, `SENT` and `QUOTA` to its table. While the relay runs, the first line is `Relay users in the <level>-level relay's users file <path>:` and the counts come from the running relay; a relay user the record does not list shows `-` in every column. `QUOTA` shows `<used> / <quota>` for a user with a traffic quota while the relay runs and `-` for a user without one or when the relay does not run:

```text
Relay users in the <level>-level relay's users file <path>:
  NAME   STATE     KEYS  REGISTRATIONS  CONNECTIONS  SENT   QUOTA           NOTE
  alice  enabled   2     2              1            4 KiB  4 KiB / 10 MiB  home lab
  carol  disabled  0     -              -            -      -               -
```

While it does not run, `REGISTRATIONS` and `CONNECTIONS` are `-` and `SENT` comes from the saved usage, `0 B` for a relay user the saved usage does not hold or when nothing was saved. The first line is then one of:

```text
Relay users in the <level>-level relay's users file <path> (the relay is not running; usage as saved at <saved_at>):
Relay users in the <level>-level relay's users file <path> (the relay is not running; no usage saved yet):
Relay users in the <level>-level relay's users file <path> (usage not shown: <reason>):
```

The last form appears when the status record or the usage file cannot be read; it is not a failure of the command, and the usage columns are then `-`.

Every `relay.usage_log_interval`, 15 minutes by default, the relay writes one `relay: usage` line for each relay user with traffic, giving the bytes sent and the relayed connections opened since the previous line, the cumulative bytes sent, the current relayed connections and registrations, the time waited for bandwidth and, for a user with a traffic quota, the bytes used in the current quota period:

```json
{"time":"2026-12-05T10:00:00Z","level":"INFO","event":"relay: usage","user":"alice","bytes_sent":1000,"bytes_sent_total":5000,"relayed_connections":2,"relayed_connections_opened":1,"registrations":3,"throttled":"1.5s","quota_used":5000}
```

The relay saves the counters to `<data dir>/usage.json` every minute while a count changed, and at an orderly stop, keeping the previous save as `usage.json.bak`, so a crash loses at most the last minute. A file it cannot read is set aside as `usage.json.unreadable-<UTC time>`, and the relay continues from the backup, warning `usage_restored`, or from zero, warning `usage_reset`, when neither is usable. The relay keeps the three newest set-aside files of each name, `usage.json` and `usage.json.bak` counted separately, and removes the older ones. A relay user removed from the users and keys file loses its counters, so adding it again starts from zero.

## Check the relay

Run `peers-relay status`, with `sudo` for the system-level service. The output describes the running relay:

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
  bytes forwarded: <bytes forwarded>
  memory:       <bytes per relayed connection> per relayed connection

Warnings:
  <message>

Usage (<n>):
  USER   REGISTRATIONS  CONNECTIONS  SENT   QUOTA
  <user>  <n>            <n>          <bytes>  <used> / <quota>
```

`tls` is the deployment mode: `self_signed` with the date until which the relay's generated certificate is valid, or `off` behind a gateway. `connections` counts open TCP connections, the unauthenticated ones and those evicted since start. `relayed connections` gives those forwarding now against `relay.max_relayed_connections` and how many wait for bandwidth. `pending restart` names changed keys that apply at the next start. `Warnings:` lists each warning the relay raises, one per line.

While the configuration does not set `relay.address`, the relay runs and serves nothing: `state` reads `running (pid <pid>), not serving`, a warning names the key, any other key the relay would refuse once it is set, and the commands to run, and the command exits 1. When the record exists but cannot be read, `state` reads `running (pid <pid>); its status record cannot be read: <reason>`, naming the record's path and the failed condition, and the command exits 1. `state` is `running (pid <pid>)` when the service manager's process matches the status record, `starting` before the record appears, and `not running; start it with ... peers-relay start` when the slot is stopped or disabled. With no relay service at the level, the command says so.

The relay writes one line `relay: relayed connection closed` for each relayed connection when it closes, with the relay users and key ids of both sides, the dial id, the rendezvous id, the client addresses, the bytes each side sent, the duration, the time spent waiting for bandwidth and the close reason. A dial that never reached forwarding writes `relay: dial failed`, carrying the decline reason when the target declined; a registration that ends writes `relay: registration closed`; a refused request of a known relay user writes `relay: request refused`, at most ten per relay user per minute, with the rest summed into `relay: request refusals suppressed` when the minute ends. Each relay user with traffic gets one `relay: usage` line at `relay.usage_log_interval`, and the relay as a whole gets one `relay: relay usage` line. An adopted configuration writes one `relay: configuration changed` line naming each changed key with its old and new value, and an adopted users and keys file writes one `relay: users changed` line naming the users added, removed, disabled and enabled and the keys issued and revoked by id; neither line names an operator. The log never holds a relay API key, a relay token, a nonce or anything a relayed connection carries.

For connections that close without a valid key or token, the relay writes one `relay: unauthenticated connections` line per source once a minute, with `source` and `count`, and one count for each reason that is not zero. The source is a prefix such as `203.0.113.9/32`, or `other` with `sources` for the sum of the sources too many to list. `count` counts every connection of the source that closed without a valid key or token, so the reason counts sum to at most `count`.

| Field | The connection closed because |
|---|---|
| `evicted` | its slot was taken by a newer connection |
| `refused_at_accept` | every held connection was within its first second |
| `deadline` | the effective handshake deadline passed, including a client that sent nothing |
| `peer_closed` | the client closed or reset it before a complete request, as a port scan or a TCP health check does |
| `source_limit` | its source held `relay.max_unauthenticated_per_source` connections |
| `relay_full` | `relay.max_connections` was reached |
| `tls_alert` | in `self_signed` mode, the client aborted the TLS handshake with an alert, as a Broker does that does not trust the relay's self-signed certificate |
| `tls_relay_v1` | in `self_signed` mode, the client offered the relay protocol version 1 and no protocol the relay serves |
| `tls_failed` | in `self_signed` mode, any other TLS failure |
| `not_http` | the first bytes were not an HTTP request |
| `bad_request` | a malformed request, a request with an `Origin` header, a method the endpoint does not take, headers over 8 KiB, or a body over 4 KiB before authentication |
| `key_missing`, `key_unknown` | the request was refused for that reason |
| `token_invalid` | a data connection presented a token that was refused |
| `untrusted_forwarding` | it carried a forwarding header from a peer outside `relay.trusted_gateways`; counted beside `count` |

```json
{"time":"2026-12-05T10:00:00Z","level":"INFO","event":"relay: unauthenticated connections","source":"203.0.113.9/32","count":5,"refused_at_accept":2,"deadline":1,"not_http":2}
```

A connection through a gateway that forwards the bytes unchanged is admitted as the gateway's client; a request carrying a forwarding header from a peer outside `relay.trusted_gateways` is counted as `untrusted_forwarding` and its source is the peer's address. The relay writes no line per failed connection, so a scan grows the log by at most one line per source per minute.

## Check the relay from outside

From another host, read the relay's info. Behind a gateway the relay is reached through it, and without one the relay's certificate is self-signed, so the client skips verification only for this check:

```sh
curl https://<host>:<port>/v2/info
curl --insecure https://<host>:<port>/v2/info
```

The answer is one JSON object whose `versions` is `[2]`. A relay that does not answer, or answers with another protocol version, cannot serve a Broker of this release.

A Broker and a relay of different releases cannot relay: since v0.14.0 a relayed dial states its connection type, `link` or `file`, and an earlier release sends none. Upgrade a relay and every Broker that uses it together.

## Stop, restart and remove

Run `peers-relay stop`, `peers-relay restart` and `peers-relay remove`, with `sudo` at system level. `remove` stops and unregisters the service and deletes only its definition; the configuration, users and keys, data and logs stay. A restart, including the one `peers update` performs, drops every relay registration and relayed connection and every relay token on the relay; Brokers register again and re-establish their links on their own, so no Broker needs to be told.

## Upgrade a relay from protocol version 1

Relays and Brokers of v0.8.0 and earlier speak relay protocol version 1, and neither can use a relay or a Broker of this release. Running `peers update` on such a relay host completes the update: the Broker service runs the new release, and the relay service keeps running without serving, because its configuration does not set `relay.address`. Its log and `[sudo ]peers-relay status` carry the warning that [Set the relay's address](#set-the-relays-address) quotes, naming any other item the relay would refuse once the address is set.

To make the relay serve relay protocol version 2, in this order:

1. Set `relay.address` to the host that Brokers use to reach the relay, followed by `:<port>` unless they reach it on port 443.
2. Set `relay.tls`: `self_signed` (the default) without a gateway, or `off` behind one, whose addresses go in `relay.trusted_gateways`.
3. Delete `relay.tls_cert_file` and `relay.tls_key_file`. This release's relay does not use them, and while they remain it ignores them with a warning.
4. Correct everything the warning names, which the relay refuses once `relay.address` is set: every other key, such as a `relay.max_connections` below `relay.max_unauthenticated`, and at the user level a configuration file whose mode is not `0600`. At the system level a version 1 configuration file is root's with mode `0600`, which this release accepts while holding, so the warning names no group or mode for it; the installation in the next step gives it the relay group and mode `0640`.
5. Run `[sudo ]peers-relay install`. At system level it creates the relay account and group, gives the configuration file and the users and keys file the relay group and mode `0640`, creates `/var/lib/peers-relay/`, and rewrites the service definition so that the relay runs as the relay account, as [Install the relay service](#install-the-relay-service) describes. It restarts the relay, which then serves version 2.
6. Check with `[sudo ]peers-relay status`, which shows `address` and `tls`.

Every Broker that uses the relay also updates to this release. For a relay in `self_signed` mode, each Broker confirms the relay's certificate with `peers relay change <name> --trust-self-signed`.

The directory `/var/lib/peers/relay/` that the earlier relay used holds no file this release's relay uses; it stays until `peers uninstall --purge` removes it.

## Update and uninstall

To update `peers` and the relay service, see [Update `peers`]({{< relref "update.md" >}}). To remove the installation and choose whether to keep its data, see [Uninstall `peers`]({{< relref "uninstall.md" >}}).

## Next step

Give each Broker user a relay API key and the relay's address, then follow [Pair two hosts through a relay]({{< relref "pair-through-relay.md" >}}).
