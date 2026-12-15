---
title: Relay configuration keys
weight: 6
description: "The relay reads one YAML configuration file, and each key is documented with its type, default and meaning. The relay serves nothing until relay.address is set."
---

The relay reads one YAML file: `~/.peers/relay.yaml` at the user level and `/etc/peers/relay.yaml` at the system level. The file belongs to the account that runs the user-level relay, with mode 0600; at the system level it belongs to root with group `peers-relay` and mode 0640. A key that is not in the table below makes the file invalid, so a misspelt limit cannot silently leave its default in force. The relay serves nothing until `relay.address` is set, and says so in its log and in its status record: while the address is not set, an invalid key or a group or mode of the file that the full rules refuse does not stop the relay and is named in the same warning. `relay.address`, `relay.tls`, `relay.listen` and `relay.data_dir` apply at the next start; every other key applies while the relay runs. The file is changed by editing it or with [`peers-relay config set`]({{< relref "docs/reference/cli-relay" >}}#peers-relay-config-set); that command probes a changed effective listen address before writing and waits up to 10 seconds for a running relay to adopt a key that applies while it runs.

## Keys

| Key | Type | Default | Applies | Meaning |
|---|---|---|---|---|
| `relay.address` | string: `host` or `host:port`, the relay's public address as Brokers write it; a missing port means 443 | empty | at the next start | The address Brokers use to reach this relay. Required for the relay to serve. |
| `relay.tls` | string: `self_signed` or `off` | `self_signed` | at the next start | How TLS is terminated on the relay's listener. |
| `relay.listen` | string: `host:port`, an empty host means every local address | derived | at the next start | The address and port the relay binds. Unless set, derived with `self_signed` as `:443` when `relay.address` names no port and `:17444` when it names one, and as `127.0.0.1:17444` with `off`. |
| `relay.data_dir` | string: an absolute directory path | derived | at the next start | The relay's data directory, which holds its dialer tag key, its usage file and, in `self_signed` mode, its certificate. Derived as `~/.peers/relay` at user level and `/var/lib/peers-relay` at system level unless set; a directory it names must already exist, with the owner and mode the default one needs. |
| `relay.trusted_gateways` | list of IP addresses or prefixes; a bare address is a /32 or /128 | empty | at once | Gateways whose forwarding headers are trusted. |
| `relay.client_address_header` | string: an HTTP header name | `X-Forwarded-For` | at once | The header a trusted gateway sets with the client's address. |
| `relay.max_connections` | integer, at least 1 | `2048` | at once | Open TCP connections of every kind. A registered Broker holds two, its registration event stream and a request connection for keepalives and periodic probes, and a relayed connection holds one at each end, so size it at about twice the number of registered Brokers plus twice the number of relayed connections, the latter bounded by `relay.max_relayed_connections`. |
| `relay.max_unauthenticated` | integer, at least 1, at most `relay.max_connections` | `512` | at once | Connections held before authentication. |
| `relay.max_unauthenticated_per_source` | integer, at least 1 | `16` | at once | Unauthenticated connections allowed from one source. |
| `relay.max_relayed_connections` | integer, at least 1 | `512` | at once | Relayed connections for the whole relay, pending dials included. |
| `relay.bandwidth` | integer, at least 1, bytes per second | `67108864` | at once | Bytes per second forwarded for the whole relay. |
| `relay.handshake_timeout` | duration, greater than 0 | `10s` | at once, for later connections | Time allowed to send a complete request. |
| `relay.heartbeat_interval` | duration, from 5s to 60s | `15s` | at once, for later registrations | Interval of a registration stream's heartbeats. |
| `relay.registration_timeout` | duration, at least twice `relay.heartbeat_interval` | `45s` | at once, for later registrations | Time a registration may go without a keepalive. |
| `relay.stream_write_timeout` | duration, greater than 0 | `30s` | at once | Time allowed for one write to a registration stream. |
| `relay.accept_timeout` | duration, greater than 0 | `10s` | at once, for later dials | Time a target has to accept or decline a dial. |
| `relay.token_lifetime` | duration, at least `relay.pair_timeout` | `15s` | at once, for later tokens | Lifetime of a data connection's token. |
| `relay.pair_timeout` | duration, greater than 0 | `10s` | at once, for later data connections | Time one data connection waits for its peer. |
| `relay.idle_timeout` | duration, greater than 0 | `2m` | at once | Time a relayed connection may carry no payload byte. |
| `relay.usage_log_interval` | duration, at least `1m` | `15m` | at once, from the next line | Interval of the usage log lines. |
| `limits.registrations` | integer, at least 1, per relay user | `64` | at once | Registrations each relay user may hold. |
| `limits.relayed_connections` | integer, at least 1, per relay user | `32` | at once | Relayed connections each relay user may have joined or pending. |
| `limits.control_connections` | integer, at least 1, per relay user | derived | at once | Control-plane connections each relay user may hold. Derived as four times that user's `limits.registrations` unless set. |
| `limits.attempts_per_minute` | integer, at least 1, per relay user | `600` | at once | Registration and dial attempts each relay user may make per minute. |
| `limits.dials_per_target_per_minute` | integer, at least 1, per relay user and rendezvous id | `120` | at once | Dials each relay user may make to one rendezvous id per minute. |
| `limits.bandwidth` | integer, at least 1, bytes per second per relay user | `1048576` | at once | Bytes per second each relay user may send. |
| `limits.link_connection_bandwidth` | integer, at least 1, bytes per second per relayed connection of connection type `link` | `1048576` | at once | Bytes per second each relay user may send over one relayed connection whose connection type is link. |
| `limits.file_connection_bandwidth` | integer, at least 1, bytes per second per relayed connection of connection type `file` | `524288` | at once | Bytes per second each relay user may send over one relayed connection whose connection type is file. |
| `limits.quota` | integer, at least 0, payload bytes per quota period per relay user; 0 means no quota | `0` | at once | Payload bytes each relay user may send through the relay in one calendar quota period: the day from 00:00 UTC, the week from Monday 00:00 UTC or the month from the first day 00:00 UTC. |
| `limits.quota_period` | string: `day`, `week` or `month`, in UTC | `month` | at once | Calendar period the traffic quota covers: a day from 00:00 UTC, a week from Monday 00:00 UTC or a month from the first day 00:00 UTC. |
| `user_limits.<user>.registrations` | as `limits.registrations`, for relay user `<user>` | derived | at once | Overrides `limits.registrations` for one relay user. |
| `user_limits.<user>.relayed_connections` | as `limits.relayed_connections`, for relay user `<user>` | derived | at once | Overrides `limits.relayed_connections` for one relay user. |
| `user_limits.<user>.control_connections` | as `limits.control_connections`, for relay user `<user>` | derived | at once | Overrides `limits.control_connections` for one relay user. |
| `user_limits.<user>.attempts_per_minute` | as `limits.attempts_per_minute`, for relay user `<user>` | derived | at once | Overrides `limits.attempts_per_minute` for one relay user. |
| `user_limits.<user>.dials_per_target_per_minute` | as `limits.dials_per_target_per_minute`, for relay user `<user>` | derived | at once | Overrides `limits.dials_per_target_per_minute` for one relay user. |
| `user_limits.<user>.bandwidth` | as `limits.bandwidth`, for relay user `<user>` | derived | at once | Overrides `limits.bandwidth` for one relay user. |
| `user_limits.<user>.link_connection_bandwidth` | as `limits.link_connection_bandwidth`, for relay user `<user>` | derived | at once | Overrides `limits.link_connection_bandwidth` for one relay user. |
| `user_limits.<user>.file_connection_bandwidth` | as `limits.file_connection_bandwidth`, for relay user `<user>` | derived | at once | Overrides `limits.file_connection_bandwidth` for one relay user. |
| `user_limits.<user>.quota` | integer, at least 0, as `limits.quota`, for relay user `<user>`; 0 means no quota for that user | derived | at once | Overrides `limits.quota` for one relay user; an explicit 0 overrides a global quota to no quota. |
| `user_limits.<user>.quota_period` | string: `day`, `week` or `month`, as `limits.quota_period`, for relay user `<user>` | derived | at once | Overrides `limits.quota_period` for one relay user. |
| `log.level` | string: `debug`, `info`, `warn` or `error` | `info` | at once | Run log level. |
| `update.check` | boolean | `true` | at once | Whether the relay periodically checks GitHub for a newer formal release. |
| `update.check_interval` | duration, at least `1h` | `24h` | at once | How often the relay checks for a newer release. |

An entry in `user_limits` for a user the users and keys file does not hold has no effect.

The rules that span two keys make the file invalid and name both: `relay.max_unauthenticated` above `relay.max_connections`, `relay.registration_timeout` below twice `relay.heartbeat_interval`, and `relay.token_lifetime` below `relay.pair_timeout`.

## Deployment modes

`relay.tls` is the deployment mode. With `off`, the relay listens with plain HTTP/1.1, by default on the loopback interface, and a gateway in front of it terminates TLS. With `self_signed`, the relay listens with HTTPS using a certificate it generates itself. When `off` is set with a `relay.listen` host that is not a loopback address, the relay warns at every start, in its log and in its status, that the hop from the gateway must be the loopback interface or a network that encrypts it; it does not refuse to start, because it cannot tell which it is.

## Keys no longer used

`relay.tls_cert_file` and `relay.tls_key_file` are no longer used. A file that sets either still starts: the relay ignores the value and warns, in its log and in its status, naming each key. Every start and every adoption of the file writes one line `relay: configuration key no longer used and ignored` per key. The generated template does not contain them. Any other key the relay does not know still makes the file invalid.

## The data directory

The relay keeps its dialer tag key, its usage file and, in `self_signed` mode, its certificate in its data directory: `~/.peers/relay` at the user level and `/var/lib/peers-relay` at the system level. `relay.data_dir` names another directory, and the relay uses it at the next start. A named directory is never created: it must already exist, owned by the relay's account — at the system level the relay account `peers-relay` and group `peers-relay` — with mode 0700, for example `sudo install -d -o peers-relay -g peers-relay -m 0700 /srv/peers-relay`; on macOS the account and group are `_peers-relay`. A missing directory, a symbolic link, a wrong owner or a wrong mode stops the start and names the directory.

Nothing is moved from a directory used before. To move the data, stop the relay, move `dialer-tag.key`, `usage.json`, `usage.json.bak` and `tls/` by hand, and start it. A relay that starts without `dialer-tag.key` creates a new one, and every dialer tag changes. On macOS, a system-level relay keeps its runtime directory, holding the lock and the status record, under `/var/lib/peers-relay/run/` whatever `relay.data_dir` names. A directory `relay.data_dir` names outside the paths `peers uninstall --purge` removes is kept, and the purge names it; one inside them, such as a directory under `/etc/peers` at the system level or under `~/.peers` at the user level, is removed with them.

On Linux, the system-level relay's service unit lets the relay write only `/var/lib/peers-relay`: it sets `ProtectSystem=strict`, `ProtectHome=yes` and `ReadWritePaths=/var/lib/peers-relay`. A named directory elsewhere is read-only to the relay until a drop-in adds it, and a directory under `/home`, `/root` or `/run/user` is not visible at all. To use a directory elsewhere, add a drop-in such as `/etc/systemd/system/peers-relay.service.d/data-dir.conf`:

```ini
[Service]
ReadWritePaths=/srv/peers-relay
```

Then run `systemctl daemon-reload`. A container without systemd needs none of this.

## The self-signed certificate

In `self_signed` mode the relay keeps one key pair and certificate in its data directory, at `<data dir>/tls/key.pem` and `<data dir>/tls/cert.pem`, mode 0600. It generates them when they are missing or do not parse, when the key does not match the certificate, when the certificate does not name the host of `relay.address`, or when the certificate expires within 30 days, and it checks them once a day while it runs. The certificate is not pinned and has no fingerprint: a Broker whose relay entry has the self-signed trust control on accepts it. With `off`, the relay reads and writes nothing under `tls/`.

## The generated file

`peers-relay install` writes the template when the file does not exist; an existing file is left unchanged. The template lists every key once, with one line of explanation above each. A key with a fixed default is written out with that value; `relay.address`, `relay.listen`, `relay.data_dir`, `relay.trusted_gateways`, `limits.control_connections` and one `user_limits` entry are written as comments with an example. The comment above `limits.quota` says that a quota counts the payload bytes the relay user sends in the calendar period: the day from 00:00 UTC, the week from Monday 00:00 UTC or the month from the first day 00:00 UTC; `limits.quota` and `limits.quota_period` are written with their defaults, and `user_limits.<user>.quota` and `user_limits.<user>.quota_period` appear in the commented `user_limits` example. Its opening comment says that the relay serves nothing until `relay.address` is set, and that it listens with a self-signed certificate on port 443 when `relay.address` names no port and on port 17444 when it names one, unless `relay.tls` or `relay.listen` says otherwise. The obsolete keys are not in it.
