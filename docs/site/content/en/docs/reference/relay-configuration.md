---
title: Relay configuration keys
weight: 6
description: "The relay reads one YAML configuration file, and each key is documented with its type, default and meaning. The relay serves nothing until relay.address is set."
---

The relay reads one YAML file: `~/.peers/relay.yaml` at the user level and `/etc/peers/relay.yaml` at the system level. The file belongs to the account that runs the user-level relay, with mode 0600; at the system level it belongs to root with group `peers-relay` and mode 0640. A key that is not in the table below makes the file invalid, so a misspelt limit cannot silently leave its default in force. The relay serves nothing until `relay.address` is set, and says so in its log and in its status record: while the address is not set, an invalid key or a group or mode of the file that the full rules refuse does not stop the relay and is named in the same warning. `relay.address`, `relay.tls` and `relay.listen` apply at the next start; every other key applies while the relay runs. The file is changed only by editing it; `peers config` does not manage it.

## Keys

| Key | Type | Default | Applies | Meaning |
|---|---|---|---|---|
| `relay.address` | string: `host:port`, the relay's public address as Brokers write it | empty | at the next start | The address Brokers use to reach this relay. Required for the relay to serve. |
| `relay.tls` | string: `self_signed` or `off` | `self_signed` | at the next start | How TLS is terminated on the relay's listener. |
| `relay.listen` | string: `host:port`, an empty host means every local address | derived | at the next start | The address and port the relay binds. Derived as `:17444` with `self_signed` and `127.0.0.1:17444` with `off` unless set. |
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
| `user_limits.<user>.registrations` | as `limits.registrations`, for relay user `<user>` | derived | at once | Overrides `limits.registrations` for one relay user. |
| `user_limits.<user>.relayed_connections` | as `limits.relayed_connections`, for relay user `<user>` | derived | at once | Overrides `limits.relayed_connections` for one relay user. |
| `user_limits.<user>.control_connections` | as `limits.control_connections`, for relay user `<user>` | derived | at once | Overrides `limits.control_connections` for one relay user. |
| `user_limits.<user>.attempts_per_minute` | as `limits.attempts_per_minute`, for relay user `<user>` | derived | at once | Overrides `limits.attempts_per_minute` for one relay user. |
| `user_limits.<user>.dials_per_target_per_minute` | as `limits.dials_per_target_per_minute`, for relay user `<user>` | derived | at once | Overrides `limits.dials_per_target_per_minute` for one relay user. |
| `user_limits.<user>.bandwidth` | as `limits.bandwidth`, for relay user `<user>` | derived | at once | Overrides `limits.bandwidth` for one relay user. |
| `log.level` | string: `debug`, `info`, `warn` or `error` | `info` | at once | Run log level. |
| `update.check` | boolean | `true` | at once | Whether the relay periodically checks GitHub for a newer formal release. |
| `update.check_interval` | duration, at least `1h` | `24h` | at once | How often the relay checks for a newer release. |

An entry in `user_limits` for a user the users and keys file does not hold has no effect.

The rules that span two keys make the file invalid and name both: `relay.max_unauthenticated` above `relay.max_connections`, `relay.registration_timeout` below twice `relay.heartbeat_interval`, and `relay.token_lifetime` below `relay.pair_timeout`.

## Deployment modes

`relay.tls` is the deployment mode. With `off`, the relay listens with plain HTTP/1.1, by default on the loopback interface, and a gateway in front of it terminates TLS. With `self_signed`, the relay listens with HTTPS using a certificate it generates itself. When `off` is set with a `relay.listen` host that is not a loopback address, the relay warns at every start, in its log and in its status, that the hop from the gateway must be the loopback interface or a network that encrypts it; it does not refuse to start, because it cannot tell which it is.

## Keys no longer used

`relay.tls_cert_file` and `relay.tls_key_file` are no longer used. A file that sets either still starts: the relay ignores the value and warns, in its log and in its status, naming each key. Every start and every adoption of the file writes one line `relay: configuration key no longer used and ignored` per key. The generated template does not contain them. Any other key the relay does not know still makes the file invalid.

## The self-signed certificate

In `self_signed` mode the relay keeps one key pair and certificate in its data directory, at `<data dir>/tls/key.pem` and `<data dir>/tls/cert.pem`, mode 0600. It generates them when they are missing or do not parse, when the key does not match the certificate, when the certificate does not name the host of `relay.address`, or when the certificate expires within 30 days, and it checks them once a day while it runs. The certificate is not pinned and has no fingerprint: a Broker whose relay entry has the self-signed trust control on accepts it. With `off`, the relay reads and writes nothing under `tls/`.

## The generated file

`peers service install --relay` writes the template when the file does not exist; an existing file is left unchanged. The template lists every key once, with one line of explanation above each. A key with a fixed default is written out with that value; `relay.address`, `relay.listen`, `relay.trusted_gateways`, `limits.control_connections` and one `user_limits` entry are written as comments with an example. Its opening comment says that the relay serves nothing until `relay.address` is set, and that it listens with a self-signed certificate on port 17444 unless `relay.tls` or `relay.listen` says otherwise. The obsolete keys and the traffic quota keys are not in it.
