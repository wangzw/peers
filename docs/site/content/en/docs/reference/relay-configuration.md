---
title: Relay configuration keys
weight: 6
description: "The relay reads one YAML configuration file where every key is optional, and each key is documented with its type, default and meaning."
---

The relay reads one YAML file: `~/.peers/relay.yaml` at the user level and `/etc/peers/relay.yaml` at the system level. The file belongs to the account that runs the user-level relay, or to root at the system level, and its mode is 0600. Every key is optional for the file to be valid, but the relay starts only when both `relay.tls_cert_file` and `relay.tls_key_file` are set to a certificate and its key that you supply. A key that is not in the table below makes the file invalid, so a misspelt limit cannot silently leave its default in force. The relay rereads the file when it changes, and every change applies while the relay runs except `relay.listen`, which applies at the next start. The file is changed only by editing it; `peers config` does not manage it.

## Keys

| Key | Type | Default | Applies | Meaning |
|---|---|---|---|---|
| `relay.listen` | string: `host:port`, an empty host means every local address | `:17444` | at the next start | The address and port the relay binds. |
| `relay.tls_cert_file` | string: path of a PEM certificate chain, leaf first | empty | at once, for later connections | The certificate the relay presents. |
| `relay.tls_key_file` | string: path of the PEM private key of that leaf | empty | at once, for later connections | The private key of the certificate above. |
| `relay.max_connections` | integer, at least 1 | `10000` | at once | Open TCP connections of every kind. |
| `relay.max_unauthenticated_per_source` | integer, at least 1 | `16` | at once | Unauthenticated connections allowed from one source. |
| `relay.handshake_timeout` | duration, greater than 0 | `10s` | at once, for later connections | Time allowed to finish the TLS handshake and the first request. |
| `relay.idle_timeout` | duration, greater than 0 | `2m` | at once | Time after which an idle connection is closed. |
| `limits.registrations` | integer, at least 1, per relay user | `64` | at once | Registrations each relay user may hold. |
| `limits.relayed_connections` | integer, at least 1, per relay user | `1024` | at once | Relayed connections each relay user may have joined or pending. |
| `limits.attempts_per_minute` | integer, at least 1, per relay user | `120` | at once | Registration and dial attempts each relay user may make per minute. |
| `limits.bandwidth` | integer, at least 1, bytes per second per relay user | `4194304` | at once | Bytes per second copied for each relay user. |
| `user_limits.<user>.registrations` | as `limits.registrations`, for relay user `<user>` | derived | at once | Overrides `limits.registrations` for one relay user. |
| `user_limits.<user>.relayed_connections` | as `limits.relayed_connections`, for relay user `<user>` | derived | at once | Overrides `limits.relayed_connections` for one relay user. |
| `user_limits.<user>.attempts_per_minute` | as `limits.attempts_per_minute`, for relay user `<user>` | derived | at once | Overrides `limits.attempts_per_minute` for one relay user. |
| `user_limits.<user>.bandwidth` | as `limits.bandwidth`, for relay user `<user>` | derived | at once | Overrides `limits.bandwidth` for one relay user. |
| `log.level` | string: `debug`, `info`, `warn` or `error` | `info` | at once | Run log level. |
| `update.check` | boolean | `true` | at once | Whether the relay periodically checks GitHub for a newer formal release. |
| `update.check_interval` | duration, at least `1h` | `24h` | at once | How often the relay checks for a newer release. |

An entry in `user_limits` for a user the users and keys file does not hold has no effect.

## Certificate fingerprint

The certificate's fingerprint is computed the way a Broker's fingerprint is: the SHA-256 of the leaf certificate's SubjectPublicKeyInfo, written as 64 lowercase hexadecimal digits. A certificate renewed with the same key keeps its fingerprint. The fingerprint is not the value `openssl x509 -fingerprint -sha256` prints, which hashes the whole certificate. The “Check the relay from outside” section of [Run a relay]({{< relref "/docs/guides/run-relay" >}}) gives a command that computes the fingerprint from outside. A Broker does not pin the fingerprint: it verifies the relay's certificate against the public certificate authorities, or, when `relays.<name>.trust_self_signed` is true, accepts a self-signed certificate that names the relay's host.

## The generated file

`peers service install` writes the template when the file does not exist; an existing file is left unchanged. The template lists every key once, with one line of explanation above each. A key with a fixed default is written out with that value; the two certificate keys and one `user_limits` entry are written as comments with an example. Its opening comment says that the relay starts only once both certificate keys are set, and that it listens on port 17444 unless `relay.listen` says otherwise.
