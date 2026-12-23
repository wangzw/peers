---
title: Broker configuration keys
weight: 5
description: "The peers Broker reads the configuration file of its deployment level, a YAML file where every key is optional, and each key is documented with its type, default and meaning."
---

A Broker reads the configuration file of its deployment level: `~/.peers/config.yaml` for a user Broker and `/etc/peers/config.yaml` for a system Broker. A Broker runs normally without a file, and every key is optional: an absent key takes its default. See [The generated file](#the-generated-file) below for how `peers-broker install` creates it. The Broker watches the file, so a valid change takes effect while it runs, whether the change is written by hand, by `set_config` or by `peers-broker config set`. The two keepalive keys and `broker.session_scan_interval` are the exceptions: the keepalive keys are read when a listener or a link is created, so a change applies only to listeners or links established afterwards, and `broker.session_scan_interval` is read when a registration completes, so a change applies only to registrations completed after the change.

A user Broker keeps its configuration directory `~/.peers` and its state directory `~/.peers/state` at mode 0700, and the files it keeps in them at mode 0600, so that group and other have no access. The Broker creates each directory with that mode when it is missing, and `peers-broker install` writes the configuration file with mode 0600 inside it. At start the Broker tightens `~/.peers`, `~/.peers/state` and the files it keeps there to `0700` and `0600` when they belong to the running account and grant the group or others any permission, writing one warning per path it changes, instead of refusing them. A directory or file that is a symbolic link, is of the wrong type or belongs to another account is still refused, and the Broker does not start with it. The system Broker's file and directory follow [Files and paths]({{< relref "/docs/reference/files" >}}).

## The generated file

`peers-broker install` writes the template only when the file for its level does not exist; an existing file is left unchanged. The template lists every key, with one line of explanation above each. A key with a fixed default is written out with that value. The five keys written as comments with an example instead are `broker.alias`, whose default is computed at runtime, and `broker.advertise`, `broker.advertise_extra`, `broker.local_socket_group` and `pairing.static_key`, which default to empty; `files.receive_dir` also defaults to empty but is written out as `""`. Uncomment a line and fill in a valid value, and the change takes effect while the Broker runs, like any other valid change. A Broker started without a configuration file does not get a template. The template has no `relays` section: relay entries live in `relays.yaml` beside the file, described under [Relay entries](#relay-entries).

The two templates differ in three places. The first line names the level: `# peers user Broker configuration.` or `# peers system Broker configuration.` The opening comment differs: the user template says the file belongs to the account alone, while the system template explains that granting a group read access to the file lets that group's accounts read the configuration, the full status and the audit log, and granting write access lets them change the configuration and manage pairing. The user template also notes after `broker.local_socket_group` and `broker.local_socket_mode` that those keys apply to the system Broker only.

The template begins with a comment block:

```yaml
# peers user Broker configuration.
#
# Every key is optional; a key that is absent takes its default value.
# YAML anchors, aliases and merge keys are not supported.
# This file belongs to this account only: only this account runs the Broker
# and reads or writes the file.
```

The file groups its keys into sections. The `broker` section comes between this opening comment and `pairing`, and the `topics`, `directory`, `send`, `link`, `update`, `log` and `files` sections follow it. The excerpt below omits them and shows the `pairing` section:

```yaml
pairing:
  # Unmatched pairing requests allowed per source per minute; each relay is limited to 4 times this and all sources together to 10 times this, and static-key matches count only through a relay.
  max_attempts_per_minute: 10
  # Failed verifications allowed before a one-time pairing key is invalidated.
  max_failures: 5
  # Static pairing key of 16 to 128 characters; a non-empty value takes effect.
  # static_key: ""
  # Fill in 16 to 128 random characters, for example the output of `openssl rand -hex 32`. An empty value leaves the static key unset.
```

## Relay entries

Relay entries do not live in the configuration file. A user Broker keeps them in `~/.peers/relays.yaml` and a system Broker in `/etc/peers/relays.yaml`, beside the configuration file; an embedded Broker keeps them in `P/relays.yaml` inside its persistence directory. A missing file means the Broker has no relay entry, and nothing moves entries from the configuration file, so create the file when it does not exist. A file that peers creates has the configuration file's owner, group and mode; with no configuration file it belongs to the caller with mode `0600`. Changing an entry needs write permission on `relays.yaml`, and reading entries needs read permission. The installation does not create the file.

The file is one YAML document with a top-level `relays` mapping, in the same entry format and with the same rules as the configuration file: at most 1 MiB, and no YAML anchors, aliases or merge keys. A commented example, the one the configuration file template used to carry, is:

```yaml
# relays:
#   home:
#     # The relay's host or host:port; the port defaults to 443.
#     address: relay.example.net
#     # The relay API key this Broker presents: prk_ followed by 52 characters, or api_key_env: the name of the environment variable that holds the key; replace the placeholder with a real key or the variable's name.
#     api_key: REPLACE-WITH-RELAY-API-KEY
#     # Whether this Broker keeps a relay registration at the relay.
#     register: true
#     # Whether this Broker accepts the relay's self-signed certificate that names its host; false verifies the certificate against public certificate authorities.
#     trust_self_signed: false
#   ci:
#     address: relay.example.com:7443
#     api_key_env: PEERS_RELAY_API_KEY_CI
#     register: false
```

Removing one leading `# ` from every line turns it into a relays file; fill in real addresses and API keys or variables before relying on it. The entry keys are in the [Keys](#keys) table below.

An entry has exactly one of `api_key` and `api_key_env`. `api_key_env` names an environment variable of the Broker process whose value is a relay API key; a system or user Broker reads it from its own environment at start and again at each reload of `relays.yaml`, and leaves the variable set. An unset, empty or malformed variable refuses the start, or at a reload keeps every current entry and writes an error to the run log, naming the entry and the variable and never the value. A service gives its Broker the variable in a systemd drop-in with `Environment=` or `EnvironmentFile=`, or in launchd's `EnvironmentVariables`; see [Pair two hosts through a relay]({{< relref "/docs/guides/pair-through-relay" >}}).

The Broker watches `relays.yaml` as it watches the configuration file. A valid change, made by hand or by `peers relay`, takes effect while it runs; an invalid file keeps every current entry and writes an error to the run log.

A `relays` section left in the configuration file is ignored: the Broker neither reads nor validates it, so the section never refuses the start, and it stays in the file byte for byte. The run log carries one warning naming `relays.yaml`, and `peers-broker status` prints an `ignored:` line naming the configuration file and the relay entries file. The relay entry commands never read the section. To move the entries by hand, create `relays.yaml` beside the configuration file with that file's owner, group and mode, move the `relays` section into it unchanged, and delete the section from the configuration file. A running system or user Broker adopts both changes, and an embedded Broker reads them at its next start.

An embedded Broker reads its entries only from `P/relays.yaml`; `--relay` options replace them and are written there with `api_key_env` naming `PEERS_RELAY_API_KEY_<NAME>`, only when they differ from what the file holds. An entry there that holds `api_key` refuses the start with `relay entry <name> in <path> stores its relay API key; a persistence directory stores none: replace api_key with api_key_env naming the variable that holds the key, for example with peers relay change <name> --dir <P> --key-env <variable>`. A `relays` section in `P/config.yaml` is ignored with the same warning. Between sessions, `peers relay add`, `change`, `remove` and `list` given `--dir P` edit and read `P/relays.yaml` under the directory's lock; entries changed with `--dir` write `api_key_env` and never `api_key`.

## Keys

| Key | Type | Default | Meaning | `set_config`, `peers-broker config set` |
|---|---|---|---|---|
| `broker.alias` | string | derived | The alias this Broker reports, shown by every Broker in this Broker's display addresses and sender fields; not unique and locating nothing. Derived from the hostname and, for a user Broker, the account when not set. 1 to 24 characters from letters, digits, `.`, `-` and `_`. Any value meeting these rules is accepted, also one a peer reports. The default is described below the table. | Yes |
| `broker.public` | boolean | `false` | Whether this Broker publishes a broker card and is visible to the whole connected network. | Yes |
| `broker.listen` | string | `:17443` | The address and port to bind, written `host:port`, `:port` or `[v6]:port`. An empty host means every local address; an empty string means do not listen. | Yes, except under `--listen` |
| `broker.advertise` | string | empty | Replaces the automatically detected advertised address. Accepted forms are empty, `host`, `host:port` and `:port`. `host` takes the listen port; `:port` takes the addresses of the default-route interfaces and requires listening on every address. A non-empty value requires a listen address. | Yes |
| `broker.advertise_extra` | string list | empty | Extra advertised addresses to add. Each item is `host` or `host:port`; an item without a port uses the port in `broker.advertise` when it has one, otherwise the listen port. Requires a listen address. | Yes |
| `broker.address_check_interval` | duration | `1m` | How often the Broker re-reads the host's local addresses. | Yes |
| `broker.local_socket_group` | string | empty | The group that owns the system Broker's local socket. Empty keeps the runtime directory's group. The group must exist in the account database; the value must not contain whitespace, `:` or `/`. Ignored by a user Broker. | Yes |
| `broker.local_socket_mode` | string | `0666` | The file mode of the system Broker's local socket, written as 3 or 4 octal digits. A user Broker always uses `0600`. | Yes |
| `broker.offline` | boolean | `false` | Whether this Broker refuses messages from other hosts. Links and the directory keep working, and a change applies while the Broker runs. | Yes |
| `broker.max_agents_per_account` | integer | `256` | The number of agents one account may hold on this Broker at one time. A registration that would create a further agent fails, stating the limit; a registration that joins an agent the account already holds does not count. A change applies to agents created afterwards and ends no registration. | Yes |
| `broker.session_scan_interval` | duration | `30s` | How often the MCP adapter of the Claude Code agent type rereads its own session registry record and reports a change of its name, status or session id. Valid from `5s` to `1h`. Applies to registrations completed after the value is set. | Yes |
| `pairing.static_key` | secret string | empty | A pre-provisioned static pairing key, 16 to 128 characters. The key is active as soon as it is set. Generate one with `openssl rand -hex 32`, which produces 64 hexadecimal characters. | No, file only |
| `pairing.max_failures` | integer | `5` | Failed verifications allowed before a one-time pairing key is discarded. | Yes |
| `pairing.max_attempts_per_minute` | integer | `10` | Unmatched pairing requests allowed per source per minute, where a source is one IPv4 address, one IPv6 /64 or, for a request that arrives through a relay, the relay together with the dialer tag the relay gives the dialing relay user. All requests through one relay are limited to 4 times this and all sources together to 10 times this, both fixed factors. Requests matched by the static key do not count, except when they arrive through a relay. | Yes |
| `relays.<name>.address` | string | required | The relay's `host` or `host:port`; a missing port means 443. Two entries whose canonical addresses are equal are invalid. | No; `peers relay` in `relays.yaml` |
| `relays.<name>.api_key` | secret string | none | The relay API key this Broker presents to the relay on every connection: `prk_` followed by 52 characters, or the value of the variable named by `api_key_env`; each entry has exactly one of `api_key` and `api_key_env`. A key of another form, or an entry with both or neither, is invalid; a persistence directory's entry may not have `api_key`. | No; `peers relay` in `relays.yaml` |
| `relays.<name>.api_key_env` | string | none | The name of the environment variable of the Broker process that holds the relay API key, matching an ASCII letter or `_` followed by up to 127 ASCII letters, digits or `_`; exclusive with `api_key`. The variable is read at start and, on a system or user Broker, at each adoption of `relays.yaml`, and an embedded Broker removes it from its environment once read. The name is not secret, and `get_config` and `peers-broker config get` return it. | No; `peers relay` in `relays.yaml` |
| `relays.<name>.register` | boolean | `true` | Whether this Broker keeps a relay registration at the relay and advertises its relay address there; at most 4 entries may be `true`. Dialing through the relay does not depend on it. | No; `peers relay` in `relays.yaml` |
| `relays.<name>.trust_self_signed` | boolean | `false` | Whether this Broker accepts the relay's self-signed certificate when it names the relay's host and is within its validity period. With `false`, a relay whose certificate does not verify against the public certificate authorities is refused. A leftover `relays.<name>.fingerprint` is no longer used and is ignored, with a warning. | No; `peers relay` in `relays.yaml` |
| `topics.auto_join` | boolean | `true` | Whether sessions join their default topics automatically. The key applies when a session starts new; a Claude Code session continued by `claude --resume`, `claude --continue` or a move to a background session keeps its earlier topics instead of rejoining the default ones, and a default topic it left stays left. | Yes |
| `directory.reconcile_interval` | duration | `10m` | How often paired Brokers reconcile their directories. | Yes |
| `directory.max_records` | integer | `1000` | Maximum number of records in the directory. | Yes |
| `directory.max_records_per_link` | integer | `250` | Maximum number of records accepted over one link. | Yes |
| `directory.max_topics_per_publisher` | integer | `16` | Maximum number of public-topic declarations and records of unknown kind from one publisher. Broker cards and revocations do not count. | Yes |
| `send.link_retries` | integer | `5` | Deprecated; no longer used. Kept so that existing configuration files stay valid. | Yes |
| `send.link_backoff` | duration | `500ms` | Deprecated; no longer used. Kept so that existing configuration files stay valid. | Yes |
| `send.request_timeout` | duration | `20s` | Total time budget for one send, counted from when the Broker receives the call and covering every wait for a link or a roster and every resend. A send to a peer this Broker holds as unreachable fails at once instead. A `send_message` call waits at most 30 seconds regardless; when the key is set above that, the Broker ends the send one second before the tool's deadline and returns its own result. | Yes |
| `send.inbox_retries` | integer | `2` | Retries when the inbox write definitely did not happen. | Yes |
| `send.inbox_backoff` | duration | `200ms` | Wait between inbox write retries. | Yes |
| `send.inbox_timeout` | duration | `5s` | Deadline for one inbox write. | Yes |
| `send.dedupe_window` | duration | `5m` | How long entries stay in the duplicate-message table. | Yes |
| `link.dial_timeout` | duration | `5s` | Connection deadline for each address while dialing. A `connect_broker` call waits at most 50 seconds regardless; when the key is set long enough to push a pairing past that, the tool's own deadline ends the call first and also applies to the Broker, so the Broker stops the pairing when the tool gives up. The call returns `Not connected`, and a pairing already under way may have completed, so check with `list_brokers`. It also bounds how long the first tool call of an embedded Broker's session that starts before the outcome of headless pairing is known waits for that outcome. | Yes |
| `link.reconnect_min` | duration | `1s` | Initial backoff when re-establishing a link. | Yes |
| `link.reconnect_max` | duration | `1m` | Maximum backoff when re-establishing a link. | Yes |
| `link.reconnect_grace` | duration | `2m` | How long a peer whose link went down stays reconnecting: its agents stay listed and addressable, a send to it waits for the link within `send.request_timeout`, and the dialer redials every `link.reconnect_min`. During it, the dialer tries the address the link last used first. After the period, the wait between attempts grows up to `link.reconnect_max`. After the period, a send to the peer fails at once until a link is established again. A change applies to links that go down after it. | Yes |
| `link.redial_for` | duration | `10m` | How long the dialer keeps redialing a peer it has no link with, counted from when the link went down, when the Broker started, when the peer's card was added with this side as the dialer, when a pairing completed without a link, when `peers broker connect <broker>` or `connect_broker` given `broker` asked for a redial, or, after the dialer stopped, when a relay the peer can be reached through became usable again. After it the dialer stops redialing: the peer stays paired and is listed with the link state `stopped`, and the link returns when the peer connects in, on `peers broker connect <broker>`, or when such a relay becomes usable. Must not be less than `link.reconnect_grace`. A change applies to redial periods that begin after it. | Yes |
| `link.keepalive_interval` | duration | `15s` | Keepalive probe interval. An interval below 10 seconds is raised to 10 seconds. | Yes |
| `link.keepalive_timeout` | duration | `10s` | Deadline for a keepalive reply. | Yes |
| `link.direct_probe_interval` | duration | `5m` | The interval at which the side that opened a relayed link's current connection tries the peer's direct addresses. `0` turns the probe off; a negative value is invalid. | Yes |
| `log.level` | string | `info` | Run log level: `debug`, `info`, `warn` or `error`. | Yes |
| `log.audit_max_mib` | integer | `10` | The size in MiB an audit file may reach before the Broker rotates it. `0` turns rotation off; valid from 0 to 1024. A change applies at the next write. | Yes |
| `log.audit_keep` | integer | `5` | The number of rotated audit log generations kept beside the audit file. Valid from 1 to 100. A change applies at the next write. | Yes |
| `update.check` | boolean | `true` | Whether the Broker periodically checks GitHub for a newer formal release. When false, the Broker sends no check requests. | Yes |
| `update.check_interval` | duration | `24h` | How often the Broker checks for a newer release. The minimum is `1h`. | Yes |
| `files.receive_dir` | string | empty | The receiving directory of file transfers. Empty means `.peers-received` under the receiving adapter's working directory; a relative value resolves against that directory. | Yes |
| `files.receive_quota_mib` | integer | `10240` | The limit in MiB on the regular files directly in the receiving directory, each counted at its allocated size and a part file of an accepted transfer at its offered size if larger. Valid from 1 to 1048576. | Yes |
| `files.min_free_mib` | integer | `1024` | The free space in MiB that must remain on the receiving directory's file system after a received file. `0` or more. | Yes |
| `files.no_write_dirs` | string list | `[/etc, /usr, /bin, /sbin, /lib, /lib32, /lib64, /boot, /System, /Library, /private/etc, ~/.ssh, ~/.gnupg, ~/.aws, ~/.config, ~/.local, ~/.bashrc.d, ~/.zshrc.d, ~/.ipython, ~/.mozilla, ~/.vscode, ~/.cursor, ~/.peers, ~/.claude, ~/.codex, ~/Library/LaunchAgents, .git, .claude, .github, site-packages]` | Directories in or below which no receiving directory may lie. An entry is an absolute path, a `~/` path, or one directory component without `/`. | Yes |
| `files.never_send` | string list | `[/proc, /sys, /dev, ~/.ssh, ~/.gnupg, ~/.aws, ~/.azure, ~/.kube, ~/.docker/config.json, ~/.config/gcloud, ~/.config/gh, ~/.config/op, ~/.netrc, ~/.git-credentials, ~/.npmrc, ~/.pypirc, ~/.cargo/credentials.toml, ~/.password-store, ~/.local/share/keyrings, ~/.peers, ~/.claude/.credentials.json, ~/.codex/auth.json, /etc/peers, /var/lib/peers, /etc/shadow, /etc/ssh]` | Paths never sent, with everything below them. Each entry is an absolute path or a `~/` path. | Yes |
| `files.accept_from` | string list | `['*']` | Senders whose offers reach the receiving agent; the Broker evaluates it for each offer, and every offer that passes still waits for the agent's accept. Each entry is resolved to a full fingerprint and, for an agent entry, a full agent ID when the configuration loads or `set_config` sets it, and offers match only the resolved values. | Yes |
| `files.offer_lifetime` | duration | `30m` | The lifetime of an offer made or held. Positive. After its deadline both Brokers keep it for 30 seconds more as an expiring entry: that entry accepts only the receiving side's decline with reason `expired`, or a result `expired` or `cancelled` from either side, which ends it, is forwarded and is not audited; it refuses an accept or any other message with `invalid_argument` and `file_transfer_refused`; when the 30 seconds pass it ends as `expired`, while it still counts against the open-offer limits and still shows as `offered` in `list_transfers`. | Yes |
| `files.resume_window` | duration | `5m` | How long an accepted transfer survives after its last verified progress, or after its accept before any. Positive. | Yes |
| `files.stall_timeout` | duration | `2m` | How long an accepted transfer's verified offset may stay unchanged before the transfer fails with `connection_lost`. Positive. | Yes |
| `files.bandwidth` | integer | `16777216` | Bytes per second per file-transfer connection toward the receiving agent that this Broker forwards between two Brokers, with 64 KiB/s toward the sending agent; transfers between two agents of one Broker are not limited. At least 1. | Yes |

The update check contacts GitHub. [Security model]({{< relref "docs/security" >}}) describes what it sends and what it receives. `peers update` also contacts GitHub, but only when you run it.

When `broker.alias` is not set, a system Broker uses the first segment of the system hostname, the part before the first `.`. A user Broker uses that segment, a `.` and the name of the account that runs it, for example `workstation` and `workstation.alice`. The alias does not depend on the listen address, the listen port or the advertised addresses. A character outside the alias character set is replaced with `-`. When the account name cannot be found or is empty, the decimal uid takes its place, for example `workstation.1000`. When the hostname cannot be read or is empty, the hostname part is `broker`. An alias longer than 24 characters is shortened first in its hostname part, which keeps at least 1 character, and, if it is still too long, then in its account part. After shortening, trailing `.` and `-` are removed; when the account part is the uid, it is the uid that is shortened. Set `broker.alias` to choose the alias yourself.

An embedded Broker, the Broker inside a `peers mcp --embedded-broker` process (see [`peers mcp`]({{< relref "/docs/reference/cli" >}}#peers-mcp)), reads no configuration file of a deployment level and watches no file for changes. It holds `broker.listen`, `broker.advertise`, `broker.advertise_extra`, `broker.local_socket_group` and `broker.local_socket_mode` at an empty value, because it listens on no address and serves a local socket pair inside its own process; a value for one of them in its persistence directory is ignored with a warning that names the key, and `set_config` refuses each with `an embedded Broker listens on no address and has no local socket; <key> cannot be set`. It holds no static pairing key: a value for `pairing.static_key` in the persistence directory is ignored with a warning that names the key. With `--persist-dir` P, it reads `P/config.yaml` once at start and keeps every other key from it; its relay entries are in `P/relays.yaml`, which `--relay` options replace, and a `relays` section in `config.yaml` is ignored with the same warning. A change another writer makes to either file during a run is not adopted. Between sessions, `peers-broker config set … --dir P` changes `P/config.yaml`. Without a persistence directory, every key takes its default or the value `set_config` sets, and every record stays in memory. `log.audit_max_mib` and `log.audit_keep` apply to `P/state/audit.log`; without a persistence directory the embedded Broker accepts them and they have no effect.

## Types and constraints

- A duration is a string in Go duration syntax, for example `10m`, `500ms`, `1s` or `1h30m`. Durations must be greater than zero, except `link.direct_probe_interval`, which accepts `0` to turn the direct probe off.
- Integers must be greater than zero, except `send.link_retries` and `send.inbox_retries`, which accept `0`, and the audit keys: `log.audit_max_mib` accepts `0` to `1024`, where `0` turns rotation off, and `log.audit_keep` accepts `1` to `100`. `files.min_free_mib` accepts `0` or more; `files.receive_quota_mib` accepts `1` to `1048576`; `files.bandwidth` accepts at least `1`.
- A relay entry's `api_key_env` is an ASCII letter or `_` followed by up to 127 ASCII letters, digits or `_`. A name that has the form of a relay API key is refused as a key given in place of a variable name, and the error does not repeat it.
- A `files.no_write_dirs` or `files.never_send` entry is an absolute path or a `~/` path, and `files.no_write_dirs` also accepts one directory component without `/`, such as `.git`. A `files.accept_from` entry is `name [<id>]@<fingerprint>`, `*@<fingerprint>` for every agent of one Broker, or `*` for every sender, where `<id>` is 6 to 64 lowercase hexadecimal digits and `<fingerprint>` is a full fingerprint or its prefix of 12 to 64 digits. Write a list with an entry that begins with `*` quoted, for example `['*']` or `['*@<fingerprint>']`. All three lists may be empty. A `files.accept_from` entry with a fingerprint prefix or an agent's short identifier resolves to the full fingerprint and the full agent ID when the configuration loads or `set_config` sets it; an offer matches only the resolved values, and an agent entry's name must be in normalized form. `set_config` refuses an entry naming no Broker or agent this Broker knows, or more than one, with `invalid_argument` and writes nothing. An entry in the configuration file that does not resolve matches no sender.
- `link.reconnect_max` must be greater than or equal to `link.reconnect_min`, `link.keepalive_timeout` must be less than `link.keepalive_interval`, and `link.redial_for` must be greater than or equal to `link.reconnect_grace`. Changing one key of a pair is checked against the other.
- `broker.listen` is written `host:port`, `:port` or `[v6]:port`; the port is 1 to 65535. Setting a different value probes the address, and an address that cannot be bound is rejected. On a system Broker, a port below 1024 takes effect only while the configuration file can be written by root alone. When a group or others can write the file, a Broker started in the foreground fails to start, and one running as a service enters a local-only degraded run; `chmod g-w <path>` or a port of 1024 or higher fixes it. A request from root through `set_config` or `peers-broker config set` that sets a port below 1024 is refused while the file is writable by an account other than root, and the error says what the file must be and gives the same two remedies. A request from an account other than root is refused outright, with `changing broker.listen to a port below 1024 requires root`. A refused start or hot reload names the current `broker.listen` value and asks root to check that it is the intended one before narrowing the permissions, because an account able to write the file may have set it. [Manage a Broker by file permission]({{< relref "management-permissions.md" >}}#the-admin-group) describes the rule.
- `broker.advertise` and `broker.advertise_extra` require a listen address, and a port-only `broker.advertise` also requires listening on every address. The host in each is an IP address or a domain name: an IP address is not a wildcard address, an IPv6 address is written in brackets and carries no zone, and a domain name is dot-separated labels of 1 to 63 bytes each, made of ASCII letters, digits, `-` and `_`, with no label starting or ending with `-`, at most 253 bytes overall and at most one trailing dot. A value that breaks this rule fails to load, and `set_config` and `peers-broker config set` refuse it too, with an error such as `invalid value: <key>: host "<host>" is not a valid host name`; an IPv6 address without brackets gives `invalid value: <key>: IPv6 addresses must be written in brackets`, where `<key>` is the key that was set, `broker.advertise` or `broker.advertise_extra`.
- The configured advertised addresses, including the implicit one for a specific listen address, may hold at most 8 entries. Addresses taken from the default-route interfaces are dropped from the end when the list would exceed 8; configured entries are all kept.
- `broker.local_socket_group` must name a group that exists; startup fails when it does not, even with `--allow-degraded`.
- `broker.local_socket_mode` accepts 3 or 4 octal digits, up to `0777`.
- `broker.max_agents_per_account` accepts 1 to 16384.
- `broker.session_scan_interval` accepts `5s` to `1h`.
- `pairing.static_key` accepts 16 to 128 characters; an empty value means no static key.
- `update.check_interval` must be at least `1h`.

A value that fails a check is rejected, and the configuration remains as it was. At startup, a file that cannot be read or parsed, or a value that fails a check, stops the Broker, in the foreground and as a service alike. Only an unavailable data directory, its state directory included, or audit log leads to the diagnostics-only degraded run; a state directory that is a symbolic link, is not a directory or belongs to another account counts as unavailable.

## File format and limits

The file is one YAML document. It does not accept YAML anchors, aliases (`&name`, `*name`) or merge keys (`<<`), and mappings and sequences may nest at most 32 levels deep. The file may be at most 1 MiB. A file that breaks one of these rules cannot be loaded:

- `config file parse error: anchors and aliases are not supported at line <line>, column <column>`
- `config file parse error: merge keys are not supported at line <line>, column <column>`
- `config file parse error: nesting is deeper than 32 levels at line <line>, column <column>`
- `cannot read <path>: the file is larger than 1 MiB`

At startup, any of these stops the Broker, with or without `--allow-degraded`. During a run, a reload that hits one of them keeps every current value and writes the error to the run log. `set_config` and `peers-broker config set` fail when the file cannot be parsed, and the configuration stays as it was.

## Changing the configuration

`set_config` takes the new value as text and returns the old and new values. `peers-broker config set` does the same from the terminal and follows the same rules. When either changes a key that the template left commented out, it uncomments that line at the same position and writes the new value, leaving the rest of the file unchanged. When the file does not exist, the file it creates holds only that key. Neither can change `pairing.static_key`, and neither can change `broker.listen` while the Broker runs with `--listen`. Neither `set_config` nor `peers-broker config set` changes a relay entry: entries are added, changed and removed with [`peers relay add`, `change` and `remove`]({{< relref "/docs/reference/cli" >}}#peers-relay-add) or by editing `relays.yaml`. A change to `update.check_interval` does not interrupt the current check cycle and applies from the next one. Setting `update.check` to false stops the checks and clears the reported version. When the file is edited by hand, the Broker applies the valid changes; a key whose value is invalid keeps its old value and the Broker writes an error to its log.

The file locations and their permissions are listed under [Files and paths]({{< relref "docs/reference/files" >}}). Which topics sessions join by default is described under [Project configuration file]({{< relref "docs/reference/project-config" >}}).
