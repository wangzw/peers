---
title: Pair two hosts through a relay
linkTitle: Pair through a relay
weight: 8
description: "Pair two Brokers that cannot reach each other directly by joining them through a relay both can reach, then check the relayed link and its return to direct."
---

A relay joins two Brokers that cannot reach each other directly. It is not a Broker and has no trust in either one: it copies the bytes of the link, which runs end to end between the two Brokers, so it cannot read or alter them. Each Broker authenticates to the relay with a relay API key its user holds.

## When to use it

Use a relay when neither host can reach the other directly, for example when both are behind NAT. If one host can reach the other, [Pair two hosts]({{< relref "pair-hosts.md" >}}) is enough and no relay is needed.

## Before you start

- Both Brokers are running and are not yet paired. Each runs a release that supports relays; a Broker from a release without relay support cannot pair through one.
- Each user holds a relay API key for the same relay. The relay's administrator creates the user with `peers-relay user add <user>` and issues the key with `peers-relay key issue <user>`; the key is shown once, so the administrator hands it over outside `peers`. A user who runs the relay too does both on the relay host. [Create relay users and keys]({{< relref "run-relay.md" >}}#create-relay-users-and-keys) covers the commands.
- Each Broker's `relays.yaml` names that relay with the user's key, as the next section describes. Both entries name the same relay; the entry names themselves are local labels and need not match.
- Both hosts can reach the relay. Neither host needs to reach the other.
- The account running each session or command has write permission on its Broker's `relays.yaml`.
- A user Broker keeps its files in `~/.peers`, and that directory has mode 0700. The Broker creates it so on its first start. Whoever creates it before that, for example to write the configuration file first, runs `mkdir -m 700 ~/.peers`, which stays good practice: at start the Broker tightens `~/.peers`, `~/.peers/state` and the files it keeps there to `0700` and `0600` when they belong to the running account and grant the group or others any permission, writing one warning per path. It still refuses a symbolic link, a path of the wrong type or one owned by another account, naming it. [Configuration keys]({{< relref "/docs/reference/configuration" >}}) states the permissions.
- The two users have a trusted channel outside `peers` for the pairing key. [The security model]({{< relref "/docs/security" >}}) explains why the key must not pass through an agent.

## Add a relay entry

Add the entry with `peers relay add`, which edits the Broker's relay entries file for you. That file is `relays.yaml` beside the configuration file: `~/.peers/relays.yaml` for a user Broker and `/etc/peers/relays.yaml` for a system Broker, and it keeps the configuration file's owner, group and mode; a system Broker's belongs to root, with the admin group able to write it ([Manage a Broker by file permission]({{< relref "management-permissions.md" >}}) covers that group). The command writes the file directly, so run it as root or as the file's owner; an admin group member edits the file by hand instead:

```sh
peers relay add home --address relay.example.net --key-file -
```

`<name>` is a local label shown in the Relays table and in `list_brokers`, and `--address` is the relay's host, followed by `:<port>` when the relay does not listen on port 443. `--key-file -` reads the relay API key from standard input: at a terminal the command prompts `Relay API key: ` and reads the line without echoing it. No option takes the key itself. `--key-file <path>` instead names a file of mode 0600, and the command refuses a file that other accounts can read or write, naming `chmod 600`. `--key-env <variable>` instead names an environment variable of the Broker process that holds the key: the entry then stores `api_key_env: <variable>` and the variable's name rather than the key. An entry has exactly one of `api_key` and `api_key_env`; the variable is read from the Broker's environment at start and at each reload of `relays.yaml`, and an unset, empty or malformed variable refuses the start or keeps the current entries at a reload, naming the entry and the variable, never the value. `--register` defaults to true; `--register=false` adds the entry with registration off, which still lets this Broker dial through the relay but registers nothing and advertises no relay address. `--trust-self-signed` accepts a self-signed certificate; leave it off for a relay whose certificate a public certificate authority issued.

A system or user Broker leaves the variable in its process environment, so a service gets it from the service manager. On Linux, add a drop-in with `Environment=` or `EnvironmentFile=`, which `peers-broker install` does not write and an update keeps:

```sh
systemctl --user edit peers.service
```

For the system service, run `sudo systemctl edit peers.service`. In the drop-in, set the variable, using `EnvironmentFile=` for a secret because `systemctl show` prints a unit's `Environment=` settings to every local account. At the system level, root creates `/etc/peers/relay.env` with mode 0600, and the drop-in names it:

```ini
[Service]
EnvironmentFile=/etc/peers/relay.env
```

At the user level the file belongs to the account and has mode 0600, and the drop-in names that file instead. The file holds one variable per line, for example `PEERS_RELAY_API_KEY_HOME=prk_…`. On macOS, add the variable to the `EnvironmentVariables` dictionary in the service definition that `peers-broker install` writes, `~/Library/LaunchAgents/io.github.wangzw.peers.plist` for a user Broker, and `peers-broker install` does not write it for you. Restart the Broker after the change.

When the Broker runs, the command waits for it to adopt the change and reports the outcome. A successful add prints `The Broker adopted it; relay home is registered.` and exits 0. With registration off it waits for the Broker to confirm the key: when the relay reports the entry's relay user it prints `The Broker adopted it; relay home is registration off and the relay accepted its key.` and exits 0; when the Broker stops using the relay it prints `The Broker adopted it; relay home is registration off: <detail>.` and exits 1, and otherwise it keeps waiting through the Broker's retries as `peers relay add` describes. When the Broker does not adopt the change in time, or the outcome fails or is still pending, it exits 1; the entry stays in the file and `peers-broker status` shows why.

`peers relay change home` changes the fields you name (`--address`, `--key-file`, `--key-env`, `--register=<bool>`, `--trust-self-signed=<bool>`); `--key-env` replaces a stored key with a variable name and `--key-file` replaces a variable name with a key. `peers relay remove home` removes the entry, and `peers relay list` shows each entry's address, registration and self-signed settings, that its key is set or `env:<variable>` when the entry names a variable, and its relay state. No tool changes a relay entry, and neither does `peers-broker config set`.

Alternatively, add the entry by editing `relays.yaml` by hand; a Broker adopts a file created or edited while it runs. When the file does not exist (the installation does not create it), create it with the configuration file's owner, group and mode, or with mode 0600 as the account's own file when there is no configuration file. A user Broker's configuration file is mode 0600, so at the user level that is:

```sh
touch ~/.peers/relays.yaml
chmod 600 ~/.peers/relays.yaml
```

Under the top-level `relays` mapping, an entry looks like this:

```yaml
relays:
  home:
    address: relay.example.net
    api_key: "prk_…"
    register: true
    trust_self_signed: false
```

`<name>` is a local label shown in the Relays table and in `list_brokers`. `address` is the relay's host, followed by `:<port>` when the relay does not listen on port 443. An entry has exactly one of `api_key` and `api_key_env`. `api_key` is the relay API key the relay administrator gave the user; no command and no tool shows it, and setting or replacing it takes effect without a restart. `api_key_env` names an environment variable of the Broker process that holds the key: an ASCII letter or `_` followed by up to 127 ASCII letters, digits or `_`. The name is not secret, and `peers relay list` shows it as `env:<variable>`. `trust_self_signed` stays `false` for a relay whose certificate is issued by a public certificate authority, which the Broker verifies for the relay's host. Set it to `true` only for a relay you know presents a self-signed certificate, such as one you run yourself: the Broker then accepts a self-signed certificate that names the relay's host and is within its validity period, and remembers nothing about it. Neither `peers-broker config set` nor the tools can change it. A `fingerprint` key left in an entry is no longer used and is ignored; the Broker logs a warning, and `peers-broker status` lists the key until you remove it. `register: true` keeps a relay registration at the relay and advertises this Broker's relay address there; `register: false` still lets this Broker dial through the relay, but it registers nothing and advertises no relay address. At most four entries may set `register: true`. [Configuration keys]({{< relref "/docs/reference/configuration" >}}) lists every key and its default. A `relays` section left in the configuration file is not read: the Broker ignores it with a warning in its run log and in `peers-broker status`, so move the entries into `relays.yaml` and delete the section from the configuration file.

## Reach the relay through an HTTP proxy

Every connection a Broker opens to a relay uses the HTTP proxy the environment names, as an HTTP `CONNECT` tunnel. Select it with `HTTPS_PROXY`, or `https_proxy` when the first is unset; `HTTP_PROXY` is not used, because every relay connection is HTTPS. `NO_PROXY` (or `no_proxy`) lists the hosts, domain suffixes, `host:port` pairs and CIDR ranges that go direct, and `*` sends everything direct; a loopback relay and `localhost` always go direct, as Go's proxy rules decide. The proxy URL's scheme is `http` or `https`, user and password may be in the URL and are sent as `Proxy-Authorization: Basic`, and SOCKS proxies are not supported: a value that cannot be parsed, or that names another scheme, a bare `http://` or `https://` among them, makes every relay dial fail with a sentence naming the variable, never its value. The variables are read once when the Broker starts, so a change needs a restart.

TLS to the relay runs inside the tunnel, end to end, and the Broker checks the relay's certificate exactly as it does on a direct connection, so a proxy that intercepts TLS fails that check. The proxy sees the relay's host and port, when each connection opens and how many bytes it carries, and the `CONNECT` request's credentials; it does not see inside the relay's TLS, so it learns nothing of the relay API key, the link or its content.

A failed proxy step is that relay's detail: the relay state of `peers-broker status`, the `relays` item of `list_brokers` and the reason a pairing through the relay fails all carry it. The status and list detail read `relay unreachable: <sentence>`, and a pairing's reason reads `relay unreachable: relay <name> (<host:port>): <sentence>`, where the sentence is one of `the proxy at <proxy host:port> could not be reached: <cause>`, `the proxy at <proxy host:port> refused the tunnel with status <code>`, `the proxy at <proxy host:port> requires authentication`, `<variable> holds a proxy URL with unsupported scheme <scheme>; only http and https are supported`, `the proxy named by <variable> could not be parsed`, or `the proxy at <proxy host:port> could not be verified: <cause>`. The sentence never carries a proxy credential or the proxy's own text. Every Broker behind one proxy connects from that proxy's address, so those Brokers share the relay's per-source limits, `relay.max_unauthenticated_per_source` among them. For each relay reached through a proxy, `peers-broker status` prints `relay <name>: reached through proxy <host:port>` below the Relays table and before the notice lines. With `--json`, that relay's item in the document gives `proxy`, the proxy's host and port, and a relay reached directly leaves the member out. The run log writes one `relay_proxy_reached` line when the Broker starts, or when an entry change selects a proxy for the relay: it carries the relay's name and the proxy's host and port, its message is `relay <name>: reached through proxy <host:port>`, and it carries no credential.

Set the variables for a service where the service keeps them, and restart the service to pick them up. On Linux, add a systemd drop-in, which `peers-broker install` and `peers update` leave untouched:

```sh
systemctl --user edit peers
```

For a system Broker, run `sudo systemctl edit peers`. In the drop-in, set:

```ini
[Service]
Environment=HTTPS_PROXY=http://proxy.example:3128 NO_PROXY=localhost,127.0.0.1,.internal
```

Then run `peers-broker restart`. An `Environment=` line written into the generated unit file itself is not kept by a reinstall or an update, so use the drop-in.

A unit's environment is readable by every local account: `systemctl show` prints its `Environment=` settings whatever the unit file's permissions, so a drop-in does not make a value secret. A proxy URL that carries a user and password therefore belongs in a separate file that only the service's account can read, named by `EnvironmentFile=`. At the system level, root creates `/etc/peers/proxy.env` with mode 0600, and the drop-in names it:

```ini
[Service]
EnvironmentFile=/etc/peers/proxy.env
```

The file holds the variables one per line:

```sh
HTTPS_PROXY=http://user:password@proxy.example:3128
NO_PROXY=localhost,127.0.0.1,.internal
```

At the user level the file belongs to the account and has mode 0600.

On macOS, add an `EnvironmentVariables` dictionary to the plist that `peers-broker install` writes, `~/Library/LaunchAgents/io.github.wangzw.peers.plist` for a user Broker, and `peers-broker install` and `peers update` keep its entries:

```xml
<key>EnvironmentVariables</key>
<dict>
	<key>HTTPS_PROXY</key>
	<string>http://proxy.example:3128</string>
	<key>NO_PROXY</key>
	<string>localhost,127.0.0.1,.internal</string>
</dict>
```

Then run `peers-broker restart`. A foreground `peers-broker run` uses the proxy variables of the shell that starts it. An embedded Broker uses the proxy variables of its MCP server process; [Run an embedded Broker]({{< relref "embedded-broker.md" >}}) says where to set them.

## Embedded Broker

An embedded Broker reads no deployment configuration file. Its relay entries come from `--relay` options in the session's MCP server configuration; with a persistence directory and no `--relay` option, they come from `P/relays.yaml` in that directory. An entry stored in a persistence directory names the environment variable that holds its key in `api_key_env` and never stores the key; a `--relay` option replaces the stored entries and is written with `api_key_env` naming `PEERS_RELAY_API_KEY_<NAME>`, where `<NAME>` is the entry name in upper case with `-` replaced by `_`, only when the entries differ from what the file holds:

```text
--relay <name>=<address>[,register=<true|false>][,trust_self_signed=<true|false>]
```

An entry set to register holds a relay registration at the relay and advertises the embedded Broker's relay address there, so another Broker can reach it and initiate pairing with it; `register` defaults to true. A card of a persistence directory lists its relay address at each relay whose entry is set to register, and a Broker that adds that card needs a relay entry for that relay to dial it, the dialer always and the acceptor at startup and on `peers broker connect <broker>`; `peers broker add` says so when no address in the card is usable from this side. A session that only initiates pairing can give its entry `register=false`, because pairing at a relay address needs only the entry and its key, not a registration. At most four entries may set register.

An entry that fails at startup makes every tool call that needs the Broker fail until the session restarts: an unset or empty key variable, a key in the wrong form, a stored entry that holds `api_key`, a duplicate entry name, an address that does not canonicalize, or more than four entries set to register. Between sessions, while no session holds the directory, `peers relay add`, `change` and `remove` given `--dir` change its `relays.yaml`; `peers relay change <name> --key-env <variable> --dir <P>` repairs an entry that stores a key. [Run an embedded Broker]({{< relref "embedded-broker.md" >}}#when-the-broker-fails-to-start) covers the startup failures and their texts, the key environment variable, and the rest of the embedded Broker's relay handling.

## Check the registration

On the side that should be reachable through the relay, check that `register` is `true` and that the relay state settles. The Relays table of `peers-broker status` lists each configured relay with its NAME, ADDRESS, STATE, USER, CONNECTIONS, SENT and DETAIL, the middle three being the relay user of the entry's key, its relayed connections against its limit and the bytes it has sent, as the relay last reported them. `peers relay list` lists the same entries with their state, and, to an account with read permission on `relays.yaml`, their file settings; the `relays` item of `list_brokers` carries `name`, `address`, `state` and `detail`. The state is one of four:

- `registered`: the Broker holds a relay registration at the relay, so a dialer can reach it there. DETAIL is empty.
- `registering`: the Broker is set to register and does not hold a registration yet; it keeps trying. DETAIL gives the latest failure without the relay's name and address, for example `relay unreachable: <cause>`, `relay certificate could not be verified: <sentence>`, or `relay refused: this relay user exceeded a limit: <limit> (<value>)`, and while the Broker waits it ends with `; next attempt at <time>`, or with `; the relay asked to wait until <time>; next attempt at <time>` when the relay asked for a wait, adding ` (the wait the relay asked for is capped at 10 minutes)` when the relay asked for more than 10 minutes. It is empty before the first failure.
- `registration failed`: DETAIL is one of `relay rejected the API key: the relay does not know this key; this relay is not used until its entry changes, with peers relay change <name> or in relays.yaml, or the Broker restarts` (and the same with `the key was revoked` or `the relay user of this key is disabled`), `its registration was superseded by another registration under the same identity; it is used again when its entry changes, with peers relay change <name> or in relays.yaml, or the Broker restarts`, or `the relay states that its address is <canonical>; relay entry <name> names it <address>, and the two must match; check that <canonical> is the relay you intend, and only then change the entry with peers relay change <name> --address <canonical>`. Get a valid key issued or stop the other registration under the same identity, then change the entry or restart the Broker; nothing retries until then.
- `registration off`: the entry sets `register: false`. DETAIL is `the latest dial through this relay failed: <message>` until a dial through the relay succeeds or the entry changes, `dials through this relay wait until <time> as the relay asked` while a dial wait runs, or, once dialing has stopped, `dialing through this relay has stopped: <the stop's text>`.

The Broker retries a `registering` relay on its own, back within a few seconds after a lost registration and with a growing wait otherwise, and never waits longer than 10 minutes for a relay that asks it to. A `registration failed` relay resumes only when its entry changes or the Broker restarts; no command and no pairing resumes it.

## Create the pairing key on the side that is registered

On the side whose relay state is `registered`, or which listens on an address the other side can reach, say “Create a pairing key.” and approve the call (the model calls `create_pairing_key`), or run:

```sh
peers key create
```

The result gives a one-time key and a paste-ready connect prompt. The key expires after 10 minutes, or after the validity chosen with `--expires-in` or `expires_in`, and stops working after one successful pairing. Among the shown addresses is this Broker's relay address, written `hostname(relay://<host:port>/<rendezvous id>)`. The name before the parentheses is the machine's system host name: the name the operating system reports for the machine, with every character other than letters, digits, `.`, `-` and `_` replaced by `-`. It is not `broker.alias`, so a container shows its own host name. It is the same for every address of the key, direct and relay. It is only there for the user to recognise the host and plays no part in the connection or in the Broker's identity. Inside the parentheses is the relay address a dialer uses, the relay's `host:port` and this Broker's rendezvous id there. The address is not secret and may travel separately from the key. Pass the prompt to the other host's user through the trusted channel, and do not let an agent forward the key or the prompt.

A Broker that does not listen can still create a key while it holds a relay registration; its shown addresses are then relay addresses only. A Broker that listens but whose direct addresses are all private addresses or local names, such as `192.168.1.10` or `host1.local`, shows its relay addresses first, so the prompt's `peers broker connect` command uses its relay address; [`peers key create`]({{< relref "/docs/reference/cli" >}}#peers-key-create) gives the rule.

## Connect from the other host

On the other host, paste the connect prompt into a session there and approve the call (the model calls `connect_broker`), or run:

```sh
peers broker connect relay://relay.example.net:443/<rendezvous id> --key <key>
```

The prompt includes this command with the address and key filled in. The address is a relay address `relay://<host:port>/<rendezvous id>`, or the same address inside `hostname(...)` exactly as the other side showed it. As with a direct address, the host name in that form is for the user and is not used for the connection. The result gives the accepting Broker's alias and fingerprint and the link's path: `peers broker connect` prints `Link established through relay <host:port>.` on its second line, and `connect_broker` returns `link_path` `relayed` with the relay in `relay_address`.

## Check the link

For a peer with an established link, `list_brokers` gives a `link_path` of `direct` or `relayed` and, for a relayed link, `relay_address`, the relay's `host:port`. `peers broker list` shows the same in its PATH column: `direct`, `relay <host:port>`, or `-` when no link is established. Both users should see the peer as `connected` with the path through the relay.

## Back to direct

While the link is relayed, the Broker that opened it tries the peer's direct addresses every `link.direct_probe_interval`: 5 minutes by default, and `0` turns the probe off. When one succeeds, the link moves to a direct connection without user action, and both users see PATH change from `relay <host:port>` to `direct`. A probe that finds no reachable direct address changes nothing, and the link stays relayed. If the relayed link drops, the dialer redials on its own: for `link.reconnect_grace` (2 minutes by default) it redials about every `link.reconnect_min` and tries the relay the link went through first, then the peer's direct addresses; after that each attempt tries the peer's direct addresses first and then the relay, with a growing wait between attempts. After a drop the dialer redials for `link.redial_for`, 10 minutes by default; a Broker that restarts dials the other through the relay when the other is registered there, and a dialer that stopped starts again when a relay entry for that relay is added or its address or relay API key changes, or when its registration at the relay returns.

## When pairing fails

Each reason names what happened. A pairing through a relay can fail with:

| Reason | What to do |
|---|---|
| `relay unreachable: relay <name> (<host:port>): <cause>` | The relay could not be reached. Check its address and that its service is running; nothing was sent to the other Broker. A cause `the relay does not speak relay protocol version 2` means the relay runs a release with another protocol version; `protocol error (<field>)` means the relay sent a value of a form the Broker does not accept, which the Broker names without showing it. |
| `relay certificate could not be verified: relay <name> (<host:port>): <cause>` | The relay's certificate did not pass the check, and the Broker sent the relay no key. The cause names the problem: the certificate is signed by an untrusted authority, does not name this host, or has expired or is not yet valid. If the cause says that the relay presents a self-signed certificate and this relay is yours, trust it with `relays.<name>.trust_self_signed: true` in `relays.yaml`; otherwise ask the relay administrator to give the relay a certificate from a public certificate authority, or check the address in the entry. |
| `relay rejected the API key: relay <name> (<host:port>): the relay does not know this key`, `...: the key was revoked`, `...: the relay user of this key is disabled` | Ask the relay administrator for a valid key and set it with `peers relay change <name> --key-file <path>`. The Broker stops using the relay until the entry changes or the Broker restarts. A key of a removed relay user is reported as unknown. |
| `no API key for the relay named in the address: <host:port> has no entry in relays.yaml; add one with peers relay add`, and the variant ending `; the relay of entry <name> (<entry address>) states that its address is <host:port>, and the addresses must match` | This Broker has no relay entry for that relay. Add one with the user's key; when the relay of another entry names itself by that address, that entry's address must use the relay's own spelling. |
| `target not registered at the relay: relay <name> (<host:port>)`, with the addition `; the relay states that its address is <canonical>, and relay addresses must use the spelling of the relay's own address` | The other Broker holds no relay registration there. Check its Relays table; it may still be `registering`, have `register: false`, or have lost its registration. |
| `the endpoint reached through relay <host:port> is not the Broker the address names; it presented fingerprint <fingerprint>` | The dialer stopped before it sent its certificate or any pairing material; no trust was established and neither side stores the other. The fingerprint it names is the identity that answered. Check the relay's host and port and the key, and initiate a new pairing. |
| `relay refused: this relay user exceeded a limit: relay <name> (<host:port>): <limit> (<value>)`, with `; retry after <duration>` when the relay states a wait | This relay user is over a limit at the relay. Wait as stated, or ask the relay administrator to raise the limit. The limit is one of `registrations`, `relayed connections`, `attempts per minute`, `pending dials to one relay user`, `share of one relay user's relayed connections` (shown without a value), `control-plane connections`, or `dials to this target per minute`. |
| `relay refused: this relay user's traffic quota is used up: relay <name> (<host:port>): until <RFC 3339 UTC>` | This relay user has used up its traffic quota for the current period. Wait until the stated time, or ask the relay administrator to raise the quota. |
| `relay is full: relay <name> (<host:port>) carries as many connections as it allows` | The relay carries as many relayed connections as it allows. Try again later, or ask the relay administrator to raise `relay.max_relayed_connections`. |
| `relay cannot join the connection at this time: relay <name> (<host:port>): <cause>` | The relay could not join the two data connections. The cause is one of `the target is at a limit of its relay user` (its relayed-connection limit or its traffic quota), `the target did not answer`, `the target declined`, `the data connection started too late`, `the data connection was already taken`, or `the other side did not connect`. Try again later; for a limit, ask the administrator to raise it. |

The limit on the share of one relay user's relayed connections is half the target relay user's `limits.relayed_connections`, rounded down and at least 1. A Broker's own relayed file-transfer connections through one relay, across all its peers, are at most half its relay user's `limits.relayed_connections` in the same way.

A pairing through a relay that this Broker has stopped using fails without contacting the relay. Its text is `relay rejected the API key: relay <name> (<host:port>): <cause>; this relay is not used until its entry changes, with peers relay change <name> or in relays.yaml, or the Broker restarts`, or `relay <name> (<host:port>) is not used: its registration was superseded by another registration under the same identity; it is used again when its entry changes, with peers relay change <name> or in relays.yaml, or the Broker restarts`. No request reaches the relay for such a pairing. A wait the relay asked for makes a pairing fail at once with that reason until it ends. A pairing that fails through a relay is not retried: no further connection for it reaches the relay until you initiate a new pairing.
