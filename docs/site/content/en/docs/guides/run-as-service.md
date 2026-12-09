---
title: Run the Broker as a service
linkTitle: Run the Broker as a service
weight: 7
description: "Run the Broker as a user or system service that starts at login or boot, keeps running across restarts and can be started, stopped and removed."
---

A session of an agent program connects to a Broker but never starts a service. You start a Broker in one of three ways: install it as a service, run it in a terminal, or let a session run an embedded Broker inside its own MCP server process, with no installation on the host ([Run an embedded Broker]({{< relref "embedded-broker.md" >}})). A service starts the Broker right away, starts it at login or at boot, keeps it running and brings it back after a machine restart.

The install command already installs and starts the service, so this page covers a manual installation or installing the service after `--no-service` or on a host without a service manager. The sections on stopping a Broker you started in a terminal and on uninstalling a service apply to every installation.

Every `peers service` command that installs, removes or controls a service takes its level from the account that runs it: run as root, `sudo` included, it acts on the system service, and run as any other account, on that account's user service. No command takes an option that selects a level; `sudo` is how you ask for the system service.

## Stop a Broker you started in a terminal

If you have run `peers service run` in a terminal for this account, stop it there before installing the service. The install fails while a Broker that this service did not start is answering, because that Broker holds the account lock.

## Install the user service

If the host already has a system Broker you can use, you do not need the user service.

Run the install command as the account that owns the sessions:

```sh
peers service install
```

The command writes the unit file or plist, enables the service and starts the Broker immediately. It waits up to 20 seconds for the Broker to answer; if it does not answer, the install fails and reports where the service logs go. Reinstalling replaces the running Broker with the new binary. The user installation must not run as root, because the unit belongs to one account. The install refuses a binary inside the temporary directory; this applies to both the user and the system installation.

When `~/.peers/config.yaml` does not exist, the install generates it as a template that lists every configuration key: keys with a fixed default are written out, and the remaining keys are comments with an example value or an empty placeholder. The file belongs to the account that runs the install and has mode `0600`; an existing file is left unchanged. The install summary's `config:` line ends with `(generated)` or `(kept)`. [Configuration keys]({{< relref "docs/reference/configuration" >}}) describes the generated file.

On Linux with systemd, the unit is `~/.config/systemd/user/peers.service` (or under `$XDG_CONFIG_HOME`). On macOS, the LaunchAgent is `~/Library/LaunchAgents/io.github.wangzw.peers.plist`, and the install must run in a graphical login session; a host without one uses the system service instead.

The unit or plist runs `peers service run --allow-degraded` as that account, so a Broker that cannot bind its listen address keeps serving this account in a local-only degraded run. It starts when the account logs in and restarts the Broker if it exits.

## Install the system service

The system installation runs as root and makes the Broker start at boot. Answering y to the install command's level question installs the binary and the service in one step, and so does running it as root; [Install `peers`]({{< relref "install.md" >}}) covers the question. The steps below do the two parts by hand. The script also asks whether to add the account that ran the install to the admin group. [The admin group]({{< relref "management-permissions.md" >}}#the-admin-group) covers the group, the answer and the options that control the question.

The service starts the binary as root, so install it owned by root and not writable by group or others, as below. The install does not check the binary or its directories for owner or write permission: an account that can write the binary or one of its directories can replace it and have it run as root at the next start. On Linux every account the system Broker serves must also be able to execute the binary and enter each directory above it. Use a directory that only administrators can write and every account can enter, such as `/usr/local/bin`:

```sh
VERSION={{< release >}}
sudo install -o root -g 0 -m 0755 peers-${VERSION}/peers /usr/local/bin/peers
sudo /usr/local/bin/peers service install
```

The install resolves symbolic links in the binary's path, writes the real path into the service definition and refuses a binary inside the temporary directory, then starts the Broker immediately.

On Linux the command writes `/etc/systemd/system/peers.service`, enables it and starts it. On macOS it writes and loads `/Library/LaunchDaemons/io.github.wangzw.peers.plist`. A system install also generates the configuration file at `/etc/peers/config.yaml` from the system template if it does not exist, owned by root, with group `peers` and mode `0660`; an existing file is left unchanged, and the install prints the command to assign it to the group. [The admin group]({{< relref "management-permissions.md" >}}#the-admin-group) covers the group.

## Uninstall a service

Run `peers service remove` as the same account to remove the user service. For the system service, run `sudo /usr/local/bin/peers service remove`. The command stops the Broker and removes only the service definition; the binary and the MCP registration stay. If no service is installed, it succeeds and reports that nothing is installed, so it can be run again safely. An account other than root whose user level has no service while the system level has one exits with code 1 and is told to run `sudo peers service remove`; [Command line]({{< relref "/docs/reference/cli" >}}#peers-service-remove) gives the details. To remove the whole installation, run [`peers uninstall`]({{< relref "/docs/reference/cli" >}}#peers-uninstall), with `sudo` for the system installation.

## Start and stop the service

Run `peers service stop` and `peers service start` to stop and start the service, and `peers service restart` to restart it; for the system service, run it with `sudo`. [Command line]({{< relref "/docs/reference/cli" >}}#peers-service-start-stop-and-restart) gives the exit codes.

## Check the service

Run `peers service status` in a terminal; it reports the Broker that serves your account, which is your own user Broker when one is running and the system Broker otherwise. The output has the Broker's header, which names its level, version, alias, fingerprint and advertised addresses, then an `Agents` table and a `Relays` table, or `Agents: none` and `Relays: none` when each is empty. `peers broker list` lists the other Brokers and their link states. The service manager shows the Broker too: `systemctl --user status peers.service`, `systemctl status peers.service` or `launchctl print` with the label `io.github.wangzw.peers`.

Keep one Broker per account. Starting a second Broker under the same account fails with an error that an instance is already running, whichever address it would use. When another account's Broker already holds the port, an install fails; a service that was installed and only later finds the port taken enters a local-only degraded run.

## Run the relay as a service

The relay is the second kind of peers service. Add `--relay` to a `peers service` command to act on the relay service of the same level instead of the Broker service; the level still comes from the account that runs the command, so `sudo` selects the system-level relay service exactly as it selects the system Broker. Installing the relay service creates no admin group: at user level the relay's files belong to the account that runs the command, and at system level they belong to root and the relay group `peers-relay`, with the relay running as the relay account.

Install the relay service as the account that should own it:

```sh
peers service install --relay
```

The command writes the unit or plist, generates the relay configuration and users files with mode `0600` at user level and `0640` at system level, and the relay data directory with mode `0700` when they do not exist, and checks that the listen address is free. With `relay.tls: self_signed` the relay listens on `:443` when `relay.address` names no port and on `:17444` when it names one, and with `relay.tls: off` on `127.0.0.1:17444`, unless `relay.listen` gives another address. [Files and paths]({{< relref "/docs/reference/files" >}}#service-definitions) lists the definition paths and the run log locations.

The relay service does not start until its configuration sets `relay.address`. While it does not, the install registers the service without starting it and prints:

```
The relay service was not started: /home/alice/.peers/relay.yaml does not set relay.address.
Set relay.address there to the host:port Brokers use to reach this relay, then run peers service start --relay.
```

Set `relay.address` in the configuration file and start the service. Start, stop, restart and remove the relay service with `peers service start --relay`, `peers service stop --relay`, `peers service restart --relay` and `peers service remove --relay`:

```sh
peers service start --relay
```

Add `sudo` for the system-level relay service. `peers service remove --relay` stops the relay and removes only its definition; the configuration and users files and the data directory stay. A foreground run of the system-level relay as root is refused and prints `a system-level relay runs as account peers-relay; start the service with sudo peers service start --relay, or run it in the foreground with sudo -u peers-relay peers service run --relay`.

Run `peers service status --relay` to see the relay service of your level. The command reads the service manager and the relay's status record and never contacts a Broker:

```
Relay service, user level
  state:        running (pid 4242)
  version:      peers <version>
  address:      relay.example.com:17444
  tls:          self_signed (self-signed certificate valid until <RFC 3339 UTC>)
  listen:       :17444
  started:      <RFC 3339 UTC>
  users:        3 (4 API keys)
  connections:  5 (1 unauthenticated; 0 evicted since start)
  registrations: 2
  pending dials: 0
  relayed connections: 1 of 512 (0 waiting for bandwidth, 0 of them for the relay-wide limit)
```

When the service manager runs the relay but it has not written its status record yet, `state` reads `starting`; when the configuration does not set `relay.address`, the relay runs and serves nothing, `state` reads `running (pid <pid>), not serving`, and the command exits 1; when the relay is stopped or disabled, it reads `not running; start it with peers service start --relay`. The command exits 0 while the relay is running or starting and 1 otherwise, and with no relay service installed at the level it prints `No relay service is installed at the user level; install one with peers service install --relay.` [Command line]({{< relref "/docs/reference/cli" >}}#peers-service-status) gives every state and exit code.
