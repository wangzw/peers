---
title: Run the Broker as a service
linkTitle: Run the Broker as a service
weight: 18
description: "Run the Broker as a user or system service: a systemd unit on Linux or a launchd service on macOS. It starts at login or boot, keeps running across restarts and can be started, stopped and removed."
---

A session of an agent program connects to a Broker but never starts a service. You start a Broker in one of three ways: install it as a service, run it in a terminal, or let a session run an embedded Broker inside its own MCP server process, with no installation on the host ([Run an embedded Broker]({{< relref "embedded-broker.md" >}})). A service starts the Broker right away, starts it at login or at boot, keeps it running and brings it back after a machine restart.

The install command already installs and starts the service, so this page covers a manual installation or installing the service after `--no-service` or on a host without a service manager. The sections on stopping a Broker you started in a terminal and on uninstalling a service apply to every installation.

Every `peers-broker` command that installs, removes or controls a service takes its level from the account that runs it: run as root, `sudo` included, it acts on the system service, and run as any other account, on that account's user service. No command takes an option that selects a level; `sudo` is how you ask for the system service.

## Stop a Broker you started in a terminal

If you have run `peers-broker run` in a terminal for this account, stop it there before installing the service. The install fails while a Broker that this service did not start is answering, because that Broker holds the account lock.

## Install the user service

If the host already has a system Broker you can use, you do not need the user service.

Run the install command as the account that owns the sessions:

```sh
peers-broker install
```

The command writes the unit file or plist, enables the service and starts the Broker immediately. It waits up to 20 seconds for the Broker to answer; if it does not answer, the install fails and reports where the service logs go. Reinstalling replaces the running Broker with the new binary. The user installation must not run as root, because the unit belongs to one account. The install refuses a binary inside the temporary directory; this applies to both the user and the system installation.

When `~/.peers/config.yaml` does not exist, the install generates it as a template that lists every configuration key: keys with a fixed default are written out, and the remaining keys are comments with an example value or an empty placeholder. The file belongs to the account that runs the install and has mode `0600`; an existing file is left unchanged. The install summary's `config:` line ends with `(generated)` or `(kept)`. [Configuration keys]({{< relref "docs/reference/configuration" >}}) describes the generated file.

On Linux with systemd, the unit is `~/.config/systemd/user/peers.service` (or under `$XDG_CONFIG_HOME`). On macOS, the LaunchAgent is `~/Library/LaunchAgents/io.github.wangzw.peers.plist`, and the install must run in a graphical login session; a host without one uses the system service instead.

The unit or plist runs `peers-broker run --allow-degraded` as that account, through the `peers-broker` link beside the binary, so a Broker that cannot bind its listen address keeps serving this account in a local-only degraded run. An unusable data directory, its state directory included, or audit log instead leaves it in a diagnostics-only run, which reports the failure and the command to restart the service, and retries once a minute. It starts when the account logs in and restarts the Broker if it exits.

On Linux, systemd stops it once the account's last session ends ([logind.conf](https://www.freedesktop.org/software/systemd/man/latest/logind.conf.html)), unless lingering is enabled for the account: with `loginctl enable-linger <account>` ([loginctl](https://www.freedesktop.org/software/systemd/man/latest/loginctl.html)), the user manager starts at boot and keeps the Broker running after logout. Enabling lingering may need an administrator. A host you reach only over SSH, such as a server, has no session once you log out, so its user-level Broker stops at every logout and other hosts cannot reach it until you log in again; such a host needs lingering or the system service.

## Install the system service

The system installation runs as root and makes the Broker start at boot. Answering y to the install command's level question installs the binary and the service in one step, and so does running it as root; [Install `peers`]({{< relref "install.md" >}}) covers the question. The steps below do the two parts by hand. The script also asks whether to add the account that ran the install to the admin group. [The admin group]({{< relref "management-permissions.md" >}}#the-admin-group) covers the group, the answer and the options that control the question.

The service starts the binary as root, so install it owned by root and not writable by group or others, as below. The install does not check the binary or its directories for owner or write permission: an account that can write the binary or one of its directories can replace it and have it run as root at the next start. On Linux every account the system Broker serves must also be able to execute the binary and enter each directory above it. Use a directory that only administrators can write and every account can enter, such as `/usr/local/bin`:

```sh
VERSION={{< release >}}
sudo install -o root -g 0 -m 0755 peers-${VERSION}/peers /usr/local/bin/peers
sudo ln -s peers /usr/local/bin/peers-broker
sudo ln -s peers /usr/local/bin/peers-relay
sudo /usr/local/bin/peers-broker install
```

The two links beside the binary make `peers-broker` and `peers-relay` reach the same binary; the service definition starts the Broker through the `peers-broker` link. The install resolves symbolic links in the binary's path, writes the real path into the service definition and refuses a binary inside the temporary directory, then starts the Broker immediately.

On Linux the command writes `/etc/systemd/system/peers.service`, enables it and starts it. On macOS it writes and loads `/Library/LaunchDaemons/io.github.wangzw.peers.plist`. A system install also generates the configuration file at `/etc/peers/config.yaml` from the system template if it does not exist, owned by root, with group `peers` and mode `0660`; an existing file is left unchanged, and the install prints the command to assign it to the group. [The admin group]({{< relref "management-permissions.md" >}}#the-admin-group) covers the group.

## Uninstall a service

Run `peers-broker remove` as the same account to remove the user service. For the system service, run `sudo /usr/local/bin/peers-broker remove`. The command stops the Broker and removes only the service definition; the binary and the MCP registration stay. If no service is installed, it succeeds and reports that nothing is installed, so it can be run again safely. An account other than root whose user level has no service while the system level has one exits with code 1 and is told to run `sudo peers-broker remove`; [Command line]({{< relref "/docs/reference/cli-broker" >}}#peers-broker-remove) gives the details. To remove the whole installation, run [`peers uninstall`]({{< relref "/docs/reference/cli" >}}#peers-uninstall), with `sudo` for the system installation.

## Start and stop the service

Run `peers-broker stop` and `peers-broker start` to stop and start the service, and `peers-broker restart` to restart it; for the system service, run it with `sudo`. [Command line]({{< relref "/docs/reference/cli-broker" >}}#peers-broker-start-stop-and-restart) gives the exit codes.

## Check the service

Run `peers-broker status` in a terminal; it reports the Broker that serves your account, which is your own user Broker when one is running and the system Broker otherwise. The output has the Broker's header, which names its level, version, alias, fingerprint and advertised addresses, then an `Agents` table and a `Relays` table, or `Agents: none` and `Relays: none` when each is empty. `peers broker list` lists the other Brokers and their link states. The service manager shows the Broker too: `systemctl --user status peers.service`, `systemctl status peers.service` or `launchctl print` with the label `io.github.wangzw.peers`.

Keep one Broker per account. Starting a second Broker under the same account fails with an error that an instance is already running, whichever address it would use. When another account's Broker already holds the port, an install fails; a service that was installed and only later finds the port taken enters a local-only degraded run.

## Run the relay as a service

The relay is a second peers service, managed by its own program name, `peers-relay`, rather than by `peers-broker`. Its service commands install, remove, start, stop and restart the relay service, and the level still comes from the account that runs the command, so `sudo` selects the system-level relay service exactly as it selects the system Broker. [Run a relay]({{< relref "run-relay.md" >}}) covers installing, configuring and controlling it.
