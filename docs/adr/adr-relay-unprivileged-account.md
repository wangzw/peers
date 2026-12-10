# Run a system-level relay as a dedicated unprivileged account

## Context

A [system-level relay](../glossary.md) is a long-running service that faces the network and serves every account on the host. While it ran as root, the process held far more privilege than it needs: binding a port below 1024 is its only privileged operation, and everything else it does is reading its configuration and users and keys files, keeping its data directory, and forwarding bytes for Brokers it does not trust. A defect in the relay process therefore reached root's files, and the process could change its own users and keys file and its configuration, which decide who may use a service exposed to the network.

The service manager already starts the process as an account of its choosing, so the privilege the process holds is a property of the account the service definition names. Creating a dedicated account at installation time lets the process hold only what the relay needs, and keeps administration, which needs write permission on the relay's files, apart from the process that uses them.

## Options Considered

### Run as root

The system-level relay keeps running as root; the service definition names no account, and the relay's configuration and users and keys files are root's alone.

**Rejected**: it is the state this decision replaces. A compromised relay process can rewrite its own users and keys file and grant relay use to anyone, change its configuration, and reach every file root can write, all for a privileged operation no part of the relay needs except binding a low port.

### Drop privileges inside the process

The service manager still starts the relay as root, and the process drops to an unprivileged identity after it has opened its files and bound its listener.

**Rejected**: the process holds root until the drop completes, so a defect before it or in the drop path still reaches root's files. The identity it drops to has to exist before the service starts, the files it opened as root stay open to it, and the service manager starts it as root again after every exit or restart.

### Reuse the admin group or an existing group for read access

The relay's configuration and users and keys files are handed to the system Broker's admin group, or to an existing group of the host, so the relay reads them through that group.

**Rejected**: the admin group is the authorization for the Broker's configuration file only, and handing it the relay's files would give every Broker administrator the relay's key hashes. An existing group of any other name carries unrelated members, whose access to the relay's configuration is not something the installation can justify; the relay group itself must have no member other than the relay account. In every form the process still runs as root or as another account, so the process boundary this decision needs does not arise.

### A dedicated account and a group of its own, started as that account by the service manager

Installation creates an unprivileged operating-system account and a group of its own, gives the relay's files root and that group with read permission, and the service definition starts the relay as the account.

**Adopted**; see Decision.

## Decision

Adopt a dedicated operating-system account and a group of its own for the system-level relay, started as that account by the service manager. The account and its group are named `peers-relay` on Linux and `_peers-relay` on macOS, and the group is the account's primary group.

The relay's configuration file `/etc/peers/relay.yaml` and its users and keys file `/etc/peers/relay-users.yaml` belong to root with the relay account's group and mode `0640`: the relay process reads them through the group and cannot change them, and the admin group of the system Broker grants nothing on them. The relay's data directory, `/var/lib/peers-relay/` unless `relay.data_dir` names another, and its runtime directory, `/run/peers-relay/` on Linux and `/var/lib/peers-relay/run/` on macOS, belong to the relay account with mode `0700` and lie outside the Broker service's data and runtime directories. On Linux the relay service's unit gives the process only the capability to bind a port below 1024, in its effective, permitted and ambient sets, and no other privilege. On macOS the runtime directory lies under `/var/lib/peers-relay/` whatever `relay.data_dir` names, because the system clears `/var/run` at boot and the relay account could not create it there again; the relay creates a missing runtime directory with mode `0700` when it starts.

A relay run with effective user id 0 is refused while its configuration sets `relay.address`; it prints `a system-level relay runs as account peers-relay; start the service with sudo peers service start --relay, or run it in the foreground with sudo -u peers-relay peers service run --relay` (`_peers-relay` on macOS) and opens no listener. A run as root without `relay.address` may hold, so that a relay under a version 1 service definition an earlier release installed keeps running until the definition is replaced. The relay's level follows from the account: root and the relay account act on the system level, and every other account on its own user level.

Installation creates the account and its group, and it is the only thing that does. `peers service install --relay` run as root creates them when they do not exist. An existing account is reused only when its user id is not 0; an existing group only when it has no member other than the account, counting its member list, nested groups on macOS, and every account whose primary group it is. Otherwise installation fails before writing anything and names the account or the group and the condition that fails:

- `cannot use the existing account peers-relay as the relay account: its user id is 0`
- `cannot use the existing account peers-relay as the relay account: its primary group peers-relay does not exist`
- `cannot use the existing account peers-relay as the relay account: its primary group id is <id>, not the relay group peers-relay (<id>)`
- `cannot use the existing group peers-relay as the relay group: it has members other than peers-relay: <names>; a member of the relay group reads the relay's configuration and key hashes`
- `cannot create the relay account: groupadd and useradd were not found; create the group peers-relay and the account peers-relay with peers-relay as its primary group and a user id other than 0, then run sudo peers service install --relay again`

The account has a user id other than 0, no password and a login shell that refuses logins. On Linux installation runs `groupadd` and `useradd`; when either tool is missing it fails before writing anything. On macOS it runs a `dscl` sequence and takes the first id from 200 to 400 that is free as both the user id and the group id.

Installation records what it created in `/var/lib/peers/relay-account`, owned by root with mode `0600`, as one line `account <name>` and one line `group <name>`, each present only when a peers installation created it. A later installation adds a line and never removes one. `peers uninstall --purge` run as root reads the record before removing `/var/lib/peers`, then removes `/var/lib/peers-relay/` and, on Linux, `/run/peers-relay/`, and only then the account and the group the record names, printing `removed account peers-relay` and `removed group peers-relay`. A deletion that fails prints a kept entry and the command to run by hand, and the purge continues. A data directory that `relay.data_dir` names outside the paths the purge removes is kept, and the purge names it. An account and a group that existed before the installation stay, and `peers service remove --relay` and `peers uninstall` without `--purge` keep both.

Administration at the system level needs root: `peers-relay` run as the relay account acts on the system level and can list, but its changes fail for lack of write permission.

## Consequences

The relay process no longer holds root, so a defect in it reaches neither root's files nor its own configuration and key hashes. The price is that system-level administration needs root, and the relay group becomes a set of accounts that can read the relay's secrets.

**Costs accepted:**

- System-level administration needs root. An administrator cannot change the relay's users and keys file as the relay account; running `peers-relay` with `sudo` is the supported path.
- A member added to the relay group reads the relay's configuration and key hashes. Membership is therefore not a way to delegate relay administration, and no member should be added.
- `peers-relay` replaces the users and keys file with a new one that keeps the owner, group and mode, but an ACL on the file it replaces is not carried, so an authorization that rests on an ACL of that file does not survive a change.

## Invalidation Conditions

This decision no longer holds when the relay needs a privilege beyond binding a port below 1024, when a supported service manager cannot start a process under another account, when a platform's account database makes creating the account unreliable, or when the relay's files can no longer be read by the relay account through the relay group without granting write permission.
