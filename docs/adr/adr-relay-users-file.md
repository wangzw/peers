# Administer relay users and keys through a file on the relay host

## Context

A relay admits only [relay users](../glossary.md) its administrator creates, each authenticating with [relay API keys](../glossary.md) ([ADR-connection-layer-relay](adr-connection-layer-relay.md)). The administrator is an operating-system account on the relay host: root for a system-level relay, the owning account for a user-level one. There is no administrator account or password of the relay's own and no remote administration. Users and keys are created, listed, disabled, enabled and removed, and keys issued, listed and revoked, by commands on the relay host, and changes take effect without restarting the relay, closing at once what a revoked key or disabled user had open (`REQ-relay-017` to `REQ-relay-019`, `REQ-relay-038`, `REQ-relay-039`).

The relay checks the owner and mode of its configuration file and its users and keys file at start and before adopting a change, refusing a file that another account could have written (`REQ-relay-103`). Its only network interface is the relay protocol, which serves Brokers; it offers no administration over the network and no administration socket.

The relay checks the owner and mode of its configuration file and its users and keys file at start and before adopting a change, refusing a file that another account could have written (`REQ-relay-103`). Its only network interface is the relay protocol, which serves Brokers; it offers no administration over the network and no administration socket.

The relay is an internet-facing service whose users are people outside the host, while a system Broker's admin group ([ADR-admin-group](adr-admin-group.md)) is the set of local accounts that may manage that Broker. Issuing a relay API key grants use of the relay's bandwidth and connections to someone outside the host.

## Options Considered

### A local administration socket

The relay listens on a local socket and serves administration calls, deciding who may call by the caller's credentials or by the socket file's permissions.

**Rejected**: it is a second authority path beside the files the relay already reads, with its own permission check to get right and keep consistent with them, and a privileged listener that must run for any administration to happen. Changes made by editing a file would still need a separate path.

### Administration over the network, or self-registration with invite codes

Users register themselves, with or without an invite code, or an administrator manages users remotely.

**Rejected**: it exposes administration of the relay to the network it serves, needs accounts and credentials of the relay's own, and lets people outside the host create the users who consume its resources.

### A database file

Users and key hashes live in an embedded database on the relay host.

**Rejected**: the administrator could no longer make a change with a text editor, the file's permissions would no longer be readable as the administration rule at a glance, and it adds a dependency for a set of entries the relay holds in memory anyway.

### The users file writable by the Broker's admin group

The system-level relay's files belong to root and the admin group with mode 0660, as the system Broker's configuration file does.

**Rejected**: members of the admin group could then issue relay API keys, that is grant strangers use of the relay, without root; and installing the relay would have to create or require a group that has nothing to do with it. The relay's users are a different population from the accounts that manage the Broker.

### A YAML file administered by write permission, watched by the relay

Users, notes and key hashes live in a YAML file on the relay host. `peers relay` edits it under a file lock; the administrator may also edit it directly for changes that issue no key; the relay watches it and applies every change. Whoever can write the file administers the relay.

**Adopted**; see Decision.

## Decision

Adopt a users and keys file on the relay host as the only administration path: no administration socket and no network administration interface. Write permission on the file decides who administers. The relay checks the owner and mode of its configuration file and users and keys file at start and before adopting a change, and keeps the content it adopted before when a changed file fails the check (`REQ-relay-103`). At system level the file belongs to root and the relay group with mode 0640; at user level it belongs to the account whose relay it is. `peers relay` acts on the system-level file when run as root or as the relay account, which can only read it, and on the account's own user-level file otherwise, and states which file it changed. The relay applies changes to the file without restarting.

`peers relay` replaces the file atomically: under an exclusive `flock` on the file, after checking that the path still names the locked file, it writes the new content to a temporary file in the same directory with the replaced file's owner, group and mode, renames it over the file and syncs the directory. Every command that issues or revokes a key, or disables, enables or removes a user, waits until the running relay reports that it has adopted the written content, within one bound of 10 seconds, and fails when the adoption is not confirmed. Besides watching the file, the relay compares its digest with the adopted content once a minute, and every 2 seconds while the watch has failed, which it shows in its status.

## Consequences

Administration is local to the relay host and follows the operating system's file permissions with nothing else to configure. Hand edits and command edits go through the same file and take effect the same way. Readers never see a partial file written by `peers relay`, and a change reaches the relay within the bound whether or not the watch works. The relay's process exposes nothing but the relay protocol.

**Costs accepted:**

- Administering a system-level relay needs root, because the relay account has read permission only; delegating it means granting root or changing the file's ownership by hand outside what peers manages.
- Replacing the file needs write permission on its directory, and an ACL on the file is not carried to its replacement.
- No one can administer a relay without logging in to its host, and a relay user cannot manage its own keys.
- A hand edit that saves the file in several writes can be read half written: the relay ignores a file that does not parse, but a partial file that still parses is applied until the edit completes.

## Invalidation Conditions

When relays commonly serve so many users that administration on the host becomes the bottleneck, or delegation without root becomes a common need, this decision needs to be re-evaluated.
