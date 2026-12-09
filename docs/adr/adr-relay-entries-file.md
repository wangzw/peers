# Keep relay entries in their own file

## Context

A [Broker](../glossary.md)'s [relay](../glossary.md) entries are edited by hand and through the relay entry commands (`REQ-broker-config-134`), by accounts that need write permission on the file that holds them. They live next to fixed configuration keys whose permissions and management belong to a different actor: after the command line is split, the relay entry commands belong to the client, `peers`, while the rest of the Broker's configuration belongs to `peers-broker`. Putting both in one file would let a client command rewrite, or fail to preserve, keys it does not own, and would tie who may manage relay entries to who may change the Broker's own configuration.

## Options Considered

### Keep the entries in the configuration file

The `relays` section stays in `~/.peers/config.yaml`, `/etc/peers/config.yaml` and an embedded Broker's `P/config.yaml`.

**Rejected**: the section mixes two owners into one file. The client and the service manager would both write one document, and a change of relay entries would keep being gated by permission on the whole configuration.

### Move the section into relays.yaml at startup

A Broker that finds a `relays` section in its configuration file moves it into `relays.yaml` and removes it from the configuration file.

**Rejected** by the owner's ruling against migration: a start that rewrites the administrator's file is surprising and unsafe, especially where the file is only readable, and it hides the change from the person who made it.

### A separate file without a move

Relay entries live only in relays.yaml beside the configuration file, and a `relays` section left in the configuration file is ignored with a warning rather than refusing the start or being dropped silently.

**Adopted**; see Decision.

## Decision

The relay entries of a system or user Broker live only in `relays.yaml` beside its configuration file (`~/.peers/relays.yaml`, `/etc/peers/relays.yaml`), with a top-level `relays` mapping in the format the configuration file's section had. An embedded Broker keeps them at `P/relays.yaml`. The file has the configuration file's owner, group and mode; who may change the entries follows write permission on it and who may read them read permission. The configuration file's template has no `relays` section. A `relays` section left in the configuration file is ignored: the Broker starts, neither uses nor validates its entries, leaves it in the file, and warns in the run log and in `peers service status`, naming relays.yaml. Nothing moves the section; the user moves the entries by hand.

## Consequences

Who may manage relay entries is now decided by a file of their own, so the client commands and a group granted write permission on relays.yaml can change entries without touching the rest of the Broker's configuration. The Broker watches two files and reports two digests.

**Costs accepted:**

- This is a breaking change. After the update, a Broker whose entries are still in its configuration file runs without relay entries until the user moves them by hand; the warning and the changelog give the steps.
- A rollback to an earlier release runs a Broker that reads only the configuration file's `relays` section: it does not read relays.yaml, so it uses the entries the section still holds, none once the user has moved them, and relays.yaml stays for the next update.
- Two files can disagree about permissions; for example, an account granted write permission on relays.yaml but not on the configuration file can manage relay entries and nothing else.
