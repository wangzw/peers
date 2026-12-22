# Keep configuration and data apart from state, in a state subdirectory of the data directory

## Context

An [embedded Broker](../glossary.md) given a [persistence directory](../glossary.md) keeps its identity, configuration, relay entries and peers there, so that a later session has the same fingerprint and peers and its links come back without a [pairing key](../glossary.md) (`REQ-embedded-broker-015`). A session that a CI service runs on a fresh runner has no such directory unless the directory travels with the job, and the job's own input is a git checkout. A directory kept in a private repository is checked out with directories `0755` and files `0644`, read at start, and must leave the checkout unchanged when the run ends: a file that changes during a run either shows as a change in the checkout or has to be excluded from it.

A Broker writes two kinds of record into one directory. Some change only when a user acts: the identity key and certificate, the configuration file, the [relay entries file](../glossary.md), and the fact that a Broker is a peer with this side's role. Others the running Broker rewrites on its own: the persistence directory's lock file records the holder's process id at every start, the [name-owner table](../glossary.md) is stamped while names are held, the audit log is appended to, the [directory](../glossary.md) is renewed and reconciled, and the peer table records the alias each peer reports, the address lists it tells and the address last connected. The peer table holds both kinds in one file, so a peer that renames itself or moves rewrites the file that also holds the relationship.

Only the first kind is needed to keep a Broker's identity and links: the fingerprint follows from the identity key, the alias from the configuration, the relay addresses from the identity and the relay entries, and a [dialer](../glossary.md) redials from the relationship. The second kind can be lost without losing either: a peer reports its alias and addresses again on its next link and reconciliation refills the directory; a lost name-owner table starts empty and the first account whose agent then registers a name owns it, so ownership is assigned again rather than recovered; and audit records are evidence about the host that wrote them, which a lost audit log does not get back.

The modules that persist records take their paths from one path set and have no other switch by deployment form, so one embedded Broker with a persistence directory uses the file names and formats of a user Broker's `~/.peers`, its [data directory](../glossary.md).

## Options Considered

### One directory, with the changing files excluded from the checkout by name

The layout stays flat; the peer table is split into a relationship file and an observation file, and a repository lists the state files in its ignore rules.

**Rejected**: the ignore rules must name every state file, its temporary files and its set-asides, and a release that adds a state file leaves every existing repository tracking it without any error. The Broker's own sweeps and mode checks would keep treating one directory as both.

### A state directory named by a startup parameter

A session names its state directory with an option such as `--state-dir`, beside `--persist-dir`.

**Rejected**: every MCP server configuration that names a persistence directory must also name a second path, and a default has to exist for the configurations that name none. A state directory given with the wrong persistence directory holds another identity's observations and audit records, and nothing ties the two together.

### Keep an embedded Broker's state in memory

A persistence directory holds only configuration and data; observations, the directory and the name-owner table live in memory, and audit records go to the run log as they do without a persistence directory.

**Rejected**: the audit records of a Broker that keeps an identity are lost with the process's standard error, and a session that runs on a host it returns to, a developer's machine included, relearns every observation at each start. The system and user Brokers would still write their state beside their data, so the embedded Broker would need a layout of its own.

### A state location outside the data directory

State goes to a per-account location such as `~/.local/state/peers`, or `/var/lib/peers-state`, keyed by the data directory it belongs to.

**Rejected**: a persistence directory moves between checkouts and hosts, so the key from a persistence directory to its state location is a path that changes with every checkout, and a state left at a reused path attaches to whichever directory later maps there.

### Separate state for the embedded Broker only

The embedded Broker gets a state subdirectory; system and user Brokers keep the flat layout.

**Rejected**: every module that persists would read two layouts by deployment form, which the path set exists to avoid, and the rule that configuration and data change only on a management operation would hold for one form and not the others.

### A `state` subdirectory of the data directory at every level

Every Broker keeps what it records while it runs in `state/` under its data directory: `<dir>/state`, `~/.peers/state`, `/var/lib/peers/state`.

**Adopted** — see Decision.

## Decision

Adopt three kinds of Broker file at every level. Configuration is the configuration file and the relay entries file. Data is the identity key and certificate and the peer relationships, each peer's fingerprint, public key, this side's role, pairing time, the addresses known when the peer was recorded and the alias its broker card or the pairing handshake carried then, in the data directory. State is everything else the Broker records while it runs: the peer observations, the directory, the name-owner table, the audit log and the record of the process holding a persistence directory, in the `state` subdirectory of the data directory, the [state directory](../glossary.md), which no parameter or key names; the system Broker's audit log stays in `/var/log/peers`. Configuration and data change only on a management operation, which is initialising a persistence directory, pairing, adding a peer from its [broker card](../glossary.md), unpairing, changing configuration and changing relay entries, and when a Broker that starts on a data directory holding neither identity key nor certificate generates both, or holding only the key generates its certificate; every other write the running Broker makes on its own goes to the state directory (`REQ-broker-config-165`, `REQ-broker-config-166`). A missing or empty state directory is created at start, and the Broker keeps its fingerprint, alias, configuration, relay addresses, peers and roles (`REQ-broker-config-167`); a state directory that exists and cannot be used is refused, naming the path (`REQ-broker-config-169`). The lock that keeps a second process off a persistence directory is taken on the data directory itself, so that removing the state directory, which the layout allows at any time, cannot release it; a state directory removed while the Broker runs is created again at the Broker's next write to it, and the Broker goes on (`REQ-broker-config-167`). A Broker upgraded from a release that kept every file in the data directory moves no file: it reads its configuration file, relay entries file, identity key and certificate where they are kept, as before; of an earlier `peers.json` it reads each peer's fingerprint, public key, role, pairing time and, for a dialer, the address it paired at, and ignores the other members, which a management operation leaves out when it next writes the file (`REQ-broker-config-173`); and it reads none of the state files the earlier layout left there, `directory.json`, `name-owners.json`, at the user level and in a persistence directory `audit.log` and its rotated generations, and in a persistence directory `lock`, but warns about each (`REQ-broker-config-174`).

## Consequences

A persistence directory can be committed to a repository with one ignore rule, `/state/`, and a session started from a fresh checkout links without a pairing key with each peer that an address recorded with the relationship still reaches, and leaves the checkout unchanged. A user or system Broker's data can be copied or backed up apart from what it records while it runs.

**Costs accepted:**

- The peer table is split across two files in two directories: a relationship file that a management operation writes first and an observation file written after it, so a failure between the two writes leaves the relationship as the record of the peer.
- A Broker that starts with an empty state directory shows each peer under the alias recorded with the relationship, which is out of date for a peer that renamed itself since it was added, or under its fingerprint prefix for a relationship an earlier release recorded, until the peer's next link reports its alias, and a dialer tries only the addresses recorded with the relationship until the peer tells its list again; a dialer whose acceptor has moved since it was recorded does not reach it until the acceptor reaches the dialer by its startup dial or by `peers broker connect <broker>` its user runs, or the dialer's user adds the acceptor's fresh card or pairs again ([ADR-bounded-redial-startup-dial](adr-bounded-redial-startup-dial.md)).
- An empty state directory starts an empty name-owner table: the first account whose agent registers a name after that owns it from then on, and the name is released only 7 days after that account no longer holds it (`REQ-agent-messaging-049`). A name another account owned before therefore passes to whichever account's agent registers it first, the earlier owner's agents then carry the disambiguator, and senders that address the name without one reach the new owner's agents.
- The audit records of a session started from a checkout stay on the host that ran it; a CI runner discards them with the runner unless the job keeps `state/`.
- An upgraded Broker reads none of the state files an earlier layout left in its data directory; it warns about each, its directory refills by reconciliation, and its name-owner table starts empty unless the user moves the files, so on an upgraded system Broker a name passes, as after a lost state directory, to whichever account's agent registers it first.
- An upgraded Broker reads of an earlier `peers.json` only the relationship and the pairing address, not the addresses the peer told later, so a dialer whose pairing address no longer reaches its peer does not reach it until the peer, when it holds an address of the dialer, reaches it by its startup dial or by `peers broker connect <broker>` its user runs, or the dialer's user adds the peer's fresh card or pairs again.
- A state directory that is a symbolic link, not a directory or another account's stops the Broker until its user moves it aside; a system or user Broker started with `--allow-degraded` runs diagnostics only meanwhile.
- Every path that names an audit log, a directory file or a name-owner file at the user level and in a persistence directory changes, including tools and backups outside peers that read them.
- A Broker keeps two directories per form, each created, checked and swept at start.

## Invalidation Conditions

The decision rests on a Broker keeping its identity and links when its state is lost: what it learned from peers and the network is learned again, and the name ownership assigned anew and the audit records lost with the state are accepted. It stops holding if a record the Broker needs to keep its identity or links is written while it runs, because such a record would belong in the data directory and break the rule that data changes only on a management operation.
