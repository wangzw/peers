# Locate agents by Broker fingerprint and show them by Broker alias

## Context

- A Broker is identified by its fingerprint. Links, the peer table, delivery requests and directory records already name Brokers by fingerprint. An alias is display text each Broker reports for itself: its default is derived from the host name and is not unique ([ADR-default-alias-host-and-account](adr-default-alias-host-and-account.md)), and nothing authenticates it.
- An agent address must name one agent wherever it is used: as a send target, in a reply copied from a received message, and when a person carries an address from one host to another. A Broker resolves and delivers only among this Broker and its peers.
- A person reads the sender of a message to learn who wrote it and from which host, so what is shown must name the host in a form a person recognizes.
- A Claude Code session shows the sender from the frame's `from-name` attribute, cleaned and cut to 64 code points, and the transport library writes at most 200 bytes of it ([REF-claude-code-socket-transport](../references.md)). Claude Code uses the `from` attribute for its own session messaging and tells the model to reply to the address there with its built-in tools; frames from this system carry no `from` ([ADR-inbox-write-is-success](adr-inbox-write-is-success.md)).
- The link protocol must not change, so that Brokers of a release that assigns local aliases keep interoperating with Brokers that do not.
- An address made of name and alias names one Broker only while every Broker keeps aliases apart. Keeping them apart per viewer means a host has a different name on each Broker, a pairing whose alias collides needs the user to choose a local alias, and each abandoned alias must be kept as a tombstone so that an address already handed out never names another Broker.

## Options Considered

### Keep local aliases

Each Broker shows a peer under the alias the peer reports, or under a local alias when that alias collides with this Broker's or another peer's; an address carries the alias its viewer uses.

**Rejected**: one host has different names on different Brokers, so an address a person carries from one host to another names another Broker or none; a colliding pairing waits for the user to choose a local alias; abandoned aliases accumulate as tombstones.

### Put the fingerprint in every address

One address form, name and disambiguator `@` [fingerprint prefix](../glossary.md), both for locating an agent and for showing it.

**Rejected**: the sender a person reads becomes a hex string that names no host a person recognizes.

### Give each Broker a separate short identifier

A short identifier, chosen or generated per Broker and carried on links and in cards, replaces the alias in addresses.

**Rejected**: a chosen identifier is no more authenticated than an alias, so keeping it unique needs either the collision handling local aliases need or new link and card fields that bind it to the fingerprint, and new fields change the link protocol. A fingerprint prefix is derived from the authenticated identity and needs no new field.

### Carry the unique address in the `from` attribute

The frame carries the [display address](../glossary.md) in `from-name` and the [unique address](../glossary.md) in `from`.

**Rejected**: Claude Code takes `from` as a reply address for its own session messaging, so the model would reply with the built-in tools, which do not reach an agent on another host, and the frame would ask for delivery states this system does not send ([ADR-inbox-write-is-success](adr-inbox-write-is-success.md)).

### Two addresses, joined in the sender field

**Adopted** — see Decision.

## Decision

Adopt two addresses for every agent.

- The unique address locates the agent: its name and disambiguator, always both, `@`, and its Broker's fingerprint prefix. The prefix is written with 12 hex digits; a prefix of 8 or more digits that names exactly one Broker is accepted, and the full 64 digits always are. A prefix resolves only among this Broker and its peers, and a prefix naming more than one of them is an error, never a choice.
- The display address is for people: the name, the disambiguator where the name needs one, `@`, and the alias the hosting Broker reports for itself. Every Broker shows another Broker under that Broker's own alias, so a host has one display name everywhere. A display address given as a target is accepted when exactly one agent matches; when several agents match, the error lists the candidates by unique address.
- The [sender field](../glossary.md) of a message, Claude Code's `from-name` attribute, is the display address, `#` and the sending Broker's fingerprint prefix. A reply is routed to the Broker named after `#`; the alias before it is not read. `from` stays empty.
- Local aliases, aliases generated on collision and alias tombstones do not exist; two Brokers may report the same alias.
- The link protocol does not change: the receiving Broker composes the sender field from the fingerprint of the link a delivery request arrived on and the alias that peer reported on it.

## Consequences

An address keeps naming the same agent while the agent keeps its name and disambiguator, whatever aliases Brokers report later, and a host keeps one display name on every Broker that knows it.

**Costs accepted:**

- `connect_broker` accepts no `local_alias`, `peers broker connect` accepts no `--alias`, and the error code `needs_local_alias` does not exist; an MCP call that carries an unknown parameter such as `local_alias` is rejected with an argument error, a user who passes the flag gets a usage error, and no caller receives that code. Only the local interface's reserved `ConnectRequest` field 3 is ignored.
- Two Brokers that report the same alias give same-named agents the same display address. A display address that resolved before can fail as ambiguous after a pairing, and the sender then chooses a unique address.
- The sender field is longer than a display address by `#` and 12 digits, so a long name is shortened sooner.
- A peer can report another host's alias; only the fingerprint prefix tells the two apart. A peer can also report an alias equal to another Broker's 12-digit prefix; a unique address naming that Broker then fails as ambiguous until a longer prefix or the sender field is used.
- A peer that computes about 2^48 keys can share another Broker's 12-digit prefix; addresses with that prefix then fail as ambiguous instead of reaching either Broker.
- A Broker of a release that assigns local aliases keeps showing this Broker under the local alias it assigned, so the two show different display addresses for one agent while both run. A Broker returned to such a release refuses to load a peer table in which two peers resolve to the same alias, its stored assigned alias or else the peer's reported one, or in which a current alias equals a retired alias; because this release writes no retired alias when a peer is renamed, a peer renamed back to an alias the table still holds as retired also makes that release refuse the table.
- A model that drops the part after `#` when it replies sends to the display address, which fails when ambiguous.

## Invalidation Conditions

The decision rests on Claude Code showing `from-name` unchanged when it is at most 64 code points of characters it keeps, `#` included, and on `from` being Claude Code's own reply address. It stops holding when Claude Code alters or drops the part after `#`, routes a reply by `from-name`, or delivers a reply to a third-party `from` address through the program that wrote the frame; and when failing as ambiguous becomes the usual outcome of sending to a display address.
