# Make two Brokers peers without a pairing key by exchanging signed broker cards

## Context

A [persistence directory](../glossary.md) prepared for a CI session should hold its peers before any session runs, so that every run, the first included, links without a pairing key. The session runs headless, may start at any time, and has no user to hand it a key: [headless pairing](../glossary.md) pairs at a run only when the job gives it the other side's address and a pairing key of that side, needs the other side reachable then, and carries the pairing to later runs only when the runner keeps the directory or the job commits its changed `peers.json`. The user prepares the directory on a host where no [Broker](../glossary.md) is installed or running, and the other side is a Broker the same user, or a user they trust, runs elsewhere.

Pairing with a key needs both Brokers running at once: the acceptor creates a [one-time pairing key](../glossary.md) that lives only in its memory, and commits the pairing only when the initiator's handshake arrives ([ADR-pairing-key-trust](adr-pairing-key-trust.md)). An [embedded Broker](../glossary.md) listens on no address and accepts only through a [relay registration](../glossary.md). Pre-pairing a directory with a key would therefore start a Broker on the directory, reach the network and the relay from the preparing host, and keep a command running until the other side connects, within the key's lifetime.

A Broker's identity is the fingerprint of its public key, and a connection after pairing is authenticated by fingerprint alone. A [broker card](../glossary.md) already carries a Broker's public key, alias and [advertised address](../glossary.md) list in a record signed with its identity key, with a format and a verification the directory uses ([ADR-signed-directory-reconciliation](adr-signed-directory-reconciliation.md)). A card is not secret. A directory record's signature covers the record's bytes alone, and a Broker accepts a validly signed card from any linked peer and passes it on.

The link between a peer pair has one dialer and one acceptor ([ADR-initiator-redials](adr-initiator-redials.md)). Two sides that both take the dialer role fail to link, and two acceptors never link.

## Options Considered

### Pair online from a short-lived Broker started on the directory

A command starts an embedded Broker on the directory and pairs with a one-time key: as the initiator with a key from the other side, or as the acceptor, printing its relay address and a key and waiting until the other side connects.

**Rejected**: it needs both Brokers running and reachable during preparation, a relay API key and network access on the preparing host, and, for the directory as acceptor, a command that blocks until the other side's user acts within the key's lifetime. It starts a Broker, which the preparation must not do.

### Exchange fingerprints or public keys

Each user copies the other Broker's fingerprint or public key and adds it with the role, typing the alias and the addresses to dial separately.

**Rejected**: a fingerprint carries no address, so a dialer has nothing to dial until the user supplies one, and the alias and addresses supplied beside it are not bound to the key. A fingerprint copied wrong is found only when the link fails. A card binds the alias and the addresses to the key under its signature, and its format and verification exist.

### Pair at the first run with the other side's pre-provisioned static key

The long-running side holds a [pre-provisioned static key](../glossary.md) ([ADR-static-pairing-key](adr-static-pairing-key.md)), and the directory's first session initiates pairing with it.

**Rejected**: the directory is not pre-paired, since pairing happens in the first run, which needs the network and a reachable acceptor at that moment. The CI environment would hold a reusable key that makes the other side add any Broker that presents it, and the directory could never be the acceptor.

### Export a card only from a public Broker

Only a Broker that publishes its card can print it, so exporting stays tied to the directory.

**Rejected**: a CI directory and most Brokers are private ([ADR-brokers-private-by-default](adr-brokers-private-by-default.md)). An exported card is signed under a context no directory record carries, so no Broker's directory accepts it and exporting it publishes nothing.

### Export the card signed exactly as a directory record

The exported text carries the record bytes and the signature a published card has.

**Rejected**: the text is then a valid directory record. Whoever holds it, a CI log, a repository's readers or the receiving user, can hand it to any Broker's directory through a linked peer, which publishes a private Broker's addresses network-wide until the record expires, while that Broker, seldom online, does not withdraw it.

### Derive the roles instead of naming them

Each side computes its role, for example from which side has a usable address or from the order of the two fingerprints.

**Rejected**: neither side knows at the time of adding whether the other can reach it: an embedded Broker listens nowhere, a relay address is usable only with a relay entry for its relay, and reachability changes after the cards are added. A fixed order picks a dialer that may be unable to dial.

### Card exchange with roles named by the user

Each side exports its card as one line of text; each user adds the other side's card, naming this side's role; the card's signature is verified, and its Broker is recorded as a peer with no handshake.

**Adopted** — see Decision.

## Decision

Adopt [card exchange](../glossary.md) as a second way to become peers, beside pairing. A Broker, or a persistence directory with no Broker running, exports its broker card as one line of text, signed under a card signing context that no directory record carries, so the text cannot be published in the directory and a published card cannot be added (`REQ-broker-discovery-040`). A user adds another Broker's card on this side with `peers broker add`, naming this side's role: the card's signature is verified against the public key it carries, and the card's Broker is recorded as a peer that is not ephemeral, with that role, the card's addresses as the addresses known when it was recorded, and its alias, replacing an entry with the same fingerprint. Nothing passes between the two Brokers until their first link, which is authenticated by fingerprint as after pairing. Each side adds the other's card once, with complementary roles, and adding a card states the role the other side must take; a running dialer dials as soon as its card is added, so when both Brokers run the acceptor's side adds first. The card's version and expiry are not checked, because no Broker propagates it (`REQ-broker-pairing-071`, `REQ-broker-pairing-072`, `REQ-broker-pairing-075`, `REQ-broker-pairing-076`). Adding a card is a management operation that requires write permission on the configuration file of a system or user Broker, and exporting one requires read permission ([ADR-management-by-config-file-permission](adr-management-by-config-file-permission.md)).

## Consequences

A directory is initialised and made a peer of other Brokers on a host with no Broker and no network, and its first session links without a pairing key. Two running Brokers can also become peers this way when their users prefer carrying a card to carrying a key. A card can be stored in a repository or passed through a channel others can read.

**Costs accepted:**

- No mutual proof takes place when a card is added: each side trusts the key in the card its user was given. A card replaced in transit makes this side trust the replacement's key, so the channel that carries a card must protect its integrity, as the channel that carries a pairing key must protect its secrecy.
- Adding a card is one-sided. The side that added it treats the other as a peer whether or not the other side ever adds this side's card, and a connection that reaches a side that has not added the opener's card is refused as not a peer: a dialer then stops until its user adds the card again or asks for a redial once the other side has added this side's card ([ADR-bounded-redial-startup-dial](adr-bounded-redial-startup-dial.md)).
- The user chooses the roles. Two dialers fail to link, two acceptors never link, and the swap of roles takes adding the cards again on both sides. A Broker that runs only at times, such as a CI session, links at each start whichever its role, by its startup dial ([ADR-bounded-redial-startup-dial](adr-bounded-redial-startup-dial.md)); making it the dialer when it can reach the other side is a recommendation for the fastest start, not a necessity, because the dialer keeps trying for `link.redial_for` where the acceptor makes 3 rounds, and redials after a drop during the run.
- A card's addresses are those of the moment it was exported. An acceptor whose addresses change before the first link is unreachable from a dialer that holds only its card, until the acceptor's startup dial reaches the dialer, the acceptor's user runs `peers broker connect <broker>` and it reaches the dialer, the dialer's user adds a fresh card or the pair pairs again.
- An exported card of a private Broker gives whoever holds the text its advertised addresses, including its relay addresses and rendezvous ids, though it cannot be published with them.
- A card signed under the card signing context is a second signed form beside the directory record; a Broker of an earlier release cannot add it.
- An unpairing on one side is not seen by the other, as after pairing.
