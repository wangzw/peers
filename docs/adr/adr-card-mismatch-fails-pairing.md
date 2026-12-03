# Fail a pairing whose endpoint matches no held card for a globally unique address

## Context

A [broker card](../glossary.md) is signed by its publisher and travels through the whole connected network ([ADR-signed-directory-reconciliation](adr-signed-directory-reconciliation.md)). The signature proves who published the card, not that what it states is true: the card is self-reported, and nothing checks that the advertised addresses in it belong to the publisher. A Broker holding a card for an address therefore holds a claim "the Broker at this address has this fingerprint", made by a party it may never have met.

When a user initiates pairing with an address, the pairing key authenticates whoever answers ([ADR-pairing-key-trust](adr-pairing-key-trust.md)). That does not tell the user whether the Broker that answered is the one the user meant: a host name can be redirected, and a pre-provisioned static key may be known to more Brokers than the intended one ([ADR-static-pairing-key](adr-static-pairing-key.md)). A card held for the address is the only other statement about who should answer there.

The user who initiates a pairing cannot judge a fingerprint: it is 64 hexadecimal digits, and the user has no reference value at hand. A check that reports a mismatch and lets the pairing proceed, or that asks the user to confirm, leaves the decision with the party least able to make it. The requirements forbid any way for the user to override the check (`REQ-broker-pairing-023`).

An address identifies one host only when it is globally unique. A fully qualified host name in the public namespace and a globally routable IP address name the same endpoint from every network. The host name `localhost`, a single-label host name and names under `.localhost`, `.local` and `.home.arpa` are resolved by each host or each local network on its own, so they are not globally unique either. A private, link-local, loopback or unique-local address, and the shared address space used by carrier and overlay networks, names a different host in each network that uses it, and the default advertised address of most Brokers is such an address ([ADR-advertised-address](adr-advertised-address.md)). A card listing `192.168.1.10:17443` says nothing about which Broker answers at `192.168.1.10:17443` in another network.

A card stays valid until 7 days after its publisher last renewed it, and a publisher renews it daily while public.

## Options Considered

### Warn about the mismatch and complete the pairing

The pairing completes, and its result carries a warning naming the cards whose fingerprint differs from the one presented.

**Rejected**: trust is established before the user reads the warning, and the warning asks the user to judge a fingerprint, which the user cannot do; the check then protects no one who does not already know the right fingerprint.

### Fail on a mismatch, with a parameter or a follow-up call that completes the pairing anyway

The pairing fails by default, and the user can repeat it with an override.

**Rejected**: the override returns the decision to the user, with the same defect as the warning, and the requirements exclude it.

### Fail on a mismatch for every address a held card lists

Every address, private ones included, is checked against the held cards.

**Rejected**: a public Broker whose card lists a private address blocks every holder of that card from pairing with any other Broker at the same private address in the holder's own network, for as long as the publisher keeps renewing the card, although the card says nothing about that network.

### Omit non-global addresses from the cards of public Brokers

A public Broker publishes only host names and globally routable addresses in its card, so every address in a card can be checked.

**Rejected**: a card carries the Broker's whole advertised address list (`REQ-broker-discovery-002`); Brokers on the publisher's own network could no longer learn its private addresses from its card.

### Fail on a mismatch for globally unique addresses only, with no override

When the address used to initiate pairing is a host name other than those above or a globally routable IP address, this Broker holds at least one card listing it, and the presented fingerprint matches none of those cards, the pairing fails before any pairing material is sent, and the result names each card's publisher by alias and fingerprint. A fingerprint matching any held card for the address passes.

**Adopted**; see Decision.

## Decision

Adopt the check for globally unique addresses only. A pairing initiated with a host name other than those above or a globally routable IP address fails, and no trust is established, when this Broker holds a card for that address and the endpoint presents a fingerprint that none of those cards lists. Private, link-local, loopback, unique-local and shared-address-space addresses are not checked, and neither is a relay address, whose rendezvous id already binds the target's fingerprint, nor the host name `localhost`, a single-label host name, or a host name under `.localhost`, `.local` or `.home.arpa`. The check runs inside the TLS handshake, so the endpoint that fails it receives neither this Broker's certificate nor the lookup tag. No parameter, call or setting overrides it. After a Broker's identity changes legitimately, pairing with its address succeeds again once the old card expires or once this Broker holds the new identity's own card.

## Consequences

The decision about a mismatch is made by the system and never shifted to the user. A Broker steered to a wrong endpoint at a globally unique address that a held card covers learns nothing it could reuse. The failure text gives the user what is known: the fingerprint presented and who claimed otherwise.

**Costs accepted:**

- A card is self-reported. A public Broker whose card lists another Broker's globally unique address prevents every holder of that card from pairing with the Broker really at that address, unless the holder also holds that Broker's own card, for as long as the publisher keeps renewing the card. The failure names the card's publisher by alias and fingerprint; no way to overrule the card exists, and the user pairs through another address of the intended Broker that no such card lists, or waits for the card to stop being renewed and expire.
- After a legitimate identity change, a holder of the old card cannot pair with that address until the old card expires, 7 days after the old identity's last renewal, unless the new identity is public and its card has reached the holder.
- Inside a private network the card check does not detect a pairing steered to the wrong host at a private address; there the pairing key alone authenticates the other side.

## Invalidation Conditions

The decision rests on cards being self-reported and on most addresses that a card shares between networks being private. It stops holding when cards gain a verification of the addresses they list, so that a card's claim about an address can be trusted, or when blocked pairings caused by cards listing other Brokers' global addresses turn out to be common enough that holders regularly cannot reach Brokers they intend to pair with.
