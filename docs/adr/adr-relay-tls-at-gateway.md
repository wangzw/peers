# Verify a relay's certificate as an HTTPS client does, with an explicit per-relay control for a self-signed certificate

## Context

A [Broker](../glossary.md) presents its [relay API key](../glossary.md) to a relay, and that key is a bearer credential valid at one relay. A Broker must therefore know it reaches the intended relay before it sends the key.

A relay is reached in one of two deployments. Through a gateway, the gateway holds a certificate from a public certificate authority for the relay's host name. On its own, a relay presents a self-signed certificate naming its host.

A fingerprint pinned in each Broker's entry must be carried by every Broker that uses the relay, and it breaks whenever the relay's certificate changes.

The end-to-end protection of a link is independent of how a Broker verifies the relay, because the two Brokers still authenticate each other inside the relayed connection.

## Options Considered

### Pin the relay certificate's fingerprint per entry

Each Broker's entry carries the relay certificate's fingerprint. When the relay's certificate changes, every Broker's entry must be updated before that Broker can use the relay again.

**Rejected**: the value must be carried to every Broker and replaced on every certificate change, and a relay that generates its own certificate cannot be used without distributing a new value.

### A certificate authority file per entry

Each Broker's entry names a certificate authority file that the relay's certificate verifies against. When the relay's certificate changes under the same authority, the entry keeps working; a self-signed relay's new certificate needs a new file.

**Rejected**: every Broker must hold and manage a file beside its configuration, and a self-signed relay's certificate change replaces that file on every Broker.

### Trust on first use

A Broker records the certificate a relay presents on its first connection and compares later presentations with it. When the relay's certificate changes, the Broker refuses the relay until the record is cleared.

**Rejected**: a Broker would record a certificate the relay chooses on an unauthenticated first connection, and a relay that generates a new certificate would be refused until that Broker's record is cleared.

### Verify against the public authorities, with an explicit per-relay control for a self-signed certificate

A Broker verifies the relay's certificate against the public certificate authorities for the entry's host, as an HTTPS client does. An entry may set a boolean that accepts instead a self-signed certificate naming that host and within its validity period. When the certificate changes, verification against the authorities keeps working, and a self-signed relay's new certificate is accepted on the same terms without any configuration change.

**Adopted** — see Decision.

## Decision

Adopt verification of the relay's certificate against the public certificate authorities for the host of the relay entry's address, inside the TLS handshake and before the relay API key is sent, with one explicit control per entry for a self-signed certificate (`REQ-relay-006`, `REQ-relay-078`).

The control is `relays.<name>.trust_self_signed`, a boolean that defaults to `false`. With it on, a self-signed certificate is accepted only when it names the entry's host and is within its validity period; nothing about the certificate is pinned, recorded or compared between connections, so a relay that generates a new certificate is accepted on the same terms. A refusal names the remedy: `peers config relay change <name> --trust-self-signed`, or the same key in the configuration file.

The product has no relay fingerprint, no certificate authority file and no trust on first use. A `relays.<name>.fingerprint` left in a configuration file is no longer used: the entry loads, the key is ignored with a warning and kept in the file, and it is not converted to `trust_self_signed`.

## Consequences

A Broker needs no value distributed beyond the relay's own certificate and the public authorities, and a relay may change its certificate freely. Tests verify relays through a test certificate authority, and the self-signed control has tests of its own.

**Costs accepted:**

- The self-signed control gives up the relay API key's protection against an active network attacker: an attacker on the path who presents a self-signed certificate naming the same host receives the key and can act as that relay user at that relay. The end-to-end protection of links is the same either way.
- A relay that presents a self-signed certificate is unusable until each Broker's entry sets the control.
- A configuration that carries the removed `relays.<name>.fingerprint` keeps the key with no effect until the user removes it.
