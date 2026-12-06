# Authenticate Brokers by a bearer relay API key and data connections by one-time relay tokens

## Context

A [Broker](../glossary.md) authenticates to a relay with a [relay API key](../glossary.md), a bearer secret valid at one relay ([ADR-connection-layer-relay](adr-connection-layer-relay.md)). The relay checks it on every authenticated request of its HTTP control plane ([ADR-relay-http-control-plane](adr-relay-http-control-plane.md)), under limits that allow many requests per minute and connections from unknown sources. The key must not travel on the data connections, which carry the two Brokers' bytes and are opened by a second protocol.

A registration must be usable once, at the relay it names, and only by the holder of the Broker's identity key. A relay is untrusted and a network attacker or a gateway sees every value presented to it. A data connection arrives from a source address that a gateway or NAT may change.

## Options Considered

### The relay API key on every connection, the data connections included

A data connection presents the same key as the control plane.

**Rejected**: it would put the long-lived key on the protocol that carries the link's bytes and on every data connection, and a data connection needs to authorize only one dial and one side.

### A login session with a cookie or a session token

A Broker logs in once with its key and receives a session credential for later requests.

**Rejected**: it adds session state to the relay and a login round trip, while the key is already a secret protected by HTTPS and can be checked on each request against its hash at the cost of one hash and one map lookup ([ADR-relay-api-key-plain-hash](adr-relay-api-key-plain-hash.md)).

### Sign every control-plane request with the Broker's identity key

Each request carries a signature over its content, and the relay verifies it against the registered public key.

**Rejected**: the relay would need the Broker's public key before the first request, which is exactly what the registration provides, and every request would carry a signature where one per registration already binds the identity.

### A one-time relay token for each side of a dial

The relay issues a short-lived token through the control plane for one dial and one side, and a data connection presents it as its first credential.

**Adopted** — see Decision.

### Bind each token to the client address that obtained it

A token presented from another address is refused.

**Rejected**: a gateway or NAT changes the source address between the control-plane request and the data connection, so an honest Broker behind one would be refused; the token itself, one-time and short-lived, is the credential.

### Bind a registration to keying material exported from its connection

The registration statement is signed over a secret exported from the TLS connection it arrives on, as version 1 did.

**Rejected**: a control-plane request has no connection of its own to bind to, and a request can be answered and a stream kept open without such an export. A nonce is a value the relay issues to one relay user and accepts once, so a captured registration cannot be replayed at this relay or at another.

## Decision

Adopt a bearer relay API key on every control-plane request over HTTPS, and one-time relay tokens on the data connections. The relay checks the key against its stored hash on every authenticated request. A registration request carries a statement signed with the Broker's identity key over a nonce the relay issued to that relay user, the relay's canonical address and the rendezvous id; the nonce is accepted once.

The relay issues a relay token through the control plane for one side of one dial. The token is bound to the relay user and relay API key that obtained it, to that dial and to its purpose, dial or accept, is valid for the token lifetime, and is unusable a second time; it is not bound to a client address. A data connection presents it first, in the upgrade request's `Authorization` header and never in the URL (`REQ-relay-074`, `REQ-relay-076`, `REQ-relay-082`).

## Consequences

The long-lived key travels only on the control plane, and each data connection carries a credential that authorizes one side of one dial and expires within seconds. A captured registration statement cannot be replayed. A data connection may arrive through a gateway or a NAT that changed its source address, and is accepted.

**Costs accepted:**

- The control plane hashes the key on every request, under the rate limits that bound how many requests one key may make.
- The relay must issue and remember a nonce per relay user until it is accepted or expires, and a token per side of each dial until it is used or expires.
- A gateway that terminates TLS sees the key and the statements, because it forwards the control plane in plaintext; it already sees every request by design.
- A token presented in a URL would be logged by a gateway; the protocol forbids that, but the relay cannot enforce what a Broker writes.
