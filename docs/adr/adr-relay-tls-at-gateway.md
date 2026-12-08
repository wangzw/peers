# Verify a relay's certificate as an HTTPS client does, with an explicit per-relay control for a self-signed certificate

## Context

A [Broker](../glossary.md) presents its [relay API key](../glossary.md) to a relay, and that key is a bearer credential valid at one relay. A Broker must therefore know it reaches the intended relay before it sends the key.

A relay is reached in one of two deployments. Through a gateway, the gateway holds a certificate from a public certificate authority for the relay's host name, and the relay listens with plain HTTP/1.1 on the loopback interface by default. On its own, a relay generates a self-signed certificate naming the host of `relay.address`, either at start or from an existing pair in its data directory, and renews it when it expires within 30 days or when that host changes; it writes and logs no fingerprint. A relay's listener offers TLS 1.3 with ALPN `http/1.1` only.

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

### Require a certificate file and a key file in the relay's configuration

The operator supplies the relay's certificate and its private key, as version 1 required.

**Rejected**: the operator must obtain, renew and distribute the certificate or the key, a certificate change means changing the file on each relay, and a single-host deployment with no gateway would still need a certificate from somewhere. A relay behind a gateway holds no certificate of its own.

### Require a gateway in front of every relay

Every relay runs with plain HTTP on the loopback interface, and every deployment puts a gateway in front of it.

**Rejected**: a deployment of one host would need a second component to terminate TLS, and the relay would have no way to serve a host that wants no gateway.

### The relay terminates TLS itself with a certificate it generates when no gateway is in front, and the operator may choose plain HTTP behind a gateway

With `relay.tls: self_signed`, the relay generates a self-signed certificate naming the host of `relay.address` and renews it when it expires within 30 days or when that host changes. With `relay.tls: off`, the relay listens with plain HTTP on the loopback interface by default, and the operator may set any listen address; when that address is not loopback, the relay warns at every start that the hop from the gateway must be the loopback interface or an encrypted network. The relay logs no fingerprint, and its listener offers TLS 1.3 with ALPN `http/1.1` only.

**Adopted** — see Decision.

### Verify against the public authorities, with an explicit per-relay control for a self-signed certificate

A Broker verifies the relay's certificate against the public certificate authorities for the entry's host, as an HTTPS client does. An entry may set a boolean that accepts instead a self-signed certificate naming that host and within its validity period. When the certificate changes, verification against the authorities keeps working, and a self-signed relay's new certificate is accepted on the same terms without any configuration change.

**Adopted** — see Decision.

## Decision

Adopt verification of the relay's certificate against the public certificate authorities for the host of the relay entry's address, inside the TLS handshake and before the relay API key is sent, with one explicit control per entry for a self-signed certificate (`REQ-relay-006`, `REQ-relay-078`).

The control is `relays.<name>.trust_self_signed`, a boolean that defaults to `false`. With it on, a self-signed certificate is accepted only when it names the entry's host and is within its validity period; nothing about the certificate is pinned, recorded or compared between connections, so a relay that generates a new certificate is accepted on the same terms. A refusal names the remedy: `peers config relay change <name> --trust-self-signed`, or the same key in the configuration file; on an embedded Broker, `trust_self_signed=true` in the session's `--relay` option.

The product has no relay fingerprint, no certificate authority file and no trust on first use. A `relays.<name>.fingerprint` left in a configuration file is no longer used: the entry loads, the key is ignored with a warning and kept in the file, and it is not converted to `trust_self_signed`.

The relay itself terminates TLS only in `self_signed` mode. It keeps one key pair and certificate in its data directory, generates them when they are missing, do not parse, do not match, do not name the host of `relay.address` or expire within 30 days, checks them once a day while it runs, logs Info when it generates a pair, and logs no fingerprint. In `off` mode the relay reads and writes no certificate file and listens with plain HTTP; a listen address that is not loopback draws the warning `plain_http_exposed` at every start, in the log and in the status (`REQ-relay-077`, `REQ-relay-079`, `REQ-relay-104`).

## Consequences

A Broker needs no value distributed beyond the relay's own certificate and the public authorities, and a relay may change its certificate freely. Tests verify relays through a test certificate authority, and the self-signed control has tests of its own.

**Costs accepted:**

- The self-signed control gives up the relay API key's protection against an active network attacker: an attacker on the path who presents a self-signed certificate naming the same host receives the key and can act as that relay user at that relay. The end-to-end protection of links is the same either way.
- A relay that presents a self-signed certificate is unusable until each Broker's entry sets the control.
- A configuration that carries the removed `relays.<name>.fingerprint` keeps the key with no effect until the user removes it.
- A relay in `off` mode that listens beyond the loopback interface exposes its control plane in plaintext on that hop; the relay cannot tell whether the network encrypts it, so the operator must ensure it does.
- The relay keeps a certificate and key in its data directory in `self_signed` mode, and losing them changes the certificate Brokers receive.
