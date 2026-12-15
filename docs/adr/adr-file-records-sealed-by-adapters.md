# Seal file-transfer records end to end in the adapters with a key agreed by X25519

## Context

The records of a [file-transfer connection](../glossary.md) pass through both [Brokers](../glossary.md) and, on a relayed path, a [relay](../glossary.md) ([ADR-file-channel-forwarded-by-brokers](adr-file-channel-forwarded-by-brokers.md)). Neither the Brokers nor a relay may see the content such a connection carries: a [system Broker](../glossary.md) serves several accounts, and the file is read and written only by the [adapters](../glossary.md) of the two agents' accounts ([ADR-file-content-in-adapters](adr-file-content-in-adapters.md)). The receiving side decides each offer and issues a receive token in its acceptance, and the acceptance travels on the [link](../glossary.md), where the Brokers parse it to keep track of which agent may use which transfer. The TLS between two Brokers runs end to end through a relay, so a relay sees neither plaintext nor anything inside that TLS. Between two adapters of one Broker that run under the same OS uid, content may travel directly over the receiver's private Unix socket instead, with no Broker carrying it ([ADR-file-local-direct-copy](adr-file-local-direct-copy.md)); adapters of one Broker that take the different-uid direct transport keep this sealing over the Broker-brokered socketpair ([ADR-file-local-direct-transport](adr-file-local-direct-transport.md)).

## Options Considered

### Protect the content only by the TLS between the Brokers

The Brokers carry plaintext records over their TLS connection, as they carry messages.

**Rejected**: the relay sees only ciphertext, but both Brokers handle every file in plaintext, and a system Broker would hold every account's files in memory.

### The receiver issues the key in its acceptance

The receiving adapter generates a key and sends it with the receive token in the acceptance, over the link.

**Rejected**: the Brokers parse the acceptance to track the transfer, so every Broker on the path would hold the key and could decrypt the records.

### The adapters agree a key by X25519 and seal every record

Each adapter makes an ephemeral X25519 key pair per transfer ([REF-x25519](../references.md)); the sender's public key rides the offer and the receiver's the acceptance, beside the receive token. Each adapter derives the record keys from the shared secret and seals every record after the opening exchange.

**Adopted** — see Decision.

## Decision

Adopt end-to-end sealing in the adapters for every file-transfer connection, for the sealed same-Broker splice and for the direct transport between adapters of one Broker: each adapter makes an ephemeral X25519 key pair per transfer, publishes its public key in the offer or the acceptance, derives per-connection, per-direction keys from the shared secret, and seals every record after the opening exchange with authenticated encryption. The private keys and the shared secret never leave the adapter's memory. A direct transport carries the same sealed `TransferRecord` records over the Broker-brokered socketpair, and the Broker reads none of them ([ADR-file-local-direct-transport](adr-file-local-direct-transport.md)). A same-uid direct copy between adapters of one Broker carries no sealed record through the Broker, derives no connection key on its successful path, and uses the receiver's private Unix socket as [ADR-file-local-direct-copy](adr-file-local-direct-copy.md) records.

## Consequences

The Brokers and the relay forward ciphertext only, a Broker that merely carries or logs the offer and the acceptance learns nothing that decrypts a record, a direct transport leaves the sealed records on the adapters' socketpair, and a same-uid direct copy moves no content at the Broker at all.

**Costs accepted:**

- A Broker on the path that substitutes both public keys can read and alter the stream; this layer does not protect against a hostile Broker. A relay cannot do it, because the TLS between the Brokers runs end to end through the relay.
- Sealing proves only that a record comes from the other adapter, which holds the same keys and may itself be hostile, so each adapter still checks every record's length, offset and order against the transfer before acting on it.
- Every SDK implements X25519, key derivation and authenticated encryption; the Python SDK depends on the `PyNaCl` package ([REF-pynacl](../references.md)) for X25519 and ChaCha20-Poly1305, and derives HKDF-SHA256 with the standard library's `hmac` and `hashlib`, because its standard library has neither X25519 nor ChaCha20-Poly1305.
- Inline content rides a link message and is not sealed by this layer, so the Brokers on its path carry it in plaintext, as they carry a text message.
- A same-uid direct copy does not use this sealing; its protection is the operating-system account boundary, the private Unix socket and peer-credential check, and the receiver's verification of the source descriptor and digests, with the accept's key retained only for fallback ([ADR-file-local-direct-copy](adr-file-local-direct-copy.md)).

## Invalidation Conditions

- When a Broker on the path must be assumed hostile, the public keys need authenticating between the adapters, which this decision does not do.
