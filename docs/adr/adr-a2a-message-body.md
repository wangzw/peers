# Reuse A2A's Message structure, with its text, file and data parts, as the link message body

## Context

What one [Broker](../glossary.md) delivers to another over a [link](../glossary.md) is a text message, or a control message or content of a file transfer between two agents. A file transfer needs structured fields (offer, acceptance, decline, result) and a description of the file: its name, media type, and either its bytes or a reference to them. Interoperation between agents already has an open protocol, A2A ([REF-a2a](../references.md)), whose Message carries a list of parts, each holding text, raw bytes, a URL or a structured JSON value, with an optional file name and media type. Interoperation with agents that are not peers agents is outside the present scope, but the design must leave room for interoperation with A2A agents later. A link message format is hard to replace once Brokers of several versions coexist, and no capability negotiation between Brokers exists to choose among formats.

## Options Considered

### Provide the standard A2A endpoints

The Broker implements A2A's HTTP endpoints, and external A2A agents can connect directly.

**Not adopted**: it exceeds the present scope, since the endpoints, discovery documents and task semantics would all have to be implemented and verified. It is compatible with the adopted option and can be added without displacing it.

### A custom message body

The body of a link delivery request is a text field, and file transfers use message types of the project's own.

**Rejected**: on A2A interoperation the link message body would need a different structure, and Brokers of the old and new versions would need a conversion.

### File transfers as link frames of their own

Text messages keep the A2A body, and the offer, acceptance, decline, result and inline content of a file transfer travel as new link frame types beside the delivery request.

**Rejected**: A2A describes files and structured data in the same Message as text, so A2A interoperation would need a conversion for file transfers; the new frames would also need their own deduplication, delivery budget, rate limit and outcomes, which the delivery request already provides.

### Reuse the Message structure with text, file and data parts

The body of a link delivery request is an A2A Message. Its parts use A2A's text, file and data branches under A2A's field numbers. The system implements none of A2A's endpoints, discovery or task semantics.

**Adopted** — see Decision.

## Decision

Adopt A2A 1.0.0's Message structure as the body of a link delivery request, with A2A's field numbers: in Message, `message_id` (1), `role` (4) and `parts` (5); in Part, the `content` branches `text` (1), `raw` (2), `url` (3) and `data` (4, a JSON value), and `filename` (6) and `media_type` (7). The numbers of the A2A fields not carried, Message's 2, 3, 6, 7 and 8 and Part's `metadata` (5), are never assigned to other fields. A text message is exactly one text part. A file-transfer message is a data part holding its structured fields, followed, for an offer or inline content, by a file part that carries `filename`, `media_type` and either `raw` or a `url`. The system implements no other part of the A2A protocol.

## Consequences

Text messages and file transfers share one body and one delivery path, and when A2A endpoints are provided the body needs no other structure.

**Costs accepted:**

- The system cannot interoperate with external A2A agents, because reusing a data structure is not protocol compatibility.
- A Part admits combinations the system does not use, and its strings and data value carry no bound or format of their own, so every Broker, and for a file-transfer message the receiving adapter too, validates that a body is one text part or one of the defined file-transfer shapes with every field within its length, format and closed set of values, and refuses anything else.
- Strings in a Part must be UTF-8, while a file path or name need not be, so a file-transfer message carries such a value in a second, byte-exact form beside its text form.
- The `url` of an offer names the offer at the sender's Broker, by that Broker's fingerprint and the offer id, and nothing fetches it; an A2A client that received it could not resolve it.
- The Message structure evolves with A2A versions, the system stays fixed on 1.0.0, and interoperation may still need adaptation.

## Invalidation Conditions

This decision's "implement no other part" stops holding for the endpoints and discovery that message exchange needs, once a use case appears that calls for interoperation with A2A agents that are not peers agents; that interoperation is limited to exchanging messages, a reply is another message, and it involves none of A2A's tasks, streaming or push notifications.
