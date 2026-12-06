# Give the relay an HTTP control plane with a registration event stream and a negotiated data plane

## Context

A [relay](../glossary.md) joins two Brokers that cannot connect directly ([ADR-connection-layer-relay](adr-connection-layer-relay.md)). Its protocol must cross an HTTPS reverse proxy, which is the deployment most operators choose, and that proxy forwards HTTP/1.1 requests and WebSocket upgrades but no arbitrary framed protocol. A registered Broker must learn of a dial while it holds no request open, and it must be able to refuse a dial rather than have one forced on it. The bytes of a relayed connection are separate from the relay's control traffic and need their own connection on each side.

Each relayed connection must stay independent of the registration it was set up through, so that superseding or abandoning a registration closes no link ([ADR-relay-one-connection-per-leg](adr-relay-one-connection-per-leg.md), `REQ-relay-047` to `REQ-relay-049`). A relay serves Brokers only and offers no administration ([ADR-relay-users-file](adr-relay-users-file.md)). A release that speaks a new protocol does not interoperate with one that speaks the old.

## Options Considered

### Keep the framed leg protocol and tunnel it through the gateway

Each connection stays a TLS connection carrying length-prefixed frames, and the gateway forwards it as an opaque connection.

**Rejected**: a gateway forwards HTTP and WebSocket, not an arbitrary framed protocol on a port of its own; the deployment would need a second public port and a proxy that passes raw TLS, and every gateway feature for request routing and logging would be unavailable.

### Put every connection, control and data, into one WebSocket

The control plane and the data connections all upgrade to WebSocket, and messages inside carry every request, answer, event and byte.

**Rejected**: request and response semantics, status codes, cache headers and the error model would be reimplemented inside the WebSocket; a gateway could not apply them; and an operator could not check a relay with a one-line HTTP request.

### HTTP control plane with request and response bodies, a registration event stream, and a negotiated data plane

The control plane is an HTTP/1.1 API under `/v2/`: each request carries a JSON body and gets a JSON answer, a registration is one request answered with an event stream on which the relay sends dial notifications, and a dial request is held until its target accepts or declines. A data connection upgrades to WebSocket and presents a one-time token. The data-plane protocol is negotiated per side.

**Adopted** — see Decision.

### A raw TCP data plane

A data connection is a TCP connection carrying the two Brokers' bytes, with the token presented first.

**Rejected**: a gateway does not forward a raw TCP connection opened to its HTTPS port, so the deployment behind a gateway could not use it, and the relay's single public port would carry a second protocol that a proxy cannot route.

## Decision

Adopt relay protocol version 2: an HTTP/1.1 control plane under `/v2/`, in which every request is authenticated with a bearer relay API key and answered with a JSON body and the protocol's error model; a registration is one request answered with an event stream on which the relay sends dial notifications, heartbeats and notices, and the registration lasts as long as that stream; a dial request is held until the target accepts or declines it, and the dialer learns the outcome; the relay issues a one-time token for each side of a dial, and a data connection presents it when it upgrades to WebSocket. The data plane is negotiated: the control plane states the data-plane protocols both sides support, and WebSocket is the first.

Each relayed connection is its own pair of data connections, one from each Broker, independent of the registration stream that set it up. The relay never parses the bytes a relayed connection carries. Version 2 does not interoperate with relay protocol version 1.

## Consequences

A relay is one HTTPS endpoint that a gateway already forwards, and an operator can check it with an HTTP request. A dial is accepted or declined explicitly, so a target controls what it is asked to carry. A registration stream carries dial notifications without the target polling. The data plane can gain a protocol without a new control plane.

**Costs accepted:**

- A registration holds one long-lived HTTP response open, so a gateway in front of the relay must keep idle streamed responses and WebSocket connections for at least 30 seconds (`REQ-relay-073`).
- Every request and event carries HTTP and JSON framing beside the relay's own fields.
- The relay and the Broker's relay client each implement an HTTP control plane and a WebSocket data plane instead of one framed protocol.
- A relay of this protocol and a Broker or relay of version 1 cannot use each other.

## Invalidation Conditions

When every deployment of the relay terminates TLS inside the relay with no gateway in front, and a framed protocol on the relay's port would cost less than HTTP and WebSocket, the choice of transport no longer follows from the deployment.
