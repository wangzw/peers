# Inject test faults through the product's dialer

## Context

Tests need a peer unreachable, a connection cut, or the bytes of a connection observed. They may not change network configuration on the test machine or inside a container, may not capture packets, and rebuild scenarios with test tools, product injection points and mocks ([ADR-tests-change-no-host-state](adr-tests-change-no-host-state.md)). Creating containers, and the networks Docker creates from compose definitions, is allowed.

A fault has to reach a connection somewhere. A stand-in for a peer can refuse or reset the connections it accepts, but it cannot reach a Broker's outbound connection to a real peer or relay, and no kernel rule may be used to reach it instead.

A relay normally runs behind a gateway, an HTTPS reverse proxy that terminates the TLS a Broker opens and forwards plain HTTP to the relay. Gateways buffer streamed responses, cut idle connections, stop forwarding a connection, add or rewrite the client-address header and delay upgrade answers. These faults arise between the Broker's connection and the relay, after the dial, so a hook at the dialer cannot produce them.

## Options Considered

### Netfilter rules inside containers

Add, remove and drop packets with `iptables`, `ip6tables` or `nft` on the container that holds the connection.

**Rejected**: the policy record forbids it. It also needs NET_ADMIN in the container and gives the test no clean way to observe what the product did.

### A proxy on the listening side with changed advertised addresses

A test proxy accepts the connection the product would have accepted and advertises its own address in place of the target's.

**Rejected**: it changes the source and advertised addresses that tests assert, the per-source connection limits and the relay log's sources, so a test that passes would be asserting a topology the product never has.

### A dial-side hook in the product

The product performs every TCP dial through one function that a test build can point at a user-space proxy.

**Adopted**; see Decision.

## Decision

Inject faults at the dialer. Every TCP dial a Broker makes to another Broker or to a relay goes through `internal/netdial`, and a test build hands each dial to a user-space proxy that answers it. This holds for every connection of the relay protocol: the Broker opens its HTTP requests to a relay, its registration stream and its WebSocket data connections through `internal/netdial`, so the proxy answers each connection a Broker opens to a relay or to the gateway in front of it.

A dial can carry its purpose, so that a fault can reach one kind of connection to an address and leave the other connections to the same address alone. A caller marks the context of a dial with `netdial.WithPurpose`, naming one of three kinds of relay connection: `relay-request`, a request to the relay; `relay-stream`, the connection that holds a registration with the relay open; `relay-data`, a connection that carries the data of one relayed connection. A test build sends the purpose to the proxy with the network and the address, and a proxy rule may name a purpose; a release build ignores it.

Injection points exist only in test builds: a release build dials through the standard library and contains no hook.

Faults of a gateway come from the test gateway in `test/e2e/node`, a user-space HTTPS reverse proxy that a node agent runs in front of a relay. It terminates TLS with a certificate from the test certificate authority, forwards HTTP/1.1 requests, WebSocket upgrades and server-sent event streams to the relay over plain HTTP, and adds the client's address in a forwarding header. Through the end-to-end control interface a test makes it buffer event streams, cut streamed responses and upgraded connections after an idle time, stop forwarding a connection without closing it, forge or strip the forwarding header, or delay upgrade answers, and can make it spread requests over a pool of upstream connections it keeps open, as gateways do. It listens on an address the test names, needs no privilege and changes no network configuration.

## Consequences

- The real `net.Dialer` path no longer runs in container end-to-end tests. Local-host end-to-end tests and unit tests keep it covered.
- A fault injected at the dialing side reads differently from a kernel one: a reset reaches the dialer as EOF or EPIPE, not as ECONNRESET.
- A node without the hook, such as a release image or an older release binary, refuses every fault aimed at it, and a test that needs a fault must run that node with the hook.
- The proxy's request line is `DIAL <network> <address>`, with the purpose as an optional fourth field, so the proxy serves binaries that mark no dial. A rule that names no purpose applies to every connection to its targets; a rule that names a purpose applies only to connections dialed with it, and never to a dial without a purpose.
- The HTTP clients of updates and the release check (`internal/update`, `cmd/peers/update_cmd.go`) do not go through `internal/netdial`. The `checkdials` lint covers raw TCP dials and gRPC client connections (`net.Dial*`, `net.Dialer`, `tls.Dial*`, `tls.Dialer`, `grpc.NewClient`, `grpc.Dial*`) and HTTP clients in product code (an `http.Transport` whose `DialContext` does not come from `netdial`, `http.DefaultTransport`, `http.DefaultClient`, `http.Get`, `http.Post`, `http.Head`, `http.PostForm`); its HTTP rules do not scan `internal/update`, and the update command's client in `cmd/peers/update_cmd.go` carries a `//netdial:allow` marker.

## Invalidation Conditions

- The product needs a TCP dial that cannot go through `internal/netdial`.
- A fault cannot be expressed at the dialing side, and needs a hook nearer the connection instead.
- A gateway behaviour a test needs cannot be produced by a user-space reverse proxy.
