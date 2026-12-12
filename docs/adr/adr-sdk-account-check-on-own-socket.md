# Check the answering account on a socket the SDK opens itself before the gRPC client uses it

## Context

The SDK must not send a byte to a local socket before it has read the credentials of the process answering there and found an account that may serve it, and it must do so on every connection, reconnections included, so that a socket another account takes over after selection is never used. The Go SDK passes its own dialer to its gRPC client for this.

In Python, `grpcio`, the gRPC project's client ([REF-grpcio](../references.md)), opens and reopens its connections inside its C core and offers no dialer and no hook between connecting a socket and writing to it; its C core can adopt a connected descriptor, but the Python package does not expose that. grpclib ([REF-grpclib](../references.md)), a pure-Python asyncio client with one maintainer, creates each connection in one replaceable method that can take a connected socket. In Node.js, `@grpc/grpc-js` ([REF-grpc-js](../references.md)) can reach the connected socket only through members its API marks as internal, while Connect-ES ([REF-connect-es](../references.md)) hands its options to Node's `http2.connect`, whose `createConnection` callback supplies the stream each session runs on ([REF-node-http2](../references.md)). Node.js has no API for a socket's peer credentials. The SDK writes no file of its own (`REQ-sdk-013`).

## Options Considered

### grpcio with a probe before dialing

The SDK connects once, checks the credentials, closes, and lets grpcio dial the same path.

**Rejected**: the checked socket is not the one grpcio uses, and every reconnection grpcio makes is unchecked.

### grpcio behind an in-process relay

The SDK listens on a private socket, lets grpcio dial it, and for each accepted connection opens and checks its own connection to the Broker and copies bytes between the two.

**Rejected**: on macOS, which has no abstract socket namespace, the private socket is a file the SDK writes, which the SDK may not do; and every byte is copied through Python.

### A native extension that adopts a checked descriptor in grpcio's core

The SDK ships a compiled extension that connects and checks a socket and hands the descriptor to grpcio's C core.

**Rejected**: it binds a native build to grpcio's internal ABI for every Python release and platform, which is the cost a pure-Python package avoids.

### @grpc/grpc-js with its connection internals

The Node.js SDK subclasses `@grpc/grpc-js`'s channel credentials so that its connector checks the connected socket before the HTTP/2 session starts.

**Rejected**: it depends on members the library marks as internal, which change without a major release, while Connect-ES offers the same point through a documented option; on Node.js 24 that option needs the stream it supplies to hand the session the response one HTTP/2 frame at a time.

### The SDK opens and checks each socket and hands it to the gRPC client

Python uses grpclib, whose connection-creating method the SDK replaces with one that connects, checks and passes the socket on. Node.js uses Connect-ES over `http2.connect` with a `createConnection` that returns a stream which writes nothing until a native addon has connected the socket and read its credentials.

**Adopted** — see Decision.

## Decision

Adopt a socket the SDK connects and checks itself for every connection to the Broker, handed to the gRPC client before the client writes: in Python through grpclib with its connection method replaced, in TypeScript through Connect-ES's gRPC transport with `createConnection` and a native addon that connects the socket and reads its peer credentials.

## Consequences

Every SDK applies the same check at the same point, on every connection, with no file and no extra process.

**Costs accepted:**

- The Python SDK depends on a library with one maintainer and replaces a method that library does not document as public; it requires grpclib at one exact version, and an upgrade is a change the conformance suite and the unit tests must pass.
- The Python SDK is asyncio only; a synchronous program runs it inside an event loop.
- The Node.js SDK carries native code, prebuilt for every supported platform and architecture; a platform without a prebuild cannot use it, and the package requires a Node.js release the Connect-ES Node transport supports.
- The stream the Node.js SDK returns from `createConnection` must hand the HTTP/2 frames it reads to the session one at a time, which makes the SDK depend on the order in which Node's `http2` module and Connect-ES process a streamed connection; a new release of either can break it.

## Invalidation Conditions

- `grpcio` gains a public hook that runs on every connection before the first write, or grpclib stops being maintained.
- `@grpc/grpc-js` gains a public per-connection hook, or Connect-ES drops `createConnection` from its transport options.
