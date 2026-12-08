# relayws

`relayws` is the minimal WebSocket implementation ([REF-websocket](../../references.md)) used by a [relay](../../glossary.md)'s data connections: the opening handshake on both sides and the framing of binary messages, Ping, Pong and close. It is the importable package `github.com/wangzw/peers/pkg/relay/relayws`, a subpackage of `pkg/relay`, shared by the relay server and [relayclient](design-relayclient.md), and it imports the standard library only. It applies none of the protocol's rules about what a frame means: it reads each frame into a buffer the caller supplies and reports it, and the caller decides which frames close the connection and with which code. It dials nothing.

## Responsibilities

- Complete or refuse the server side of an opening handshake on a connection taken over from `net/http`, after checking the request, so that a caller can hold an accepted upgrade request and answer it later with the 101 or with an HTTP error.
- Perform the client side of an opening handshake over a connection the caller dialed and secured, returning a non-101 answer for the caller to decode.
- Read one frame at a time into the caller's buffer, unmasking in place, and report its kind, FIN bit, length and close code and reason.
- Write binary, Ping, Pong and close frames, masked from a client and unmasked from a server, each frame whole, refusing payloads over 32 KiB.

### Non-Responsibilities

- No dialing, name resolution or TLS: callers pass connections.
- None of the relay protocol's closes, rates or timers — answering Pings, counting control frames, closing on text, empty, fragmented or oversize messages, and the ping, frame and idle timeouts — which belong to the relay server and to [relayclient](design-relayclient.md).
- No refusal of `Origin` and no credential check; the relay server does both before it calls `Accept`.
- No extensions, no reassembly of fragmented messages, no text messages on send.
- No message buffer of its own.

## External Interface Contract

```go
func Accept(w http.ResponseWriter, r *http.Request, o ServerOptions) (*Conn, error)
func Client(ctx context.Context, c net.Conn, req ClientRequest) (*Conn, *http.Response, error)

type ServerOptions struct{ Subprotocol string }
type ClientRequest struct {
	URL                    *url.URL
	Subprotocol            string
	Header                 http.Header
	MaxResponseHeaderBytes int
}

func (c *Conn) Complete() error
func (c *Conn) Refuse(status int, header http.Header, body []byte) error
func (c *Conn) NextFrame(buf []byte) (Frame, error)
func (c *Conn) WriteBinary(payload []byte) error
func (c *Conn) WritePing(payload []byte) error
func (c *Conn) WritePong(payload []byte) error
func (c *Conn) WriteClose(code uint16, reason string) error
func (c *Conn) SetReadDeadline(t time.Time) error
func (c *Conn) SetWriteDeadline(t time.Time) error
func (c *Conn) Close() error

const MaxMessage = 32 << 10

type Frame struct {
	Kind   FrameKind
	N      int
	Fin    bool
	Code   uint16
	Reason string
}
```

`relayws` is unstable: an incompatible change to its exported interface is allowed in a minor release and listed in `CHANGELOG.md`.

## Dependencies

The standard library only and no package of this repository, so the relay server and the Broker's relay client can share it while the importable relay packages import nothing under `internal/`. Its tests use `golang.org/x/net/websocket` as an independent peer and exchange binary messages, Pings and closes with it, and its frame reader is fuzzed.

## UML Diagrams

A server `Conn` starts accepted; `Complete` makes it open; `Refuse` moves it to refused while it writes the HTTP answer, closes the connection and leaves it closed. A client `Conn` starts open. `WriteClose` moves an open `Conn` to close-sent, where reads continue and the data and control writes return `ErrState`. `Close` closes a `Conn` from every state and is idempotent: after `Refuse`, which has already closed the connection, it returns nil without closing again. A read or a write failure stops that direction in any state without changing the state, and a state change does not overwrite the closed state a concurrent `Close` already set.

```mermaid
stateDiagram-v2
    [*] --> accepted: Accept
    accepted --> open: Complete
    accepted --> refused: Refuse
    refused --> closed: Refuse writes and closes
    [*] --> open: Client
    open --> closeSent: WriteClose
    accepted --> closed: Close
    open --> closed: Close
    closeSent --> closed: Close
```

## Core Data Structures

`Frame` is one frame as `NextFrame` reports it. `Kind` is the frame kind, `N` the payload length whose bytes are `buf[:N]` of the caller's buffer, `Fin` the FIN bit as received, and `Code` and `Reason` a close frame's status and reason. A close frame with an empty body reports `Code` 0 and an empty `Reason`; the payload, when the body carries a code, remains in `buf[:N]`.

`FrameKind` reports one of `FrameBinary`, `FrameText`, `FrameContinuation`, `FramePing`, `FramePong` and `FrameClose`. A text frame, a binary frame with no payload, a data frame without FIN and a continuation frame are reported as received; the package refuses none of them and reassembles none.

`MaxMessage` is 32 KiB and bounds a data frame's payload in each direction.

### State at a Glance

| State | What it means | What is happening | Mental image |
|---|---|---|---|
| accepted | A server has taken over the connection and owes its answer. | The caller may call `Complete` or `Refuse`; every frame method returns `ErrState`. | A held request waiting for its answer. |
| open | Frames flow in both directions. | `NextFrame` reads and every write method sends. | An open pipe. |
| close-sent | This side sent a close frame. | Reads continue so the caller can read the answering close; the data and control writes return `ErrState`. | A pipe with one end shut for writing. |
| refused | `Refuse` wrote an HTTP answer and is closing the connection. | Every frame method returns `ErrState`; `Close` returns nil. | A request answered and being hung up. |
| closed | `Close` ran, or `Refuse` finished. | Reads and writes return errors wrapping `ErrState`. | A cut pipe. |

## Core Algorithms and Flows

### Server Handshake

`Accept` checks, in this order: the method is `GET`; the request is HTTP/1.1; an `Upgrade` header contains the token `websocket` and a `Connection` header contains `upgrade`, both compared without regard to case across comma-separated lists and repeated header lines; `Sec-WebSocket-Version` is `13`; `Sec-WebSocket-Key` is base64 of 16 bytes; and a `Sec-WebSocket-Protocol` offer contains `o.Subprotocol` as one exact, case-sensitive token. `Accept` ignores `Sec-WebSocket-Extensions`, `Origin` and every other header. It hijacks only after every check passes, clears the connection's deadlines and writes nothing; a response writer that cannot be hijacked fails the check and leaves `w` usable.

`Complete` writes `HTTP/1.1 101 Switching Protocols` with `Upgrade: websocket`, `Connection: Upgrade`, the `Sec-WebSocket-Accept` value of RFC 6455 section 4.2.2 and `Sec-WebSocket-Protocol` set to the subprotocol, writes no extension header and flushes. `Refuse` accepts a status from 200 to 599 other than 101 and writes the status line, the caller's headers, `Content-Length` of the body and `Connection: close`, then the body, flushes and closes the connection, leaving the `Conn` closed so a later `Close` returns nil; its two headers replace any caller value. A status outside that range returns an error, writes nothing and leaves the state unchanged.

### Client Handshake

`Client` writes `GET <URL.RequestURI()> HTTP/1.1` with `Host` from the URL, `Upgrade: websocket`, `Connection: Upgrade`, `Sec-WebSocket-Version: 13`, a fresh `Sec-WebSocket-Key` of 16 random bytes, the offered subprotocol and then the caller's headers. It sends no `Origin` and no extension offer. A caller header naming `Host`, `Upgrade`, `Connection` or a `Sec-WebSocket-*` header, an empty subprotocol or a URL without a host fails before any I/O.

The answer's status line and headers are read within `MaxResponseHeaderBytes`, 8 KiB when it is 0, through a 4 KiB buffered reader that the returned `Conn` keeps, so bytes that follow the answer are not lost. A non-101 answer returns the parsed response with a body of at most the first 4 KiB and an error wrapping `ErrHandshake`; a body in chunked transfer coding is decoded, and a 1xx, 204 or 304 answer has an empty body. A 101 is accepted only with `Upgrade: websocket`, a `Connection` header containing `upgrade`, the expected `Sec-WebSocket-Accept`, `Sec-WebSocket-Protocol` exactly equal to the offered subprotocol and no `Sec-WebSocket-Extensions`; any other 101 returns the parsed response with an error wrapping `ErrHandshake`. The context's deadline becomes the connection's deadline and its cancellation interrupts the handshake; both deadlines are cleared on return, and `Client` never closes the connection.

### Reading Frames

`NextFrame` reads one frame, payload included. It refuses, before reading the payload:

- a frame from a client without the mask bit: `ErrUnmasked`;
- a frame with the mask bit on a client `Conn`: `ErrProtocol`;
- a reserved bit, an opcode RFC 6455 reserves, a control frame without FIN or with more than 125 bytes of payload, a 64-bit length with its most significant bit set, a length not written in the minimal number of bytes, and a close body of one byte: `ErrProtocol`;
- a data frame over `MaxMessage`: `ErrMessageTooBig`;
- a frame within those limits whose payload does not fit the caller's buffer: an error wrapping `io.ErrShortBuffer`.

Every other frame is read into `buf[:N]`, unmasked in place from the 4-byte key that follows the header, and reported with its kind, FIN bit and length; a close frame is also reported with the code and reason parsed from its body. Ping and Pong are reported and never answered.

### Writing Frames

The package writes every frame whole with FIN set and never fragments. A server writes the header through the writer `net/http` hands over on hijacking, flushes it, and then writes the caller's payload unmasked through the connection itself, so the caller's payload is never copied. A client masks into a reusable buffer of `MaxMessage` plus the 14-byte maximum header with a fresh 4-byte key from `crypto/rand`, so that one frame is one write. `WriteBinary` accepts a payload from 0 to `MaxMessage` bytes; `WritePing` and `WritePong` accept up to 125 bytes; `WriteClose` accepts a code from 1000 to 4999 other than 1004, 1005, 1006 and 1015 and a reason of up to 123 bytes. A refusing write writes nothing. After `WriteClose`, the data and control writes return `ErrState` and `NextFrame` keeps reading so the caller can read the answering close; `WriteClose` neither waits for that close nor closes the connection.

A server `Conn` holds only the 4 KiB reader and writer `net/http` hands over on hijacking. A client `Conn` holds a 4 KiB reader and the masking write buffer. No `Conn` holds a message buffer. `NextFrame` of binary frames and the binary, Ping and Pong writes allocate nothing in steady state; reading and writing a close frame may allocate for its reason.

## Error and Failure Semantics

`ErrHandshake` reports a failed opening handshake and names the check that failed without quoting a header value or a key. `ErrState` reports a call invalid for the connection's state. `ErrProtocol` reports a framing fault. `ErrUnmasked` reports an unmasked frame from a client. `ErrMessageTooBig` reports a data frame over `MaxMessage`. A frame whose payload does not fit the caller's buffer returns an error wrapping `io.ErrShortBuffer` and none of those sentinels. The sentinels are compared with `errors.Is`.

A read deadline that expires before the first byte of a frame was consumed returns the timeout error and leaves the `Conn` readable; any other read failure ends reading. A write that fails, a deadline included, ends writing. After either ends, that direction's calls return an error wrapping `ErrState`. A failed `Accept` check leaves the response writer usable. `Client` never closes the caller's connection. No returned error text quotes a request or response header value, a key, a token or payload bytes.

## Concurrency and Transaction Boundaries

One goroutine calls `NextFrame` at a time. The write methods may be called from several goroutines at once; each frame is written whole under the `Conn`'s write lock, which serializes frame writes only. `Close`, `SetReadDeadline` and `SetWriteDeadline` may be called from any goroutine at any time, and `Close` unblocks a pending `NextFrame` and a blocked write.

## Implementation Status

| Capability | Status | Code |
|---|---|---|
| Server handshake | Implemented | `pkg/relay/relayws/server.go` `Accept`, `(*Conn).Complete`, `(*Conn).Refuse` |
| Client handshake | Implemented | `pkg/relay/relayws/client.go` `Client` |
| Frame reading | Implemented | `pkg/relay/relayws/frame.go` `(*Conn).NextFrame` |
| Frame writing | Implemented | `pkg/relay/relayws/frame.go` `(*Conn).WriteBinary`, `(*Conn).WritePing`, `(*Conn).WritePong`, `(*Conn).WriteClose` |
| Connection control | Implemented | `pkg/relay/relayws/conn.go` `(*Conn).SetReadDeadline`, `(*Conn).SetWriteDeadline`, `(*Conn).Close` |
