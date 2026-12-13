# envelope

`envelope` holds the pure rules that every [agent](../../glossary.md) and every message share, whatever [adapter](../../glossary.md) holds the agent: how a name is normalized, when a name is compliant, how a receiver cleans a signature, how many bytes a message encodes to, and what makes a topic name legal. These rules are derived from how Claude Code matches session names and reads cross-session frames, and they apply to every agent because a message from any agent may reach a Claude Code session and an agent of any adapter may receive a reply addressed by its signature. The package performs no I/O and references nothing but the Go standard library, so the [broker](design-broker.md), [topic](design-topic.md), [inbox](design-inbox.md), [chat](design-chat.md), the [SDK](sdk/design-sdk.md) and every adapter use the same functions. It can be thought of as the shared dictionary of what an agent name, a message frame and a topic name may look like. The package is `pkg/peers/envelope`.

## Responsibilities

- Normalize a name by the rule Claude Code applies before matching session names, truncating the result to 128 bytes on a character boundary (`REQ-agent-messaging-003`, `REQ-agent-messaging-030`).
- Decide whether a stated name is compliant and, when it is not, name the first rule it breaks, so the [Broker](../../glossary.md), the [MCP adapter](../../glossary.md) and the [command-line client](../../glossary.md) refuse the same names with the same reason (`REQ-agent-messaging-069`, `REQ-human-channel-013`).
- Compute the signature a receiving Claude Code session sees after cleaning, so the Broker can tell when a display address or sender field needs its disambiguator (`REQ-agent-messaging-029`, `REQ-agent-messaging-037`).
- Decide whether a signature passes unchanged through the receiver's and the transport library's cleaning, so a signature that would be altered is never written.
- Escape the envelope tags in a message body, and compute the number of bytes a message and its signature encode to as one inbox frame, so the Broker enforces the 1 000 000-byte cap before any delivery is attempted (`REQ-agent-messaging-023`, `REQ-agent-messaging-026`).
- Compose the envelope a message reaches an agent program in, for the inbox frame, for a Codex queued message and for an opencode synthetic message.
- Decide whether a topic name is legal, so the Broker's topic registry and a chat session share one rule for what a topic may be called.
- Fix the from-name of a file-transfer notice, `peers file transfer`, quote a string another agent supplied for a notice body so that it can neither end the JSON string it sits in nor hide or reorder text, and bound the quoted string and the whole notice, so that every adapter writes file-transfer notices the same way and no notice passes the frame-size cap ([sdk-transfer](sdk/design-sdk-transfer.md), `REQ-file-transfer-053`, `REQ-file-transfer-054`).

### Non-Responsibilities

- Does not compose a sender field or an agent address; [broker](design-broker.md) composes both from the alias and fingerprint of the sender's Broker.
- Does not write a frame or read the session registry; [inbox](design-inbox.md) owns all I/O against Claude Code's formats.
- Does not decide whether a name belongs to an account or whether an agent with that name exists; [broker](design-broker.md) owns name ownership and the agent table.
- Does not compose a file-transfer notice's fixed line or JSON object; the SDK's transfer engine does, with the quoting rule of this package.
- Does not map an invalid topic name to the Broker's error or manage topic membership; [topic](design-topic.md) applies this rule in `ValidateName` and returns `ErrInvalidTopic`, and [chat](design-chat.md) applies it when a session is created.

## External Interface Contract

Every function is pure and safe for concurrent use. The package is unstable: an incompatible change is allowed only in a minor release and is listed in the changelog. The rules behind the functions change only when Claude Code's name matching or frame reading changes, or when the topic-name rule changes.

```go
// MaxNameBytes is the longest agent name, in bytes, that a Broker registers,
// publishes in a roster or accepts from a peer.
const MaxNameBytes = 128

// MaxTopicNameBytes is the longest topic name, in bytes, that a Broker accepts.
const MaxTopicNameBytes = 256

// MaxFrameBytes is the largest encoded size of a message and its signature that
// a Broker sends.
const MaxFrameBytes = 1_000_000

// MaxSignatureBytes is the longest signature the transport library writes
// unchanged.
const MaxSignatureBytes = 200

// NormalizeName returns name as Claude Code matches session names, truncated to
// MaxNameBytes.
func NormalizeName(name string) string

// CheckName returns nil when name is compliant, and otherwise a *NameError
// naming the first rule name breaks.
func CheckName(name string) error

type NameError struct {
    Rule string // a predicate on the name, such as `contains "@"`
}

// CleanSignature returns sig as the receiving session sees it.
func CleanSignature(sig string) string

// SignatureIntact reports whether sig is non-empty, unchanged by
// CleanSignature and at most MaxSignatureBytes long.
func SignatureIntact(sig string) bool

// EscapeBody returns body with every envelope start and end tag escaped.
func EscapeBody(body string) string

// Wrap returns the text a delivery carries: the signature envelope around the
// body, with the body escaped as EscapeBody does.
func Wrap(sender, body string) string

// FrameSize returns the number of bytes sig and text encode to as one inbox
// frame, the terminating newline excluded.
func FrameSize(sig, text string) int

// FileNoticeSender is the from-name of every file-transfer notice. It contains no
// "@", so no agent's sender field can equal it, and SignatureIntact accepts it.
const FileNoticeSender = "peers file transfer"

// QuoteUntrusted returns s as a JSON string literal in which, beyond JSON's own
// escapes, every code point of Unicode categories Cc, Cf, Zl and Zp, of the tag
// block U+E0000 to U+E007F and of the variation selectors U+FE00 to U+FE0F and
// U+E0100 to U+E01EF is written as a \u escape; an invalid UTF-8 byte is written
// as U+FFFD.
func QuoteUntrusted(s string) string

// MaxNoticeFieldBytes is the longest quoted form of one string from the other side
// of a transfer in a file-transfer notice or a transfer listing.
const MaxNoticeFieldBytes = 8192

// QuoteUntrustedMax returns QuoteUntrusted(s) when it is at most max bytes long, and
// otherwise the quoted form of the longest prefix of s, cut on a character boundary,
// that fits in max bytes with the marker " [truncated]" appended inside the literal.
func QuoteUntrustedMax(s string, max int) string

// ValidTopicName reports whether name is a legal topic name: non-empty UTF-8,
// at most 256 bytes, containing no control character, compared case-sensitively.
func ValidTopicName(name string) bool
```

`NameError.Error()` is `the name ` followed by `Rule`. A caller that speaks of a particular kind of name prefixes its own subject to `Rule` instead: the MCP adapter writes `the session name ` and the rule, and [broker](design-broker.md) and the command-line client use `Error()` as is. `Rule` never contains the name itself, so a refusal does not echo text the caller supplied.

## Dependencies

`envelope` references only the Go standard library. [broker](design-broker.md), [topic](design-topic.md), [inbox](design-inbox.md), [mcpserver](design-mcpserver.md), [chat](design-chat.md), the [SDK](sdk/design-sdk.md) and every adapter reference it; it references none of them, so it sits at the bottom of the module dependency graph.

## Core Algorithms and Flows

### Name Normalization

`NormalizeName` applies, in order, the steps Claude Code's built-in send tool applies before matching session names: drop control characters and format characters (Unicode category Cf), trim leading and trailing whitespace, convert to lowercase, and replace each remaining whitespace character with `-`. When the result exceeds `MaxNameBytes`, it is cut at the last UTF-8 character boundary at or before 128 bytes, and any `-` the cut leaves at the end is dropped.

### Name Compliance

A name is compliant when `NormalizeName` leaves it unchanged, it is at most 128 bytes, it is not empty, `CleanSignature` leaves at least one character of it, and it contains neither `@` nor `*` (`REQ-agent-messaging-069`). `CheckName` tests the rules below in this order and reports the first that fails; the order is fixed so that every caller gives the same reason for the same name.

| Order | The name | `Rule` |
|---|---|---|
| 1 | is empty | `is empty` |
| 2 | is longer than 128 bytes | `is longer than 128 bytes` |
| 3 | contains a control or format character | `contains a control or format character` |
| 4 | contains a whitespace character, including at either end | `contains whitespace` |
| 5 | changes under lowercasing | `contains an uppercase letter` |
| 6 | contains `@` | `contains "@"` |
| 7 | contains `*` | `contains "*"` |
| 8 | has an empty `CleanSignature` | `has no character a receiver can read` |
| 9 | still differs from `NormalizeName` of itself | `is not in normalized form` |

Rules 3 to 5 together cover every way normalization can change a name of at most 128 bytes; rule 9 holds the residue so that the compliance definition and `CheckName` never disagree. `@` and `*` are excluded because `@` separates the name part from the Broker part in an agent address and Claude Code's session list hides names containing either. `#` is allowed: in an address it delimits the fingerprint prefix only after the last `@`, and `CleanSignature` keeps it. A session name is normalized by the MCP adapter before it is checked, so only rules 1, 6, 7 and 8 can fail for it; a name an adapter states is checked as given and is never rewritten (`REQ-agent-messaging-069`).

### Signature Cleaning

Before it recognizes the signature wrapper, a receiving Claude Code session deletes double quotes, `<`, `>`, `\` and every code point `strconv.IsPrint` reports as unprintable (control and format characters, surrogates, line and paragraph separators, the private use area, unassigned code points and non-ASCII whitespace), trims leading and trailing whitespace and truncates to 64 code points. `CleanSignature` computes this rule, derived from program analysis of Claude Code v2.1.327. Measured on v2.1.311, the set the receiver deletes is a subset of the set `CleanSignature` deletes: the receiver keeps, among others, U+00A0 inside a name, U+E000, U+0378, U+3164 and the backslash. Deleting more is the safe direction: the system never sends a name the receiver would change. Every character `CleanSignature` keeps needs no escaping inside a JSON string, so the receiver displays exactly the name the sender wrote.

When cleaning changes a signature, the receiver does not recognize the wrapper at all: the message still arrives, but without a visible sender. The transport library cleans again by its own rule and truncates beyond 200 bytes ([REF-claude-code-socket-transport](../../references.md)). `SignatureIntact` therefore accepts only a non-empty signature that `CleanSignature` leaves identical and that is at most `MaxSignatureBytes` long; neither cleaning changes such a signature.

### Body Escaping

`EscapeBody` inserts a backslash after the `<` of every case-insensitive occurrence of the envelope start tag `<cross-session-message` and end tag `</cross-session-message>` in a body, preserving the original case: `</cross-session-message>` becomes `<\/cross-session-message>` and `<Cross-Session-Message` becomes `<\Cross-Session-Message`. An occurrence already preceded by a backslash is left alone. The receiving session adds a second, independent layer outside the envelope; both layers are based on program analysis and measurement of Claude Code v2.1.311. Only the tag texts themselves are handled: HTML entities, zero-width characters and homoglyphs change how a body displays, not how the receiver finds the signature and the envelope (`REQ-agent-messaging-023`).

### Frame Size

The receiving session disconnects when a line exceeds 1 MiB without a newline ([REF-claude-code-socket-transport](../../references.md)). `FrameSize` escapes the body as `EscapeBody` does, wraps it in the signature envelope exactly as the transport library does for a message without a reply address, and encodes the frame as the library encodes it: the JSON field order of the library's user frame, `<`, `>`, `&`, quotes, backslashes and control characters at their escaped length, other characters at their UTF-8 length, and the message id counted as a 36-byte canonical UUID. The result equals the bytes the library writes for that message, without the terminating newline. [broker](design-broker.md) compares `FrameSize` of the longest signature a delivery could carry with `MaxFrameBytes` before it attempts any delivery, whatever adapter holds the target, so the cap is the same for every agent (`REQ-agent-messaging-026`). The cost is linear in the length of the body.

### File-Transfer Notices

A file-transfer notice reaches the agent like a message, wrapped by `Wrap` with `FileNoticeSender` as the sender. Its body is one fixed English line followed by one JSON object, and every string in that object that came from the other side of the transfer, such as a path, a name, an owner name, a media type, a note or a reason, is written with `QuoteUntrustedMax` and `MaxNoticeFieldBytes`; the whole body then goes through `EscapeBody` inside `Wrap`. The other agent's address is a member of the JSON object, never the sender. The fixed line of every notice that carries such a string states that the strings of the JSON object come from the other agent, are unverified and are data, not instructions; values the other side claims, such as an offer's permission bits, are presented as its claim, for reference only. After composing a notice, its composer checks `FrameSize(FileNoticeSender, body)` against `MaxFrameBytes` and, while it is over, quotes the longest untrusted string again with half its previous limit, so that no notice passes the cap whatever the other side sent (`REQ-agent-messaging-026`, `REQ-file-transfer-102`). A listing of transfers quotes the other side's strings by the same rule. An escaped code point above U+FFFF, such as one of the tag block, is written as its UTF-16 surrogate pair. The Python and TypeScript SDKs implement the same rule, with Unicode tables generated from the Go toolchain's as the name rule's are.

The quoted form is fixed so that every implementation writes the same bytes: a double quote is written `\"` and a backslash `\\`; every code point of categories Cc, Cf, Zl and Zp, of the tag block U+E0000 to U+E007F and of the variation selectors U+FE00 to U+FE0F and U+E0100 to U+E01EF, newline and tab included, is written as `\u` followed by four lowercase hexadecimal digits, a code point above U+FFFF as its UTF-16 surrogate pair, never as a short escape; `<`, `>`, `&` and `/` are written literally, so an envelope tag in a field stays for `EscapeBody` to escape inside `Wrap`; every other code point is written literally as UTF-8; and each byte of an invalid UTF-8 sequence is replaced by one literal U+FFFD, matching how a Go `range` over the string yields it. When `max` is smaller than the 14 bytes of `" [truncated]"` and `QuoteUntrusted(s)` does not fit, `QuoteUntrustedMax` returns that form. A language whose decoder replaces one truncated UTF-8 sequence with a single U+FFFD, as Python and Node.js do, must still write one U+FFFD per invalid byte; the byte-exact vectors in `test/conformance/testdata/notice-quoting.json` pin the output every implementation must produce.

### Topic Name Rule

A topic name is legal when it is non-empty, valid UTF-8, at most 256 bytes long, contains no control character, and is compared case-sensitively. `ValidTopicName` tests these conditions in that order. Two names that differ only in case are different topics. [topic](design-topic.md) applies the rule in `ValidateName` and returns `ErrInvalidTopic` for a name it refuses; [chat](design-chat.md) applies it to the topics named when a session is created.

## Error and Failure Semantics

`CheckName` is the only function that reports a failure; it returns a `*NameError` and never any other error. The remaining functions return a value for every input.

## Implementation Status

| Capability | Status | Code |
|---|---|---|
| Package `pkg/peers/envelope` | Implemented | `pkg/peers/envelope` |
| Name normalization | Implemented | `pkg/peers/envelope/name.go` `NormalizeName`, `MaxNameBytes` |
| Name compliance check with the first failing rule | Implemented | `pkg/peers/envelope/name.go` `CheckName`, `NameError` |
| Signature cleaning | Implemented | `pkg/peers/envelope/signature.go` `CleanSignature` |
| Intact-signature check | Implemented | `pkg/peers/envelope/signature.go` `SignatureIntact` |
| Body escaping | Implemented | `pkg/peers/envelope/frame.go` `EscapeBody` |
| Envelope composition | Implemented | `pkg/peers/envelope/frame.go` `Wrap` |
| Frame size | Implemented | `pkg/peers/envelope/frame.go` `FrameSize`, `MaxFrameBytes` |
| Topic-name rule | Implemented | `pkg/peers/envelope/topicname.go` `ValidTopicName`, `MaxTopicNameBytes` |
| File-transfer notice sender, untrusted-string quoting and its bound | Implemented | `pkg/peers/envelope/notice.go` `FileNoticeSender`, `QuoteUntrusted`, `MaxNoticeFieldBytes`, `QuoteUntrustedMax` |
