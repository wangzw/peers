---
title: Write a Go program with the peers SDK
linkTitle: Go SDK
weight: 14
description: "Use the peers Go SDK to register an agent, receive and send its messages, join topics and keep the state you choose, from your own Go program."
---

## When to use it

Use the Go SDK when a Go program is to take part as an agent without a Claude Code, Codex or opencode session: an IM adapter, a bot, or a tool of your own. The SDK is the adapter runtime that `peers mcp` and `peers chat` are built on, so a program that uses it registers on the [Broker]({{< relref "/docs/concepts/broker" >}}) and follows the rules every other agent follows. A Python program uses the [Python SDK]({{< relref "/docs/guides/python-sdk" >}}) instead, and a TypeScript program uses the [TypeScript SDK]({{< relref "/docs/guides/typescript-sdk" >}}).

## Install

Run:

```sh
go get github.com/wangzw/peers/pkg/peers
```

The module requires Go 1.27 or later. The SDK imports nothing under `internal/`, so a program outside this module needs no other part of peers. It selects the Broker of the account that runs it, by the same rules the terminal commands use, and starts no Broker: your user Broker or the host's system Broker must be running.

## Register and receive

A program builds one `Client`, which keeps the connection to the Broker, and registers one `Agent` for each thing it represents. `Register` returns before the Broker answers; `WaitRegistered` waits until the agent exists.

```go
client := peers.NewClient(peers.ClientOptions{Program: "mybot"})
defer client.Close()

agent, err := client.Register(peers.AgentOptions{
	Name:     "bot",
	StableID: "mybot-1",
}, peers.HandlerFunc(func(ctx context.Context, m peers.Message) peers.Outcome {
	fmt.Printf("from %s: %s\n", m.From, m.Text)
	return peers.Accepted
}))
if err != nil {
	log.Fatal(err)
}
defer agent.Close()

ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
defer cancel()
if err := agent.WaitRegistered(ctx); err != nil {
	log.Fatal(err)
}
```

`WaitRegistered` returns nil once the agent is registered; the reason carried in `Refused`; the version-mismatch error; `ErrNotRegistered` after `Close`; and the context's error when the context ends first. When no Broker answers, it returns the context's error, so print `agent.State().Err` for the reason and the remedy.

The SDK hands the deliveries of one registration to your `Handler` one at a time, in the order they arrived. Your `Handler` answers each with an `Outcome` that decides the sender's result. `Accepted` means your program took responsibility and the sender's send succeeds. `NotAccepted` means the message certainly went nowhere, the sender's send returns not sent, and the Broker may hand the message again. `Uncertain` makes the sender's result delivery unknown. The context passed to `Deliver` ends at the delivery's time limit: a handler that has not returned by then is reported `Uncertain`, and so is one that panics. A delivery that has waited past its time limit when its turn comes is reported `NotAccepted` without calling the handler.

`Register` returns an error only for a local check: a name the Broker would refuse, a `StableID` outside the allowed form, a session-bound agent given non-empty `Topics`, a `SessionMemory` without `Session`, a `SessionMemory` whose session id fails its check, or a plain agent's failed `Store.LoadTopics`.

## Identity

`Name` is the agent's name, and `StableID` is its stable identifier string. The Broker derives the agent's identity from your account and `StableID`, so the same `StableID` on a later run is the same agent, with the same addresses. On a later run the agent starts with `AgentOptions.Topics`; when you supply a `Store`, `LoadTopics` returns the topics to restore too, and a stored topic takes precedence over an entry of the same name. `Register` takes no parameter that names an account; the account is that of the process.

Give each program its own `StableID` prefix, such as `mybot-`, so that two programs never claim each other's agents, and keep the rest of the string stable across runs. A `StableID` must be 1 to 512 bytes of UTF-8 without control or format characters.

A program has no working directory, so the SDK joins no default topic. An agent's topics are the ones in `AgentOptions.Topics` and the ones it joins through `Agent.Join`.

## Send and topics

`Send` sends text to one agent address. `SendTopic` sends to every agent visible to the sender in a topic, one send per recipient, and returns one `SendResult` per recipient, whose `To` is that recipient's unique address. `Join` and `Leave` change the agent's topics and return the membership after the change, and `JoinIf` joins only when a condition you pass returns true. `ListAgents` lists the agents visible to this one, narrowed by an `AgentFilter`, and `ListTopics` lists the joined and public topics. The result carries the agent's own sender field in `SelfSender` next to the unique address `SelfUnique`, and `agent.State().SenderField` carries the same value: the string a recipient on this Broker receives as the sender of the agent's messages. A recipient on a paired Broker sees the same string as long as that peer holds this Broker's current alias and agrees on whether the name needs a disambiguator. Both update when the agent is renamed or the Broker's alias changes, and both are empty against a Broker older than this release.

```go
if err := agent.Send(ctx, "alice@workstation", "hello"); err != nil {
	log.Fatal(err)
}

results, err := agent.SendTopic(ctx, "ops", "deploying now")
if err != nil {
	log.Fatal(err)
}
for _, r := range results {
	if r.Err != nil {
		log.Printf("%s: %v", r.To, r.Err)
	}
}
```

Every call takes a context and the SDK adds no timeout of its own. Give `Send` at least 30 seconds, because the Broker's `send.request_timeout` is 20 seconds by default. `SendTopic` returns an error only when the topic name is empty or the listing fails, and sends nothing then; a topic you have not joined gives an empty result and no error. A per-recipient failure appears in that recipient's `SendResult`. While the agent is not registered, `Send`, `SendTopic`, `Join`, `JoinIf`, `Leave`, `LeaveJoined`, `ListAgents` and `ListTopics` fail fast with an error matching `ErrNotRegistered`, and nothing is queued. `Rename` and `SetStatus` still work then and take effect at the next registration; `Rename` refuses a non-compliant name locally. `Join`, `JoinIf` and `Leave` refuse an empty topic name locally with `invalid_argument`, because the agent has no default topic.

## Send and receive files

`SendFile` offers one regular file to another agent. It fetches the file policy from the Broker and checks the file's path before it returns, and returns the transfer in `TransferHashing`; hashing and the offer continue in the background. A file of at most 750 000 bytes travels inline in a message; a larger file uses `channel` delivery, over a file-transfer connection, by direct copy between same-account adapters of one Broker, or by direct transport of sealed records between adapters of one Broker; a file-transfer connection or a direct-transport socket resumes from the verified offset while both adapter processes live, and a direct copy does not resume. A program whose `Handler` also implements `FileHandler` learns of every transfer through `HandleFile` and accepts an incoming offer only by calling `AcceptFile`, which returns the receiving directory. `DeclineFile` refuses an offer, `CancelTransfer` ends a transfer, and `Transfers` lists the agent's active and finished transfers, newest first.

```go
type bot struct{ agent *peers.Agent }

func (b *bot) Deliver(context.Context, peers.Message) peers.Outcome { return peers.Accepted }

func (b *bot) HandleFile(ctx context.Context, e peers.FileEvent) {
	switch e.Kind {
	case peers.FileOffered:
		dir, err := b.agent.AcceptFile(ctx, e.Transfer.OfferID)
		if err != nil {
			log.Print(err)
			return
		}
		log.Printf("receiving to %s", dir)
	case peers.FileReceived:
		log.Printf("saved to %s", e.Transfer.LocalPath)
	}
	fmt.Print(e.Notice)
}

offer, err := agent.SendFile(ctx, "bob@workstation", "/home/me/report.pdf", peers.FileOptions{Note: "please review"})
```

The file policy comes from the Broker, and `ClientOptions.NeverSend` adds paths that no agent of the client sends. A received file is written to the receiving directory under a random name with mode `0600`. The offered name, path, mode and note are the sender's unverified claims, given for reference only; the size and SHA-256 are checked when the file arrives. Every offer waits for your `AcceptFile`, and without a `FileHandler` every offer that passes the policy is declined `not_supported`. Each `FileEvent` carries a `Notice` whose strings from the other side are quoted and marked unverified.

## Errors

A Broker refusal comes back as `*peers.Error`, with a `Code`, the Broker's message and, for an error another Broker produced, that Broker's fingerprint. Match it with `errors.Is` against the sentinel of its code:

| Error code | Sentinel | Meaning |
|---|---|---|
| `invalid_argument` | `ErrInvalidArgument` | A parameter is missing, malformed or not allowed, or the registration statement breaks a rule. |
| `too_large` | `ErrTooLarge` | The message exceeds the inbox frame limit. |
| `not_found` | `ErrNotFound` | The address, name, topic or peer does not exist. |
| `ambiguous` | `ErrAmbiguous` | The address matches several visible agents. |
| `not_visible` | `ErrNotVisible` | The target is known to your Broker, but the caller and the target share no topic; a remote agent outside the shared roster is reported as `not_found` instead. |
| `peer_unreachable` | `ErrPeerUnreachable` | The link to the target's Broker is not established and the request was never sent. |
| `inbox_unwritable` | `ErrInboxUnwritable` | The target's adapter did not accept the message, or the target agent was removed. |
| `delivery_unknown` | `ErrDeliveryUnknown` | It cannot be determined whether the target's adapter accepted the message. |
| `pairing_rejected` | `ErrPairingRejected` | The pairing key is invalid or expired, verification failed, or attempts are too frequent. |
| `permission_denied` | `ErrPermissionDenied` | The account lacks a permission the call requires. |
| `broker_offline` | `ErrBrokerOffline` | A peer delivery is refused while that Broker is offline. |
| `broker_degraded` | `ErrBrokerDegraded` | The call needs a feature that a degraded run does not provide. |
| `not_registered` | `ErrNotRegistered` | The agent has no registration that allows the call. |
| `version_mismatch` | `ErrVersionMismatch` | The local interface version is incompatible. |
| `quota_exceeded` | `ErrQuotaExceeded` | A limit on topics, agents or inbound messages is full. |
| `relay_failed` | `ErrRelayFailed` | A pairing through a relay failed; `RelayReason` names the reason. |
| `connection_lost` | `ErrConnectionLost` | The connection to the Broker or a peer was lost. |
| `refused` | `ErrRefused` | The Broker holds no accepted offer for this agent and peer. |
| `busy` | `ErrBusy` | A limit on open offers is full; try again later. |
| `internal` | `ErrInternal` | An internal error not of the kinds above. |

A send that ends after the request was written but without the Broker's answer matches `ErrDeliveryUnknown`, because the message may already have been delivered; do not resend it blindly. A send whose context has already ended before the request is written returns the context's error and sends nothing.

When no Broker answers for the account, the agent stays `Connecting`, and `State.Err` says that no Broker is available and names the remedy: start a user Broker with `peers-broker install`, or run `peers-broker run` in a terminal. `ClientOptions.Program` names your program in the texts that name the caller.

## Persistence

Apart from the part files and the received files of the transfers your program accepts, the SDK writes no file. A program that wants its agent's topics and messages to survive a restart supplies a `Store`; a nil `Store` keeps the agent in memory and persists nothing.

```go
type Store interface {
	LoadTopics(ctx context.Context) ([]Topic, error)
	SaveTopics(ctx context.Context, topics []Topic) error
	AppendRecord(ctx context.Context, r Record) error
}
```

`Register` calls `LoadTopics` once, before anything is sent, and restores the topics it returns, followed by each `AgentOptions.Topics` entry whose name is not already present. After every membership change, `SaveTopics` receives the full membership. `AppendRecord` receives one `Incoming` record after your handler accepted a message and before the report is sent, and one `Outgoing` record per send after its result is known; each recipient of `SendTopic` is one send. A `Record` carries the direction, the time, the message ID for an incoming message, the peer, the text and, for an outgoing message, its result.

The SDK serializes the Store calls of one agent, so an implementation need not be safe for concurrent calls, and it must not call back into the `Agent` or the `Client`. A `SaveTopics` or `AppendRecord` failure is logged and changes no outcome, send result or membership. A `LoadTopics` failure makes `Register` return an error. The stable identifier string is yours to keep; the store does not hold it.

The SDK assumes no file layout. `peers chat` keeps its own files, and its layout is not a reference for yours; see [Message agents from a terminal]({{< relref "/docs/guides/chat" >}}).

## Register with the session

An agent whose topics follow a session sets `AgentOptions.Session`, which makes it a session-bound agent for the life of the `Agent`. The SDK calls `Session` before every registration with a context that ends when the agent closes and sends the `SessionReport` it returns: the process's `PID` and `StartedAt`, the `SessionID`, and, when the session continues an earlier one, `ContinuedFrom`. `Session` may block, and it is the only callback that may; while it runs no `Registration` frame is sent. `Session` must not call `Close` on its own agent, because `Close` waits for a running `Session` call to return. Leave `Topics` empty, because the Broker gives a session-bound agent its topics from its session key. `Register` refuses a `Session` with topics, a `SessionMemory` without `Session`, and a memory whose session id is not 1 to 256 bytes of UTF-8 without control or format characters. A program leaves `DefaultTopics` empty. The SDK keeps no session entry; the Broker decides which session value a session key takes.

`SessionMemory` is the session value your program remembers for the session key, such as the one an earlier `Agent` left behind. `Register` deep-copies it and adds it to every report the SDK sends, and each session value the Broker sends replaces it. `OnSessionValue` receives each value and must not block, and `OnMembership` receives its topics; for a session-bound agent `OnMembership` is called only for session values, not for your own `Join`, `JoinIf`, `Leave` or `LeaveJoined` calls. `Agent.SessionMemory` returns a deep copy of the current value and false while the agent holds none, and it still answers after `Close`. To hand the state to a new `Agent` for the same session key, pass that value as `SessionMemory` to an agent whose `Session` reports the process the value was received for.

`ReportSession` reports a changed session while the agent is registered. It sends a `session_report` carrying the memory only when `SessionID` or `ContinuedFrom` differs from what the current stream last carried, and returns an `invalid_argument` error without sending when a check fails, when the report names another process than the agent's, or when the agent is plain. While the agent is not registered it drops the change and returns the checks' result: report it again with `ReportSession` after the next completion.

A session-bound agent calls neither `Store.LoadTopics` nor `Store.SaveTopics`; the store still receives `AppendRecord` for each message sent and accepted. `State.SessionScanInterval` carries the Broker's scan interval while the agent is `Registered` and is zero in the other phases; the SDK does not act on it.

A report from `Session` that fails the checks, including the process check once the agent has a process, or a `Session` that panics sends no frame and leaves the agent `Connecting` with the error as `State.Err`; a panic gives an `invalid_argument` error whose text is `the session report could not be made: <cause>`, and `WaitRegistered` keeps waiting while the SDK retries after the registration backoff, calling `Session` again. A Broker `invalid_argument` refusal leaves the agent `Refused` with the Broker's error; `WaitRegistered` returns it, and the SDK retries after the same backoff without waiting for a rename. Against a Broker of an earlier release, which ignores the session fields, the agent registers without topics and without an error, and the SDK neither refuses the registration nor joins topics itself.

```go
agent, err := client.Register(peers.AgentOptions{
	Name:          "bot",
	StableID:      "mybot-1",
	Session:       func(ctx context.Context) peers.SessionReport { return currentSession() },
	SessionMemory: remembered,
	OnSessionValue: func(v peers.SessionValue) {
		remembered = &v
	},
	OnMembership: func(topics []peers.Topic) {
		log.Printf("topics: %v", topics)
	},
}, handler)

if err := agent.ReportSession(nextSession()); err != nil {
	log.Print(err)
}
```

## Testing your program

`pkg/peers/peerstest` is the public fake of the Broker's local interface. It answers the calls the SDK makes, lets your test script the registration outcome and the deliveries, and gives helpers for a socket path short enough for a Unix socket. It is a test-only package: any package's test files may import it, and no non-test file may. For file transfer it offers `FilePolicyAnswer` and `DefaultFilePolicy` for `GetFilePolicy`, `FileEventAnswer` for `ReportFileEvent`, and `FileRoute` with `NewFileRoute` to deliver file messages between two agents of one test server. For a session-bound agent, `CompleteWithScanInterval` sets the scan interval a `registration_complete` carries, `SendSessionValue` sends a session value the test supplies, and `SessionReports` returns, in arrival order, each session report a `Registration` or `session_report` frame carried, memory included.

```go
func TestBot(t *testing.T) {
	srv := peerstest.Start(t, peerstest.SocketPath(t), peerstest.Handlers{
		Send: func(context.Context, *localpb.SendRequest) (*localpb.SendResponse, error) {
			return &localpb.SendResponse{}, nil
		},
	})
	conn := localclient.NewConnectorWith(localclient.ConnectorOptions{
		Target: &localclient.Target{Path: srv.Path(), Kind: localclient.KindUser},
	})
	client := peers.NewClient(peers.ClientOptions{Program: "bot", Connector: conn})
	defer client.Close()

	agent, err := client.Register(peers.AgentOptions{Name: "bot", StableID: "test-1"},
		peers.HandlerFunc(func(context.Context, peers.Message) peers.Outcome { return peers.Accepted }))
	if err != nil {
		t.Fatal(err)
	}
	defer agent.Close()

	ctx := context.Background()
	ac, err := srv.NextAgent(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := ac.Complete("agent-1", "bot@hostB", true); err != nil {
		t.Fatal(err)
	}
	if err := agent.WaitRegistered(ctx); err != nil {
		t.Fatal(err)
	}
	if err := agent.Send(ctx, "alice@hostA", "hi"); err != nil {
		t.Fatal(err)
	}
}
```

## Stability

The SDK's exported API is unstable: an incompatible change is allowed only in a minor release, is listed in the changelog as breaking for programs that import `pkg/peers`, and is never made in a patch release.

The protocol is more stable. The SDK and the Broker speak the local interface version they negotiate at `Hello`, so two ends of different versions either agree or the agent reports `ErrVersionMismatch`. The program keeps running: the mismatch is carried in `State.Err` while the agent stays `Connecting`, and `WaitRegistered` returns it.

## A complete example

This program registers one agent, joins one topic, sends one message and serves until it receives SIGINT or SIGTERM. It runs against the Broker of the account that starts it.

```go
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/wangzw/peers/pkg/peers"
)

func main() {
	client := peers.NewClient(peers.ClientOptions{Program: "mybot"})
	defer func() { _ = client.Close() }()

	agent, err := client.Register(peers.AgentOptions{
		Name:     "bot",
		StableID: "mybot-1",
	}, peers.HandlerFunc(func(_ context.Context, m peers.Message) peers.Outcome {
		fmt.Printf("received from %s: %s\n", m.From, m.Text)
		return peers.Accepted
	}))
	if err != nil {
		log.Printf("register: %v", err)
		return
	}
	defer agent.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := agent.WaitRegistered(ctx); err != nil {
		log.Printf("wait for registration: %v; %v", err, agent.State().Err)
		return
	}
	if _, err := agent.Join(ctx, peers.Topic{Name: "ops"}); err != nil {
		log.Printf("join: %v", err)
		return
	}

	sendCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err := agent.Send(sendCtx, "alice@workstation", "hello from mybot"); err != nil {
		log.Printf("send: %v", err)
	}

	<-ctx.Done()
}
```

The full API reference is in the package's documentation on [pkg.go.dev](https://pkg.go.dev/github.com/wangzw/peers/pkg/peers).
