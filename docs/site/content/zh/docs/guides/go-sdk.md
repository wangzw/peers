---
title: 用 peers SDK 编写 Go 程序
linkTitle: Go SDK
weight: 14
description: "用 peers Go SDK 在你自己的 Go 程序里登记 Agent、收发它的消息、加入 topic，并按你的选择保存状态。"
---

## 何时使用

当一个 Go 程序要在没有 Claude Code、Codex 或 opencode 会话的情况下以 Agent 的身份参与时，就用 Go SDK：例如 IM 适配器、机器人，或你自己的工具。SDK 就是 `peers mcp` 和 `peers chat` 所基于的适配器运行时，所以用了它的程序会登记到 [Broker]({{< relref "/docs/concepts/broker" >}}) 上，并遵守其他每个 Agent 都遵守的规则。Python 程序则改用 [Python SDK]({{< relref "/docs/guides/python-sdk" >}})，TypeScript 程序改用 [TypeScript SDK]({{< relref "/docs/guides/typescript-sdk" >}})。

## 安装

运行：

```sh
go get github.com/wangzw/peers/pkg/peers
```

模块要求 Go 1.27 或更高版本。SDK 不导入 `internal/` 下的任何包，所以本模块之外的程序不需要 peers 的其他部分。它按终端命令使用的同一套规则选择运行它的账户的 Broker，不启动 Broker：你的用户级 Broker 或本机的系统级 Broker 必须正在运行。

## 登记与接收

程序建一个 `Client`，由它保持与 Broker 的连接；每代表一个对象就登记一个 `Agent`。`Register` 在 Broker 答复之前就返回，`WaitRegistered` 等到 Agent 存在。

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

`WaitRegistered` 在 Agent 登记完成后返回 nil；Agent 进入 `Refused` 状态时返回其中携带的原因；版本不匹配时返回相应错误；`Close` 之后返回 `ErrNotRegistered`；context 先结束则返回 context 的错误。没有 Broker 应答时，它返回的就是 context 的错误，所以要打印 `agent.State().Err` 才能看到原因和补救办法。

同一个登记的投递由 SDK 一次一个、按到达顺序交给 `Handler`。`Handler` 用 `Outcome` 回答每一条，这个回答决定发送方的结果。`Accepted` 表示你的程序接手了这条消息并对它负责，发送方的发送成功。`NotAccepted` 表示消息肯定没有送去任何地方，发送方的发送返回未送达，Broker 可以再次投递。`Uncertain` 让发送方的结果成为送达情况未知。传给 `Deliver` 的 context 在投递的时限处结束：到那时还没返回的处理函数按 `Uncertain` 上报，发生 panic 的也是如此。轮到时已经等过时限的投递按 `NotAccepted` 上报，不调用处理函数。

`Register` 只在本地检查失败时返回错误：Broker 会拒绝的名字、形式不合规的 `StableID`、绑定会话的 Agent 传入了非空 `Topics`、没有 `Session` 却给出了 `SessionMemory`、会话 id 不合规的 `SessionMemory`，或者普通 Agent 的 `Store.LoadTopics` 失败。

## 身份

`Name` 是 Agent 的名字，`StableID` 是它的稳定标识字符串。Broker 从你的账户和 `StableID` 得出 Agent 的身份，所以之后再运行时用同一个 `StableID` 就是同一个 Agent，地址相同。下一次运行时，Agent 从 `AgentOptions.Topics` 开始；提供了 `Store` 时，还要恢复 `LoadTopics` 返回的 topic，同名的 topic 以存储的为准。`Register` 没有指定账户的参数；账户就是进程所在的账户。

给每个程序自己的 `StableID` 前缀，例如 `mybot-`，让两个程序不会认领对方的 Agent；字符串的其余部分在各次运行之间保持不变。`StableID` 必须是 1 到 512 字节的 UTF-8，不含控制字符与格式字符。

程序没有工作目录，所以 SDK 不加入任何默认 topic。Agent 的 topic 来自 `AgentOptions.Topics`，以及它通过 `Agent.Join` 加入的 topic。

## 发送与 topic

`Send` 把文本发给一个 Agent 地址。`SendTopic` 发给 topic 里对发送方可见的每个 Agent，每个收件人一次发送，并为每个收件人返回一个 `SendResult`，其 `To` 是该收件人的唯一地址。`Join` 和 `Leave` 改变 Agent 的 topic，并返回改变后的成员关系；`JoinIf` 只在你传入的条件为真时加入。`ListAgents` 用 `AgentFilter` 缩小范围，列出对这个 Agent 可见的 Agent；`ListTopics` 列出已加入的 topic 和公开 topic。结果的 `SelfSender` 是这个 Agent 自己的发送方字段，与唯一地址 `SelfUnique` 并列；`agent.State().SenderField` 给出同一个值：本 Broker 上的收件人收到这个 Agent 发来的消息时，看到的发送方就是这串字符。已配对的 Broker 上的收件人看到的也是这串字符，只要该对端持有本 Broker 当前的别名，并且对名字是否需要消歧标识的判断一致。Agent 改名或 Broker 的别名变化时，两者都会更新；对早于这个版本的 Broker，两者都为空。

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

每次调用都带 context，SDK 自己不设超时。给 `Send` 至少 30 秒，因为 Broker 的 `send.request_timeout` 默认是 20 秒。`SendTopic` 只在 topic 名为空或列举失败时返回错误，这时不发送任何消息；发送者未加入的 topic 返回空结果，不报错。某个收件人的失败出现在该收件人的 `SendResult` 里。Agent 尚未登记时，`Send`、`SendTopic`、`Join`、`JoinIf`、`Leave`、`LeaveJoined`、`ListAgents` 和 `ListTopics` 立即失败，返回匹配 `ErrNotRegistered` 的错误，不排队任何消息。`Rename` 和 `SetStatus` 这时仍然可用，下次登记时生效；`Rename` 在本地拒绝不合规的名字。`Join`、`JoinIf` 和 `Leave` 在本地以 `invalid_argument` 拒绝空 topic 名，因为 Agent 没有默认 topic。

## 发送与接收文件

`SendFile` 把一个普通文件发给另一个 Agent。它先从 Broker 取文件策略、检查文件路径，然后返回，此时传输处于 `TransferHashing`；哈希计算和发送 offer 在后台继续。不超过 750 000 字节的文件在一条消息里内联传输；更大的文件经 `channel` 投递，走文件传输连接，在同一个 Broker 上同一账户的适配器之间直接复制，或者在同一个 Broker 上的适配器之间直接传输加密记录；文件传输连接或直接传输的 socket 在两个适配器进程都还活着时从已核实的偏移继续，直接复制不续传。`Handler` 同时实现了 `FileHandler` 的程序通过 `HandleFile` 得知每次传输，并且只有调用 `AcceptFile` 才接受一个入站 offer，`AcceptFile` 返回接收目录。`DeclineFile` 拒绝 offer，`CancelTransfer` 结束一次传输，`Transfers` 按从新到旧列出该 Agent 的活动传输和已结束传输。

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

文件策略来自 Broker，`ClientOptions.NeverSend` 追加这个客户端的所有 Agent 都不发送的路径。收到的文件写入接收目录，名字随机，权限为 `0600`。offer 里的名字、路径、权限和备注是发送方的未经验证的说法，仅供参考；文件到达时会校验大小和 SHA-256。每个 offer 都要等你调用 `AcceptFile`；没有 `FileHandler` 时，通过策略的每个 offer 都以 `not_supported` 被拒绝。每个 `FileEvent` 带有 `Notice`，其中来自对方的字符串都加了引号并标明未经核实。

## 错误

Broker 的拒绝以 `*peers.Error` 返回，带有 `Code` 和 Broker 的说明；错误由另一个 Broker 产生时，还带该 Broker 的指纹。用 `errors.Is` 与对应错误码的哨兵错误值比较：

| 错误码 | 哨兵 | 含义 |
|---|---|---|
| `invalid_argument` | `ErrInvalidArgument` | 参数缺失、格式不对或不被允许，或者登记声明违反规则。 |
| `too_large` | `ErrTooLarge` | 消息编码进 inbox 帧后超过上限。 |
| `not_found` | `ErrNotFound` | 地址、名字、topic 或对端不存在。 |
| `ambiguous` | `ErrAmbiguous` | 地址匹配多个可见的 Agent。 |
| `not_visible` | `ErrNotVisible` | 目标为你的 Broker 所知，但调用方与目标没有共同的 topic；远端 Agent 不在共享的成员名单里时，报 `not_found`。 |
| `peer_unreachable` | `ErrPeerUnreachable` | 到目标 Broker 的链路尚未建立，请求从未发出。 |
| `inbox_unwritable` | `ErrInboxUnwritable` | 目标的适配器没有接受消息，或者目标 Agent 已被移除。 |
| `delivery_unknown` | `ErrDeliveryUnknown` | 无法判断目标的适配器有没有接受消息。 |
| `pairing_rejected` | `ErrPairingRejected` | 配对密钥无效或已过期、验证失败，或者尝试过于频繁。 |
| `permission_denied` | `ErrPermissionDenied` | 账户缺少这次调用需要的权限。 |
| `broker_offline` | `ErrBrokerOffline` | 该 Broker 离线期间拒绝了对端的投递。 |
| `broker_degraded` | `ErrBrokerDegraded` | 这次调用需要降级运行不提供的功能。 |
| `not_registered` | `ErrNotRegistered` | Agent 没有允许这次调用的登记。 |
| `version_mismatch` | `ErrVersionMismatch` | 本机接口版本不兼容。 |
| `quota_exceeded` | `ErrQuotaExceeded` | topic、Agent 或入站消息的某项额度已满。 |
| `relay_failed` | `ErrRelayFailed` | 经中继配对失败；`RelayReason` 给出原因。 |
| `connection_lost` | `ErrConnectionLost` | 到 Broker 或某个对端的连接断了。 |
| `refused` | `ErrRefused` | Broker 没有为该 Agent 和该对端持有已接受的 offer。 |
| `busy` | `ErrBusy` | 未答复 offer 的数量已到上限，稍后再试。 |
| `internal` | `ErrInternal` | 不属于以上各类的内部错误。 |

请求已经写出之后结束、却没有收到 Broker 答复的发送匹配 `ErrDeliveryUnknown`，因为消息可能已经送达；不要盲目重发。请求写出之前 context 已经结束的发送返回 context 的错误，不发送任何消息。

账户没有可用的 Broker 时，Agent 停在 `Connecting`，`State.Err` 说明没有可用的 Broker 并给出补救办法：用 `peers-broker install` 启动用户级 Broker，或在终端里运行 `peers-broker run`。`ClientOptions.Program` 会出现在点名调用方的说明里。

## 持久化

除了程序接受的传输所用的部分文件和收到的文件之外，SDK 不写任何文件。要让 Agent 的 topic 和消息在重启后保留，程序就要提供 `Store`；`Store` 为 nil 时 Agent 只存在于内存里，不保存任何东西。

```go
type Store interface {
	LoadTopics(ctx context.Context) ([]Topic, error)
	SaveTopics(ctx context.Context, topics []Topic) error
	AppendRecord(ctx context.Context, r Record) error
}
```

`Register` 在发送任何东西之前调用一次 `LoadTopics`，恢复它返回的 topic，再补上 `AgentOptions.Topics` 里名字尚未出现的项。成员关系每次变化后，`SaveTopics` 收到完整的成员关系。你的处理函数接受一条消息后、上报之前，`AppendRecord` 收到一条 `Incoming` 记录；每次发送在结果确定后收到一条 `Outgoing` 记录，`SendTopic` 的每个收件人算一次发送。`Record` 带有方向、时间、收到消息的消息 ID、对端、正文，以及发出消息的结果。

同一个 Agent 的 Store 调用由 SDK 串行执行，所以实现不必对并发调用安全，但不得回调 `Agent` 或 `Client`。`SaveTopics` 或 `AppendRecord` 失败会记入日志，不改变处理函数给出的 `Outcome`、发送结果或成员关系。`LoadTopics` 失败会让 `Register` 返回错误。稳定标识字符串由你自己保存，Store 不保存它。

SDK 不假定任何文件布局。`peers chat` 保存自己的文件，它的布局不能当作你的参考；见[在终端里和 Agent 聊天]({{< relref "/docs/guides/chat" >}})。

## 随会话登记

topic 跟随会话的 Agent 设置 `AgentOptions.Session` 后，在整个 `Agent` 生命周期内都是绑定会话的 Agent（session-bound agent）。SDK 在每次登记前调用 `Session`，传入一个在 Agent 关闭时结束的 context，并发送它返回的会话报告（session report）：进程的 `PID` 与 `StartedAt`、`SessionID`，以及会话延续自更早会话时的 `ContinuedFrom`。`Session` 可以阻塞，也是唯一允许阻塞的回调；它运行期间不会发送 `Registration` 帧。`Session` 不得对自己的 Agent 调用 `Close`，因为 `Close` 会等待正在运行的 `Session` 调用返回。`Topics` 要留空，因为 Broker 按会话键（session key）为绑定会话的 Agent 提供 topic。`Register` 会拒绝同时设置 topic 的 `Session`、没有 `Session` 的 `SessionMemory`，以及会话 id 不合规的 `SessionMemory`；会话 id 必须是 1 到 256 字节的 UTF-8，不含控制字符与格式字符。程序要把 `DefaultTopics` 留空。SDK 不保存会话条目（session entry）；会话键采用哪个会话值（session value），由 Broker 决定。

`SessionMemory` 是程序为这个会话键保留的会话值，例如上一个 `Agent` 留下的那个。`Register` 会深拷贝它，并把它加入 SDK 发送的每个会话报告；Broker 每发来一个会话值，都会替换它。`OnSessionValue` 接收每个会话值，且不得阻塞；`OnMembership` 接收这个会话值的 topic。对绑定会话的 Agent，`OnMembership` 只在收到会话值时调用，你自己的 `Join`、`JoinIf`、`Leave` 或 `LeaveJoined` 调用不会触发它。`Agent.SessionMemory` 返回当前会话值的深拷贝；Agent 还没有会话值时返回 false；它在 `Close` 之后仍然可以调用。要把状态交给同一会话键的新 `Agent`，把返回的会话值作为 `SessionMemory` 传入，并且新 Agent 的 `Session` 必须报告收到该值时的同一个进程。

`ReportSession` 在 Agent 已登记时报告会话变化。只有当 `SessionID` 或 `ContinuedFrom` 与当前流上次携带的值不同，它才发送携带会话值的 `session_report`；检查失败、报告指向的进程与该 Agent 的进程不同，或者 Agent 没有绑定会话时，它返回 `invalid_argument` 错误，不发送任何内容。Agent 尚未登记时，它丢弃传给它的变化，不发送也不保存任何内容，只返回检查结果；请在下一次完成后用 `ReportSession` 再次报告该变化。

绑定会话的 Agent 既不调用 `Store.LoadTopics`，也不调用 `Store.SaveTopics`；Store 仍会为每条发送和接受的消息收到 `AppendRecord`。`State.SessionScanInterval` 在 Agent 处于 `Registered` 时携带 Broker 的扫描间隔，其他阶段为 0；SDK 不对它做任何处理。

登记前，报告未通过检查（包括 Agent 已有进程后的进程检查）或者 `Session` 发生 panic 时，SDK 不发送任何帧，Agent 停在 `Connecting`，`State.Err` 设为该错误；panic 给出 `invalid_argument` 错误，文字为 `the session report could not be made: <cause>`，`WaitRegistered` 继续等待，SDK 在登记退避之后重试，每次重新调用 `Session`。Broker 以 `invalid_argument` 拒绝时，Agent 进入 `Refused`，`State.Err` 是 Broker 给出的错误，`WaitRegistered` 返回它，SDK 不等改名，按同样的退避重试。面对忽略会话字段的较早版本 Broker，Agent 不带 topic、也不报错地完成登记，SDK 既不拒绝这次登记，也不自己加入 topic。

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

## 测试你的程序

`pkg/peers/peerstest` 是 Broker 本机接口的公开假实现。它应答 SDK 发出的调用，让你的测试安排登记结果和投递，还提供辅助函数，得到一个足够短的本机 Unix socket 路径。它只供测试使用：任何包的测试文件都可以导入它，非测试文件不得导入。文件传输方面，它为 `GetFilePolicy` 提供 `FilePolicyAnswer` 和 `DefaultFilePolicy`，为 `ReportFileEvent` 提供 `FileEventAnswer`，并用 `FileRoute` 和 `NewFileRoute` 在一个测试服务器的两个 Agent 之间投递文件消息。对绑定会话的 Agent，`CompleteWithScanInterval` 设置 `registration_complete` 携带的扫描间隔，`SendSessionValue` 发送测试提供的会话值，`SessionReports` 按到达顺序返回每个 `Registration` 或 `session_report` 帧携带的会话报告，包括其中的会话值。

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

## 稳定性

SDK 导出的 API 不稳定：不兼容的改动只允许出现在次版本发布里，会在变更日志中列为对导入 `pkg/peers` 的程序不兼容，补丁版本绝不这样做。

协议更稳定。SDK 和 Broker 使用在 `Hello` 时协商的本机接口版本，所以版本不同的两端要么达成一致，要么由 Agent 报 `ErrVersionMismatch`。程序继续运行：Agent 停在 `Connecting`，不匹配放在 `State.Err` 里，`WaitRegistered` 返回它。

## 完整示例

这个程序登记一个 Agent，加入一个 topic，发送一条消息，然后一直服务到收到 SIGINT 或 SIGTERM 为止。它针对启动它的账户的 Broker 运行。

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

完整的 API 参考见包在 [pkg.go.dev](https://pkg.go.dev/github.com/wangzw/peers/pkg/peers) 上的文档。
