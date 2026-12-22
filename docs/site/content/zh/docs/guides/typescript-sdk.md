---
title: 用 peers SDK 编写 TypeScript 程序
linkTitle: TypeScript SDK
weight: 16
description: "用 peers TypeScript SDK 在你自己的 Node.js 程序里登记 Agent、收发它的消息、加入 topic，并按你的选择保存状态。"
---

## 何时使用

当一个用 TypeScript 或 JavaScript 写的 Node.js 程序要在没有 Claude Code、Codex 或 opencode 会话的情况下以 Agent 的身份参与时，就用 TypeScript SDK：例如 IM 适配器、机器人，或你自己的工具。它经由 Broker 的本机接口实现与 Go SDK、Python SDK 相同的适配器契约（adapter contract），所以用了它的程序会登记到 [Broker]({{< relref "/docs/concepts/broker" >}}) 上，并遵守其他每个 Agent 都遵守的规则。

## 安装

运行：

```sh
npm install "@wangzw85/peers@{{< release >}}"
```

发行包是 `@wangzw85/peers`，导入名也是它。它是一个带类型声明的 ECMAScript 模块，用于 Node.js 22 或更高版本；平台见下文。它只要求有一个正在运行的 Broker，别的都不需要：不需要 `peers` 命令，也不需要 Go 工具链。SDK 按终端命令使用的同一套规则选择运行它的账户的 Broker，或者只拨你通过 `new Client({ socketPath })` 传入的套接字路径；它不启动 Broker：你的用户级 Broker 或本机的系统级 Broker 必须正在运行。

安装过程不会编译任何东西：包会为每个支持的平台附带预编译好的原生插件（addon），插件从包里加载，安装和运行时都不会下载或构建它。

## 登记与接收

程序建一个 `Client`，由它保持与 Broker 的连接；每代表一个对象就登记一个 `Agent`。`Client.register` 在 Broker 答复之前就 resolve，`Agent.waitRegistered` 等到 Agent 存在。

```ts
import { Client, type Message, type Outcome } from "@wangzw85/peers";

function onMessage(message: Message): Outcome {
  console.log(`from ${message.from}: ${message.text}`);
  return "accepted";
}

export async function start(program: string): Promise<void> {
  const client = new Client({ program });
  const agent = await client.register(
    { name: "bot", stableId: "mybot-1", topics: [{ name: "ops" }] },
    onMessage,
  );
  await agent.waitRegistered({ timeoutMs: 30_000 });
}
```

`register` 只在本地检查失败时 reject，并且不启动任何东西：Broker 会拒绝的名字、形式不合规的稳定标识字符串、绑定会话的 Agent 传入了非空 `topics`、没有 `session` 却传了 `sessionMemory`、`sessionMemory` 中的会话 ID 通不过检查，或者普通 Agent 的 `store.loadTopics` 失败。`waitRegistered` 在 Agent 登记完成后 resolve；Broker 拒绝这次登记时以拒绝状态里的原因 reject，版本不匹配时 reject 相应错误，`close` 之后 reject `NotRegisteredError`，自己的 `signal` 中止时 reject 它的 reason，`timeoutMs` 先到时 reject 自己的超时。没有 Broker 应答时它会一直等到超时，所以要读取 `agent.state.err` 才能看到原因和补救办法。

同一个登记的投递由 SDK 一次一个、按到达顺序交给你的处理函数。处理函数返回一个 `Outcome`，这个回答决定发送方的结果。`"accepted"` 表示你的程序接手了这条消息并对它负责，发送方的发送成功。`"not_accepted"` 表示消息肯定没有送去任何地方，发送方的发送返回未送达，Broker 可以再次投递。`"uncertain"` 让发送方的结果成为送达情况未知。`Message.deadline` 是投递时限，读数是 `performance.now()` 时钟上的值：处理函数的 `signal` 到这个时限时中止，到那时还没结束的处理函数按未知上报，细节是 `time limit reached`，它之后的结束会被忽略；抛出或 reject 的处理函数按未知上报，细节是 `handler panicked`。轮到时已经等过时限的投递按未接受上报，细节是 `waited past its time limit`，不调用处理函数。阻塞事件循环的处理函数无法在时限处被打断；它的上报要等它交回控制权时发出。

## 身份

`name` 是 Agent 的名字，`stableId` 是它的稳定标识字符串。Broker 从你的账户和 `stableId` 得出 Agent 的身份，所以之后再运行时用同一个 `stableId` 就是同一个 Agent，地址相同。`register` 没有指定账户的选项；账户就是进程所在的账户。

给每个程序自己的 `stableId` 前缀，例如 `mybot-`，让两个程序不会认领对方的 Agent；字符串的其余部分在各次运行之间保持不变。`stableId` 必须是 1 到 512 字节的 UTF-8，不含控制字符与格式字符。`checkName` 给出 Broker 对某个名字的判断，`register` 和 `rename` 会在发送任何东西之前用 `InvalidNameError` 拒绝它不接受的名字。

程序没有工作目录，所以 SDK 不加入任何默认 topic。Agent 的 topic 来自传给 `register` 的 `topics` 项，以及它通过 `Agent.join` 加入的 topic。

## 发送与 topic

`send` 把文本发给一个 Agent 地址。`sendTopic` 发给 topic 里对发送方可见的每个 Agent，每个收件人一次发送，并为每个收件人 resolve 一个 `SendResult`，其 `to` 是该收件人的唯一地址。`join` 和 `leave` 改变 Agent 的 topic，并 resolve 改变后的成员关系；`joinIf` 只在你传入的条件为真时加入。`listAgents` 用 `topic`、`broker` 和 `name` 过滤字段缩小范围，列出对这个 Agent 可见的 Agent；`listTopics` 列出已加入的 topic 和公开 topic。

```ts
import type { Agent } from "@wangzw85/peers";

export async function exchange(agent: Agent): Promise<void> {
  await agent.send("alice@workstation", "hello", { timeoutMs: 30_000 });

  const results = await agent.sendTopic("ops", "deploying now", { timeoutMs: 30_000 });
  for (const result of results) {
    if (result.err !== undefined) {
      console.log(`${result.to}: ${result.err}`);
    }
  }
}
```

每次调用都带一个 `timeoutMs`，SDK 把它作为这次调用的 gRPC 截止时间传给 Broker；还带一个 `signal`，它的中止会取消这次调用；SDK 自己不设超时。给 `send` 至少 30 秒，因为 Broker 的 `send.request_timeout` 默认是 20 秒。`sendTopic` 只在 topic 名为空或列举失败时 reject，这时不发送任何消息；发送者未加入的 topic 返回空结果，不报错。某个收件人的失败出现在该收件人的 `SendResult` 里。Agent 尚未登记时，`send`、`sendTopic`、`join`、`joinIf`、`leave`、`leaveJoined`、`listAgents` 和 `listTopics` 都以 `NotRegisteredError` reject，不排队任何消息。`rename` 和 `setStatus` 这时仍然可用，下次登记时生效；`rename` 在本地拒绝不合规的名字。`join`、`joinIf` 和 `leave` 在本地以 `InvalidArgumentError` 拒绝空 topic 名，因为 Agent 没有默认 topic。

## 错误

Broker 的拒绝以对应错误码的 `BrokerError` 子类 reject，`code` 带错误码，`text` 带 Broker 的说明；错误由另一个 Broker 产生时，`broker` 还带该 Broker 的指纹。用 `instanceof` 与对应错误码的类比较：

| 错误码 | 错误类 | 含义 |
|---|---|---|
| `invalid_argument` | `InvalidArgumentError` | 参数缺失、格式不对或不被允许，或者登记声明违反规则。 |
| `too_large` | `TooLargeError` | 消息编码进 inbox 帧后超过上限。 |
| `not_found` | `NotFoundError` | 地址、名字、topic 或对端不存在。 |
| `ambiguous` | `AmbiguousError` | 地址匹配多个可见的 Agent。 |
| `not_visible` | `NotVisibleError` | 目标为你的 Broker 所知，但调用方与目标没有共同的 topic；远端 Agent 不在共享的成员名单里时，报 `not_found`。 |
| `peer_unreachable` | `PeerUnreachableError` | 到目标 Broker 的链路尚未建立，请求从未发出。 |
| `inbox_unwritable` | `InboxUnwritableError` | 目标的适配器没有接受消息，或者目标 Agent 已被移除。 |
| `delivery_unknown` | `DeliveryUnknownError` | 无法判断目标的适配器有没有接受消息。 |
| `pairing_rejected` | `PairingRejectedError` | 配对密钥无效或已过期、验证失败，或者尝试过于频繁。 |
| `permission_denied` | `PermissionDeniedError` | 账户缺少这次调用需要的权限。 |
| `broker_offline` | `BrokerOfflineError` | 该 Broker 离线期间拒绝了对端的投递。 |
| `broker_degraded` | `BrokerDegradedError` | 这次调用需要降级运行不提供的功能。 |
| `not_registered` | `NotRegisteredError` | Agent 没有允许这次调用的登记。 |
| `version_mismatch` | `VersionMismatchError` | 本机接口版本不兼容。 |
| `quota_exceeded` | `QuotaExceededError` | topic、Agent 或入站消息的某项额度已满。 |
| `relay_failed` | `RelayFailedError` | 经中继配对失败；`relayReason` 给出原因。 |
| `connection_lost` | `ConnectionLostError` | 文件传输的某一步发现到对端的连接已丢失；内联传输会失败，通道传输会在各自的有效期内继续。 |
| `refused` | `RefusedError` | Broker 拒绝文件传输的某一步，因为它没有该 Agent 与该对端的已接受 offer。 |
| `busy` | `BusyError` | 未结束 offer 的数量已达上限，Broker 拒绝了这次 offer。 |
| `internal` | `InternalError` | 不属于以上各类的内部错误。 |

请求已经写出之后结束、却没有收到 Broker 答复的发送，以 `brokerAnswered` 为 false 的 `DeliveryUnknownError` reject，因为消息可能已经送达；不要盲目重发。请求已经写出之后 `signal` 中止或 `timeoutMs` 到期的发送也一样，并记下 `unknown`。请求将要写出时 `signal` 已经中止的调用以 `PeersError` reject，文本是 `the send was not made: <cause>` 或 `the listing was not made: <cause>`，不发送任何消息。

账户没有可用的 Broker 时，Agent 停在 `connecting`，`agent.state.err` 是一个 `BrokerUnavailableError`，它的文本说明哪里不对，以及怎样启动 Broker：`peers-broker install` 启动用户级 Broker，或者在终端里运行 `peers-broker run`。本机接口版本不匹配时，Agent 停在 `connecting`，`agent.state.err` 是一个 `VersionMismatchError`，程序继续运行。`new Client({ program })` 会出现在点名调用方的说明里。

`agent.state` 带有 Agent 的 `phase`，它在 `connecting`、`waiting`、`registered`、`refused` 和 `closed` 之间变化；还带有一次登记的 `agentId`、`address` 和 `uniqueAddress`，以及 Broker 的 `autoJoin` 设置。`agent.state` 还在 `senderField` 中带有这个 Agent 自己的发送方字段，`listAgents` 的结果则在 `selfSender` 中给出同一个值，与唯一地址 `selfUnique` 并列：本 Broker 上的收件人收到这个 Agent 发来的消息时，看到的发送方就是这串字符。已配对的 Broker 上的收件人看到的也是这串字符，只要该对端持有本 Broker 当前的别名，并且对名字是否需要消歧标识的判断一致。Agent 改名或 Broker 的别名变化时，两者都会更新；对早于这个版本的 Broker，两者都为空。

## 持久化

除了程序接受的传输所用的部分文件和收到的文件之外，SDK 不写任何文件。要让 Agent 的 topic 和消息在重启后保留，程序就要提供 `store`；没有 `store` 时 Agent 只存在于内存里，不保存任何东西。

```ts
import type { Record, Topic } from "@wangzw85/peers";

export interface Store {
  loadTopics(): Promise<Topic[]>;
  saveTopics(topics: Topic[]): Promise<void>;
  appendRecord(record: Record): Promise<void>;
}
```

`register` 在发送任何东西之前调用一次 `loadTopics`，恢复它返回的 topic，再补上 `topics` 里名字尚未出现的项；同名的 topic 以存储的为准。成员关系每次变化后，`saveTopics` 收到完整的成员关系。你的处理函数接受一条消息后、上报之前，`appendRecord` 收到一条 `"incoming"` 记录；每次发送在结果确定后收到一条 `"outgoing"` 记录，`sendTopic` 的每个收件人算一次发送。`Record` 带有方向、`Date`、收到消息的消息 ID、对端、正文，以及发出消息的结果（`"sent"`、`"unknown"` 或 `"not_sent"`）和错误。

同一个 Agent 的 Store 调用由 SDK 串行执行，所以实现不必对并发调用安全，但不得回调 `Agent` 或 `Client`。`saveTopics` 或 `appendRecord` 失败会记入日志，不改变 `Outcome`、发送结果或成员关系。`loadTopics` 失败会让 `register` reject。稳定标识字符串由你自己保存，Store 不保存它。

用 `session` 登记的 Agent 是绑定会话的 Agent（session-bound agent）：`register` 在登记时和之后都不调用 `loadTopics` 和 `saveTopics`，Agent 的 topic 来自 Broker 的会话值（session value）；`appendRecord` 仍然收到它的消息记录。

SDK 不假定任何文件布局。`peers chat` 保存自己的文件，它的布局不能当作你的参考；见[在终端里和 Agent 聊天]({{< relref "/docs/guides/chat" >}})。

## 随会话登记

为交互式会话提供服务的 Agent 在 `register` 中传入 `session`，作为绑定会话的 Agent 登记。SDK 在每次登记之前调用这个回调，每次调用都有自己独立的 `signal`：调用尚未结束时 Agent 关闭，它就中止；调用结束后它会被释放。SDK 等待这次调用返回的会话报告（session report）。`session` 回调不得关闭自己的 Agent，因为 `close` 会等待正在运行的 `session` 调用结束。报告给出 Agent 所服务的进程、该进程的启动时间、该进程当前运行的会话，以及会话延续更早会话时的更早会话 ID。第一份报告的 `pid` 和 `startedAt` 是 Agent 在整个生命周期里的进程；之后的报告只要改变其中一项，本地检查就会失败。报告通不过检查，或者回调抛出、reject，都不会发送任何东西，Agent 在 `connecting` 阶段时 `state.err` 是一个 `InvalidArgumentError`，并在登记退避之后重试；抛出或返回的值无法转换成字符串时，错误说明里用它的类型名代替。

绑定会话的 Agent 在登记流或 `session_report` 上收到 Broker 的 `invalid_argument` 拒绝时，无论发生在重试中还是登记完成之后，都会进入 `refused`，`state.err` 是 Broker 返回的 `InvalidArgumentError`，`state.sessionScanInterval` 为 0；`waitRegistered` 以这个错误 reject，SDK 在登记退避之后重新登记，不等待改名，重新开始时会进入不带错误的 `connecting`。`permission_denied` 拒绝与普通 Agent 一样处理：Agent 停在 `refused`，直到改名。

绑定会话的 Agent 从 Broker 取得 topic：`topics` 非空时 `register` 拒绝这次登记，SDK 不加入任何默认 topic，也不运行恢复成员关系的轮次，Broker 在每次登记后从该 Agent 的会话条目（session entry）恢复它的成员关系。`sessionMemory` 是程序为 Agent 的会话键（session key）记下的会话值；SDK 把它加入每份报告，并在每次收到 Broker 发送的会话值时替换它。`agent.sessionMemory` getter 返回这个值的一份副本，Agent 还没有任何值时返回 `undefined`，在 `close` 之后也仍然可用。要把这个值交给新的 `Agent`，程序从 getter 取值，关闭旧 Agent，再把它作为 `sessionMemory` 传给新 Agent，新 Agent 的 `session` 要报告同一个进程和同一个会话键。

收到会话值帧时，SDK 先替换记住的会话值；然后按到达顺序，在这个值与 `join`、`joinIf`、`leave`、`leaveJoined` 共用的 topic 队列上，替换该值记下的 topic，调用 `onSessionValue`，再把这个值的 topic 交给 `onMembership`，所以进行中的调用不会覆盖更新的值。对绑定会话的 Agent，`onMembership` 只为会话值调用；`join`、`joinIf`、`leave` 和 `leaveJoined` 与普通 Agent 一样工作，Broker 对每次成员关系的变化都会用一个新会话值回应。`reportSession` 在 Agent 已登记时替换报告；只有会话 ID 或更早会话 ID 变化时才发送 `session_report`，并带上当前记住的会话值；对普通 Agent 或通不过检查的报告，它抛出 `InvalidArgumentError`。Agent 没有登记时，它不发送任何东西，也不保留这次变化；请在下一次登记完成后用 `reportSession` 再次报告。

`state.sessionScanInterval` 以毫秒为单位带上 `registration_complete` 中的 Broker 配置 `broker.session_scan_interval`，所以在 `onRegistered` 里可以读到；在第一次完成之前、完成没有给出间隔、给出的间隔不是正数或给出的 Duration 通不过 `Duration.IsValid` 检查时，以及 `registered` 以外的每个阶段，它都是 `0`。SDK 不据此执行任何动作。更早版本的 Broker 会忽略这些会话字段并接受登记：绑定会话的 Agent 在那里登记时没有 topic，也不报错，并且收不到会话值和会话扫描间隔。

```ts
import { Client, type SessionReport, type SessionValue } from "@wangzw85/peers";

export async function registerWithSession(
  client: Client,
  remembered: SessionValue | undefined,
  startedAt: Date,
): Promise<void> {
  const agent = await client.register(
    {
      name: "bot",
      stableId: "mybot-1",
      session: (): SessionReport => ({
        pid: process.pid,
        startedAt,
        sessionId: "session-a",
      }),
      sessionMemory: remembered,
      onSessionValue: (value) => {
        console.log(value.sessionId, value.name, value.topics);
      },
      onMembership: (topics) => {
        console.log(topics);
      },
    },
    () => "accepted",
  );
  await agent.waitRegistered({ timeoutMs: 30_000 });
  const memory = agent.sessionMemory;
  agent.reportSession({
    pid: process.pid,
    startedAt,
    sessionId: "session-b",
    continuedFrom: "session-a",
  });
  console.log(memory, agent.state.sessionScanInterval);
  await client.close();
}
```

## 发送与接收文件

Agent 可以向另一个 Agent 提供一个普通文件，也可以接收其他 Agent 发给它的文件。`sendFile` 在文件策略和路径检查通过后立即返回，传输处于 `hashing`；哈希和 offer 在后台继续，每一步的结果通知送到你的 `fileHandler`。任何 offer 都不会替你接受：接收方程序通过 `fileHandler` 得知 offer，调用 `acceptFile` 接受（返回接收目录），或者调用 `declineFile` 并附上可选备注来拒绝。`cancelTransfer` 结束任一方向的进行中传输，`transfers` 返回该 Agent 的进行中传输以及最近一小时内结束的传输。

```ts
import type { Client, FileEvent } from "@wangzw85/peers";

export async function sendOne(client: Client): Promise<void> {
  const agent = await client.register(
    {
      name: "sender",
      stableId: "files-1",
      fileHandler: (event: FileEvent) => {
        console.log(event.kind, event.transfer.state, event.notice);
        if (event.kind === "offered") {
          void agent.acceptFile(event.transfer.offerId);
        }
      },
    },
    () => "accepted",
  );
  const offer = await agent.sendFile("bob@hostB", "/home/me/report.pdf", {
    note: "the quarterly report",
    timeoutMs: 30_000,
  });
  console.log(offer.offerId, offer.delivery, offer.size);
}
```

不超过 750 000 字节的文件随一条消息内联传输；更大的文件经 `channel` 投递，走文件传输连接，在同一个 Broker 上同一账户的适配器之间直接复制，或者在同一个 Broker 上的适配器之间直接传输加密记录；文件传输连接或直接传输的 socket 在两个适配器进程都还活着时从已核实的偏移继续，直接复制不续传。文件策略由 Broker 决定：接收目录、配额、保留的可用空间，以及禁止发送和禁止写入列表都来自 Broker 的 `files.*` 配置，SDK 每次使用时重新读取。没有配置接收目录时，收到的文件写到程序工作目录下的 `.peers-received`。

收到的文件以不含扩展名的随机名字发布，权限为 `0600`，不会替换或跟随任何已有名字。发送方给出的文件名、路径、权限和备注都是它未经核实的说法，通知会逐项标明。登记时没有提供 `fileHandler` 的 Agent 会把每个通过策略的 offer 都以 `not_supported` 拒绝。`fileHandler` 收到的 `signal` 在 Agent 关闭时中止。

## 测试你的程序

`@wangzw85/peers/testing` 里的 `FakeBroker` 是 Broker 本机接口的公开假实现。`FakeBroker.start()` 在一个短到足以容纳套接字路径的临时目录里用 Unix 套接字提供本机接口；把它的 `socketPath` 传给 `Client`。`nextAgent()` 按顺序 resolve 测试启动的每个登记流，测试在上面用 `recv()` 读取 SDK 发出的帧，用 `complete`、`notRegistered`、`changed`、`deliver`、`refuse` 和 `end` 作答；每个单次调用由测试设置的处理器应答，`calls` 按顺序记录它们；假实现应答本机接口的每个单次调用，包括 `ExportCard`、`AddPeer` 和 `Redial`：`Handlers` 通过 `exportCard`、`addPeer` 和 `redial` 应答这三项；除 `Hello` 外，未设置处理器的调用应答 `Unimplemented`，未设置处理器的 `Hello` 应答 SDK 的协议版本；`agentStreams` 统计当前打开的登记流数量，包括首帧尚未到达的流。`stop()` 结束所有流并停止监听，只有 `restart()` 会在同一路径上重新提供服务，`close()` 停止服务器并删除目录。它在测试自己的进程里运行，所以账户检查接受它；它属于包的不稳定 API。

对于绑定会话的程序，`complete` 把可选的会话扫描间隔（毫秒）作为最后一个参数（`0` 不发送该字段，负值按原样发送）；`sessionReports` 按到达顺序记录每个登记帧或 `session_report` 帧携带的会话报告，其中包含记住的会话值；`sessionValue(value)` 发送测试提供的会话值。假实现不保存会话条目。

要测试程序的文件传输，`Handlers` 应答 `getFilePolicy` 和 `reportFileEvent`；`defaultFilePolicy()` 返回 Broker 的默认值，`filePolicyAnswer(policy)` 构造一个 `getFilePolicy` 处理函数，`FakeBroker.relayFiles()` 安装一个 `send` 处理函数，在一个测试服务器的已登记 Agent 之间投递文件消息，`transferSplice()` 返回一个 `transfer` 处理函数，为通道传输把两个 Agent 的 Transfer 流对接起来。

```ts
import { Client, type Message, type Outcome } from "@wangzw85/peers";
import { FakeBroker } from "@wangzw85/peers/testing";

function onMessage(_message: Message): Outcome {
  return "accepted";
}

export async function testRegistration(): Promise<void> {
  const broker = await FakeBroker.start();
  try {
    const client = new Client({ socketPath: broker.socketPath });
    try {
      const agent = await client.register({ name: "bot", stableId: "test-1" }, onMessage);
      const connection = await broker.nextAgent();
      await connection.complete("agent-1", "bot@hostB");
      await agent.waitRegistered({ timeoutMs: 5_000 });
      if (agent.state.phase !== "registered") {
        throw new Error(`the agent is ${agent.state.phase}`);
      }
    } finally {
      await client.close();
    }
  } finally {
    await broker.close();
  }
}
```

## 稳定性

SDK 的 API 不稳定：不兼容的改动只允许出现在次版本发布里，会在变更日志中列为对 Node.js 程序不兼容，补丁版本绝不这样做。只有包入口点和 `@wangzw85/peers/testing` 的导出是 API；`gen/` 下生成的代码不是。

协议更稳定。SDK 和 Broker 在 `Hello` 时交换本机接口版本，所以版本不同的两端要么达成一致，要么由 Agent 报 `VersionMismatchError`。程序继续运行：Agent 停在 `connecting`，不匹配放在 `agent.state.err` 里，`waitRegistered` 以它 reject。

## 平台

SDK 在 Node.js 22 或更高版本上运行，支持 Linux 与 macOS、x64 与 arm64，Linux 上依赖 glibc 2.35 或更新版本。它不支持其他 JavaScript 运行时，也不支持其他操作系统；npm 会拒绝在包没有声明的平台上安装。原生插件为 `linux-x64`、`linux-arm64`、`darwin-x64` 和 `darwin-arm64` 预编译；在没有预编译插件的平台上导入包会抛出错误，并指出平台和架构。

## 完整示例

这个程序登记一个 Agent，加入一个 topic，发送一条消息，然后一直服务到收到 SIGINT 或 SIGTERM 为止。它针对启动它的账户的 Broker 运行。

```ts
import { Client, type Message, type Outcome } from "@wangzw85/peers";

function handle(message: Message): Outcome {
  console.log(`received from ${message.from}: ${message.text}`);
  return "accepted";
}

export async function main(): Promise<void> {
  const client = new Client({ program: "mybot" });
  try {
    const agent = await client.register({ name: "bot", stableId: "mybot-1" }, handle);
    await agent.waitRegistered({ timeoutMs: 30_000 });
    await agent.join({ name: "ops" }, { timeoutMs: 30_000 });
    await agent.send("alice@workstation", "hello from mybot", { timeoutMs: 30_000 });
    await new Promise<void>((resolve) => {
      process.once("SIGINT", () => resolve());
      process.once("SIGTERM", () => resolve());
    });
  } finally {
    await client.close();
  }
}

await main();
```
