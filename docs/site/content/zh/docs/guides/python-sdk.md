---
title: 用 peers SDK 编写 Python 程序
linkTitle: Python SDK
weight: 15
description: "用 peers Python SDK 在你自己的 Python 程序里登记 Agent、收发它的消息、加入 topic，并按你的选择保存状态。"
---

## 何时使用

当一个 Python 程序要在没有 Claude Code、Codex 或 opencode 会话的情况下以 Agent 的身份参与时，就用 Python SDK：例如 IM 适配器、机器人，或你自己的工具。它经由 Broker 的本机接口实现与 Go SDK 相同的适配器契约（adapter contract），所以用了它的程序会登记到 [Broker]({{< relref "/docs/concepts/broker" >}}) 上，并遵守其他每个 Agent 都遵守的规则。

## 安装

运行：

```sh
pip install "peers-sdk=={{< release >}}"
```

发行包是 `peers-sdk`，导入包是 `peers`。它要求 Linux 或 macOS 上的 CPython 3.11 或更高版本。它只要求有一个正在运行的 Broker，别的都不需要：不需要 `peers` 命令，也不需要 Go 工具链。SDK 按终端命令使用的同一套规则选择运行它的账户的 Broker，或者只拨你通过 `Client(socket_path=...)` 传入的套接字路径；它不启动 Broker：你的用户级 Broker 或本机的系统级 Broker 必须正在运行。

## 登记与接收

程序建一个 `Client`，由它保持与 Broker 的连接；每代表一个对象就登记一个 `Agent`。`Client.register` 是协程：它在 Broker 答复之前就返回，`Agent.wait_registered` 等到 Agent 存在。

```python
from peers import Client, Message, Outcome, Topic


async def on_message(message: Message) -> Outcome:
    print(f"from {message.sender}: {message.text}")
    return Outcome.ACCEPTED


async def start(program_name: str) -> None:
    async with Client(program=program_name) as client:
        agent = await client.register(
            name="bot",
            stable_id="mybot-1",
            handler=on_message,
            topics=[Topic(name="ops")],
        )
        await agent.wait_registered(timeout=30)
```

`register` 只在本地检查失败时抛出错误：Broker 会拒绝的名字、形式不合规的稳定标识字符串、绑定会话的 Agent 传入了非空 `topics`、没有 `session` 却给出了 `session_memory`、会话 id 不合规的 `session_memory`、字段类型不对的 `session_memory`（`TypeError`），或者普通 Agent 的 `Store.load_topics` 失败。`wait_registered` 在 Agent 登记完成后返回；Broker 拒绝这次登记时抛出拒绝原因，版本不匹配时抛出相应错误，`close` 之后抛出 `NotRegisteredError`，自己的 `timeout` 先到时抛出 `TimeoutError`。没有 Broker 应答时它会一直等下去，所以要读取 `agent.state.err` 才能看到原因和补救办法。

同一个登记的投递由 SDK 一次一个、按到达顺序交给你的处理函数。处理函数可以是普通函数，也可以是协程函数；普通函数在事件循环上运行，不得阻塞事件循环。处理函数返回一个 `Outcome`，这个回答决定发送方的结果。`Outcome.ACCEPTED` 表示你的程序接手了这条消息并对它负责，发送方的发送成功。`Outcome.NOT_ACCEPTED` 表示消息肯定没有送去任何地方，发送方的发送返回未送达，Broker 可以再次投递。`Outcome.UNCERTAIN` 让发送方的结果成为送达情况未知。`Message.deadline` 是投递在事件循环时钟上的时限：到那时还没返回的处理函数按 `UNCERTAIN` 上报并取消，抛异常的处理函数也按 `UNCERTAIN` 上报。轮到时已经等过时限的投递按 `NOT_ACCEPTED` 上报，不调用处理函数。

## 身份

`name` 是 Agent 的名字，`stable_id` 是它的稳定标识字符串。Broker 从你的账户和 `stable_id` 得出 Agent 的身份，所以之后再运行时用同一个 `stable_id` 就是同一个 Agent，地址相同。`register` 没有指定账户的参数；账户就是进程所在的账户。

给每个程序自己的 `stable_id` 前缀，例如 `mybot-`，让两个程序不会认领对方的 Agent；字符串的其余部分在各次运行之间保持不变。`stable_id` 必须是 1 到 512 字节的 UTF-8，不含控制字符与格式字符。`peers.check_name` 给出 Broker 对某个名字的判断，`register` 和 `rename` 会在发送任何东西之前用 `InvalidNameError` 拒绝它不接受的名字。

程序没有工作目录，所以 SDK 不加入任何默认 topic。Agent 的 topic 来自通过 `topics` 传入的 `Topic`，以及它通过 `Agent.join` 加入的 topic。

## 发送与 topic

`send` 把文本发给一个 Agent 地址。`send_topic` 发给 topic 里对发送方可见的每个 Agent，每个收件人一次发送，并为每个收件人返回一个 `SendResult`，其 `to` 是该收件人的唯一地址。`join` 和 `leave` 改变 Agent 的 topic，并返回改变后的成员关系；`join_if` 只在你传入的条件为真时加入。`list_agents` 用 `topic`、`broker` 和 `name` 参数缩小范围，列出对这个 Agent 可见的 Agent；`list_topics` 列出已加入的 topic 和公开 topic。结果的 `self_sender` 是这个 Agent 自己的发送方字段，与唯一地址 `self_unique` 并列；`agent.state.sender_field` 给出同一个值：本 Broker 上的收件人收到这个 Agent 发来的消息时，看到的发送方就是这串字符。已配对的 Broker 上的收件人看到的也是这串字符，只要该对端持有本 Broker 当前的别名，并且对名字是否需要消歧标识的判断一致。Agent 改名或 Broker 的别名变化时，两者都会更新；对早于这个版本的 Broker，两者都为空。

```python
from peers import Agent


async def exchange(agent: Agent) -> None:
    await agent.send("alice@workstation", "hello", timeout=30)

    results = await agent.send_topic("ops", "deploying now", timeout=30)
    for result in results:
        if result.err is not None:
            print(f"{result.to}: {result.err}")
```

每次调用都带一个以秒计的 `timeout`，SDK 把它作为这次调用的 gRPC 截止时间传给 Broker；取消发起调用的任务就取消这次调用，SDK 自己不设超时。给 `send` 至少 30 秒，因为 Broker 的 `send.request_timeout` 默认是 20 秒。`send_topic` 只在 topic 名为空或列举失败时返回错误，这时不发送任何消息；发送者未加入的 topic 返回空结果，不报错。某个收件人的失败出现在该收件人的 `SendResult` 里。Agent 尚未登记时，`send`、`send_topic`、`join`、`join_if`、`leave`、`leave_joined`、`list_agents` 和 `list_topics` 抛出 `NotRegisteredError`，不排队任何消息。`rename` 和 `set_status` 这时仍然可用，下次登记时生效；`rename` 在本地拒绝不合规的名字。`join`、`join_if` 和 `leave` 在本地以 `InvalidArgumentError` 拒绝空 topic 名，因为 Agent 没有默认 topic。

## 收发文件

`send_file` 把一个普通文件提供给另一个 Agent，返回一个 `FileOffer`，带 offer 的 id、`delivery`（`inline` 或 `channel`）、大小和状态（返回时为 `HASHING`）；哈希和发送 offer 在后台继续。offer 告诉接收方发送方给出的完整路径、打开的文件真正所在的路径、所有者、权限位、媒体类型、修改时间和备注：它们都是发送方的未经验证的说法，仅供参考。不超过 750 000 字节的文件在一条消息里内联传输；更大的文件经 `channel` 投递，走文件传输连接，在同一个 Broker 上同一账户的适配器之间直接复制，或者在同一个 Broker 上的适配器之间直接传输加密记录；文件传输连接或直接传输的 socket 在两个适配器进程都还活着时从已核实的偏移继续，直接复制不续传。

程序通过 `register` 的 `file_handler` 关键字得知每一次传输；它接收一个 `FileEvent`，带事件的 `kind`、该传输和一条 `notice`，其中来自对端的字符串都已引用。没有 `file_handler` 时，通过文件策略的每个 offer 都以 `not_supported` 拒绝。

每个 offer 都需要程序调用 `accept_file`，它返回接收目录。文件以随机名字、权限 0600 写在那里，通知用这个本地路径指代它。`decline_file` 拒绝一个 offer，可带备注；`cancel_transfer` 结束一个进行中的传输；`transfers()` 返回进行中和近期的入站、出站传输。

```python
from peers import Agent, FileEvent


async def send_report(agent: Agent) -> None:
    offer = await agent.send_file(
        "alice@workstation", "report.pdf", note="the quarterly report", timeout=30
    )
    print(offer.offer_id, offer.delivery, offer.size)


async def on_file(agent: Agent, event: FileEvent) -> None:
    # The receiving side decides; the sending program never calls accept_file on
    # its own offer, which names no transfer that program has.
    if event.kind == "offered":
        print(event.notice)
        directory = await agent.accept_file(event.transfer.offer_id, timeout=30)
        print(directory)


# On the receiving agent:
#   await client.register(..., file_handler=lambda event: on_file(agent, event))
```

文件策略（接收目录、它的配额与最小剩余空间、never-send 与 no-write 列表、各种时限）来自 Broker 的 `files.*` 配置，SDK 每次使用时通过 `GetFilePolicy` 读取；它从不回落到空列表，取不到策略的发送以 `file policy unavailable: <cause>` 失败。

## 错误

Broker 的拒绝以对应错误码的 `BrokerError` 子类返回，`code` 带错误码，`message` 带 Broker 的说明；错误由另一个 Broker 产生时，`broker` 还带该 Broker 的指纹。用 `isinstance` 与对应错误码的类比较：

| 错误码 | 异常类 | 含义 |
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
| `relay_failed` | `RelayFailedError` | 经中继配对失败；`relay_reason` 给出原因。 |
| `connection_lost` | `ConnectionLostError` | 文件传输连接已断开。 |
| `refused` | `RefusedError` | Broker 拒绝了文件传输连接。 |
| `busy` | `BusyError` | 某项文件传输资源已达上限。 |
| `internal` | `InternalError` | 不属于以上各类的内部错误。 |

请求已经写出之后结束、却没有收到 Broker 答复的发送，抛出 `broker_answered` 为 false 的 `DeliveryUnknownError`，因为消息可能已经送达；不要盲目重发。请求已经写出之后任务被取消的发送记下 `unknown`，并重新抛出 `CancelledError`。请求将要写出时 `timeout` 已经用完的调用抛出 `TimeoutError`，文本是 `the send was not made: <cause>` 或 `the listing was not made: <cause>`，不发送任何消息。

文件传输方法在文本不同处抛出引擎自己的文本：`NotFoundError` 带 `no transfer <offer_id>`，`InvalidArgumentError` 带 `transfer <offer_id> is <state>, not waiting for a decision`、`the receiving directory <dir> cannot be used: <cause>` 或 `file policy unavailable: <cause>`，`QuotaExceededError` 带 `not enough room: <n> bytes needed, <m> available under <limit>`。

账户没有可用的 Broker 时，Agent 停在 `CONNECTING`，`agent.state.err` 是一个 `BrokerUnavailableError`，它的文本说明哪里不对，以及怎样启动 Broker：`peers-broker install` 启动用户级 Broker，或者在终端里运行 `peers-broker run`。本机接口版本不匹配时，Agent 停在 `CONNECTING`，`agent.state.err` 是一个 `VersionMismatchError`，程序继续运行。`Client(program=...)` 会出现在点名调用方的说明里。

## 持久化

除了程序接受的传输所用的部分文件和收到的文件之外，SDK 不写任何文件。要让 Agent 的 topic 和消息在重启后保留，程序就要提供 `Store`；没有 `Store` 时 Agent 只存在于内存里，不保存任何东西。

```python
from typing import Protocol

from peers import Record, Topic


class Store(Protocol):
    async def load_topics(self) -> list[Topic]: ...

    async def save_topics(self, topics: list[Topic]) -> None: ...

    async def append_record(self, record: Record) -> None: ...
```

`register` 在发送任何东西之前调用一次 `load_topics`，恢复它返回的 topic，再补上 `topics` 里名字尚未出现的项；同名的 topic 以存储的为准。成员关系每次变化后，`save_topics` 收到完整的成员关系。你的处理函数接受一条消息后、上报之前，`append_record` 收到一条 `INCOMING` 记录；每次发送在结果确定后收到一条 `OUTGOING` 记录，`send_topic` 的每个收件人算一次发送。`Record` 带有方向、UTC 的 aware `datetime`、收到消息的消息 ID、对端、正文，以及发出消息的结果（`sent`、`unknown` 或 `not_sent`）和错误。

同一个 Agent 的 Store 调用由 SDK 串行执行，所以实现不必对并发调用安全，但不得回调 `Agent` 或 `Client`。`save_topics` 或 `append_record` 失败会记入日志，不改变 `Outcome`、发送结果或成员关系。`load_topics` 失败会让 `register` 抛出错误。稳定标识字符串由你自己保存，Store 不保存它。

SDK 不假定任何文件布局。`peers chat` 保存自己的文件，它的布局不能当作你的参考；见[在终端里和 Agent 聊天]({{< relref "/docs/guides/chat" >}})。

## 随会话登记

Agent 可以随自己运行的会话一起登记。给 `register` 传入 `session`（一个不带参数的可调用对象），这个 Agent 就成为绑定会话的 Agent（session-bound agent）。SDK 在每次登记前调用 `session`，并把它返回的会话报告（session report）随登记一起发给 Broker，所以 Agent 的 topic 会跨进程跟随会话。`SessionReport` 包含 `pid`（Agent 所运行的进程）、`started_at`（该进程的启动时间，一个 aware `datetime`）、`session_id`，以及可选的 `continued_from`（本次会话接续的较早会话的 ID；等于 `session_id` 时按空串发送）。发送任何内容之前，SDK 按 Broker 的规则和文本检查报告：检查失败、回调抛出 `Exception`，或者返回值不是 `SessionReport` 或无法转换时，SDK 不发送登记帧，让 Agent 停在 `CONNECTING`，把 `state.err` 设为带检查文本的 `InvalidArgumentError`（回调抛异常时以该异常为 `__cause__`），并在登记退避之后重试。第一次登记所报告的进程就是 Agent 整个生命周期的进程；之后报告另一个进程时按同样方式失败。`session` 可以返回 awaitable：SDK 把它作为任务运行，在 Agent 关闭时取消该任务并等待它结束，并丢弃关闭之后才到达的结果或异常。`session` 运行期间，这个 Agent 不发送登记帧，投递、topic 调用和其他回调照常进行。不要在 `session` 里关闭这个 Agent：在 Python 中，`close` 会取消运行回调的任务并等待它结束，所以在自己所属 Agent 上等待 `close` 的回调会收到 `CancelledError`，而关闭照常完成。只有 `Exception`（或者不是关闭引起的 `CancelledError`）才会被当作失败报告；`SystemExit`、`KeyboardInterrupt` 和其他 `BaseException` 会向外抛出。

程序的会话报告不带默认 topic，所以开启新会话的 Agent 不从任何 topic 开始。传入 `session` 时，`register` 以 `InvalidArgumentError` 拒绝非空的 `topics`；绑定会话的 Agent 此后既不调用 Store 的 `load_topics`，也不调用 `save_topics`，所以 Store 的 topic 方法失败不会让它登记失败，而 `append_record` 仍会收到它的消息。`session_memory` 是程序为这个 Agent 的会话键（session key）记住的会话值（session value），只能与 `session` 一起使用。它的 `name` 必须是 `str`，`topics` 必须是 `Topic` 值，`updated_at` 必须是 `datetime`；否则 `register` 抛出 `TypeError` 并指明字段。SDK 在 `register` 时复制它，把它加进每份报告，并用 Broker 发来的每个会话值替换它。`agent.session_memory` 返回 Agent 当前持有的值的副本，没有时返回 `None`，在 `close` 之后仍可读取。要把会话交给新的 Agent，先关闭原 Agent，再把取回的值作为新 Agent 的 `session_memory` 传入，并且新 Agent 的 `session` 要报告收到该值时的同一个进程。

Broker 在登记之后发送会话值，并在会话键、它的名字或它的 topic 变化时再次发送。SDK 读到每个会话值时替换 `agent.session_memory`，随后在一个与 Agent 的 topic 调用串行执行的任务里，用该值的 topic 替换记住的 topic 成员关系，再按到达顺序调用 `on_session_value` 和 `on_membership`；整个过程在读取登记流事件的处理之外运行。两者都是运行在事件循环上的普通函数，抛出的异常会记入日志后忽略；`close` 返回之后它们不会再运行。`join`、`join_if`、`leave` 和 `leave_joined` 的用法与其他 Agent 相同，Broker 会用新的会话值回答每次变化；topic 名为空时仍在本地失败，因为这个 Agent 没有默认 topic。`agent.report_session(report)` 在 Agent 已登记时替换报告：当它的会话 ID 或规范化后的 `continued_from` 与这条流上次携带的不同，SDK 就发送携带它记住的会话值的 `session_report`，否则什么都不发。检查失败或在普通 Agent 上调用时，它抛出 `InvalidArgumentError`；`report` 不是 `SessionReport` 时它抛出 `TypeError`。Agent 尚未登记，或者 `close` 已经开始之后，它不发送也不保存任何东西，只抛出检查失败或 `TypeError`；这时被丢弃的变更要在下次登记完成后再次调用 `report_session` 才能报告。

`state.session_scan_interval` 以秒为单位携带完成事件里 Broker 的 `broker.session_scan_interval`。它在进入 `REGISTERED` 的同一次状态更新中设置，在第一次登记完成之前、`REGISTERED` 之外以及 Broker 不发送间隔时都是 `0.0`。SDK 不会据此执行操作。

SDK、Broker 和各个适配器来自同一发布版本。对忽略会话字段的较早版本 Broker，绑定会话的 Agent 不带 topic、也不报错地完成登记，SDK 既不拒绝这次登记，也不自己加入 topic。绑定会话的 Agent 在登记流上遇到 `invalid_argument` 拒绝时，进入 `REFUSED`，错误是 Broker 给出的错误，并在登记退避之后重新登记，不等待改名；`permission_denied` 拒绝则和其他 Agent 一样等待改名。

```python
import os
from datetime import UTC, datetime

from peers import Client, Message, Outcome, SessionReport, SessionValue, Topic

PROCESS_STARTED_AT = datetime.now(UTC)


def make_session() -> SessionReport:
    return SessionReport(
        pid=os.getpid(),
        started_at=PROCESS_STARTED_AT,
        session_id="my-session",
    )


async def on_message(message: Message) -> Outcome:
    return Outcome.ACCEPTED


async def main() -> None:
    remembered: SessionValue | None = None  # from an earlier Agent of this session
    async with Client(program="mybot") as client:
        agent = await client.register(
            name="bot",
            stable_id="mybot-1",
            handler=on_message,
            session=make_session,
            session_memory=remembered,
            on_session_value=lambda value: print(value.name, value.topics),
        )
        await agent.wait_registered(timeout=30)
        await agent.join(Topic(name="ops"), timeout=30)
        remembered = agent.session_memory
        await agent.close()
```

## 测试你的程序

`peers.testing.FakeBroker` 是 Broker 本机接口的公开假实现。它是一个异步上下文管理器，在一个短到足以容纳套接字路径的临时目录里用 Unix 套接字提供本机接口；把它的 `socket_path` 传给 `Client`。`next_agent()` 按顺序返回测试启动的每个登记流，测试在上面读取 SDK 发出的帧，用 `complete`、`not_registered` 和其他事件作答；`Handlers` 的值负责应答测试选定的单次调用。假实现应答本机接口的每个单次调用，包括 `ExportCard`、`AddPeer` 和 `Redial`：`Handlers` 通过 `export_card`、`add_peer` 和 `redial` 应答这三项；除 `Hello` 外，未设置处理函数的调用应答 `Unimplemented`，未设置处理函数的 `Hello` 应答 SDK 的协议版本。它在测试自己的进程里运行，所以账户检查接受它；它属于包的不稳定 API。

要测试程序的文件传输，`Handlers` 应答 `get_file_policy` 和 `report_file_event`；`default_file_policy()` 返回 Broker 的默认值，`file_policy_answer(policy)` 构造一个策略应答，`route_file_messages(broker, sender_allowed=True)` 返回一个 `send` 处理函数，把文件消息投递给它的地址所命名的已登记 Agent。

对绑定会话的 Agent，`complete` 接受以秒计的 `session_scan_interval` 关键字：`0.0` 让完成事件不带这个间隔，其他任何值（负数也一样）都原样发送。`session_reports` 按到达顺序记录每个 `Registration` 或 `session_report` 帧携带的会话报告，包括报告携带的会话值；`session_value(value)` 发送测试提供的线格式会话值 `peers.testing.local_pb2.SessionValue`（本地接口生成的消息类型，来自 `peers.testing` 导入的 `peers._localpb.local_pb2`），不是 `peers.SessionValue`。假实现不保存会话条目（session entry）。

```python
from peers import Client, Message, Outcome, Phase
from peers.testing import FakeBroker


async def on_message(message: Message) -> Outcome:
    return Outcome.ACCEPTED


async def test_registration() -> None:
    async with FakeBroker() as broker:
        async with Client(socket_path=broker.socket_path) as client:
            agent = await client.register(
                name="bot",
                stable_id="test-1",
                handler=on_message,
            )
            connection = await broker.next_agent()
            await connection.complete("agent-1", "bot@hostB")
            await agent.wait_registered(timeout=5)
            assert agent.state.phase is Phase.REGISTERED
```

## 稳定性

Python SDK 的 API 不稳定：不兼容的改动只允许出现在次版本发布里，会在变更日志中列为对 Python 程序不兼容，补丁版本绝不这样做。

协议更稳定。SDK 和 Broker 在 `Hello` 时交换本机接口版本，所以版本不同的两端要么达成一致，要么由 Agent 报 `VersionMismatchError`。程序继续运行：Agent 停在 `CONNECTING`，不匹配放在 `agent.state.err` 里，`wait_registered` 抛出它。

## 完整示例

这个程序登记一个 Agent，加入一个 topic，发送一条消息，然后一直服务到收到 SIGINT 或 SIGTERM 为止。它针对启动它的账户的 Broker 运行。

```python
import asyncio
import signal

from peers import Client, Message, Outcome, Topic


async def main() -> None:
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)

    async with Client(program="mybot") as client:
        def handle(message: Message) -> Outcome:
            print(f"received from {message.sender}: {message.text}")
            return Outcome.ACCEPTED

        agent = await client.register(
            name="bot",
            stable_id="mybot-1",
            handler=handle,
        )
        try:
            await agent.wait_registered(timeout=30)
        except Exception as exc:
            print(f"wait for registration: {exc}; {agent.state.err}")
            return
        try:
            await agent.join(Topic(name="ops"), timeout=30)
        except Exception as exc:
            print(f"join: {exc}")
            return
        try:
            await agent.send("alice@workstation", "hello from mybot", timeout=30)
        except Exception as exc:
            print(f"send: {exc}")

        await stop.wait()


asyncio.run(main())
```

公开名字就是包的 `__all__`；名字以 `_` 开头的模块，包括生成的模块，不属于 API。
