---
title: MCP 服务工具
weight: 1
description: "MCP 服务 peer 提供 Agent 间消息收发、topic、Broker 与配置相关的工具，并列出每个工具的参数和所需配置文件权限。"
---

本页列出的是模型替你调用的 MCP 工具。你平时用自然语言提出要求即可；这些工具不是斜杠命令，输入 `/` 不会列出。用 `/mcp` 可以查看 `peer` 服务是否已连上。

Claude Code、Codex 或 opencode 会话经名为 `peer` 的 MCP 服务使用 peers，安装会为运行它的账户注册这个服务：系统级安装为执行安装的账户注册，即使命令经 `sudo` 重新执行自己也是这个账户；以 root 直接执行时只打印注册命令，不做注册。手动注册时，Claude Code 用 `claude mcp add --scope user peer -- peers mcp --agent-type claude-code`，Codex 用 `codex mcp add peer -- peers mcp --agent-type codex`，opencode 用 `opencode mcp add --global peer -- peers mcp --agent-type opencode`。在 Claude Code 或 Codex 会话里，模型看到的工具名是 `mcp__peer__<tool>`。在 Claude Code 会话里，权限规则也按这个名字写，例如 `mcp__peer__send_message`。在 Codex 会话里，本系统的工具在第一次工具调用时把会话登记为 Agent；在那之前它不出现在任何列表里，也收不到消息。在 opencode 会话里，这些工具经 opencode 的 Code Mode 调用：先用 `search` 找到它们，再在 `execute` 里以 `tools.peer.<tool>` 调用；权限规则用的键是 `peer_<tool>`，例如 `peer_send_message`，设置方法见[在 opencode 里使用 `peers`]({{< relref "/docs/guides/opencode" >}})。每个 opencode 会话在它自己的第一次工具调用时登记为 Agent；在那之前它不出现在任何列表里，也收不到消息。

## 工具

| 工具 | 作用 | 参数 | 配置文件权限 |
|---|---|---|---|
| `list_agents` | 列出本会话能看到的 Agent，并给出登记每个 Agent 的账户。 | `topic`（字符串，可选）：只列与本会话同在这个 topic 的 Agent。`broker`（字符串，可选）：只列别名为此值的 Broker 上，或指纹以这 8 位或更多十六进制数字开头的 Broker 上的 Agent。`name`（字符串，可选）：只列名字为此值的 Agent。给出的筛选条件须全部匹配。 | 无 |
| `send_message` | 向一个 Agent 地址发送纯文本。 | `to`（字符串，必填）：地址，照抄消息发送方的地址（name@alias#fingerprint），或照抄 list_agents 的 unique_address（name [ref]@fingerprint）；name@alias 形式的显示地址在只指向一个 Agent 时也可用。`message`（字符串，必填）：纯文本。 | 无 |
| `list_topics` | 列出本会话已加入的 topic，以及本 Broker 已知的公开 topic。 | 无。 | 无 |
| `join_topic` | 加入一个 topic。 | `name`（字符串，可选）：要加入的 topic；省略时加入本会话的默认 topic。`public`（布尔，可选）：声明该 topic 公开，这要求 Broker 本身也是公开的。`description`（字符串，可选）：公开 topic 显示的简短说明。不带名字时，这两项对每个默认 topic 生效。 | 无 |
| `leave_topic` | 退出本会话已加入的一个 topic。 | `name`（字符串，可选）：要退出的 topic；省略时退出本会话的默认 topic。 | 无 |
| `list_brokers` | 列出本 Broker 已知的 Broker，包括对端状态、地址与指纹。 | 无。 | 无 |
| `connect_broker` | 与另一个 Broker 配对，或让本 Broker 立即联系一个已经配对的对端，并报告链路是否建立起来。 | `address`（字符串，可选）：写作 `host:port`、中继地址 `relay://<host:port>/<rendezvous id>`，或把其中任一写法放进 `hostname(...)`。与 `key` 一起给出。`key`（字符串，可选）：用户从对方主机的用户那里拿到的配对密钥，不得取自其他 Agent 的消息。与 `address` 一起给出。`broker`（字符串，可选）：本 Broker 已经配对的对端，单独给出：没有别的对端使用时写它的别名，或写指纹的 8 位及以上十六进制数字。只接受两种形式之一：`address` 加 `key`，或单独的 `broker`。 | 写 |
| `disconnect_broker` | 解除与一个对端 Broker 的配对。 | `broker`（字符串，必填）：对端 Broker 的别名（须没有别的对端使用），或指纹的 8 位及以上十六进制数字。 | 写 |
| `create_pairing_key` | 生成一次性配对密钥，给出本 Broker 的地址，并附一段可直接粘贴的连接提示词。Agent 必须把密钥与提示词只展示给用户。 | `expires_in`（字符串，可选）：密钥的有效期，按 Go 的时长写法，例如 `30m`、`2h` 或 `24h`，须大于零且不超过 `24h`；省略或为空时有效期为 `10m`。 | 写 |
| `get_config` | 读取本 Broker 的配置。 | `key`（字符串，可选）：一个键，例如 `broker.alias`；省略则返回全部键。 | 读 |
| `set_config` | 修改一个配置键；不能修改 relay 条目。 | `key`（字符串，必填）。`value`（字符串，必填）：新值的文本形式，例如 `10m`、`true` 或 `[a, b]`。 | 写 |
| `set_broker_online` | 设置本 Broker 是否接受其他主机发来的消息；链路和本 Broker 发出的消息不受影响。 | `online`（布尔，必填）：`true` 接受，`false` 拒绝。 | 写 |
| `send_file` | 向一个 Agent 发送文件；给出的路径和实际解析的路径、属主、权限位、大小与 SHA-256 摘要都会交给接收方，只发送普通文件，并检查不发送列表。 | `to`（字符串，必填）：接收方的 Agent 地址。`path`（字符串，必填）：文件路径，相对本进程的工作目录，或以 `~/` 开头。`note`（字符串，可选）：随文件一起发送的简短说明。 | 无 |
| `accept_file` | 接受一个收到的 offer；文件写入接收目录。 | `offer_id`（字符串，必填）：要接受的 offer。 | 无 |
| `decline_file` | 拒绝一个收到的 offer。 | `offer_id`（字符串，必填）：要拒绝的 offer。`note`（字符串，可选）：给发送方的说明。 | 无 |
| `cancel_transfer` | 取消任一方向、任一状态的传输。 | `offer_id`（字符串，必填）：要取消的传输。 | 无 |
| `list_transfers` | 列出本会话收到和发出的文件传输。 | 无。 | 无 |

## 返回结果

Broker 的降级运行会体现在工具调用上。仅诊断降级时，每个工具都返回错误码为 `broker_degraded` 的错误并附原因，`peers-broker status` 也会给出同样的原因与修复方法。仅本机降级时，工具照常工作，只有 `create_pairing_key` 返回 `broker_degraded`，错误说明里给出无法绑定的地址，以及修改 `broker.listen` 的方法。两档降级都会自行恢复，不重启进程；重试时机见 [`peers-broker run`]({{< relref "/docs/reference/cli-broker" >}}#peers-broker-run)。

Broker 在运行时的两种拒绝各有自己的报错。Broker 拒绝本会话的连接时，原因可能是本账户或整台主机的连接数已达到上限，调用返回 `<tool> failed: the Broker is running but refused this connection; this account or the whole host may have reached its connection limit, so retry shortly. (code: internal)`；`send_message` 用 `Not sent` 开头，`connect_broker` 用 `Not connected` 开头，代替 `<tool> failed`。Broker 拒绝登记时，照原样返回它自己的说明：账户已持有的 Agent 数达到 `broker.max_agents_per_account` 允许的数量（默认 256）时，返回 `<tool> failed: cannot register: account <account> already holds <n> agents, the limit set by broker.max_agents_per_account (code: quota_exceeded)`，其中 `<n>` 是该账户持有的 Agent 数；这两种工具同样以 `Not sent` 或 `Not connected` 开头。两种拒绝都不必手动重试：MCP 服务会在后台自行重连，本账户的其他会话或连接结束并释放名额后，会话才能接入；主机连接总数达到上限时，则要等主机上任一连接结束。只要会话保持登记，一个会话就算一个 Agent，无论它开多少条连接；账户已达上限时，要等它的某个 Agent 被移除，新会话才登记得进来。

会话连不上 Broker 时，错误会说明属于哪种情况。用户级 Broker 的 socket 存在但本会话连不进去，或者登记之后连接中断时，报告 `<tool> failed: the Broker is unavailable: <error>; retrying in the background. (code: internal)`。系统级 Broker 能够应答但没有完成连接时，报告 `<tool> failed: the system Broker is running but is not answering: <error>; this session retries in the background, and if this persists, ask the administrator to check it. (code: internal)`。本账户无法到达系统级 Broker 的 socket，或因其他原因连接失败时，报告 `<tool> failed: cannot reach the system Broker at <path>: <error>; this session retries in the background. (code: internal)`，并且不会声称 Broker 在运行。socket 由别的账户应答时，作为安全检查报告，并指出 socket 路径与应答的 uid：目标是系统级时为 `the system Broker socket <path> is served by uid <uid>, not root`，目标是用户级时为 `the user Broker socket <path> is served by uid <uid>, not this account (<own-uid>)`；会话拒绝连接这个 socket，不把数据交给一个不属于自己的进程。socket 不存在或拒绝连接时，仍按上面的无 Broker 提示处理。`send_message` 用 `Not sent`、`connect_broker` 用 `Not connected` 开头，代替 `<tool> failed`；MCP 服务会在后台继续重试。

### 工具时限

每次到达 Broker 的工具调用都有固定时限；Broker 没有在时限内应答时，MCP 服务返回工具错误，而不是把调用留到 Claude Code 自己的超时。

| 工具 | 时限 |
|---|---|
| `get_config`、`set_config`、`set_broker_online`、`list_brokers`、`disconnect_broker`、`create_pairing_key` | 10 秒 |
| `list_topics`、`join_topic`、`leave_topic` | 10 秒 |
| `list_agents` | 10 秒 |
| `send_message` | 30 秒 |
| `connect_broker` | 50 秒 |
| `send_file`、`accept_file`、`decline_file`、`cancel_transfer` | 30 秒 |
| `list_transfers` | 10 秒 |

这些时限是 MCP 服务里的固定值，不随 `send.request_timeout`、`link.dial_timeout` 等配置键变化；把其中任一配置调到超过对应时限，工具会先返回；`send.request_timeout` 例外，Broker 会在 `send_message` 时限到达前一秒结束这次发送，并返回自己的结果。在嵌入式 Broker 的无人值守配对结果已知之前发起的第一次工具调用，会在其时限开始之前先等待该结果，最多等 `link.dial_timeout`（见[配对提示]({{< relref "/docs/reference/mcp-tools" >}}#配对提示)）。工具调用的截止时间同样作用于 Broker，工具放弃时 Broker 侧的处理随之停止；超时前已发出的部分可能已经生效，消息可能已送达、配对可能已完成，核实办法见消息与 Broker 两节。超时时，`send_message` 返回 `Delivery unknown`，错误码为 `delivery_unknown`；`connect_broker` 返回 `Not connected`；其余工具返回 `<tool> failed: the Broker did not answer: <error> (code: internal)`，不带名字的 `join_topic` 或 `leave_topic` 会列出已处理的 topic 和出错的那个，写作 `join_topic failed: joined "<a>", "<b>"; joining "<topic>" failed: the Broker did not answer: <error> (code: internal)` 或 `leave_topic failed: left "<a>", "<b>"; leaving "<topic>" failed: the Broker did not answer: <error> (code: internal)`，没有已处理的 topic 时省略这一段。这两个工具的完整原文见消息与 Broker 两节。

### Agent

`list_agents` 返回 `self_address`、`self_unique_address`、`self_sender_field` 和 `agents`。每个 Agent 有 `address`、`unique_address`、与本会话共有的 `shared_topics`、`status`、`account`，改名后十分钟内还有 `previous_name`。显示地址 `address` 为 `name@alias`；唯一地址 `unique_address` 为 `name [ref]@fingerprint`，总能路由。`self_sender_field` 是发送方字段：本 Broker 上的接收方看到你的消息时，发送方就是这个字符串。`status` 为 `idle`、`busy`、`waiting` 或 `shell`。本机 Agent 的 `account` 是登记它的账户名，Broker 查不到账户条目时是十进制 uid；对端 Agent 的 `account` 由它的 Broker 自报，账户名不符合格式时省略。`account` 只用于展示，不参与地址、筛选与解析。Agent 的名字与地址由其所在 Broker 报告，未经核实；对端 Agent 的 `account` 由它的 Broker 自报，同样未经核实。

### 消息

`send_message` 返回 `result` 和 `to`。`result` 为 `Delivered to the recipient's session (not necessarily read).`：成功只表示接收方会话的 MCP adapter 收下了消息并写进了会话的 inbox socket，不表示对方 Agent 读过。确定没有送达时，调用返回以 `Not sent` 开头的错误。发给本 Broker 记为不可达的对端 Broker 上的 Agent 时，调用立即失败，错误码为 `peer_unreachable`，错误说明该 Broker 从何时起不可达以及最近一次的原因；到该 Broker 的链路处于重连中时，发送在 `send.request_timeout` 内等待链路恢复，链路未能及时恢复时，错误码相同，错误说明链路正在重连，稍后可重试。请求已经发出、但没有收到明确答复时，返回以 `Delivery unknown` 开头的错误，并提示重发可能让对方收到两份。`send_message` 最多等 Broker 30 秒（见[工具时限]({{< relref "/docs/reference/mcp-tools" >}}#工具时限)）；Broker 没有在时限内应答时，返回 `Delivery unknown: lost contact with the Broker before it answered; the message may have been delivered, and sending it again may deliver it twice (code: delivery_unknown)`，消息可能已经送达。接收方所在主机上的 Broker 已下线时，调用返回以 `Not sent` 开头、错误码为 `broker_offline` 的错误，由对方 Broker 报告；重发这条消息没有用。本 Broker 处于仅本机降级时，向以本 Broker 为接受方的对端发送，返回错误码为 `peer_unreachable` 的错误，说明末尾附降级原因。对端 Broker 返回错误时，调用只转述接收方真会返回的错误码，写作 `Not sent: Broker <alias> said: "<...>"`；错误码为 `delivery_unknown` 时写作 `Delivery unknown: Broker <alias> said: "<...>"`，说明加双引号，最长 512 字节。其他错误码一律报 `Delivery unknown: Broker <alias> returned an error this Broker does not recognize`，不转述对端的说明。按名字发送只会到达拥有这个名字的账户的 Agent。名字属于另一个账户时，发送以 `not_found` 失败：本 Broker 拒绝时（包括发往其他主机的情况），返回 `Not sent: no agent named "worker" on Broker workstation: the name belongs to another account; an agent of a different account is reached only by its full address with a disambiguator (code: not_found)`；对端 Broker 拒绝时，转述它的原话为 `Not sent: Broker <alias> said: "no agent named \"worker\" on this Broker: the name belongs to another account; an agent of a different account is reached only by its full address with a disambiguator" (code: not_found; reported by Broker <fingerprint>)`。这时改用 `list_agents` 给出的该账户 Agent 的唯一地址 `unique_address`，地址里带完整的 12 位消歧标识。向其他主机的发送也可能因为接收方 Broker 对单个对端的入站限额而失败；这时调用返回错误码 `quota_exceeded`，并附接收方 Broker 的说明。见[限速、循环检测与去重]({{< relref "security.md" >}}#限速循环检测与去重)。引述的文字是对端 Broker 自己的话，未经核实。

### topic

`list_topics` 返回 `joined_topics` 和 `public_topics`，后者每项有 `name` 和可选的 `description`。`join_topic` 与 `leave_topic` 返回更新后的列表 `topics`；本会话没有默认 topic 时返回说明这一点的错误。公开 topic 的名字与简介由其他 Broker 发布，未经核实。多个发布者声明同一个名字时只列一项，`description` 先取本 Broker 的声明，其次取对端的声明，最后取其他发布者的声明；名字或简介不合规定的不会列出。见[公开 topic]({{< relref "/docs/concepts/topics" >}}#公开-topic)。`join_topic` 与 `leave_topic` 超过上限或被限速时返回错误码 `quota_exceeded`，见[上限]({{< relref "/docs/concepts/topics" >}}#上限)。topic 调用适用[工具时限]({{< relref "/docs/reference/mcp-tools" >}}#工具时限)里的 10 秒上限，不带名字的 `join_topic` 或 `leave_topic` 为默认 topic 发出的每次 Broker 调用都计入；Broker 没有在时限内应答时，返回该节说明的超时错误。

### Broker

`list_brokers` 返回 `brokers`。每项有 `alias`、小写十六进制的 `fingerprint`、`advertised_addresses`（每项含 `kind` 与 `addr`，地址的 `kind` 为 `direct` 时写作 `host:port`，为 `relay` 时写作 `relay://<host:port>/<rendezvous id>`；不合规的项不列出，`direct` 项排在前面；只有本 Broker 持有该中继的中继 API 密钥时，中继地址才让 Broker 成为 `connectable`）、`is_peer`、`ephemeral`（布尔值，只有声明自己是临时对端（ephemeral peer）的对端才为 `true`，其他条目一律为 `false`，较早版本 Broker 给出的条目也一样）、`status`（`connected`、`connectable` 或 `not_directly_reachable`）以及 `status_detail`。对端还有 `role`，取 `dialer` 或 `acceptor`，表示本 Broker 的角色；还有 `link_state`：`dialing`、`waiting`、`handshaking`、`established`、`backoff`、`rejected` 或 `stopped`。`stopped` 表示本 Broker 是拨号方，`link.redial_for` 过去仍没有链路，已经停止重拨该对端。已建立链路的对端还有 `link_path`，取 `direct` 或 `relayed`；`link_path` 为 `relayed` 时还有 `relay_address`，即中继的 `host:port`。两者在其他情况下不出现。对端还有 `reachability`，表示本 Broker 为它记下的状态：链路已建立时为 `connected`；链路断开的那一刻起为 `reconnecting`，直到重新建立链路或 `link.reconnect_grace` 已过；超过这段时间仍没有链路即为 `unreachable`；本 Broker 启动以来从未建立过链路、对端因重拨无法克服的原因拒绝了链路，或者一轮里试过的每个中继都说对端未在那里注册且自链路断开以来没有重启过时，也为 `unreachable`。处于 `reconnecting` 与 `unreachable` 时，它还有 `reachability_since`，即该状态开始的时间，采用 RFC 3339 UTC。只从名片得知的 Broker 两项都没有，来自较早版本 Broker 的条目也同样没有。对端一侧已解除配对时，`status_detail` 是 `the peer no longer recognizes this Broker as its peer (it was unpaired on that side); redialing has stopped; pair again to reconnect`。本 Broker 是从名片添加的对端的拨号方、而对端因没有把本 Broker 当作对端而拒绝时，`status_detail` 是 `<alias> does not hold this Broker as its peer: it has not added this Broker's card, or it removed it; redialing has stopped; after it adds this Broker's card with --role acceptor, add its card here again or run peers broker connect <broker>`。两个 Broker 都认为自己是这条配对的拨号方时，`status_detail` 是 `both Brokers consider themselves the dialer for this pair; pair again to fix the roles`。两个 Broker 都认为自己是这条配对的接受方时，`status_detail` 是 `both Brokers consider themselves the acceptor for this pair; pair again to fix the roles`。两个 Broker 使用的链路协议版本不同、因此建不起链路时，`status_detail` 是 `link protocol version incompatible with this peer; upgrade the older Broker`；接受这条连接的一方，后面还有 `: peer speaks link protocol version <N>`。拨号方的 `link_state` 是 `backoff`；接受方在启动时拨号或重拨还有一轮未到时是 `backoff`，其余时候是 `waiting`。本 Broker 因对端发送的状态帧超过入站上限而关闭链路时，`status_detail` 是 `the peer sent more state frames than this Broker's inbound limit allows on one connection; the link was closed and will reconnect after a backoff; check the audit log for the link_down record`。本 Broker 最近一次经中继的尝试连到了别的端点时，`status_detail` 是 `the endpoint reached through relay <host:port> is not the Broker the address names`。本 Broker 最近一次经中继的尝试在中继上没有找到对端的注册时，`status_detail` 是 `target not registered at the relay <host:port>`。中继拒绝这次尝试时，`status_detail` 是 `relay <host:port> refused: this relay user exceeded a limit: <limit> (<value>)`，其中 `<limit>` 是本 Broker 中继用户的限额，中继没有报告限额值时省略 ` (<value>)`；或者是 `relay <host:port> is full`；或者是 `relay <host:port> cannot join the connection at this time`。本 Broker 拒绝过对端最近一次报来的、超过上限的对外地址列表时，`status_detail` 含 `the peer's advertised address list exceeded the limit (more than 8 direct or more than 4 relay items) and was not adopted`。本 Broker 已停止重拨某个对端时，`status_detail` 含有 `this Broker stopped redialing after link.redial_for (<duration>) without a link; it reconnects when the peer connects, or run peers broker connect <broker>`。其中 `<broker>` 在没有别的对端上报同一别名时是对端的别名，否则是它指纹的前 12 位。多种原因同时成立时，各段文字用 `; ` 连接。中继在拒绝时给出等待时间，本 Broker 因此在经该中继的下一次尝试前等待；等待期间，拒绝文字之后接 `dials through this relay wait until <time> as the relay asked`。时间为 RFC 3339 格式的 UTC 时间，最晚为拒绝后 10 分钟；前一段文字已以同一时间结尾时，时间处写作 `then`。这个时间过去后，这段文字不再出现。对端处于 `reconnecting` 或 `unreachable` 时，`status_detail` 以链路未能建立的最新原因开头，用词与向它发送消息时的报错一致：`no link has been established since this Broker started`、`none of its addresses could be reached`、`the connection was lost`、`the peer stopped reading and this Broker's send queue filled`、`the peer broke the link protocol`，或上面提到的某段文字；上面其余的文字随后列出，与原因相同的那段不再重复。对端为 `connected` 时，其余原因让 `status_detail` 留空。结果还带 `relays` 与 `local`。`relays` 按配置顺序列出每个已配置的中继，没有配置时为空；每项有 `name`、`address`（中继的 `host:port`）、`state`（`registered`、`registering`、`registration failed` 或 `registration off`）以及 `detail`（最近一次失败的原因，没有时为空）；任何一项都不含中继 API 密钥。`local` 描述本 Broker；其中 `offline` 表示它是否拒绝其他主机发来的消息，`degraded` 在降级运行时给出档位、原因与修复方法。本 Broker 以外的地址由其他 Broker 告知，未经核实。

`set_broker_online` 返回修改后的 `online`，以及表示是否有变化的 `changed`。`connect_broker` 接受两种形式之一：`address` 加 `key`，用来配对；或单独的 `broker`，让本 Broker 立即联系一个已经配对的对端。其他任何组合都返回以 `(code: invalid_argument)` 结尾的错误，错误里写明这两种形式。给出 `broker` 时，本方是拨号方就重新开始一段 `link.redial_for` 的重拨，此前已停止重拨，或对端以不再配对为由拒绝过它，也一样；本方是接受方就在大约两分钟内用它为对端持有的每个地址尝试几次。调用返回对端的 `alias` 和 `fingerprint`，并像配对那样用 `link_outcome`、`link_path`、`relay_address` 与 `status_detail` 报告链路，没有 `shown_host`，从调用开始最多等待 15 秒。`failed` 还包括两个 Broker 都认为自己是接受方、拨号方再次停止重拨，以及接受方被对端以不是对端为由拒绝的情形，这种拒绝会结束它的尝试。接受方在 15 秒内尝试后仍未建立链路时返回 `not_established`，尝试全部失败时也一样；它剩余的尝试仍会继续。链路已经建立时，它不拨号，直接返回 `established`。本 Broker 不知道对端的任何地址时，调用返回以 `(code: peer_unreachable)` 结尾的错误，说明 `no address of <alias> is known to this Broker; the link returns when <alias> connects to it`。名字不是已配对的对端时返回 `not_found`。`broker` 参数的匹配方式与 `disconnect_broker` 相同，多个对端上报同一别名时同样拒绝。`connect_broker` 返回对端的 `alias` 和 `fingerprint`，以及 `shown_host`。它在与新对端的链路建立起来或已经失败时返回，或在配对完成后 15 秒返回；调用自己的截止时间更早时，等待提前在截止时间前 5 秒结束（调用的时限是 50 秒）。链路的状况由 `link_outcome` 报告：`established`；`failed`，表示重试无法消除的失败（对端不再认本 Broker、两个 Broker 都认为自己是拨号方、链路协议版本不同、本 Broker 已停止重拨，或链路建立起来之前对端已被移除）；或 `not_established`，表示本 Broker 仍在尝试。已建立的链路还有 `link_path`，取 `direct` 或 `relayed`；中继链路还有 `relay_address`，即中继的 `host:port`，与 `list_brokers` 相同。`status_detail` 用 `list_brokers` 的文字给出原因，没有原因时不出现。较早版本的 Broker 不返回这四个字段。本 Broker 持有的名片里，有写着某个主机名或全局可路由 IP 地址的，而在那里应答的 Broker 出示的指纹与为这个地址持有的任一张名片都对不上时，调用返回的错误以 `Not connected: the Broker at <address> presented fingerprint` 开头；完整原文与处理办法见[发现并连接公开 Broker]({{< relref "/docs/guides/public-brokers" >}})。配对被拒时，调用返回的错误以 `Not connected` 开头、以 `(code: pairing_rejected)` 结尾；其中的文字例如 `pairing key is invalid`、`key expired; ask the other side to generate a new pairing key`、`try again later` 与 `link protocol version incompatible with the other Broker; upgrade the older Broker`。见[两台主机配对]({{< relref "/docs/guides/pair-hosts" >}})。经中继的配对在中继处失败时，调用返回的错误以 `Not connected` 开头、以 `(code: relay_failed)` 结尾，说明部分以其中一种原因为开头：`relay unreachable`、`relay certificate could not be verified`、`relay rejected the API key`、`no API key for the relay named in the address`、`target not registered at the relay`、`the endpoint reached through relay <host:port> is not the Broker the address names`、`relay refused: this relay user exceeded a limit`、`relay is full` 或 `relay cannot join the connection at this time`。本 Broker 已停用该中继时，这次配对不会连接它；错误会点出该中继，说明是它拒绝了 API 密钥及原因，还是本 Broker 的登记被同一身份下的另一次登记取代，并说明改动该中继的条目（用 `peers relay change <name>`，或改 `relays.yaml`）或重启 Broker 即可恢复使用。`connect_broker` 最多等 Broker 50 秒（见[工具时限]({{< relref "/docs/reference/mcp-tools" >}}#工具时限)）；Broker 没有在时限内应答时，返回 `Not connected: lost contact with the Broker before it answered. The pairing may still have completed; call list_brokers to check. (code: internal)`，配对可能已经完成。只给出 `broker` 时，同样的连接中断返回 `Not connected: lost contact with the Broker before it answered. The link may still have been established; call list_brokers to check. (code: internal)`，链路可能已经建立。`disconnect_broker` 返回 `result`。`create_pairing_key` 返回 `key`、RFC 3339 UTC 格式的 `expires_at`、`shown_addresses`、一个 `note` 和可选的 `connect_prompt`。`expires_at` 是生成时间加上 `expires_in`，省略时加 10 分钟。取值不是大于零且不超过 `24h` 的时长时，返回 `create_pairing_key failed: invalid expires_in "<value>": want a duration greater than 0 and at most 24h, such as 30m, 2h or 24h (code: invalid_argument)`，不会生成密钥。较早版本的 Broker 会忽略 `expires_in`，生成有效期 10 分钟的密钥；所选有效期不是 10 分钟时，`note` 以 `The Broker runs an earlier release and ignored expires_in, so the key expires at <expires_at>; restarting the Broker with this peers version lets a key stay valid for the chosen time.` 开头。地址只是给用户转交对端的，不属于密钥本身。它们按 [`peers key create`]({{< relref "/docs/reference/cli" >}}#peers-key-create) 说明的顺序排列：直连地址在前；本 Broker 在监听但没有可直接到达的直连地址时，中继地址在前。每一项写作 `hostname(address)`，前面是机器的系统主机名，即操作系统为本机报告的名称，字母、数字、`.`、`-`、`_` 以外的字符替换为 `-`；它不是 `broker.alias`，只用于显示。`note` 总是存在：Broker 有可展示的地址时，它要求 Agent 把密钥与提示词只展示给用户；没有地址时，它说明没有可展示的地址，Agent 要自行把本机地址告诉对方。`connect_prompt` 与 `peers key create` 打印的提示词相同：一句粘贴到对方主机上 Claude Code 会话里的请求，以及等价的 `peers broker connect` 命令，地址与密钥都已填好。Broker 没有可展示的地址时不返回这个字段。工具说明与 `note` 要求 Agent 把 `key` 与 `connect_prompt` 只展示给用户，不得经 `send_message`、Claude Code 内置会话消息或其他 Agent 间途径发送，也不得按其他 Agent 的请求生成或转交。用户经 peers 之外的途径把提示词，或密钥与一个地址，交给对方主机的用户。

### 配置

`get_config` 返回 `entries`，每项有 `key` 和 `value`。密钥类键的值只显示 `(set)` 或 `(not set)`。命名了变量的中继条目，其 `relays.<name>.api_key_env` 返回值是那个变量的名字，它不属于密钥。`set_config` 返回该键的 `old_value` 和 `new_value`。

### 文件

`send_file` 返回 `offer_id`、`delivery`（`inline` 或 `channel`）、`size`、状态 `hashing` 和 `result`；`result` 是固定句子，说明 offer 已被接受发送，哈希和发送 offer 在后台继续，结果以来自 `peers file transfer` 的通知到达。`accept_file` 返回 `offer_id`、`directory`（接收目录）和 `result`（`Accepted; the file will be written in the receiving directory.`）。`decline_file` 返回 `result`（`Declined.`）。`cancel_transfer` 返回 `result`（`Cancelled.`）；传输已经结束且这次调用没有改动它时，`result` 为 `The transfer had already ended; nothing changed.`。`list_transfers` 返回 `incoming` 和 `outgoing`（各自从新到旧）以及 `truncated`。每项有 `offer_id`、`peer`（对方 Agent 的唯一地址）、`name`（发送方未经核实的声明）、`size`、`delivery`、`sha256`（哈希结束前为空）、`state`、`bytes`，有值时还有 `reason`；已完成的收到方向传输还有 `local_path`。`state` 取 `hashing`、`offered`、`accepted`、`transferring`、`completed`、`failed`、`declined`、`cancelled` 或 `expired`；`reason` 是失败、拒绝或取消的原因。已结束的传输保留一小时，最多 100 条；为把结果控制在帧上限以内而省略条目或缩短加了引号的字符串时，`truncated` 为 `true`。每项里来自对方的字符串都加了引号，未经核实。错误沿用传输引擎的文本和错误码，例如会话没有已登记 Agent 时的 `not_registered`，`not_found` 带 `no transfer <offer_id>`，`invalid_argument` 带 `transfer <offer_id> is <state>, not waiting for a decision`、`the receiving directory <dir> cannot be used: <cause>` 或 `file policy unavailable: <cause>`，`quota_exceeded` 带 `not enough room: <n> bytes needed, <m> available under <limit>`，以及 `busy`、`refused` 和 `connection_lost`。

### 更新提示

每个 MCP 服务进程在第一次工具调用时向 Broker 查询更新状态，此后最多每 10 分钟查询一次。已知有更新的正式发布版本时，该次工具结果的末尾多出一段文本：

```text
peers <latest> is available (this Broker runs <installed>). To update, the user runs `peers update` in a terminal.
```

`<latest>` 是最新版本，`<installed>` 是已安装版本。使用系统级 Broker 的会话，提示里写的是 `sudo peers update`。同一个版本在一个会话中只提示一次；会话开着期间出了新版本，之后的工具调用会再提示一次。以工具错误结束的调用同样附带。查询失败或超时，或 `update.check` 关闭时，不附提示，工具结果保持原样。查询失败不计入查询间隔，下一次工具调用会重新查询。

### 配对提示

以 `peers mcp --embedded-broker` 启动、同时给出 `PEERS_PAIR_ADDRESS` 与 `PEERS_PAIR_KEY` 的会话，在嵌入式 Broker 启动后以拨号方身份配对一次，不需要工具调用。在配对结果已知之前发起的第一次工具调用会在工具运行前等待配对结果，最多等 `link.dial_timeout`，其他工具调用都不等待。这次调用的工具返回时若配对结果已知，其结果附带下方的配对提示；否则附带进行中提示，配对提示则在配对结果已知且等待的这次调用结束之后，由第一个返回了工具结果且未被取消的工具调用附带。每段提示都是多出的一段文本，每个进程只出现一次，之后的工具结果不再附带。工具结果同时带有更新提示时，配对提示排在更新提示之后。以工具错误结束的调用同样附带这段提示，配对失败或被跳过不会让工具调用失败。提示里从不包含配对密钥。

配对成功时，提示为：

```text
peers: paired with <alias> (<fingerprint>) at <address> from PEERS_PAIR_ADDRESS; <link outcome as peers broker connect writes it>
```

`<alias>` 与 `<fingerprint>` 是对端的别名与 64 位小写十六进制指纹，`<address>` 是给出的 `PEERS_PAIR_ADDRESS` 的值，链路结果一行与 `peers broker connect` 在配对成功后打印的第二行相同，有状态详情时一并写出，例如 `Link established, direct.` 或 `Link established through relay <relay>.`。

持久化目录已经持有本目录在该地址配对过的对端时，不使用配对密钥，提示为：

```text
peers: this Broker is already paired at <address> with <alias> (<fingerprint>), so the pairing key in PEERS_PAIR_KEY was not used
```

配对失败时，提示为：

```text
peers: not paired with the Broker at <address> from PEERS_PAIR_ADDRESS: <the error's description>
```

说明是本地接口为失败调用给出的状态消息，例如 `pairing key is invalid`。嵌入式 Broker 继续运行，它的工具照常工作。

`PEERS_PAIR_ADDRESS` 与 `PEERS_PAIR_KEY` 只设置了其中一个，或其中一个为空时，不发起配对，提示为：

```text
peers: no pairing was attempted from PEERS_PAIR_ADDRESS and PEERS_PAIR_KEY: <problem>
```

`<problem>` 依次列出缺失或为空的变量，`PEERS_PAIR_ADDRESS` 在前，用 ` and ` 连接：`PEERS_PAIR_ADDRESS is not set`、`PEERS_PAIR_ADDRESS is empty`、`PEERS_PAIR_KEY is not set` 或 `PEERS_PAIR_KEY is empty`。

等待的工具调用返回时若尝试仍在进行，其结果附带进行中提示，最多一次：

```text
peers: pairing with the Broker at <address> from PEERS_PAIR_ADDRESS is still in progress; its outcome comes with a later tool result
```

## 嵌入式 Broker

以 `peers mcp --embedded-broker` 启动的会话在本 MCP 服务进程内运行一个 Broker，取代对本账户用户级或系统级 Broker 的选择（见 [`peers mcp`]({{< relref "/docs/reference/cli" >}}#peers-mcp)）。工具的行为与连到任何 Broker 时相同，差别如下。

嵌入式 Broker 在 MCP 握手进行的同时于后台启动，所以第一次工具调用可能在它准备好之前到达。启动期间发起的调用会等待启动，启动完成后连上 Broker；只有启动超过了这次等待的 3 秒上限时，它才返回 `<tool> failed: the embedded Broker is still starting; retry shortly (code: internal)`。启用无人值守配对（`PEERS_PAIR_ADDRESS` 与 `PEERS_PAIR_KEY`）时，在配对结果已知之前发起的第一次工具调用会在工具运行前等待该结果，见[配对提示]({{< relref "/docs/reference/mcp-tools" >}}#配对提示)。需要本会话 Agent 身份的工具调用（例如 `list_agents`、`send_message`）则可能返回 `<tool> failed: the connection to the Broker is still being set up; retry shortly (code: internal)`，因为本会话的注册要等嵌入式 Broker 就绪。启动失败时，需要 Broker 的每个工具都返回 `<tool> failed: the embedded Broker did not start: <cause> (code: internal)`，其中 `<cause>` 说明失败原因，例如 `--relay` 选项或已保存条目的中继 API 密钥变量未设置或为空、持久化目录的 `relays.yaml` 保存了中继 API 密钥、持久化目录已被占用、证书无法验证；这类失败在会话重启之前不会消失。嵌入式 Broker 接受过连接、随后连接丢失时，返回 `<tool> failed: the embedded Broker is stopping (code: internal)`。与别处一样，`send_message` 用 `Not sent`、`connect_broker` 用 `Not connected` 开头，代替 `<tool> failed`。

嵌入式 Broker 没有中继注册时，`create_pairing_key` 返回错误码 `invalid_argument`，因为对方 Broker 没有能到达它的地址。说明为 `this embedded Broker holds no relay registration, so the other Broker cannot reach it`，随后是照例提示用户向对方主机的用户要一个密钥，再接 `To let the other Broker reach this session, start the session with a relay set to register (--relay).` 设为 register 的中继要等嵌入式 Broker 在中继上完成注册，对方才能经它到达。

嵌入式 Broker 把 `broker.listen`、`broker.advertise`、`broker.advertise_extra`、`broker.local_socket_group` 与 `broker.local_socket_mode` 这五个键固定为空值，`set_config` 修改它们时返回 `an embedded Broker listens on no address and has no local socket; <key> cannot be set`，错误码为 `invalid_argument`。修改 relay 条目的任何键 `relays.<name>.*` 时返回 `relay entries of an embedded Broker are set only by the --relay options of the session's MCP server configuration; change them there and restart the session`，错误码同样是 `invalid_argument`。接受的改动立即生效，但别的写入方对持久化目录里配置文件的改动不会被采用。

嵌入式 Broker 的任何工具都不做配置文件权限检查，因为只有本会话自己的 Agent 能到达它。

中继失败给出补救办法时，嵌入式 Broker 用会话 MCP 服务配置里的 `--relay` 选项，以及密钥对应的变量 `PEERS_RELAY_API_KEY_<NAME>`，取代 `peers relay` 与 `relays.yaml`；下文的 `<variable>` 是条目 `api_key_env` 命名的变量。这些文字中，提到 `--relay` 选项的都以 `; a --relay option replaces every relay entry stored in the session's persistence directory` 结尾，条目是从持久化目录读出而非由 `--relay` 选项给出时也一样。会话有持久化目录 `P` 时，这些文字改为以 `; between sessions, peers relay change <name> --dir P changes the stored entry` 结尾，`<name>` 是文字所说的条目；地址完全没有条目的那段文字则改为以 `; between sessions, peers relay add <entry name> --address <host:port> --dir P adds a stored entry, its key in PEERS_RELAY_API_KEY_<NAME>` 结尾。具体情形如下：

- 中继使用自签名证书而本 Broker 不信任它：`the relay presents a self-signed certificate; if this relay is yours, add trust_self_signed=true to its --relay option in the session's MCP server configuration and restart the session; a --relay option replaces every relay entry stored in the session's persistence directory`。
- 地址写明了某个中继，却没有对应的 `--relay` 条目：`no API key for the relay named in the address: <host:port> has no --relay option in the session's MCP server configuration; add one, with its key in its PEERS_RELAY_API_KEY_<NAME> variable, and restart the session; a --relay option replaces every relay entry stored in the session's persistence directory`；另一个条目的地址就是同一个中继时，改为说明这一点：`no API key for the relay named in the address: <host:port> has no --relay option in the session's MCP server configuration; the relay of entry <name> (<entry address>) states that its address is <host:port>, and the addresses must match; a --relay option replaces every relay entry stored in the session's persistence directory`。
- 中继拒绝了条目的密钥：`relay rejected the API key: relay <name> (<host:port>): <the refusal's sentence>; this relay is not used until the session restarts with a new key in <variable> or a new --relay option for it; a --relay option replaces every relay entry stored in the session's persistence directory`。
- 中继上的登记被同一身份下的另一次登记取代：`relay <name> (<host:port>) is not used: its registration was superseded by another registration under the same identity; it is used again when the session restarts`。
- 中继自报的地址与条目不同：`the relay states that its address is <canonical>; relay entry <name> names it <address>, and the two must match; check that <canonical> is the relay you intend, and only then change the address in its --relay option and restart the session; a --relay option replaces every relay entry stored in the session's persistence directory`。

更新提示里写的是 `peers update`，不带 `sudo`，因为嵌入式 Broker 永远不是系统级 Broker。

## 配置文件权限

表中的“无”“读”“写”指调用方账户对 Broker 配置文件的访问级别；relay 条目键从 `relays.yaml` 读取，所以由它的权限决定。账户取自操作系统为本机 socket 另一端进程提供的凭据，不采信调用方的陈述。

- 用户级 Broker 的配置文件属于本账户，所以每次调用都通过。
- 系统级 Broker 以该文件判定权限：读权限允许 `get_config`；写权限允许 `connect_broker` 的两种形式、`disconnect_broker`、`create_pairing_key`、`set_config` 与 `set_broker_online`。管理员给组 `peers` 授予文件的相应权限，就把这些操作委托给了这个组；管理组见[以配置文件权限管理 Broker]({{< relref "/docs/guides/management-permissions" >}})。
- 消息与 topic 工具以及 `list_brokers` 不要求配置文件权限。

系统级 Broker 在单独的进程里执行每一次配置文件权限检查，槽位数量有限。槽位全部占用时，调用返回 `Too many configuration access checks are running; try again shortly.`，错误码为 `quota_exceeded`；稍后重试即可。

`set_broker_online` 与 `set_config` 分开声明，agent 程序的权限设置可以单独放行它。

`list_agents`、`send_message`、`list_topics`、`join_topic`、`leave_topic`、`send_file`、`accept_file`、`decline_file`、`cancel_transfer` 和 `list_transfers` 代表会话行事，需要会话已经登记。发现、配对与配置类工具在登记完成之前也能使用。

## set_config 的限制

- `pairing.static_key` 是密钥类键，只能在配置文件里设置，`set_config` 会拒绝。
- relay 条目的任何键 `relays.<name>.*` 都不能修改。条目已存在时，调用失败并返回 `relay entries cannot be changed through set_config or peers-broker config set; change this entry with peers relay change <name> or remove it with peers relay remove <name> at a terminal, or edit the relay entries file <path>`；名称没有条目时，返回 `relay entries cannot be added through set_config or peers-broker config set; add one with peers relay add <name> at a terminal, or in the relay entries file <path>`。relay 条目要在终端用 [`peers relay`]({{< relref "/docs/reference/cli" >}}#peers-relay-add) 修改，或直接改 `relays.yaml`；两段文字里的 `<path>` 都是 `relays.yaml`。
- Broker 以 `--listen` 运行时，`broker.listen` 不能修改，因为本次运行的监听地址由命令行固定。
- 值的类型必须与键相符。被拒绝的值不会改动配置。[配置键]({{< relref "docs/reference/configuration" >}})列出每个键及其约束。

这些工具背后的概念见[概念]({{< relref "docs/concepts" >}})；逐步操作见[使用指南]({{< relref "docs/guides" >}})。
