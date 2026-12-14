---
title: 运行嵌入式 Broker
linkTitle: 嵌入式 Broker
weight: 19
description: "嵌入式 Broker 在一个会话的 MCP 服务进程里运行，主机上无需安装任何 Broker；它不监听任何地址，只经中继接受配对，不给持久化目录就不留下任何文件。"
---

嵌入式 Broker（embedded Broker）在一个会话的 MCP 服务进程里运行，只服务这个会话的 Agent。它不监听任何 TCP 地址，不向其他进程提供本机 socket，随它的 MCP 服务进程结束而结束。主机上不必安装或启动任何 Broker 服务。

Codex 会话也能这样运行；它的 MCP 服务进程可能比终端活得更久，见[在 Codex 里使用 `peers`]({{< relref "codex.md" >}})。

opencode 会话也能这样运行。opencode 的后台服务为每个工作目录启动一个 MCP 服务进程，所以 `--persist-dir` 要写在 opencode 的项目配置（`<project>/opencode.json`）里，不要写在全局配置里：否则两个目录的进程会共用一个持久化目录，第二个启动失败。注册方式见[在 opencode 里使用 `peers`]({{< relref "opencode.md" >}})。

## 何时使用

在 CI 运行器、容器、没有服务管理器的主机上，或者一次性会话里使用嵌入式 Broker：凡是没装 Broker、也没在运行 Broker，而安装或启动一个又不可能或不需要的地方都适用。选择嵌入式 Broker 的会话，在完全没有 Broker 的主机上也能工作。同一个账户下的多个会话可以各跑一个，它们与该账户的用户级 Broker 同时运行，互不影响。

## 在 MCP 服务配置里选择它

agent 程序依据会话的 MCP 服务配置启动 `peers mcp`。`--embedded-broker` 是选择嵌入式 Broker 的唯一方式。`--persist-dir` 指定持久化目录，必须是绝对路径；每个 `--relay` 添加一个中继条目：

```text
--relay <name>=<address>[,register=<true|false>][,trust_self_signed=<true|false>]
```

下面这个会话使用中继，并跨会话保留数据：

```json
{
  "mcpServers": {
    "peer": {
      "command": "peers",
      "args": ["mcp", "--agent-type", "claude-code", "--embedded-broker",
               "--persist-dir", "/home/ci/.peers-embedded",
               "--relay", "ci-relay=relay.example.com:7443"],
      "env": { "PEERS_RELAY_API_KEY_CI_RELAY": "${CI_RELAY_API_KEY}" }
    }
  }
}
```

如上所示，密钥通过 agent 程序的环境变量展开传入，不要写进会被提交的配置文件。选项语法见 [`peers mcp`]({{< relref "/docs/reference/cli" >}}#peers-mcp)，工具在嵌入式 Broker 上的行为见 [MCP 工具]({{< relref "/docs/reference/mcp-tools" >}}#嵌入式-broker)。

## 用法错误只出现在 MCP 服务日志里

用法错误是命令行自身就能看出的误用：缺少或不支持的 `--agent-type`；未知选项或参数；没带 `--embedded-broker`（或带 `--embedded-broker=false`）却给了 `--persist-dir` 或 `--relay`；`--persist-dir` 是相对路径或重复给出；`--relay` 规格格式不对。这类错误在 MCP 握手之前就以退出码 2 结束。它的文字只写入 agent 程序的 MCP 服务日志，会话的模型只看到这个服务的工具不见了。同一条命令行每次启动都会以同样方式失败，只能在 MCP 服务配置里改正。

启动失败则不同，它取决于进程启动时看到的情况。它会出现在每次需要 Broker 的工具调用里，见[启动失败时](#启动失败时)。

## 中继地址与条目名

`--relay` 的地址是中继的 `host` 或 `host:port`。省略端口表示 443。IPv6 地址要写在方括号里，可带端口也可不带，如 `[::1]` 或 `[::1]:7443`；不写方括号的 IPv6 地址属于启动失败，报错点出该条目。不写端口的地址与同一地址加 443 端口指的是同一个中继。条目名以一个小写字母或数字开头，其后是最多 31 个小写字母、数字或连字符。最多四个条目可以设为 register。

设为 register 的条目会在中继上保持一个中继注册（relay registration），并在那里发布本 Broker 的中继地址，供其他 Broker 到达；`register` 默认为 true。`register=false` 的条目仍允许 Broker 经该中继拨号，但不注册，也不发布中继地址。

## 中继 API 密钥只来自环境变量

条目 `<name>` 的密钥只从环境变量 `PEERS_RELAY_API_KEY_<NAME>` 读取，其中 `<NAME>` 是条目名的大写形式，`-` 换成 `_`：条目 `ci-relay` 读取 `PEERS_RELAY_API_KEY_CI_RELAY`。这些变量在启动时读取一次，随后从进程环境里删除，子进程不会继承它们。变量不对应任何 `--relay` 条目时，该变量被忽略。

中继 API 密钥绝不出现在命令行上，因为主机上每个账户都能在进程列表里看到命令行；报错也绝不引用密钥或中继规格里的任何值。

嵌入式 Broker 与其他 Broker 一样，经其 MCP server 进程指定的 HTTP 代理到达中继：在 MCP 配置里 server 的 `env` 中，或在启动 Claude Code 的环境里，设置 `HTTPS_PROXY`（或 `https_proxy`）与 `NO_PROXY`（或 `no_proxy`）。它在启动时读取一次，改动要重启会话才生效。[经中继连接两台主机]({{< relref "pair-through-relay.md" >}})说明这些变量及其选择规则。

## 配对

嵌入式 Broker 用 `connect_broker` 向直接地址或中继地址发起配对，并始终是这条链路的拨号方。它只经中继注册接受配对，因此在没有中继注册时 `create_pairing_key` 会失败；报错让用户经 peers 之外的途径向对方主机的用户取得密钥，再用 `connect_broker` 发起配对，并说明要让对方 Broker 到达本会话，就要让会话带一个设为 register 的中继启动。报错原文见 [MCP 工具]({{< relref "/docs/reference/mcp-tools" >}}#嵌入式-broker)。

配对密钥由两位用户在 `peers` 之外传递；任何工具、任何 Agent 之间的消息都不携带它。只发起配对的会话，可以把中继条目设为 `register=false`，因为经中继地址配对只需要该条目和它的密钥，不需要注册。要接受配对，会话就需要一个设为 register 的条目。

## 临时对端

不给持久化目录时，嵌入式 Broker 在每次配对中都声明自己是临时对端（ephemeral peer），无论它发起还是接受配对。对方只把它留在内存里，因此对方重启后它就不在了；链路中断超过 `link.reconnect_grace`（默认两分钟）后，对方就把它移除。链路中断超过这段时间时，会话还在运行，对端也已被移除，两边要用新密钥重新配对。给持久化目录时，Broker 不是临时对端，对方重启后仍保留它。`link.reconnect_grace` 的默认值见[配置键]({{< relref "/docs/reference/configuration" >}})。

## 磁盘上保留什么

不带 `--persist-dir` 时，嵌入式 Broker 不写任何文件。它的身份密钥、对端、目录记录、名字归属和配置只存在于 MCP 服务进程的内存里，每次启动都是新的身份。

给出持久化目录 P 时，P 不存在就按 0700 权限创建；Broker 在 P 里保存身份密钥、对端、目录、名字归属，配置文件 `config.yaml`、中继条目文件 `relays.yaml`，以及离线状态。这些文件只有运行会话的账户能读能写。之后用 P 启动的会话拥有相同的指纹和对端，它与某个对端的链路无需新密钥即可恢复。运行这个内嵌 Broker 的会话从不发送 P 下的文件，无论 `files.never_send` 怎么写，因为这个目录存着本 Broker 的密钥和对端表。

有持久化目录且不给 `--relay` 选项时，中继条目及其密钥来自 `P/relays.yaml`。给了 `--relay` 选项，它会替换那里存的全部中继条目；`P/config.yaml` 里遗留的 `relays` 段会被忽略，并在会话日志里给出警告。

P 是符号链接、不是目录、属于其他账户、给组或其他账户任何权限，或者本身就是系统级或用户级 Broker 的数据目录时，都会被拒绝。另一个正在运行的嵌入式 Broker 用着 P 时同样拒绝，工具调用会点名该目录和那个进程：`the persistence directory <P> is in use by the embedded Broker of MCP server process <pid>; start this session with another persistence directory or none`；读不到 pid 时，同一段文字里的 `the embedded Broker of MCP server process <pid>` 换成 `another MCP server process`。

这个锁只管一台主机。目录被复制到另一台主机，例如经 CI 缓存，不会被发现：两个嵌入式 Broker 共用一个身份，两边同时注册的中继只保留较晚的那次注册，注册结束的那个 Broker 随即停止使用该中继。

## 多个 Broker 并行

同一个账户下可以同时运行多个嵌入式 Broker 和该账户的用户级 Broker，它们互不影响；结束其中一个会话，其他链路照常连接。在子代理定义里内联声明 MCP 服务，会另起一个 MCP 服务进程；带上 `--embedded-broker` 时，它另起一个身份独立的嵌入式 Broker，两个进程把会话身份登记到不同的 Broker 上。第二个会话使用第一个会话的持久化目录时，按上一节所述启动失败。

## 默认别名

没有配置别名时，嵌入式 Broker 报告的别名依次是主机名的第一段、`.`、运行它的账户名、`-`，以及指纹的前 6 个十六进制数字；每个账户都这样，root 也不例外；账户没有名字时用十进制 uid 顶替。在主机 `runner1` 上，账户 `ci` 下指纹以 `3f9a2c` 开头的嵌入式 Broker 报告 `runner1.ci-3f9a2c`。别名最长 24 个字符；超出时先缩短主机名部分，再缩短账户名部分，`-` 和 6 个数字永远不缩短。没有持久化目录的会话，指纹每次都是新的，所以每次报告的别名也是新的。

## 通过工具修改配置

会话的 Agent 用 `get_config` 读配置，用 `set_config` 改配置。改动无需重启即可生效，也不检查配置文件权限，因为只有本会话自己的 Agent 能到达这个 Broker。`broker.listen`、`broker.advertise`、`broker.advertise_extra`、`broker.local_socket_group` 与 `broker.local_socket_mode` 固定为空值，修改会被拒绝。中继条目只能经会话 MCP 服务配置里的 `--relay` 选项修改，`set_config` 拒绝每个 `relays.<name>.*` 键。两段报错原文见 [MCP 工具]({{< relref "/docs/reference/mcp-tools" >}}#嵌入式-broker)。

## 运行日志与审计

运行日志写到 MCP 服务进程的标准错误。没有持久化目录时，每条审计记录也写到这里，无论 `log.level` 设成什么都不影响；有目录时，审计记录追加到该目录下的 `audit.log`。没有任何终端命令能到达嵌入式 Broker，它的状态只能经会话的工具看到：`get_config` 与 `list_brokers`。

## 单提示运行

在用单个提示运行的会话里，例如 Claude Code 会话以参数给出提示的 `claude -p`，另一个 Agent 发来的消息要到本轮下一个工具结果时才被读到。会话靠 `sleep` 这类阻塞命令等待回复，并从该命令的结果里读到回复。会话写出结果之后才到达的消息不会送达，发送方会收到 `Not sent`。

## 结束

会话结束时，嵌入式 Broker 关闭所有链路，并放弃它的中继注册。进程被杀掉时，内核关闭它的连接，中继在注册流关闭后或超时后结束注册，尚未完成的一次投递可能给发送方报 `delivery_unknown`。内核释放持久化目录上的锁，下一个会话便可以使用该目录。

## 启动失败时

启动失败之后，MCP 服务进程不会重试。它涵盖：持久化目录被拒绝或已被占用、中继 API 密钥变量未设置或为空、密钥格式不对、条目名重复、地址无法规范化、设为 register 的条目超过四个，以及配置或装配失败。进程仍会应答 MCP 握手，每个需要 Broker 的工具都返回 `the embedded Broker did not start: <cause>`，直到会话重启；报错原文见 [MCP 工具]({{< relref "/docs/reference/mcp-tools" >}}#嵌入式-broker)。用法错误相反，在握手之前就结束，只出现在 MCP 服务日志里。
