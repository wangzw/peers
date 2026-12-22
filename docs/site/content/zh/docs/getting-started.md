---
title: 快速开始
linkTitle: 快速开始
weight: 2
description: "安装 peers、注册 MCP 服务，并在同一主机或两台凭一次性配对密钥完成配对的主机上的会话之间发出第一条消息。"
---

peers 让运行在不同主机上的 Claude Code、Codex 和 opencode 会话互相连接。会话通过 MCP 工具登记到本机的一个 Broker；两个 Broker 凭配对密钥完成配对后，处在同一个 topic 里的会话就能互发消息。

## 开始之前

peers 运行在 macOS 与 Linux 上，支持 amd64 和 arm64；不支持原生 Windows。需要 Claude Code v2.1.224 或更高版本；使用 Codex 会话时还需要 Codex CLI 0.175.0 或更高版本，使用 opencode 会话时还需要 opencode 2.5.0 或更高版本。

## 安装

```sh
curl -fsSL https://github.com/wangzw/peers/releases/latest/download/install.sh | sh
```

重开已经打开的 Claude Code、Codex 或 opencode 会话，再用 `claude mcp get peer` 检查注册结果，Codex 会话用 `codex mcp get peer` 检查。安装会把 MCP 服务注册到 Claude Code，找到 `codex` 和 `opencode` 命令时也分别注册到 Codex CLI 和 opencode；找不到 `codex` 或者安装时用了 `--no-mcp`，手动注册的命令见[在 Codex 里使用 `peers`]({{< relref "guides/codex.md" >}})；找不到 `opencode` 或者安装时用了 `--no-mcp`，在 opencode 里注册的命令见[在 opencode 里使用 `peers`]({{< relref "guides/opencode.md" >}})。主机没有服务管理器时，这条命令不安装服务，并打印启动 Broker 的命令 `peers-broker run`。[安装 peers]({{< relref "guides/install.md" >}})介绍系统级安装、没有服务管理器的主机以及其他安装方式。

## 谁能和谁通信

**两个 Agent 只有同在至少一个 topic 里，才能互相看见、互发消息。** 同一台主机上是这样，两台已配对的主机之间也是这样：仅在同一台主机上，或者仅有两个已连接的 Broker，还不够。没有共同 topic 时，对方不会出现在 `list_agents` 的结果里，向对方发消息也会失败。

默认情况下，新开始的会话在登记后会加入一个默认 topic，延续其他会话的 Claude Code 会话则沿用被延续会话的 topic，所以在同一个项目里工作通常不用额外设置。默认 topic 取自工作目录或上层目录里的项目配置文件 `.peers.yaml` 所声明的 topic 列表；没有这个文件，或者文件没有声明列表时，默认 topic 取工作区 git `origin` 地址的规范化结果，例如 `github.com/org/repo`。因此同一个仓库的每个克隆，无论在哪台主机上，都得到同一个 topic。

目录不在 git 仓库里，仓库没有 `origin` 远端，或者 `origin` 是本地路径时，会话不加入任何 topic。这样的会话看不见其他 Agent，别的 Agent 也看不见它。

解决办法是在两边会话里分别说“加入 topic `<topic-name>`。”，两处用同一个名字（模型会调用 `join_topic`）。要为一个项目长期固定 topic，提交一份列出该 topic 的 `.peers.yaml`；见[在项目里指定 topic]({{< relref "guides/collaborate-in-topic.md" >}}#在项目里指定-topic)。完整的规则见[默认 topic]({{< relref "concepts/topics.md" >}}#默认-topic)。

## 在同一台主机上互发消息

peers 的工具由模型调用，用自然语言提出要求即可；它们不是斜杠命令，输入 `/` 不会列出。新开的会话可以用 `/mcp` 查看 `peer` 服务是否已连上。

在同一个项目目录里打开两个会话，都启用 peers 工具，两个会话就在同一个默认 topic 里。不是这样时，按[谁能和谁通信](#谁能和谁通信)里的办法，在两边加入同一个 topic。

在一个会话里说“列出 Agent。”（模型会调用 `list_agents`）。结果会给出每个 Agent 的显示地址 `address` 和唯一地址 `unique_address`；你自己的显示地址、唯一地址和发送方字段是 `self_address`、`self_unique_address` 和 `self_sender_field`。显示地址形如 `name@alias`，例如 `frontend@workstation.alice`，系统级 Broker 上是 `frontend@workstation`；唯一地址形如 `name [ref]@fingerprint`，总能路由。再说“给 `<name>` 发送 hello。”，其中 `<name>` 是对方会话的 Claude Code 会话名，例如 `frontend`：对方会话也出现在 Claude Code 内置的会话列表里，所以 `peers` 会让模型用 Claude Code 内置的会话工具发送这条消息，而不是 `send_message`。换成它的 Agent 地址，例如唯一地址，`peers` 会让模型用 `send_message` 发送；两种方式都能把消息送到对方会话。Codex 会话和 opencode 会话都不在这个列表里，所以要用它的 Agent 地址发送，模型会调用 `send_message`。

通过 peers 到达的消息把发送方字段写在信封的 `from-name` 属性里，不带 `from` 属性：发送方的显示地址、`#` 和发送方 Broker 的 12 位指纹前缀，例如 `nv@hashdata#6e604bee53a1`。接收方会话用 `send_message` 逐字照抄这个字段回复。空闲的接收会话无需用户输入就会开始处理。信任规则按发送方字段指定发送方；如何在发送方会话启动前取得这个字段并写出规则，见[在会话启动前确定发送方字段]({{< relref "concepts/messages.md" >}}#在会话启动前确定发送方字段)与[怎样让一个会话在另一个会话启动前信任它]({{< relref "faq.md" >}}#怎样让一个会话在另一个会话启动前信任它)。

## 在两台主机之间互发消息

两台主机中至少有一台能连到另一台上的 17443 端口，除非两台都能连到同一台中继（relay）。配对之前，确认两台主机上的 Broker 都在运行；直连时两台都用默认配置。这些前提针对安装为服务或在终端里运行的 Broker。

1. 在能被对方连到的那台主机上说“生成一个配对密钥。”并批准这次调用（模型会调用 `create_pairing_key`），或者在终端运行 `peers key create`。
2. 结果给出一个一次性配对密钥、它的失效时间、本机 Broker 的地址，以及一段填好密钥与本机 Broker 全部地址、可直接粘贴的连接提示词。密钥和地址分开显示，地址不属于密钥。把这段提示词经 peers 之外的途径交给另一台主机的用户，不要让 Agent 转发；原因见[安全模型]({{< relref "security.md" >}}#配对与指纹)。
3. 在另一台主机的会话里粘贴这段提示词并批准这次调用（模型会调用 `connect_broker`，地址与密钥取自提示词），或者运行提示词给出的 `peers broker connect` 命令。
4. 结果显示接受方 Broker 的别名与指纹，以及链路是否已建立。配对只连通两台 Broker；两边的会话还要在同一个 topic 里才能互相看见，例如都开在同一仓库的克隆里（`origin` 规范化后相同），或者都加入了同名 topic。看不到对方时，先检查这一点，见[谁能和谁通信](#谁能和谁通信)。

两边的会话能互相看见之后，用另一台主机的 Agent 地址说“给 `<address>` 发送 hello。”（模型会调用 `send_message`）。`list_agents` 给出的 `unique_address` 总能路由，照抄对方消息里的发送方字段也可以。要把发送方字段用于信任规则，见[在会话启动前确定发送方字段]({{< relref "concepts/messages.md" >}}#在会话启动前确定发送方字段)与[怎样让一个会话在另一个会话启动前信任它]({{< relref "faq.md" >}}#怎样让一个会话在另一个会话启动前信任它)。接收方接受了消息后，发送方会话报告成功：Claude Code 会话的 MCP 服务把消息写进它的 inbox socket，Codex 则报告已把消息排进该会话的 thread，opencode 会话的后台服务则应答已把消息加入该会话。

`create_pairing_key`、`connect_broker` 等管理工具以及对应的终端命令，要求对已安装 Broker 的配置文件有写权限。你自己的用户级 Broker 的配置文件属于你的账户；系统级 Broker 上，谁拥有这个权限见[管理组]({{< relref "guides/management-permissions.md" >}}#管理组)。

用密钥调用 `connect_broker`，或运行 `peers broker connect <address> --key <key>` 配对的一方是拨号方，网络中断后由它重新建立链路，最多持续 `link.redial_for`（默认 10 分钟）；接受方在断开后不重拨。重启的 Broker 不论是哪一方，都会主动拨号对端。密钥过期、配对因过于频繁被拒、两台 Broker 的链路协议版本不同、展示的地址连不上、对端列为 `stopped` 等情形见[两台主机配对]({{< relref "guides/pair-hosts.md" >}})。

### 不安装服务

会话也可以在自己的 MCP 服务进程里运行一个嵌入式 Broker，主机上不用安装任何东西。它不监听任何 TCP 地址，可向直接地址或中继地址发起配对，只经中继注册接受配对。[运行嵌入式 Broker]({{< relref "guides/embedded-broker.md" >}})介绍怎样选择它、怎样经中继配对。
