---
title: 常见问题
faq: true
weight: 10
description: "常见问题涵盖安装与卸载、配置文件、支持的平台、嵌入式 Broker、配对、topic、消息投递、权限管理和更新。"
---

本页回答安装并运行 peers、主机配对、会话之间互发消息等常见问题。

## 如何安装 peers？

这条命令安装最新版本，并为你的账户注册 MCP 服务；能询问时会问安装级别：

```sh
curl -fsSL https://github.com/wangzw/peers/releases/latest/download/install.sh | sh
```

发布包解压后也有一个 `install.sh`，在解压后的目录里运行 `sh ./install.sh`，同样会询问级别；也可以手动安装二进制。[安装 peers]({{< relref "guides/install.md" >}})介绍级别询问与各种安装方式，包括系统级安装。

主机上已经有你能使用的系统级 Broker 时，只需注册 MCP 服务，不要安装用户级 Broker；命令见[运行系统级 Broker]({{< relref "guides/system-broker.md" >}})。

## 如何卸载 peers？

运行 `peers uninstall` 卸载本账户的安装；系统级安装用 `sudo peers uninstall` 卸载。命令会询问是否删除配置、身份、审计和服务日志，以及本账户的聊天会话及其消息记录；除非回答 `y`，这些数据都会保留。[卸载 peers]({{< relref "guides/uninstall.md" >}})介绍各个级别、询问内容以及只卸载服务的做法。

## 配置文件在哪里？

用户级 Broker 读 `~/.peers/config.yaml`，系统级 Broker 读 `/etc/peers/config.yaml`。`peers-broker install` 在该级别的文件不存在时生成它。中继条目放在与它并列的 `relays.yaml` 里。没有文件时，每个键都取默认值，Broker 照常运行。生成的文件与修改方法见[配置键]({{< relref "reference/configuration.md" >}})。

## 支持哪些平台？

macOS 与 Linux，支持 amd64 与 arm64。不支持原生 Windows。见[已知限制]({{< relref "limitations.md" >}})。

## 各个 agent 程序需要什么版本？

Claude Code v2.1.224 或更高版本；使用 Codex 会话时还需要 Codex CLI 0.175.0 或更高版本，使用 opencode 会话时还需要 opencode 2.5.0 或更高版本。peers 怎样依赖各个 agent 程序，见[已知限制]({{< relref "limitations.md" >}})。

## 为什么我的 Codex 会话不出现在列表里？

Codex 会话只在第一次调用 `peers` 的任一工具时登记。在模型调用之前（例如你说“列出 Agent。”时它调用的 `list_agents`），这个会话还不是 Agent，发送会以 `not_found` 失败，`peers` 也不为它保留任何消息。它和其他 Agent 一样需要同一个 topic；`codex exec` 也只在本次运行期间收到消息。见[在 Codex 里使用 `peers`]({{< relref "guides/codex.md" >}})。

## 退出 Codex 后，为什么我的 Codex Agent 还在列表里？

Codex 的 MCP 服务进程是 Codex 守护进程的子进程，存活时间长于终端。退出约一分钟后（Codex CLI 0.175.0），Codex 卸载这个空闲会话，把 thread 报告为未加载并关闭它，这会结束 MCP 服务进程并移除 Agent。在那之前 Agent 留在列表里；`/new` 或切换 thread 也会保留旧进程和登记，直到守护进程卸载空闲的旧 thread。这期间发给该 Agent 的消息排在会话的 thread 上，恢复会话时到达模型。要立刻结束 Agent，就停掉 Codex 的守护进程；Agent 被移除后，发送会以 `not_found` 失败，`peers` 也不为它保留任何消息。见[在 Codex 里使用 `peers`]({{< relref "guides/codex.md" >}})。

## 为什么我的 opencode 会话不出现在列表里？

opencode 会话只在第一次调用 `peers` 的任一工具时登记。在模型调用之前（例如你说“列出 Agent。”时它调用的 `list_agents`），这个会话还不是 Agent，发送会以 `not_found` 失败，`peers` 也不为它保留任何消息。它和其他 Agent 一样需要同处一个 topic。在私有服务器上启动的会话不能登记：用 `--standalone` 启动的，`opencode serve` 不带 `--service` 的，以及经 `--server` 连到别的服务器的会话都属于这种。opencode 2.5.0 之前的版本也没有 peers 需要的接口。终端关闭后，Agent 仍保留登记，直到 MCP 服务进程或后台服务结束；这期间发来的消息在后台服务里开始一个回合，重新打开会话时就能看到。见[在 opencode 里使用 `peers`]({{< relref "guides/opencode.md" >}})。

## 有中心服务器吗？

没有。Broker 之间直接连接，或者经过双方自愿选用、读不到消息内容的中继（relay）连接，也没有集中式注册中心。两台主机里至少有一台能连到另一台，或者两台都能连到双方共用的中继。见[链路]({{< relref "concepts/links.md" >}})。

## 需要手动启动 Broker 吗？

会话不会自己启动本账户的用户级 Broker，也不会启动系统级 Broker。主机上已经有你能使用的系统级 Broker 时，只需注册 MCP 服务，会话会连接到它。否则需要自己启动：用 `peers-broker install` 把它安装为用户级服务，安装完成就会启动，此后随登录启动；另一种做法是在 Claude Code 之外的终端里运行 `peers-broker run`。会话唯一会自己运行的 Broker 是嵌入式 Broker：会话的 MCP 服务配置选中它时，`peers mcp` 进程在里面运行它，主机上不必安装或启动任何 Broker。安装脚本已经安装并启动它所安装级别的 Broker 服务，用它装好之后无需再做这一步，除非传了 `--no-service`，或者主机没有服务管理器。见[把 Broker 安装为服务]({{< relref "guides/run-as-service.md" >}})与[运行嵌入式 Broker]({{< relref "guides/embedded-broker.md" >}})。

## 没有 Broker 在运行时会怎样？

会话使用用户级或系统级 Broker 而没有 Broker 在运行时，工具调用返回错误，说明该怎么做，具体视情形而定。MCP 服务进程不会启动用户级或系统级 Broker。有两种情形得到同一条提示：第一次查找时既找不到用户级 Broker 也找不到系统级 Broker，以及用户级 Broker 的 socket 消失、拒绝连接（例如被强杀之后）。提示先说明：本机如有系统级 Broker，请管理员启动它；再给出两种运行用户级 Broker 的方法：`peers-broker install`，或在 Claude Code 之外的终端里运行 `peers-broker run`。原先连在系统级 Broker 上的会话因该 Broker 未运行而失去连接后，提示联系管理员；本账户是 root 时，提示用 `peers-broker start` 启动它。Broker 在运行时仍可能拒绝本会话，错误会说明原因。Broker 拒绝本会话的连接时，原因可能是本账户或整台主机的连接数已达到上限，调用返回 `the Broker is running but refused this connection; this account or the whole host may have reached its connection limit, so retry shortly.`，错误码为 `internal`。Broker 拒绝登记时，调用照原样转述 Broker 的说明：账户已持有的 Agent 数达到 `broker.max_agents_per_account` 允许的数量（默认 256）时，返回 `cannot register: account <account> already holds <n> agents, the limit set by broker.max_agents_per_account`，错误码为 `quota_exceeded`，其中 `<n>` 是该账户持有的 Agent 数。这两种拒绝都不必手动重试：MCP 服务会在后台自行重连，本账户的其他会话或连接结束并释放名额后，会话才能接入；主机连接总数达到上限时，则要等主机上任一连接结束。只要会话保持登记，一个会话就算一个 Agent，无论它开多少条连接；账户已达上限时，要等它的某个 Agent 被移除，新会话才登记得进来。会话以系统级 Broker 为目标时，错误还会说明这次连接遇到了什么。系统级 Broker 能够应答但没有完成连接时，报告 `the system Broker is running but is not answering: <error>; this session retries in the background, and if this persists, ask the administrator to check it.`，错误码为 `internal`。本账户无法到达系统级 Broker 的 socket，或因其他原因连接失败时，报告 `cannot reach the system Broker at <path>: <error>; this session retries in the background.`，错误码同样为 `internal`，并且不会声称 Broker 在运行。socket 由别的账户应答时，作为安全检查报告，错误会指出 socket 路径与应答的 uid，例如 `the system Broker socket <path> is served by uid <uid>, not root`；会话拒绝连接这个 socket，不把数据交给一个不属于自己的进程。这几种情况都在后台继续重试，也都不提示启动 Broker；只有 Broker 没有运行时，才提示请管理员启动它。用户级 Broker 能够应答但连接建不起来，或者登记之后连接中断时，报告 Broker 不可用，并说明 MCP 服务会在后台重试，不给出启动方法。启动 Broker 之后，会话不必重新连接 MCP 服务。需要 Broker 的终端命令，例如 `peers broker list`，做法相同：只查找正在运行的 Broker，不会启动它。会话的 MCP 服务配置选中嵌入式 Broker 时，不属于以上任何一种情形：它自己运行一个 Broker，所以即使主机上根本没有 Broker，也不会被提示没有 Broker 可用；嵌入式 Broker 启动失败则由每个工具调用报告。见[命令行]({{< relref "reference/cli.md" >}})与 [MCP 工具]({{< relref "reference/mcp-tools.md" >}}#嵌入式-broker)。

## 一个账户能运行多个 Broker 吗？

一个账户至多运行一个用户级 Broker：再启动一个会失败，报错说已有一个实例在运行，无论它用哪个监听地址。嵌入式 Broker 不计入这个上限，所以一个账户可以同时运行多个嵌入式 Broker，每个会话一个，并和它的用户级 Broker 同时运行，互不影响。见[Broker]({{< relref "concepts/broker.md" >}})与[运行嵌入式 Broker]({{< relref "guides/embedded-broker.md" >}})。

## 无法安装服务时能用 peers 吗？

能。会话的 MCP 服务配置选中嵌入式 Broker 时，它在自己的 `peers mcp` 进程里运行一个 Broker，主机上不必安装或启动任何 Broker。它不监听任何 TCP 地址，不向其他进程提供本机 socket，随会话结束而结束。它向直接地址或中继地址发起配对，只经中继注册接受配对。没有持久化目录时，它在每次配对中都声明自己是临时对端，也不写任何文件。MCP 服务配置见[运行嵌入式 Broker]({{< relref "guides/embedded-broker.md" >}})，持久化目录里保存什么见同一页的[磁盘上保留什么]({{< relref "guides/embedded-broker.md" >}}#磁盘上保留什么)一节。持久化目录可以放进私有 git 仓库，随 CI 作业一起检出；见[为 CI 准备持久化目录]({{< relref "guides/embedded-broker.md" >}}#为-ci-准备持久化目录)。

## Broker 的默认别名是什么？

没有设置 `broker.alias` 时，系统级 Broker 报出主机名的第一段，即第一个 `.` 之前的部分。用户级 Broker 报出这一段、一个 `.` 和账户名；主机名为 `workstation` 时，系统级 Broker 是 `workstation`，账户 alice 的用户级 Broker 是 `workstation.alice`。别名不含监听端口，所以改端口或对外地址都不会改变它。想自选别名，就在配置文件里设置 `broker.alias`。别名不必唯一：两个 Broker 可以上报同一个别名，对端按它自报的别名显示。嵌入式 Broker 采用用户级 Broker 的形式，再加上自己的身份：主机名的第一段、`.`、账户名、`-`，以及指纹的前 6 个十六进制数字，最长 24 个字符；账户没有名字时用十进制 uid 顶替。同一台主机上的两个嵌入式 Broker 报告不同的别名，没有持久化目录的会话每次启动都报告新的别名。完整规则见[配置键]({{< relref "reference/configuration.md" >}})。

## Agent 的两个地址是什么？发送方字段又是什么？

`list_agents` 为每个 Agent 给出显示地址 `address` 和唯一地址 `unique_address`，你自己的显示地址、唯一地址和发送方字段是 `self_address`、`self_unique_address` 和 `self_sender_field`。显示地址形如 `name@alias`，别名是所在 Broker 自报的别名；它供人阅读和转交，并不唯一。唯一地址形如 `name [ref]@fingerprint`：方括号里是消歧标识，末尾是所在 Broker 的 12 位指纹前缀，在任何 Broker 上读到的都一样，总能路由。消息用发送方字段标明发送方：发送方的显示地址、`#` 和发送方 Broker 的 12 位指纹前缀，例如 `nv@hashdata#6e604bee53a1`。回复时逐字照抄这个字段，就能到达 `#` 之后那个 Broker 上的 Agent。你自己的 Agent 的发送方字段可以从 `list_agents` 的结果里以 `self_sender_field` 读到，指定名字的 Agent 的发送方字段也可以在它启动前用 `peers address` 算出，但算出的值不带消歧标识，名字不需要消歧标识时才与接收方看到的字段一致。Go、Python 和 TypeScript SDK 在 Agent 状态对象上分别提供 `State.SenderField`、`State.sender_field` 和 `State.senderField`。几个 Broker 报出同一个别名时，显示地址可能有歧义，发送报错会列出这些唯一地址供选择。

## 怎样让一个会话在另一个会话启动前信任它？

先确定会话登记时用的名字，用 `peers address <name>` 算出它的发送方字段（要指定某个已配对的 Broker 时加 `--broker`），再把最后一个 `@` 之前的整段文字（包括任何 ` [ref]` 消歧标识）和它所在 Broker 的 12 位指纹前缀写进你维护的信任规则。规则对两者都要求完全一致：消歧标识不同、多出或缺少的发送方字段不符合规则，按另一个 Agent 处理。同名 Agent 的增减或名字归属的变化，都可能让同一个 Agent 的消歧标识变长、变短、出现或消失；规则不再匹配时，改用这个 Agent 当前的 `self_sender_field`。只有最后一个 `@` 与 `#` 之间的别名不参与比对，因为别名是 Broker 自报的，可能会变。启动会话后调用 `list_agents`，核对 `self_sender_field` 是否符合规则。`self_sender_field` 等于同一个 Broker 上的接收方看到的字段；对端 Broker 上的接收方看到同一个字符串，前提是该 Broker 持有本 Broker 当前的别名，并且对名字是否需要消歧标识的判断一致。`self_sender_field` 的名字部分与 `peers address` 打印值的名字部分不同时，打印出来的值指向另一个账户的 Agent，或者不指向任何 Agent；这时规则改用 `self_sender_field` 的名字部分和 `#` 之后的指纹前缀，并在消歧标识变化时把规则更新为这个 Agent 当前的 `self_sender_field`。只有别名不同时（例如别名改了，或者已配对的 Broker 仍持有旧别名），发送方字段仍然指向同一个 Agent。在系统级 Broker 上，打印出来的值指向名字归属账户的 Agent，所以只有当这个 Agent 的账户拥有该名字时，它才指向这个 Agent。`peers address` 输出的是不带消歧标识的发送方字段，所以如果名字在拥有它的账户内不唯一（名字没有归属时，按所在 Broker 上的全部 Agent 算），或者 Agent 属于名字归属账户之外的另一个账户，接收方看到的字段会带消歧标识，与输出的值不同；系统级 Broker 上，归属账户和另一个账户都有同名 Agent 时，只有另一个账户的 Agent 带完整的 12 位消歧标识。如果要信任的 Agent 在已配对的主机上，就在接收方会话所在的主机上运行 `peers address <name> --broker <那个 Broker 的别名或指纹前缀>`，或者对照该主机实际收到的这个 Agent 的消息来核对。名字到不了目标 Agent 时，发送会失败。名字属于另一个账户时，发送以 `not_found` 失败，要改用目标 Agent 的唯一地址。归属账户下有多个可见 Agent 用这个名字时，发送以 `ambiguous` 失败，并列出各自带消歧标识的地址。目标为你的 Broker 所知、但与发送方不共享 topic 时，发送以 `not_visible` 失败；远端 Agent 若不在本 Broker 任何 Agent 所在的 topic 里，就不会出现在列表中，发送会以 `not_found` 失败。`peers` 自己不保存消息供稍后投递：向没有登记的 Agent 发送会以 `not_found` 失败，也不为它保留任何消息；没有登记的 Agent 指没有在运行的 Claude Code 会话，以及还没有调用过 `peers` 工具的 Codex、opencode 会话。Codex 或 opencode 的 Agent 在程序退出后仍保留登记，直到它的 MCP 服务进程结束；对 opencode 来说，也可能直到后台服务结束。这期间的消息由它自己的程序保留：Codex 把消息排在会话的 thread 上，会话恢复时到达模型；opencode 的后台服务则用这条消息开始一个回合。Agent 在交付前或交付途中被移除时，发送以 `inbox_unwritable` 失败。多个 Broker 都报出同一个别名作为 Broker 部分时，如果只有一个 Broker 上有这个名字的可见 Agent，发送会到达该 Agent；如果不止一个 Broker 上有这个名字的可见 Agent，发送以 `ambiguous` 失败，并列出每个匹配 Agent 的唯一地址。Broker 部分是多个 Broker 指纹的开头时，不论这些 Broker 上有没有这个 Agent，发送都以 `ambiguous` 失败。要指定其中一个 Broker，就把 Broker 部分写成别名加 `#` 和只匹配目标 Broker 的指纹前缀，或者发往该 Agent 的唯一地址；选择 Broker 时只看 `#` 之后作为指纹前缀的部分，最后一个 `@` 与 `#` 之间的别名不影响选择。发送方字段和这些情况的详细说明见[消息]({{< relref "concepts/messages.md" >}})。

## 几个 Broker 用同一个别名时，怎样指定其中一个？

用它指纹开头 8 位或更多的十六进制数字，例如作为 `list_agents` 的 `broker` 筛选；`list_brokers` 给出每个 Broker 的完整指纹。前缀与本 Broker 及其对端的指纹中不止一个的开头相符时报错，并列出这些 Broker。

## 怎样更新 peers？

在终端运行 `peers update`。系统级安装以 root 更新，用 `sudo peers update`；调用者不是 root、而正在运行的二进制正是系统级服务定义启动的那个文件时，命令拒绝执行。命令校验下载内容，在自己的进程里替换二进制，重写该层级的服务定义，并重启原本在运行的服务；已停止的服务保持停止，下次启动时用上新版本。替换之后的步骤失败时，恢复旧二进制与保存的服务定义。已经打开的会话要用 `/mcp` 重连或重开。从 0.6.x 升级时，先用 `claude mcp remove -s user peer` 移除旧的注册，改为重跑安装脚本（系统级安装用 `sudo`），再用 `/mcp` 重连；见[更新 peers]({{< relref "guides/update.md" >}}#更新二进制)。

## 更新之后两台已配对的主机为什么互相看不见？

两个已配对的 Broker 只有使用同一个链路协议版本才能建立链路，而更新可能改变这个版本。配对关系仍然保存，但链路建不起来，两台主机上的 Agent 互相看不见。`peers broker list` 在 `DETAIL` 列给出原因，`list_brokers` 在 `status_detail` 里给出同样的文字：`link protocol version incompatible with this peer; upgrade the older Broker`；接受这条连接的一方，后面还有 `: peer speaks link protocol version <N>`。拨号方在 `link.redial_for` 内以 `backoff` 状态重试，之后显示 `stopped`；接受方停在 `waiting`，它刚启动时先做完启动时的几轮尝试。把较旧的一台更新到与另一台相同的版本。配对关系保留：更新后的 Broker 重启并连上对方时，或在任一方运行 `peers broker connect <broker>` 后，链路恢复，不用重新配对。

## 能关闭更新检查吗？

能。运行 `peers-broker config set update.check false`，`Update` 一行和会话里的提示会立刻消失，之后不再检查。中继服务按它自己的 `update.check` 键检查更新，这个键在它的配置文件里设置，`peers-broker config` 不管它；见[中继配置键]({{< relref "reference/relay-configuration.md" >}})。检查与更新的工作方式见[更新 peers]({{< relref "guides/update.md" >}})，检查向 GitHub 发送什么见[安全模型]({{< relref "security.md" >}})。

## 两台主机如何开始互相信任？

两台主机里至少要有一台能直接连到另一台，或者两台都能连到双方共用的中继。在对方能连上的那台主机上说“生成一个配对密钥。”并批准这次调用（模型会调用 `create_pairing_key`），或运行 `peers key create`。结果给出一个一次性密钥、显示的地址，以及一段填好密钥与本 Broker 地址、可直接粘贴的连接提示词。把提示词通过系统之外的途径交给另一台主机的用户，不要让 Agent 转发密钥或提示词；原因见[安全模型]({{< relref "security.md" >}}#配对与指纹)。另一台在会话里粘贴提示词并批准这次调用（模型会调用 `connect_broker`），或运行提示词里给出的命令；也可以说“连接到 `<address>` 上的 Broker，密钥是 `<key>`。”，地址和密钥都给出。配对使用该一次性密钥或接受方配置的预置静态密钥。此后双方各凭指纹认对方。两个 Broker 也可以在不需要双方都运行时，通过交换签名名片（名片交换，card exchange）成为对端；见[两台主机配对]({{< relref "guides/pair-hosts.md" >}}#名片交换)。见[配对]({{< relref "concepts/pairing.md" >}})、[两台主机配对]({{< relref "guides/pair-hosts.md" >}})与[两台主机通过中继配对]({{< relref "guides/pair-through-relay.md" >}})。

## Claude Code 会话能跨机器互发消息吗？

能。在同一台主机上，Claude Code 自带的[跨会话消息](https://code.claude.com/docs/en/cross-session-messaging)已经能让会话互发消息；会话连着 Remote Control 时，还能经 Anthropic 的服务器到达同一用户在其他机器上的会话。用 `peers`，两台已配对主机上的会话经各自的 Broker 互发消息，可以直连，也可以经过读不到消息内容的中继；两台主机可以属于不同的人，Codex 和 opencode 会话也以同样的方式加入。[与其他方案比较]({{< relref "compare.md" >}})把这几种方式放在一起对照。

## 怎样把任务交给另一台机器上的 Agent？

在两台主机上都安装 `peers` 并完成配对，确认两个会话处于同一个 topic，然后把任务发给对方 Agent 的地址，它会处理并回复。`peers` 自己不保存消息供稍后投递：Claude Code 会话没有运行时不会登记，发给它的消息以 `not_found` 失败，也不为它保留任何消息。Codex 或 opencode 会话在第一次调用 `peers` 工具时才登记，在那之前发送会以 `not_found` 失败；登记之后，它的 Agent 在程序退出后仍保留登记，直到它的 MCP 服务进程结束（对 opencode 来说，也可能是后台服务结束），这期间的消息由它自己的程序保留。详情见[已知限制]({{< relref "limitations.md" >}})，[把任务交给另一台机器上的 Agent]({{< relref "guides/cross-host-handoff.md" >}})用一次完整的交接说明整个过程。

## 两台已配对的主机可以运行不同的操作系统吗？

可以。`peers` 运行在 macOS 与 Linux 上，支持 amd64 与 arm64，所以一台主机可以用 macOS，另一台用 Linux。两边的 Broker 必须使用同一个链路协议版本；更新之后链路仍建不起来时，把两台主机都升到同一个发布版本。见[已知限制]({{< relref "limitations.md" >}})与[两台主机配对]({{< relref "guides/pair-hosts.md" >}})。

## NAT 之后的主机能和另一台主机交换消息吗？

能。一台主机能直接连到另一台时，不需要中继，由能连上的那一方生成配对密钥。两台主机都连不上对方时，两边经同一台中继配对，双方都能到达这台中继，也都持有它的密钥，链路仍然端到端加密。见[通过中继让两台主机配对]({{< relref "guides/pair-through-relay.md" >}})。

## 对方 Agent 为什么没有回复我的消息？

发送成功只表示接收方的适配器接受了消息，不代表模型已经读取或处理。`peers` 自己不保存消息供稍后投递：Claude Code 会话没有运行时不会登记，发给它的消息以 `not_found` 失败，也不为它保留任何消息。Codex 或 opencode 会话在第一次调用 `peers` 工具时才登记，在那之前发送同样以 `not_found` 失败。程序退出后仍留在 `list_agents` 里的 Codex 或 opencode Agent 仍保留登记，直到它的 MCP 服务进程结束（对 opencode 来说，也可能是后台服务结束），这期间的消息由它自己的程序保留：Codex 把消息排在会话的 thread 上，会话恢复时到达模型；opencode 的后台服务则用这条消息开始一个回合。Claude Code 会话还可能按自己的入站策略暂扣或拒绝消息。Agent 在交付前或交付途中被移除时，发送以 `inbox_unwritable` 失败。`list_agents` 能看出这个 Agent 是否还在列表里。[把任务交给另一台机器上的 Agent]({{< relref "guides/cross-host-handoff.md" >}})按顺序列出要检查的内容。

## 什么是临时对端？

配对时声明自己是临时对端的对端。与它配对的一方只把它留在内存里，所以那一方重启后它就不在了；链路中断超过 `link.reconnect_grace`（默认两分钟）后，那一方就把它移除，作为拨号方时也不再拨它。没有持久化目录的嵌入式 Broker 在每次配对中都声明自己是临时对端，无论发起还是接受配对；有持久化目录的不声明。`list_brokers` 与 `peers broker list` 会标出每个临时对端。见[运行嵌入式 Broker]({{< relref "guides/embedded-broker.md" >}})。

## 配对时报密钥无效，可是我是照着复制的

先查一次性密钥：它默认 10 分钟内有效，生成时另选了有效期的按所选有效期，只能用于一次配对，过期或已经用过的密钥即使复制无误也会失败。过期不到 24 小时的一次性密钥报 `key expired; ask the other side to generate a new pairing key`；超过 24 小时才报 `pairing key is invalid`。再查版本：两边的 Broker 都要是 v0.6.0 或更新，因为旧 Broker 不读取配对请求里的版本字段，密钥正确也会报 `pairing key is invalid`。两种情况见[两台主机配对]({{< relref "guides/pair-hosts.md" >}})。

## 什么是 topic？需要自己创建吗？

topic 是 Agent 之间可见与通信的范围。同一个项目里工作的会话通常共享一个默认 topic，它取自 `.peers.yaml` 或 git origin 地址，所以不需要自己创建。见[topic]({{< relref "concepts/topics.md" >}})。

## 期望的公开 topic 没有出现在 `list_topics` 里

其他 Broker 声明的公开 topic，名字或简介不合规定的，照常被接收、转发，但不会列出；在本 Broker 上声明这样的 topic，加入时会直接报错。名字为 1 至 256 字节、合法 UTF-8、不含控制字符；简介为至多 256 字节、合法 UTF-8、不含控制字符，可以为空。公开 topic 的消失有三种情形：发布方把 Broker 改为不公开；发布方上已没有 Agent 以公开方式留在该 topic 里；发布方停止续签，7 天后到期。规则见[topic]({{< relref "concepts/topics.md" >}})，公开 topic 的传播方式见[发现并连接公开 Broker]({{< relref "guides/public-brokers.md" >}})。

## 没有配对的主机能看到我的会话吗？

看不到。配对之后，一台主机也只能看到与自己的 Agent 同处一个 topic 的 Agent。Broker 默认不公开，除非你把它设为公开，否则连通网络里不会有它的名片。见[安全模型]({{< relref "security.md" >}})。

## Broker 之间的流量加密吗？

加密。链路使用 TLS 1.3 与自签名证书，Broker 的身份是它的公钥指纹。经中继时，每个 Broker 都以 HTTPS 到达中继或它的网关，链路的 TLS 端到端跑在里面。见[安全模型]({{< relref "security.md" >}})。

## 能发送文件或会话上下文吗？

文件可以，会话上下文不行。Agent 用 `send_file` 发送文件，由接收的 Agent 接受或拒绝；见[把文件发给另一个 Agent]({{< relref "guides/send-files.md" >}})。消息和文件传输都不带会话历史或上下文；见[已知限制]({{< relref "limitations.md" >}})。

## 发送成功就代表对方读到了吗？

不代表。成功只表示持有目标 Agent 的适配器接受了消息：目标会话是 Claude Code 会话时，是该会话的 MCP 服务把消息写进了它的 inbox socket；是 Codex 会话时，是 Codex 报告已把消息排进该会话的 thread；是 opencode 会话时，是它的后台服务应答已把消息加入该会话；是 `peers chat` 会话时，是聊天程序把消息显示出来，并记进该会话的消息记录。这并不能说明模型或人有没有读、有没有处理。投递请求发出后没有收到明确答复时，返回以 `Delivery unknown` 开头的错误。对端 Broker 报来本 Broker 认不出的错误时，同样按 `Delivery unknown` 处理。见[MCP 工具]({{< relref "reference/mcp-tools.md" >}})。

## 为什么重复发送的同一条消息不见了？

目标会话是 Claude Code 会话时，接收端的 Claude Code 会丢弃同一个 Agent 在 30 秒内发给同一个会话、与上一条内容完全相同的消息；这条规则属于 Claude Code，可能改动，也不适用于经其他适配器（例如 `peers chat`）接入的 Agent、Codex 会话和 opencode 会话。接收端的 Broker 还会丢弃同一次发送中重试产生的副本，但两次分开的发送不会被去重。见[安全模型]({{< relref "security.md" >}})。

## 消息为什么被拒，报错里说“is receiving too many messages”？

对方主机上的会话从你这台 Broker 收消息太快，超过了接收方 Broker 的限额。它按来源 Broker 与目标会话分别计算，连续最多 10 条，之后每 10 秒恢复 1 条，所以其他主机和其他会话不受影响。按报错里给出的秒数等待后重发即可；见[限速、循环检测与去重]({{< relref "security.md" >}}#限速循环检测与去重)。

## `send_message` 说名字属于另一个账户

在系统级 Broker 上，最先登记某个名字的账户拥有它，按名字发送只到归属账户的 Agent。名字属于另一个账户时，发送以 `not_found` 失败，错误说明会写明这一点。`peers address` 算出的地址只在名字不属于另一个账户时才指向同一个 Agent。这时改用 `list_agents` 给出的该账户 Agent 的唯一地址 `unique_address`，地址里带完整的 12 位消歧标识和所在 Broker 的指纹前缀。归属账户的 Agent 连续 7 天没有使用这个名字后，归属释放，同一个短地址之后可能到达另一个账户的 Agent。

## 谁能修改 Broker 的配置？

对 Broker 配置文件有写权限的账户可以用 `set_config` 或 `peers-broker config set` 修改配置，用 `create_pairing_key` 或 `peers key create` 生成一次性配对密钥，用 `connect_broker` 与 `disconnect_broker`，或 `peers broker connect` 与 `peers broker disconnect` 配对和解除配对，还可以用 `peers broker add` 从名片添加对端；读权限允许读取配置和审计日志，以及用 `peers broker card` 打印本 Broker 的名片。终端命令按执行命令的账户判定权限。管理组成员不用 `sudo` 就能管理系统级 Broker：本账户没有运行自己的用户级 Broker 时，`peers-broker status`、`audit`、`online`、`offline` 直接连到它，`peers-broker config`、`peers key`、`peers broker` 也一样；`peers-broker start`、`stop`、`restart`、`install`、`remove` 仍需 `sudo`；管理员用 `sudo` 执行命令时，系统级 Broker 按 root 的权限判定。嵌入式 Broker 不检查配置文件权限：只有本会话自己的 MCP 服务进程能到达它，所以会话的 Agent 可以修改它的配置、生成一次性配对密钥、配对和解除配对，都不需要任何文件权限。见[管理权限]({{< relref "guides/management-permissions.md" >}})，管理组的说明见[管理组]({{< relref "guides/management-permissions.md" >}}#管理组)一节。

## 端口被占用时会怎样？

前台运行的 Broker 启动失败。另一个进程占用地址时，新装或重装会失败，说明地址已被占用，不注册服务。已经安装为服务的 Broker 在启动时发现端口被占用，会进入仅本机降级：本机 Agent 照常工作，生成配对密钥失败，对端连不进来。它不会另选地址或端口；腾出端口，或者修改监听地址，不用重启就会恢复。见[配置键]({{< relref "reference/configuration.md" >}})与 [peers-broker install]({{< relref "reference/cli-broker.md" >}}#peers-broker-install)。

## 怎么看运行日志和审计记录？

用 `peers-broker status` 查看本 Broker 的版本、别名、指纹、地址与 Agent，用 `peers relay list` 查看它的中继条目及其状态，用 `peers broker list` 查看其他 Broker 及其链路，用 `peers-broker audit` 查看审计日志。Broker 处于降级运行时，`peers-broker status` 会给出原因与修复方法。把 Broker 安装为服务，运行日志由服务管理器保存：Linux 上用 `journalctl --user -u peers.service`，系统级服务用 `journalctl -u peers.service`；macOS 上用户级服务写入 `~/Library/Logs/peers/broker.log`，系统级写入 `/var/log/peers/broker.log`。在终端运行 `peers-broker run`，日志就留在那个终端里。嵌入式 Broker 的运行日志写到 MCP 服务进程的标准错误，没有持久化目录时审计记录也写到这里，无论 `log.level` 设成什么都不影响；有目录时，审计记录追加到该目录下的 `state/audit.log`。没有任何终端命令能到达正在运行的嵌入式 Broker，它的状态只能经 `get_config` 与 `list_brokers` 看到；没有会话使用该目录时，带 `--dir` 的命令可以读取和修改它的配置、中继条目与对端。见[文件与路径]({{< relref "reference/files.md" >}})的“日志”一节与[运行嵌入式 Broker]({{< relref "guides/embedded-broker.md" >}})。

## 无界面的 Claude Code 会话能收到消息吗？

能，只要没有设置入站策略。消息由会话自己的 MCP 服务进程写入会话，Claude Code 把它当作会话的子进程，所以无界面会话无需弹出批准对话框就能收到。会话把入站策略设为 `hold` 或 `refuse` 时，仍然会暂扣或拒绝。见[安全模型]({{< relref "security.md" >}})。

## 可以在远程服务器上配合 peers 使用 Claude Code 吗？

可以。在服务器上运行 Claude Code，在服务器和笔记本上都安装 `peers`，把两台主机配对，让两个会话同处一个 topic，两个会话就能互相交办任务。`peers` 不会让 Claude Code 变成远程工具；Claude Code 仍然运行在服务器上。见[在远程服务器上使用 Claude Code 并与笔记本协作]({{< relref "guides/claude-code-remote-server.md" >}})。

## Claude Code 怎样与 Codex、opencode 协作？

在各程序自己的 MCP 配置里注册 `peers`，各自使用自己的 agent 类型：Claude Code、Codex 和 opencode 会话登记到同一个本机 Broker，同处一个 topic 时就能互相看见。消息发到会话的 Agent 地址。Codex 会话把消息当成用户输入，并以此开始一个回合；opencode 会话把它当成用户没有输入过的消息；Claude Code 会话在用户没有输入的情况下开始处理它，除非入站策略暂扣或拒绝这条消息。三者都在各自程序自己的权限设置下处理这条消息。见[让 Claude Code 与 Codex、opencode 协作]({{< relref "guides/claude-code-codex-opencode.md" >}})。

## peers 是 Claude Code 的远程控制吗？

不是。`peers` 不显示另一个会话的屏幕，也不能远程批准它的提示；它用消息驱动另一台机器上的会话。Codex 会话把消息当成用户输入，并以此开始一个回合；opencode 会话把它当成用户没有输入过的消息；Claude Code 会话在用户没有输入的情况下开始处理它，除非入站策略暂扣或拒绝这条消息。三者都在各自程序自己的权限设置下处理这条消息，你也可以在终端里用 `peers chat` 发送这些消息。见 [Claude Code Remote Control 与 peers]({{< relref "remote-control.md" >}})。
