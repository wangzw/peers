---
title: 运行嵌入式 Broker
linkTitle: 嵌入式 Broker
weight: 19
description: "嵌入式 Broker 在一个会话的 MCP 服务进程里运行，主机上无需安装任何 Broker；它不监听任何地址，只经中继接受配对，不给持久化目录就不留下任何文件，持久化目录则可以放进私有 git 仓库供 CI 使用。"
---

嵌入式 Broker（embedded Broker）在一个会话的 MCP 服务进程里运行，只服务这个会话的 Agent。它不监听任何 TCP 地址，不向其他进程提供本机 socket，随它的 MCP 服务进程结束而结束。主机上不必安装或启动任何 Broker 服务。

Codex 会话也能这样运行；它的 MCP 服务进程可能比终端活得更久，见[在 Codex 里使用 `peers`]({{< relref "codex.md" >}})。

opencode 会话也能这样运行。opencode 的后台服务为每个工作目录启动一个 MCP 服务进程，所以 `--persist-dir` 要写在 opencode 的项目配置（`<project>/opencode.json`）里，不要写在全局配置里：否则两个目录的进程会共用一个持久化目录，第二个启动失败。注册方式见[在 opencode 里使用 `peers`]({{< relref "opencode.md" >}})。

## 何时使用

在 CI 运行器、容器、没有服务管理器的主机上，或者一次性会话里使用嵌入式 Broker：凡是没装 Broker、也没在运行 Broker，而安装或启动一个又不可能或不需要的地方都适用。选择嵌入式 Broker 的会话，在完全没有 Broker 的主机上也能工作。同一个账户下的多个会话可以各跑一个，它们与该账户的用户级 Broker 同时运行，互不影响。

## 在 MCP 服务配置里选择它

agent 程序依据会话的 MCP 服务配置启动 `peers mcp`。`--embedded-broker` 是选择嵌入式 Broker 的唯一方式。`--persist-dir` 指定持久化目录，必须是绝对路径，可以来自 agent 程序对环境变量展开后的检出路径，例如 `${PWD}/ci/peers`；每个 `--relay` 添加一个中继条目：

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

如上所示，中继 API 密钥只通过 agent 程序的环境变量展开传入，不要写进会被提交的配置文件；有持久化目录时，Broker 在 `P/relays.yaml` 里保存的是保存密钥的变量名，不是密钥本身。选项语法见 [`peers mcp`]({{< relref "/docs/reference/cli" >}}#peers-mcp)，工具在嵌入式 Broker 上的行为见 [MCP 工具]({{< relref "/docs/reference/mcp-tools" >}}#嵌入式-broker)。

## 用法错误只出现在 MCP 服务日志里

用法错误是命令行自身就能看出的误用：缺少或不支持的 `--agent-type`；未知选项或参数；没带 `--embedded-broker`（或带 `--embedded-broker=false`）却给了 `--persist-dir` 或 `--relay`；`--persist-dir` 是相对路径或重复给出；`--relay` 规格格式不对。这类错误在 MCP 握手之前就以退出码 2 结束。它的文字只写入 agent 程序的 MCP 服务日志，会话的模型只看到这个服务的工具不见了。同一条命令行每次启动都会以同样方式失败，只能在 MCP 服务配置里改正。

启动失败则不同，它取决于进程启动时看到的情况。它会出现在每次需要 Broker 的工具调用里，见[启动失败时](#启动失败时)。

## 中继地址与条目名

`--relay` 的地址是中继的 `host` 或 `host:port`。省略端口表示 443。IPv6 地址要写在方括号里，可带端口也可不带，如 `[::1]` 或 `[::1]:7443`；不写方括号的 IPv6 地址属于启动失败，报错点出该条目。不写端口的地址与同一地址加 443 端口指的是同一个中继。条目名以一个小写字母或数字开头，其后是最多 31 个小写字母、数字或连字符。最多四个条目可以设为 register。

设为 register 的条目会在中继上保持一个中继注册（relay registration），并在那里发布本 Broker 的中继地址，供其他 Broker 到达；`register` 默认为 true。`register=false` 的条目仍允许 Broker 经该中继拨号，但不注册，也不发布中继地址。

## 中继 API 密钥只来自环境变量

由 `--relay` 选项给出的条目，其密钥只从环境变量 `PEERS_RELAY_API_KEY_<NAME>` 读取，其中 `<NAME>` 是条目名的大写形式，`-` 换成 `_`：条目 `ci-relay` 读取 `PEERS_RELAY_API_KEY_CI_RELAY`。有持久化目录时，条目存进 `P/relays.yaml` 时用 `api_key_env` 写明这个变量，绝不存密钥，而且只在条目与文件现有内容不同时才写入文件。

存在持久化目录里的条目用 `api_key_env` 写明变量名，密钥从 MCP 服务进程的这个环境变量读取。要改用别的变量名，可以在没有会话使用目录时用 `peers relay change <name> --key-env <variable> --dir <P>` 设置，会话不带 `--relay` 选项时一直沿用。这些变量在启动时读取一次，随后从进程环境里删除，子进程不会继承它们。不对应任何条目的 `PEERS_RELAY_API_KEY_*` 变量会被删除，除此之外不起作用。

`relays.yaml` 里存有中继 API 密钥的目录会被会话拒绝。报错里给出 `peers relay change <name> --dir <P> --key-env <variable>`，它把密钥换成变量名；也可以用 `peers relay remove <name> --dir <P>` 删除该条目。两者都能在没有会话使用目录时运行。拒绝原文见[启动失败时](#启动失败时)。

中继 API 密钥绝不出现在命令行上，因为主机上每个账户都能在进程列表里看到命令行；报错也绝不引用密钥或中继规格里的任何值。

嵌入式 Broker 与其他 Broker 一样，经其 MCP server 进程指定的 HTTP 代理到达中继：在 MCP 配置里 server 的 `env` 中，或在启动 Claude Code 的环境里，设置 `HTTPS_PROXY`（或 `https_proxy`）与 `NO_PROXY`（或 `no_proxy`）。它在启动时读取一次，改动要重启会话才生效。[经中继连接两台主机]({{< relref "pair-through-relay.md" >}})说明这些变量及其选择规则。

## 配对

嵌入式 Broker 有三种配对方式：在会话中配对，启动时作为拨号方从环境变量配对，以及在单提示会话里为对方生成密钥接受配对。

### 从会话中

嵌入式 Broker 用 `connect_broker` 向直接地址或中继地址发起配对，并始终是这条链路的拨号方。它只经中继注册接受配对，因此在没有中继注册时 `create_pairing_key` 会失败；报错让用户经 peers 之外的途径向对方主机的用户取得密钥，再用 `connect_broker` 发起配对，并说明要让对方 Broker 到达本会话，就要让会话带一个设为 register 的中继启动。报错原文见 [MCP 工具]({{< relref "/docs/reference/mcp-tools" >}}#嵌入式-broker)。

配对密钥由两位用户在 `peers` 之外传递；任何工具、任何 Agent 之间的消息都不携带它。只发起配对的会话，可以把中继条目设为 `register=false`，因为经中继地址配对只需要该条目和它的密钥，不需要注册。要接受配对，会话就需要一个设为 register 的条目。

### 从环境变量在启动时配对

无人值守配对（headless pairing）让会话在启动时从环境变量配对：会话把对方 Broker 的地址和对方持有的一把配对密钥（一次性密钥或预置静态密钥都可以）分别写进 `PEERS_PAIR_ADDRESS` 与 `PEERS_PAIR_KEY`，经 agent 程序的环境变量展开传入，与中继 API 密钥相同。地址采用 `connect_broker` 接受的写法。服务进程读取这两个变量后立即从进程环境里删除它们。只有带 `--embedded-broker` 时才读取这两个变量。

嵌入式 Broker 启动完毕、中继客户端开始运行之后，无需工具调用，就以该地址和密钥作为拨号方配对一次，并等待链路结果。持久化目录里如果已经存着本目录用配对密钥在该地址配成的对端，就跳过这次配对；从名片添加的对端不算。因此，只要运行器保留目录，或者作业提交改动后的 `peers.json`，作业就可以一直保留这两个变量。

变量缺失或为空时不会尝试，通知会点名该变量。在配对结果已知之前发起的第一次工具调用会在工具运行前等待配对结果，最多等 `link.dial_timeout`，因此单提示会话的第一次调用也能看到结果；等待结束时仍未得到结果，该次调用的结果会说明配对仍在进行，结果则在配对结果已知且等待的这次调用结束之后，由第一个返回了工具结果且未被取消的工具调用报告，之后的调用不再等待。结果只报告一次：配对成功时给出对端的别名、指纹和链路结果；已经在该地址配对时说明密钥未被使用；未配成时给出原因；未尝试时点名缺失或为空的变量。通知绝不含密钥，配对失败也不算工具错误：Broker 继续运行，`connect_broker` 仍然可用，这一次运行中不会重试。没有持久化目录时，每次运行都会重新配对，需要对方仍然接受的新密钥或对方的预置静态密钥，对方也把它当作临时对端保留。

### 在单提示会话里接受配对

在只运行一个提示、需要接受配对的会话里，为这次运行放行 `mcp__peer__create_pairing_key`；Claude Code 用 `--allowedTools` 传入。会话需要一个设为 register 的中继条目。配对密钥和连接提示词只出现在工具结果里，所以模型会把它们显示在运行的输出里，在 CI 中就是作业日志：用较短的 `expires_in` 生成密钥，并在密钥被使用或过期之前把日志当作含有秘密的文件对待。会话必须一直运行到对方执行 `peers broker connect` 或调用 `connect_broker`，所以提示词要让模型用一个阻塞命令等待，最多等到密钥失效；等待方式见[单提示运行](#单提示运行)。对方需要为地址里的那台中继配置一个中继条目。

## 临时对端

不给持久化目录时，嵌入式 Broker 在每次配对中都声明自己是临时对端（ephemeral peer），无论它发起还是接受配对。对方只把它留在内存里，因此对方重启后它就不在了；链路中断超过 `link.reconnect_grace`（默认两分钟）后，对方就把它移除。链路中断超过这段时间时，会话还在运行，对端也已被移除，两边要用新密钥重新配对。给持久化目录时，Broker 不是临时对端，对方重启后仍保留它。`link.reconnect_grace` 的默认值见[配置键]({{< relref "/docs/reference/configuration" >}})。

## 磁盘上保留什么

不带 `--persist-dir` 时，嵌入式 Broker 不写任何文件。它的身份密钥、对端、目录记录、名字归属和配置只存在于 MCP 服务进程的内存里，每次启动都是新的身份。

给出持久化目录 P 时，P 不存在就按 0700 权限创建；Broker 把配置和数据放在 P 里，把运行时记录放在 `P/state` 里。P 里保存身份密钥与证书、`peers.json` 里的对端关系（每个对端带着它的名片或配对时携带的别名）、`config.yaml` 里的配置和 `relays.yaml` 里的中继条目，每个文件权限 0600。这些文件只有运行会话的账户能读能写。之后用 P 启动的会话拥有相同的指纹和对端，它与某个对端的链路无需新密钥即可恢复。运行这个嵌入式 Broker 的会话从不发送 P 下的文件，无论 `files.never_send` 怎么写，因为这个目录存着本 Broker 的密钥和对端表。

`P/state` 是状态目录（state directory），保存 Broker 运行期间记录的内容：从对端学到的别名与地址写在 `peers-observed.json`，名录记录写在 `directory.json`，还有 `name-owners.json`、`audit.log` 和记录持有者的 `lock`。`P/state` 缺失或为空不会丢失身份、配置、中继条目或对端：Broker 保留自己的指纹、别名、配置、中继地址、对端和角色，按 `peers.json` 在添加该对端时记录的别名显示每个对端，只在对端再次告知之前失去对端后来告知的别名与地址、名录记录、名字归属表和审计记录。

启动时，P、`P/state` 及其中的文件属于运行会话的账户而给组或其他账户任何权限时，Broker 把它们设为 `0700` 与 `0600`，每个路径写一条警告；检出的 `0755` 与 `0644` 权限就是这样修复的。P 是符号链接、不是目录、属于其他账户，或者本身就是系统级或用户级 Broker 的数据目录时，都会被拒绝。`P/state` 是符号链接、不是目录或属于其他账户时，Broker 启动时停下；把它挪开或删掉，下次启动会新建一个。

较早版本直接留在 P 里的状态文件（`directory.json`、`name-owners.json`、`audit.log` 及各代，以及原来的锁文件 `lock`）不会被读取；每次启动为每个文件写一条警告，点名该文件和 `P/state`，你可以把它们移进 `state/` 或删掉。

有持久化目录且不给 `--relay` 选项时，中继条目及其指定的变量来自 `P/relays.yaml`。每个条目用 `api_key_env` 写明保存其中继 API 密钥的环境变量，绝不存密钥。给了 `--relay` 选项，它会替换那里存的全部中继条目，并以 `api_key_env` 写明 `PEERS_RELAY_API_KEY_<NAME>` 写入 `P/relays.yaml`，只在条目与文件现有内容不同时才写入；`P/config.yaml` 里遗留的 `relays` 段会被忽略，并在会话日志里给出警告。存的条目带有 `api_key` 时启动被拒绝；在没有会话使用目录时，`peers relay change <name> --key-env <variable> --dir <P>` 把密钥换成变量名。

另一个持有者用着 P 时同样拒绝。持有者是另一个嵌入式 Broker 会话或一个 `--dir` 命令，`P/state/lock` 里的记录点明它：另一个会话持有 P 时，工具调用给出 `the persistence directory <P> is in use by the embedded Broker of MCP server process <pid>; start this session with another persistence directory or none`；一个 `--dir` 命令持有它时，给出 `the persistence directory <P> is in use by a peers command given --dir, process <pid>; start this session when it ends`；记录缺失或读不出来时，给出 `the persistence directory <P> is in use by another process; start this session with another persistence directory or none`。锁是加在目录 P 本身的 `flock`。

这个锁只管一台主机。目录被复制到另一台主机，例如经 CI 缓存，不会被发现：两个嵌入式 Broker 共用一个身份，两边同时注册的中继只保留较晚的那次注册，注册结束的那个 Broker 随即停止使用该中继。

## 为 CI 准备持久化目录

持久化目录可以放进私有 git 仓库，随 CI 作业一起检出。在任何一台主机上准备一次即可，不需要安装或运行 Broker，也不需要网络：

```sh
mkdir -p /abs/repo/ci
peers-broker init --dir /abs/repo/ci/peers --alias ci-runner
peers relay add r --address relay.example.com:7443 --register=false --dir /abs/repo/ci/peers
peers broker add '<card printed by peers broker card on B>' --role dialer --dir /abs/repo/ci/peers
peers broker card --dir /abs/repo/ci/peers    # carry this line to B
# on B: peers broker add '<that line>' --role acceptor
git -C /abs/repo add ci/peers && git -C /abs/repo commit -m "Add the CI session's peers directory"
```

这里 B 是一直运行的 Broker，R 是它的中继。`peers-broker init` 只创建目录的最后一级：目录缺失且父目录已经存在时，它以权限 `0700` 创建目录，所以示例先运行 `mkdir -p /abs/repo/ci`；父目录不存在时，命令报 `the persistence directory /abs/repo/ci/peers cannot be created: mkdir /abs/repo/ci/peers: no such file or directory`。这条命令生成目录的身份密钥与证书，把 `broker.alias` 写进 `config.yaml`，并创建 `state/`。`peers relay add` 把 R 的条目存成 `api_key_env` 写明 `PEERS_RELAY_API_KEY_R` 的形式，不存密钥。两条 `peers broker add` 通过名片交换（card exchange）让目录与 B 互为对端。提交之前，把 `state/` 加进仓库自己的忽略规则，例如在目录里的 `.gitignore` 写 `/state/`；`peers` 不写 `.gitignore`，`state/` 不能进入提交。

对目录的名片，B 上的 `peers broker add` 会打印第三行：`No address in the card is usable from this side: the card holds none; this side cannot dial ci-runner until it learns an address of ci-runner, from a card of it added here or when ci-runner dials this side.` 这是预期结果：目录的名片不含任何地址，因为它的中继条目设为不注册，而嵌入式 Broker 不在任何地方监听；目录是拨号方，会主动拨号 B。

作业用下面的 MCP 服务配置启动会话，其中 `--persist-dir` 指向检出里的这个目录，`PEERS_RELAY_API_KEY_R` 来自 CI 的秘密存储：

```json
{
  "mcpServers": {
    "peer": {
      "command": "peers",
      "args": ["mcp", "--agent-type", "claude-code", "--embedded-broker",
               "--persist-dir", "/abs/repo/ci/peers"],
      "env": { "PEERS_RELAY_API_KEY_R": "${CI_RELAY_API_KEY_R}" }
    }
  }
}
```

每次运行时，嵌入式 Broker 修复检出带来的 `0755` 与 `0644` 权限，每个路径写一条警告，创建 `state/`，无需配对密钥就经 R 连到 B；检出不会出现任何改动。之后在全新检出的目录上运行，指纹不变。在第一条链路建立之前，会话按目录添加 B 时其名片携带的别名显示 B，并在 `connect_broker`、`list_agents` 和 Agent 地址里按这个别名找到它。B 在链路上报告自己的别名之后，会话按那个别名显示 B；那个别名由 `state/` 保存，提交不会改动它。

目录是拨号方，B 是接受方。会话只在作业运行时运行，作为拨号方，它启动时建立链路；B 一直运行，不去拨号一个大多数时候不在的会话。会话经 B 在 R 上的中继地址连到 B；只要 B 在 R 上的条目设为注册，B 的名片就列出这个地址。会话在 R 上的条目不设为注册即可，它自己不需要中继注册。

这个条目不设为注册，所以会话停止重拨之后才上线的对端无法到达会话：会话在 R 上没有中继注册，对端拨号会话的中继地址时会以 `target not registered at the relay` 失败，链路要等会话调用 `connect_broker` 并把 `broker` 指定为 B 才恢复。因此，作业运行时间可能超过 `link.redial_for`（默认 10 分钟）时，应在提交前把 `link.redial_for` 提高到作业的时长，例如运行 `peers-broker config set link.redial_for <duration> --dir /abs/repo/ci/peers`，或者把条目 `r` 改为注册：`peers relay change r --register=true --dir /abs/repo/ci/peers`，这样 B 才能经 R 到达会话。

上面命令的先后顺序对持久化目录没有影响，因为目录上没有运行的 Broker。两个 Broker 都在运行时，先在接受方一侧添加名片，见[两台主机配对]({{< relref "pair-hosts.md" >}}#名片交换)。

`state/` 保存每次运行的观察记录、审计记录和持有者记录；它不提交，留在运行器上。目录把身份密钥放在仓库里，所以仓库的每个读者都能以这个 Broker 的身份行事：仓库要保持私有，只给获准以该 Broker 身份行事的人读；如果这些人不应再能这样做，就在各对端上解除该目录的配对，再用 `peers-broker init` 初始化一个新目录。同一个目录被两个作业同时使用时共用一个身份：在同一台主机上，锁会拒绝第二个会话；在不同主机上，锁管不到，两处同时使用同一中继时只保留较晚的那次注册。

## 多个 Broker 并行

同一个账户下可以同时运行多个嵌入式 Broker 和该账户的用户级 Broker，它们互不影响；结束其中一个会话，其他链路照常连接。在子代理定义里内联声明 MCP 服务，会另起一个 MCP 服务进程；带上 `--embedded-broker` 时，它另起一个身份独立的嵌入式 Broker，两个进程把会话身份登记到不同的 Broker 上。第二个会话使用第一个会话的持久化目录时，按上一节所述启动失败。

## 默认别名

没有配置别名时，嵌入式 Broker 报告的别名依次是主机名的第一段、`.`、运行它的账户名、`-`，以及指纹的前 6 个十六进制数字；每个账户都这样，root 也不例外；账户没有名字时用十进制 uid 顶替。在主机 `runner1` 上，账户 `ci` 下指纹以 `3f9a2c` 开头的嵌入式 Broker 报告 `runner1.ci-3f9a2c`。别名最长 24 个字符；超出时先缩短主机名部分，再缩短账户名部分，`-` 和 6 个数字永远不缩短。没有持久化目录的会话，指纹每次都是新的，所以每次报告的别名也是新的。CI 运行器的主机名每次运行都不一样，所以用 `peers-broker init --alias` 或 `broker.alias` 设置别名。

## 通过工具修改配置

会话的 Agent 用 `get_config` 读配置，用 `set_config` 改配置。改动无需重启即可生效，也不检查配置文件权限，因为只有本会话自己的 Agent 能到达这个 Broker。`broker.listen`、`broker.advertise`、`broker.advertise_extra`、`broker.local_socket_group` 与 `broker.local_socket_mode` 固定为空值，修改会被拒绝。会话期间，中继条目只能经会话 MCP 服务配置里的 `--relay` 选项修改，`set_config` 拒绝每个 `relays.<name>.*` 键。没有会话使用目录时，`peers-broker config set <key> <value> --dir <P>` 修改 `config.yaml`，带 `--dir <P>` 的 `peers relay add`、`change`、`remove` 修改 `relays.yaml`。两段报错原文见 [MCP 工具]({{< relref "/docs/reference/mcp-tools" >}}#嵌入式-broker)。

## 运行日志与审计

运行日志写到 MCP 服务进程的标准错误。没有持久化目录时，每条审计记录也写到这里，无论 `log.level` 设成什么都不影响；有目录时，审计记录追加到 `P/state/audit.log`，该文件不提交。没有任何终端命令能到达正在运行的 Broker，会话运行期间 `--dir` 命令也会拒绝它的目录，所以它的状态只能经会话的工具看到：`get_config`，以及带中继信息的 `list_brokers`。

## 单提示运行

在用单个提示运行的会话里，例如 Claude Code 会话以参数给出提示的 `claude -p`，另一个 Agent 发来的消息要到本轮下一个工具结果时才被读到。会话靠 `sleep` 这类阻塞命令等待回复，并从该命令的结果里读到回复。会话写出结果之后才到达的消息不会送达，发送方会收到 `Not sent`。

## 结束

会话结束时，嵌入式 Broker 关闭所有链路，并放弃它的中继注册。进程被杀掉时，内核关闭它的连接，中继在注册流关闭后或超时后结束注册，尚未完成的一次投递可能给发送方报 `delivery_unknown`。内核释放加在持久化目录本身的锁，下一个会话便可以使用该目录；`P/state/lock` 记录持有者。

## 启动失败时

启动失败之后，MCP 服务进程不会重试。它涵盖：持久化目录被拒绝或已被占用、中继 API 密钥变量未设置或为空、密钥格式不对、条目名重复、地址无法规范化、设为 register 的条目超过四个、存的条目所指变量未设置或为空，以及配置或装配失败。进程仍会应答 MCP 握手，每个需要 Broker 的工具都返回 `the embedded Broker did not start: <cause>`，直到会话重启；报错原文见 [MCP 工具]({{< relref "/docs/reference/mcp-tools" >}}#嵌入式-broker)。用法错误相反，在握手之前就结束，只出现在 MCP 服务日志里。

`relays.yaml` 里存有中继 API 密钥的持久化目录会以 `relay entry <name> in <path> stores its relay API key; a persistence directory stores none: replace api_key with api_key_env naming the variable that holds the key, for example with peers relay change <name> --dir <P> --key-env <variable>` 失败；它给出的这条命令可以在没有会话使用该目录时修复它。`P/state` 是符号链接、不是目录或属于其他账户时，失败文字是 `the state directory <P>/state is <reason>; move it aside or remove it, and the next start creates a new one`。一个 `--dir` 命令持有该目录时，失败文字是 `the persistence directory <P> is in use by a peers command given --dir, process <pid>; start this session when it ends`。
