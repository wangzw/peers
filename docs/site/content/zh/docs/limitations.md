---
title: 已知限制
weight: 9
description: "peers 发送纯文本消息，并在两个 Agent 之间每个 offer 传一个普通文件；它自己不保存消息供稍后投递：Claude Code 会话没有运行时不为它保留任何消息，Codex 或 opencode Agent 的消息则只由它自己的程序在其 MCP 服务进程存活期间保留；它不能与外部 A2A agent 交换消息，并且依赖各 agent 程序可能改变的接口。"
---

有些事你可能以为 peers 能做，它其实做不到。

- **共享会话上下文。** 一条消息携带文本，一次文件传输携带一个文件；两者都不带会话历史或上下文。见[消息]({{< relref "concepts/messages.md" >}})。
- **为没有运行的会话保留消息。** `peers` 自己不保存消息供稍后投递，等待由 agent 程序完成。Claude Code 会话没有运行时不会登记：发给它的消息返回 `not_found`，也不为它保留任何消息。退出 Codex 或关闭 opencode 终端后，Codex 或 opencode Agent 仍保留登记，直到它的 MCP 服务进程结束（对 Codex，是 Codex 的 app-server 守护进程结束了该会话的 MCP 服务进程；对 opencode，也可能是后台服务结束）。这段时间里投递的消息会排在 Codex 的 thread 上，会话恢复时到达模型；或者由 opencode 的后台服务起一轮，重新打开会话时就能看到。这个 MCP 服务进程或后台服务结束后，Agent 被移除，也不为它保留任何消息。要不要再发由发送方 Agent 决定。见[链路]({{< relref "concepts/links.md" >}})。
- **用同一个名字到达同一个会话的两个进程。** 同一个 Claude Code 会话在两个进程中同时运行时，例如对一个正在运行的会话再执行 `claude --resume`，或者会话移到后台会话后原进程又在后台会话旁边重新登记，就会出现两个同名的 Agent。在原会话旁边用 `claude --fork-session` 另开一个分支时也会出现两个同名的 Agent，不过 fork 是新会话，与原会话同名，不是同一个会话的第二个进程。不带消歧标识按这个名字发送，在其中一个结束之前会以 `ambiguous` 失败，不会同时到达两个进程；发往每个 Agent 唯一地址的消息只到达它自己的进程。消息面向进程，而不是会话：发往某个唯一地址的消息，或者在进程切换会话 id 之前刚刚交给适配器的消息，到达的是进程收到消息时所在的会话。见 [Agent]({{< relref "concepts/agents.md" >}})和[消息]({{< relref "concepts/messages.md" >}})。
- **在 Broker 重启后保留会话的 topic。** Broker 只在内存中保存会话条目（session entry），重启时会丢掉全部条目。仍在运行的会话由它的进程在下次登记时带回本会话键（session key）的会话值（session value），所以会回到自己的 topic；已结束的会话则被遗忘，重启之后才恢复的会话从默认 topic 开始。停机期间新开的 `claude --resume` 进程，如果在原运行进程之前登记，就会从默认 topic 开始；原运行进程先登记时它才复制原会话的值。停机期间移到后台会话的会话，也从默认 topic 开始。见 [topic]({{< relref "concepts/topics.md" >}})。
- **在嵌入式 Broker 的多个进程之间保留会话的 topic。** 嵌入式 Broker 的会话条目随它的 MCP 服务进程存在和结束。执行 `/mcp reconnect`、`claude --resume`、`claude --continue` 或移到后台会话后，新进程的会话键从默认 topic 开始。
- **会话移到后台会话后立刻找到它。** 从原进程结束到后台会话登记完成之间，按名字发送找不到任何 Agent：在 CI 运行器上为 0.18 至 0.33 秒，在用户主机上最长约 1.5 秒，默认 topic 的 `git` 读取超时时还会再多 5 秒。如果指名后台会话的 transcript 行不在其 transcript 最后 4 KiB 之内、该 transcript 的修改时间早于 60 秒、窗口内有 32 个更新的 transcript，或者匹配到两行，后台会话就从默认 topic 开始。
- **立刻看到会话变更。** 注册表监听漏掉而没有报错的变化，最迟经过一个扫描间隔就会被发现：`broker.session_scan_interval` 默认 30 秒，可设为 5 秒至 1 小时；在此之前 Agent 仍使用旧的会话键。
- **在 `/clear` 后让新旧会话 id 的 topic 保持一致。** `/clear` 之后，旧会话 id 与新会话 id 的条目会各自变化：在新 id 下加入或退出的 topic 不会反映到旧 id，之后对旧 id 执行 `claude --resume` 复制的是旧 id 最近更新的条目。进程回到自己曾经持有的会话键时，得到的是它离开时该键的值，而不是其他进程此后改成的值。进程内 `/resume` 到一个没有会话条目的对话时，会保留当前 topic，并使用被恢复对话的名字；恢复时产生的分支沿用原会话的 topic。
- **在 Broker 重启期间启动的 MCP 服务进程先登记时，仍保有原来的会话 topic。** 停机期间启动的 MCP 服务进程带不回任何会话值。如果它比带回该会话键值的进程先登记，这个会话键的 topic 就由它的登记决定：手动加入的 topic 会丢失，退出过的默认 topic 会被重新加入，后来到达的值会被忽略。停机期间执行 `/clear` 后，如果没有值的进程先以新会话键登记，结果也一样。
- **在 `git` 读取超时时仍有默认 topic。** 如果默认 topic 的答案尚未确定（`git` 读取超时），此时按新会话开始的会话不加入任何默认 topic：只有会话键按新会话开始时才会取默认 topic。
- **让已结束会话的 topic 保留得比上限允许的更久。** 已结束会话的条目会在 Broker 内存中不可见地保留 7 天，除非更早被数量上限淘汰。每个用户 id 最多保留 256 个已结束条目；整个 Broker 最多保留 65536 个已结束条目，以及这些条目持有的 65536 个 topic 成员关系，所有账户共用这些上限，所以一个账户结束大量会话后，另一个账户已结束的条目可能被提前遗忘。
- **把较新的适配器与较旧的 Broker 一起用。** 绑定会话的 Agent（session-bound agent）连到仍在运行的旧版本 Broker 时会登记成功但不加入任何 topic，也不报错，直到该 Broker 重启；Broker、适配器和 SDK 应当来自同一版本，混用不会被拒绝。
- **在原生 Windows 上运行。** peers 运行在 macOS 与 Linux 上，支持 amd64 与 arm64。见[安全模型]({{< relref "security.md" >}})。
- **与其他 A2A agent 对话。** peers 没有实现 A2A 端点，因此不能与外部 A2A agent 交换消息，也不支持 A2A 的任务、流式传输与推送通知。
- **长时间中断之后自行恢复链路。** 链路断开后，拨号方在 `link.redial_for`（默认 10 分钟）内重拨，之后停止；接受方在断开后不重拨。中断更久且期间两个 Broker 都没有重启时，中断结束后链路仍然断开，直到一方重启、对端连入、对端某个地址的中继重新可用，或者你运行 `peers broker connect <broker>`。见[链路]({{< relref "concepts/links.md" >}})。
- **接受方长时间离线后，重新连上一个谁也连不到的拨号方。** 拨号方在地址转换之后，既不在公网地址上监听，也不在中继上注册；接受方离线超过 `link.redial_for` 时，拨号方停止重拨，接受方回来后也没有能连上它的地址可拨。拨号方的 Broker 重启、接受方某个地址所在的中继对拨号方变得可用，或者你在拨号方上运行 `peers broker connect <broker>` 时，链路才会恢复。要避免这种情况，让拨号方在一个中继上注册，并给接受方配置同一个中继的条目和中继 API 密钥，这个条目不必注册：回来的接受方就能经中继连上拨号方。只让拨号方注册还不够，因为 Broker 不拨号它没有中继 API 密钥的中继上的中继地址。
- **启动时拨号只有另一个网络私有地址的对端。** Broker 启动时只拨对端的这几类地址：本 Broker 持有中继 API 密钥的中继上的中继地址、主机名和全局可路由 IP 地址、回环地址和落在本机某个网络里的地址、两个 Broker 配对或添加对端名片时记下的地址，以及上一次连上该对端所用的地址。经路由的私有网络才能到达的对端，或者经给每台主机只分一个地址的覆盖网络才能到达的对端，只有在配对时或名片里记下了这样的地址，或者本 Broker 上一次正是经由这个地址与它建立链路，启动时才会拨。上一次连上所用的地址和对端在记下之后才告知的地址一样，都存放在状态目录里，而每次 CI 检出的状态目录都是新的，所以这些地址都会丢失：作为这类对端拨号方的 CI 会话，整个运行期间不发起任何尝试，`link.redial_for` 之后把该对端列为 `stopped`，直到对端连入或会话调用带 `broker` 的 `connect_broker`。请在配对时或名片里给出这类对端的地址，或者使用中继。
- **网络较晚就绪的接受方连上已停止重拨的拨号方。** 接受方的网络、VPN 或中继注册在它的 Broker 启动约两分钟之后才就绪，而拨号方已经停止重拨时，接受方在能连上拨号方之前就用完了启动时的几轮尝试，此后不会再拨号。任一 Broker 重启、接受方某个地址所在的中继对拨号方变得可用，或者你运行 `peers broker connect <broker>` 时，链路才会恢复。见[链路]({{< relref "concepts/links.md" >}})。
- **串联多个中继（relay）。** 一个连接只经过一个中继，中继不会串联。
- **在 Claude Code、Codex 或 opencode 升级后照常工作。** peers 依赖 Claude Code、Codex 和 opencode 的某些接口，这些程序没有承诺保持它们，其中包括 Claude Code 的 `sessionId`、`startedAt`、`jobId`、transcript 布局和 `continued-in` 行；其中任何一个升级都可能中断投递或会话延续，直到 peers 跟进。
- **从 Codex 或 opencode Agent 取得状态。** Codex 或 opencode Agent 不上报状态，即使正在工作，也总被列为空闲。
- **立刻结束 Codex 或 opencode Agent。** 退出 Codex 或关闭 opencode 终端不会立刻结束它的 Agent：它会一直保留登记，直到它的 MCP 服务退出。见[在 Codex 里使用 `peers`]({{< relref "guides/codex.md" >}})与[在 opencode 里使用 `peers`]({{< relref "guides/opencode.md" >}})。
- **让持久化目录的首次运行从环境变量配对不止一次。** 无人值守配对（headless pairing）只尝试一次；对方拒绝的密钥或连不到的对端会被报告出来，这一次运行中不会重试。见[从环境变量在启动时配对]({{< relref "guides/embedded-broker.md" >}}#从环境变量在启动时配对)。
- **判断对方是否添加了本方名片。** 名片交换（card exchange）中，添加名片是单向的；对方还没有添加本方名片的拨号方会被当作非对端拒绝，随即停止拨号，`peers broker list` 会显示对方还没有把本 Broker 当作对端。见[名片交换]({{< relref "guides/pair-hosts.md" >}}#名片交换)。
- **把 CI 运行的审计记录留在仓库里。** 它们在 `state/` 里，不提交，应加入仓库自己的忽略规则，留在运行器上。
- **让两个作业同时使用同一个持久化目录。** 不同主机上的两个会话共用一个身份，正如该指南关于锁的说明所说。见[磁盘上保留什么]({{< relref "guides/embedded-broker.md" >}}#磁盘上保留什么)。
- **在更新到状态目录（state directory）之后保留名字归属和学到的对端地址。** 更新后的 Broker 不从较早版本写的文件里读取这两样：在系统级 Broker 上，名字会归最先登记它的账户的 Agent 所有，原先拥有它的账户的 Agent 随后要带消歧标识，直到名字释放；配对地址已经连不到对端的拨号方需要重新配对或添加对端的新名片。[从状态目录出现之前的版本更新]({{< relref "guides/update.md" >}}#从状态目录出现之前的版本更新)说明了怎样保留名字归属表。
