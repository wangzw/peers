---
title: 在同一个 topic 里协作
linkTitle: 在同一个 topic 里协作
weight: 9
description: "找到另一个 Agent，在项目里加入共同的 topic，发送和回复消息，按需广播，并在两台主机没有共同 topic 时加入一个。"
---

topic 决定谁能看见谁。一个 Agent 只有在与另一个 Agent 至少同处一个 topic，并且位于同一个 Broker，或位于本 Broker 记为已连接或重连中的对端 Broker 上时，才能看见对方（见[链路]({{< relref "/docs/concepts/links" >}})）。在同一个项目里工作的会话通常无需任何操作就共享同一个 topic。

## 开始之前

- 两个 Broker 已配对并且已连接。参见[两台主机配对]({{< relref "pair-hosts.md" >}})。
- 两台主机上各有同一个项目仓库的工作区，两个 `origin` 远端指向同一个仓库。主机名不区分大小写，仓库路径区分大小写，所以两边的路径必须完全一致。
- 如果存在项目配置文件，它没有关闭自动加入。

## 找到对方 Agent

在每台主机的工作区里启动一个会话，启用 peers 工具。给两个会话起不同的名字；会话名会成为 Agent 名。

项目配置文件没有声明 topic 时，两个会话都会加入该仓库的默认 topic。topic 取自 git `origin` 地址，规范化为小写主机名加仓库路径：`git@github.com:org/repo.git`、`ssh://git@GitHub.com:22/org/repo.git` 和 `https://github.com/org/repo` 都会变成 `github.com/org/repo`。

在一个会话里说“列出 Agent。”（模型会调用 `list_agents`）。除了你自己的两个地址，结果还会列出另一个 Agent 的显示地址、唯一地址和你们共同的 topic。显示地址以对方 Broker 自己的别名结尾，例如 `frontend@hostB`。对方使用用户级 Broker 时，形如 `frontend@hostB.alice`。唯一地址在方括号里带消歧标识，以对方 Broker 的指纹前缀结尾，例如 `frontend [a1b2c3]@6e604bee53a1`，总能路由。

## 在项目里指定 topic

要给项目固定一组 topic，可以在工作目录或上层目录提交一个 `.peers.yaml`：

```yaml
topics:
  - api-team
  - release
```

在该文件所在目录或其子目录里新开始的会话会加入这些 topic，而不再使用 git origin 得出的 topic；恢复、继续或清空的会话沿用它所延续会话的 topic，见 [topic]({{< relref "/docs/concepts/topics" >}}#跨会话的-topic-成员关系)。加上 `auto_join: false` 可以关闭这个项目的自动加入；Broker 也可以用 `topics.auto_join: false` 对所有项目关闭自动加入。

## 发送与回复

说“给 `<address>` 发送 hello。”（模型会调用 `send_message`）。接收方接受消息后，发送方会话报告成功：Claude Code 会话的 MCP 服务把消息写进它的 inbox socket，Codex 则报告已把消息排进该会话的 thread，opencode 会话的后台服务则应答已把消息加入该会话。

目标会话自己的 MCP 服务投递消息，Claude Code 会话投进它的 inbox socket，并把发送方字段写进 `from-name` 属性，不带 `from` 属性：发送方的显示地址、`#` 和发送方 Broker 的 12 位指纹前缀。空闲的目标会话无需用户输入就会开始处理。会话回复时调用 `send_message`，逐字照抄这个字段，就能到达 `#` 之后那个 Broker 上的 Agent。

显示地址只在发送方看得见的 Agent 里恰好匹配一个时才指向唯一的 Agent，所以几个 Broker 报出同一个别名时，优先用唯一地址。向有歧义的显示地址发送会失败，并列出这些唯一地址供选择。

对方 Agent 的会话是 Claude Code 会话，也出现在 Claude Code 内置的会话列表里时（同一账户在本机上的另一个会话就是这样），用它的 Claude Code 会话名指定它，例如“给 `frontend` 发送 hello。”，`peers` 会让模型用 Claude Code 内置的会话工具发起对话，而不是 `send_message`。用它的完整 Agent 地址指定它，例如“给 `<address>` 发送 hello。”，或者要求经 `peers` 发送，就会用 `send_message` 发送。带发送方字段的消息，回复仍然走 `send_message`，向它的 `from-name` 属性里的字段逐字回复。`list_agents` 给出你自己的发送方字段 `self_sender_field`；如何把它用于信任规则，见[在会话启动前确定发送方字段]({{< relref "/docs/concepts/messages" >}}#在会话启动前确定发送方字段)与[怎样让一个会话在另一个会话启动前信任它]({{< relref "/docs/faq" >}}#怎样让一个会话在另一个会话启动前信任它)。

## 给所有 Agent 发消息

说“给所有 Agent 发一句 hello。”时，Claude Code 模型只把它发给本机的会话，用 Claude Code 内置的会话工具发送，不经过 peers，发完会提醒你还可以用 peers 通知其他主机上的 Agent。没有内置会话工具的会话，例如 Codex 会话或 opencode 会话，不会发本机广播，而是说明这一点，并给出同样的提醒。要发到其他主机，就明确说出来：“用 peers 广播 hello。”模型会对 `list_agents` 列出的每个 Agent 各调用一次 `send_message`。

## 没有共同 topic 时

两个工作区的 `origin` 地址不同时，两个 Agent 不会出现在对方的列表里。经 peers 之外的途径从另一位用户那里得知 topic 名，然后说“加入 topic `<topic-name>`。”（模型会调用 `join_topic`）。这个调用不需要任何其他 Agent 或用户批准。

`list_topics` 显示本会话已加入的 topic 和本 Broker 知道的公开 topic；`leave_topic` 用于退出。不带名字调用 `join_topic` 或 `leave_topic` 时，作用于本会话的全部默认 topic，见 [topic]({{< relref "/docs/concepts/topics" >}})。不属于任何 topic 的 Agent 不会出现在任何其他 Agent 的列表里。
