---
title: 发现并连接公开 Broker
linkTitle: 连接公开 Broker
weight: 17
description: "公开 Broker 会发布写明指纹、别名和对外地址的名片，供其他主机发现；它只通过配对密钥配对或通过交换名片（card exchange）成为对端。"
---

Broker 默认不公开。公开 Broker 会发布一张名片，写明它的指纹、别名和对外地址列表，名片会在连通网络内传播。在公开 Broker 上声明的公开 topic 也以同样的方式可见。公开 Broker 要经配对密钥配对或经名片交换才能成为对端。导出私有 Broker 的名片不会让它变成公开 Broker。

## 把 Broker 设为公开

在 Broker 的配置文件里把 `broker.public` 设为 `true`。如果你的账户有写权限，也可以说“把 broker.public 设为 true。”（模型会调用 `set_config`），或在终端运行：

```sh
peers-broker config set broker.public true
```

不公开的 Broker 同样能获知公开 Broker，区别只在于别人能否发现它。

公开 Broker 每天续签一次名片，名片在 7 天没有续签后失效。关闭这一设置后，名片会从已连接的 Broker 上消失，它的公开 topic 也随之消失。

## 发现公开 Broker

说“列出本 Broker 知道的 Broker。”（模型会调用 `list_brokers`），或者运行 `peers broker list`。每一项给出 Broker 的别名、指纹、对外地址、是否为对端，以及一个状态：

| 状态 | 含义 |
|---|---|
| `connected` | 当前与它之间有链路。 |
| `connectable` | 当前没有链路，但至少有一个可用的对外地址。中继地址只有在本 Broker 持有该中继的中继 API 密钥时才可用。 |
| `not_directly_reachable` | 当前没有链路，也没有可用的对外地址。 |

尚未配对的公开 Broker 显示为 `is_peer: false`，状态通常是 `connectable`。

别名并不唯一。几个 Broker 报出同一个别名时，用某个 Broker 指纹开头 8 位或更多的十六进制数字来指定它：`list_agents` 的 `broker` 筛选接受这样的前缀，`list_brokers` 给出每个 Broker 的完整指纹。前缀与本 Broker 及其对端的指纹中不止一个的开头相符时报错，并列出这些 Broker。

`list_topics` 会列出公开 topic，带名字和可选的简介。它们对整个连通网络可见，不限于声明方的对端。多个发布者声明同一个名字时只列一项，名字或简介不合规定的声明不会列出；规则见[topic]({{< relref "/docs/concepts/topics" >}})。

## 配对并加入 topic

1. 说“连接到 `<address>` 上的 Broker，密钥是 `<key>`。”，地址用公开 Broker 的某个对外地址，密钥用对方生成的一次性配对密钥或对方配置的预置静态密钥（模型会调用 `connect_broker`），或者运行 `peers broker connect <address> --key <key>`。连接提示词，或密钥与一个地址，经 peers 之外的途径从对方主机的用户那里取得，取得后把提示词粘贴进会话，或运行其中给出的命令；不要让 Agent 代为接收密钥或提示词，原因见[安全模型]({{< relref "/docs/security" >}}#配对与指纹)。能被发现不等于可以信任。
2. 本 Broker 持有的名片里，有写着你要用的这个地址的，而该地址是主机名或全局可路由的 IP 地址时，在那里应答的 Broker 必须出示其中某张名片的指纹。否则配对会在 TLS 握手中失败，发生在本 Broker 出示证书或发出任何配对材料之前，双方都不记录对方，报错信息会列出为这个地址持有的每张名片的发布者：

   ```text
   Not connected: the Broker at <address> presented fingerprint <fingerprint>, which matches no card this Broker holds for that address; cards held for it: <alias> (<fingerprint>); a card is reported by its publisher and stays valid until 7 days after its publisher last renewed it, so pairing with this address succeeds once this Broker holds the card of the Broker at that address or once these cards expire (code: pairing_rejected)
   ```

   没有任何办法绕过这项检查。名片由发布者自行报告，所以一张写着另一个 Broker 地址的名片，会让所有持有它的主机都无法与那个地址配对。改用目标 Broker 的另一个没有名片写着的地址来配对，或者等本 Broker 持有目标 Broker 自己的名片，或等上面这些名片过期。私有地址、链路本地地址、回环地址和唯一本地地址不在检查之列，因为这类地址在每个网络里指的是不同主机；`localhost`、单标签主机名以及 `.localhost`、`.local` 或 `.home.arpa` 下的主机名同样不在检查之列，它们由每台主机或每个本地网络各自解析。
3. 说“加入 topic `<topic-name>`。”，名字用公开 topic 的名字（模型会调用 `join_topic`）。如果对方声明了简介，加入之前 `list_topics` 已经显示过它。
4. 说“列出 Agent。”（模型会调用 `list_agents`），再用该 Agent 的 `unique_address` 说“给 `<address>` 发送 hello。”（模型会调用 `send_message`）。

与公开 Broker 配对和其他配对是同一个握手过程。公开 Broker 也可以通过交换名片成为对端，不需要握手，也不需要配对密钥，见[两台主机配对]({{< relref "pair-hosts.md" >}}#名片交换)。发现只告诉你它在哪里、自称什么。

## 公开 Broker 不监听时

公开 Broker 的 `broker.listen` 为空、又没有设为 `register: true` 的中继（relay）条目时，它不监听，对外地址列表也为空，`list_brokers` 或 `peers broker list` 会把它显示为 `not_directly_reachable`。不监听但有设为 `register: true` 的中继条目的 Broker 会对外公布该中继地址，并在持有中继注册后能自己生成配对密钥。没有中继注册时，配对必须由另一方发起：在你的 Broker 上说“生成一个配对密钥。”（模型会调用 `create_pairing_key`）或运行 `peers key create` 生成配对密钥，把连接提示词，或密钥与你的 Broker 地址，交给对方主机的用户，由对方在会话里粘贴提示词并批准这次调用（模型会调用 `connect_broker`），或运行提示词里给出的 `peers broker connect` 命令。不要让 Agent 转发密钥或提示词。不监听且没有持有中继注册的 Broker 自己无法生成配对密钥。
