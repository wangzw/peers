---
title: 通过中继配对两台主机
linkTitle: 通过中继配对
weight: 8
description: "通过双方都能到达的中继，把无法直接互连的两个 Broker 配对，再检查中继链路以及它回到直接连接的过程。"
---

中继（relay）把两个无法直接互连的 Broker 连接起来。它不是 Broker，也不信任任何一方：它只复制链路的字节，而链路的加密与身份验证在两个 Broker 之间端到端进行，因此它读不到也改不了这些字节。每个 Broker 用其用户持有的中继 API 密钥（relay API key）向中继认证。

## 何时使用

当两台主机都无法直接连到对方时使用中继，例如双方都在 NAT 之后。只要有一方能够连到另一方，[两台主机配对]({{< relref "pair-hosts.md" >}})就够了，不需要中继。

## 开始之前

- 两个 Broker 都在运行，彼此尚未配对。两者都运行支持中继的版本；不支持中继的旧版本 Broker 无法通过中继配对。
- 两位用户各持有一个中继 API 密钥，属于同一个中继。中继管理员用 `peers-relay user add <user>` 创建用户，用 `peers-relay key issue <user>` 签发密钥；密钥只显示一次，所以管理员要在 `peers` 之外把它交给用户。自己也在运行中继的用户，就在中继主机上完成这两步。相关命令见[创建中继用户与密钥]({{< relref "run-relay.md" >}}#创建中继用户与密钥)。
- 每个 Broker 的 `relays.yaml` 都用该用户的密钥写明了这个中继，下一节说明写法。两个条目写的是同一个中继；条目名称本身只是本地标签，不必相同。
- 两台主机都能到达中继。两台主机之间不需要互相可达。
- 运行会话或终端命令的账户对各自 Broker 的 `relays.yaml` 有写权限。
- 用户级 Broker 把文件放在 `~/.peers`，这个目录的权限为 0700。首次启动时 Broker 会按此权限创建目录。在此之前创建目录的人（例如要先写配置文件），运行 `mkdir -m 700 ~/.peers`，这仍是好习惯：启动时，`~/.peers`、`~/.peers/state` 和 Broker 放在其中的文件属于运行账户而给组或其他账户任何权限时，Broker 把它们收紧到 `0700` 与 `0600`，每个路径写一条警告。符号链接、类型不对的路径或属于其他账户的路径仍被拒绝，并点名该路径。权限要求见[配置键]({{< relref "/docs/reference/configuration" >}})。
- 两位用户之间有一条 peers 之外的可信途径，用来传递配对密钥。密钥为何不能经由 Agent 转交，见[安全模型]({{< relref "/docs/security" >}})。

## 添加中继条目

用 `peers relay add` 添加中继条目（relay entry），它替你修改 Broker 的中继条目文件。该文件是配置文件旁的 `relays.yaml`：用户级 Broker 的是 `~/.peers/relays.yaml`，系统级 Broker 的是 `/etc/peers/relays.yaml`，与配置文件保持相同的属主、属组和权限；系统级的属主是 root，管理组可以写入（见[以配置文件权限管理 Broker]({{< relref "management-permissions.md" >}})）。命令直接写这个文件，所以以 root 或文件属主的身份运行；管理组成员改用手工编辑文件：

```sh
peers relay add home --address relay.example.net --key-file -
```

`<name>` 是本地标签，显示在 Relays 表和 `list_brokers` 里；`--address` 是中继的主机名，中继不在 443 端口监听时再加上 `:<port>`。`--key-file -` 从标准输入读取中继 API 密钥：标准输入是终端时，命令提示 `Relay API key: `，读取这一行时也不回显。没有任何选项直接接受密钥。也可以用 `--key-file <path>` 指定一个 0600 权限的文件；其他账户能读或能写的文件会被拒绝，并提示 `chmod 600`。`--key-env <variable>` 则指定 Broker 进程中保存密钥的环境变量：条目里存的是 `api_key_env: <variable>`，即变量名，而不是密钥。每个条目只能有 `api_key` 与 `api_key_env` 之一；变量在启动时以及每次重新加载 `relays.yaml` 时从 Broker 的环境里读取，变量未设置、为空或格式不对时，启动被拒绝，重新加载时保留当前条目，报错点名条目和变量，不引用取值。`--register` 默认为 true；`--register=false` 添加时关闭注册，本 Broker 仍可通过该中继拨号，但不注册，也不发布中继地址。`--trust-self-signed` 接受自签名证书；证书由公共证书颁发机构签发的中继不要加这个选项。

系统级或用户级 Broker 把该变量留在自己的进程环境里，所以服务从服务管理器取得它。在 Linux 上，加一个 drop-in，用 `Environment=` 或 `EnvironmentFile=` 设置变量；`peers-broker install` 不写这个 drop-in，更新会保留它：

```sh
systemctl --user edit peers.service
```

系统级服务用 `sudo systemctl edit peers.service`。在 drop-in 里设置变量；密钥应放在 `EnvironmentFile=` 指向的文件里，因为 `systemctl show` 会把 unit 的 `Environment=` 设置打印给每个本机账户。系统级下，root 创建 `/etc/peers/relay.env`，权限 0600，drop-in 指定它：

```ini
[Service]
EnvironmentFile=/etc/peers/relay.env
```

用户级下，该文件属于账户，权限 0600，drop-in 改为指定该文件。文件每行一个变量，例如 `PEERS_RELAY_API_KEY_HOME=prk_…`。在 macOS 上，把变量加进 `peers-broker install` 写出的服务定义里的 `EnvironmentVariables` 字典，用户级 Broker 的定义是 `~/Library/LaunchAgents/io.github.wangzw.peers.plist`，`peers-broker install` 不会替你写入它。改完后重启 Broker。

Broker 在运行时，命令会等它采纳改动并报告结果。添加成功输出 `The Broker adopted it; relay home is registered.`，退出码 0。关闭注册时等 Broker 确认密钥：中继报告了该条目的中继用户时输出 `The Broker adopted it; relay home is registration off and the relay accepted its key.` 并退出 0；Broker 停止使用该中继时输出 `The Broker adopted it; relay home is registration off: <detail>.` 并退出 1，否则按 `peers relay add` 所述在 Broker 重试期间继续等待。Broker 没有及时采纳，结果失败或仍未定时，命令以退出码 1 结束；条目留在文件里，原因见 `peers-broker status`。

`peers relay change home` 修改你给出的字段（`--address`、`--key-file`、`--key-env`、`--register=<bool>`、`--trust-self-signed=<bool>`）；`--key-env` 把存的密钥换成变量名，`--key-file` 把变量名换成密钥。`peers relay remove home` 删除条目，`peers relay list` 列出每个条目的地址、注册设置、自签名设置、密钥是否已设置（条目指定变量时显示 `env:<variable>`）以及中继状态。任何工具都不能修改中继条目，`peers-broker config set` 也不能。

也可以直接编辑 `relays.yaml` 来添加条目；Broker 会采纳运行期间新建或修改的文件。文件不存在时（安装过程不创建它），按配置文件的属主、属组与权限创建；没有配置文件时，以本账户为属主、权限 0600 创建。用户级 Broker 的配置文件权限为 0600，所以在用户级就是这样：

```sh
touch ~/.peers/relays.yaml
chmod 600 ~/.peers/relays.yaml
```

在顶层 `relays` 映射下，一个条目如下：

```yaml
relays:
  home:
    address: relay.example.net
    api_key: "prk_…"
    register: true
    trust_self_signed: false
```

`<name>` 是本地标签，显示在 `peers-broker status` 的 Relays 表和 `list_brokers` 里。`address` 是中继的主机名，中继不在 443 端口监听时再加上 `:<port>`。每个条目只能有 `api_key` 与 `api_key_env` 之一。`api_key` 是中继管理员交给用户的中继 API 密钥；没有任何命令或工具会显示它，设置或替换它无需重启即可生效。`api_key_env` 是 Broker 进程里保存密钥的环境变量，形式是一个 ASCII 字母或 `_`，后面最多跟 127 个 ASCII 字母、数字或 `_`。变量名不是秘密，`peers relay list` 把它显示为 `env:<variable>`。证书由公共证书颁发机构签发的中继，`trust_self_signed` 保持 `false`，Broker 会按中继的主机验证证书。只有确知某个中继出示自签名证书，比如你自己运行的中继，才把它设为 `true`：Broker 此后接受写明中继主机、且在有效期内的自签名证书，并且不记住关于它的任何信息。`peers-broker config set` 和工具都不能修改这个键。条目里遗留的 `fingerprint` 键已不再使用，会被忽略；Broker 会在运行日志里给出警告，`peers-broker status` 也会一直列出这个键，直到你把它删掉。`register: true` 让 Broker 在中继上保持一个中继注册（relay registration），并在那里发布本 Broker 的中继地址（relay address）；`register: false` 仍允许本 Broker 通过该中继拨号，但不注册，也不发布中继地址。最多四个条目可以设为 `register: true`。每个键及其默认值见[配置键]({{< relref "/docs/reference/configuration" >}})。配置文件里遗留的 `relays` 段不会被读取：Broker 会忽略它，并在运行日志和 `peers-broker status` 里给出警告，所以要把条目搬进 `relays.yaml`，再从配置文件里删掉这个段。

## 经 HTTP 代理访问中继

Broker 与中继之间的每条连接都经环境变量指定的 HTTP 代理，以 HTTP `CONNECT` 隧道的形式建立。用 `HTTPS_PROXY` 指定，未设置时用 `https_proxy`；不使用 `HTTP_PROXY`，因为到中继的连接一律是 HTTPS。`NO_PROXY`（或 `no_proxy`）列出直连的主机、域名后缀、`host:port` 与 CIDR 网段，写 `*` 时全部直连；回环地址的中继和 `localhost` 一律直连，由 Go 的代理规则决定。代理 URL 的 scheme 为 `http` 或 `https`，用户名和密码可以写在 URL 里，以 `Proxy-Authorization: Basic` 发送；不支持 SOCKS 代理，取值无法解析，或 scheme 不是这两种（含裸写 `http://`、`https://`）时，每次中继拨号都失败，给出一句点名变量、不含其取值的说明。这些变量在 Broker 启动时读取一次，改动要重启才生效。

到中继的 TLS 在隧道内端到端运行，Broker 对中继证书的检查与直连时相同，所以拦截 TLS 的代理会通不过这项检查。代理能看到中继的主机与端口、每条连接建立的时间与承载的字节数，以及 `CONNECT` 请求里的凭据；它看不到中继 TLS 之内，所以不知道中继 API 密钥、链路及其内容。

代理步骤失败时，它成为该中继的 detail：`peers-broker status` 的中继状态、`list_brokers` 的 `relays` 项，以及经该中继失败的一次配对，都带着它。状态与列表里的 detail 写作 `relay unreachable: <sentence>`，配对失败的原因写作 `relay unreachable: relay <name> (<host:port>): <sentence>`，其中 `<sentence>` 是 `the proxy at <proxy host:port> could not be reached: <cause>`、`the proxy at <proxy host:port> refused the tunnel with status <code>`、`the proxy at <proxy host:port> requires authentication`、`<variable> holds a proxy URL with unsupported scheme <scheme>; only http and https are supported`、`the proxy named by <variable> could not be parsed` 或 `the proxy at <proxy host:port> could not be verified: <cause>` 之一。这句话不含代理凭据，也不含代理自己的文字。共用一个代理的每个 Broker 都从该代理的地址连接，因此它们共享中继的按来源限制，其中包括 `relay.max_unauthenticated_per_source`。对每个经代理到达的中继，`peers-broker status` 在 Relays 表下方、提示行之前输出 `relay <name>: reached through proxy <host:port>`。使用 `--json` 时，该中继在文档里的条目给出 `proxy`，即代理的主机和端口；直连的中继不写这个成员。Broker 启动时，或条目改动为某个中继选定了代理时，运行日志写一行 `relay_proxy_reached`：它带中继名与代理的主机和端口，message 为 `relay <name>: reached through proxy <host:port>`，不含任何凭据。

为服务设置这些变量要放在服务会保留它们的地方，重启服务后生效。在 Linux 上，加一个 systemd drop-in，`peers-broker install` 与 `peers update` 都不会改动它：

```sh
systemctl --user edit peers
```

系统级 Broker 用 `sudo systemctl edit peers`。在 drop-in 里写：

```ini
[Service]
Environment=HTTPS_PROXY=http://proxy.example:3128 NO_PROXY=localhost,127.0.0.1,.internal
```

然后运行 `peers-broker restart`。写进生成的 unit 文件本身的 `Environment=` 行，重装或更新不会保留，所以要用 drop-in。

unit 的环境对每个本机账户可读：无论 unit 文件本身的权限如何，`systemctl show` 都会打印它的 `Environment=` 设置，所以 drop-in 并不能让取值保密。因此带用户名和密码的代理 URL 应放在只有服务账户可读的单独文件里，由 `EnvironmentFile=` 指定。系统级下，root 创建 `/etc/peers/proxy.env`，权限 0600，drop-in 指定它：

```ini
[Service]
EnvironmentFile=/etc/peers/proxy.env
```

该文件每行一个变量：

```sh
HTTPS_PROXY=http://user:password@proxy.example:3128
NO_PROXY=localhost,127.0.0.1,.internal
```

用户级下，该文件属于该账户，权限 0600。

在 macOS 上，往 `peers-broker install` 写出的 plist 里加一个 `EnvironmentVariables` 字典，用户级 Broker 的 plist 是 `~/Library/LaunchAgents/io.github.wangzw.peers.plist`，`peers-broker install` 与 `peers update` 会保留其中的条目：

```xml
<key>EnvironmentVariables</key>
<dict>
	<key>HTTPS_PROXY</key>
	<string>http://proxy.example:3128</string>
	<key>NO_PROXY</key>
	<string>localhost,127.0.0.1,.internal</string>
</dict>
```

然后运行 `peers-broker restart`。前台运行的 `peers-broker run` 使用启动它的 shell 的环境变量。嵌入式 Broker 使用其 MCP server 进程的代理变量；[运行嵌入式 Broker]({{< relref "embedded-broker.md" >}})说明在哪里设置。

## 嵌入式 Broker

嵌入式 Broker 不读部署级别的配置文件。它的中继条目来自会话 MCP 服务配置里的 `--relay` 选项；有持久化目录且没有 `--relay` 选项时，条目来自该目录里的 `P/relays.yaml`。存在持久化目录里的条目用 `api_key_env` 写明保存密钥的环境变量，绝不存密钥；`--relay` 选项替换存的条目，并以 `api_key_env` 写明 `PEERS_RELAY_API_KEY_<NAME>` 写入，其中 `<NAME>` 是条目名转为大写并把 `-` 换成 `_` 之后的写法，只在条目与文件现有内容不同时才写入：

```text
--relay <name>=<address>[,register=<true|false>][,trust_self_signed=<true|false>]
```

设为 register 的条目在中继上持有中继注册，并在那里发布嵌入式 Broker 的中继地址，因而对方 Broker 能到达它并发起配对；`register` 默认为 true。持久化目录的名片在条目设为注册的每台中继上列出它的中继地址，添加这张名片的 Broker 要拨号就需要为那台中继配置一个中继条目：拨号方总要拨号，接受方在启动时和运行 `peers broker connect <broker>` 时拨号；名片里没有本方能用的地址时，`peers broker add` 会说明。只发起配对的会话可以把条目的 `register` 设为 false，因为在中继地址上配对只需要这个条目和它的密钥，不需要注册。最多四个条目可以设为 register。

条目在启动时失败，会让每个需要 Broker 的工具调用都失败，直到会话重启：密钥变量未设置或为空、密钥格式不对、存的条目带有 `api_key`、条目名重复、地址无法规范化，或者设为 register 的条目超过四个。没有会话持有目录时，带 `--dir` 的 `peers relay add`、`change`、`remove` 修改目录里的 `relays.yaml`；`peers relay change <name> --key-env <variable> --dir <P>` 修复存有密钥的条目。启动失败及其报错原文、密钥环境变量，以及嵌入式 Broker 中继处理的其余内容，见[运行嵌入式 Broker]({{< relref "embedded-broker.md" >}}#启动失败时)。

## 检查注册

在需要通过中继被到达的一侧，确认 `register` 为 `true`，并等待中继状态（relay state）稳定。`peers-broker status` 的 Relays 表按配置顺序列出每个中继的 NAME、ADDRESS、STATE、USER、CONNECTIONS、SENT 和 DETAIL，其中中间三列分别是该条目密钥所属的中继用户、它的中继连接数与其上限，以及它已发出的字节数，都是中继最近一次报告的值。`peers relay list` 列出同样的条目及其状态，对 `relays.yaml` 有读权限的账户还能看到它们的文件设置；`list_brokers` 的 `relays` 项只给出 `name`、`address`、`state` 和 `detail`。状态是以下四种之一：

- `registered`：Broker 在该中继上持有中继注册，拨号方可以经那里到达它。DETAIL 为空。
- `registering`：已设为注册，但尚未持有注册，Broker 仍在尝试。DETAIL 给出最近一次失败，不含中继名称与地址，例如 `relay unreachable: <cause>`、`relay certificate could not be verified: <sentence>` 或 `relay refused: this relay user exceeded a limit: <limit> (<value>)`；等待期间它结尾是 `; next attempt at <time>`，中继要求等待时是 `; the relay asked to wait until <time>; next attempt at <time>`，中继要求的等待超过 10 分钟时再附 ` (the wait the relay asked for is capped at 10 minutes)`。第一次失败之前为空。
- `registration failed`：DETAIL 是下列之一：`relay rejected the API key: the relay does not know this key; this relay is not used until its entry changes, with peers relay change <name> or in relays.yaml, or the Broker restarts`（把 `the relay does not know this key` 换成 `the key was revoked` 或 `the relay user of this key is disabled` 时同理）、`its registration was superseded by another registration under the same identity; it is used again when its entry changes, with peers relay change <name> or in relays.yaml, or the Broker restarts`，或 `the relay states that its address is <canonical>; relay entry <name> names it <address>, and the two must match; check that <canonical> is the relay you intend, and only then change the entry with peers relay change <name> --address <canonical>`。先让管理员签发有效密钥，或停掉同一身份的另一处注册，再修改条目或重启 Broker；在此之前不会重试。
- `registration off`：条目设了 `register: false`。在经该中继拨号成功或条目改变之前，DETAIL 是 `the latest dial through this relay failed: <message>`；在拨号等待期内是 `dials through this relay wait until <time> as the relay asked`；拨号停止后是 `dialing through this relay has stopped: <the stop's text>`。

Broker 会自行重试 `registering` 的中继：丢失注册后几秒内就回来，其余情况下等待逐次增长，并且对要求它等待的中继最多等 10 分钟。`registration failed` 的中继只在该中继的条目变化或 Broker 重启后恢复；任何命令和配对都不会让它恢复。

## 在已注册的一侧生成配对密钥

在状态为 `registered` 的一侧，或监听地址能被对方到达的一侧，说“生成一个配对密钥。”并批准这次调用（模型会调用 `create_pairing_key`），或者运行：

```sh
peers key create
```

结果给出一个一次性密钥，以及一段可直接粘贴的连接提示词。密钥默认 10 分钟后失效，用 `--expires-in` 或 `expires_in` 另选了有效期时按所选有效期失效，成功配对一次后也失效。展示的地址中有本 Broker 的中继地址，写作 `hostname(relay://<host:port>/<rendezvous id>)`。括号前是机器的系统主机名，即操作系统为本机报告的名称，字母、数字、`.`、`-`、`_` 以外的字符一律替换为 `-`。它不是 `broker.alias`，所以容器展示的是自己的主机名。同一个密钥的每个地址，无论直连还是中继，前面的名称都相同。它只供用户辨认主机，与连接无关，也不属于 Broker 的身份。括号里是拨号方要用的中继地址，即中继的 `host:port` 和本 Broker 在该中继上的会合标识（rendezvous id）。地址不是秘密，可以与密钥分开传递。把提示词经可信途径交给对方主机的用户，不要让 Agent 转发密钥或提示词。

不监听地址的 Broker，只要持有中继注册，仍然可以生成密钥；此时展示的地址只有中继地址。监听中的 Broker，如果直连地址全是私有地址或本地名称，例如 `192.168.1.10` 或 `host1.local`，会先展示中继地址，于是提示词里的 `peers broker connect` 命令使用它的中继地址；规则见 [`peers key create`]({{< relref "/docs/reference/cli" >}}#peers-key-create)。

## 从另一台主机连接

在另一台主机的会话里粘贴连接提示词并批准这次调用（模型会调用 `connect_broker`），或者运行：

```sh
peers broker connect relay://relay.example.net:443/<rendezvous id> --key <key>
```

提示词里就有这条命令，地址与密钥已经填好。地址是中继地址 `relay://<host:port>/<rendezvous id>`，或者按对方展示的原样，把这个地址放进 `hostname(...)` 里。与直接地址一样，这种写法里的主机名只供用户辨认，不用于连接。结果给出接受方 Broker 的别名和指纹，以及链路的路径：`peers broker connect` 在第二行打印 `Link established through relay <host:port>.`，`connect_broker` 返回 `link_path` `relayed`，并把中继写进 `relay_address`。

## 检查链路

链路建立之后，`list_brokers` 给这个对端一个 `link_path`，取值为 `direct` 或 `relayed`；链路经中继时还给出 `relay_address`，即中继的 `host:port`。`peers broker list` 在 PATH 列显示同样的信息：`direct`、`relay <host:port>`，没有建立链路时为 `-`。两位用户都应看到对端为 `connected`，且路径经中继。

## 回到直接连接

链路经中继期间，建立这条连接的一方按 `link.direct_probe_interval` 做直连探测（direct probe）：默认每 5 分钟一次，设为 `0` 则关闭。某次尝试成功时，链路无需用户操作就转到直接连接（direct connection），两位用户会看到 PATH 从 `relay <host:port>` 变为 `direct`。直连探测找不到可达的直接地址时不改变任何状态，链路保持经中继。中继链路（relayed link）断开时，拨号方会自行重拨：在 `link.reconnect_grace`（默认 2 分钟）内，大约每隔 `link.reconnect_min` 重拨一次，并先试链路经过的那个中继，再试对端的直接地址；此后每一轮都先试对端的直接地址，再试中继，两轮之间的等待逐渐变长。断开后拨号方在 `link.redial_for`（默认 10 分钟）内重拨；Broker 重启时，只要对方在该中继上注册，就会经中继拨号对方；已停止重拨的拨号方，在该中继的条目被添加或其地址或中继 API 密钥被修改，或者它在该中继上的注册恢复时，会重新开始重拨。

## 配对失败时

每种失败都会写明原因。经中继配对可能以以下原因失败：

| 原因 | 处理办法 |
|---|---|
| `relay unreachable: relay <name> (<host:port>): <cause>` | 连不到中继。检查中继的 `host:port` 以及它的服务是否在运行；没有向对方 Broker 发出任何内容。原因 `the relay does not speak relay protocol version 2` 表示该中继运行的是另一个协议版本的发布；`protocol error (<field>)` 表示中继发来一个 Broker 不接受其形式的值，Broker 只给出字段名，不展示该值。 |
| `relay certificate could not be verified: relay <name> (<host:port>): <cause>` | 中继的证书没有通过核对，Broker 没有向中继发送密钥。原因部分说明问题所在：证书由不受信任的颁发机构签发，证书没有写明这个主机，或者证书已过期或尚未生效。如果原因说中继出示的是自签名证书，并且这个中继是你自己的，就在 `relays.yaml` 里设置 `relays.<name>.trust_self_signed: true` 来信任它；否则请中继管理员为中继换用公共证书颁发机构签发的证书，或者检查条目里的地址。 |
| `relay rejected the API key: relay <name> (<host:port>): the relay does not know this key`、`...: the key was revoked`、`...: the relay user of this key is disabled` | 请中继管理员签发有效密钥，并用 `peers relay change <name> --key-file <path>` 设置。在条目变化或 Broker 重启之前，本 Broker 不再使用该中继。已移除的中继用户的密钥按未知处理。 |
| `no API key for the relay named in the address: <host:port> has no entry in relays.yaml; add one with peers relay add`，以及以 `; the relay of entry <name> (<entry address>) states that its address is <host:port>, and the addresses must match` 结尾的变体 | 本 Broker 没有这个中继的条目。用该用户的密钥添加一个；当另一条目的中继以这个地址自称时，该条目的地址必须使用中继自己的写法。 |
| `target not registered at the relay: relay <name> (<host:port>)`，以及附加句 `; the relay states that its address is <canonical>, and relay addresses must use the spelling of the relay's own address` | 对方 Broker 在该中继上没有注册。检查它的 Relays 表；它可能仍在 `registering`，设了 `register: false`，或已经丢失注册。 |
| `the endpoint reached through relay <host:port> is not the Broker the address names; it presented fingerprint <fingerprint>` | 拨号方在出示自己的证书或任何配对材料之前就停下了；没有建立信任，双方都不保存对方。句中给出的指纹就是应答方的身份。检查中继的 `host:port` 与密钥，重新发起配对。 |
| `relay refused: this relay user exceeded a limit: relay <name> (<host:port>): <limit> (<value>)`，中继给出等待时间时后面还有 `; retry after <duration>` | 这个中继用户在中继上超过了某个上限。按给出的时间等待，或请中继管理员提高上限。该上限是 `registrations`、`relayed connections`、`attempts per minute`、`pending dials to one relay user`、`share of one relay user's relayed connections`（不显示数值）、`control-plane connections` 或 `dials to this target per minute` 之一。 |
| `relay refused: this relay user's traffic quota is used up: relay <name> (<host:port>): until <RFC 3339 UTC>` | 这个中继用户的流量配额在当前周期内已经用完。等到给出的时间，或请中继管理员提高配额。 |
| `relay is full: relay <name> (<host:port>) carries as many connections as it allows` | 中继承载的中继连接数已达到它允许的上限。稍后再试，或请中继管理员提高 `relay.max_relayed_connections`。 |
| `relay cannot join the connection at this time: relay <name> (<host:port>): <cause>` | 中继无法把两条数据连接汇合到一起。原因是 `the target is at a limit of its relay user`（目标中继用户的中继连接数或流量配额已用完）、`the target did not answer`、`the target declined`、`the data connection started too late`、`the data connection was already taken` 或 `the other side did not connect` 之一。稍后再试；若是上限，请管理员提高。 |

某个中继用户中继连接的分得份额是该目标中继用户 `limits.relayed_connections` 的一半，向下取整，至少为 1。一个 Broker 经一台中继、面向所有对端的中继文件传输连接，同样最多是该 Broker 的中继用户 `limits.relayed_connections` 的一半。

经本 Broker 已停止使用的中继发起配对时，配对会失败，且不会连接该中继。报错文本是 `relay rejected the API key: relay <name> (<host:port>): <cause>; this relay is not used until its entry changes, with peers relay change <name> or in relays.yaml, or the Broker restarts`，或 `relay <name> (<host:port>) is not used: its registration was superseded by another registration under the same identity; it is used again when its entry changes, with peers relay change <name> or in relays.yaml, or the Broker restarts`。这样的配对不会有任何请求到达该中继。中继要求等待时，等待结束之前经该中继的配对会立即以该原因失败。经中继失败的配对不会重试：在你重新发起配对之前，不会有新的连接为该次配对到达中继。
