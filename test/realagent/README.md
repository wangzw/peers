# Tests with real agent programs

This suite runs real agent programs against a stub model inside a container the
test starts. It proves what only the real program shows: that a message reaches
its model, that the terminal shows the message, and how the program's session
lifetime and defaults behave. No test in it uses a real model, an account, a
token or an API key, changes network configuration or captures packets.

The tests that start an agent program compile only with the `realagent` build
tag, so `make test`, `make e2e` and `make check` never start one. Their own
target is `make test-realagent`, which `.github/workflows/realagent.yml` runs on
every push to main that changes more than documentation, the SDKs under `sdk/`
and the conformance suite under `test/conformance/`, and by hand. They run for
several minutes, so give them their own timeout and verbose output:

```
go test -tags realagent -timeout 40m -v ./test/realagent/
```

On a failure the suite copies the stub's request log and each tmux screen into
the directory `REALAGENT_ARTIFACTS` names, when it is set, so a CI run can
upload them for diagnosis.

The probe scenario `TestProbeLifetimeAndDefaults` writes its structured findings
as JSON to the file `REALAGENT_PROBE_REPORT` names:

```
REALAGENT_PROBE_REPORT=/path/to/report.json go test -tags realagent -timeout 40m -v -run TestProbeLifetimeAndDefaults ./test/realagent/
```

It also prints every finding as a `PROBE <key> = <json>` log line, so
`REALAGENT_PROBE_REPORT` is optional.

The Claude Code probes in `claude_probe_test.go` answer what a real Claude Code
does offline. Probe #757's five are the start, `TestClaudeReachesPromptOffline`;
tool search at its default, `TestClaudeToolSearchDefault`; the peer MCP server,
`TestClaudePeerMCP`; one successful turn's requests, `TestClaudeTurnRequests`;
and peer message delivery while idle and during a held tool call,
`TestClaudeDelivery`. #762's nine answer Q1-Q8 of the probe findings: auto
mode's peer-tool check and allow rule, `TestClaudePeerToolAutoMode`; the inbound
policies, `TestClaudeInboundPolicies`; bypass permissions,
`TestClaudeBypassPermissions`; busy status, `TestClaudeBusyStatus`; adapter
restart and `/exit`, `TestClaudeAdapterRestart`; agent naming,
`TestClaudeAgentName`; sender fields, `TestClaudeSenderFieldsProbe`; the
transcript's delivery record, `TestClaudeTranscriptDelivery`; and the relay
Broker path, `TestClaudeRelayBroker`. They print their answers as `PROBE` lines:

```
go test -tags realagent -timeout 15m -v -run TestClaude ./test/realagent/
```

The stub model's own unit tests start no program and run in `make test`:

```
go test ./test/realagent/stubmodel/
```

## Layout

- `stubmodel/`: the stub model server, an OpenAI-compatible Responses API, a
  chat-completions API and the Anthropic Messages API on `127.0.0.1`.
- `recorder/`: a recording stdio MCP server the probe registers in a Codex home
  to see the process tree, the environment, every JSON-RPC message and each tool
  call's session metadata. It reaches no model.
- `opencodeproxy/`: a loopback proxy the opencode refusal scenarios point a
  service record at. It forwards a request to the real service or answers a
  refusal itself, and logs what it saw.
- `codex.Dockerfile`: the Codex CLI image, `@openai/codex@0.175.0` pinned.
- `claude.Dockerfile`: the Claude Code image, `@anthropic-ai/claude-code@2.1.332`
  pinned, above the v2.1.224 floor of the agent messaging requirements, on
  `node:22-bookworm-slim` pinned by digest.
- `opencode.Dockerfile`: the opencode image, v2.5.0 from its GitHub release, the
  arm64 and x64 archives pinned by SHA-256.
- `driver/`: the container and tmux driver shared by every program image.
- `codex_harness_test.go`: the harness that starts a container, the stub and a
  Codex home, and reads the two JSON-lines logs.
- `claude_harness_test.go`: the harness that starts a container, the stub and a
  Claude Code configuration directory under the container home, with an optional
  Broker and the peer MCP server.
- `opencode_harness_test.go`: the harness that starts a container, the stub and
  isolated opencode `XDG_*` directories, and drives the TUI and its subcommands.
- `peers_harness_test.go`: the Broker, relay and Claude Code sender helpers the
  scenarios use to drive a second agent against a codex or opencode session.
- `codex_test.go`, `codex_probe_test.go`, `codex_smoke_test.go`: the Codex
  scenarios, behind the `realagent` build tag.
- `claude_probe_test.go`: probe #757's five Claude Code probes and #762's nine,
  behind the same tag: offline start, tool search at its default, the peer MCP
  server and auto mode, one turn's requests, idle and busy delivery, inbound
  policies, bypass permissions, busy status, the relay Broker, adapter restart,
  agent naming, sender fields and the transcript's delivery record.
- `claude_test.go`: the registration, idle and busy delivery, and envelope and
  reply scenarios, behind the same tag.
- `claude_sender_test.go`: the sender-field scenario, behind the same tag.
- `claude_policy_test.go`: the inbound-policy scenario, behind the same tag.
- `claude_lifecycle_test.go`: the adapter and session lifecycle scenario, behind
  the same tag.
- `opencode_smoke_test.go`: the opencode smoke scenario, behind the same tag.
- `opencode_test.go`: the opencode requirement scenarios, behind the same tag.

## The stub model (`stubmodel`)

The stub listens on `127.0.0.1` on a port the OS picks. It logs every model
request as one JSON line and answers from a control file, which it re-reads
before every request. A test holds a running turn by raising `hold_ms` in the
control file, and scripts a tool call by adding a rule.

Flags:

- `-listen`: listen address, default `127.0.0.1:0`.
- `-control`: the control file; when missing the defaults answer.
- `-log`: the request log, default `stub-requests.jsonl`.
- `-port-file`: a file to write the chosen port to.

Endpoints: `POST /v1/responses`, `POST /v1/chat/completions`,
`POST /v1/messages` (the Anthropic Messages API, any query string),
`GET /v1/models`, `GET /__health`, and `POST /__control` with
`{"shutdown": true}`, which makes the stub exit. `POST /v1/messages/count_tokens`
answers 404, so the client estimates the token count.

### Control file (I12)

```json
{
  "default_text": "STUB-REPLY-OK",
  "after_tool_text": "STUB-REPLY-AFTER-TOOL",
  "hold_ms": 0,
  "rules": [
    {
      "when": "CALL_RECORD",
      "text": "",
      "hold_ms": 0,
      "tool": {
        "match_name": "record",
        "arguments": {"note": "x"},
        "call_id": "call_9"
      }
    }
  ]
}
```

- `default_text` answers a request no rule matches. Default `STUB-REPLY-OK`.
- `after_tool_text` answers a request whose newest input item is a tool result,
  so a scripted tool call cannot repeat forever. Default
  `STUB-REPLY-AFTER-TOOL`.
- `hold_ms` delays every answer by that many milliseconds, and counts from the
  moment the request arrives. Because the file is re-read per request, a test
  can hold a running turn and release a later one.
- `rules` are tried in order. A rule matches when its `when` is a substring of
  the newest user message, or when `when` is empty. A rule sets at most one of
  `text`, `tool`, `sequence` and `exec`; the loader rejects a rule that sets
  more than one. A rule with `tool` answers with a tool call, one with `exec`
  with a Code Mode call (I22, below).
- A rule's `sequence` is a list of tool calls for one turn: the first answers
  the user message, and each later one answers the previous call's result. The
  stub counts the tool calls after the newest user message, so it needs no
  state and the control file can change between requests. A step may carry
  `text`, which the same assistant message emits before its `tool_use` block.
  When the last call's result arrives, `after_tool_text` answers. A rule's own
  `after_tool_text`, named by `after_tool_values`, overrides the control-level
  one for its turn, so several turns with different endings share one file.
- `hold_ms` on a rule overrides the top-level value. A sequence step may carry
  its own `hold_ms`, which delays that step instead. `after_tool_hold_ms` on a
  rule delays only the answer given once the turn's calls are done, so a demo
  can hold a turn's final text for the seconds its footer shows while the
  intermediate calls stay instant. A rule's `stream_ms` streams its text answer
  over that many milliseconds on the Anthropic Messages route, one
  `content_block_delta` per 200 ms and split on rune boundaries, so a recording
  shows the reply arriving gradually as a real model's does.
- A tool rule's `match_name` is a substring of a tool name the request offers,
  not a full name, so the control file does not depend on how the agent program
  namespaces an MCP server's tools. The stub answers with the offered name and
  namespace, `arguments` verbatim, and `call_id` (default `call_stub_1`); the
  Anthropic Messages route ignores `call_id` and gives each `tool_use` its own
  id. An
  offered name equal to `match_name` wins over a longer name containing it, so a
  rule naming `send_message` picks it rather than the agent program's own
  `send_message_to_thread`. When no offered tool matches, the stub answers with
  text naming the missing tool.
- A rule's `exec` is a JavaScript program (I22). The rule answers with a call to
  opencode's Code Mode tool, named `execute`, whose one argument is
  `{"code": "<program>"}`. opencode exposes an MCP server's tools only inside
  `execute`, as `tools.<server>.<tool>`, so a scenario scripts a
  `tools.peer.<tool>` call this way. The stub sends the tool name `execute` from
  the rule, not from the request's tool list, as the probe's `CALL_EXEC` did.
- A rule's `text` may contain `{{name}}` placeholders, and its `values` maps each
  name to a regular expression. The stub fills the placeholder with that
  pattern's first capture group taken from the newest tool result in the request:
  an OpenAI `function_call_output` or `role: "tool"` message, or an Anthropic
  `tool_result` block. Every placeholder in `text` must have a pattern, and every
  pattern must have a capture group. A pattern that does not match, or a request
  that carries no tool result, is answered with an error status and a
  `reply-error` log line, never with an empty substitution. `text` with no
  placeholders answers exactly as written.

For example, a rule can quote the pairing key a tool printed:

```json
{
  "rules": [
    {
      "when": "SAY_KEY",
      "text": "The pairing key is {{key}}.",
      "values": {"key": "pairing key: ([A-Za-z0-9-]+)"}
    }
  ]
}
```

`after_tool_text` takes placeholders the same way, named by `after_tool_values`,
so the answer to a tool result can quote a value that result carries. The demo's
replay uses this to repeat the pairing key the run itself generated:

```json
{
  "after_tool_text": "The pairing key is {{key}}.",
  "after_tool_values": {"key": "\"key\":\"([A-Z0-9-]+)\""}
}
```

A sequence with an intermediate sentence and a final answer:

```json
{
  "rules": [
    {
      "when": "INVESTIGATE",
      "sequence": [
        {"match_name": "Bash", "arguments": {"command": "hostname"}},
        {"match_name": "send_message", "arguments": {"to": "alice@web-server"},
         "text": "Found the cause. Sending it now."}
      ],
      "after_tool_text": "I sent Alice what I found.",
      "after_tool_values": {"to": "\"to\":\"([^\"]+)\""}
    }
  ]
}
```

A reply's `usage.output_tokens` is estimated from the text and arguments, so a
client's token counter moves close to a real provider's; the estimate is not a
tokenizer. An error while filling a placeholder names the field to fix, such as
`after_tool_text` or `rules[0].values`, in the error status and the
`reply-error` log line.

### Request log line (I12)

Every incoming request writes one line about the request itself, except the
harness's own `/__health` and `/__control` traffic: `request` when its body
parses as JSON or is empty, or `request-error` when it does not.

```json
{"ts":"2026-12-09T15:04:05.123456789Z","kind":"request","method":"POST","path":"/v1/responses","query":"beta=true","status":200,"body_bytes":512,"body":{...}}
```

- `ts`: UTC time with nanoseconds.
- `kind`: `request`, or `request-error` for a body that is not JSON.
- `method`, `path`, `query`: the HTTP request line; `query` is the raw query
  string and is omitted when empty.
- `status`: the HTTP status the stub answers with.
- `body_bytes`: the request body size, written on both kinds and omitted when
  zero.
- `body`: the request body, parsed as JSON; only on `request`.
- `detail`: why the body was not JSON; only on `request-error`.

A request the stub does not serve is logged with status 404, whether or not its
path starts with `/v1`, and its kind follows the same body rule (`request` for
JSON or no body, `request-error` otherwise), so a scenario sees every path the
client tried; an answered `GET /v1/models` is logged too.

A test proves "the model received the text" by finding the text in the `body`
of a `request` line with status 200. A request the stub answered with an error
does not count.

Other kinds are not requests. `listening` is written once at startup with
`address` and `port` (the chosen port when `-listen` ends in `:0`).
`control-error` is written when a control file is malformed; it carries no
`body` and sits beside the request's own line. `reply-error` is written when the
matched rule's text has a placeholder that could not be filled; its `detail`
names the placeholder and why.

## Adding a program image and its scenarios

The stub model and the driver are shared by every agent program; only an image
and its scenarios are per program. To add one, such as opencode:

1. Add `<program>.Dockerfile` beside `codex.Dockerfile`. It installs the program
   at a pinned version and needs nothing else: the driver mounts one host
   directory at `/ra`, runs tmux inside the container, and starts the program's
   terminal itself. The container runs as the invoking account with no network
   and `NET_RAW` dropped, so the image installs everything at build time.
2. Start the program with `driver.Container.NewSession`, giving the session a
   command and an environment; `codex.Dockerfile` installs the `codex` command
   at `/usr/local/bin/codex`, and a scenario runs it through
   `harness.StartTUI` (or `StartTUIWith` for a different home or a subcommand).
   Type with `Send`, read the terminal with `Screen` and `WaitScreen`, and press
   keys with `SendKey`.
3. Reuse `newHarness` for the stub, the container and the program's
   configuration. `driver.BuildProgram` cross-builds a Go program of this
   module, such as the stub or `cmd/peers`, into the mounted directory; the
   container reaches it under `/ra`.
4. Write the program's configuration in the mounted directory. The Codex home
   in `codex_harness_test.go` is one example: a `[model_providers.stub]` entry
   names the stub's port and `wire_api = "responses"`.
5. Read the stub's log through `harness.StubLogContains`,
   `StubRequestBodyContains` and the request entries `requests` returns. A
   program that names its session in each request, as Codex does in the body's
   `client_metadata`, lets a scenario with two sessions tell their requests
   apart. A scenario proves "the model received the text" by finding it in a
   request's `body`; the stub re-reads its control file per request, so a test
   changes the script mid-scenario.

Every scenario that starts an agent program compiles only with the `realagent`
build tag; the stub model's own unit tests start no program and run in
`make test`.

## The opencode image and configuration

`opencode.Dockerfile` installs opencode v2.5.0 from its GitHub release, never
from the npm package (`opencode-ai` stops at 1.x). The image pins the SHA-256 of
both linux archives, `opencode-linux-arm64.tar.gz` and
`opencode-linux-x64.tar.gz`, downloads the one for the build's architecture, and
verifies it before unpacking the single `opencode` executable into
`/usr/local/bin`. It adds `tmux`, `git` and `curl`, runs as the invoking account,
and reaches no network at runtime.

`opencode_harness_test.go` gives each scenario its own container and its own
`HOME` and `XDG_CONFIG_HOME`, `XDG_DATA_HOME`, `XDG_STATE_HOME` and
`XDG_CACHE_HOME` under the mounted directory, so nothing reads or writes the
running account's opencode state. The project the TUI opens is its own small git
repository with a remote origin (`github.com/org/repo`), which gives a registered
session a default topic to join, and the configuration sets `snapshot: false`, so
opencode never snapshots an enclosing worktree. The configuration, `opencode.json`, points
opencode at the stub as a custom OpenAI-compatible provider (`@ai-sdk/openai-compatible`,
base URL `http://127.0.0.1:<stub port>/v1`, model `stub/stub-model`) and registers
`peers mcp --agent-type opencode` as the `peer` server under `mcp.servers`.
opencode starts that server from its per-account background service, whose record
is `$XDG_STATE_HOME/opencode/service.json`.

Permission settings: opencode 2.5.0's default `build` agent allows shell
commands and MCP tool calls without a prompt, so a stub-driven turn runs
`tools.peer.<tool>` with no permission block; the configuration needs none. To
make a delivery turn ask before acting, set `permission.bash`, or
`permission.peer_<tool>` (or `permission.*`), to `ask`; setting `execute` or the
server name alone does not stop the inner MCP call (probe #514 item 5 and A11).

The harness drives the same program the scenarios do. `StartTUI` runs `opencode`
in a tmux session and waits for its `Ask anything` prompt; `Send` types a prompt;
`Screen` and `WaitScreen` read the terminal. `Run` runs an opencode subcommand
with the scenario's environment, such as `service restart` or `service stop`.
Because opencode talks to the stub over `POST /v1/chat/completions`, a typed
prompt appears in the stub's request log and the answer appears on the screen. A
scripted `exec` rule (I22) makes the model call a `tools.peer.<tool>` program;
the tool's result arrives in the next chat request's `role: "tool"` message,
which proves the call reached `peers mcp`.

The requirement scenarios in `opencode_test.go` use the same harness: they
script Code Mode calls with the stub's `exec` rule, read the model's requests
from the stub log, and read the session's terminal with `capture-pane`. Two
program behaviours shape them. The Code Mode runtime has no `setTimeout`, so the
eight-second tool call of `REQ-agent-messaging-130` uses opencode's own `shell`
tool running `sleep 8`, which keeps the background service free while the tool
runs. The `REQ-agent-messaging-127` scenario starts one session with
`--standalone` and another on a private `opencode serve` that a TUI reaches
through `--server`; `startPrivateServer` starts the server on an OS-chosen port
and reads the URL and password it reports, and the TUI takes the password in
`OPENCODE_PASSWORD`. Both sessions are served by a private server,
whose MCP server process is not a child of the recorded background service, so
neither registers and each `list_agents` call names the three start modes that
make a server private. The `REQ-agent-messaging-142` scenario scripts
opencode's own `subagent` tool; the child session's `list_agents` call acts as
the main session's agent, and a message to that agent reaches the main session's
model.

## The Claude Code image and configuration

`claude.Dockerfile` installs `@anthropic-ai/claude-code@2.1.332` from npm, the
`stable` tag when probe #757 ran on 2026-12-12 and above the v2.1.224 floor the
agent messaging requirements state, on `node:22-bookworm-slim` pinned by digest.
It adds `tmux` and `procps`, runs as the invoking account, and reaches no network
at runtime.

`claude_harness_test.go` gives each scenario its own container, `HOME` and
`CLAUDE_CONFIG_DIR` under the container home, so nothing reads or writes the
running account's `~/.claude` or `~/.claude.json`. The harness writes
`$CLAUDE_CONFIG_DIR/.claude.json` with `hasCompletedOnboarding` set and the
workspace's project entry marked `hasTrustDialogAccepted`, and `settings.json`
with the theme; those answer the theme, security-notes and workspace-trust
first-run dialogs. Authentication is `ANTHROPIC_AUTH_TOKEN` with a placeholder
value plus `ANTHROPIC_BASE_URL` at the stub over plain `http://`; the token
variable opens no dialog, while `ANTHROPIC_API_KEY` opens the "Do you want to use
this API key?" prompt. `CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC=1`,
`DISABLE_AUTOUPDATER=1` and `DISABLE_UPDATES=1` keep the offline container off
updates and telemetry.

The session is at its prompt when the footer shows `auto mode on`; the first-run
screens replace it until they are answered, so the harness waits for that marker.
The `peer` MCP server is registered in user scope as
`$CLAUDE_CONFIG_DIR/.claude.json`'s `mcpServers.peer` with
`{"type":"stdio","command":"<peers>","args":["mcp","--agent-type","claude-code"]}`.
It starts under the session with no approval prompt. Claude Code's tool search
defers MCP tool definitions by default. `TestClaudeToolSearchDefault` waits for
the peers MCP server process and the session's registration, then records the
first request with tool search on: it names no `mcp__peer__*` tool (PROBE
`default_tool_search_mentions_peer_tool = false`) and marks
`DeferredToolPlaceholder` with `defer_loading: true`; `ENABLE_TOOL_SEARCH=false`
puts every `mcp__peer__*` tool in the first request instead.

`list_agents` shows an agent only through a topic both sessions joined. The probe
writes `.peers.yaml` in the workspace declaring a topic, so the session's adapter
joins it at registration, and the fake sender joins the same topic before it
lists.

`TestClaudeDelivery` records the two shapes the delivery scenarios will rely on.
A message delivered to an idle session is a `user` message carrying the
`<cross-session-message from-name="…">` envelope. A message sent while a tool call
is held arrives in the same request as the tool result, as a `system` message
beginning "Another Claude session sent a message while you were working", not in
a later turn.

### The Claude Code requirement scenarios

Four scenario files run the requirements against a real Claude Code 2.1.332
session on Linux; no scenario runs on macOS. Every session whose model calls a
peer tool writes `permissions.allow` with `mcp__peer` in `settings.json`, because
otherwise each call waits for approval offline, and starts with `-n <name>` so
the agent's name is exact.

`claude_test.go` covers the list's status and session registration, idle
delivery, delivery during a held tool call, and the envelope and reply, where a
forged envelope in the body arrives as escaped text and leaves the from-name
the sender's exact field. An idle delivery arrives in the next request's newest
user message, and the transcript's delivery record names `turnOrigin` `peer`
with `origin.verifiedPeerPid` equal to the adapter's pid read from the process
table. During a scripted `sleep 6` Bash call the list shows busy within 5 s of
the tool-call request, stays busy while the tool runs, and is idle within 5 s of
the tool result, and a message sent while the tool runs arrives in the same
request as the tool result, as a `system` message after it.

`claude_sender_test.go` sends from `a<b`, `ab` and a 70-character name, all on
the session's own Broker. Each from-name is exactly the sender's display
address, `#` and the fingerprint prefix its unique address ends with. The
cleaned name's display address and from-name carry the same six-character
disambiguator and the from-name differs from `ab`'s; the long name's from-name
keeps the name's prefix, the complete 12-character disambiguator and the
`@alias#fingerprint` suffix within 64 code points and 200 bytes; and a scripted
reply to each from-name reaches that sender's inbox and no other's.

`claude_policy_test.go` starts a fresh session per subtest. Under `refuse`, a
send succeeds but no request carries the marker within 20 s or after one typed
turn, and the screen shows no body. Under `hold`, the screen shows the held
notice; changing `crossSessionInbound` to `accept` while the session runs shows
`Released 1 held cross-session message` and delivers the marker as a user message
within 20 s of the write. Under `accept`, the next request carries the marker.
With no policy in bypass permissions (`--dangerously-skip-permissions` and
`skipDangerousModePermissionPrompt`) the case behaves as `accept`; it skips when
the test runs as root, because no requirement says the bypass mode runs as root.

`claude_lifecycle_test.go` pairs the session's Broker through a relay with a peer
fake sender. Killing the adapter by its recorded pid removes the agent from the
local list within 5 s and from the peer's within 30 s; a send then returns
`Not sent` within the send timeout. The session keeps running with its claude
process alive, the message appears in no request and on no screen, and no
adapter restarts for the next 15 s. `/exit` on a fresh session ends its adapter
and removes it from both lists within 10 s.

## Container rules

- Each scenario gets its own container, program home (a Codex home or opencode
  `XDG_*` directories), workspace, tmux server, stub control file and request
  log. Nothing reads or writes the running account's `~/.codex` or opencode
  directories.
- The stub listens on `127.0.0.1` inside the container; the container runs with
  no network and drops `NET_RAW`.
- The agent program runs as an ordinary account inside the container; nothing
  uses sudo.
