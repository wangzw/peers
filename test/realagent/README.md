# Tests with real agent programs

This suite runs real agent programs against a stub model inside a container the
test starts. It proves what only the real program shows: that a message reaches
its model, that the terminal shows the message, and how the program's session
lifetime and defaults behave. No test in it uses a real model, an account, a
token or an API key, changes network configuration or captures packets.

The Codex-running tests compile only with the `realagent` build tag, so
`make test`, `make e2e` and `make check` never start an agent program. They run
for several minutes, so give them their own timeout and verbose output:

```
go test -tags realagent -timeout 20m -v ./test/realagent/
```

The probe scenario `TestProbeLifetimeAndDefaults` writes its structured findings
as JSON to the file `REALAGENT_PROBE_REPORT` names:

```
REALAGENT_PROBE_REPORT=/path/to/report.json go test -tags realagent -timeout 20m -v -run TestProbeLifetimeAndDefaults ./test/realagent/
```

It also prints every finding as a `PROBE <key> = <json>` log line, so
`REALAGENT_PROBE_REPORT` is optional.

The stub model's own unit tests start no program and run in `make test`:

```
go test ./test/realagent/stubmodel/
```

## Layout

- `stubmodel/`: the stub model server, an OpenAI-compatible Responses API and
  chat-completions API on `127.0.0.1`.
- `recorder/`: a recording stdio MCP server the probe registers in a Codex home
  to see the process tree, the environment, every JSON-RPC message and each tool
  call's session metadata. It reaches no model.
- `codex.Dockerfile`: the Codex CLI image, `@openai/codex@0.175.0` pinned.
- `driver/`: the container and tmux driver shared by every program image.
- `codex_harness_test.go`: the harness that starts a container, the stub and a
  Codex home, and reads the two JSON-lines logs.
- `codex_probe_test.go`, `codex_smoke_test.go`: the scenarios, behind the
  `realagent` build tag.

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

Endpoints: `POST /v1/responses`, `POST /v1/chat/completions`, `GET /v1/models`,
`GET /__health`, and `POST /__control` with `{"shutdown": true}`, which makes
the stub exit.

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
  `text` and `tool`; the loader rejects a rule that sets both. A rule with
  `tool` answers with a tool call.
- `hold_ms` on a rule overrides the top-level value.
- A tool rule's `match_name` is a substring of a tool name the request offers,
  not a full name, so the control file does not depend on how the agent program
  namespaces an MCP server's tools. The stub answers with the offered name and
  namespace, `arguments` verbatim, and `call_id` (default `call_stub_1`). An
  offered name equal to `match_name` wins over a longer name containing it, so a
  rule naming `send_message` picks it rather than the agent program's own
  `send_message_to_thread`. When no offered tool matches, the stub answers with
  text naming the missing tool.

### Request log line (I12)

Every model request writes one line about the request itself: `request` when its
body parses as JSON, or `request-error` when it does not.

```json
{"ts":"2026-12-09T15:04:05.123456789Z","kind":"request","method":"POST","path":"/v1/responses","body_bytes":512,"body":{...}}
```

- `ts`: UTC time with nanoseconds.
- `kind`: `request`, or `request-error` for a body that is not JSON.
- `method`, `path`: the HTTP request line.
- `body_bytes`: the request body size, written on both kinds and omitted when
  zero.
- `body`: the request body, parsed as JSON; only on `request`.
- `detail`: why the body was not JSON; only on `request-error`.

Two other kinds are not requests. `listening` is written once at startup with
`address` and `port` (the chosen port when `-listen` ends in `:0`).
`control-error` is written when a control file is malformed; it carries no
`body` and sits beside the request's own line.

A test proves "the model received the text" by finding the text in the `body`
of a `request` line.

## Container rules

- Each scenario gets its own container, Codex home, workspace, tmux server,
  stub control file and request log. Nothing reads or writes the running
  account's `~/.codex`.
- The stub listens on `127.0.0.1` inside the container; the container runs with
  no network and drops `NET_RAW`.
- Codex runs as an ordinary account inside the container; nothing uses sudo.
