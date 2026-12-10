# A terminal command's `--json` output is one versioned document per run

## Context

A terminal command's output is written for a person: cells are cleaned, an empty value becomes `-`, and a value with a space, quote or equals sign is quoted. A script that runs the same command needs the values as data, and parsing the text output is fragile.

The commands that need this are `peers broker list`, `peers broker connect`, `peers key create`, `peers config list`, `peers config get`, `peers config relay list`, `peers service status` with and without the parameter that selects the relay service, `peers service audit`, `peers-relay user list`, `peers-relay key list` and `peers chat list` (`REQ-broker-config-142`). Two of them, `broker connect` and `key create`, change state, but their result is what a script needs: the pairing outcome and the one-time pairing key.

A command's result is written to standard output and its errors to standard error, and exit codes already tell the outcomes apart. Configuration secrets and relay API keys are never printed; a relay API key is shown once, when it is issued. The existing `peers chat --json` flag selects line mode, a running session's line protocol, and is a different thing.

## Options Considered

### One JSON document per run

A command given `--json` writes one compact JSON object on one line followed by a newline, and nothing else on standard output.

**Adopted**; see Decision.

### JSON Lines

Each row or event is one JSON object on its own line.

**Rejected**: a list document carries fields that apply to the whole list, such as the level, the users file and the usage source, which would need a header record; a consumer would have to separate a header from rows, while one document parses with one `jq` call.

### Pretty-printed JSON

The document is indented over several lines.

**Rejected**: indentation has no consumer, and a run's result is easier to pipe, diff and read on one line.

### A JSON error object

A failing command writes an error object to standard output or standard error.

**Rejected**: the exit code and the `peers <cmd>: <reason>` line on standard error already carry the failure, a usage error happens before an output mode is chosen, and a script checks `$?` first. A separate flag could add error objects later without breaking a consumer. The three commands that write a document and exit 1 in a defined state write their result, not an error object; the Decision names those states.

### Cleaned strings as the text output cleans them

A string is copied through the cleaning that replaces an empty value with `-` and quotes a value containing a space, quote or equals sign.

**Rejected**: the cleaning loses the exact value. A consumer must decode the value it wrote, and a terminal must never receive raw control sequences; so the writer copies the string exactly, keeps the short escapes `\n`, `\r`, `\t`, `\b` and `\f`, and escapes every other control and format character as `\uXXXX`, with HTML escaping off.

### Text values for configuration

The terminal document gives each configuration item as the text `get_config` gives it.

**Rejected**: a consumer would parse strings back into types. The terminal document carries a typed JSON value, a string, boolean, integer, duration or list, while `get_config` keeps its text values for the model.

### No format member

The document carries no version, and a consumer relies on the release it runs.

**Rejected**: without a version a consumer cannot tell an added member from a changed one. A `format` member written first, with an additive-only rule within a format, lets a release add a member, an enum word or a state value without a break.

## Decision

Adopt one compact JSON document per run on one line, whose first member is `format` with the value 1, written to standard output only. Within format 1 a release only adds members, enum words and state values; removing or renaming a member, changing a member's type, unit or meaning, or leaving out a member that was always present is a breaking change and needs a new format. Standard error and the exit code are those of the run without `--json`, and no error object is written. A document is complete when its command exits 0 and in the exit-1 states of `service status` (diagnostics-only degraded run, no running Broker, an account without read permission), `broker connect` (the link failed or is not established yet) and `key create` (a Broker of an earlier release ignored the chosen `--expires-in`); only a `service audit` stream that fails after its first event leaves a truncated document, still exiting 1. A member's name reuses the name the MCP tools and the status record use for the same data, and is otherwise snake_case. Strings are written exactly, rather than cleaned as the text output cleans them: `\n`, `\r`, `\t`, `\b` and `\f` keep their short escapes, every other escaped character is `\uXXXX`, a character above U+FFFF is a surrogate pair, and the escaped set is the C0 controls, DEL, the C1 controls, U+2028, U+2029 and the format characters (Cf). Configuration values are typed. A configuration secret gives only whether it is set, and a relay API key only its identifier and state.

## Consequences

The JSON output is a public contract as stable as the text output, and the text output gains no versioning promise.

**Costs accepted:**

- Every command in scope has two output forms to keep in agreement.
- A breaking change to a document needs a format version, while a text output may change freely.
- A document is complete when its command exits 0 and in the three exit-1 states the Decision names; only a `service audit` stream that fails after its first event leaves a truncated document, still exiting 1.
- Typed configuration values duplicate the type knowledge the text form has, and `get_config` and the terminal document can differ in shape.
- Two commands that change state sit in a set otherwise made of read-only commands.

## Invalidation Conditions

A consumer that needs streaming events one document cannot carry, or a run whose result no longer fits on one line, would show the one-document decision wrong.
